#!/usr/bin/env python3
"""Build a conservative AST inventory of latency-sensitive Python call paths.

This is static evidence, not a proof of dynamic dispatch. It records direct
in-repository calls, await sites, lock/queue operations, serialization,
logging and persistence/network candidates so reviewers can close the remaining
P0 inventory without silently treating unresolved calls as local functions.
"""
from __future__ import annotations

import argparse
import ast
import builtins
import json
from collections import defaultdict, deque
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PATHS = (
    "aitos",
    "run_paper_trading.py",
    "run_live_trading.py",
)
DEFAULT_ROOTS = (
    "run_paper_trading.main",
    "run_live_trading.main",
)
# Runtime roots are included when present in the scanned source tree. Keeping
# them optional preserves small, isolated script fixtures while expanding the
# production graph beyond the two CLI wrappers into actual app lifecycle edges.
OPTIONAL_RUNTIME_ROOTS = (
    "aitos.app.build_system",
    "aitos.app.initialize_all",
    "aitos.app.run_scan_and_trade_cycle",
    "aitos.app.shutdown_all",
)

IO_MARKERS = (
    "redis",
    "xadd",
    "xread",
    "xack",
    "clickhouse",
    "sqlite",
    "execute",
    "commit",
    "insert",
    "select",
    "fetch",
    "request",
    "post",
    "websocket",
    "connect",
    "publish",
    "send",
    "recv",
    "write",
    "flush",
)
SERIAL_MARKERS = ("dumps", "loads", "encode", "decode", "json", "pickle", "msgpack")
LOCK_MARKERS = ("lock", "semaphore", "condition", "event", "queue")
LOG_MARKERS = ("logger", "logging", "log")


def _matches_marker(call: str, marker: str) -> bool:
    parts = call.lower().split(".")
    tail = parts[-1]
    if marker in parts or any(part.endswith(f"_{marker}") for part in parts):
        return True
    if marker in {"redis", "clickhouse", "sqlite", "websocket"}:
        return any(part.startswith(marker) for part in parts)
    if marker in {
        "xread",
        "fetch",
        "insert",
        "write",
        "select",
        "execute",
        "commit",
        "publish",
        "send",
        "recv",
        "post",
        "connect",
        "flush",
    }:
        return tail.startswith(f"{marker}_") or tail == marker
    return tail == marker


def _static_value(node: ast.AST, constants: dict[str, object]) -> object | None:
    """Evaluate side-effect-free literal capacity expressions for the inventory."""
    if isinstance(node, ast.Constant) and isinstance(
        node.value, (int, float, str, bool)
    ):
        return node.value
    if isinstance(node, ast.Name):
        return constants.get(node.id)
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.UAdd, ast.USub)):
        value = _static_value(node.operand, constants)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return value if isinstance(node.op, ast.UAdd) else -value
    if isinstance(node, ast.BinOp):
        left = _static_value(node.left, constants)
        right = _static_value(node.right, constants)
        if (
            isinstance(left, (int, float))
            and not isinstance(left, bool)
            and isinstance(right, (int, float))
            and not isinstance(right, bool)
        ):
            operations = {
                ast.Add: lambda: left + right,
                ast.Sub: lambda: left - right,
                ast.Mult: lambda: left * right,
                ast.FloorDiv: lambda: left // right,
                ast.Div: lambda: left / right,
                ast.Mod: lambda: left % right,
            }
            operation = operations.get(type(node.op))
            if operation is not None:
                try:
                    return operation()
                except (ArithmeticError, OverflowError):
                    return None
    return None


def _parameter_defaults(
    node: ast.FunctionDef | ast.AsyncFunctionDef,
    constants: dict[str, object],
) -> dict[str, object]:
    defaults: dict[str, object] = {}
    positional = list(node.args.posonlyargs) + list(node.args.args)
    default_start = len(positional) - len(node.args.defaults)
    for argument, default in zip(positional[default_start:], node.args.defaults):
        value = _static_value(default, constants)
        if value is not None:
            defaults[argument.arg] = value
    for argument, default in zip(node.args.kwonlyargs, node.args.kw_defaults):
        if default is not None:
            value = _static_value(default, constants)
            if value is not None:
                defaults[argument.arg] = value
    return defaults


def dotted(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        prefix = dotted(node.value)
        return f"{prefix}.{node.attr}" if prefix else node.attr
    if isinstance(node, ast.Call):
        return dotted(node.func)
    return ""


def annotation_type(
    node: ast.AST | None, imports: dict[str, str], module: str
) -> str | None:
    """Resolve a conservative class type from a Python annotation."""
    if node is None:
        return None
    if isinstance(node, ast.Name):
        if node.id in {"None", "NoneType", "Any"}:
            return None
        return imports.get(node.id, f"{module}.{node.id}")
    if isinstance(node, ast.Attribute):
        value = dotted(node)
        head, dot, tail = value.partition(".")
        return f"{imports[head]}.{tail}" if dot and head in imports else value
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
        return annotation_type(node.left, imports, module) or annotation_type(
            node.right, imports, module
        )
    if isinstance(node, ast.Subscript):
        if isinstance(node.value, ast.Name) and node.value.id in {
            "Optional",
            "Union",
        }:
            candidates = (
                node.slice.elts
                if isinstance(node.slice, ast.Tuple)
                else [node.slice]
            )
            for candidate in candidates:
                resolved = annotation_type(candidate, imports, module)
                if resolved:
                    return resolved
        return None
    return None


def resolve_receiver_type(
    receiver: str | None,
    parameter_types: dict[str, str],
    class_attribute_types: dict[str, dict[str, str]],
) -> str | None:
    """Resolve injected object chains such as components.scanner.method()."""
    if not receiver:
        return None
    parts = receiver.split(".")
    resolved = parameter_types.get(parts[0])
    for attribute in parts[1:]:
        if resolved is None:
            return None
        resolved = class_attribute_types.get(resolved, {}).get(attribute)
    return resolved


class FunctionScan(ast.NodeVisitor):
    def __init__(
        self,
        module: str,
        function: str,
        class_scope: str | None = None,
        parameter_types: dict[str, str] | None = None,
    ) -> None:
        self.module = module
        self.function = function
        self.class_scope = class_scope
        self.parameter_types = parameter_types or {}
        self.calls: list[dict[str, object]] = []
        self.awaits: list[int] = []
        self.operations: list[dict[str, object]] = []
        self.resource_sites: list[dict[str, object]] = []
        self.module_constants: dict[str, object] = {}
        self.parameter_defaults: dict[str, object] = {}
        self.instance_constants: dict[str, object] = {}

    def visit_Await(self, node: ast.Await) -> None:
        self.awaits.append(node.lineno)
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        name = dotted(node.func)
        lower = name.lower()
        kinds = []
        if any(_matches_marker(name, marker) for marker in IO_MARKERS):
            kinds.append("io_or_network_candidate")
        if any(marker in lower for marker in SERIAL_MARKERS):
            kinds.append("serialization_candidate")
        if any(marker in lower for marker in LOCK_MARKERS):
            kinds.append("queue_or_lock_candidate")
        if any(_matches_marker(name, marker) for marker in LOG_MARKERS):
            kinds.append("logging_candidate")
        receiver = (
            dotted(node.func.value) if isinstance(node.func, ast.Attribute) else None
        )
        self.calls.append(
            {
                "name": name,
                "line": node.lineno,
                "class": self.class_scope,
                "receiver": receiver,
                "dynamic_dispatch_candidate": (
                    receiver is not None
                    and receiver.split(".", 1)[0] in self.parameter_types
                )
                or isinstance(node.func, ast.Call),
            }
        )
        if kinds:
            self.operations.append(
                {"name": name, "line": node.lineno, "classes": kinds}
            )
        resource_kind = {
            "Queue": "queue",
            "PriorityQueue": "queue",
            "LifoQueue": "queue",
            "Semaphore": "semaphore",
            "BoundedSemaphore": "semaphore",
            "Lock": "lock",
            "RLock": "lock",
            "Event": "event",
            "Condition": "condition",
        }.get(name.rsplit(".", 1)[-1])
        if resource_kind is not None:
            capacity_node = next(
                (
                    keyword.value
                    for keyword in node.keywords
                    if keyword.arg in {"maxsize", "value"}
                ),
                node.args[0] if node.args else None,
            )
            capacity_value = None
            capacity_source = "unbounded_or_default"
            if isinstance(capacity_node, ast.Constant) and isinstance(
                capacity_node.value, (int, float, str, bool)
            ):
                capacity_value = capacity_node.value
                capacity_source = "literal"
            elif isinstance(capacity_node, ast.Name):
                capacity_value = self.parameter_defaults.get(
                    capacity_node.id, self.module_constants.get(capacity_node.id)
                )
                if capacity_node.id in self.parameter_defaults:
                    capacity_source = "parameter_default"
                else:
                    capacity_source = (
                        "module_constant"
                        if capacity_value is not None
                        else "unresolved_name"
                    )
            elif (
                isinstance(capacity_node, ast.Attribute)
                and isinstance(capacity_node.value, ast.Name)
                and capacity_node.value.id in {"self", "cls"}
            ):
                attribute = capacity_node.attr
                capacity_value = self.instance_constants.get(attribute)
                capacity_source = (
                    "instance_attribute"
                    if capacity_value is not None
                    else "unresolved_instance_attribute"
                )
            elif capacity_node is not None:
                capacity_source = "dynamic_expression"
            self.resource_sites.append(
                {
                    "name": name,
                    "line": node.lineno,
                    "kind": resource_kind,
                    "capacity_expression": (
                        ast.unparse(capacity_node)
                        if capacity_node is not None
                        else None
                    ),
                    "capacity_value": capacity_value,
                    "capacity_source": capacity_source,
                }
            )
        self.generic_visit(node)


def module_name(path: Path) -> str:
    return ".".join(path.relative_to(ROOT).with_suffix("").parts)


def collect(paths: list[str]) -> dict[str, object]:
    files = []
    for item in paths:
        path = (ROOT / item).resolve()
        candidates = [path] if path.is_file() else sorted(path.rglob("*.py"))
        files.extend(p for p in candidates if p.is_file() and ROOT in p.parents)
    modules: dict[str, dict[str, object]] = {}
    function_index: dict[str, str] = {}
    class_index: dict[str, str] = {}
    class_attribute_types: dict[str, dict[str, str]] = {}
    for path in sorted(set(files)):
        try:
            source = path.read_text(encoding="utf-8")
            tree = ast.parse(source, filename=str(path))
        except (OSError, SyntaxError, UnicodeDecodeError) as exc:
            modules[str(path.relative_to(ROOT))] = {"parse_error": str(exc)}
            continue
        module = module_name(path)
        imports: dict[str, str] = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imports[alias.asname or alias.name.split(".")[0]] = alias.name
            elif isinstance(node, ast.ImportFrom):
                base = node.module or ""
                for alias in node.names:
                    imports[alias.asname or alias.name] = f"{base}.{alias.name}".strip(
                        "."
                    )
        for class_node in (
            node for node in ast.walk(tree) if isinstance(node, ast.ClassDef)
        ):
            attributes: dict[str, str] = {}
            for member in class_node.body:
                if isinstance(member, ast.AnnAssign) and isinstance(
                    member.target, ast.Name
                ):
                    resolved = annotation_type(member.annotation, imports, module)
                    if resolved:
                        attributes[member.target.id] = resolved
            class_attribute_types[f"{module}.{class_node.name}"] = attributes

        module_constants: dict[str, object] = {}
        for statement in tree.body:
            if isinstance(statement, ast.Assign):
                value = _static_value(statement.value, {})
                if value is None:
                    continue
                for target in statement.targets:
                    if isinstance(target, ast.Name) and isinstance(
                        value, (int, float, str, bool)
                    ):
                        module_constants[target.id] = value
            elif isinstance(statement, ast.AnnAssign) and statement.value is not None:
                value = _static_value(statement.value, {})
                if value is None:
                    continue
                if isinstance(statement.target, ast.Name) and isinstance(
                    value, (int, float, str, bool)
                ):
                    module_constants[statement.target.id] = value

        # Resolve straightforward instance-derived capacities from __init__
        # assignments (self.queue_limit = 128; asyncio.Queue(maxsize=self.queue_limit)).
        # Non-literal expressions remain explicitly unresolved in the inventory.
        class_instance_constants: dict[str, dict[str, object]] = {}
        for class_node in (
            node for node in ast.walk(tree) if isinstance(node, ast.ClassDef)
        ):
            values: dict[str, object] = {}
            initializer = next(
                (
                    member
                    for member in class_node.body
                    if isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef))
                    and member.name == "__init__"
                ),
                None,
            )
            if initializer is not None:
                for statement in ast.walk(initializer):
                    if not isinstance(statement, (ast.Assign, ast.AnnAssign)):
                        continue
                    value_node = statement.value
                    if value_node is None:
                        continue
                    init_defaults = (
                        _parameter_defaults(initializer, module_constants)
                        if initializer is not None
                        else {}
                    )
                    value = _static_value(
                        value_node, {**module_constants, **init_defaults}
                    )
                    if value is None:
                        continue
                    if not isinstance(value, (int, float, str, bool)):
                        continue
                    targets = (
                        statement.targets
                        if isinstance(statement, ast.Assign)
                        else [statement.target]
                    )
                    for target in targets:
                        if (
                            isinstance(target, ast.Attribute)
                            and isinstance(target.value, ast.Name)
                            and target.value.id == "self"
                        ):
                            values[target.attr] = value
            class_instance_constants[f"{module}.{class_node.name}"] = values

        functions = []

        def collect_definitions(
            body: list[ast.stmt],
            scope: str,
            class_scope: str | None = None,
        ) -> None:
            for node in body:
                if isinstance(node, ast.ClassDef):
                    class_name = f"{scope}.{node.name}"
                    class_index[class_name] = str(path.relative_to(ROOT))
                    collect_definitions(node.body, class_name, class_name)
                elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    qualified = f"{scope}.{node.name}"
                    parameter_types: dict[str, str] = {}
                    if class_scope:
                        parameter_types["self"] = class_scope
                        parameter_types["cls"] = class_scope
                    arguments = (
                        list(node.args.posonlyargs)
                        + list(node.args.args)
                        + list(node.args.kwonlyargs)
                    )
                    for argument in arguments:
                        resolved = annotation_type(
                            argument.annotation, imports, module
                        )
                        if resolved:
                            parameter_types[argument.arg] = resolved
                    scan = FunctionScan(
                        module, qualified, class_scope, parameter_types
                    )
                    scan.module_constants = module_constants
                    scan.parameter_defaults = _parameter_defaults(
                        node, module_constants
                    )
                    if class_scope:
                        scan.instance_constants = class_instance_constants.get(
                            class_scope, {}
                        )
                    for child in node.body:
                        if isinstance(
                            child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
                        ):
                            continue
                        scan.visit(child)
                    functions.append(
                        {
                            "name": qualified,
                            "line": node.lineno,
                            "async": isinstance(node, ast.AsyncFunctionDef),
                            "class": class_scope,
                            "parameter_types": parameter_types,
                            "await_lines": sorted(set(scan.awaits)),
                            "calls": scan.calls,
                            "operations": scan.operations,
                            "resource_sites": scan.resource_sites,
                        }
                    )
                    function_index[qualified] = str(path.relative_to(ROOT))
                    collect_definitions(node.body, f"{qualified}.<locals>", class_scope)

        collect_definitions(tree.body, module)
        modules[str(path.relative_to(ROOT))] = {
            "module": module,
            "imports": imports,
            "functions": functions,
        }

    known = set(function_index)
    edges = []
    unresolved = []
    for relative, payload in modules.items():
        if "functions" not in payload:
            continue
        imports = payload["imports"]
        for fn in payload["functions"]:
            for call in fn["calls"]:
                name = str(call["name"])
                head, dot, tail = name.partition(".")
                candidates = [name, f"{payload['module']}.{name}"]
                class_scope = fn.get("class")
                if class_scope and head in {"self", "cls"} and dot:
                    candidates.append(f"{class_scope}.{tail}")
                elif class_scope and not dot:
                    candidates.append(f"{class_scope}.{name}")
                if head in imports:
                    candidates.append(
                        f"{imports[head]}.{tail}" if dot else imports[head]
                    )
                receiver_type = resolve_receiver_type(
                    call.get("receiver"),
                    fn.get("parameter_types", {}),
                    class_attribute_types,
                )
                if receiver_type:
                    method_name = name.rsplit(".", 1)[-1]
                    candidates.append(f"{receiver_type}.{method_name}")
                target = next(
                    (candidate for candidate in candidates if candidate in known), None
                )
                target_kind = "function"
                if target is None:
                    target = next(
                        (
                            f"{candidate}.__init__"
                            for candidate in candidates
                            if candidate in class_index
                            and f"{candidate}.__init__" in known
                        ),
                        None,
                    )
                    if target is not None:
                        target_kind = "class_constructor"
                record = {
                    "source": fn["name"],
                    "line": call["line"],
                    "call": name,
                    "receiver": call.get("receiver"),
                    "dynamic_dispatch_candidate": call.get(
                        "dynamic_dispatch_candidate", False
                    ),
                }
                if target:
                    edges.append(
                        {**record, "target": target, "target_kind": target_kind}
                    )
                elif name:
                    unresolved.append(record)

    external_markers = IO_MARKERS
    builtin_names = set(dir(builtins))
    external_call_candidates = [
        item
        for item in unresolved
        if str(item["call"]).rsplit(".", 1)[-1] not in builtin_names
        and any(marker in str(item["call"]).lower() for marker in external_markers)
    ]
    edges_by_source: dict[str, set[str]] = defaultdict(set)
    for edge in edges:
        edges_by_source[str(edge["source"])].add(str(edge["target"]))
    optional_roots = [root for root in OPTIONAL_RUNTIME_ROOTS if root in known]
    requested_roots = [*DEFAULT_ROOTS, *optional_roots]
    present_roots = [root for root in requested_roots if root in known]

    def reachable_from(root: str) -> set[str]:
        found: set[str] = set()
        pending = deque([root])
        while pending:
            current = pending.popleft()
            if current in found:
                continue
            found.add(current)
            pending.extend(edges_by_source.get(current, ()))
        return found

    reachable_by_root = {root: reachable_from(root) for root in present_roots}
    reachable: set[str] = (
        set().union(*reachable_by_root.values()) if reachable_by_root else set()
    )
    reachable_unresolved_calls = [
        item for item in unresolved if item["source"] in reachable
    ]
    reachable_external_call_candidates = [
        item for item in external_call_candidates if item["source"] in reachable
    ]
    reachable_resource_sites = [
        resource
        for module in modules.values()
        for function in module.get("functions", [])
        if function.get("name") in reachable
        for resource in function.get("resource_sites", [])
    ]
    resolved_call_sites = {
        (str(edge["source"]), int(edge["line"]), str(edge["call"])) for edge in edges
    }
    dynamic_dispatch_candidates = [
        {
            "source": fn["name"],
            "line": call["line"],
            "call": call["name"],
            "receiver": call.get("receiver"),
            "reason": (
                "instance_or_class_attribute_call"
                if call.get("receiver") in {"self", "cls"}
                else "call_result_invocation"
            ),
            "statically_resolved": (
                str(fn["name"]),
                int(call["line"]),
                str(call["name"]),
            )
            in resolved_call_sites,
        }
        for module in modules.values()
        for fn in module.get("functions", [])
        for call in fn.get("calls", [])
        if call.get("dynamic_dispatch_candidate")
    ]

    reachable_dynamic_dispatch_candidates = [
        item for item in dynamic_dispatch_candidates if item["source"] in reachable
    ]

    exception_names = {
        "ArithmeticError",
        "AssertionError",
        "AttributeError",
        "IndexError",
        "KeyError",
        "RuntimeError",
        "SystemExit",
        "TimeoutError",
        "TypeError",
        "ValueError",
    }
    container_methods = {
        "add",
        "append",
        "clear",
        "copy",
        "difference",
        "discard",
        "extend",
        "get",
        "intersection",
        "issubset",
        "issuperset",
        "isdisjoint",
        "items",
        "keys",
        "lower",
        "pop",
        "remove",
        "setdefault",
        "startswith",
        "strip",
        "union",
        "update",
        "upper",
        "values",
    }
    async_scheduling_methods = {
        "create_task",
        "gather",
        "get_running_loop",
        "sleep",
        "to_thread",
        "wait",
        "wait_for",
        "shield",
        "slot",
    }
    database_methods = {
        "commit",
        "connect",
        "execute",
        "executemany",
        "executescript",
        "insert",
    }
    filesystem_methods = {
        "exists",
        "expanduser",
        "glob",
        "is_dir",
        "is_file",
        "mkdir",
        "read_bytes",
        "read_text",
        "resolve",
        "write_bytes",
        "write_text",
    }
    stdlib_value_methods = {
        "astimezone",
        "endswith",
        "hexdigest",
        "is_absolute",
        "isalnum",
        "isascii",
        "isdecimal",
        "isdigit",
        "isoformat",
        "join",
        "lstrip",
        "partition",
        "replace",
        "rstrip",
        "split",
        "splitlines",
        "total_seconds",
    }
    lifecycle_methods = {
        "add_handler",
        "add_signal_handler",
        "callback",
        "cancel",
        "close",
        "done",
        "initialize",
        "pop_all",
        "register_modules",
        "request_stop",
        "restore",
        "run_forever",
        "set_name",
        "set_startup_ready",
        "shutdown",
        "start",
        "stop",
    }
    database_lifecycle_methods = {
        "ensure_schema",
        "get_recent_klines",
        "persist_trade",
        "resubscribe_restored_positions",
    }

    def classify_unresolved(item: dict[str, object]) -> dict[str, object]:
        call = str(item["call"])
        lower = call.lower()
        tail = call.rsplit(".", 1)[-1]
        receiver = str(item.get("receiver") or "").lower()
        classes = []
        if any(_matches_marker(call, marker) for marker in SERIAL_MARKERS) or tail in {
            "model_dump",
            "to_dict",
            "from_dict",
        }:
            classes.append("serialization_candidate")
        if any(_matches_marker(call, marker) for marker in LOG_MARKERS):
            classes.append("logging_candidate")
        if any(_matches_marker(call, marker) for marker in LOCK_MARKERS) or (
            tail in {"get", "put", "task_done", "join"}
            and any(token in receiver for token in ("queue", "channel", "buffer"))
        ):
            classes.append("queue_or_synchronization_candidate")
        if (
            call.startswith(("asyncio.", "threading."))
            and tail in async_scheduling_methods
        ):
            classes.append("async_scheduling_candidate")
        if call.startswith(("os.getenv", "os.environ")) or tail == "load_dotenv":
            classes.append("configuration_lookup_candidate")
        if call.startswith(("datetime.", "time.")) or tail in {
            "monotonic",
            "perf_counter",
            "time",
            "timedelta",
        }:
            classes.append("clock_or_time_candidate")
        if (
            tail in {"RLock", "Lock", "locking", "flock", "acquire", "release"}
            or "threading." in lower
            or "fcntl." in lower
            or "msvcrt." in lower
        ):
            classes.append("queue_or_synchronization_candidate")
        if call.startswith(("inspect.", "re.")):
            classes.append("reflection_or_regex_compute_candidate")
        if call.startswith(("glob.", "pathlib.")) or tail in {
            "fileno",
            "seek",
            "tell",
        }:
            classes.append("filesystem_io_candidate")
        if call.startswith(("os.cpu_count", "os.sched_getaffinity")):
            classes.append("runtime_resource_introspection_candidate")
        if tail in lifecycle_methods:
            classes.append("lifecycle_or_task_control_candidate")
        if tail in database_lifecycle_methods or any(
            token in receiver
            for token in ("market_repo", "journal_repo", "postgres_journal")
        ):
            classes.append("database_lifecycle_or_state_io_candidate")
        if tail in stdlib_value_methods:
            classes.append("stdlib_value_or_format_operation")
        if tail in {
            "deepcopy",
            "fromkeys",
            "hexdigest",
            "sha256",
            "default_rng",
            "isfinite",
            "is_finite",
            "uniform",
            "normal",
        }:
            classes.append("builtin_or_stdlib_compute_candidate")
        if tail in {"__setattr__", "setattr"}:
            classes.append("in_memory_object_mutation_candidate")
        if tail in {"setlevel", "setformatter", "addhandler"}:
            classes.append("logging_candidate")
        if tail == "push_async_callback" or tail == "on_subscription_change":
            classes.append("lifecycle_registration_candidate")
        if (
            "sqlite" in lower
            or "clickhouse" in lower
            or any(
                token in receiver
                for token in ("_conn", "connection", "cursor", "database")
            )
            or tail in database_methods
        ):
            classes.append("database_io_candidate")
        if any(
            token in lower
            for token in (
                "redis",
                "xadd",
                "xread",
                "xack",
                "websocket",
                "exchange.",
                "http",
            )
        ) or any(
            token in receiver
            for token in ("redis", "websocket", "exchange", "http_client")
        ):
            classes.append("network_or_cache_io_candidate")
        if call.startswith("components.") or call.startswith("module."):
            classes.append("injected_component_call")
        if any(
            _matches_marker(call, marker)
            for marker in ("publish", "send", "recv", "xadd", "xread", "xack")
        ):
            classes.append("message_bus_io_candidate")
        if tail == "request" and any(
            token in receiver for token in ("client", "session", "http")
        ):
            classes.append("network_or_cache_io_candidate")
        if (
            call.startswith(("pathlib.", "Path."))
            or tail in filesystem_methods
            or tail == "Path"
        ):
            classes.append("filesystem_io_candidate")
        if tail in exception_names:
            classes.append("exception_or_control_flow_candidate")
        elif tail in builtin_names:
            if tail in {"open", "input"}:
                classes.append("filesystem_io_candidate")
            else:
                classes.append("builtin_compute_candidate")
        elif tail in container_methods and not any(
            token in receiver
            for token in (
                "redis",
                "client",
                "exchange",
                "http",
                "connection",
                "cursor",
                "database",
                "_conn",
            )
        ):
            classes.append("in_memory_container_or_value_operation")
        elif tail in {"Path", "deque", "OrderedDict", "defaultdict", "Counter"}:
            classes.append("in_memory_container_or_value_operation")
        elif receiver.endswith(("rng", "_rng")) or receiver in {"math", "numpy", "np"}:
            classes.append("numerical_compute_candidate")
        elif not classes and any(
            _matches_marker(call, marker) for marker in IO_MARKERS
        ):
            classes.append("io_or_network_candidate")
        if item.get("dynamic_dispatch_candidate"):
            classes.append("dynamic_dispatch_candidate")
        if not classes and receiver:
            classes.append("object_or_injected_method_requires_source_review")
        elif not classes and tail[:1].isupper():
            classes.append("type_constructor_or_factory_candidate")
        elif not classes:
            classes.append("unresolved_callable_requires_source_review")
        return {
            **item,
            "operation_classes": sorted(set(classes)),
            "classification_confidence": "name_heuristic_requires_source_review",
        }

    reachable_unresolved_classified = [
        classify_unresolved(item) for item in reachable_unresolved_calls
    ]
    unresolved_by_root = {
        root: [
            classify_unresolved(item)
            for item in unresolved
            if item["source"] in functions
        ]
        for root, functions in reachable_by_root.items()
    }

    return {
        "schema_version": 1,
        "scope": paths,
        "limitations": [
            "AST direct-call analysis cannot resolve dynamic dispatch, decorators, dependency injection or runtime monkey-patching.",
            "The production root set includes optional lifecycle functions when present; optional roots absent from a narrow test scope are not reported as missing.",
            "Marker-based I/O classifications are review candidates, not proof that a call performs I/O.",
            "Unresolved calls must be reviewed; absence from this graph is not proof of absence from a runtime path.",
        ],
        "modules": modules,
        "class_index": class_index,
        "direct_edges": edges,
        "unresolved_calls": unresolved,
        "reachable_unresolved_calls": reachable_unresolved_classified,
        "reachable_unresolved_calls_by_root": unresolved_by_root,
        "external_call_candidates": external_call_candidates,
        "dynamic_dispatch_candidates": dynamic_dispatch_candidates,
        "root_reachability": {
            "requested_roots": requested_roots,
            "resolved_roots": present_roots,
            "missing_roots": [root for root in DEFAULT_ROOTS if root not in known],
            "reachable_function_count": len(reachable),
            "reachable_functions": sorted(reachable),
            "by_root": {
                root: {
                    "reachable_function_count": len(functions),
                    "reachable_functions": sorted(functions),
                }
                for root, functions in reachable_by_root.items()
            },
        },
        "summary": {
            "modules": len(modules),
            "functions": sum(len(m.get("functions", [])) for m in modules.values()),
            "await_sites": sum(
                len(f.get("await_lines", []))
                for m in modules.values()
                for f in m.get("functions", [])
            ),
            "operation_candidates": sum(
                len(f.get("operations", []))
                for m in modules.values()
                for f in m.get("functions", [])
            ),
            "resource_sites": sum(
                len(f.get("resource_sites", []))
                for m in modules.values()
                for f in m.get("functions", [])
            ),
            "direct_edges": len(edges),
            "unresolved_calls": len(unresolved),
            "external_call_candidates": len(external_call_candidates),
            "dynamic_dispatch_candidates": len(dynamic_dispatch_candidates),
            "reachable_unresolved_calls": len(reachable_unresolved_calls),
            "reachable_unresolved_classified_calls": len(
                reachable_unresolved_classified
            ),
            "unresolved_resource_capacities": sum(
                1
                for module in modules.values()
                for function in module.get("functions", [])
                for resource in function.get("resource_sites", [])
                if resource.get("capacity_source", "").startswith("unresolved")
                or resource.get("capacity_source") == "dynamic_expression"
            ),
            "root_reachable_functions": len(reachable),
            "root_reachable_unresolved_calls": len(reachable_unresolved_calls),
            "root_reachable_external_call_candidates": len(
                reachable_external_call_candidates
            ),
            "root_reachable_dynamic_dispatch_candidates": len(
                reachable_dynamic_dispatch_candidates
            ),
            "root_reachable_resource_sites": len(reachable_resource_sites),
            "root_reachable_unresolved_resource_capacities": sum(
                1
                for resource in reachable_resource_sites
                if resource.get("capacity_source", "").startswith("unresolved")
                or resource.get("capacity_source") == "dynamic_expression"
            ),
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--paths", nargs="+", default=list(DEFAULT_PATHS))
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = collect(args.paths)
    rendered = json.dumps(report, indent=2, sort_keys=True)
    if args.output:
        args.output.write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
