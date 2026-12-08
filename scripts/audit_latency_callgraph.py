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
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PATHS = (
    "aitos/exchange",
    "aitos/market_data",
    "aitos/eventbus",
    "aitos/intelligence",
    "aitos/trading",
    "aitos/execution",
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
    "get",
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
LOCK_MARKERS = ("lock", "semaphore", "condition", "event", "queue", "put", "get")
LOG_MARKERS = ("logger", "logging", "log")


def dotted(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        prefix = dotted(node.value)
        return f"{prefix}.{node.attr}" if prefix else node.attr
    if isinstance(node, ast.Call):
        return dotted(node.func)
    return ""


class FunctionScan(ast.NodeVisitor):
    def __init__(self, module: str, function: str) -> None:
        self.module = module
        self.function = function
        self.calls: list[dict[str, object]] = []
        self.awaits: list[int] = []
        self.operations: list[dict[str, object]] = []

    def visit_Await(self, node: ast.Await) -> None:
        self.awaits.append(node.lineno)
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        name = dotted(node.func)
        lower = name.lower()
        kinds = []
        if any(marker in lower for marker in IO_MARKERS):
            kinds.append("io_or_network_candidate")
        if any(marker in lower for marker in SERIAL_MARKERS):
            kinds.append("serialization_candidate")
        if any(marker in lower for marker in LOCK_MARKERS):
            kinds.append("queue_or_lock_candidate")
        if any(marker in lower for marker in LOG_MARKERS):
            kinds.append("logging_candidate")
        self.calls.append({"name": name, "line": node.lineno})
        if kinds:
            self.operations.append(
                {"name": name, "line": node.lineno, "classes": kinds}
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
        functions = []
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                qualified = f"{module}.{node.name}"
                scan = FunctionScan(module, qualified)
                for child in node.body:
                    scan.visit(child)
                functions.append(
                    {
                        "name": qualified,
                        "line": node.lineno,
                        "async": isinstance(node, ast.AsyncFunctionDef),
                        "await_lines": sorted(set(scan.awaits)),
                        "calls": scan.calls,
                        "operations": scan.operations,
                    }
                )
                function_index[qualified] = str(path.relative_to(ROOT))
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
                candidates = [name, f"{payload['module']}.{name}"]
                head, dot, tail = name.partition(".")
                if head in imports:
                    candidates.append(
                        f"{imports[head]}.{tail}" if dot else imports[head]
                    )
                target = next(
                    (candidate for candidate in candidates if candidate in known), None
                )
                record = {"source": fn["name"], "line": call["line"], "call": name}
                if target:
                    edges.append({**record, "target": target})
                elif name:
                    unresolved.append(record)

    return {
        "schema_version": 1,
        "scope": paths,
        "limitations": [
            "AST direct-call analysis cannot resolve dynamic dispatch, decorators, dependency injection or runtime monkey-patching.",
            "Marker-based I/O classifications are review candidates, not proof that a call performs I/O.",
            "Unresolved calls must be reviewed; absence from this graph is not proof of absence from a runtime path.",
        ],
        "modules": modules,
        "direct_edges": edges,
        "unresolved_calls": unresolved,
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
            "direct_edges": len(edges),
            "unresolved_calls": len(unresolved),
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
