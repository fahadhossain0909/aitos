from scripts import audit_latency_callgraph as audit


def test_callgraph_resolves_class_methods_and_reaches_paper_and_live_roots(
    tmp_path, monkeypatch
):
    (tmp_path / "run_paper_trading.py").write_text(
        """
class Worker:
    async def run(self):
        await self.flush()

    async def flush(self):
        return None

async def main():
    await Worker().run()
""",
        encoding="utf-8",
    )
    (tmp_path / "run_live_trading.py").write_text(
        "async def main():\\n    return None\\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["run_paper_trading.py", "run_live_trading.py"])

    assert any(
        edge["source"] == "run_paper_trading.Worker.run"
        and edge["target"] == "run_paper_trading.Worker.flush"
        for edge in report["direct_edges"]
    )
    reachable = set(report["root_reachability"]["reachable_functions"])
    assert {
        "run_paper_trading.main",
        "run_paper_trading.Worker.run",
        "run_paper_trading.Worker.flush",
        "run_live_trading.main",
    } <= reachable
    assert report["root_reachability"]["missing_roots"] == []
    assert report["summary"]["external_call_candidates"] >= 0


def test_callgraph_resolves_class_constructor_edges(tmp_path, monkeypatch):
    (tmp_path / "fixture.py").write_text(
        "class Worker:\\n"
        "    def __init__(self):\\n"
        "        self.process()\\n"
        "    def process(self):\\n"
        "        return None\\n"
        "def start():\\n"
        "    Worker()\\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["fixture.py"])

    constructor = next(
        edge
        for edge in report["direct_edges"]
        if edge["source"] == "fixture.start" and edge["call"] == "Worker"
    )
    method = next(
        edge
        for edge in report["direct_edges"]
        if edge["source"] == "fixture.Worker.__init__"
        and edge["call"] == "self.process"
    )

    assert constructor["target"] == "fixture.Worker.__init__"
    assert constructor["target_kind"] == "class_constructor"
    assert method["target"] == "fixture.Worker.process"
    assert method["target_kind"] == "function"
    assert report["class_index"] == {"fixture.Worker": "fixture.py"}


def test_callgraph_inventories_queue_and_synchronization_capacities(
    tmp_path, monkeypatch
):
    (tmp_path / "fixture.py").write_text(
        "import asyncio\\n"
        "async def start():\\n"
        "    queue = asyncio.Queue(maxsize=64)\\n"
        "    semaphore = asyncio.Semaphore(4)\\n"
        "    lock = asyncio.Lock()\\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["fixture.py"])
    resources = report["modules"]["fixture.py"]["functions"][0]["resource_sites"]

    assert resources == [
        {
            "name": "asyncio.Queue",
            "line": 3,
            "kind": "queue",
            "capacity_expression": "64",
            "capacity_value": 64,
            "capacity_source": "literal",
        },
        {
            "name": "asyncio.Semaphore",
            "line": 4,
            "kind": "semaphore",
            "capacity_expression": "4",
            "capacity_value": 4,
            "capacity_source": "literal",
        },
        {
            "name": "asyncio.Lock",
            "line": 5,
            "kind": "lock",
            "capacity_expression": None,
            "capacity_value": None,
            "capacity_source": "unbounded_or_default",
        },
    ]
    assert report["summary"]["resource_sites"] == 3


def test_callgraph_resolves_module_constant_queue_capacity(tmp_path, monkeypatch):
    (tmp_path / "fixture.py").write_text(
        "import asyncio\\n"
        "QUEUE_LIMIT = 32\\n"
        "async def start():\\n"
        "    queue = asyncio.Queue(maxsize=QUEUE_LIMIT)\\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["fixture.py"])
    resources = report["modules"]["fixture.py"]["functions"][0]["resource_sites"]

    assert resources[0]["capacity_expression"] == "QUEUE_LIMIT"
    assert resources[0]["capacity_value"] == 32
    assert resources[0]["capacity_source"] == "module_constant"


def test_callgraph_includes_optional_application_lifecycle_roots(tmp_path, monkeypatch):
    (tmp_path / "run_paper_trading.py").write_text(
        "async def main():\\n    return None\\n", encoding="utf-8"
    )
    (tmp_path / "run_live_trading.py").write_text(
        "async def main():\\n    return None\\n", encoding="utf-8"
    )
    app = tmp_path / "aitos"
    app.mkdir()
    (app / "app.py").write_text(
        "async def build_system():\\n"
        "    await initialize_all()\\n"
        "async def initialize_all():\\n"
        "    await run_scan_and_trade_cycle()\\n"
        "async def run_scan_and_trade_cycle():\\n"
        "    await shutdown_all()\\n"
        "async def shutdown_all():\\n"
        "    return None\\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["run_paper_trading.py", "run_live_trading.py", "aitos"])

    roots = report["root_reachability"]
    assert {
        "aitos.app.build_system",
        "aitos.app.initialize_all",
        "aitos.app.run_scan_and_trade_cycle",
        "aitos.app.shutdown_all",
    } <= set(roots["requested_roots"])
    assert roots["missing_roots"] == []
    assert {
        "aitos.app.build_system",
        "aitos.app.initialize_all",
        "aitos.app.run_scan_and_trade_cycle",
        "aitos.app.shutdown_all",
    } <= set(roots["reachable_functions"])


def test_callgraph_resolves_instance_derived_queue_capacity(tmp_path, monkeypatch):
    (tmp_path / "fixture.py").write_text(
        "import asyncio\\n"
        "class Worker:\\n"
        "    def __init__(self):\\n"
        "        self.queue_limit = 128\\n"
        "    async def start(self):\\n"
        "        queue = asyncio.Queue(maxsize=self.queue_limit)\\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["fixture.py"])
    worker = next(
        fn
        for fn in report["modules"]["fixture.py"]["functions"]
        if fn["name"] == "fixture.Worker.start"
    )
    resource = worker["resource_sites"][0]

    assert resource["capacity_expression"] == "self.queue_limit"
    assert resource["capacity_value"] == 128
    assert resource["capacity_source"] == "instance_attribute"


def test_callgraph_marks_dynamic_instance_capacity_as_unresolved(tmp_path, monkeypatch):
    (tmp_path / "fixture.py").write_text(
        "import asyncio\\n"
        "class Worker:\\n"
        "    def __init__(self, config):\\n"
        "        self.queue_limit = config.queue_limit\\n"
        "    async def start(self):\\n"
        "        queue = asyncio.Queue(maxsize=self.queue_limit)\\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["fixture.py"])
    worker = next(
        fn
        for fn in report["modules"]["fixture.py"]["functions"]
        if fn["name"] == "fixture.Worker.start"
    )
    resource = worker["resource_sites"][0]

    assert resource["capacity_expression"] == "self.queue_limit"
    assert resource["capacity_value"] is None
    assert resource["capacity_source"] == "unresolved_instance_attribute"


def test_callgraph_reports_unresolved_instance_dispatch_candidates(
    tmp_path, monkeypatch
):
    (tmp_path / "fixture.py").write_text(
        "class Worker:\\n"
        "    async def start(self, event):\\n"
        "        await self.handler(event)\\n"
        "        await self.resolve_handler()(event)\\n"
        "        await self.target(event)\\n"
        "    async def target(self, event):\\n"
        "        return event\\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["fixture.py"])

    candidates = report["dynamic_dispatch_candidates"]
    assert len(candidates) == 4
    assert {item["reason"] for item in candidates} == {
        "instance_or_class_attribute_call",
        "call_result_invocation",
    }
    assert report["summary"]["dynamic_dispatch_candidates"] == 4
    assert any(item["statically_resolved"] for item in candidates)
    assert any(not item["statically_resolved"] for item in candidates)


def test_callgraph_resolves_arithmetic_module_capacity_expressions(
    tmp_path, monkeypatch
):
    (tmp_path / "fixture.py").write_text(
        "import asyncio\\n"
        "BASE_CAPACITY = 32\\n"
        "QUEUE_LIMIT = BASE_CAPACITY * 2 + 16\\n"
        "async def start():\\n"
        "    queue = asyncio.Queue(maxsize=QUEUE_LIMIT)\\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["fixture.py"])
    resource = report["modules"]["fixture.py"]["functions"][0]["resource_sites"][0]

    assert resource["capacity_expression"] == "QUEUE_LIMIT"
    assert resource["capacity_value"] == 80
    assert resource["capacity_source"] == "module_constant"


def test_callgraph_resolves_arithmetic_instance_capacity_expressions(
    tmp_path, monkeypatch
):
    (tmp_path / "fixture.py").write_text(
        "import asyncio\\n"
        "class Worker:\\n"
        "    def __init__(self):\\n"
        "        self.queue_limit = 64 * 2\\n"
        "    async def start(self):\\n"
        "        queue = asyncio.Queue(maxsize=self.queue_limit)\\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["fixture.py"])
    worker = next(
        fn
        for fn in report["modules"]["fixture.py"]["functions"]
        if fn["name"] == "fixture.Worker.start"
    )
    resource = worker["resource_sites"][0]

    assert resource["capacity_value"] == 128
    assert resource["capacity_source"] == "instance_attribute"


def test_callgraph_reports_root_reachable_unresolved_and_dynamic_calls(
    tmp_path, monkeypatch
):
    (tmp_path / "run_paper_trading.py").write_text(
        "class Worker:\\n"
        "    def __init__(self):\\n"
        "        return None\\n"
        "    async def run(self):\\n"
        "        await self.injected_handler()\\n"
        "        await self.local_handler()\\n"
        "    async def local_handler(self):\\n"
        "        return None\\n"
        "async def main():\\n"
        "    await Worker().run()\\n",
        encoding="utf-8",
    )
    (tmp_path / "run_live_trading.py").write_text(
        "async def main():\\n" "    await missing_live_dependency()\\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["run_paper_trading.py", "run_live_trading.py"])
    summary = report["summary"]
    roots = report["root_reachability"]

    assert summary["root_reachable_functions"] >= 4
    assert summary["root_reachable_unresolved_calls"] == 2
    assert summary["root_reachable_dynamic_dispatch_candidates"] == 2
    assert roots["by_root"]["run_paper_trading.main"]["reachable_function_count"] >= 3
    assert roots["by_root"]["run_live_trading.main"]["reachable_function_count"] == 1


def test_callgraph_classifies_unresolved_calls_per_paper_and_live_root(
    tmp_path, monkeypatch
):
    (tmp_path / "run_paper_trading.py").write_text(
        "class Worker:\\n"
        "    async def dispatch(self):\\n"
        "        await self.handler()\\n"
        "async def main(client):\\n"
        "    await Worker().dispatch()\\n"
        "    await client.execute()\\n",
        encoding="utf-8",
    )
    (tmp_path / "run_live_trading.py").write_text(
        "async def main(codec, sink):\n"
        "    codec.dumps({})\n"
        "    sink.write(b'x')\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["run_paper_trading.py", "run_live_trading.py"])
    by_root = report["reachable_unresolved_calls_by_root"]
    paper_classes = {
        category
        for call in by_root["run_paper_trading.main"]
        for category in call["operation_classes"]
    }
    live_classes = {
        category
        for call in by_root["run_live_trading.main"]
        for category in call["operation_classes"]
    }

    assert "dynamic_dispatch_candidate" in paper_classes
    assert "io_or_network_candidate" in paper_classes
    assert "serialization_candidate" in live_classes
    assert "io_or_network_candidate" in live_classes
    assert all(
        call["classification_confidence"] == "name_heuristic_requires_source_review"
        for calls in by_root.values()
        for call in calls
    )
    assert report["summary"]["reachable_unresolved_classified_calls"] == sum(
        len(calls) for calls in by_root.values()
    )


def test_callgraph_classifies_builtin_container_database_clock_and_file_calls(
    tmp_path, monkeypatch
):
    (tmp_path / "run_paper_trading.py").write_text(
        "import asyncio\n"
        "from datetime import datetime\n"
        "from pathlib import Path\n"
        "async def main(cfg, db):\n"
        "    min([1, 2])\n"
        "    cfg.get('limit')\n"
        "    request.get('symbol')\n"
        "    selected.values()\n"
        "    db.execute('select 1')\n"
        "    await asyncio.sleep(0)\n"
        "    path = Path('audit.txt')\n"
        "    path.write_text('ok')\n"
        "    datetime.now()\n",
        encoding="utf-8",
    )
    (tmp_path / "run_live_trading.py").write_text(
        "async def main():\n    return None\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["run_paper_trading.py", "run_live_trading.py"])
    calls = {
        call["call"]: set(call["operation_classes"])
        for call in report["reachable_unresolved_calls_by_root"][
            "run_paper_trading.main"
        ]
    }

    assert "builtin_compute_candidate" in calls["min"]
    assert "in_memory_container_or_value_operation" in calls["cfg.get"]
    assert "in_memory_container_or_value_operation" in calls["request.get"]
    assert "network_or_cache_io_candidate" not in calls["request.get"]
    assert "in_memory_container_or_value_operation" in calls["selected.values"]
    assert "io_or_network_candidate" not in calls["selected.values"]
    assert "database_io_candidate" in calls["db.execute"]
    assert "async_scheduling_candidate" in calls["asyncio.sleep"]
    assert "filesystem_io_candidate" in calls["path.write_text"]
    assert "clock_or_time_candidate" in calls["datetime.now"]


def test_callgraph_resolves_resource_capacity_from_constructor_parameter_default(
    tmp_path, monkeypatch
):
    (tmp_path / "run_paper_trading.py").write_text(
        "import asyncio\n"
        "class Collector:\n"
        "    def __init__(self, queue_capacity=17):\n"
        "        self.queue_capacity = queue_capacity\n"
        "        self.direct_queue = asyncio.Queue(maxsize=queue_capacity)\n"
        "    def start(self):\n"
        "        self.queue = asyncio.Queue(maxsize=self.queue_capacity)\n",
        encoding="utf-8",
    )
    (tmp_path / "run_live_trading.py").write_text(
        "async def main():\n    return None\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["run_paper_trading.py", "run_live_trading.py"])
    functions = report["modules"]["run_paper_trading.py"]["functions"]
    sites = [site for function in functions for site in function["resource_sites"]]
    queue_sites = [site for site in sites if site["kind"] == "queue"]

    assert len(queue_sites) == 2
    assert {
        (site["capacity_value"], site["capacity_source"]) for site in queue_sites
    } == {(17, "parameter_default"), (17, "instance_attribute")}


def test_callgraph_classifies_lifecycle_lock_filesystem_and_injected_calls(
    tmp_path, monkeypatch
):
    (tmp_path / "run_paper_trading.py").write_text(
        "import copy\n"
        "import glob\n"
        "import threading\n"
        "async def main(cleanup, service):\n"
        "    glob.glob('*.txt')\n"
        "    threading.RLock()\n"
        "    copy.deepcopy({'limit': 1})\n"
        "    cleanup.push_async_callback(lambda: None)\n"
        "    service.refresh()\n"
        "    RiskLimits()\n",
        encoding="utf-8",
    )
    (tmp_path / "run_live_trading.py").write_text(
        "async def main():\n    return None\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(audit, "ROOT", tmp_path)

    report = audit.collect(["run_paper_trading.py", "run_live_trading.py"])
    calls = {
        call["call"]: set(call["operation_classes"])
        for call in report["reachable_unresolved_calls_by_root"][
            "run_paper_trading.main"
        ]
    }

    assert "filesystem_io_candidate" in calls["glob.glob"]
    assert "queue_or_synchronization_candidate" in calls["threading.RLock"]
    assert "builtin_or_stdlib_compute_candidate" in calls["copy.deepcopy"]
    assert "lifecycle_registration_candidate" in calls["cleanup.push_async_callback"]
    assert (
        "object_or_injected_method_requires_source_review" in calls["service.refresh"]
    )
    assert "type_constructor_or_factory_candidate" in calls["RiskLimits"]


def test_scan_cycle_resolves_typed_injected_component_call_edges():
    report = audit.collect(["aitos"])
    root = "aitos.app.run_scan_and_trade_cycle"
    reachable = set(
        report["root_reachability"]["by_root"][root]["reachable_functions"]
    )

    assert (
        "aitos.intelligence.scanner.OpportunityScanner.iter_candidate_batches"
        in reachable
    )
    assert "aitos.risk.risk_engine.RiskEngine.assess" in reachable
    assert "aitos.trading.lifecycle.TradeLifecycle.submit_opportunity" in reachable

    dynamic_calls = {
        (item["source"], item["call"], item["statically_resolved"])
        for item in report["dynamic_dispatch_candidates"]
    }
    assert (
        root,
        "components.scanner.iter_candidate_batches",
        True,
    ) in dynamic_calls
