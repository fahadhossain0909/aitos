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
        "async def main():\n    return None\n",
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
        },
        {
            "name": "asyncio.Semaphore",
            "line": 4,
            "kind": "semaphore",
            "capacity_expression": "4",
            "capacity_value": 4,
        },
        {
            "name": "asyncio.Lock",
            "line": 5,
            "kind": "lock",
            "capacity_expression": None,
            "capacity_value": None,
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

    report = audit.collect(
        ["run_paper_trading.py", "run_live_trading.py", "aitos"]
    )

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
