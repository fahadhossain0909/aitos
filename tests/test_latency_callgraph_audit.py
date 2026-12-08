from pathlib import Path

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
