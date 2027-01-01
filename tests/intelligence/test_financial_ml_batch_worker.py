import asyncio
from collections import deque

import pytest

from aitos.intelligence.scanner import OpportunityScanner


@pytest.mark.asyncio
async def test_financial_ml_worker_batches_before_acknowledging_events():
    scanner = OpportunityScanner.__new__(OpportunityScanner)
    scanner._financial_ml_queue = asyncio.Queue(maxsize=32)
    scanner._financial_ml_batch_max_size = 8
    scanner._financial_ml_batch_wait_seconds = 0.02
    scanner._financial_ml_batch_count = 0
    scanner._financial_ml_batch_sizes = deque(maxlen=32)
    scanner._financial_ml_batch_processing_ms = deque(maxlen=32)
    scanner._financial_ml_batch_queue_wait_ms = deque(maxlen=32)
    scanner._financial_ml_event_errors = 0
    processed_batches = []

    def process_batch(items):
        processed_batches.append(list(items))

    scanner._process_live_trade_analytics_batch = process_batch
    worker = asyncio.create_task(scanner._run_financial_ml_batch_worker())
    futures = []
    try:
        for index in range(4):
            future = asyncio.get_running_loop().create_future()
            futures.append(future)
            await scanner._financial_ml_queue.put(
                ((f"SYM{index}USDT", index), future, asyncio.get_running_loop().time())
            )

        await asyncio.wait_for(asyncio.gather(*futures), timeout=2.0)
        await asyncio.wait_for(scanner._financial_ml_queue.join(), timeout=2.0)

        assert len(processed_batches) == 1
        assert len(processed_batches[0]) == 4
        assert scanner._financial_ml_batch_count == 1
        assert list(scanner._financial_ml_batch_sizes) == [4]
        assert scanner._financial_ml_event_errors == 0
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
