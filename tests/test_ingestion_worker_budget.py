from aitos.data.ingestion import _persistence_worker_configuration


def test_persistence_worker_budget_scales_in_flight_for_useful_batches():
    assert _persistence_worker_configuration(1) == (1, 16)
    assert _persistence_worker_configuration(2) == (2, 32)
    assert _persistence_worker_configuration(3) == (4, 64)
    assert _persistence_worker_configuration(4) == (5, 64)
    assert _persistence_worker_configuration(6) == (6, 64)
    assert _persistence_worker_configuration(8) == (6, 64)
