import xml.etree.ElementTree as ET
from pathlib import Path


def test_clickhouse_profile_bounds_durable_async_insert_latency():
    config_path = Path("docker/clickhouse/users.d/aitos.xml")
    root = ET.parse(config_path).getroot()
    profile = root.find("./profiles/default")
    assert profile is not None

    settings = {
        child.tag: child.text
        for child in profile
        if child.tag.startswith("async_insert") or child.tag == "wait_for_async_insert"
    }

    assert settings["async_insert"] == "1"
    assert settings["wait_for_async_insert"] == "1"
    assert settings["async_insert_use_adaptive_busy_timeout"] == "1"
    assert settings["async_insert_busy_timeout_ms"] == "20"
    assert settings["async_insert_busy_timeout_min_ms"] == "10"
    assert settings["async_insert_busy_timeout_max_ms"] == "20"
