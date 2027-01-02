"""Regression tests for loopback-only local database port publication."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.rebind_local_ci_databases_loopback import _container_args  # noqa: E402


def _sample_config(host_ip: str = "0.0.0.0", host_port: str = "15432") -> dict:
    return {
        "Name": "/aitos-local-pg",
        "Config": {
            "Image": "postgres:16-alpine",
            "Hostname": "test-host",
            "Entrypoint": ["docker-entrypoint.sh"],
            "Cmd": ["postgres"],
            "Labels": {"team": "aitos"},
        },
        "HostConfig": {
            "RestartPolicy": {"Name": "unless-stopped", "MaximumRetryCount": 0},
            "Memory": 805306368,
            "NanoCpus": 0,
            "Init": False,
            "PortBindings": {
                "5432/tcp": [{"HostIp": host_ip, "HostPort": host_port}],
                "9090/tcp": None,
            },
        },
        "NetworkSettings": {
            "Networks": {"aitos-audit_default": {"Aliases": None}},
            "Ports": {
                "5432/tcp": [{"HostIp": host_ip, "HostPort": host_port}],
            },
        },
        "Mounts": [
            {
                "Type": "bind",
                "Name": None,
                "Source": "/home/aitos/aitos-local-pg-data",
                "Destination": "/var/lib/postgresql/data",
                "RW": True,
            }
        ],
    }


def test_container_args_rebinds_wildcard_port_to_loopback():
    args = _container_args(_sample_config(), "/tmp/test.env")
    ports = [args[i + 1] for i, token in enumerate(args) if token == "-p"]
    assert ports == ["127.0.0.1:15432:5432"]
    assert "--env-file" in args
    assert args[args.index("--env-file") + 1] == "/tmp/test.env"
    assert "--image" not in args
    assert args[args.index("--entrypoint") + 1] == "docker-entrypoint.sh"
    assert args[-2:] == ["postgres:16-alpine", "postgres"]


def test_container_args_preserves_volumes_network_and_limits():
    args = _container_args(_sample_config(), "/tmp/test.env")
    assert "--network" in args
    assert args[args.index("--network") + 1] == "aitos-audit_default"
    assert "--mount" in args
    assert "source=/home/aitos/aitos-local-pg-data" in args[args.index("--mount") + 1]
    assert args[args.index("--memory") + 1] == "805306368"
    assert args[args.index("--restart") + 1] == "unless-stopped"


def test_container_args_maps_ipv6_wildcard_to_ipv4_loopback():
    args = _container_args(_sample_config("::", "15432"), "/tmp/test.env")
    assert args[args.index("-p") + 1] == "127.0.0.1:15432:5432"


def test_container_args_marks_readonly_mounts_correctly():
    cfg = _sample_config()
    cfg["Mounts"][0]["RW"] = False
    args = _container_args(cfg, "/tmp/test.env")
    assert args[args.index("--mount") + 1].endswith(",readonly")
