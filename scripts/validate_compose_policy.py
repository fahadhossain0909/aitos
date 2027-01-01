"""Validate security-critical invariants in the fully merged Docker Compose model.

Run after `docker compose config --format json`; checking source YAML alone is
insufficient because Compose replaces command arrays across override files.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path
from typing import Any


def _option(command: list[str], name: str) -> str | None:
    try:
        return command[command.index(name) + 1]
    except (ValueError, IndexError):
        return None


DATABASE_PORTS = frozenset({5432, 6379, 7474, 7687, 8123, 9000, 15432})
LOOPBACK_HOST_IPS = frozenset({"127.0.0.1", "::1", "localhost"})


def _validate_database_port_bindings(
    services: dict[str, Any], errors: list[str]
) -> None:
    """Database ports may only be published on loopback host interfaces."""
    for service_name, service in services.items():
        if not isinstance(service, dict):
            continue
        for port in service.get("ports") or ():
            if isinstance(port, dict):
                published = str(port.get("published", ""))
                host_ip = str(port.get("host_ip", ""))
            elif isinstance(port, str):
                parts = port.split(":")
                published = parts[-2] if len(parts) >= 2 else ""
                host_ip = parts[0] if len(parts) == 3 else ""
            else:
                continue
            if published.isdigit() and int(published) in DATABASE_PORTS:
                if host_ip not in LOOPBACK_HOST_IPS:
                    errors.append(
                        f"{service_name} publishes database port {published} on "
                        f"non-loopback host_ip={host_ip or '<all interfaces>'!r}; "
                        "bind to 127.0.0.1."
                    )


def validate(config: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    services = config.get("services", {})
    _validate_database_port_bindings(services, errors)
    redis = services.get("redis")
    if not isinstance(redis, dict):
        return ["Compose model is missing the redis service."]

    command = redis.get("command")
    if not isinstance(command, list):
        return ["Redis command must be a normalized argument list."]

    entrypoint = redis.get("entrypoint")
    if entrypoint == ["/bin/sh", "-ec"]:
        # The password is written to a mode-0600 runtime config file so it is
        # not exposed in redis-server argv or Compose's normalized command.
        shell_command = "\n".join(str(part) for part in command)
        required_directives = (
            "'appendonly yes'",
            "'appendfsync everysec'",
            "'maxmemory-policy noeviction'",
            "printf 'maxmemory %s",
            "printf 'requirepass %s",
            "printenv REDIS_PASSWORD",
            "chmod 600 /tmp/redis.conf",
            "exec redis-server /tmp/redis.conf",
        )
        for directive in required_directives:
            if directive not in shell_command:
                errors.append(
                    f"Redis protected config startup is missing {directive!r}."
                )
        if "--requirepass" in shell_command:
            errors.append(
                "Redis password must not be passed as a process argument."
            )
        if not re.search(
            r'printf \'maxmemory %s\\n\' "[1-9][0-9]*(?:\\.[0-9]+)?(?:kb|mb|gb)"',
            shell_command,
            re.IGNORECASE,
        ):
            errors.append("Redis maxmemory must be explicitly bounded and non-zero.")
    else:
        # Backwards-compatible validation for legacy explicit argv configuration.
        required = {
            "--appendonly": "yes",
            "--appendfsync": "everysec",
            "--maxmemory-policy": "noeviction",
        }
        for flag, expected in required.items():
            actual = _option(command, flag)
            if actual != expected:
                errors.append(f"Redis {flag} must be {expected!r}; got {actual!r}.")

        maxmemory = _option(command, "--maxmemory")
        if not maxmemory or maxmemory in {"0", "0b", "0kb", "0mb", "0gb"}:
            errors.append("Redis maxmemory must be explicitly bounded and non-zero.")

        password = _option(command, "--requirepass")
        if not password:
            errors.append("Redis must have a non-empty --requirepass argument.")

    redis_environment = redis.get("environment", {})
    redis_password = (
        redis_environment.get("REDIS_PASSWORD")
        if isinstance(redis_environment, dict)
        else None
    )
    if not isinstance(redis_password, str) or not redis_password.strip():
        errors.append("Redis must receive a non-empty REDIS_PASSWORD environment value.")

    maintenance = services.get("aitos-storage-maintenance", {})
    environment = maintenance.get("environment", {})
    minimum_free = str(environment.get("DATA_DISK_MIN_FREE_GB", ""))
    if minimum_free != "2.5":
        errors.append(
            "DATA_DISK_MIN_FREE_GB must remain 2.5 GB; "
            f"the merged Compose model contains {minimum_free!r}."
        )

    paper = services.get("aitos-paper", {})
    paper_environment = paper.get("environment", {}) if isinstance(paper, dict) else {}
    paper_redis_password = (
        paper_environment.get("REDIS_PASSWORD")
        if isinstance(paper_environment, dict)
        else None
    )
    if not isinstance(paper_redis_password, str) or not paper_redis_password.strip():
        errors.append(
            "Paper must receive a non-empty REDIS_PASSWORD environment value."
        )

    live = services.get("aitos-live", {})
    if paper and live:
        paper_image = paper.get("image")
        live_image = live.get("image")
        if not paper_image or paper_image != live_image:
            errors.append(
                "Paper and Live must resolve to the exact same runtime image reference."
            )
        if os.getenv("AITOS_REQUIRE_DIGEST_IMAGES", "").strip().lower() == "true":
            if not isinstance(paper_image, str) or not re.search(
                r"@sha256:[0-9a-f]{64}$", paper_image
            ):
                errors.append(
                    "Production Paper/Live runtime image must be pinned by sha256 digest."
                )

        # Every AITOS Python service in the deployment must use the same
        # immutable artifact. A tag-only worker can otherwise drift from the
        # Paper image even when the primary runtime is digest-pinned.
        runtime_services = (
            "redis-stream-archive",
            "aitos-learning",
            "aitos-world-intelligence",
            "aitos-capital-intelligence",
            "aitos-backtest",
            "aitos-storage-maintenance",
        )
        for service_name in runtime_services:
            service = services.get(service_name)
            if not isinstance(service, dict):
                continue
            image = service.get("image")
            if not image or image != paper_image:
                errors.append(
                    f"{service_name} must use the same immutable runtime image as Paper."
                )
        paper_mounts = paper.get("volumes", [])
        if any(
            isinstance(mount, dict)
            and mount.get("target") == "/app"
            or isinstance(mount, str)
            and (":/app:" in mount or mount.endswith(":/app"))
            for mount in paper_mounts
        ):
            errors.append(
                "Paper must not bind-mount source over /app; validate the built image."
            )

    return errors


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("config", type=Path)
    args = parser.parse_args()
    try:
        config = json.loads(args.config.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"Unable to read normalized Compose JSON: {exc}", file=sys.stderr)
        return 2

    errors = validate(config)
    if errors:
        for error in errors:
            print(f"COMPOSE POLICY FAIL: {error}", file=sys.stderr)
        return 1

    print(
        "Compose security policy passed (Redis, storage threshold, paper/live parity)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
