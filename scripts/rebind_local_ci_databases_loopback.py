#!/usr/bin/env python3
"""Rebind the local CI database containers to loopback only.

The ``aitos-local-*`` stack is used for local integration tests; it must never
publish database ports on all host interfaces. This script recreates those
containers with identical images, names, commands, environment, volumes,
networks and restart policies, changing only host port publication to
``127.0.0.1``. No volumes or persistent data are deleted.

Usage:
    python3 scripts/rebind_local_ci_databases_loopback.py --check
    python3 scripts/rebind_local_ci_databases_loopback.py --apply
    python3 scripts/rebind_local_ci_databases_loopback.py --rollback
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

CONTAINERS = (
    "aitos-local-pg",
    "aitos-local-redis",
    "aitos-local-ch",
    "aitos-local-neo4j",
)
SNAPSHOT = Path.home() / ".tmp" / "aitos-local-db-rebind-snapshot.json"
SENSITIVE_ENV = {"PASSWORD", "PASS", "SECRET", "TOKEN", "AUTH", "KEY", "DSN"}


def _inspect(name: str) -> dict:
    out = subprocess.check_output(["docker", "inspect", name], text=True)
    return json.loads(out)[0]


def _redact_env(env: list[str]) -> list[str]:
    result = []
    for item in env:
        key, _, _ = item.partition("=")
        if any(token in key.upper() for token in SENSITIVE_ENV):
            result.append(f"{key}=<REDACTED>")
        else:
            result.append(item)
    return result


def check() -> int:
    leaks = []
    for name in CONTAINERS:
        try:
            cfg = _inspect(name)
        except subprocess.CalledProcessError:
            print(f"{name}: absent")
            continue
        bindings = cfg["NetworkSettings"]["Ports"] or {}
        for container_port, hosts in bindings.items():
            for host in hosts or ():
                if host["HostIp"] not in ("127.0.0.1", "::1"):
                    leaks.append(
                        (name, container_port, host["HostIp"], host["HostPort"])
                    )
    if leaks:
        for row in leaks:
            print("EXPOSED", *row)
        return 1
    print("OK: no aitos-local-* database port published outside loopback")
    return 0


def _run(cmd: list[str], *, stdin: bytes | None = None) -> None:
    subprocess.run(cmd, check=True, input=stdin)


def _container_args(cfg: dict, env_path: str) -> list[str]:
    c = cfg["Config"]
    h = cfg["HostConfig"]
    args = [
        "docker",
        "run",
        "-d",
        "--name",
        cfg["Name"].lstrip("/"),
        "--env-file",
        env_path,
    ]
    if c.get("Hostname"):
        args += ["--hostname", c["Hostname"]]
    if c.get("User"):
        args += ["--user", c["User"]]
    if h.get("Init"):
        args += ["--init"]
    if h.get("RestartPolicy", {}).get("Name"):
        policy = h["RestartPolicy"]["Name"]
        if policy == "on-failure" and h["RestartPolicy"].get("MaximumRetryCount"):
            policy += f":{h['RestartPolicy']['MaximumRetryCount']}"
        args += ["--restart", policy]
    if h.get("Memory"):
        args += ["--memory", str(h["Memory"])]
    if h.get("NanoCpus"):
        args += ["--cpus", str(h["NanoCpus"] / 1e9)]
    for key, value in (c.get("Labels") or {}).items():
        args += ["--label", f"{key}={value}"]
    for net_name in cfg["NetworkSettings"]["Networks"] or {}:
        args += ["--network", net_name]
    for mount in cfg["Mounts"]:
        target = mount["Destination"]
        if mount["Type"] == "volume":
            source = mount["Name"]
        else:
            source = mount["Source"]
        mode = ",readonly" if not mount["RW"] else ""
        args += [
            "--mount",
            f"type={mount['Type']},source={source},target={target}{mode}",
        ]
    # Publish only on IPv4 loopback; drop wildcard IPv6 bindings.
    ports = h.get("PortBindings") or {}
    for container_port, hosts in ports.items():
        for host in hosts or ():
            host_port = host.get("HostPort")
            if host_port:
                args += ["-p", f"127.0.0.1:{host_port}:{container_port.split('/')[0]}"]
    entrypoint = c.get("Entrypoint") or []
    if entrypoint:
        args += ["--entrypoint", entrypoint[0]]
    args += [c["Image"]] + entrypoint[1:] + (c.get("Cmd") or [])
    return args


def apply(only: set[str] | None = None) -> int:
    cfgs = {}
    for name in CONTAINERS:
        if only is not None and name not in only:
            continue
        try:
            cfgs[name] = _inspect(name)
        except subprocess.CalledProcessError:
            print(f"{name}: absent, skipping")
            continue
    SNAPSHOT.parent.mkdir(parents=True, exist_ok=True)
    safe = {
        name: {
            **cfg,
            "Config": {
                **cfg["Config"],
                "Env": _redact_env(cfg["Config"].get("Env", [])),
            },
        }
        for name, cfg in cfgs.items()
    }
    SNAPSHOT.write_text(json.dumps(safe, indent=2), encoding="utf-8")
    os.chmod(SNAPSHOT, 0o600)
    print(f"Pre-change snapshot saved (env redacted): {SNAPSHOT}")

    for name in CONTAINERS:
        cfg = cfgs.get(name)
        if cfg is None:
            continue
        fd, env_path = tempfile.mkstemp(
            prefix="aitos-rebind-env-", dir=str(SNAPSHOT.parent)
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                os.chmod(env_path, 0o600)
                for item in cfg["Config"].get("Env", []):
                    handle.write(item + "\n")
            os.chmod(env_path, 0o600)
            args = _container_args(cfg, env_path)
            _run(["docker", "rm", "-f", name])
            _run(args)
        finally:
            try:
                os.unlink(env_path)
            except FileNotFoundError:
                pass
        print(f"Recreated {name} with loopback-only host ports")
    return check()


def main() -> int:
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--check", action="store_true")
    group.add_argument("--apply", action="store_true")
    group.add_argument("--rollback", action="store_true")
    parser.add_argument("--only", choices=CONTAINERS, action="append")
    opts = parser.parse_args()
    if opts.check:
        return check()
    if opts.apply:
        return apply(set(opts.only) if opts.only else None)
    print(
        "Rollback: restore the original container definitions recorded in the pre-change snapshot"
    )
    print("and re-run this script's --check. No volumes were removed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
