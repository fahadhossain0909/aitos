#!/usr/bin/env python3
"""Collect per-venue WebSocket recovery and order-book resync evidence.

Pass one health URL per active adapter, e.g. --target binance=https://.../health.
The collector is read-only. A recovery is counted only after a previously
established stream reconnects; initial connection snapshots are not accepted
as reconnect evidence.
"""

from __future__ import annotations

import argparse
import json
import math
import time
from pathlib import Path
from typing import Any
from urllib.error import URLError
from urllib.request import Request, urlopen


def _module(health: dict[str, Any], module_id: str) -> dict[str, Any]:
    for item in health.get("modules", []):
        if isinstance(item, dict) and item.get("module_id") == module_id:
            details = item.get("details", {})
            return details if isinstance(details, dict) else {}
    return {}


def _extract_venue_metrics(health: dict[str, Any], venue: str) -> dict[str, Any]:
    ingestion = _module(health, "data-ingestion-service")
    canonical = ingestion.get("canonical_market_data", {})
    if not isinstance(canonical, dict):
        raise ValueError("missing canonical_market_data health section")
    transport = canonical.get("transport", {})
    if not isinstance(transport, dict):
        raise ValueError("missing canonical transport snapshot")

    if venue == "binance":
        orderbook = transport.get("orderbook_recovery", {})
        if not isinstance(orderbook, dict):
            raise ValueError("missing Binance orderbook_recovery telemetry")
        per_symbol = orderbook.get("reconnect_recovery_by_symbol", {})
        books = orderbook.get("books", {})
        if not isinstance(per_symbol, dict) or not isinstance(books, dict):
            raise ValueError("incomplete Binance per-symbol orderbook telemetry")
        recovery_count = sum(
            int(metrics.get("count", 0))
            for metrics in per_symbol.values()
            if isinstance(metrics, dict)
        )
        recovery_samples = {
            symbol: metrics.get("recovery_latency", {})
            for symbol, metrics in per_symbol.items()
            if isinstance(metrics, dict)
        }
        sequence_resync_successes = sum(
            int(book.get("recovery_success_count", 0))
            for book in books.values()
            if isinstance(book, dict)
        )
        sequence_resync_failures = sum(
            int(book.get("recovery_failure_count", 0))
            for book in books.values()
            if isinstance(book, dict)
        )
        sequence_gaps = sum(
            int(book.get("sequence_gap_count", 0))
            for book in books.values()
            if isinstance(book, dict)
        )
        pending = sum(
            bool(metrics.get("pending"))
            for metrics in per_symbol.values()
            if isinstance(metrics, dict)
        )
        return {
            "venue": venue,
            "market_type": "binance-managed-orderbook",
            "recovery_count": recovery_count,
            "recovery_latency_by_symbol": recovery_samples,
            "sequence_resync_after_reconnect_successes": sequence_resync_successes,
            "sequence_resync_failures": sequence_resync_failures,
            "sequence_gap_count": sequence_gaps,
            "pending_recoveries": pending,
            "symbols": sorted(set(per_symbol) | set(books)),
        }

    adapter = transport.get("adapter_recovery", {})
    if not isinstance(adapter, dict):
        raise ValueError(f"missing {venue} adapter_recovery telemetry")
    reported_venue = str(adapter.get("venue", "")).lower()
    if reported_venue != venue:
        raise ValueError(
            f"health endpoint reports adapter {reported_venue!r}, expected {venue!r}"
        )
    streams = adapter.get("streams", {})
    if not isinstance(streams, dict) or not streams:
        raise ValueError(f"missing {venue} per-stream recovery telemetry")
    recovery_count = 0
    resync_successes = 0
    resync_failures = 0
    sequence_gaps = 0
    pending = 0
    recovery_latency = {}
    for name, metrics in streams.items():
        if not isinstance(metrics, dict):
            continue
        recovery_count += int(metrics.get("recovery_count", 0))
        resync_successes += int(
            metrics.get("sequence_resync_after_reconnect_successes", 0)
        )
        resync_failures += int(metrics.get("sequence_resync_failures", 0))
        sequence_gaps += int(metrics.get("sequence_gap_reconnects", 0))
        pending += int(bool(metrics.get("sequence_resync_pending", False)))
        recovery_latency[name] = metrics.get("recovery_latency", {})
    return {
        "venue": venue,
        "market_type": adapter.get("market_type", "unknown"),
        "recovery_count": recovery_count,
        "recovery_latency_by_stream": recovery_latency,
        "sequence_resync_after_reconnect_successes": resync_successes,
        "sequence_resync_failures": resync_failures,
        "sequence_gap_reconnects": sequence_gaps,
        "pending_resync_streams": pending,
        "streams": sorted(streams),
    }


def _fetch_health(url: str, timeout: float) -> dict[str, Any]:
    request = Request(url, headers={"Accept": "application/json"})
    with urlopen(request, timeout=timeout) as response:
        if response.status != 200:
            raise URLError(f"health endpoint returned HTTP {response.status}")
        payload = json.loads(response.read().decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("health endpoint response must be a JSON object")
    return payload


def _recovery_latency_blockers(
    venue: str, label: str, metrics: dict[str, Any]
) -> list[str]:
    count = int(metrics.get("count", 0))
    if count <= 0:
        return []
    if "p50_ms" in metrics:
        keys = ("p50_ms", "p95_ms", "p99_ms", "max_ms")
    else:
        keys = ("p50_seconds", "p95_seconds", "p99_seconds", "max_seconds")
    values = []
    for key in keys:
        value = metrics.get(key)
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            return [
                f"{venue}: {label} recovery latency is missing {key} "
                f"for {count} samples"
            ]
        if not math.isfinite(numeric) or numeric < 0:
            return [f"{venue}: {label} recovery latency has invalid {key}={value!r}"]
        values.append(numeric)
    if values != sorted(values):
        return [f"{venue}: {label} recovery latency percentiles are not monotonic"]
    return []


def collect(
    targets: dict[str, str],
    *,
    duration_seconds: float,
    interval_seconds: float,
    timeout_seconds: float,
    minimum_recoveries: int,
    minimum_resyncs: int,
) -> dict[str, Any]:
    samples: dict[str, list[dict[str, Any]]] = {venue: [] for venue in targets}
    errors: dict[str, list[str]] = {venue: [] for venue in targets}
    started = time.monotonic()
    deadline = started + duration_seconds
    while True:
        for venue, url in targets.items():
            try:
                health = _fetch_health(url, timeout_seconds)
                metrics = _extract_venue_metrics(health, venue)
                samples[venue].append(
                    {
                        "observed_at_epoch": time.time(),
                        "health_status": health.get("status", "unknown"),
                        **metrics,
                    }
                )
            except Exception as exc:
                errors[venue].append(f"{type(exc).__name__}: {exc}")
        now = time.monotonic()
        if now >= deadline:
            break
        time.sleep(min(interval_seconds, max(0.0, deadline - now)))

    summaries = {}
    blockers = []
    for venue, rows in samples.items():
        latest = rows[-1] if rows else {}
        max_recoveries = max(
            (int(row.get("recovery_count", 0)) for row in rows), default=0
        )
        max_resyncs = max(
            (
                int(row.get("sequence_resync_after_reconnect_successes", 0))
                for row in rows
            ),
            default=0,
        )
        summaries[venue] = {
            "samples": len(rows),
            "recovery_count": max_recoveries,
            "sequence_resync_after_reconnect_successes": max_resyncs,
            "sequence_resync_failures": int(latest.get("sequence_resync_failures", 0)),
            "sequence_gap_count": int(
                latest.get(
                    "sequence_gap_count", latest.get("sequence_gap_reconnects", 0)
                )
            ),
            "latest": latest,
            "errors": errors[venue],
        }
        if not rows:
            blockers.append(f"{venue}: no valid health samples")
        elif any(row.get("health_status") != "healthy" for row in rows):
            blockers.append(f"{venue}: health was not healthy for every sample")
        if max_recoveries < minimum_recoveries:
            blockers.append(
                f"{venue}: observed {max_recoveries} recoveries; "
                f"requires {minimum_recoveries}"
            )
        if max_resyncs < minimum_resyncs:
            blockers.append(
                f"{venue}: observed {max_resyncs} post-reconnect snapshot resyncs; "
                f"requires {minimum_resyncs}"
            )
        pending_recovery = int(
            latest.get("pending_recoveries", latest.get("pending_resync_streams", 0))
        )
        if pending_recovery > 0:
            blockers.append(
                f"{venue}: {pending_recovery} order-book stream(s) still pending resynchronization"
            )
        latency_by_stream = latest.get(
            "recovery_latency_by_stream",
            latest.get("recovery_latency_by_symbol", {}),
        )
        if isinstance(latency_by_stream, dict):
            for stream_name, latency in latency_by_stream.items():
                if isinstance(latency, dict):
                    blockers.extend(
                        _recovery_latency_blockers(venue, str(stream_name), latency)
                    )
        if errors[venue]:
            blockers.append(f"{venue}: {len(errors[venue])} health polling errors")

    return {
        "schema_version": 1,
        "duration_seconds": round(time.monotonic() - started, 3),
        "interval_seconds": interval_seconds,
        "targets": sorted(targets),
        "minimum_recoveries": minimum_recoveries,
        "minimum_post_reconnect_resyncs": minimum_resyncs,
        "summaries": summaries,
        "samples": samples,
        "blockers": blockers,
        "complete": not blockers,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--target",
        action="append",
        required=True,
        metavar="VENUE=URL",
        help="One read-only health endpoint per active venue adapter; repeatable.",
    )
    parser.add_argument("--expected-venues", default="binance,bybit,okx")
    parser.add_argument("--duration-seconds", type=float, default=900.0)
    parser.add_argument("--interval-seconds", type=float, default=5.0)
    parser.add_argument("--timeout-seconds", type=float, default=10.0)
    parser.add_argument("--minimum-recoveries", type=int, default=1)
    parser.add_argument("--minimum-resyncs", type=int, default=1)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    targets = {}
    for item in args.target:
        venue, separator, url = item.partition("=")
        venue = venue.strip().lower()
        if not separator or not venue or not url.strip():
            parser.error("--target must use VENUE=URL")
        if venue in targets:
            parser.error(f"duplicate --target venue: {venue}")
        targets[venue] = url.strip()
    expected = {
        item.strip().lower() for item in args.expected_venues.split(",") if item.strip()
    }
    if set(targets) != expected:
        parser.error(f"targets must exactly match expected venues {sorted(expected)}")
    if (
        args.duration_seconds < 0
        or args.interval_seconds <= 0
        or args.timeout_seconds <= 0
        or args.minimum_recoveries < 0
        or args.minimum_resyncs < 0
    ):
        parser.error("durations/timeouts must be valid and minimum counts non-negative")

    report = collect(
        targets,
        duration_seconds=args.duration_seconds,
        interval_seconds=args.interval_seconds,
        timeout_seconds=args.timeout_seconds,
        minimum_recoveries=args.minimum_recoveries,
        minimum_resyncs=args.minimum_resyncs,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["complete"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
