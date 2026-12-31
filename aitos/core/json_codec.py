"""Fast JSON helpers for latency-sensitive market-data paths.

The optional orjson backend is used when installed. The stdlib fallback keeps
local tooling and minimal test environments functional. Non-finite floats keep
the stdlib's historical encoding semantics instead of being silently rewritten
to JSON null by orjson.
"""

from __future__ import annotations

import json
import math
from typing import Any

try:
    import orjson as _orjson
except ImportError:  # pragma: no cover - exercised in minimal environments
    _orjson = None

USING_ORJSON = _orjson is not None


def loads(value: str | bytes | bytearray | memoryview) -> Any:
    """Decode JSON using the fastest available compatible backend."""
    if isinstance(value, memoryview):
        value = value.tobytes()
    if _orjson is not None:
        return _orjson.loads(value)
    return json.loads(value)


def _contains_non_finite(value: Any) -> bool:
    """Detect NaN/Infinity so the fast backend preserves stdlib semantics."""
    pending = [value]
    seen: set[int] = set()
    while pending:
        current = pending.pop()
        if isinstance(current, float):
            if not math.isfinite(current):
                return True
        elif isinstance(current, dict):
            identity = id(current)
            if identity in seen:
                continue
            seen.add(identity)
            pending.extend(current.keys())
            pending.extend(current.values())
        elif isinstance(current, (list, tuple)):
            identity = id(current)
            if identity in seen:
                continue
            seen.add(identity)
            pending.extend(current)
    return False


def dumps(
    value: Any,
    *,
    default=str,
    sort_keys: bool = False,
    separators: tuple[str, str] | None = None,
    allow_nan: bool = True,
) -> str:
    """Encode JSON as UTF-8 text while preserving stdlib fallback semantics."""
    if _orjson is None:
        return json.dumps(
            value,
            default=default,
            sort_keys=sort_keys,
            separators=separators,
            allow_nan=allow_nan,
        )

    if separators is not None:
        return json.dumps(
            value,
            default=default,
            sort_keys=sort_keys,
            separators=separators,
            allow_nan=allow_nan,
        )

    if _contains_non_finite(value):
        if not allow_nan:
            raise ValueError("Out of range float values are not JSON compliant")
        return json.dumps(
            value,
            default=default,
            sort_keys=sort_keys,
            separators=separators,
            allow_nan=allow_nan,
        )

    option = (
        _orjson.OPT_NON_STR_KEYS
        | _orjson.OPT_PASSTHROUGH_DATETIME
        | _orjson.OPT_PASSTHROUGH_DATACLASS
    )
    if sort_keys:
        option |= _orjson.OPT_SORT_KEYS

    kwargs = {"option": option}
    if default is not None:
        kwargs["default"] = default
    try:
        return _orjson.dumps(value, **kwargs).decode("utf-8")
    except (TypeError, ValueError, OverflowError):
        # Preserve support for uncommon stdlib-serializable payloads.
        return json.dumps(
            value,
            default=default,
            sort_keys=sort_keys,
            separators=separators,
            allow_nan=allow_nan,
        )
