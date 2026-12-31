"""Compatible JSON helpers with an optional fast decoder.

The optional orjson backend accelerates JSON decoding on latency-sensitive
market-data paths. Encoding deliberately remains on the stdlib implementation:
it preserves NaN/Infinity and custom separator semantics without a costly
Python pre-scan of every payload.
"""

from __future__ import annotations

import json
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


def dumps(
    value: Any,
    *,
    default=str,
    sort_keys: bool = False,
    separators: tuple[str, str] | None = None,
    allow_nan: bool = True,
) -> str:
    """Encode JSON with stdlib-compatible semantics and formatting."""
    return json.dumps(
        value,
        default=default,
        sort_keys=sort_keys,
        separators=separators,
        allow_nan=allow_nan,
    )
