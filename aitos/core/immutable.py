"""JSON-compatible immutable containers for frozen domain contracts.

These types retain dict/list compatibility for standard JSON encoders and
existing consumers. Nested mappings and sequences are frozen recursively.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

_SCALAR_TYPES = frozenset({str, int, float, bool, type(None)})


def _is_scalar_type(value_type: type) -> bool:
    return value_type in _SCALAR_TYPES


class FrozenDict(dict):
    """A recursively frozen dict that remains JSON-encoder compatible."""

    def __init__(self, value: Mapping | None = None, **kwargs: Any) -> None:
        source = dict(value or {})
        source.update(kwargs)
        # Inline the scalar check: market payloads are mostly flat scalar
        # maps, and calling freeze_value per key (which then runs ABC
        # isinstance checks) dominated ticker/book normalization CPU.
        items: list[tuple[Any, Any]] = []
        for key, item in source.items():
            if _is_scalar_type(type(item)):
                items.append((key, item))
            else:
                items.append((key, freeze_value(item)))
        dict.__init__(self, items)

    @staticmethod
    def _immutable(*args: Any, **kwargs: Any) -> None:
        raise TypeError("FrozenDict is immutable")

    __setitem__ = _immutable
    __delitem__ = _immutable
    clear = _immutable
    pop = _immutable
    popitem = _immutable
    setdefault = _immutable
    update = _immutable
    __ior__ = _immutable

    def __copy__(self) -> FrozenDict:
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> FrozenDict:
        memo[id(self)] = self
        return self

    def __reduce__(self):
        return (type(self), (dict(self),))


class FrozenList(list):
    """A recursively frozen list that preserves list equality and JSON shape."""

    def __init__(self, values=()) -> None:
        items: list[Any] = []
        for item in values:
            if _is_scalar_type(type(item)):
                items.append(item)
            else:
                items.append(freeze_value(item))
        list.__init__(self, items)

    @staticmethod
    def _immutable(*args: Any, **kwargs: Any) -> None:
        raise TypeError("FrozenList is immutable")

    __setitem__ = _immutable
    __delitem__ = _immutable
    append = _immutable
    clear = _immutable
    extend = _immutable
    insert = _immutable
    pop = _immutable
    remove = _immutable
    reverse = _immutable
    sort = _immutable
    __iadd__ = _immutable
    __imul__ = _immutable

    def __copy__(self) -> FrozenList:
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> FrozenList:
        memo[id(self)] = self
        return self

    def __reduce__(self):
        return (type(self), (list(self),))


def freeze_value(value: Any) -> Any:
    """Recursively freeze containers while retaining JSON-compatible shapes."""
    # Exact-type fast paths run before any ABC isinstance check. Ordering
    # matters: ``Mapping`` is an ABC, so testing every scalar against it was
    # a measurable share of market-data normalization time.
    value_type = type(value)
    if value_type is dict:
        return FrozenDict(value)
    if value_type is list:
        return FrozenList(value)
    if value_type in _SCALAR_TYPES:
        return value
    if isinstance(value, (FrozenDict, FrozenList)):
        return value
    if isinstance(value, Mapping):
        return FrozenDict(value)
    if isinstance(value, list):
        return FrozenList(value)
    if isinstance(value, tuple):
        return tuple(freeze_value(item) for item in value)
    if isinstance(value, (set, frozenset)):
        return tuple(freeze_value(item) for item in value)
    if isinstance(value, bytearray):
        return bytes(value)
    return value


def freeze_scalar_mapping(value: Mapping[str, Any]) -> FrozenDict:
    """Build a detached immutable scalar-only mapping without recursive dispatch."""
    if type(value) is not dict or any(
        not _is_scalar_type(type(item)) for item in value.values()
    ):
        raise TypeError("mapping values must be scalar-only")
    result = dict.__new__(FrozenDict)
    dict.__init__(result, value)
    return result


def freeze_scalar_mapping_sequence(values) -> FrozenList:
    """Build frozen scalar-only dict rows without recursive dispatch.

    This is for trusted, locally constructed market levels (price/quantity
    pairs). The helper validates every row before using C-level dict/list
    initializers; arbitrary mappings must continue through freeze_value.
    """
    frozen_rows: list[FrozenDict] = []
    for value in values:
        if type(value) is not dict or any(
            not _is_scalar_type(type(item)) for item in value.values()
        ):
            raise TypeError("market level rows must be scalar-only dictionaries")
        row = dict.__new__(FrozenDict)
        dict.__init__(row, value)
        frozen_rows.append(row)
    result = list.__new__(FrozenList)
    list.__init__(result, frozen_rows)
    return result
