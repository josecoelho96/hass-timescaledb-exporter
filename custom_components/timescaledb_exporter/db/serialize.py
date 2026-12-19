"""Sanitization and JSON serialization for values written to TimescaleDB.

PostgreSQL rejects two kinds of values that Home Assistant can produce:

- ``\\x00`` in TEXT or JSONB (``CharacterNotInRepertoireError`` or an
  invalid-escape error).
- NaN and ±Infinity in JSON (they aren't valid JSON) and, as ``state_numeric``,
  they poison ``AVG`` in the aggregates.

Everything here is pure and never blocks, so it is safe on the event loop.
"""

from __future__ import annotations

from datetime import date, datetime, time
import json
import math
import numbers
from typing import Any

try:  # HA ships orjson; fall back to the stdlib if it isn't importable.
    import orjson
except ImportError:  # pragma: no cover - exercised only without orjson
    orjson = None  # type: ignore[assignment]


def sanitize_text(value: str | None) -> str | None:
    """Remove ``\\x00``, which PostgreSQL can't store in TEXT or JSONB."""
    if value is None:
        return None
    return value.replace("\x00", "")


def _default(obj: object) -> Any:
    """Handle values JSON can't represent natively (never raises)."""
    if isinstance(obj, datetime | date | time):
        return obj.isoformat()
    if isinstance(obj, set | frozenset):
        return _clean(_sorted_if_possible(obj))
    # Unknown types become their string form rather than failing the row.
    return sanitize_text(str(obj))


def _sorted_if_possible(values: set | frozenset) -> list:
    try:
        return sorted(values)
    except TypeError:
        return list(values)


def _clean(obj: Any) -> Any:
    """Return a copy of ``obj`` that serializes to valid, storable JSON.

    Replaces non-finite floats with None, removes ``\\x00`` from strings (keys
    and values), and converts dates, times and sets the way the v0.1.x encoder
    did, so the output is the same with and without orjson.
    """
    if isinstance(obj, str):
        return obj.replace("\x00", "") if "\x00" in obj else obj
    if isinstance(obj, bool) or obj is None or isinstance(obj, int):
        return obj
    if isinstance(obj, float):
        # float() also turns subclasses (numpy.float64) into a plain float,
        # which orjson would otherwise reject and _default would stringify.
        return float(obj) if math.isfinite(obj) else None
    if isinstance(obj, numbers.Integral):  # e.g. numpy.int64
        return int(obj)
    if isinstance(obj, numbers.Real):  # e.g. numpy.float32, Fraction
        value = float(obj)
        return value if math.isfinite(value) else None
    if isinstance(obj, dict):
        return {
            (k.replace("\x00", "") if isinstance(k, str) else _clean_key(k)): _clean(v)
            for k, v in obj.items()
        }
    if isinstance(obj, list | tuple):
        return [_clean(v) for v in obj]
    if isinstance(obj, set | frozenset):
        return [_clean(v) for v in _sorted_if_possible(obj)]
    if isinstance(obj, datetime | date | time):
        return obj.isoformat()
    return _default(obj)


def _clean_key(key: Any) -> Any:
    """Make a non-string dict key acceptable to both encoders."""
    if isinstance(key, bool) or key is None or isinstance(key, int):
        return key
    if isinstance(key, float):
        return key if math.isfinite(key) else str(key)
    return sanitize_text(str(_clean(key)))


def json_dumps(obj: Any) -> str:
    """Serialize ``obj`` to JSON text that PostgreSQL will accept as JSONB."""
    cleaned = _clean(obj)
    if orjson is not None:
        try:
            return orjson.dumps(cleaned, default=_default, option=orjson.OPT_NON_STR_KEYS).decode()
        except (TypeError, orjson.JSONEncodeError):
            # e.g. integers beyond 64 bits or lone surrogates: the stdlib copes.
            pass
    return json.dumps(cleaned, allow_nan=False, default=_default)


def serialize_attributes(attributes: dict[str, Any] | str | None) -> str | None:
    """Serialize state attributes for ``WRITE_STATES_SQL`` (None stays None).

    A string is JSON text that was already serialized (an item replayed from
    the disk spool) and is returned as is.
    """
    if attributes is None or isinstance(attributes, str):
        return attributes
    return json_dumps(attributes)
