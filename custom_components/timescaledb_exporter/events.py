"""Export of Home Assistant bus events (WP9), for the event types in the options."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
import logging
from typing import Any
from uuid import uuid4

from homeassistant.const import EVENT_STATE_CHANGED, EVENT_STATE_REPORTED, MATCH_ALL
from homeassistant.core import Event, HomeAssistant, callback

from .db.serialize import json_dumps
from .db.writer import BusEvent, TimescaleExporter

_LOGGER = logging.getLogger(__name__)

MAX_EVENT_TYPE_LENGTH = 64  # Home Assistant's own limit
# State changes have their own table, and exporting everything would include them.
UNSUPPORTED_EVENT_TYPES = frozenset({EVENT_STATE_CHANGED, EVENT_STATE_REPORTED, MATCH_ALL})

REDACTED = "**REDACTED**"
# Service calls can carry secrets, such as the code of a lock. Matched against the
# lower-case key: anywhere in it, or as the whole key where that would match too much.
_SECRET_PARTS = (
    "password",
    "passwd",
    "passphrase",
    "passcode",
    "secret",
    "token",
    "api_key",
    "apikey",
    "access_key",
    "private_key",
    "credential",
    "authorization",
)
_SECRET_KEYS = frozenset({"code", "pin", "pin_code", "user_code", "usercode"})


def _is_secret(key: Any) -> bool:
    if not isinstance(key, str):
        return False
    key = key.lower()
    return key in _SECRET_KEYS or any(part in key for part in _SECRET_PARTS)


def redact(value: Any) -> Any:
    """Return a copy of event data with the values of secret-looking keys replaced."""
    if isinstance(value, Mapping):
        return {
            k: REDACTED if v is not None and _is_secret(k) else redact(v) for k, v in value.items()
        }
    if isinstance(value, list | tuple):
        return [redact(v) for v in value]
    return value


def invalid_event_types(event_types: Iterable[str]) -> list[str]:
    """Return the event types that can't be exported."""
    return [
        t for t in event_types if t in UNSUPPORTED_EVENT_TYPES or len(t) > MAX_EVENT_TYPE_LENGTH
    ]


class BusEventExporter:
    """Listen for the chosen event types and queue them for writing."""

    def __init__(self, hass: HomeAssistant, exporter: TimescaleExporter) -> None:
        """Initialize; nothing is exported until async_set_types()."""
        self._hass = hass
        self._exporter = exporter
        self._unsubscribe: dict[str, Callable[[], None]] = {}

    @callback
    def async_set_types(self, event_types: Iterable[str]) -> None:
        """Export exactly these event types from now on."""
        wanted = set(event_types)
        wanted.difference_update(invalid_event_types(wanted))
        for event_type in self._unsubscribe.keys() - wanted:
            self._unsubscribe.pop(event_type)()
        for event_type in wanted - self._unsubscribe.keys():
            self._unsubscribe[event_type] = self._hass.bus.async_listen(event_type, self._on_event)

    @callback
    def async_stop(self) -> None:
        """Stop exporting events."""
        self.async_set_types(())

    @callback
    def _on_event(self, event: Event) -> None:
        # Serialized now: the data can be changed by others after the event.
        try:
            data = json_dumps(redact(event.data)) if event.data else None
        except Exception:
            _LOGGER.warning(
                "Can't serialize the data of a %s event; exporting it without", event.event_type
            )
            data = None
        self._exporter.enqueue(
            BusEvent(
                time=event.time_fired,
                event_type=event.event_type,
                event_id=str(uuid4()),
                data=data,
                context_id=event.context.id,
                context_user_id=event.context.user_id,
                context_parent_id=event.context.parent_id,
                origin=event.origin.value,
            )
        )
