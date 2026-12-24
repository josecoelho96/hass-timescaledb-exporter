"""Tests for the bus event export (WP9)."""

from __future__ import annotations

from datetime import UTC, datetime
import json
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import UUID

from homeassistant.core import Context, HomeAssistant
import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.timescaledb_exporter.const import DOMAIN
from custom_components.timescaledb_exporter.db.policies import apply_events_retention
from custom_components.timescaledb_exporter.db.sql import INSERT_EVENTS_SQL
from custom_components.timescaledb_exporter.db.writer import BusEvent, TimescaleExporter
from custom_components.timescaledb_exporter.events import (
    REDACTED,
    BusEventExporter,
    invalid_event_types,
    redact,
)
from custom_components.timescaledb_exporter.spool import decode_item, encode_item

EVENTS = "custom_components.timescaledb_exporter.events"
EVENT = BusEvent(
    time=datetime(2026, 1, 1, tzinfo=UTC),
    event_type="automation_triggered",
    event_id="6f6bb8a4-5a5b-4f0c-9f0e-0d7a4a6f1a11",
    data='{"name":"Test"}',
    context_id="ctx",
    context_user_id="user",
    context_parent_id=None,
    origin="LOCAL",
)


@pytest.fixture
def exporter() -> TimescaleExporter:
    return TimescaleExporter(pool=None)


def queued(exporter: TimescaleExporter) -> list[BusEvent]:
    return [item for item in exporter._queue if isinstance(item, BusEvent)]


async def test_only_the_chosen_types_are_queued(
    hass: HomeAssistant, exporter: TimescaleExporter
) -> None:
    events = BusEventExporter(hass, exporter)
    hass.bus.async_fire("doorbell", {"n": 0})
    events.async_set_types(["doorbell", "*", "state_changed", "state_reported"])
    context = Context(user_id="user", parent_id="parent")
    hass.bus.async_fire("doorbell", {"n": 1}, context=context)
    hass.bus.async_fire("other")
    hass.states.async_set("sensor.a", "1")

    [event] = queued(exporter)
    assert event.event_type == "doorbell"
    assert json.loads(event.data) == {"n": 1}
    assert (event.context_id, event.context_user_id) == (context.id, "user")
    assert (event.context_parent_id, event.origin) == ("parent", "LOCAL")
    UUID(event.event_id)

    events.async_set_types(["other"])
    hass.bus.async_fire("doorbell")
    hass.bus.async_fire("other")
    assert [e.event_type for e in queued(exporter)] == ["doorbell", "other"]
    assert queued(exporter)[1].data is None

    events.async_stop()
    hass.bus.async_fire("other")
    assert len(queued(exporter)) == 2


async def test_data_is_captured_when_the_event_fires(
    hass: HomeAssistant, exporter: TimescaleExporter
) -> None:
    events = BusEventExporter(hass, exporter)
    events.async_set_types(["e"])
    data = {"items": [1]}
    hass.bus.async_fire("e", data)
    data["items"].append(2)
    assert json.loads(queued(exporter)[0].data) == {"items": [1]}

    with patch(f"{EVENTS}.json_dumps", side_effect=TypeError):
        hass.bus.async_fire("e", {"a": 1})  # exported without its data
    assert queued(exporter)[1].data is None
    events.async_stop()


def test_redact() -> None:
    data = {
        "domain": "lock",
        "service_data": {"entity_id": "lock.a", "code": "1234", "Password": "x", "pin": None},
        "list": [{"access_token": "abc", "code_slot": 3}],
        "country_code": "PT",
    }
    assert redact(data) == {
        "domain": "lock",
        "service_data": {
            "entity_id": "lock.a",
            "code": REDACTED,
            "Password": REDACTED,
            "pin": None,
        },
        "list": [{"access_token": REDACTED, "code_slot": 3}],
        "country_code": "PT",
    }
    assert data["service_data"]["code"] == "1234"  # the event itself isn't changed


def test_invalid_event_types() -> None:
    long = "x" * 65
    assert invalid_event_types(["call_service", "*", "state_changed", long]) == [
        "*",
        "state_changed",
        long,
    ]


def test_spool_round_trip() -> None:
    assert decode_item(encode_item(EVENT)) == EVENT


@pytest.mark.parametrize("change", [{"id": "nope"}, {"ev": ""}, {"d": {}}, {"t": "2026-01-01"}])
def test_invalid_spool_records(change: dict) -> None:
    with pytest.raises((ValueError, TypeError)):
        decode_item(json.dumps(json.loads(encode_item(EVENT)) | change))


async def test_write_counts_inserted_events(mock_pool: MagicMock) -> None:
    conn = mock_pool.acquire.return_value.__aenter__.return_value
    conn.execute.return_value = "INSERT 0 1"
    exporter = TimescaleExporter(pool=mock_pool)
    exporter.enqueue(EVENT)
    await exporter.flush()
    assert conn.execute.call_args_list[0].args[0] == INSERT_EVENTS_SQL
    assert exporter.stats.total_events == 1
    assert exporter.stats.total_writes == 0


@pytest.mark.parametrize(("days", "calls"), [(30, 2), (0, 1)])
async def test_retention(mock_pool: MagicMock, days: int, calls: int) -> None:
    conn = mock_pool.acquire.return_value.__aenter__.return_value
    conn.execute = AsyncMock()
    await apply_events_retention(mock_pool, days)
    assert conn.execute.await_count == calls


async def test_options_flow(hass: HomeAssistant, mock_config_data: dict) -> None:
    entry = MockConfigEntry(
        domain=DOMAIN, data=mock_config_data, options={"exported_event_types": ["old"]}
    )
    entry.add_to_hass(hass)
    flow = await hass.config_entries.options.async_init(entry.entry_id)
    result = await hass.config_entries.options.async_configure(
        flow["flow_id"], {"exported_event_types": "call_service\nstate_changed", "batch_size": 7}
    )
    assert result["errors"] == {"exported_event_types": "unsupported_event_types"}
    assert result["description_placeholders"] == {"event_types": "state_changed"}
    suggested = {
        str(key): (key.description or {}).get("suggested_value")
        for key in result["data_schema"].schema
    }
    assert suggested["exported_event_types"] == "call_service\nstate_changed"
    assert suggested["batch_size"] == 7

    await hass.config_entries.options.async_configure(
        flow["flow_id"],
        {"exported_event_types": " call_service \n\ndoorbell\ncall_service"},
    )
    assert entry.options["exported_event_types"] == ["call_service", "doorbell"]
    assert entry.options["retention_events_days"] == 365

    # Clearing the field clears the option.
    flow = await hass.config_entries.options.async_init(entry.entry_id)
    await hass.config_entries.options.async_configure(flow["flow_id"], {})
    assert entry.options["exported_event_types"] == []
