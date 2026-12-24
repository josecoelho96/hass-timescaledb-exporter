"""Tests for TimescaleDB Exporter config flow."""

from __future__ import annotations

from typing import Any
from unittest.mock import patch

import asyncpg
from homeassistant.config_entries import SOURCE_REAUTH, SOURCE_RECONFIGURE
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResultType
import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry
import voluptuous as vol

from custom_components.timescaledb_exporter.config_flow import TimescaleDBNotInstalled
from custom_components.timescaledb_exporter.const import DOMAIN


async def test_flow_user_shows_form(hass: HomeAssistant) -> None:
    """Test that the user step shows the connection form."""
    result = await hass.config_entries.flow.async_init(DOMAIN, context={"source": "user"})

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "user"
    assert result["errors"] == {}


async def test_flow_user_creates_entry(hass: HomeAssistant, mock_config_data: dict) -> None:
    """Test a successful user flow creates a config entry."""
    with (
        patch(
            "custom_components.timescaledb_exporter.config_flow.validate_connection",
            return_value=None,
        ),
        patch(
            "custom_components.timescaledb_exporter.async_setup_entry",
            return_value=True,
        ) as mock_setup,
    ):
        result = await hass.config_entries.flow.async_init(DOMAIN, context={"source": "user"})
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            user_input=mock_config_data,
        )
        await hass.async_block_till_done()

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert result["title"] == "TimescaleDB (localhost)"
    assert result["data"]["host"] == "localhost"
    assert result["data"]["port"] == 5432
    assert result["data"]["database"] == "homeassistant"
    assert mock_setup.called


async def test_flow_user_connection_error(hass: HomeAssistant, mock_config_data: dict) -> None:
    """Test we show an error when connection fails."""
    with patch(
        "custom_components.timescaledb_exporter.config_flow.validate_connection",
        side_effect=OSError("Connection refused"),
    ):
        result = await hass.config_entries.flow.async_init(DOMAIN, context={"source": "user"})
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            user_input=mock_config_data,
        )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "cannot_connect"}


async def test_flow_user_timescaledb_not_installed(
    hass: HomeAssistant, mock_config_data: dict
) -> None:
    """Test we show an error when TimescaleDB extension is missing."""
    with patch(
        "custom_components.timescaledb_exporter.config_flow.validate_connection",
        side_effect=TimescaleDBNotInstalled(),
    ):
        result = await hass.config_entries.flow.async_init(DOMAIN, context={"source": "user"})
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            user_input=mock_config_data,
        )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "timescaledb_not_installed"}


async def test_flow_user_unknown_error(hass: HomeAssistant, mock_config_data: dict) -> None:
    """Test we show a generic error on unexpected exceptions."""
    with patch(
        "custom_components.timescaledb_exporter.config_flow.validate_connection",
        side_effect=RuntimeError("Something went wrong"),
    ):
        result = await hass.config_entries.flow.async_init(DOMAIN, context={"source": "user"})
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            user_input=mock_config_data,
        )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "unknown"}


async def test_flow_user_duplicate_aborts(hass: HomeAssistant, mock_config_data: dict) -> None:
    """Test that configuring a second instance aborts (single_config_entry)."""
    existing_entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="localhost:5432/homeassistant",
        data=mock_config_data,
    )
    existing_entry.add_to_hass(hass)

    with patch(
        "custom_components.timescaledb_exporter.async_setup_entry",
        return_value=True,
    ):
        await hass.config_entries.async_setup(existing_entry.entry_id)
        await hass.async_block_till_done()

    # With single_config_entry=true, HA aborts at flow init
    result = await hass.config_entries.flow.async_init(DOMAIN, context={"source": "user"})

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "single_instance_allowed"


async def test_options_flow_shows_form(hass: HomeAssistant, mock_config_data: dict) -> None:
    """Test the options flow shows the form with current values."""
    config_entry = MockConfigEntry(
        domain=DOMAIN,
        data=mock_config_data,
        options={
            "batch_size": 100,
            "flush_interval": 5,
            "excluded_entity_globs": ["sensor.weather_*"],
            "excluded_domains": ["automation", "script"],
        },
    )
    config_entry.add_to_hass(hass)

    with patch(
        "custom_components.timescaledb_exporter.async_setup_entry",
        return_value=True,
    ):
        assert await hass.config_entries.async_setup(config_entry.entry_id)
        await hass.async_block_till_done()

    result = await hass.config_entries.options.async_init(config_entry.entry_id)

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "init"


async def test_options_flow_saves_data(hass: HomeAssistant, mock_config_data: dict) -> None:
    """Test the options flow saves updated values."""
    config_entry = MockConfigEntry(
        domain=DOMAIN,
        data=mock_config_data,
        options={},
    )
    config_entry.add_to_hass(hass)

    with patch(
        "custom_components.timescaledb_exporter.async_setup_entry",
        return_value=True,
    ):
        assert await hass.config_entries.async_setup(config_entry.entry_id)
        await hass.async_block_till_done()

    result = await hass.config_entries.options.async_init(config_entry.entry_id)
    result = await hass.config_entries.options.async_configure(
        result["flow_id"],
        user_input={
            "batch_size": 200,
            "flush_interval": 10,
            "excluded_entity_globs": "sensor.weather_*\nbinary_sensor.test_*",
            "excluded_domains": "automation,script",
            "compression_after_days": 14,
            "retention_raw_days": 180,
            "retention_hourly_days": 365,
            "retention_daily_days": 0,
            "spool_max_mb": 1024.0,
        },
    )

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert result["data"]["spool_max_mb"] == 1024
    assert isinstance(result["data"]["spool_max_mb"], int)
    assert result["data"]["batch_size"] == 200
    assert result["data"]["flush_interval"] == 10
    assert result["data"]["excluded_entity_globs"] == [
        "sensor.weather_*",
        "binary_sensor.test_*",
    ]
    assert result["data"]["excluded_domains"] == ["automation", "script"]
    assert result["data"]["compression_after_days"] == 14
    assert result["data"]["retention_raw_days"] == 180


# ── Auth errors, reauth and reconfigure (WP3) ───────────────────────────────

VALIDATE = "custom_components.timescaledb_exporter.config_flow.validate_connection"
SETUP_ENTRY = "custom_components.timescaledb_exporter.async_setup_entry"


@pytest.mark.parametrize(
    "error",
    [
        asyncpg.InvalidPasswordError("password authentication failed"),
        asyncpg.InvalidAuthorizationSpecificationError('role "x" does not exist'),
    ],
)
async def test_flow_user_invalid_auth(
    hass: HomeAssistant, mock_config_data: dict, error: Exception
) -> None:
    """Auth errors are reported as invalid_auth, not cannot_connect."""
    with patch(VALIDATE, side_effect=error):
        result = await hass.config_entries.flow.async_init(DOMAIN, context={"source": "user"})
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], user_input=mock_config_data
        )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "invalid_auth"}


@pytest.fixture
def entry(hass: HomeAssistant, mock_config_data: dict) -> MockConfigEntry:
    """Return a config entry added to hass (not set up)."""
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="TimescaleDB (localhost)",
        unique_id="localhost:5432/homeassistant",
        data=mock_config_data,
    )
    entry.add_to_hass(hass)
    return entry


async def _start(hass: HomeAssistant, entry: MockConfigEntry, source: str):
    # Home Assistant passes the entry data to a reauth flow, but starts a
    # reconfigure flow with none: data there would be taken as submitted input.
    return await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": source, "entry_id": entry.entry_id},
        data=dict(entry.data) if source == SOURCE_REAUTH else None,
    )


async def test_reauth_flow_updates_credentials(hass: HomeAssistant, entry: MockConfigEntry) -> None:
    """Reauth asks for username and password, validates, updates and reloads."""
    result = await _start(hass, entry, SOURCE_REAUTH)
    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "reauth_confirm"
    assert result["description_placeholders"]["host"] == "localhost"
    assert result["description_placeholders"]["database"] == "homeassistant"

    with (
        patch(VALIDATE, return_value=None) as validate,
        patch(SETUP_ENTRY, return_value=True) as setup,
    ):
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], user_input={"username": "exporter", "password": "new"}
        )
        await hass.async_block_till_done()

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reauth_successful"
    assert entry.data["username"] == "exporter"
    assert entry.data["password"] == "new"
    assert entry.data["host"] == "localhost"
    validate.assert_awaited_once()
    assert validate.await_args.args[0]["host"] == "localhost"
    assert setup.called  # entry reloaded


async def test_reauth_flow_shows_errors(hass: HomeAssistant, entry: MockConfigEntry) -> None:
    """A rejected password keeps the form open and leaves the entry unchanged."""
    result = await _start(hass, entry, SOURCE_REAUTH)
    with patch(VALIDATE, side_effect=asyncpg.InvalidPasswordError("nope")):
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], user_input={"username": "postgres", "password": "wrong"}
        )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "invalid_auth"}
    assert entry.data["password"] == "postgres"


async def test_reconfigure_flow_updates_entry(hass: HomeAssistant, entry: MockConfigEntry) -> None:
    """Reconfigure changes connection details; an empty password keeps the old one."""
    result = await _start(hass, entry, SOURCE_RECONFIGURE)
    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "reconfigure"

    # Prefilled from the entry, except the password.
    suggested = {
        str(key): key.description.get("suggested_value")
        for key in result["data_schema"].schema
        if key.description
    }
    assert suggested["host"] == "localhost"
    assert suggested["username"] == "postgres"
    assert "password" not in suggested

    new_data = {
        "host": "db.lan",
        "port": 5433,
        "database": "ha",
        "username": "postgres",
        "ssl": True,
    }
    with (
        patch(VALIDATE, return_value=None) as validate,
        patch(SETUP_ENTRY, return_value=True),
    ):
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], user_input=new_data
        )
        await hass.async_block_till_done()

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert validate.await_args.args[0]["password"] == "postgres"
    assert entry.data == {**new_data, "password": "postgres"}
    assert entry.unique_id == "db.lan:5433/ha"
    assert entry.title == "TimescaleDB (db.lan)"


async def test_reconfigure_flow_new_password(hass: HomeAssistant, entry: MockConfigEntry) -> None:
    """A password typed in reconfigure replaces the stored one."""
    result = await _start(hass, entry, SOURCE_RECONFIGURE)
    with patch(VALIDATE, return_value=None), patch(SETUP_ENTRY, return_value=True):
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            user_input={**entry.data, "password": "rotated"},
        )
        await hass.async_block_till_done()

    assert result["reason"] == "reconfigure_successful"
    assert entry.data["password"] == "rotated"


async def test_reconfigure_flow_shows_errors(hass: HomeAssistant, entry: MockConfigEntry) -> None:
    """A connection failure keeps the form open with what the user typed."""
    result = await _start(hass, entry, SOURCE_RECONFIGURE)
    with patch(VALIDATE, side_effect=OSError("refused")):
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            user_input={**entry.data, "host": "wrong.lan", "password": ""},
        )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "cannot_connect"}
    suggested = {
        str(key): key.description.get("suggested_value")
        for key in result["data_schema"].schema
        if key.description
    }
    assert suggested["host"] == "wrong.lan"
    assert entry.data["host"] == "localhost"


async def test_options_flow_ignore_startup_unavailable(
    hass: HomeAssistant, entry: MockConfigEntry
) -> None:
    """The startup noise option is off by default and is saved."""
    result = await hass.config_entries.options.async_init(entry.entry_id)
    defaults = {
        str(key): key.default()
        for key in result["data_schema"].schema
        if not isinstance(key.default, vol.Undefined)
    }
    assert defaults["ignore_startup_unavailable"] is False

    result = await hass.config_entries.options.async_configure(
        result["flow_id"], user_input={"ignore_startup_unavailable": True}
    )
    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert entry.options["ignore_startup_unavailable"] is True


async def test_options_flow_filters_can_be_cleared(
    hass: HomeAssistant, entry: MockConfigEntry
) -> None:
    """The form shows the saved filters; the frontend leaves out cleared fields."""
    filters = {
        "included_entity_globs": "sensor.a*\nsensor.b*",
        "included_domains": "light, switch",
        "excluded_entity_globs": "sensor.c*",
        "excluded_domains": "automation",
        "excluded_labels": ["no_export"],
    }
    result = await hass.config_entries.options.async_init(entry.entry_id)
    result = await hass.config_entries.options.async_configure(
        result["flow_id"], user_input=dict(filters)
    )
    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert {key: entry.options[key] for key in filters} == {
        "included_entity_globs": ["sensor.a*", "sensor.b*"],
        "included_domains": ["light", "switch"],
        "excluded_entity_globs": ["sensor.c*"],
        "excluded_domains": ["automation"],
        "excluded_labels": ["no_export"],
    }

    result = await hass.config_entries.options.async_init(entry.entry_id)
    suggested = _suggested_values(result)
    assert suggested["included_domains"] == "light,switch"
    assert suggested["excluded_labels"] == ["no_export"]
    result = await hass.config_entries.options.async_configure(result["flow_id"], user_input={})
    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert all(entry.options[key] == [] for key in filters)


async def test_options_flow_refuses_filters_that_match_nothing(
    hass: HomeAssistant, entry: MockConfigEntry
) -> None:
    """A typo would silently stop the export. The form keeps what was entered."""
    hass.config_entries.async_update_entry(entry, options={"excluded_domains": ["script"]})
    hass.states.async_set("sensor.a", "1")
    result = await hass.config_entries.options.async_init(entry.entry_id)
    result = await hass.config_entries.options.async_configure(
        result["flow_id"], user_input={"included_domains": "sensors", "batch_size": 7}
    )
    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "no_entity_matches"}
    suggested = _suggested_values(result)
    assert suggested["included_domains"] == "sensors"
    assert suggested["excluded_domains"] == ""  # cleared, so it stays cleared
    defaults = {str(key): key.default for key in result["data_schema"].schema}
    assert defaults["batch_size"]() == 7

    result = await hass.config_entries.options.async_configure(
        result["flow_id"], user_input={"included_domains": "sensor"}
    )
    assert result["type"] is FlowResultType.CREATE_ENTRY


def _suggested_values(result: Any) -> dict[str, Any]:
    return {
        str(key): key.description["suggested_value"]
        for key in result["data_schema"].schema
        if key.description
    }
