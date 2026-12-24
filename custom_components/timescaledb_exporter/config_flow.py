"""Config flow for TimescaleDB Exporter integration."""

from __future__ import annotations

from collections.abc import Mapping
import logging
from typing import Any

import asyncpg
from homeassistant.config_entries import (
    ConfigEntry,
    ConfigFlow,
    ConfigFlowResult,
    OptionsFlow,
)
from homeassistant.const import CONF_HOST, CONF_PASSWORD, CONF_PORT, CONF_USERNAME
from homeassistant.core import callback
from homeassistant.helpers.selector import (
    BooleanSelector,
    LabelSelector,
    LabelSelectorConfig,
    NumberSelector,
    NumberSelectorConfig,
    NumberSelectorMode,
    TextSelector,
    TextSelectorConfig,
    TextSelectorType,
)
import voluptuous as vol

from .const import (
    CONF_BATCH_SIZE,
    CONF_CHUNK_INTERVAL_HOURS,
    CONF_COMPRESSION_AFTER_DAYS,
    CONF_DATABASE,
    CONF_EXCLUDED_DOMAINS,
    CONF_EXCLUDED_ENTITY_GLOBS,
    CONF_EXCLUDED_LABELS,
    CONF_EXPORTED_EVENT_TYPES,
    CONF_FLUSH_INTERVAL,
    CONF_IGNORE_STARTUP_UNAVAILABLE,
    CONF_INCLUDED_DOMAINS,
    CONF_INCLUDED_ENTITY_GLOBS,
    CONF_RETENTION_DAILY_DAYS,
    CONF_RETENTION_EVENTS_DAYS,
    CONF_RETENTION_HOURLY_DAYS,
    CONF_RETENTION_RAW_DAYS,
    CONF_SPOOL_MAX_MB,
    CONF_SSL,
    DEFAULT_BATCH_SIZE,
    DEFAULT_COMPRESSION_AFTER_DAYS,
    DEFAULT_DATABASE,
    DEFAULT_FLUSH_INTERVAL,
    DEFAULT_IGNORE_STARTUP_UNAVAILABLE,
    DEFAULT_PORT,
    DEFAULT_RETENTION_DAILY_DAYS,
    DEFAULT_RETENTION_EVENTS_DAYS,
    DEFAULT_RETENTION_HOURLY_DAYS,
    DEFAULT_RETENTION_RAW_DAYS,
    DEFAULT_SPOOL_MAX_MB,
    DOMAIN,
    MAX_BATCH_SIZE,
    MAX_SPOOL_MAX_MB,
    MIN_BATCH_SIZE,
    MIN_SPOOL_MAX_MB,
)
from .events import invalid_event_types
from .filters import EntityFilter

_LOGGER = logging.getLogger(__name__)

STEP_USER_DATA_SCHEMA = vol.Schema(
    {
        vol.Required(CONF_HOST): TextSelector(TextSelectorConfig(type=TextSelectorType.TEXT)),
        vol.Required(CONF_PORT, default=DEFAULT_PORT): NumberSelector(
            NumberSelectorConfig(min=1, max=65535, step=1, mode=NumberSelectorMode.BOX)
        ),
        vol.Required(CONF_DATABASE, default=DEFAULT_DATABASE): TextSelector(
            TextSelectorConfig(type=TextSelectorType.TEXT)
        ),
        vol.Required(CONF_USERNAME): TextSelector(TextSelectorConfig(type=TextSelectorType.TEXT)),
        vol.Required(CONF_PASSWORD): TextSelector(
            TextSelectorConfig(type=TextSelectorType.PASSWORD)
        ),
        vol.Optional(CONF_SSL, default=False): BooleanSelector(),
    }
)

# Reconfigure: like the user step, but an empty password keeps the stored one.
STEP_RECONFIGURE_DATA_SCHEMA = vol.Schema(
    {
        vol.Required(CONF_HOST): TextSelector(TextSelectorConfig(type=TextSelectorType.TEXT)),
        vol.Required(CONF_PORT, default=DEFAULT_PORT): NumberSelector(
            NumberSelectorConfig(min=1, max=65535, step=1, mode=NumberSelectorMode.BOX)
        ),
        vol.Required(CONF_DATABASE, default=DEFAULT_DATABASE): TextSelector(
            TextSelectorConfig(type=TextSelectorType.TEXT)
        ),
        vol.Required(CONF_USERNAME): TextSelector(TextSelectorConfig(type=TextSelectorType.TEXT)),
        vol.Optional(CONF_PASSWORD): TextSelector(
            TextSelectorConfig(type=TextSelectorType.PASSWORD)
        ),
        vol.Optional(CONF_SSL, default=False): BooleanSelector(),
    }
)


async def validate_connection(data: dict[str, Any]) -> None:
    """Validate the user input allows us to connect and TimescaleDB is installed."""
    ssl_context: bool | str = "require" if data.get(CONF_SSL) else False
    conn = await asyncpg.connect(
        host=data[CONF_HOST],
        port=int(data[CONF_PORT]),
        user=data[CONF_USERNAME],
        password=data[CONF_PASSWORD],
        database=data[CONF_DATABASE],
        ssl=ssl_context,
        timeout=10,
    )
    try:
        row = await conn.fetchrow(
            "SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') AS installed"
        )
        if not row or not row["installed"]:
            raise TimescaleDBNotInstalled
    finally:
        await conn.close()


class TimescaleDBNotInstalled(Exception):
    """Error raised when TimescaleDB extension is not found."""


async def _async_validate(data: dict[str, Any]) -> dict[str, str]:
    """Validate connection details; return form errors (empty if valid)."""
    try:
        await validate_connection(data)
    except (asyncpg.InvalidPasswordError, asyncpg.InvalidAuthorizationSpecificationError):
        # Before PostgresError: these are subclasses of it.
        return {"base": "invalid_auth"}
    except (OSError, asyncpg.PostgresError, TimeoutError):
        return {"base": "cannot_connect"}
    except TimescaleDBNotInstalled:
        return {"base": "timescaledb_not_installed"}
    except Exception:
        _LOGGER.exception("Unexpected exception during connection validation")
        return {"base": "unknown"}
    return {}


def _unique_id(data: Mapping[str, Any]) -> str:
    return f"{data[CONF_HOST]}:{data[CONF_PORT]}/{data[CONF_DATABASE]}"


def _title(data: Mapping[str, Any]) -> str:
    return f"TimescaleDB ({data[CONF_HOST]})"


class TimescaleDBExporterConfigFlow(ConfigFlow, domain=DOMAIN):
    """Handle a config flow for TimescaleDB Exporter."""

    VERSION = 1
    MINOR_VERSION = 1

    async def async_step_user(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """Handle the initial step."""
        errors: dict[str, str] = {}

        if user_input is not None:
            user_input[CONF_PORT] = int(user_input[CONF_PORT])
            errors = await _async_validate(user_input)
            if not errors:
                await self.async_set_unique_id(_unique_id(user_input))
                self._abort_if_unique_id_configured()

                return self.async_create_entry(
                    title=_title(user_input),
                    data=user_input,
                )

        return self.async_show_form(
            step_id="user",
            data_schema=STEP_USER_DATA_SCHEMA,
            errors=errors,
        )

    async def async_step_reauth(self, entry_data: Mapping[str, Any]) -> ConfigFlowResult:
        """Start reauth after the database rejected the stored credentials."""
        return await self.async_step_reauth_confirm()

    async def async_step_reauth_confirm(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Ask for a new username and password."""
        entry = self._get_reauth_entry()
        errors: dict[str, str] = {}

        if user_input is not None:
            data = {**entry.data, **user_input}
            errors = await _async_validate(data)
            if not errors:
                return self.async_update_reload_and_abort(
                    entry, data=data, reason="reauth_successful"
                )

        schema = vol.Schema(
            {
                vol.Required(
                    CONF_USERNAME, default=entry.data.get(CONF_USERNAME, "")
                ): TextSelector(TextSelectorConfig(type=TextSelectorType.TEXT)),
                vol.Required(CONF_PASSWORD): TextSelector(
                    TextSelectorConfig(type=TextSelectorType.PASSWORD)
                ),
            }
        )
        return self.async_show_form(
            step_id="reauth_confirm",
            data_schema=schema,
            errors=errors,
            description_placeholders={
                "host": str(entry.data.get(CONF_HOST, "")),
                "database": str(entry.data.get(CONF_DATABASE, "")),
            },
        )

    async def async_step_reconfigure(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Change the connection details of the existing entry.

        The password field starts empty; leaving it empty keeps the stored one.
        """
        entry = self._get_reconfigure_entry()
        errors: dict[str, str] = {}

        if user_input is not None:
            data = dict(user_input)
            data[CONF_PORT] = int(data[CONF_PORT])
            if not data.get(CONF_PASSWORD):
                data[CONF_PASSWORD] = entry.data.get(CONF_PASSWORD, "")
            errors = await _async_validate(data)
            if not errors:
                return self.async_update_reload_and_abort(
                    entry,
                    unique_id=_unique_id(data),
                    title=_title(data),
                    data=data,
                    reason="reconfigure_successful",
                )
            suggested = {k: v for k, v in user_input.items() if k != CONF_PASSWORD}
        else:
            suggested = {k: v for k, v in entry.data.items() if k != CONF_PASSWORD}

        return self.async_show_form(
            step_id="reconfigure",
            data_schema=self.add_suggested_values_to_schema(
                STEP_RECONFIGURE_DATA_SCHEMA, suggested
            ),
            errors=errors,
        )

    @staticmethod
    @callback
    def async_get_options_flow(config_entry: ConfigEntry) -> OptionsFlow:
        """Create the options flow."""
        return TimescaleDBExporterOptionsFlow()


def _split(text: str, separator: str) -> list[str]:
    return [part.strip() for part in text.split(separator) if part.strip()]


def _suggested(value: Any) -> dict[str, Any]:
    return {"suggested_value": value}


class TimescaleDBExporterOptionsFlow(OptionsFlow):
    """Handle options flow for TimescaleDB Exporter."""

    async def async_step_init(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """Manage the options."""
        errors: dict[str, str] = {}
        placeholders = {"event_types": ""}
        if user_input is not None:
            event_types = list(
                dict.fromkeys(_split(user_input.get(CONF_EXPORTED_EVENT_TYPES, ""), "\n"))
            )
            user_input[CONF_EXPORTED_EVENT_TYPES] = event_types
            if invalid := invalid_event_types(event_types):
                errors[CONF_EXPORTED_EVENT_TYPES] = "unsupported_event_types"
                placeholders["event_types"] = ", ".join(invalid)
            for key in (CONF_INCLUDED_ENTITY_GLOBS, CONF_EXCLUDED_ENTITY_GLOBS):
                user_input[key] = _split(user_input.get(key, ""), "\n")
            for key in (CONF_INCLUDED_DOMAINS, CONF_EXCLUDED_DOMAINS):
                user_input[key] = _split(user_input.get(key, ""), ",")
            user_input.setdefault(CONF_EXCLUDED_LABELS, [])
            # A typo in the include filters would silently stop the export.
            entity_filter = EntityFilter(self.hass, user_input)
            entity_ids = self.hass.states.async_entity_ids()
            if (
                entity_filter.has_includes
                and entity_ids
                and all(entity_filter.is_excluded(entity_id) for entity_id in entity_ids)
            ):
                errors["base"] = "no_entity_matches"
            # Cast numeric fields
            for key in (
                CONF_BATCH_SIZE,
                CONF_FLUSH_INTERVAL,
                CONF_COMPRESSION_AFTER_DAYS,
                CONF_RETENTION_RAW_DAYS,
                CONF_RETENTION_HOURLY_DAYS,
                CONF_RETENTION_DAILY_DAYS,
                CONF_RETENTION_EVENTS_DAYS,
                CONF_CHUNK_INTERVAL_HOURS,
                CONF_SPOOL_MAX_MB,
            ):
                if key in user_input:
                    user_input[key] = int(user_input[key])
            if not errors:
                return self.async_create_entry(data=user_input)

        # After an error, show what was submitted.
        current = self.config_entry.options if user_input is None else user_input

        options_schema = vol.Schema(
            {
                vol.Optional(
                    CONF_BATCH_SIZE,
                    default=current.get(CONF_BATCH_SIZE, DEFAULT_BATCH_SIZE),
                ): NumberSelector(
                    NumberSelectorConfig(
                        min=MIN_BATCH_SIZE,
                        max=MAX_BATCH_SIZE,
                        step=1,
                        mode=NumberSelectorMode.BOX,
                    )
                ),
                vol.Optional(
                    CONF_FLUSH_INTERVAL,
                    default=current.get(CONF_FLUSH_INTERVAL, DEFAULT_FLUSH_INTERVAL),
                ): NumberSelector(
                    NumberSelectorConfig(min=1, max=60, step=1, mode=NumberSelectorMode.SLIDER)
                ),
                # Suggested, not defaults: a default would come back when it's cleared.
                vol.Optional(
                    CONF_INCLUDED_ENTITY_GLOBS,
                    description=_suggested("\n".join(current.get(CONF_INCLUDED_ENTITY_GLOBS, []))),
                ): TextSelector(TextSelectorConfig(type=TextSelectorType.TEXT, multiline=True)),
                vol.Optional(
                    CONF_INCLUDED_DOMAINS,
                    description=_suggested(",".join(current.get(CONF_INCLUDED_DOMAINS, []))),
                ): TextSelector(TextSelectorConfig(type=TextSelectorType.TEXT)),
                vol.Optional(
                    CONF_EXCLUDED_ENTITY_GLOBS,
                    description=_suggested("\n".join(current.get(CONF_EXCLUDED_ENTITY_GLOBS, []))),
                ): TextSelector(TextSelectorConfig(type=TextSelectorType.TEXT, multiline=True)),
                vol.Optional(
                    CONF_EXCLUDED_DOMAINS,
                    description=_suggested(",".join(current.get(CONF_EXCLUDED_DOMAINS, []))),
                ): TextSelector(TextSelectorConfig(type=TextSelectorType.TEXT)),
                vol.Optional(
                    CONF_EXCLUDED_LABELS,
                    description=_suggested(current.get(CONF_EXCLUDED_LABELS, [])),
                ): LabelSelector(LabelSelectorConfig(multiple=True)),
                vol.Optional(
                    CONF_COMPRESSION_AFTER_DAYS,
                    default=current.get(
                        CONF_COMPRESSION_AFTER_DAYS, DEFAULT_COMPRESSION_AFTER_DAYS
                    ),
                ): NumberSelector(
                    NumberSelectorConfig(min=1, max=365, step=1, mode=NumberSelectorMode.BOX)
                ),
                vol.Optional(
                    CONF_RETENTION_RAW_DAYS,
                    default=current.get(CONF_RETENTION_RAW_DAYS, DEFAULT_RETENTION_RAW_DAYS),
                ): NumberSelector(
                    NumberSelectorConfig(min=0, max=3650, step=1, mode=NumberSelectorMode.BOX)
                ),
                vol.Optional(
                    CONF_RETENTION_HOURLY_DAYS,
                    default=current.get(CONF_RETENTION_HOURLY_DAYS, DEFAULT_RETENTION_HOURLY_DAYS),
                ): NumberSelector(
                    NumberSelectorConfig(min=0, max=3650, step=1, mode=NumberSelectorMode.BOX)
                ),
                vol.Optional(
                    CONF_RETENTION_DAILY_DAYS,
                    default=current.get(CONF_RETENTION_DAILY_DAYS, DEFAULT_RETENTION_DAILY_DAYS),
                ): NumberSelector(
                    NumberSelectorConfig(min=0, max=3650, step=1, mode=NumberSelectorMode.BOX)
                ),
                vol.Optional(
                    CONF_SPOOL_MAX_MB,
                    default=current.get(CONF_SPOOL_MAX_MB, DEFAULT_SPOOL_MAX_MB),
                ): NumberSelector(
                    NumberSelectorConfig(
                        min=MIN_SPOOL_MAX_MB,
                        max=MAX_SPOOL_MAX_MB,
                        step=1,
                        mode=NumberSelectorMode.BOX,
                        unit_of_measurement="MiB",
                    )
                ),
                vol.Optional(
                    CONF_IGNORE_STARTUP_UNAVAILABLE,
                    default=current.get(
                        CONF_IGNORE_STARTUP_UNAVAILABLE, DEFAULT_IGNORE_STARTUP_UNAVAILABLE
                    ),
                ): BooleanSelector(),
                vol.Optional(
                    CONF_EXPORTED_EVENT_TYPES,
                    description=_suggested("\n".join(current.get(CONF_EXPORTED_EVENT_TYPES, []))),
                ): TextSelector(TextSelectorConfig(type=TextSelectorType.TEXT, multiline=True)),
                vol.Optional(
                    CONF_RETENTION_EVENTS_DAYS,
                    default=current.get(CONF_RETENTION_EVENTS_DAYS, DEFAULT_RETENTION_EVENTS_DAYS),
                ): NumberSelector(
                    NumberSelectorConfig(min=0, max=3650, step=1, mode=NumberSelectorMode.BOX)
                ),
            }
        )

        return self.async_show_form(
            step_id="init",
            data_schema=options_schema,
            errors=errors,
            description_placeholders=placeholders,
        )
