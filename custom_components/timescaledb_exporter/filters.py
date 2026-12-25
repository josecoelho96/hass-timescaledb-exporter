"""Which entities' state changes are exported (WP9)."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from fnmatch import fnmatchcase
from typing import Any

from homeassistant.core import Event, HomeAssistant, callback
from homeassistant.helpers import (
    area_registry as ar,
    device_registry as dr,
    entity_registry as er,
)

from .const import (
    CONF_EXCLUDED_DOMAINS,
    CONF_EXCLUDED_ENTITY_GLOBS,
    CONF_EXCLUDED_LABELS,
    CONF_INCLUDED_DOMAINS,
    CONF_INCLUDED_ENTITY_GLOBS,
)
from .registry import entity_area_id


class EntityFilter:
    """Apply the include filters, then the exclusions.

    Without include filters every entity is included. With them, one match is
    enough. An exclusion always wins over an inclusion.
    """

    def __init__(self, hass: HomeAssistant, options: Mapping[str, Any]) -> None:
        """Initialize from the config entry's options."""
        self._hass = hass
        # The answer per entity_id: this is asked for every state change.
        self._cache: dict[str, bool] = {}
        self.async_update(options)

    @callback
    def async_update(self, options: Mapping[str, Any]) -> None:
        """Use new options."""
        self._included_globs: list[str] = list(options.get(CONF_INCLUDED_ENTITY_GLOBS, []))
        self._included_domains = set(options.get(CONF_INCLUDED_DOMAINS, []))
        self._excluded_globs: list[str] = list(options.get(CONF_EXCLUDED_ENTITY_GLOBS, []))
        self._excluded_domains = set(options.get(CONF_EXCLUDED_DOMAINS, []))
        self._excluded_labels = set(options.get(CONF_EXCLUDED_LABELS, []))
        self._cache.clear()

    @callback
    def async_setup_listeners(self) -> Callable[[], None]:
        """Follow label changes in the registries. Returns an unsubscribe callback."""

        @callback
        def _registry_updated(_event: Event[Any]) -> None:
            self._cache.clear()

        bus = self._hass.bus
        unsubs = [
            bus.async_listen(er.EVENT_ENTITY_REGISTRY_UPDATED, _registry_updated),
            bus.async_listen(dr.EVENT_DEVICE_REGISTRY_UPDATED, _registry_updated),
            bus.async_listen(ar.EVENT_AREA_REGISTRY_UPDATED, _registry_updated),
        ]

        @callback
        def _unsubscribe() -> None:
            for unsub in unsubs:
                unsub()

        return _unsubscribe

    @property
    def has_includes(self) -> bool:
        """Return True if only matching entities are exported."""
        return bool(self._included_globs or self._included_domains)

    @callback
    def is_excluded(self, entity_id: str) -> bool:
        """Return True if the entity's states must not be exported."""
        excluded = self._cache.get(entity_id)
        if excluded is None:
            excluded = self._cache[entity_id] = self._evaluate(entity_id)
        return excluded

    def _evaluate(self, entity_id: str) -> bool:
        if self.has_includes and not _matches(
            entity_id, self._included_domains, self._included_globs
        ):
            return True
        if _matches(entity_id, self._excluded_domains, self._excluded_globs):
            return True
        return bool(self._excluded_labels) and not self._excluded_labels.isdisjoint(
            self._labels(entity_id)
        )

    def _labels(self, entity_id: str) -> set[str]:
        """Return the labels of the entity, its device and its area.

        Home Assistant's label targets cover the same ones.
        """
        entry = er.async_get(self._hass).async_get(entity_id)
        if entry is None:
            return set()
        labels = set(entry.labels)
        devices = dr.async_get(self._hass)
        if entry.device_id and (device := devices.async_get(entry.device_id)):
            labels |= device.labels
        area_id = entity_area_id(self._hass, entry, devices)
        if area_id and (area := ar.async_get(self._hass).async_get_area(area_id)):
            labels |= area.labels
        return labels


def _matches(entity_id: str, domains: set[str], globs: list[str]) -> bool:
    return entity_id.split(".", 1)[0] in domains or any(
        fnmatchcase(entity_id, glob) for glob in globs
    )
