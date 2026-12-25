"""Tests for the include, exclude and label filters (WP9)."""

from __future__ import annotations

from typing import Any
from unittest.mock import patch

from homeassistant.core import HomeAssistant
from homeassistant.helpers import (
    area_registry as ar,
    device_registry as dr,
    entity_registry as er,
    label_registry as lr,
)
import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.timescaledb_exporter.filters import EntityFilter


@pytest.mark.parametrize(
    ("options", "exported"),
    [
        ({}, {"sensor.power_tv", "sensor.debug_x", "light.a"}),
        ({"excluded_domains": ["light"]}, {"sensor.power_tv", "sensor.debug_x"}),
        ({"excluded_entity_globs": ["sensor.debug_*"]}, {"sensor.power_tv", "light.a"}),
        ({"included_domains": ["sensor"]}, {"sensor.power_tv", "sensor.debug_x"}),
        ({"included_entity_globs": ["*.power_*"]}, {"sensor.power_tv"}),
        # One matching include filter is enough.
        (
            {"included_domains": ["light"], "included_entity_globs": ["sensor.power_*"]},
            {"sensor.power_tv", "light.a"},
        ),
        # An exclusion wins, whichever of the two is more specific.
        (
            {"included_domains": ["sensor"], "excluded_entity_globs": ["sensor.debug_*"]},
            {"sensor.power_tv"},
        ),
        ({"included_entity_globs": ["light.a"], "excluded_domains": ["light"]}, set()),
        ({"included_domains": ["sensors"]}, set()),
    ],
)
def test_domains_and_patterns(
    hass: HomeAssistant, options: dict[str, Any], exported: set[str]
) -> None:
    entity_filter = EntityFilter(hass, options)
    entities = {"sensor.power_tv", "sensor.debug_x", "light.a"}
    assert {e for e in entities if not entity_filter.is_excluded(e)} == exported


def test_new_options_replace_the_old_ones(hass: HomeAssistant) -> None:
    entity_filter = EntityFilter(hass, {"excluded_domains": ["light"]})
    assert entity_filter.is_excluded("light.a")
    entity_filter.async_update({"excluded_domains": ["sensor"]})
    assert not entity_filter.is_excluded("light.a")
    assert entity_filter.is_excluded("sensor.a")


async def test_labels_of_the_entity_its_device_and_its_area(hass: HomeAssistant) -> None:
    """Label changes apply at once, including when the label is deleted."""
    label = lr.async_get(hass).async_create("No export").label_id
    config_entry = MockConfigEntry(domain="test")
    config_entry.add_to_hass(hass)
    areas, devices, entities = ar.async_get(hass), dr.async_get(hass), er.async_get(hass)
    area = areas.async_create("Garage")
    device = devices.async_get_or_create(
        config_entry_id=config_entry.entry_id, identifiers={("test", "1")}
    )
    entity_id = entities.async_get_or_create(
        "sensor",
        "test",
        "1",
        device_id=device.id,
        config_entry=config_entry,
        original_name="Power",
    ).entity_id

    entity_filter = EntityFilter(hass, {"excluded_labels": [label]})
    unsub = entity_filter.async_setup_listeners()
    assert not entity_filter.is_excluded(entity_id)
    assert not entity_filter.is_excluded("sensor.without_registry_entry")

    entities.async_update_entity(entity_id, labels={label, "other"})
    assert entity_filter.is_excluded(entity_id)
    entities.async_update_entity(entity_id, labels={"other"})
    assert not entity_filter.is_excluded(entity_id)

    devices.async_update_device(device.id, labels={label})
    assert entity_filter.is_excluded(entity_id)
    devices.async_update_device(device.id, labels=set())
    assert not entity_filter.is_excluded(entity_id)

    areas.async_update(area.id, labels={label})
    assert not entity_filter.is_excluded(entity_id)
    devices.async_update_device(device.id, area_id=area.id)  # through its device
    assert entity_filter.is_excluded(entity_id)
    other_area = areas.async_create("Kitchen")
    entities.async_update_entity(entity_id, area_id=other_area.id)  # its own area wins
    assert not entity_filter.is_excluded(entity_id)
    entities.async_update_entity(entity_id, area_id=area.id)
    assert entity_filter.is_excluded(entity_id)

    lr.async_get(hass).async_delete(label)
    await hass.async_block_till_done()
    assert not entity_filter.is_excluded(entity_id)
    unsub()


def test_the_registries_are_not_read_for_every_state_change(hass: HomeAssistant) -> None:
    entity_filter = EntityFilter(hass, {"excluded_labels": ["x"]})
    with patch.object(entity_filter, "_labels", return_value={"x"}) as labels:
        assert entity_filter.is_excluded("sensor.a")
        assert entity_filter.is_excluded("sensor.a")
    labels.assert_called_once_with("sensor.a")
