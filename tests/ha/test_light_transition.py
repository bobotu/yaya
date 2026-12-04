from __future__ import annotations

from typing import Any
from unittest.mock import patch

import pytest

pytest.importorskip("homeassistant")
pytest.importorskip("pytest_homeassistant_custom_component")

from homeassistant.components.light import ATTR_BRIGHTNESS, ATTR_COLOR_TEMP_KELVIN, ATTR_RGB_COLOR, ATTR_TRANSITION
from homeassistant.const import ATTR_ENTITY_ID, CONF_HOST, CONF_PORT
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.yeelight_pro.const import CONF_DEFAULT_LIGHT_TRANSITION, DEFAULT_LIGHT_TRANSITION, DOMAIN
from tests._in_memory_gateway import FixtureGateway

pytestmark = pytest.mark.usefixtures("enable_custom_integrations")


async def _setup_color_light(
    hass: HomeAssistant,
    *,
    is_on: bool = False,
    default_transition: float = DEFAULT_LIGHT_TRANSITION,
) -> tuple[MockConfigEntry, FixtureGateway, str]:
    fixture = {
        "nodes": [
            {
                "id": "light-1",
                "nt": 2,
                "type": 4,
                "name": "Color Light",
                "params": {"p": is_on, "l": 50, "ct": 4000, "c": 0, "m": 1},
            }
        ],
        "groups": [],
        "rooms": [],
    }
    gateway = FixtureGateway(fixture)
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={CONF_HOST: "192.0.2.10", CONF_PORT: 65443},
        options={CONF_DEFAULT_LIGHT_TRANSITION: default_transition},
    )
    entry.add_to_hass(hass)
    with patch("asyncio.open_connection", side_effect=gateway.open_connection):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
    registry = er.async_get(hass)
    entity_id = next(
        item.entity_id
        for item in er.async_entries_for_config_entry(registry, entry.entry_id)
        if item.unique_id.endswith("_light-1_light")
    )
    return entry, gateway, entity_id


@pytest.mark.parametrize(
    ("default_transition", "service", "service_data", "expected_set", "expected_duration"),
    [
        (DEFAULT_LIGHT_TRANSITION, "turn_on", {}, {"p": True}, 500),
        (2.0, "turn_off", {}, {"p": False}, 2000),
        (2.0, "turn_on", {ATTR_TRANSITION: 0}, {"p": True}, 0),
    ],
)
async def test_light_service_sends_configured_or_explicit_transition_duration(
    hass: HomeAssistant,
    default_transition: float,
    service: str,
    service_data: dict[str, Any],
    expected_set: dict[str, Any],
    expected_duration: int,
) -> None:
    entry, gateway, entity_id = await _setup_color_light(
        hass,
        is_on=(service == "turn_off"),
        default_transition=default_transition,
    )
    try:
        await hass.services.async_call(
            "light",
            service,
            {ATTR_ENTITY_ID: entity_id, **service_data},
            blocking=True,
        )
        await hass.async_block_till_done()

        assert len(gateway.set_prop_requests) == 1
        node_cmd = gateway.set_prop_requests[0]["nodes"][0]
        assert node_cmd["set"] == expected_set
        assert node_cmd["duration"] == expected_duration
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


@pytest.mark.parametrize(
    ("is_on", "service_data", "expected_set"),
    [
        (True, {ATTR_BRIGHTNESS: 128}, {"l": 50}),
        (True, {ATTR_COLOR_TEMP_KELVIN: 3000}, {"ct": 3000}),
        (True, {ATTR_BRIGHTNESS: 128, ATTR_COLOR_TEMP_KELVIN: 3000}, {"l": 50, "ct": 3000}),
        (False, {ATTR_BRIGHTNESS: 128}, {"l": 50}),
        (False, {ATTR_COLOR_TEMP_KELVIN: 3000}, {"ct": 3000}),
        (True, {ATTR_RGB_COLOR: (1, 2, 3)}, {"p": True, "c": 0x010203}),
        (False, {ATTR_RGB_COLOR: (1, 2, 3)}, {"p": True, "c": 0x010203}),
        (False, {}, {"p": True}),
    ],
)
async def test_light_turn_on_wire_payload_handles_implicit_and_explicit_power(
    hass: HomeAssistant,
    is_on: bool,
    service_data: dict[str, Any],
    expected_set: dict[str, Any],
) -> None:
    entry, gateway, entity_id = await _setup_color_light(hass, is_on=is_on)
    try:
        await hass.services.async_call(
            "light",
            "turn_on",
            {ATTR_ENTITY_ID: entity_id, **service_data},
            blocking=True,
        )
        await hass.async_block_till_done()

        assert len(gateway.set_prop_requests) == 1
        node_cmd = gateway.set_prop_requests[0]["nodes"][0]
        assert node_cmd["set"] == expected_set
        assert node_cmd["duration"] == 500
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()
