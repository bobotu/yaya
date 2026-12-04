from __future__ import annotations

from typing import Any
from unittest.mock import patch

import pytest

pytest.importorskip("homeassistant")
pytest.importorskip("pytest_homeassistant_custom_component")

from homeassistant.const import ATTR_ENTITY_ID, CONF_HOST, CONF_PORT, STATE_UNAVAILABLE
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.yeelight_pro.climate import YeelightProAirConditioner
from custom_components.yeelight_pro.const import DOMAIN
from custom_components.yeelight_pro.entity import (
    GatewayTimeoutError,
    GatewayUnavailableError,
    InvalidCommandError,
    NodeUnavailableError,
    ProtocolActionError,
)
from custom_components.yeelight_pro.light import YeelightProLight
from tests._in_memory_gateway import FixtureGateway

pytestmark = pytest.mark.usefixtures("enable_custom_integrations")


async def _setup_entry_with_gateway(hass: HomeAssistant, gateway: FixtureGateway) -> MockConfigEntry:
    entry = MockConfigEntry(domain=DOMAIN, data={CONF_HOST: "192.0.2.10", CONF_PORT: 65443}, options={})
    entry.add_to_hass(hass)
    with patch("asyncio.open_connection", side_effect=gateway.open_connection):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
    return entry


def _entity_id(hass: HomeAssistant, entry_id: str, suffix: str) -> str:
    registry = er.async_get(hass)
    return next(
        item.entity_id
        for item in er.async_entries_for_config_entry(registry, entry_id)
        if item.unique_id.endswith(suffix)
    )


@pytest.mark.parametrize(
    ("failure_mode", "ha_error", "translation_key"),
    [
        ("gateway_error", ProtocolActionError, "gateway_protocol_error"),
        ("disconnect", GatewayUnavailableError, "gateway_unavailable"),
        ("timeout", GatewayTimeoutError, "gateway_request_timeout"),
    ],
)
async def test_light_service_maps_gateway_wire_failures(
    hass: HomeAssistant,
    failure_mode: str,
    ha_error: type[Exception],
    translation_key: str,
) -> None:
    def on_set_prop(gw: FixtureGateway, req: dict[str, Any]) -> bool:
        if failure_mode == "gateway_error":
            gw.send_json({"id": req["id"], "result": "error", "data": "rejected"})
            return True
        if failure_mode == "disconnect":
            gw.drop_connection()
            return True
        if failure_mode == "timeout":
            return True  # withhold reply
        return False

    gateway = FixtureGateway(
        {"nodes": [{"id": "light-1", "nt": 2, "type": 3, "name": "Light", "params": {"p": True}}]},
        on_set_prop=on_set_prop,
    )
    entry = await _setup_entry_with_gateway(hass, gateway)
    try:
        if failure_mode == "timeout":
            entry.runtime_data.client.transport.request_timeout = 0.05
        light_entity_id = _entity_id(hass, entry.entry_id, "_light-1_light")

        with pytest.raises(ha_error) as err:
            await hass.services.async_call(
                "light",
                "turn_off",
                {ATTR_ENTITY_ID: light_entity_id},
                blocking=True,
            )

        assert err.value.translation_key == translation_key
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_invalid_fan_mode_and_offline_node_raise_action_errors(hass: HomeAssistant) -> None:
    gateway = FixtureGateway(
        {
            "nodes": [
                {"id": "light-1", "nt": 2, "type": 3, "name": "Light", "params": {"p": False}},
                {
                    "id": "air-1",
                    "nt": 2,
                    "type": 15,
                    "name": "AC",
                    "params": {"1-aco": True, "1-acp": False, "1-acm": 1, "1-actt": 24, "1-acf": 2},
                },
            ]
        }
    )
    entry = await _setup_entry_with_gateway(hass, gateway)
    try:
        coordinator = entry.runtime_data
        ac_entity = YeelightProAirConditioner(coordinator, coordinator.node("air-1"), index=1, primary_entity=True)
        with pytest.raises(InvalidCommandError) as invalid_err:
            await ac_entity.async_set_fan_mode("unsupported_speed")
        assert invalid_err.value.translation_key == "invalid_gateway_command"

        light_node = coordinator.node("light-1")
        assert light_node is not None
        light_entity = YeelightProLight(coordinator, light_node)
        light_entity_id = _entity_id(hass, entry.entry_id, "_light-1_light")

        gateway.push_prop([{"id": "light-1", "nt": 2, "o": False, "params": {"p": False}}])
        await hass.async_block_till_done()
        assert hass.states.get(light_entity_id).state == STATE_UNAVAILABLE

        with pytest.raises(NodeUnavailableError) as offline_err:
            await light_entity.async_turn_on()
        assert offline_err.value.translation_key == "node_unavailable"
        assert offline_err.value.translation_placeholders == {"node_id": "light-1"}
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()
