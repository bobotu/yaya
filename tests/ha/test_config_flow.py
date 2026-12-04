from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

pytest.importorskip("homeassistant")
pytest.importorskip("pytest_homeassistant_custom_component")

from homeassistant import data_entry_flow
from homeassistant.const import ATTR_ENTITY_ID, CONF_HOST, CONF_PORT, UnitOfTime
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers import selector
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.yeelight_pro.const import (
    CONF_DEFAULT_LIGHT_TRANSITION,
    CONF_IMPORT_ROOM_IDS,
    CONF_LIGHT_BATCH_DELAY_STEP_MS,
    CONF_REVERSED_DREAM_CURTAIN_NODE_IDS,
    CONF_SWITCH_MODES,
    CONF_WIRELESS_SWITCH_NODE_IDS,
    DEFAULT_LIGHT_BATCH_DELAY_STEP_MS,
    DEFAULT_LIGHT_TRANSITION,
    DOMAIN,
    SWITCH_MODE_RELAY,
    SWITCH_MODE_WIRELESS,
)
from tests._in_memory_gateway import FixtureGateway

pytestmark = pytest.mark.usefixtures("enable_custom_integrations")


def _load_fixture() -> dict[str, Any]:
    return json.loads((Path(__file__).parents[1] / "unit" / "fixtures" / "topology-direct.json").read_text())


async def test_config_flow_discovers_gateway_and_creates_entry(hass: HomeAssistant) -> None:
    gateway = FixtureGateway(_load_fixture())

    with patch("asyncio.open_connection", side_effect=gateway.open_connection):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": "user"},
            data={CONF_HOST: "192.0.2.10", CONF_PORT: 65443},
        )

        assert result["type"] is data_entry_flow.FlowResultType.FORM
        assert result["step_id"] == "import_filter"

        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                CONF_IMPORT_ROOM_IDS: ["room-1"],
                CONF_DEFAULT_LIGHT_TRANSITION: DEFAULT_LIGHT_TRANSITION,
                CONF_LIGHT_BATCH_DELAY_STEP_MS: DEFAULT_LIGHT_BATCH_DELAY_STEP_MS,
                CONF_WIRELESS_SWITCH_NODE_IDS: ["switch-1"],
            },
        )
        await hass.async_block_till_done()

        assert ("192.0.2.10", 65443) in gateway.connected_endpoints
        assert result["type"] is data_entry_flow.FlowResultType.CREATE_ENTRY
        assert result["title"] == "192.0.2.10"
        assert result["data"] == {CONF_HOST: "192.0.2.10", CONF_PORT: 65443}
        assert result["options"] == {
            CONF_DEFAULT_LIGHT_TRANSITION: DEFAULT_LIGHT_TRANSITION,
            CONF_LIGHT_BATCH_DELAY_STEP_MS: DEFAULT_LIGHT_BATCH_DELAY_STEP_MS,
            CONF_IMPORT_ROOM_IDS: ["room-1"],
            CONF_SWITCH_MODES: {
                "switch-1": SWITCH_MODE_WIRELESS,
                "double-switch-1": SWITCH_MODE_RELAY,
            },
        }
        await hass.config_entries.async_unload(result["result"].entry_id)
        await hass.async_block_till_done()


async def test_config_flow_import_filter_defaults_to_all_rooms(hass: HomeAssistant) -> None:
    gateway = FixtureGateway(_load_fixture())

    with patch("asyncio.open_connection", side_effect=gateway.open_connection):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": "user"},
            data={CONF_HOST: "192.0.2.10", CONF_PORT: 65443},
        )

    schema = result["data_schema"].schema
    import_room_marker = next(marker for marker in schema if marker.schema == CONF_IMPORT_ROOM_IDS)
    wireless_marker = next(marker for marker in schema if marker.schema == CONF_WIRELESS_SWITCH_NODE_IDS)
    transition_marker = next(marker for marker in schema if marker.schema == CONF_DEFAULT_LIGHT_TRANSITION)
    delay_step_marker = next(marker for marker in schema if marker.schema == CONF_LIGHT_BATCH_DELAY_STEP_MS)
    assert sorted(import_room_marker.default()) == ["room-1", "room-2"]
    assert wireless_marker.default() == []
    assert transition_marker.default() == DEFAULT_LIGHT_TRANSITION
    assert delay_step_marker.default() == DEFAULT_LIGHT_BATCH_DELAY_STEP_MS
    transition_selector = schema[transition_marker]
    assert isinstance(transition_selector, selector.NumberSelector)
    assert transition_selector.config == {
        "min": 0,
        "max": 10,
        "step": 0.1,
        "mode": selector.NumberSelectorMode.BOX,
        "unit_of_measurement": UnitOfTime.SECONDS,
    }
    delay_step_selector = schema[delay_step_marker]
    assert isinstance(delay_step_selector, selector.NumberSelector)
    assert delay_step_selector.config == {
        "min": 0,
        "max": 250,
        "step": 5,
        "mode": selector.NumberSelectorMode.BOX,
        "unit_of_measurement": UnitOfTime.MILLISECONDS,
    }


async def test_config_flow_reports_connection_failure(hass: HomeAssistant) -> None:
    async def failing_connect(host: str, port: int, **kwargs: Any) -> Any:
        raise OSError("connection refused")

    with patch("asyncio.open_connection", side_effect=failing_connect):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": "user"},
            data={CONF_HOST: "192.0.2.11", CONF_PORT: 65443},
        )

    assert result["type"] is data_entry_flow.FlowResultType.FORM
    assert result["errors"] == {"base": "cannot_connect"}


async def test_options_flow_updates_switch_modes_and_preserves_curtain_reversal(hass: HomeAssistant) -> None:
    gateway = FixtureGateway(_load_fixture())
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={CONF_HOST: "192.0.2.10", CONF_PORT: 65443},
        options={
            CONF_IMPORT_ROOM_IDS: ["room-1"],
            CONF_SWITCH_MODES: {
                "switch-1": SWITCH_MODE_WIRELESS,
                "double-switch-1": SWITCH_MODE_RELAY,
            },
            CONF_REVERSED_DREAM_CURTAIN_NODE_IDS: ["curtain-1"],
        },
    )
    entry.add_to_hass(hass)

    with patch("asyncio.open_connection", side_effect=gateway.open_connection):
        result = await hass.config_entries.options.async_init(entry.entry_id)

        schema = result["data_schema"].schema
        import_room_marker = next(marker for marker in schema if marker.schema == CONF_IMPORT_ROOM_IDS)
        wireless_marker = next(marker for marker in schema if marker.schema == CONF_WIRELESS_SWITCH_NODE_IDS)
        transition_marker = next(marker for marker in schema if marker.schema == CONF_DEFAULT_LIGHT_TRANSITION)
        delay_step_marker = next(marker for marker in schema if marker.schema == CONF_LIGHT_BATCH_DELAY_STEP_MS)
        assert import_room_marker.default() == ["room-1"]
        assert wireless_marker.default() == ["switch-1"]
        assert transition_marker.default() == DEFAULT_LIGHT_TRANSITION
        assert delay_step_marker.default() == DEFAULT_LIGHT_BATCH_DELAY_STEP_MS

        result = await hass.config_entries.options.async_configure(
            result["flow_id"],
            {
                CONF_IMPORT_ROOM_IDS: ["room-2"],
                CONF_DEFAULT_LIGHT_TRANSITION: 2.0,
                CONF_LIGHT_BATCH_DELAY_STEP_MS: 125,
                CONF_WIRELESS_SWITCH_NODE_IDS: ["double-switch-1"],
            },
        )

    assert result["type"] is data_entry_flow.FlowResultType.CREATE_ENTRY
    assert result["data"] == {
        CONF_DEFAULT_LIGHT_TRANSITION: 2.0,
        CONF_LIGHT_BATCH_DELAY_STEP_MS: 125,
        CONF_IMPORT_ROOM_IDS: ["room-2"],
        CONF_SWITCH_MODES: {
            "switch-1": SWITCH_MODE_RELAY,
            "double-switch-1": SWITCH_MODE_WIRELESS,
        },
        CONF_REVERSED_DREAM_CURTAIN_NODE_IDS: ["curtain-1"],
    }


async def test_configured_light_batch_delay_step_applies_to_multi_light_service(hass: HomeAssistant) -> None:
    fixture = {
        "nodes": [
            {"id": "light-1", "nt": 2, "type": 3, "name": "One", "params": {"p": False}},
            {"id": "light-2", "nt": 2, "type": 3, "name": "Two", "params": {"p": False}},
        ],
        "groups": [],
        "rooms": [],
    }
    gateway = FixtureGateway(fixture)
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={CONF_HOST: "192.0.2.10", CONF_PORT: 65443},
        options={CONF_LIGHT_BATCH_DELAY_STEP_MS: 125},
    )
    entry.add_to_hass(hass)

    with patch("asyncio.open_connection", side_effect=gateway.open_connection):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()

        try:
            registry = er.async_get(hass)
            entries = {
                item.unique_id: item.entity_id for item in er.async_entries_for_config_entry(registry, entry.entry_id)
            }
            light_1 = next(eid for uid, eid in entries.items() if uid.endswith("_light-1_light"))
            light_2 = next(eid for uid, eid in entries.items() if uid.endswith("_light-2_light"))

            await hass.services.async_call(
                "light",
                "turn_on",
                {ATTR_ENTITY_ID: [light_1, light_2]},
                blocking=True,
            )
            await hass.async_block_till_done()

            assert len(gateway.set_prop_requests) == 1
            assert [item["delay"] for item in gateway.set_prop_requests[0]["nodes"]] == [125, 0]
        finally:
            await hass.config_entries.async_unload(entry.entry_id)
            await hass.async_block_till_done()
