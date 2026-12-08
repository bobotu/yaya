from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from copy import deepcopy
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

pytest.importorskip("homeassistant")
pytest.importorskip("pytest_homeassistant_custom_component")

from homeassistant.components.button import ButtonDeviceClass
from homeassistant.components.climate.const import ATTR_FAN_MODE, FAN_AUTO, FAN_HIGH, FAN_LOW, FAN_MEDIUM, HVACMode
from homeassistant.components.cover import ATTR_POSITION, CoverEntityFeature
from homeassistant.components.light import (
    ATTR_BRIGHTNESS,
    ATTR_COLOR_TEMP_KELVIN,
    ATTR_FLASH,
    ATTR_TRANSITION,
    FLASH_SHORT,
)
from homeassistant.const import (
    ATTR_ENTITY_ID,
    CONF_HOST,
    CONF_PORT,
    STATE_OFF,
    STATE_ON,
    STATE_UNAVAILABLE,
    STATE_UNKNOWN,
)
from homeassistant.core import Event, HomeAssistant
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.entity import EntityCategory
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.yeelight_pro.client import ClientState, WriteGuard
from custom_components.yeelight_pro.const import (
    CONF_IMPORT_ROOM_IDS,
    CONF_REVERSED_DREAM_CURTAIN_NODE_IDS,
    CONF_SWITCH_MODES,
    DOMAIN,
    EVENT_YEELIGHT_PRO,
    SWITCH_MODE_WIRELESS,
)
from custom_components.yeelight_pro.entity import NodeUnavailableError, ProtocolActionError
from custom_components.yeelight_pro.helpers import node_unique_id
from custom_components.yeelight_pro.light import YeelightProLight
from custom_components.yeelight_pro.protocol import (
    BlinkType,
    GatewayEvent,
    GatewaySnapshot,
    MotorAction,
    Node,
    NodeCommand,
    PropertyChange,
    ProtocolError,
    blink_action,
    motor_adjust_action,
)

pytestmark = pytest.mark.usefixtures("enable_custom_integrations")


class FakeGateway:
    def __init__(self, fixture: dict[str, Any]) -> None:
        self.fixture = fixture
        self.snapshot = GatewaySnapshot()
        self.guard = WriteGuard()
        self.state = ClientState.DISCONNECTED
        self.last_full_sync_at = None
        self.last_full_sync_source = None
        self.last_disconnect_error = None
        self.connected = False
        self.commands: list[NodeCommand] = []
        self.next_set_node_props_error: Exception | None = None
        self.block_set_node_props = False
        self.set_node_props_concurrent = asyncio.Event()
        self.release_set_node_props = asyncio.Event()
        self.max_concurrent_set_node_props = 0
        self._active_set_node_props = 0
        self.sync_kwargs: list[dict[str, Any]] = []
        self.reconcile_kwargs: list[dict[str, Any]] = []
        self._now_offset = 0.0
        self._event_listeners: list[Any] = []
        self._state_listeners: list[Any] = []
        self._topology_listeners: list[Any] = []
        self._nodes_listeners: list[Any] = []
        self._closed = asyncio.Event()

    @property
    def is_connected(self) -> bool:
        return self.connected

    async def connect(self) -> None:
        self.connected = True
        self._closed.clear()
        self.state = ClientState.SYNCING
        self._notify_state(ClientState.SYNCING)

    async def close(self) -> None:
        self.connected = False
        self.guard.clear()
        self.state = ClientState.CLOSED
        self._closed.set()

    async def run_forever(self, **kwargs: Any) -> None:
        await self._closed.wait()

    async def sync(self, **kwargs: Any) -> None:
        self.sync_kwargs.append(kwargs)
        self.guard.clear()
        self.snapshot.apply_topology(self.fixture, replace_existing=True)
        self.last_full_sync_source = "poll"
        self.state = ClientState.READY
        self._notify_state(ClientState.READY)
        self._notify_topology()

    async def reconcile_properties(self, **kwargs: Any) -> None:
        self.reconcile_kwargs.append(kwargs)
        now = asyncio.get_running_loop().time() + self._now_offset
        before = self._nodes_by_key()
        nodes_msg = self.guard.filter_message({"nodes": self.fixture.get("nodes", [])}, now=now)
        changed = set(self.snapshot.apply_properties(nodes_msg))
        combined: dict[str, Any] = {"method": "reconcile", "nodes": nodes_msg.get("nodes", [])}
        if kwargs.get("include_groups", True) and self.fixture.get("groups"):
            groups_msg = self.guard.filter_message({"groups": self.fixture.get("groups", [])}, now=now)
            changed.update(self.snapshot.apply_groups(groups_msg))
            combined["groups"] = groups_msg.get("groups", [])
        self._emit_changes(before, changed, combined)

    async def set_node_props(
        self,
        node_id: str | int,
        props: dict[str, Any],
        *,
        nt: int = 2,
        duration: int | None = None,
    ) -> dict[str, Any]:
        self.commands.append(NodeCommand(id=node_id, nt=nt, props=props, duration=duration))
        self._active_set_node_props += 1
        self.max_concurrent_set_node_props = max(self.max_concurrent_set_node_props, self._active_set_node_props)
        if self._active_set_node_props >= 2:
            self.set_node_props_concurrent.set()
        try:
            if self.block_set_node_props:
                await self.release_set_node_props.wait()
            if self.next_set_node_props_error is not None:
                error = self.next_set_node_props_error
                self.next_set_node_props_error = None
                raise error
            before = self._nodes_by_key()
            now = asyncio.get_running_loop().time() + self._now_offset
            committed = self.guard.record(
                {node_id: props},
                self.snapshot.nodes,
                until=now + 10.0,
            )
            affected = self.snapshot.commit_params(committed)
            self._emit_changes(before, affected, {"method": "gateway_set.prop"})
            return {"result": "ok"}
        finally:
            self._active_set_node_props -= 1

    async def motor_adjust(
        self,
        node_id: str | int,
        action_type: MotorAction | str,
        *,
        nt: int = 2,
    ) -> dict[str, Any]:
        self.commands.append(NodeCommand(id=node_id, nt=nt, action=motor_adjust_action(action_type)))
        if str(action_type) == str(MotorAction.PAUSE):
            before = self._nodes_by_key()
            self.guard.clear_props(node_id, ("tp", "tra"))
            pause_updates: dict[str, Any] = {}
            current = self.snapshot.node(node_id)
            if current is not None:
                if "cp" in current.params and "tp" in current.params and current.params["tp"] != current.params["cp"]:
                    pause_updates["tp"] = current.params["cp"]
                if (
                    "cra" in current.params
                    and "tra" in current.params
                    and current.params["tra"] != current.params["cra"]
                ):
                    pause_updates["tra"] = current.params["cra"]
            affected = self.snapshot.commit_params({node_id: pause_updates}) if pause_updates else set()
            self._emit_changes(before, affected, {"method": "gateway_set.prop"})
        return {"result": "ok"}

    async def blink(
        self,
        node_id: str | int,
        *,
        nt: int = 2,
        blink_type: BlinkType | str = BlinkType.NOTIFY,
        repeat: int = 4,
    ) -> dict[str, Any]:
        self.commands.append(NodeCommand(id=node_id, nt=nt, action=blink_action(blink_type, repeat=repeat)))
        return {"result": "ok"}

    def node(self, node_id: str | int) -> Node | None:
        return self.snapshot.node(node_id)

    def nodes(self) -> list[Node]:
        return list(self.snapshot.nodes.values())

    def rooms(self) -> tuple[Any, ...]:
        return tuple(self.snapshot.rooms.values())

    def room_id_for_node(self, node: Node) -> Any:
        return self.snapshot.room_id_for_node(node)

    def room_name(self, room_id: Any) -> str | None:
        return self.snapshot.room_name(room_id)

    def diagnostics(self) -> dict[str, Any]:
        return {
            "state": str(self.state),
            "connected": self.is_connected,
            "last_full_sync_at": self.last_full_sync_at,
            "last_full_sync_source": self.last_full_sync_source,
            "last_disconnect_error": None,
            "write_guard": self.guard.diagnostics(now=asyncio.get_running_loop().time() + self._now_offset),
            "snapshot": {
                "nodes": len(self.snapshot.nodes),
                "rooms": len(self.snapshot.rooms),
                "groups": len(self.snapshot.groups),
                "unknown_property_nodes": self.snapshot.unknown_nodes_summary(),
            },
        }

    def on_state_change(self, listener: Any) -> Any:
        return _reg(self._state_listeners, listener)

    def on_topology_change(self, listener: Any) -> Any:
        return _reg(self._topology_listeners, listener)

    def on_nodes_change(self, listener: Any) -> Any:
        return _reg(self._nodes_listeners, listener)

    def on_event(self, listener: Any) -> Any:
        return _reg(self._event_listeners, listener)

    def emit_event(self, event: GatewayEvent) -> None:
        for listener in list(self._event_listeners):
            listener(event)

    def update_node_params(self, node_id: str | int, params: dict[str, Any]) -> None:
        msg = {"method": "gateway_post.prop", "nodes": [{"id": node_id, "nt": 2, "params": params}]}
        now = asyncio.get_running_loop().time() + self._now_offset
        before = self._nodes_by_key()
        effective = self.guard.filter_message(msg, now=now)
        changed = set(self.snapshot.apply_properties(effective))
        self._emit_changes(before, changed, effective)

    def expire_write_guards(self) -> None:
        self._now_offset += 3600.0
        self.guard.prune(now=asyncio.get_running_loop().time() + self._now_offset)

    def replace_topology(self, fixture: dict[str, Any]) -> None:
        self.fixture = fixture
        self.snapshot.apply_topology(fixture, replace_existing=True)
        self._notify_topology()

    def push_topology(self, fixture: dict[str, Any]) -> None:
        self.fixture = fixture
        self.snapshot.apply_topology(fixture, replace_existing=False)
        self._notify_topology()

    def _nodes_by_key(self) -> dict[str, Node]:
        return {str(n.id): n for n in self.snapshot.nodes.values()}

    def _emit_changes(self, before_map: dict[str, Node], ids: set[Any], message: dict[str, Any]) -> None:
        changes: list[PropertyChange] = []
        for nid in ids:
            after = self.node(nid)
            if after is None:
                continue
            before = before_map.get(str(nid))
            if before != after:
                changes.append(PropertyChange(id=after.id, before=before, after=after, update=message))
        if changes:
            tup = tuple(changes)
            for listener in list(self._nodes_listeners):
                listener(tup)

    def _notify_topology(self) -> None:
        for listener in list(self._topology_listeners):
            listener()

    def _notify_state(self, state: ClientState, error: BaseException | None = None) -> None:
        for listener in list(self._state_listeners):
            listener(state, error)


def _reg(listeners: list[Any], fn: Any) -> Any:
    listeners.append(fn)
    return lambda: listeners.remove(fn) if fn in listeners else None


@pytest.fixture
def topology_fixture() -> dict[str, Any]:
    fixture = json.loads((Path(__file__).parents[1] / "unit" / "fixtures" / "topology-direct.json").read_text())
    fixture = deepcopy(fixture)
    fixture["nodes"].append(
        {
            "id": "knob-panel-1",
            "nt": 2,
            "type": 128,
            "pt": 137,
            "name": "Knob panel",
        }
    )
    return fixture


async def test_relay_switch_service_projects_acknowledged_target_until_gateway_push(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        switch_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_switch-1_relay_2")
        switch_state = hass.states.get(switch_entity_id)
        assert switch_state.state == STATE_ON
        assert switch_state.attributes["friendly_name"] == "Wireless switch Relay 2"

        await hass.services.async_call(
            "switch",
            "turn_off",
            {ATTR_ENTITY_ID: switch_entity_id},
            blocking=True,
        )
        await hass.async_block_till_done()

        assert gateway.commands[-1].to_payload()["set"] == {"2-sp": False}
        assert hass.states.get(switch_entity_id).state == STATE_OFF

        # Matching push confirms the target without bouncing; subsequent push takes effect immediately.
        gateway.update_node_params("switch-1", {"2-sp": False})
        await hass.async_block_till_done()
        assert hass.states.get(switch_entity_id).state == STATE_OFF

        gateway.update_node_params("switch-1", {"2-sp": True})
        await hass.async_block_till_done()
        assert hass.states.get(switch_entity_id).state == STATE_ON
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_write_for_current_value_does_not_republish_ha_state(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        light_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_light")
        before = hass.states.get(light_entity_id)
        assert before is not None
        assert "assumed_state" not in before.attributes

        await hass.services.async_call(
            "light",
            "turn_on",
            {ATTR_ENTITY_ID: light_entity_id},
            blocking=True,
        )
        await hass.async_block_till_done()

        after = hass.states.get(light_entity_id)
        assert after is not None
        assert after.state == before.state
        assert after.attributes == before.attributes
        assert after.last_updated == before.last_updated
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_relay_switch_conflicting_gateway_push_resolves_via_reconcile_after_guard(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        switch_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_switch-1_relay_2")

        await hass.services.async_call(
            "switch",
            "turn_off",
            {ATTR_ENTITY_ID: switch_entity_id},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert hass.states.get(switch_entity_id).state == STATE_OFF

        gateway.update_node_params("switch-1", {"2-sp": True})
        await hass.async_block_till_done()

        assert hass.states.get(switch_entity_id).state == STATE_OFF

        # Expiring the guard alone does not revert state; subsequent reconcile adopts gateway cache.
        gateway.expire_write_guards()
        await hass.async_block_till_done()
        assert hass.states.get(switch_entity_id).state == STATE_OFF

        await gateway.reconcile_properties(include_groups=True)
        await hass.async_block_till_done()

        assert hass.states.get(switch_entity_id).state == STATE_ON
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_relay_switch_mode_hides_programmable_events(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        registry = er.async_get(hass)
        entity_unique_ids = {item.unique_id for item in er.async_entries_for_config_entry(registry, entry.entry_id)}
        assert any(unique_id.endswith("_switch-1_relay_1") for unique_id in entity_unique_ids)
        assert not any(unique_id.endswith("_switch-1_control_1_events") for unique_id in entity_unique_ids)
        assert not any(unique_id.endswith("_panel-1_0-blp") for unique_id in entity_unique_ids)

        device = dr.async_get(hass).async_get_device(identifiers={(DOMAIN, "127.0.0.1:65443:switch-1")})
        assert device is not None

        from custom_components.yeelight_pro import device_trigger

        assert await device_trigger.async_get_triggers(hass, device.id) == []

        events: list[Event] = []
        hass.bus.async_listen(EVENT_YEELIGHT_PRO, events.append)
        gateway.emit_event(
            GatewayEvent(
                id="switch-1",
                nt=2,
                value="panel.click",
                params={"key": 1, "count": 1},
            )
        )
        await hass.async_block_till_done()
        assert events == []
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_relay_switch_mode_removes_stale_wireless_entities(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    registry = er.async_get(hass)

    stale_entity_ids: list[str] = []

    def create_stale_entries(entry: MockConfigEntry) -> None:
        stale_event = registry.async_get_or_create(
            "event",
            DOMAIN,
            node_unique_id("127.0.0.1:65443", "switch-1", "control_1_events"),
            config_entry=entry,
        )
        stale_diagnostic = registry.async_get_or_create(
            "binary_sensor",
            DOMAIN,
            node_unique_id("127.0.0.1:65443", "switch-1", "relay_1_state"),
            config_entry=entry,
        )
        stale_entity_ids.extend([stale_event.entity_id, stale_diagnostic.entity_id])

    entry = await _setup_entry(hass, gateway, before_setup=create_stale_entries)

    try:
        for entity_id in stale_entity_ids:
            assert registry.async_get(entity_id) is None
            assert hass.states.get(entity_id) is None
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_wireless_switch_mode_exposes_events_and_relay_diagnostics(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway, switch_modes={"switch-1": SWITCH_MODE_WIRELESS})

    try:
        registry = er.async_get(hass)
        entity_unique_ids = {item.unique_id for item in er.async_entries_for_config_entry(registry, entry.entry_id)}
        assert not any(unique_id.endswith("_switch-1_relay_1") for unique_id in entity_unique_ids)

        relay_1_state_id = _entity_id_for_unique_id(hass, entry.entry_id, "_switch-1_relay_1_state")
        relay_2_state_id = _entity_id_for_unique_id(hass, entry.entry_id, "_switch-1_relay_2_state")
        event_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_switch-1_control_1_events")

        assert registry.async_get(relay_1_state_id).entity_category is EntityCategory.DIAGNOSTIC
        assert registry.async_get(relay_2_state_id).entity_category is EntityCategory.DIAGNOSTIC
        assert hass.states.get(relay_1_state_id).state == STATE_OFF
        assert hass.states.get(relay_2_state_id).state == STATE_ON

        device = dr.async_get(hass).async_get_device(identifiers={(DOMAIN, "127.0.0.1:65443:switch-1")})
        assert device is not None

        from custom_components.yeelight_pro import device_trigger

        triggers = await device_trigger.async_get_triggers(hass, device.id)
        assert {
            "platform": "device",
            "domain": DOMAIN,
            "device_id": device.id,
            "type": "panel_click",
            "subtype": "key_1",
        } in triggers

        events: list[Event] = []
        hass.bus.async_listen(EVENT_YEELIGHT_PRO, events.append)
        gateway.emit_event(
            GatewayEvent(
                id="switch-1",
                nt=2,
                value="panel.click",
                params={"key": 1, "count": 1},
            )
        )
        await hass.async_block_till_done()

        assert events[-1].data["type"] == "panel_click"
        assert events[-1].data["subtype"] == "key_1"
        assert hass.states.get(event_entity_id).attributes["event_type"] == "panel_click"

        gateway.update_node_params("switch-1", {"1-sp": True, "2-sp": False})
        await hass.async_block_till_done()
        assert hass.states.get(relay_1_state_id).state == STATE_ON
        assert hass.states.get(relay_2_state_id).state == STATE_OFF
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_wireless_switch_mode_removes_stale_relay_switch_entities(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    registry = er.async_get(hass)
    stale_entity_ids: list[str] = []

    def create_stale_entries(entry: MockConfigEntry) -> None:
        stale_switch = registry.async_get_or_create(
            "switch",
            DOMAIN,
            node_unique_id("127.0.0.1:65443", "switch-1", "relay_1"),
            config_entry=entry,
        )
        stale_entity_ids.append(stale_switch.entity_id)

    entry = await _setup_entry(
        hass,
        gateway,
        switch_modes={"switch-1": SWITCH_MODE_WIRELESS},
        before_setup=create_stale_entries,
    )

    try:
        for entity_id in stale_entity_ids:
            assert registry.async_get(entity_id) is None
            assert hass.states.get(entity_id) is None
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_stale_entity_cleanup_does_not_match_node_id_prefix_collision(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    topology_fixture["nodes"].append(
        {
            "id": "aabbcc",
            "nt": 2,
            "type": 4,
            "name": "Prefix light",
            "params": {"p": True, "l": 50, "ct": 3000, "c": 16777215},
        }
    )
    gateway = FakeGateway(topology_fixture)
    registry = er.async_get(hass)
    stale_entity_ids: list[str] = []

    def create_stale_entries(entry: MockConfigEntry) -> None:
        stale_light = registry.async_get_or_create(
            "light",
            DOMAIN,
            node_unique_id("127.0.0.1:65443", "aabbcc_2", "light"),
            config_entry=entry,
        )
        stale_entity_ids.append(stale_light.entity_id)

    entry = await _setup_entry(hass, gateway, before_setup=create_stale_entries)

    try:
        current_light_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_aabbcc_light")
        assert hass.states.get(current_light_entity_id) is not None
        for entity_id in stale_entity_ids:
            assert registry.async_get(entity_id) is not None
            assert hass.states.get(entity_id) is None
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


@pytest.mark.parametrize("full_sync", [False, True])
async def test_sparse_topology_does_not_republish_button_event(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
    full_sync: bool,
) -> None:
    fixture = deepcopy(topology_fixture)
    knob = next(node for node in fixture["nodes"] if node["id"] == "knob-panel-1")
    knob["pt"] = 132
    gateway = FakeGateway(fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        gateway.emit_event(GatewayEvent(id="knob-panel-1", nt=2, value="panel.click", params={"key": 1}))
        await hass.async_block_till_done()
        entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_knob-panel-1_control_1_events")
        before = hass.states.get(entity_id)
        assert before is not None
        assert before.attributes["property_type"] == 132

        state_changes: list[Event] = []
        gateway_events: list[Event] = []
        hass.bus.async_listen("state_changed", state_changes.append)
        hass.bus.async_listen(EVENT_YEELIGHT_PRO, gateway_events.append)
        sparse_fixture = deepcopy(fixture)
        next(node for node in sparse_fixture["nodes"] if node["id"] == "knob-panel-1").pop("pt")
        if full_sync:
            gateway.replace_topology(sparse_fixture)
        else:
            gateway.push_topology(sparse_fixture)
        await hass.async_block_till_done()

        after = hass.states.get(entity_id)
        assert after is not None
        assert after.state == before.state
        assert after.attributes == before.attributes
        assert not any(event.data["entity_id"] == entity_id for event in state_changes)
        assert gateway_events == []
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_knob_event_bus_payload_and_device_triggers(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        events: list[Event] = []
        hass.bus.async_listen(EVENT_YEELIGHT_PRO, events.append)

        gateway.emit_event(
            GatewayEvent(
                id="knob-panel-1",
                nt=2,
                value="knob.spin",
                params={"idx": 3, "3-free_spin": 4},
            )
        )
        await hass.async_block_till_done()

        assert events[-1].data["type"] == "knob_spin"
        assert events[-1].data["subtype"] == "idx_3"
        assert events[-1].data["idx"] == 3
        assert events[-1].data["delta"] == 4
        assert events[-1].data["direction"] == "clockwise"

        event_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_knob-panel-1_control_3_events")
        event_state = hass.states.get(event_entity_id)
        assert event_state.attributes["event_type"] == "knob_spin"
        assert event_state.attributes["type"] == "knob_spin"
        assert event_state.attributes["idx"] == 3
        assert event_state.attributes["subtype"] == "idx_3"
        assert event_state.attributes["delta"] == 4
        assert event_state.attributes["direction"] == "clockwise"
        assert event_state.attributes["friendly_name"] == "Knob panel Control 3 events"

        other_event_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_knob-panel-1_control_2_events")
        assert hass.states.get(other_event_entity_id).state == "unknown"

        device = dr.async_get(hass).async_get_device(identifiers={(DOMAIN, "127.0.0.1:65443:knob-panel-1")})
        assert device is not None

        from custom_components.yeelight_pro import device_trigger

        triggers = await device_trigger.async_get_triggers(hass, device.id)
        trigger = {
            "platform": "device",
            "domain": DOMAIN,
            "device_id": device.id,
            "type": "knob_spin",
            "subtype": "idx_3",
        }
        assert trigger in triggers
        assert await device_trigger.async_validate_trigger_config(hass, trigger) == trigger

        trigger_calls: list[dict[str, Any]] = []

        async def _trigger_action(run_variables: dict[str, Any], _context: Any = None) -> None:
            trigger_calls.append(run_variables)

        remove_trigger = await device_trigger.async_attach_trigger(
            hass,
            trigger,
            _trigger_action,
            _trigger_info(),
        )
        try:
            gateway.emit_event(
                GatewayEvent(
                    id="knob-panel-1",
                    nt=2,
                    value="knob.spin",
                    params={"idx": 3, "3-free_spin": -2},
                )
            )
            await hass.async_block_till_done()

            assert trigger_calls
            trigger_event = trigger_calls[-1]["trigger"]["event"]
            assert trigger_event.data["type"] == "knob_spin"
            assert trigger_event.data["subtype"] == "idx_3"
            assert trigger_event.data["delta"] == -2
            assert hass.states.get(event_entity_id).attributes["event_type"] == "knob_spin"
            assert hass.states.get(event_entity_id).attributes["direction"] == "counterclockwise"
        finally:
            remove_trigger()
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_light_groups_are_imported_by_default(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        group_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_group-node-1_light")
        state = hass.states.get(group_entity_id)
        assert state is not None
        assert state.attributes["node_id"] == "group-node-1"
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_identify_buttons_are_only_created_for_light_nodes_and_groups(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        registry = er.async_get(hass)
        button_unique_ids = {
            item.unique_id
            for item in er.async_entries_for_config_entry(registry, entry.entry_id)
            if item.entity_id.startswith("button.")
        }
        assert button_unique_ids == {
            node_unique_id("127.0.0.1:65443", "light-1", "identify"),
            node_unique_id("127.0.0.1:65443", "group-node-1", "identify"),
        }
        assert gateway.commands == []

        identify_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_identify")
        identify_state = hass.states.get(identify_entity_id)
        assert identify_state is not None
        assert identify_state.attributes["device_class"] == ButtonDeviceClass.IDENTIFY
        assert identify_state.attributes["friendly_name"] == "Kitchen light Identify"
        assert registry.async_get(identify_entity_id).entity_category is EntityCategory.DIAGNOSTIC
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_identify_button_press_sends_light_blink_command(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        identify_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_identify")
        group_identify_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_group-node-1_identify")

        await hass.services.async_call(
            "button",
            "press",
            {ATTR_ENTITY_ID: identify_entity_id},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload() == {
            "id": "light-1",
            "nt": 2,
            "action": {"blink": {"repeat": 4, "type": "notify"}},
        }

        await hass.services.async_call(
            "button",
            "press",
            {ATTR_ENTITY_ID: group_identify_entity_id},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload() == {
            "id": "group-node-1",
            "nt": 4,
            "action": {"blink": {"repeat": 4, "type": "notify"}},
        }
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_identify_button_press_fails_when_current_node_is_missing(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    from custom_components.yeelight_pro.button import YeelightProIdentifyButton

    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        coordinator = entry.runtime_data
        node = coordinator.node("light-1")
        assert node is not None
        button = YeelightProIdentifyButton(coordinator, node)

        updated_fixture = deepcopy(topology_fixture)
        updated_fixture["nodes"] = [item for item in updated_fixture["nodes"] if item["id"] != "light-1"]
        gateway.replace_topology(updated_fixture)
        await hass.async_block_till_done()

        with pytest.raises(NodeUnavailableError) as err:
            await button.async_press()

        assert err.value.translation_key == "node_unavailable"
        assert gateway.commands == []
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_import_room_filter_limits_created_entities(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway, import_room_ids=["room-2"])

    try:
        registry = er.async_get(hass)
        entity_unique_ids = {entry.unique_id for entry in er.async_entries_for_config_entry(registry, entry.entry_id)}

        assert any(unique_id.endswith("_curtain-1_cover") for unique_id in entity_unique_ids)
        assert not any(unique_id.endswith("_light-1_light") for unique_id in entity_unique_ids)
        assert not any(unique_id.endswith("_switch-1_relay_1") for unique_id in entity_unique_ids)
        assert gateway.sync_kwargs[-1]["include_rooms"] is True
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_import_room_filter_keeps_stale_filtered_registry_entries(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    registry = er.async_get(hass)
    device_registry = dr.async_get(hass)
    stale_entity_ids: list[str] = []
    stale_device_ids: list[str] = []

    def create_stale_entries(entry: MockConfigEntry) -> None:
        device = device_registry.async_get_or_create(
            config_entry_id=entry.entry_id,
            identifiers={(DOMAIN, "127.0.0.1:65443:light-1")},
            manufacturer="Yeelight",
        )
        stale_entity = registry.async_get_or_create(
            "light",
            DOMAIN,
            node_unique_id("127.0.0.1:65443", "light-1", "light"),
            config_entry=entry,
            device_id=device.id,
        )
        stale_device_ids.append(device.id)
        stale_entity_ids.append(stale_entity.entity_id)

    entry = await _setup_entry(hass, gateway, import_room_ids=["room-2"], before_setup=create_stale_entries)

    try:
        for entity_id in stale_entity_ids:
            assert registry.async_get(entity_id) is not None
            assert hass.states.get(entity_id) is None
        for device_id in stale_device_ids:
            assert device_registry.async_get(device_id) is not None
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_topology_push_missing_node_keeps_entity_and_device(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        registry = er.async_get(hass)
        device_registry = dr.async_get(hass)
        light_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_light")
        light_device = device_registry.async_get_device(identifiers={(DOMAIN, "127.0.0.1:65443:light-1")})
        assert light_device is not None

        updated_fixture = deepcopy(topology_fixture)
        updated_fixture["nodes"] = [node for node in updated_fixture["nodes"] if node["id"] != "light-1"]
        gateway.push_topology(updated_fixture)
        await hass.async_block_till_done()

        assert registry.async_get(light_entity_id) is not None
        assert hass.states.get(light_entity_id) is not None
        assert device_registry.async_get(light_device.id) is not None
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_full_topology_sync_missing_node_keeps_entity_unavailable(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        registry = er.async_get(hass)
        device_registry = dr.async_get(hass)
        light_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_light")
        light_device = device_registry.async_get_device(identifiers={(DOMAIN, "127.0.0.1:65443:light-1")})
        assert light_device is not None

        updated_fixture = deepcopy(topology_fixture)
        updated_fixture["nodes"] = [node for node in updated_fixture["nodes"] if node["id"] != "light-1"]
        gateway.replace_topology(updated_fixture)
        await hass.async_block_till_done()

        assert registry.async_get(light_entity_id) is not None
        light_state = hass.states.get(light_entity_id)
        assert light_state is not None
        assert light_state.state == STATE_UNAVAILABLE
        assert device_registry.async_get(light_device.id) is not None
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_light_service_maps_transition_and_flash(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        light_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_light")
        state = hass.states.get(light_entity_id)
        assert state is not None
        assert state.attributes["min_color_temp_kelvin"] == 2700
        assert state.attributes["max_color_temp_kelvin"] == 6500

        await hass.services.async_call(
            "light",
            "turn_on",
            {
                ATTR_ENTITY_ID: light_entity_id,
                ATTR_BRIGHTNESS: 128,
                ATTR_COLOR_TEMP_KELVIN: 3000,
                ATTR_TRANSITION: 1.5,
            },
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"l": 50, "ct": 3000}
        assert gateway.commands[-1].to_payload()["duration"] == 1500
        state = hass.states.get(light_entity_id)
        assert state.state == STATE_ON
        assert state.attributes["brightness"] == 128
        assert state.attributes["color_temp_kelvin"] == 3000

        gateway.update_node_params("light-1", {"p": True, "l": 50, "ct": 3000})
        await hass.async_block_till_done()
        state = hass.states.get(light_entity_id)
        assert state.attributes["brightness"] == 128
        assert state.attributes["color_temp_kelvin"] == 3000

        await hass.services.async_call(
            "light",
            "turn_off",
            {ATTR_ENTITY_ID: light_entity_id, ATTR_TRANSITION: 2},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"p": False}
        assert gateway.commands[-1].to_payload()["duration"] == 2000
        assert hass.states.get(light_entity_id).state == STATE_OFF

        gateway.update_node_params("light-1", {"p": False})
        await hass.async_block_till_done()
        assert hass.states.get(light_entity_id).state == STATE_OFF

        await hass.services.async_call(
            "light",
            "turn_on",
            {ATTR_ENTITY_ID: light_entity_id, ATTR_FLASH: FLASH_SHORT},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["action"] == {"blink": {"repeat": 4, "type": "urgent"}}
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_light_service_fans_out_multiple_entities_concurrently(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    fixture = deepcopy(topology_fixture)
    fixture["nodes"].append(
        {
            "id": "light-2",
            "nt": 2,
            "type": 3,
            "name": "Dining light",
            "params": {"p": 1, "l": 70, "ct": 4000},
        }
    )
    gateway = FakeGateway(fixture)
    gateway.block_set_node_props = True
    entry = await _setup_entry(hass, gateway)

    try:
        first_light_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_light")
        second_light_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-2_light")
        service_task = asyncio.create_task(
            hass.services.async_call(
                "light",
                "turn_off",
                {ATTR_ENTITY_ID: [first_light_id, second_light_id]},
                blocking=True,
            )
        )

        await asyncio.wait_for(gateway.set_node_props_concurrent.wait(), timeout=1)
        assert gateway.max_concurrent_set_node_props == 2
        assert {command.id for command in gateway.commands[-2:]} == {"light-1", "light-2"}

        gateway.release_set_node_props.set()
        await asyncio.wait_for(service_task, timeout=1)
        await hass.async_block_till_done()

        assert [command.to_payload()["set"] for command in gateway.commands[-2:]] == [{"p": False}, {"p": False}]
        assert hass.states.get(first_light_id).state == STATE_OFF
        assert hass.states.get(second_light_id).state == STATE_OFF

        gateway.update_node_params("light-1", {"p": False})
        gateway.update_node_params("light-2", {"p": False})
        await hass.async_block_till_done()
        assert hass.states.get(first_light_id).state == STATE_OFF
        assert hass.states.get(second_light_id).state == STATE_OFF
    finally:
        gateway.release_set_node_props.set()
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_light_uses_product_specific_color_temperature_range(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    topology_fixture["nodes"][0]["pid"] = 198672
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        light_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_light")
        state = hass.states.get(light_entity_id)
        assert state is not None
        assert state.attributes["min_color_temp_kelvin"] == 1600
        assert state.attributes["max_color_temp_kelvin"] == 8000
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_entities_are_push_based_non_polling(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        coordinator = entry.runtime_data
        node = coordinator.node("light-1")
        assert node is not None
        entity = YeelightProLight(coordinator, node)

        assert entity.should_poll is False
        assert entity.is_on is True
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_light_service_skips_unavailable_entity_without_gateway_command(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        light_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_light")
        updated_fixture = deepcopy(topology_fixture)
        light_node = next(node for node in updated_fixture["nodes"] if node["id"] == "light-1")
        light_node["o"] = False

        gateway.replace_topology(updated_fixture)
        await hass.async_block_till_done()

        assert hass.states.get(light_entity_id).state == STATE_UNAVAILABLE
        command_count = len(gateway.commands)
        await hass.services.async_call(
            "light",
            "turn_on",
            {ATTR_ENTITY_ID: light_entity_id},
            blocking=True,
        )
        await hass.async_block_till_done()

        assert len(gateway.commands) == command_count
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


@pytest.mark.parametrize("missing_node", [False, True])
async def test_light_action_raises_when_current_node_is_unavailable(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
    missing_node: bool,
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        node = gateway.node("light-1")
        assert node is not None
        entity = YeelightProLight(entry.runtime_data, node)
        updated_fixture = deepcopy(topology_fixture)
        if missing_node:
            updated_fixture["nodes"] = [node for node in updated_fixture["nodes"] if node["id"] != "light-1"]
        else:
            light_node = next(node for node in updated_fixture["nodes"] if node["id"] == "light-1")
            light_node["o"] = False

        gateway.replace_topology(updated_fixture)
        await hass.async_block_till_done()

        command_count = len(gateway.commands)
        with pytest.raises(NodeUnavailableError) as err:
            await entity.async_turn_on()

        assert err.value.translation_key == "node_unavailable"
        assert len(gateway.commands) == command_count
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_light_service_projects_acknowledged_target_through_intermediate_push(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        light_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_light")

        await hass.services.async_call(
            "light",
            "turn_on",
            {
                ATTR_ENTITY_ID: light_entity_id,
                ATTR_BRIGHTNESS: 128,
                ATTR_COLOR_TEMP_KELVIN: 3000,
            },
            blocking=True,
        )
        await hass.async_block_till_done()

        state = hass.states.get(light_entity_id)
        assert state.state == STATE_ON
        assert state.attributes["brightness"] == 128
        assert state.attributes["color_temp_kelvin"] == 3000
        target_props = dict(gateway.commands[-1].to_payload()["set"])
        assert target_props == {"l": 50, "ct": 3000}

        # Intermediate stale push keeps guarded l/ct; unguarded p=False takes effect immediately.
        gateway.update_node_params("light-1", {"p": True, "l": 80, "ct": 4000})
        await hass.async_block_till_done()

        state = hass.states.get(light_entity_id)
        assert state.state == STATE_ON
        assert state.attributes["brightness"] == 128
        assert state.attributes["color_temp_kelvin"] == 3000

        # Confirming target push clears the write guard so a subsequent external push updates HA immediately.
        gateway.update_node_params("light-1", target_props)
        await hass.async_block_till_done()
        gateway.update_node_params("light-1", {"l": 90})
        await hass.async_block_till_done()
        assert hass.states.get(light_entity_id).attributes["brightness"] == round(90 * 255 / 100)
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_light_service_failed_write_does_not_commit_write_guard(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        light_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_light")
        assert hass.states.get(light_entity_id).state == STATE_ON

        gateway.next_set_node_props_error = ProtocolError("missing write acknowledgement")
        with pytest.raises(ProtocolActionError) as err:
            await hass.services.async_call(
                "light",
                "turn_off",
                {ATTR_ENTITY_ID: light_entity_id},
                blocking=True,
            )

        assert err.value.translation_key == "gateway_protocol_error"
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"p": False}
        assert hass.states.get(light_entity_id).state == STATE_ON
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_light_write_guard_never_reverts_without_push_and_reconciles_from_gateway(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        light_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_light")

        await hass.services.async_call(
            "light",
            "turn_off",
            {ATTR_ENTITY_ID: light_entity_id},
            blocking=True,
        )
        await hass.async_block_till_done()

        assert hass.states.get(light_entity_id).state == STATE_OFF

        # Guard expiry without a push does not bounce back to pre-write snapshot.
        gateway.expire_write_guards()
        await hass.async_block_till_done()
        assert hass.states.get(light_entity_id).state == STATE_OFF

        # If gateway RAM cache converged without pushing, reconcile keeps it OFF.
        for node in gateway.fixture["nodes"]:
            if node["id"] == "light-1":
                node["params"]["p"] = False
        await gateway.reconcile_properties(include_groups=True)
        await hass.async_block_till_done()
        assert hass.states.get(light_entity_id).state == STATE_OFF
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_light_opposite_service_uses_latest_acknowledged_target(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        light_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_light")
        assert hass.states.get(light_entity_id).state == STATE_ON

        await hass.services.async_call(
            "light",
            "turn_off",
            {ATTR_ENTITY_ID: light_entity_id},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert hass.states.get(light_entity_id).state == STATE_OFF

        await hass.services.async_call(
            "light",
            "turn_on",
            {ATTR_ENTITY_ID: light_entity_id},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert hass.states.get(light_entity_id).state == STATE_ON

        # Stale p=False push from the earlier turn_off must not overwrite the latest ACKed p=True.
        gateway.update_node_params("light-1", {"p": False})
        await hass.async_block_till_done()
        assert hass.states.get(light_entity_id).state == STATE_ON

        # Confirming p=True clears the write guard so a subsequent external p=False takes effect.
        gateway.update_node_params("light-1", {"p": True})
        await hass.async_block_till_done()
        assert hass.states.get(light_entity_id).state == STATE_ON

        gateway.update_node_params("light-1", {"p": False})
        await hass.async_block_till_done()
        assert hass.states.get(light_entity_id).state == STATE_OFF
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_light_flash_command_does_not_create_write_guard(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        light_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_light")

        await hass.services.async_call(
            "light",
            "turn_on",
            {ATTR_ENTITY_ID: light_entity_id, ATTR_FLASH: FLASH_SHORT},
            blocking=True,
        )
        await hass.async_block_till_done()

        assert gateway.commands[-1].to_payload()["action"] == {"blink": {"repeat": 4, "type": "urgent"}}
        gateway.update_node_params("light-1", {"p": False})
        await hass.async_block_till_done()
        assert hass.states.get(light_entity_id).state == STATE_OFF
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_knob_without_battery_props_still_gets_unknown_battery_entities(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        battery_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_knob-panel-1_battery")
        charging_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_knob-panel-1_battery_charging")
        registry = er.async_get(hass)

        assert registry.async_get(battery_entity_id).entity_category is EntityCategory.DIAGNOSTIC
        assert registry.async_get(charging_entity_id).entity_category is EntityCategory.DIAGNOSTIC

        assert hass.states.get(battery_entity_id).state == "unknown"
        assert hass.states.get(charging_entity_id).state == "unknown"

        gateway.update_node_params("knob-panel-1", {"bp": 88, "bc": False})
        await hass.async_block_till_done()

        assert hass.states.get(battery_entity_id).state == "88"
        assert hass.states.get(charging_entity_id).state == "off"
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_sensor_measurement_entities(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        level_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_sensor-1_light_level")
        luminance_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_sensor-1_luminance")

        assert hass.states.get(level_entity_id).state == "3"
        luminance_state = hass.states.get(luminance_entity_id)
        assert luminance_state.state == "128"
        assert luminance_state.attributes["device_class"] == "illuminance"
        assert luminance_state.attributes["unit_of_measurement"] == "lx"
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_person_sensor_exposes_occupancy_binary_sensor(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        occupancy_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_sensor-1_occupancy")
        assert er.async_get(hass).async_get(occupancy_entity_id).entity_category is None
        occupancy_state = hass.states.get(occupancy_entity_id)
        assert occupancy_state.state == "on"
        assert occupancy_state.attributes["device_class"] == "occupancy"
        assert occupancy_state.attributes["friendly_name"] == "Motion Occupancy"

        gateway.update_node_params("sensor-1", {"mv": False})
        await hass.async_block_till_done()

        assert hass.states.get(occupancy_entity_id).state == "off"
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_air_conditioner_climate_and_config_entities(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        climate_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_air-1_air_conditioner_1")
        remote_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_air-1_1-acrc")
        deflector_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_air-1_1-acdfltr")
        registry = er.async_get(hass)

        assert hass.states.get(climate_entity_id).state == "off"
        climate_state = hass.states.get(climate_entity_id)
        assert climate_state is not None
        assert climate_state.attributes["friendly_name"] == "Bedroom AC"
        assert climate_state.attributes["temperature"] == 24.0
        assert climate_state.attributes["hvac_modes"] == ["off", "cool", "heat", "dry", "fan_only"]
        assert climate_state.attributes["fan_mode"] == FAN_MEDIUM
        assert climate_state.attributes["fan_modes"] == [FAN_AUTO, FAN_LOW, FAN_MEDIUM, FAN_HIGH]
        assert registry.async_get(remote_entity_id).entity_category is EntityCategory.CONFIG
        with pytest.raises(AssertionError):
            _entity_id_for_unique_id(hass, entry.entry_id, "_air-1_1-acd")
        assert registry.async_get(deflector_entity_id).entity_category is EntityCategory.CONFIG

        await hass.services.async_call(
            "climate",
            "set_hvac_mode",
            {ATTR_ENTITY_ID: climate_entity_id, "hvac_mode": HVACMode.HEAT},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"1-acp": True, "1-acm": 8}
        assert hass.states.get(climate_entity_id).state == HVACMode.HEAT
        gateway.update_node_params("air-1", {"1-acp": True, "1-acm": 8})
        await hass.async_block_till_done()
        assert hass.states.get(climate_entity_id).state == HVACMode.HEAT

        await hass.services.async_call(
            "climate",
            "set_hvac_mode",
            {ATTR_ENTITY_ID: climate_entity_id, "hvac_mode": HVACMode.DRY},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"1-acp": True, "1-acm": 2}
        assert hass.states.get(climate_entity_id).state == HVACMode.DRY
        gateway.update_node_params("air-1", {"1-acp": True, "1-acm": 2})
        await hass.async_block_till_done()
        assert hass.states.get(climate_entity_id).state == HVACMode.DRY

        await hass.services.async_call(
            "climate",
            "set_fan_mode",
            {ATTR_ENTITY_ID: climate_entity_id, ATTR_FAN_MODE: FAN_AUTO},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"1-acf": 0}
        assert hass.states.get(climate_entity_id).attributes["fan_mode"] == FAN_AUTO
        gateway.update_node_params("air-1", {"1-acf": 0})
        await hass.async_block_till_done()
        assert hass.states.get(climate_entity_id).attributes["fan_mode"] == FAN_AUTO

        await hass.services.async_call(
            "climate",
            "set_fan_mode",
            {ATTR_ENTITY_ID: climate_entity_id, ATTR_FAN_MODE: FAN_HIGH},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"1-acf": 1}
        assert hass.states.get(climate_entity_id).attributes["fan_mode"] == FAN_HIGH
        gateway.update_node_params("air-1", {"1-acf": 1})
        await hass.async_block_till_done()
        assert hass.states.get(climate_entity_id).attributes["fan_mode"] == FAN_HIGH

        await hass.services.async_call(
            "switch",
            "turn_off",
            {ATTR_ENTITY_ID: remote_entity_id},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"1-acrc": False}
        assert hass.states.get(remote_entity_id).state == STATE_OFF
        gateway.update_node_params("air-1", {"1-acrc": False})
        await hass.async_block_till_done()
        assert hass.states.get(remote_entity_id).state == STATE_OFF

        await hass.services.async_call(
            "number",
            "set_value",
            {ATTR_ENTITY_ID: deflector_entity_id, "value": 64},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"1-acdfltr": 64}
        assert float(hass.states.get(deflector_entity_id).state) == 64.0
        gateway.update_node_params("air-1", {"1-acdfltr": 64})
        await hass.async_block_till_done()
        assert float(hass.states.get(deflector_entity_id).state) == 64.0
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_multi_channel_air_conditioner_climate_entities_keep_channel_names(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    fixture = deepcopy(topology_fixture)
    air_node = next(node for node in fixture["nodes"] if node["id"] == "air-1")
    air_node["params"].update(
        {
            "2-aco": True,
            "2-acp": True,
            "2-acm": 8,
            "2-acct": 25,
            "2-actt": 23,
            "2-acf": 1,
        }
    )
    gateway = FakeGateway(fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        climate_1_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_air-1_air_conditioner_1")
        climate_2_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_air-1_air_conditioner_2")

        climate_1_state = hass.states.get(climate_1_entity_id)
        climate_2_state = hass.states.get(climate_2_entity_id)
        assert climate_1_state is not None
        assert climate_2_state is not None
        assert climate_1_state.attributes["friendly_name"] == "Bedroom AC Air conditioner 1"
        assert climate_2_state.attributes["friendly_name"] == "Bedroom AC Air conditioner 2"
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_air_conditioner_delay_number_is_removed_as_obsolete_entity(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    registry = er.async_get(hass)
    stale_entity_ids: list[str] = []

    def create_stale_entries(entry: MockConfigEntry) -> None:
        stale_delay = registry.async_get_or_create(
            "number",
            DOMAIN,
            node_unique_id("127.0.0.1:65443", "air-1", "1-acd"),
            config_entry=entry,
        )
        stale_entity_ids.append(stale_delay.entity_id)

    entry = await _setup_entry(hass, gateway, before_setup=create_stale_entries)

    try:
        for entity_id in stale_entity_ids:
            assert registry.async_get(entity_id) is None
            assert hass.states.get(entity_id) is None
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_bath_heater_standard_platform_entities(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        climate_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_bath-1_bath_heater_climate")
        fan_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_bath-1_ve")
        heat_number_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_bath-1_he")
        mode_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_bath-1_bath_mode")
        registry = er.async_get(hass)

        assert hass.states.get(climate_entity_id).state == "heat"
        assert hass.states.get(climate_entity_id).attributes["temperature"] == 38.0
        assert registry.async_get(fan_entity_id).entity_category is EntityCategory.CONFIG
        assert registry.async_get(heat_number_entity_id).entity_category is EntityCategory.CONFIG
        assert registry.async_get(mode_entity_id).entity_category is EntityCategory.CONFIG

        await hass.services.async_call(
            "climate",
            "set_temperature",
            {ATTR_ENTITY_ID: climate_entity_id, "temperature": 40},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"tgt": 40}
        assert hass.states.get(climate_entity_id).attributes["temperature"] == 40.0
        gateway.update_node_params("bath-1", {"tgt": 40})
        await hass.async_block_till_done()
        assert hass.states.get(climate_entity_id).attributes["temperature"] == 40.0

        await hass.services.async_call(
            "fan",
            "set_percentage",
            {ATTR_ENTITY_ID: fan_entity_id, "percentage": 100},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"ve": 3}
        assert hass.states.get(fan_entity_id).attributes["percentage"] == 100
        gateway.update_node_params("bath-1", {"ve": 3})
        await hass.async_block_till_done()
        assert hass.states.get(fan_entity_id).attributes["percentage"] == 100

        await hass.services.async_call(
            "number",
            "set_value",
            {ATTR_ENTITY_ID: heat_number_entity_id, "value": 1},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"he": 1}
        assert float(hass.states.get(heat_number_entity_id).state) == 1.0
        gateway.update_node_params("bath-1", {"he": 1})
        await hass.async_block_till_done()
        assert float(hass.states.get(heat_number_entity_id).state) == 1.0

        await hass.services.async_call(
            "select",
            "select_option",
            {ATTR_ENTITY_ID: mode_entity_id, "option": "mode_4"},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"bhm": 4}
        assert hass.states.get(mode_entity_id).state == "mode_4"
        gateway.update_node_params("bath-1", {"bhm": 4})
        await hass.async_block_till_done()
        assert hass.states.get(mode_entity_id).state == "mode_4"
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_bath_heater_config_entities_project_acknowledged_target_until_push(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        fan_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_bath-1_ve")
        heat_number_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_bath-1_he")
        mode_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_bath-1_bath_mode")

        await hass.services.async_call(
            "fan",
            "set_percentage",
            {ATTR_ENTITY_ID: fan_entity_id, "percentage": 100},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert hass.states.get(fan_entity_id).attributes["percentage"] == 100
        gateway.update_node_params("bath-1", {"ve": 1})
        await hass.async_block_till_done()
        assert hass.states.get(fan_entity_id).attributes["percentage"] == 100
        gateway.update_node_params("bath-1", {"ve": 3})
        await hass.async_block_till_done()
        gateway.update_node_params("bath-1", {"ve": 1})
        await hass.async_block_till_done()
        assert hass.states.get(fan_entity_id).attributes["percentage"] == 33

        await hass.services.async_call(
            "number",
            "set_value",
            {ATTR_ENTITY_ID: heat_number_entity_id, "value": 1},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert float(hass.states.get(heat_number_entity_id).state) == 1.0
        gateway.update_node_params("bath-1", {"he": 1})
        await hass.async_block_till_done()
        gateway.update_node_params("bath-1", {"he": 2})
        await hass.async_block_till_done()
        assert float(hass.states.get(heat_number_entity_id).state) == 2.0

        await hass.services.async_call(
            "select",
            "select_option",
            {ATTR_ENTITY_ID: mode_entity_id, "option": "mode_4"},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert hass.states.get(mode_entity_id).state == "mode_4"
        gateway.update_node_params("bath-1", {"bhm": 4})
        await hass.async_block_till_done()
        gateway.update_node_params("bath-1", {"bhm": 2})
        await hass.async_block_till_done()
        assert hass.states.get(mode_entity_id).state == "mode_2"
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_device_registry_uses_model_without_protocol_diagnostics(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        device_registry = dr.async_get(hass)

        light = device_registry.async_get_device(identifiers={(DOMAIN, "127.0.0.1:65443:light-1")})
        assert light is not None
        assert light.name == "Kitchen light"
        assert light.model == "Light"
        assert light.model_id is None
        assert light.serial_number == "light-1"
        assert light.hw_version is None

        cover = device_registry.async_get_device(identifiers={(DOMAIN, "127.0.0.1:65443:curtain-1")})
        assert cover is not None
        assert cover.name == "Dream curtain"
        assert cover.model == "Dream curtain"
        assert cover.model_id is None
        assert cover.serial_number == "curtain-1"
        assert cover.hw_version is None

        knob_panel = device_registry.async_get_device(identifiers={(DOMAIN, "127.0.0.1:65443:knob-panel-1")})
        assert knob_panel is not None
        assert knob_panel.name == "Knob panel"
        assert knob_panel.model == "Knob panel"
        assert knob_panel.model_id is None
        assert knob_panel.serial_number == "knob-panel-1"
        assert knob_panel.hw_version is None

        gateway = device_registry.async_get_device(identifiers={(DOMAIN, "127.0.0.1:65443")})
        assert gateway is not None
        assert gateway.name == "Yeelight Pro Gateway 127.0.0.1"
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_device_registry_model_is_not_translated(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    hass.config.language = "zh-Hans"
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        device_registry = dr.async_get(hass)

        light = device_registry.async_get_device(identifiers={(DOMAIN, "127.0.0.1:65443:light-1")})
        assert light is not None
        assert light.model == "Light"

        cover = device_registry.async_get_device(identifiers={(DOMAIN, "127.0.0.1:65443:curtain-1")})
        assert cover is not None
        assert cover.model == "Dream curtain"

        knob_panel = device_registry.async_get_device(identifiers={(DOMAIN, "127.0.0.1:65443:knob-panel-1")})
        assert knob_panel is not None
        assert knob_panel.model == "Knob panel"
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_unknown_property_nodes_are_diagnostics_only(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        gateway.update_node_params("unknown-prop-only", {"p": True, "l": 42})
        await hass.async_block_till_done()

        registry = er.async_get(hass)
        entity_unique_ids = {item.unique_id for item in er.async_entries_for_config_entry(registry, entry.entry_id)}
        assert not any("unknown-prop-only" in unique_id for unique_id in entity_unique_ids)

        from custom_components.yeelight_pro.diagnostics import async_get_config_entry_diagnostics

        diagnostics = await async_get_config_entry_diagnostics(hass, entry)
        unknown = diagnostics["snapshot"]["unknown_property_nodes"]
        assert unknown["count"] == 1
        assert "nt=2;pt=None;params=l,p" in unknown["by_shape"]
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_dream_curtain_discovers_fabric_cover_and_slat_number_only(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    fixture = deepcopy(topology_fixture)
    dream_curtain = next(node for node in fixture["nodes"] if node["id"] == "curtain-1")
    dream_curtain.update({"type": 6, "pt": 22})
    fixture["nodes"].append(
        {
            "id": "ordinary-curtain",
            "nt": 2,
            "type": 6,
            "pt": 6,
            "name": "Ordinary curtain",
            "roomId": "room-2",
            "params": {"cp": 40, "tp": 40, "rs": 1},
        }
    )
    gateway = FakeGateway(fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        registry = er.async_get(hass)
        dream_cover_id = _entity_id_for_unique_id(hass, entry.entry_id, "_curtain-1_cover")
        slat_number_id = _entity_id_for_unique_id(hass, entry.entry_id, "_curtain-1_slat_position")
        reverse_switch_id = _entity_id_for_unique_id(hass, entry.entry_id, "_curtain-1_reverse_slat_direction")
        ordinary_cover_id = _entity_id_for_unique_id(hass, entry.entry_id, "_ordinary-curtain_cover")
        entries = er.async_entries_for_config_entry(registry, entry.entry_id)
        fabric_features = int(
            CoverEntityFeature.OPEN
            | CoverEntityFeature.CLOSE
            | CoverEntityFeature.STOP
            | CoverEntityFeature.SET_POSITION
        )

        dream_cover = hass.states.get(dream_cover_id)
        assert dream_cover is not None
        assert dream_cover.attributes["supported_features"] == fabric_features
        assert "current_tilt_position" not in dream_cover.attributes

        slat_number = hass.states.get(slat_number_id)
        assert slat_number is not None
        assert float(slat_number.state) == 25.0
        assert slat_number.attributes["min"] == 0
        assert slat_number.attributes["max"] == 100
        assert registry.async_get(slat_number_id).entity_category is None

        reverse_switch = hass.states.get(reverse_switch_id)
        assert reverse_switch is not None
        assert reverse_switch.state == STATE_OFF
        assert registry.async_get(reverse_switch_id).entity_category is EntityCategory.CONFIG

        ordinary_cover = hass.states.get(ordinary_cover_id)
        assert ordinary_cover is not None
        assert ordinary_cover.attributes["current_position"] == 40
        assert ordinary_cover.attributes["supported_features"] == fabric_features
        assert "current_tilt_position" not in ordinary_cover.attributes
        assert not any(entry.unique_id.endswith("_ordinary-curtain_slat_position") for entry in entries)
        assert not any(entry.unique_id.endswith("_ordinary-curtain_reverse_slat_direction") for entry in entries)
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_dream_curtain_slat_number_projects_writes_and_availability(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    fixture = deepcopy(topology_fixture)
    dream_curtain = next(node for node in fixture["nodes"] if node["id"] == "curtain-1")
    dream_curtain.update({"type": 6, "pt": 22})
    gateway = FakeGateway(fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        slat_number_id = _entity_id_for_unique_id(hass, entry.entry_id, "_curtain-1_slat_position")

        for angle, position in ((0, 0), (90, 50), (119, 66), (180, 100)):
            gateway.update_node_params("curtain-1", {"cra": angle, "trs": 1})
            await hass.async_block_till_done()
            assert float(hass.states.get(slat_number_id).state) == position

        await hass.services.async_call(
            "number",
            "set_value",
            {ATTR_ENTITY_ID: slat_number_id, "value": 66},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"tra": 119}

        gateway.update_node_params("curtain-1", {"trs": 0})
        await hass.async_block_till_done()
        assert hass.states.get(slat_number_id).state == STATE_UNKNOWN

        unavailable_fixture = deepcopy(fixture)
        unavailable_curtain = next(node for node in unavailable_fixture["nodes"] if node["id"] == "curtain-1")
        unavailable_curtain["o"] = False
        gateway.replace_topology(unavailable_fixture)
        await hass.async_block_till_done()
        assert hass.states.get(slat_number_id).state == STATE_UNAVAILABLE
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_dream_curtain_slat_direction_configuration_is_persistent(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    fixture = deepcopy(topology_fixture)
    dream_curtain = next(node for node in fixture["nodes"] if node["id"] == "curtain-1")
    dream_curtain.update({"type": 6, "pt": 22})
    dream_curtain["params"].update({"cra": 119, "tra": 119, "trs": 1})
    gateway = FakeGateway(fixture)
    with patch("custom_components.yeelight_pro.coordinator.YeelightProClient", return_value=gateway):
        entry = await _setup_entry(hass, gateway, reversed_dream_curtain_node_ids=["curtain-1"])

        try:
            slat_number_id = _entity_id_for_unique_id(hass, entry.entry_id, "_curtain-1_slat_position")
            reverse_switch_id = _entity_id_for_unique_id(hass, entry.entry_id, "_curtain-1_reverse_slat_direction")

            assert hass.states.get(reverse_switch_id).state == STATE_ON
            assert float(hass.states.get(slat_number_id).state) == 34

            await hass.services.async_call(
                "number",
                "set_value",
                {ATTR_ENTITY_ID: slat_number_id, "value": 66},
                blocking=True,
            )
            await hass.async_block_till_done()
            assert gateway.commands[-1].to_payload()["set"] == {"tra": 61}

            await hass.services.async_call(
                "switch",
                "turn_off",
                {ATTR_ENTITY_ID: reverse_switch_id},
                blocking=True,
            )
            await hass.async_block_till_done()

            assert entry.options.get(CONF_REVERSED_DREAM_CURTAIN_NODE_IDS, []) == []
            assert hass.states.get(reverse_switch_id).state == STATE_OFF
            assert float(hass.states.get(slat_number_id).state) == 66
        finally:
            await hass.config_entries.async_unload(entry.entry_id)
            await hass.async_block_till_done()


async def test_cover_fabric_services_send_standard_commands(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        cover_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_curtain-1_cover")

        await hass.services.async_call(
            "cover",
            "set_cover_position",
            {ATTR_ENTITY_ID: cover_entity_id, ATTR_POSITION: 66},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["set"] == {"tp": 66}
        assert hass.states.get(cover_entity_id).state == "opening"
        assert hass.states.get(cover_entity_id).attributes["current_position"] == 20

        await hass.services.async_call(
            "cover",
            "stop_cover",
            {ATTR_ENTITY_ID: cover_entity_id},
            blocking=True,
        )
        await hass.async_block_till_done()
        assert gateway.commands[-1].to_payload()["action"] == {"motorAdjust": {"type": "pause"}}
        assert hass.states.get(cover_entity_id).state == "open"
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_color_light_color_mode_follows_protocol_m_param(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    fixture = deepcopy(topology_fixture)
    fixture["nodes"].append(
        {
            "id": "color-light-1",
            "nt": 2,
            "type": 4,
            "name": "Color Strip",
            "params": {"p": True, "l": 70, "ct": 4000, "c": 16711680, "m": 1},
        }
    )
    gateway = FakeGateway(fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        color_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_color-light-1_light")
        assert hass.states.get(color_entity_id).attributes["color_mode"] == "color_temp"

        gateway.update_node_params("color-light-1", {"m": 2})
        await hass.async_block_till_done()
        assert hass.states.get(color_entity_id).attributes["color_mode"] == "rgb"
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_air_conditioner_offline_when_aco_is_false(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        ac_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_air-1_air_conditioner_1")
        assert hass.states.get(ac_entity_id).state == HVACMode.OFF

        gateway.update_node_params("air-1", {"1-aco": False})
        await hass.async_block_till_done()
        assert hass.states.get(ac_entity_id).state == STATE_UNAVAILABLE

        gateway.update_node_params("air-1", {"1-aco": True})
        await hass.async_block_till_done()
        assert hass.states.get(ac_entity_id).state == HVACMode.OFF
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_coordinator_periodic_refresh_uses_lightweight_reconcile_when_ready(
    hass: HomeAssistant,
    topology_fixture: dict[str, Any],
) -> None:
    gateway = FakeGateway(topology_fixture)
    entry = await _setup_entry(hass, gateway)

    try:
        coordinator = entry.runtime_data
        light_entity_id = _entity_id_for_unique_id(hass, entry.entry_id, "_light-1_light")
        assert hass.states.get(light_entity_id).state == STATE_ON
        initial_sync_count = len(gateway.sync_kwargs)

        for node in gateway.fixture["nodes"]:
            if node["id"] == "light-1":
                node["params"]["p"] = False

        await coordinator.async_refresh()
        await hass.async_block_till_done()

        assert len(gateway.sync_kwargs) == initial_sync_count
        assert gateway.reconcile_kwargs == [{"include_groups": True}]
        assert hass.states.get(light_entity_id).state == STATE_OFF
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def _setup_entry(
    hass: HomeAssistant,
    gateway: FakeGateway,
    *,
    import_room_ids: list[str] | None = None,
    reversed_dream_curtain_node_ids: list[str] | None = None,
    switch_modes: dict[str, str] | None = None,
    before_setup: Callable[[MockConfigEntry], None] | None = None,
) -> MockConfigEntry:
    options = {
        CONF_IMPORT_ROOM_IDS: import_room_ids or [],
        CONF_SWITCH_MODES: switch_modes or {},
    }
    if reversed_dream_curtain_node_ids is not None:
        options[CONF_REVERSED_DREAM_CURTAIN_NODE_IDS] = reversed_dream_curtain_node_ids
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={CONF_HOST: "127.0.0.1", CONF_PORT: 65443},
        options=options,
    )
    entry.add_to_hass(hass)
    if before_setup is not None:
        before_setup(entry)
    with patch("custom_components.yeelight_pro.coordinator.YeelightProClient", return_value=gateway):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
    return entry


def _entity_id_for_unique_id(hass: HomeAssistant, entry_id: str, unique_id_suffix: str) -> str:
    registry = er.async_get(hass)
    for entry in er.async_entries_for_config_entry(registry, entry_id):
        if entry.unique_id.endswith(unique_id_suffix):
            return entry.entity_id
    raise AssertionError(f"entity with unique id suffix {unique_id_suffix} not found")


def _trigger_info() -> dict[str, Any]:
    return {
        "domain": DOMAIN,
        "name": "test",
        "home_assistant_start": False,
        "variables": {},
        "trigger_data": {
            "id": "0",
            "idx": "0",
            "alias": None,
        },
    }
