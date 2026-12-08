from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Mapping
from contextlib import suppress
from datetime import UTC, datetime
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_HOST, CONF_PORT
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from .client import ClientState, YeelightProClient
from .const import (
    CONF_DEFAULT_LIGHT_TRANSITION,
    CONF_IMPORT_ROOM_IDS,
    CONF_LIGHT_BATCH_DELAY_STEP_MS,
    CONF_REVERSED_DREAM_CURTAIN_NODE_IDS,
    CONF_SWITCH_MODES,
    DEFAULT_LIGHT_BATCH_DELAY_STEP_MS,
    DEFAULT_LIGHT_TRANSITION,
    DEFAULT_RECONCILE_INTERVAL,
    DEFAULT_RECONNECT_DELAY,
    DEFAULT_REQUEST_TIMEOUT,
    DOMAIN,
    EVENT_YEELIGHT_PRO,
)
from .helpers import (
    device_model_key,
    event_data,
    is_relay_switch,
    is_wireless_switch,
    node_identifier,
    node_key,
    should_import_node,
)
from .protocol import GatewayEvent, Node, NodeId, PropertyChange, YeelightProError

_LOGGER = logging.getLogger(__name__)

EventCallback = Callable[[GatewayEvent], None]
TopologyCallback = Callable[[], None]
NodeCallback = Callable[[], None]

DEFAULT_DEVICE_MODELS = {
    "air_conditioner_controller": "Air conditioner controller",
    "bath_heater": "Bath heater",
    "curtain": "Curtain",
    "double_relay_switch": "Double relay switch",
    "dream_curtain": "Dream curtain",
    "knob_panel": "Knob panel",
    "light": "Light",
    "light_group": "Light group",
    "multi_key_relay_switch": "Multi-key relay switch",
    "scene_panel": "Scene panel",
    "sensor": "Sensor",
    "yeelight_pro_device": "Yeelight Pro device",
}


class YeelightProCoordinator(DataUpdateCoordinator[dict[str, Node]]):
    def __init__(self, hass: HomeAssistant, entry: ConfigEntry) -> None:
        self.entry = entry
        self.host: str = entry.data[CONF_HOST]
        self.port: int = entry.data.get(CONF_PORT, 65443)
        self.default_light_transition: float = entry.options.get(
            CONF_DEFAULT_LIGHT_TRANSITION, DEFAULT_LIGHT_TRANSITION
        )
        self.import_room_ids: frozenset[str] = frozenset(
            str(room_id)
            for room_id in entry.options.get(CONF_IMPORT_ROOM_IDS, entry.data.get(CONF_IMPORT_ROOM_IDS, []))
        )
        self.switch_modes: Mapping[str, str] = {
            str(node_id): str(mode)
            for node_id, mode in entry.options.get(CONF_SWITCH_MODES, entry.data.get(CONF_SWITCH_MODES, {})).items()
        }
        self.gateway_id = f"{self.host}:{self.port}"
        self.client = YeelightProClient(
            self.host,
            port=self.port,
            request_timeout=DEFAULT_REQUEST_TIMEOUT,
            reconnect_delay=DEFAULT_RECONNECT_DELAY,
            light_batch_delay_step_ms=entry.options.get(
                CONF_LIGHT_BATCH_DELAY_STEP_MS, DEFAULT_LIGHT_BATCH_DELAY_STEP_MS
            ),
        )
        self._stopped = False
        self.gateway_device_id: str | None = None
        self._unsub_client: list[Callable[[], None]] = []
        self._supervisor_task: asyncio.Task[None] | None = None
        self._node_listeners: dict[str, list[NodeCallback]] = {}
        self._topology_listeners: list[TopologyCallback] = []
        self._event_listeners: dict[str, list[EventCallback]] = {}
        self._unavailable_logged = False
        self._unavailable_since: datetime | None = None
        self._last_snapshot: tuple[object, ...] | None = None

        super().__init__(
            hass,
            _LOGGER,
            config_entry=entry,
            name=f"{DOMAIN}-{self.gateway_id}",
            update_interval=DEFAULT_RECONCILE_INTERVAL,
        )

    async def async_setup(self) -> None:
        self._unsub_client = [
            self.client.on_state_change(self._async_handle_client_state),
            self.client.on_topology_change(self._async_handle_topology_change),
            self.client.on_nodes_change(self._async_handle_nodes_change),
            self.client.on_event(self._async_handle_event),
        ]
        await self.client.connect()
        await self.client.sync(
            include_groups=True,
            include_rooms=bool(self.import_room_ids),
        )
        self._mark_gateway_available("initial sync")
        self._log_gateway_snapshot("initial sync")
        self.async_set_updated_data(self._current_data())
        self._register_gateway_device()
        self._supervisor_task = self.entry.async_create_background_task(
            self.hass,
            self.client.run_forever(
                include_groups=True,
                include_rooms=bool(self.import_room_ids),
            ),
            name=f"yeelight-pro-supervisor-{self.gateway_id}",
        )

    async def async_shutdown(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        await super().async_shutdown()
        if self._supervisor_task is not None:
            self._supervisor_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._supervisor_task
            self._supervisor_task = None
        for unsub in self._unsub_client:
            unsub()
        self._unsub_client.clear()
        await self.client.close()

    async def _async_update_data(self) -> dict[str, Node]:
        try:
            if not self.client.is_connected or self.client.state != ClientState.READY:
                if not self.client.is_connected:
                    await self.client.connect()
                await self.client.sync(
                    include_groups=True,
                    include_rooms=bool(self.import_room_ids),
                )
            else:
                await self.client.reconcile_properties(include_groups=True)
        except (OSError, TimeoutError, YeelightProError) as exc:
            self._mark_gateway_unavailable("refresh failed", exc)
            raise UpdateFailed(_format_gateway_error(self.host, self.port, "refresh failed", exc)) from exc
        self._mark_gateway_available("refresh")
        self._log_gateway_snapshot("refresh")
        return self._current_data()

    def _current_data(self) -> dict[str, Node]:
        return {node_key(node.id): node for node in self.client.nodes() if self._should_import(node)}

    def _should_import(self, node: Node) -> bool:
        return should_import_node(
            node,
            import_room_ids=self.import_room_ids,
            room_id=self.client.room_id_for_node(node),
        )

    @callback
    def _async_handle_topology_change(self) -> None:
        if self._stopped:
            return
        self.data = self._current_data()
        for listener in list(self._topology_listeners):
            listener()
        self._notify_all_node_listeners()
        self._log_gateway_snapshot("topology", force=True)

    @callback
    def _async_handle_nodes_change(self, changes: tuple[PropertyChange, ...]) -> None:
        if self._stopped:
            return
        data = dict(self.data or {})
        updated_keys: list[str] = []
        structure_changed = False
        for change in changes:
            before = change.before
            node = change.after
            key = node_key(node.id)
            if before is None or before.property_type != node.property_type or set(before.params) != set(node.params):
                structure_changed = True
            if self._should_import(node):
                data[key] = node
                updated_keys.append(key)
            elif key in data:
                data.pop(key, None)
                updated_keys.append(key)
                structure_changed = True
        self.data = data
        if structure_changed:
            for listener in list(self._topology_listeners):
                listener()
        for key in updated_keys:
            for listener in list(self._node_listeners.get(key, ())):
                listener()
        self._log_gateway_snapshot("property push")

    @callback
    def _async_handle_client_state(self, state: ClientState, error: BaseException | None) -> None:
        if self._stopped:
            return
        if state == ClientState.READY:
            self._mark_gateway_available("session ready")
            if not self.last_update_success:
                self.async_set_updated_data(self._current_data())
            return
        if state != ClientState.DISCONNECTED:
            return
        err = error or self.client.last_disconnect_error or YeelightProError("gateway connection closed")
        self._mark_gateway_unavailable("connection closed", err)
        self.async_set_update_error(UpdateFailed(_format_gateway_error(self.host, self.port, "connection closed", err)))

    @callback
    def _async_handle_event(self, event: GatewayEvent) -> None:
        node = self.node(event.id)
        if node is not None and not self.uses_button_events(node):
            return
        device_id = self.device_id_for_node(event.id)
        data = event_data(event, device_id=device_id)
        self.hass.bus.async_fire(EVENT_YEELIGHT_PRO, data)
        for listener in list(self._event_listeners.get(node_key(event.id), ())):
            listener(event)

    def add_node_listener(self, node_id: NodeId, listener: NodeCallback) -> Callable[[], None]:
        return _add_keyed_listener(self._node_listeners, node_key(node_id), listener)

    def add_topology_listener(self, listener: TopologyCallback) -> Callable[[], None]:
        self._topology_listeners.append(listener)

        def remove() -> None:
            with suppress(ValueError):
                self._topology_listeners.remove(listener)

        return remove

    def add_event_listener(self, node_id: NodeId, listener: EventCallback) -> Callable[[], None]:
        return _add_keyed_listener(self._event_listeners, node_key(node_id), listener)

    def _notify_all_node_listeners(self) -> None:
        for listeners in list(self._node_listeners.values()):
            for listener in list(listeners):
                listener()

    def node(self, node_id: NodeId) -> Node | None:
        return (self.data or {}).get(node_key(node_id))

    def nodes(self) -> list[Node]:
        return list((self.data or {}).values())

    def uses_relay_switches(self, node: Node) -> bool:
        return is_relay_switch(node, self.switch_modes)

    def uses_wireless_relay_sensors(self, node: Node) -> bool:
        return is_wireless_switch(node, self.switch_modes)

    def uses_button_events(self, node: Node) -> bool:
        return not is_relay_switch(node, self.switch_modes)

    @property
    def reversed_slat_node_ids(self) -> frozenset[str]:
        configured = self.entry.options.get(CONF_REVERSED_DREAM_CURTAIN_NODE_IDS, [])
        if not isinstance(configured, list):
            return frozenset()
        return frozenset(str(node_id) for node_id in configured)

    def is_slat_reversed(self, node_id: NodeId) -> bool:
        return node_key(node_id) in self.reversed_slat_node_ids

    @callback
    def async_set_slat_reversed(self, node_id: NodeId, reversed_: bool) -> None:
        configured = set(self.reversed_slat_node_ids)
        key = node_key(node_id)
        if (key in configured) == reversed_:
            return
        if reversed_:
            configured.add(key)
        else:
            configured.discard(key)
        options = dict(self.entry.options)
        if configured:
            options[CONF_REVERSED_DREAM_CURTAIN_NODE_IDS] = sorted(configured)
        else:
            options.pop(CONF_REVERSED_DREAM_CURTAIN_NODE_IDS, None)
        self.hass.config_entries.async_update_entry(self.entry, options=options)

    def diagnostics(self) -> dict[str, Any]:
        return self.client.diagnostics()

    def _mark_gateway_unavailable(self, reason: str, exc: BaseException | None = None) -> None:
        if self._unavailable_logged:
            return
        self._unavailable_logged = True
        self._unavailable_since = datetime.now(UTC)
        if exc is None:
            _LOGGER.info(
                "Yeelight Pro gateway %s:%s unavailable: %s; state=%s",
                self.host,
                self.port,
                reason,
                self.client.state,
            )
            return
        _LOGGER.info(
            "Yeelight Pro gateway %s:%s unavailable: %s; error=%s: %s; state=%s",
            self.host,
            self.port,
            reason,
            type(exc).__name__,
            exc,
            self.client.state,
        )

    def _mark_gateway_available(self, reason: str) -> None:
        if not self._unavailable_logged:
            _LOGGER.debug("Yeelight Pro gateway %s:%s connected after %s", self.host, self.port, reason)
            return
        unavailable_since = self._unavailable_since
        self._unavailable_logged = False
        self._unavailable_since = None
        if unavailable_since is None:
            _LOGGER.info("Yeelight Pro gateway %s:%s back online after %s", self.host, self.port, reason)
            return
        downtime = datetime.now(UTC) - unavailable_since
        _LOGGER.info(
            "Yeelight Pro gateway %s:%s back online after %s; unavailable_for=%.1fs",
            self.host,
            self.port,
            reason,
            downtime.total_seconds(),
        )

    def _log_gateway_snapshot(self, reason: str = "sync", *, force: bool = False) -> None:
        imported_nodes = len(self.data or {})
        diagnostics = self.client.diagnostics()
        snap = diagnostics["snapshot"]
        unknown_summary = snap["unknown_property_nodes"]
        snapshot = (
            snap["nodes"],
            imported_nodes,
            snap["rooms"],
            snap["groups"],
            unknown_summary["count"],
            tuple(sorted(unknown_summary["by_shape"].items())),
            diagnostics["last_full_sync_source"],
        )
        if not force and snapshot == self._last_snapshot:
            return
        self._last_snapshot = snapshot
        _LOGGER.debug(
            "Yeelight Pro gateway %s:%s state snapshot after %s; nodes=%d imported=%d rooms=%d groups=%d "
            "unknown_property_nodes=%d full_sync_source=%s room_filter=%s",
            self.host,
            self.port,
            reason,
            snapshot[0],
            snapshot[1],
            snapshot[2],
            snapshot[3],
            snapshot[4],
            snapshot[6],
            sorted(self.import_room_ids),
        )

    def gateway_identifier(self) -> tuple[str, str]:
        return (DOMAIN, self.gateway_id)

    def node_identifier(self, node_id: NodeId) -> tuple[str, str]:
        return (DOMAIN, node_identifier(self.gateway_id, node_id))

    def device_id_for_node(self, node_id: NodeId) -> str | None:
        registry = dr.async_get(self.hass)
        identifier = self.node_identifier(node_id)
        if hasattr(registry, "async_get_device_by_identifier"):
            device = registry.async_get_device_by_identifier(identifier, self.entry.entry_id)
        else:
            device = registry.async_get_device(identifiers={identifier})
        return device.id if device is not None else None

    def node_id_for_device_id(self, device_id: str) -> NodeId | None:
        registry = dr.async_get(self.hass)
        device = registry.async_get(device_id)
        if device is None:
            return None
        prefix = f"{self.gateway_id}:"
        for domain, ident in device.identifiers:
            if domain == DOMAIN and ident.startswith(prefix):
                raw_node_id = ident.removeprefix(prefix)
                node = self.node(raw_node_id)
                return node.id if node is not None else raw_node_id
        return None

    def device_model_name(self, node: Node) -> str:
        return DEFAULT_DEVICE_MODELS[device_model_key(node)]

    def _register_gateway_device(self) -> None:
        registry = dr.async_get(self.hass)
        device = registry.async_get_or_create(
            config_entry_id=self.entry.entry_id,
            identifiers={self.gateway_identifier()},
            manufacturer="Yeelight",
            translation_key="gateway",
            translation_placeholders={"host": self.host},
            configuration_url=f"http://{self.host}",
        )
        self.gateway_device_id = device.id


def _add_keyed_listener(mapping: dict[str, list[Any]], key: str, listener: Any) -> Callable[[], None]:
    mapping.setdefault(key, []).append(listener)

    def remove() -> None:
        listeners = mapping.get(key)
        if listeners is None:
            return
        with suppress(ValueError):
            listeners.remove(listener)
        if not listeners:
            mapping.pop(key, None)

    return remove


def _format_gateway_error(host: str, port: int, reason: str, exc: BaseException) -> str:
    return f"Yeelight Pro gateway {host}:{port} {reason}: {type(exc).__name__}: {exc}"
