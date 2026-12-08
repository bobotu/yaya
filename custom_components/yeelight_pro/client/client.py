"""Asyncio Yeelight Pro gateway client.

Connection lifecycle has four states: DISCONNECTED, SYNCING, READY, and terminal
CLOSED. Initial sync requests gateway_get.topology, waits up to full_prop_timeout
for the gateway's automatic full gateway_post.prop push, and falls back to
polling both gateway_get.node(0) and gateway_get.group(0) because node(0) omits
nt=4 mesh groups.

Writes commit directly to the snapshot on gateway ACK and register a time-bounded
WriteGuard to suppress stale echoes and mid-ramp intermediates without ever
rolling back on timeout. Unconfirmed writes trigger one debounced lightweight
reconcile_properties() once the guard window expires, complementing periodic
reconciliation.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import suppress
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal

from ..protocol import (
    DEFAULT_LIGHT_BATCH_DELAY_STEP_MS,
    DEFAULT_MESH_NODE_TYPE,
    GATEWAY_CONTROL_PORT,
    BlinkType,
    ConnectionClosed,
    GatewayEvent,
    GatewayMethod,
    GatewaySnapshot,
    MotorAction,
    Node,
    NodeCommand,
    NodeId,
    NodeType,
    PropertyChange,
    ProtocolError,
    YeelightProError,
    blink_action,
    motor_adjust_action,
    node_id_or_none,
    parse_events,
)
from .batcher import WriteBatcher, batch_settle_delay
from .guard import DEFAULT_GUARD_MARGIN, WriteGuard
from .transport import GatewayTransport, OpenConnectionFn

JSONDict = dict[str, Any]
StateCallback = Callable[["ClientState", BaseException | None], None]
TopologyCallback = Callable[[], None]
NodesCallback = Callable[[tuple[PropertyChange, ...]], None]
EventCallback = Callable[[GatewayEvent], None]

_LOGGER = logging.getLogger(__name__)


class ClientState(StrEnum):
    DISCONNECTED = "disconnected"
    SYNCING = "syncing"
    READY = "ready"
    CLOSED = "closed"


class YeelightProClient:
    """Asyncio Yeelight Pro gateway client."""

    def __init__(
        self,
        host: str,
        *,
        port: int = GATEWAY_CONTROL_PORT,
        request_timeout: float = 5.0,
        reconnect_delay: float = 2.0,
        set_prop_batch_delay: float = 0.01,
        light_batch_delay_step_ms: int = DEFAULT_LIGHT_BATCH_DELAY_STEP_MS,
        guard_margin: float = DEFAULT_GUARD_MARGIN,
        reconcile_after_write: bool = True,
        full_prop_timeout: float = 5.0,
        open_connection: OpenConnectionFn | None = None,
        transport: GatewayTransport | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.reconnect_delay = max(0.0, reconnect_delay)
        self.guard_margin = max(0.0, guard_margin)
        self.reconcile_after_write = reconcile_after_write
        self.full_prop_timeout = max(0.0, full_prop_timeout)

        self.transport = transport or GatewayTransport(
            host,
            port=port,
            request_timeout=request_timeout,
            open_connection=open_connection,
        )
        self.transport.set_callbacks(on_push=self._handle_push, on_disconnect=self._handle_disconnect)

        self.snapshot = GatewaySnapshot()
        self.guard = WriteGuard()
        self.batcher = WriteBatcher(
            self._send_set_prop_batch,
            self._on_batch_ack,
            batch_delay=set_prop_batch_delay,
            light_batch_delay_step_ms=light_batch_delay_step_ms,
        )

        self.state = ClientState.DISCONNECTED
        self.last_full_sync_at: datetime | None = None
        self.last_full_sync_source: Literal["push", "poll"] | None = None

        self._sync_lock = asyncio.Lock()
        self._reconcile_lock = asyncio.Lock()
        self._active_sync_task: asyncio.Task[None] | None = None
        self._full_prop_event = asyncio.Event()
        self._sync_buffered_prop_push: Mapping[str, Any] | None = None
        self._closed_event = asyncio.Event()
        self._reconcile_timer: asyncio.TimerHandle | None = None
        self._reconcile_task: asyncio.Task[None] | None = None

        self._state_listeners: list[StateCallback] = []
        self._topology_listeners: list[TopologyCallback] = []
        self._nodes_listeners: list[NodesCallback] = []
        self._event_listeners: list[EventCallback] = []

    async def __aenter__(self) -> YeelightProClient:
        await self.connect()
        return self

    async def __aexit__(self, *_exc_info: object) -> None:
        await self.close()

    @property
    def is_connected(self) -> bool:
        return self.transport.is_connected

    @property
    def last_disconnect_error(self) -> BaseException | None:
        return self.transport.last_error

    def on_state_change(self, callback: StateCallback) -> Callable[[], None]:
        return _register_listener(self._state_listeners, callback)

    def on_topology_change(self, callback: TopologyCallback) -> Callable[[], None]:
        return _register_listener(self._topology_listeners, callback)

    def on_nodes_change(self, callback: NodesCallback) -> Callable[[], None]:
        return _register_listener(self._nodes_listeners, callback)

    def on_event(self, callback: EventCallback) -> Callable[[], None]:
        return _register_listener(self._event_listeners, callback)

    async def connect(self) -> None:
        if self.state == ClientState.CLOSED:
            raise ConnectionClosed("gateway client is closed")
        self.batcher.reopen()
        await self.transport.connect()

    async def sync(
        self,
        *,
        include_groups: bool = False,
        include_rooms: bool = False,
        include_scenes: bool = False,
    ) -> None:
        if self.state == ClientState.CLOSED:
            raise ConnectionClosed("gateway client is closed")
        async with self._sync_lock:
            if self.state == ClientState.CLOSED:
                raise ConnectionClosed("gateway client is closed")
            task = asyncio.create_task(
                self._run_sync(
                    include_groups=include_groups,
                    include_rooms=include_rooms,
                    include_scenes=include_scenes,
                ),
                name=f"yeelight-pro-sync-{self.host}:{self.port}",
            )
            self._active_sync_task = task
            try:
                await task
            except asyncio.CancelledError as exc:
                if self.state == ClientState.CLOSED:
                    raise ConnectionClosed("gateway client is closed") from exc
                raise
            finally:
                if self._active_sync_task is task:
                    self._active_sync_task = None

    async def _run_sync(
        self,
        *,
        include_groups: bool,
        include_rooms: bool,
        include_scenes: bool,
    ) -> None:
        self._clear_guards()
        self._set_state(ClientState.SYNCING)
        self._full_prop_event.clear()
        self._sync_buffered_prop_push = None
        try:
            topology_msg = await self.transport.request(GatewayMethod.GET_TOPOLOGY)
            self.snapshot.apply_topology(topology_msg, replace_existing=True)
            if self._sync_buffered_prop_push is not None and self.snapshot.is_full_prop_push(
                self._sync_buffered_prop_push
            ):
                self._full_prop_event.set()
            self._sync_buffered_prop_push = None

            got_full_push = False
            if self.snapshot.topology_node_ids:
                with suppress(TimeoutError):
                    await asyncio.wait_for(self._full_prop_event.wait(), timeout=self.full_prop_timeout)
                    got_full_push = True

            if got_full_push:
                self.last_full_sync_source = "push"
                if include_groups:
                    groups_msg = await self.transport.request(GatewayMethod.GET_GROUP, _id_payload(0))
                    self.snapshot.apply_groups(groups_msg)
            else:
                self.last_full_sync_source = "poll"
                if include_groups or any(n.nt == NodeType.MESH_GROUP for n in self.snapshot.nodes.values()):
                    nodes_msg, groups_msg = await asyncio.gather(
                        self.transport.request(GatewayMethod.GET_NODE, _id_payload(0)),
                        self.transport.request(GatewayMethod.GET_GROUP, _id_payload(0)),
                    )
                    self.snapshot.apply_properties(nodes_msg)
                    self.snapshot.apply_groups(groups_msg)
                else:
                    nodes_msg = await self.transport.request(GatewayMethod.GET_NODE, _id_payload(0))
                    self.snapshot.apply_properties(nodes_msg)

            if include_rooms:
                self.snapshot.apply_rooms(await self.transport.request(GatewayMethod.GET_ROOM, _id_payload(0)))
            if include_scenes:
                self.snapshot.apply_scenes(await self.transport.request(GatewayMethod.GET_SCENE, _id_payload(0)))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._sync_buffered_prop_push = None
            await self.transport.disconnect(exc, notify=False)
            if self.state != ClientState.CLOSED:
                self._clear_guards()
                self._set_state(ClientState.DISCONNECTED, exc)
            raise

        self.last_full_sync_at = datetime.now(UTC)
        self._set_state(ClientState.READY)
        self._emit_topology()

    async def reconcile_properties(self, *, include_groups: bool = True) -> None:
        """Reconcile node and mesh-group properties from the gateway RAM cache."""
        if self.state == ClientState.CLOSED:
            raise ConnectionClosed("gateway client is closed")
        if self.state != ClientState.READY or not self.is_connected:
            return
        async with self._reconcile_lock:
            if self.state != ClientState.READY or not self.is_connected:
                return
            need_groups = include_groups or any(n.nt == NodeType.MESH_GROUP for n in self.snapshot.nodes.values())
            groups_msg: Mapping[str, Any] | None = None
            if need_groups:
                nodes_msg, groups_msg = await asyncio.gather(
                    self.transport.request(GatewayMethod.GET_NODE, _id_payload(0)),
                    self.transport.request(GatewayMethod.GET_GROUP, _id_payload(0)),
                )
            else:
                nodes_msg = await self.transport.request(GatewayMethod.GET_NODE, _id_payload(0))

            if self.state != ClientState.READY:
                return

            now = asyncio.get_running_loop().time()
            filtered_nodes = self.guard.filter_message(nodes_msg, now=now)
            filtered_groups = self.guard.filter_message(groups_msg, now=now) if groups_msg is not None else None

            before = self._nodes_by_key()
            changed = set(self.snapshot.apply_properties(filtered_nodes))
            combined_message: dict[str, Any] = {
                "method": "reconcile",
                "nodes": filtered_nodes.get("nodes", []),
            }
            if filtered_groups is not None:
                changed.update(self.snapshot.apply_groups(filtered_groups))
                combined_message["groups"] = filtered_groups.get("groups", [])

            self._schedule_post_write_reconcile()
            self._emit_node_changes(before, changed, combined_message)

    async def run_forever(
        self,
        *,
        include_groups: bool = True,
        include_rooms: bool = False,
        include_scenes: bool = False,
    ) -> None:
        """Maintain connection and automatic resynchronization until closed."""
        while self.state != ClientState.CLOSED:
            if not self.is_connected:
                try:
                    await self.connect()
                    await self.sync(
                        include_groups=include_groups,
                        include_rooms=include_rooms,
                        include_scenes=include_scenes,
                    )
                except asyncio.CancelledError:
                    return
                except (OSError, TimeoutError, YeelightProError) as exc:
                    _LOGGER.debug("Yeelight Pro reconnect attempt failed: %r", exc)
                    if self.state != ClientState.CLOSED:
                        self._set_state(ClientState.DISCONNECTED, exc)
                        await self._sleep_until_closed(self.reconnect_delay)
                    continue

            await self._wait_disconnected_or_closed()
            if self.state == ClientState.CLOSED:
                return
            await self._sleep_until_closed(self.reconnect_delay)

    async def close(self) -> None:
        if self.state == ClientState.CLOSED:
            return
        self._cancel_reconcile()
        self._closed_event.set()
        self._set_state(ClientState.CLOSED)

        if self._active_sync_task is not None and not self._active_sync_task.done():
            self._active_sync_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._active_sync_task
            self._active_sync_task = None

        self.batcher.fail_all(ConnectionClosed("gateway client is closed"), close=True)
        self.guard.clear()
        await self.transport.close()

    async def wait_closed(self) -> None:
        await self.transport.wait_disconnected()

    async def request(
        self,
        method: str,
        payload: Mapping[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> JSONDict:
        return await self.transport.request(method, payload, timeout=timeout)

    async def get_topology(self) -> JSONDict:
        return await self.request(GatewayMethod.GET_TOPOLOGY)

    async def get_node(self, node_id: NodeId) -> JSONDict:
        return await self.request(GatewayMethod.GET_NODE, _id_payload(node_id))

    async def get_all_nodes(self) -> JSONDict:
        return await self.request(GatewayMethod.GET_NODE, _id_payload(0))

    async def get_group(self, group_id: NodeId | None = 0) -> JSONDict:
        return await self.request(GatewayMethod.GET_GROUP, _id_payload(group_id))

    async def get_room(self, room_id: NodeId | None = 0) -> JSONDict:
        return await self.request(GatewayMethod.GET_ROOM, _id_payload(room_id))

    async def get_scene(self, scene_id: NodeId | None = 0) -> JSONDict:
        return await self.request(GatewayMethod.GET_SCENE, _id_payload(scene_id))

    async def refresh_node(self, node_id: NodeId) -> JSONDict:
        raw_node = self.snapshot.node(node_id)
        if raw_node is not None and raw_node.nt == NodeType.MESH_GROUP:
            response = await self.request(GatewayMethod.GET_GROUP, _id_payload(node_id))
            self.guard.clear_node(node_id)
            self._apply_update(lambda msg: self.snapshot.apply_groups(msg), response, filter_guard=False)
            return response
        response = await self.request(GatewayMethod.GET_NODE, _id_payload(node_id))
        self.guard.clear_node(node_id)
        self._apply_update(lambda msg: self.snapshot.apply_properties(msg), response, filter_guard=False)
        return response

    async def send_commands(self, commands: Sequence[NodeCommand]) -> JSONDict:
        if self.state == ClientState.CLOSED:
            raise ConnectionClosed("gateway client is closed")
        return await self.batcher.submit(commands)

    async def set_node_props(
        self,
        node_id: NodeId,
        props: Mapping[str, Any],
        *,
        nt: int = DEFAULT_MESH_NODE_TYPE,
        duration: int | None = None,
    ) -> JSONDict:
        return await self.send_commands([NodeCommand(id=node_id, nt=nt, props=props, duration=duration)])

    async def motor_adjust(
        self,
        node_id: NodeId,
        action_type: MotorAction | str,
        *,
        nt: int = DEFAULT_MESH_NODE_TYPE,
    ) -> JSONDict:
        return await self.send_commands([NodeCommand(id=node_id, nt=nt, action=motor_adjust_action(action_type))])

    async def blink(
        self,
        node_id: NodeId,
        *,
        nt: int = DEFAULT_MESH_NODE_TYPE,
        blink_type: BlinkType | str = BlinkType.NOTIFY,
        repeat: int = 4,
    ) -> JSONDict:
        return await self.send_commands(
            [NodeCommand(id=node_id, nt=nt, action=blink_action(blink_type, repeat=repeat))]
        )

    async def set_scenes(self, scenes: Iterable[Mapping[str, Any]]) -> JSONDict:
        payload = [dict(scene) for scene in scenes]
        if not payload:
            raise ValueError("set_scenes requires at least one scene command")
        return await self.request(GatewayMethod.SET_PROP, {"scenes": payload})

    async def set_event(self, events: Iterable[Mapping[str, Any]]) -> JSONDict:
        payload = [dict(event) for event in events]
        if not payload:
            raise ValueError("set_event requires at least one event payload")
        return await self.request(GatewayMethod.SET_EVENT, {"nodes": payload})

    def node(self, node_id: NodeId) -> Node | None:
        return self.snapshot.node(node_id)

    def nodes(self) -> list[Node]:
        return list(self.snapshot.nodes.values())

    def rooms(self) -> tuple[Mapping[str, Any], ...]:
        return tuple(self.snapshot.rooms.values())

    def room_id_for_node(self, node: Node) -> NodeId | None:
        return self.snapshot.room_id_for_node(node)

    def room_name(self, room_id: NodeId | None) -> str | None:
        return self.snapshot.room_name(room_id)

    def diagnostics(self) -> dict[str, Any]:
        now = asyncio.get_running_loop().time()
        return {
            "state": str(self.state),
            "connected": self.is_connected,
            "last_full_sync_at": self.last_full_sync_at.isoformat() if self.last_full_sync_at else None,
            "last_full_sync_source": self.last_full_sync_source,
            "last_disconnect_error": (
                {"type": type(err).__name__, "message": str(err)}
                if (err := self.last_disconnect_error) is not None
                else None
            ),
            "write_guard": {
                **self.guard.diagnostics(now=now),
                "queued_writes": self.batcher.queued_count,
            },
            "snapshot": {
                "nodes": len(self.snapshot.nodes),
                "rooms": len(self.snapshot.rooms),
                "groups": len(self.snapshot.groups),
                "unknown_property_nodes": self.snapshot.unknown_nodes_summary(),
            },
        }

    async def _send_set_prop_batch(self, payload: list[dict[str, Any]]) -> JSONDict:
        response = await self.transport.request(GatewayMethod.SET_PROP, {"nodes": payload})
        if response.get("result") != "ok":
            raise ProtocolError(f"{GatewayMethod.SET_PROP} did not return a successful acknowledgement")
        return response

    def _on_batch_ack(self, payload: list[dict[str, Any]], _response: Mapping[str, Any]) -> None:
        now = asyncio.get_running_loop().time()
        until = now + batch_settle_delay(payload) + self.guard_margin
        targets_by_node: dict[NodeId, dict[str, Any]] = {}
        paused_nodes: list[NodeId] = []

        for item in payload:
            node_id = node_id_or_none(item.get("id"))
            if node_id is None:
                continue
            props = item.get("set")
            if isinstance(props, Mapping) and props:
                targets_by_node.setdefault(node_id, {}).update(props)
            if _is_motor_pause(item.get("action")):
                paused_nodes.append(node_id)

        before = self._nodes_by_key()
        affected: set[NodeId] = set()
        if targets_by_node:
            committed = self.guard.record(targets_by_node, self.snapshot.nodes, until=until)
            affected.update(self.snapshot.commit_params(committed))
        for node_id in paused_nodes:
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
            if pause_updates:
                affected.update(self.snapshot.commit_params({node_id: pause_updates}))
        self._schedule_post_write_reconcile()
        self._emit_node_changes(before, affected, {"method": GatewayMethod.SET_PROP})

    def _handle_push(self, message: Mapping[str, Any]) -> None:
        method = message.get("method")
        if method == GatewayMethod.POST_PROP:
            self._apply_update(lambda msg: self.snapshot.apply_properties(msg), message, filter_guard=True)
            if self.state == ClientState.SYNCING:
                self._sync_buffered_prop_push = message
                if self.snapshot.is_full_prop_push(message):
                    self._full_prop_event.set()
        elif method == GatewayMethod.POST_TOPOLOGY:
            before = self._nodes_by_key()
            changed = self.snapshot.apply_topology(message, replace_existing=False)
            if self.state == ClientState.READY:
                self._emit_topology()
                self._emit_node_changes(before, changed, message)
        for event in parse_events(message):
            for listener in list(self._event_listeners):
                listener(event)

    def _apply_update(
        self,
        apply_fn: Callable[[Mapping[str, Any]], set[NodeId]],
        message: Mapping[str, Any],
        *,
        filter_guard: bool,
    ) -> None:
        before = self._nodes_by_key()
        effective = (
            self.guard.filter_message(message, now=asyncio.get_running_loop().time()) if filter_guard else message
        )
        changed = set(apply_fn(effective))
        self._schedule_post_write_reconcile()
        if self.state == ClientState.READY:
            self._emit_node_changes(before, changed, effective)

    def _handle_disconnect(self, error: BaseException | None) -> None:
        if self.state == ClientState.CLOSED:
            return
        self._clear_guards()
        self.batcher.fail_all(error or ConnectionClosed("gateway connection closed"))
        self._set_state(ClientState.DISCONNECTED, error)

    def _clear_guards(self) -> None:
        self.guard.clear()
        self._cancel_reconcile()

    def _cancel_reconcile(self) -> None:
        if self._reconcile_timer is not None:
            self._reconcile_timer.cancel()
            self._reconcile_timer = None
        if self._reconcile_task is not None and not self._reconcile_task.done():
            self._reconcile_task.cancel()
        self._reconcile_task = None

    def _schedule_post_write_reconcile(self) -> None:
        if self._reconcile_timer is not None:
            self._reconcile_timer.cancel()
            self._reconcile_timer = None
        if not self.reconcile_after_write or self.state != ClientState.READY:
            return
        now = asyncio.get_running_loop().time()
        deadline = self.guard.latest_deadline(now=now)
        if deadline is None:
            return
        delay = max(0.0, deadline - now)
        self._reconcile_timer = asyncio.get_running_loop().call_later(delay, self._start_post_write_reconcile)

    def _start_post_write_reconcile(self) -> None:
        self._reconcile_timer = None
        if not self.reconcile_after_write or self.state != ClientState.READY or not self.is_connected:
            return
        if self._reconcile_task is not None and not self._reconcile_task.done():
            return
        self._reconcile_task = asyncio.create_task(
            self._run_post_write_reconcile(),
            name=f"yeelight-pro-reconcile-{self.host}:{self.port}",
        )

    async def _run_post_write_reconcile(self) -> None:
        try:
            await self.reconcile_properties(include_groups=True)
        except asyncio.CancelledError:
            raise
        except (OSError, TimeoutError, YeelightProError) as exc:
            _LOGGER.debug("Yeelight Pro post-write reconcile failed: %r", exc)
        finally:
            self._reconcile_task = None

    def _set_state(self, new_state: ClientState, error: BaseException | None = None) -> None:
        if self.state == new_state and error is None:
            return
        self.state = new_state
        for listener in list(self._state_listeners):
            listener(new_state, error)

    def _emit_topology(self) -> None:
        for listener in list(self._topology_listeners):
            listener()

    def _emit_node_changes(
        self,
        before_map: Mapping[str, Node],
        candidate_ids: Iterable[NodeId],
        message: Mapping[str, Any],
    ) -> None:
        changes: list[PropertyChange] = []
        seen: set[str] = set()
        for node_id in candidate_ids:
            key = str(node_id)
            if key in seen:
                continue
            seen.add(key)
            after = self.node(node_id)
            if after is None:
                continue
            before = before_map.get(key)
            if before == after:
                continue
            changes.append(
                PropertyChange(
                    id=after.id,
                    before=before,
                    after=after,
                    update=_update_for_node(message, after.id),
                )
            )
        if changes:
            result = tuple(changes)
            for listener in list(self._nodes_listeners):
                listener(result)

    async def _sleep_until_closed(self, delay: float) -> None:
        if delay <= 0 or self._closed_event.is_set():
            return
        with suppress(TimeoutError):
            await asyncio.wait_for(self._closed_event.wait(), timeout=delay)

    async def _wait_disconnected_or_closed(self) -> None:
        disc_task = asyncio.create_task(self.transport.wait_disconnected())
        closed_task = asyncio.create_task(self._closed_event.wait())
        try:
            _done, pending = await asyncio.wait({disc_task, closed_task}, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
        except asyncio.CancelledError:
            disc_task.cancel()
            closed_task.cancel()
            raise

    def _nodes_by_key(self) -> dict[str, Node]:
        return {str(node.id): node for node in self.snapshot.nodes.values()}


def _register_listener(listeners: list[Any], callback: Any) -> Callable[[], None]:
    listeners.append(callback)

    def remove() -> None:
        with suppress(ValueError):
            listeners.remove(callback)

    return remove


def _id_payload(item_id: NodeId | None) -> Mapping[str, Any] | None:
    if item_id is None:
        return None
    return {"params": {"id": item_id}}


def _is_motor_pause(action: object) -> bool:
    if not isinstance(action, Mapping):
        return False
    motor_adjust = action.get("motorAdjust")
    return isinstance(motor_adjust, Mapping) and motor_adjust.get("type") == str(MotorAction.PAUSE)


def _update_for_node(message: Mapping[str, Any], node_id: NodeId) -> Mapping[str, Any]:
    wanted = str(node_id)
    for key in ("nodes", "groups"):
        for item in message.get(key, []) if isinstance(message.get(key), list) else ():
            if isinstance(item, Mapping) and str(item.get("id")) == wanted:
                return item
    return {"id": node_id}
