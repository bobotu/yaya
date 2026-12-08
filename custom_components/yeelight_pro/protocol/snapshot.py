"""In-memory snapshot of Yeelight Pro gateway state.

Topology messages omit pt, o, and params. Property pushes omit type, ch_num,
cids, and roomid, and some devices report different pid values between the two.
Merges preserve previously seen fields from both sides. Unsolicited
gateway_post.topology pushes may also be partial, so only authoritative
gateway_get.topology responses mark vanished nodes offline.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any

from .const import NodeType
from .models import Node, Topology
from .wire import NodeId, int_or_none, list_payload, node_id_or_none, node_key


@dataclass
class UnknownNode:
    """Property snapshot for a node not currently present in topology."""

    id: NodeId
    nt: int | None
    property_type: int | None
    params: Mapping[str, Any]
    online: bool | None = None
    first_seen: datetime = field(default_factory=lambda: datetime.now(UTC))
    last_seen: datetime = field(default_factory=lambda: datetime.now(UTC))
    count: int = 1

    def update(self, item: Mapping[str, Any]) -> None:
        self.last_seen = datetime.now(UTC)
        self.count += 1
        params = item.get("params")
        if isinstance(params, Mapping):
            self.params = {**self.params, **params}
        if "nt" in item:
            self.nt = int_or_none(item.get("nt"))
        if "pt" in item:
            self.property_type = int_or_none(item.get("pt"))
        if isinstance(item.get("o"), bool):
            self.online = item.get("o")


class GatewaySnapshot:
    """In-memory topology, group, room, scene, and raw property observations."""

    def __init__(self) -> None:
        self.nodes: dict[NodeId, Node] = {}
        self.topology_node_ids: set[NodeId] = set()
        self.groups: dict[NodeId, Mapping[str, Any]] = {}
        self.rooms: dict[NodeId, Mapping[str, Any]] = {}
        self.scenes: dict[NodeId, Mapping[str, Any]] = {}
        self.unknown_property_nodes: dict[NodeId, UnknownNode] = {}

    def node(self, node_id: NodeId) -> Node | None:
        direct = self.nodes.get(node_id)
        if direct is not None:
            return direct
        wanted = str(node_id)
        return next((item for key, item in self.nodes.items() if str(key) == wanted), None)

    def apply_topology(self, message: Mapping[str, Any], *, replace_existing: bool = True) -> set[NodeId]:
        topology = Topology.from_message(message)
        nodes = {} if replace_existing else dict(self.nodes)
        present_ids: set[NodeId] = set()
        changed: set[NodeId] = set()

        for item in list_payload(message, "nodes"):
            parsed = Node.from_mapping(item)
            present_ids.add(parsed.id)
            current = self.nodes.get(parsed.id)
            if current is not None:
                current_online = current.online if parsed.id in self.topology_node_ids else None
                online = parsed.online if parsed.online is not None else current_online
                # Sparse topology pushes omit pt/o/params; preserve previously observed values.
                parsed = replace(current.merge_update(item), online=online)
            unknown = self.unknown_property_nodes.pop(parsed.id, None)
            if unknown is not None:
                update: dict[str, Any] = {"params": unknown.params}
                if unknown.nt is not None:
                    update["nt"] = unknown.nt
                if unknown.property_type is not None:
                    update["pt"] = unknown.property_type
                if unknown.online is not None:
                    update["o"] = unknown.online
                parsed = parsed.merge_update(update)
            nodes[parsed.id] = parsed
            if current != parsed:
                changed.add(parsed.id)

        if replace_existing:
            for node_id, current in self.nodes.items():
                if node_id not in nodes:
                    offline = replace(current, online=False)
                    nodes[node_id] = offline
                    if offline != current:
                        changed.add(node_id)
            self.topology_node_ids = present_ids
            self.groups = _items_by_id(topology.groups)
            self.rooms = _items_by_id(topology.rooms)
            self.scenes = _items_by_id(topology.scenes)
        else:
            self.topology_node_ids.update(present_ids)
            self.groups.update(_items_by_id(topology.groups))
            self.rooms.update(_items_by_id(topology.rooms))
            self.scenes.update(_items_by_id(topology.scenes))

        self.nodes = nodes
        return changed

    def apply_properties(self, message: Mapping[str, Any]) -> set[NodeId]:
        changed: set[NodeId] = set()
        for item in list_payload(message, "nodes"):
            node_id = node_id_or_none(item.get("id"))
            if node_id is None:
                continue
            current = self.nodes.get(node_id)
            if current is None:
                self._remember_unknown(node_id, item)
                continue
            updated = current.merge_update(item)
            if updated != current:
                self.nodes[node_id] = updated
                changed.add(node_id)
        return changed

    def apply_groups(self, message: Mapping[str, Any]) -> set[NodeId]:
        changed: set[NodeId] = set()
        groups = list_payload(message, "groups")
        self.groups.update(_items_by_id(groups))
        for item in groups:
            node_id = node_id_or_none(item.get("id"))
            if node_id is None:
                continue
            current = self.nodes.get(node_id)
            if current is None or current.nt != NodeType.MESH_GROUP:
                continue
            updated = current.merge_update(item)
            if updated != current:
                self.nodes[node_id] = updated
                changed.add(node_id)
        return changed

    def apply_rooms(self, message: Mapping[str, Any]) -> None:
        self.rooms.update(_items_by_id(list_payload(message, "rooms")))

    def apply_scenes(self, message: Mapping[str, Any]) -> None:
        self.scenes.update(_items_by_id(list_payload(message, "scenes")))

    def commit_params(self, updates_by_node: Mapping[NodeId, Mapping[str, Any]]) -> set[NodeId]:
        """Commit acknowledged write targets directly into the node snapshot."""
        changed: set[NodeId] = set()
        for node_id, props in updates_by_node.items():
            if not props:
                continue
            current = self.node(node_id)
            if current is None:
                continue
            params = dict(current.params)
            params.update(props)
            if params == current.params:
                continue
            self.nodes[current.id] = replace(current, params=params)
            changed.add(current.id)
        return changed

    def is_full_prop_push(self, message: Mapping[str, Any]) -> bool:
        """Return True when a property push covers all topology nodes with an explicit online flag."""
        items_by_id = {
            node_id: item
            for item in list_payload(message, "nodes")
            if (node_id := node_id_or_none(item.get("id"))) is not None
        }
        return bool(self.topology_node_ids) and all(
            node_id in items_by_id and isinstance(items_by_id[node_id].get("o"), bool)
            for node_id in self.topology_node_ids
        )

    def unknown_nodes_summary(self) -> dict[str, Any]:
        by_shape: dict[str, int] = {}
        for item in self.unknown_property_nodes.values():
            param_keys = ",".join(sorted(item.params))
            key = f"nt={item.nt};pt={item.property_type};params={param_keys}"
            by_shape[key] = by_shape.get(key, 0) + 1
        return {
            "count": len(self.unknown_property_nodes),
            "by_shape": by_shape,
        }

    def room_name(self, room_id: NodeId | None) -> str | None:
        if room_id is None:
            return None
        room = _lookup_by_id(self.rooms, room_id)
        if room is None:
            return None
        name = room.get("name", room.get("n"))
        return name if isinstance(name, str) else None

    def room_id_for_node(self, node: Node) -> NodeId | None:
        if node.room_id is not None:
            return node.room_id
        for group in self.groups.values():
            group_room_id = _room_id(group)
            if group_room_id is not None and _contains_node_id(group, node.id):
                return group_room_id
        for room_key, room in self.rooms.items():
            room_id = node_id_or_none(room.get("id")) or room_key
            if _contains_node_id(room, node.id):
                return room_id
            for group_id in _contained_group_ids(room):
                linked_group = _lookup_by_id(self.groups, group_id)
                if linked_group is not None and _contains_node_id(linked_group, node.id):
                    return room_id
        return None

    def _remember_unknown(self, node_id: NodeId, item: Mapping[str, Any]) -> None:
        current = self.unknown_property_nodes.get(node_id)
        if current is not None:
            current.update(item)
            return
        params = item.get("params")
        self.unknown_property_nodes[node_id] = UnknownNode(
            id=node_id,
            nt=int_or_none(item.get("nt")),
            property_type=int_or_none(item.get("pt")),
            params=params if isinstance(params, Mapping) else {},
            online=item.get("o") if isinstance(item.get("o"), bool) else None,
        )


def _items_by_id(items: Iterable[Mapping[str, Any]]) -> dict[NodeId, Mapping[str, Any]]:
    result: dict[NodeId, Mapping[str, Any]] = {}
    for item in items:
        item_id = node_id_or_none(item.get("id"))
        if item_id is not None:
            result[item_id] = item
    return result


def _lookup_by_id(mapping: Mapping[NodeId, Mapping[str, Any]], item_id: NodeId) -> Mapping[str, Any] | None:
    direct = mapping.get(item_id)
    if direct is not None:
        return direct
    wanted = node_key(item_id)
    return next((item for key, item in mapping.items() if node_key(key) == wanted), None)


def _room_id(item: Mapping[str, Any]) -> NodeId | None:
    for key in ("roomId", "room_id", "roomid", "rid"):
        value = node_id_or_none(item.get(key))
        if value is not None:
            return value
    return None


def _contains_node_id(container: Mapping[str, Any], node_id: NodeId) -> bool:
    wanted = {node_id, str(node_id)}
    for key in ("nodes", "node_ids", "nodeIds", "children", "devices", "members"):
        items = container.get(key)
        if not isinstance(items, list):
            continue
        for item in items:
            scalar = node_id_or_none(item)
            if scalar is not None and scalar in wanted:
                return True
            if isinstance(item, Mapping):
                member_id = node_id_or_none(item.get("id"))
                if member_id is not None and member_id in wanted:
                    return True
    return False


def _contained_group_ids(room: Mapping[str, Any]) -> list[NodeId]:
    ids: list[NodeId] = []
    for key in ("groups", "group_ids", "groupIds"):
        items = room.get(key)
        if not isinstance(items, list):
            continue
        for item in items:
            scalar = node_id_or_none(item)
            if scalar is not None:
                ids.append(scalar)
            elif isinstance(item, Mapping):
                member_id = node_id_or_none(item.get("id"))
                if member_id is not None:
                    ids.append(member_id)
    return ids
