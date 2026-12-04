"""Post-ACK pending property window for Yeelight Pro writes.

Gateway acknowledgements confirm receipt, not completion across the mesh.
Real LAN pushes carry only changed keys, omit "o", and arrive 1.6s to 3.4s
after ACK, while gateway_get.node only reads the gateway's stale cache. This
module records written targets only after ACK and clears each property when a
matching delta arrives or after settle_delay + DEFAULT_SETTLE_MARGIN (4.0s). When
raw power is already True, implicit p=True is omitted because delta pushes omit
unchanged power. No pre-ACK hold or background readback polling is used.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from typing import Any

from ..protocol import (
    LIGHT_IMPLICIT_ON_PROPERTIES,
    Node,
    NodeId,
    list_payload,
    node_id_or_none,
    node_key,
)

DEFAULT_SETTLE_MARGIN = 4.0


@dataclass(frozen=True)
class _PendingEntry:
    node_id: NodeId
    prop: str
    value: Any
    expires_at: float


class PendingWrites:
    """Short post-ACK write window cleared per property on matching push or expiry."""

    def __init__(self) -> None:
        self._entries: dict[tuple[str, str], _PendingEntry] = {}

    def record(
        self,
        targets_by_node: Mapping[NodeId, Mapping[str, Any]],
        raw_nodes: Mapping[NodeId, Node],
        *,
        expires_at: float,
    ) -> set[NodeId]:
        affected: set[NodeId] = set()
        for node_id, props in targets_by_node.items():
            nkey = node_key(node_id)
            if nkey is None:
                continue
            raw_node = _lookup_node(raw_nodes, node_id)
            expanded = dict(props)
            if "p" not in expanded and LIGHT_IMPLICIT_ON_PROPERTIES.intersection(expanded):
                raw_power = None if raw_node is None else raw_node.params.get("p")
                if raw_power is not True or (nkey, "p") in self._entries:
                    expanded["p"] = True
            for prop, value in expanded.items():
                self._entries[(nkey, prop)] = _PendingEntry(
                    node_id=node_id,
                    prop=prop,
                    value=value,
                    expires_at=expires_at,
                )
            if expanded:
                affected.add(node_id)
        return affected

    def clear_props(self, node_id: NodeId, props: Iterable[str]) -> set[NodeId]:
        nkey = node_key(node_id)
        if nkey is None:
            return set()
        changed = False
        for prop in props:
            if self._entries.pop((nkey, prop), None) is not None:
                changed = True
        return {node_id} if changed else set()

    def confirm(self, message: Mapping[str, Any]) -> set[NodeId]:
        affected: set[NodeId] = set()
        for key in ("nodes", "groups"):
            for item in list_payload(message, key):
                node_id = node_id_or_none(item.get("id"))
                params = item.get("params")
                if node_id is None or not isinstance(params, Mapping):
                    continue
                nkey = node_key(node_id)
                if nkey is None:
                    continue
                for prop, value in params.items():
                    entry = self._entries.get((nkey, prop))
                    if entry is not None and entry.value == value:
                        self._entries.pop((nkey, prop), None)
                        affected.add(entry.node_id)
        return affected

    def expire(self, *, now: float) -> set[NodeId]:
        affected: set[NodeId] = set()
        for key, entry in list(self._entries.items()):
            if entry.expires_at <= now:
                self._entries.pop(key, None)
                affected.add(entry.node_id)
        return affected

    def next_deadline(self) -> float | None:
        return min((entry.expires_at for entry in self._entries.values()), default=None)

    def clear(self) -> set[NodeId]:
        affected = {entry.node_id for entry in self._entries.values()}
        self._entries.clear()
        return affected

    def is_pending(self, node_id: NodeId, props: Iterable[str] | None = None) -> bool:
        nkey = node_key(node_id)
        if nkey is None:
            return False
        if props is None:
            return any(owner_key == nkey for owner_key, _prop in self._entries)
        return any((nkey, prop) in self._entries for prop in props)

    def apply(self, raw_node: Node) -> Node:
        nkey = node_key(raw_node.id)
        if nkey is None or not self._entries:
            return raw_node
        updates = {prop: entry.value for (owner_key, prop), entry in self._entries.items() if owner_key == nkey}
        if not updates:
            return raw_node
        params = dict(raw_node.params)
        params.update(updates)
        if params == raw_node.params:
            return raw_node
        return replace(raw_node, params=params)

    def diagnostics(self, *, now: float) -> dict[str, Any]:
        return {
            "active_properties": len(self._entries),
            "active_nodes": len({owner_key for owner_key, _prop in self._entries}),
            "next_deadline_in": (
                round(max(0.0, deadline - now), 3) if (deadline := self.next_deadline()) is not None else None
            ),
        }


def _lookup_node(nodes: Mapping[NodeId, Node], node_id: NodeId) -> Node | None:
    direct = nodes.get(node_id)
    if direct is not None:
        return direct
    wanted = str(node_id)
    return next((node for key, node in nodes.items() if str(key) == wanted), None)
