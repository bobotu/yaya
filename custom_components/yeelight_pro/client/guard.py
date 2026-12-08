"""Post-ACK echo guard for Yeelight Pro writes.

Yeelight Pro gateways acknowledge `gateway_set.prop` optimistically while
`gateway_post.prop` pushes are lossy, may arrive several seconds late (4s to 7s+
for mesh groups), and may emit stale pre-write echoes or mid-ramp intermediate
values. Meanwhile `gateway_get.node(0)` and `gateway_get.group(0)` read the
gateway's RAM cache without mesh air traffic.

Accordingly, ACKed targets commit directly to the snapshot and register a
time-bounded `WriteGuard` (`settle_delay + DEFAULT_GUARD_MARGIN`). Within the
guard window, conflicting echoes and mid-ramp intermediates are suppressed while
matching values confirm early. Expiring a guard never rolls back state;
instead, debounced post-write and periodic `reconcile_properties()` align with
the gateway's settled cache.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from ..protocol import (
    LIGHT_IMPLICIT_ON_PROPERTIES,
    Node,
    NodeId,
    node_id_or_none,
    node_key,
)

DEFAULT_GUARD_MARGIN = 6.0


@dataclass(frozen=True)
class _GuardEntry:
    node_id: NodeId
    prop: str
    expected: Any
    until: float


class WriteGuard:
    """Lazy echo-suppression guard over optimistic ACK-committed node params."""

    def __init__(self) -> None:
        self._entries: dict[tuple[str, str], _GuardEntry] = {}

    def record(
        self,
        targets_by_node: Mapping[NodeId, Mapping[str, Any]],
        current_nodes: Mapping[NodeId, Node],
        *,
        until: float,
    ) -> dict[NodeId, dict[str, Any]]:
        """Register guards for ACKed writes and return normalized params to commit."""
        committed: dict[NodeId, dict[str, Any]] = {}
        for node_id, props in targets_by_node.items():
            nkey = node_key(node_id)
            if nkey is None:
                continue
            current_node = _lookup_node(current_nodes, node_id)
            expanded = dict(props)
            if "p" not in expanded and LIGHT_IMPLICIT_ON_PROPERTIES.intersection(expanded):
                current_power = None if current_node is None else current_node.params.get("p")
                if current_power is not True or (nkey, "p") in self._entries:
                    expanded["p"] = True
            for prop, value in expanded.items():
                self._entries[(nkey, prop)] = _GuardEntry(
                    node_id=node_id,
                    prop=prop,
                    expected=value,
                    until=until,
                )
            if expanded:
                committed[node_id] = expanded
        return committed

    def filter_message(self, message: Mapping[str, Any], *, now: float) -> Mapping[str, Any]:
        """Suppress conflicting guarded properties and clear confirmed guards."""
        self.prune(now=now)
        if not self._entries:
            return message

        data = message.get("data")
        if isinstance(data, Mapping):
            filtered_data, changed = self._filter_container(data)
            if not changed:
                return message
            return {**message, "data": filtered_data}

        filtered_root, changed = self._filter_container(message)
        return filtered_root if changed else message

    def _filter_container(self, container: Mapping[str, Any]) -> tuple[Mapping[str, Any], bool]:
        updates: dict[str, Any] = {}
        for bucket in ("nodes", "groups"):
            raw_items = container.get(bucket)
            if not isinstance(raw_items, list):
                continue
            new_items: list[Any] = []
            bucket_changed = False
            for item in raw_items:
                if not isinstance(item, Mapping):
                    new_items.append(item)
                    continue
                node_id = node_id_or_none(item.get("id"))
                params = item.get("params")
                if node_id is None or not isinstance(params, Mapping):
                    new_items.append(item)
                    continue
                nkey = node_key(node_id)
                if nkey is None:
                    new_items.append(item)
                    continue
                filtered_params: dict[str, Any] = {}
                item_changed = False
                for prop, value in params.items():
                    entry = self._entries.get((nkey, prop))
                    if entry is None:
                        filtered_params[prop] = value
                    elif entry.expected == value:
                        self._entries.pop((nkey, prop), None)
                        filtered_params[prop] = value
                    else:
                        item_changed = True
                if item_changed:
                    bucket_changed = True
                    new_items.append({**item, "params": filtered_params})
                else:
                    new_items.append(item)
            if bucket_changed:
                updates[bucket] = new_items
        if not updates:
            return container, False
        return {**container, **updates}, True

    def clear_props(self, node_id: NodeId, props: Iterable[str]) -> None:
        """Clear guards for specific properties on a node."""
        nkey = node_key(node_id)
        if nkey is None:
            return
        for prop in props:
            self._entries.pop((nkey, prop), None)

    def clear_node(self, node_id: NodeId) -> None:
        """Clear all guarded properties for a node."""
        nkey = node_key(node_id)
        if nkey is None:
            return
        for key in [k for k in self._entries if k[0] == nkey]:
            self._entries.pop(key, None)

    def clear(self) -> None:
        """Clear all active write guards."""
        self._entries.clear()

    def prune(self, *, now: float) -> None:
        """Drop expired guard entries lazily without altering snapshot state."""
        for key, entry in list(self._entries.items()):
            if entry.until <= now:
                self._entries.pop(key, None)

    def is_empty(self, *, now: float | None = None) -> bool:
        """Return True when no active write guards remain."""
        if now is not None:
            self.prune(now=now)
        return not self._entries

    def latest_deadline(self, *, now: float) -> float | None:
        """Return the latest active guard deadline, or None if no guard is active."""
        self.prune(now=now)
        return max((entry.until for entry in self._entries.values()), default=None)

    def diagnostics(self, *, now: float) -> dict[str, Any]:
        """Return diagnostics for currently active guards."""
        self.prune(now=now)
        max_until = max((entry.until for entry in self._entries.values()), default=None)
        return {
            "active_properties": len(self._entries),
            "active_nodes": len({owner_key for owner_key, _prop in self._entries}),
            "next_reconcile_in": round(max(0.0, max_until - now), 3) if max_until is not None else None,
        }


def _lookup_node(nodes: Mapping[NodeId, Node], node_id: NodeId) -> Node | None:
    direct = nodes.get(node_id)
    if direct is not None:
        return direct
    wanted = str(node_id)
    return next((node for key, node in nodes.items() if str(key) == wanted), None)
