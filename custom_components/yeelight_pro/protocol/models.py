from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any

from .const import BlinkType, DeviceType, GatewayMethod, MotorAction, NodeType
from .wire import NodeId, int_or_none, list_payload, node_id_or_none


@dataclass(frozen=True)
class Node:
    id: NodeId
    nt: int
    type: int
    product_id: int | None = None
    property_type: int | None = None
    name: str | None = None
    room_id: NodeId | None = None
    channel_count: int | None = None
    component_type_ids: tuple[int, ...] = ()
    params: Mapping[str, Any] = field(default_factory=dict)
    online: bool | None = None

    @classmethod
    def from_mapping(cls, item: Mapping[str, Any]) -> Node:
        node_id = node_id_or_none(item.get("id"))
        if node_id is None:
            raise ValueError("topology node is missing a valid id")
        return cls(
            id=node_id,
            nt=_int_or_default(item.get("nt"), NodeType.MESH_SUBDEVICE),
            type=_int_or_default(item.get("type"), 0),
            product_id=int_or_none(item.get("pid")),
            property_type=int_or_none(item.get("pt")),
            name=_str_or_none(item.get("name", item.get("n"))),
            room_id=node_id_or_none(_first_present(item, "roomId", "room_id", "roomid", "rid")),
            channel_count=int_or_none(item.get("ch_num")),
            component_type_ids=tuple(_int_items(item.get("cids"))),
            params=_mapping_or_empty(item.get("params")),
            online=_bool_or_none(item.get("o")),
        )

    def merge_update(self, item: Mapping[str, Any]) -> Node:
        params = dict(self.params)
        params.update(_mapping_or_empty(item.get("params")))
        return replace(
            self,
            nt=_int_or_default(item.get("nt"), self.nt),
            type=_int_or_default(item.get("type"), self.type),
            product_id=int_or_none(item.get("pid")) if "pid" in item else self.product_id,
            property_type=int_or_none(item.get("pt")) if "pt" in item else self.property_type,
            name=_str_or_none(item.get("name", item.get("n"))) or self.name,
            room_id=(
                node_id_or_none(_first_present(item, "roomId", "room_id", "roomid", "rid"))
                if any(key in item for key in ("roomId", "room_id", "roomid", "rid"))
                else self.room_id
            ),
            channel_count=int_or_none(item.get("ch_num")) if "ch_num" in item else self.channel_count,
            component_type_ids=tuple(_int_items(item.get("cids"))) if "cids" in item else self.component_type_ids,
            params=params,
            online=_bool_or_none(item.get("o")) if "o" in item else self.online,
        )


@dataclass(frozen=True)
class Topology:
    nodes: tuple[Node, ...]
    groups: tuple[Mapping[str, Any], ...]
    rooms: tuple[Mapping[str, Any], ...]
    scenes: tuple[Mapping[str, Any], ...]

    @classmethod
    def from_message(cls, message: Mapping[str, Any]) -> Topology:
        return cls(
            nodes=tuple(Node.from_mapping(item) for item in list_payload(message, "nodes")),
            groups=tuple(list_payload(message, "groups")),
            rooms=tuple(list_payload(message, "rooms")),
            scenes=tuple(list_payload(message, "scenes")),
        )


@dataclass(frozen=True)
class NodeCommand:
    id: NodeId
    nt: int
    props: Mapping[str, Any] | None = None
    toggle: Sequence[str] | None = None
    adjust: Mapping[str, str] | None = None
    action: Mapping[str, Any] | None = None
    duration: int | None = None
    delay: int | None = None
    delay_off: int | None = None

    def to_payload(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"id": self.id, "nt": self.nt}
        if self.duration is not None:
            payload["duration"] = self.duration
        if self.delay is not None:
            payload["delay"] = self.delay
        if self.delay_off is not None:
            payload["delayOff"] = self.delay_off
        if self.props:
            payload["set"] = dict(self.props)
        if self.toggle:
            payload["toggle"] = list(self.toggle)
        if self.adjust:
            payload["adjust"] = dict(self.adjust)
        if self.action:
            payload["action"] = dict(self.action)
        if len(payload) == 2:
            raise ValueError("node command requires props, toggle, adjust, or action")
        return payload


@dataclass(frozen=True)
class PropertyChange:
    id: NodeId
    before: Node | None
    after: Node
    update: Mapping[str, Any]


@dataclass(frozen=True)
class GatewayEvent:
    id: NodeId
    nt: int | None
    value: str
    params: Mapping[str, Any]

    @property
    def event_type(self) -> str:
        return self.value.replace(".", "_")

    @property
    def key(self) -> int | None:
        return int_or_none(self.params.get("key"))

    @property
    def count(self) -> int | None:
        return int_or_none(self.params.get("count"))

    @property
    def index(self) -> int | None:
        return int_or_none(self.params.get("idx"))

    @property
    def spin_delta(self) -> int | None:
        free_spin = self._spin_value("free_spin")
        if free_spin is not None:
            return free_spin
        return self._spin_value("hold_spin")

    @property
    def spin_mode(self) -> str | None:
        if self._spin_value("free_spin") is not None:
            return "free"
        if self._spin_value("hold_spin") is not None:
            return "hold"
        return None

    @property
    def spin_direction(self) -> str | None:
        delta = self.spin_delta
        if delta is None or delta == 0:
            return None
        return "clockwise" if delta > 0 else "counterclockwise"

    def as_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "nt": self.nt,
            "value": self.value,
            "event_type": self.event_type,
            **dict(self.params),
        }

    def _spin_value(self, key: str) -> int | None:
        value = int_or_none(self.params.get(key))
        if value is not None:
            return value
        if self.index is None:
            return None
        return int_or_none(self.params.get(f"{self.index}-{key}"))


def parse_events(message: Mapping[str, Any]) -> Iterator[GatewayEvent]:
    if message.get("method") != GatewayMethod.POST_EVENT:
        return

    nodes = message.get("nodes")
    if not isinstance(nodes, list):
        return

    for node in nodes:
        if not isinstance(node, Mapping):
            continue
        value = node.get("value")
        if not isinstance(value, str):
            continue
        params = node.get("params")
        yield GatewayEvent(
            id=node.get("id", ""),
            nt=int_or_none(node.get("nt")),
            value=value,
            params=params if isinstance(params, Mapping) else {},
        )


def motor_adjust_action(action_type: MotorAction | str) -> dict[str, Any]:
    if not action_type:
        raise ValueError("action_type is required")
    return {"motorAdjust": {"type": str(action_type)}}


def blink_action(blink_type: BlinkType | str = BlinkType.NOTIFY, *, repeat: int = 4) -> dict[str, Any]:
    if not blink_type:
        raise ValueError("blink_type is required")
    if repeat < 1:
        raise ValueError("repeat must be greater than zero")
    return {"blink": {"repeat": repeat, "type": str(blink_type)}}


def has_knob(node: Node) -> bool:
    device_type = _device_type(node.type)
    property_type = _device_type(node.property_type or 0)
    return device_type in {DeviceType.KNOB, DeviceType.KNOB_EXT} or (
        device_type == DeviceType.CONTROL_PANEL and property_type in {DeviceType.KNOB, DeviceType.KNOB_EXT}
    )


def is_dream_curtain(node: Node) -> bool:
    device_type = _device_type(node.type)
    property_type = _device_type(node.property_type or 0)
    return device_type == DeviceType.DREAM_CURTAIN or (
        device_type == DeviceType.MOTOR_CURTAIN and property_type == DeviceType.DREAM_CURTAIN
    )


def has_curtain_position(node: Node) -> bool:
    return int_or_none(node.params.get("rs")) != 0


def has_slat_position(node: Node) -> bool:
    return int_or_none(node.params.get("trs")) != 0


def _device_type(value: int) -> DeviceType | None:
    try:
        return DeviceType(value)
    except ValueError:
        return None


def _mapping_or_empty(value: object) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _int_or_default(value: object, default: int) -> int:
    result = int_or_none(value)
    return default if result is None else result


def _int_items(value: object) -> list[int]:
    if not isinstance(value, list):
        return []
    return [item for item in (int_or_none(item) for item in value) if item is not None]


def _str_or_none(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _bool_or_none(value: object) -> bool | None:
    return value if isinstance(value, bool) else None


def _first_present(item: Mapping[str, Any], *keys: str) -> object:
    for key in keys:
        if key in item:
            return item[key]
    return None
