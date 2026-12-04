from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from yeelight_pro.client import YeelightProClient
from yeelight_pro.protocol import (
    KNOB_EVENT_VALUES,
    PANEL_EVENT_VALUES,
    SWITCH_DOUBLE_KEYS,
    SWITCH_MORE_KEYS,
    BlinkType,
    DeviceType,
    GatewayEvent,
    MotorAction,
    Node,
    NodeType,
    PropertyChange,
    color_temp_kelvin_range,
    discover_gateways,
    has_knob,
    is_dream_curtain,
    slat_position_to_angle,
)

_LIGHT_TYPES = {
    DeviceType.LIGHT_SWITCHABLE,
    DeviceType.LIGHT_BRIGHTNESS,
    DeviceType.LIGHT_TEMPERATURE,
    DeviceType.LIGHT_COLOR,
    DeviceType.LAMP_DFT,
}


@dataclass(frozen=True)
class _CommandSpec:
    name: str
    description: str
    arguments: tuple[str, ...] = ()


@dataclass(frozen=True)
class _DeviceCapabilities:
    category: str
    readable_properties: tuple[str, ...] = ()
    writable_properties: tuple[str, ...] = ()
    commands: tuple[_CommandSpec, ...] = ()
    events: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, Any]:
        return {
            "category": self.category,
            "readable_properties": list(self.readable_properties),
            "writable_properties": list(self.writable_properties),
            "commands": [
                {"name": c.name, "description": c.description, "arguments": list(c.arguments)} for c in self.commands
            ],
            "events": list(self.events),
        }


def main(argv: Sequence[str] | None = None) -> int:
    try:
        return asyncio.run(async_main(argv))
    except KeyboardInterrupt:
        return 130


async def async_main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return await args.func(args)
    except asyncio.CancelledError:
        return 130
    except KeyboardInterrupt:
        return 130


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="yeelight-pro",
        description="Inspect and test Yeelight Pro gateways over the local LAN protocol.",
    )
    subparsers = parser.add_subparsers(dest="command_name", required=True)

    discover = subparsers.add_parser("discover", help="Broadcast a read-only gateway discovery probe")
    discover.add_argument("--timeout", type=float, default=3.0)
    discover.add_argument("--target-host", default="255.255.255.255")
    discover.add_argument("--json", action="store_true")
    discover.set_defaults(func=_cmd_discover)

    list_devices = subparsers.add_parser("list", aliases=["list-devices"], help="List devices from a gateway")
    _add_gateway_args(list_devices)
    list_devices.add_argument(
        "--raw-devices-only",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Only show raw mesh devices and hide groups; enabled by default",
    )
    list_devices.add_argument(
        "--include-groups",
        action="store_false",
        dest="raw_devices_only",
        help="Show group nodes as well",
    )
    list_devices.add_argument("--json", action="store_true")
    list_devices.set_defaults(func=_cmd_list)

    describe = subparsers.add_parser("describe", help="Describe one device and its supported actions")
    _add_gateway_args(describe)
    describe.add_argument("--id", required=True, help="Device node id")
    describe.add_argument("--json", action="store_true")
    describe.set_defaults(func=_cmd_describe)

    listen = subparsers.add_parser("listen", help="Listen for gateway_post.event pushes over the TCP connection")
    _add_gateway_args(listen)
    listen.add_argument("--id", help="Only print events from one device node id")
    listen.add_argument("--duration", type=float, help="Stop after this many seconds")
    listen.add_argument("--json", action="store_true")
    listen.set_defaults(func=_cmd_listen)

    watch = subparsers.add_parser("watch", help="Watch gateway property updates and events")
    _add_gateway_args(watch)
    watch.add_argument("--duration", type=float, help="Stop after this many seconds")
    watch.add_argument(
        "--settle",
        type=float,
        default=1.0,
        help="Absorb startup property pushes for this many seconds before printing",
    )
    watch.set_defaults(func=_cmd_watch)

    command = subparsers.add_parser("command", help="Send an explicit test command to one device")
    _add_gateway_args(command)
    command.add_argument("--id", required=True, help="Device node id")
    command.add_argument("action", help="Action name shown by the describe command")
    command.add_argument("--prop", action="append", default=[], metavar="KEY=VALUE", help="Generic property write")
    command.add_argument("--value", help="Action value")
    command.add_argument("--channel", type=int, help="Switch channel number")
    command.add_argument("--position", type=int, help="Curtain position 0-100")
    command.add_argument("--angle", type=int, help="Dream curtain angle 0-180")
    command.add_argument("--brightness", type=int, help="Light brightness 1-100")
    command.add_argument("--color-temperature", type=int, help="Light color temperature")
    command.add_argument("--color", type=int, help="Light color as RGB integer")
    command.add_argument("--duration", type=int, help="Transition duration in milliseconds")
    command.add_argument("--blink-type", choices=[item.value for item in BlinkType], help="Native blink action type")
    command.add_argument("--repeat", type=int, default=4, help="Native blink repeat count")
    command.add_argument("--index", type=int, default=1, help="Air conditioner channel index")
    command.add_argument(
        "--motor-action", choices=[item.value for item in MotorAction], help="Native motorAdjust action"
    )
    command.add_argument("--json", action="store_true")
    command.set_defaults(func=_cmd_command)

    return parser


def _add_gateway_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--host", required=True, help="Gateway IP address")
    parser.add_argument("--port", type=int, default=65443)
    parser.add_argument("--timeout", type=float, default=5.0, help="Request timeout in seconds")


async def _cmd_discover(args: argparse.Namespace) -> int:
    gateways = await discover_gateways(timeout=args.timeout, target_host=args.target_host)
    rows = [
        {"host": gw.host, "ip": gw.ip, "pid": gw.pid, "mac": gw.mac, "did": gw.did, "fields": gw.fields}
        for gw in gateways
    ]
    if args.json:
        _print_json(rows)
    else:
        _print_table(rows, ("ip", "mac", "did", "pid"))
    return 0


async def _cmd_list(args: argparse.Namespace) -> int:
    async with YeelightProClient(args.host, port=args.port, request_timeout=args.timeout) as client:
        await client.sync(include_groups=not args.raw_devices_only, include_rooms=True)
        rows = [
            _node_summary(node, client)
            for node in client.nodes()
            if args.raw_devices_only is False or node.nt == NodeType.MESH_SUBDEVICE
        ]

    if args.json:
        _print_json(rows)
    else:
        _print_table(rows, ("id", "name", "room", "type", "pt", "nt", "category", "online"))
    return 0


async def _cmd_describe(args: argparse.Namespace) -> int:
    async with YeelightProClient(args.host, port=args.port, request_timeout=args.timeout) as client:
        await client.sync(include_groups=True, include_rooms=True)
        node_id = _lookup_node_id(client, args.id)
        if client.node(node_id) is not None:
            await client.refresh_node(node_id)
        node = client.node(node_id)
        if node is None:
            raise SystemExit(f"device not found: {args.id}")
        summary = {
            **_node_summary(node, client),
            "params": dict(node.params),
            "capabilities": _capabilities_for_node(node).as_dict(),
        }

    if args.json:
        _print_json(summary)
    else:
        _print_device_detail(summary)
    return 0


async def _cmd_listen(args: argparse.Namespace) -> int:
    event_seen = asyncio.Event()

    async with YeelightProClient(args.host, port=args.port, request_timeout=args.timeout) as client:

        def on_event(event: GatewayEvent) -> None:
            if args.id is not None and str(event.id) != str(args.id):
                return
            event_seen.set()
            if args.json:
                print(json.dumps(event.as_dict(), ensure_ascii=False, sort_keys=True), flush=True)
            else:
                params = json.dumps(dict(event.params), ensure_ascii=False, sort_keys=True)
                print(f"id={event.id} nt={event.nt} value={event.value} params={params}", flush=True)

        client.on_event(on_event)
        await client.sync(include_rooms=True)
        if args.duration is None:
            print("Listening for events. Press Ctrl+C to stop.", flush=True)
            await asyncio.Event().wait()
        elif args.duration <= 0:
            return 0
        else:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(event_seen.wait(), timeout=args.duration)
    return 0


async def _cmd_watch(args: argparse.Namespace) -> int:
    watching = False

    async with YeelightProClient(args.host, port=args.port, request_timeout=args.timeout) as client:

        def on_nodes(changes: tuple[PropertyChange, ...]) -> None:
            if not watching:
                return
            for change in changes:
                _print_property_change(change, client)

        def on_event(event: GatewayEvent) -> None:
            if not watching:
                return
            _print_gateway_event(event, client)

        client.on_nodes_change(on_nodes)
        client.on_event(on_event)
        await client.sync(include_rooms=True)

        if args.settle > 0:
            print(f"Initial sync complete. Absorbing startup pushes for {args.settle:g}s.", flush=True)
            await asyncio.sleep(args.settle)
        watching = True
        print(f"Watching gateway {args.host}. Press Ctrl+C to stop.", flush=True)
        if args.duration is None:
            await asyncio.Event().wait()
        elif args.duration > 0:
            await asyncio.sleep(args.duration)
    return 0


async def _cmd_command(args: argparse.Namespace) -> int:
    async with YeelightProClient(args.host, port=args.port, request_timeout=args.timeout) as client:
        await client.sync(include_rooms=True)
        node = client.node(_lookup_node_id(client, args.id))
        if node is None:
            raise SystemExit(f"device not found: {args.id}")
        response = await _send_node_command(client, node, args)

    _print_json(response)
    return 0


async def _send_node_command(client: YeelightProClient, node: Node, args: argparse.Namespace) -> dict[str, Any]:
    action = args.action
    if action == "set-prop":
        return await client.set_node_props(node.id, _parse_props(args.prop), nt=node.nt, duration=args.duration)

    dtype = _device_type(node.type)
    if dtype in _LIGHT_TYPES:
        if action == "turn-on":
            props: dict[str, Any] = {"p": True}
            if args.brightness is not None:
                _check_range("brightness", args.brightness, 1, 100)
                props["l"] = args.brightness
            if args.color_temperature is not None:
                min_ct, max_ct = color_temp_kelvin_range(node.product_id)
                _check_range("color temperature", args.color_temperature, min_ct, max_ct)
                props["ct"] = args.color_temperature
            if args.color is not None:
                _check_range("color", args.color, 0, 16_777_215)
                props["c"] = args.color
            return await client.set_node_props(node.id, props, nt=node.nt, duration=args.duration)
        if action == "turn-off":
            return await client.set_node_props(node.id, {"p": False}, nt=node.nt, duration=args.duration)
        if action == "set-brightness":
            value = _required_int(args.value, "value")
            _check_range("brightness", value, 1, 100)
            return await client.set_node_props(node.id, {"l": value}, nt=node.nt, duration=args.duration)
        if action == "set-color-temperature":
            value = _required_int(args.value, "value")
            min_ct, max_ct = color_temp_kelvin_range(node.product_id)
            _check_range("color temperature", value, min_ct, max_ct)
            return await client.set_node_props(node.id, {"ct": value}, nt=node.nt, duration=args.duration)
        if action == "set-color":
            value = _required_int(args.value, "value")
            _check_range("color", value, 0, 16_777_215)
            return await client.set_node_props(node.id, {"c": value}, nt=node.nt, duration=args.duration)
        if action == "blink":
            return await client.blink(
                node.id,
                nt=node.nt,
                blink_type=args.blink_type or args.value or BlinkType.NOTIFY,
                repeat=args.repeat,
            )

    if dtype == DeviceType.MOTOR_CURTAIN or is_dream_curtain(node):
        if action == "open":
            return await client.set_node_props(node.id, {"tp": 100}, nt=node.nt, duration=args.duration)
        if action == "close":
            return await client.set_node_props(node.id, {"tp": 0}, nt=node.nt, duration=args.duration)
        if action == "stop":
            return await client.motor_adjust(node.id, MotorAction.PAUSE, nt=node.nt)
        if action == "set-position":
            pos = args.position if args.position is not None else _required_int(args.value, "value")
            _check_range("position", pos, 0, 100)
            return await client.set_node_props(node.id, {"tp": pos}, nt=node.nt, duration=args.duration)
        if action == "motor-adjust":
            motor_action = args.motor_action or args.value
            if motor_action is None:
                raise SystemExit("motor-adjust requires --motor-action or --value")
            return await client.motor_adjust(node.id, motor_action, nt=node.nt)
        if is_dream_curtain(node):
            if action == "set-angle":
                angle = args.angle if args.angle is not None else _required_int(args.value, "value")
                _check_range("angle", angle, 0, 180)
                return await client.set_node_props(node.id, {"tra": angle}, nt=node.nt, duration=args.duration)
            if action == "open-tilt":
                return await client.set_node_props(
                    node.id, {"tra": slat_position_to_angle(100)}, nt=node.nt, duration=args.duration
                )
            if action == "close-tilt":
                return await client.set_node_props(
                    node.id, {"tra": slat_position_to_angle(0)}, nt=node.nt, duration=args.duration
                )
            if action == "stop-tilt":
                return await client.motor_adjust(node.id, MotorAction.PAUSE, nt=node.nt)

    if dtype in {DeviceType.SWITCH_DOUBLE, DeviceType.SWITCH_MORE} and action == "set-channel":
        if args.channel is None:
            raise SystemExit("set-channel requires --channel")
        suffix = "p" if dtype == DeviceType.SWITCH_DOUBLE else "sp"
        return await client.set_node_props(
            node.id, {f"{args.channel}-{suffix}": _required_bool(args.value, "value")}, nt=node.nt
        )

    if dtype == DeviceType.SWITCH_DOUBLE and action == "set-all":
        return await client.set_node_props(node.id, {"p": _required_bool(args.value, "value")}, nt=node.nt)

    if dtype in {DeviceType.AIR_CONDITION, DeviceType.AIR_CONDITION_VRF}:
        idx = args.index
        ac_actions: dict[str, tuple[str, Any]] = {
            "ac-power": (f"{idx}-acp", lambda v: _required_bool(v, "value")),
            "ac-mode": (f"{idx}-acm", lambda v: _required_int(v, "value")),
            "ac-temp": (f"{idx}-actt", lambda v: _required_int(v, "value")),
            "ac-fan": (f"{idx}-acf", lambda v: _required_int(v, "value")),
            "ac-delay": (f"{idx}-acd", lambda v: _required_int(v, "value")),
            "ac-deflector": (f"{idx}-acdfltr", lambda v: _required_int(v, "value")),
            "ac-remote": (f"{idx}-acrc", lambda v: _required_bool(v, "value")),
        }
        if action in ac_actions:
            prop, parser_fn = ac_actions[action]
            return await client.set_node_props(node.id, {prop: parser_fn(args.value)}, nt=node.nt)

    if dtype == DeviceType.BATH_HEATER:
        bath_actions: dict[str, tuple[str, Any]] = {
            "bath-power": ("p", lambda v: _required_bool(v, "value")),
            "bath-mode": ("bhm", lambda v: _required_int(v, "value")),
            "bath-delay-off": ("do", lambda v: _required_int(v, "value")),
            "bath-ventilation": ("ve", lambda v: _required_int(v, "value")),
            "bath-fan": ("fa", lambda v: _required_int(v, "value")),
            "bath-heat": ("he", lambda v: _required_int(v, "value")),
            "bath-temp": ("tgt", lambda v: _required_int(v, "value")),
        }
        if action in bath_actions:
            prop, parser_fn = bath_actions[action]
            return await client.set_node_props(node.id, {prop: parser_fn(args.value)}, nt=node.nt)

    raise SystemExit(f"action {action!r} is not supported by device {node.id}")


def _capabilities_for_node(node: Node) -> _DeviceCapabilities:
    dtype = _device_type(node.type)
    if dtype in _LIGHT_TYPES:
        readable = ["p"]
        writable = ["p"]
        cmds = [
            _CommandSpec("turn-on", "Turn the light on", ("brightness", "color-temperature", "color", "duration")),
            _CommandSpec("turn-off", "Turn the light off", ("duration",)),
            _CommandSpec("blink", "Blink the light as a visual notification", ("type", "repeat")),
        ]
        if dtype != DeviceType.LIGHT_SWITCHABLE:
            readable.append("l")
            writable.append("l")
            cmds.append(_CommandSpec("set-brightness", "Set brightness percentage", ("value", "duration")))
        if dtype in {DeviceType.LIGHT_TEMPERATURE, DeviceType.LIGHT_COLOR, DeviceType.LAMP_DFT}:
            readable.append("ct")
            writable.append("ct")
            cmds.append(_CommandSpec("set-color-temperature", "Set color temperature", ("value", "duration")))
        if dtype == DeviceType.LIGHT_COLOR:
            readable.append("c")
            writable.append("c")
            cmds.append(_CommandSpec("set-color", "Set RGB color as integer", ("value", "duration")))
        if dtype == DeviceType.LAMP_DFT:
            readable.append("angle")
            writable.append("angle")
        return _DeviceCapabilities("light", tuple(readable), tuple(writable), tuple(cmds))

    if is_dream_curtain(node) or dtype == DeviceType.MOTOR_CURTAIN:
        readable = ["cp", "tp", "rs"]
        writable = ["tp"]
        cmds = [
            _CommandSpec("open", "Open curtain", ("duration",)),
            _CommandSpec("close", "Close curtain", ("duration",)),
            _CommandSpec("stop", "Pause current motor movement"),
            _CommandSpec("set-position", "Set curtain target position", ("position", "duration")),
            _CommandSpec("motor-adjust", "Send native motorAdjust action", ("action",)),
        ]
        if is_dream_curtain(node):
            readable.extend(["cra", "tra", "trs"])
            writable.append("tra")
            cmds.extend(
                [
                    _CommandSpec("set-angle", "Set dream curtain target angle", ("angle", "duration")),
                    _CommandSpec("open-tilt", "Open dream curtain tilt", ("duration",)),
                    _CommandSpec("close-tilt", "Close dream curtain tilt", ("duration",)),
                    _CommandSpec("stop-tilt", "Pause dream curtain tilt movement"),
                ]
            )
        return _DeviceCapabilities("cover", tuple(readable), tuple(writable), tuple(cmds))

    if dtype == DeviceType.SWITCH_DOUBLE:
        return _DeviceCapabilities(
            "relay_switch",
            readable_properties=SWITCH_DOUBLE_KEYS,
            writable_properties=("p",) + SWITCH_DOUBLE_KEYS,
            commands=(
                _CommandSpec("set-all", "Set both relay channels", ("value",)),
                _CommandSpec("set-channel", "Set a relay channel", ("channel", "value")),
            ),
            events=PANEL_EVENT_VALUES,
        )

    if dtype == DeviceType.SWITCH_MORE:
        channels = tuple(k for k in SWITCH_MORE_KEYS if k in node.params)
        blp = ("0-blp",) if "0-blp" in node.params else ()
        return _DeviceCapabilities(
            "multi_switch",
            readable_properties=channels + blp,
            writable_properties=channels + blp,
            commands=(_CommandSpec("set-channel", "Set a switch channel", ("channel", "value")),),
            events=PANEL_EVENT_VALUES,
        )

    if dtype in {DeviceType.AIR_CONDITION, DeviceType.AIR_CONDITION_VRF}:
        return _DeviceCapabilities(
            "air_conditioner",
            readable_properties=(
                "{index}-aco",
                "{index}-acp",
                "{index}-acm",
                "{index}-acct",
                "{index}-actt",
                "{index}-acf",
                "{index}-acd",
            ),
            writable_properties=(
                "{index}-acp",
                "{index}-acm",
                "{index}-actt",
                "{index}-acf",
                "{index}-acd",
                "{index}-acdfltr",
                "{index}-acrc",
            ),
            commands=(
                _CommandSpec("ac-power", "Set air conditioner power", ("index", "value")),
                _CommandSpec("ac-mode", "Set air conditioner mode", ("index", "value")),
                _CommandSpec("ac-temp", "Set air conditioner target temperature", ("index", "value")),
                _CommandSpec("ac-fan", "Set air conditioner fan speed", ("index", "value")),
                _CommandSpec("ac-delay", "Set air conditioner delay milliseconds", ("index", "value")),
                _CommandSpec("ac-deflector", "Set air conditioner deflector value", ("index", "value")),
                _CommandSpec("ac-remote", "Set remote controller enable", ("index", "value")),
            ),
        )

    if dtype == DeviceType.BATH_HEATER:
        return _DeviceCapabilities(
            "bath_heater",
            readable_properties=("p", "bhm", "do", "ve", "fa", "he", "t", "tgt"),
            writable_properties=("p", "bhm", "do", "ve", "fa", "he", "tgt"),
            commands=(
                _CommandSpec("bath-power", "Set bath heater power", ("value",)),
                _CommandSpec("bath-mode", "Set bath heater mode", ("value",)),
                _CommandSpec("bath-delay-off", "Set bath heater delay off minutes", ("value",)),
                _CommandSpec("bath-ventilation", "Set bath heater ventilation level", ("value",)),
                _CommandSpec("bath-fan", "Set bath heater fan level", ("value",)),
                _CommandSpec("bath-heat", "Set bath heater heat level", ("value",)),
                _CommandSpec("bath-temp", "Set bath heater target temperature", ("value",)),
            ),
        )

    if has_knob(node):
        return _DeviceCapabilities("knob", events=PANEL_EVENT_VALUES + KNOB_EVENT_VALUES)
    if dtype == DeviceType.CONTROL_PANEL:
        return _DeviceCapabilities("programmable_switch", events=PANEL_EVENT_VALUES)
    if dtype == DeviceType.SENSOR_PERSON:
        return _DeviceCapabilities("motion_sensor", readable_properties=("mv", "bp", "bc"))
    if dtype == DeviceType.SENSOR_DOOR:
        return _DeviceCapabilities("door_sensor", readable_properties=("dc", "alm"))
    if dtype == DeviceType.SENSOR_HUMAN_LIGHT:
        return _DeviceCapabilities("human_light_sensor", readable_properties=("mv", "level"))
    if dtype == DeviceType.SENSOR_HUMITURE:
        return _DeviceCapabilities("temperature_humidity_sensor", readable_properties=("t", "h"))
    if dtype == DeviceType.SENSOR_MERRYTEK:
        return _DeviceCapabilities("merrytek_sensor", readable_properties=("mv", "luminance"))
    return _DeviceCapabilities("unknown", readable_properties=tuple(sorted(node.params.keys())))


def _device_type(value: int) -> DeviceType | None:
    try:
        return DeviceType(value)
    except ValueError:
        return None


def _node_summary(node: Node, client: YeelightProClient | None = None) -> dict[str, Any]:
    capabilities = _capabilities_for_node(node)
    room_id = client.room_id_for_node(node) if client is not None else node.room_id
    return {
        "id": node.id,
        "name": node.name,
        "room_id": room_id,
        "room": client.room_name(room_id) if client is not None else None,
        "type": node.type,
        "pt": node.property_type,
        "nt": node.nt,
        "category": capabilities.category,
        "online": node.online,
        "channel_count": node.channel_count,
        "component_type_ids": list(node.component_type_ids),
    }


def _print_property_change(change: PropertyChange, client: YeelightProClient) -> None:
    node = change.after
    room_id = client.room_id_for_node(node)
    print(
        f"[property] {_node_display_name(node)} (id={node.id}, room_id={_display_optional(room_id)}, "
        f"nt={node.nt}, type={node.type}, pt={_display_optional(node.property_type)})",
        flush=True,
    )
    print(f"changed: {_compact_json(_node_diff(change.before, change.after))}", flush=True)
    print(f"update:  {_compact_json(dict(change.update))}", flush=True)
    print(f"before: {_compact_json(_node_state(change.before))}", flush=True)
    print(f"after:  {_compact_json(_node_state(change.after))}", flush=True)


def _print_gateway_event(event: GatewayEvent, client: YeelightProClient) -> None:
    node = client.node(event.id)
    room_id = client.room_id_for_node(node) if node is not None else None
    name = _node_display_name(node) if node is not None else "<unknown>"
    print(
        f"[event] {name} (id={event.id}, room_id={_display_optional(room_id)}, nt={event.nt}) "
        f"value={event.value} params={_compact_json(dict(event.params))}",
        flush=True,
    )


def _node_state(node: Node | None) -> dict[str, Any] | None:
    if node is None:
        return None
    return {
        "name": node.name,
        "nt": node.nt,
        "type": node.type,
        "pt": node.property_type,
        "online": node.online,
        "params": dict(node.params),
    }


def _node_diff(before: Node | None, after: Node) -> dict[str, Any]:
    if before is None:
        return {"created": True, "params": dict(after.params)}
    diff: dict[str, Any] = {}
    for key, before_value, after_value in (
        ("name", before.name, after.name),
        ("nt", before.nt, after.nt),
        ("type", before.type, after.type),
        ("pt", before.property_type, after.property_type),
        ("room_id", before.room_id, after.room_id),
        ("online", before.online, after.online),
    ):
        if before_value != after_value:
            diff[key] = {"before": before_value, "after": after_value}
    params: dict[str, Any] = {}
    for key in sorted(set(before.params) | set(after.params)):
        if before.params.get(key) != after.params.get(key):
            params[key] = {"before": before.params.get(key), "after": after.params.get(key)}
    if params:
        diff["params"] = params
    return diff


def _node_display_name(node: Node) -> str:
    return node.name or "<unnamed>"


def _display_optional(value: object) -> str:
    return "none" if value is None else str(value)


def _compact_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def _lookup_node_id(client: YeelightProClient, raw_id: str) -> str | int:
    if client.node(raw_id) is not None:
        return raw_id
    try:
        int_id = int(raw_id)
    except ValueError:
        return raw_id
    return int_id if client.node(int_id) is not None else raw_id


def _parse_props(values: Sequence[str]) -> dict[str, Any]:
    if not values:
        raise SystemExit("set-prop requires at least one --prop KEY=VALUE")
    props: dict[str, Any] = {}
    for item in values:
        if "=" not in item:
            raise SystemExit(f"invalid property assignment: {item}")
        key, value = item.split("=", 1)
        if not key:
            raise SystemExit(f"invalid property assignment: {item}")
        props[key] = parse_value(value)
    return props


def parse_value(value: str) -> Any:
    lowered = value.strip().lower()
    if lowered in {"true", "on", "yes"}:
        return True
    if lowered in {"false", "off", "no"}:
        return False
    if lowered in {"none", "null"}:
        return None
    try:
        return int(value)
    except ValueError:
        pass
    try:
        return float(value)
    except ValueError:
        return value


def _check_range(name: str, value: int, minimum: int, maximum: int) -> None:
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} must be between {minimum} and {maximum}")


def _required_int(value: str | None, name: str) -> int:
    if value is None:
        raise SystemExit(f"{name} is required")
    parsed = parse_value(value)
    if isinstance(parsed, bool) or not isinstance(parsed, int):
        raise SystemExit(f"{name} must be an integer")
    return parsed


def _required_bool(value: str | None, name: str) -> bool:
    if value is None:
        raise SystemExit(f"{name} is required")
    parsed = parse_value(value)
    if not isinstance(parsed, bool):
        raise SystemExit(f"{name} must be true/false")
    return parsed


def _print_device_detail(summary: dict[str, Any]) -> None:
    print(f"id: {summary['id']}")
    print(f"name: {summary['name']}")
    print(f"room: {summary['room'] or '-'}")
    print(f"room_id: {summary['room_id'] if summary['room_id'] is not None else '-'}")
    print(f"type: {summary['type']}")
    print(f"pt: {summary['pt'] if summary['pt'] is not None else '-'}")
    print(f"nt: {summary['nt']}")
    print(f"category: {summary['category']}")
    print(f"button_count: {summary['channel_count'] if summary['channel_count'] is not None else '-'}")
    print("component_type_ids:", ", ".join(str(item) for item in summary["component_type_ids"]) or "-")
    if summary["capabilities"]["events"]:
        print("button_event_key: params.key")
    print("readable:", ", ".join(summary["capabilities"]["readable_properties"]) or "-")
    print("writable:", ", ".join(summary["capabilities"]["writable_properties"]) or "-")
    print("events:", ", ".join(summary["capabilities"]["events"]) or "-")
    print("commands:")
    for command in summary["capabilities"]["commands"]:
        args = ", ".join(command["arguments"])
        suffix = f" ({args})" if args else ""
        print(f"  {command['name']}{suffix}: {command['description']}")


def _print_table(rows: Sequence[Mapping[str, Any]], columns: Sequence[str]) -> None:
    if not rows:
        print("No results.")
        return
    widths = {column: len(column) for column in columns}
    for row in rows:
        for column in columns:
            widths[column] = max(widths[column], len(str(row.get(column, ""))))
    print("  ".join(column.ljust(widths[column]) for column in columns))
    print("  ".join("-" * widths[column] for column in columns))
    for row in rows:
        print("  ".join(str(row.get(column, "")).ljust(widths[column]) for column in columns))


def _print_json(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    raise SystemExit(main())
