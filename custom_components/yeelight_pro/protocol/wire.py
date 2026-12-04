from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from dataclasses import dataclass
from enum import IntEnum
from typing import Any

from .const import DEFAULT_VERSION, GATEWAY_DISCOVERY_PAYLOAD, GATEWAY_DISCOVERY_PORT
from .exceptions import ProtocolError

JSONDict = dict[str, Any]
NodeId = str | int


def int_or_none(value: object, *, bool_as_int: bool = False) -> int | None:
    if isinstance(value, bool):
        return int(value) if bool_as_int else None
    if isinstance(value, IntEnum):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return None
    return None


def node_id_or_none(value: object) -> NodeId | None:
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        return None
    return value


def node_key(value: object) -> str | None:
    node_id = node_id_or_none(value)
    return None if node_id is None else str(node_id)


def build_request(
    method: str,
    *,
    request_id: int,
    payload: Mapping[str, Any] | None = None,
    version: str = DEFAULT_VERSION,
    include_version: bool = True,
) -> bytes:
    if not method:
        raise ValueError("method is required")

    message: JSONDict = {}
    if include_version:
        message["version"] = version
    message["id"] = request_id
    message["method"] = method

    if payload:
        reserved = {"version", "id", "method"}.intersection(payload)
        if reserved:
            raise ValueError(f"payload cannot override reserved keys: {sorted(reserved)}")
        message.update(payload)

    return (json.dumps(message, ensure_ascii=False, separators=(",", ":")) + "\r\n").encode("utf-8")


def parse_line(line: bytes | str) -> JSONDict:
    if isinstance(line, bytes):
        try:
            text = line.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ProtocolError("gateway line is not valid UTF-8") from exc
    else:
        text = line

    text = text.rstrip("\r\n")
    if not text:
        raise ProtocolError("gateway sent an empty line")

    try:
        message = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ProtocolError("gateway line is not valid JSON") from exc

    if not isinstance(message, dict):
        raise ProtocolError("gateway line must decode to a JSON object")
    return message


def normalize_payload(message: Mapping[str, Any]) -> Mapping[str, Any]:
    data = message.get("data")
    return data if isinstance(data, Mapping) else message


def list_payload(message: Mapping[str, Any], key: str) -> list[Mapping[str, Any]]:
    value = normalize_payload(message).get(key)
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, Mapping)]


@dataclass(frozen=True)
class DiscoveredGateway:
    fields: dict[str, str]
    host: str | None = None
    port: int = GATEWAY_DISCOVERY_PORT

    @property
    def pid(self) -> str | None:
        return self.fields.get("pid")

    @property
    def mac(self) -> str | None:
        return self.fields.get("mac")

    @property
    def did(self) -> str | None:
        return self.fields.get("did")

    @property
    def ip(self) -> str | None:
        return self.fields.get("ip") or self.host


class _DiscoveryProtocol(asyncio.DatagramProtocol):
    def __init__(self, queue: asyncio.Queue[tuple[bytes, tuple[Any, ...]]]) -> None:
        self.queue = queue

    def datagram_received(self, data: bytes, addr: tuple[Any, ...]) -> None:
        self.queue.put_nowait((data, addr))


def parse_discovery_response(payload: bytes | str, *, host: str | None = None) -> DiscoveredGateway:
    text = payload.decode("utf-8") if isinstance(payload, bytes) else payload
    fields: dict[str, str] = {}
    for raw_line in text.splitlines():
        if ":" not in raw_line:
            continue
        key, value = raw_line.split(":", 1)
        key = key.strip().lower()
        if key:
            fields[key] = value.strip()

    if not fields:
        raise ProtocolError("discovery response did not contain key/value fields")

    return DiscoveredGateway(fields=fields, host=host)


async def discover_gateways(
    *,
    timeout: float = 3.0,
    target_host: str = "255.255.255.255",
    port: int = GATEWAY_DISCOVERY_PORT,
) -> list[DiscoveredGateway]:
    """Broadcast a read-only discovery probe and collect gateway responses."""

    loop = asyncio.get_running_loop()
    queue: asyncio.Queue[tuple[bytes, tuple[Any, ...]]] = asyncio.Queue()
    transport, _protocol = await loop.create_datagram_endpoint(
        lambda: _DiscoveryProtocol(queue),
        local_addr=("0.0.0.0", 0),
        allow_broadcast=True,
    )

    try:
        transport.sendto(GATEWAY_DISCOVERY_PAYLOAD, (target_host, port))
        deadline = loop.time() + timeout
        results: dict[str, DiscoveredGateway] = {}
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            try:
                data, addr = await asyncio.wait_for(queue.get(), timeout=remaining)
            except TimeoutError:
                break

            host = str(addr[0]) if addr else None
            gateway = parse_discovery_response(data, host=host)
            key = gateway.mac or gateway.did or gateway.ip or host or repr(addr)
            results[key] = gateway
        return list(results.values())
    finally:
        transport.close()
