from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from copy import deepcopy
from typing import Any


class _FakeWriter:
    def __init__(self, reader: asyncio.StreamReader, on_write: Callable[[bytes], None]) -> None:
        self._reader = reader
        self._on_write = on_write
        self._closing = False
        self._closed = asyncio.Event()

    def is_closing(self) -> bool:
        return self._closing

    def write(self, data: bytes) -> None:
        self._on_write(data)

    async def drain(self) -> None:
        await asyncio.sleep(0)

    def close(self) -> None:
        if not self._closing:
            self._closing = True
            self._reader.feed_eof()
            self._closed.set()

    async def wait_closed(self) -> None:
        await self._closed.wait()


class InMemoryGateway:
    """In-memory TCP JSON-line server double compatible with asyncio.open_connection."""

    def __init__(self, handler: Callable[[InMemoryGateway, dict[str, Any]], None]) -> None:
        self._handler = handler
        self.reader: asyncio.StreamReader | None = None
        self.writer: _FakeWriter | None = None
        self.connected_endpoints: list[tuple[str, int]] = []
        self._buffer = bytearray()

    async def open_connection(
        self,
        host: str,
        port: int,
        *,
        limit: int = 64 * 1024,
    ) -> tuple[asyncio.StreamReader, Any]:
        self.connected_endpoints.append((host, port))
        self.reader = asyncio.StreamReader(limit=limit)
        self.writer = _FakeWriter(self.reader, self._handle_write)
        self._buffer.clear()
        return self.reader, self.writer

    def _handle_write(self, data: bytes) -> None:
        self._buffer.extend(data)
        while b"\n" in self._buffer:
            line, _, rest = self._buffer.partition(b"\n")
            self._buffer = bytearray(rest)
            raw = line.strip()
            if not raw:
                continue
            request = json.loads(raw.decode("utf-8"))
            self._handler(self, request)

    def send_json(self, payload: dict[str, Any]) -> None:
        self.send_raw((json.dumps(payload, separators=(",", ":")) + "\r\n").encode("utf-8"))

    def send_raw(self, data: bytes) -> None:
        if self.reader is None or self.writer is None or self.writer.is_closing():
            return
        self.reader.feed_data(data)

    def drop_connection(self) -> None:
        if self.reader is not None:
            self.reader.feed_eof()


class FixtureGateway:
    """Wire-level Yeelight Pro gateway double backed by a topology fixture."""

    def __init__(
        self,
        fixture: dict[str, Any],
        *,
        auto_prop_on_topology: bool = True,
        on_set_prop: Callable[[FixtureGateway, dict[str, Any]], bool] | None = None,
    ) -> None:
        self.fixture = deepcopy(fixture)
        self.auto_prop_on_topology = auto_prop_on_topology
        self.on_set_prop = on_set_prop
        self.requests: list[dict[str, Any]] = []
        self.set_prop_requests: list[dict[str, Any]] = []
        self._transport = InMemoryGateway(self._handle_request)

    @property
    def connected_endpoints(self) -> list[tuple[str, int]]:
        return self._transport.connected_endpoints

    async def open_connection(
        self,
        host: str,
        port: int,
        *,
        limit: int = 64 * 1024,
    ) -> tuple[asyncio.StreamReader, Any]:
        return await self._transport.open_connection(host, port, limit=limit)

    def send_json(self, payload: dict[str, Any]) -> None:
        self._transport.send_json(payload)

    def drop_connection(self) -> None:
        self._transport.drop_connection()

    def push_prop(self, nodes: list[dict[str, Any]]) -> None:
        self.send_json({"method": "gateway_post.prop", "nodes": nodes})

    def push_topology(
        self,
        nodes: list[dict[str, Any]],
        *,
        rooms: list[dict[str, Any]] | None = None,
    ) -> None:
        payload: dict[str, Any] = {"method": "gateway_post.topology", "nodes": nodes}
        if rooms is not None:
            payload["rooms"] = rooms
        self.send_json(payload)

    def push_event(self, nodes: list[dict[str, Any]]) -> None:
        self.send_json({"method": "gateway_post.event", "nodes": nodes})

    def _handle_request(self, _gw: InMemoryGateway, req: dict[str, Any]) -> None:
        self.requests.append(req)
        method = req.get("method")
        req_id = req.get("id")

        if method == "gateway_get.topology":
            topo: dict[str, Any] = {
                "id": req_id,
                "method": "gateway_post.topology",
                "nodes": self.fixture.get("nodes", []),
            }
            if "rooms" in self.fixture:
                topo["rooms"] = self.fixture["rooms"]
            self.send_json(topo)
            if self.auto_prop_on_topology:
                prop_nodes = [{**node, "o": node.get("o", True)} for node in self.fixture.get("nodes", [])]
                self.push_prop(prop_nodes)
            return

        if method == "gateway_get.group":
            self.send_json({"id": req_id, "groups": self.fixture.get("groups", [])})
            return

        if method == "gateway_get.room":
            self.send_json({"id": req_id, "rooms": self.fixture.get("rooms", [])})
            return

        if method == "gateway_get.scene":
            self.send_json({"id": req_id, "scenes": self.fixture.get("scenes", [])})
            return

        if method == "gateway_get.node":
            node_id = req.get("params", {}).get("id")
            nodes = self.fixture.get("nodes", [])
            matched = nodes if node_id == 0 else [n for n in nodes if n.get("id") == node_id]
            self.send_json({"id": req_id, "nodes": [{**n, "o": n.get("o", True)} for n in matched]})
            return

        if method == "gateway_set.prop":
            self.set_prop_requests.append(req)
            if self.on_set_prop is not None and self.on_set_prop(self, req):
                return
            self.send_json({"id": req_id, "result": "ok"})
            return

        self.send_json({"id": req_id, "result": "ok"})
