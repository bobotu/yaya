from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from typing import Any

from ..protocol import (
    DEFAULT_VERSION,
    GATEWAY_CONTROL_PORT,
    ConnectionClosed,
    GatewayErrorResponse,
    GatewayMethod,
    ProtocolFrameTooLarge,
    RequestTimeout,
    YeelightProError,
    build_request,
    parse_line,
)

JSONDict = dict[str, Any]
PushCallback = Callable[[Mapping[str, Any]], None]
DisconnectCallback = Callable[[BaseException | None], None]
OpenConnectionFn = Callable[..., Awaitable[tuple[asyncio.StreamReader, asyncio.StreamWriter]]]

MAX_RPC_FRAME_BYTES = 16 * 1024 * 1024
_PUSH_ONLY_METHODS = frozenset({GatewayMethod.POST_PROP, GatewayMethod.POST_EVENT})
_LOGGER = logging.getLogger(__name__)


class GatewayTransport:
    """Single-connection line-delimited JSON-over-TCP RPC and push transport."""

    def __init__(
        self,
        host: str,
        *,
        port: int = GATEWAY_CONTROL_PORT,
        version: str = DEFAULT_VERSION,
        request_timeout: float = 5.0,
        close_timeout: float = 1.0,
        max_frame_bytes: int = MAX_RPC_FRAME_BYTES,
        open_connection: OpenConnectionFn | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.version = version
        self.request_timeout = request_timeout
        self.close_timeout = close_timeout
        self.max_frame_bytes = max_frame_bytes
        self._open_connection = open_connection or asyncio.open_connection

        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._read_task: asyncio.Task[None] | None = None
        self._write_lock = asyncio.Lock()
        self._connect_lock = asyncio.Lock()
        self._pending: dict[int, asyncio.Future[JSONDict]] = {}
        self._next_id = 0
        self._conn_id = 0
        self._disconnected = asyncio.Event()
        self._disconnected.set()
        self.last_error: BaseException | None = None

        self._on_push: PushCallback | None = None
        self._on_disconnect: DisconnectCallback | None = None

    @property
    def is_connected(self) -> bool:
        return self._writer is not None and not self._writer.is_closing() and self._read_task is not None

    def set_callbacks(
        self,
        *,
        on_push: PushCallback | None = None,
        on_disconnect: DisconnectCallback | None = None,
    ) -> None:
        self._on_push = on_push
        self._on_disconnect = on_disconnect

    async def connect(self) -> None:
        async with self._connect_lock:
            if self.is_connected:
                return
            await self._disconnect(ConnectionClosed("reconnecting"), conn_id=self._conn_id, notify=False, record=False)
            self.last_error = None
            try:
                reader, writer = await asyncio.wait_for(
                    self._open_connection(self.host, self.port, limit=self.max_frame_bytes),
                    timeout=self.request_timeout,
                )
            except TimeoutError as exc:
                err = RequestTimeout(f"timed out connecting to {self.host}:{self.port}")
                self.last_error = err
                raise err from exc
            except (OSError, YeelightProError) as exc:
                self.last_error = exc
                raise

            self._conn_id += 1
            conn_id = self._conn_id
            self._reader = reader
            self._writer = writer
            self._disconnected.clear()
            self._read_task = asyncio.create_task(
                self._read_loop(reader, conn_id),
                name=f"yeelight-pro-read-{self.host}:{self.port}-{conn_id}",
            )
            _LOGGER.debug("Yeelight Pro connected: host=%s port=%s conn=%s", self.host, self.port, conn_id)

    async def close(self) -> None:
        await self._disconnect(ConnectionClosed("client closed"), conn_id=self._conn_id, notify=False, record=True)

    async def disconnect(self, exc: BaseException | None = None, *, notify: bool = False) -> None:
        await self._disconnect(exc, conn_id=self._conn_id, notify=notify, record=exc is not None)

    async def wait_disconnected(self) -> None:
        await self._disconnected.wait()

    async def request(
        self,
        method: str,
        payload: Mapping[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> JSONDict:
        writer = self._writer
        conn_id = self._conn_id
        if writer is None or writer.is_closing() or self._read_task is None:
            raise ConnectionClosed("gateway is not connected")

        self._next_id += 1
        request_id = self._next_id
        wire = build_request(method, request_id=request_id, payload=payload, version=self.version)
        future: asyncio.Future[JSONDict] = asyncio.get_running_loop().create_future()
        self._pending[request_id] = future

        try:
            async with self._write_lock:
                if self._writer is not writer or writer.is_closing():
                    raise ConnectionClosed("gateway is not connected")
                writer.write(wire)
                await writer.drain()
            return await asyncio.wait_for(future, timeout if timeout is not None else self.request_timeout)
        except TimeoutError as exc:
            timeout_err = RequestTimeout(f"timed out waiting for {method}")
            await self._disconnect(timeout_err, conn_id=conn_id, notify=True, record=True)
            raise timeout_err from exc
        except (ConnectionError, OSError) as exc:
            closed_err = ConnectionClosed(str(exc))
            await self._disconnect(closed_err, conn_id=conn_id, notify=True, record=True)
            raise closed_err from exc
        except asyncio.CancelledError:
            if future.done() and not future.cancelled():
                future.exception()
            raise
        finally:
            self._pending.pop(request_id, None)

    async def _read_loop(self, reader: asyncio.StreamReader, conn_id: int) -> None:
        disconnect_error: BaseException | None = None
        try:
            while True:
                try:
                    line = await reader.readuntil(b"\r\n")
                except asyncio.IncompleteReadError as exc:
                    disconnect_error = ConnectionClosed("gateway closed the connection")
                    raise disconnect_error from exc
                except asyncio.LimitOverrunError as exc:
                    disconnect_error = ProtocolFrameTooLarge(f"gateway message exceeded {self.max_frame_bytes} bytes")
                    raise disconnect_error from exc
                if not line:
                    disconnect_error = ConnectionClosed("gateway closed the connection")
                    raise disconnect_error

                message = parse_line(line)
                request_id = message.get("id")
                method = message.get("method")
                if isinstance(request_id, int) and request_id in self._pending and method not in _PUSH_ONLY_METHODS:
                    future = self._pending.pop(request_id)
                    if not future.done():
                        if message.get("result") == "error":
                            future.set_exception(GatewayErrorResponse(str(message.get("data", message))))
                        else:
                            future.set_result(message)
                    continue

                if self._on_push is not None:
                    try:
                        self._on_push(message)
                    except Exception:  # noqa: BLE001 - push listeners must not crash the reader.
                        _LOGGER.exception("Yeelight Pro push callback failed")
        except asyncio.CancelledError:
            return
        except Exception as exc:  # noqa: BLE001
            disconnect_error = disconnect_error or exc
            _LOGGER.debug("Yeelight Pro read loop closing conn=%s: %r", conn_id, disconnect_error)
            await self._disconnect(disconnect_error, conn_id=conn_id, notify=True, record=True)

    async def _disconnect(
        self,
        exc: BaseException | None,
        *,
        conn_id: int,
        notify: bool,
        record: bool,
    ) -> None:
        if conn_id != self._conn_id:
            return
        writer = self._writer
        read_task = self._read_task
        was_active = writer is not None or read_task is not None
        self._reader = None
        self._writer = None
        self._read_task = None
        if record and exc is not None and (not self._disconnected.is_set() or self.last_error is None):
            self.last_error = exc

        pending_error = exc if isinstance(exc, YeelightProError) else ConnectionClosed(str(exc or "connection closed"))
        for request_id, future in list(self._pending.items()):
            self._pending.pop(request_id, None)
            if not future.done():
                future.set_exception(pending_error)

        if writer is not None:
            if not writer.is_closing():
                writer.close()
            with suppress(ConnectionError, OSError, TimeoutError):
                await asyncio.wait_for(writer.wait_closed(), timeout=self.close_timeout)

        if read_task is not None and read_task is not asyncio.current_task():
            read_task.cancel()
            with suppress(asyncio.CancelledError):
                await read_task

        if conn_id != self._conn_id:
            return
        self._disconnected.set()
        if notify and was_active and self._on_disconnect is not None:
            try:
                self._on_disconnect(exc)
            except Exception:  # noqa: BLE001
                _LOGGER.exception("Yeelight Pro disconnect callback failed")
