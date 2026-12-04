"""FIFO batching for gateway_set.prop writes.

Closely timed non-conflicting writes coalesce over a 10 ms window into one
gateway request. Overlapping keys on a node, actions such as motor pause, or
mixing p=False with light attributes split into sequential batches in FIFO
order. When a single batch holds two or more timed light commands, descending
delay values (default 75 ms per node) compensate for sequential mesh dispatch
unless caller payloads already set delay or delayOff.
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from ..protocol import (
    DEFAULT_LIGHT_BATCH_DELAY_STEP_MS,
    LIGHT_IMPLICIT_ON_PROPERTIES,
    LIGHT_SET_PROPERTIES,
    NodeCommand,
    node_key,
)

SendBatchFn = Callable[[list[dict[str, Any]]], Awaitable[dict[str, Any]]]
AckBatchFn = Callable[[list[dict[str, Any]], dict[str, Any]], None]


@dataclass(frozen=True)
class _QueuedWrite:
    commands: tuple[NodeCommand, ...]
    future: asyncio.Future[dict[str, Any]]


class WriteBatcher:
    """Coalesce nearby non-conflicting gateway_set.prop commands in strict FIFO order."""

    def __init__(
        self,
        send_batch: SendBatchFn,
        on_ack: AckBatchFn | None = None,
        *,
        batch_delay: float = 0.01,
        light_batch_delay_step_ms: int = DEFAULT_LIGHT_BATCH_DELAY_STEP_MS,
    ) -> None:
        self._send_batch = send_batch
        self._on_ack = on_ack
        self.batch_delay = max(0.0, batch_delay)
        self.light_batch_delay_step_ms = max(0, int(light_batch_delay_step_ms))

        self._current: list[_QueuedWrite] = []
        self._ready_batches: deque[tuple[_QueuedWrite, ...]] = deque()
        self._inflight_batch: tuple[_QueuedWrite, ...] | None = None
        self._timer: asyncio.Handle | None = None
        self._flush_task: asyncio.Task[None] | None = None
        self._closed = False

    def reopen(self) -> None:
        self._closed = False

    @property
    def queued_count(self) -> int:
        return len(self._current) + sum(len(batch) for batch in self._ready_batches)

    async def submit(self, commands: Sequence[NodeCommand]) -> dict[str, Any]:
        command_tuple = tuple(commands)
        if not command_tuple:
            raise ValueError("submit requires at least one node command")
        _validate_commands(command_tuple)
        if self._closed:
            raise RuntimeError("write batcher is closed")

        future: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        entry = _QueuedWrite(commands=command_tuple, future=future)

        if self._current and _batch_conflicts(self._current, entry):
            self._enqueue_current()

        self._current.append(entry)
        self._schedule_timer()
        return await future

    def fail_all(self, exc: BaseException, *, close: bool = False) -> None:
        if close:
            self._closed = True
        self._cancel_timer()
        if self._flush_task is not None and not self._flush_task.done():
            self._flush_task.cancel()
        self._flush_task = None

        if self._inflight_batch is not None:
            for entry in self._inflight_batch:
                if not entry.future.done():
                    entry.future.set_exception(exc)
            self._inflight_batch = None

        for entry in self._current:
            if not entry.future.done():
                entry.future.set_exception(exc)
        self._current.clear()

        while self._ready_batches:
            for entry in self._ready_batches.popleft():
                if not entry.future.done():
                    entry.future.set_exception(exc)

    def _schedule_timer(self) -> None:
        if self._timer is not None:
            return
        loop = asyncio.get_running_loop()
        if self.batch_delay == 0:
            self._timer = loop.call_soon(self._on_timer)
        else:
            self._timer = loop.call_later(self.batch_delay, self._on_timer)

    def _cancel_timer(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def _on_timer(self) -> None:
        self._timer = None
        self._enqueue_current()

    def _enqueue_current(self) -> None:
        self._cancel_timer()
        if not self._current:
            return
        self._ready_batches.append(tuple(self._current))
        self._current.clear()
        if self._flush_task is None or self._flush_task.done():
            self._flush_task = asyncio.create_task(self._flush_loop(), name="yeelight-pro-write-flush")

    async def _flush_loop(self) -> None:
        try:
            while self._ready_batches:
                batch = self._ready_batches.popleft()
                self._inflight_batch = batch
                commands = tuple(cmd for item in batch for cmd in item.commands)
                payload = _build_payload(commands)
                _assign_light_delays(payload, step_ms=self.light_batch_delay_step_ms)
                try:
                    response = await self._send_batch(payload)
                except BaseException as exc:  # noqa: BLE001
                    self._inflight_batch = None
                    for item in batch:
                        if not item.future.done():
                            item.future.set_exception(exc)
                    continue
                self._inflight_batch = None
                if self._on_ack is not None:
                    self._on_ack(payload, response)
                for item in batch:
                    if not item.future.done():
                        item.future.set_result(response)
        except asyncio.CancelledError:
            self._inflight_batch = None
            raise


def _validate_commands(commands: Sequence[NodeCommand]) -> None:
    props_by_node: dict[str, dict[str, Any]] = {}
    for cmd in commands:
        payload = cmd.to_payload()
        nkey = node_key(payload.get("id"))
        props = payload.get("set")
        if nkey is not None and isinstance(props, Mapping):
            props_by_node.setdefault(nkey, {}).update(props)
    if any(_mixes_off_with_light_attrs(props) for props in props_by_node.values()):
        raise ValueError("power-off cannot be combined with brightness, color temperature, or color properties")


def _mixes_off_with_light_attrs(props: Mapping[str, Any]) -> bool:
    return props.get("p") is False and bool(LIGHT_IMPLICIT_ON_PROPERTIES.intersection(props))


def _is_mergeable_set(payload: Mapping[str, Any]) -> bool:
    return set(payload).issubset({"id", "nt", "duration", "delay", "delayOff", "set"}) and isinstance(
        payload.get("set"), Mapping
    )


def _batch_conflicts(existing: Iterable[_QueuedWrite], new: _QueuedWrite) -> bool:
    existing_non_mergeable_nodes: set[str] = set()
    existing_props: dict[str, dict[str, Any]] = {}
    existing_targets: dict[tuple[str, str], tuple[Any, tuple[Any, Any, Any]]] = {}

    for item in existing:
        for cmd in item.commands:
            payload = cmd.to_payload()
            nkey = node_key(payload.get("id"))
            if nkey is None:
                continue
            if not _is_mergeable_set(payload):
                existing_non_mergeable_nodes.add(nkey)
                continue
            props = payload["set"]
            existing_props.setdefault(nkey, {}).update(props)
            timing = (payload.get("duration"), payload.get("delay"), payload.get("delayOff"))
            for prop, value in props.items():
                existing_targets[(nkey, str(prop))] = (value, timing)

    for cmd in new.commands:
        payload = cmd.to_payload()
        nkey = node_key(payload.get("id"))
        if nkey is None:
            continue
        if nkey in existing_non_mergeable_nodes:
            return True
        if not _is_mergeable_set(payload):
            if nkey in existing_props:
                return True
            existing_non_mergeable_nodes.add(nkey)
            continue
        props = payload["set"]
        if nkey in existing_props and _mixes_off_with_light_attrs({**existing_props[nkey], **props}):
            return True
        timing = (payload.get("duration"), payload.get("delay"), payload.get("delayOff"))
        for prop, value in props.items():
            key = (nkey, str(prop))
            if key in existing_targets and existing_targets[key] != (value, timing):
                return True
    return False


def _build_payload(commands: Iterable[NodeCommand]) -> list[dict[str, Any]]:
    payloads: list[dict[str, Any]] = []
    merged: dict[tuple[str, Any, Any, Any, Any], dict[str, Any]] = {}
    for cmd in commands:
        payload = cmd.to_payload()
        nkey = node_key(payload.get("id"))
        if nkey is None or not _is_mergeable_set(payload):
            payloads.append(payload)
            continue
        key = (
            nkey,
            payload.get("nt"),
            payload.get("duration"),
            payload.get("delay"),
            payload.get("delayOff"),
        )
        target = merged.get(key)
        if target is None:
            target = {k: v for k, v in payload.items() if k != "set"}
            target["set"] = {}
            merged[key] = target
            payloads.append(target)
        target["set"].update(dict(payload["set"]))
    return payloads


def _assign_light_delays(payloads: list[dict[str, Any]], *, step_ms: int) -> None:
    if step_ms <= 0:
        return
    light_payloads = [p for p in payloads if _is_timed_light_set(p)]
    if len(light_payloads) < 2:
        return
    if any("delay" in p or "delayOff" in p for p in light_payloads):
        return
    last_index = len(light_payloads) - 1
    for index, payload in enumerate(light_payloads):
        payload["delay"] = (last_index - index) * step_ms


def _is_timed_light_set(payload: Mapping[str, Any]) -> bool:
    props = payload.get("set")
    return (
        payload.get("duration") is not None
        and isinstance(props, Mapping)
        and bool(props)
        and set(props).issubset(LIGHT_SET_PROPERTIES)
    )


def batch_settle_delay(payloads: Iterable[Mapping[str, Any]]) -> float:
    settle_ms = 0.0
    for payload in payloads:
        duration = _non_negative_number(payload.get("duration"))
        delay = _non_negative_number(payload.get("delay"))
        settle_ms = max(settle_ms, duration + delay)
    return settle_ms / 1000.0


def _non_negative_number(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0.0
    return max(0.0, float(value))
