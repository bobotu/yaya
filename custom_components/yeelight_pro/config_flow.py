from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import voluptuous as vol
from homeassistant import config_entries
from homeassistant.config_entries import ConfigFlowResult
from homeassistant.const import CONF_HOST, CONF_PORT, UnitOfTime
from homeassistant.core import callback
from homeassistant.helpers import selector

from .client import YeelightProClient
from .const import (
    CONF_DEFAULT_LIGHT_TRANSITION,
    CONF_IMPORT_ROOM_IDS,
    CONF_LIGHT_BATCH_DELAY_STEP_MS,
    CONF_REVERSED_DREAM_CURTAIN_NODE_IDS,
    CONF_SWITCH_MODES,
    CONF_WIRELESS_SWITCH_NODE_IDS,
    DEFAULT_LIGHT_BATCH_DELAY_STEP_MS,
    DEFAULT_LIGHT_TRANSITION,
    DEFAULT_PORT,
    DEFAULT_REQUEST_TIMEOUT,
    DOMAIN,
    SWITCH_MODE_RELAY,
    SWITCH_MODE_WIRELESS,
)
from .helpers import has_switch_mode, node_key
from .protocol import Node, YeelightProError


class CannotConnect(Exception):
    pass


@dataclass(frozen=True)
class GatewayOptions:
    room_options: list[selector.SelectOptionDict]
    switch_options: list[selector.SelectOptionDict]


class YeelightProConfigFlow(config_entries.ConfigFlow, domain=DOMAIN):
    VERSION = 1

    _host: str
    _port: int
    _gateway_options: GatewayOptions

    @staticmethod
    @callback
    def async_get_options_flow(config_entry: config_entries.ConfigEntry) -> config_entries.OptionsFlow:
        return YeelightProOptionsFlow()

    async def async_step_user(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        errors: dict[str, str] = {}
        if user_input is not None:
            host = user_input[CONF_HOST]
            port = user_input.get(CONF_PORT, DEFAULT_PORT)
            try:
                gateway_options = await _async_fetch_gateway_options(host, port)
            except CannotConnect:
                errors["base"] = "cannot_connect"
            else:
                await self.async_set_unique_id(f"{host}:{port}")
                self._abort_if_unique_id_configured()
                self._host = host
                self._port = port
                self._gateway_options = gateway_options
                return await self.async_step_import_filter()

        return self.async_show_form(
            step_id="user",
            data_schema=vol.Schema(
                {
                    vol.Required(CONF_HOST): str,
                    vol.Optional(CONF_PORT, default=DEFAULT_PORT): int,
                }
            ),
            errors=errors,
        )

    async def async_step_import_filter(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        if user_input is not None:
            return self.async_create_entry(
                title=self._host,
                data={
                    CONF_HOST: self._host,
                    CONF_PORT: self._port,
                },
                options=_options_data(user_input, switch_options=self._gateway_options.switch_options),
            )

        return self.async_show_form(
            step_id="import_filter",
            data_schema=_import_filter_schema(
                import_room_ids=[str(option["value"]) for option in self._gateway_options.room_options],
                room_options=self._gateway_options.room_options,
                wireless_switch_node_ids=[],
                switch_options=self._gateway_options.switch_options,
                default_light_transition=DEFAULT_LIGHT_TRANSITION,
                light_batch_delay_step_ms=DEFAULT_LIGHT_BATCH_DELAY_STEP_MS,
            ),
        )


class YeelightProOptionsFlow(config_entries.OptionsFlow):
    async def async_step_init(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        if user_input is not None:
            switch_options = getattr(
                self, "_switch_options", _selected_switch_options(self.config_entry.options.get(CONF_SWITCH_MODES, {}))
            )
            return self.async_create_entry(
                title="",
                data=_options_data(
                    user_input,
                    switch_options=switch_options,
                    preserved_options=self.config_entry.options,
                ),
            )

        errors: dict[str, str] = {}
        try:
            gateway_options = await _async_fetch_gateway_options(
                self.config_entry.data[CONF_HOST],
                self.config_entry.data.get(CONF_PORT, DEFAULT_PORT),
            )
        except CannotConnect:
            errors["base"] = "cannot_connect"
            room_options = _selected_room_options(self.config_entry.options.get(CONF_IMPORT_ROOM_IDS, []))
            switch_options = _selected_switch_options(self.config_entry.options.get(CONF_SWITCH_MODES, {}))
        else:
            room_options = gateway_options.room_options
            switch_options = gateway_options.switch_options
        self._switch_options = switch_options

        return self.async_show_form(
            step_id="init",
            data_schema=_import_filter_schema(
                import_room_ids=_selected_or_all_room_ids(
                    self.config_entry.options.get(CONF_IMPORT_ROOM_IDS, []),
                    room_options,
                ),
                room_options=room_options,
                wireless_switch_node_ids=_wireless_switch_node_ids(
                    self.config_entry.options.get(CONF_SWITCH_MODES, {}),
                    switch_options,
                ),
                switch_options=switch_options,
                default_light_transition=self.config_entry.options.get(
                    CONF_DEFAULT_LIGHT_TRANSITION, DEFAULT_LIGHT_TRANSITION
                ),
                light_batch_delay_step_ms=self.config_entry.options.get(
                    CONF_LIGHT_BATCH_DELAY_STEP_MS, DEFAULT_LIGHT_BATCH_DELAY_STEP_MS
                ),
            ),
            errors=errors,
        )


async def _async_fetch_gateway_options(host: str, port: int) -> GatewayOptions:
    client = YeelightProClient(host, port=port, request_timeout=DEFAULT_REQUEST_TIMEOUT)
    try:
        async with asyncio.timeout(DEFAULT_REQUEST_TIMEOUT + 2):
            await client.connect()
            await client.sync(include_rooms=True)
            return GatewayOptions(
                room_options=_room_options(client.rooms()),
                switch_options=_switch_options(client.nodes(), client=client),
            )
    except (OSError, TimeoutError, YeelightProError) as exc:
        raise CannotConnect from exc
    finally:
        await client.close()


def _import_filter_schema(
    *,
    import_room_ids: list[str],
    room_options: list[selector.SelectOptionDict],
    wireless_switch_node_ids: list[str],
    switch_options: list[selector.SelectOptionDict],
    default_light_transition: float,
    light_batch_delay_step_ms: int,
) -> vol.Schema:
    return vol.Schema(
        {
            vol.Optional(CONF_IMPORT_ROOM_IDS, default=list(import_room_ids)): selector.SelectSelector(
                selector.SelectSelectorConfig(
                    options=room_options,
                    multiple=True,
                    mode=selector.SelectSelectorMode.LIST,
                )
            ),
            vol.Optional(
                CONF_WIRELESS_SWITCH_NODE_IDS, default=list(wireless_switch_node_ids)
            ): selector.SelectSelector(
                selector.SelectSelectorConfig(
                    options=switch_options,
                    multiple=True,
                    mode=selector.SelectSelectorMode.LIST,
                )
            ),
            vol.Optional(CONF_DEFAULT_LIGHT_TRANSITION, default=default_light_transition): selector.NumberSelector(
                selector.NumberSelectorConfig(
                    min=0,
                    max=10,
                    step=0.1,
                    mode=selector.NumberSelectorMode.BOX,
                    unit_of_measurement=UnitOfTime.SECONDS,
                )
            ),
            vol.Optional(CONF_LIGHT_BATCH_DELAY_STEP_MS, default=light_batch_delay_step_ms): selector.NumberSelector(
                selector.NumberSelectorConfig(
                    min=0,
                    max=250,
                    step=5,
                    mode=selector.NumberSelectorMode.BOX,
                    unit_of_measurement=UnitOfTime.MILLISECONDS,
                )
            ),
        }
    )


def _options_data(
    user_input: dict[str, Any],
    *,
    switch_options: list[selector.SelectOptionDict],
    preserved_options: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    wireless_switch_node_ids = {str(node_id) for node_id in user_input.get(CONF_WIRELESS_SWITCH_NODE_IDS, [])}
    options = {
        CONF_DEFAULT_LIGHT_TRANSITION: user_input.get(CONF_DEFAULT_LIGHT_TRANSITION, DEFAULT_LIGHT_TRANSITION),
        CONF_LIGHT_BATCH_DELAY_STEP_MS: user_input.get(
            CONF_LIGHT_BATCH_DELAY_STEP_MS, DEFAULT_LIGHT_BATCH_DELAY_STEP_MS
        ),
        CONF_IMPORT_ROOM_IDS: [str(room_id) for room_id in user_input.get(CONF_IMPORT_ROOM_IDS, [])],
        CONF_SWITCH_MODES: {
            str(option["value"]): SWITCH_MODE_WIRELESS
            if str(option["value"]) in wireless_switch_node_ids
            else SWITCH_MODE_RELAY
            for option in switch_options
        },
    }
    reversed_node_ids = (preserved_options or {}).get(CONF_REVERSED_DREAM_CURTAIN_NODE_IDS, [])
    if isinstance(reversed_node_ids, list) and reversed_node_ids:
        options[CONF_REVERSED_DREAM_CURTAIN_NODE_IDS] = sorted({str(node_id) for node_id in reversed_node_ids})
    return options


def _room_options(rooms: list[Mapping[str, Any]] | Any) -> list[selector.SelectOptionDict]:
    options: list[selector.SelectOptionDict] = []
    for room in rooms:
        room_id = room.get("id")
        if isinstance(room_id, bool) or not isinstance(room_id, (str, int)):
            continue
        name = room.get("name", room.get("n"))
        label = name if isinstance(name, str) and name else str(room_id)
        options.append({"value": str(room_id), "label": label})
    return sorted(options, key=lambda item: item["label"])


def _selected_room_options(room_ids: list[str] | Any) -> list[selector.SelectOptionDict]:
    return [{"value": str(room_id), "label": str(room_id)} for room_id in room_ids]


def _switch_options(
    nodes: list[Node] | Any,
    *,
    client: YeelightProClient | None = None,
) -> list[selector.SelectOptionDict]:
    raw_items: list[tuple[Node, str]] = []
    name_counts: dict[str, int] = {}
    for node in nodes:
        if not isinstance(node, Node) or not has_switch_mode(node):
            continue
        node_id = node_key(node.id)
        base = node.name if isinstance(node.name, str) and node.name else node_id
        raw_items.append((node, base))
        name_counts[base] = name_counts.get(base, 0) + 1

    options: list[selector.SelectOptionDict] = []
    for node, base in raw_items:
        node_id = node_key(node.id)
        label = base
        if name_counts[base] > 1:
            room_id = client.room_id_for_node(node) if client is not None else node.room_id
            room_name = client.room_name(room_id) if client is not None else None
            label = f"{room_name} - {base}" if room_name else f"{base} ({node_id})"
        options.append({"value": node_id, "label": label})
    return sorted(options, key=lambda item: item["label"])


def _selected_switch_options(switch_modes: Mapping[str, str] | Any) -> list[selector.SelectOptionDict]:
    if not isinstance(switch_modes, Mapping):
        return []
    return sorted(
        [{"value": str(node_id), "label": str(node_id)} for node_id in switch_modes],
        key=lambda item: item["label"],
    )


def _wireless_switch_node_ids(
    switch_modes: Mapping[str, str] | Any,
    switch_options: list[selector.SelectOptionDict],
) -> list[str]:
    if not isinstance(switch_modes, Mapping):
        return []
    allowed = {str(option["value"]) for option in switch_options}
    return sorted(
        str(node_id)
        for node_id, mode in switch_modes.items()
        if str(mode) == SWITCH_MODE_WIRELESS and str(node_id) in allowed
    )


def _selected_or_all_room_ids(room_ids: list[str] | Any, room_options: list[selector.SelectOptionDict]) -> list[str]:
    selected = [str(room_id) for room_id in room_ids]
    return selected if selected else [str(option["value"]) for option in room_options]
