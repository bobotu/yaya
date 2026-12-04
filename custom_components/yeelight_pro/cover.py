from __future__ import annotations

from typing import Any

from homeassistant.components.cover import (
    ATTR_POSITION,
    CoverDeviceClass,
    CoverEntity,
    CoverEntityFeature,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .coordinator import YeelightProCoordinator
from .entity import YeelightProEntity, async_call_gateway, async_set_props
from .helpers import int_param, is_cover_node
from .platform import async_add_dynamic_entities
from .protocol import MotorAction, has_curtain_position

PARALLEL_UPDATES = 1


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    coordinator: YeelightProCoordinator = entry.runtime_data
    async_add_dynamic_entities(
        entry,
        coordinator,
        async_add_entities,
        lambda node: [YeelightProCover(coordinator, node)] if is_cover_node(node) else [],
        "cover",
    )


class YeelightProCover(YeelightProEntity, CoverEntity):
    _attr_device_class = CoverDeviceClass.CURTAIN

    def __init__(self, coordinator: YeelightProCoordinator, node: Any) -> None:
        super().__init__(coordinator, node, "cover")
        self._attr_name = None

    @property
    def supported_features(self) -> CoverEntityFeature:
        features = CoverEntityFeature.OPEN | CoverEntityFeature.CLOSE | CoverEntityFeature.STOP
        node = self.node
        if node is None or has_curtain_position(node):
            features |= CoverEntityFeature.SET_POSITION
        return features

    @property
    def current_cover_position(self) -> int | None:
        node = self.node
        if node is None or not has_curtain_position(node):
            return None
        return int_param(node, "cp")

    # Gateways push tp on move, stream cp in transit, and push cp == tp on arrival or pause.
    @property
    def is_opening(self) -> bool | None:
        cp = self.current_cover_position
        tp = int_param(self.node, "tp")
        if cp is None or tp is None:
            return None
        return tp > cp

    @property
    def is_closing(self) -> bool | None:
        cp = self.current_cover_position
        tp = int_param(self.node, "tp")
        if cp is None or tp is None:
            return None
        return tp < cp

    @property
    def assumed_state(self) -> bool:
        node = self.node
        return node is not None and not has_curtain_position(node)

    @property
    def is_closed(self) -> bool | None:
        position = self.current_cover_position
        return None if position is None else position == 0

    async def async_open_cover(self, **kwargs: Any) -> None:
        node = self.require_node()
        await async_set_props(self.coordinator, node, {"tp": 100})

    async def async_close_cover(self, **kwargs: Any) -> None:
        node = self.require_node()
        await async_set_props(self.coordinator, node, {"tp": 0})

    async def async_stop_cover(self, **kwargs: Any) -> None:
        node = self.require_node()
        await async_call_gateway(self.coordinator.client.motor_adjust(node.id, MotorAction.PAUSE, nt=node.nt))

    async def async_set_cover_position(self, **kwargs: Any) -> None:
        node = self.require_node()
        position = int(kwargs[ATTR_POSITION])
        if not 0 <= position <= 100:
            await async_call_gateway(_raise_invalid(f"position must be between 0 and 100, got {position}"))
        await async_set_props(self.coordinator, node, {"tp": position})


async def _raise_invalid(message: str) -> None:
    raise ValueError(message)
