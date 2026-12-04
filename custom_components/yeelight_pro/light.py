from __future__ import annotations

from typing import Any

from homeassistant.components.light import (
    ATTR_BRIGHTNESS,
    ATTR_COLOR_TEMP_KELVIN,
    ATTR_FLASH,
    ATTR_RGB_COLOR,
    ATTR_TRANSITION,
    FLASH_LONG,
    FLASH_SHORT,
    ColorMode,
    LightEntity,
    LightEntityFeature,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .const import DEFAULT_LIGHT_TRANSITION
from .coordinator import YeelightProCoordinator
from .entity import YeelightProEntity, async_call_gateway, async_set_props
from .helpers import int_param, light_device_type
from .platform import async_add_dynamic_entities
from .protocol import BlinkType, DeviceType, color_temp_kelvin_range

# The gateway set_prop batcher owns write ordering and conflict splitting.
# Let Home Assistant fan out multi-entity light service calls concurrently so
# close-together writes can be batched into one gateway_set.prop request.
PARALLEL_UPDATES = 0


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
        lambda node: [YeelightProLight(coordinator, node)] if light_device_type(node) is not None else [],
        "light",
    )


class YeelightProLight(YeelightProEntity, LightEntity):
    def __init__(self, coordinator: YeelightProCoordinator, node: Any) -> None:
        super().__init__(coordinator, node, "light")
        self._attr_name = None
        min_color_temp_kelvin, max_color_temp_kelvin = color_temp_kelvin_range(node.product_id)
        self._attr_min_color_temp_kelvin = min_color_temp_kelvin
        self._attr_max_color_temp_kelvin = max_color_temp_kelvin
        self._attr_supported_features = LightEntityFeature.TRANSITION | LightEntityFeature.FLASH

    @property
    def supported_color_modes(self) -> set[ColorMode]:
        node = self.node
        if node is None:
            return {ColorMode.ONOFF}
        item = light_device_type(node)
        if item == DeviceType.LIGHT_COLOR:
            return {ColorMode.RGB, ColorMode.COLOR_TEMP}
        if item in {DeviceType.LIGHT_TEMPERATURE, DeviceType.LAMP_DFT}:
            return {ColorMode.COLOR_TEMP}
        if item == DeviceType.LIGHT_BRIGHTNESS:
            return {ColorMode.BRIGHTNESS}
        return {ColorMode.ONOFF}

    @property
    def color_mode(self) -> ColorMode | None:
        modes = self.supported_color_modes
        if ColorMode.RGB in modes and ColorMode.COLOR_TEMP in modes:
            # Dual-mode lights report both ct and c in params; m=1 selects color_temp and m=2 selects rgb.
            mode = int_param(self.node, "m")
            if mode == 1:
                return ColorMode.COLOR_TEMP
            if mode == 2:
                return ColorMode.RGB
            node = self.node
            if node is not None and "ct" in node.params and "c" not in node.params:
                return ColorMode.COLOR_TEMP
            return ColorMode.RGB
        if ColorMode.RGB in modes:
            return ColorMode.RGB
        if ColorMode.COLOR_TEMP in modes:
            return ColorMode.COLOR_TEMP
        if ColorMode.BRIGHTNESS in modes:
            return ColorMode.BRIGHTNESS
        return ColorMode.ONOFF

    @property
    def is_on(self) -> bool | None:
        node = self.node
        if node is None:
            return None
        value = node.params.get("p")
        if isinstance(value, bool):
            return value
        if isinstance(value, int):
            return bool(value)
        return None

    @property
    def brightness(self) -> int | None:
        level = int_param(self.node, "l")
        return None if level is None else round(level * 255 / 100)

    @property
    def color_temp_kelvin(self) -> int | None:
        return int_param(self.node, "ct")

    @property
    def rgb_color(self) -> tuple[int, int, int] | None:
        value = int_param(self.node, "c")
        if value is None:
            return None
        return ((value >> 16) & 0xFF, (value >> 8) & 0xFF, value & 0xFF)

    async def async_turn_on(self, **kwargs: Any) -> None:
        node = self.require_node()
        brightness = kwargs.get(ATTR_BRIGHTNESS)
        brightness_percent = None if brightness is None else max(1, min(100, round(brightness * 100 / 255)))
        color_temperature = kwargs.get(ATTR_COLOR_TEMP_KELVIN)
        rgb_color = kwargs.get(ATTR_RGB_COLOR)
        color = None if rgb_color is None else _rgb_to_int(rgb_color)
        flash = kwargs.get(ATTR_FLASH)
        if flash is not None:
            await async_call_gateway(
                self.coordinator.client.blink(
                    node.id,
                    nt=node.nt,
                    blink_type=_flash_to_blink_type(flash),
                )
            )
            return
        has_implicit_on_target = brightness_percent is not None or color_temperature is not None
        props: dict[str, Any] = {}
        if not has_implicit_on_target:
            props["p"] = True
        if brightness_percent is not None:
            props["l"] = brightness_percent
        if color_temperature is not None:
            props["ct"] = color_temperature
        if color is not None:
            props["c"] = color
        await async_set_props(
            self.coordinator,
            node,
            props,
            duration=_transition_to_duration(kwargs.get(ATTR_TRANSITION, self.coordinator.default_light_transition)),
        )

    async def async_turn_off(self, **kwargs: Any) -> None:
        node = self.require_node()
        await async_set_props(
            self.coordinator,
            node,
            {"p": False},
            duration=_transition_to_duration(kwargs.get(ATTR_TRANSITION, self.coordinator.default_light_transition)),
        )


def _rgb_to_int(rgb_color: tuple[int, int, int]) -> int:
    red, green, blue = rgb_color
    return (red << 16) + (green << 8) + blue


def _transition_to_duration(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        value = DEFAULT_LIGHT_TRANSITION
    return max(0, min(3_600_000, round(value * 1000)))


def _flash_to_blink_type(value: object) -> BlinkType:
    if value == FLASH_LONG:
        return BlinkType.SMOOTH
    if value == FLASH_SHORT:
        return BlinkType.URGENT
    return BlinkType.NOTIFY
