from __future__ import annotations

from enum import IntEnum, StrEnum

DEFAULT_VERSION = "1.0"
DEFAULT_MESH_NODE_TYPE = 2
MESH_GROUP_NODE_TYPE = 4

GATEWAY_DISCOVERY_PORT = 1982
GATEWAY_CONTROL_PORT = 65443
GATEWAY_DISCOVERY_PAYLOAD = b"YEELIGHT_GATEWAY_CONTROL_DISCOVER"
DEFAULT_LIGHT_BATCH_DELAY_STEP_MS = 75

MIN_COLOR_TEMP_KELVIN = 2700
MAX_COLOR_TEMP_KELVIN = 6500
COLOR_TEMP_KELVIN_BY_PRODUCT_ID = {
    198672: (1600, 8000),
}

SWITCH_MORE_KEYS = ("1-sp", "2-sp", "3-sp", "4-sp", "5-sp", "6-sp")
SWITCH_DOUBLE_KEYS = ("1-p", "2-p")

PANEL_EVENT_VALUES = ("panel.click", "panel.hold", "panel.release")
KNOB_EVENT_VALUES = ("knob.spin",)
MOTION_EVENT_VALUES = ("motion.true", "motion.false")

LIGHT_IMPLICIT_ON_PROPERTIES = frozenset({"l", "ct", "c", "angle"})
LIGHT_SET_PROPERTIES = LIGHT_IMPLICIT_ON_PROPERTIES | {"p"}


class GatewayMethod(StrEnum):
    GET_TOPOLOGY = "gateway_get.topology"
    GET_NODE = "gateway_get.node"
    GET_GROUP = "gateway_get.group"
    GET_ROOM = "gateway_get.room"
    GET_SCENE = "gateway_get.scene"
    SET_PROP = "gateway_set.prop"
    SET_EVENT = "gateway_set.event"
    POST_PROP = "gateway_post.prop"
    POST_TOPOLOGY = "gateway_post.topology"
    POST_EVENT = "gateway_post.event"


class NodeType(IntEnum):
    ROOM = 1
    MESH_SUBDEVICE = 2
    CUSTOM_GROUP = 3
    MESH_GROUP = 4
    HOUSE = 5
    SCENE = 6


class DeviceType(IntEnum):
    LIGHT_SWITCHABLE = 1
    LIGHT_BRIGHTNESS = 2
    LIGHT_TEMPERATURE = 3
    LIGHT_COLOR = 4
    MOTOR_CURTAIN = 6
    SWITCH_DOUBLE = 7
    AIR_CONDITION_VRF = 10
    SWITCH_MORE = 13
    LAMP_DFT = 14
    AIR_CONDITION = 15
    DREAM_CURTAIN = 22
    CONTROL_PANEL = 128
    SENSOR_PERSON = 129
    SENSOR_DOOR = 130
    KNOB = 132
    SENSOR_HUMAN_LIGHT = 134
    SENSOR_BRIGHTNESS = 135
    SENSOR_HUMITURE = 136
    KNOB_EXT = 137
    SENSOR_MERRYTEK = 138
    BATH_HEATER = 2049
    SENSOR_TOF = 2052


class MotorAction(StrEnum):
    PAUSE = "pause"
    TOGGLE = "toggle"
    CONTINUE = "continue"
    AUTO = "auto"
    OPEN_OR_PAUSE = "openOrPause"
    CLOSE_OR_PAUSE = "closeOrPause"


class BlinkType(StrEnum):
    SMOOTH = "smooth"
    NOTIFY = "notify"
    URGENT = "urgent"


def color_temp_kelvin_range(product_id: int | None) -> tuple[int, int]:
    return COLOR_TEMP_KELVIN_BY_PRODUCT_ID.get(
        product_id if product_id is not None else -1,
        (MIN_COLOR_TEMP_KELVIN, MAX_COLOR_TEMP_KELVIN),
    )


def angle_to_slat_position(angle: int) -> int:
    return max(0, min(100, round(angle * 100 / 180)))


def slat_position_to_angle(position: int) -> int:
    return max(0, min(180, round(position * 180 / 100)))
