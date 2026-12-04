from __future__ import annotations

import dataclasses
import logging
from collections.abc import Awaitable, Mapping
from typing import Any, TypeVar

from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers.entity import DeviceInfo
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .const import DOMAIN
from .coordinator import YeelightProCoordinator
from .helpers import node_unique_id
from .protocol import ConnectionClosed, Node, ProtocolError, RequestTimeout, YeelightProError

_LOGGER = logging.getLogger(__name__)
_SUPPORTS_VIA_DEVICE_ID = "via_device_id" in getattr(DeviceInfo, "__annotations__", {}) or (
    dataclasses.is_dataclass(DeviceInfo)
    and any(field.name == "via_device_id" for field in dataclasses.fields(DeviceInfo))
)


class YeelightProEntity(CoordinatorEntity[YeelightProCoordinator]):
    _attr_has_entity_name = True

    def __init__(self, coordinator: YeelightProCoordinator, node: Node, suffix: str) -> None:
        super().__init__(coordinator)
        self._node_id = node.id
        self._suffix = suffix
        self._attr_unique_id = node_unique_id(coordinator.gateway_id, node.id, suffix)

    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        self.async_on_remove(self.coordinator.add_node_listener(self._node_id, self._handle_coordinator_update))

    @property
    def node(self) -> Node | None:
        return self.coordinator.node(self._node_id)

    @property
    def available(self) -> bool:
        node = self.node
        return super().available and node is not None and node.online is not False

    @property
    def device_info(self) -> DeviceInfo:
        node = self.node
        name = node.name if node is not None and node.name else f"Yeelight Pro {self._node_id}"
        info: dict[str, Any] = {
            "identifiers": {self.coordinator.node_identifier(self._node_id)},
            "manufacturer": "Yeelight",
            "hw_version": None,
            "model": self.coordinator.device_model_name(node) if node is not None else None,
            "model_id": None,
            "name": name,
            "serial_number": str(self._node_id),
        }
        if _SUPPORTS_VIA_DEVICE_ID and self.coordinator.gateway_device_id is not None:
            info["via_device_id"] = self.coordinator.gateway_device_id
        else:
            info["via_device"] = self.coordinator.gateway_identifier()
        return DeviceInfo(**info)

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        node = self.node
        if node is None:
            return {}
        return {
            "node_id": str(node.id),
            "node_type": node.nt,
            "device_type": node.type,
            "property_type": node.property_type,
        }

    def require_node(self) -> Node:
        return require_online_node(self.node, self._node_id)


_T = TypeVar("_T")


class ActionError(HomeAssistantError):
    """Base Home Assistant action error for Yeelight Pro service calls."""


class GatewayUnavailableError(ActionError):
    """The gateway connection is not currently available."""


class NodeUnavailableError(ActionError):
    """The target node is not currently available."""


class GatewayTimeoutError(ActionError):
    """The gateway did not answer an RPC request before timeout."""


class ProtocolActionError(ActionError):
    """The gateway returned data that did not match the expected protocol."""


class UnknownActionError(ActionError):
    """A gateway action failed for an unclassified client error."""


class InvalidCommandError(ServiceValidationError):
    """The requested command is invalid for the target device."""


def require_online_node(node: Node | None, node_id: str | int) -> Node:
    if node is not None and node.online is not False:
        return node
    raise NodeUnavailableError(
        translation_domain=DOMAIN,
        translation_key="node_unavailable",
        translation_placeholders={"node_id": str(node_id)},
    )


async def async_call_gateway(action: Awaitable[_T]) -> _T:
    try:
        return await action
    except ValueError as exc:
        raise InvalidCommandError(
            translation_domain=DOMAIN,
            translation_key="invalid_gateway_command",
            translation_placeholders={"error": str(exc)},
        ) from exc
    except RequestTimeout as exc:
        raise GatewayTimeoutError(
            translation_domain=DOMAIN,
            translation_key="gateway_request_timeout",
        ) from exc
    except ConnectionClosed as exc:
        raise GatewayUnavailableError(
            translation_domain=DOMAIN,
            translation_key="gateway_unavailable",
        ) from exc
    except ProtocolError as exc:
        raise ProtocolActionError(
            translation_domain=DOMAIN,
            translation_key="gateway_protocol_error",
        ) from exc
    except YeelightProError as exc:
        raise UnknownActionError(
            translation_domain=DOMAIN,
            translation_key="gateway_action_failed",
        ) from exc


async def async_set_props(
    coordinator: YeelightProCoordinator,
    node: Node,
    props: Mapping[str, Any],
    *,
    duration: int | None = None,
) -> dict[str, Any]:
    _LOGGER.debug(
        "Yeelight Pro HA service set props: node_id=%s nt=%s props=%s duration=%s",
        node.id,
        node.nt,
        dict(props),
        duration,
    )
    return await async_call_gateway(
        coordinator.client.set_node_props(
            node.id,
            props,
            nt=node.nt,
            duration=duration,
        )
    )
