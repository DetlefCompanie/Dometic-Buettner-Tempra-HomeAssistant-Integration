"""Shared entity base for the Dometic Büttner Tempra integration."""

from __future__ import annotations

from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .const import DOMAIN, MANUFACTURER, MODEL
from .coordinator import TempraCoordinator
from .tempra_ble import model_from_capacity, model_from_name

BANK_IDENTIFIER = (DOMAIN, "bank")


class TempraEntity(CoordinatorEntity[TempraCoordinator]):
    """Base entity tied to one battery on the bus."""

    _attr_has_entity_name = True

    def __init__(self, coordinator: TempraCoordinator, node: int) -> None:
        """Initialise the entity for one battery node."""
        super().__init__(coordinator)
        self._node = node
        self._device_identifier = _battery_identifier(coordinator, node)

    @property
    def device_info(self) -> DeviceInfo:
        """Device of this battery, named by its current position on the bus.

        No via_device here: passing it through DeviceInfo is deprecated and
        stops working in Home Assistant 2027.8. The battery is linked to the
        bank in the device registry instead, once both devices exist.
        """
        return DeviceInfo(
            identifiers={self._device_identifier},
            manufacturer=MANUFACTURER,
            model=_battery_model(self.coordinator, self._node),
            name=_battery_name(self.coordinator, self._node),
        )

    async def async_added_to_hass(self) -> None:
        """Register the entity, then tidy the battery devices in the registry.

        Batteries are numbered by bus address, but they announce themselves in
        whatever order the bus delivers. A battery seen first is briefly
        "Batterie 1" until a lower address turns up; renumber every battery
        device whenever one is added so the names settle on the stable order.
        """
        await super().async_added_to_hass()
        coordinator = self.coordinator
        registry = dr.async_get(self.hass)
        # Look among this entry's own devices: async_get_device by identifier
        # is deprecated as identifiers are no longer unique across entries.
        devices = dr.async_entries_for_config_entry(
            registry, coordinator.config_entry.entry_id
        )
        bank = next((d for d in devices if BANK_IDENTIFIER in d.identifiers), None)
        for node in coordinator.device.battery_nodes:
            identifier = _battery_identifier(coordinator, node)
            battery = next((d for d in devices if identifier in d.identifiers), None)
            if battery is None:
                continue
            changes: dict = {}
            name = _battery_name(coordinator, node)
            if battery.name != name:
                changes["name"] = name
            model = _battery_model(coordinator, node)
            if battery.model != model:
                changes["model"] = model
            if bank is not None and battery.via_device_id != bank.id:
                changes["via_device_id"] = bank.id
            if changes:
                registry.async_update_device(battery.id, **changes)

    @property
    def _state(self):
        """Current state of this battery node, if seen."""
        return self.coordinator.device.state(self._node)

    @property
    def available(self) -> bool:
        """Only report values while this battery's stream is alive."""
        return super().available and self.coordinator.device.node_available(self._node)


def _battery_identifier(coordinator: TempraCoordinator, node: int) -> tuple[str, str]:
    """Device registry identifier of one battery node."""
    return (DOMAIN, f"{coordinator.device.address}_{node:02x}")


def _battery_model(coordinator: TempraCoordinator, node: int) -> str:
    """Model of one battery: by its rated capacity, else by the master's name.

    Only the bus master advertises; a relayed sibling can be a different
    size, so its own capacity reading is the better source once it is in.
    """
    state = coordinator.device.state(node)
    model = model_from_capacity(state.capacity_ah if state else None)
    model = model or model_from_name(coordinator.device.advertised_name)
    return f"Tempra {model}" if model else MODEL


def _battery_name(coordinator: TempraCoordinator, node: int) -> str:
    """Name of one battery: its 1-based position by bus address."""
    index = coordinator.device.battery_index(node)
    return f"Tempra Batterie {index}" if index else coordinator.device.name
