"""Shared entity base for the Dometic Büttner Tempra integration."""

from __future__ import annotations

from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .const import DOMAIN, MANUFACTURER, MODEL
from .coordinator import TempraCoordinator

BANK_IDENTIFIER = (DOMAIN, "bank")


class TempraEntity(CoordinatorEntity[TempraCoordinator]):
    """Base entity tied to one battery on the bus."""

    _attr_has_entity_name = True

    def __init__(self, coordinator: TempraCoordinator, node: int) -> None:
        """Initialise the entity for one battery node."""
        super().__init__(coordinator)
        self._node = node
        address = coordinator.device.address
        index = coordinator.device.battery_index(node)
        self._device_identifier = (DOMAIN, f"{address}_{node:02x}")
        # No via_device here: passing it through DeviceInfo is deprecated and
        # stops working in Home Assistant 2027.8. The battery is linked to the
        # bank in the device registry instead, once both devices exist.
        self._attr_device_info = DeviceInfo(
            identifiers={self._device_identifier},
            manufacturer=MANUFACTURER,
            model=MODEL,
            name=f"Tempra Batterie {index}" if index else coordinator.device.name,
        )

    async def async_added_to_hass(self) -> None:
        """Register the entity, then hang its battery under the bank device."""
        await super().async_added_to_hass()
        registry = dr.async_get(self.hass)
        # Look among this entry's own devices: async_get_device by identifier
        # is deprecated as identifiers are no longer unique across entries.
        devices = dr.async_entries_for_config_entry(
            registry, self.coordinator.config_entry.entry_id
        )
        bank = next((d for d in devices if BANK_IDENTIFIER in d.identifiers), None)
        battery = next(
            (d for d in devices if self._device_identifier in d.identifiers), None
        )
        if bank is None or battery is None or battery.via_device_id == bank.id:
            return
        registry.async_update_device(battery.id, via_device_id=bank.id)

    @property
    def _state(self):
        """Current state of this battery node, if seen."""
        return self.coordinator.device.state(self._node)

    @property
    def available(self) -> bool:
        """Only report values while this battery's stream is alive."""
        return super().available and self.coordinator.device.node_available(self._node)
