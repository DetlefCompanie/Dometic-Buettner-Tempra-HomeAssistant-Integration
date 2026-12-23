"""Binary sensor platform for the Dometic Büttner Tempra integration."""

from __future__ import annotations

from homeassistant.components.binary_sensor import (
    BinarySensorDeviceClass,
    BinarySensorEntity,
)
from homeassistant.const import EntityCategory
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback

from .const import DOMAIN, MANUFACTURER
from .coordinator import TempraConfigEntry, TempraCoordinator
from .entity import BANK_IDENTIFIER


async def async_setup_entry(
    hass: HomeAssistant,
    entry: TempraConfigEntry,
    async_add_entities: AddConfigEntryEntitiesCallback,
) -> None:
    """Set up the BLE module problem sensor."""
    async_add_entities([TempraBleStuckSensor(entry.runtime_data)])


class TempraBleStuckSensor(BinarySensorEntity):
    """On while the battery's BLE module is wedged and needs a power cycle.

    It stays available while the battery data is gone -- that is exactly
    when it matters -- so automations can tell the owner what to do.
    """

    _attr_has_entity_name = True
    _attr_should_poll = False
    _attr_translation_key = "ble_module_stuck"
    _attr_device_class = BinarySensorDeviceClass.PROBLEM
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(self, coordinator: TempraCoordinator) -> None:
        """Initialise the sensor on the bank device."""
        self._coordinator = coordinator
        self._attr_unique_id = f"{DOMAIN}_{coordinator.device.address}_ble_module_stuck"
        self._attr_device_info = DeviceInfo(
            identifiers={BANK_IDENTIFIER},
            manufacturer=MANUFACTURER,
            name="Tempra battery bank",
        )

    async def async_added_to_hass(self) -> None:
        """Follow the shared coordinator."""
        self.async_on_remove(self._coordinator.async_add_listener(self._handle_update))

    @callback
    def _handle_update(self) -> None:
        self.async_write_ha_state()

    @property
    def is_on(self) -> bool:
        """Whether the BLE module looks stuck."""
        return self._coordinator.device.ble_module_stuck
