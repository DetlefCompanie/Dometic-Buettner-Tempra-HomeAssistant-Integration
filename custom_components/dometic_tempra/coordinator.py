"""Push coordinator bridging the BLE stream into Home Assistant."""

from __future__ import annotations

import logging

from homeassistant.components import bluetooth
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator

from .const import DOMAIN
from .tempra_ble.device import TempraBleDevice

_LOGGER = logging.getLogger(__name__)

type TempraConfigEntry = ConfigEntry[TempraCoordinator]


class TempraCoordinator(DataUpdateCoordinator[None]):
    """Owns one BLE connection to the battery bus and pushes updates.

    A single connection relays every battery on the N-BUS, so this one
    coordinator drives the entities of every battery node plus the bank. There
    is no polling interval: after the handshake the bus streams continuously
    and updates are pushed in from the notify callback.
    """

    config_entry: TempraConfigEntry

    def __init__(
        self,
        hass: HomeAssistant,
        entry: TempraConfigEntry,
        device: TempraBleDevice,
    ) -> None:
        """Initialise the coordinator."""
        super().__init__(
            hass,
            _LOGGER,
            config_entry=entry,
            name=f"{DOMAIN} {device.name}",
            update_interval=None,
        )
        self.device = device
        self._unsubscribers: list[CALLBACK_TYPE] = []
        self._issue_id = f"ble_module_stuck_{entry.entry_id}"
        self._stuck_reported = False

    @property
    def available(self) -> bool:
        """Whether any battery on the bus has a recent reading."""
        return self.device.available

    async def async_start(self) -> None:
        """Begin connecting and watch for advertisements."""
        self._unsubscribers.append(self.device.add_listener(self._handle_state))
        self._unsubscribers.append(
            bluetooth.async_register_callback(
                self.hass,
                self._handle_advertisement,
                {"address": self.device.address, "connectable": True},
                bluetooth.BluetoothScanningMode.ACTIVE,
            )
        )
        await self.device.async_start()

    async def async_stop(self) -> None:
        """Tear everything down."""
        while self._unsubscribers:
            self._unsubscribers.pop()()
        await self.device.async_stop()
        ir.async_delete_issue(self.hass, DOMAIN, self._issue_id)

    @callback
    def _handle_state(self) -> None:
        """Publish an update pushed from the BLE layer."""
        self._update_stuck_issue()
        self.async_set_updated_data(None)

    @callback
    def _update_stuck_issue(self) -> None:
        """Raise a Repairs issue while the BLE module is stuck, then drop it.

        Only a power cycle of the battery helps, which Home Assistant cannot
        do, so the owner has to be told in plain words what to do.
        """
        stuck = self.device.ble_module_stuck
        if stuck == self._stuck_reported:
            return
        self._stuck_reported = stuck
        if stuck:
            ir.async_create_issue(
                self.hass,
                DOMAIN,
                self._issue_id,
                is_fixable=False,
                severity=ir.IssueSeverity.ERROR,
                translation_key="ble_module_stuck",
                translation_placeholders={"name": self.device.name},
            )
        else:
            ir.async_delete_issue(self.hass, DOMAIN, self._issue_id)

    @callback
    def _handle_advertisement(
        self,
        service_info: bluetooth.BluetoothServiceInfoBleak,
        change: bluetooth.BluetoothChange,
    ) -> None:
        """Adopt the freshest BLEDevice for the next connection attempt.

        Advertisements deliberately do not trigger a reconnect: the battery
        keeps advertising while it refuses connections, and reacting to that
        is what used to turn a blip into a reconnect storm.
        """
        self.device.set_ble_device(service_info.device)
