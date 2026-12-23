"""Constants for the Dometic Büttner Tempra integration."""

from __future__ import annotations

from typing import Final

from homeassistant.const import Platform

DOMAIN: Final = "dometic_tempra"

MANUFACTURER: Final = "Dometic / Büttner Elektronik"
#: Fallback when neither the advertised name nor the capacity tells the model.
MODEL: Final = "Tempra"

CONF_AUTH_TOKEN: Final = "auth_token"

PLATFORMS: Final = [Platform.BINARY_SENSOR, Platform.SENSOR]
