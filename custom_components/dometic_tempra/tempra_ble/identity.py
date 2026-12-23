"""Parsing of battery identity from advertised names and Bluetooth addresses.

Pure helpers with no third-party imports, so they stay unit testable without
bleak or Home Assistant.
"""

from __future__ import annotations

import re

#: ``KAA_502048_TLB150`` -> serial ``502048``, model ``TLB150``;
#: ``KAE_400100_TLB100`` -> serial ``400100``, model ``TLB100``.
_NAME_RE = re.compile(
    r"^KA[A-Z]_(?P<serial>[^_]+)_(?P<model>TLB1\d\d)$", re.IGNORECASE
)
#: Rated capacities of the Tempra models, in Ah.
_MODEL_BY_CAPACITY = {100: "TLB100", 120: "TLB120", 150: "TLB150"}

_NON_HEX_RE = re.compile(r"[^0-9A-Fa-f]")
_MAC_RE = re.compile(r"^[0-9A-F]{12}$")


def serial_from_name(name: str | None) -> str | None:
    """Extract the serial number from an advertised local name."""
    if not name:
        return None
    match = _NAME_RE.match(name.strip())
    return match.group("serial") if match else None


def model_from_name(name: str | None) -> str | None:
    """Extract the model (``TLB100``, ``TLB150``, ...) from an advertised name."""
    if not name:
        return None
    match = _NAME_RE.match(name.strip())
    return match.group("model").upper() if match else None


def model_from_capacity(capacity_ah: int | None) -> str | None:
    """Model of a battery by the rated capacity it reports, if known."""
    return _MODEL_BY_CAPACITY.get(capacity_ah) if capacity_ah else None


def normalize_address(value: str | None) -> str | None:
    """Normalise a hand-typed Bluetooth address to ``AA:BB:CC:DD:EE:FF``.

    Accepts the separators people actually paste -- colons, dashes, spaces, or
    nothing at all. Returns ``None`` when the input is not a MAC address, which
    the config flow turns into a form error rather than a broken entry.
    """
    if not value:
        return None
    cleaned = _NON_HEX_RE.sub("", value).upper()
    if not _MAC_RE.match(cleaned):
        return None
    return ":".join(cleaned[index : index + 2] for index in range(0, 12, 2))
