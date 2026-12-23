"""Unit tests for name and address parsing."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "custom_components" / "dometic_tempra"),
)

from tempra_ble.const import LOCAL_NAME_PATTERN  # noqa: E402
from tempra_ble.identity import (  # noqa: E402
    model_from_capacity,
    model_from_name,
    normalize_address,
    serial_from_name,
)


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("KAA_502048_TLB150", "502048"),
        ("KAA_502269_TLB150", "502269"),
        ("  KAA_502048_TLB150  ", "502048"),
        ("kaa_502048_tlb150", "502048"),
        ("KAE_400100_TLB100", "400100"),
        ("KAA_502048_TLB100", "502048"),
        ("KAA_502048_TLB200", None),
        ("XYZ_502048_TLB150", None),
        ("SomethingElse", None),
        (None, None),
        ("", None),
    ],
)
def test_serial_from_name(name: str | None, expected: str | None) -> None:
    """Serial numbers come out of the advertised local name."""
    assert serial_from_name(name) == expected


@pytest.mark.parametrize(
    "value",
    [
        "10:23:81:8B:13:AD",
        "10:23:81:8b:13:ad",
        "10-23-81-8B-13-AD",
        "1023818B13AD",
        "10 23 81 8b 13 ad",
        " 10:23:81:8B:13:AD ",
    ],
)
def test_normalize_address_accepts_what_people_paste(value: str) -> None:
    """Separators vary; the stored address must not."""
    assert normalize_address(value) == "10:23:81:8B:13:AD"


@pytest.mark.parametrize(
    "value",
    [
        None,
        "",
        "not an address",
        "10:23:81:8B:13",  # too short
        "10:23:81:8B:13:AD:EF",  # too long
        "10:23:81:8B:13:AZ",  # Z is not hex
        "550e8400-e29b-41d4-a716-446655440000",  # CoreBluetooth UUID
    ],
)
def test_normalize_address_rejects_the_rest(value: str | None) -> None:
    """Anything that is not a MAC becomes a form error, not a broken entry."""
    assert normalize_address(value) is None


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("KAE_400100_TLB100", "TLB100"),
        ("KAA_502048_TLB150", "TLB150"),
        ("kae_400100_tlb100", "TLB100"),
        ("Tempra Akku 1", None),
        (None, None),
    ],
)
def test_model_from_name(name: str | None, expected: str | None) -> None:
    """The model is the last part of the advertised name."""
    assert model_from_name(name) == expected


def test_model_from_capacity() -> None:
    """A relayed battery's model follows from its rated capacity."""
    assert model_from_capacity(100) == "TLB100"
    assert model_from_capacity(150) == "TLB150"
    assert model_from_capacity(None) is None
    assert model_from_capacity(42) is None


@pytest.mark.parametrize(
    ("name", "matches"),
    [
        ("KAE_400100_TLB100", True),
        ("KAA_502048_TLB150", True),
        ("KAA_502048_TLB120", True),
        ("SomethingElse", False),
    ],
)
def test_discovery_pattern(name: str, matches: bool) -> None:
    """Both known models are offered in the config flow."""
    from fnmatch import fnmatch

    assert fnmatch(name, LOCAL_NAME_PATTERN) is matches
