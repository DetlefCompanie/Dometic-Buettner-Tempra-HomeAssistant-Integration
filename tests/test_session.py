"""Session tests for the BLE connection manager, against a fake battery.

These need ``bleak`` and ``bleak-retry-connector`` (not Home Assistant); they
are skipped when those are not installed.
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("bleak")
pytest.importorskip("bleak_retry_connector")

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "custom_components" / "dometic_tempra"),
)

from tempra_ble import const, device as device_mod  # noqa: E402


class FakeBattery:
    """A Telit TIO peer that grants credits and answers the handshake."""

    def __init__(self) -> None:
        self.is_connected = True
        self.writes: list[tuple[str, bytes]] = []
        self.callbacks: dict[str, object] = {}
        self.stopped: list[str] = []
        self.disconnects = 0

    def _emit(self, uuid: str, data: bytes) -> None:
        sender = SimpleNamespace(uuid=uuid)
        asyncio.get_running_loop().call_soon(self.callbacks[uuid], sender, bytearray(data))

    async def start_notify(self, uuid, callback) -> None:
        self.callbacks[uuid] = callback

    async def stop_notify(self, uuid) -> None:
        self.stopped.append(uuid)

    async def write_gatt_char(self, uuid, data, response=False) -> None:
        self.writes.append((uuid, bytes(data)))
        if uuid == const.RX_CREDITS_CHAR_UUID:
            self._emit(const.TX_CREDITS_CHAR_UUID, bytes([0x8E]))
        elif data.startswith(b"APP+AEN"):
            self._emit(const.NOTIFY_CHAR_UUID, b"MST+AEN")
        elif data == b"APP+NET":
            self._emit(const.NOTIFY_CHAR_UUID, b"MST+NET=85CF")

    async def disconnect(self) -> None:
        self.disconnects += 1
        self.is_connected = False

    def commands(self) -> list[bytes]:
        return [d for u, d in self.writes if u == const.WRITE_CHAR_UUID]


def _make_device(monkeypatch, battery: FakeBattery, failed_attempts: int):
    async def fake_establish(_cls, _dev, _name, *, disconnected_callback, **_kw):
        # bleak-retry-connector fires the disconnected callback once per
        # failed attempt before the attempt that finally succeeds.
        for _ in range(failed_attempts):
            disconnected_callback(battery)
        return battery

    monkeypatch.setattr(device_mod, "establish_connection", fake_establish)
    ble = SimpleNamespace(address="48:02:AF:09:4B:88", name="KAE_400100_TLB100")
    return device_mod.TempraBleDevice(ble, radio=asyncio.Lock())


async def _run_session(dev, battery, after: float = 0.5):
    task = asyncio.create_task(dev._async_session())
    await asyncio.sleep(after)
    battery.is_connected = False
    dev._on_disconnected(battery)
    return await asyncio.wait_for(task, 5)


def test_stale_disconnects_do_not_abort_a_good_link(monkeypatch) -> None:
    """Failed connect attempts must not tear down the link that succeeded."""
    battery = FakeBattery()
    dev = _make_device(monkeypatch, battery, failed_attempts=50)
    asyncio.run(_run_session(dev, battery))
    assert battery.commands() == [
        f"APP+AEN={const.DEFAULT_AUTH_TOKEN}".encode(),
        b"APP+NET",
        b"APP+DAT",
        b"APP+RDN=1",
    ]


def test_keepalive_rearms_the_stream(monkeypatch) -> None:
    """While connected, APP+RDN=1 is re-sent regularly and APP+DAT occasionally.

    On real hardware the master stops streaming ~25 s after the handshake
    (ending with ``+++``) unless the realtime stream is re-armed, and the SoC
    register never arrives in that first burst.
    """
    monkeypatch.setattr(device_mod, "_KEEPALIVE_INTERVAL", 0.15)
    monkeypatch.setattr(device_mod, "_REDATA_INTERVAL", 0.6)
    monkeypatch.setattr(device_mod, "_STALL_TIMEOUT", 5.0)
    battery = FakeBattery()
    dev = _make_device(monkeypatch, battery, failed_attempts=0)

    async def scenario():
        task = asyncio.create_task(dev._async_session())
        for _ in range(15):
            await asyncio.sleep(0.1)
            if const.NOTIFY_CHAR_UUID in battery.callbacks:
                battery._emit(const.NOTIFY_CHAR_UUID, bytes.fromhex("2385cf0200000000"))
        battery.is_connected = False
        dev._on_disconnected(battery)
        await asyncio.wait_for(task, 5)

    asyncio.run(scenario())
    commands = battery.commands()
    assert commands.count(b"APP+RDN=1") >= 4
    assert 2 <= commands.count(b"APP+DAT") <= 4
    assert commands.count(f"APP+AEN={const.DEFAULT_AUTH_TOKEN}".encode()) == 1


def test_silent_stream_ends_the_session(monkeypatch) -> None:
    monkeypatch.setattr(device_mod, "_KEEPALIVE_INTERVAL", 0.1)
    monkeypatch.setattr(device_mod, "_STALL_TIMEOUT", 0.4)
    battery = FakeBattery()
    dev = _make_device(monkeypatch, battery, failed_attempts=0)
    healthy = asyncio.run(asyncio.wait_for(dev._async_session(), 5))
    assert healthy is False
    assert battery.commands().count(b"APP+RDN=1") >= 2  # handshake + keepalives


def test_credit_grant_matches_the_app(monkeypatch) -> None:
    battery = FakeBattery()
    dev = _make_device(monkeypatch, battery, failed_attempts=0)
    asyncio.run(_run_session(dev, battery, after=0.2))
    grants = [d for u, d in battery.writes if u == const.RX_CREDITS_CHAR_UUID]
    assert grants == [bytes([0xC8])]


def test_clean_disconnect_unsubscribes_first(monkeypatch) -> None:
    battery = FakeBattery()
    dev = _make_device(monkeypatch, battery, failed_attempts=0)

    async def scenario():
        task = asyncio.create_task(dev._async_session())
        await asyncio.sleep(0.2)
        await dev._async_disconnect()
        dev._on_disconnected(battery)
        await asyncio.wait_for(task, 5)

    asyncio.run(scenario())
    assert set(battery.stopped) == {
        const.NOTIFY_CHAR_UUID,
        const.TX_CREDITS_CHAR_UUID,
        const.TX_MTU_CHAR_UUID,
    }
    assert battery.disconnects == 1


def test_backoff_grows_after_failed_sessions(monkeypatch) -> None:
    delays: list[float] = []
    battery = FakeBattery()
    dev = _make_device(monkeypatch, battery, failed_attempts=0)

    async def failing_session():
        raise device_mod.BleakError("no slot")

    async def fake_backoff(delay):
        delays.append(delay)
        if len(delays) >= 6:
            dev._stopping = True

    monkeypatch.setattr(dev, "_async_session", failing_session)
    monkeypatch.setattr(dev, "_async_backoff", fake_backoff)
    asyncio.run(dev._run())
    assert delays == [30.0, 60.0, 120.0, 240.0, 480.0, 600.0]


def test_escape_ends_the_session_as_healthy(monkeypatch) -> None:
    """After +++ the master never streams again on that link: reconnect soon.

    A session that delivered battery data counts as healthy, so the next
    connection follows after the short reconnect delay instead of a growing
    backoff (which left the entities unavailable for 20+ minutes).
    """
    monkeypatch.setattr(device_mod, "_KEEPALIVE_INTERVAL", 0.1)
    monkeypatch.setattr(device_mod, "_ESCAPE_GRACE", 0.3)
    monkeypatch.setattr(device_mod, "_STALL_TIMEOUT", 5.0)
    battery = FakeBattery()
    dev = _make_device(monkeypatch, battery, failed_attempts=0)

    async def scenario():
        task = asyncio.create_task(dev._async_session())
        for _ in range(5):
            await asyncio.sleep(0.1)
            if const.NOTIFY_CHAR_UUID in battery.callbacks:
                battery._emit(const.NOTIFY_CHAR_UUID, bytes.fromhex("2385cf0200000000"))
        battery._emit(const.NOTIFY_CHAR_UUID, b"+++")
        battery._emit(const.NOTIFY_CHAR_UUID, b"+++")
        return await asyncio.wait_for(task, 3)

    assert asyncio.run(scenario()) is True


def test_frames_after_escape_keep_the_session(monkeypatch) -> None:
    """Frames that trail a +++ keep the session alive until they stop."""
    monkeypatch.setattr(device_mod, "_KEEPALIVE_INTERVAL", 0.1)
    monkeypatch.setattr(device_mod, "_ESCAPE_GRACE", 0.3)
    monkeypatch.setattr(device_mod, "_STALL_TIMEOUT", 5.0)
    battery = FakeBattery()
    dev = _make_device(monkeypatch, battery, failed_attempts=0)

    async def scenario():
        task = asyncio.create_task(dev._async_session())
        await asyncio.sleep(0.2)
        battery._emit(const.NOTIFY_CHAR_UUID, b"+++")
        for _ in range(8):
            await asyncio.sleep(0.1)
            battery._emit(const.NOTIFY_CHAR_UUID, bytes.fromhex("2385cf0200000000"))
        assert not task.done()
        return await asyncio.wait_for(task, 3)

    assert asyncio.run(scenario()) is True


class HangingBattery(FakeBattery):
    """A link that dies half-way: chosen GATT calls never return."""

    def __init__(self, hang_on: set[str]) -> None:
        super().__init__()
        self.hang_on = hang_on

    async def _hang(self) -> None:
        await asyncio.Event().wait()

    async def write_gatt_char(self, uuid, data, response=False) -> None:
        if "keepalive" in self.hang_on and data == b"APP+RDN=1" and self.commands():
            self.writes.append((uuid, bytes(data)))
            await self._hang()
        await super().write_gatt_char(uuid, data, response)

    async def disconnect(self) -> None:
        if "disconnect" in self.hang_on:
            self.disconnects += 1
            await self._hang()
        await super().disconnect()


def test_hung_write_ends_the_session(monkeypatch) -> None:
    """A GATT write that never returns must not freeze the connection loop.

    Seen 2026-12-06: the loop went silent for 1 h 45 min until a manual reload.
    """
    monkeypatch.setattr(device_mod, "_GATT_TIMEOUT", 0.2)
    monkeypatch.setattr(device_mod, "_KEEPALIVE_INTERVAL", 0.15)
    monkeypatch.setattr(device_mod, "_STALL_TIMEOUT", 30.0)
    battery = HangingBattery({"keepalive"})
    dev = _make_device(monkeypatch, battery, failed_attempts=0)

    async def scenario():
        task = asyncio.create_task(dev._async_session())
        await asyncio.sleep(0.2)
        battery._emit(const.NOTIFY_CHAR_UUID, bytes.fromhex("2385cf0200000000"))
        await asyncio.wait_for(task, 3)

    with pytest.raises(TimeoutError, match="timed out"):
        asyncio.run(scenario())


def test_hung_disconnect_does_not_block(monkeypatch) -> None:
    monkeypatch.setattr(device_mod, "_DISCONNECT_TIMEOUT", 0.2)
    battery = HangingBattery({"disconnect"})
    dev = _make_device(monkeypatch, battery, failed_attempts=0)

    async def scenario():
        dev._client = battery
        await asyncio.wait_for(dev._async_disconnect(), 2)

    asyncio.run(scenario())
    assert battery.disconnects == 1


def test_run_loop_survives_a_hung_session(monkeypatch) -> None:
    """After a timed-out session the loop backs off and tries again."""
    monkeypatch.setattr(device_mod, "_CONNECT_TIMEOUT", 0.2)
    attempts = 0

    async def hanging_establish(*_a, **_kw):
        nonlocal attempts
        attempts += 1
        await asyncio.Event().wait()

    monkeypatch.setattr(device_mod, "establish_connection", hanging_establish)
    ble = SimpleNamespace(address="48:02:AF:09:4B:88", name="KAE_400100_TLB100")
    dev = device_mod.TempraBleDevice(ble, radio=asyncio.Lock())
    delays: list[float] = []

    async def fake_backoff(delay):
        delays.append(delay)
        if len(delays) >= 2:
            dev._stopping = True

    monkeypatch.setattr(dev, "_async_backoff", fake_backoff)
    asyncio.run(asyncio.wait_for(dev._run(), 3))
    assert attempts == 2
    assert delays == [30.0, 60.0]


class OwnedBattery(FakeBattery):
    """A battery whose password belongs to another device (the Dometic app)."""

    def __init__(self, reset_works: bool = False) -> None:
        super().__init__()
        self.reset_works = reset_works
        self.owned = True

    async def write_gatt_char(self, uuid, data, response=False) -> None:
        if data == b"APP+RPA":
            self.writes.append((uuid, bytes(data)))
            if self.reset_works:
                self.owned = False
            self._emit(const.NOTIFY_CHAR_UUID, b"+++")
            return
        if data.startswith(b"APP+AEN") and self.owned:
            self.writes.append((uuid, bytes(data)))
            self._emit(const.NOTIFY_CHAR_UUID, b"MST+ANE")
            return
        await super().write_gatt_char(uuid, data, response)


def _fast_reset(monkeypatch) -> None:
    real_sleep = asyncio.sleep

    async def quick_sleep(delay, *a, **kw):
        await real_sleep(min(delay, 0.01), *a, **kw)

    monkeypatch.setattr(device_mod.asyncio, "sleep", quick_sleep)


def test_password_reset_only_once_per_start(monkeypatch) -> None:
    """A refused token triggers APP+RPA once, never again on later reconnects."""
    _fast_reset(monkeypatch)
    battery = OwnedBattery()
    dev = _make_device(monkeypatch, battery, failed_attempts=0)

    async def scenario():
        for _ in range(4):
            battery.is_connected = True
            assert await asyncio.wait_for(dev._async_session(), 5) is False
            await dev._async_disconnect()

    asyncio.run(scenario())
    assert battery.commands().count(b"APP+RPA") == 1
    assert battery.commands().count(f"APP+AEN={const.DEFAULT_AUTH_TOKEN}".encode()) == 5
    assert b"APP+NET" not in battery.commands()
    assert dev._denied


def test_refused_access_retries_slowly(monkeypatch) -> None:
    """While refused, the loop waits _DENIED_RETRY instead of the backoff."""
    battery = OwnedBattery()
    dev = _make_device(monkeypatch, battery, failed_attempts=0)
    delays: list[float] = []

    async def refused_session():
        dev._denied = True
        return False

    async def fake_backoff(delay):
        delays.append(delay)
        if len(delays) >= 3:
            dev._stopping = True

    monkeypatch.setattr(dev, "_async_session", refused_session)
    monkeypatch.setattr(dev, "_async_backoff", fake_backoff)
    asyncio.run(dev._run())
    assert delays == [device_mod._DENIED_RETRY] * 3


def test_successful_reset_claims_the_battery(monkeypatch) -> None:
    battery = OwnedBattery(reset_works=True)
    dev = _make_device(monkeypatch, battery, failed_attempts=0)

    async def scenario():
        task = asyncio.create_task(dev._async_session())
        await asyncio.sleep(1.5)  # past the 1 s pause after APP+RPA
        battery.is_connected = False
        dev._on_disconnected(battery)
        return await asyncio.wait_for(task, 5)

    asyncio.run(scenario())
    cmds = battery.commands()
    assert cmds.count(b"APP+RPA") == 1
    assert b"APP+NET" in cmds
    assert not dev._denied


def test_gaps_are_logged_once_without_debug(monkeypatch, caplog) -> None:
    """A run of failed sessions warns once at the start and once on recovery."""
    battery = FakeBattery()
    dev = _make_device(monkeypatch, battery, failed_attempts=0)
    outcomes = iter([True, False, False, False, True, True])

    async def session():
        healthy = next(outcomes)
        if not healthy:
            raise device_mod.BleakError("no slot")
        return True

    delays: list[float] = []

    async def fake_backoff(delay):
        delays.append(delay)
        if len(delays) >= 6:
            dev._stopping = True

    monkeypatch.setattr(dev, "_async_session", session)
    monkeypatch.setattr(dev, "_async_backoff", fake_backoff)
    caplog.set_level("WARNING")
    asyncio.run(dev._run())
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert len(warnings) == 2
    assert "no battery data (BLE error: no slot)" in warnings[0]
    assert "battery data again after 3 failed connection(s)" in warnings[1]
    assert delays[0] == device_mod._RECONNECT_DELAY == 540.0


class DeafOnceBattery(FakeBattery):
    """Ignores the first access request on every link, like the real master
    does now and then."""

    def __init__(self, ignore: int = 1) -> None:
        super().__init__()
        self.ignore = ignore
        self.seen = 0

    async def write_gatt_char(self, uuid, data, response=False) -> None:
        if data.startswith(b"APP+AEN"):
            self.seen += 1
            if self.seen <= self.ignore:
                self.writes.append((uuid, bytes(data)))
                return
        await super().write_gatt_char(uuid, data, response)


def test_unanswered_access_request_is_resent(monkeypatch, caplog) -> None:
    monkeypatch.setattr(device_mod, "_ACCESS_RESEND_AFTER", 0.1)
    battery = DeafOnceBattery(ignore=1)
    dev = _make_device(monkeypatch, battery, failed_attempts=0)
    caplog.set_level("WARNING")
    asyncio.run(_run_session(dev, battery))
    aen = f"APP+AEN={const.DEFAULT_AUTH_TOKEN}".encode()
    assert battery.commands()[:3] == [aen, aen, b"APP+NET"]
    assert any("only after sending it twice" in r.getMessage() for r in caplog.records)


def test_access_request_sent_at_most_twice(monkeypatch) -> None:
    monkeypatch.setattr(device_mod, "_ACCESS_RESEND_AFTER", 0.05)
    monkeypatch.setattr(device_mod, "HANDSHAKE_REPLY_TIMEOUT", 0.1)
    battery = DeafOnceBattery(ignore=99)
    dev = _make_device(monkeypatch, battery, failed_attempts=0)

    async def scenario():
        return await asyncio.wait_for(dev._async_session(), 5)

    assert asyncio.run(scenario()) is False
    aen = f"APP+AEN={const.DEFAULT_AUTH_TOKEN}".encode()
    assert battery.commands() == [aen, aen]


class SilentBattery(FakeBattery):
    """A wedged BLE module: the link comes up, but no credits ever arrive."""

    def __init__(self) -> None:
        super().__init__()
        self.silent = True

    async def write_gatt_char(self, uuid, data, response=False) -> None:
        if self.silent:
            self.writes.append((uuid, bytes(data)))
            return
        await super().write_gatt_char(uuid, data, response)


def test_stuck_module_is_reported_and_clears(monkeypatch, caplog) -> None:
    """Three silent connections in a row flag the module; credits clear it."""
    monkeypatch.setattr(device_mod, "CREDIT_WAIT_TIMEOUT", 0.05)
    battery = SilentBattery()
    dev = _make_device(monkeypatch, battery, failed_attempts=0)
    caplog.set_level("WARNING")

    async def scenario():
        flags = []
        for _ in range(device_mod._STUCK_AFTER + 1):
            battery.is_connected = True
            assert await asyncio.wait_for(dev._async_session(), 5) is False
            flags.append(dev.ble_module_stuck)
        battery.silent = False
        battery.is_connected = True
        task = asyncio.create_task(dev._async_session())
        await asyncio.sleep(0.5)
        battery.is_connected = False
        dev._on_disconnected(battery)
        await asyncio.wait_for(task, 5)
        return flags

    flags = asyncio.run(scenario())
    n = device_mod._STUCK_AFTER
    assert flags == [False] * (n - 1) + [True, True]
    stuck = [r for r in caplog.records if "BLE module is stuck" in r.getMessage()]
    assert len(stuck) == 1  # warned once, not on every attempt
    assert not dev.ble_module_stuck  # the module answered again
    assert any("BLE module answers again" in r.getMessage() for r in caplog.records)


def test_unanswered_access_counts_towards_stuck(monkeypatch) -> None:
    """The hang can start with access requests that get no reply at all."""
    monkeypatch.setattr(device_mod, "_ACCESS_RESEND_AFTER", 0.02)
    monkeypatch.setattr(device_mod, "HANDSHAKE_REPLY_TIMEOUT", 0.05)
    battery = DeafOnceBattery(ignore=99)
    dev = _make_device(monkeypatch, battery, failed_attempts=0)

    async def scenario():
        for _ in range(device_mod._STUCK_AFTER):
            battery.is_connected = True
            assert await asyncio.wait_for(dev._async_session(), 5) is False

    asyncio.run(scenario())
    assert dev.ble_module_stuck


def test_refused_access_is_not_a_stuck_module(monkeypatch) -> None:
    """MST+ANE means another device holds the battery -- it is answering."""
    battery = OwnedBattery(reset_works=False)
    dev = _make_device(monkeypatch, battery, failed_attempts=0)
    dev._unresponsive_in_row = device_mod._STUCK_AFTER

    async def scenario():
        return await asyncio.wait_for(dev._async_session(), 10)

    assert asyncio.run(scenario()) is False
    assert dev._denied
    assert not dev.ble_module_stuck
