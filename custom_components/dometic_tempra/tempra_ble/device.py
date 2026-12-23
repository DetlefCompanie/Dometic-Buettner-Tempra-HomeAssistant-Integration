"""Connection manager for the Tempra battery bus.

A single BLE connection to the bus master relays *every* battery on the N-BUS.
Each telemetry frame carries the battery's bus address in byte[2]
(``23 85 <node> <cmd> <payload:4>``), so one connection yields one battery per
node. This manager keeps a :class:`TempraState` per node and exposes them all.

Telit TIO credit-based flow control
-----------------------------------
The bus speaks the Telit TIO UART-over-BLE profile, governed by *credits*:
neither side may send an application packet unless the peer has granted it
credit. Four characteristics under service FEFB carry this:

* ``00000001`` (RX)          -- we *write* ASCII ``APP+...`` commands here.
* ``00000002`` (TX)          -- the master *notifies* replies and telemetry.
* ``00000003`` (RX credits)  -- we *write* a byte granting inbound packets.
* ``00000004`` (TX credits)  -- the master *indicates* our outbound credits.

Sequence: subscribe to TX, TX-credits and TX-MTU; grant the master inbound
credits; wait for it to grant us outbound credits; then run the reply-driven
``APP+AEN`` / ``APP+NET`` / ``APP+DAT`` / ``APP+RDN=1`` handshake, respecting
the credit budget on every write.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Awaitable, Callable
from typing import TypeVar

from bleak import BleakError
from bleak.backends.characteristic import BleakGATTCharacteristic
from bleak.backends.device import BLEDevice
from bleak_retry_connector import BleakClientWithServiceCache, establish_connection

from .const import (
    CMD_ACCESS,
    CMD_DATA,
    CMD_NETWORK,
    CMD_REALTIME_START,
    CMD_RESET_PASSWORD,
    COMMAND_REPLY_TIMEOUT,
    CREDIT_WAIT_TIMEOUT,
    DATA_STALE_AFTER,
    DEFAULT_AUTH_TOKEN,
    HANDSHAKE_REPLY_TIMEOUT,
    INITIAL_LOCAL_CREDITS,
    LOCAL_CREDIT_REFILL_THRESHOLD,
    NOTIFY_CHAR_UUID,
    POLL_INTERVAL,
    REPLY_ACCESS_DENIED,
    REPLY_ACCESS_GRANTED,
    REPLY_NETWORK,
    REPLY_WAIT,
    RESET_ON_ACCESS_DENIED,
    RX_CREDITS_CHAR_UUID,
    TX_CREDITS_CHAR_UUID,
    TX_MTU_CHAR_UUID,
    UNDECODED_COMMANDS,
    WRITE_CHAR_UUID,
)
from .identity import serial_from_name
from .models import MEASUREMENT_KEYS, TempraState
from .parser import FrameStream, decode_frame

_LOGGER = logging.getLogger(__name__)

_T = TypeVar("_T")

#: Backoff after a session that failed or did not stay healthy, seconds. It
#: doubles on every consecutive failure. The battery's BLE module (Telit TIO)
#: wedges after enough aborted sessions -- it still accepts the link but never
#: grants credits again until power-cycled -- so we back off hard rather than
#: hammer it: the old 5 s start / 60 s cap meant a connect attempt (each one
#: fanning out into dozens of link-layer retries) every minute for hours.
_BACKOFF_START = 30.0
_BACKOFF_MAX = 600.0

#: Persistent-connection timing. We hold the link open like the Dometic app
#: and handshake once per connection. Hardware test on KAE_400100_TLB100
#: (2026-12-05, via an ESPHome proxy): after the handshake the master streams
#: for about 6 s, then sends ``+++`` about 25 s after its last frame and goes
#: silent for good. The SoC register (0x0B) never came in that first burst, so
#: with "handshake once, then only listen" no battery was ever identified and
#: every entity stayed unavailable. The stream therefore needs a regular
#: ``APP+RDN=1`` -- well inside that ~25 s window -- and an occasional
#: ``APP+DAT`` full dump. Both are far gentler than the old 12 s / 40 s pace
#: with a full re-handshake every 10 minutes, and the stale-disconnect bug that
#: actually wedged the BLE module is fixed separately (see _async_session).
#: Gap before reconnecting after a session that delivered battery data. The
#: master ends its streaming mode on its own about a minute into each session
#: (see _ESCAPE_GRACE), and only a fresh connection brings the stream back.
#: At 15 s that meant ~48 connections an hour, far more than the app (which
#: stays connected) ever puts on the battery's BLE module. 4 min plus the
#: ~1 min session gave a reading about every 5 minutes, i.e. ~250
#: connections a day. On 2026-12-23 the module wedged anyway after about two
#: weeks of that (06:39: no reply to the access request, later "no credits"
#: until the battery was power-cycled at 16:35), so the gap is now 9 min:
#: a reading about every 10 minutes and ~6 connections an hour, still well
#: inside DATA_STALE_AFTER so the entities stay available between sessions.
_RECONNECT_DELAY = 540.0
#: Consecutive connections on which the battery's BLE module did not answer
#: -- no credits, or no reply at all to the access request -- before it is
#: reported as stuck. One or two can be a radio blip; on 2026-12-23 the hang
#: began with unanswered access requests and turned into "no credits" later,
#: and only a power cycle of the battery brought it back. With the backoff
#: (30 s, 60 s, ...) the third such connection comes about 3-4 min in.
_STUCK_AFTER = 3
#: Gap before asking again after the master refused our token (MST+ANE).
#: The battery stores exactly one password; while another device (the
#: Dometic app) holds it, retrying faster changes nothing. On 2026-12-06 the
#: old code reset the password on *every* refused attempt -- every 30 s at
#: first -- and the reset never even took. Asking once every ten minutes is
#: what the app does when it is open, and it picks the battery up within ten
#: minutes of the other device letting go.
_DENIED_RETRY = 600.0
#: Resend APP+AEN once on the same link after this long without a reply
#: (see _async_request_access).
_ACCESS_RESEND_AFTER = 3.0
#: How often to re-arm the realtime stream (APP+RDN=1) while connected.
_KEEPALIVE_INTERVAL = 15.0
#: How often to re-request a full all-battery dump (APP+DAT) while connected.
_REDATA_INTERVAL = 120.0
#: With no battery frame for this long -- despite the keepalives -- the
#: stream is considered dead and the session ends cleanly.
_STALL_TIMEOUT = 60.0
#: The master sends ``+++`` (the Telit TIO escape) when it leaves streaming
#: mode. Observed 2026-12-05 on KAE_400100_TLB100: after a ``+++`` pair no
#: APP+RDN=1 or APP+DAT on the same link brings frames back, only a new
#: connection does. A few frames can still trail the first ``+++``, so the
#: session ends once no battery frame has arrived for this long after it.
_ESCAPE_GRACE = 20.0
#: Inbound packet the master sends when it leaves streaming mode.
_ESCAPE = b"+++"

#: Upper bounds for single BLE operations. bleak has no timeout of its own on
#: GATT writes, notify subscriptions or disconnects, and through an ESPHome
#: proxy such a call can wait forever when the link dies half-way. On
#: 2026-12-06 that froze the connection loop for 1 h 45 min (16:08-17:53):
#: no log line, no reconnect, every entity unavailable until a manual reload.
_GATT_TIMEOUT = 10.0
#: establish_connection() retries internally (bounded per attempt); this caps
#: the whole call so a proxy that never hands out a slot cannot stall us.
_CONNECT_TIMEOUT = 120.0
_DISCONNECT_TIMEOUT = 10.0

#: A node counts as a battery once it reports a plausible state of charge and
#: pack voltage. Other bus devices (e.g. a solar regulator) do not report SoC,
#: so this keeps us from inventing batteries for them -- while not waiting on
#: the per-cell frames: a relayed battery sends its SoC/voltage burst and its
#: cell burst separately, and the master may echo only one of them for a while.
_BATTERY_FIELDS = ("soc", "voltage")


async def _bounded(what: str, timeout: float, awaitable: Awaitable[_T]) -> _T:
    """Await a BLE operation, but give up after ``timeout`` seconds."""
    try:
        return await asyncio.wait_for(awaitable, timeout=timeout)
    except TimeoutError as err:
        raise TimeoutError(f"{what} timed out after {timeout:.0f} s") from err


class TempraBleDevice:
    """Owns the BLE connection and tracks one battery per bus node."""

    def __init__(
        self,
        ble_device: BLEDevice,
        *,
        radio: asyncio.Lock,
        auth_token: str = DEFAULT_AUTH_TOKEN,
        name: str | None = None,
    ) -> None:
        self._ble_device = ble_device
        self._radio = radio
        self._auth_token = auth_token
        self._base_name = name or ble_device.name or ble_device.address
        self._listeners: list[Callable[[], None]] = []
        self._new_node_cb: Callable[[int], None] | None = None

        self._client: BleakClientWithServiceCache | None = None
        self._stream = FrameStream()
        self._task: asyncio.Task[None] | None = None
        self._stopping = False

        # Credit-flow state, reset on every poll.
        self._remote_credits = 0
        self._local_credits = 0
        self._credit_event = asyncio.Event()
        self._access_granted = asyncio.Event()
        self._access_denied = asyncio.Event()
        self._network_seen = asyncio.Event()
        self._dropped = asyncio.Event()
        self._refill_pending = False
        self._refill_task: asyncio.Task[None] | None = None
        self._last_rx = 0.0  # monotonic time of the last inbound data packet
        self._last_frame = 0.0  # monotonic time of the last battery frame
        self._escape_at: float | None = None  # when the master last sent +++
        # Password handling. APP+RPA goes out at most once per start of the
        # integration (see _async_authenticate); _denied steers the run loop
        # to the slow _DENIED_RETRY pace.
        self._reset_used = False
        self._denied = False
        # Why the last session ended without battery data, for the log.
        self._fail_reason = ""
        self._failed_in_row = 0
        self._failing_since = 0.0
        # Consecutive sessions in which the BLE module did not answer.
        self._unresponsive_in_row = 0

        # Per-node battery state.
        self._states: dict[int, TempraState] = {}
        self._last_success: dict[int, float] = {}
        self._battery_nodes: set[int] = set()

        # Latest frame of the undecoded second stream (type 0x4D), keyed
        # "<type>:<node>:<cmd>", kept only so diagnostics can expose it.
        self._aux_frames: dict[str, str] = {}

    # -- public API ---------------------------------------------------------

    @property
    def address(self) -> str:
        """Bluetooth address of the bus master."""
        return self._ble_device.address

    @property
    def name(self) -> str:
        """Advertised name of the bus master."""
        return self._base_name

    @property
    def advertised_name(self) -> str | None:
        """Local name the bus master advertises, e.g. ``KAE_400100_TLB100``."""
        return self._ble_device.name

    @property
    def battery_nodes(self) -> list[int]:
        """Bus addresses that have identified themselves as batteries, sorted."""
        return sorted(self._battery_nodes)

    @property
    def states(self) -> dict[int, TempraState]:
        """Latest state per battery node."""
        return self._states

    @property
    def aux_frames(self) -> dict[str, str]:
        """Latest frame of the undecoded second stream, for diagnostics."""
        return dict(self._aux_frames)

    @property
    def ble_module_stuck(self) -> bool:
        """Whether the battery's BLE module looks wedged.

        The link comes up but the module grants no credits or ignores the
        access request, on :data:`_STUCK_AFTER` connections in a row. Nothing
        we send fixes that; only power-cycling the battery does, so the owner
        has to be told.
        """
        return self._unresponsive_in_row >= _STUCK_AFTER

    def state(self, node: int) -> TempraState | None:
        """Latest state of one battery node, if seen."""
        return self._states.get(node)

    def battery_index(self, node: int) -> int:
        """1-based position of a node among the batteries (stable, sorted)."""
        nodes = self.battery_nodes
        return nodes.index(node) + 1 if node in nodes else 0

    @property
    def available(self) -> bool:
        """Whether any battery has a recent reading."""
        return any(self.node_available(node) for node in self._battery_nodes)

    def node_available(self, node: int) -> bool:
        """Whether one battery should still be shown.

        A battery is available while its own reading is fresh. An
        already-identified battery also stays available as long as the bus
        connection keeps delivering data from *some* battery: the master echoes
        a relayed sibling only in bursts, minutes apart, but both are wired in
        parallel and physically present, so only a connection that falls silent
        altogether should blank them -- and then every node ages out together.
        """
        last = self._last_success.get(node)
        if last is None:
            return False
        now = time.monotonic()
        if (now - last) < DATA_STALE_AFTER:
            return True
        if node in self._battery_nodes:
            newest = max(self._last_success.values(), default=0.0)
            return (now - newest) < DATA_STALE_AFTER
        return False

    def add_listener(self, listener: Callable[[], None]) -> Callable[[], None]:
        """Register a callback fired on every state change. Returns a remover."""
        self._listeners.append(listener)

        def _remove() -> None:
            if listener in self._listeners:
                self._listeners.remove(listener)

        return _remove

    def set_new_node_callback(self, callback: Callable[[int], None] | None) -> None:
        """Set a callback fired once, when a new battery node is first seen."""
        self._new_node_cb = callback
        # Replay nodes already discovered before the platform subscribed.
        if callback is not None:
            for node in self.battery_nodes:
                callback(node)

    def set_ble_device(self, ble_device: BLEDevice) -> None:
        """Adopt a fresher ``BLEDevice`` (new advertisement, better adapter)."""
        self._ble_device = ble_device
        if ble_device.name:
            self._base_name = ble_device.name

    async def async_start(self) -> None:
        """Start the polling loop."""
        if self._task is not None:
            return
        self._stopping = False
        self._task = asyncio.create_task(self._run(), name=f"tempra-{self.address}")

    async def async_stop(self) -> None:
        """Stop polling and disconnect."""
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        await self._async_disconnect()

    # -- polling loop -------------------------------------------------------

    async def _run(self) -> None:
        backoff = _BACKOFF_START
        while not self._stopping:
            healthy = False
            self._fail_reason = "no battery data"
            async with self._radio:
                try:
                    healthy = await self._async_session()
                except asyncio.CancelledError:
                    raise
                except TimeoutError as err:
                    # A BLE call that never returned (see _GATT_TIMEOUT).
                    self._fail_reason = str(err)
                except (BleakError, OSError) as err:
                    self._fail_reason = f"BLE error: {err}"
                except Exception:  # noqa: BLE001 - the loop must never die
                    self._fail_reason = "unexpected error (see traceback)"
                    _LOGGER.exception("%s: unexpected error in session", self._base_name)
                finally:
                    await self._async_disconnect()

            self._notify()
            if self._stopping:
                break
            # Every wait is uninterruptible. The battery keeps advertising even
            # while refusing connections, and reacting to that is what turns a
            # brief proxy blip into a reconnect storm that wedges its single
            # BLE slot. async_stop() still cancels the task, so disabling
            # stays instant.
            if healthy:
                backoff = _BACKOFF_START
                delay = _RECONNECT_DELAY
            elif self._denied:
                # Refused, not broken: no point in hammering the battery.
                backoff = _BACKOFF_START
                delay = _DENIED_RETRY
            else:
                delay = backoff
                backoff = min(backoff * 2, _BACKOFF_MAX)
            self._log_outcome(healthy, delay)
            await self._async_backoff(delay)

    def _log_outcome(self, healthy: bool, delay: float) -> None:
        """Make gaps in the data explainable without debug logging.

        Debug output is mostly raw frames and fills the log within hours, so
        on 2026-12-07 two 20-minute gaps could no longer be explained. Warn
        once when data stops (with the reason) and once when it returns.
        """
        if healthy:
            if self._failed_in_row:
                _LOGGER.warning(
                    "%s: battery data again after %d failed connection(s) "
                    "over %.0f min",
                    self._base_name,
                    self._failed_in_row,
                    (time.monotonic() - self._failing_since) / 60,
                )
            self._failed_in_row = 0
            _LOGGER.debug("%s: reconnecting in %.0f s", self._base_name, delay)
            return
        self._failed_in_row += 1
        if self._failed_in_row == 1:
            self._failing_since = time.monotonic()
            _LOGGER.warning(
                "%s: connection brought no battery data (%s); retrying in %.0f s",
                self._base_name,
                self._fail_reason,
                delay,
            )
        else:
            _LOGGER.debug(
                "%s: still no battery data (%s, attempt %d); retrying in %.0f s",
                self._base_name,
                self._fail_reason,
                self._failed_in_row,
                delay,
            )

    async def _async_backoff(self, delay: float) -> None:
        """Wait before the next connection attempt; never cut short.

        While the battery is refusing connections it still advertises, and
        reacting to every advertisement would reconnect in a tight loop. The
        task is still cancellable, so :meth:`async_stop` remains instant.
        """
        await asyncio.sleep(delay)

    async def _async_session(self) -> bool:
        """Connect, handshake once, then hold the link open and listen.

        The Dometic app stays connected rather than polling, and that is the
        only way a relayed sibling -- echoed by the master only in bursts,
        minutes apart -- shows up promptly and stays. Like the app we send the
        handshake once, then keep the realtime stream armed with
        ``APP+RDN=1`` every :data:`_KEEPALIVE_INTERVAL` and a full
        ``APP+DAT`` every :data:`_REDATA_INTERVAL`, until the master drops
        us, we are asked to stop, or the stream stays silent (see
        :data:`_STALL_TIMEOUT`).

        Returns True if the session delivered battery data (reconnect after
        :data:`_RECONNECT_DELAY`), False otherwise (back off).
        """
        self._stream.reset()
        self._remote_credits = 0
        self._local_credits = 0
        self._refill_pending = False
        self._credit_event.clear()
        self._access_granted.clear()
        self._access_denied.clear()
        self._network_seen.clear()

        _LOGGER.debug("%s: connecting to %s", self._base_name, self.address)
        client = await _bounded(
            "connect",
            _CONNECT_TIMEOUT,
            establish_connection(
                BleakClientWithServiceCache,
                self._ble_device,
                self._base_name,
                disconnected_callback=self._on_disconnected,
                ble_device_callback=lambda: self._ble_device,
                use_services_cache=True,
            ),
        )
        self._client = client
        # establish_connection() retries internally, and every failed attempt
        # fires the disconnected callback. Clearing the flag only *before*
        # connecting left it set by those stale attempts, so the first command
        # on a perfectly good link raised "master closed the connection" and
        # we tore the session down right after granting the battery credits --
        # hundreds of half-opened TIO sessions per night. Clear it now, once
        # the link is actually up, and check the link really is up.
        self._dropped.clear()
        if not client.is_connected:
            raise BleakError("link dropped while connecting")

        await _bounded(
            "subscribe to data",
            _GATT_TIMEOUT,
            client.start_notify(NOTIFY_CHAR_UUID, self._on_notification),
        )
        await _bounded(
            "subscribe to credits",
            _GATT_TIMEOUT,
            client.start_notify(TX_CREDITS_CHAR_UUID, self._on_notification),
        )
        with contextlib.suppress(BleakError):
            await _bounded(
                "subscribe to MTU",
                _GATT_TIMEOUT,
                client.start_notify(TX_MTU_CHAR_UUID, self._on_notification),
            )

        await self._async_grant_local_credits(client)
        try:
            await asyncio.wait_for(self._credit_event.wait(), timeout=CREDIT_WAIT_TIMEOUT)
        except TimeoutError:
            self._fail_reason = "no credits from the battery"
            self._count_unresponsive()
            return False

        if not await self._async_handshake(client):
            if self._denied:
                self._fail_reason = "access denied (MST+ANE)"
                self._clear_unresponsive()
            else:
                # Not refused: the module took the request and said nothing.
                self._fail_reason = "no reply to the access request"
                self._count_unresponsive()
            return False
        self._clear_unresponsive()

        started = time.monotonic()
        self._last_rx = started
        self._last_frame = started
        self._escape_at = None
        last_keepalive = started
        last_redata = started
        while not self._stopping and not self._dropped.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._dropped.wait(), timeout=_KEEPALIVE_INTERVAL / 3)
            if self._stopping or self._dropped.is_set():
                break
            now = time.monotonic()
            if (
                self._escape_at is not None
                and now - max(self._escape_at, self._last_frame) >= _ESCAPE_GRACE
            ):
                _LOGGER.debug(
                    "%s: master left streaming mode (+++), reconnecting", self._base_name
                )
                break
            if now - self._last_frame >= _STALL_TIMEOUT:
                _LOGGER.debug("%s: stream silent despite keepalives, ending the session", self._base_name)
                break
            try:
                if now - last_redata >= _REDATA_INTERVAL:
                    await self._async_send(client, CMD_DATA)
                    last_redata = now
                    last_keepalive = now
                    await self._async_send(client, CMD_REALTIME_START)
                elif now - last_keepalive >= _KEEPALIVE_INTERVAL:
                    await self._async_send(client, CMD_REALTIME_START)
                    last_keepalive = now
            except (BleakError, TimeoutError):
                break
        # Any battery data counts as a good session: the master ends streaming
        # on its own every few minutes, and doubling the backoff after each of
        # those ordinary ends left the entities unavailable for 20+ minutes.
        return self._last_frame > started

    def _count_unresponsive(self) -> None:
        """Note a connection on which the BLE module did not answer."""
        self._unresponsive_in_row += 1
        if self._unresponsive_in_row == _STUCK_AFTER:
            _LOGGER.warning(
                "%s: connected %d times in a row, but the battery did not "
                "answer (%s) -- its BLE module is stuck; power-cycling the "
                "battery resets it",
                self._base_name,
                self._unresponsive_in_row,
                self._fail_reason,
            )
        else:
            _LOGGER.debug(
                "%s: battery did not answer (%s, %d in a row)",
                self._base_name,
                self._fail_reason,
                self._unresponsive_in_row,
            )

    def _clear_unresponsive(self) -> None:
        """The BLE module answered again (access granted or refused)."""
        if self.ble_module_stuck:
            _LOGGER.warning("%s: BLE module answers again", self._base_name)
        self._unresponsive_in_row = 0

    async def _async_handshake(self, client: BleakClientWithServiceCache) -> bool:
        """Run the reply-driven command sequence that starts telemetry.

        Returns False if access was not granted -- the session must then end
        instead of carrying on unauthenticated.
        """
        if not await self._async_authenticate(client):
            return False
        await self._async_send(client, CMD_NETWORK)
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(
                self._network_seen.wait(), timeout=COMMAND_REPLY_TIMEOUT
            )
        await self._async_send(client, CMD_DATA)
        await self._async_send(client, CMD_REALTIME_START)
        return True

    async def _async_authenticate(self, client: BleakClientWithServiceCache) -> bool:
        """Claim access, resetting the stored password at most once per start.

        The battery stores one password. If another device (the Dometic app)
        holds it, the master answers MST+ANE. We then send APP+RPA -- but only
        once per start of the integration, never on every reconnect: repeated
        resets are exactly the kind of traffic the app never sends, and on
        2026-12-06 they did not even work. After that we only ask again every
        :data:`_DENIED_RETRY` and tell the owner how to hand the battery over.
        """
        if await self._async_request_access(client):
            if self._denied:
                _LOGGER.warning("%s: access granted again", self._base_name)
            self._denied = False
            return True
        if not self._access_denied.is_set():
            return False

        if RESET_ON_ACCESS_DENIED and not self._reset_used:
            self._reset_used = True
            _LOGGER.warning(
                "%s: access denied (MST+ANE) -- resetting the password once to "
                "claim the battery for Home Assistant (the Dometic app loses access)",
                self._base_name,
            )
            await self._async_send(client, CMD_RESET_PASSWORD)
            await asyncio.sleep(1.0)
            if self._dropped.is_set():
                _LOGGER.debug("%s: link dropped after reset", self._base_name)
                self._denied = True
                return False
            if await self._async_request_access(client):
                _LOGGER.warning("%s: password reset, battery claimed", self._base_name)
                self._denied = False
                return True

        if not self._denied:
            _LOGGER.error(
                "%s: the battery refuses Home Assistant (MST+ANE): another "
                "device holds its password, usually the Dometic app. Use "
                "\"reset password\" in the app, then close the app completely; "
                "Home Assistant asks again every %.0f minutes and takes over "
                "then",
                self._base_name,
                _DENIED_RETRY / 60,
            )
        self._denied = True
        return False

    async def _async_request_access(self, client: BleakClientWithServiceCache) -> bool:
        """Send APP+AEN and wait for grant/denial. True if granted.

        About one access request in four goes unanswered: the BLE module
        grants credits, takes the command, and then nothing at all comes back
        -- while the next connection 30 s later is answered at once (debug
        capture, 2026-12-09). If there is no reply within
        :data:`_ACCESS_RESEND_AFTER`, send the request once more on the same
        link instead of dropping it and reconnecting. The warning below tells
        whether that second try is what got us in.
        """
        self._access_granted.clear()
        self._access_denied.clear()
        command = CMD_ACCESS.format(token=self._auth_token)
        await self._async_send(client, command)
        if not await self._async_wait_access(_ACCESS_RESEND_AFTER):
            _LOGGER.debug("%s: no reply to access request, sending it again", self._base_name)
            await self._async_send(client, command)
            if not await self._async_wait_access(HANDSHAKE_REPLY_TIMEOUT):
                _LOGGER.debug("%s: no reply to access request", self._base_name)
                return False
            _LOGGER.warning(
                "%s: access request answered only after sending it twice",
                self._base_name,
            )
        return self._access_granted.is_set()

    async def _async_wait_access(self, timeout: float) -> bool:
        """Wait for MST+AEN or MST+ANE; False on timeout."""
        try:
            await asyncio.wait_for(
                self._wait_either(self._access_granted, self._access_denied),
                timeout=timeout,
            )
        except TimeoutError:
            return False
        return True

    async def _wait_either(self, a: asyncio.Event, b: asyncio.Event) -> None:
        tasks = [asyncio.ensure_future(a.wait()), asyncio.ensure_future(b.wait())]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()

    async def _async_send(
        self, client: BleakClientWithServiceCache, command: str
    ) -> None:
        """Write one ASCII command, waiting for an outbound credit first."""
        if self._dropped.is_set():
            raise BleakError("master closed the connection mid-handshake")
        try:
            await asyncio.wait_for(
                self._credit_event.wait(), timeout=CREDIT_WAIT_TIMEOUT
            )
        except TimeoutError as err:
            raise BleakError("no outbound credit to send command") from err

        _LOGGER.debug("%s: -> %r (credits=%d)", self._base_name, command, self._remote_credits)
        await _bounded(
            f"write {command!r}",
            _GATT_TIMEOUT,
            client.write_gatt_char(
                WRITE_CHAR_UUID, command.encode("ascii"), response=False
            ),
        )
        self._remote_credits -= 1
        if self._remote_credits <= 0:
            self._credit_event.clear()

    async def _async_grant_local_credits(
        self, client: BleakClientWithServiceCache
    ) -> None:
        """Top the master's inbound budget back up to INITIAL_LOCAL_CREDITS.

        The outstanding total never exceeds INITIAL_LOCAL_CREDITS (one byte,
        as the app sends), and a grant counts only once the battery has
        acknowledged the write. The old code computed ``255 - outstanding`` and
        masked it with ``& 0xFF``, so a miscount could send a wrapped value.
        """
        outstanding = max(self._local_credits, 0)
        grant = INITIAL_LOCAL_CREDITS - outstanding
        if grant <= 0:
            return
        _LOGGER.debug("%s: granting %d inbound credits", self._base_name, grant)
        try:
            await _bounded(
                "credit grant",
                _GATT_TIMEOUT,
                client.write_gatt_char(
                    RX_CREDITS_CHAR_UUID, bytes([grant]), response=True
                ),
            )
        except BleakError as err:
            _LOGGER.debug("%s: credit grant failed: %s", self._base_name, err)
            return
        self._local_credits = outstanding + grant

    async def _async_refill_local_credits(
        self, client: BleakClientWithServiceCache
    ) -> None:
        try:
            await self._async_grant_local_credits(client)
        except TimeoutError as err:
            # A refill runs as a background task; a stuck link here must not
            # surface as "Task exception was never retrieved". The session
            # loop notices the dead link on its own (stall timeout).
            _LOGGER.debug("%s: %s", self._base_name, err)
        finally:
            self._refill_pending = False

    async def _async_disconnect(self) -> None:
        """Close the link cleanly: unsubscribe first, then disconnect."""
        client, self._client = self._client, None
        if client is None:
            return
        if client.is_connected:
            for uuid in (TX_MTU_CHAR_UUID, TX_CREDITS_CHAR_UUID, NOTIFY_CHAR_UUID):
                with contextlib.suppress(BleakError, TimeoutError, OSError, KeyError, ValueError):
                    await asyncio.wait_for(client.stop_notify(uuid), timeout=2.0)
        try:
            await _bounded("disconnect", _DISCONNECT_TIMEOUT, client.disconnect())
        except TimeoutError as err:
            _LOGGER.warning(
                "%s: %s -- the proxy may still hold the link", self._base_name, err
            )
        except (BleakError, OSError):
            pass

    # -- callbacks ----------------------------------------------------------

    def _on_disconnected(self, _client: BleakClientWithServiceCache) -> None:
        _LOGGER.debug("%s: disconnected", self._base_name)
        self._dropped.set()

    def _on_notification(
        self, sender: BleakGATTCharacteristic, data: bytearray
    ) -> None:
        raw = bytes(data)
        uuid = sender.uuid.lower()

        if uuid == TX_CREDITS_CHAR_UUID:
            if raw:
                self._remote_credits = min(self._remote_credits + raw[0], 0xFF)
                if self._remote_credits > 0:
                    self._credit_event.set()
            return

        if uuid == TX_MTU_CHAR_UUID:
            return

        # Data channel (0x0002): every packet here spends one inbound credit.
        self._last_rx = time.monotonic()
        self._spend_local_credit()
        _LOGGER.debug("%s: <- %s %r", self._base_name, raw.hex(" "), raw)

        if raw == _ESCAPE:
            if self._escape_at is None:
                _LOGGER.debug("%s: master sent +++ (leaving streaming mode)", self._base_name)
            self._escape_at = self._last_rx
            return

        if raw[:4] == b"MST+":
            self._handle_ascii_reply(raw)

        changed_nodes: set[int] = set()
        for frame in self._stream.feed(raw):
            if not frame.is_battery:
                # Second stream (type 0x4D): not battery registers. Keep the
                # latest of each for diagnostics, but never decode it as a
                # battery -- doing so invented phantom nodes before.
                self._aux_frames[f"{frame.type_:02X}:{frame.node:02X}:{frame.cmd:02X}"] = (
                    frame.payload.hex()
                )
                continue
            self._last_frame = self._last_rx
            values = decode_frame(frame)
            node = frame.node
            if values is not None:
                self._apply(node, values)
                changed_nodes.add(node)
            elif frame.cmd in UNDECODED_COMMANDS:
                state = self._states.get(node)
                if state is not None:
                    undecoded = dict(state.undecoded)
                    undecoded[frame.cmd] = frame.payload.hex()
                    self._states[node] = state.with_values({"undecoded": undecoded})
            # Any frame for an already-identified battery proves it is still on
            # the bus. A relayed battery streams detail frames constantly but
            # its headline registers only occasionally, so keep it "available"
            # on any of its frames instead of dropping it between full updates.
            self._touch(node)

        if changed_nodes:
            self._notify()

    def _apply(self, node: int, values: dict[str, object]) -> None:
        """Merge decoded values into one node's state, tracking availability."""
        state = self._states.get(node)
        if state is None:
            state = TempraState(address=self.address, name=self._node_name(node))
        state = state.with_values(values)
        self._states[node] = state

        if state.voltage is not None and state.soc is not None:
            self._last_success[node] = time.monotonic()

        if node not in self._battery_nodes and all(
            getattr(state, field) is not None for field in _BATTERY_FIELDS
        ):
            self._battery_nodes.add(node)
            # Re-name now that we know the battery's index among its siblings.
            self._states[node] = state.with_values({})
            _LOGGER.info(
                "%s: discovered battery on bus node 0x%02X", self._base_name, node
            )
            if self._new_node_cb is not None:
                self._new_node_cb(node)

    def _touch(self, node: int) -> None:
        """Refresh a known battery's liveness from any of its frames.

        Only once the node has a full-enough reading (voltage and SoC) does a
        bare frame count as "still alive"; before that it must earn
        availability through decoded measurements like any other node. This is
        what keeps a slow relayed battery from dropping out between the rare
        polls that carry its headline registers.
        """
        state = self._states.get(node)
        if state is not None and state.voltage is not None and state.soc is not None:
            self._last_success[node] = time.monotonic()

    def _node_name(self, node: int) -> str:
        """A stable display name for one battery node."""
        return f"{self._base_name} · Node {node:02X}"

    def _handle_ascii_reply(self, raw: bytes) -> None:
        reply = raw[:7].decode("ascii", "replace")
        if reply == REPLY_ACCESS_GRANTED:
            self._access_granted.set()
        elif reply == REPLY_ACCESS_DENIED:
            self._access_denied.set()
        elif reply == REPLY_NETWORK:
            self._network_seen.set()
        elif reply == REPLY_WAIT:
            _LOGGER.debug("%s: bus asked to wait (MST+WAI)", self._base_name)

    def _spend_local_credit(self) -> None:
        """Account for one inbound packet, refilling the grant when it runs low."""
        self._local_credits -= 1
        if self._local_credits <= LOCAL_CREDIT_REFILL_THRESHOLD and not self._refill_pending:
            client = self._client
            if client is not None and not self._dropped.is_set():
                self._refill_pending = True
                self._refill_task = asyncio.create_task(
                    self._async_refill_local_credits(client)
                )

    def _notify(self) -> None:
        for listener in list(self._listeners):
            listener()
