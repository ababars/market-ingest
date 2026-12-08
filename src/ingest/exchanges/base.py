"""What every exchange collector shares.

A subclass names its exchange, says which WebSocket streams to open and how to
read their messages, and owns whatever is peculiar to its venue: how its order
book is synchronised, how open interest is fetched. Everything that must work
the same way for every venue lives here, because a difference in it would be a
difference in the archive:

- ops.connection_events and ops.stream_health rows, and the StatsD gauges;
- the WebSocket loop: backoff, stall watchdog, and a rotation before the venue's
  forced close that hands over to a second connection without a gap;
- one REST client (self.rest): a shared request budget and one pause when limited;
- one market.book_agg row per book per second, and the book quality gauge;
- the report of focus symbols that do not trade.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import os
import random
import time
from typing import Awaitable, Callable

import websockets

from ..book import BANDS_PCT, empty_aggregate
from ..health import (
    RollingShare,
    SequenceTracker,
    StreamStats,
    ch_ts,
    connection_event,
    new_session_id,
    now_ms,
)
from ..metrics import Statsd
from ..rest import RestClient

log = logging.getLogger(__name__)

# Window of the per-book quality share that the Netdata alarm watches.
BOOK_QUALITY_WINDOW_S = 600

# Reconnect backoff: doubles from 0.5 s, +-50 % jitter, never above 60 s.
BACKOFF_BASE_S = 0.5
BACKOFF_MAX_S = 60.0
# Handshake answers that mean "this IP is connecting too often" (Binance 418
# and 429, Bybit 403). Without Retry-After, wait at least this long.
LIMIT_STATUSES = (403, 418, 429)
LIMIT_PAUSE_S = 60.0
# A stream reports messages its handler could not take at most this often.
BAD_MESSAGE_REPORT_S = 60.0
# Repairs of one order book after bad messages: 1, 2, 4 ... 60 s apart, the
# count starting over once the book has gone this long without one. A venue
# that broke its format would otherwise get a snapshot request or a
# resubscribe for every message it sends.
REPAIR_CALM_S = 300.0
# The stream whose ids self.seq follows.
SEQ_STREAM = "agg_trade"
# What Collector._process can make of a message.
PROCESS_OUTCOMES = ("control", "duplicate", "new", "unkeyed")
# A rotation's second connection that has not proved itself this long after the
# overlap is given up. Covers Binance's late delivery (up to ~30 s).
ROTATION_CONFIRM_S = 60.0
# How many of its first keys are kept, to see when the first one has got as far.
ROTATION_HEAD = 50


class _Rotation:
    """The second connection of a stream during a rotation.

    It is opened and subscribed while the current one goes on, and what it
    receives waits in `buffer`, untouched, until the switch. `seen` holds the
    keys (Collector._rotation_key) of what the current connection handled
    meanwhile: at the switch the buffer is handled in order, skipping those,
    so every message is handled once and in the order of its own stream."""
    __slots__ = ("task", "cm", "ws", "opened", "failed", "buffer", "seen", "stop",
                 "wanted", "accepted", "data", "head", "taken")

    def __init__(self) -> None:
        self.task: asyncio.Task | None = None
        self.cm = None               # websockets.connect(), entered
        self.ws = None
        self.opened: float | None = None   # monotonic time the handshake finished
        self.failed: BaseException | None = None
        self.buffer: list[tuple[str | bytes, float]] = []   # (raw, recv_ms)
        self.seen: set = set()
        self.wanted = 0              # subscribe replies the venue owes
        self.accepted = 0            # ... and how many have accepted
        self.data = False            # it has sent data, not only replies
        self.head: dict = {}         # where it started (_rotation_mark)
        self.taken = False           # handed over: the caller closes it
        # Set by _take_over before it cancels the reader. On Python <= 3.11
        # wait_for() drops a cancel that comes just as recv() returns; the
        # reader then stops on this flag, the message already buffered.
        self.stop = False

    @property
    def ready(self) -> bool:
        return self.opened is not None and self.failed is None


def backoff_delay(attempt: int, rnd: float) -> float:
    """Pause before reconnect number `attempt` (1 = the first after a
    connection that lasted); rnd is uniform in [0, 1)."""
    return min(BACKOFF_MAX_S, BACKOFF_BASE_S * 2 ** min(attempt, 16) * (0.5 + rnd))


def handshake_limit(exc: BaseException) -> tuple[int, float] | None:
    """(status, seconds to wait) if the venue refused the WebSocket handshake
    with a limit status, else None."""
    resp = getattr(exc, "response", None)      # websockets.InvalidStatus
    status = getattr(resp, "status_code", None)
    if status not in LIMIT_STATUSES:
        return None
    try:
        wait = float(resp.headers.get("Retry-After") or LIMIT_PAUSE_S)
    except (AttributeError, TypeError, ValueError):
        wait = LIMIT_PAUSE_S
    return status, max(wait, LIMIT_PAUSE_S)


def extra_fields(payload: dict, known: set[str]) -> str:
    """Fields the schema does not model, kept verbatim: an archive that drops
    unknown fields loses them permanently."""
    rest = {k: v for k, v in payload.items() if k not in known}
    return json.dumps(rest, separators=(",", ":")) if rest else ""


class Collector:
    """Base of one exchange collector. Subclasses set EXCHANGE, fill
    self.depth via _init_books(), and implement _coroutines()."""

    EXCHANGE = ""
    # WebSocket streams besides depth; their bad_messages counters are primed.
    WS_STREAMS: tuple[str, ...] = ()
    # Streams on which silence is normal: a rotation cannot wait for data.
    SPARSE_STREAMS: tuple[str, ...] = ("force_order",)
    # True for a venue that answers every subscribe message (_subscribe_reply).
    SUBSCRIBE_REPLIES = False

    def __init__(self, cfg: dict, sink, *, focus: list[str], sd: Statsd) -> None:
        self.sink = sink
        self.sd = sd
        self.cfg = cfg
        self.focus = {s.upper() for s in focus}
        self.session_id = new_session_id()
        self.stall = cfg.get("stall_seconds", {})
        self.reconnect_after = cfg.get("reconnect_after_hours", 23) * 3600
        # Rotation: the second connection runs alongside the first this long
        # before taking over. Two connections of the same stream drift apart
        # by up to a few seconds (Bybit, Nov 2026: 3.6 s once in 90 s), and
        # the overlap must cover that. A second connection that fails is
        # tried again this much later, on the first one meanwhile.
        self.rotation_overlap_s = float(cfg.get("rotation_overlap_seconds", 10))
        self.rotation_retry_s = float(cfg.get("rotation_retry_seconds", 300))
        # Streams whose rotation is catching up: from the replay of the second
        # connection's buffer until it can no longer lag behind what the first
        # one handled. Handlers that dedupe by sequence ask _rotating().
        self._catchup: set[str] = set()
        # No handshake on any stream before this monotonic time: the venue
        # refused one with a limit status, and such a ban is on the whole IP.
        self._handshake_hold = 0.0
        # A connection that lasted this long counts as a success, and the
        # backoff after it starts over.
        self.reconnect_reset_s = float(cfg.get("reconnect_reset_after_seconds", 60))
        # WebSocket keepalive. A pong late by more than the timeout closes the
        # connection. Binance delivers late, but whole, for up to ~30 s quite
        # often (prod, Nov 2026): a shorter timeout turns those into losses.
        self.ws_ping_interval = float(cfg.get("ws_ping_interval_seconds", 20))
        self.ws_ping_timeout = float(cfg.get("ws_ping_timeout_seconds", 20))
        # per stream: [messages skipped since the last report, monotonic time of it]
        self._bad: dict[str, list[float]] = {}
        self._repairs: dict[str, tuple[float, int]] = {}   # symbol -> (last repair, count)
        # HTTP CONNECT proxy for the WebSocket; None keeps websockets' default
        self.proxy: str | None = None
        self.collector_version = os.environ.get("COLLECTOR_VERSION", "")

        self.seq = SequenceTracker()
        self.stats: dict[str, StreamStats] = {}
        # latest mark price per symbol: depth is priced in USD at mark
        self._last_mark: dict[str, float] = {}
        self._bg: set[asyncio.Task] = set()
        # The open connection of each stream, while it is open. A venue that
        # subscribes by message needs it to resubscribe one topic in place.
        self._ws: dict[str, object] = {}
        # Every REST call goes through this; the subclass creates it.
        self.rest: RestClient | None = None

        dcfg = cfg.get("depth", {})
        self.depth_prune_pct = float(dcfg.get("prune_pct", 10.0))
        self.depth_stale_s = float(dcfg.get("stale_seconds", 5.0))
        # Books by symbol. Each is an object with: symbol, live, book
        # (a LocalBook), last_applied_mono, live_since_mono, last_event_ms,
        # take_second() and reset(reason) -> reason, and `bounded`: True when
        # the venue itself keeps the book to its top N levels, so there is
        # nothing to prune. Empty unless the subclass enables depth.
        self.depth: dict = {}
        self._book_quality: dict[str, RollingShare] = {}

    def _init_books(self, books: dict) -> None:
        self.depth = books
        # Seconds not `ok`, per book. The worst book is what gets published:
        # one book broken all the time is 5 % of twenty, easy to miss in a sum.
        self._book_quality = {s: RollingShare(BOOK_QUALITY_WINDOW_S) for s in books}

    # ------------------------------------------------------------------ util

    def _count_rows(self, stream: str, n: int) -> None:
        """Rows produced, per stream and for the whole exchange. The total is
        what the stall alarm watches: per stream it would fire on every quiet
        liquidation feed, summed over all exchanges it would miss one going down."""
        self.sd.incr(f"rows.{self.EXCHANGE}.{stream}", n)
        self.sd.incr(f"rows_total.{self.EXCHANGE}", n)

    def _stat(self, stream: str) -> StreamStats:
        st = self.stats.get(stream)
        if st is None:
            st = self.stats[stream] = StreamStats(
                exchange=self.EXCHANGE, connector=self.EXCHANGE, stream=stream,
                session_id=self.session_id,
            )
        return st

    def _event(self, stream: str, event: str, detail: str = "") -> None:
        self.sink.write(
            "ops.connection_events",
            connection_event(
                exchange=self.EXCHANGE, connector=self.EXCHANGE, stream=stream,
                session_id=self.session_id, event=event, detail=detail,
            ),
        )

    def _roll_health(self, streams: set[str] | None = None) -> None:
        """Close the minute of every stream, or only of `streams`: a REST
        collector closes each poll loop's stream on that loop's own clock."""
        minute = int(time.time() // 60)
        for st in self.stats.values():
            if streams is not None and st.stream not in streams:
                continue
            row = st.roll(minute)
            if row:
                row["insert_errors"] = self.sink.insert_errors
                self.sink.write("ops.stream_health", row)
        # Sink health belongs on the same dashboard as throughput: a growing
        # queue is the earliest visible sign that ClickHouse is in trouble.
        ex = self.EXCHANGE
        self.sd.gauge(f"queue_rows.{ex}", self.sink.queued_rows())
        self.sd.gauge(f"insert_errors.{ex}", self.sink.insert_errors)
        self.sd.gauge(f"dropped_rows.{ex}", self.sink.dropped_rows)
        self.sd.gauge(f"unknown_columns.{ex}", self.sink.unknown_columns())
        if self.rest:
            self.sd.gauge(f"rest_used_pct.{ex}", round(100 * self.rest.used() / self.rest.budget))

    # ------------------------------------------------------------ ws plumbing

    def _unwrap(self, payload):
        """Turn a decoded message into what the stream's handler expects."""
        return payload

    async def _ws_loop(self, stream: str, url: str, handle,
                       on_open: Callable[[], None] | None = None,
                       on_close: Callable[[], None] | None = None,
                       subscribe: list[str] | None = None,
                       app_ping: tuple[float, str] | None = None) -> None:
        """Connect, consume, and never give up. Backoff is exponential with
        jitter so that a venue-side outage does not turn our reconnects into
        a self-inflicted IP ban. on_open runs on every (re)connect, before the
        first message: state that does not survive a new connection is reset
        there. on_close runs whenever an attempt ends, connected or not.

        subscribe: messages sent right after on_open, for venues that take
        subscriptions as messages rather than in the URL. app_ping: (interval,
        message) for venues that want a ping of their own on top of the
        WebSocket one (Bybit drops a connection without it).

        Before the venue's forced close, the connection is rotated: a second
        one takes over without a gap (_consume), and neither on_close nor
        on_open runs - the state they reset carries straight on."""
        attempt = 0
        handover: _Rotation | None = None
        while True:
            started = time.monotonic()
            opened: float | None = None
            st = self._stat(stream)
            cm = None
            rotated: _Rotation | None = None
            skip: set | None = None
            try:
                if handover is not None:
                    rot, handover = handover, None
                    cm, ws = rot.cm, rot.ws
                    started = opened = rot.opened
                    self._ws[stream] = ws
                    # A hand-over on a stall: the silence was the first
                    # connection's, and the buffer may hold nothing new.
                    st.last_msg_monotonic = time.monotonic()
                    replayed = self._replay(rot, stream, st, handle)
                    skip = rot.seen
                    self._event(stream, "rotate", f"switched to the second connection: {replayed}")
                    log.info("%s rotated to a new connection", stream)
                else:
                    self._event(stream, "start", url)
                    pending = self._connect(url)
                    ws = await pending.__aenter__()
                    cm = pending
                    opened = time.monotonic()
                    st.last_msg_monotonic = time.monotonic()
                    self._event(stream, "open")
                    log.info("%s connected", stream)
                    self._ws[stream] = ws
                    if on_open:
                        on_open()
                    for msg in subscribe or ():
                        await ws.send(msg)
                consume = self._consume(
                    ws, stream, st, handle, started, app_ping, url=url, subscribe=subscribe,
                    skip=skip, skip_until=time.monotonic() + self.rotation_overlap_s)
                # Not held here until the next rotation: _consume drops
                # `skip` once the catch-up is over.
                rot = skip = None
                rotated = await consume
            except asyncio.CancelledError:
                self._event(stream, "stop")
                raise
            except Exception as exc:  # noqa: BLE001
                self._event(stream, "error", f"{type(exc).__name__}: {exc}")
                log.warning("%s error: %s", stream, exc)
                self._note_handshake_limit(stream, exc)
            finally:
                if rotated is None:
                    # also when it failed between the replay and _consume
                    self._catchup.discard(stream)
                if cm is not None:
                    if rotated is not None:
                        # The first connection of a rotation: nothing reads it
                        # any more, and its close handshake need not hold the
                        # second one up.
                        self._event(stream, "close", "rotated: the first connection")
                        self._close_later(cm, stream)
                    else:
                        await self._close(cm)
                if rotated is None:
                    self._ws.pop(stream, None)
                    if on_close:
                        on_close()
            if rotated is not None:
                handover = rotated
                attempt = 0
                continue
            # Keep the sequence state: the jump across this reconnect is the
            # measurement of what the outage cost us. Only the trade stream
            # feeds the tracker; another stream's reconnect would tag a gap
            # on a trade connection that never dropped.
            if stream == SEQ_STREAM:
                self.seq.mark_reconnect()
            # Only a connection that lasted starts the backoff over. A venue
            # that accepts and at once drops every connection (or a message
            # that breaks the stream each time) would otherwise be reconnected
            # to about once a second, which is how an IP ban is earned.
            if opened is not None and time.monotonic() - opened >= self.reconnect_reset_s:
                attempt = 0
            attempt += 1
            delay = max(backoff_delay(attempt, random.random()),
                        self._handshake_hold - time.monotonic())
            self._event(stream, "reconnect", f"attempt={attempt} in {delay:.1f}s")
            await asyncio.sleep(delay)

    def _connect(self, url: str):
        """websockets.connect() for one connection of a stream, not entered."""
        # Only passed when set: proxy=None would turn off the environment
        # proxy that connectors without one get today.
        kw = {"proxy": self.proxy} if self.proxy else {}
        return websockets.connect(
            url, open_timeout=20, ping_interval=self.ws_ping_interval,
            ping_timeout=self.ws_ping_timeout, max_size=16 * 1024 * 1024, **kw,
        )

    @staticmethod
    async def _close(cm) -> None:
        """Leave an entered websockets.connect(); a failure to close is moot."""
        with contextlib.suppress(Exception):
            await cm.__aexit__(None, None, None)

    def _close_later(self, cm, stream: str) -> None:
        t = asyncio.create_task(self._close(cm), name=f"close:{stream}")
        self._bg.add(t)
        t.add_done_callback(self._bg.discard)

    async def _consume(self, ws, stream: str, st: StreamStats, handle, started: float,
                       app_ping: tuple[float, str] | None = None, *, url: str = "",
                       subscribe: list[str] | None = None, skip: set | None = None,
                       skip_until: float = 0.0) -> _Rotation | None:
        """Read one connection until it is done. Returns None when it ended
        by itself (a stall), or the rotation whose second connection is to
        take over. Any other end is an exception.

        ROTATION. Venues force-close long-lived connections (Binance at 24 h).
        Closing first and reconnecting after costs every order book its state:
        a resync, and on BTC some two hours of understated depth while the
        book relearns its far levels. So once the connection is old enough, a
        second one is opened and subscribed alongside it (_rotation_reader).
        This one keeps feeding the handlers; the second one's messages wait in
        a buffer. After rotation_overlap_seconds the second one takes over:
        _ws_loop hands its buffer to the handlers, skipping what this one has
        already handled, and reads it from then on.

        It takes over only once it has proved itself: every subscription
        accepted, data arriving (_rotation_alive), and this connection as far
        as where it started (_rotation_met), so that nothing still on its way
        here is lost. One that has not within ROTATION_CONFIRM_S is given up
        and tried again later.

        What counts as already handled is per stream: messages with a key
        (_rotation_key) are skipped by key, and an order book skips the
        updates it has applied by their update id. Both streams send the same
        sequence, so nothing is lost or doubled and no false gap appears.
        A second connection that lags behind the first still delivers some of
        what the first handled after the switch; so on the connection that
        took over, `skip` (the first one's keys) and _rotating() hold for
        another rotation_overlap_seconds, until `skip_until`.

        A second connection that fails is tried again later; this one ending
        during the overlap hands over early to a second one that is alive,
        else the loop reconnects. Without a url (a caller that cannot reopen)
        the old way stands: close, and let the loop reconnect."""
        stall_after = float(self.stall.get(stream, 300))
        last_ping = time.monotonic()
        rotate_at = started + self.reconnect_after
        rot: _Rotation | None = None
        handed: _Rotation | None = None
        # Keys this connection handles from rotation_overlap_seconds before the
        # rotation: a second connection that opens behind this one first
        # sends what this one handled just before, and must find it here.
        early: set | None = None
        try:
            while True:
                mono = time.monotonic()
                if skip is not None and mono >= skip_until:
                    skip = None
                    self._catchup.discard(stream)
                if rot is None and early is None and url and mono > rotate_at - self.rotation_overlap_s:
                    early = set()
                if rot is None and mono > rotate_at:
                    if not url:
                        self._event(stream, "close", "scheduled rotation before the venue's limit")
                        return None
                    if self._handshake_hold > mono:
                        # banned for handshakes: no second connection until then
                        rotate_at = self._handshake_hold
                        early = None
                        continue
                    rot = self._start_rotation(stream, url, subscribe, app_ping, early)
                    early = None
                if rot is not None:
                    why = ""
                    if rot.failed is not None:
                        why = f"failed: {type(rot.failed).__name__}: {rot.failed}"
                    elif rot.ready and mono - rot.opened >= self.rotation_overlap_s:
                        if self._rotation_alive(stream, rot) and self._rotation_met(stream, rot):
                            handed = await self._take_over(rot)
                            if handed is not None:
                                return handed
                            why = (f"failed at the switch: "
                                   f"{type(rot.failed).__name__}: {rot.failed}")
                        elif mono - rot.opened >= self.rotation_overlap_s + ROTATION_CONFIRM_S:
                            why = (f"not confirmed in {mono - rot.opened:.0f}s: "
                                   f"{self._rotation_lacks(stream, rot)}")
                    if why:
                        rotate_at = self._give_up_rotation(rot, stream, why, mono)
                        rot = early = None
                try:
                    # After the switch check: a ping that fails on this
                    # connection during the overlap hands over like a recv.
                    if app_ping and mono - last_ping >= app_ping[0]:
                        await ws.send(app_ping[1])
                        last_ping = time.monotonic()
                    # A short wait while a rotation runs, so the switch is on time.
                    raw = await asyncio.wait_for(ws.recv(), timeout=1 if rot else 5)
                except asyncio.TimeoutError:
                    if st.silent_for() > stall_after:
                        self._event(
                            stream, "stall",
                            f"no messages for {st.silent_for():.0f}s (limit {stall_after:.0f}s)",
                        )
                        log.error("%s stalled for %.0fs, reconnecting", stream, st.silent_for())
                        if rot is not None and self._rotation_alive(stream, rot):
                            handed = await self._take_over(rot)
                        return handed
                    self._roll_health()
                    continue
                except Exception as exc:
                    if rot is None or not self._rotation_alive(stream, rot):
                        raise
                    self._event(stream, "rotate",
                                f"first connection ended during the overlap "
                                f"({type(exc).__name__}: {exc}); the second takes over")
                    handed = await self._take_over(rot)
                    if handed is None:
                        raise
                    return handed
                self._process(stream, raw, now_ms(), st, handle,
                              seen=rot.seen if rot is not None else early, skip=skip)
                # Checked here too: a stream whose every message fails never goes
                # quiet for the 5 s recv timeout, yet produces nothing.
                if st.silent_for() > stall_after:
                    self._event(stream, "stall",
                                f"no usable messages for {st.silent_for():.0f}s (limit {stall_after:.0f}s)")
                    log.error("%s produced nothing for %.0fs, reconnecting", stream, st.silent_for())
                    if rot is not None and self._rotation_alive(stream, rot):
                        handed = await self._take_over(rot)
                    return handed
                self._roll_health()
        finally:
            self._catchup.discard(stream)
            if rot is not None and rot is not handed:
                self._abort_rotation(rot, stream)

    def _process(self, stream: str, raw, recv_ms: float, st: StreamStats, handle,
                 seen: set | None = None, skip: set | None = None) -> str:
        """Decode one message and hand it to the stream's handler. During a
        rotation, `seen` collects the keys of what the first connection
        handles, and `skip` drops what the second one buffered with those
        keys. Returns what became of the message (PROCESS_OUTCOMES):
        "control" (a reply, not data), "duplicate" (skipped by its key),
        "new" (handed on, its key not seen), "unkeyed" (handed on with no key:
        the handler alone knows whether it held it already)."""
        payload = None
        outcome = "unkeyed"
        try:
            payload = self._unwrap(json.loads(raw))
            if payload is None:         # a control message, already handled
                return "control"
            if seen is not None or skip is not None:
                key = self._rotation_key(stream, payload)
                if key is not None:
                    if skip is not None and key in skip:
                        return "duplicate"
                    if seen is not None:
                        seen.add(key)
                    outcome = "new"
            handle(payload, recv_ms, len(raw), st)
        except Exception as exc:  # noqa: BLE001 - one message must not end the stream
            self._bad_message(stream, raw, payload, exc)
        return outcome

    def _rotation_key(self, stream: str, payload):
        """What identifies a message across two connections of `stream`, for
        a rotation not to handle it twice; None leaves it to the handler.
        Order books return None: they skip applied updates by update id."""
        return None

    # ---------------------------------------------------------------- rotation

    def _subscribe_reply(self, msg) -> str | None:
        """The venue's answer to a subscribe message: "" if accepted, the
        reason if refused; None for any other message."""
        return None

    def _rotation_mark(self, stream: str, payload, head: dict) -> None:
        """Note in `head` where the second connection started, for
        _rotation_met: here, its first keys."""
        if len(head) < ROTATION_HEAD:
            key = self._rotation_key(stream, payload)
            if key is not None:
                head[key] = None

    def _rotation_met(self, stream: str, rot: _Rotation) -> bool:
        """Has the first connection got as far as where the second started?
        Until then, dropping it loses what it has not delivered yet. Yes once
        a key the second one started with is among those the first one
        handled; `seen` holds them from rotation_overlap_seconds before the
        rotation, so a second one that opens behind finds them there too.
        One further behind than that is given up: after the switch it would
        bring back more than the catch-up skips. True without keys: such a
        state takes a later update as it is. A sparse stream that sent
        nothing on the second one cannot be told either."""
        return not rot.head or not rot.seen.isdisjoint(rot.head)

    def _rotation_alive(self, stream: str, rot: _Rotation) -> bool:
        """Is the second connection fit to be read: open, every subscription
        accepted and, where silence is not normal, sending data."""
        return (rot.ready and rot.accepted >= rot.wanted
                and (rot.data or stream in self.SPARSE_STREAMS))

    def _rotation_lacks(self, stream: str, rot: _Rotation) -> str:
        """What keeps a second connection from taking over, for the event."""
        if rot.accepted < rot.wanted:
            return f"{rot.accepted} of {rot.wanted} subscriptions accepted"
        if not self._rotation_alive(stream, rot):
            return "no data on it"
        return "the first one has not got as far as where it started"

    def _rotation_inspect(self, rot: _Rotation, stream: str, raw) -> None:
        """Look at a message of the second connection as it is buffered: what
        shows that it works, and where it started. Raises if the venue refused
        a subscription."""
        refused = None
        try:
            msg = json.loads(raw)
            refused = self._subscribe_reply(msg)
            if refused is None:
                payload = self._unwrap(msg)
                if payload is not None:
                    rot.data = True
                    self._rotation_mark(stream, payload, rot.head)
        except Exception:  # noqa: BLE001 - the replay reports what it cannot take
            return
        if refused:
            raise RuntimeError(f"subscribe refused: {refused}")
        if refused == "":
            rot.accepted += 1

    def _give_up_rotation(self, rot: _Rotation, stream: str, why: str, mono: float) -> float:
        """Drop the second connection and stay on the first. Returns when to
        try again."""
        wait = max(self.rotation_retry_s, self._handshake_hold - mono)
        self._event(stream, "rotate",
                    f"second connection {why}; staying on the first, next try in {wait:.0f}s")
        log.warning("%s rotation: second connection %s", stream, why)
        self._abort_rotation(rot, stream)
        return mono + wait

    def _note_handshake_limit(self, stream: str, exc: BaseException) -> None:
        """A handshake refused with a limit status holds every stream's
        handshakes, reconnects and rotations alike, until the venue allows."""
        limited = handshake_limit(exc)
        if not limited:
            return
        status, floor = limited
        self._handshake_hold = max(self._handshake_hold, time.monotonic() + floor)
        self._event(stream, "rate_limit",
                    f"handshake HTTP {status}, next attempt in {floor:.0f}s or later")
        log.error("%s: handshake refused with HTTP %d, waiting %.0fs", stream, status, floor)

    def _start_rotation(self, stream: str, url: str, subscribe: list[str] | None,
                        app_ping: tuple[float, str] | None, seen: set | None = None) -> _Rotation:
        rot = _Rotation()
        if seen is not None:
            rot.seen = seen
        self._event(stream, "rotate", "opening a second connection before the venue's limit")
        log.info("%s: rotating, opening a second connection", stream)
        rot.task = asyncio.create_task(self._rotation_reader(rot, stream, url, subscribe, app_ping),
                                       name=f"rotate:{stream}")
        # held here: the event loop keeps only a weak reference to a task
        self._bg.add(rot.task)
        rot.task.add_done_callback(self._bg.discard)
        return rot

    async def _rotation_reader(self, rot: _Rotation, stream: str, url: str,
                               subscribe: list[str] | None,
                               app_ping: tuple[float, str] | None) -> None:
        """Open and subscribe the second connection, then buffer what it
        sends until _take_over stops this task. A failure is left in
        rot.failed for _consume to see."""
        try:
            cm = self._connect(url)
            ws = await cm.__aenter__()
            rot.cm, rot.ws = cm, ws     # for _abort_rotation to close
            self._event(stream, "rotate", "second connection open")
            rot.wanted = len(subscribe or ()) if self.SUBSCRIBE_REPLIES else 0
            for msg in subscribe or ():
                await ws.send(msg)
            # Ready only once fully subscribed: a hand-over mid-way would
            # leave it on part of the topics.
            rot.opened = time.monotonic()
            last_ping = time.monotonic()
            while not rot.stop:
                if app_ping and time.monotonic() - last_ping >= app_ping[0]:
                    await ws.send(app_ping[1])
                    last_ping = time.monotonic()
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=1)
                except asyncio.TimeoutError:
                    continue
                rot.buffer.append((raw, now_ms()))
                self._rotation_inspect(rot, stream, raw)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            self._note_handshake_limit(stream, exc)
            rot.failed = exc
        finally:
            # A connection not handed over is this task's to close, however
            # it ended: _abort_rotation may have come before rot.cm was set.
            if not rot.taken and rot.cm is not None:
                self._close_later(rot.cm, stream)
                rot.cm = rot.ws = None

    async def _take_over(self, rot: _Rotation) -> _Rotation | None:
        """Stop buffering; the rotation's connection is then the caller's to
        read. None if it failed meanwhile, and then closed. Cancelling a
        pending recv() loses nothing (websockets >= 14): the message stays
        for the next one."""
        assert rot.task is not None
        rot.taken = True
        rot.stop = True
        rot.task.cancel()
        await asyncio.wait([rot.task])
        if rot.failed is None and rot.ws is not None:
            return rot
        rot.taken = False
        if rot.cm is not None:
            self._close_later(rot.cm, "rotation")
            rot.cm = rot.ws = None
        return None

    def _abort_rotation(self, rot: _Rotation, stream: str) -> None:
        # the flag too: on Python <= 3.11 wait_for() may drop the cancel
        rot.stop = True
        if rot.task is not None:
            rot.task.cancel()
        if rot.cm is not None:
            self._close_later(rot.cm, stream)
            rot.cm = rot.ws = None

    def _replay(self, rot: _Rotation, stream: str, st: StreamStats, handle) -> str:
        """Hand a rotation's buffered messages to the handler, in order,
        skipping those the first connection handled. From here until the
        catch-up ends (_consume), _rotating(stream) is True. Returns what
        became of them, for the switch event."""
        self._catchup.add(stream)
        n = dict.fromkeys(PROCESS_OUTCOMES, 0)
        for raw, recv_ms in rot.buffer:
            n[self._process(stream, raw, recv_ms, st, handle, skip=rot.seen)] += 1
        parts = [f"{n['duplicate']} duplicates by key"] if n["duplicate"] else []
        if n["new"]:
            parts.append(f"{n['new']} new")
        if n["unkeyed"]:
            parts.append(f"{n['unkeyed']} to the handler, which skips by sequence what it holds")
        if n["control"]:
            parts.append(f"{n['control']} control replies")
        total = len(rot.buffer)
        rot.buffer.clear()
        return f"{total} buffered" + (": " + ", ".join(parts) if parts else "")

    def _rotating(self, stream: str) -> bool:
        """True while `stream` has just switched connections and may still
        get updates its state already holds. A handler that dedupes by its
        own sequence (an order book's update id) skips those then, instead
        of reading them as a break."""
        return stream in self._catchup

    def _bad_message(self, stream: str, raw, payload, exc: Exception) -> None:
        """A message the stream's handler could not take: skip it and count it.

        Raised out of _consume it would close the connection, lose everything
        sent during the reconnect, and with a venue that keeps sending the same
        malformed message, close it again at once. Every skip is counted in
        StatsD; ops.connection_events gets one row per BAD_MESSAGE_REPORT_S at
        most, with the latest error and message, so a parser broken for every
        message cannot flood it. Such a stream also stops producing rows, and
        its stall watchdog and the Netdata stall alarm see that."""
        self.sd.incr(f"bad_messages.{self.EXCHANGE}.{stream}", 1)
        b = self._bad.setdefault(stream, [0, -math.inf])
        b[0] += 1
        mono = time.monotonic()
        if mono - b[1] >= BAD_MESSAGE_REPORT_S:
            text = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw)
            self._event(stream, "bad_message",
                        f"{int(b[0])} skipped since the last report; latest: "
                        f"{type(exc).__name__}: {exc}; message: {text[:300]}")
            log.error("%s: skipped a message the handler could not take (%d since the "
                      "last report)", stream, b[0], exc_info=exc)
            b[0], b[1] = 0, mono
        try:
            self._on_bad_message(stream, payload)
        except Exception:  # noqa: BLE001
            log.exception("%s: repair after a bad message failed", stream)

    def _on_bad_message(self, stream: str, payload) -> None:
        """Repair state a half-handled message may have left behind. payload
        is the decoded message, or None if it did not even decode. A venue
        whose order book could have taken half an update resets it here."""

    def _repair_hold(self, symbol: str, mono: float) -> float:
        """Seconds the book of `symbol` must wait before its next repair
        after a bad message. 0 means repair now, and counts the repair."""
        last, n = self._repairs.get(symbol, (-math.inf, 0))
        if mono - last >= REPAIR_CALM_S:
            n = 0
        elif n:
            wait = last + min(BACKOFF_MAX_S, 2.0 ** (n - 1)) - mono
            if wait > 0:
                return wait
        self._repairs[symbol] = (mono, n + 1)
        return 0.0

    # ----------------------------------------------------------- order book

    def _depth_resync(self, sync, reason: str) -> None:
        self._event("depth", "resync", f"{sync.symbol}: {reason}")
        log.warning("%s depth resync: %s", sync.symbol, reason)
        self.sd.incr(f"resyncs.{self.EXCHANGE}.depth", 1)

    def _contract_size(self, symbol: str) -> float:
        """Base-asset quantity of one contract; 1 for venues quoting in coins."""
        return 1.0

    def _book_measured(self, sync, agg: dict, mono: float) -> None:
        """Called with every aggregate of a live book; a venue that must
        refresh its book's reach does it here."""

    def _emit_book_rows(self, second: int, mono: float) -> None:
        """One market.book_agg row per book for the second ending at `second`.

        A row is written for every book every second, valid or not: a second
        without a usable book is recorded as such (state=resync, zeros), so the
        archive never has to be read for silence."""
        ex = self.EXCHANGE
        ingest = ch_ts(now_ms())
        event_time = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(second))
        not_ok = 0
        for sync in self.depth.values():
            counters = sync.take_second()
            agg = None
            if sync.live:
                if not sync.bounded:
                    sync.book.prune(self.depth_prune_pct)
                if sync.book.crossed():
                    self._depth_resync(sync, sync.reset("crossed book"))
                else:
                    agg = sync.book.aggregate(BANDS_PCT, mark=self._last_mark.get(sync.symbol),
                                              contract_size=self._contract_size(sync.symbol))
                    if agg is None:
                        # live but a side is empty: nothing to measure, and no
                        # delta will refill a side the book has lost track of
                        self._depth_resync(sync, sync.reset("empty side"))
                    else:
                        self._book_measured(sync, agg, mono)
            if agg is None:
                state = "resync"
            elif counters["resynced"] or not agg["covered_bid_pct"] or not agg["covered_ask_pct"]:
                # resynced within the second, or price has left the range the
                # book is known to cover: the numbers exist but are not the
                # whole truth
                state = "degraded"
            elif mono - sync.last_applied_mono > self.depth_stale_s:
                state = "stale"
            else:
                state = "ok"
            not_ok += state != "ok"
            self._book_quality[sync.symbol].add(state != "ok")
            row = {
                "exchange": ex,
                "symbol": sync.symbol,
                "event_time": event_time,
                "ingest_time": ingest,
                "last_update_time": ch_ts(sync.last_event_ms),
                "seq_first": counters["seq_first"],
                "seq_last": counters["seq_last"],
                "n_updates": counters["n_updates"],
                # Depth beyond the snapshot is learned from deltas over time, so
                # the first minutes of a book understate it; this lets a reader
                # cut them out.
                "book_age_s": max(0, int(mono - sync.live_since_mono)) if sync.live else 0,
                "state": state,
                "collector_version": self.collector_version,
            }
            row.update(agg or empty_aggregate(BANDS_PCT))
            self.sink.write("market.book_agg", row)
        self._count_rows("book_agg", len(self.depth))
        self.sd.gauge(f"book_not_ok.{ex}", not_ok)
        if self._book_quality:
            self.sd.gauge(f"book_not_ok_pct.{ex}",
                          round(max(q.pct() for q in self._book_quality.values()), 2))

    async def _depth_tick_loop(self) -> None:
        """Fires just after each wall-clock second. The clock is the local one,
        kept honest by chrony; a second the loop oversleeps is skipped rather
        than invented, because the book's state at that instant is gone."""
        while True:
            now = time.time()
            boundary = math.floor(now) + 1
            await asyncio.sleep(boundary - now + 0.05)
            self._emit_book_rows(int(boundary), time.monotonic())

    # ------------------------------------------------------- config validation

    def _report_focus(self, status: dict[str, str], trading: str) -> None:
        """Log every focus symbol that does not exist or does not trade.

        A delisted or settling symbol is the quietest possible failure: it is
        spelled correctly, the subscription is accepted, and it simply never
        produces a row. Caught in the field with TONUSDT on Binance, whose
        status had moved to SETTLING - the collector looked perfectly healthy
        while silently covering 19 symbols instead of 20.
        """
        for sym in sorted(self.focus):
            st = status.get(sym)
            if st is None:
                self._event("config", "error", f"{sym} does not exist on {self.EXCHANGE}")
                log.error("focus symbol %s does not exist on this venue", sym)
            elif st != trading:
                self._event("config", "error", f"{sym} status={st}, expect no data")
                log.error("focus symbol %s is %s, not %s - it will produce no data",
                          sym, st, trading)
        tradable = sum(1 for s in self.focus if status.get(s) == trading)
        self._event("config", "subscribed", f"{tradable}/{len(self.focus)} focus symbols tradable")
        log.info("focus universe: %d/%d symbols tradable", tradable, len(self.focus))

    # -------------------------------------------------------------------- run

    def _primed_counters(self) -> list[str]:
        """Counters published at zero from the start, so their charts and the
        alarms watching them exist before anything goes wrong."""
        ex = self.EXCHANGE
        names = [f"rows_total.{ex}"]
        names += [f"bad_messages.{ex}.{s}" for s in self.WS_STREAMS]
        if self.depth:
            names += [f"rows.{ex}.book_agg", f"resyncs.{ex}.depth"]
            if self.WS_STREAMS:
                names.append(f"bad_messages.{ex}.depth")
        return names

    async def _startup(self) -> None:
        """Runs before any stream opens."""

    async def _shutdown(self) -> None:
        """Runs after every task has been cancelled."""

    def _coroutines(self) -> dict[str, Awaitable]:
        """The collector's long-running work, by task name."""
        raise NotImplementedError

    async def run(self) -> None:
        self.sd.prime(*self._primed_counters())
        await self._startup()
        work = self._coroutines()
        if self.depth:
            work["depth_tick"] = self._depth_tick_loop()
        tasks = [asyncio.create_task(c, name=n) for n, c in work.items()]
        try:
            await asyncio.gather(*tasks)
        finally:
            for t in [*tasks, *self._bg]:
                t.cancel()
            await self._shutdown()
            if self.rest:
                await self.rest.close()
