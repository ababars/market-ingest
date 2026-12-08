"""Rotation without a gap: before the venue's forced close a second connection
is opened alongside the first, takes over after the overlap, and every message
is handled once, in order, with no reconnect and no reset of the state that a
reconnect resets.

The connections run on a virtual clock: each one delivers its messages at
their own times, and the clock moves to the earliest message of all open
connections, so two connections interleave as they would live."""

import asyncio, json, logging, sys, time, types
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
try:
    import websockets  # noqa: F401
except ModuleNotFoundError:  # base only calls websockets.connect, replaced here
    sys.modules["websockets"] = types.ModuleType("websockets")

from ingest.exchanges import base
from ingest.exchanges.base import Collector
from ingest.exchanges.binance_um import BinanceUM
from ingest.exchanges.bybit_linear import BybitLinear
import ingest.health as health

logging.disable(logging.CRITICAL)

fails = []
def check(name, got, want):
    if got == want: print(f"  PASS  {name}")
    else: print(f"  FAIL  {name}: got {got!r}, want {want!r}"); fails.append(name)


class Clock:
    t = 1000.0
    def monotonic(self): return self.t

clock = Clock()
fake_time = types.SimpleNamespace(monotonic=clock.monotonic, time=time.time,
                                  strftime=time.strftime, gmtime=time.gmtime)
base.time = fake_time
health.time = fake_time
base.random = types.SimpleNamespace(random=lambda: 0.5)
real_sleep = asyncio.sleep

INF = float("inf")
live: set = set()       # connections open (entered and not closed or dropped)
QUIET = object()        # a script slot: recv() times out here, as wait_for would


class TimedWS:
    """Delivers each (t, msg) of `script` at virtual time t; at `end` the
    venue drops it. The clock only moves to the earliest pending time of all
    open connections, so none runs ahead of another."""
    def __init__(self, script, end=INF, name=""):
        self.script, self.end, self.name = list(script), end, name
        self.sent, self.closed = [], False
    def next_t(self):
        return self.script[0][0] if self.script else self.end
    async def recv(self):
        while True:
            await real_sleep(0)      # a real recv always yields; other tasks run
            nt = self.next_t()
            if nt <= clock.t or nt <= min(w.next_t() for w in live):
                if nt == INF:
                    raise AssertionError(f"{self.name}: virtual time stuck")
                clock.t = max(clock.t, nt)
                if self.script:
                    m = self.script.pop(0)[1]
                    if m is QUIET:
                        raise asyncio.TimeoutError
                    return m
                live.discard(self)
                raise ConnectionResetError(f"{self.name} dropped by the venue")
    async def send(self, m): self.sent.append(m)


class FakeConnect:
    def __init__(self, what): self.what = what
    async def __aenter__(self):
        if isinstance(self.what, Exception):
            raise self.what
        self.what.opened_at = clock.t
        live.add(self.what)
        return self.what
    async def __aexit__(self, *a):
        self.what.closed = True
        live.discard(self.what)
        return False


class FakeSink:
    insert_errors = dropped_rows = 0
    def __init__(self): self.rows = []
    def write(self, table, row): self.rows.append((table, row))
    def queued_rows(self): return 0
    def unknown_columns(self): return 0
    def of(self, table): return [r for t, r in self.rows if t == table]
    def events(self, kind=None):
        return [r for r in self.of("ops.connection_events") if kind is None or r["event"] == kind]


class FakeStatsd:
    def __init__(self): self.counters = {}
    def incr(self, name, n=1): self.counters[name] = self.counters.get(name, 0) + n
    def gauge(self, *a, **k): pass
    def prime(self, *a): pass


class C(Collector):
    """Messages {"id": n}; the id is the rotation key."""
    EXCHANGE = "test"
    def __init__(self, cfg=None):
        self.sink, self.sd = FakeSink(), FakeStatsd()
        super().__init__({"reconnect_after_hours": 10 / 3600, "rotation_overlap_seconds": 3,
                          "rotation_retry_seconds": 5, **(cfg or {})},
                         self.sink, focus=[], sd=self.sd)
    def _rotation_key(self, stream, payload):
        return payload.get("id")


def msgs(first, last, at, step=1.0, key="id"):
    """Messages first..last, the first at time `at`, one per `step` s."""
    return [(at + (i - first) * step, json.dumps({key: i})) for i in range(first, last + 1)]


def run(c, plan, handle, stream="s", stop_after=1, subscribe=None, on_open=None, on_close=None,
        app_ping=None):
    """Run c._ws_loop over `plan` (a TimedWS or exception per connect) until
    `stop_after` reconnect pauses. Returns the pauses and the connect URLs."""
    plan = list(plan)
    pauses, urls = [], []
    live.clear()

    def connect(url, **kw):
        urls.append(url)
        return FakeConnect(plan.pop(0) if plan else ConnectionRefusedError("plan exhausted"))

    async def sleep(s, *a):
        pauses.append(s)
        clock.t += s
        if len(pauses) >= stop_after:
            raise asyncio.CancelledError
        await real_sleep(0)

    async def go():
        base.websockets.connect = connect
        asyncio.sleep = sleep
        try:
            await c._ws_loop(stream, "wss://x", handle, subscribe=subscribe,
                             on_open=on_open, on_close=on_close, app_ping=app_ping)
        except asyncio.CancelledError:
            pass
        finally:
            asyncio.sleep = real_sleep
    asyncio.run(go())
    return pauses, urls


def ids_handler(out):
    return lambda p, recv_ms, nbytes, st: (out.append(p["id"]), st.observe(nbytes=nbytes, rows=1, lag_ms=0, symbol=None))


def details(c):
    return [r["detail"] for r in c.sink.events("rotate")]


# ------------------------------------------------------------------ the loop
#
# Every collector here rotates when a connection is 10 s old, with a 3 s
# overlap and a 5 s retry. A connection that takes over ends before it is
# 10 s old itself, unless the test is about the next rotation.

for name, lag in (("second connection behind the first", 0.6),
                  ("second connection ahead of the first", -0.6),
                  ("both in step", 0.0)):
    print(f"== rotation, {name}")
    clock.t = 1000.0
    c, got, hooks = C(), [], []
    # The first connection: ids 1..40, one a second from t=1001. The rotation
    # starts at 1011 and switches at 1014, long before its drop at 1041.
    a = TimedWS(msgs(1, 40, 1001), end=1041, name="A")
    # The second one opens at 1011 and sends the same stream from id 12 on,
    # shifted by `lag`, until it is dropped at 1020.5.
    b = TimedWS(msgs(12, 19, 1012 + lag), end=1020.5, name="B")
    pauses, urls = run(c, [a, b], ids_handler(got), subscribe=["sub"],
                       on_open=lambda: hooks.append("open"), on_close=lambda: hooks.append("close"))
    check("every id once, in order", got, list(range(1, 20)))
    check("two connections, the second subscribed too", (len(urls), a.sent, b.sent), (2, ["sub"], ["sub"]))
    check("one start, and a reconnect only when the second is dropped",
          (len(c.sink.events("start")), len(c.sink.events("reconnect"))), (1, 1))
    check("on_open once, on_close only when the second ends", hooks, ["open", "close"])
    check("the first connection is closed", a.closed, True)
    check("second opened when the first was 10 s old", b.opened_at, 1011.0)
    check("rotate events", [d.split(":")[0] for d in details(c)],
          ["opening a second connection before the venue's limit", "second connection open",
           "switched to the second connection"])
    if lag > 0:     # switch at 1014: the second one has sent 12 and 13
        # (and on Python <= 3.11 maybe 14 too: wait_for() can drop the cancel
        # as recv() returns, and the reader buffers it before it stops)
        check("the switch says what became of the buffer", details(c)[2] in (
              "switched to the second connection: 2 buffered: 2 duplicates by key",
              "switched to the second connection: 3 buffered: 3 duplicates by key"), True)
    check("the switch closes the first connection",
          [r["detail"] for r in c.sink.events("close")], ["rotated: the first connection"])
    check("catch-up over once the second connection ends", c._catchup, set())

print("== the next rotation is timed from the second connection's opening")
clock.t = 1000.0
c, got = C(), []
a = TimedWS(msgs(1, 30, 1001), name="A")
b = TimedWS(msgs(12, 30, 1012), name="B")
d = TimedWS(msgs(23, 30, 1023), end=1031, name="D")
pauses, urls = run(c, [a, b, d], ids_handler(got))
check("rotated twice, every id once", got, list(range(1, 31)))
check("third connection opened 10 s after the second", d.opened_at, 1022.0)
check("three connections, one start", (len(urls), len(c.sink.events("start"))), (3, 1))

print("== a second connection that fails: stay on the first, try again later")
clock.t = 1000.0
c, got = C(), []
a = TimedWS(msgs(1, 40, 1001), end=1041, name="A")
b = TimedWS(msgs(19, 26, 1019), end=1027.5, name="B")
pauses, urls = run(c, [a, ConnectionRefusedError("refused"), b], ids_handler(got))
check("nothing lost or doubled", got, list(range(1, 27)))
check("failure logged with the retry", details(c)[1],
      "second connection failed: ConnectionRefusedError: refused; staying on the first, next try in 5s")
# seen at 1012, the first message after the failure; retried past 1017
check("tried again 5 s after the failure was seen", b.opened_at, 1018.0)
check("no reconnect pause before the second one ends", pauses, [1.0])

print("== the first connection ends during the overlap: the second takes over early")
clock.t = 1000.0
c, got = C(), []
a = TimedWS(msgs(1, 12, 1001), end=1012.5, name="A")
b = TimedWS(msgs(12, 20, 1012.2), end=1020.9, name="B")
pauses, urls = run(c, [a, b], ids_handler(got))
check("nothing lost or doubled", got, list(range(1, 21)))
check("the early hand-over is logged", details(c)[2].startswith("first connection ended during the overlap"), True)
check("no reconnect for it", len(c.sink.events("reconnect")), 1)

print("== the first connection ends before the second is open: an ordinary reconnect")
clock.t = 1000.0
c, got, hooks = C(), [], []
a = TimedWS(msgs(1, 11, 1001), end=1011.5, name="A")
plan = [a, ConnectionRefusedError("not yet"), TimedWS(msgs(13, 15, 1013), end=1016, name="N")]
pauses, urls = run(c, plan, ids_handler(got), on_open=lambda: hooks.append("open"),
                   on_close=lambda: hooks.append("close"), stop_after=2)
check("reconnected the old way, open/close hooks run", hooks, ["open", "close", "open", "close"])
check("the gap is the outage's", got, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 14, 15])

print("== a stall during the overlap hands over instead of reconnecting")
clock.t = 1000.0
c, got = C({"stall_seconds": {"s": 1.5}}), []
a = TimedWS(msgs(1, 11, 1001) + [(1012, QUIET), (1013, QUIET)], end=1100, name="A")
b = TimedWS(msgs(12, 20, 1012), end=1020.9, name="B")
pauses, urls = run(c, [a, b], ids_handler(got))
check("stall logged", len(c.sink.events("stall")), 1)
check("the second took over", got, list(range(1, 21)))
check("the first closed", a.closed, True)
check("no reconnect for it", len(c.sink.events("reconnect")), 1)

print("== a stall hand-over to a buffer with nothing new: the second one is not stalled at once")
clock.t = 1000.0
c, got = C({"stall_seconds": {"s": 1.5}}), []
a = TimedWS(msgs(1, 12, 1001) + [(1013, QUIET), (1014, QUIET)], end=1100, name="A")
# B repeats id 12, which A handled, and has nothing new until after the switch
b = TimedWS(msgs(12, 12, 1012.1) + msgs(13, 20, 1015), end=1022.9, name="B")
pauses, urls = run(c, [a, b], ids_handler(got))
check("one stall, the first connection's", len(c.sink.events("stall")), 1)
check("the second took over and stayed", got, list(range(1, 21)))
check("no reconnect for it", len(c.sink.events("reconnect")), 1)


def switches(sink):
    return [r["detail"] for r in sink.events("rotate") if r["detail"].startswith("switched")]

print("== a second connection that sends nothing: stay on the first")
clock.t = 1000.0
c, got = C(), []
a = TimedWS(msgs(1, 90, 1001), end=1091, name="A")
b = TimedWS([], name="B")
pauses, urls = run(c, [a, b], ids_handler(got))
check("no switch", switches(c.sink), [])
check("everything the first one sent", got, list(range(1, 91)))
check("given up 60 s past the overlap", details(c)[2],
      "second connection not confirmed in 63s: no data on it; staying on the first, next try in 5s")
check("the silent one is closed", b.closed, True)

print("== a silent second connection on a sparse stream takes over: silence is normal there")
clock.t = 1000.0
c, got = C(), []
a = TimedWS(msgs(1, 40, 1001), end=1041, name="A")
b = TimedWS([], end=1020, name="B")
run(c, [a, b], ids_handler(got), stream="force_order")
check("switched after the overlap", switches(c.sink), ["switched to the second connection: 0 buffered"])

print("== the first connection ends while the second is silent: an ordinary reconnect")
clock.t = 1000.0
c, got, hooks = C(), [], []
a = TimedWS(msgs(1, 12, 1001), end=1012.5, name="A")
b = TimedWS([], name="B")
n = TimedWS(msgs(14, 16, 1014), end=1017, name="N")
run(c, [a, b, n], ids_handler(got), on_open=lambda: hooks.append("open"),
    on_close=lambda: hooks.append("close"), stop_after=2)
check("no switch to the silent one", switches(c.sink), [])
check("reconnected, state reset by the hooks", hooks, ["open", "close", "open", "close"])


class Limited(Exception):
    response = types.SimpleNamespace(status_code=429, headers={"Retry-After": "600"})

print("== a handshake refused with a limit status: Retry-After holds for the rotation too")
clock.t = 1000.0
c, got = C(), []
a = TimedWS(msgs(1, 40, 1001), end=1041, name="A")
pauses, urls = run(c, [a, Limited("HTTP 429")], ids_handler(got))
check("logged as a rate limit", [r["detail"] for r in c.sink.events("rate_limit")],
      ["handshake HTTP 429, next attempt in 600s or later"])
check("no second try inside Retry-After", len(urls), 2)
check("the retry says how long", details(c)[1].endswith("next try in 599s"), True)
check("the reconnect after the first drops waits it out too", pauses, [570.0])

class IdleWS:
    """Open, and never sends anything."""
    def __init__(self): self.sent, self.closed = [], False
    def next_t(self): return INF
    async def recv(self): await asyncio.Event().wait()
    async def send(self, m): self.sent.append(m)

class SlowConnect(FakeConnect):
    """A handshake that takes a few turns of the event loop."""
    async def __aenter__(self):
        for _ in range(3):
            await real_sleep(0)
        return await super().__aenter__()

print("== a rotation given up, while connecting or once open: no connection, no task left")
for name, turns in (("while connecting", 1), ("once open", 10)):
    async def abort_after(turns=turns):
        live.clear()
        c, w = C(), IdleWS()
        base.websockets.connect = lambda url, **kw: SlowConnect(w)
        rot = c._start_rotation("s", "wss://x", None, None)
        held = rot.task in c._bg
        for _ in range(turns):
            await real_sleep(0)
        opened = w in live
        c._abort_rotation(rot, "s")
        for _ in range(10):
            await real_sleep(0)
        return held, opened, rot.stop, w in live, rot.task.done(), rot.task in c._bg
    check(f"{name}: task held until done, then closed and released",
          asyncio.run(abort_after()), (True, name == "once open", True, False, True, False))

print("== a handshake ban seen on another stream holds this stream's rotation too")
clock.t = 1000.0
c, got = C(), []
c._handshake_hold = 1020.0          # as if another stream had been refused
a = TimedWS(msgs(1, 40, 1001), end=1041, name="A")
b = TimedWS(msgs(20, 30, 1020), end=1030.9, name="B")
run(c, [a, b], ids_handler(got))
check("second connection opened only once the ban is over", b.opened_at, 1021.0)
check("every id once", got, list(range(1, 31)))

print("== a second connection that opens behind the first: no duplicate, no wait")
clock.t = 1000.0
c, got = C(), []
# 50 messages a second, so its first 50 ids all came on A before the rotation
a = TimedWS(msgs(1, 2000, 1001, step=0.02), end=1041, name="A")
lag = 2.5
first_b = round((1011.1 - lag - 1001) / 0.02) + 1
b = TimedWS([(t + lag, m) for t, m in msgs(first_b, 2000, 1011.1 - lag, step=0.02)], end=1022, name="B")
run(c, [a, b], ids_handler(got))
check("switched at the end of the overlap", [d.split(":")[0] for d in switches(c.sink)],
      ["switched to the second connection"])
check("every id once, in order", got, list(range(1, got[-1] + 1)))
check("nothing given up", [d for d in details(c) if "not confirmed" in d], [])

print("== the switch fails between the replay and the read: no catch-up left behind")
clock.t = 1000.0
c, rotating = C(), []
real_event = c._event
def failing_event(stream, event, detail=""):
    if event == "rotate" and detail.startswith("switched"):
        raise RuntimeError("sink broken")
    real_event(stream, event, detail)
c._event = failing_event
a = TimedWS(msgs(1, 40, 1001), end=1041, name="A")
b = TimedWS(msgs(12, 20, 1012), end=1100, name="B")
n = TimedWS(msgs(21, 25, 1021), end=1026, name="N")
def note(p, recv_ms, nbytes, st):
    if p["id"] >= 21:
        rotating.append(c._rotating("s"))
    st.observe(nbytes=nbytes, rows=1, lag_ms=0, symbol=None)
run(c, [a, b, n], note, stop_after=2)
check("the next connection is not in catch-up", rotating, [False] * 5)


class SlowSendWS(TimedWS):
    """send() yields, as a real one does on a busy socket: long enough
    here for the first connection to drop mid-way through the subscribe."""
    async def send(self, m):
        self.sent.append(m)
        for _ in range(3):
            await real_sleep(0)

print("== the first connection ends while the second is still subscribing: no half-subscribed hand-over")
clock.t = 1000.0
c, got = C(), []
subs = ["sub1", "sub2", "sub3"]
a = TimedWS(msgs(1, 11, 1001), end=1011, name="A")
b = SlowSendWS(msgs(12, 20, 1012), end=1020.9, name="B")
n = TimedWS(msgs(13, 15, 1013), end=1016, name="N")
pauses, urls = run(c, [a, b, n], ids_handler(got), subscribe=subs, stop_after=2)
check("dropped mid-subscribe, as the test means", 0 < len(b.sent) < len(subs), True)
check("no switch to the half-subscribed one",
      [d for d in details(c) if d.startswith("switched")], [])
check("an ordinary reconnect, fully subscribed", (len(c.sink.events("start")), n.sent), (2, subs))


class PingFailWS(TimedWS):
    """Its app ping fails from `fail_at` on: the connection is gone."""
    fail_at = INF
    async def send(self, m):
        if m == "ping" and clock.t >= self.fail_at:
            live.discard(self)
            raise ConnectionResetError(f"{self.name} gone on ping")
        self.sent.append(m)

print("== the first connection fails on its app ping during the overlap: the second takes over")
clock.t = 1000.0
c, got = C(), []
a = PingFailWS(msgs(1, 30, 1001), end=1041, name="A")
a.fail_at = 1012.5
b = TimedWS(msgs(12, 20, 1012), end=1020.9, name="B")
pauses, urls = run(c, [a, b], ids_handler(got), app_ping=(1.0, "ping"))
check("nothing lost or doubled", got, list(range(1, 21)))
check("the early hand-over is logged", any(d.startswith("first connection ended during the overlap")
                                           for d in details(c)), True)
check("no reconnect for it", len(c.sink.events("reconnect")), 1)

print("== after the switch nothing holds the rotation (its buffer, its keys)")
import gc
clock.t = 1000.0
c, got, alive = C(), [], []
a = TimedWS(msgs(1, 40, 1001), end=1041, name="A")
b = TimedWS(msgs(12, 20, 1012), end=1020.9, name="B")
def counting(p, recv_ms, nbytes, st):
    got.append(p["id"])
    st.observe(nbytes=nbytes, rows=1, lag_ms=0, symbol=None)
    if p["id"] == 19:            # on B, past its catch-up at 1017
        alive.append(rotations() - before)
def rotations():
    gc.collect()
    return sum(isinstance(o, base._Rotation) for o in gc.get_objects())
before = rotations()     # earlier tests may leave some behind
pauses, urls = run(c, [a, b], counting)
check("every id once", got, list(range(1, 21)))
check("no rotation alive on the second connection", alive, [0])

print("== cancelled during the overlap: the second connection is closed too")
clock.t = 1000.0
c, got = C(), []
a = TimedWS(msgs(1, 30, 1001), name="A")
b = TimedWS(msgs(12, 30, 1012), name="B")
def handle(p, *rest):
    got.append(p["id"])
    if p["id"] == 12:
        raise asyncio.CancelledError
async def cancelled():
    live.clear()
    plan = iter([FakeConnect(a), FakeConnect(b)])
    base.websockets.connect = lambda url, **kw: next(plan)
    try:
        await c._ws_loop("s", "wss://x", handle)
    except asyncio.CancelledError:
        pass
    for _ in range(5):
        await real_sleep(0)          # background closes
asyncio.run(cancelled())
check("both connections closed", (a.closed, b.closed), (True, True))
check("stop logged", len(c.sink.events("stop")), 1)


# ------------------------------------------------------------- the venues

def bn_make():
    sink = FakeSink()
    c = BinanceUM({"depth": {"enabled": True, "symbols": ["BTCUSDT"]},
                   "reconnect_after_hours": 10 / 3600, "rotation_overlap_seconds": 3},
                  sink, focus=["BTCUSDT"], sd=FakeStatsd())
    return c, sink

def bn_depth(u, b=None):
    return {"e": "depthUpdate", "E": 1_789_029_900_000 + u, "T": 1_789_029_900_000 + u,
            "s": "BTCUSDT", "U": u, "u": u, "pu": u - 1,
            "b": [[f"{99 - (u % 7) * 0.1:.1f}", str(u)]], "a": [["101.0", "1"]]}

def bn_stream(first, last, at, lag=0.0):
    wrap = lambda e: json.dumps({"stream": "btcusdt@depth@100ms", "data": e})
    return [(at + (u - first) + lag, wrap(bn_depth(u))) for u in range(first, last + 1)]

for name, lag in (("behind", 0.6), ("ahead", -0.6)):
    print(f"== Binance depth: rotation with the second connection {name}, no resync")
    clock.t = 1000.0
    c, sink = bn_make()
    sync = c.depth["BTCUSDT"]
    # Live from a snapshot already; on_open would reset it (a fresh start is
    # not what is tested here, and the loop tests show on_open does not run
    # at a rotation).
    sync.on_snapshot({"lastUpdateId": 101, "bids": [["99.0", "1"]], "asks": [["101.0", "1"]]})
    c._depth_open = True
    a = TimedWS(bn_stream(101, 140, 1001), end=1041, name="A")
    b = TimedWS(bn_stream(112, 120, 1012, lag), end=1020.9, name="B")
    trail = []
    def handle(p, *rest, _c=c, _s=sync):
        _c._handle_depth(p, *rest)
        trail.append(_s.book.last_update_id)
    run(c, [a, b], handle, stream="depth", on_close=c._depth_on_close)
    check("the book never steps back", all(x <= y for x, y in zip(trail, trail[1:])), True)
    # the reference: the same events on one connection
    ref = type(sync)("BTCUSDT")
    ref.on_snapshot({"lastUpdateId": 101, "bids": [["99.0", "1"]], "asks": [["101.0", "1"]]})
    for u in range(101, 121):
        ref.on_event(bn_depth(u))
    check("no resync", ([r["detail"] for r in sink.events("resync")], sync.resyncs), ([], 0))
    check("book on the last update id", sync.book.last_update_id, 120)
    check("same book as one connection would give", (sync.book.bids, sync.book.asks),
          (ref.book.bids, ref.book.asks))

print("== Binance trades: no duplicate and no false sequence gap across the rotation")
for lag in (0.6, -0.6):
    clock.t = 1000.0
    c, sink = bn_make()
    trade = lambda a_id: json.dumps({"stream": "btcusdt@aggTrade", "data": {
        "e": "aggTrade", "E": 1_789_029_900_000 + a_id, "s": "BTCUSDT", "a": a_id, "p": "100",
        "q": "1", "f": a_id, "l": a_id, "T": 1_789_029_900_000 + a_id, "m": False}})
    a = TimedWS([(1000 + i, trade(500 + i)) for i in range(1, 41)], end=1041, name="A")
    b = TimedWS([(1000 + i + lag, trade(500 + i)) for i in range(12, 21)], end=1020.9, name="B")
    run(c, [a, b], c._handle_agg, stream="agg_trade")
    ids = [r["agg_id"] for r in sink.of("market.trades")]
    check(f"lag {lag:+}: every trade once, in order", ids, list(range(501, 521)))
    check(f"lag {lag:+}: no sequence gap", sink.of("ops.sequence_gaps"), [])

print("== Binance liquidations and mark price: keys tell the copies apart")
c, _ = bn_make()
liq = {"e": "forceOrder", "E": 5, "o": {"s": "BTCUSDT", "T": 4, "S": "SELL", "q": "1", "p": "9", "z": "1"}}
check("same liquidation, same key", c._rotation_key("force_order", liq),
      c._rotation_key("force_order", json.loads(json.dumps(liq))))
check("another liquidation, another key", c._rotation_key("force_order", {**liq, "E": 6}) ==
      c._rotation_key("force_order", liq), False)
check("mark array keyed by its second", c._rotation_key("mark_price", [{"E": 7, "s": "BTCUSDT"}]), (7, "BTCUSDT"))
check("depth left to the book", c._rotation_key("depth", bn_depth(1)), None)


def by_make():
    sink = FakeSink()
    c = BybitLinear({"depth": {"enabled": True, "symbols": ["BTCUSDT"], "levels": 50},
                     "reconnect_after_hours": 10 / 3600, "rotation_overlap_seconds": 3},
                    sink, focus=["BTCUSDT"], sd=FakeStatsd())
    return c, sink

def by_level(u):
    return [[f"{99 - (u % 7) * 0.1:.1f}", str(u)]]

def by_book_msg(kind, u, book=None):
    if kind == "snapshot":
        b, a = book
    else:
        b, a = by_level(u), [["101.0", str(u % 3 + 1)]]
    return {"topic": "orderbook.50.BTCUSDT", "type": kind, "ts": 1_789_029_900_000 + u,
            "cts": 1_789_029_900_000 + u, "data": {"s": "BTCUSDT", "b": b, "a": a, "u": u, "seq": 9000 + u}}

def by_reference(last):
    """Book after update `last` on one connection, from a snapshot at 100."""
    from ingest.exchanges.bybit_linear_depth import BybitBook
    ref = BybitBook("BTCUSDT", 50)
    ref.on_message(by_book_msg("snapshot", 100, ([["99.0", "1"]], [["101.0", "1"]])))
    for u in range(101, last + 1):
        ref.on_message(by_book_msg("delta", u))
    return ref

for name, lag in (("behind", 0.6), ("ahead", -0.6)):
    print(f"== Bybit depth: rotation with the second connection {name}, opening snapshot skipped")
    clock.t = 1000.0
    c, sink = by_make()
    sync = c.depth["BTCUSDT"]
    first = [(1000.5, json.dumps(by_book_msg("snapshot", 100, ([["99.0", "1"]], [["101.0", "1"]]))))]
    first += [(1000 + (u - 100), json.dumps(by_book_msg("delta", u))) for u in range(101, 141)]
    # The second connection opens at 1011 with a snapshot of the book at u=110
    # (taken behind what the first one has applied), then the deltas after it.
    snap = by_reference(110).book
    second = [(1011.1, json.dumps(by_book_msg("snapshot", 110, (
        [[str(p), str(q)] for p, q in snap.bids.items()], [[str(p), str(q)] for p, q in snap.asks.items()]))))]
    second += [(1000 + (u - 100) + lag, json.dumps(by_book_msg("delta", u))) for u in range(111, 121)]
    a = TimedWS(first, end=1041, name="A")
    b = TimedWS(second, end=1020.9, name="B")
    trail = []
    def handle(p, *rest, _c=c, _s=sync):
        _c._handle_depth(p, *rest)
        trail.append(_s.book.last_update_id)
    run(c, [a, b], handle, stream="depth", on_open=c._depth_on_open, on_close=c._depth_on_close)
    check("the book never steps back to the second connection's snapshot",
          all(x <= y for x, y in zip(trail, trail[1:])), True)
    ref = by_reference(120)
    # resyncs counts the reset at the first open too, before any snapshot
    check("no resync after going live", ([r["detail"] for r in sink.events("resync")], sync.resyncs), ([], 1))
    check("book on the last update id", sync.book.last_update_id, 120)
    check("same book as one connection would give", (sync.book.bids, sync.book.asks),
          (ref.book.bids, ref.book.asks))
    check("synced once, at the start", len(sink.events("synced")), 1)
    sw = [r["detail"] for r in sink.events("rotate") if r["detail"].startswith("switched")]
    check("no key for depth: the switch says the book dedupes",
          sw and sw[0].endswith("to the handler, which skips by sequence what it holds"), True)

print("== Bybit depth: outside a rotation a snapshot still replaces the book (u = 1 after a restart)")
c, sink = by_make()
sync = c.depth["BTCUSDT"]
st = c._stat("depth")
c._handle_depth(by_book_msg("snapshot", 500, ([["99.0", "1"]], [["101.0", "1"]])), 0, 1, st)
c._handle_depth(by_book_msg("snapshot", 1, ([["98.0", "1"]], [["102.0", "1"]])), 0, 1, st)
check("restart snapshot loaded", (sync.book.last_update_id, sorted(sync.book.bids)), (1, [98.0]))

print("== Bybit trades: no duplicate across the rotation")
for lag in (0.6, -0.6):
    clock.t = 1000.0
    c, sink = by_make()
    tr = lambda i: json.dumps({"topic": "publicTrade.BTCUSDT", "type": "snapshot", "ts": 1_789_029_900_000 + i,
                               "data": [{"T": 1_789_029_900_000 + i, "s": "BTCUSDT", "S": "Buy", "v": "1",
                                         "p": "100", "i": f"uuid-{i}", "seq": 7000 + i}]})
    a = TimedWS([(1000 + i, tr(i)) for i in range(1, 41)], end=1041, name="A")
    # the second connection opens with the reply to its subscription
    reply = json.dumps({"success": True, "ret_msg": "", "op": "subscribe", "req_id": "agg_trade"})
    b = TimedWS([(1011.05, reply)] + [(1000 + i + lag, tr(i)) for i in range(12, 21)],
                end=1020.9, name="B")
    run(c, [a, b], c._handle_trade, stream="agg_trade")
    check(f"lag {lag:+}: every trade once, in order",
          [r["trade_id"] for r in sink.of("market.trades")], [f"uuid-{i}" for i in range(1, 21)])
    sw = [r["detail"] for r in sink.events("rotate") if r["detail"].startswith("switched")]
    check(f"lag {lag:+}: the subscription reply is counted as such, not as a trade",
          sw[0].split(": ", 1)[1].endswith("duplicates by key, 1 control replies"), True)

print("== Bybit tickers: the second connection's snapshot does not set the state back")
for lag in (0.6, -0.6):
    clock.t = 1000.0
    c, sink = by_make()
    hooks = []
    tk = lambda i, kind="delta", **f: json.dumps({"topic": "tickers.BTCUSDT", "type": kind,
                                                  "ts": 1_789_029_900_000 + i * 1000,
                                                  "data": {"symbol": "BTCUSDT", **f}})
    first = [(1000.5, tk(0, "snapshot", markPrice="100", indexPrice="100"))]
    first += [(1000 + i, tk(i, markPrice=str(100 + i))) for i in range(1, 41)]
    # opens at 1011 with a snapshot as of 1010.5: mark 110, index as at start
    second = [(1011.1, tk(10.5, "snapshot", markPrice="110", indexPrice="100"))]
    second += [(1000 + i + lag, tk(i, markPrice=str(100 + i))) for i in range(11, 21)]
    a = TimedWS(first, end=1041, name="A")
    b = TimedWS(second, end=1020.9, name="B")
    marks = []
    def handle(p, recv_ms, nbytes, st, _c=c):
        _c._handle_ticker(p, recv_ms, nbytes, st)
        marks.append(_c._tickers["BTCUSDT"]["markPrice"])
    run(c, [a, b], handle, stream="mark_price", on_open=lambda: hooks.append("open"),
        on_close=c._mark_reset)
    seq = [float(m) for m in marks]
    check(f"lag {lag:+}: mark never goes back", all(x <= y for x, y in zip(seq, seq[1:])), True)
    check(f"lag {lag:+}: ends on the last mark", seq[-1], 120.0)

print("== Bybit trades and liquidations: keys")
c, _ = by_make()
check("trade batch keyed by its trade ids",
      c._rotation_key("agg_trade", {"topic": "publicTrade.BTCUSDT", "data": [{"i": "x"}, {"i": "y"}]}),
      ("publicTrade.BTCUSDT", ("x", "y")))
check("tickers left to the handler", c._rotation_key("mark_price", {"topic": "tickers.BTCUSDT", "data": {}}), None)
check("depth left to the book", c._rotation_key("depth", by_book_msg("delta", 5)), None)

print("== Bybit: the second connection takes over only with every subscription accepted")
def by_trade(i):
    return json.dumps({"topic": "publicTrade.BTCUSDT", "type": "snapshot", "ts": 1_789_029_900_000 + i,
                       "data": [{"T": 1_789_029_900_000 + i, "s": "BTCUSDT", "S": "Buy", "v": "1",
                                 "p": "100", "i": f"uuid-{i}", "seq": 7000 + i}]})
def by_reply(ok):
    return json.dumps({"success": ok, "ret_msg": "" if ok else "handler not found",
                       "op": "subscribe", "req_id": "agg_trade"})
for name, replies, want in (
        ("refused", [True, False], "second connection failed: RuntimeError: subscribe refused: "
                                   "handler not found; staying on the first"),
        ("one reply missing", [True], "second connection not confirmed in 63s: 1 of 2 "
                                      "subscriptions accepted; staying on the first"),
        ("both accepted", [True, True], "")):
    clock.t = 1000.0
    c, sink = by_make()
    a = TimedWS([(1000 + i, by_trade(i)) for i in range(1, 91)], end=1091, name="A")
    b = TimedWS([(1011.05 + k / 100, by_reply(ok)) for k, ok in enumerate(replies)]
                + [(1000 + i, by_trade(i)) for i in range(12, 91)], end=1091.5, name="B")
    run(c, [a, b], c._handle_trade, stream="agg_trade", subscribe=["s1", "s2"])
    got = [r["trade_id"] for r in sink.of("market.trades")]
    check(f"{name}: every trade once", got, [f"uuid-{i}" for i in range(1, 91)])
    check(f"{name}: switched only if accepted", len(switches(sink)), 0 if want else 1)
    if want:
        check(f"{name}: the event says why",
              any(r["detail"].startswith(want) for r in sink.events("rotate")), True)

print("== Bybit depth: a u = 1 restart snapshot replaces the book during the catch-up too")
OLD = ([["99.0", "1"]], [["101.0", "1"]])
NEW = ([["98.0", "7"]], [["102.0", "7"]])
def by_epoch_msg(kind, u, t, book=None):
    """An orderbook message whose matching-engine time is virtual time t: it
    goes on growing across a restart, as Bybit's cts does, while u starts over."""
    m = by_book_msg(kind, u, book)
    m["cts"] = m["ts"] = 1_789_029_900_000 + int(t * 1000)
    return m
for name, at in (("after the switch", 15), ("in the buffer", 12)):
    clock.t = 1000.0
    c, sink = by_make()
    sync = c.depth["BTCUSDT"]
    def delta(u, t):
        m = by_epoch_msg("delta", u, t)
        m["data"] = {"s": "BTCUSDT", "b": [], "a": [], "u": u, "seq": 1}
        return m
    def feed(first, lag):
        """Updates 100 + t, restarting from a snapshot with u = 1 at t = at."""
        return [(1000 + t + lag, json.dumps(
            delta(100 + t, t) if t < at else
            by_epoch_msg("snapshot", 1, t, NEW) if t == at else delta(1 + t - at, t)))
                for t in range(first, 22)]
    a = TimedWS([(1000.5, json.dumps(by_epoch_msg("snapshot", 100, 0.5, OLD)))] + feed(1, 0),
                end=1041, name="A")
    b = TimedWS([(1011.1, json.dumps(by_epoch_msg("snapshot", 110, 10, OLD)))] + feed(11, 0.2),
                end=1022, name="B")
    run(c, [a, b], c._handle_depth, stream="depth", on_open=c._depth_on_open)
    check(f"{name}: no resync", [r["detail"] for r in sink.events("resync")], [])
    check(f"{name}: the restarted book", (sync.book.last_update_id, sorted(sync.book.bids)),
          (22 - at, [98.0]))

print("== Bybit depth: the first connection past a restart, the second not yet: no step back")
for lag in (0.5, 2.5):       # B's restart snapshot before / after the switch at 1014
    clock.t = 1000.0
    c, sink = by_make()
    sync = c.depth["BTCUSDT"]
    def feed(first, lag, at=12):
        out = []
        for t in range(first, 22):
            if t < at:
                m = by_epoch_msg("delta", 100 + t, t)
            elif t == at:
                m = by_epoch_msg("snapshot", 1, t, NEW)
            else:
                m = {**by_epoch_msg("delta", 1 + t - at, t), }
                m["data"] = {"s": "BTCUSDT", "b": [], "a": [], "u": 1 + t - at, "seq": 1}
            out.append((1000 + t + lag, json.dumps(m)))
        return out
    a = TimedWS([(1000.5, json.dumps(by_epoch_msg("snapshot", 100, 0.5, OLD)))] + feed(1, 0),
                end=1041, name="A")
    b = TimedWS([(1011.1, json.dumps(by_epoch_msg("snapshot", 110, 10, OLD)))] + feed(11, lag),
                end=1024.9, name="B")
    times, bids = [], []
    def handle(p, *rest, _c=c, _s=sync):
        _c._handle_depth(p, *rest)
        times.append(_s.last_event_ms)
        bids.append(sorted(_s.book.bids))
    run(c, [a, b], handle, stream="depth", on_open=c._depth_on_open)
    after = bids[next(i for i, t in enumerate(times) if t >= 1_789_029_900_000 + 12_000):]
    check(f"lag {lag}: the book never goes back in time", all(x <= y for x, y in zip(times, times[1:])), True)
    check(f"lag {lag}: never the old book after the restart", all(b == [98.0] for b in after), True)
    check(f"lag {lag}: no resync", [r["detail"] for r in sink.events("resync")], [])
    check(f"lag {lag}: on the restarted sequence", sync.book.last_update_id, 22 - 12)

print("== Bybit tickers: two messages in the same millisecond, told apart by cs")
c, sink = by_make()
st = c._stat("mark_price")
tick = lambda cs, mark, kind="delta": {"topic": "tickers.BTCUSDT", "type": kind, "ts": 1_789_029_900_000,
                                       "cs": cs, "data": {"symbol": "BTCUSDT", "markPrice": mark}}
c._handle_ticker(tick(10, "100", "snapshot"), 0, 1, st)
c._catchup.add("mark_price")
c._handle_ticker(tick(10, "99"), 0, 1, st)       # the second connection's copy
c._handle_ticker(tick(11, "101"), 0, 1, st)      # newer, same millisecond
check("the copy skipped, the newer one merged", c._tickers["BTCUSDT"]["markPrice"], "101")

print("== Binance mark price: a message from an earlier minute does not close a minute again")
c, sink = bn_make()
st = c._stat("mark_price")
mk = lambda sym, e: [{"e": "markPriceUpdate", "E": e, "s": sym, "p": "1", "i": "1", "P": "1",
                      "r": "0", "T": e + 1000}]
base_ms = 60_000 * 29_816_000
for minute, sec in ((0, 10), (1, 5), (0, 59), (1, 6)):
    t_ms = base_ms + minute * 60_000 + sec * 1000
    c._handle_mark(mk("ZZZUSDT", t_ms), t_ms, 1, st)
check("one minute closed, once", len([r for r in sink.of("market.mark_price") if r["sampled"]]), 1)
check("the older message does not replace the newer one waiting",
      c._pending_mark["ZZZUSDT"]["event_time"], health.ch_ts(base_ms + 66_000))

print("== Binance trades: a second connection further behind than its keys reach")
clock.t = 1000.0
c, sink = bn_make()
c.rotation_overlap_s = 3
trade = lambda a_id: json.dumps({"stream": "btcusdt@aggTrade", "data": {
    "e": "aggTrade", "E": 1_789_029_900_000 + a_id, "s": "BTCUSDT", "a": a_id, "p": "100",
    "q": "1", "f": a_id, "l": a_id, "T": 1_789_029_900_000 + a_id, "m": False}})
a = TimedWS([(1000 + i, trade(500 + i)) for i in range(1, 41)], end=1041, name="A")
# B opens at 1011 with trades A had at 1005 (before the keys were kept), 1.8 s behind
b = TimedWS([(1011.05 + k * 0.05, trade(505 + k)) for k in range(5)]
            + [(1000 + i + 1.8, trade(500 + i)) for i in range(10, 21)], end=1021.9, name="B")
run(c, [a, b], c._handle_agg, stream="agg_trade")
check("every trade once", [r["agg_id"] for r in sink.of("market.trades")], list(range(501, 521)))
check("no sequence gap", sink.of("ops.sequence_gaps"), [])

print("== the first connection further behind than the overlap: wait for it, lose nothing")
clock.t = 1000.0
c, sink = bn_make()
sync = c.depth["BTCUSDT"]
sync.on_snapshot({"lastUpdateId": 101, "bids": [["99.0", "1"]], "asks": [["101.0", "1"]]})
c._depth_open = True
a = TimedWS(bn_stream(101, 140, 1001, 5.0), end=1041, name="A")
b = TimedWS(bn_stream(112, 125, 1012), end=1025.9, name="B")
run(c, [a, b], c._handle_depth, stream="depth")
check("Binance depth: switched, no resync",
      (len(switches(sink)), [r["detail"] for r in sink.events("resync")]), (1, []))
check("Binance depth: book on the last update id", sync.book.last_update_id, 125)

clock.t = 1000.0
c, sink = bn_make()
trade = lambda a_id: json.dumps({"stream": "btcusdt@aggTrade", "data": {
    "e": "aggTrade", "E": 1_789_029_900_000 + a_id, "s": "BTCUSDT", "a": a_id, "p": "100",
    "q": "1", "f": a_id, "l": a_id, "T": 1_789_029_900_000 + a_id, "m": False}})
a = TimedWS([(1000 + i + 5.0, trade(500 + i)) for i in range(1, 41)], end=1041, name="A")
b = TimedWS([(1000 + i, trade(500 + i)) for i in range(12, 21)], end=1020.9, name="B")
run(c, [a, b], c._handle_agg, stream="agg_trade")
check("Binance trades: every one", [r["agg_id"] for r in sink.of("market.trades")],
      list(range(501, 521)))
check("Binance trades: switched", len(switches(sink)), 1)

print()
print("ALL PASSED" if not fails else f"FAILURES: {fails}")
raise SystemExit(1 if fails else 0)
