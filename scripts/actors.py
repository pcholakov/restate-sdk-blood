#!/usr/bin/env python3
"""Runs e2e_actors/main.blood, against a stand-in for Restate that controls when each message and the close
arrive, and against a real server with actors (the `restate-server` on PATH) in a temporary directory.

Builds nothing: run scripts/build-core.sh and `blood build e2e_actors -o target/e2e_actors` first.
Usage: scripts/actors.py [case ...]
"""
import json, pathlib, re, signal, socket, subprocess, sys, tempfile, threading, time
from concurrent.futures import ThreadPoolExecutor

import e2e
from e2e import eq, eventually, field, http, key, ok, stop

ROOT = pathlib.Path(__file__).resolve().parent.parent
BINARY = ROOT / "target" / "e2e_actors"
ONLY = sys.argv[1:]
PROTOCOL = "application/vnd.restate.invocation.explicitrecovery.v1"
START, SHUTDOWN, ERROR, END, HEARTBEAT, CALL, SEND, CANCEL, RESULT, SIGNAL = 0x0000, 0x0001, 0x0002, 0x0003, 0x0004, 0x0420, 0x0420, 0x0422, 0x8000, 0x8001


SDK, SERVED = e2e.SDK, e2e.SIGNED


def start_sdk(port):
    return e2e.start_sdk(port, BINARY)


# ── Restate's side, by hand ──────────────────────────────────────────────────────────────────


def fields(body):
    """The last value of each field."""
    def read():
        nonlocal at
        n = shift = 0
        while True:
            b = body[at]
            at += 1
            n |= (b & 127) << shift
            shift += 7
            if b < 128:
                return n
    at, out = 0, {}
    while at < len(body):
        tag = read()
        n = read()
        if tag & 7:
            at += n
            n = body[at - n:at]
        out[tag >> 3] = n
    return out


def frame(kind, flags, stream, body):
    return len(body).to_bytes(3, "big") + bytes([kind, flags]) + stream.to_bytes(4, "big") + body


class Connection:
    """As much of an HTTP/2 client as it takes to have many attempts on one connection, as Restate does."""

    def __init__(self, port):
        self.socket = socket.create_connection(("127.0.0.1", port))
        self.attempts, self.sending = {}, threading.Lock()
        # Windows that never fill up.
        wide = 1 << 30
        self.write(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + frame(4, 0, 0, b"\0\x04" + wide.to_bytes(4, "big")) + frame(8, 0, 0, wide.to_bytes(4, "big")))
        threading.Thread(target=self.read, daemon=True).start()

    def write(self, data):
        with self.sending:
            self.socket.sendall(data)

    def open(self, attempt, path):
        text = lambda s: bytes([len(s)]) + s.encode()
        # `:method: POST` and `:scheme: http` from HPACK's static table, then literals.
        head = b"\x83\x86" + b"".join(b"\0" + text(k) + text(v) for k, v in {":path": path, ":authority": "localhost", "content-type": PROTOCOL}.items())
        with self.sending:
            stream = 2 * len(self.attempts) + 1
            self.attempts[stream] = attempt
            self.socket.sendall(frame(1, 4, stream, head))
        return stream

    def read(self):
        source = self.socket.makefile("rb")
        try:
            while head := source.read(9):
                body = source.read(int.from_bytes(head[:3], "big"))
                kind, flags, attempt = head[3], head[4], self.attempts.get(int.from_bytes(head[5:], "big"))
                if kind == 4 and not flags & 1:
                    self.write(frame(4, 1, 0, b""))
                if attempt and kind == 0:
                    attempt.receive(body)
                if attempt and (kind == 3 or kind in (0, 1) and flags & 1):
                    attempt.finish("reset" if kind == 3 else "ended")
        except OSError:
            pass
        for a in self.attempts.values():
            a.finish("cut off")


class Attempt:
    """One attempt. What the SDK sends is kept with the time it came."""

    def __init__(self, handler, body=None, key="k", number=1, cancelled=0, on=None):
        start = field(1, b"0123456789abcdefghijklmn") + field(2, b"inv_test") + field(3, key.encode()) + field(16, number) + field(17, 17) + field(18, cancelled)
        if body is not None:
            start += field(5, field(1, json.dumps(body).encode()))
        self.data, self.got, self.over, self.how, self.more = b"", [], None, None, threading.Condition()
        self.connection = on or Connection(SDK)
        self.stream = self.connection.open(self, f"/invoke/Probe/{handler}")
        self.send(START, start)

    def send(self, ty, body):
        self.connection.write(frame(0, 0, self.stream, ty.to_bytes(2, "big") + b"\0\0" + len(body).to_bytes(4, "big") + body))

    def answer(self, call, value):
        self.send(RESULT, field(1, call[11]) + field(5, field(1, json.dumps(value).encode())))

    def identify(self, call, id):
        self.send(RESULT, field(1, call[10]) + field(7, id.encode()))

    def close(self):
        self.connection.write(frame(0, 1, self.stream, b""))
        return time.time()

    def receive(self, chunk):
        with self.more:
            self.data += chunk
            while len(self.data) >= 8 and len(self.data) >= (end := 8 + int.from_bytes(self.data[4:8], "big")):
                self.got.append((time.time(), int.from_bytes(self.data[:2], "big"), fields(self.data[8:end])))
                self.data = self.data[end:]
            self.more.notify_all()

    def finish(self, how):
        with self.more:
            if not self.over:
                self.over, self.how = time.time(), how
            self.more.notify_all()

    def wait(self, ty, n=1, seconds=5):
        """The first `n` messages of type `ty`."""
        with self.more:
            self.more.wait_for(lambda: len(self.of(ty)) >= n or self.over, seconds)
            assert len(self.of(ty)) >= n, f"no {ty:#06x} x {n}, {self.how}: {[hex(m[1]) for m in self.got]}"
            return self.of(ty)[:n]

    def of(self, ty):
        return [m[2] for m in self.got if m[1] == ty]

    def types(self):
        return [m[1] for m in self.got if m[1] != HEARTBEAT]

    def ended(self, seconds=5):
        """When the response ended, which it has to do properly."""
        with self.more:
            assert self.more.wait_for(lambda: self.over, seconds), f"still open: {[hex(m[1]) for m in self.got]}"
        eq(self.how, "ended")
        return self.over


def value(end):
    return json.loads(fields(end[1])[1])


def log(key):
    a = Attempt("log", key=key)
    lines = value(a.wait(END)[0])
    a.close()
    a.ended()
    return lines


def case_reverse_order():
    a = Attempt("two_calls", [1, 2])
    one, two = a.wait(CALL, 2)
    eq((one[1], one[2], fields(one[4])[1]), (b"Helper", b"nap", b"1"))
    a.answer(two, "second")
    time.sleep(0.1)
    eq(a.types(), [CALL, CALL])
    a.answer(one, "first")
    eq(value(a.wait(END)[0]), "first, second")
    eq(a.over, None)
    a.close()
    a.ended()
    eq(a.types(), [CALL, CALL, END])


def case_close_while_it_computes():
    k = key()
    a = Attempt("work", 1500, key=k)
    time.sleep(0.5)
    closed = a.close()
    assert a.ended() - closed < 0.3, "the shutdown had to wait for the handler"
    eq(a.types(), [SHUTDOWN])
    # The next attempt runs beside what is left of this one.
    b = Attempt("work", 1, key=k, number=2)
    eq(value(b.wait(END)[0]), 2)
    b.close()
    b.ended()
    eq(log(k), ["2 in time"])
    # The old handler gets nothing out any more.
    eventually(lambda: len(log(k)) == 2)
    eq(log(k), ["2 in time", "1 too late"])


def case_close_races_an_action():
    k = key()
    for i in range(20):
        a = Attempt("chatter", key=k)
        a.wait(SEND)
        time.sleep(i * 0.001)
        a.close()
        a.ended()
        types = a.types()
        eq((types[-1], set(types[:-1])), (SHUTDOWN, {SEND}))
        eq(a.of(SHUTDOWN)[0].get(1, 0), 0)
        lines = eventually(lambda: (l := log(k))[i:] and l)
        eq(lines[i], f"stopped after {len(types) - 1}")


def case_unread_result_at_a_close():
    a = Attempt("call_then_work", 1000)
    a.answer(a.wait(CALL)[0], "unread")
    time.sleep(0.2)
    a.close()
    a.ended()
    eq((a.types(), a.of(SHUTDOWN)[0].get(1, 0)), ([CALL, SHUTDOWN], 0))
    # What a handler waits for is taken, so that Restate knows that nothing was missed.
    b = Attempt("two_calls", [1, 2])
    b.answer(b.wait(CALL, 2)[1], "read")
    time.sleep(0.2)
    b.close()
    b.ended()
    eq((b.types(), b.of(SHUTDOWN)[0][1]), ([CALL, CALL, SHUTDOWN], 1))


def case_routes_by_protocol():
    def post(path, content_type):
        curl = ["curl", "-s", "--http2-prior-knowledge", "-X", "POST", "-H", f"content-type: {content_type}", "-w", " %{http_code}", f"http://127.0.0.1:{SDK}/invoke/{path}"]
        return subprocess.run(curl, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=5).stdout
    for path, content_type in (("Probe/work", "application/vnd.restate.invocation.v5"), ("Probe/log", ""), ("Helper/nap", PROTOCOL)):
        assert post(path, content_type).endswith(" 415"), (path, content_type, post(path, content_type))


def case_lost_streams():
    """A handler whose stream or connection is gone can't act any more either."""
    for lose in (lambda a: a.connection.write(frame(3, 0, a.stream, b"\0\0\0\x08")), lambda a: a.connection.socket.shutdown(socket.SHUT_RDWR)):
        k = key()
        a = Attempt("work", 400, key=k)
        time.sleep(0.2)
        lose(a)
        eq(eventually(lambda: log(k)), ["1 too late"])


def case_cancel_before_a_call_has_its_id():
    a = Attempt("cancelled", {"work_ms": 0, "nap_ms": 1, "keyed": False, "end": "return"})
    call = a.wait(CALL)[0]
    a.send(SIGNAL, field(2, 1))
    note = a.wait(CALL, 2)[1]
    a.identify(note, "inv_note")
    a.answer(a.wait(CALL, 3)[2], "napped 1")
    time.sleep(0.2)
    eq(a.types(), [CALL, CALL, CALL])
    # The end waits for the id, or the call would go on.
    a.identify(call, "inv_1gdJBtdVEcM942bjcDmb1c1khoaJe11Hbz")
    eq(a.wait(CANCEL)[0][1], b"inv_1gdJBtdVEcM942bjcDmb1c1khoaJe11Hbz")
    eq(value(a.wait(END)[0]), "compensated")
    eq(a.types()[-2:], [CANCEL, END])
    a.close()
    a.ended()


def case_heartbeats():
    """They come while the handler works, and not while it waits."""
    a = Attempt("call_then_work", 1000)
    call = a.wait(CALL)[0]
    time.sleep(1.9)
    beats = [t for t, ty, _ in a.got if ty == HEARTBEAT]
    assert 3 <= len(beats) <= 5 and beats[-1] - a.got[0][0] < 1.1, [t - a.got[0][0] for t in beats]
    a.answer(call, "done")
    eq(value(a.wait(END)[0]), "done")
    a.close()
    a.ended()


def case_sigterm():
    """Attempts end with a shutdown, whatever their handlers do, so that Restate starts them again at once."""
    port = e2e.free_ports(1)[0]
    p = start_sdk(port)
    both = Connection(port)
    busy, waits = Attempt("work", 700, on=both), Attempt("two_calls", [1, 2], on=both)
    waits.wait(CALL, 2)
    time.sleep(0.2)
    start = time.time()
    p.send_signal(signal.SIGTERM)
    for a in (busy, waits):
        # The response ends before the connection does.
        assert a.ended() - start < 0.4, "the shutdown had to wait"
        eq(a.types()[-1], SHUTDOWN)
    eq(p.wait(5), 0)


def case_crowd():
    """Actors that wait take only some of the threads. The others stand in line, and are kept alive there."""
    port = e2e.free_ports(1)[0]
    p = start_sdk(port)
    try:
        connection = Connection(port)
        crowd = [Attempt("two_calls", [i, i], on=connection) for i in range(200)]
        time.sleep(1.5)
        running = [a for a in crowd if a.of(CALL)]
        line = [a for a in crowd if not a.of(CALL)]
        assert 5 < len(running) < 150, f"{len(running)} of {len(crowd)} run"
        assert all(a.of(HEARTBEAT) for a in line), "an attempt in line wasn't kept alive"
        assert not any(a.over for a in crowd), "a waiting attempt was sent away"
        # A close gives the thread to the next in line, and one in line is answered too.
        line[-1].close()
        line[-1].ended()
        eq(line[-1].types(), [SHUTDOWN])
        running[0].close()
        running[0].ended()
        eq(line[0].wait(CALL, 2) and len([a for a in line if a.of(CALL)]), 1)
        # Everybody gets there in the end.
        def serve(a):
            for call in a.wait(CALL, 2, 20):
                a.answer(call, "x")
            eq(value(a.wait(END, 1, 20)[0]), "x, x")
            a.close()
            a.ended()
        with ThreadPoolExecutor(200) as pool:
            list(pool.map(serve, running[1:] + line[:-1]))
    finally:
        stop(p)


# ── A real server ────────────────────────────────────────────────────────────────────────────


def probe(path, body=None, **kw):
    return e2e.call(f"Probe/{path}", body, **kw)


def lines(k):
    return ok(f"Probe/{k}/log")


def starts(k):
    return len([l for l in lines(k) if l.startswith("start")])


def query(sql):
    def rows():
        status, got = http(e2e.ADMIN, "query", {"query": sql}, headers={"accept": "application/json"})
        # A server that has just started can't look into every partition yet.
        return got if status == 200 else None
    return eventually(rows)["rows"]


def invocation(k, handler):
    """The invocation of an actor's handler, once it is there."""
    found = eventually(lambda: query(f"SELECT id, status FROM sys_invocation WHERE target_service_key = '{k}' AND target_handler_name = '{handler}'"))
    return found[0]


def callees(id):
    return query(f"SELECT id, status, completion_result, completion_failure FROM sys_invocation WHERE invoked_by_id = '{id}' AND target_handler_name = 'nap'")


def cancel(id):
    status, got = http(e2e.ADMIN, f"invocations/{id}/cancel", method="PATCH")
    assert status in (200, 202), (status, got)


def served_registration():
    _, got = http(e2e.ADMIN, "services/Probe", method="GET")
    eq((got["ty"], got["inactivity_timeout"]), ("VirtualObject", "600ms"))
    kinds = {h["name"]: h["ty"] for h in got["handlers"]}
    eq((kinds["work"], kinds["log"]), ("Exclusive", "Shared"))


def served_busy():
    """However long a handler works, it is one attempt. Views run beside it."""
    k = key()
    with ThreadPoolExecutor(1) as pool:
        start = time.time()
        busy = pool.submit(ok, f"Probe/{k}/work", 3000)
        time.sleep(0.5)
        eq((ok(f"Probe/{k}/ask", 1), lines(k)), ("napped 1", []))
        assert not busy.done()
        eq(busy.result(20), 1)
        assert time.time() - start < 4, f"{time.time() - start}s"
    eventually(lambda: lines(k) == ["1 in time", "sent by 1"])


def served_suspension():
    k = key()
    with ThreadPoolExecutor(1) as pool:
        waits = pool.submit(ok, f"Probe/{k}/keyed_calls", [2500, 1500])
        id = invocation(k, "keyed_calls")["id"]
        eventually(lambda: invocation(k, "keyed_calls")["status"] == "suspended", 3)
        eq(waits.result(20), ["napped 2500", "napped 1500"])
    # Once more for each answer, unless both came at once. With their keys, the calls aren't repeated.
    assert 2 <= starts(k) <= 3, lines(k)
    eq(len(callees(id)), 2)


def served_calls():
    k = key()
    eq(ok(f"Probe/{k}/two_calls", [150, 50]), "napped 150, napped 50")
    eq(ok(f"Probe/{k}/race"), [1, 0])
    eq(ok(f"Probe/{k}/nest", 5), 5)
    eq(ok(f"Probe/{k}/cancels"), "409 cancelled")
    status, got = probe(f"{k}/fails")
    eq((status, got["message"]), (418, "I'm a teapot"))
    eq(probe(f"{k}/work", "text")[0], 400)
    eq(ok(f"Probe/{k}/ask", -1), "500 no nap of -1")


def cancelled_case(plan, cancel_when, want, log, starts_wanted=1):
    k = key()
    plan = {"work_ms": 0, "nap_ms": 30_000, "keyed": False, "end": "return", **plan}
    with ThreadPoolExecutor(1) as pool:
        got = pool.submit(probe, f"{k}/cancelled", plan)
        id = invocation(k, "cancelled")["id"]
        eventually(lambda: cancel_when(k, id))
        cancel(id)
        status, answer = got.result(20)
    eq((status, answer if status == 200 else answer["message"]), want)
    # The note arrives when it does.
    eventually(lambda: "noted" in lines(k))
    eq([l for l in lines(k) if l != "noted"], log)
    return id


COMPENSATED = ["409 cancelled", "napped 1", "end true"]


def served_cancel_while_it_waits():
    """The wait fails and the call is cancelled. What follows works, and the handler's value counts."""
    id = cancelled_case({}, lambda k, id: callees(id), (200, "compensated"), ["start false"] + COMPENSATED)
    calls = sorted(callees(id), key=lambda c: c["completion_result"])
    eq([c["completion_result"] for c in calls], ["failure", "success"])
    assert "cancel" in calls[0]["completion_failure"].lower(), calls


def served_cancel_while_it_works():
    """The next call fails before it is made."""
    started = lambda k, id: starts(k)
    id = cancelled_case({"work_ms": 1000}, started, (200, "compensated"), ["start false"] + COMPENSATED)
    eq(len(callees(id)), 1)


def served_cancelled_handlers_that_fail():
    """They end as cancelled, and aren't tried again."""
    for end in ("retry", "terminal"):
        cancelled_case({"end": end}, lambda k, id: callees(id), (409, "cancelled"), ["start false"] + COMPENSATED)


def served_cancel_while_suspended():
    """The next attempt knows from the start."""
    suspended = lambda k, id: invocation(k, "cancelled")["status"] == "suspended"
    id = cancelled_case({"keyed": True}, suspended, (200, "compensated"), ["start false", "ended", "start true"] + COMPENSATED)
    # The call it was suspended on isn't cancelled.
    eq(sorted(str(c.get("completion_result")) for c in callees(id)), ["None", "success"])


def served_sends():
    k = key()
    eq(ok(f"Probe/{k}/twice"), ["the first attempt", "seen"])
    eventually(lambda: len(lines(k)) == 3)
    eq(sorted(lines(k)), ["keyed", "plain", "plain"])
    k, start = key(), time.time()
    eq(probe(f"{k}/send_later", 800), (200, ""))
    assert time.time() - start < 0.7
    eventually(lambda: lines(k) == ["later"])
    assert time.time() - start >= 0.8


def served_signals():
    """They are kept in order, and an attempt that starts over reads them again from the first."""
    k = key()
    with ThreadPoolExecutor(1) as pool:
        listening = pool.submit(ok, f"Probe/{k}/listen")
        id = eventually(lambda: lines(k))[0]
        for value in ("one", None, "three"):
            eventually(lambda: invocation(k, "listen")["status"] == "suspended")
            ok(f"Probe/{key()}/tell", {"id": id, "value": value})
            time.sleep(0.2)
        eq(listening.result(20), ["one", "500 no news", "three"])
    assert len(lines(k)) >= 3, lines(k)


def served_cancelled_signal():
    k = key()
    with ThreadPoolExecutor(1) as pool:
        listening = pool.submit(probe, f"{k}/listen")
        eventually(lambda: lines(k))
        id = invocation(k, "listen")["id"]
        cancel(id)
        for value in ("a", "b", "c"):
            ok(f"Probe/{key()}/tell", {"id": id, "value": value})
        # The one read that was cancelled had the first value's place.
        eq(listening.result(20)[1][0], "409 cancelled")


def alone_nested_crowd():
    """Actors that wait for actors, more of them than may run at once. Suspending them makes room."""
    start = time.time()
    with ThreadPoolExecutor(300) as pool:
        nests = [pool.submit(ok, f"Probe/{key()}/nest", 2, timeout=55) for _ in range(150)]
        waits = [pool.submit(ok, f"Probe/{key()}/keyed_calls", [2000], timeout=55) for _ in range(150)]
        # Others still get their turn.
        eq(ok("Helper/nap", 1), "napped 1")
        assert time.time() - start < 2, "a plain handler had to wait for the actors"
        eq([n.result() for n in nests], [2] * 150)
        eq([w.result() for w in waits], [["napped 2000"]] * 150)


def alone_restart(sig=signal.SIGTERM):
    """What was under way goes on in the next process, at once if the last one could say goodbye."""
    global served
    keys = [key() for _ in range(8)]
    with ThreadPoolExecutor(16) as pool:
        busy = [pool.submit(ok, f"Probe/{k}/work", 1500, timeout=30) for k in keys]
        waits = [pool.submit(ok, f"Probe/{k}/keyed_calls", [1500], timeout=30) for k in (key() for _ in range(8))]
        time.sleep(0.4)
        stop(served, sig)
        served = start_sdk(SERVED)
        assert all(b.result() >= 1 for b in busy)
        eq([w.result() for w in waits], [["napped 1500"]] * 8)
    for k in keys:
        assert lines(k)[0].endswith("in time"), lines(k)


def alone_restart_after_kill():
    alone_restart(signal.SIGKILL)


# ── Processes ────────────────────────────────────────────────────────────────────────────────


def main():
    global served
    named = lambda kind: {n[len(kind):]: f for n, f in globals().items() if n.startswith(kind) and (not ONLY or n[len(kind):] in ONLY)}
    wire, shared, alone = named("case_"), named("served_"), named("alone_")
    assert len({**wire, **shared, **alone}) >= len(ONLY), f"no such case among {ONLY}"
    failed = []

    def run(name, f):
        start = time.time()
        try:
            f()
            print(f"ok    {name} ({time.time() - start:.1f}s)", flush=True)
        except Exception as e:
            failed.append(name)
            print(f"FAIL  {name}: {type(e).__name__}: {str(e)[:600]}", flush=True)

    with tempfile.TemporaryDirectory(prefix="restate-blood-actors-") as tmp:
        tmp = pathlib.Path(tmp)
        processes = [start_sdk(SDK)]
        try:
            if shared or alone:
                served = start_sdk(SERVED)
                processes.append(e2e.start_server(tmp))
                eventually(lambda: http(e2e.ADMIN, "health", method="GET")[0] == 200)
                status, got = http(e2e.ADMIN, "deployments", {"uri": f"http://127.0.0.1:{SERVED}"})
                assert status == 201, got
                # The first call also waits for the partitions to get going.
                ok("Helper/nap", 1)
            with ThreadPoolExecutor(32) as pool:
                list(pool.map(lambda c: run(*c), [*wire.items(), *shared.items()]))
            for name, f in alone.items():
                run(name, f)
            if shared or alone:
                processes.append(served)
        finally:
            for p in processes:
                p.terminate()
            for p in processes:
                try:
                    p.wait(10)
                except subprocess.TimeoutExpired:
                    p.kill()
            if failed and (tmp / "server.log").exists():
                log = re.sub(r"\x1b\[[0-9;]*m", "", (tmp / "server.log").read_text())
                print("\n".join(l for l in log.splitlines() if "WARN restate_invoker" in l or "ERROR" in l)[-3000:])
    print(f"{len(failed)} failed" if failed else "all passed")
    sys.exit(bool(failed))


main()
