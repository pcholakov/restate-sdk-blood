#!/usr/bin/env python3
"""Runs e2e/main.blood against a real restate-server (found on PATH) in a temporary directory.

Builds nothing: run scripts/build-core.sh, `blood build e2e -o target/e2e` and
`blood build e2e_actors -o target/e2e_actors` first.
Usage: scripts/e2e.py [--experimental] [case ...]

With --experimental the server runs service protocol 7 and scoped calls, which it leaves off by default.
"""
import json, os, pathlib, re, signal, socket, subprocess, sys, tempfile, time, urllib.error, urllib.request, uuid
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parent.parent
BINARY = ROOT / "target" / "e2e"
EXPERIMENTAL = "--experimental" in sys.argv
ONLY = [a for a in sys.argv[1:] if not a.startswith("--")]


def free_ports(n):
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


NODE, INGRESS, ADMIN, SDK, SIGNED = free_ports(5)


def http(port, path, body=None, headers=None, method=None, timeout=30):
    """Returns (status, decoded JSON or text)."""
    data = None if body is None else json.dumps(body).encode()
    h = dict(headers or {})
    if data is not None:
        h["content-type"] = "application/json"
    req = urllib.request.Request(f"http://127.0.0.1:{port}/{path}", data=data, headers=h, method=method or "POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            status, raw = r.status, r.read()
    except urllib.error.HTTPError as e:
        status, raw = e.code, e.read()
    try:
        return status, json.loads(raw)
    except ValueError:
        return status, raw.decode(errors="replace")


def call(path, body=None, **kw):
    return http(INGRESS, path, body, **kw)


def ok(path, body=None, **kw):
    status, got = call(path, body, **kw)
    assert status == 200, f"{path}: {status} {got}"
    return got


def field(number, value):
    """One protobuf field: a varint or length-delimited bytes."""
    def varint(n):
        return bytes([n & 127 | 128]) + varint(n >> 7) if n > 127 else bytes([n])
    return varint(number << 3) + varint(value) if isinstance(value, int) else varint(number << 3 | 2) + varint(len(value)) + value


def attempt(handler, body, upload=0, seconds=8):
    """Runs one attempt of a Suite handler the way the server does, but with curl as the client."""
    message = lambda ty, data: ty.to_bytes(2, "big") + b"\0\0" + len(data).to_bytes(4, "big") + data
    start = message(0x0000, field(1, b"0123456789abcdefghijklmn") + field(2, b"inv_test") + field(3, 1) + field(9, 7))
    request = start + message(0x0400, field(14, field(1, body.encode())))
    # The header of a message that never completes, so that more input is always welcome.
    request += b"\x04\x00\0\0\x7f\xff\xff\xff" + bytes(upload) if upload else b""
    curl = ["curl", "-s", "--http2-prior-knowledge", "-T", "-", "-X", "POST", "-o", os.devnull, "-m", str(seconds), "-w", "%{size_download} %{http_code} %{size_upload}",
            "-H", "content-type: application/vnd.restate.invocation.v5", f"http://127.0.0.1:{SDK}/invoke/Suite/{handler}"]
    return subprocess.run(curl, input=request, capture_output=True, timeout=seconds + 5).stdout.decode()


def key():
    return uuid.uuid4().hex


def eventually(check, seconds=15):
    end = time.time() + seconds
    while True:
        got = check()
        if got:
            return got
        assert time.time() < end, f"still {got!r} after {seconds}s"
        time.sleep(0.1)


def eq(got, want):
    assert got == want, f"got {got!r}, want {want!r}"


# ── Cases ────────────────────────────────────────────────────────────────────────────────────


def case_echo():
    p = {"left": "héllo \"q\" \n ☃", "right": [1, -2, 9007199254740993], "note": None}
    eq(ok("Suite/echo", p), p)
    eq(ok("Suite/echo", {**p, "note": "x"})["note"], "x")


def case_unit_and_rename():
    eq(call("Suite/nothing"), (200, ""))
    eq(ok("Suite/renamedHandler"), "ok")


def case_bad_input():
    status, got = call("Suite/echo", {"left": 1})
    eq(status, 400)
    assert "cannot decode JSON" in got["message"], got


def case_large_payload():
    text = "0123456789abcdef" * (5 * 1024 * 1024 // 16)
    assert ok("Suite/blob", text) == text, "5 MiB did not round-trip"


def case_sleep():
    start = time.time()
    eq(ok("Suite/nap", 700), "rested")
    assert time.time() - start >= 0.7


def case_terminal():
    status, got = call("Suite/terminal")
    eq((status, got["message"]), (418, "I'm a teapot"))
    eq(ok("Suite/catches"), "418 I'm a teapot")


def case_retries():
    eq(ok("Suite/flaky", 3), 4)
    eq(ok("Suite/flaky_run", 3), 4)


def case_run_failures():
    eq(ok("Suite/run_gives_up"), "gave up: always")
    status, got = call("Suite/run_terminal")
    eq((status, got["message"]), (402, "card declined"))


def case_run_retry_delay():
    start = time.time()
    eq(ok("Suite/delayed_run", 5), 3)
    assert time.time() - start >= 1.2, "after_ms was ignored"
    # The delay replaces the interval, not the limit.
    status, got = call("Suite/delayed_run", 2)
    eq((status, got["message"]), (500, "later"))


def case_replay():
    eq(ok("Suite/run_once"), 1)
    eq(ok("Suite/deterministic"), True)


def case_typed_requests():
    source, other = key(), key()
    eq(ok(f"Store/{source}/forward", other), 2)
    eq(ok(f"Store/{source}/count"), 2)
    eq(ok(f"Store/{other}/get"), source)
    eq(ok(f"Store/{source}/read_other", other), 2)


def case_state():
    k = key()
    eq(ok(f"Store/{k}/get"), None)
    ok(f"Store/{k}/add", 2)
    ok(f"Store/{k}/put", "v")
    eq(ok(f"Store/{k}/add", 3), 5)
    eq(sorted(ok(f"Store/{k}/keys")), ["n", "v"])
    eq(ok(f"Store/{k}/count"), 5)
    eq(call(f"Store/{k}/wipe")[0], 200)
    eq((ok(f"Store/{k}/get"), ok(f"Store/{k}/keys")), (None, []))
    eq(ok("Store/a%20b/key_is"), "a b")


def case_calls():
    eq(ok("Suite/fan_out", 30), sum(range(30)))
    eq(ok("Suite/race"), 1)
    eq(ok("Suite/call_unit", key()), 0)
    eq(ok("Suite/idempotent", key()), 10)
    eq(ok("Suite/dynamic", key()), "stored")


def case_looks_twice():
    eq(ok("Suite/looks_twice", key(), timeout=15), [True] * 4)


def case_names_like_routes():
    eq(ok("Suite/health", timeout=8), "healthy")
    eq(ok("Suite/discover", timeout=8), "discovered")


def case_wait_timeout():
    eq(ok("Suite/timed_call", 20), "napped 20")
    # The timeout outlasts the server's 300 ms inactivity window, forcing replay.
    eq(ok("Suite/timed_call", 3000), None)
    status, got = call("Suite/timed_call", -20)
    eq((status, got["message"]), (500, "no nap of -20"))


def case_peek_nothing():
    eq(ok("Suite/peek_nothing"), [True, True])


def case_winners():
    # With both done, the first of the arguments wins.
    eq(ok("Suite/winners"), [1, 0, 0])


def case_large_response():
    """curl grants the stream a window beyond what Blood's HTTP/2 sends in one go."""
    size, code, _ = attempt("large", "8").split()
    assert code == "200" and int(size) > 8 << 20, f"got {size} bytes with status {code}"


def case_backpressure():
    """A handler that reads no input gets no more of it than a stream's window."""
    start = time.time()
    sent = int(attempt("busy", "2500", upload=64 << 20, seconds=2).split()[2])
    assert 0 < sent < 4 << 20, f"took {sent} bytes without reading them"
    # A handler that is done lets the rest of its request drain.
    size, code, sent = attempt("nothing", "", upload=8 << 20).split()
    assert code == "200" and int(sent) > 8 << 20, (size, code, sent)


def case_wait_ok():
    eq(ok("Suite/any_ok", [-50, 900, 400]), 2)
    eq(ok("Suite/any_ok", [-400, -50]), None)
    eq(ok("Suite/any_ok", []), None)
    eq(ok("Suite/all_ok", [400, 50]), ["napped 400", "napped 50"])
    eq(ok("Suite/all_ok", []), [])
    start = time.time()
    status, got = call("Suite/all_ok", [20_000, -50])
    eq((status, got["message"]), (500, "no nap of -50"))
    assert time.time() - start < 10, "waited for the other calls"


def case_signals():
    k = key()
    with ThreadPoolExecutor(1) as pool:
        listening = pool.submit(ok, "Suite/listen", k)
        id = eventually(lambda: ok(f"Store/{k}/get"))
        eq(call("Suite/signal", id)[0], 200)
        eq(listening.result(20), ["one", "two", "that's all"])


def case_error_metadata():
    eq(ok("Suite/metadata"), ["409", "by=ann", "since=monday", "402", "reason=run"])


def case_settings():
    """What the annotations set reaches the server, which acts on it."""
    _, tuned = http(ADMIN, "services/Tuned", method="GET")
    times = ("inactivity_timeout", "abort_timeout", "journal_retention", "idempotency_retention")
    eq([tuned[t] for t in times], ["2m", "1m 30s", "3d", "12h"])
    eq(tuned["retry_policy"], {"initial_interval": "20ms", "exponentiation_factor": 1.5, "max_attempts": 3, "max_interval": "1s", "on_max_attempts": "Kill"})
    hidden = next(h for h in tuned["handlers"] if h["name"] == "hidden")
    eq((hidden["public"], hidden["enable_lazy_state"], hidden["inactivity_timeout"]), (False, True, "0s"))
    eq(hidden["retry_policy"], {"max_attempts": 7, "on_max_attempts": "Pause"})
    _, approval = http(ADMIN, "services/Approval", method="GET")
    eq(approval["workflow_completion_retention"], "2h")

    eq(call("Tuned/hopeless", timeout=10)[0], 500)
    assert call("Tuned/hidden")[0] >= 400, "ingress_private was ignored"
    eq(ok("Tuned/reveals"), "found")


def case_scope():
    if EXPERIMENTAL:
        eq(ok("Suite/scoped", "tenant-1"), ["tenant-1", "gold"])
    eq(ok("Suite/scope_is"), [None, None])


def case_send():
    k = key()
    assert ok("Suite/send_later", k).startswith("inv_")
    eventually(lambda: ok(f"Store/{k}/count") == 1)
    eventually(lambda: ok(f"Store/{k}/count") == 11)


def case_cancel_and_attach():
    eq(ok("Suite/cancels")[:3], "409")
    eq(ok("Suite/attaches"), "rested")
    eq(ok("Suite/attach_workflow", key()), [None, "approved by bob", "approved by bob"])
    eq(ok("Suite/attach_idempotent", key()), [None, "rested", "rested", "rested"])
    status, got = call("Suite/attach_nothing")
    eq(status, 500)
    assert "idempotency key" in got["message"], got


def case_awakeable():
    for how in ("ingress", "reject", "handler"):
        k = key()
        with ThreadPoolExecutor(1) as pool:
            waiting = pool.submit(call, "Suite/awakeable", k)
            id = eventually(lambda: ok(f"Store/{k}/get"))
            if how == "ingress":
                call(f"restate/awakeables/{id}/resolve", "hi")
            elif how == "reject":
                http(INGRESS, f"restate/awakeables/{id}/reject", "no")
            else:
                call("Suite/resolve", id)
            status, got = waiting.result(20)
        if how == "reject":
            assert status == 500, (status, got)
        else:
            eq((status, got), (200, "hi" if how == "ingress" else "from a handler"))
    status, got = call("Suite/rejected")
    eq((status, got["message"]), (500, "nope"))


def case_workflow():
    k, r = key(), key()
    ok_send = lambda k: http(INGRESS, f"Approval/{k}/run/send")
    ok_send(k), ok_send(r)
    eq(ok(f"Approval/{k}/peek"), None)
    call(f"Approval/{k}/approve", "ann")
    eq(http(INGRESS, f"restate/workflow/Approval/{k}/attach", method="GET"), (200, "approved by ann"))
    eq(ok(f"Approval/{k}/peek"), "ann")
    eq(ok(f"Approval/{k}/notes"), [k, k, "asked"])
    call(f"Approval/{r}/refuse", "too pricey")
    status, got = http(INGRESS, f"restate/workflow/Approval/{r}/attach", method="GET")
    eq((status, got["message"]), (500, "too pricey"))


def case_headers():
    eq(ok("Suite/headers", headers={"x-test": "yes"}), "yes")


def case_ingress_client():
    env = {**os.environ, "INGRESS_URL": f"http://127.0.0.1:{INGRESS}/", "KEY": key(), **({"SCOPES": "1"} if EXPERIMENTAL else {})}
    got = subprocess.run([str(BINARY)], env=env, capture_output=True, text=True, timeout=60)
    eq((got.returncode, got.stderr), (0, ""))


def case_concurrency():
    k = key()
    with ThreadPoolExecutor(64) as pool:
        naps = [pool.submit(ok, "Suite/nap", 300) for _ in range(300)]
        adds = [pool.submit(ok, f"Store/{k}/add", 1) for _ in range(200)]
        assert all(n.result(50) == "rested" for n in naps)
        eq(sorted(a.result(50) for a in adds), list(range(1, 201)))


def case_crowd():
    """More handlers wait at once than there are threads. Restate suspends none of them, so the endpoint has to."""
    query = {"query": "SELECT count(*) AS n FROM sys_invocation WHERE target_handler_name = 'doze' AND status = 'suspended'"}
    def suspended():
        status, got = http(ADMIN, "query", query, headers={"accept": "application/json"})
        # A server that has just started can't look into every partition yet.
        return got["rows"][0]["n"] if status == 200 else 0
    with ThreadPoolExecutor(600) as pool:
        dozes = [pool.submit(ok, "Suite/doze", 12_000, timeout=60) for _ in range(600)]
        eventually(lambda: suspended() >= 300, 10)
        start = time.time()
        eq(ok("Suite/renamedHandler"), "ok")
        assert time.time() - start < 2, "a new call had to wait for the sleepers"
        assert not any(d.done() for d in dozes), "the sleepers were done already"
        assert all(d.result(60) == "rested" for d in dozes)


def case_unfinished_requests():
    """Requests that never arrive in full take no threads from the others."""
    frame = lambda kind, flags, stream, body: len(body).to_bytes(3, "big") + bytes([kind, flags]) + stream.to_bytes(4, "big") + body
    text = lambda s: bytes([len(s)]) + s.encode()
    # `:method: POST` and `:scheme: http` from HPACK's static table, then literals.
    head = b"\x83\x86" + b"".join(b"\0" + text(k) + text(v) for k, v in {
        ":path": "/invoke/Suite/renamedHandler", ":authority": "localhost", "content-type": "application/vnd.restate.invocation.v5"}.items())
    peers = [socket.create_connection(("127.0.0.1", SDK)) for _ in range(3)]
    try:
        for p in peers:
            p.sendall(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + frame(4, 0, 0, b""))
            p.sendall(b"".join(frame(1, 4, 1 + 2 * i, head) for i in range(200)))
        time.sleep(1)
        start = time.time()
        eq(ok("Suite/renamedHandler", timeout=10), "ok")
        # A new connection gets a thread too.
        curl = ["curl", "-s", "-m", "5", "--http2-prior-knowledge", f"http://127.0.0.1:{SDK}/health"]
        eq(subprocess.run(curl, capture_output=True, text=True).stdout, "ok")
        assert time.time() - start < 5, "a new call had to wait for the unfinished ones"
    finally:
        for p in peers:
            p.close()


def case_actors_are_refused():
    """A server without the explicit recovery protocol doesn't take an actor, and says why."""
    port = free_ports(1)[0]
    actors = start_sdk(port, ROOT / "target" / "e2e_actors")
    try:
        status, got = http(ADMIN, "deployments", {"uri": f"http://127.0.0.1:{port}"})
        assert status >= 400 and "needs a Restate server with actors" in str(got), (status, got)
    finally:
        stop(actors)


def case_identity():
    """With an identity key, the endpoint serves this server's signed requests and nobody else's."""
    log = (TMP / "server.log").read_text()
    key = re.search(r"publickeyv1_\w+", log)
    assert key, "the server logged no identity key"
    discover = ["curl", "-s", "-o", os.devnull, "-w", "%{http_code}", "--http2-prior-knowledge", f"http://127.0.0.1:{SIGNED}/discover"]
    sdk = start_sdk(SIGNED, IDENTITY_KEY=key[0])
    try:
        eq(subprocess.run(discover, capture_output=True, text=True, timeout=10).stdout, "401")
        # A dry run signs and sends a discovery request without taking the services over.
        status, got = http(ADMIN, "deployments", {"uri": f"http://127.0.0.1:{SIGNED}", "dry_run": True})
        assert status in (200, 201), (status, got)
    finally:
        stop(sdk)
    wrong = start_sdk(SIGNED, IDENTITY_KEY="publickeyv1_AfQwmwfgEZhrWpvv8N52SHpRtZqGGaFr4AZN6qtYWSiY")
    try:
        status, got = http(ADMIN, "deployments", {"uri": f"http://127.0.0.1:{SIGNED}", "dry_run": True})
        assert status >= 400, (status, got)
    finally:
        stop(wrong)


def restart_case(sig):
    """In-flight work survives the endpoint going away and coming back."""
    global sdk
    with ThreadPoolExecutor(8) as pool:
        naps = [pool.submit(ok, "Suite/nap", 2000, timeout=50) for _ in range(8)]
        time.sleep(0.5)
        stop(sdk, sig)
        sdk = start_sdk(SDK)
        for n in naps:
            eq(n.result(50), "rested")


# ── Processes ────────────────────────────────────────────────────────────────────────────────


def wait_port(port, proc):
    for _ in range(200):
        assert proc.poll() is None, f"{proc.args[0]} exited with {proc.returncode}"
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.05)
    raise AssertionError(f"nothing listens on {port}")


def start_sdk(port, binary=BINARY, **env):
    p = subprocess.Popen([str(binary)], env={**os.environ, "PORT": str(port), **env})
    wait_port(port, p)
    return p


def stop(p, sig=signal.SIGTERM):
    p.send_signal(sig)
    code = p.wait(10)
    eq(code, 0 if sig == signal.SIGTERM else -sig)


def start_server(dir):
    config = dir / "restate.toml"
    pem = dir / "identity.pem"
    subprocess.run(["openssl", "genpkey", "-algorithm", "ed25519", "-out", pem], check=True)
    experimental = "experimental-enable-protocol-v7 = true\nexperimental-enable-vqueues = true\n" if EXPERIMENTAL else ""
    config.write_text(
        f'node-name = "e2e"\nlisten-mode = "tcp"\nbind-address = "127.0.0.1:{NODE}"\nadvertised-address = "http://127.0.0.1:{NODE}"\n'
        f'request-identity-private-key-pem-file = "{pem}"\n{experimental}'
        f'[ingress]\nbind-address = "127.0.0.1:{INGRESS}"\n[admin]\nbind-address = "127.0.0.1:{ADMIN}"\n'
        # Suspend quickly, so sleeps and waits exercise replay.
        f'[worker.invoker]\ninactivity-timeout = "300ms"\n'
    )
    log = open(dir / "server.log", "w")
    p = subprocess.Popen(["restate-server", "--config-file", config, "--base-dir", dir / "data"], stdout=log, stderr=log)
    for port in (ADMIN, INGRESS):
        wait_port(port, p)
    return p


def main():
    global sdk, TMP
    cases = {n[5:]: f for n, f in globals().items() if n.startswith("case_")}
    assert set(ONLY) <= set(cases), f"no such case: {set(ONLY) - set(cases)}"
    cases = {n: f for n, f in cases.items() if not ONLY or n in ONLY}
    failed = []

    def run(name, f):
        start = time.time()
        try:
            f()
            print(f"ok    {name} ({time.time() - start:.1f}s)", flush=True)
        except Exception as e:
            failed.append(name)
            print(f"FAIL  {name}: {type(e).__name__}: {str(e)[:600]}", flush=True)

    with tempfile.TemporaryDirectory(prefix="restate-blood-e2e-") as tmp:
        tmp = TMP = pathlib.Path(tmp)
        server = start_server(tmp)
        sdk = None
        try:
            sdk = start_sdk(SDK)
            eventually(lambda: http(ADMIN, "health", method="GET")[0] == 200)
            status, got = http(ADMIN, "deployments", {"uri": f"http://127.0.0.1:{SDK}"})
            assert status == 201, got
            alone = ("concurrency", "crowd", "unfinished_requests")
            with ThreadPoolExecutor(8) as pool:
                list(pool.map(lambda c: run(*c), [c for c in cases.items() if c[0] not in alone]))
            for name in alone:
                if name in cases:
                    run(name, cases[name])
            if not ONLY:
                run("restart after SIGTERM", lambda: restart_case(signal.SIGTERM))
                run("restart after SIGKILL", lambda: restart_case(signal.SIGKILL))
        finally:
            if sdk and sdk.poll() is None:
                sdk.kill()
            server.terminate()
            try:
                server.wait(10)
            except subprocess.TimeoutExpired:
                server.kill()
            if failed:
                lines = (tmp / "server.log").read_text().splitlines()
                print("\n".join(re.sub(r"\x1b\[[0-9;]*m", "", l) for l in lines if "WARN" in l or "ERROR" in l)[-3000:])
    print(f"{len(failed)} failed" if failed else "all passed")
    sys.exit(bool(failed))


if __name__ == "__main__":
    main()
