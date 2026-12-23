#!/usr/bin/env python3
"""Checks that handlers can't do what Restate forbids: that code must fail to compile, for the right
reason, and its allowed counterpart must compile. Needs `blood` on PATH.
"""
import pathlib, re, shutil, subprocess, sys, tempfile
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parent.parent
PACKAGE = """Package {
    name: "app"
    entry: "app.main"
    deps: [Dep { name: "restate", caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler], allow_ffi: true }]
}
"""

KEY = ["let _ = ctx.key()"]
READS = ['let _ = ctx.get<i64>("k")?', "let _ = ctx.state_keys()?"]
WRITES = ['ctx.set<i64>("k", 1)?', 'ctx.clear("k")?', "ctx.clear_all()?"]
PROMISES = ['let _ = ctx.promise<i64>("p")?', 'let _ = ctx.peek_promise<i64>("p")?', 'ctx.resolve_promise<i64>("p", 1)?', 'ctx.reject_promise("p", "no")?']
SENDS = ['let _ = ctx.send_after(Probe.Request.ping(), std.time.seconds(1))?']
SIGNALS = ['let _ = ctx.signal<i64>("s")?', 'ctx.resolve_signal<i64>("inv_1", "s", 1)?', 'ctx.reject_signal("inv_1", "s", "no")?']
OWN_STATE = ['let _ = ctx.invocation_state<i64>("k")?', 'let _ = ctx.invocation_state_keys()?', 'ctx.set_invocation_state<i64>("k", 1)?', 'ctx.clear_invocation_state("k")?']
CALLS = ["ctx.call(Probe.Request.ping())?", 'ctx.cancel("inv_1")?', "let _ = ctx.is_cancelled()?"]
ACTORS = {
    "ActorContext": KEY + CALLS + SENDS + SIGNALS + OWN_STATE,
    "ViewContext": KEY + CALLS,
}
OFFERS = {
    "ObjectContext": KEY + READS + WRITES,
    "SharedObjectContext": KEY + READS,
    "WorkflowContext": KEY + READS + WRITES + PROMISES,
    "SharedWorkflowContext": KEY + READS + PROMISES,
}


def calls():
    """(context, statement, whether it must compile)"""
    for statement in ["let _ = ctx.invocation_id()"]:
        yield "Context", statement, True
    for statement in KEY + READS + WRITES + PROMISES:
        yield "Context", statement, False
        for context, offers in OFFERS.items():
            yield context, statement, statement in offers
            if statement not in KEY:
                yield context, statement.replace("ctx.", "ctx.base."), False
    # An actor keeps nothing in Restate but the state of an invocation, and a view changes nothing.
    for context, offers in ACTORS.items():
        for statement in KEY + CALLS + SENDS + SIGNALS + OWN_STATE + READS + WRITES + PROMISES:
            yield context, statement, statement in offers


def service(derive, *handlers):
    ops = "".join(f"    fn {name}(mut ctx: restate.{context}) fails {{ restate.Error }};\n" for name, context in handlers)
    return f"@derive(restate.{derive})\npub shareable service T {{\n{ops}}}\n"


def annotated(on_service="", on_run="", on_other=""):
    return (f"@derive(restate.Workflow)\n{on_service}\npub shareable service T {{\n"
            f"    {on_run}\n    fn run(mut ctx: restate.WorkflowContext) fails {{ restate.Error }};\n"
            f"    {on_other}\n    fn b(mut ctx: restate.SharedWorkflowContext) fails {{ restate.Error }};\n}}\n")


PROBE = """@derive(restate.Service)
pub shareable service Probe {
    fn double(mut ctx: restate.Context, n: i64) -> i64 fails { restate.Error };
    fn ping(mut ctx: restate.Context) fails { restate.Error };
}
"""


def client(context, body):
    return f"fn use_{context}(mut ctx: restate.{context}) needs {{ restate.Runtime }} fails {{ restate.Error }} {{ {body} }}\n"


# Check positive cases in a clean compilation, separately from the rejected calls.
CLIENTS = PROBE + "".join(client(context, """
    let _ = ctx.invocation_id()
    ctx.sleep(std.time.millis(1))?
    let n: i64 = ctx.call(Probe.Request.double(1))?
    let c: restate.Future<i64, restate.Invocation> = ctx.start_call(Probe.Request.double(n))?
    let _ = ctx.id_of(c)?
    let doubled: i64 = ctx.wait(move c)?
    let ping = ctx.start_call(Probe.Request.ping())?
    let done: Option<()> = ctx.wait_timeout(move ping, std.time.seconds(1))?
    ctx.call(Probe.Request.ping())?
    let sent: restate.Invocation = ctx.send(Probe.Request.ping())?
    let _ = ctx.id_of(sent)?
    let later: restate.Invocation = ctx.send_after(Probe.Request.ping(), std.time.seconds(1))?
    let _ = ctx.id_of(later)?
""") for context in ["Context", *OFFERS])


OUTSIDE = PROBE + "fn use_ingress() needs { restate.Ingress } fails { restate.IngressError } {\n    %s\n}\n"

SERVICES = [  # (source, what the refusal must say, or None if it must compile)
    (CLIENTS, None),
    (PROBE + client("SharedObjectContext", "let _ = ctx.send_after(Probe.Target.ping(), std.time.seconds(1))?"), "type_mismatch"),
    (PROBE + client("Context", 'let _ = Probe.Request.double("wrong")'), "type_mismatch"),
    (PROBE + client("WorkflowContext", "let n: str = ctx.call(Probe.Request.double(1))?"), "type_mismatch"),
    (PROBE + client("Context", 'let f = ctx.signal<str>("ready")?; let _ = ctx.id_of(f)?'), "trait_impl"),
    (PROBE + client("ObjectContext", "let c = ctx.start_call(Probe.Request.double(1))?; let n: str = ctx.wait(move c)?"), "type_mismatch"),
    (PROBE + client("ObjectContext", "ctx.base.sleep(std.time.millis(1))?"), "sealed_field_write"),
    (OUTSIDE % """let n: i64 = restate.Ingress.call(Probe.Request.double(1))?
    restate.Ingress.call(Probe.Request.ping())?
    let sent = restate.Ingress.send(Probe.Request.double(n))?
    let _: Option<i64> = restate.Ingress.peek(sent)?
    let _: i64 = restate.Ingress.wait(sent)?
    restate.Ingress.attach_unit(sent.id)?
    let _: bool = restate.Ingress.peek_output_unit(sent.id)?
    let _: restate.InvocationStatus = restate.Ingress.status(sent.id)?
    provide { restate.Ingress.WithTimeout(std.time.seconds(1)) } {
        let _: i64 = restate.Ingress.call(Probe.Request.double(1))?
    }""", None),
    (OUTSIDE % "let n: str = restate.Ingress.call(Probe.Request.double(1))?", "type_mismatch"),
    (OUTSIDE % "let s = restate.Ingress.send(Probe.Request.double(1))?; let n: str = restate.Ingress.wait(s)?", "type_mismatch"),
    (service("Service", ("a", "Context")), None),
    (service("Object", ("a", "ObjectContext"), ("b", "SharedObjectContext")), None),
    (service("Workflow", ("run", "WorkflowContext"), ("b", "SharedWorkflowContext")), None),
    (service("Service", ("a", "ObjectContext")), "must be `mut ctx: restate.Context`"),
    (service("Object", ("a", "Context")), "must be `mut ctx: restate.ObjectContext`"),
    (service("Object", ("a", "WorkflowContext")), "must be `mut ctx: restate.ObjectContext`"),
    (service("Workflow", ("run", "SharedWorkflowContext")), "must be `mut ctx: restate.WorkflowContext`"),
    (service("Workflow", ("run", "WorkflowContext"), ("b", "WorkflowContext")), "must take `mut ctx: restate.SharedWorkflowContext`"),
    (annotated('@restate.options(abort_timeout: "1m")', '@restate.options(workflow_retention: "1d")', '@restate.retry(factor: 2, max_attempts: 1)'), None),
    (annotated('@restate.options(timeout: "1m")'), "there is no setting `timeout`"),
    (annotated('@restate.retry(abort_timeout: "1m")'), "there is no setting `abort_timeout`"),
    (annotated('@restate.options(abort_timeout: "1 minute")'), "`abort_timeout` is a time like"),
    (annotated("@restate.options(abort_timeout: 60)"), "`abort_timeout` is a time like"),
    (annotated('@restate.options(ingress_private: "yes")'), "`ingress_private` is `true` or `false`"),
    (annotated('@restate.options(workflow_retention: "1d")'), "belongs on a workflow's `run`"),
    (annotated(on_other='@restate.options(workflow_retention: "1d")'), "belongs on a workflow's `run`"),
    (annotated(on_run='@restate.options(idempotency_retention: "1d")'), "a `workflow_retention` instead"),
    (annotated("@restate.retry(max_attempts: 0)"), "`max_attempts` is a number above 0"),
    (annotated('@restate.retry(factor: "0.5")'), "`factor` is a number from 1"),
    (annotated('@restate.retry(on_max_attempts: "stop")'), "`on_max_attempts` is"),
]


def check(source):
    """Compiles `source` in a workspace of its own, since derive errors show up workspace-wide."""
    with tempfile.TemporaryDirectory(prefix="restate-blood-refused-") as tmp:
        tmp = pathlib.Path(tmp).resolve()
        shutil.copytree(ROOT / "pkg", tmp / "pkg", ignore=shutil.ignore_patterns("lib"))
        shutil.copy(ROOT / "package.lock", tmp)
        workspace = (ROOT / "workspace.blood").read_text()
        (tmp / "workspace.blood").write_text(re.sub(r"members: \[.*\]", 'members: ["pkg/*", "app"]', workspace))
        (tmp / "app").mkdir()
        (tmp / "app" / "package.blood").write_text(PACKAGE)
        (tmp / "app" / "main.blood").write_text(f"namespace app\n\n{source}\nfn main() {{}}\n")
        got = subprocess.run(["blood", "check", "app"], cwd=tmp, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=60)
        return got.returncode, got.stdout + got.stderr


def main():
    cases = list(calls())
    functions = "\n".join(
        f"fn f{i}(mut ctx: restate.{context}) needs {{ restate.Runtime }} fails {{ restate.Error }} {{ {statement} }}"
        for i, (context, statement, _) in enumerate(cases)
    )
    with ThreadPoolExecutor(3) as pool:
        (_, out), *services = pool.map(check, [PROBE + functions] + [source for source, _ in SERVICES])

    failed = 0
    refused = {int(i): why for why, i in re.findall(r"rejected (\w+): .*\(app\.f(\d+)\)", out)}
    for i, (context, statement, allowed) in enumerate(cases):
        # `key` finds an unrelated std function on the plain context, hence the arity error.
        good = i not in refused if allowed else refused.get(i) in ("dot_call", "argument_arity_mismatch")
        if not good:
            failed += 1
            print(f"FAIL  {context}: `{statement}` should {'compile' if allowed else 'be refused'}, got {refused.get(i)}")
    if failed:
        print(out[:3000])
    for (source, want), (code, out) in zip(SERVICES, services):
        if not (code == 0 if want is None else code != 0 and want in out):
            failed += 1
            print(f"FAIL  should {'compile' if want is None else f'be refused with {want!r}'}:\n{source}{out[:800]}")
    total = len(cases) + len(SERVICES)
    print(f"{total - failed} of {total} as expected, {len(refused) + sum(w is not None for _, w in SERVICES)} of them refused")
    sys.exit(bool(failed))


main()
