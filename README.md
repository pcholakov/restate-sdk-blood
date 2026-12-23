# Restate SDK for Blood

Write [Restate](https://restate.dev) services, virtual objects and workflows in [Blood](https://blood-lang.org/).

The protocol work happens in [`restate-sdk-shared-core`](https://github.com/restatedev/sdk-shared-core), the Rust state machine behind Restate's Python, Rust and other SDKs. This repository adds a small C interface to it, and a Blood package with the durable calls, an HTTP/2 server and a derive.

This is an experiment on a pre-alpha language. It works with Blood 0.0.19, shared core 9.0.0 and Restate server 1.8.1, on macOS arm64 and on Linux. I haven't tried anything else.

```blood
namespace greeter

@derive(restate.Object)
pub shareable service Counter {
    fn add(mut ctx: restate.ObjectContext, delta: i64) -> i64 fails { restate.Error };
    fn get(mut ctx: restate.SharedObjectContext) -> i64 fails { restate.Error };
}

layer Counter.Live: Counter needs { restate.Runtime } {
    fn add(mut ctx: restate.ObjectContext, delta: i64) -> i64 fails { restate.Error } {
        let count = (ctx.get<i64>("count")? ?? 0) + delta
        ctx.set("count", count)?
        count
    }
    fn get(mut ctx: restate.SharedObjectContext) -> i64 fails { restate.Error } { ctx.get<i64>("count")? ?? 0 }
}

fn main() fails { std.sys.IoError } {
    provide {
        std.sys.Host, std.tasks.PoolTasks, restate.Core, restate.Runtime.Native, restate.Dispatch.None,
        Counter.Live, Counter.Bind,
    } {
        restate.serve(restate.Options.port(9080))?
    }
}
```

## Run an example

Copy [greeter](examples/greeter) or [signup](examples/signup) into your own project directory, or run it in place. Each is a standalone Blood package with its own grants and lockfile, pinned to [v0.1.0](https://github.com/MohamedBassem/restate-sdk-blood/releases/tag/v0.1.0). You need Blood 0.0.19 and its native build tools on macOS arm64 or Linux x86-64 (glibc). The SDK includes the compiled Rust library.

To try the greeter from a checkout, run these commands in one terminal with a local Restate server running.

```sh
cd examples/greeter
blood pkg fetch
blood build -o target/greeter
./target/greeter
```

In another terminal, register the service and call it twice. The counter for Ann should advance from 1 to 2.

```sh
restate deployments register http://localhost:9080
curl localhost:8080/Greeter/greet --json '"Ann"'
curl localhost:8080/Greeter/greet --json '"Ann"'
```

The [signup workflow](examples/signup) prints a verification code and waits up to a day for a user to enter it. It listens on port 9081, so you can run both examples together.

## Install in your own project

Release tags include a static library for macOS arm64 and Linux x86-64 (glibc). You need Blood 0.0.19 and its usual native build tools. Rust is only needed when building the SDK from source.

First, add these grants for the SDK's HTTP dependencies to your `workspace.blood`, or to `package.blood` for a standalone package. If you already have `grants`, append the four entries.

```blood
grants: [
    Grant { via: ["restate", "http"], caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler] }
    Grant { via: ["restate", "http", "schedule"], caps: [.Clock] }
    Grant { via: ["restate", "http", "tls"], caps: [.Fs] }
    Grant { via: ["restate", "http", "tls.io"], caps: [.Fs, .Net] }
]
```

From your service's package directory, add the published SDK.

```sh
blood pkg add github:MohamedBassem/restate-sdk-blood@v0.1.0 \
  --name restate --caps Clock,Fs,Net,Process,Random,Scheduler --allow-ffi
```

Commit the updated manifest and `package.lock`. On another machine, run `blood pkg fetch` and build your service as usual. Only the SDK needs FFI access.

## Publish a package

Run the [Release workflow](.github/workflows/release.yml) on `main` with a new version tag. Each runner builds its Rust archive, tests the SDK, and builds temporary copies of both examples against a local Git tag. After both builds pass, the workflow pushes a single tag containing the Blood package at the root, both archives and the license. Its commit message records the source revision. The workflow leaves `main` untouched and refuses to replace an existing tag.

To test an installation locally after `./scripts/build-core.sh`, run `python3 scripts/release.py v0.0.0 --test macos` on macOS arm64 or use `--test linux` on Linux x86-64. The test creates its tag in a temporary repository.

## Write handlers

Put a derive on a Blood `service`, then implement it in a layer.

A handler's context type says how it runs and what it may do. Anything else doesn't compile, such as writing state from a shared handler.

| Derive | Handler | Context | Adds to the durable calls |
| --- | --- | --- | --- |
| `@derive(restate.Service)` | any, in parallel | `Context` | |
| `@derive(restate.Object)` | one at a time per key | `ObjectContext` | key, state |
| | alongside others | `SharedObjectContext` | key, read-only state |
| `@derive(restate.Workflow)` | `run`, once per key | `WorkflowContext` | key, state, promises |
| | the others | `SharedWorkflowContext` | key, read-only state, promises |

Every context offers the same durable calls directly. For example, an object can update its state, sleep, then call another object.

```blood
fn remind(mut ctx: restate.ObjectContext, counter_key: str) needs { restate.Runtime } fails { restate.Error } {
    ctx.set("reminded", true)?
    ctx.sleep(std.time.seconds(60))?
    let _ = ctx.call(Counter.Request.add(counter_key, 1))?
}
```

A handler takes its context and at most one input. Inputs and outputs travel as JSON, so your structs need `@derive(std.Json)`. `@restate.name(is: "...")` sets the public name of a service or handler. The derive refuses names that Restate wouldn't accept.

### Call another handler

The derive generates `T.Bind` to register the service and `T.Request.op(...)` to build a typed request for each handler. Objects and workflows take the key first. Omit the input for handlers that take none.

Use `call` when you need the result and `send` for a one-way message. Both take the same request, much like the [Rust SDK](https://docs.rs/restate-sdk/latest/restate_sdk/context/struct.Request.html). In Blood the context runs the request, so building one only encodes its input.

```blood
let count = ctx.call(Counter.Request.add("ann", 1))?
let sent = ctx.send(Counter.Request.add("carol", 1))?
let later = ctx.send_after(Counter.Request.add("dave", 1), std.time.seconds(60))?
```

For [concurrent calls](https://docs.restate.dev/develop/ts/concurrent-tasks), start the work before waiting for any result. Each `start_call` returns a durable future. Use `wait` even when the handler returns nothing.

```blood
let alice = ctx.start_call(Counter.Request.get("alice"))?
let bob = ctx.start_call(Counter.Request.get("bob"))?
let total = ctx.wait(move alice)? + ctx.wait(move bob)?
```

Both calls and sends have an invocation id. Use `ctx.id_of(bob)?` before moving the future into `wait`, or `ctx.id_of(sent)?` for a one-way send. You can use that id to cancel the invocation or attach to it later.

Requests support `with_header`, `with_idempotency_key`, `with_scope` and `with_limit_key`. For example, `ctx.call(Counter.Request.add("ann", 1).with_idempotency_key("order-7"))?` deduplicates calls with that key.

The derive also generates `T.Target.op(...)` for attaching to a running invocation or checking its output.

### Choose a handler at runtime

When you know the service and handler names at runtime, build a request from a `Target`. The type arguments to `Request.json` give the input and output types in that order.

```blood
let target = restate.Target.object("Counter", "ann", "add")
let request = restate.Request.json<i64, i64>(target, 1)
let count = ctx.call(request)?
```

Use `Request.unit<I>(target, input)` for a handler that returns nothing. For already encoded input, use `Request.from_bytes<O>(move target, move bytes)` or `Request.unit_from_bytes(move target, move bytes)`. Pass `[]` for a handler that takes no input.

### Settings

Two more annotations go on a service, or on a handler to override its service:

```blood
@derive(restate.Service)
@restate.options(inactivity_timeout: "10m", journal_retention: "7d")
@restate.retry(initial_interval: "100ms", factor: 2, max_interval: "1m", max_attempts: 10, on_max_attempts: "kill")
pub shareable service Payments {
    fn charge(mut ctx: restate.Context, order: Order) -> Receipt fails { restate.Error };
    @restate.options(ingress_private: true)
    fn refund(mut ctx: restate.Context, order: Order) fails { restate.Error };
}
```

| `@restate.options` | Value |
| --- | --- |
| `inactivity_timeout`, `abort_timeout` | a time |
| `journal_retention`, `idempotency_retention` | a time |
| `workflow_retention` | a time, only on a workflow's `run` |
| `ingress_private` | `true` if only other handlers may call it |
| `lazy_state` | `true` to fetch state when it is read |

| `@restate.retry` | Value |
| --- | --- |
| `initial_interval`, `max_interval` | a time |
| `factor` | a number, in quotes when it has a fraction |
| `max_attempts` | a number |
| `on_max_attempts` | `"pause"` or `"kill"` |

A time is a number and `ms`, `s`, `m`, `h` or `d`. Mistakes are compile errors. Whatever you leave out follows the server's configuration. A Restate server too old for a setting you use can't register the endpoint, and says so.

## Durable calls

| For | Use |
| --- | --- |
| Side effects | `run`, `run_result`, `run_result_with` |
| Time | `sleep`, `timer` |
| Other handlers | `call`, `start_call`, `send`, `send_after` |
| Invocation ids and cancellation | `id_of`, `cancel` |
| Running invocations | `attach`, `attach_target`, `peek_output`, `peek_output_target` |
| Outside events | `awakeable`, `resolve_awakeable`, `reject_awakeable` |
| Messages to a running handler | `signal`, `resolve_signal`, `reject_signal` |
| Waiting for one | `wait`, `wait_timeout`, `wait_unit`, `wait_timer` |
| Waiting for several | `wait_any`, `wait_any_ok`, `wait_all`, `wait_all_ok` |
| Repeatable randomness | `random_u64`, `random_uuid` |

All five contexts support these operations. Keyed contexts also offer the following methods.

| For | Use |
| --- | --- |
| The key | `key` |
| State | `get`, `state_keys`, and where it is writable `set`, `clear`, `clear_all` |
| Workflow promises | `promise`, `peek_promise`, `resolve_promise`, `reject_promise` |

`run` is for closures that can't fail. `run_result` takes one that returns a `Result`:

```blood
let receipt = ctx.run_result_with<str>("charge", restate.RetryPolicy.attempts(5)) { try charge(card) }?
```

If the closure fails with a `Retryable` that has an `after_ms`, the next try waits that long instead of what the policy says. The policy's limits still apply.

Use `wait_timeout` to bound a wait on a call, workflow promise, signal or awakeable result. It returns `.Some(value)` on success and `.None` if the timer wins. Failures still propagate through `?`. A timeout leaves the underlying operation running.

```blood
let entered = ctx.promise<str>("code")?
let verified = ctx.wait_timeout(move entered, std.time.seconds(24 * 60 * 60))? == .Some(code)
```

Pass `[alice.handle(), bob.handle()]` to a group wait. You can still move each future into `wait` to read its value. `wait_any` and `wait_all` count a failed call as done. `wait_any_ok` waits for the first success, and returns `.None` when everything failed. `wait_all_ok` stops at the first failure and raises it. If several calls are already done when you ask, `wait_any` and `wait_any_ok` pick the one that comes first in your list, not the one that finished first.

`attach` returns a future for an existing invocation. Use `wait` to get its result, or `wait_unit` for `attach<()>` when the handler returns nothing. `peek_output` returns `.None` while the invocation runs. For an empty reply, peek with `Option<bool>` as the type and check for `.Some(_)`. Both operations take an invocation id. With a target you can name a workflow by its key, or a call by its idempotency key.

```blood
let result = ctx.attach_target<bool>(Signup.Target.run("ann"))?
let verified = ctx.wait(move result)?
let earlier = ctx.peek_output_target<str>(Payments.Target.charge().with_idempotency_key("order-7"))?
```

Use `request.with_scope("tenant-1").with_limit_key("gold")` to place a call in a scope and select its concurrency limit. The receiving handler can read both values with `ctx.scope()` and `ctx.limit_key()`. Restate 1.8.1 needs `experimental-enable-vqueues` and `experimental-enable-protocol-v7` for this.

## Call from outside Restate

A web server, a command line tool or a test can call your handlers through Restate's ingress. `restate.Ingress` takes the same `T.Request.op(...)` as a context, so the input and the reply are typed there too. It needs neither `restate.Core` nor `restate.Runtime`, only Restate 1.8.

```blood
fn main() -> u8 {
    provide { std.sys.Host, restate.Ingress.Live(restate.IngressOptions.url("http://localhost:8080")) } {
        try {
            let count = restate.Ingress.call(Counter.Request.add("ann", 1).with_idempotency_key("order-7"))?
            std.sys.Stdio.eprintln("${count}")
            0u8
        } catch { err => { std.sys.Stdio.eprintln("${err}"); 1u8 } }
    }
}
```

| For | Use |
| --- | --- |
| Calls | `call`, `send`, `send_after` |
| What `send` started | `wait`, `peek` |
| Other running invocations | `attach`, `attach_unit`, `attach_target`, `attach_target_unit`, `peek_output`, `peek_output_unit`, `peek_output_target`, `peek_output_target_unit`, `status`, `status_target` |
| Awakeables | `resolve_awakeable`, `reject_awakeable` |

`send` returns once Restate has stored the request. Its result has the invocation's `id`, and `is_new`, which is false when an earlier request with the same idempotency or workflow key started it.

```blood
let signup = restate.Ingress.send(Signup.Request.run("ann", user))?
let so_far = restate.Ingress.peek(signup)?    // .None while it runs
let verified = restate.Ingress.wait(signup)?
```

A failure is a `restate.IngressError`: `Terminal` when the handler failed, `Refused` when Restate did, `Invalid` when the request couldn't be sent as it is (such as a bad header, URL, or target), `Unreachable` when no answer came, and `BadReply` when the answer has another type or exceeds `max_reply`. Nothing is retried for you. Use `err.is_retryable(idempotent)` to check whether repeating a request is safe and worth trying, passing `true` only when the request has an idempotency key, runs a workflow, or only reads.

`IngressOptions` also has `with_bearer(token)`, `with_header`, `with_timeout` and `with_max_reply`. An answer over 64 MiB is a `BadReply` unless you raise that last one. To override the timeout for a single call or block without replacing the client or its connection pool, wrap it in `provide { restate.Ingress.WithTimeout(std.time.seconds(5)) } { ... }`.

`Ingress.Live` opens a connection for each request and needs no task pool. For connection reuse in a web server, provide Blood's pooled `http.Client.Reactor` configured with `restate.Ingress.reactor_config()` alongside `Ingress.Over`:

```blood
provide {
    std.sys.Host, std.tasks.PoolTasks, http.DnsLookup,
    http.Client.Reactor(restate.Ingress.reactor_config()),
    restate.Ingress.Over(restate.IngressOptions.url("http://localhost:8080")),
} { ... }
```

If the same program also calls third-party APIs through `http.Client`, nest `provide { http.Client.Live } { ... }` inside so external requests stay fail-closed while `Ingress.Over` keeps its own pooled reactor. In your own tests, provide a layer for `restate.Ingress` implementing `perform(op: restate.IngressOp, timeout: Option<std.time.Duration>)` directly in terms of targets and payloads without speaking HTTP.

Inside a handler, call others through the context instead. Requests through the ingress aren't journaled, so a replay repeats them.

## Errors

`restate.Error` has three variants.

- `Terminal { code, message, metadata }` ends the invocation. A calling handler sees all three. `metadata` is a list of names and values, and you can leave it out when you make the error.
- `Retryable { message, after_ms }` makes Restate run the handler again.
- `AttemptEnded` means this attempt is over, usually because Restate suspended it. Only the SDK raises it.

When you catch errors to compensate, match `Terminal` and pass the rest on. If you swallow `AttemptEnded`, your compensation runs on every suspension.

```blood
try { ctx.call(Payments.Request.charge(order))? } catch {
    restate.Error.Terminal { message, .. } => refund(mut ctx, message)?,
    _ => ?,
}
```

## Known limits

- **A trap kills the process.** Blood can't catch an out-of-bounds index or an integer overflow, so one bad handler takes down every invocation in the process. Restate retries them once something restarts it. Run it under a supervisor.
- **An active attempt holds a thread.** Blood's thread pool stops growing at about 256, or 16 per CPU if that is more, and connections need some of them too. When they run out, the attempt that has waited longest for Restate suspends to make room, and replays later. Work inside a `run` can't make room, so many slow ones at once hold everything else up.
- **About 1,800 active attempts per process.** A connection holds a thread as well, and Restate puts at most 16 attempts on one unless you raise `http2-streams-per-connection-limit`. Connections get half of the threads. The endpoint refuses any more, and Restate retries.
- **No closures in a layer op that returns `str`.** Blood 0.0.19 refuses them with "a closure is second-class". Move the body to a plain function that `needs { restate.Runtime }` and call that. [`e2e/main.blood`](e2e/main.blood) does this in `gives_up`.
- **Cleartext HTTP/2 only.** Put a proxy in front for TLS. There is no HTTP/1.1 and no Lambda support.
- **JSON only.** Discovery doesn't include JSON schemas, so the Restate UI can't show the shape of your inputs.

To accept requests only from your own Restate server, pass its public key with `Options.port(9080).with_identity_key("publickeyv1_...")`.

## Test

The root workspace contains the SDK and the end-to-end suite. To build from source, install Rust alongside Blood and run these commands from the repository root.

```sh
blood pkg fetch
./scripts/build-core.sh
cargo test --manifest-path core/Cargo.toml    # the C interface
python3 scripts/forward.py --check             # generated context methods
blood test pkg/restate                        # manifest, names, derive
./scripts/refused.py                          # code that must not compile
blood build e2e -o target/e2e
blood build e2e_actors -o target/e2e_actors
./scripts/e2e.py
./scripts/e2e.py --experimental               # again with protocol 7, plus scopes
./scripts/actors.py                           # needs another restate-server, see below
```

CI runs these tests on Linux x86-64. It also builds both examples twice, first with their published dependencies and then with the SDK from this checkout.

`scripts/e2e.py` starts its own `restate-server` on free ports in a temporary directory and takes about 20 seconds. It also needs Python 3, `curl` and an `openssl` with Ed25519. It suspends invocations after 300 ms so that most cases also go through replay, and it stops and kills the endpoint with calls in flight.

`scripts/actors.py` covers actors, which are unfinished and have no derive yet. They use Restate's explicit recovery protocol, which only the `restate-server` in the image `ghcr.io/restatedev/restate:1.8.2-actors` speaks so far. Put that one first on your `PATH`.

## How it fits together

`core/` compiles to a static library. It keeps each invocation's state machine behind a `u64` handle and does no I/O.

In `pkg/restate`, `crew.blood` shares the process's threads out. `server.blood` gives each connection one, which owns the socket. It also takes requests in, so an attempt gets a thread only once it can run. The attempt then talks to its connection through channels. `context.blood` holds the durable calls, and `keyed.blood` the contexts of objects and workflows. `ingress.blood` is the client for programs outside Restate. A call that has to wait blocks its thread until Restate answers, or until either side suspends the attempt, so handlers read as straight-line code.

An actor's attempt has no journal. In `actor_link.blood` its connection feeds the state machine and sends what comes out, so that Restate gets an answer however busy the handler is. In `actor.blood` the handler's thread makes calls and takes their results.

After changing the public methods of `Context` in `context.blood`, run `python3 scripts/forward.py` to regenerate `forward.blood`. The generated methods delegate to the same context and keep state and promise access specific to each handler kind.

`T.Bind` is an ordinary Blood layer that implements `restate.Dispatch` and also needs one. It answers for `T` and passes everything else to the layer below, which is how several services share an endpoint.

## License

[MIT](LICENSE)
