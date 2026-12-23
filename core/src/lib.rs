//! C ABI over [`restate_sdk_shared_core::CoreVM`] for the Blood SDK.
//!
//! Conventions:
//! - A VM is an opaque nonzero `u64` made by [`rsb_vm_new`] and released once by [`rsb_vm_free`].
//!   One thread uses a VM at a time; the Blood side keeps it in a linear struct.
//! - Calls return a status: `OK`, or a negative failure whose details are in the scratch buffer.
//! - Variable-size results also land in the scratch buffer, which stays valid until the next call
//!   on the same VM. Read it with [`rsb_scratch_len`] and [`rsb_scratch_copy`].

mod actor;
mod wire;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::time::Duration;

use restate_sdk_shared_core::{
    AttachInvocationTarget, AwaitResponse, CoreVM, DeploymentAffinity, Error, Header,
    IdentityVerifier, NonEmptyValue, NotificationHandle, OnMaxAttempts, PayloadOptions,
    RetryPolicy, RunExitResult, Target, TerminalFailure, UnresolvedFuture, VMOptions, Value,
    Version, VM,
};

use wire::{Reader, Writer};

pub const OK: i32 = 0;
/// The VM refused the call or closed; scratch is `code: u16, message: str`.
pub const ERR_VM: i32 = -1;
/// The invocation is suspended: flush the output and end the attempt.
pub const ERR_SUSPENDED: i32 = -2;
/// The arguments don't decode, which is a bug in the SDK.
pub const ERR_ARGUMENT: i32 = -3;
/// shared-core panicked; the VM is unusable from here on.
pub const ERR_PANIC: i32 = -4;

pub struct Handle {
    /// `None` when construction failed or a call panicked.
    vm: Option<CoreVM>,
    scratch: Vec<u8>,
}

/// A connection's thread opens a VM, and hands it to the one that runs the handler.
const _: fn() = || {
    fn moves_between_threads<T: Send>() {}
    moves_between_threads::<Handle>();
};

enum Failure {
    Vm(Error),
    Argument,
}

impl From<Error> for Failure {
    fn from(e: Error) -> Self {
        Failure::Vm(e)
    }
}

impl From<wire::Malformed> for Failure {
    fn from(_: wire::Malformed) -> Self {
        Failure::Argument
    }
}

type Outcome<T = ()> = Result<T, Failure>;

impl Handle {
    fn fail(&mut self, status: i32, code: u16, message: &str) -> i32 {
        self.scratch.clear();
        self.scratch.put_u16(code);
        self.scratch.put_str(message);
        status
    }

    fn settle(&mut self, outcome: std::thread::Result<Outcome>) -> i32 {
        match outcome {
            Ok(Ok(())) => OK,
            Ok(Err(Failure::Vm(e))) if e.is_suspended_error() => {
                self.fail(ERR_SUSPENDED, e.code(), e.message())
            }
            Ok(Err(Failure::Vm(e))) => self.fail(ERR_VM, e.code(), &e.to_string()),
            Ok(Err(Failure::Argument)) => self.fail(ERR_ARGUMENT, 500, "malformed SDK argument"),
            Err(panic) => {
                self.vm = None;
                self.fail(ERR_PANIC, 500, &panic_message(panic))
            }
        }
    }
}

fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
    let message = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("unknown panic");
    format!("shared core panicked: {message}")
}

/// # Safety
/// `ptr` must be readable for `len` bytes, or `len` must be 0.
unsafe fn bytes<'a>(ptr: *const u8, len: usize) -> &'a [u8] {
    if len == 0 {
        &[]
    } else {
        std::slice::from_raw_parts(ptr, len)
    }
}

/// # Safety
/// Same as [`bytes`].
unsafe fn string(ptr: *const u8, len: usize) -> Outcome<String> {
    String::from_utf8(bytes(ptr, len).to_vec()).map_err(|_| Failure::Argument)
}

/// # Safety
/// `vm` must come from [`rsb_vm_new`], still be live, and have no other call in flight.
unsafe fn with(vm: u64, call: impl FnOnce(&mut CoreVM, &mut Vec<u8>) -> Outcome) -> i32 {
    let handle = &mut *(vm as *mut Handle);
    handle.scratch.clear();
    let Some(core) = handle.vm.as_mut() else {
        return handle.fail(ERR_PANIC, 500, "the VM is closed");
    };
    let scratch = &mut handle.scratch;
    let outcome = catch_unwind(AssertUnwindSafe(|| call(core, scratch)));
    handle.settle(outcome)
}

fn put_headers(out: &mut Vec<u8>, headers: &[Header]) {
    out.put_u32(headers.len() as u32);
    for h in headers {
        out.put_str(&h.key);
        out.put_str(&h.value);
    }
}

fn put_value(out: &mut Vec<u8>, value: Option<Value>) {
    match value {
        None => out.put_u8(0),
        Some(Value::Void) => out.put_u8(1),
        Some(Value::Success(b)) => {
            out.put_u8(2);
            out.extend_from_slice(&b);
        }
        Some(Value::Failure(f)) => {
            out.put_u8(3);
            out.put_u16(f.code);
            out.put_str(&f.message);
            out.put_pairs(&f.metadata);
        }
        Some(Value::StateKeys(keys)) => {
            out.put_u8(4);
            out.put_u32(keys.len() as u32);
            keys.iter().for_each(|k| out.put_str(k));
        }
        Some(Value::InvocationId(id)) => {
            out.put_u8(5);
            out.extend_from_slice(id.as_bytes());
        }
    }
}

/// `failure_code == 0` means success carrying `payload`; otherwise see [`failure`].
unsafe fn value(failure_code: u32, ptr: *const u8, len: usize) -> Outcome<NonEmptyValue> {
    let payload = bytes(ptr, len);
    Ok(if failure_code == 0 {
        NonEmptyValue::Success(payload.to_vec().into())
    } else {
        NonEmptyValue::Failure(failure(failure_code, payload)?)
    })
}

/// Reads a failure's payload: `message: str, metadata: count, (str, str)...`.
fn failure(code: u32, payload: &[u8]) -> Outcome<TerminalFailure> {
    let mut r = Reader::new(payload);
    let failure = TerminalFailure {
        code: u16::try_from(code).map_err(|_| Failure::Argument)?,
        message: r.string()?,
        metadata: r.pairs()?,
    };
    r.finish()?;
    Ok(failure)
}

fn read_target(raw: &[u8]) -> Outcome<Target> {
    let mut r = Reader::new(raw);
    let target = Target {
        service: r.string()?,
        handler: r.string()?,
        key: r.option(Reader::string)?,
        idempotency_key: r.option(Reader::string)?,
        scope: r.option(Reader::string)?,
        limit_key: r.option(Reader::string)?,
        headers: r
            .pairs()?
            .into_iter()
            .map(|(k, v)| Header {
                key: k.into(),
                value: v.into(),
            })
            .collect(),
        affinity: DeploymentAffinity::None,
    };
    r.finish()?;
    Ok(target)
}

/// `0, id` | `1, workflow, key, scope?` | `2, service, key?, handler, idempotency key, scope?`
fn read_attach_target(raw: &[u8]) -> Outcome<AttachInvocationTarget> {
    let mut r = Reader::new(raw);
    let target = match r.u8()? {
        0 => AttachInvocationTarget::InvocationId(r.string()?),
        1 => AttachInvocationTarget::WorkflowId {
            name: r.string()?,
            key: r.string()?,
            scope: r.option(Reader::string)?,
        },
        2 => AttachInvocationTarget::IdempotencyId {
            service_name: r.string()?,
            service_key: r.option(Reader::string)?,
            handler_name: r.string()?,
            idempotency_key: r.string()?,
            scope: r.option(Reader::string)?,
        },
        _ => return Err(Failure::Argument),
    };
    r.finish()?;
    Ok(target)
}

fn read_retry_policy(raw: &[u8]) -> Outcome<RetryPolicy> {
    let mut r = Reader::new(raw);
    let policy = match r.u8()? {
        0 => RetryPolicy::Infinite,
        1 => RetryPolicy::None,
        2 => RetryPolicy::Exponential {
            initial_interval: Duration::from_millis(r.u64()?),
            factor: f32::from_bits(r.u32()?),
            max_interval: r.option(Reader::u64)?.map(Duration::from_millis),
            max_attempts: r.option(Reader::u32)?,
            max_duration: r.option(Reader::u64)?.map(Duration::from_millis),
            on_max_attempts: OnMaxAttempts::FailAsTerminal,
        },
        _ => return Err(Failure::Argument),
    };
    r.finish()?;
    Ok(policy)
}

// --- Versions

#[no_mangle]
pub extern "C" fn rsb_min_protocol_version() -> u32 {
    Version::minimum_supported_version() as u32
}

#[no_mangle]
pub extern "C" fn rsb_max_protocol_version() -> u32 {
    Version::maximum_supported_version() as u32
}

// --- Request identity

/// Verifies a request against `keys` (`count, str...`). An empty key list accepts everything.
/// Returns [`OK`], [`ERR_VM`] when verification fails, or [`ERR_ARGUMENT`] for unusable keys.
///
/// # Safety
/// Every pointer must be readable for its length.
#[no_mangle]
pub unsafe extern "C" fn rsb_verify_identity(
    keys: *const u8,
    keys_len: usize,
    headers: *const u8,
    headers_len: usize,
    path: *const u8,
    path_len: usize,
) -> i32 {
    catch_unwind(AssertUnwindSafe(|| {
        let mut r = Reader::new(bytes(keys, keys_len));
        let keys = (|| {
            (0..r.u32()?)
                .map(|_| r.string())
                .collect::<wire::Result<Vec<_>>>()
        })();
        let headers = Reader::new(bytes(headers, headers_len)).pairs();
        let (Ok(keys), Ok(headers), Ok(path)) = (keys, headers, string(path, path_len)) else {
            return ERR_ARGUMENT;
        };
        if keys.is_empty() {
            return OK;
        }
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        match IdentityVerifier::new(&keys) {
            Err(_) => ERR_ARGUMENT,
            Ok(v) if v.verify_identity(&headers, &path).is_ok() => OK,
            Ok(_) => ERR_VM,
        }
    }))
    .unwrap_or(ERR_PANIC)
}

// --- Lifecycle

/// Creates a VM from the request headers (`count, (str, str)...`). The handle is always valid and
/// always needs [`rsb_vm_free`], even when `status` reports a failure.
///
/// # Safety
/// `headers` must be readable for `len` bytes and `status` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_new(headers: *const u8, len: usize, status: *mut i32) -> u64 {
    let mut handle = Box::new(Handle {
        vm: None,
        scratch: Vec::new(),
    });
    let created = catch_unwind(AssertUnwindSafe(|| -> Outcome<CoreVM> {
        let headers = Reader::new(bytes(headers, len)).pairs()?;
        Ok(CoreVM::new(headers, VMOptions::default())?)
    }));
    let outcome = created.map(|r| r.map(|vm| handle.vm = Some(vm)));
    *status = handle.settle(outcome);
    Box::into_raw(handle) as u64
}

/// # Safety
/// `vm` must come from [`rsb_vm_new`] and not have been freed.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_free(vm: u64) {
    let handle = Box::from_raw(vm as *mut Handle);
    let _ = catch_unwind(AssertUnwindSafe(|| drop(handle)));
}

/// # Safety
/// `vm` must be live.
#[no_mangle]
pub unsafe extern "C" fn rsb_scratch_len(vm: u64) -> u64 {
    (*(vm as *const Handle)).scratch.len() as u64
}

/// Copies the scratch buffer into `dst`, or does nothing when the lengths differ.
///
/// # Safety
/// `vm` must be live and `dst` writable for `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn rsb_scratch_copy(vm: u64, dst: *mut u8, len: usize) {
    let scratch = &(*(vm as *const Handle)).scratch;
    if len != 0 && len == scratch.len() {
        std::ptr::copy_nonoverlapping(scratch.as_ptr(), dst, len);
    }
}

/// Scratch: `status: u16, count: u32, (str, str)...`.
///
/// # Safety
/// `vm` must be live.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_response_head(vm: u64) -> i32 {
    with(vm, |core, out| {
        let head = core.get_response_head();
        out.put_u16(head.status_code);
        put_headers(out, &head.headers);
        Ok(())
    })
}

// --- Input and output

/// # Safety
/// `vm` must be live and `ptr` readable for `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_notify_input(vm: u64, ptr: *const u8, len: usize) -> i32 {
    with(vm, |core, _| {
        core.notify_input(bytes(ptr, len).to_vec().into());
        Ok(())
    })
}

/// # Safety
/// `vm` must be live.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_notify_input_closed(vm: u64) -> i32 {
    with(vm, |core, _| {
        core.notify_input_closed();
        Ok(())
    })
}

/// Reports a retryable failure of the attempt. `has_delay` selects `delay_ms` over the
/// runtime's own retry policy.
///
/// # Safety
/// `vm` must be live and `ptr` readable for `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_notify_error(
    vm: u64,
    code: u32,
    ptr: *const u8,
    len: usize,
    has_delay: u32,
    delay_ms: u64,
) -> i32 {
    with(vm, |core, _| {
        core.notify_error(
            retryable(code, string(ptr, len)?, has_delay, delay_ms)?,
            None,
        );
        Ok(())
    })
}

fn retryable(code: u32, message: String, has_delay: u32, delay_ms: u64) -> Outcome<Error> {
    let error = Error::new(u16::try_from(code).map_err(|_| Failure::Argument)?, message);
    Ok(if has_delay != 0 {
        error.with_next_retry_delay_override(Duration::from_millis(delay_ms))
    } else {
        error
    })
}

/// Scratch: the bytes to send, possibly none.
///
/// # Safety
/// `vm` must be live.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_take_output(vm: u64) -> i32 {
    with(vm, |core, out| {
        out.extend_from_slice(&core.take_output());
        Ok(())
    })
}

/// # Safety
/// `vm` must be live and `ready` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_is_ready(vm: u64, ready: *mut u32) -> i32 {
    with(vm, |core, _| {
        *ready = core.is_ready_to_execute()? as u32;
        Ok(())
    })
}

// --- Awaiting

pub const AWAIT_COMPLETED: u32 = 0;
pub const AWAIT_NEED_INPUT: u32 = 1;
pub const AWAIT_EXECUTE_RUN: u32 = 2;
pub const AWAIT_CANCELLED: u32 = 3;

/// `combinator`: 0 first completed, 1 all completed, 2 first succeeded or all failed,
/// 3 all succeeded or first failed. A single handle ignores it.
///
/// # Safety
/// `vm` must be live, `handles` readable for `len` elements, and the outputs writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_do_await(
    vm: u64,
    combinator: u32,
    handles: *const u32,
    len: usize,
    response: *mut u32,
    run: *mut u32,
) -> i32 {
    with(vm, |core, _| {
        if len == 0 {
            return Err(Failure::Argument);
        }
        let single = |h: &u32| UnresolvedFuture::Single(NotificationHandle::from(*h));
        let handles = std::slice::from_raw_parts(handles, len);
        let future = if let [only] = handles {
            single(only)
        } else {
            let children = handles.iter().map(single).collect();
            match combinator {
                0 => UnresolvedFuture::FirstCompleted(children),
                1 => UnresolvedFuture::AllCompleted(children),
                2 => UnresolvedFuture::FirstSucceededOrAllFailed(children),
                3 => UnresolvedFuture::AllSucceededOrFirstFailed(children),
                _ => return Err(Failure::Argument),
            }
        };
        *response = match core.do_await(future)? {
            AwaitResponse::AnyCompleted => AWAIT_COMPLETED,
            // Runs are executed inline, so a proposal is never outstanding on its own.
            AwaitResponse::WaitingExternalProgress { .. } => AWAIT_NEED_INPUT,
            AwaitResponse::ExecuteRun(handle) => {
                *run = handle.into();
                AWAIT_EXECUTE_RUN
            }
            AwaitResponse::CancelSignalReceived => AWAIT_CANCELLED,
            AwaitResponse::EphemeralNotificationReady(_) => return Err(Failure::Argument),
        };
        Ok(())
    })
}

/// # Safety
/// `vm` must be live and `completed` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_is_completed(vm: u64, handle: u32, completed: *mut u32) -> i32 {
    with(vm, |core, _| {
        *completed = core.is_completed(handle.into()) as u32;
        Ok(())
    })
}

/// Scratch: a tag byte (0 pending, 1 void, 2 success, 3 failure, 4 state keys, 5 invocation id)
/// and its payload.
///
/// # Safety
/// `vm` must be live.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_take_notification(vm: u64, handle: u32) -> i32 {
    with(vm, |core, out| {
        put_value(out, core.take_notification(handle.into())?);
        Ok(())
    })
}

// --- Syscalls

/// Scratch: `id, key: str, seed: u64, count: u32, headers`, `idempotency_key, scope, limit_key:
/// opt str`, then the input payload up to the end.
///
/// # Safety
/// `vm` must be live.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_sys_input(vm: u64) -> i32 {
    with(vm, |core, out| {
        let input = core.sys_input()?;
        out.put_str(&input.invocation_id);
        out.put_str(&input.key);
        out.put_u64(input.random_seed);
        put_headers(out, &input.headers);
        out.put_opt_str(input.idempotency_key.as_deref());
        out.put_opt_str(input.scope.as_deref());
        out.put_opt_str(input.limit_key.as_deref());
        out.extend_from_slice(&input.input);
        Ok(())
    })
}

/// # Safety
/// `vm` must be live, `key` readable for `len` bytes, and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_state_get(
    vm: u64,
    key: *const u8,
    len: usize,
    handle: *mut u32,
) -> i32 {
    with(vm, |core, _| {
        *handle = core
            .sys_state_get(string(key, len)?, None, PayloadOptions::default())?
            .into();
        Ok(())
    })
}

/// # Safety
/// `vm` must be live and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_state_keys(vm: u64, handle: *mut u32) -> i32 {
    with(vm, |core, _| {
        *handle = core.sys_state_get_keys(None)?.into();
        Ok(())
    })
}

/// # Safety
/// `vm` must be live and both buffers readable for their lengths.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_state_set(
    vm: u64,
    key: *const u8,
    key_len: usize,
    val: *const u8,
    val_len: usize,
) -> i32 {
    with(vm, |core, _| {
        core.sys_state_set(
            string(key, key_len)?,
            bytes(val, val_len).to_vec().into(),
            None,
            PayloadOptions::default(),
        )?;
        Ok(())
    })
}

/// # Safety
/// `vm` must be live and `key` readable for `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_state_clear(vm: u64, key: *const u8, len: usize) -> i32 {
    with(vm, |core, _| {
        Ok(core.sys_state_clear(string(key, len)?, None)?)
    })
}

/// # Safety
/// `vm` must be live.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_state_clear_all(vm: u64) -> i32 {
    with(vm, |core, _| Ok(core.sys_state_clear_all(None)?))
}

/// # Safety
/// `vm` must be live, `name` readable for `len` bytes, and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_sleep(
    vm: u64,
    name: *const u8,
    len: usize,
    now_ms: u64,
    wake_ms: u64,
    handle: *mut u32,
) -> i32 {
    with(vm, |core, _| {
        *handle = core
            .sys_sleep(
                string(name, len)?,
                Duration::from_millis(wake_ms),
                Some(Duration::from_millis(now_ms)),
            )?
            .into();
        Ok(())
    })
}

/// # Safety
/// `vm` must be live, the buffers readable for their lengths, and the outputs writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_call(
    vm: u64,
    target: *const u8,
    target_len: usize,
    input: *const u8,
    input_len: usize,
    id_handle: *mut u32,
    result_handle: *mut u32,
) -> i32 {
    with(vm, |core, _| {
        let handles = core.sys_call(
            read_target(bytes(target, target_len))?,
            bytes(input, input_len).to_vec().into(),
            None,
            PayloadOptions::default(),
        )?;
        *id_handle = handles.invocation_id_notification_handle.into();
        *result_handle = handles.call_notification_handle.into();
        Ok(())
    })
}

/// `execute_at_ms == 0` sends immediately.
///
/// # Safety
/// `vm` must be live, the buffers readable for their lengths, and `id_handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_send(
    vm: u64,
    target: *const u8,
    target_len: usize,
    input: *const u8,
    input_len: usize,
    execute_at_ms: u64,
    id_handle: *mut u32,
) -> i32 {
    with(vm, |core, _| {
        *id_handle = core
            .sys_send(
                read_target(bytes(target, target_len))?,
                bytes(input, input_len).to_vec().into(),
                (execute_at_ms != 0).then(|| Duration::from_millis(execute_at_ms)),
                None,
                PayloadOptions::default(),
            )?
            .invocation_id_notification_handle
            .into();
        Ok(())
    })
}

/// Scratch: the awakeable id.
///
/// # Safety
/// `vm` must be live and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_awakeable(vm: u64, handle: *mut u32) -> i32 {
    with(vm, |core, out| {
        let awakeable = core.sys_awakeable()?;
        *handle = awakeable.handle.into();
        out.extend_from_slice(awakeable.id.as_bytes());
        Ok(())
    })
}

/// # Safety
/// `vm` must be live and the buffers readable for their lengths.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_complete_awakeable(
    vm: u64,
    id: *const u8,
    id_len: usize,
    failure_code: u32,
    payload: *const u8,
    payload_len: usize,
) -> i32 {
    with(vm, |core, _| {
        core.sys_complete_awakeable(
            string(id, id_len)?,
            value(failure_code, payload, payload_len)?,
            PayloadOptions::default(),
        )?;
        Ok(())
    })
}

/// # Safety
/// `vm` must be live, `key` readable for `len` bytes, and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_promise_get(
    vm: u64,
    key: *const u8,
    len: usize,
    handle: *mut u32,
) -> i32 {
    with(vm, |core, _| {
        *handle = core.sys_get_promise(string(key, len)?)?.into();
        Ok(())
    })
}

/// # Safety
/// `vm` must be live, `key` readable for `len` bytes, and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_promise_peek(
    vm: u64,
    key: *const u8,
    len: usize,
    handle: *mut u32,
) -> i32 {
    with(vm, |core, _| {
        *handle = core.sys_peek_promise(string(key, len)?)?.into();
        Ok(())
    })
}

/// # Safety
/// `vm` must be live, the buffers readable for their lengths, and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_promise_complete(
    vm: u64,
    key: *const u8,
    key_len: usize,
    failure_code: u32,
    payload: *const u8,
    payload_len: usize,
    handle: *mut u32,
) -> i32 {
    with(vm, |core, _| {
        *handle = core
            .sys_complete_promise(
                string(key, key_len)?,
                value(failure_code, payload, payload_len)?,
                PayloadOptions::default(),
            )?
            .into();
        Ok(())
    })
}

/// # Safety
/// `vm` must be live and `id` readable for `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_cancel_invocation(vm: u64, id: *const u8, len: usize) -> i32 {
    with(vm, |core, _| {
        Ok(core.sys_cancel_invocation(string(id, len)?)?)
    })
}

/// Waits for the result of the invocation that `target` names, see [`read_attach_target`].
///
/// # Safety
/// `vm` must be live, `target` readable for `len` bytes, and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_attach_invocation(
    vm: u64,
    target: *const u8,
    len: usize,
    handle: *mut u32,
) -> i32 {
    with(vm, |core, _| {
        let target = read_attach_target(bytes(target, len))?;
        *handle = core.sys_attach_invocation(target)?.into();
        Ok(())
    })
}

/// Reads that result as it is now: void while the invocation runs.
///
/// # Safety
/// Same as [`rsb_vm_attach_invocation`].
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_invocation_output(
    vm: u64,
    target: *const u8,
    len: usize,
    handle: *mut u32,
) -> i32 {
    with(vm, |core, _| {
        let target = read_attach_target(bytes(target, len))?;
        *handle = core.sys_get_invocation_output(target)?.into();
        Ok(())
    })
}

/// # Safety
/// `vm` must be live, `name` readable for `len` bytes, and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_signal(
    vm: u64,
    name: *const u8,
    len: usize,
    handle: *mut u32,
) -> i32 {
    with(vm, |core, _| {
        *handle = core.create_signal_handle(string(name, len)?)?.into();
        Ok(())
    })
}

/// # Safety
/// `vm` must be live and the buffers readable for their lengths.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_complete_signal(
    vm: u64,
    id: *const u8,
    id_len: usize,
    name: *const u8,
    name_len: usize,
    failure_code: u32,
    payload: *const u8,
    payload_len: usize,
) -> i32 {
    with(vm, |core, _| {
        core.sys_complete_signal(
            string(id, id_len)?,
            string(name, name_len)?,
            value(failure_code, payload, payload_len)?,
        )?;
        Ok(())
    })
}

// --- Side effects

/// # Safety
/// `vm` must be live, `name` readable for `len` bytes, and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_run(vm: u64, name: *const u8, len: usize, handle: *mut u32) -> i32 {
    with(vm, |core, _| {
        *handle = core.sys_run(string(name, len)?)?.handle.into();
        Ok(())
    })
}

pub const RUN_SUCCESS: u32 = 0;
pub const RUN_TERMINAL: u32 = 1;
pub const RUN_RETRYABLE: u32 = 2;

/// Proposes the outcome of a run. `payload` is the result, a [`failure`] when `kind` is terminal, or
/// the message when it is retryable; `policy` decides whether a retryable failure is tried again.
///
/// # Safety
/// `vm` must be live and the buffers readable for their lengths.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_propose_run(
    vm: u64,
    handle: u32,
    kind: u32,
    code: u32,
    payload: *const u8,
    payload_len: usize,
    attempt_ms: u64,
    policy: *const u8,
    policy_len: usize,
) -> i32 {
    with(vm, |core, _| {
        let result = match kind {
            RUN_SUCCESS => RunExitResult::Success(bytes(payload, payload_len).to_vec().into()),
            RUN_TERMINAL => {
                RunExitResult::TerminalFailure(failure(code, bytes(payload, payload_len))?)
            }
            RUN_RETRYABLE => RunExitResult::RetryableFailure {
                attempt_duration: Duration::from_millis(attempt_ms),
                error: retryable(code, string(payload, payload_len)?, 0, 0)?,
            },
            _ => return Err(Failure::Argument),
        };
        let policy = read_retry_policy(bytes(policy, policy_len))?;
        core.propose_run_completion(handle.into(), result, policy)?;
        Ok(())
    })
}

// --- Finishing

/// # Safety
/// `vm` must be live and `payload` readable for `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_write_output(
    vm: u64,
    failure_code: u32,
    payload: *const u8,
    len: usize,
) -> i32 {
    with(vm, |core, _| {
        core.sys_write_output(
            value(failure_code, payload, len)?,
            PayloadOptions::default(),
        )?;
        Ok(())
    })
}

/// # Safety
/// `vm` must be live.
#[no_mangle]
pub unsafe extern "C" fn rsb_vm_end(vm: u64) -> i32 {
    with(vm, |core, _| Ok(core.sys_end()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(version: u32) -> Vec<u8> {
        let mut h = Vec::new();
        h.put_u32(1);
        h.put_str("content-type");
        h.put_str(&format!("application/vnd.restate.invocation.v{version}"));
        h
    }

    #[test]
    fn construction_failures_still_return_a_usable_handle() {
        unsafe {
            for (raw, expected) in [(headers(1), ERR_VM), (vec![9, 0, 0, 0], ERR_ARGUMENT)] {
                let mut status = OK;
                let vm = rsb_vm_new(raw.as_ptr(), raw.len(), &mut status);
                assert_eq!(status, expected);
                assert!(rsb_scratch_len(vm) > 2);
                assert_eq!(rsb_vm_take_output(vm), ERR_PANIC);
                rsb_vm_free(vm);
            }
        }
    }

    #[test]
    fn response_head_and_early_eof() {
        unsafe {
            let raw = headers(rsb_max_protocol_version());
            let mut status = ERR_VM;
            let vm = rsb_vm_new(raw.as_ptr(), raw.len(), &mut status);
            assert_eq!(status, OK);
            assert_eq!(rsb_vm_response_head(vm), OK);
            let mut head = vec![0; rsb_scratch_len(vm) as usize];
            rsb_scratch_copy(vm, head.as_mut_ptr(), head.len());
            assert_eq!(u16::from_le_bytes([head[0], head[1]]), 200);

            let mut ready = 1;
            assert_eq!(rsb_vm_is_ready(vm, &mut ready), OK);
            assert_eq!(ready, 0);
            assert_eq!(rsb_vm_notify_input_closed(vm), OK);
            assert_eq!(rsb_vm_is_ready(vm, &mut ready), ERR_VM);
            rsb_vm_free(vm);
        }
    }

    #[test]
    fn wire_rejects_truncation_and_trailing_bytes() {
        let mut ok = Vec::new();
        ok.put_str("svc");
        ok.put_str("handler");
        ok.put_opt_str(Some("key"));
        (0..3).for_each(|_| ok.put_opt_str(None));
        ok.put_u32(0);
        let target = read_target(&ok).ok().unwrap();
        assert_eq!(
            (target.service.as_str(), target.key.as_deref()),
            ("svc", Some("key"))
        );
        assert!(read_target(&ok[..ok.len() - 1]).is_err());
        ok.push(0);
        assert!(read_target(&ok).is_err());

        let mut attach = vec![2];
        for part in ["svc", "handler", "once"] {
            if part == "handler" {
                attach.put_opt_str(None);
            }
            attach.put_str(part);
        }
        attach.put_opt_str(Some("tenant"));
        assert!(matches!(
            read_attach_target(&attach),
            Ok(AttachInvocationTarget::IdempotencyId { service_key: None, scope: Some(s), .. }) if s == "tenant"
        ));
        assert!(read_attach_target(&[3]).is_err());

        let mut failed = Vec::new();
        failed.put_str("declined");
        failed.put_pairs(&[("reason".into(), "funds".into())]);
        let got = failure(402, &failed).ok().unwrap();
        assert_eq!((got.code, got.metadata.len()), (402, 1));
        assert!(failure(402, b"declined").is_err());

        // A huge count over an empty buffer must fail without allocating for it.
        assert!(Reader::new(&u32::MAX.to_le_bytes()).pairs().is_err());
    }
}
