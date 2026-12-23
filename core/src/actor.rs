//! C ABI over [`CoreExplicitRecoveryVM`], the state machine of an attempt of an actor.
//!
//! It follows the conventions of the crate, with one difference: two threads use an attempt at once.
//! The connection's thread feeds it and sends its output, so that a shutdown is answered while the
//! handler is busy. The handler's thread makes the actions and takes the results.
//!
//! Each thread has a handle of its own ([`rsb_er_share`]) with its own scratch buffer. The state
//! machine is behind a mutex that every call takes briefly, and none holds while it waits.
//!
//! The handler waits in two steps: [`rsb_er_next`] looks for a notification and, if there is none,
//! notes under the same lock that the handler waits. Whichever call can end the wait then says so
//! through its `wake` output, once, and the caller passes that on over a channel that keeps it.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use restate_sdk_shared_core::explicit_recovery::{
    ActionOptions, AttemptState, CoreExplicitRecoveryVM, ExplicitRecoveryVM, Options,
    ProtocolVersion, StateScope,
};

use crate::wire::{Reader, Writer};
use crate::{
    bytes, panic_message, put_headers, put_value, read_attach_target, read_target, retryable,
    string, value, Failure, Outcome, ERR_ARGUMENT, ERR_PANIC, ERR_SUSPENDED, ERR_VM, OK,
};

/// The runtime would refuse a value the handler gave to an action. Nothing was sent and the attempt
/// goes on; scratch is `code: u16, message: str`.
pub const ERR_INPUT: i32 = -5;

struct Attempt {
    /// `None` when construction failed or a call panicked.
    vm: Option<CoreExplicitRecoveryVM>,
    /// The handler found no notification and waits to be woken.
    waiting: bool,
    /// The connection knows that there is output, and hasn't taken it yet.
    announced: bool,
}

struct Handle {
    attempt: Arc<Mutex<Attempt>>,
    scratch: Vec<u8>,
}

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
            Ok(Err(Failure::Vm(e))) => {
                let status = if e.is_invalid_input() {
                    ERR_INPUT
                } else if e.is_suspended_error() {
                    ERR_SUSPENDED
                } else {
                    ERR_VM
                };
                self.fail(status, e.code(), e.message())
            }
            Ok(Err(Failure::Argument)) => self.fail(ERR_ARGUMENT, 500, "malformed SDK argument"),
            Err(panic) => self.fail(ERR_PANIC, 500, &panic_message(panic)),
        }
    }
}

fn lock(attempt: &Mutex<Attempt>) -> MutexGuard<'_, Attempt> {
    // A panic is caught with the lock held, and takes the state machine away. So a poisoned lock
    // still guards a consistent value.
    attempt.lock().unwrap_or_else(PoisonError::into_inner)
}

/// # Safety
/// `vm` must come from [`rsb_er_new`] or [`rsb_er_share`], still be live, and have no other call in
/// flight. Calls on another handle of the same attempt may be.
unsafe fn with(
    vm: u64,
    call: impl FnOnce(&mut CoreExplicitRecoveryVM, &mut bool, &mut Vec<u8>) -> Outcome,
) -> i32 {
    let handle = &mut *(vm as *mut Handle);
    handle.scratch.clear();
    let shared = handle.attempt.clone();
    let mut attempt = lock(&shared);
    let Attempt { vm, waiting, .. } = &mut *attempt;
    let Some(core) = vm.as_mut() else {
        return handle.fail(ERR_PANIC, 500, "the VM is closed");
    };
    let scratch = &mut handle.scratch;
    let outcome = catch_unwind(AssertUnwindSafe(|| call(core, waiting, scratch)));
    if outcome.is_err() {
        *vm = None;
    }
    drop(attempt);
    handle.settle(outcome)
}

/// Runs `call`, which may bring what the handler waits for, or end the attempt.
///
/// # Safety
/// Same as [`with`], and `wake` must be writable.
unsafe fn with_wake(
    vm: u64,
    wake: *mut u32,
    call: impl FnOnce(&mut CoreExplicitRecoveryVM) -> Outcome,
) -> i32 {
    let status = with(vm, |core, _, _| call(core));
    // Also after a panic: the handler finds the state machine gone.
    let shared = &(*(vm as *const Handle)).attempt;
    *wake = std::mem::take(&mut lock(shared).waiting) as u32;
    status
}

// --- Versions

#[no_mangle]
pub extern "C" fn rsb_er_min_protocol_version() -> u32 {
    ProtocolVersion::minimum_supported_version() as u32
}

#[no_mangle]
pub extern "C" fn rsb_er_max_protocol_version() -> u32 {
    ProtocolVersion::maximum_supported_version() as u32
}

// --- Lifecycle

/// Creates an attempt from the request headers (`count, (str, str)...`). The handle is always valid
/// and always needs [`rsb_er_free`], even when `status` reports a failure.
///
/// # Safety
/// `headers` must be readable for `len` bytes and `status` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_new(headers: *const u8, len: usize, status: *mut i32) -> u64 {
    let created = catch_unwind(AssertUnwindSafe(|| -> Outcome<CoreExplicitRecoveryVM> {
        let headers = Reader::new(bytes(headers, len)).pairs()?;
        Ok(CoreExplicitRecoveryVM::new(headers, Options::default())?)
    }));
    let mut vm = None;
    let outcome = created.map(|r| r.map(|core| vm = Some(core)));
    let mut handle = Box::new(Handle {
        attempt: Arc::new(Mutex::new(Attempt {
            vm,
            waiting: false,
            announced: false,
        })),
        scratch: Vec::new(),
    });
    *status = handle.settle(outcome);
    Box::into_raw(handle) as u64
}

/// Another handle on the same attempt, for another thread. It needs its own [`rsb_er_free`].
///
/// # Safety
/// `vm` must be live.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_share(vm: u64) -> u64 {
    Box::into_raw(Box::new(Handle {
        attempt: (*(vm as *const Handle)).attempt.clone(),
        scratch: Vec::new(),
    })) as u64
}

/// Frees the handle, and the attempt with its last one.
///
/// # Safety
/// `vm` must come from [`rsb_er_new`] or [`rsb_er_share`] and not have been freed.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_free(vm: u64) {
    let handle = Box::from_raw(vm as *mut Handle);
    let _ = catch_unwind(AssertUnwindSafe(|| drop(handle)));
}

/// # Safety
/// `vm` must be live.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_scratch_len(vm: u64) -> u64 {
    (*(vm as *const Handle)).scratch.len() as u64
}

/// Copies the scratch buffer into `dst`, or does nothing when the lengths differ.
///
/// # Safety
/// `vm` must be live and `dst` writable for `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_scratch_copy(vm: u64, dst: *mut u8, len: usize) {
    let scratch = &(*(vm as *const Handle)).scratch;
    if len != 0 && len == scratch.len() {
        std::ptr::copy_nonoverlapping(scratch.as_ptr(), dst, len);
    }
}

// --- The connection's side

/// Scratch: `status: u16, count: u32, (str, str)...`.
///
/// # Safety
/// `vm` must be live.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_response_head(vm: u64) -> i32 {
    with(vm, |core, _, out| {
        let head = core.get_response_head();
        out.put_u16(head.status_code);
        put_headers(out, &head.headers);
        Ok(())
    })
}

/// # Safety
/// `vm` must be live, `ptr` readable for `len` bytes and `wake` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_notify_input(
    vm: u64,
    ptr: *const u8,
    len: usize,
    wake: *mut u32,
) -> i32 {
    with_wake(vm, wake, |core| {
        core.notify_input(bytes(ptr, len).to_vec().into());
        Ok(())
    })
}

/// Restate closed its side, or the request broke off: ends the attempt, unless the handler already
/// did. The answer to Restate is in the output at once, without the handler's help.
///
/// # Safety
/// `vm` must be live and `wake` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_notify_input_closed(vm: u64, wake: *mut u32) -> i32 {
    with_wake(vm, wake, |core| {
        core.notify_input_closed();
        Ok(())
    })
}

/// Scratch: the bytes to send, possibly none. `last` says to end the response after them.
///
/// # Safety
/// `vm` must be live and `last` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_take_output(vm: u64, last: *mut u32) -> i32 {
    // First, so that whatever is queued from here on is announced again.
    lock(&(*(vm as *const Handle)).attempt).announced = false;
    with(vm, |core, _, out| {
        out.extend_from_slice(&core.take_output());
        *last = core.should_close_output() as u32;
        Ok(())
    })
}

/// # Safety
/// `vm` must be live and `ready` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_is_ready(vm: u64, ready: *mut u32) -> i32 {
    with(vm, |core, _, _| {
        *ready = core.is_ready_to_execute()? as u32;
        Ok(())
    })
}

/// Tells Restate that the handler works, unless it waits for Restate or the attempt is over. `sent`
/// says whether it did. The lock keeps a heartbeat from following the start of a wait.
///
/// # Safety
/// `vm` must be live and `sent` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_heartbeat(vm: u64, sent: *mut u32) -> i32 {
    with(vm, |core, waiting, _| {
        let works = !*waiting && core.state() == AttemptState::Running;
        if works {
            core.heartbeat()?;
        }
        *sent = works as u32;
        Ok(())
    })
}

// --- The handler's side

/// Scratch: `id, key: str, attempt, cancelled: u32, count: u32, headers`, `idempotency_key, scope,
/// limit_key: opt str`, then the input payload up to the end.
///
/// # Safety
/// `vm` must be live.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_input(vm: u64) -> i32 {
    with(vm, |core, _, out| {
        let input = core.get_input()?;
        out.put_str(&input.invocation_id);
        out.put_str(&input.key);
        out.put_u32(input.attempt);
        out.put_u32(core.is_cancelled() as u32);
        put_headers(out, &input.headers);
        out.put_opt_str(input.idempotency_key.as_deref());
        out.put_opt_str(input.scope.as_deref());
        out.put_opt_str(input.limit_key.as_deref());
        out.extend_from_slice(&input.input);
        Ok(())
    })
}

/// Whether the connection still has to be told that an action queued output. However fast a handler acts,
/// it is told once per [`rsb_er_take_output`].
///
/// # Safety
/// `vm` must be live.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_announce(vm: u64) -> u32 {
    let shared = &(*(vm as *const Handle)).attempt;
    !std::mem::replace(&mut lock(shared).announced, true) as u32
}

/// The handle [`rsb_er_next`] gives a cancellation of this invocation.
#[no_mangle]
pub extern "C" fn rsb_er_cancel_handle() -> u32 {
    restate_sdk_shared_core::CANCEL_NOTIFICATION_HANDLE.into()
}

/// Takes the next notification: `handle`, and in scratch a value as in `rsb_vm_take_notification`.
/// Taking it counts as having acted on it: Restate restarts an attempt that it shut down with
/// notifications not taken. So only the handler's thread may call this, when it can act.
///
/// `handle` is 0 when there is none. With `wait` the handler then has to wait for a `wake`.
///
/// # Safety
/// `vm` must be live and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_next(vm: u64, wait: u32, handle: *mut u32) -> i32 {
    with(vm, |core, waiting, out| {
        *handle = 0;
        match core.take_next_notification()? {
            Some(got) => {
                *handle = got.handle.into();
                put_value(out, Some(got.value));
            }
            None => *waiting = wait != 0,
        }
        Ok(())
    })
}

/// # Safety
/// `vm` must be live, the buffers readable for their lengths, and the outputs writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_call(
    vm: u64,
    target: *const u8,
    target_len: usize,
    input: *const u8,
    input_len: usize,
    id_handle: *mut u32,
    result_handle: *mut u32,
) -> i32 {
    with(vm, |core, _, _| {
        let handles = core.cmd_call(
            read_target(bytes(target, target_len))?,
            bytes(input, input_len).to_vec().into(),
            None,
            ActionOptions::default(),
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
pub unsafe extern "C" fn rsb_er_send(
    vm: u64,
    target: *const u8,
    target_len: usize,
    input: *const u8,
    input_len: usize,
    execute_at_ms: u64,
    id_handle: *mut u32,
) -> i32 {
    with(vm, |core, _, _| {
        *id_handle = core
            .cmd_send(
                read_target(bytes(target, target_len))?,
                bytes(input, input_len).to_vec().into(),
                (execute_at_ms != 0).then(|| Duration::from_millis(execute_at_ms)),
                ActionOptions::default(),
            )?
            .invocation_id_notification_handle
            .into();
        Ok(())
    })
}

/// # Safety
/// `vm` must be live and `id` readable for `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_cancel_invocation(vm: u64, id: *const u8, len: usize) -> i32 {
    with(vm, |core, _, _| {
        core.cmd_cancel_invocation(string(id, len)?, ActionOptions::default(), false)?;
        Ok(())
    })
}

/// Waits for the result of the invocation that `target` names, see `read_attach_target`.
///
/// # Safety
/// `vm` must be live, `target` readable for `len` bytes, and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_attach_invocation(
    vm: u64,
    target: *const u8,
    len: usize,
    handle: *mut u32,
) -> i32 {
    with(vm, |core, _, _| {
        let target = read_attach_target(bytes(target, len))?;
        *handle = core
            .cmd_attach_invocation(target, ActionOptions::default())?
            .into();
        Ok(())
    })
}

/// Reads the signal `index`, from 0, that this invocation received under `name`.
///
/// # Safety
/// `vm` must be live, `name` readable for `len` bytes, and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_signal(
    vm: u64,
    name: *const u8,
    len: usize,
    index: u32,
    handle: *mut u32,
) -> i32 {
    with(vm, |core, _, _| {
        *handle = core
            .cmd_signal_read(string(name, len)?, index, ActionOptions::default())?
            .into();
        Ok(())
    })
}

/// # Safety
/// `vm` must be live and the buffers readable for their lengths.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_complete_signal(
    vm: u64,
    id: *const u8,
    id_len: usize,
    name: *const u8,
    name_len: usize,
    failure_code: u32,
    payload: *const u8,
    payload_len: usize,
) -> i32 {
    with(vm, |core, _, _| {
        core.cmd_signal_send(
            string(id, id_len)?,
            string(name, name_len)?,
            Some(value(failure_code, payload, payload_len)?),
            ActionOptions::default(),
            false,
        )?;
        Ok(())
    })
}

// State of the invocation: every attempt of it finds what an earlier one stored.

/// # Safety
/// `vm` must be live, `key` readable for `len` bytes, and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_state_get(
    vm: u64,
    key: *const u8,
    len: usize,
    handle: *mut u32,
) -> i32 {
    with(vm, |core, _, _| {
        *handle = core
            .cmd_state_get(
                StateScope::UserInvocation,
                string(key, len)?,
                ActionOptions::default(),
            )?
            .into();
        Ok(())
    })
}

/// # Safety
/// `vm` must be live and `handle` writable.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_state_keys(vm: u64, handle: *mut u32) -> i32 {
    with(vm, |core, _, _| {
        *handle = core
            .cmd_state_get_keys(StateScope::UserInvocation, ActionOptions::default())?
            .into();
        Ok(())
    })
}

/// # Safety
/// `vm` must be live and both buffers readable for their lengths.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_state_set(
    vm: u64,
    key: *const u8,
    key_len: usize,
    val: *const u8,
    val_len: usize,
) -> i32 {
    with(vm, |core, _, _| {
        core.cmd_state_set(
            StateScope::UserInvocation,
            string(key, key_len)?,
            bytes(val, val_len).to_vec().into(),
            ActionOptions::default(),
            false,
        )?;
        Ok(())
    })
}

/// # Safety
/// `vm` must be live and `key` readable for `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_state_clear(vm: u64, key: *const u8, len: usize) -> i32 {
    with(vm, |core, _, _| {
        core.cmd_state_clear(
            StateScope::UserInvocation,
            string(key, len)?,
            ActionOptions::default(),
            false,
        )?;
        Ok(())
    })
}

/// Ends the invocation with its output.
///
/// # Safety
/// `vm` must be live and `payload` readable for `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_end(
    vm: u64,
    failure_code: u32,
    payload: *const u8,
    len: usize,
) -> i32 {
    with(vm, |core, _, _| {
        core.end(value(failure_code, payload, len)?)?;
        Ok(())
    })
}

/// Reports a retryable failure of the attempt, as `rsb_vm_notify_error`.
///
/// # Safety
/// `vm` must be live and `ptr` readable for `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn rsb_er_notify_error(
    vm: u64,
    code: u32,
    ptr: *const u8,
    len: usize,
    has_delay: u32,
    delay_ms: u64,
) -> i32 {
    with(vm, |core, _, _| {
        core.notify_error(retryable(code, string(ptr, len)?, has_delay, delay_ms)?);
        Ok(())
    })
}

#[cfg(test)]
mod tests;
