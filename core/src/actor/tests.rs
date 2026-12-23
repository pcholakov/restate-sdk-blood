//! These play Restate's side of the stream, with messages encoded by hand.

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;

const START: u16 = 0x0000;
const SHUTDOWN: u16 = 0x0001;
const ERROR: u16 = 0x0002;
const END: u16 = 0x0003;
const HEARTBEAT: u16 = 0x0004;
const CALL: u16 = 0x0420;
const RESULT: u16 = 0x8000;
const SIGNAL: u16 = 0x8001;

fn varint(mut n: u64) -> Vec<u8> {
    let mut out = Vec::new();
    while n > 127 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
    out
}

fn number(field: u64, n: u64) -> Vec<u8> {
    [varint(field << 3), varint(n)].concat()
}

fn text(field: u64, s: &[u8]) -> Vec<u8> {
    [varint(field << 3 | 2), varint(s.len() as u64), s.to_vec()].concat()
}

fn message(ty: u16, body: &[u8]) -> Vec<u8> {
    let mut out = ((ty as u64) << 48 | body.len() as u64)
        .to_be_bytes()
        .to_vec();
    out.extend_from_slice(body);
    out
}

fn result(id: u64, value: &str) -> Vec<u8> {
    let value = text(5, &text(1, value.as_bytes()));
    message(RESULT, &[number(1, id), value].concat())
}

/// The first varint field `field` of a message, or 0.
fn read_number(mut body: &[u8], field: u64) -> u64 {
    fn next(body: &mut &[u8]) -> u64 {
        let (mut n, mut shift) = (0, 0);
        loop {
            let b = body[0];
            *body = &body[1..];
            n |= ((b & 127) as u64) << shift;
            shift += 7;
            if b < 128 {
                return n;
            }
        }
    }
    while !body.is_empty() {
        let tag = next(&mut body);
        let n = next(&mut body);
        match tag & 7 {
            0 if tag >> 3 == field => return n,
            0 => {}
            _ => body = &body[n as usize..],
        }
    }
    0
}

/// One thread's handle, freed when dropped.
struct Side(u64);

impl Drop for Side {
    fn drop(&mut self) {
        unsafe { rsb_er_free(self.0) }
    }
}

impl Side {
    fn open(content_type: &str) -> (Self, i32) {
        let mut headers = Vec::new();
        headers.put_pairs(&[("content-type".into(), content_type.into())]);
        let mut status = OK;
        let vm = unsafe { rsb_er_new(headers.as_ptr(), headers.len(), &mut status) };
        (Side(vm), status)
    }

    /// A running attempt, as its connection and its handler hold it.
    fn start(cancelled: bool) -> (Self, Self) {
        let (connection, status) =
            Side::open("application/vnd.restate.invocation.explicitrecovery.v1");
        assert_eq!(status, OK);
        let start = [
            text(1, b"0123456789abcdefghijklmn"),
            text(2, b"inv_test"),
            text(3, b"ann"),
            text(5, &text(1, b"41")),
            number(16, 2),
            number(17, 1),
            number(18, cancelled as u64),
        ];
        let start = message(START, &start.concat());
        assert!(!connection.is_ready());
        assert!(!connection.feed(&start[..9]) && !connection.is_ready());
        assert!(!connection.feed(&start[9..]) && connection.is_ready());
        let handler = Side(unsafe { rsb_er_share(connection.0) });
        (connection, handler)
    }

    fn scratch(&self) -> Vec<u8> {
        unsafe {
            let mut out = vec![0; rsb_er_scratch_len(self.0) as usize];
            rsb_er_scratch_copy(self.0, out.as_mut_ptr(), out.len());
            out
        }
    }

    fn is_ready(&self) -> bool {
        let mut ready = 0;
        assert_eq!(unsafe { rsb_er_is_ready(self.0, &mut ready) }, OK);
        ready != 0
    }

    /// Whether the handler is to be woken.
    fn feed(&self, bytes: &[u8]) -> bool {
        let mut wake = 0;
        let status = unsafe { rsb_er_notify_input(self.0, bytes.as_ptr(), bytes.len(), &mut wake) };
        assert_eq!(status, OK);
        wake != 0
    }

    fn close(&self) -> bool {
        let mut wake = 0;
        assert_eq!(unsafe { rsb_er_notify_input_closed(self.0, &mut wake) }, OK);
        wake != 0
    }

    /// The messages to send, and whether the response ends after them.
    fn output(&self) -> (Vec<(u16, Vec<u8>)>, bool) {
        let mut last = 0;
        assert_eq!(unsafe { rsb_er_take_output(self.0, &mut last) }, OK);
        let (mut bytes, mut out) = (&self.scratch()[..], Vec::new());
        while !bytes.is_empty() {
            let header = u64::from_be_bytes(bytes[..8].try_into().unwrap());
            let end = 8 + header as u32 as usize;
            out.push(((header >> 48) as u16, bytes[8..end].to_vec()));
            bytes = &bytes[end..];
        }
        (out, last != 0)
    }

    fn types(&self) -> Vec<u16> {
        self.output().0.iter().map(|m| m.0).collect()
    }

    fn heartbeat(&self) -> bool {
        let mut sent = 0;
        assert_eq!(unsafe { rsb_er_heartbeat(self.0, &mut sent) }, OK);
        sent != 0
    }

    /// The handles of the id and of the result.
    fn call(&self, idempotency_key: Option<&str>) -> Result<(u32, u32), i32> {
        let mut target = Vec::new();
        target.put_str("Counter");
        target.put_str("add");
        target.put_opt_str(Some("bob"));
        target.put_opt_str(idempotency_key);
        target.put_opt_str(None);
        target.put_opt_str(None);
        target.put_pairs(&[]);
        let (mut id, mut result) = (0, 0);
        let status = unsafe {
            rsb_er_call(
                self.0,
                target.as_ptr(),
                target.len(),
                b"1".as_ptr(),
                1,
                &mut id,
                &mut result,
            )
        };
        (status == OK).then_some((id, result)).ok_or(status)
    }

    /// The next notification's handle and value, or 0.
    fn next(&self, wait: bool) -> Result<(u32, Vec<u8>), i32> {
        let mut handle = 0;
        match unsafe { rsb_er_next(self.0, wait as u32, &mut handle) } {
            OK => Ok((handle, self.scratch())),
            status => Err(status),
        }
    }
}

fn success(value: &str) -> Vec<u8> {
    [b"\x02", value.as_bytes()].concat()
}

#[test]
fn two_calls_answered_in_reverse_order() {
    let (connection, handler) = Side::start(false);
    assert_eq!(unsafe { rsb_er_input(handler.0) }, OK);
    let input = handler.scratch();
    assert!(input.starts_with(b"\x08\0\0\0inv_test\x03\0\0\0ann\x02\0\0\0\0\0\0\0"));
    assert!(input.ends_with(b"41"));

    let (_, first) = handler.call(None).unwrap();
    let (_, second) = handler.call(None).unwrap();
    let (sent, last) = connection.output();
    assert!(!last);
    assert_eq!(sent.iter().map(|m| m.0).collect::<Vec<_>>(), [CALL, CALL]);
    let ids: Vec<u64> = sent.iter().map(|m| read_number(&m.1, 11)).collect();

    // The handler works, then waits, and only then heartbeats stop.
    assert!(connection.heartbeat());
    assert_eq!(connection.types(), [HEARTBEAT]);
    assert_eq!(handler.next(false).unwrap().0, 0);
    assert!(connection.heartbeat());
    assert_eq!(handler.next(true).unwrap().0, 0);
    assert!(!connection.heartbeat());
    assert_eq!(connection.types(), [HEARTBEAT]);

    // One wait, one wake, however much arrives.
    assert!(connection.feed(&result(ids[1], "two")));
    assert!(!connection.feed(&result(ids[0], "one")));
    assert!(connection.heartbeat());
    assert_eq!(handler.next(true).unwrap(), (second, success("two")));
    assert_eq!(handler.next(true).unwrap(), (first, success("one")));

    assert_eq!(unsafe { rsb_er_end(handler.0, 0, b"3".as_ptr(), 1) }, OK);
    // The response ends once Restate has closed its side.
    let (sent, last) = connection.output();
    assert_eq!((sent[1].0, last), (END, false));
    assert!(!connection.heartbeat());
    connection.close();
    assert_eq!(connection.output(), (vec![], true));
}

#[test]
fn a_close_is_answered_without_the_handler() {
    let (connection, handler) = Side::start(false);
    handler.call(None).unwrap();
    // The call races the close and wins: it leaves first.
    assert!(!connection.close());
    let (sent, last) = connection.output();
    assert_eq!(
        sent.iter().map(|m| m.0).collect::<Vec<_>>(),
        [CALL, SHUTDOWN]
    );
    assert!(last);

    // The handler comes back too late. Everything it tries fails, and nothing leaves.
    assert_eq!(handler.call(None), Err(ERR_SUSPENDED));
    assert_eq!(handler.next(true), Err(ERR_SUSPENDED));
    let ended = unsafe { rsb_er_end(handler.0, 0, b"3".as_ptr(), 1) };
    assert_eq!(ended, ERR_SUSPENDED);
    unsafe { rsb_er_notify_error(handler.0, 500, b"late".as_ptr(), 4, 0, 0) };
    assert_eq!(connection.output(), (vec![], true));

    // The attempt outlives whichever side goes first.
    drop(connection);
    assert_eq!(handler.call(None), Err(ERR_SUSPENDED));
}

#[test]
fn a_shutdown_counts_only_what_the_handler_took() {
    for taken in 0..=2 {
        let (connection, handler) = Side::start(false);
        handler.call(None).unwrap();
        handler.call(None).unwrap();
        let (sent, _) = connection.output();
        for m in &sent {
            connection.feed(&result(read_number(&m.1, 11), "x"));
        }
        (0..taken).for_each(|_| assert_ne!(handler.next(false).unwrap().0, 0));
        connection.close();
        let (sent, _) = connection.output();
        assert_eq!(sent[0].0, SHUTDOWN);
        assert_eq!(read_number(&sent[0].1, 1), taken);
    }
}

#[test]
fn the_end_of_an_attempt_wakes_its_handler() {
    let (connection, handler) = Side::start(false);
    assert_eq!(handler.next(true).unwrap().0, 0);
    assert!(connection.close());
    assert_eq!(handler.next(true), Err(ERR_SUSPENDED));

    // Restate breaks the protocol: no such message.
    let (connection, handler) = Side::start(false);
    assert_eq!(handler.next(true).unwrap().0, 0);
    assert!(connection.feed(&message(0x7777, b"")));
    assert_eq!(connection.types(), [ERROR]);
    assert_eq!(handler.next(true), Err(ERR_VM));
}

#[test]
fn a_cancellation_arrives_as_a_notification_or_with_the_start() {
    let (connection, handler) = Side::start(false);
    connection.feed(&message(SIGNAL, &number(2, 1)));
    assert_eq!(handler.next(false).unwrap().0, rsb_er_cancel_handle());

    let (_connection, handler) = Side::start(true);
    assert_eq!(unsafe { rsb_er_input(handler.0) }, OK);
    let flags = b"ann\x02\0\0\0\x01\0\0\0";
    assert!(handler.scratch().windows(flags.len()).any(|w| w == flags));
}

#[test]
fn a_value_that_restate_would_refuse_fails_that_action_alone() {
    let (connection, handler) = Side::start(false);
    assert_eq!(handler.call(Some("")), Err(ERR_INPUT));
    assert!(handler.scratch().starts_with(&400u16.to_le_bytes()));
    let id = b"order-7";
    let cancelled = unsafe { rsb_er_cancel_invocation(handler.0, id.as_ptr(), id.len()) };
    assert_eq!(cancelled, ERR_INPUT);
    assert!(connection.types().is_empty());
    handler.call(Some("once")).unwrap();
    assert_eq!(connection.types(), [CALL]);
}

#[test]
fn output_is_announced_once_until_it_is_taken() {
    let (connection, handler) = Side::start(false);
    let announce = || unsafe { rsb_er_announce(handler.0) };
    for _ in 0..2 {
        handler.call(None).unwrap();
        assert_eq!((announce(), announce()), (1, 0));
        assert_eq!(connection.types(), [CALL]);
    }
}

#[test]
fn only_this_protocol_is_spoken() {
    for other in ["explicitrecovery.v2", "v7"] {
        let (vm, status) = Side::open(&format!("application/vnd.restate.invocation.{other}"));
        assert_eq!(status, ERR_VM);
        assert!(vm.scratch().starts_with(&415u16.to_le_bytes()));
        assert_eq!(vm.next(true), Err(ERR_PANIC));
    }
}

/// Restate answers while the handler is about to wait, over and over.
#[test]
fn no_wakeup_is_lost() {
    let (connection, handler) = Side::start(false);
    let (wake, woken) = mpsc::channel();
    let done = AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            // Spins, to answer as soon as the call is there.
            while !done.load(Ordering::Relaxed) {
                for (_, body) in connection.output().0 {
                    if connection.feed(&result(read_number(&body, 11), "x")) {
                        wake.send(()).unwrap();
                    }
                }
            }
        });
        let lost = (0..30_000).find(|round| {
            let (_, result) = handler.call(None).unwrap();
            // Meets the answer at a different point each time.
            (0..round % 500).for_each(|_| std::hint::spin_loop());
            loop {
                if handler.next(true).unwrap().0 == result {
                    return false;
                }
                if woken.recv_timeout(Duration::from_secs(2)).is_err() {
                    return true;
                }
            }
        });
        done.store(true, Ordering::Relaxed);
        assert_eq!(lost, None, "this call was answered, and nobody told");
    });
}
