//! Handler decline: taking the input a handler ran on must be a single atomic step.
//!
//! A group that may decline runs its handler on a copy of the head of its queue and takes the
//! head afterwards only if it is still the one it ran on (`try_recv_if_seq`). Performing that
//! take as a peek followed by a separate pop would let a concurrent taker steal the head so the
//! pop takes the next envelope and answers the wrong sender. This test races a second taker
//! against `try_recv_if_seq` and fails if it ever returns an envelope other than the requested one.

use funga_stroma_core::chan::request::{CallError, Envelope, Ledger, Mailbox, Overload, RoomWatch};
use funga_stroma_core::erased::{DynReq, ErasedReq};
use funga_stroma_core::kind::Bytes;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

fn envelope(n: u8) -> Envelope<Bytes, Bytes> {
    Envelope {
        msg: Bytes::new(vec![n]),
        reply: None,
        from: 0,
        sender_mod_name: None,
        sender_actor: 0,
        key: None,
        at: funga_stroma_core::seam::Instant(0),
        cause: None,
        bytes: 0,
        seq: 0,
        passed: None,
    }
}

#[test]
fn an_erased_take_of_a_numbered_input_never_takes_another() {
    let mb = Mailbox::<Bytes, Bytes>::new(64, Overload::TellSender, Arc::new(Ledger::new()));
    let req = Arc::new(DynReq::new(mb.clone(), Weak::new()));
    let rounds = 400_000u64;
    let wrong = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    // The other taker (a drain, in the runtime) takes whatever is first, all the time.
    let others: Vec<_> = (0..2)
        .map(|_| {
            let (req, stop) = (req.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let _ = req.try_recv();
                }
            })
        })
        .collect();
    for _ in 0..rounds {
        let _ = mb.try_send(envelope(1));
        let _ = mb.try_send(envelope(2));
        let Some(first) = mb.peek_seq() else { continue };
        if let Some(got) = req.try_recv_if_seq(first)
            && got.seq != first
        {
            wrong.fetch_add(1, Ordering::SeqCst);
        }
    }
    stop.store(true, Ordering::SeqCst);
    for t in others {
        let _ = t.join();
    }
    assert_eq!(
        wrong.load(Ordering::SeqCst),
        0,
        "try_recv_if_seq returned an envelope other than the numbered one (of {rounds} rounds)"
    );
}

/// A group parked on a target waits for room through `RoomWatch`; a target that fails must wake it
/// and return `Failed` (never "no room yet"), so the input is offered again and its handler's send
/// receives the failure.
#[test]
fn a_failed_target_wakes_a_parked_waiter_and_refuses_room() {
    let mb = Mailbox::<Bytes, Bytes>::new(2, Overload::TellSender, Arc::new(Ledger::new()));
    let room: Arc<dyn RoomWatch> = mb.clone();
    let _ = mb.try_send(envelope(1));
    let _ = mb.try_send(envelope(2));
    assert_eq!(room.room_for(7, 1), Ok(false), "full: no room yet");
    let mut l = room.space_listener();
    room.add_space_waiter();
    let woken = Arc::new(AtomicBool::new(false));
    let waiter = {
        let woken = woken.clone();
        std::thread::spawn(move || {
            funga_stroma_core::seam::block_on(async move { l.changed().await });
            woken.store(true, Ordering::SeqCst);
        })
    };
    mb.set_failed(Some("consumer gave up".into()));
    mb.drain_fail(
        CallError::Failed("consumer gave up".into()),
        funga_stroma_core::seam::Instant(0),
    );
    let _ = waiter.join();
    room.remove_space_waiter();
    assert!(
        woken.load(Ordering::SeqCst),
        "the parked waiter was not woken by the failure"
    );
    assert_eq!(room.room_for(7, 1), Err(CallError::Failed("consumer gave up".into())));
}
