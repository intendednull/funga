//! A request with a deadline limit: the asker gets either the answer or `Deadline`, never both;
//! once told `Deadline`, its request is not started and its queue slot is freed immediately.
use funga_stroma_core::chan::request::{
    CallError, Envelope, Ledger, Mailbox, Overload, ReplyRx, reply_pair_for, until,
};
use funga_stroma_core::seam::{Instant, block_on};
use std::sync::Arc;
use std::task::Poll;

fn ask(mb: &Mailbox<u8, u8>, msg: u8, limited: bool) -> Result<ReplyRx<u8>, CallError> {
    let (tx, rx) = reply_pair_for(Some(mb.ledger.clone()), limited);
    let e = Envelope {
        msg,
        reply: Some(tx),
        from: 0,
        sender_mod_name: None,
        sender_actor: 0,
        key: None,
        at: Instant(0),
        cause: None,
        bytes: 0,
        seq: 0,
        passed: None,
    };
    mb.try_send(e).map(|()| rx).map_err(|(_, why)| why)
}
fn mailbox(cap: usize) -> Arc<Mailbox<u8, u8>> {
    Mailbox::new(cap, Overload::TellSender, Arc::new(Ledger::new()))
}

#[test]
fn an_answer_that_comes_as_the_limit_ends_is_the_answer() {
    for limited in [true, false] {
        let (tx, rx) = reply_pair_for::<u8>(None, limited);
        let mut tx = Some(tx);
        // The limit is looked at after the answer was not there yet: the answer comes exactly in between.
        let limit = std::future::poll_fn(move |_| {
            if let Some(tx) = tx.take() {
                tx.send(Ok(7));
            }
            Poll::Ready(())
        });
        assert_eq!(block_on(until(rx, limit)), Some(Ok(7)), "limited: {limited}");
    }
}

#[test]
fn told_deadline_a_request_leaves_the_queue_and_one_still_to_be_done_stays() {
    let mb = mailbox(3);
    let (late, still, other) = (
        ask(&mb, 1, true).unwrap(),
        ask(&mb, 2, false).unwrap(),
        ask(&mb, 3, true).unwrap(),
    );
    assert!(matches!(ask(&mb, 4, true), Err(CallError::Full)));
    assert_eq!(block_on(until(late, std::future::ready(()))), None);
    assert_eq!(mb.depth(), 2, "its place is free though nobody took anything");
    assert_eq!(block_on(until(still, std::future::ready(()))), None);
    assert_eq!(mb.depth(), 2);
    let after = ask(&mb, 4, true).unwrap();
    let taken: Vec<u8> = std::iter::from_fn(|| mb.try_recv())
        .map(|e| {
            let n = e.msg;
            if let Some(tx) = e.reply {
                assert_eq!(tx.watch().unwrap().is_wanted(), n != 2, "{n}");
                tx.send(Ok(n));
            }
            n
        })
        .collect();
    assert_eq!(taken, [2, 3, 4], "in the order asked");
    assert_eq!((block_on(other), block_on(after)), (Ok(3), Ok(4)));
    assert_eq!(mb.ledger.outstanding(), 0);
}
