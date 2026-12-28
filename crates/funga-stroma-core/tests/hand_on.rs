//! Ordering edge cases: a message committed into a queue that closes while making room, and a
//! paused module's `for_each_in` holding up only its own kinds.
use funga_stroma_core::chan::request::{CallError, Envelope, Ledger, Mailbox, Overload, ReplyTx};
use funga_stroma_core::kind::Bytes;
use funga_stroma_core::rt_test::test_rt;
use funga_stroma_core::seam::Instant;
use funga_stroma_core::slot::Visibility;
use funga_stroma_core::{Key, System};
use std::sync::Arc;

fn envelope(n: u8, reply: Option<ReplyTx<Bytes>>, key: Option<u64>) -> Envelope<Bytes, Bytes> {
    Envelope {
        msg: Bytes::new(vec![n]),
        reply,
        from: 0,
        sender_mod_name: None,
        sender_actor: 0,
        key,
        at: Instant(0),
        cause: None,
        bytes: 0,
        seq: 0,
        passed: None,
    }
}

/// A message pushes an older one out, whose sender is told; what the sender does at that moment removes the slot. The new
/// message must not be left in a queue that has been closed and drained.
#[test]
fn a_message_is_not_left_in_a_queue_that_is_closed_while_it_makes_room() {
    for strategy in [Overload::DropOldest, Overload::NewestPerKey] {
        let mb = Mailbox::<Bytes, Bytes>::new(1, strategy, Arc::new(Ledger::new()));
        let closing = mb.clone();
        let told = ReplyTx::from_fn(
            Box::new(move |_| closing.fail_all(CallError::Gone("removed".into()), true, Instant(0))),
            None,
        );
        // Reserved while there is room, then the place is taken: `DropOldest` has to push out.
        if strategy == Overload::NewestPerKey {
            mb.set_cap(2);
        }
        let permit = mb.reserve_slot(1).unwrap();
        mb.set_cap(2);
        mb.try_send(envelope(1, Some(told), Some(7)))
            .map_err(|(_, e)| e)
            .unwrap();
        mb.set_cap(1);
        let _ = Mailbox::commit_reserved(permit, envelope(2, None, Some(7)));
        assert_eq!(mb.depth(), 0, "{strategy:?}: left where nobody will take it");
        assert_eq!(
            mb.dead_letters.lock().len(),
            1,
            "{strategy:?}: its loss is written down"
        );
        assert_eq!(mb.reserved_depth(), 0);
    }
}

/// A module can be paused for long, with children still to mount. That is no reason to let a request for somebody else's
/// kind wait, whatever its key.
#[test]
fn a_modules_children_to_come_hold_up_its_own_kinds_only() {
    let (rt, _ex) = test_rt(1);
    let sys = System::new(rt);
    let rows = sys.family_scoped("mod/Row@1", &[]);
    let guard = sys.note_mounter(rows, Some("mod".into()));
    let key = "k1".to_string().encode_key();
    sys.dyn_slot("mod/Row@1", "state", &key, sys.root, Visibility::Exported, false)
        .unwrap();
    let ask = |kind: &str, key: &[u8]| {
        let fam = sys.family_scoped(kind, &[]).id;
        sys.may_hand_on(kind, fam, key, &|| false, &|_| false)
    };
    assert!(matches!(ask("native/Keeper@1", &key), Err(CallError::Gone(_))));
    assert!(
        matches!(ask("module/Keeper@1", &key), Err(CallError::Gone(_))),
        "another module, whose name begins the same"
    );
    assert_eq!(ask("mod/Keeper@1", &key), Ok(()));
    drop(guard);
    assert!(matches!(ask("mod/Keeper@1", &key), Err(CallError::Gone(_))));
}
