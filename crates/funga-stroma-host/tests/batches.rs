//! What a module asks for in one batch is done, or nothing of it, and what the host keeps for it until its handler ends is
//! charged.
mod by_hand;

use by_hand::{
    ROWS_NS, Rig, Small, actor, answer, decl, import, named, outbox, own, scripted, scripted_then_echo, slot, small,
    window,
};
use funga_stroma::decl::SPAWN_MODE_MULTI_WATCH;
use funga_stroma::v2_wire::{
    FAM_FLAG_WRITABLE, OPEN_FLAG_DECLARE, OutboxWriter, REPLY_STATUS_CALL_ERR, SHAPE_EVENT, SHAPE_REQUEST, SHAPE_STATE,
    SpawnSpecV2,
};
use funga_stroma::{CallError, Codec, Queue, RequestKind};
use funga_stroma_core::account::cost;
use funga_stroma_core::chan::event::EventOverload;
use funga_stroma_core::chan::request::Overload;
use funga_stroma_core::slot::Visibility;
use funga_stroma_host::module::{LoadOpts, ModStatus, ModuleCaps};
use funga_stroma_host::native;
use funga_stroma_host::perm::Dir;
use std::time::Duration;

/// What stands before the operation that is refused: one of each that has an effect.
fn everything(w: &mut OutboxWriter) {
    w.write_publish_raw(1, 1, false, b"state");
    w.write_family_put_raw(1, 1, b"row", b"value");
    w.write_emit_raw(1, 3, b"event");
    w.write_send(1, 4, &small("message"));
    w.write_named_timer_arm(1, false, "timer", 1, 5, &());
    w.write_call(1, 7, 5, None, b"call");
    w.write_stop_actor(2);
    w.write_drop_handle(6);
}

#[test]
fn a_batch_that_is_refused_at_its_last_operation_has_done_nothing() {
    type Write = fn(&mut OutboxWriter);
    // What comes last. All of the module's handler, or after the end of it.
    let last: &[(&str, Write)] = &[
        ("a message too large", |w| w.write_send_raw(1, 4, &[0; 64])),
        ("a message that is none", |w| w.write_send_raw(1, 4, &[0xff; 9])),
        ("a message to nobody", |w| w.write_send_raw(1, 99, &[])),
        ("a message to somebody not declared", |w| w.write_send_raw(1, 5, &[])),
        ("one message more than there are places", |w| {
            w.write_send(1, 4, &small("more"))
        }),
        ("a state of nobody", |w| w.write_publish_raw(1, 99, false, b"")),
        ("a state of somebody else", |w| w.write_publish_raw(1, 7, false, b"")),
        ("a state that does not fit into memory", |w| {
            w.write_publish_raw(1, 1, false, &[0; 200_000]);
        }),
        ("a row that does not fit into memory", |w| {
            w.write_family_put_raw(1, 1, b"row", &[0; 200_000]);
        }),
        ("a row of nobody", |w| w.write_family_put_raw(1, 99, b"row", b"")),
        ("a row with too long a name", |w| {
            w.write_family_put_raw(1, 1, &[0; 70_000], b"")
        }),
        ("a row taken from nobody", |w| w.write_family_remove_raw(1, 99, b"row")),
        ("an event of nobody", |w| w.write_emit_raw(1, 99, b"")),
        ("an event through a state", |w| w.write_emit_raw(1, 1, b"")),
        ("an event that does not fit into memory", |w| {
            w.write_emit_raw(1, 3, &[0; 200_000])
        }),
        ("a timer for nobody", |w| {
            w.write_named_timer_arm(1, false, "other", 1, 99, &());
        }),
        ("a timer more than it may have", |w| {
            w.write_named_timer_arm(1, false, "second", 1, 5, &());
            w.write_named_timer_arm(1, false, "third", 1, 5, &());
        }),
        ("a window that is too long", |w| {
            w.write_register_window(&window(1, 1, "many/Row@1", 1_000_000));
        }),
        ("a window more than it may have", |w| {
            for id in 1..=3 {
                w.write_register_window(&window(id, 1, "many/Row@1", 1));
            }
        }),
        ("a pattern more than it may have", |w| {
            for id in 1..=3 {
                w.write_register_pattern(id, "x-*", "Row@1", SHAPE_STATE, "read");
            }
        }),
        ("a pattern with too long a name", |w| {
            w.write_register_pattern(1, &"x".repeat(70_000), "Row@1", SHAPE_STATE, "read");
        }),
        ("a target that is nobody", |w| w.write_declare_send_target(1, 99)),
        ("watchers that it cannot have", |w| w.write_pass_watchers(&[1; 200])),
        ("a slot of somebody else", |w| {
            w.write_open_slot(&own(20, "srv/Mine@1", SHAPE_STATE))
        }),
        ("a slot of another shape", |w| {
            w.write_open_slot(&own(20, "many/State@1", SHAPE_EVENT))
        }),
        ("a slot that it has no permission for", |w| {
            w.write_open_slot(&import(20, "srv/Count@1", SHAPE_STATE));
        }),
        ("a slot more than it may have", |w| {
            for n in 0..100 {
                w.write_open_slot(&slot(
                    20 + n,
                    "many/State@1",
                    SHAPE_STATE,
                    &[n as u8],
                    OPEN_FLAG_DECLARE,
                ));
            }
        }),
        ("a family that it has no permission for", |w| {
            w.write_open_family(9, "srv/Rows@1", &[], 0, 0);
        }),
        ("a family of somebody else", |w| {
            w.write_open_family(9, "srv/Rows@1", ROWS_NS, FAM_FLAG_WRITABLE, 0);
        }),
        ("an actor that is there", |w| {
            w.write_spawn_actor(1, &actor(None, false, &[], &[]))
        }),
        ("an actor for a slot that has one", |w| {
            w.write_spawn_actor(9, &actor(None, false, &[(1, "state")], &[]));
        }),
        ("an actor more than it may have", |w| {
            for id in 10..20 {
                w.write_spawn_actor(id, &actor(None, false, &[], &[]));
            }
        }),
        ("a timer actor for nobody", |w| {
            w.write_spawn_timer(9, false, 1, 99, &())
        }),
        ("the end of an actor that is none", |w| w.write_stop_actor(99)),
        ("the end of somebody else's handler", |w| {
            w.write_actor_turn_done(99, true)
        }),
    ];
    for (n, (what, write)) in last.iter().enumerate() {
        for after_the_end in [false, true] {
            let what = format!(
                "{what}, {}",
                if after_the_end {
                    "after the end"
                } else {
                    "before the end"
                }
            );
            let rig = Rig::new(100 + n as u64);
            let received = rig.small_server();
            rig.limit("many", "srv/Small@1", Dir::Call, 1);
            let lines = [
                r#"{"export":"many/State@1","shape":"state"}"#,
                r#"{"export":"many/State@1","shape":"state","key":"*"}"#,
                r#"{"export":"many/Row@1","shape":"state","key":"*"}"#,
                r#"{"export":"many/Go@1","shape":"event"}"#,
                r#"{"export":"many/Event@1","shape":"event"}"#,
                r#"{"export":"many/Served@1","shape":"request"}"#,
                r#"{"export":"many/Spare@1","shape":"state"}"#,
                r#"{"export":"many/Other@1","shape":"state"}"#,
                r#"{"need":"srv/Small@1","shape":"request","dir":"call"}"#,
                r#"{"need":"core/Now@1","shape":"service","dir":"service"}"#,
            ];
            let init = outbox(|w| {
                w.write_open_slot(&own(1, "many/State@1", SHAPE_STATE));
                w.write_open_slot(&own(2, "many/Go@1", SHAPE_EVENT));
                w.write_open_slot(&own(3, "many/Event@1", SHAPE_EVENT));
                w.write_open_slot(&import(4, "srv/Small@1", SHAPE_REQUEST));
                w.write_open_slot(&own(5, "many/Served@1", SHAPE_REQUEST));
                w.write_open_slot(&own(6, "many/Spare@1", SHAPE_STATE));
                w.write_open_slot(&own(7, "many/Other@1", SHAPE_STATE));
                w.write_open_family(1, "many/Row@1", ROWS_NS, FAM_FLAG_WRITABLE, 0);
                w.write_spawn_actor(
                    1,
                    &actor(
                        Some((2, "event")),
                        true,
                        &[(1, "state"), (1, "family"), (3, "event")],
                        &[4],
                    ),
                );
                w.write_spawn_actor(2, &actor(None, false, &[(7, "state")], &[]));
            });
            let refused = outbox(|w| {
                everything(w);
                if after_the_end {
                    w.write_actor_turn_done(1, true);
                }
                write(w);
                if !after_the_end {
                    w.write_actor_turn_done(1, true);
                }
            });
            let good = outbox(|w| {
                w.write_publish_raw(1, 1, false, b"good");
                w.write_send(1, 4, &small("good"));
                w.write_actor_turn_done(1, true);
            });
            let opts = LoadOpts {
                strict: Some(true),
                soft: Some(800_000),
                caps: ModuleCaps {
                    max_actors: 6,
                    max_handles: 40,
                    max_windows: 2,
                    max_patterns: 2,
                    max_named_timers: 2,
                    ..Default::default()
                },
                ..named("many")
            };
            let many = rig.load(&scripted(&decl("many", &lines), &[init, refused, good]), opts);
            assert_eq!(
                rig.host.status(&many.m),
                ModStatus::Running,
                "{what}: {:?}",
                many.m.health().last_error
            );
            let mut heard = native::event(&rig.sys, "many/Event@1", &[]).expect("event").subscribe(
                8,
                EventOverload::DropOldest,
                None,
                0,
            );
            let served = native::req(&rig.sys, "many/Served@1", &[]).expect("request");
            let before = (many.m.account().host(), many.m.account().objects());

            rig.emit("many/Go@1");
            let error = many.m.health().last_error.unwrap_or_default();
            assert!(error.contains("refused"), "{what}: {error}");
            assert_eq!(rig.state("many/State@1"), None, "{what}: a state");
            let rows = rig.sys.lookup_family_scoped("many/Row@1", ROWS_NS).expect("family");
            assert!(rows.keys.lock().is_empty(), "{what}: a row");
            assert!(heard.try_recv().is_none(), "{what}: an event");
            assert!(received.lock().is_empty(), "{what}: a message");
            assert_eq!(served.depth(), 0, "{what}: a call");
            assert_eq!(many.m.facts().timers_armed, 0, "{what}: a timer");
            assert_eq!(rig.host.live_handle_count(&many.m), 7, "{what}: a handle");
            let after = (many.m.account().host(), many.m.account().objects());
            assert_eq!(before, after, "{what}: memory, and actors");

            // The one use that it has was not counted, and no place is taken.
            rig.emit("many/Go@1");
            assert_eq!(rig.state("many/State@1").as_deref(), Some(&b"good"[..]), "{what}");
            assert_eq!(*received.lock(), [b"good"], "{what}");
            rig.host.unload(&many.m, Duration::from_secs(5)).expect("unload");
        }
    }
}

#[test]
fn a_message_too_large_is_refused_as_that_and_uses_up_nothing() {
    let rig = Rig::new(200);
    let received = rig.small_server();
    rig.limit("tries", "srv/Small@1", Dir::Call, 1);
    let lines = [
        r#"{"export":"tries/Echo@1","shape":"state"}"#,
        r#"{"export":"tries/Go@1","shape":"event"}"#,
        r#"{"need":"srv/Small@1","shape":"request","dir":"call"}"#,
    ];
    let init = outbox(|w| {
        w.write_open_slot(&own(1, "tries/Echo@1", SHAPE_STATE));
        w.write_open_slot(&own(2, "tries/Go@1", SHAPE_EVENT));
        w.write_open_slot(&import(3, "srv/Small@1", SHAPE_REQUEST));
        w.write_spawn_actor(1, &actor(Some((2, "event")), true, &[(1, "state")], &[3]));
    });
    let send = |id, bytes: &[u8]| outbox(|w| w.write_send_async_handle(1, id, 3, bytes));
    // Its handler ends without having staged anything: nothing is left open that would have to be ended.
    let steps = [
        init,
        send(7, &[0; 64]),
        outbox(|_| {}),
        send(8, &small("fits").to_bytes()),
    ];
    let m = rig.load(&scripted_then_echo(&decl("tries", &lines), &steps, 1), named("tries"));
    let before = m.m.account().host();

    rig.emit("tries/Go@1");
    assert_eq!(m.m.health().last_error, None);
    assert_eq!(m.m.account().host(), before);
    rig.emit("tries/Go@1");
    let entry = rig.state("tries/Echo@1").expect("the module was answered");
    assert_ne!(answer(&entry, 8).0, REPLY_STATUS_CALL_ERR);
    assert_eq!(*received.lock(), [b"fits"]);

    let echo = [steps[0].clone(), send(7, &[0; 64])];
    rig.host.unload(&m.m, Duration::from_secs(5)).expect("unload");
    rig.limit("tries", "srv/Small@1", Dir::Call, 1);
    let m = rig.load(&scripted_then_echo(&decl("tries", &lines), &echo, 1), named("tries"));
    rig.emit("tries/Go@1");
    let (status, error) = answer(&rig.state("tries/Echo@1").expect("answered"), 7);
    assert_eq!(status, REPLY_STATUS_CALL_ERR);
    assert_eq!(
        CallError::from_bytes(&error),
        Ok(CallError::TooLarge { size: 64, limit: 32 })
    );
    rig.host.unload(&m.m, Duration::from_secs(5)).expect("unload");
}

#[test]
fn whatever_a_handler_stages_is_charged_until_it_ends() {
    type Write = fn(&mut OutboxWriter, u32);
    const LARGE: usize = 20_000;
    // Each the n-th time, and what one of them takes at least.
    let all: &[(&str, usize, Write)] = &[
        ("an event that nobody hears", LARGE, |w, _| {
            w.write_emit_raw(1, 3, &[7; LARGE])
        }),
        ("an empty event", 64, |w, _| w.write_emit_raw(1, 3, &[])),
        ("a message", LARGE, |w, _| w.write_send_raw(1, 5, &[7; LARGE])),
        ("a message to a name", LARGE, |w, n| {
            w.write_send_async_dynamic_slot(1, u64::from(n), "slow/Ask@1", &[], &[7; LARGE]);
        }),
        ("a row", LARGE, |w, n| {
            w.write_family_put_raw(1, 1, &n.to_be_bytes(), &[7; LARGE])
        }),
        ("a row taken away", 1_000, |w, n| {
            let key = [&n.to_be_bytes()[..], &[7; 500]].concat();
            w.write_family_remove_raw(1, 1, &key);
        }),
        ("a timer", LARGE, |w, _| {
            w.write_named_timer_arm(1, true, "timer", 1_000, 5, &vec![7u8; LARGE]);
        }),
        ("a timer taken back", 1_000, |w, n| {
            w.write_named_timer_cancel(1, true, &format!("{n}{}", "x".repeat(1_000)));
        }),
    ];
    for (n, (what, takes, write)) in all.iter().enumerate() {
        let rig = Rig::new(300 + n as u64);
        rig.host.grants().grant("stage", "slow/Ask@1", Dir::Call, None, "test");
        let lines = [
            r#"{"export":"stage/Go@1","shape":"event"}"#,
            r#"{"export":"stage/Event@1","shape":"event"}"#,
            r#"{"need":"slow/Ask@1","shape":"request","dir":"call"}"#,
            r#"{"export":"stage/Row@1","shape":"state","key":"*"}"#,
            r#"{"need":"core/Now@1","shape":"service","dir":"service"}"#,
        ];
        let init = outbox(|w| {
            w.write_open_slot(&own(2, "stage/Go@1", SHAPE_EVENT));
            w.write_open_slot(&own(3, "stage/Event@1", SHAPE_EVENT));
            w.write_open_slot(&import(5, "slow/Ask@1", SHAPE_REQUEST));
            w.write_open_family(1, "stage/Row@1", ROWS_NS, FAM_FLAG_WRITABLE, 0);
            w.write_spawn_actor(
                1,
                &actor(Some((2, "event")), true, &[(1, "family"), (3, "event")], &[5]),
            );
        });
        // It goes on after each question, and at last waits for somebody who does not answer.
        const TIMES: u32 = 4;
        let step = |n| {
            outbox(|w| {
                write(w, n);
                match n {
                    TIMES => w.write_call(1, 99, 5, None, &[]),
                    _ => w.write_family_read_len(1, 1_000 + u64::from(n), 1),
                }
            })
        };
        let steps: Vec<_> = std::iter::once(init).chain((1..=TIMES).map(step)).collect();
        let m = rig.load(&scripted(&decl("stage", &lines), &steps), named("stage"));
        assert_eq!(
            rig.host.status(&m.m),
            ModStatus::Running,
            "{what}: {:?}",
            m.m.health().last_error
        );
        let before = m.m.account().host();
        rig.emit("stage/Go@1");
        assert_eq!(m.m.health().last_error, None, "{what}");
        let now = m.m.account().host();
        assert!(
            now - before >= i64::from(TIMES) * *takes as i64,
            "{what}: {before} before, {now} after"
        );
        rig.host.unload(&m.m, Duration::from_secs(5)).expect("unload");
        assert_eq!(m.m.account().total(), 0, "{what}: all of it is given back");
    }
}

#[test]
fn nobody_looks_again_for_an_actor_that_is_gone() {
    let rig = Rig::new(400);
    let rows = rig.sys.family_scoped("fam/Row@1", ROWS_NS);
    let writer = rig.sys.new_actor("writer", rig.sys.root);
    rig.sys.claim_family_owner(&rows, rig.sys.root).expect("owner");
    rig.sys.claim_family_writer(&rows, writer.id).expect("writer");
    rig.sys.family_put_raw(&rows, writer.id, vec![1], &[1]).expect("row");
    rig.limit("churn", "fam/Row@1", Dir::Read, 1);
    let lines = [
        r#"{"need":"fam/Row@1","shape":"family","dir":"read"}"#,
        r#"{"export":"churn/Go@1","shape":"event"}"#,
    ];
    let mut steps = vec![outbox(|w| {
        w.write_open_family(1, "fam/Row@1", ROWS_NS, 0, 0);
        w.write_open_slot(&own(2, "churn/Go@1", SHAPE_EVENT));
        for id in 1..=4 {
            w.write_register_window(&window(id, 1, "fam/Row@1", 10));
        }
        w.write_spawn_actor(1, &actor(Some((2, "event")), false, &[], &[]));
    })];
    let done = |w: &mut OutboxWriter| w.write_actor_turn_done(1, true);
    for round in 1..=8u32 {
        let ids = || (0..8).map(move |n| round * 100 + n);
        steps.push(outbox(|w| {
            for id in ids() {
                let watches = SpawnSpecV2 {
                    mode: SPAWN_MODE_MULTI_WATCH,
                    windows: (1..=4).map(|w| (w, true)).collect(),
                    ..actor(None, false, &[], &[])
                };
                w.write_spawn_actor(id, &watches);
            }
            done(w);
        }));
        // Each of them runs once, without rows, and does nothing.
        steps.extend(ids().map(|_| outbox(|_| {})));
        steps.push(outbox(|w| {
            ids().for_each(|id| w.write_stop_actor(id));
            done(w);
        }));
    }
    let m = rig.load(&scripted(&decl("churn", &lines), &steps), named("churn"));
    // It has read as often as it may: from here on its windows are held back, and no actor runs for them.
    let now = rig.sys.rt.now().0;
    rig.host
        .grants()
        .allowed_ns("churn", "fam/Row@1", Dir::Read, now)
        .expect("the first");
    let before = m.m.account().host();
    let mut with_actors = 0;
    for _ in 0..8 {
        rig.emit("churn/Go@1");
        with_actors = with_actors.max(m.m.account().host());
        rig.emit("churn/Go@1");
        let now = m.m.account().host();
        assert_eq!(m.m.health().last_error, None);
        assert!(now - before <= cost::TIMER, "{before} before, {now} after");
    }
    assert!(with_actors > before + 8 * cost::ACTOR);
    rig.host.unload(&m.m, Duration::from_secs(5)).expect("unload");
    assert_eq!(m.m.account().total(), 0);
}

#[test]
fn a_module_that_sends_first_does_not_decide_what_the_receiver_takes() {
    let rig = Rig::new(500);
    rig.host.grants().grant("early", "srv/Small@1", Dir::Call, None, "test");
    let lines = [
        r#"{"export":"early/Go@1","shape":"event"}"#,
        r#"{"need":"srv/Small@1","shape":"request","dir":"call"}"#,
    ];
    let init = outbox(|w| {
        w.write_open_slot(&own(1, "early/Go@1", SHAPE_EVENT));
        w.write_open_slot(&import(2, "srv/Small@1", SHAPE_REQUEST));
        w.write_spawn_actor(1, &actor(Some((1, "event")), true, &[], &[2]));
        for n in 0..6 {
            w.write_send(0, 2, &small(&format!("early {n}")));
        }
        w.write_send(0, 2, &Small(vec![0; 60]));
    });
    // Staged before the receiver comes, and sent after.
    let stages = outbox(|w| {
        w.write_send(1, 2, &small("held"));
        w.write_call(1, 9, 2, None, &small("asked").to_bytes());
    });
    let ends = outbox(|w| w.write_actor_turn_done(1, true));
    let m = rig.load(&scripted(&decl("early", &lines), &[init, stages, ends]), named("early"));
    rig.emit("early/Go@1");
    let received = rig.small_server();
    rig.settle();
    let mut texts: Vec<_> = received
        .lock()
        .iter()
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .collect();
    texts.sort();
    let all = [
        "asked", "early 0", "early 1", "early 2", "early 3", "early 4", "early 5", "held",
    ];
    assert_eq!(texts, all, "{:?}", m.m.health().last_error);
    let wide = Queue { places: 9, bytes: 900 };
    let second =
        rig.sys
            .declare_request_core::<Small>(rig.sys.root, Visibility::Exported, &[], (), wide, Overload::TellSender);
    assert!(second.err().expect("refused").contains("conflicting queue limits"));
    rig.host.unload(&m.m, Duration::from_secs(5)).expect("unload");
}

#[test]
fn a_call_that_waits_is_answered_if_it_is_too_large_for_the_receiver_that_comes() {
    let rig = Rig::new(501);
    rig.host.grants().grant("asks", "srv/Small@1", Dir::Call, None, "test");
    let lines = [
        r#"{"export":"asks/Echo@1","shape":"state"}"#,
        r#"{"export":"asks/Go@1","shape":"event"}"#,
        r#"{"need":"srv/Small@1","shape":"request","dir":"call"}"#,
    ];
    let init = outbox(|w| {
        w.write_open_slot(&own(1, "asks/Echo@1", SHAPE_STATE));
        w.write_open_slot(&own(2, "asks/Go@1", SHAPE_EVENT));
        w.write_open_slot(&import(3, "srv/Small@1", SHAPE_REQUEST));
        w.write_spawn_actor(1, &actor(Some((2, "event")), true, &[(1, "state")], &[]));
    });
    let call = outbox(|w| w.write_call(1, 10, 3, None, &[0; 60]));
    let m = rig.load(
        &scripted_then_echo(&decl("asks", &lines), &[init, call], 1),
        named("asks"),
    );
    rig.emit("asks/Go@1");
    assert_eq!(rig.state("asks/Echo@1"), None, "it waits");
    let received = rig.small_server();
    rig.settle();
    let (status, error) = answer(&rig.state("asks/Echo@1").expect("answered"), 10);
    assert_eq!(status, REPLY_STATUS_CALL_ERR);
    assert_eq!(
        CallError::from_bytes(&error),
        Ok(CallError::TooLarge { size: 60, limit: 32 })
    );
    assert!(received.lock().is_empty());
    rig.host.unload(&m.m, Duration::from_secs(5)).expect("unload");
}

#[test]
fn a_slot_that_a_module_serves_has_the_usual_limits_whoever_came_first() {
    for native_first in [true, false] {
        let rig = Rig::new(600);
        let import = || rig.sys.import_request_core::<Small>(&[], ()).expect("import");
        let limits = |core: &funga_stroma_core::slot::SlotCore| core.queue_limits().expect("a request").queue;
        if native_first {
            assert_eq!(limits(&import()), Small::QUEUE);
        }
        let lines = [r#"{"export":"srv/Small@1","shape":"request"}"#];
        let init = outbox(|w| {
            w.write_open_slot(&own(1, "srv/Small@1", SHAPE_REQUEST));
            w.write_spawn_actor(1, &actor(Some((1, "request")), false, &[], &[]));
        });
        let m = rig.load(&scripted(&decl("srv", &lines), &[init]), named("srv"));
        assert_eq!(
            rig.host.status(&m.m),
            ModStatus::Running,
            "{:?}",
            m.m.health().last_error
        );
        assert_eq!(limits(&import()), Queue::DEFAULT);
    }
}

#[test]
fn places_go_back_to_the_queue_that_they_are_of_whatever_becomes_of_the_handle() {
    let rig = Rig::new(900);
    let _received = rig.small_server();
    rig.host
        .grants()
        .grant("lets-go", "srv/Small@1", Dir::Call, None, "test");
    let lines = [
        r#"{"export":"lets-go/Go@1","shape":"event"}"#,
        r#"{"export":"lets-go/Own@1","shape":"request","optional":true}"#,
        r#"{"need":"srv/Small@1","shape":"request","dir":"call"}"#,
    ];
    let init = outbox(|w| {
        w.write_open_slot(&own(1, "lets-go/Go@1", SHAPE_EVENT));
        w.write_open_slot(&import(2, "srv/Small@1", SHAPE_REQUEST));
        w.write_spawn_actor(1, &actor(Some((1, "event")), false, &[], &[2]));
    });
    // With places in the one, its number is given to the other, and back again.
    let to_own = outbox(|w| {
        w.write_drop_handle(2);
        w.write_open_slot(&own(2, "lets-go/Own@1", SHAPE_REQUEST));
        w.write_actor_turn_done(1, true);
    });
    let back = outbox(|w| {
        w.write_drop_handle(2);
        w.write_open_slot(&import(2, "srv/Small@1", SHAPE_REQUEST));
        w.write_actor_turn_done(1, true);
    });
    let steps = [init, to_own.clone(), back.clone(), to_own, back];
    let m = rig.load(&scripted(&decl("lets-go", &lines), &steps), named("lets-go"));
    let server = native::req(&rig.sys, "srv/Small@1", &[]).expect("request");
    for _ in 0..4 {
        // Somebody else holds one of the two places that may be held.
        assert_eq!(server.reserve_places(77, 1), Ok(1));
        rig.emit("lets-go/Go@1");
        assert_eq!(m.m.health().last_error, None);
        assert_eq!(server.reserve_places(78, 1), Ok(1), "the other is free again");
        assert_eq!(server.reserve_places(79, 1), Ok(0), "and only that");
        server.release_places(77, 1);
        server.release_places(78, 1);
    }
    rig.host.unload(&m.m, Duration::from_secs(5)).expect("unload");
}

#[test]
fn what_asks_for_memory_by_itself_takes_none_from_the_rest_of_its_batch() {
    type Write = fn(&mut OutboxWriter);
    const LARGE: usize = 20 * 1024;
    // Before the state in its batch, with memory for one of the two.
    let all: &[(&str, Write)] = &[
        ("a message", |w| w.write_send_async_handle(1, 7, 3, &[7; LARGE])),
        ("a message to a name", |w| {
            w.write_send_async_dynamic_slot(1, 7, "slow/Ask@1", &[], &[7; LARGE]);
        }),
        ("a call", |w| w.write_call(1, 7, 3, None, &[7; LARGE])),
        ("a row that is read", |w| w.write_family_read_get(1, 7, 1, b"row")),
        ("random bytes", |w| w.write_random_bytes(1, 7, 4_096)),
        ("many sleeps", |w| (7..70).for_each(|id| w.write_sleep(1, id, 1_000, 0))),
    ];
    for (n, (what, write)) in all.iter().enumerate() {
        let rig = Rig::new(1_000 + n as u64);
        rig.limit("near", "slow/Ask@1", Dir::Call, 1);
        rig.host
            .grants()
            .grant("near", "core/RandomBytes@1", Dir::Service, None, "test");
        let lines = [
            r#"{"export":"near/State@1","shape":"state"}"#,
            r#"{"export":"near/Go@1","shape":"event"}"#,
            r#"{"export":"near/Row@1","shape":"state","key":"*"}"#,
            r#"{"need":"slow/Ask@1","shape":"request","dir":"call"}"#,
            r#"{"need":"core/Now@1","shape":"service","dir":"service"}"#,
        ];
        let init = outbox(|w| {
            w.write_open_slot(&own(1, "near/State@1", SHAPE_STATE));
            w.write_open_slot(&own(2, "near/Go@1", SHAPE_EVENT));
            w.write_open_slot(&import(3, "slow/Ask@1", SHAPE_REQUEST));
            w.write_open_family(1, "near/Row@1", ROWS_NS, FAM_FLAG_WRITABLE, 0);
            w.write_family_put_raw(0, 1, b"row", &[1; 4_096]);
            w.write_spawn_actor(1, &actor(Some((2, "event")), true, &[(1, "state"), (1, "family")], &[]));
        });
        let step = outbox(|w| {
            write(w);
            w.write_publish_raw(1, 1, false, &[9; LARGE]);
        });
        let ends = outbox(|w| w.write_actor_turn_done(1, true));
        let opts = LoadOpts {
            strict: Some(true),
            soft: Some(650 * 1024 + 28 * 1024),
            ..named("near")
        };
        let steps = [init, step, ends];
        let m = rig.load(&scripted(&decl("near", &lines), &steps), opts);
        assert_eq!(
            rig.host.status(&m.m),
            ModStatus::Running,
            "{what}: {:?}",
            m.m.health().last_error
        );
        rig.emit("near/Go@1");
        assert_eq!(m.m.health().last_error, None, "{what}");
        if *what != "a call" {
            assert_eq!(rig.state("near/State@1").map(|v| v.len()), Some(LARGE), "{what}");
        }
        if what.starts_with("a message") {
            // There was no memory for it, so it has not used its permission either.
            let now = rig.sys.rt.now().0;
            let again = rig.host.grants().allowed_ns("near", "slow/Ask@1", Dir::Call, now);
            assert!(again.is_ok(), "{what}: {again:?}");
        }
        rig.host.unload(&m.m, Duration::from_secs(5)).expect("unload");
        assert_eq!(m.m.account().total(), 0, "{what}");
    }
}

#[test]
fn what_a_handler_stages_is_refused_when_there_is_no_memory_for_it() {
    let rig = Rig::new(1_100);
    let lines = [
        r#"{"export":"much/Go@1","shape":"event"}"#,
        r#"{"export":"much/Event@1","shape":"event"}"#,
        r#"{"need":"core/Now@1","shape":"service","dir":"service"}"#,
    ];
    let init = outbox(|w| {
        w.write_open_slot(&own(1, "much/Go@1", SHAPE_EVENT));
        w.write_open_slot(&own(2, "much/Event@1", SHAPE_EVENT));
        w.write_spawn_actor(1, &actor(Some((1, "event")), true, &[(2, "event")], &[]));
    });
    let step = outbox(|w| {
        (0..10).for_each(|_| w.write_emit_raw(1, 2, &[7; 16 * 1024]));
        w.write_sleep(1, 1, 1_000, 0);
    });
    let opts = LoadOpts {
        strict: Some(true),
        soft: Some(700 * 1024),
        ..named("much")
    };
    let m = rig.load(&scripted(&decl("much", &lines), &[init, step]), opts);
    let before = m.m.account().host();
    rig.emit("much/Go@1");
    assert!(m.m.account().refused() > 0);
    assert_eq!(m.m.account().host(), before);
    rig.host.unload(&m.m, Duration::from_secs(5)).expect("unload");
}
