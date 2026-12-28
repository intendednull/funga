//! Which keys of a kind are open, and what a module gets that has no other permission: these, and nothing beside them.
mod by_hand;

use by_hand::{Rig, actor, decl, named, outbox, own, scripted, scripted_then_echo, slot};
use funga_stroma::decl::FamilyRangeQuery;
use funga_stroma::v2_wire::{
    AsyncReply, Entry, EntryBody, FamilyReadReplyBody, OPEN_FLAG_DECLARE, OPEN_FLAG_OPTIONAL, SHAPE_EVENT, SHAPE_STATE,
};
use funga_stroma_host::manager::Loaded;
use funga_stroma_host::module::{LoadOpts, ModRestart, ModStatus};
use funga_stroma_host::perm::Dir;
use std::time::Duration;

const EVERYTHING: FamilyRangeQuery = FamilyRangeQuery {
    start_kind: 0,
    start_sk: Vec::new(),
    end_kind: 0,
    end_sk: Vec::new(),
    limit: 16,
    flags: 0,
};

/// Exports `exp/Cfg@1` as `lines` say, writes all of `keys` when it is set up, and `sec` once `exp/Go@1` says so.
fn exporter(rig: &Rig, lines: &[&str], keys: &[&str]) -> Loaded {
    let mut all = vec![r#"{"export":"exp/Go@1","shape":"event"}"#];
    all.extend(lines);
    let init = outbox(|w| {
        w.write_open_slot(&own(1, "exp/Go@1", SHAPE_EVENT));
        for (n, key) in keys.iter().enumerate() {
            let handle = 10 + n as u32;
            w.write_open_slot(&slot(
                handle,
                "exp/Cfg@1",
                SHAPE_STATE,
                key.as_bytes(),
                OPEN_FLAG_DECLARE,
            ));
            w.write_publish_raw(0, handle, false, key.as_bytes());
        }
        w.write_spawn_actor(1, &actor(Some((1, "event")), false, &[], &[]));
    });
    let later = outbox(|w| {
        w.write_open_slot(&slot(5, "exp/Cfg@1", SHAPE_STATE, b"sec", OPEN_FLAG_DECLARE));
        w.write_spawn_actor(2, &actor(None, false, &[(5, "state")], &[]));
        w.write_publish_raw(2, 5, false, b"sec");
        w.write_actor_turn_done(2, true);
        w.write_actor_turn_done(1, true);
    });
    let m = rig.load(&scripted(&decl("exp", &all), &[init, later]), named("exp"));
    assert_eq!(
        rig.host.status(&m.m),
        ModStatus::Running,
        "{:?}",
        m.m.health().last_error
    );
    m
}

/// A module that reads the whole family `exp/Cfg@1` when `reader/Go@1` says so, and publishes what it was given.
fn reader(rig: &Rig) -> Loaded {
    let lines = [
        r#"{"need":"exp/Cfg@1","shape":"family","dir":"read"}"#,
        r#"{"export":"reader/Echo@1","shape":"state"}"#,
        r#"{"export":"reader/Go@1","shape":"event"}"#,
    ];
    let init = outbox(|w| {
        w.write_open_family(1, "exp/Cfg@1", &[], 0, 0);
        w.write_open_slot(&own(2, "reader/Echo@1", SHAPE_STATE));
        w.write_open_slot(&own(3, "reader/Go@1", SHAPE_EVENT));
        w.write_spawn_actor(1, &actor(Some((3, "event")), true, &[(2, "state")], &[]));
    });
    let reads = outbox(|w| w.write_family_read_range(1, 5, 1, &EVERYTHING));
    let opts = LoadOpts {
        restart: ModRestart {
            max: 0,
            ..Default::default()
        },
        ..named("reader")
    };
    rig.load(&scripted_then_echo(&decl("reader", &lines), &[init, reads], 2), opts)
}

/// The keys that `m`, a [`reader`], is given.
fn keys_read(rig: &Rig, m: &Loaded) -> Vec<String> {
    assert_eq!(
        rig.host.status(&m.m),
        ModStatus::Running,
        "{:?}",
        m.m.health().last_error
    );
    rig.emit("reader/Go@1");
    let entry = Entry::decode_from(&rig.state("reader/Echo@1").expect("an answer")).expect("entry");
    let EntryBody::DeliverReplies(replies) = entry.body else {
        panic!("no answer, but {:?}", entry.body);
    };
    match &replies.replies[..] {
        [
            AsyncReply::FamilyRead {
                body: FamilyReadReplyBody::Range(Ok(rows)),
                ..
            },
        ] => rows
            .iter()
            .map(|(k, _)| String::from_utf8_lossy(k).into_owned())
            .collect(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_reader_of_a_family_gets_the_keys_that_are_open_and_those_that_it_was_granted() {
    const PUB: &str = r#"{"export":"exp/Cfg@1","shape":"state","key":"707562","open":true}"#;
    const UNIT: &str = r#"{"export":"exp/Cfg@1","shape":"state","open":true}"#;
    const SEC: &str = r#"{"export":"exp/Cfg@1","shape":"state","key":"736563","open":false}"#;
    const OTHERS: &str = r#"{"export":"exp/Cfg@1","shape":"state","key":"*","open":false}"#;
    const OPEN_OTHERS: &str = r#"{"export":"exp/Cfg@1","shape":"state","key":"*","open":true}"#;
    // What the exporter declares, what it writes, and what is open of that and of `sec`, which it writes later.
    let cases: &[(&[&str], &[&str], &[&str])] = &[
        (&[UNIT], &[""], &[""]),
        (&[PUB], &["pub"], &["pub"]),
        (&[PUB, SEC], &["pub", "sec"], &["pub"]),
        (&[UNIT, PUB, OTHERS], &["", "pub", "x"], &["", "pub"]),
        (&[OPEN_OTHERS], &["x", "y"], &["sec", "x", "y"]),
        (&[OPEN_OTHERS, SEC], &["sec", "x"], &["x"]),
    ];
    for (n, (lines, keys, open)) in cases.iter().enumerate() {
        for granted in [false, true] {
            let rig = Rig::new(700 + n as u64);
            if granted {
                // Beside what is open, in whatever order they come.
                rig.host
                    .grants()
                    .grant_key("reader", "exp/Cfg@1", b"sec", Dir::Read, None, "test");
            }
            let exp = exporter(&rig, lines, keys);
            let m = reader(&rig);
            rig.emit("exp/Go@1");
            let mut expected = open.to_vec();
            if granted && !open.contains(&"sec") {
                expected.push("sec");
                expected.sort_unstable();
            }
            assert_eq!(keys_read(&rig, &m), expected, "{lines:?}, granted: {granted}");
            rig.host.unload(&m.m, Duration::from_secs(5)).expect("unload");
            rig.host.unload(&exp.m, Duration::from_secs(5)).expect("unload");
        }
    }
}

#[test]
fn a_module_that_needs_a_key_that_is_not_open_waits_for_the_permission() {
    let rig = Rig::new(800);
    let lines = [
        r#"{"export":"exp/Cfg@1","shape":"state","key":"707562","open":true}"#,
        r#"{"export":"exp/Cfg@1","shape":"state","key":"736563","open":false}"#,
    ];
    let _exp = exporter(&rig, &lines, &["pub", "sec"]);
    let lines = [
        r#"{"export":"asks/Served@1","shape":"state"}"#,
        r#"{"need":"exp/Cfg@1","shape":"state","dir":"read"}"#,
    ];
    let init = outbox(|w| {
        w.write_open_slot(&own(1, "asks/Served@1", SHAPE_STATE));
        w.write_open_slot(&slot(2, "exp/Cfg@1", SHAPE_STATE, b"pub", 0));
        w.write_open_slot(&slot(3, "exp/Cfg@1", SHAPE_STATE, b"sec", 0));
    });
    let m = rig.load(&scripted(&decl("asks", &lines), &[init]), named("asks"));
    let ModStatus::WaitingForPermission(missing) = rig.host.status(&m.m) else {
        panic!("{:?}: {:?}", rig.host.status(&m.m), m.m.health().last_error);
    };
    assert_eq!(missing, ["read exp/Cfg@1 \"sec\""]);
    let prompts = rig.host.grants().prompts();
    assert!(
        prompts.iter().any(|p| p.module == "asks" && p.kind == "exp/Cfg@1"),
        "{prompts:?}"
    );

    rig.host
        .grants()
        .grant_key("asks", "exp/Cfg@1", b"sec", Dir::Read, None, "test");
    rig.settle();
    assert_eq!(
        rig.host.status(&m.m),
        ModStatus::Running,
        "{:?}",
        m.m.health().last_error
    );

    rig.host.grants().revoke_key("asks", "exp/Cfg@1", b"sec", Dir::Read);
    rig.host.restart(&m.m, "once more");
    rig.settle();
    assert!(matches!(rig.host.status(&m.m), ModStatus::WaitingForPermission(_)));
    rig.host.grants().user_answer("asks", "exp/Cfg@1", Dir::Read, true);
    rig.settle();
    assert_eq!(
        rig.host.status(&m.m),
        ModStatus::Running,
        "{:?}",
        m.m.health().last_error
    );
    rig.host.unload(&m.m, Duration::from_secs(5)).expect("unload");
}

#[test]
fn an_optional_need_of_a_key_that_is_not_open_does_not_hold_the_module_up() {
    let rig = Rig::new(801);
    let lines = [
        r#"{"export":"exp/Cfg@1","shape":"state","key":"707562","open":true}"#,
        r#"{"export":"exp/Cfg@1","shape":"state","key":"736563","open":false}"#,
    ];
    let _exp = exporter(&rig, &lines, &["pub", "sec"]);
    let lines = [r#"{"need":"exp/Cfg@1","shape":"state","dir":"read","required":false}"#];
    let init = outbox(|w| w.write_open_slot(&slot(1, "exp/Cfg@1", SHAPE_STATE, b"sec", OPEN_FLAG_OPTIONAL)));
    let m = rig.load(&scripted(&decl("may", &lines), &[init]), named("may"));
    assert_eq!(
        rig.host.status(&m.m),
        ModStatus::Running,
        "{:?}",
        m.m.health().last_error
    );
}

#[test]
fn an_untrusted_module_is_not_loaded_on_an_engine_that_cannot_stop_it() {
    use funga_stroma_host::manager::Arrangement;
    use funga_stroma_host::wt::{Interrupt, WtConfig, engine};
    let rig = Rig::new(802);
    let wasm = scripted(&decl("loops", &[]), &[outbox(|_| {})]);
    let by_fuel = WtConfig {
        interrupt: Interrupt::Fuel,
        async_yield: false,
        ..WtConfig::deterministic()
    };
    let limited = WtConfig {
        max_fuel_per_turn: Some(1_000_000),
        ..by_fuel
    };
    let nothing = WtConfig {
        interrupt: Interrupt::None,
        ..by_fuel
    };
    let engines = [
        (nothing, false),
        // Nobody asks the guest anything, and it has fuel without end.
        (by_fuel, false),
        (limited, true),
        (WtConfig::deterministic(), true),
        (WtConfig::without_ticker(), true),
    ];
    for (n, (cfg, stops)) in engines.into_iter().enumerate() {
        let engine = engine(cfg).expect("engine");
        let load = |opts| {
            let arr = Arrangement::for_runtime(&rig.rt);
            rig.host.load(&wasm, &engine, &arr, opts)
        };
        let error = load(LoadOpts::untrusted(format!("loops-{n}"))).err();
        assert_eq!(error.is_none(), stops, "{cfg:?}: {error:?}");
        assert!(error.is_none_or(|e| e.contains("cannot interrupt a guest")));
        assert!(load(named(&format!("trusted-{n}"))).is_ok(), "whoever trusts it may");
    }
}

#[test]
fn start_and_status_name_the_missing_key_identically() {
    use funga_stroma::Runtime;
    use funga_stroma_host::{Host, HostError};

    for (key_bytes, expected) in [
        (&b"main"[..], r#"read exp/Cfg@1 "main""#),
        (&[0x00, 0xfe][..], "read exp/Cfg@1 00fe"),
    ] {
        let rt = Runtime::stepped(803);
        let host = Host::attach(&rt).expect("attach");
        host.grants()
            .raw()
            .grant_key("asks", "exp/Cfg@1", b"pub", Dir::Read, None, "test");

        let lines = [
            r#"{"export":"asks/Served@1","shape":"state"}"#,
            r#"{"need":"exp/Cfg@1","shape":"state","dir":"read"}"#,
        ];
        let init = outbox(|w| {
            w.write_open_slot(&own(1, "asks/Served@1", SHAPE_STATE));
            w.write_open_slot(&slot(2, "exp/Cfg@1", SHAPE_STATE, key_bytes, 0));
        });
        let wasm = scripted(&decl("asks", &lines), &[init]);

        let spawned = host.load(wasm.clone()).name("asks").spawn().expect("spawn");
        let (raw, m) = (host.raw_host().clone(), spawned.mod_shared().clone());
        let ModStatus::WaitingForPermission(status_missing) = rt
            .block_on(async move {
                raw.wait_status_async(
                    &m,
                    |s| matches!(s, ModStatus::WaitingForPermission(_)),
                    Duration::from_secs(5),
                )
                .await
            })
            .expect("block_on")
            .expect("waiting")
        else {
            unreachable!();
        };
        assert_eq!(status_missing, [expected]);
        spawned.unload(Duration::from_secs(5)).expect("unload");

        host.grants()
            .raw()
            .grant_key("asks", "exp/Cfg@1", b"pub", Dir::Read, None, "test");
        let err = host
            .load(wasm)
            .name("asks")
            .start(Duration::from_secs(5))
            .err()
            .expect("start must refuse missing key");
        let text = err.to_string();
        let HostError::MissingGrants { missing, .. } = err else {
            panic!("expected MissingGrants, got {err:?}");
        };
        assert_eq!(
            missing.iter().map(ToString::to_string).collect::<Vec<_>>(),
            status_missing
        );
        assert_eq!(missing[0].key.as_deref(), Some(key_bytes));
        assert!(text.contains(expected), "{text}");
        assert!(text.contains(".key(&k)"), "{text}");
        assert!(!text.contains("allow_state"), "{text}");
    }
}
