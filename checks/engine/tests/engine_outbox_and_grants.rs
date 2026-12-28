//! Outbox grant and cap enforcement, family reply capacity charge holding,
//! spoofed actor ID refusal, and atomic rollback on spawn/open failures.

use engine_tests::{MockBehavior, MockFactory, make_req_spawn_spec_v2, step_until_eng_status};
use funga_stroma::decl::{FAMILY_BOUND_UNBOUNDED, FAMILY_RANGE_FROM_END, FamilyRangeQuery};
use funga_stroma::v2_wire::{
    AsyncReply, EntryBody, FAM_FLAG_WRITABLE, FamilyReadReplyBody, OPEN_FLAG_DECLARE, OPEN_FLAG_OPTIONAL,
    OPEN_FLAG_PRIVATE, OpenSlotOp, OutSpecV2, OutboxWriter, RawProbeFamQuery, RawProbeReq, RawProbeResp, SHAPE_EVENT,
    SHAPE_REQUEST, SHAPE_STATE, SLEEP_FLAG_HAS_STAGED, SpawnSpecV2,
};
use funga_stroma::{
    CallError, Codec, In, Key, Message, Plugin, RefusalReason, Reply, Runtime, Setup, SetupError, SortEncode, State, To,
};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::engine::{
    EngineState, MAX_KEY_LEN, MAX_KIND_LEN, MAX_LOG_LEN, MAX_PAYLOAD_LEN, MAX_RANDOM_LEN, STATUS_CALL_ERR, STATUS_OK,
    load_with_factory,
};
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::perm::Dir;
use module_tests::real::TestHostEnv;
use module_tests::steps::{load_opts, step_unload, wait_real_status};
use module_tests::synthetic::build_minimal_v2_wasm_with_decl;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

fn put_uleb(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let mut b = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            b |= 0x80;
        }
        out.push(b);
        if v == 0 {
            break;
        }
    }
}

// Exhaustive outbox and raw-check grant walk and size cap checks

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "anchor-gw/State@1", key = ())]
struct GwAnchorState(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "anchor-gw/Fam@1", key = String)]
struct GwAnchorFam(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, funga_stroma::Event)]
#[event(name = "anchor-gw/Ev@1", key = ())]
struct GwAnchorEv(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "anchor-gw/Req@1", key = (), reply = u64)]
struct GwAnchorReq(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "gw-check/RunCheck@1", key = (), reply = u32)]
struct GwCheckCmd(u32);

#[test]
fn engine_outbox_and_raw_checks_enforce_grants_and_size_caps() {
    let (rt, cap) = Runtime::stepped_with_engine(303);
    let cap = Arc::new(cap);
    let (h_core, core) = rt
        .add(
            CorePlugins::default()
                .memory_budget(32 << 20)
                .with_seeded_random(303)
                .without_supervision(),
            (),
        )
        .expect("CorePlugins");
    let log_history = core.log.expect("log").history;
    let host = core.loader.expect("loader").host;
    host.grants()
        .set_policy(Arc::new(funga_stroma_host::perm::UserOnlyPolicy));
    host.refuse_open_exports();

    struct AnchorPlugin;
    impl Plugin for AnchorPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let _st = s.state_with((), GwAnchorState(1234));
            let fam = s.family_slot::<GwAnchorFam>(());
            let _ = fam.put("k1".to_string(), GwAnchorFam(99));
            let _ev = s.event::<GwAnchorEv>(());
            let req = s.message::<GwAnchorReq>(());
            s.actor(|m: In<GwAnchorReq>| Reply(m.0 + 1), req);
            Ok(())
        }
    }
    let (h_anchor, ()) = rt.add(AnchorPlugin, ()).expect("AnchorPlugin");
    let _ = rt.run_until_settled(2_000);

    let decl = concat!(
        "{\"module\":\"gw-check\"}\n",
        "{\"export\":\"gw-check/RunCheck@1\",\"shape\":\"request\"}\n",
        "{\"export\":\"gw-check/OwnState@1\",\"shape\":\"state\"}\n",
    );
    let bytes = build_minimal_v2_wasm_with_decl(decl);

    let init_walk_ok = Arc::new(AtomicBool::new(false));
    let init_walk_ok_c = init_walk_ok.clone();
    let cur_phase = Arc::new(AtomicU64::new(u64::MAX));
    let cur_phase_c = cur_phase.clone();
    let cur_tok = Arc::new(AtomicU64::new(0));
    let cur_tok_c = cur_tok.clone();
    let pending_replies = Arc::new(AtomicU64::new(0));
    let pending_replies_c = pending_replies.clone();

    let factory = Arc::new(MockFactory {
        behavior: Arc::new(MockBehavior {
            cap: cap.clone(),
            fail_instantiate_after_bytes: None,
            on_enter: Box::new(move |st, c, entry, ow| {
                let es = EngineState::open(st, c).expect("matching cap");
                assert_eq!(es.module_name(), "gw-check");

                match &entry.body {
                    EntryBody::Init(_) => {
                        assert!(entry.header.clock.is_none());
                        ow.write_open_slot(&OpenSlotOp {
                            handle: 1,
                            kind: "gw-check/OwnState@1",
                            shape: SHAPE_STATE,
                            ns: b"",
                            key: b"",
                            flags: OPEN_FLAG_DECLARE,
                            shape_fp: 0,
                        });
                        ow.write_open_slot(&OpenSlotOp {
                            handle: 2,
                            kind: "gw-check/RunCheck@1",
                            shape: SHAPE_REQUEST,
                            ns: b"",
                            key: b"",
                            flags: OPEN_FLAG_DECLARE,
                            shape_fp: 0,
                        });
                        let mut spec = make_req_spawn_spec_v2("run-check", "gw-check/RunCheck@1", 2, true);
                        spec.outs.push(OutSpecV2 {
                            kind: "gw-check/OwnState@1".into(),
                            shape: "state".into(),
                            handle: 1,
                            produces: true,
                        });
                        ow.write_spawn_actor(1, &spec);
                        init_walk_ok_c.store(true, Ordering::SeqCst);
                    }
                    EntryBody::RunActor(run) => {
                        let cmd = GwCheckCmd::from_bytes(&run.payload).unwrap_or(GwCheckCmd(0));
                        cur_phase_c.store(u64::from(cmd.0), Ordering::SeqCst);
                        cur_tok_c.store(run.token, Ordering::SeqCst);
                        match cmd.0 {
                            // Phase 0: zero grants, walk every host check and size cap.
                            0 => {
                                assert!(entry.header.clock.is_none());
                                ow.write_log("ungranted log");
                                ow.write_random_bytes(1, 100, 16);
                                ow.write_random_bytes(1, 101, MAX_RANDOM_LEN + 1);

                                let mut reqs = Vec::new();
                                for (kind, shape) in [
                                    ("anchor-gw/State@1", SHAPE_STATE),
                                    ("anchor-gw/Ev@1", SHAPE_EVENT),
                                    ("anchor-gw/Req@1", SHAPE_REQUEST),
                                ] {
                                    for flags in [0u32, OPEN_FLAG_DECLARE, OPEN_FLAG_OPTIONAL] {
                                        reqs.push(RawProbeReq::OpenSlot {
                                            kind: kind.into(),
                                            shape,
                                            ns: Vec::new(),
                                            key: Vec::new(),
                                            flags,
                                            shape_fp: 0,
                                        });
                                    }
                                }
                                reqs.push(RawProbeReq::OpenSlot {
                                    kind: "anchor-gw/State@1".into(),
                                    shape: SHAPE_STATE,
                                    ns: Vec::new(),
                                    key: Vec::new(),
                                    flags: OPEN_FLAG_PRIVATE,
                                    shape_fp: 0,
                                });
                                let big_kind = "a/".to_string() + &"k".repeat(MAX_KIND_LEN);
                                reqs.push(RawProbeReq::OpenSlot {
                                    kind: big_kind.clone(),
                                    shape: SHAPE_STATE,
                                    ns: Vec::new(),
                                    key: Vec::new(),
                                    flags: 0,
                                    shape_fp: 0,
                                });
                                reqs.push(RawProbeReq::OpenSlot {
                                    kind: "gw-check/K@1".into(),
                                    shape: SHAPE_STATE,
                                    ns: Vec::new(),
                                    key: vec![b'k'; MAX_KEY_LEN + 1],
                                    flags: 0,
                                    shape_fp: 0,
                                });
                                reqs.push(RawProbeReq::FamilyKeysUnscoped {
                                    kind: "anchor-gw/Fam@1".into(),
                                });
                                reqs.push(RawProbeReq::FamilyKeysUnscoped { kind: big_kind });
                                reqs.push(RawProbeReq::OpenFamily {
                                    kind: "anchor-gw/Fam@1".into(),
                                    ns: b"\xfd".to_vec(),
                                    flags: 0,
                                    shape_fp: 0,
                                });
                                reqs.push(RawProbeReq::OpenFamily {
                                    kind: "anchor-gw/Fam@1".into(),
                                    ns: b"\xfd".to_vec(),
                                    flags: FAM_FLAG_WRITABLE,
                                    shape_fp: 0,
                                });
                                let bogus = 0x0001_FFFFu64;
                                reqs.push(RawProbeReq::ReadSlot { raw: bogus });
                                reqs.push(RawProbeReq::Publish {
                                    raw: bogus,
                                    val: b"x".to_vec(),
                                    claimed_len: 1,
                                });
                                reqs.push(RawProbeReq::InitState {
                                    raw: bogus,
                                    val: b"x".to_vec(),
                                    claimed_len: 1,
                                });
                                reqs.push(RawProbeReq::TellRaw {
                                    raw: bogus,
                                    val: b"x".to_vec(),
                                    claimed_len: 1,
                                });
                                reqs.push(RawProbeReq::CallCheckSize {
                                    raw: bogus,
                                    claimed_len: 1,
                                });
                                reqs.push(RawProbeReq::RemoveSlot { raw: bogus });
                                reqs.push(RawProbeReq::DropHandle { raw: bogus });
                                reqs.push(RawProbeReq::FamilyPut {
                                    fh_raw: bogus,
                                    key: b"k".to_vec(),
                                    val: b"v".to_vec(),
                                });
                                reqs.push(RawProbeReq::FamilyRemove {
                                    fh_raw: bogus,
                                    key: b"k".to_vec(),
                                });
                                reqs.push(RawProbeReq::FamilyList { fh_raw: bogus });
                                reqs.push(RawProbeReq::FamilyQuery {
                                    fh_raw: bogus,
                                    query: RawProbeFamQuery::Get(b"k".to_vec()),
                                });
                                reqs.push(RawProbeReq::OpenFamilySlot {
                                    fh_raw: bogus,
                                    kind: "anchor-gw/Fam@1".into(),
                                    shape: SHAPE_STATE,
                                    key: b"k".to_vec(),
                                });
                                reqs.push(RawProbeReq::StopActorRaw { actor_raw: bogus });

                                let bad_spec = make_req_spawn_spec_v2("bad-actor", "anchor-gw/Req@1", 0xFFFF, false);
                                reqs.push(RawProbeReq::SpawnRaw {
                                    spec_bytes: bad_spec.to_bytes(),
                                });

                                reqs.push(RawProbeReq::OpenSlot {
                                    kind: "$module/State@1".into(),
                                    shape: SHAPE_STATE,
                                    ns: Vec::new(),
                                    key: Vec::new(),
                                    flags: OPEN_FLAG_PRIVATE,
                                    shape_fp: 0,
                                });

                                pending_replies_c.store(3, Ordering::SeqCst);
                                ow.write_raw_probe(1, 102, &RawProbeReq::Batch(reqs));
                            }
                            // Phase 1: Dir::Read granted on anchor state and family.
                            1 => {
                                let reqs = vec![
                                    RawProbeReq::OpenSlot {
                                        kind: "anchor-gw/State@1".into(),
                                        shape: SHAPE_STATE,
                                        ns: Vec::new(),
                                        key: Vec::new(),
                                        flags: 0,
                                        shape_fp: 0,
                                    },
                                    RawProbeReq::OpenFamily {
                                        kind: "anchor-gw/Fam@1".into(),
                                        ns: b"\xfd".to_vec(),
                                        flags: 0,
                                        shape_fp: 0,
                                    },
                                    RawProbeReq::OpenFamily {
                                        kind: "anchor-gw/Fam@1".into(),
                                        ns: b"\xfd".to_vec(),
                                        flags: FAM_FLAG_WRITABLE,
                                        shape_fp: 0,
                                    },
                                ];
                                pending_replies_c.store(2, Ordering::SeqCst);
                                ow.write_raw_probe(1, 200, &RawProbeReq::Batch(reqs));
                                ow.write_sleep(1, 201, 10, 0);
                            }
                            // Phase 2: core services granted.
                            2 => {
                                assert!(entry.header.clock.is_some());
                                ow.write_log("granted log ok");
                                let over_log = "x".repeat(MAX_LOG_LEN + 1);
                                ow.write_log(&over_log);
                                let _ = MAX_PAYLOAD_LEN;
                                pending_replies_c.store(4, Ordering::SeqCst);
                                ow.write_sleep(1, 300, 10, SLEEP_FLAG_HAS_STAGED);
                                ow.write_random_bytes(1, 301, 0);
                                ow.write_random_bytes(1, 302, 8);
                                ow.write_random_bytes(1, 303, MAX_RANDOM_LEN + 1);
                            }
                            // Phase 3: all grants revoked.
                            3 => {
                                assert!(entry.header.clock.is_none());
                                assert!(matches!(
                                    entry.header.clock_refusal,
                                    RefusalReason::Revoked | RefusalReason::NoGrant
                                ));
                                ow.write_log("after revoke");
                                pending_replies_c.store(1, Ordering::SeqCst);
                                ow.write_random_bytes(1, 400, 8);
                            }
                            // Phase 4: oversized reply payload fails with OutOfMemory.
                            _ => {
                                let over = vec![0u8; MAX_PAYLOAD_LEN + 1];
                                ow.write_reply_raw(run.token, STATUS_OK, &over);
                            }
                        }
                    }
                    EntryBody::DeliverReplies(rep) => {
                        let phase = cur_phase_c.load(Ordering::SeqCst);
                        for r in &rep.replies {
                            if let AsyncReply::Call {
                                call_id,
                                status,
                                payload,
                            } = r
                            {
                                match *call_id {
                                    100 | 101 | 201 | 400 => {
                                        assert_eq!(*status, STATUS_CALL_ERR);
                                        let ce = CallError::from_bytes(payload).expect("decode CallError");
                                        assert!(matches!(ce, CallError::Refused(_)));
                                    }
                                    102 => {
                                        assert_eq!(*status, STATUS_OK);
                                        let RawProbeResp::Batch(mut items) =
                                            RawProbeResp::from_bytes(payload).expect("decode batch")
                                        else {
                                            panic!("expected Batch");
                                        };
                                        let priv_res = items.pop().expect("priv item").expect("priv ok");
                                        let spawn_bogus = items.pop().expect("spawn_bogus item");
                                        assert_eq!(spawn_bogus, Err(CallError::InvalidHandle));
                                        assert_eq!(items.len(), 29);
                                        for (idx, item) in items.iter().enumerate() {
                                            match idx {
                                                0..=9 | 12 | 14 | 15 => {
                                                    assert!(
                                                        matches!(item, Err(CallError::Refused(_))),
                                                        "idx {idx}: {item:?}"
                                                    );
                                                }
                                                10 | 11 | 13 => {
                                                    assert_eq!(*item, Err(CallError::OutOfMemory), "idx {idx}");
                                                }
                                                16..=28 => {
                                                    assert_eq!(*item, Err(CallError::InvalidHandle), "idx {idx}");
                                                }
                                                _ => unreachable!(),
                                            }
                                        }
                                        let RawProbeResp::Handle(h_priv) = priv_res else {
                                            panic!("expected Handle");
                                        };
                                        pending_replies_c.fetch_add(1, Ordering::SeqCst);
                                        ow.write_raw_probe(
                                            1,
                                            103,
                                            &RawProbeReq::Batch(vec![
                                                RawProbeReq::ReadSlot { raw: h_priv },
                                                RawProbeReq::DropHandle { raw: h_priv },
                                            ]),
                                        );
                                    }
                                    103 => {
                                        assert_eq!(*status, STATUS_OK);
                                        let RawProbeResp::Batch(items) =
                                            RawProbeResp::from_bytes(payload).expect("decode 103")
                                        else {
                                            panic!("expected Batch");
                                        };
                                        assert_eq!(items[0], Ok(RawProbeResp::OptBytes(None)));
                                        assert_eq!(items[1], Ok(RawProbeResp::Unit));
                                    }
                                    200 => {
                                        assert_eq!(*status, STATUS_OK);
                                        let RawProbeResp::Batch(items) =
                                            RawProbeResp::from_bytes(payload).expect("decode 200")
                                        else {
                                            panic!("expected Batch");
                                        };
                                        let RawProbeResp::Handle(h_st) = items[0].clone().expect("open state read")
                                        else {
                                            panic!("expected h_st");
                                        };
                                        let RawProbeResp::Handle(fh_ro) = items[1].clone().expect("open fam read")
                                        else {
                                            panic!("expected fh_ro");
                                        };
                                        assert!(items[2].is_err());
                                        let k1_sort = "k1".to_string().to_sort_bytes();
                                        pending_replies_c.fetch_add(1, Ordering::SeqCst);
                                        ow.write_raw_probe(
                                            1,
                                            202,
                                            &RawProbeReq::Batch(vec![
                                                RawProbeReq::ReadSlot { raw: h_st },
                                                RawProbeReq::Publish {
                                                    raw: h_st,
                                                    val: b"bad".to_vec(),
                                                    claimed_len: 3,
                                                },
                                                RawProbeReq::InitState {
                                                    raw: h_st,
                                                    val: b"bad".to_vec(),
                                                    claimed_len: 3,
                                                },
                                                RawProbeReq::TellRaw {
                                                    raw: h_st,
                                                    val: b"bad".to_vec(),
                                                    claimed_len: 3,
                                                },
                                                RawProbeReq::FamilyList { fh_raw: fh_ro },
                                                RawProbeReq::FamilyQuery {
                                                    fh_raw: fh_ro,
                                                    query: RawProbeFamQuery::Get(k1_sort.clone()),
                                                },
                                                RawProbeReq::FamilyPut {
                                                    fh_raw: fh_ro,
                                                    key: b"k2".to_vec(),
                                                    val: b"v".to_vec(),
                                                },
                                                RawProbeReq::FamilyRemove {
                                                    fh_raw: fh_ro,
                                                    key: k1_sort.clone(),
                                                },
                                                RawProbeReq::OpenFamilySlot {
                                                    fh_raw: fh_ro,
                                                    kind: "anchor-gw/Fam@1".into(),
                                                    shape: SHAPE_EVENT,
                                                    key: k1_sort.clone(),
                                                },
                                                RawProbeReq::OpenFamilySlot {
                                                    fh_raw: fh_ro,
                                                    kind: "anchor-gw/Fam@1".into(),
                                                    shape: SHAPE_REQUEST,
                                                    key: k1_sort.clone(),
                                                },
                                                RawProbeReq::OpenFamilySlot {
                                                    fh_raw: fh_ro,
                                                    kind: "anchor-gw/Fam@1".into(),
                                                    shape: SHAPE_STATE,
                                                    key: k1_sort,
                                                },
                                            ]),
                                        );
                                    }
                                    202 => {
                                        assert_eq!(*status, STATUS_OK);
                                        let RawProbeResp::Batch(items) =
                                            RawProbeResp::from_bytes(payload).expect("decode 202")
                                        else {
                                            panic!("expected Batch");
                                        };
                                        assert!(matches!(items[0], Ok(RawProbeResp::OptBytes(Some(_)))));
                                        assert!(items[1].is_err());
                                        assert!(items[2].is_err());
                                        assert!(items[3].is_err());
                                        assert!(matches!(items[4], Ok(RawProbeResp::Keys(ref ks)) if ks.len() == 1));
                                        assert!(matches!(
                                            items[5],
                                            Ok(RawProbeResp::FamilyReply(FamilyReadReplyBody::Get(Ok(Some(_)))))
                                        ));
                                        assert!(items[6].is_err());
                                        assert!(items[7].is_err());
                                        assert!(items[8].is_err());
                                        assert!(items[9].is_err());
                                        let RawProbeResp::Handle(h_fam_ro) =
                                            items[10].clone().expect("open fam state slot")
                                        else {
                                            panic!("expected handle");
                                        };
                                        pending_replies_c.fetch_add(1, Ordering::SeqCst);
                                        ow.write_raw_probe(
                                            1,
                                            203,
                                            &RawProbeReq::Publish {
                                                raw: h_fam_ro,
                                                val: b"bad".to_vec(),
                                                claimed_len: 3,
                                            },
                                        );
                                    }
                                    203 | 300 => assert_eq!(*status, STATUS_CALL_ERR),
                                    301 => {
                                        assert_eq!(*status, STATUS_OK);
                                        assert!(payload.is_empty());
                                    }
                                    302 => {
                                        assert_eq!(*status, STATUS_OK);
                                        assert_eq!(payload.len(), 8);
                                    }
                                    303 => {
                                        assert_eq!(*status, STATUS_CALL_ERR);
                                        let ce = CallError::from_bytes(payload).expect("decode 303 CallError");
                                        assert!(matches!(ce, CallError::Failed(ref s) if s.contains("exceeds")));
                                    }
                                    _ => {}
                                }
                            }
                            let rem = pending_replies_c.fetch_sub(1, Ordering::SeqCst) - 1;
                            if rem == 0 {
                                let tok = cur_tok_c.swap(0, Ordering::SeqCst);
                                ow.write_actor_turn_done(1, true);
                                ow.write_reply(tok, STATUS_OK, &(phase as u32));
                            }
                        }
                    }
                    _ => {}
                }
                Ok(())
            }),
        }),
    });

    let m = load_with_factory(&rt, &host, &cap, &bytes, factory, load_opts("gw-check")).expect("load");
    let st = step_until_eng_status(&rt, &m, |s| matches!(s, ModStatus::Running));
    assert!(matches!(st, ModStatus::Running), "got {st:?}");
    assert!(init_walk_ok.load(Ordering::SeqCst));

    struct CheckCaller;
    impl Plugin for CheckCaller {
        type Face = To<GwCheckCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.import_message::<GwCheckCmd>(()))
        }
    }
    let (h_caller, to_check) = rt.add(CheckCaller, ()).expect("CheckCaller");

    assert_eq!(rt.block_on(to_check.ask(GwCheckCmd(0))).unwrap().unwrap(), 0);

    host.grants()
        .grant("gw-check", "anchor-gw/State@1", Dir::Read, None, "test");
    host.grants()
        .grant("gw-check", "anchor-gw/Fam@1", Dir::Read, None, "test");
    assert_eq!(rt.block_on(to_check.ask(GwCheckCmd(1))).unwrap().unwrap(), 1);

    host.grants()
        .grant("gw-check", "core/Log@1", Dir::Service, None, "test");
    host.grants()
        .grant("gw-check", "core/Now@1", Dir::Service, None, "test");
    host.grants()
        .grant("gw-check", "core/Time@1", Dir::Service, None, "test");
    host.grants()
        .grant("gw-check", "core/RandomBytes@1", Dir::Service, None, "test");
    assert_eq!(rt.block_on(to_check.ask(GwCheckCmd(2))).unwrap().unwrap(), 2);
    let _ = rt.run_until_settled(2_000);
    let hist = log_history.get().expect("read log_history").expect("LogHistory");
    assert!(
        hist.entries
            .iter()
            .any(|e| e.module == "gw-check" && e.message.len() == MAX_LOG_LEN && e.message.bytes().all(|b| b == b'x'))
    );
    assert!(!hist.entries.iter().any(|e| e.message.len() > MAX_LOG_LEN));

    host.grants().revoke_all("gw-check");
    assert_eq!(rt.block_on(to_check.ask(GwCheckCmd(3))).unwrap().unwrap(), 3);

    assert_eq!(
        rt.block_on(to_check.ask(GwCheckCmd(4))).unwrap(),
        Err(CallError::OutOfMemory)
    );

    rt.remove(h_caller);
    let _ = step_unload(&rt, &host, &m);
    rt.remove(h_anchor);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
}

// Family read holds reply capacity charge through guest copy and refuses under tight headroom

#[test]
fn family_read_holds_reply_capacity_charge_through_guest_copy() {
    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "cap-hold/Row@1", key = u64)]
    struct HoldRow {
        body: String,
    }

    #[derive(Clone, Message)]
    #[message(name = "cap-hold/Seed@1", key = (), reply = ())]
    struct HoldSeed;

    #[derive(Clone, Message)]
    #[message(name = "cap-mod/Run@1", key = (), reply = (usize, i64, i64, i64))]
    struct HoldRun;

    struct HoldAnchor;
    impl Plugin for HoldAnchor {
        type Face = To<HoldSeed>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let fam = s.family_slot::<HoldRow>(());
            let seed = s.message::<HoldSeed>(());
            s.actor(
                |_m: In<HoldSeed>, fam: funga_stroma::FamilySlot<HoldRow>| -> Reply<()> {
                    let body = "H".repeat(256);
                    for i in 0u64..16 {
                        let _ = fam.put(i, HoldRow { body: body.clone() });
                    }
                    Reply(())
                },
                (seed, fam),
            );
            Ok(seed)
        }
    }

    let (rt, cap) = Runtime::stepped_with_engine(5043);
    let cap = Arc::new(cap);
    let (h_core, core) = rt.add(CorePlugins::default(), ()).expect("CorePlugins");
    let (h_anchor, seed_tx) = rt.add(HoldAnchor, "cap-hold-anchor").expect("HoldAnchor");
    rt.block_on(seed_tx.ask(HoldSeed)).unwrap().unwrap();
    let host = core.loader.as_ref().expect("loader").host.clone();

    let decl = concat!(
        "{\"module\":\"cap-mod\"}\n",
        "{\"export\":\"cap-mod/Run@1\",\"shape\":\"request\",\"open\":true}\n",
        "{\"need\":\"cap-hold/Row@1\",\"shape\":\"state\",\"dir\":\"read\"}\n",
    );
    let bytes = build_minimal_v2_wasm_with_decl(decl);
    host.grants()
        .grant("cap-mod", "cap-hold/Row@1", Dir::Read, None, "test");

    let host_run = host.clone();
    let tok_slot = Arc::new(AtomicU64::new(0));
    let tok_c = tok_slot.clone();
    let before_slot = Arc::new(AtomicU64::new(0));
    let before_c = before_slot.clone();

    let factory = Arc::new(MockFactory {
        behavior: Arc::new(MockBehavior {
            cap: cap.clone(),
            fail_instantiate_after_bytes: None,
            on_enter: Box::new(move |st, c, entry, ow| {
                let es = EngineState::open(st, c).expect("EngineCap");
                let host_bytes_now = || -> i64 {
                    host_run
                        .all_module_facts()
                        .into_iter()
                        .find(|f| f.name == "cap-mod")
                        .expect("cap-mod facts")
                        .host_bytes
                };
                match &entry.body {
                    EntryBody::Init(_) => {
                        ow.write_open_slot(&OpenSlotOp {
                            handle: 1,
                            kind: "cap-mod/Run@1",
                            shape: SHAPE_REQUEST,
                            ns: b"",
                            key: b"",
                            flags: OPEN_FLAG_DECLARE,
                            shape_fp: 0,
                        });
                        let spec = make_req_spawn_spec_v2("run", "cap-mod/Run@1", 1, true);
                        ow.write_spawn_actor(1, &spec);
                        ow.write_open_family(1, "cap-hold/Row@1", &[0xFD], 0, 0);
                    }
                    EntryBody::RunActor(run) => {
                        let hb = host_bytes_now();
                        assert_eq!(es.host_bytes(), hb);
                        before_c.store(hb as u64, Ordering::SeqCst);
                        tok_c.store(run.token, Ordering::SeqCst);
                        let q = FamilyRangeQuery {
                            start_kind: FAMILY_BOUND_UNBOUNDED,
                            start_sk: vec![],
                            end_kind: FAMILY_BOUND_UNBOUNDED,
                            end_sk: vec![],
                            limit: 16,
                            flags: FAMILY_RANGE_FROM_END,
                        };
                        ow.write_family_read_range(1, 1, 1, &q);
                        ow.write_family_read_changes(1, 2, 1, 0, 16);
                    }
                    EntryBody::DeliverReplies(rep) => {
                        let host_inside = host_bytes_now();
                        assert_eq!(es.host_bytes(), host_inside);
                        let mut total_payload = 0usize;
                        for r in &rep.replies {
                            if let AsyncReply::FamilyRead { body, .. } = r {
                                match body {
                                    FamilyReadReplyBody::Range(Ok(rows)) => {
                                        assert_eq!(rows.len(), 16);
                                        total_payload += rows
                                            .iter()
                                            .map(|(k, v)| k.len() + v.as_ref().map_or(0, Vec::len))
                                            .sum::<usize>();
                                    }
                                    FamilyReadReplyBody::ChangesSince(Ok((_, _, deltas))) => {
                                        assert_eq!(deltas.len(), 16);
                                        total_payload += deltas
                                            .iter()
                                            .map(|(k, v)| k.len() + v.as_ref().map_or(0, Vec::len))
                                            .sum::<usize>();
                                    }
                                    other => panic!("unexpected family reply {other:?}"),
                                }
                            }
                        }
                        let hb = before_c.load(Ordering::SeqCst) as i64;
                        let tok = tok_c.swap(0, Ordering::SeqCst);
                        ow.write_actor_turn_done(1, true);
                        ow.write_reply(tok, STATUS_OK, &(total_payload, hb, host_inside, 0i64));
                    }
                    _ => {}
                }
                Ok(())
            }),
        }),
    });

    let m = load_with_factory(&rt, &host, &cap, &bytes, factory, load_opts("cap-mod")).expect("load");
    let st = step_until_eng_status(&rt, &m, |s| matches!(s, ModStatus::Running));
    assert!(matches!(st, ModStatus::Running), "got {st:?}");

    struct HoldCli;
    impl Plugin for HoldCli {
        type Face = To<HoldRun>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok(s.import_message::<HoldRun>(()))
        }
    }
    let (h_cli, cli) = rt.add(HoldCli, ()).expect("HoldCli");
    let (bytes_len, host_before, host_inside, _) = rt.block_on(cli.ask(HoldRun)).expect("ask").expect("reply");
    let _ = rt.run_until_settled(2_000);
    let host_after = m.account().host();

    assert!(bytes_len > 8_000);
    assert!(host_inside >= host_before + bytes_len as i64);
    assert_eq!(host_after, host_before);

    rt.remove(h_cli);
    let base_total = m.account().total() as u64;
    let _ = step_unload(&rt, &host, &m);

    // 16 rows (~4.4 KiB) fit under 7 KiB strict headroom and refuse under 3 KiB headroom.
    host.grants()
        .grant("cap-mod", "cap-hold/Row@1", Dir::Read, None, "test");
    let tok2 = Arc::new(AtomicU64::new(0));
    let tok2_c = tok2.clone();
    let factory2 = Arc::new(MockFactory {
        behavior: Arc::new(MockBehavior {
            cap: cap.clone(),
            fail_instantiate_after_bytes: None,
            on_enter: Box::new(move |st, c, entry, ow| {
                let _es = EngineState::open(st, c).expect("EngineCap");
                match &entry.body {
                    EntryBody::Init(_) => {
                        ow.write_open_slot(&OpenSlotOp {
                            handle: 1,
                            kind: "cap-mod/Run@1",
                            shape: SHAPE_REQUEST,
                            ns: b"",
                            key: b"",
                            flags: OPEN_FLAG_DECLARE,
                            shape_fp: 0,
                        });
                        let spec = make_req_spawn_spec_v2("run", "cap-mod/Run@1", 1, true);
                        ow.write_spawn_actor(1, &spec);
                        ow.write_open_family(1, "cap-hold/Row@1", &[0xFD], 0, 0);
                    }
                    EntryBody::RunActor(run) => {
                        tok2_c.store(run.token, Ordering::SeqCst);
                        let q_rev = FamilyRangeQuery {
                            start_kind: FAMILY_BOUND_UNBOUNDED,
                            start_sk: vec![],
                            end_kind: FAMILY_BOUND_UNBOUNDED,
                            end_sk: vec![],
                            limit: 16,
                            flags: FAMILY_RANGE_FROM_END,
                        };
                        ow.write_family_read_range(1, 1, 1, &q_rev);
                    }
                    EntryBody::DeliverReplies(rep) => {
                        let mut fwd_len = 0usize;
                        let mut err_code = 0i64;
                        for r in &rep.replies {
                            if let AsyncReply::FamilyRead {
                                body: FamilyReadReplyBody::Range(res),
                                ..
                            } = r
                            {
                                match res {
                                    Ok(rows) => {
                                        fwd_len =
                                            rows.iter().map(|(k, v)| k.len() + v.as_ref().map_or(0, Vec::len)).sum();
                                    }
                                    Err(CallError::OutOfMemory) => err_code = -7,
                                    Err(_) => err_code = -1,
                                }
                            }
                        }
                        let tok = tok2_c.swap(0, Ordering::SeqCst);
                        ow.write_actor_turn_done(1, true);
                        ow.write_reply(tok, STATUS_OK, &(fwd_len, err_code, 0i64, 0i64));
                    }
                    _ => {}
                }
                Ok(())
            }),
        }),
    });
    let ok_opts = LoadOpts {
        name: Some("cap-mod".into()),
        strict: Some(true),
        soft: Some(base_total + 7_000),
        ..Default::default()
    };
    let m2 = load_with_factory(&rt, &host, &cap, &bytes, factory2.clone(), ok_opts).expect("load 7KiB");
    let st2 = step_until_eng_status(&rt, &m2, |s| matches!(s, ModStatus::Running));
    assert!(matches!(st2, ModStatus::Running), "got {st2:?}");
    let host_before2 = m2.account().host();
    let (h_cli2, cli2) = rt.add(HoldCli, ()).expect("HoldCli2");
    let (fwd_len, ok_err, _, _) = rt.block_on(cli2.ask(HoldRun)).expect("ask2").expect("reply2");
    assert!(fwd_len > 4_000);
    assert_eq!(ok_err, 0);
    assert_eq!(m2.account().host(), host_before2);
    assert!(m2.account().host_peak() <= host_before2 + 7_000);
    rt.remove(h_cli2);
    let _ = step_unload(&rt, &host, &m2);

    host.grants()
        .grant("cap-mod", "cap-hold/Row@1", Dir::Read, None, "test");
    let tight_range_opts = LoadOpts {
        name: Some("cap-mod".into()),
        strict: Some(true),
        soft: Some(base_total + 3_000),
        ..Default::default()
    };
    let m2b = load_with_factory(&rt, &host, &cap, &bytes, factory2, tight_range_opts).expect("load 3KiB");
    let st2b = step_until_eng_status(&rt, &m2b, |s| matches!(s, ModStatus::Running));
    assert!(matches!(st2b, ModStatus::Running), "got {st2b:?}");
    let host_before2b = m2b.account().host();
    let (h_cli2b, cli2b) = rt.add(HoldCli, ()).expect("HoldCli2b");
    let (_, range_err, _, _) = rt.block_on(cli2b.ask(HoldRun)).expect("ask2b").expect("reply2b");
    assert_eq!(range_err, -7);
    assert_eq!(m2b.account().host(), host_before2b);
    assert!(m2b.account().host_peak() <= host_before2b + 3_000);
    rt.remove(h_cli2b);
    let _ = step_unload(&rt, &host, &m2b);

    // Streaming ChangesSince refuses with OutOfMemory under 32 B strict headroom with zero leak.
    host.grants()
        .grant("cap-mod", "cap-hold/Row@1", Dir::Read, None, "test");
    let tok3 = Arc::new(AtomicU64::new(0));
    let tok3_c = tok3.clone();
    let factory3 = Arc::new(MockFactory {
        behavior: Arc::new(MockBehavior {
            cap: cap.clone(),
            fail_instantiate_after_bytes: None,
            on_enter: Box::new(move |st, c, entry, ow| {
                let _es = EngineState::open(st, c).expect("EngineCap");
                match &entry.body {
                    EntryBody::Init(_) => {
                        ow.write_open_slot(&OpenSlotOp {
                            handle: 1,
                            kind: "cap-mod/Run@1",
                            shape: SHAPE_REQUEST,
                            ns: b"",
                            key: b"",
                            flags: OPEN_FLAG_DECLARE,
                            shape_fp: 0,
                        });
                        let spec = make_req_spawn_spec_v2("run", "cap-mod/Run@1", 1, true);
                        ow.write_spawn_actor(1, &spec);
                        ow.write_open_family(1, "cap-hold/Row@1", &[0xFD], 0, 0);
                    }
                    EntryBody::RunActor(run) => {
                        tok3_c.store(run.token, Ordering::SeqCst);
                        ow.write_family_read_changes(1, 1, 1, 0, 16);
                    }
                    EntryBody::DeliverReplies(rep) => {
                        let mut ch_err = 0i64;
                        for r in &rep.replies {
                            if let AsyncReply::FamilyRead {
                                body: FamilyReadReplyBody::ChangesSince(res),
                                ..
                            } = r
                            {
                                match res {
                                    Err(CallError::OutOfMemory) => ch_err = -7,
                                    Err(_) => ch_err = -1,
                                    Ok(_) => ch_err = 1,
                                }
                            }
                        }
                        let tok = tok3_c.swap(0, Ordering::SeqCst);
                        ow.write_reply(tok, STATUS_OK, &(0usize, ch_err, 0i64, 0i64));
                    }
                    _ => {}
                }
                Ok(())
            }),
        }),
    });
    let tiny_opts = LoadOpts {
        name: Some("cap-mod".into()),
        strict: Some(true),
        soft: Some(base_total + 32),
        ..Default::default()
    };
    let m3 = load_with_factory(&rt, &host, &cap, &bytes, factory3, tiny_opts).expect("load tiny");
    let st3 = step_until_eng_status(&rt, &m3, |s| matches!(s, ModStatus::Running));
    assert!(matches!(st3, ModStatus::Running), "got {st3:?}");
    let host_before3 = m3.account().host();
    let (h_cli3, cli3) = rt.add(HoldCli, ()).expect("HoldCli3");
    let (_, ch_err, _, _) = rt.block_on(cli3.ask(HoldRun)).expect("ask3").expect("reply3");
    assert_eq!(ch_err, -7);
    assert_eq!(m3.account().host(), host_before3);
    assert!(m3.account().host_peak() <= host_before3 + 32);
    rt.remove(h_cli3);
    let _ = step_unload(&rt, &host, &m3);

    rt.remove(h_anchor);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
}

// Host never trusts Outbox actor_id or dangling turns

#[test]
fn host_rejects_spoofed_outbox_actor_ids_and_dangling_turns() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "ob-mod/Cmd@1", key = (), reply = u64)]
    struct ObCmd(u64);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "ob-sink/Sink@1", key = (), reply = ())]
    struct ObSink(u64);

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "ob-mod/St@1", key = ())]
    struct ObSt(u64);

    #[derive(Debug, Clone, PartialEq, Eq, funga_stroma::Event)]
    #[event(name = "ob-mod/Ev@1", key = ())]
    struct ObEv(u64);

    #[derive(Clone)]
    struct ObFace {
        cmd: To<ObCmd>,
        st: funga_stroma::Read<ObSt>,
    }
    struct ObObs {
        sink_rx: Arc<AtomicU64>,
        ev_rx: Arc<AtomicU64>,
        hold: Arc<AtomicBool>,
    }
    impl Plugin for ObObs {
        type Face = ObFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let sink = s.message::<ObSink>(());
            let rx = self.sink_rx;
            let hold = self.hold;
            s.actor(
                move |_m: In<ObSink>| {
                    let rx = rx.clone();
                    let hold = hold.clone();
                    async move {
                        if hold.load(Ordering::Acquire) {
                            let _ = funga_stroma::sleep(Duration::from_millis(50)).await;
                        }
                        rx.fetch_add(1, Ordering::Relaxed);
                        Reply(())
                    }
                },
                sink,
            );
            let ev = s.import_event_from::<ObEv>("ob-mod", ());
            let evc = self.ev_rx;
            s.actor(
                move |_e: In<ObEv>| {
                    evc.fetch_add(1, Ordering::Relaxed);
                },
                ev,
            );
            Ok(ObFace {
                cmd: s.import_message_from::<ObCmd>("ob-mod", ()),
                st: s.import_state_from::<ObSt>("ob-mod", ()),
            })
        }
    }

    let (rt, cap) = Runtime::stepped_with_engine(9231);
    let cap = Arc::new(cap);
    let (h_core, core) = rt
        .add(CorePlugins::default().memory_budget(16 << 20).without_supervision(), ())
        .expect("core");
    let host = core.loader.expect("loader").host;
    host.grants().grant("ob-mod", "ob-sink/Sink@1", Dir::Call, None, "test");

    let sink_rx = Arc::new(AtomicU64::new(0));
    let ev_rx = Arc::new(AtomicU64::new(0));
    let hold = Arc::new(AtomicBool::new(false));
    let (h_obs, face) = rt
        .add(
            ObObs {
                sink_rx: sink_rx.clone(),
                ev_rx: ev_rx.clone(),
                hold: hold.clone(),
            },
            "ob-obs",
        )
        .expect("obs");

    let decl = concat!(
        "{\"module\":\"ob-mod\"}\n",
        "{\"export\":\"ob-mod/Cmd@1\",\"shape\":\"request\"}\n",
        "{\"export\":\"ob-mod/St@1\",\"shape\":\"state\",\"open\":true}\n",
        "{\"export\":\"ob-mod/Ev@1\",\"shape\":\"event\",\"open\":true}\n",
        "{\"need\":\"ob-sink/Sink@1\",\"shape\":\"request\",\"dir\":\"call\",\"required\":false}\n",
    );
    let bytes = build_minimal_v2_wasm_with_decl(decl);
    let factory = Arc::new(MockFactory {
        behavior: Arc::new(MockBehavior {
            cap: cap.clone(),
            fail_instantiate_after_bytes: None,
            on_enter: Box::new(move |st, c, entry, ow| {
                let _es = EngineState::open(st, c).expect("cap");
                match &entry.body {
                    EntryBody::Init(_) => {
                        for (h, kind, shape, flags) in [
                            (1u32, "ob-mod/Cmd@1", SHAPE_REQUEST, OPEN_FLAG_DECLARE),
                            (2, "ob-sink/Sink@1", SHAPE_REQUEST, 0),
                            (3, "ob-mod/St@1", SHAPE_STATE, OPEN_FLAG_DECLARE),
                            (4, "ob-mod/Ev@1", SHAPE_EVENT, OPEN_FLAG_DECLARE),
                        ] {
                            ow.write_open_slot(&OpenSlotOp {
                                handle: h,
                                kind,
                                shape,
                                ns: b"",
                                key: b"",
                                flags,
                                shape_fp: 0,
                            });
                        }
                        let _ = ow.write_publish(0, 3, false, &ObSt(1));
                        let mut spec1 = make_req_spawn_spec_v2("serve", "ob-mod/Cmd@1", 1, true);
                        spec1.outs.push(OutSpecV2 {
                            kind: "ob-mod/St@1".into(),
                            shape: "state".into(),
                            handle: 3,
                            produces: true,
                        });
                        spec1.outs.push(OutSpecV2 {
                            kind: "ob-mod/Ev@1".into(),
                            shape: "event".into(),
                            handle: 4,
                            produces: true,
                        });
                        spec1.declared_send_targets.push(2);
                        ow.write_spawn_actor(1, &spec1);

                        let spec2 = SpawnSpecV2 {
                            name: "sibling".into(),
                            is_async: true,
                            mode: 0,
                            triggers: Vec::new(),
                            deps: Vec::new(),
                            outs: Vec::new(),
                            windows: Vec::new(),
                            patterns: Vec::new(),
                            declared_send_targets: vec![2],
                            family_kind: String::new(),
                            family_handle: 0,
                        };
                        ow.write_spawn_actor(2, &spec2);
                    }
                    EntryBody::RunActor(run) => {
                        let mode = ObCmd::from_bytes(&run.payload).map_or(0, |x| x.0);
                        let aid = run.actor_id;
                        match mode {
                            1 => {
                                for i in 0..100u64 {
                                    ow.write_send(0, 2, &ObSink(i));
                                }
                                ow.write_actor_turn_done(aid, true);
                                ow.write_reply(run.token, STATUS_OK, &100u64);
                            }
                            2 => {
                                let _ = ow.write_publish(aid, 3, false, &ObSt(200));
                                ow.write_send(2, 2, &ObSink(200));
                                ow.write_actor_turn_done(aid, true);
                                ow.write_reply(run.token, STATUS_OK, &200u64);
                            }
                            3 => {
                                let _ = ow.write_publish(aid, 3, false, &ObSt(300));
                                ow.write_emit(9, 4, &ObEv(300));
                                ow.write_send(aid, 2, &ObSink(300));
                                ow.write_actor_turn_done(aid, true);
                                ow.write_reply(run.token, STATUS_OK, &300u64);
                            }
                            4 => {
                                let _ = ow.write_publish(aid, 3, false, &ObSt(400));
                                ow.write_emit(aid, 4, &ObEv(400));
                                ow.write_send(aid, 2, &ObSink(400));
                                ow.write_actor_turn_done(77, true);
                                ow.write_reply(run.token, STATUS_OK, &400u64);
                            }
                            5 => {
                                let _ = ow.write_publish(aid, 3, false, &ObSt(500));
                                ow.write_reply(run.token, STATUS_OK, &500u64);
                            }
                            6 => {
                                let _ = ow.write_publish(aid, 3, false, &ObSt(600));
                                ow.write_emit(aid, 4, &ObEv(600));
                                ow.write_send(aid, 2, &ObSink(600));
                                ow.write_actor_turn_done(aid, true);
                                ow.write_reply(run.token ^ 0xdead, STATUS_OK, &600u64);
                            }
                            _ => {
                                let _ = ow.write_publish(aid, 3, false, &ObSt(42));
                                ow.write_emit(aid, 4, &ObEv(42));
                                ow.write_send(aid, 2, &ObSink(42));
                                ow.write_actor_turn_done(aid, true);
                                ow.write_reply(run.token, STATUS_OK, &42u64);
                            }
                        }
                    }
                    _ => {}
                }
                Ok(())
            }),
        }),
    });

    let m = load_with_factory(&rt, &host, &cap, &bytes, factory, load_opts("ob-mod")).expect("load");
    let st = step_until_eng_status(&rt, &m, |s| matches!(s, ModStatus::Running));
    assert!(matches!(st, ModStatus::Running), "got {st:?}");
    assert_eq!(face.st.get().expect("st"), Some(ObSt(1)));

    hold.store(true, Ordering::Release);
    let r1 = rt.block_on(face.cmd.ask(ObCmd(1))).expect("ask 1");
    for _ in 0..80 {
        let _ = rt.advance_by(Duration::from_millis(20), 2_000);
    }
    hold.store(false, Ordering::Release);
    assert!(matches!(r1, Err(CallError::Refused(ref rf)) if rf.reason == RefusalReason::UndeclaredSendTarget));
    assert_eq!(sink_rx.load(Ordering::Relaxed), 0);

    for mode in [2u64, 3, 4, 5, 6] {
        let r = rt.block_on(face.cmd.ask(ObCmd(mode))).expect("ask attack");
        let _ = rt.run_until_settled(3_000);
        assert!(r.is_err(), "mode {mode} must return Err, got {r:?}");
        assert_eq!(face.st.get().expect("st"), Some(ObSt(1)));
        assert_eq!(ev_rx.load(Ordering::Relaxed), 0);
        assert_eq!(sink_rx.load(Ordering::Relaxed), 0);
    }

    let r_clean = rt.block_on(face.cmd.ask(ObCmd(99))).expect("ask clean");
    let _ = rt.run_until_settled(3_000);
    assert_eq!(r_clean, Ok(42));
    assert_eq!(face.st.get().expect("st"), Some(ObSt(42)));
    assert_eq!(ev_rx.load(Ordering::Relaxed), 1);
    assert_eq!(sink_rx.load(Ordering::Relaxed), 1);

    rt.remove(h_obs);
    let _ = step_unload(&rt, &host, &m);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());
}

// Spawn/open failures roll back earlier writes, and dangling spawned-actor writes are rejected

#[test]
fn outbox_spawn_failure_rolls_back_and_rejects_dangling_spawned_writes() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "sp-mod/Cmd@1", key = (), reply = u64)]
    struct SpCmd(u64);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "sp-sink/Sink@1", key = (), reply = ())]
    struct SpSink(u64);

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "sp-mod/St@1", key = ())]
    struct SpSt(u64);

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "sp-mod/Fam@1", key = String)]
    struct SpFam(u64);

    #[derive(Debug, Clone, PartialEq, Eq, funga_stroma::Event)]
    #[event(name = "sp-mod/Ev@1", key = ())]
    struct SpEv(u64);

    #[derive(Clone)]
    struct SpFace {
        cmd: To<SpCmd>,
        st: funga_stroma::Read<SpSt>,
        fam: funga_stroma::FamilyRead<SpFam>,
    }
    struct SpObs {
        sink_rx: Arc<AtomicU64>,
        ev_rx: Arc<AtomicU64>,
    }
    impl Plugin for SpObs {
        type Face = SpFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let sink = s.message::<SpSink>(());
            let rx = self.sink_rx;
            s.actor(
                move |_m: In<SpSink>| {
                    rx.fetch_add(1, Ordering::Relaxed);
                    Reply(())
                },
                sink,
            );
            let ev = s.import_event_from::<SpEv>("sp-mod", ());
            let evc = self.ev_rx;
            s.actor(
                move |_e: In<SpEv>| {
                    evc.fetch_add(1, Ordering::Relaxed);
                },
                ev,
            );
            Ok(SpFace {
                cmd: s.import_message_from::<SpCmd>("sp-mod", ()),
                st: s.import_state_from::<SpSt>("sp-mod", ()),
                fam: s.import_family_from::<SpFam>("sp-mod"),
            })
        }
    }

    // Part 1: stepped custom engine across all 7 outbox rollback and dangling-write cases.
    let (rt, cap) = Runtime::stepped_with_engine(9232);
    let cap = Arc::new(cap);
    let (h_core, core) = rt
        .add(CorePlugins::default().memory_budget(16 << 20).without_supervision(), ())
        .expect("core");
    let host = core.loader.expect("loader").host;
    host.grants()
        .set_policy(Arc::new(funga_stroma_host::perm::UserOnlyPolicy));
    host.grants().grant("sp-mod", "sp-sink/Sink@1", Dir::Call, None, "test");

    let sink_rx = Arc::new(AtomicU64::new(0));
    let ev_rx = Arc::new(AtomicU64::new(0));
    let (h_obs, face) = rt
        .add(
            SpObs {
                sink_rx: sink_rx.clone(),
                ev_rx: ev_rx.clone(),
            },
            "sp-obs",
        )
        .expect("obs");

    let decl = concat!(
        "{\"module\":\"sp-mod\"}\n",
        "{\"export\":\"sp-mod/Cmd@1\",\"shape\":\"request\"}\n",
        "{\"export\":\"sp-mod/St@1\",\"shape\":\"state\",\"open\":true}\n",
        "{\"export\":\"sp-mod/Sub@1\",\"shape\":\"state\",\"open\":true,\"optional\":true}\n",
        "{\"export\":\"sp-mod/Fam@1\",\"shape\":\"state\",\"key\":\"string\",\"open\":true}\n",
        "{\"export\":\"sp-mod/Ev@1\",\"shape\":\"event\",\"open\":true}\n",
        "{\"need\":\"sp-sink/Sink@1\",\"shape\":\"request\",\"dir\":\"call\",\"required\":false}\n",
        "{\"need\":\"foreign/Secret@1\",\"shape\":\"state\",\"dir\":\"read\",\"required\":false}\n",
    );
    let bytes = build_minimal_v2_wasm_with_decl(decl);
    let factory = Arc::new(MockFactory {
        behavior: Arc::new(MockBehavior {
            cap: cap.clone(),
            fail_instantiate_after_bytes: None,
            on_enter: Box::new(move |st, c, entry, ow| {
                let _es = EngineState::open(st, c).expect("cap");
                match &entry.body {
                    EntryBody::Init(_) => {
                        for (h, kind, shape, flags) in [
                            (1u32, "sp-mod/Cmd@1", SHAPE_REQUEST, OPEN_FLAG_DECLARE),
                            (2, "sp-sink/Sink@1", SHAPE_REQUEST, 0),
                            (3, "sp-mod/St@1", SHAPE_STATE, OPEN_FLAG_DECLARE),
                            (4, "sp-mod/Ev@1", SHAPE_EVENT, OPEN_FLAG_DECLARE),
                        ] {
                            ow.write_open_slot(&OpenSlotOp {
                                handle: h,
                                kind,
                                shape,
                                ns: b"",
                                key: b"",
                                flags,
                                shape_fp: 0,
                            });
                        }
                        ow.write_open_family(1, "sp-mod/Fam@1", b"\xfd", FAM_FLAG_WRITABLE, 0);
                        let _ = ow.write_publish(0, 3, false, &SpSt(1));
                        let _ = ow.write_family_put(0, 1, &"k0".to_string(), &SpFam(10));
                        let mut spec1 = make_req_spawn_spec_v2("serve", "sp-mod/Cmd@1", 1, true);
                        spec1.outs.push(OutSpecV2 {
                            kind: "sp-mod/St@1".into(),
                            shape: "state".into(),
                            handle: 3,
                            produces: true,
                        });
                        spec1.outs.push(OutSpecV2 {
                            kind: "sp-mod/Ev@1".into(),
                            shape: "event".into(),
                            handle: 4,
                            produces: true,
                        });
                        spec1.outs.push(OutSpecV2 {
                            kind: "sp-mod/Fam@1".into(),
                            shape: "family".into(),
                            handle: 1,
                            produces: true,
                        });
                        spec1.declared_send_targets.push(2);
                        ow.write_spawn_actor(1, &spec1);
                    }
                    EntryBody::RunActor(run) => {
                        let mode = SpCmd::from_bytes(&run.payload).map_or(0, |x| x.0);
                        let aid = run.actor_id;
                        let empty_spec = |outs: Vec<OutSpecV2>| SpawnSpecV2 {
                            name: "eph".into(),
                            is_async: true,
                            mode: 0,
                            triggers: Vec::new(),
                            deps: Vec::new(),
                            outs,
                            windows: Vec::new(),
                            patterns: Vec::new(),
                            declared_send_targets: Vec::new(),
                            family_kind: String::new(),
                            family_handle: 0,
                        };
                        match mode {
                            1 => {
                                let _ = ow.write_publish(aid, 3, false, &SpSt(3131));
                                let _ = ow.write_family_put(aid, 1, &"leak".to_string(), &SpFam(9));
                                ow.write_emit(aid, 4, &SpEv(3131));
                                ow.write_send(aid, 2, &SpSink(3131));
                                ow.write_spawn_actor(
                                    52,
                                    &empty_spec(vec![OutSpecV2 {
                                        kind: "sp-mod/Ev@1".into(),
                                        shape: "event".into(),
                                        handle: 4,
                                        produces: true,
                                    }]),
                                );
                                ow.write_actor_turn_done(aid, true);
                                ow.write_reply(run.token, STATUS_OK, &1u64);
                            }
                            2 => {
                                let _ = ow.write_publish(aid, 3, false, &SpSt(3232));
                                ow.write_open_slot(&OpenSlotOp {
                                    handle: 20,
                                    kind: "sp-mod/Sub@1",
                                    shape: SHAPE_STATE,
                                    ns: b"",
                                    key: b"",
                                    flags: OPEN_FLAG_DECLARE,
                                    shape_fp: 0,
                                });
                                let sub_out = vec![OutSpecV2 {
                                    kind: "sp-mod/Sub@1".into(),
                                    shape: "state".into(),
                                    handle: 20,
                                    produces: true,
                                }];
                                ow.write_spawn_actor(60, &empty_spec(sub_out.clone()));
                                ow.write_spawn_actor(61, &empty_spec(sub_out));
                                ow.write_actor_turn_done(aid, true);
                                ow.write_reply(run.token, STATUS_OK, &2u64);
                            }
                            3 => {
                                let _ = ow.write_publish(aid, 3, false, &SpSt(3333));
                                ow.write_spawn_timer(62, false, 10, 2, &SpSink(1).to_bytes());
                                ow.write_actor_turn_done(aid, true);
                                ow.write_reply(run.token, STATUS_OK, &3u64);
                            }
                            4 => {
                                let _ = ow.write_publish(aid, 3, false, &SpSt(3434));
                                ow.write_emit(aid, 4, &SpEv(3434));
                                ow.write_send(aid, 2, &SpSink(3434));
                                ow.write_actor_turn_done(aid, true);
                                ow.write_open_slot(&OpenSlotOp {
                                    handle: 21,
                                    kind: "undeclared/Secret@1",
                                    shape: SHAPE_STATE,
                                    ns: b"",
                                    key: b"",
                                    flags: funga_stroma::v2_wire::OPEN_FLAG_DYNAMIC_INSTANCE,
                                    shape_fp: 0,
                                });
                                ow.write_reply(run.token, STATUS_OK, &4u64);
                            }
                            5 => {
                                let _ = ow.write_publish(aid, 3, false, &SpSt(3535));
                                ow.write_spawn_actor(63, &empty_spec(Vec::new()));
                                ow.write_emit(63, 4, &SpEv(3535));
                                ow.write_actor_turn_done(aid, true);
                                ow.write_reply(run.token, STATUS_OK, &5u64);
                            }
                            6 => {
                                let _ = ow.write_publish(aid, 3, false, &SpSt(3636));
                                ow.write_spawn_actor(64, &empty_spec(Vec::new()));
                                ow.write_emit(64, 4, &SpEv(3636));
                                ow.write_sleep(64, 999, 1_000, 0);
                                ow.write_cancel_call(999);
                                ow.write_actor_turn_done(aid, true);
                                ow.write_reply(run.token, STATUS_OK, &6u64);
                            }
                            7 => {
                                ow.write_spawn_actor(65, &empty_spec(Vec::new()));
                                let _ = ow.write_publish(65, 3, false, &SpSt(3737));
                                ow.write_actor_turn_done(65, true);
                                ow.write_actor_turn_done(aid, true);
                                ow.write_reply(run.token, STATUS_OK, &7u64);
                            }
                            _ => {
                                let _ = ow.write_publish(aid, 3, false, &SpSt(88));
                                let _ = ow.write_family_put(aid, 1, &"k0".to_string(), &SpFam(88));
                                ow.write_spawn_actor(70, &empty_spec(Vec::new()));
                                ow.write_emit(70, 4, &SpEv(88));
                                ow.write_actor_turn_done(70, true);
                                ow.write_stop_actor(70);
                                ow.write_send(aid, 2, &SpSink(88));
                                ow.write_actor_turn_done(aid, true);
                                ow.write_reply(run.token, STATUS_OK, &88u64);
                            }
                        }
                    }
                    _ => {}
                }
                Ok(())
            }),
        }),
    });

    let m = load_with_factory(&rt, &host, &cap, &bytes, factory, load_opts("sp-mod")).expect("load");
    let st = step_until_eng_status(&rt, &m, |s| matches!(s, ModStatus::Running));
    assert!(matches!(st, ModStatus::Running), "got {st:?}");
    assert_eq!(face.st.get().expect("st"), Some(SpSt(1)));
    assert_eq!(rt.block_on(face.fam.try_get("k0")).expect("b"), Ok(Some(SpFam(10))));

    for mode in 1..=7u64 {
        let r = rt.block_on(face.cmd.ask(SpCmd(mode))).expect("ask");
        let _ = rt.run_until_settled(3_000);
        match mode {
            1 | 2 | 7 => assert!(matches!(r, Err(CallError::Refused(ref rf)) if rf.reason == RefusalReason::NotOwner)),
            3 | 4 => assert!(matches!(r, Err(CallError::Refused(ref rf)) if rf.reason == RefusalReason::NoGrant)),
            5 | 6 => assert!(matches!(r, Err(CallError::Decode(_)))),
            _ => unreachable!(),
        }
        assert_eq!(face.st.get().expect("st"), Some(SpSt(1)));
        assert_eq!(rt.block_on(face.fam.try_get("k0")).expect("b"), Ok(Some(SpFam(10))));
        assert_eq!(rt.block_on(face.fam.try_get("leak")).expect("b"), Ok(None));
        assert_eq!(ev_rx.load(Ordering::Relaxed), 0);
        assert_eq!(sink_rx.load(Ordering::Relaxed), 0);
    }

    let r_ok = rt.block_on(face.cmd.ask(SpCmd(99))).expect("ask clean");
    let _ = rt.run_until_settled(3_000);
    assert_eq!(r_ok, Ok(88));
    assert_eq!(face.st.get().expect("st"), Some(SpSt(88)));
    assert_eq!(rt.block_on(face.fam.try_get("k0")).expect("b"), Ok(Some(SpFam(88))));
    assert_eq!(ev_rx.load(Ordering::Relaxed), 1);
    assert_eq!(sink_rx.load(Ordering::Relaxed), 1);

    rt.remove(h_obs);
    let _ = step_unload(&rt, &host, &m);
    rt.remove(h_core);
    assert!(rt.check_invariants().is_empty());

    // Part 2: real Wasmtime multi-entry raw-Outbox verification.
    let build_wt_wasm = |decl_ndjson: &str, batches: &[Vec<u8>]| -> Vec<u8> {
        let mut m_bytes = b"\0asm\x01\x00\x00\x00".to_vec();
        let push_sec = |dst: &mut Vec<u8>, id: u8, body: &[u8]| {
            dst.push(id);
            put_uleb(dst, body.len() as u64);
            dst.extend_from_slice(body);
        };
        let push_sleb = |dst: &mut Vec<u8>, mut v: i64| {
            loop {
                let mut b = (v & 0x7f) as u8;
                v >>= 7;
                let done = (v == 0 && (b & 0x40) == 0) || (v == -1 && (b & 0x40) != 0);
                if !done {
                    b |= 0x80;
                }
                dst.push(b);
                if done {
                    break;
                }
            }
        };
        push_sec(
            &mut m_bytes,
            1,
            &[
                0x03, 0x60, 0x01, 0x7f, 0x01, 0x7f, 0x60, 0x00, 0x01, 0x7f, 0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7f,
            ],
        );
        push_sec(&mut m_bytes, 3, &[0x06, 0x00, 0x01, 0x01, 0x01, 0x01, 0x02]);
        push_sec(&mut m_bytes, 5, &[0x01, 0x00, 0x01]);
        push_sec(
            &mut m_bytes,
            6,
            &[0x02, 0x7f, 0x01, 0x41, 0x00, 0x0b, 0x7f, 0x01, 0x41, 0x00, 0x0b],
        );
        let mut exp = Vec::new();
        put_uleb(&mut exp, 7);
        let put_s = |dst: &mut Vec<u8>, s: &str| {
            put_uleb(dst, s.len() as u64);
            dst.extend_from_slice(s.as_bytes());
        };
        put_s(&mut exp, "memory");
        exp.extend_from_slice(&[0x02, 0x00]);
        for (idx, fname) in [
            (0u8, "stroma2_alloc"),
            (1, "stroma2_in_ptr"),
            (2, "stroma2_out_ptr"),
            (3, "stroma2_panic_ptr"),
            (4, "stroma2_panic_len"),
            (5, "stroma2_enter"),
        ] {
            put_s(&mut exp, fname);
            exp.extend_from_slice(&[0x00, idx]);
        }
        push_sec(&mut m_bytes, 7, &exp);

        let mut data_blob = Vec::new();
        let mut offsets = Vec::new();
        for b in batches {
            let off = data_blob.len() as i32;
            data_blob.extend_from_slice(b);
            offsets.push((off, b.len() as i32));
        }

        let mut eb = vec![0x02, 0x01, 0x7f, 0x01, 0x7e];
        eb.extend_from_slice(&[0x23, 0x00, 0x22, 0x02, 0x41, 0x01, 0x6a, 0x24, 0x00]);
        for (k, &(off, len)) in offsets.iter().enumerate() {
            eb.extend_from_slice(&[0x20, 0x02, 0x41]);
            push_sleb(&mut eb, k as i64);
            eb.extend_from_slice(&[0x46, 0x04, 0x40]);
            eb.push(0x41);
            push_sleb(&mut eb, i64::from(off));
            eb.extend_from_slice(&[0x24, 0x01]);
            if k > 0 {
                // Patch OP_REPLY's 8-byte token using run.token from in_ptr + in_len - 42.
                let tok_dst = off + len - 21;
                eb.push(0x41);
                push_sleb(&mut eb, i64::from(tok_dst));
                eb.extend_from_slice(&[0x20, 0x00, 0x20, 0x01, 0x6a, 0x41]);
                push_sleb(&mut eb, 42);
                eb.extend_from_slice(&[0x6b, 0x29, 0x00, 0x00]);
                eb.extend_from_slice(&[0x37, 0x00, 0x00]);
            }
            eb.push(0x41);
            push_sleb(&mut eb, i64::from(len));
            eb.push(0x0f);
            eb.push(0x0b);
        }
        eb.extend_from_slice(&[0x41, 0x00, 0x0b]);

        let mut code = Vec::new();
        put_uleb(&mut code, 6);
        let put_fn = |dst: &mut Vec<u8>, body: &[u8]| {
            put_uleb(dst, body.len() as u64);
            dst.extend_from_slice(body);
        };
        put_fn(&mut code, &[0x00, 0x41, 0x80, 0x80, 0x01, 0x0b]);
        put_fn(&mut code, &[0x00, 0x41, 0x80, 0x80, 0x01, 0x0b]);
        put_fn(&mut code, &[0x00, 0x23, 0x01, 0x0b]);
        put_fn(&mut code, &[0x00, 0x41, 0x00, 0x0b]);
        put_fn(&mut code, &[0x00, 0x41, 0x00, 0x0b]);
        put_fn(&mut code, &eb);
        push_sec(&mut m_bytes, 10, &code);

        let mut data = vec![0x01, 0x00, 0x41, 0x00, 0x0b];
        put_uleb(&mut data, data_blob.len() as u64);
        data.extend_from_slice(&data_blob);
        push_sec(&mut m_bytes, 11, &data);

        funga_stroma_host::decl::append_custom_section(
            &m_bytes,
            funga_stroma_host::decl::DECL_SECTION_V2,
            decl_ndjson.as_bytes(),
        )
    };

    let wt_init = {
        let mut ow = OutboxWriter::new();
        for (h, kind, shape) in [
            (1u32, "sp-mod/Cmd@1", SHAPE_REQUEST),
            (3, "sp-mod/St@1", SHAPE_STATE),
            (4, "sp-mod/Ev@1", SHAPE_EVENT),
        ] {
            ow.write_open_slot(&OpenSlotOp {
                handle: h,
                kind,
                shape,
                ns: b"",
                key: b"",
                flags: OPEN_FLAG_DECLARE,
                shape_fp: 0,
            });
        }
        let _ = ow.write_publish(0, 3, false, &SpSt(1));
        let mut spec1 = make_req_spawn_spec_v2("serve", "sp-mod/Cmd@1", 1, true);
        spec1.outs.push(OutSpecV2 {
            kind: "sp-mod/St@1".into(),
            shape: "state".into(),
            handle: 3,
            produces: true,
        });
        spec1.outs.push(OutSpecV2 {
            kind: "sp-mod/Ev@1".into(),
            shape: "event".into(),
            handle: 4,
            produces: true,
        });
        ow.write_spawn_actor(1, &spec1);
        ow.finish().to_vec()
    };
    let wt_call1 = {
        let mut ow = OutboxWriter::new();
        let _ = ow.write_publish(1, 3, false, &SpSt(3131));
        ow.write_spawn_actor(
            52,
            &SpawnSpecV2 {
                name: "eph".into(),
                is_async: true,
                mode: 0,
                triggers: Vec::new(),
                deps: Vec::new(),
                outs: vec![OutSpecV2 {
                    kind: "sp-mod/Ev@1".into(),
                    shape: "event".into(),
                    handle: 4,
                    produces: true,
                }],
                windows: Vec::new(),
                patterns: Vec::new(),
                declared_send_targets: Vec::new(),
                family_kind: String::new(),
                family_handle: 0,
            },
        );
        ow.write_actor_turn_done(1, true);
        ow.write_reply(0, STATUS_OK, &1u64);
        ow.finish().to_vec()
    };
    let wt_call2 = {
        let mut ow = OutboxWriter::new();
        let _ = ow.write_publish(1, 3, false, &SpSt(3535));
        ow.write_spawn_actor(
            53,
            &SpawnSpecV2 {
                name: "eph2".into(),
                is_async: true,
                mode: 0,
                triggers: Vec::new(),
                deps: Vec::new(),
                outs: Vec::new(),
                windows: Vec::new(),
                patterns: Vec::new(),
                declared_send_targets: Vec::new(),
                family_kind: String::new(),
                family_handle: 0,
            },
        );
        ow.write_emit(53, 4, &SpEv(3535));
        ow.write_actor_turn_done(1, true);
        ow.write_reply(0, STATUS_OK, &2u64);
        ow.finish().to_vec()
    };
    let wt_call3 = {
        let mut ow = OutboxWriter::new();
        let _ = ow.write_publish(1, 3, false, &SpSt(99));
        ow.write_emit(1, 4, &SpEv(99));
        ow.write_actor_turn_done(1, true);
        ow.write_reply(0, STATUS_OK, &99u64);
        ow.finish().to_vec()
    };

    let wt_decl = concat!(
        "{\"module\":\"sp-mod\"}\n",
        "{\"export\":\"sp-mod/Cmd@1\",\"shape\":\"request\"}\n",
        "{\"export\":\"sp-mod/St@1\",\"shape\":\"state\",\"open\":true}\n",
        "{\"export\":\"sp-mod/Ev@1\",\"shape\":\"event\",\"open\":true}\n",
    );
    let wt_wasm = build_wt_wasm(wt_decl, &[wt_init, wt_call1, wt_call2, wt_call3]);
    let env = TestHostEnv::new(16 << 20, true);
    let wt_sink_rx = Arc::new(AtomicU64::new(0));
    let wt_ev_rx = Arc::new(AtomicU64::new(0));
    let (h_wtobs, wt_face) = env
        .app
        .add(
            SpObs {
                sink_rx: wt_sink_rx,
                ev_rx: wt_ev_rx.clone(),
            },
            "sp-wt-obs",
        )
        .expect("wt obs");
    let m_wt = env
        .host
        .load(&wt_wasm, &env.engine, &env.arr, load_opts("sp-mod"))
        .expect("wt load");
    let wst = wait_real_status(&m_wt.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(10));
    assert!(matches!(wst, ModStatus::Running), "wt got {wst:?}");
    assert_eq!(wt_face.st.get().expect("wt st"), Some(SpSt(1)));

    let wr1 = env.app.block_on(wt_face.cmd.ask(SpCmd(1))).expect("block 1");
    assert!(matches!(wr1, Err(CallError::Refused(ref rf)) if rf.reason == RefusalReason::NotOwner));
    assert_eq!(wt_face.st.get().expect("wt st after call 1"), Some(SpSt(1)));

    let wr2 = env.app.block_on(wt_face.cmd.ask(SpCmd(2))).expect("block 2");
    assert!(matches!(wr2, Err(CallError::Decode(_))));
    assert_eq!(wt_face.st.get().expect("wt st after call 2"), Some(SpSt(1)));
    assert_eq!(wt_ev_rx.load(Ordering::Relaxed), 0);

    let wr3 = env.app.block_on(wt_face.cmd.ask(SpCmd(3))).expect("block 3");
    assert_eq!(wr3, Ok(99));
    let deadline = Instant::now() + Duration::from_secs(10);
    while wt_ev_rx.load(Ordering::Relaxed) < 1 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(wt_face.st.get().expect("wt st after call 3"), Some(SpSt(99)));
    assert_eq!(wt_ev_rx.load(Ordering::Relaxed), 1);

    h_wtobs.remove();
    let host_u = env.host.clone();
    let m_u = m_wt.m.clone();
    let _ = env
        .app
        .block_on(async move { host_u.unload_graceful_async(&m_u, Duration::from_secs(10)).await });
}
