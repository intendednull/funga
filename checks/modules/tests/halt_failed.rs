//! Calling `funga_stroma::halt_failed` inside a module immediately drains queued request waiters
//! with the failure reason, closes the mailbox to late pushes, and revives cleanly on restart.
use funga_stroma::v2_wire::{
    OPEN_FLAG_DECLARE, OPEN_FLAG_OPTIONAL, OpenSlotOp, OutboxWriter, SHAPE_REQUEST, SpawnSpecV2, TriggerSpecV2,
};
use funga_stroma::{CallError, Codec, In, Key, Kind, Message, Plugin, Reply, Runtime, Setup, SetupError, To};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::decl::{DECL_SECTION_V2, append_custom_section};
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{Host, LoadOpts, ModShared, ModStatus};
use funga_stroma_host::perm::{Dir, UserOnlyPolicy};
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Host-served request the module awaits so it stays busy while another request queues behind it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "halt_failed/HoldGate@1", key = (), reply = u64)]
struct HoldGate(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/Boot@1", key = (), reply = ())]
struct Boot;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/Cmd@1", key = (), reply = u64)]
struct Cmd(u64);

fn load_opts(name: &str) -> LoadOpts {
    LoadOpts {
        name: Some(name.into()),
        ..Default::default()
    }
}

fn wait_mod_real(host: &Host, m: &Arc<ModShared>, pred: impl Fn(&ModStatus) -> bool, timeout: Duration) -> ModStatus {
    let dl = Instant::now() + timeout;
    loop {
        let st = host.status(m);
        if pred(&st) || Instant::now() >= dl {
            return st;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn wait_mod_stepped(
    rt: &Runtime,
    host: &Host,
    m: &Arc<ModShared>,
    pred: impl Fn(&ModStatus) -> bool,
    max_rounds: usize,
) -> ModStatus {
    for _ in 0..max_rounds {
        let _ = rt.run_until_settled(4_000);
        let st = host.status(m);
        if pred(&st) {
            return st;
        }
        let _ = rt.advance_by(Duration::from_millis(2), 4_000);
    }
    host.status(m)
}

struct ModMsgImporter<M>(std::marker::PhantomData<fn() -> M>);
impl<M: funga_stroma::RequestKind + Codec> Plugin for ModMsgImporter<M>
where
    M::Key: Default,
    M::Reply: Codec,
{
    type Face = To<M>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<M>, SetupError> {
        let inst = key.as_str().expect("instance key str");
        Ok(s.import_message_from::<M>(inst, M::Key::default()))
    }
}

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

fn put_sleb(out: &mut Vec<u8>, mut v: i64) {
    loop {
        let mut b = (v & 0x7f) as u8;
        v >>= 7;
        let done = (v == 0 && (b & 0x40) == 0) || (v == -1 && (b & 0x40) != 0);
        if !done {
            b |= 0x80;
        }
        out.push(b);
        if done {
            break;
        }
    }
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    put_uleb(out, s.len() as u64);
    out.extend_from_slice(s.as_bytes());
}

fn put_section(out: &mut Vec<u8>, id: u8, body: &[u8]) {
    out.push(id);
    put_uleb(out, body.len() as u64);
    out.extend_from_slice(body);
}

fn put_vec_body(out: &mut Vec<u8>, body: &[u8]) {
    put_uleb(out, body.len() as u64);
    out.extend_from_slice(body);
}

fn build_three_stage_raw_outbox_wasm(
    decl_ndjson: &str,
    init_outbox: &[u8],
    run_outbox: &[u8],
    reply_outbox: &[u8],
) -> Vec<u8> {
    assert!(init_outbox.len() <= 4096 && run_outbox.len() <= 4096 && reply_outbox.len() <= 4096);
    let mut m = b"\0asm\x01\x00\x00\x00".to_vec();

    put_section(
        &mut m,
        1,
        &[
            0x03, 0x60, 0x01, 0x7f, 0x01, 0x7f, 0x60, 0x00, 0x01, 0x7f, 0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7f,
        ],
    );
    put_section(&mut m, 3, &[0x06, 0x00, 0x01, 0x01, 0x01, 0x01, 0x02]);
    put_section(&mut m, 5, &[0x01, 0x00, 0x01]);
    put_section(
        &mut m,
        6,
        &[0x02, 0x7f, 0x01, 0x41, 0x00, 0x0b, 0x7f, 0x01, 0x41, 0x00, 0x0b],
    );

    let mut exp = Vec::new();
    put_uleb(&mut exp, 7);
    put_str(&mut exp, "memory");
    exp.extend_from_slice(&[0x02, 0x00]);
    for (idx, fname) in [
        (0u8, "stroma2_alloc"),
        (1u8, "stroma2_in_ptr"),
        (2u8, "stroma2_out_ptr"),
        (3u8, "stroma2_panic_ptr"),
        (4u8, "stroma2_panic_len"),
        (5u8, "stroma2_enter"),
    ] {
        put_str(&mut exp, fname);
        exp.extend_from_slice(&[0x00, idx]);
    }
    put_section(&mut m, 7, &exp);

    let out_ptr_body = [0x00u8, 0x23, 0x01, 0x0b];
    // entry 0 (`Init`) -> ptr 0, len init_outbox.len()
    // entry 1 (`RunActor`) -> ptr 4096, len run_outbox.len()
    // entry 2 (`DeliverReplies`) -> ptr 8192, len reply_outbox.len()
    // entry >= 3 (`Stop`) -> ptr 0, len 0
    let mut enter_body = vec![0x00];
    enter_body.extend_from_slice(&[0x23, 0x00, 0x45, 0x04, 0x7f]);
    enter_body.extend_from_slice(&[0x41, 0x01, 0x24, 0x00]);
    enter_body.extend_from_slice(&[0x41, 0x00, 0x24, 0x01]);
    enter_body.push(0x41);
    put_sleb(&mut enter_body, init_outbox.len() as i64);
    enter_body.push(0x05);
    enter_body.extend_from_slice(&[0x23, 0x00, 0x41, 0x01, 0x46, 0x04, 0x7f]);
    enter_body.extend_from_slice(&[0x41, 0x02, 0x24, 0x00]);
    enter_body.push(0x41);
    put_sleb(&mut enter_body, 4096);
    enter_body.extend_from_slice(&[0x24, 0x01]);
    enter_body.push(0x41);
    put_sleb(&mut enter_body, run_outbox.len() as i64);
    enter_body.push(0x05);
    enter_body.extend_from_slice(&[0x23, 0x00, 0x41, 0x02, 0x46, 0x04, 0x7f]);
    enter_body.extend_from_slice(&[0x41, 0x03, 0x24, 0x00]);
    enter_body.push(0x41);
    put_sleb(&mut enter_body, 8192);
    enter_body.extend_from_slice(&[0x24, 0x01]);
    enter_body.push(0x41);
    put_sleb(&mut enter_body, reply_outbox.len() as i64);
    enter_body.push(0x05);
    enter_body.extend_from_slice(&[0x41, 0x00, 0x24, 0x01, 0x41, 0x00]);
    enter_body.push(0x0b);
    enter_body.push(0x0b);
    enter_body.push(0x0b);
    enter_body.push(0x0b);

    let mut code = Vec::new();
    put_uleb(&mut code, 6);
    let mut alloc_body = vec![0x00, 0x41];
    put_sleb(&mut alloc_body, 24576);
    alloc_body.push(0x0b);
    put_vec_body(&mut code, &alloc_body);
    put_vec_body(&mut code, &alloc_body);
    put_vec_body(&mut code, &out_ptr_body);
    put_vec_body(&mut code, &[0x00, 0x41, 0x00, 0x0b]);
    put_vec_body(&mut code, &[0x00, 0x41, 0x00, 0x0b]);
    put_vec_body(&mut code, &enter_body);
    put_section(&mut m, 10, &code);

    let mut data = Vec::new();
    put_uleb(&mut data, 3);
    for (offset, bytes) in [(0i64, init_outbox), (4096i64, run_outbox), (8192i64, reply_outbox)] {
        data.extend_from_slice(&[0x00, 0x41]);
        put_sleb(&mut data, offset);
        data.push(0x0b);
        put_uleb(&mut data, bytes.len() as u64);
        data.extend_from_slice(bytes);
    }
    put_section(&mut m, 11, &data);

    append_custom_section(&m, DECL_SECTION_V2, decl_ndjson.as_bytes())
}

#[test]
fn halt_failed_drains_queued_request_waiters_immediately() {
    for stepped in [true, false] {
        let rt = if stepped {
            Runtime::stepped(844)
        } else {
            Runtime::builder()
                .native_workers(2)
                .module_workers(2)
                .main_external(false)
                .build()
        };
        let (h_core, core) = rt
            .add(
                CorePlugins::default().with_seeded_random(844).memory_budget(64 << 20),
                (),
            )
            .expect("CorePlugins");
        let host = core.loader.as_ref().expect("loader").host.clone();
        host.grants().set_policy(Arc::new(UserOnlyPolicy));

        let gate_entered = Arc::new(AtomicU64::new(0));
        let gate_release = funga_stroma_core::notify::Notify::new();
        struct GatePlugin {
            entered: Arc<AtomicU64>,
            release: Arc<funga_stroma_core::notify::Notify>,
        }
        impl Plugin for GatePlugin {
            type Face = To<HoldGate>;
            fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                let g = s.message::<HoldGate>(());
                let ent = self.entered.clone();
                let rel = self.release.clone();
                s.actor(
                    move |m: In<HoldGate>| {
                        let v = m.0;
                        let ent = ent.clone();
                        let rel = rel.clone();
                        async move {
                            let mut l = rel.listener();
                            ent.fetch_add(1, Ordering::SeqCst);
                            l.changed().await;
                            Reply(v + 1)
                        }
                    },
                    g,
                );
                s.export(HoldGate::NAME, g);
                Ok(g)
            }
        }
        let (h_gate, _gate_to) = rt
            .add(
                GatePlugin {
                    entered: gate_entered.clone(),
                    release: gate_release.clone(),
                },
                "hold-gate",
            )
            .expect("GatePlugin");

        let mod_name = "halt-mod";
        let boot_kind = format!("{mod_name}/Boot@1");
        let cmd_kind = format!("{mod_name}/Cmd@1");
        let decl = format!(
            "{{\"format\":2,\"module\":\"{mod_name}\",\"version\":\"0.1.0\"}}\n\
             {{\"export\":\"{boot_kind}\",\"shape\":\"request\",\"key\":\"\",\"open\":true}}\n\
             {{\"export\":\"{cmd_kind}\",\"shape\":\"request\",\"key\":\"\",\"open\":true}}\n\
             {{\"need\":\"{}\",\"shape\":\"request\",\"dir\":\"call\",\"required\":false}}\n",
            HoldGate::NAME
        );

        let mut init_ow = OutboxWriter::new();
        init_ow.write_open_slot(&OpenSlotOp {
            handle: 1,
            kind: &boot_kind,
            shape: SHAPE_REQUEST,
            ns: &[],
            key: &[],
            flags: OPEN_FLAG_DECLARE,
            shape_fp: <Boot as Kind>::KIND_FP,
        });
        init_ow.write_open_slot(&OpenSlotOp {
            handle: 2,
            kind: &cmd_kind,
            shape: SHAPE_REQUEST,
            ns: &[],
            key: &[],
            flags: OPEN_FLAG_DECLARE,
            shape_fp: <Cmd as Kind>::KIND_FP,
        });
        init_ow.write_open_slot(&OpenSlotOp {
            handle: 3,
            kind: HoldGate::NAME,
            shape: SHAPE_REQUEST,
            ns: &[],
            key: &[],
            flags: OPEN_FLAG_OPTIONAL,
            shape_fp: <HoldGate as Kind>::KIND_FP,
        });
        init_ow.write_record_export(&boot_kind, &boot_kind, "request", 1);
        init_ow.write_record_export(&cmd_kind, &cmd_kind, "request", 2);
        init_ow.write_spawn_actor(
            1,
            &SpawnSpecV2 {
                name: "halt-group".into(),
                is_async: true,
                mode: funga_stroma::decl::SPAWN_MODE_GROUP,
                triggers: vec![
                    TriggerSpecV2 {
                        kind: boot_kind.clone(),
                        shape: "request".into(),
                        handle: 1,
                        is_batch: false,
                        member_idx: 0,
                        optional: false,
                        key_bytes: Vec::new(),
                        fp: 0,
                    },
                    TriggerSpecV2 {
                        kind: cmd_kind.clone(),
                        shape: "request".into(),
                        handle: 2,
                        is_batch: false,
                        member_idx: 1,
                        optional: false,
                        key_bytes: Vec::new(),
                        fp: 0,
                    },
                ],
                deps: Vec::new(),
                outs: Vec::new(),
                windows: Vec::new(),
                patterns: Vec::new(),
                declared_send_targets: Vec::new(),
                family_kind: String::new(),
                family_handle: 0,
            },
        );

        // First actor run (`Boot`): suspend awaiting `HoldGate(41)`.
        let mut run_ow = OutboxWriter::new();
        run_ow.write_call(1, 1, 3, None, &HoldGate(41).to_bytes());

        // Reply entry when `HoldGate` completes: call `halt_failed`.
        let halt_reason = "corrupt stored identity";
        let mut reply_ow = OutboxWriter::new();
        reply_ow.write_halt_failed(halt_reason);
        reply_ow.write_actor_turn_done(1, false);

        let raw_wasm = build_three_stage_raw_outbox_wasm(&decl, init_ow.finish(), run_ow.finish(), reply_ow.finish());
        host.grants().grant(mod_name, &boot_kind, Dir::Serve, None, "test");
        host.grants().grant(mod_name, &cmd_kind, Dir::Serve, None, "test");
        host.grants().grant(mod_name, HoldGate::NAME, Dir::Call, None, "test");

        let eng = wt_engine(WtConfig::for_runtime(&rt)).expect("wt_engine");
        let arr = Arrangement::for_runtime(&rt);
        let loaded = host.load(&raw_wasm, &eng, &arr, load_opts(mod_name)).expect("load");
        if stepped {
            assert_eq!(
                wait_mod_stepped(&rt, &host, &loaded.m, |s| matches!(s, ModStatus::Running), 30),
                ModStatus::Running
            );
        } else {
            assert_eq!(
                wait_mod_real(
                    &host,
                    &loaded.m,
                    |s| matches!(s, ModStatus::Running),
                    Duration::from_secs(10),
                ),
                ModStatus::Running
            );
        }

        let (h_boot, boot_to) = rt
            .add(ModMsgImporter::<Boot>(std::marker::PhantomData), mod_name)
            .expect("boot_to");
        let (h_cmd, cmd_to) = rt
            .add(ModMsgImporter::<Cmd>(std::marker::PhantomData), mod_name)
            .expect("cmd_to");

        // 1. Trigger `Boot` so actor 1 suspends inside `HoldGate` (`busy == true`).
        boot_to.try_send(Boot).expect("tell Boot");
        if stepped {
            let _ = rt.run_until_settled(4_000);
            assert_eq!(gate_entered.load(Ordering::SeqCst), 1);
        } else {
            let dl = Instant::now() + Duration::from_secs(10);
            while gate_entered.load(Ordering::SeqCst) == 0 {
                assert!(Instant::now() < dl, "timed out waiting for Boot to enter gate");
                std::thread::sleep(Duration::from_millis(2));
            }
        }

        // 2. Enqueue `To::ask_timeout(..., 10s)` on `Cmd` while actor 1 is suspended so it sits in the slot queue.
        let (res_tx, res_rx) = std::sync::mpsc::channel();
        let cmd_bg = cmd_to;
        rt.spawn_background("queued-ask", async move {
            let r = cmd_bg.ask_timeout(Cmd(7), Duration::from_secs(10)).await;
            let _ = res_tx.send(r);
        });
        let cmd_req_erased = funga_stroma_host::native::req(rt.host_system(), &cmd_kind, &[]).expect("Cmd ErasedReq");
        if stepped {
            let _ = rt.run_until_settled(4_000);
            assert_eq!(cmd_req_erased.depth(), 1);
        } else {
            let dl_q = Instant::now() + Duration::from_secs(10);
            while cmd_req_erased.depth() == 0 {
                assert!(Instant::now() < dl_q, "timed out waiting for Cmd(7) to queue");
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        assert!(
            res_rx.try_recv().is_err(),
            "queued ask must still be waiting while module is Running and busy"
        );

        // 3. Release `HoldGate` -> module resumes and calls `OP_HALT_FAILED`.
        //    The queued `Cmd(7)` must wake immediately with `Err(CallError::Failed(halt_reason))`.
        let t_release = Instant::now();
        gate_release.notify();
        if stepped {
            let _ = rt.run_until_settled(4_000);
        }
        let queued_res = res_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("queued To::ask hung after halt_failed instead of waking immediately");
        let wake_elapsed = t_release.elapsed();
        match queued_res {
            Err(CallError::Failed(ref msg)) if msg.contains(halt_reason) => {}
            other => panic!("expected Err(CallError::Failed({halt_reason:?})), got {other:?} (stepped={stepped})"),
        }
        assert!(
            wake_elapsed < Duration::from_secs(5),
            "queued To::ask took too long to wake after halt_failed: {wake_elapsed:?}"
        );
        if stepped {
            assert!(matches!(host.status(&loaded.m), ModStatus::Failed(_)));
        } else {
            let st = wait_mod_real(
                &host,
                &loaded.m,
                |s| matches!(s, ModStatus::Failed(_)),
                Duration::from_secs(10),
            );
            assert!(matches!(st, ModStatus::Failed(_)), "expected Failed, got {st:?}");
        }

        // 4. A late push straight to the mailbox after the drain fails at once: a failed slot's mailbox is closed.
        let late = cmd_req_erased
            .send(&Cmd(8).to_bytes(), 0, true, None, None, rt.host_system().rt.now(), 0)
            .map(|r| r.is_some());
        match late {
            Err(CallError::Failed(ref msg)) if msg.contains(halt_reason) => {}
            other => {
                panic!("a push after the drain was accepted by a failed slot's mailbox: {other:?} (stepped={stepped})")
            }
        }
        assert_eq!(cmd_req_erased.depth(), 0, "nothing may wait in a failed slot's mailbox");

        // 5. A restart revives the slot so its mailbox accepts messages again.
        host.restart(&loaded.m, "revive");
        if stepped {
            assert_eq!(
                wait_mod_stepped(&rt, &host, &loaded.m, |s| matches!(s, ModStatus::Running), 30),
                ModStatus::Running
            );
        } else {
            assert_eq!(
                wait_mod_real(
                    &host,
                    &loaded.m,
                    |s| matches!(s, ModStatus::Running),
                    Duration::from_secs(30),
                ),
                ModStatus::Running
            );
        }
        let revived = cmd_req_erased
            .send(&Cmd(9).to_bytes(), 0, false, None, None, rt.host_system().rt.now(), 0)
            .map(|r| r.is_some());
        assert!(
            matches!(revived, Ok(false)),
            "a restarted slot's mailbox must take messages again: {revived:?} (stepped={stepped})"
        );

        let _ = host.unload(&loaded.m, Duration::from_secs(5));
        rt.remove(h_cmd);
        rt.remove(h_boot);
        rt.remove(h_gate);
        rt.remove(h_core);
        if !stepped {
            rt.shutdown();
        }
    }
}
