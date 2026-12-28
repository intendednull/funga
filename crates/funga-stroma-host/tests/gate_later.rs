//! What a module still gets when its permission ends or it was read too often, and what the host keeps for it: nothing more.
use funga_stroma::decl::{SPAWN_MODE_MULTI_WATCH, SPAWN_MODE_SINGLE};
use funga_stroma::v2_wire::{
    AsyncReply, Entry, EntryBody, FAM_FLAG_OPTIONAL, FAM_FLAG_WRITABLE, FamilyReadReplyBody, OP_ACTOR_TURN_DONE,
    OP_PUBLISH, OPEN_FLAG_DECLARE, OPEN_FLAG_OPTIONAL, OpenSlotOp, OutSpecV2, OutboxWriter, REPLY_STATUS_CALL_ERR,
    RegisterWindowOp, SHAPE_EVENT, SHAPE_REQUEST, SHAPE_STATE, SlotUpdate, SpawnSpecV2, TriggerSpecV2,
    WINDOW_MODE_AROUND, WINDOW_MODE_TAIL,
};
use funga_stroma::{
    CallError, Codec, In, Key, Message, Plugin, RefusalReason, Reply, Runtime, Setup, SetupError, State,
};
use funga_stroma_core::Key as CoreKey;
use funga_stroma_core::erased::ErasedReq;
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_core::system::MANAGED_FAMILY_NS_TAG;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::decl::{
    WasmGateLimits, append_custom_section, build_permission_prompt, read_v2_module_untrusted,
};
use funga_stroma_host::manager::{Arrangement, StagedModule};
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::native;
use funga_stroma_host::perm::{Dir, RateLimit, UserOnlyPolicy};
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use std::sync::Arc;
use std::time::Duration;

fn send_oneway(r: &Arc<dyn ErasedReq>, sys: &funga_stroma_core::System, msg: &[u8]) {
    let _ = r.send(msg, 0, false, None, None, sys.rt.now(), 0);
}

fn swap_on_rt(
    rt: &Runtime,
    host: &funga_stroma_host::module::Host,
    m: &Arc<funga_stroma_host::module::ModShared>,
    staged: StagedModule,
) {
    let h = host.clone();
    let m = m.clone();
    rt.block_on(async move { h.swap_staged_async(&m, staged).await })
        .expect("block_on swap")
        .expect("swap ok");
}

fn wasm_echo_entries(decl_jsonl: &str, init_outbox: &[u8], echo_handle: u32) -> Vec<u8> {
    let hex = hex_wat(init_outbox);
    let init_len = init_outbox.len();
    let wat = format!(
        r#"(module
            (memory (export "memory") 8)
            (data (i32.const 0) "{hex}")
            (global $calls (mut i32) (i32.const 0))
            (global $out_ptr (mut i32) (i32.const 0))
            (func (export "stroma2_alloc") (param i32) (result i32) (i32.const 16384))
            (func (export "stroma2_in_ptr") (result i32) (i32.const 16384))
            (func (export "stroma2_out_ptr") (result i32) (global.get $out_ptr))
            (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_panic_len") (result i32) (i32.const 0))
            (func (export "stroma2_enter") (param $in_ptr i32) (param $in_len i32) (result i32)
                (local $n i32)
                (local $base i32)
                (local $i i32)
                (local $tail i32)
                (local.set $n (global.get $calls))
                (global.set $calls (i32.add (local.get $n) (i32.const 1)))
                (if (i32.eqz (local.get $n))
                    (then
                        (global.set $out_ptr (i32.const 0))
                        (return (i32.const {init_len}))
                    )
                )
                (local.set $base (i32.const 131072))
                (global.set $out_ptr (local.get $base))
                (i32.store (local.get $base) (i32.const 0x324F5453))
                (i32.store (i32.add (local.get $base) (i32.const 4)) (i32.const 2))
                (i32.store8 (i32.add (local.get $base) (i32.const 8)) (i32.const {OP_PUBLISH}))
                (i32.store (i32.add (local.get $base) (i32.const 9)) (i32.const 1))
                (i32.store (i32.add (local.get $base) (i32.const 13)) (i32.const {echo_handle}))
                (i32.store8 (i32.add (local.get $base) (i32.const 17)) (i32.const 0))
                (i32.store (i32.add (local.get $base) (i32.const 18)) (local.get $in_len))
                (local.set $i (i32.const 0))
                (block $done
                    (loop $copy
                        (br_if $done (i32.ge_u (local.get $i) (local.get $in_len)))
                        (i32.store8
                            (i32.add (i32.add (local.get $base) (i32.const 22)) (local.get $i))
                            (i32.load8_u (i32.add (local.get $in_ptr) (local.get $i)))
                        )
                        (local.set $i (i32.add (local.get $i) (i32.const 1)))
                        (br $copy)
                    )
                )
                (local.set $tail (i32.add (i32.add (local.get $base) (i32.const 22)) (local.get $in_len)))
                (i32.store8 (local.get $tail) (i32.const {OP_ACTOR_TURN_DONE}))
                (i32.store (i32.add (local.get $tail) (i32.const 1)) (i32.const 1))
                (i32.store8 (i32.add (local.get $tail) (i32.const 5)) (i32.const 1))
                (i32.add (i32.const 28) (local.get $in_len))
            )
        )"#
    );
    append_custom_section(
        &wat::parse_str(&wat).expect("wat"),
        "stroma-decl",
        decl_jsonl.as_bytes(),
    )
}

fn hex_wat(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("\\{b:02x}")).collect()
}

fn minimal_v2_wasm(decl_jsonl: &str, body_wat: &str, extra_wat: &str) -> Vec<u8> {
    let wat = format!(
        r#"(module
            (memory (export "memory") 4)
            {extra_wat}
            (global $bump (mut i32) (i32.const 16384))
            (func (export "stroma2_alloc") (param i32) (result i32)
                (local $p i32)
                (local.set $p (global.get $bump))
                (global.set $bump (i32.add (local.get $p) (local.get 0)))
                (local.get $p)
            )
            (func (export "stroma2_in_ptr") (result i32) (i32.const 16384))
            (func (export "stroma2_enter") (param i32 i32) (result i32)
                {body_wat}
            )
            (func (export "stroma2_out_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_panic_len") (result i32) (i32.const 0))
        )"#
    );
    let raw = wat::parse_str(&wat).expect("valid wat");
    append_custom_section(&raw, "stroma-decl", decl_jsonl.as_bytes())
}

/// Build a WASM module that emits `steps[call_idx]` for each entry call, returning empty outbox
/// once `steps` is exhausted (or repeating the last step if `repeat_last` is true).
fn wasm_scripted_steps(decl_jsonl: &str, steps: &[Vec<u8>], repeat_last: bool) -> Vec<u8> {
    let mut data_segments = String::new();
    let mut branches = String::new();
    let mut offset = 0usize;
    for (idx, step) in steps.iter().enumerate() {
        let len = step.len();
        data_segments.push_str(&format!("(data (i32.const {offset}) \"{}\")\n", hex_wat(step)));
        branches.push_str(&format!(
            r#"(if (i32.eq (local.get $n) (i32.const {idx}))
                (then
                    (global.set $out_ptr (i32.const {offset}))
                    (return (i32.const {len}))
                )
            )"#
        ));
        offset = (offset + len + 15) & !15;
    }
    let last_branch = if repeat_last && !steps.is_empty() {
        let last_len = steps.last().expect("non-empty").len();
        let last_off = offset - ((last_len + 15) & !15);
        format!("(global.set $out_ptr (i32.const {last_off}))\n(return (i32.const {last_len}))")
    } else {
        "(return (i32.const 0))".to_string()
    };
    let in_base = ((offset + 4096) & !4095).max(16384);
    let pages = ((in_base + 131072) / 65536).max(4);
    let wat = format!(
        r#"(module
            (memory (export "memory") {pages})
            {data_segments}
            (global $calls (mut i32) (i32.const 0))
            (global $out_ptr (mut i32) (i32.const 0))
            (func (export "stroma2_alloc") (param i32) (result i32) (i32.const {in_base}))
            (func (export "stroma2_in_ptr") (result i32) (i32.const {in_base}))
            (func (export "stroma2_out_ptr") (result i32) (global.get $out_ptr))
            (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_panic_len") (result i32) (i32.const 0))
            (func (export "stroma2_enter") (param i32 i32) (result i32)
                (local $n i32)
                (local.set $n (global.get $calls))
                (global.set $calls (i32.add (local.get $n) (i32.const 1)))
                {branches}
                {last_branch}
            )
        )"#
    );
    let raw = wat::parse_str(&wat).expect("valid wat");
    append_custom_section(&raw, "stroma-decl", decl_jsonl.as_bytes())
}

/// Build a WASM module that emits `init_outbox` on call 0, then on call 1 emits `step1_outbox`,
/// and on every subsequent call echoes the raw `Entry` bytes into `OP_PUBLISH(actor_id=1, handle=echo_handle)`
/// followed by `OP_ACTOR_TURN_DONE(actor_id=1, committed=true)`.
fn wasm_init_step1_then_echo(decl_jsonl: &str, init_outbox: &[u8], step1_outbox: &[u8], echo_handle: u32) -> Vec<u8> {
    let init_hex = hex_wat(init_outbox);
    let step1_hex = hex_wat(step1_outbox);
    let init_len = init_outbox.len();
    let step1_len = step1_outbox.len();
    let step1_off = (init_len + 63) & !63;
    let in_base = ((step1_off + step1_len + 4096) & !4095).max(16384);
    let out_base = in_base + 131072;
    let pages = ((out_base + 131072) / 65536).max(8);
    let wat = format!(
        r#"(module
            (memory (export "memory") {pages})
            (data (i32.const 0) "{init_hex}")
            (data (i32.const {step1_off}) "{step1_hex}")
            (global $calls (mut i32) (i32.const 0))
            (global $out_ptr (mut i32) (i32.const 0))
            (func (export "stroma2_alloc") (param i32) (result i32) (i32.const {in_base}))
            (func (export "stroma2_in_ptr") (result i32) (i32.const {in_base}))
            (func (export "stroma2_out_ptr") (result i32) (global.get $out_ptr))
            (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_panic_len") (result i32) (i32.const 0))
            (func (export "stroma2_enter") (param $in_ptr i32) (param $in_len i32) (result i32)
                (local $n i32)
                (local $base i32)
                (local $i i32)
                (local $tail i32)
                (local.set $n (global.get $calls))
                (global.set $calls (i32.add (local.get $n) (i32.const 1)))
                (if (i32.eqz (local.get $n))
                    (then
                        (global.set $out_ptr (i32.const 0))
                        (return (i32.const {init_len}))
                    )
                )
                (if (i32.eq (local.get $n) (i32.const 1))
                    (then
                        (global.set $out_ptr (i32.const {step1_off}))
                        (return (i32.const {step1_len}))
                    )
                )
                (local.set $base (i32.const {out_base}))
                (global.set $out_ptr (local.get $base))
                (i32.store (local.get $base) (i32.const 0x324F5453))
                (i32.store (i32.add (local.get $base) (i32.const 4)) (i32.const 2))
                (i32.store8 (i32.add (local.get $base) (i32.const 8)) (i32.const {OP_PUBLISH}))
                (i32.store (i32.add (local.get $base) (i32.const 9)) (i32.const 1))
                (i32.store (i32.add (local.get $base) (i32.const 13)) (i32.const {echo_handle}))
                (i32.store8 (i32.add (local.get $base) (i32.const 17)) (i32.const 0))
                (i32.store (i32.add (local.get $base) (i32.const 18)) (local.get $in_len))
                (local.set $i (i32.const 0))
                (block $done
                    (loop $copy
                        (br_if $done (i32.ge_u (local.get $i) (local.get $in_len)))
                        (i32.store8
                            (i32.add (i32.add (local.get $base) (i32.const 22)) (local.get $i))
                            (i32.load8_u (i32.add (local.get $in_ptr) (local.get $i)))
                        )
                        (local.set $i (i32.add (local.get $i) (i32.const 1)))
                        (br $copy)
                    )
                )
                (local.set $tail (i32.add (i32.add (local.get $base) (i32.const 22)) (local.get $in_len)))
                (i32.store8 (local.get $tail) (i32.const {OP_ACTOR_TURN_DONE}))
                (i32.store (i32.add (local.get $tail) (i32.const 1)) (i32.const 1))
                (i32.store8 (i32.add (local.get $tail) (i32.const 5)) (i32.const 1))
                (i32.add (i32.const 28) (local.get $in_len))
            )
        )"#
    );
    let raw = wat::parse_str(&wat).expect("valid wat");
    append_custom_section(&raw, "stroma-decl", decl_jsonl.as_bytes())
}

fn hex_str(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "shared/Secret@1", key = ())]
struct SharedSecret(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "other/Slow@1", key = (), reply = u64)]
struct SlowReq(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "driver/SetSecret@1", key = ())]
struct SetSecret(u64);

async fn on_slow_req(m: In<SlowReq>) -> Reply<u64> {
    let _ = funga_stroma::sleep(Duration::from_secs(1)).await;
    Reply(m.0)
}

struct SlowPlugin;
impl Plugin for SlowPlugin {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        let slow = s.message::<SlowReq>(());
        s.actor(on_slow_req, slow);
        Ok(())
    }
}

struct SecretPlugin;
impl Plugin for SecretPlugin {
    type Face = funga_stroma::To<SetSecret>;
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let sec = s.state_with((), SharedSecret(1));
        s.export("shared/Secret@1", sec);
        let cmd = s.message::<SetSecret>(());
        s.group(sec).on(cmd, |m: In<SetSecret>, v: &mut SharedSecret| {
            v.0 = m.0;
        });
        Ok(cmd)
    }
}

fn spawn_single_event_actor(name: &str, kind: &str, handle: u32, outs: Vec<OutSpecV2>) -> SpawnSpecV2 {
    SpawnSpecV2 {
        name: name.into(),
        is_async: false,
        mode: SPAWN_MODE_SINGLE,
        triggers: vec![TriggerSpecV2 {
            kind: kind.into(),
            shape: "event".into(),
            handle,
            is_batch: false,
            member_idx: 0,
            optional: false,
            key_bytes: Vec::new(),
            fp: 0,
        }],
        deps: Vec::new(),
        outs,
        windows: Vec::new(),
        patterns: Vec::new(),
        declared_send_targets: Vec::new(),
        family_kind: String::new(),
        family_handle: 0,
    }
}

fn spawn_single_req_actor(name: &str, kind: &str, handle: u32, is_async: bool, outs: Vec<OutSpecV2>) -> SpawnSpecV2 {
    SpawnSpecV2 {
        name: name.into(),
        is_async,
        mode: SPAWN_MODE_SINGLE,
        triggers: vec![TriggerSpecV2 {
            kind: kind.into(),
            shape: "request".into(),
            handle,
            is_batch: false,
            member_idx: 0,
            optional: false,
            key_bytes: Vec::new(),
            fp: 0,
        }],
        deps: Vec::new(),
        outs,
        windows: Vec::new(),
        patterns: Vec::new(),
        declared_send_targets: Vec::new(),
        family_kind: String::new(),
        family_handle: 0,
    }
}

#[test]
fn a_state_written_before_an_await_takes_the_permission_at_the_end() {
    let rt = Runtime::stepped(9201);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let _ = rt.add(SlowPlugin, "slow").expect("slow");
    let host = core.loader.expect("loader").host;
    let sys = rt.host_system().clone();
    host.grants().set_policy(Arc::new(UserOnlyPolicy));
    host.refuse_open_exports();

    host.grants().grant("m", "shared/Out@1", Dir::Publish, None, "test");
    host.grants().grant("m", "other/Slow@1", Dir::Call, None, "test");

    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    // Init: open m/Go@1 (h=1), shared/Out@1 (h=2, declared), other/Slow@1 (h=3), spawn async actor 1.
    let mut init = OutboxWriter::new();
    init.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "m/Go@1",
        shape: SHAPE_REQUEST,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    init.write_open_slot(&OpenSlotOp {
        handle: 2,
        kind: "shared/Out@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    init.write_open_slot(&OpenSlotOp {
        handle: 3,
        kind: "other/Slow@1",
        shape: SHAPE_REQUEST,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_OPTIONAL,
        shape_fp: 0,
    });
    init.write_spawn_actor(
        1,
        &spawn_single_req_actor(
            "doer",
            "m/Go@1",
            1,
            true,
            vec![OutSpecV2 {
                kind: "shared/Out@1".into(),
                shape: "state".into(),
                handle: 2,
                produces: true,
            }],
        ),
    );

    // Step 1 (on m/Go@1): stage Publish(h=2, 999), drop handle 2, then suspend on Call(h=3).
    let mut step1 = OutboxWriter::new();
    step1.write_publish(1, 2, false, &999u64);
    step1.write_drop_handle(2);
    step1.write_call(1, 7, 3, None, &42u64.to_bytes());

    // Step 2 (on DeliverReplies): commit the staged turn.
    let mut step2 = OutboxWriter::new();
    step2.write_actor_turn_done(1, true);

    let decl = concat!(
        r#"{"module":"m","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"m/Go@1","shape":"request"}"#,
        "\n",
        r#"{"export":"shared/Out@1","shape":"state"}"#,
        "\n",
        r#"{"need":"other/Slow@1","shape":"request","dir":"call","required":false}"#
    );
    let wasm = wasm_scripted_steps(
        decl,
        &[init.finish().to_vec(), step1.finish().to_vec(), step2.finish().to_vec()],
        false,
    );
    let loaded = host.load(&wasm, &eng, &arr, LoadOpts::untrusted("m")).expect("load");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&loaded.m), ModStatus::Running);
    let shared_slot = native::state(&sys, "shared/Out@1", &[]).expect("shared slot");
    assert!(shared_slot.latest().is_none());

    // Trigger actor 1; it stages the write, drops handle 2, and awaits SlowReq (1s).
    let go = native::req(&sys, "m/Go@1", &[]).expect("go req");
    send_oneway(&go, &sys, &[]);
    let _ = rt.run_until_settled(2_000);
    assert!(
        shared_slot.latest().is_none(),
        "staged write not yet committed before await finishes"
    );

    // Revoke publish on shared/Out@1 before the await resumes and commits.
    assert!(host.grants().revoke("m", "shared/Out@1", Dir::Publish));

    // The answer comes, and the handler ends well. It let go of the handle meanwhile.
    rt.advance_by(Duration::from_secs(2), 5_000);
    assert!(shared_slot.latest().is_none());
    assert_eq!(host.module_facts(&loaded.m).perm_revoked, 1);
}

#[test]
fn a_row_written_before_an_await_takes_the_permission_at_the_end() {
    let rt = Runtime::stepped(9202);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let _ = rt.add(SlowPlugin, "slow").expect("slow");
    let host = core.loader.expect("loader").host;
    let sys = rt.host_system().clone();
    host.grants().set_policy(Arc::new(UserOnlyPolicy));
    host.refuse_open_exports();

    let fam_ns = vec![MANAGED_FAMILY_NS_TAG];
    let fam = sys.family_scoped("shared/Rows@1", &fam_ns);
    let k_target = "victim".to_string().encode_key();

    host.grants().grant("m", "shared/Rows@1", Dir::Publish, None, "test");
    host.grants().grant("m", "other/Slow@1", Dir::Call, None, "test");

    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let mut init = OutboxWriter::new();
    init.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "m/Go@1",
        shape: SHAPE_REQUEST,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    init.write_open_slot(&OpenSlotOp {
        handle: 3,
        kind: "other/Slow@1",
        shape: SHAPE_REQUEST,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_OPTIONAL,
        shape_fp: 0,
    });
    init.write_open_family(1, "shared/Rows@1", &fam_ns, FAM_FLAG_WRITABLE | FAM_FLAG_OPTIONAL, 0);
    init.write_spawn_actor(
        1,
        &spawn_single_req_actor(
            "doer",
            "m/Go@1",
            1,
            true,
            vec![OutSpecV2 {
                kind: "shared/Rows@1".into(),
                shape: "family".into(),
                handle: 1,
                produces: true,
            }],
        ),
    );

    // Step 1: stage FamilyPut(fh=1) on shared/Rows@1, then overwrite fh=1 with own m/Dummy@1, then Call(Slow).
    let mut step1 = OutboxWriter::new();
    step1.write_family_put_raw(1, 1, &k_target, &777u64.to_bytes());
    step1.write_open_family(1, "m/Dummy@1", &fam_ns, FAM_FLAG_WRITABLE, 0);
    step1.write_call(1, 7, 3, None, &42u64.to_bytes());

    let mut step2 = OutboxWriter::new();
    step2.write_actor_turn_done(1, true);

    let decl = concat!(
        r#"{"module":"m","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"m/Go@1","shape":"request"}"#,
        "\n",
        r#"{"export":"m/Dummy@1","shape":"family","key":"*"}"#,
        "\n",
        r#"{"need":"shared/Rows@1","shape":"family","dir":"publish","required":false}"#,
        "\n",
        r#"{"need":"other/Slow@1","shape":"request","dir":"call","required":false}"#
    );
    let wasm = wasm_scripted_steps(
        decl,
        &[init.finish().to_vec(), step1.finish().to_vec(), step2.finish().to_vec()],
        false,
    );
    let loaded = host.load(&wasm, &eng, &arr, LoadOpts::untrusted("m")).expect("load");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&loaded.m), ModStatus::Running);

    let go = native::req(&sys, "m/Go@1", &[]).expect("go req");
    send_oneway(&go, &sys, &[]);
    let _ = rt.run_until_settled(2_000);
    assert!(fam.keys.lock().get(&k_target).is_none());

    // Revoke publish on shared/Rows@1 before await completes.
    assert!(host.grants().revoke("m", "shared/Rows@1", Dir::Publish));

    // The handler ends well. The number of the family's handle leads to another family by now.
    rt.advance_by(Duration::from_secs(2), 5_000);
    assert!(fam.keys.lock().get(&k_target).is_none());
    assert_eq!(host.module_facts(&loaded.m).perm_revoked, 1);
}

#[test]
fn without_the_clock_no_timer_fires_and_no_sleep_ends_well() {
    let rt = Runtime::stepped(9203);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.expect("loader").host;
    let sys = rt.host_system().clone();
    host.grants().set_policy(Arc::new(UserOnlyPolicy));
    host.refuse_open_exports();

    host.grants().grant("m", "core/Now@1", Dir::Service, None, "test");

    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    // Init: open m/Tick@1 (h=1), m/SleepDone@1 (h=2), spawn actor 1 watching m/Tick@1,
    // arm a periodic 1s timer to m/Tick@1, and issue a 2s Sleep(call_id=9).
    let mut init = OutboxWriter::new();
    init.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "m/Tick@1",
        shape: SHAPE_REQUEST,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    init.write_open_slot(&OpenSlotOp {
        handle: 2,
        kind: "m/SleepDone@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    init.write_spawn_actor(
        1,
        &spawn_single_req_actor(
            "ticker",
            "m/Tick@1",
            1,
            true,
            vec![OutSpecV2 {
                kind: "m/SleepDone@1".into(),
                shape: "state".into(),
                handle: 2,
                produces: true,
            }],
        ),
    );
    init.write_spawn_timer(2, true, 1_000, 1, &1u64);
    init.write_sleep(1, 9, 2_000, 0);

    // On each subsequent entry (periodic tick or DeliverReplies for Sleep), echo entry into h=2.
    let init_bytes = init.finish().to_vec();

    let decl = concat!(
        r#"{"module":"m","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"m/Tick@1","shape":"request"}"#,
        "\n",
        r#"{"export":"m/SleepDone@1","shape":"state"}"#,
        "\n",
        r#"{"need":"core/Now@1","shape":"service","dir":"service","required":false}"#
    );
    let wasm = wasm_echo_entries(decl, &init_bytes, 2);
    let loaded = host.load(&wasm, &eng, &arr, LoadOpts::untrusted("m")).expect("load");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&loaded.m), ModStatus::Running);
    assert_eq!(host.module_facts(&loaded.m).timers_fired, 0);

    // Revoke core/Now@1 immediately, before any timer or sleep has fired.
    assert!(host.grants().revoke("m", "core/Now@1", Dir::Service));

    rt.advance_by(Duration::from_secs(5), 20_000);
    assert_eq!(host.status(&loaded.m), ModStatus::Running);
    assert_eq!(host.module_facts(&loaded.m).timers_fired, 0);

    // The one that sleeps hears why it does not go on.
    let raw = native::state(&sys, "m/SleepDone@1", &[])
        .expect("slot")
        .latest()
        .expect("echoed")
        .1;
    let entry = Entry::decode_from(&raw).expect("decode entry");
    let EntryBody::DeliverReplies(told) = entry.body else {
        panic!("expected the end of the sleep, got {:?}", entry.body);
    };
    let [
        AsyncReply::Call {
            call_id: 9,
            status,
            payload,
        },
    ] = &told.replies[..]
    else {
        panic!("expected one reply, got {:?}", told.replies);
    };
    assert_eq!(*status, REPLY_STATUS_CALL_ERR);
    let CallError::Refused(r) = CallError::from_bytes(payload).expect("an error") else {
        panic!("expected a refusal");
    };
    assert_eq!(r.reason, RefusalReason::Revoked);
}

#[test]
fn a_window_does_not_wake_for_a_spec_that_the_module_may_not_read() {
    let rt = Runtime::stepped(9204);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let set_secret = rt.add(SecretPlugin, "sec").expect("secret").1;
    let host = core.loader.expect("loader").host;
    host.grants().set_policy(Arc::new(UserOnlyPolicy));
    host.refuse_open_exports();

    // Grant read on shared/Secret@1 initially so handle 2 can be opened.
    host.grants().grant("m", "shared/Secret@1", Dir::Read, None, "test");

    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let fam_ns = vec![MANAGED_FAMILY_NS_TAG];
    let mut init = OutboxWriter::new();
    // Handle 2: foreign shared/Secret@1 (used as spec_slot_handle on a window over family of its own)
    init.write_open_slot(&OpenSlotOp {
        handle: 2,
        kind: "shared/Secret@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_OPTIONAL,
        shape_fp: 0,
    });
    // Own dummy family fh=1 with one row.
    init.write_open_family(1, "m/Dummy@1", &fam_ns, FAM_FLAG_WRITABLE, 0);
    init.write_family_put_raw(0, 1, &"a".to_string().encode_key(), &1u64.to_bytes());
    // Window 1 uses WINDOW_MODE_AROUND with spec_slot_handle = 2.
    init.write_register_window(&RegisterWindowOp {
        window_id: 1,
        fh: 1,
        kind: "m/Dummy@1",
        mode: WINDOW_MODE_AROUND,
        limit: 4,
        spec_slot_handle: 2,
        optional: false,
        range: Default::default(),
    });
    // Actor 1 watches window 1.
    init.write_spawn_actor(
        1,
        &SpawnSpecV2 {
            name: "watcher".into(),
            is_async: false,
            mode: SPAWN_MODE_MULTI_WATCH,
            triggers: Vec::new(),
            deps: Vec::new(),
            outs: Vec::new(),
            windows: vec![(1, true)],
            patterns: Vec::new(),
            declared_send_targets: Vec::new(),
            family_kind: String::new(),
            family_handle: 0,
        },
    );

    let mut done = OutboxWriter::new();
    done.write_actor_turn_done(1, true);

    let decl = concat!(
        r#"{"module":"m","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"m/Dummy@1","shape":"family","key":"*"}"#,
        "\n",
        r#"{"need":"shared/Secret@1","shape":"state","dir":"read","required":false}"#
    );
    let wasm = wasm_scripted_steps(decl, &[init.finish().to_vec(), done.finish().to_vec()], true);
    let loaded = host.load(&wasm, &eng, &arr, LoadOpts::untrusted("m")).expect("load");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(host.status(&loaded.m), ModStatus::Running);

    // Revoke read on shared/Secret@1 and settle any revocation wakeup.
    assert!(host.grants().revoke("m", "shared/Secret@1", Dir::Read));
    let _ = rt.run_until_settled(5_000);
    let calls_before = host.module_facts(&loaded.m).calls_in;

    for v in 10..13u64 {
        let _ = set_secret.try_send(SetSecret(v));
        let _ = rt.run_until_settled(5_000);
    }
    assert_eq!(host.module_facts(&loaded.m).calls_in, calls_before);
}

#[test]
fn windows_that_wait_have_one_timer_and_it_ends_with_the_module() {
    let rt = Runtime::stepped(9205);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.expect("loader").host;
    let sys = rt.host_system().clone();
    host.grants().set_policy(Arc::new(UserOnlyPolicy));
    host.refuse_open_exports();

    let fam_ns = vec![MANAGED_FAMILY_NS_TAG];
    let fam = sys.family_scoped("shared/Rows@1", &fam_ns);
    let writer = sys.new_actor("w", sys.root);
    sys.claim_family_owner(&fam, sys.root).expect("owner");
    sys.claim_family_writer(&fam, writer.id).expect("writer");
    sys.family_put_raw(&fam, writer.id, "k0".to_string().encode_key(), &1u64.to_bytes())
        .expect("put");

    // One reading a minute.
    host.grants().grant(
        "m",
        "shared/Rows@1",
        Dir::Read,
        Some(RateLimit::new(1, Duration::from_secs(60)).expect("rl")),
        "test",
    );

    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let mut init = OutboxWriter::new();
    init.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "m/Go@1",
        shape: SHAPE_EVENT,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    init.write_open_family(1, "shared/Rows@1", &fam_ns, FAM_FLAG_OPTIONAL, 0);
    init.write_register_window(&RegisterWindowOp {
        window_id: 1,
        fh: 1,
        kind: "shared/Rows@1",
        mode: WINDOW_MODE_TAIL,
        limit: 4,
        spec_slot_handle: 0,
        optional: true,
        range: Default::default(),
    });
    init.write_spawn_actor(
        1,
        &SpawnSpecV2 {
            name: "registers".into(),
            is_async: false,
            mode: SPAWN_MODE_SINGLE,
            triggers: vec![TriggerSpecV2 {
                kind: "m/Go@1".into(),
                shape: "event".into(),
                handle: 1,
                is_batch: false,
                member_idx: 0,
                optional: false,
                key_bytes: Vec::new(),
                fp: 0,
            }],
            deps: Vec::new(),
            outs: Vec::new(),
            windows: vec![(1, false)],
            patterns: Vec::new(),
            declared_send_targets: Vec::new(),
            family_kind: String::new(),
            family_handle: 0,
        },
    );

    // Every trigger registers the window anew.
    let mut rereg = OutboxWriter::new();
    rereg.write_register_window(&RegisterWindowOp {
        window_id: 1,
        fh: 1,
        kind: "shared/Rows@1",
        mode: WINDOW_MODE_TAIL,
        limit: 4,
        spec_slot_handle: 0,
        optional: true,
        range: Default::default(),
    });
    rereg.write_actor_turn_done(1, true);

    let decl = concat!(
        r#"{"module":"m","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"m/Go@1","shape":"event"}"#,
        "\n",
        r#"{"need":"shared/Rows@1","shape":"family","dir":"read","required":false}"#
    );
    let wasm = wasm_scripted_steps(decl, &[init.finish().to_vec(), rereg.finish().to_vec()], true);
    let loaded = host.load(&wasm, &eng, &arr, LoadOpts::untrusted("m")).expect("load");
    let base_out = rt.run_until_settled(5_000);
    assert_eq!(host.status(&loaded.m), ModStatus::Running);
    let base_timers = base_out.pending_oneshot_timers();

    // The first uses up the reading of the minute, and each makes the window anew.
    let go = native::event(&sys, "m/Go@1", &[]).expect("go ev");
    for _ in 0..40 {
        go.emit(&[], None).expect("emit go");
        let _ = rt.run_until_settled(5_000);
    }
    let waiting = rt.run_until_settled(5_000).pending_oneshot_timers();
    assert_eq!(host.status(&loaded.m), ModStatus::Running);
    assert!(host.module_facts(&loaded.m).perm_rate_limited > 0);
    assert_eq!(waiting, base_timers + 1);

    host.unload(&loaded.m, Duration::from_secs(2)).expect("unload");
    assert!(rt.run_until_settled(5_000).pending_oneshot_timers() <= base_timers);
}

#[test]
fn a_turn_that_is_undone_gives_back_what_it_took_and_no_more() {
    let rt = Runtime::stepped(9206);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.expect("loader").host;
    let sys = rt.host_system().clone();
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    // Opens a turn, which takes a little memory, and undoes it.
    let mut undone = OutboxWriter::new();
    undone.write_named_timer_cancel(1, true, "x");
    undone.write_actor_turn_done(1, false);

    let decl = concat!(
        r#"{"module":"app","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"$module/Go@1","shape":"event"}"#,
        "\n",
        r#"{"export":"$module/Hold@1","shape":"state"}"#
    );

    let mut init2 = OutboxWriter::new();
    init2.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "$module/Go@1",
        shape: SHAPE_EVENT,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    init2.write_open_slot(&OpenSlotOp {
        handle: 2,
        kind: "$module/Hold@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    init2.write_spawn_actor(
        1,
        &spawn_single_event_actor(
            "opens",
            "$module/Go@1",
            1,
            vec![OutSpecV2 {
                kind: "$module/Hold@1".into(),
                shape: "state".into(),
                handle: 2,
                produces: true,
            }],
        ),
    );
    // Step 1 publishes a 4096-byte state directly (committed in one turn -> steady_host rises by 4096).
    let mut step1_fill = OutboxWriter::new();
    step1_fill.write_publish_raw(1, 2, false, &vec![0xCDu8; 4096]);
    step1_fill.write_actor_turn_done(1, true);

    // In turn: open a turn and undo it; write a little more.
    let mut steps = vec![init2.finish().to_vec(), step1_fill.finish().to_vec()];
    let undone_bytes = undone.finish().to_vec();
    for k in 1..=10usize {
        steps.push(undone_bytes.clone());
        let mut grow = OutboxWriter::new();
        grow.write_publish_raw(1, 2, false, &vec![0xEFu8; 4096 + 128 * k]);
        grow.write_actor_turn_done(1, true);
        steps.push(grow.finish().to_vec());
    }
    steps.push(undone_bytes);

    let wasm2 = wasm_scripted_steps(decl, &steps, false);
    // Measure exact post-step1 total with a roomy cap, then reload tightly capped.
    let probe2 = host
        .load(&wasm2, &eng, &arr, LoadOpts::untrusted("m2"))
        .expect("probe2");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(host.status(&probe2.m), ModStatus::Running);
    let go_probe = native::event(&sys, "m2/Go@1", &[]).expect("go probe");
    go_probe.emit(&[], None).expect("emit probe");
    let _ = rt.run_until_settled(5_000);
    let after_step1_total = probe2.m.account().total() as u64;
    let _ = host.unload(&probe2.m, Duration::from_secs(2));
    let _ = rt.run_until_settled(5_000);

    let mut opts = LoadOpts::untrusted("m2");
    opts.strict = Some(true);
    let soft_cap = after_step1_total + 64;
    // Less room than a turn takes.
    opts.soft = Some(soft_cap);
    let loaded = host.load(&wasm2, &eng, &arr, opts).expect("load m2");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(host.status(&loaded.m), ModStatus::Running);

    let go = native::event(&sys, "m2/Go@1", &[]).expect("go2");
    // Step 1: publish 4096 B state.
    go.emit(&[], None).expect("emit step1");
    let _ = rt.run_until_settled(5_000);
    let host_before = loaded.m.account().host();
    let global_before = host.budget().used();
    assert!(
        host_before >= 4096,
        "step 1 must succeed and hold 4096 B state (host_before={host_before}, total={}, cap={soft_cap}, last_err={:?})",
        loaded.m.account().total(),
        host.health(&loaded.m).last_error
    );
    let rem = soft_cap as i64 - loaded.m.account().total();
    assert!(rem < 128, "expected remaining budget < 128 B, got {rem}");

    for _ in 0..21 {
        go.emit(&[], None).expect("emit cycle");
        let _ = rt.run_until_settled(5_000);
    }
    let host_after = loaded.m.account().host();
    let global_after = host.budget().used();
    let live_blob_len = native::state(&sys, "m2/Hold@1", &[])
        .expect("hold")
        .latest()
        .expect("present")
        .1
        .len();
    assert_eq!(live_blob_len, 4096);
    assert_eq!((host_after, global_after), (host_before, global_before));
}

#[test]
fn a_question_about_a_family_counts_and_tells_only_of_rows_that_were_granted() {
    let rt = Runtime::stepped(9207);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.expect("loader").host;
    let sys = rt.host_system().clone();
    host.grants().set_policy(Arc::new(UserOnlyPolicy));
    host.refuse_open_exports();

    let fam_ns = vec![MANAGED_FAMILY_NS_TAG];
    let fam = sys.family_scoped("shared/Rows@1", &fam_ns);
    let writer = sys.new_actor("w", sys.root);
    sys.claim_family_owner(&fam, sys.root).expect("owner");
    sys.claim_family_writer(&fam, writer.id).expect("writer");
    let k_ok = "allowed".to_string().encode_key();
    let k_closed = "secret".to_string().encode_key();
    sys.family_put_raw(&fam, writer.id, k_ok.clone(), &1u64.to_bytes())
        .expect("put ok");

    // Grant one key, "allowed" with a strict 1 read / 60s rate limit.
    host.grants().grant_key(
        "m",
        "shared/Rows@1",
        &k_ok,
        Dir::Read,
        Some(RateLimit::new(1, Duration::from_secs(60)).expect("rl")),
        "test",
    );

    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let mut init = OutboxWriter::new();
    init.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "m/Go@1",
        shape: SHAPE_REQUEST,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    init.write_open_slot(&OpenSlotOp {
        handle: 2,
        kind: "m/Echo@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    init.write_open_family(1, "shared/Rows@1", &fam_ns, FAM_FLAG_OPTIONAL, 0);
    init.write_spawn_actor(
        1,
        &spawn_single_req_actor(
            "reader",
            "m/Go@1",
            1,
            true,
            vec![OutSpecV2 {
                kind: "m/Echo@1".into(),
                shape: "state".into(),
                handle: 2,
                produces: true,
            }],
        ),
    );

    // Where the family stands, then how many rows it has, five times. The first is the reading of the minute.
    let mut step1 = OutboxWriter::new();
    step1.write_family_read_changes(1, 6, 1, u64::MAX, 0);
    for i in 1..=5u64 {
        step1.write_family_read_len(1, i, 1);
    }

    let decl = concat!(
        r#"{"module":"m","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"m/Go@1","shape":"request"}"#,
        "\n",
        r#"{"export":"m/Echo@1","shape":"state"}"#,
        "\n",
        r#"{"need":"shared/Rows@1","shape":"family","dir":"read","required":false}"#
    );
    let wasm = wasm_init_step1_then_echo(decl, init.finish(), step1.finish(), 2);
    let loaded = host.load(&wasm, &eng, &arr, LoadOpts::untrusted("m")).expect("load");
    let _ = rt.run_until_settled(2_000);

    // Another row changes.
    for v in 10..15u64 {
        sys.family_put_raw(&fam, writer.id, k_closed.clone(), &v.to_bytes())
            .expect("put secret");
    }

    let go = native::req(&sys, "m/Go@1", &[]).expect("go");
    send_oneway(&go, &sys, &[]);
    let _ = rt.run_until_settled(5_000);

    let raw = native::state(&sys, "m/Echo@1", &[])
        .expect("echo")
        .latest()
        .expect("replies echoed")
        .1;
    let entry = Entry::decode_from(&raw).expect("decode entry");
    let replies = match entry.body {
        EntryBody::DeliverReplies(dr) => dr.replies,
        other => panic!("expected DeliverReplies, got {other:?}"),
    };
    let mut refused = 0;
    for r in &replies {
        match r {
            AsyncReply::FamilyRead {
                call_id: 6,
                body: FamilyReadReplyBody::ChangesSince(res),
            } => assert_eq!(
                *res,
                Ok((1, false, Vec::new())),
                "the one change of the row that it may see"
            ),
            AsyncReply::FamilyRead {
                body: FamilyReadReplyBody::Len(Err(CallError::Refused(r))),
                ..
            } => {
                assert_eq!(r.reason, RefusalReason::RateLimited);
                refused += 1;
            }
            other => panic!("unexpected reply: {other:?}"),
        }
    }
    assert_eq!(refused, 5);
    assert_eq!(host.module_facts(&loaded.m).perm_rate_limited, 5);
}

#[test]
fn one_open_key_does_not_open_another() {
    let rt = Runtime::stepped(9208);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.expect("loader").host;
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);
    // DefaultPolicy honors open exports.

    let k_open = "public".to_string().encode_key();
    let k_closed = "secret".to_string().encode_key();
    let mut exp_init = OutboxWriter::new();
    exp_init.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "exp/Cfg@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &k_open,
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    exp_init.write_open_slot(&OpenSlotOp {
        handle: 2,
        kind: "exp/Cfg@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &k_closed,
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    exp_init.write_publish(0, 1, false, &"open-val".to_string());
    exp_init.write_publish(0, 2, false, &"closed-val".to_string());

    let k_open_hex = hex_str(&k_open);
    let k_closed_hex = hex_str(&k_closed);
    let exp_decl = format!(
        r#"{{"module":"exp","format":2,"entry":"stroma2_enter"}}
{{"export":"exp/Cfg@1","shape":"state","key":"{k_open_hex}","open":true}}
{{"export":"exp/Cfg@1","shape":"state","key":"{k_closed_hex}","open":false}}"#
    );
    let exp_wasm = wasm_scripted_steps(&exp_decl, &[exp_init.finish().to_vec()], false);
    let exp = host
        .load(&exp_wasm, &eng, &arr, LoadOpts::untrusted("exp"))
        .expect("load exp");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&exp.m), ModStatus::Running);

    // A reader without a grant opens the key "secret" on exp/Cfg@1 and watches it.
    let mut reader_init = OutboxWriter::new();
    reader_init.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "exp/Cfg@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &k_closed,
        flags: OPEN_FLAG_OPTIONAL,
        shape_fp: 0,
    });
    reader_init.write_open_slot(&OpenSlotOp {
        handle: 2,
        kind: "reader/Echo@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    reader_init.write_spawn_actor(
        1,
        &SpawnSpecV2 {
            name: "watches".into(),
            is_async: false,
            mode: SPAWN_MODE_MULTI_WATCH,
            triggers: vec![TriggerSpecV2 {
                kind: "exp/Cfg@1".into(),
                shape: "state".into(),
                handle: 1,
                is_batch: false,
                member_idx: 0,
                optional: true,
                key_bytes: k_closed.clone(),
                fp: 0,
            }],
            deps: Vec::new(),
            outs: vec![OutSpecV2 {
                kind: "reader/Echo@1".into(),
                shape: "state".into(),
                handle: 2,
                produces: true,
            }],
            windows: Vec::new(),
            patterns: Vec::new(),
            declared_send_targets: Vec::new(),
            family_kind: String::new(),
            family_handle: 0,
        },
    );
    let reader_decl = concat!(
        r#"{"module":"reader","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"reader/Echo@1","shape":"state"}"#,
        "\n",
        r#"{"need":"exp/Cfg@1","shape":"state","dir":"read","required":false}"#
    );
    let reader_wasm = wasm_init_step1_then_echo(reader_decl, reader_init.finish(), &[], 2);
    // Step 1 is the first watch delivery, so echo directly on call >= 1:
    let reader_wasm_echo = {
        let init_bytes = reader_init.finish().to_vec();
        let hex = hex_wat(&init_bytes);
        let init_len = init_bytes.len();
        let wat = format!(
            r#"(module
                (memory (export "memory") 8)
                (data (i32.const 0) "{hex}")
                (global $calls (mut i32) (i32.const 0))
                (global $out_ptr (mut i32) (i32.const 0))
                (func (export "stroma2_alloc") (param i32) (result i32) (i32.const 16384))
                (func (export "stroma2_in_ptr") (result i32) (i32.const 16384))
                (func (export "stroma2_out_ptr") (result i32) (global.get $out_ptr))
                (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
                (func (export "stroma2_panic_len") (result i32) (i32.const 0))
                (func (export "stroma2_enter") (param $in_ptr i32) (param $in_len i32) (result i32)
                    (local $n i32)
                    (local $base i32)
                    (local $i i32)
                    (local $tail i32)
                    (local.set $n (global.get $calls))
                    (global.set $calls (i32.add (local.get $n) (i32.const 1)))
                    (if (i32.eqz (local.get $n))
                        (then
                            (global.set $out_ptr (i32.const 0))
                            (return (i32.const {init_len}))
                        )
                    )
                    (local.set $base (i32.const 131072))
                    (global.set $out_ptr (local.get $base))
                    (i32.store (local.get $base) (i32.const 0x324F5453))
                    (i32.store (i32.add (local.get $base) (i32.const 4)) (i32.const 2))
                    (i32.store8 (i32.add (local.get $base) (i32.const 8)) (i32.const {OP_PUBLISH}))
                    (i32.store (i32.add (local.get $base) (i32.const 9)) (i32.const 1))
                    (i32.store (i32.add (local.get $base) (i32.const 13)) (i32.const 2))
                    (i32.store8 (i32.add (local.get $base) (i32.const 17)) (i32.const 0))
                    (i32.store (i32.add (local.get $base) (i32.const 18)) (local.get $in_len))
                    (local.set $i (i32.const 0))
                    (block $done
                        (loop $copy
                            (br_if $done (i32.ge_u (local.get $i) (local.get $in_len)))
                            (i32.store8
                                (i32.add (i32.add (local.get $base) (i32.const 22)) (local.get $i))
                                (i32.load8_u (i32.add (local.get $in_ptr) (local.get $i)))
                            )
                            (local.set $i (i32.add (local.get $i) (i32.const 1)))
                            (br $copy)
                        )
                    )
                    (local.set $tail (i32.add (i32.add (local.get $base) (i32.const 22)) (local.get $in_len)))
                    (i32.store8 (local.get $tail) (i32.const {OP_ACTOR_TURN_DONE}))
                    (i32.store (i32.add (local.get $tail) (i32.const 1)) (i32.const 1))
                    (i32.store8 (i32.add (local.get $tail) (i32.const 5)) (i32.const 1))
                    (i32.add (i32.const 28) (local.get $in_len))
                )
            )"#
        );
        append_custom_section(
            &wat::parse_str(&wat).expect("wat"),
            "stroma-decl",
            reader_decl.as_bytes(),
        )
    };
    let _ = reader_wasm;
    let reader = host
        .load(&reader_wasm_echo, &eng, &arr, LoadOpts::untrusted("reader"))
        .expect("load reader");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(host.status(&reader.m), ModStatus::Running);

    let sys = rt.host_system().clone();
    let echo = native::state(&sys, "reader/Echo@1", &[]).expect("echo");
    let values = echo.latest().map_or(0, |(_, raw)| {
        let entry = Entry::decode_from(&raw).expect("entry");
        let is_value = |su: &&SlotUpdate| matches!(su, SlotUpdate::Value { .. });
        entry.header.slot_updates.iter().filter(is_value).count()
    });
    assert_eq!(values, 0, "the open key is there for all, and this is the other");
}

#[test]
fn an_export_that_is_no_more_open_ends_and_a_granted_key_stays() {
    let rt = Runtime::stepped(9209);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.expect("loader").host;
    let sys = rt.host_system().clone();
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    // Exporter v1: exp/Data@1 is open: true.
    let mut exp_init = OutboxWriter::new();
    exp_init.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "exp/Data@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    exp_init.write_publish(0, 1, false, &"opened".to_string());
    let exp_v1_decl = concat!(
        r#"{"module":"exp","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"exp/Data@1","shape":"state","open":true}"#
    );
    let exp_v1 = wasm_scripted_steps(exp_v1_decl, &[exp_init.finish().to_vec()], false);
    let exp = host
        .load(&exp_v1, &eng, &arr, LoadOpts::untrusted("exp"))
        .expect("exp v1");
    let _ = rt.run_until_settled(2_000);

    // Consumer WASM loads under DefaultPolicy and gets a `from_open` grant on exp/Data@1.
    let mut cons_init = OutboxWriter::new();
    cons_init.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "exp/Data@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_OPTIONAL,
        shape_fp: 0,
    });
    cons_init.write_open_slot(&OpenSlotOp {
        handle: 2,
        kind: "consumer/Seen@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    cons_init.write_spawn_actor(
        1,
        &SpawnSpecV2 {
            name: "w".into(),
            is_async: false,
            mode: SPAWN_MODE_MULTI_WATCH,
            triggers: vec![TriggerSpecV2 {
                kind: "exp/Data@1".into(),
                shape: "state".into(),
                handle: 1,
                is_batch: false,
                member_idx: 0,
                optional: true,
                key_bytes: Vec::new(),
                fp: 0,
            }],
            deps: Vec::new(),
            outs: vec![OutSpecV2 {
                kind: "consumer/Seen@1".into(),
                shape: "state".into(),
                handle: 2,
                produces: true,
            }],
            windows: Vec::new(),
            patterns: Vec::new(),
            declared_send_targets: Vec::new(),
            family_kind: String::new(),
            family_handle: 0,
        },
    );
    let cons_decl = concat!(
        r#"{"module":"consumer","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"consumer/Seen@1","shape":"state"}"#,
        "\n",
        r#"{"need":"exp/Data@1","shape":"state","dir":"read","required":true}"#
    );
    let cons_wasm = wasm_echo_entries(cons_decl, cons_init.finish(), 2);
    let consumer = host
        .load(&cons_wasm, &eng, &arr, LoadOpts::untrusted("consumer"))
        .expect("consumer");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&consumer.m), ModStatus::Running);

    let read_seen_strings = || -> Vec<String> {
        let Some((_, raw)) = native::state(&sys, "consumer/Seen@1", &[]).expect("seen").latest() else {
            return Vec::new();
        };
        let entry = Entry::decode_from(&raw).expect("decode seen entry");
        entry
            .header
            .slot_updates
            .iter()
            .filter_map(|su| match su {
                SlotUpdate::Value { bytes, .. } => String::from_bytes(bytes).ok(),
                SlotUpdate::StatusOnly { .. } => None,
            })
            .collect()
    };
    assert_eq!(read_seen_strings(), vec!["opened".to_string()]);

    // Swap exporter to v2 where exp/Data@1 is no longer open, and publish another value.
    let mut exp_v2_init = OutboxWriter::new();
    exp_v2_init.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "exp/Data@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    exp_v2_init.write_publish(0, 1, false, &"closed-secret".to_string());
    let exp_v2_decl = concat!(
        r#"{"module":"exp","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"exp/Data@1","shape":"state","open":false}"#
    );
    let exp_v2 = wasm_scripted_steps(exp_v2_decl, &[exp_v2_init.finish().to_vec()], false);
    let staged = StagedModule::compile(&exp_v2, &eng).expect("stage exp v2");
    swap_on_rt(&rt, &host, &exp.m, staged);
    let _ = rt.run_until_settled(2_000);

    // The notice wakes consumer -> check_permissions -> end_open_grant removes
    // the stale `from_open` entry, moves consumer to WaitingForPermission, and blocks "closed-secret".
    assert!(!host.grants().is_granted("consumer", "exp/Data@1", Dir::Read));
    assert_eq!(read_seen_strings(), vec!["opened".to_string()]);
    assert!(matches!(host.status(&consumer.m), ModStatus::WaitingForPermission(_)));

    // Granting the key explicitly afterward restores access cleanly.
    host.grants()
        .grant_key("consumer", "exp/Data@1", &[], Dir::Read, None, "user");
    let _ = rt.run_until_settled(2_000);
    let mut exp_v3_init = OutboxWriter::new();
    exp_v3_init.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "exp/Data@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    exp_v3_init.write_publish(0, 1, false, &"after-key-grant".to_string());
    let exp_v3 = wasm_scripted_steps(exp_v2_decl, &[exp_v3_init.finish().to_vec()], false);
    let staged3 = StagedModule::compile(&exp_v3, &eng).expect("stage exp v3");
    swap_on_rt(&rt, &host, &exp.m, staged3);
    let _ = rt.run_until_settled(5_000);
    assert_eq!(read_seen_strings(), vec!["after-key-grant".to_string()]);
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "m/Shared@1", key = String)]
struct SharedNsState(u64);

struct SharedNsPlugin;
impl Plugin for SharedNsPlugin {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.state_with("theirs".to_string(), SharedNsState(1));
        Ok(())
    }
}

#[test]
fn a_family_to_write_to_is_one_of_its_own() {
    let rt = Runtime::stepped(9210);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let _ = rt.add(SharedNsPlugin, "shared-ns").expect("shared-ns");
    let host = core.loader.expect("loader").host;
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    // Module m tries to open a writable family with empty namespace `[]` over `m/Shared@1`
    // (where a native plugin already owns a slot). claim_family_owner must refuse ns != [0xFD].
    let mut init = OutboxWriter::new();
    init.write_open_family(1, "m/Shared@1", &[], FAM_FLAG_WRITABLE, 0);
    let decl = concat!(
        r#"{"module":"m","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"m/Shared@1","shape":"family","key":"*"}"#
    );
    let wasm = wasm_scripted_steps(decl, &[init.finish().to_vec()], false);
    let loaded = host.load(&wasm, &eng, &arr, LoadOpts::untrusted("m")).expect("load");
    let _ = rt.run_until_settled(2_000);
    assert!(
        matches!(host.status(&loaded.m), ModStatus::Failed(_)),
        "opening writable family on unmanaged namespace must fail: {:?}",
        host.status(&loaded.m)
    );
}

#[test]
fn a_name_used_again_begins_without_the_permissions_of_the_first() {
    let rt = Runtime::stepped(9211);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let _ = rt.add(SecretPlugin, "sec").expect("sec");
    let host = core.loader.expect("loader").host;
    host.grants().set_policy(Arc::new(UserOnlyPolicy));
    host.refuse_open_exports();

    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let wasm = minimal_v2_wasm(
        r#"{"module":"reused","format":2,"entry":"stroma2_enter"}"#,
        "(i32.const 0)",
        "",
    );
    let first = host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("reused"))
        .expect("first");
    let _ = rt.run_until_settled(2_000);
    host.grants()
        .grant("reused", "shared/Secret@1", Dir::Read, None, "test");
    assert!(host.grants().is_granted("reused", "shared/Secret@1", Dir::Read));

    // Unload purges grants and marks the old instance ended.
    let _ = host.unload(&first.m, Duration::from_secs(2));
    let _ = rt.run_until_settled(2_000);
    assert!(!host.grants().is_granted("reused", "shared/Secret@1", Dir::Read));

    // Loading a new instance under the same name starts clean.
    let second = host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("reused"))
        .expect("second");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&second.m), ModStatus::Running);
    assert!(!host.grants().is_granted("reused", "shared/Secret@1", Dir::Read));
}

#[test]
fn a_granted_key_and_names_of_the_module_stay_over_restart_and_swap() {
    let rt = Runtime::stepped(9212);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.expect("loader").host;
    let sys = rt.host_system().clone();
    host.grants().set_policy(Arc::new(UserOnlyPolicy));
    host.refuse_open_exports();

    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    // Create two keyed rows in shared/Rows@1.
    let fam_ns = vec![MANAGED_FAMILY_NS_TAG];
    let fam = sys.family_scoped("shared/Rows@1", &fam_ns);
    let writer = sys.new_actor("w", sys.root);
    sys.claim_family_owner(&fam, sys.root).expect("owner");
    sys.claim_family_writer(&fam, writer.id).expect("writer");
    let k1 = "k1".to_string().encode_key();
    let k2 = "k2".to_string().encode_key();
    sys.family_put_raw(&fam, writer.id, k1.clone(), &11u64.to_bytes())
        .expect("put k1");
    sys.family_put_raw(&fam, writer.id, k2.clone(), &22u64.to_bytes())
        .expect("put k2");

    // Module uses `$module/Own@1` and has an optional need on `shared/Rows@1`.
    let mut init = OutboxWriter::new();
    init.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "$module/Own@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    init.write_publish(0, 1, false, &123u64);
    init.write_open_family(1, "shared/Rows@1", &fam_ns, FAM_FLAG_OPTIONAL, 0);
    init.write_open_slot(&OpenSlotOp {
        handle: 2,
        kind: "$module/Go@1",
        shape: SHAPE_REQUEST,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    init.write_open_slot(&OpenSlotOp {
        handle: 3,
        kind: "$module/Out@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    init.write_spawn_actor(
        1,
        &spawn_single_req_actor(
            "reader",
            "$module/Go@1",
            2,
            true,
            vec![OutSpecV2 {
                kind: "$module/Out@1".into(),
                shape: "state".into(),
                handle: 3,
                produces: true,
            }],
        ),
    );
    let mut step1 = OutboxWriter::new();
    step1.write_family_read_get(1, 1, 1, &k1);
    step1.write_family_read_get(1, 2, 1, &k2);

    let decl = concat!(
        r#"{"module":"app","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"$module/Own@1","shape":"state"}"#,
        "\n",
        r#"{"export":"$module/Go@1","shape":"request"}"#,
        "\n",
        r#"{"export":"$module/Out@1","shape":"state"}"#,
        "\n",
        r#"{"need":"shared/Rows@1","shape":"family","dir":"read","required":false}"#
    );
    let wasm = wasm_init_step1_then_echo(decl, init.finish(), step1.finish(), 3);

    // Load under instance name "inst_a" without any grant: an optional need.
    let loaded = host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("inst_a"))
        .expect("load inst_a");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&loaded.m), ModStatus::Running);
    assert_eq!(
        u64::from_bytes(
            &native::state(&sys, "inst_a/Own@1", &[])
                .expect("$module/Own@1 resolved")
                .latest()
                .expect("published")
                .1
        )
        .expect("u64"),
        123
    );

    // Grant key k1 alone after the load, then swap in-place to the same module and verify grant survives.
    host.grants()
        .grant_key("inst_a", "shared/Rows@1", &k1, Dir::Read, None, "test");
    let staged = StagedModule::compile(&wasm, &eng).expect("stage");
    swap_on_rt(&rt, &host, &loaded.m, staged);
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&loaded.m), ModStatus::Running);

    let go = native::req(&sys, "inst_a/Go@1", &[]).expect("go");
    send_oneway(&go, &sys, &[]);
    let _ = rt.run_until_settled(5_000);

    let raw = native::state(&sys, "inst_a/Out@1", &[])
        .expect("out")
        .latest()
        .expect("echoed")
        .1;
    let entry = Entry::decode_from(&raw).expect("entry");
    let replies = match entry.body {
        EntryBody::DeliverReplies(dr) => dr.replies,
        other => panic!("expected DeliverReplies, got {other:?}"),
    };
    let mut saw_k1 = false;
    let mut saw_k2_refused = false;
    for r in replies {
        if let AsyncReply::FamilyRead { call_id, body } = r {
            match (call_id, body) {
                (1, FamilyReadReplyBody::Get(Ok(Some(v)))) => {
                    assert_eq!(u64::from_bytes(&v).expect("u64"), 11);
                    saw_k1 = true;
                }
                (2, FamilyReadReplyBody::Get(Err(funga_stroma::CallError::Refused(ref r))))
                    if r.reason == RefusalReason::NoGrant =>
                {
                    saw_k2_refused = true;
                }
                other => panic!("unexpected reply: {other:?}"),
            }
        }
    }
    assert!(saw_k1 && saw_k2_refused, "single-key grant worked across swap");
}

#[test]
fn a_declaration_that_is_too_long_is_refused() {
    // A declaration between 64 KiB (untrusted limit) and 4 MiB (host prompt limit) is
    // accepted by build_permission_prompt but refused by read_v2_module_untrusted (fail-closed).
    let mut decl = String::from(r#"{"module":"big","format":2,"entry":"stroma2_enter"}"#);
    for i in 0..600u32 {
        decl.push_str(&format!(
            "\n{{\"need\":\"other/S{i}@1\",\"shape\":\"state\",\"dir\":\"read\",\"required\":false}}"
        ));
    }
    assert!(decl.len() < 64 * 1024, "fits bytes, exceeds 512 records");
    let wasm = minimal_v2_wasm(&decl, "(i32.const 0)", "");
    assert!(
        build_permission_prompt(&wasm).is_ok(),
        "prompt allows up to host MAX_DECL_RECORDS"
    );
    assert!(
        read_v2_module_untrusted(&wasm, &WasmGateLimits::untrusted()).is_err(),
        "untrusted load strictly enforces 512-record cap (fail-closed)"
    );
}
