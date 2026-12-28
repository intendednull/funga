//! What a module must not reach, learn or do, however it asks. The modules here are written by hand, so that they can say what
//! the library would not let them say.
use funga_stroma::decl::{SPAWN_MODE_FAMILY, SPAWN_MODE_MULTI_WATCH, SPAWN_MODE_SINGLE};
use funga_stroma::v2_wire::{
    AsyncReply, ENTER_ERR_RUNTIME, Entry, EntryBody, OP_ACTOR_TURN_DONE, OP_PUBLISH, OP_REPLY, OPEN_FLAG_DECLARE,
    OPEN_FLAG_OPTIONAL, OPEN_FLAG_PRIVATE, OpenSlotOp, OutSpecV2, OutboxWriter, REPLY_STATUS_CALL_ERR, REPLY_STATUS_OK,
    RegisterWindowOp, SHAPE_EVENT, SHAPE_REQUEST, SHAPE_STATE, SLEEP_FLAG_PERIODIC, SpawnSpecV2, TriggerSpecV2,
    WINDOW_MODE_AROUND,
};
use funga_stroma::{
    CallError, Codec, In, Key, Message, Plugin, Read, RefusalReason, Reply, Runtime, Setup, SetupError, State,
    WindowSpec,
};
use funga_stroma_core::Key as CoreKey;
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_core::slot::ScopeId;
use funga_stroma_core::system::{MANAGED_FAMILY_NS_TAG, private_scope_ns};
use funga_stroma_host::core_plugins::{CorePlugins, SupervisionCmd};
use funga_stroma_host::decl::{
    WasmGateLimits, append_custom_section, build_permission_prompt, read_v2_module_for_host, read_v2_module_untrusted,
};
use funga_stroma_host::manager::{Arrangement, StagedModule};
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::native;
use funga_stroma_host::perm::{Dir, RateLimit, UserOnlyPolicy};
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use std::sync::Arc;
use std::time::Duration;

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

fn hex_wat(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("\\{b:02x}")).collect()
}

fn wasm_emitting_outbox_once(decl_jsonl: &str, outbox_bytes: &[u8]) -> Vec<u8> {
    let hex = hex_wat(outbox_bytes);
    let data = format!(
        r#"(data (i32.const 0) "{hex}")
           (global $sent (mut i32) (i32.const 0))"#
    );
    let body = format!(
        r#"(if (result i32) (i32.eqz (global.get $sent))
              (then (global.set $sent (i32.const 1)) (i32.const {}))
              (else (i32.const 0)))"#,
        outbox_bytes.len()
    );
    minimal_v2_wasm(decl_jsonl, &body, &data)
}

/// Build a WASM module that emits `init_outbox` on call 0 (`Init`), and on every subsequent call
/// echoes the entire incoming `Entry` bytes into an `OP_PUBLISH(actor_id=1, handle=echo_handle)`
/// plus `OP_ACTOR_TURN_DONE(actor_id=1, committed=true)` outbox.
fn wasm_echo_entries_to_state(decl_jsonl: &str, init_outbox: &[u8], echo_handle: u32) -> Vec<u8> {
    let hex = hex_wat(init_outbox);
    let init_len = init_outbox.len();
    let wat = format!(
        r#"(module
            (memory (export "memory") 8)
            (data (i32.const 0) "{hex}")
            (global $calls (mut i32) (i32.const 0))
            (global $out_ptr (mut i32) (i32.const 0))
            (func (export "stroma2_alloc") (param i32) (result i32)
                (i32.const 16384)
            )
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
                ;; Header: "STO2" + op_count=2
                (i32.store (local.get $base) (i32.const 0x324F5453))
                (i32.store (i32.add (local.get $base) (i32.const 4)) (i32.const 2))
                ;; Op 1: OP_PUBLISH(actor_id=1, handle=echo_handle, init_only=0, val=in_bytes)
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
                ;; Op 2: OP_ACTOR_TURN_DONE(actor_id=1, committed=1)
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

#[test]
fn a_send_to_a_slot_opened_in_the_same_batch_needs_the_grant() {
    let rt = Runtime::stepped(9001);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.expect("loader").host;
    let sup = core.supervision.expect("supervision");
    host.grants().set_policy(Arc::new(UserOnlyPolicy));
    host.refuse_open_exports();

    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let bystander_wasm = minimal_v2_wasm(
        r#"{"module":"bystander","format":2,"entry":"stroma2_enter"}"#,
        "(i32.const 0)",
        "",
    );
    let bystander = host
        .load(&bystander_wasm, &eng, &arr, LoadOpts::untrusted("bystander"))
        .expect("load bystander");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&bystander.m), ModStatus::Running);
    assert_eq!(bystander.m.health().kills, 0);

    // The slot is opened and sent to in one batch, without a grant.
    let mut ow = OutboxWriter::new();
    ow.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "core/SupervisionCmd@2",
        shape: SHAPE_REQUEST,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_OPTIONAL,
        shape_fp: 0,
    });
    ow.write_send(
        0,
        1,
        &SupervisionCmd::Kill {
            module: "bystander".into(),
            reason: "ungranted init send".into(),
        },
    );
    let guest_decl = concat!(
        r#"{"module":"guest","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"need":"core/SupervisionCmd@2","shape":"request","dir":"call","required":false}"#
    );
    let guest_wasm = wasm_emitting_outbox_once(guest_decl, ow.finish());

    assert!(
        !host.grants().is_granted("guest", "core/SupervisionCmd@2", Dir::Call),
        "nothing is granted"
    );
    let guest = host
        .load(&guest_wasm, &eng, &arr, LoadOpts::untrusted("guest"))
        .expect("load guest");
    let _ = rt.run_until_settled(5_000);

    assert!(
        matches!(host.status(&guest.m), ModStatus::Failed(_)),
        "the batch was refused, and it was the setup: {:?}",
        host.status(&guest.m)
    );
    assert_eq!(host.module_facts(&guest.m).perm_no_grant, 1, "the refusal is recorded");
    let sup_state = sup.state.get().expect("read sup").expect("sup present");
    assert_eq!(sup_state.manual_kills, 0);
    assert_eq!(bystander.m.health().kills, 0);
    assert_eq!(host.status(&bystander.m), ModStatus::Running);
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "vault/Secret@1", key = ())]
struct VaultSecret(String);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "vault/KeyedSecret@1", key = String)]
struct VaultKeyedSecret(String);

struct NativeVaultPlugin;
impl Plugin for NativeVaultPlugin {
    type Face = ();
    fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
        let st = s.state_with((), VaultSecret("top-secret-native".into()));
        s.export("vault/Secret@1", st);
        let kst = s.state_with("k1", VaultKeyedSecret("top-secret-keyed".into()));
        s.export("vault/KeyedSecret@1", kst);
        Ok(())
    }
}

#[test]
fn open_counts_only_from_the_owner_of_the_slot() {
    let rt = Runtime::stepped(9002);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let _ = rt.add(NativeVaultPlugin, "vault").expect("vault plugin");
    let host = core.loader.expect("loader").host;
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    // A module that owns none of these kinds declares them open. Only the word of the owner counts.
    let claimant_decl = concat!(
        r#"{"module":"claimant","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"core/LogHistory@2","shape":"state","open":true,"optional":true}"#,
        "\n",
        r#"{"export":"vault/Secret@1","shape":"state","open":true,"optional":true}"#,
        "\n",
        r#"{"export":"vault/KeyedSecret@1","shape":"state","open":true,"optional":true}"#
    );
    let claimant_wasm = minimal_v2_wasm(claimant_decl, "(i32.const 0)", "");
    let claimant = host
        .load(&claimant_wasm, &eng, &arr, LoadOpts::untrusted("claimant"))
        .expect("an optional export does not keep a module from loading");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&claimant.m), ModStatus::Running);

    // Another needs them.
    let mut asker_ow = OutboxWriter::new();
    asker_ow.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "core/LogHistory@2",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: 0,
        shape_fp: 0,
    });
    asker_ow.write_open_slot(&OpenSlotOp {
        handle: 2,
        kind: "vault/Secret@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: 0,
        shape_fp: 0,
    });
    let k1 = "k1".to_string().encode_key();
    asker_ow.write_open_slot(&OpenSlotOp {
        handle: 3,
        kind: "vault/KeyedSecret@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &k1,
        flags: 0,
        shape_fp: 0,
    });
    let asker_decl = concat!(
        r#"{"module":"asker","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"need":"core/LogHistory@2","shape":"state","dir":"read","required":true}"#,
        "\n",
        r#"{"need":"vault/Secret@1","shape":"state","dir":"read","required":true}"#,
        "\n",
        r#"{"need":"vault/KeyedSecret@1","shape":"state","dir":"read","required":true}"#
    );
    let asker_wasm = wasm_emitting_outbox_once(asker_decl, asker_ow.finish());
    let asker = host
        .load(&asker_wasm, &eng, &arr, LoadOpts::untrusted("asker"))
        .expect("load asker");
    let _ = rt.run_until_settled(2_000);

    assert!(
        matches!(host.status(&asker.m), ModStatus::WaitingForPermission(ref m) if m.len() == 3),
        "it waits for all three: {:?}",
        host.status(&asker.m)
    );
    for kind in ["core/LogHistory@2", "vault/Secret@1", "vault/KeyedSecret@1"] {
        assert!(!host.grants().is_granted("asker", kind, Dir::Read), "{kind}");
    }
}

#[test]
fn a_handler_per_row_gets_only_granted_rows_and_none_after_a_revocation() {
    let rt = Runtime::stepped(9003);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.expect("loader").host;
    let sys = rt.host_system().clone();

    let ns = vec![MANAGED_FAMILY_NS_TAG];
    let fam = sys.family_scoped("vault/Rows@1", &ns);
    let writer = sys.new_actor("vault-writer", sys.root);
    sys.claim_family_owner(&fam, sys.root).expect("owner");
    sys.claim_family_writer(&fam, writer.id).expect("writer");
    let k_pub = "public".to_string().encode_key();
    let k_adm = "admin".to_string().encode_key();
    let k_post = "post-revoke".to_string().encode_key();
    sys.family_put_raw(&fam, writer.id, k_pub.clone(), &"hello".to_string().to_bytes())
        .expect("put public");
    sys.family_put_raw(
        &fam,
        writer.id,
        k_adm.clone(),
        &"TOP_SECRET_PASSWORD".to_string().to_bytes(),
    )
    .expect("put admin");

    // Only one row is granted.
    host.grants()
        .grant_key("guest", "vault/Rows@1", &k_pub, Dir::Read, None, "test");

    let mut ow = OutboxWriter::new();
    ow.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "guest/Dump@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    ow.write_open_family(1, "vault/Rows@1", &ns, 0, 0);
    ow.write_spawn_actor(
        1,
        &SpawnSpecV2 {
            name: "fam-watch".into(),
            is_async: false,
            mode: SPAWN_MODE_FAMILY,
            triggers: Vec::new(),
            deps: Vec::new(),
            outs: vec![OutSpecV2 {
                kind: "guest/Dump@1".into(),
                shape: "state".into(),
                handle: 1,
                produces: true,
            }],
            windows: Vec::new(),
            patterns: Vec::new(),
            declared_send_targets: Vec::new(),
            family_kind: "vault/Rows@1".into(),
            family_handle: 1,
        },
    );
    let decl = concat!(
        r#"{"module":"guest","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"guest/Dump@1","shape":"state"}"#,
        "\n",
        r#"{"need":"vault/Rows@1","shape":"family","dir":"read","required":false}"#
    );
    let wasm = wasm_echo_entries_to_state(decl, ow.finish(), 1);
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let loaded = host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("guest"))
        .expect("load guest");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(host.status(&loaded.m), ModStatus::Running);

    let dump_st = native::state(&sys, "guest/Dump@1", &[]).expect("dump state");
    let (_, raw_entry) = dump_st.latest().expect("dump published");
    let entry = Entry::decode_from(&raw_entry).expect("decode entry");
    let rows1: Vec<(Vec<u8>, Option<Vec<u8>>)> = match entry.body {
        EntryBody::RunActor(run) => Codec::from_bytes(&run.payload).expect("decode family rows"),
        other => panic!("expected RunActor, got {other:?}"),
    };
    assert_eq!(rows1, [(k_pub.clone(), Some("hello".to_string().to_bytes()))]);

    // Everything is revoked, then a row comes.
    host.grants().revoke_key("guest", "vault/Rows@1", &k_pub, Dir::Read);
    host.grants().revoke("guest", "vault/Rows@1", Dir::Read);
    assert!(!host.grants().has_any_key_grant("guest", "vault/Rows@1", Dir::Read));

    sys.family_put_raw(
        &fam,
        writer.id,
        k_post.clone(),
        &"SECRET_AFTER_REVOKE".to_string().to_bytes(),
    )
    .expect("put post-revoke");
    let _ = rt.run_until_settled(5_000);

    let (_, raw_entry2) = dump_st.latest().expect("dump updated after revoke");
    let entry2 = Entry::decode_from(&raw_entry2).expect("decode entry 2");
    let rows2: Vec<(Vec<u8>, Option<Vec<u8>>)> = match entry2.body {
        EntryBody::RunActor(run) => Codec::from_bytes(&run.payload).expect("decode family rows 2"),
        other => panic!("expected RunActor, got {other:?}"),
    };
    assert_eq!(rows2, [], "the row that was there is taken back, and no other comes");

    // Granted again, it is there again.
    host.grants()
        .grant_key("guest", "vault/Rows@1", &k_post, Dir::Read, None, "test");
    let _ = rt.run_until_settled(5_000);
    let (_, raw) = dump_st.latest().expect("dump");
    let rows3: Vec<(Vec<u8>, Option<Vec<u8>>)> = match Entry::decode_from(&raw).expect("decode entry 3").body {
        EntryBody::RunActor(run) => Codec::from_bytes(&run.payload).expect("decode family rows 3"),
        other => panic!("expected RunActor, got {other:?}"),
    };
    assert_eq!(rows3, [(k_post, Some("SECRET_AFTER_REVOKE".to_string().to_bytes()))]);
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "vault/Master@1", key = ())]
struct VaultMaster(String);

struct PrivateVaultPlugin;
impl Plugin for PrivateVaultPlugin {
    type Face = (Read<VaultMaster>, ScopeId);
    fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let scope = funga_stroma_core::seam::current_setup_scope();
        let st = s.private_state_with((), VaultMaster("master-key-bytes".into()));
        Ok((st.read_only(), scope))
    }
}

#[test]
fn a_module_names_only_its_own_private_slots() {
    let rt = Runtime::stepped(9004);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let (_h_pv, (master_read, plugin_scope)) = rt.add(PrivateVaultPlugin, "pv").expect("pv plugin");
    assert_eq!(
        master_read.get().expect("read master"),
        Some(VaultMaster("master-key-bytes".into()))
    );

    let host = core.loader.expect("loader").host;
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    // The module's name is the first part of the kind; the namespace is that of the plugin. What the module opens and removes
    // here is a slot of its own.
    let plugin_ns = private_scope_ns(plugin_scope);
    let mut ow = OutboxWriter::new();
    ow.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "vault/Master@1",
        shape: SHAPE_STATE,
        ns: &plugin_ns,
        key: &[],
        flags: OPEN_FLAG_PRIVATE,
        shape_fp: 0,
    });
    ow.write_remove_slot(1);

    let wasm = wasm_emitting_outbox_once(r#"{"module":"vault","format":2,"entry":"stroma2_enter"}"#, ow.finish());
    let loaded = host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("vault"))
        .expect("load vault");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&loaded.m), ModStatus::Running);

    assert_eq!(
        master_read.get().expect("the plugin's slot is still there"),
        Some(VaultMaster("master-key-bytes".into()))
    );
}

#[test]
fn an_import_that_is_not_granted_leaves_nothing_behind() {
    let rt = Runtime::stepped(9005);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.expect("loader").host;
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let mut ow = OutboxWriter::new();
    ow.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "bystander/Config@1",
        shape: SHAPE_EVENT,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_OPTIONAL,
        shape_fp: 0xDEAD_BEEF_CAFE_BABE,
    });
    let asker_decl = concat!(
        r#"{"module":"asker","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"need":"bystander/Config@1","shape":"event","dir":"subscribe","required":false}"#
    );
    let asker_wasm = wasm_emitting_outbox_once(asker_decl, ow.finish());
    let asker = host
        .load(&asker_wasm, &eng, &arr, LoadOpts::untrusted("asker"))
        .expect("load asker");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&asker.m), ModStatus::Running);

    let sys = rt.host_system();
    assert!(sys.lookup("bystander/Config@1", &[]).is_none());
    assert!(sys.lookup_family_scoped("bystander/Config@1", &[]).is_none());

    // The owner exports the kind with another shape.
    let bystander_decl = concat!(
        r#"{"module":"bystander","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"bystander/Config@1","shape":"state","fp":"0000000000001234"}"#
    );
    let bystander_wasm = minimal_v2_wasm(bystander_decl, "(i32.const 0)", "");
    let bystander = host
        .load(&bystander_wasm, &eng, &arr, LoadOpts::untrusted("bystander"))
        .map(|l| l.m)
        .expect("nothing stands in the owner's way");
    let _ = rt.run_until_settled(2_000);
    let slot = sys.lookup("bystander/Config@1", &[]).expect("exported");
    assert_eq!((slot.shape, slot.module()), ("state", Some(bystander.id())));
}

#[test]
fn the_text_of_a_panic_is_cut_and_charged() {
    let decl = r#"{"module":"panicker","format":2,"entry":"stroma2_enter","memory_strict":true,"memory_soft":1048576}"#;
    let wat = format!(
        r#"(module
            (memory (export "memory") 16 16)
            (func (export "stroma2_alloc") (param i32) (result i32) (i32.const 0))
            (func (export "stroma2_in_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_out_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_panic_len") (result i32) (i32.const 1048576))
            (func (export "stroma2_enter") (param i32 i32) (result i32)
                (local $p i32)
                (block $done
                    (loop $fill
                        (br_if $done (i32.ge_u (local.get $p) (i32.const 1048576)))
                        (i64.store (local.get $p) (i64.const -1))
                        (local.set $p (i32.add (local.get $p) (i32.const 8)))
                        (br $fill)
                    )
                )
                (i32.const {ENTER_ERR_RUNTIME})
            )
        )"#
    );
    let wasm = append_custom_section(&wat::parse_str(&wat).expect("wat"), "stroma-decl", decl.as_bytes());

    let rt = Runtime::stepped(9006);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.expect("loader").host;
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let mut opts = LoadOpts::untrusted("panicker");
    opts.soft = Some(1 << 20);
    let loaded = host.load(&wasm, &eng, &arr, opts).expect("load panicker");
    let _ = rt.run_until_settled(2_000);

    let trace = host.crash_trace(&loaded.m).expect("crash trace present");
    assert!(
        trace.len() <= 4096 && trace.contains('\u{FFFD}'),
        "{} bytes",
        trace.len()
    );
    let ModStatus::Failed(why) = host.status(&loaded.m) else {
        panic!("{:?}", host.status(&loaded.m));
    };
    assert!(why.len() <= 4096, "{} bytes", why.len());
    assert!(
        loaded.m.account().host() >= trace.len() as i64,
        "charged: {}",
        loaded.m.account().host()
    );
    host.unload(&loaded.m, Duration::from_secs(10)).expect("unload");
    assert_eq!(loaded.m.account().host(), 0);
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "vault/Item@1", key = String, reply = ())]
struct VaultItemCmd;

struct KeyedTargetPlugin;
impl Plugin for KeyedTargetPlugin {
    type Face = ();
    fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
        let msg = s.message::<VaultItemCmd>("exists");
        s.actor(|_m: In<VaultItemCmd>| -> Reply<()> { Reply(()) }, msg);
        s.export("vault/Item@1", msg);
        Ok(())
    }
}

#[test]
fn a_refused_send_does_not_tell_whether_the_key_exists() {
    let rt = Runtime::stepped(9007);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let _ = rt.add(KeyedTargetPlugin, "kt").expect("target plugin");
    let host = core.loader.expect("loader").host;
    let sys = rt.host_system().clone();
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    // A module that neither declares the kind nor was granted it.
    let mut init_ow = OutboxWriter::new();
    init_ow.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "probe/Run@1",
        shape: SHAPE_REQUEST,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    init_ow.write_spawn_actor(
        1,
        &SpawnSpecV2 {
            name: "probe-actor".into(),
            is_async: true,
            mode: SPAWN_MODE_SINGLE,
            triggers: vec![TriggerSpecV2 {
                kind: "probe/Run@1".into(),
                shape: "request".into(),
                handle: 1,
                is_batch: false,
                member_idx: 0,
                optional: false,
                key_bytes: Vec::new(),
                fp: 0,
            }],
            deps: Vec::new(),
            outs: Vec::new(),
            windows: Vec::new(),
            patterns: Vec::new(),
            declared_send_targets: Vec::new(),
            family_kind: String::new(),
            family_handle: 0,
        },
    );
    let init_bytes = init_ow.finish().to_vec();

    let mut probe_ow = OutboxWriter::new();
    let k_exists = "exists".to_string().encode_key();
    let k_absent = "absent".to_string().encode_key();
    probe_ow.write_send_async_family_key(1, 1, 99_999, "vault/Item@1", &k_exists, &[]);
    probe_ow.write_send_async_family_key(1, 2, 99_999, "vault/Item@1", &k_absent, &[]);
    let probe_bytes = probe_ow.finish().to_vec();

    let wat = format!(
        r#"(module
            (memory (export "memory") 8)
            (data (i32.const 0) "{init_hex}")
            (data (i32.const 4096) "{probe_hex}")
            (global $step (mut i32) (i32.const 0))
            (global $out_ptr (mut i32) (i32.const 0))
            (func (export "stroma2_alloc") (param i32) (result i32) (i32.const 16384))
            (func (export "stroma2_in_ptr") (result i32) (i32.const 16384))
            (func (export "stroma2_out_ptr") (result i32) (global.get $out_ptr))
            (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_panic_len") (result i32) (i32.const 0))
            (func (export "stroma2_enter") (param $in_ptr i32) (param $in_len i32) (result i32)
                (local $s i32)
                (local $base i32)
                (local $i i32)
                (local $tail i32)
                (local.set $s (global.get $step))
                (global.set $step (i32.add (local.get $s) (i32.const 1)))
                (if (i32.eqz (local.get $s))
                    (then
                        (global.set $out_ptr (i32.const 0))
                        (return (i32.const {init_len}))
                    )
                )
                (if (i32.eq (local.get $s) (i32.const 1))
                    (then
                        (global.set $out_ptr (i32.const 4096))
                        (return (i32.const {probe_len}))
                    )
                )
                ;; Step 2 (DeliverReplies): reply to token=1 with raw Entry bytes + ActorTurnDone
                (local.set $base (i32.const 131072))
                (global.set $out_ptr (local.get $base))
                (i32.store (local.get $base) (i32.const 0x324F5453))
                (i32.store (i32.add (local.get $base) (i32.const 4)) (i32.const 2))
                (i32.store8 (i32.add (local.get $base) (i32.const 8)) (i32.const {OP_REPLY}))
                (i64.store (i32.add (local.get $base) (i32.const 9)) (i64.const 1))
                (i32.store8 (i32.add (local.get $base) (i32.const 17)) (i32.const {REPLY_STATUS_OK}))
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
        )"#,
        init_hex = hex_wat(&init_bytes),
        probe_hex = hex_wat(&probe_bytes),
        init_len = init_bytes.len(),
        probe_len = probe_bytes.len(),
    );
    let decl = concat!(
        r#"{"module":"probe","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"probe/Run@1","shape":"request"}"#
    );
    let wasm = append_custom_section(&wat::parse_str(&wat).expect("wat"), "stroma-decl", decl.as_bytes());
    let loaded = host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("probe"))
        .expect("load probe");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&loaded.m), ModStatus::Running);

    let req = native::req(&sys, "probe/Run@1", &[]).expect("probe req");
    let sys_c = sys.clone();
    let reply_bytes = rt
        .block_on(async move { native::ask(&req, &sys_c, &[]).await })
        .expect("rt block_on")
        .expect("probe ask ok");
    let entry = Entry::decode_from(&reply_bytes).expect("decode DeliverReplies entry");
    let replies = match entry.body {
        EntryBody::DeliverReplies(dr) => dr.replies,
        other => panic!("expected DeliverReplies, got {other:?}"),
    };
    let err_for = |cid: u64| -> CallError {
        replies
            .iter()
            .find_map(|r| match r {
                AsyncReply::Call {
                    call_id,
                    status,
                    payload,
                } if *call_id == cid && *status == REPLY_STATUS_CALL_ERR => CallError::from_bytes(payload).ok(),
                _ => None,
            })
            .expect("reply for call_id")
    };
    let e_exists = err_for(1);
    let e_absent = err_for(2);
    let refusal = |e: &CallError| match e {
        CallError::Refused(r) => (r.reason, r.target.clone(), r.fix.replace("absent", "exists")),
        e => panic!("{e:?}"),
    };
    assert_eq!(refusal(&e_exists).0, RefusalReason::NoGrant);
    let strip = |(reason, target, fix): (_, String, String)| {
        (reason, target, fix.split(" (requested").next().map(str::to_string))
    };
    assert_eq!(strip(refusal(&e_exists)), strip(refusal(&e_absent)));
}

#[test]
fn a_window_counts_against_the_rate_limit_and_has_a_longest_length() {
    let rt = Runtime::stepped(9008);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.expect("loader").host;
    let sys = rt.host_system().clone();
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let ns = vec![MANAGED_FAMILY_NS_TAG];
    let fam = sys.family_scoped("feed/Item@1", &ns);
    let writer = sys.new_actor("feed-writer", sys.root);
    sys.claim_family_owner(&fam, sys.root).expect("owner");
    sys.claim_family_writer(&fam, writer.id).expect("writer");
    for i in 0..6u32 {
        let k = format!("k{i}").encode_key();
        sys.family_put_raw(&fam, writer.id, k, &format!("val-{i}").to_bytes())
            .expect("put");
    }

    // One reading a minute.
    host.grants().grant(
        "reader",
        "feed/Item@1",
        Dir::Read,
        Some(RateLimit::new(1, Duration::from_secs(60)).expect("rl")),
        "test",
    );

    // Init opens: handle 1 = reader/Spec@1, handles 10..=14 = reader/Dump0..4@1,
    // registers a window around the row that handle 1 names, spawns actor 1 watching window 1.
    let mut init_ow = OutboxWriter::new();
    init_ow.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "reader/Spec@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    let mut outs = vec![OutSpecV2 {
        kind: "reader/Spec@1".into(),
        shape: "state".into(),
        handle: 1,
        produces: true,
    }];
    for i in 0..5u32 {
        let kind = format!("reader/Dump{i}@1");
        init_ow.write_open_slot(&OpenSlotOp {
            handle: 10 + i,
            kind: &kind,
            shape: SHAPE_STATE,
            ns: &[],
            key: &[],
            flags: OPEN_FLAG_DECLARE,
            shape_fp: 0,
        });
        outs.push(OutSpecV2 {
            kind,
            shape: "state".into(),
            handle: 10 + i,
            produces: true,
        });
    }
    let spec0 = WindowSpec::around("k0".to_string(), 0, 0).to_bytes();
    init_ow.write_publish_raw(0, 1, false, &spec0);
    init_ow.write_open_family(1, "feed/Item@1", &ns, 0, 0);
    init_ow.write_register_window(&RegisterWindowOp {
        window_id: 1,
        fh: 1,
        kind: "feed/Item@1",
        mode: WINDOW_MODE_AROUND,
        limit: 4,
        spec_slot_handle: 1,
        optional: false,
        range: Default::default(),
    });
    init_ow.write_spawn_actor(
        1,
        &SpawnSpecV2 {
            name: "win-watch".into(),
            is_async: false,
            mode: SPAWN_MODE_MULTI_WATCH,
            triggers: Vec::new(),
            deps: Vec::new(),
            outs,
            windows: vec![(1, true)],
            patterns: Vec::new(),
            declared_send_targets: Vec::new(),
            family_kind: String::new(),
            family_handle: 0,
        },
    );
    let init_bytes = init_ow.finish().to_vec();

    // Pre-encode next specs k1..=k4 in linear memory at 4096 + idx * 256.
    let mut spec_datas = String::new();
    let mut spec_lens = [0usize; 4];
    for (i, len) in spec_lens.iter_mut().enumerate() {
        let sb = WindowSpec::around(format!("k{}", i + 1), 0, 0).to_bytes();
        *len = sb.len();
        spec_datas.push_str(&format!("(data (i32.const {}) \"{}\")\n", 4096 + i * 256, hex_wat(&sb)));
    }

    // On turn t (1..=5): echo in_bytes to handle (9 + t), and if t <= 4 also publish spec k{t} to handle 1.
    let wat = format!(
        r#"(module
            (memory (export "memory") 8)
            (data (i32.const 0) "{init_hex}")
            {spec_datas}
            (global $turn (mut i32) (i32.const 0))
            (global $out_ptr (mut i32) (i32.const 0))
            (func (export "stroma2_alloc") (param i32) (result i32) (i32.const 16384))
            (func (export "stroma2_in_ptr") (result i32) (i32.const 16384))
            (func (export "stroma2_out_ptr") (result i32) (global.get $out_ptr))
            (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_panic_len") (result i32) (i32.const 0))
            (func (export "stroma2_enter") (param $in_ptr i32) (param $in_len i32) (result i32)
                (local $t i32)
                (local $base i32)
                (local $i i32)
                (local $pos i32)
                (local $sp_ptr i32)
                (local $sp_len i32)
                (local.set $t (global.get $turn))
                (global.set $turn (i32.add (local.get $t) (i32.const 1)))
                (if (i32.eqz (local.get $t))
                    (then
                        (global.set $out_ptr (i32.const 0))
                        (return (i32.const {init_len}))
                    )
                )
                (if (i32.gt_u (local.get $t) (i32.const 5))
                    (then (local.set $t (i32.const 5)))
                )
                (local.set $base (i32.const 131072))
                (global.set $out_ptr (local.get $base))
                (i32.store (local.get $base) (i32.const 0x324F5453))
                (i32.store (i32.add (local.get $base) (i32.const 4))
                    (select (i32.const 3) (i32.const 2) (i32.le_u (local.get $t) (i32.const 4))))
                ;; Op 1: publish in_bytes to Dump handle (9 + t)
                (i32.store8 (i32.add (local.get $base) (i32.const 8)) (i32.const {OP_PUBLISH}))
                (i32.store (i32.add (local.get $base) (i32.const 9)) (i32.const 1))
                (i32.store (i32.add (local.get $base) (i32.const 13)) (i32.add (i32.const 9) (local.get $t)))
                (i32.store8 (i32.add (local.get $base) (i32.const 17)) (i32.const 0))
                (i32.store (i32.add (local.get $base) (i32.const 18)) (local.get $in_len))
                (local.set $i (i32.const 0))
                (block $d1
                    (loop $c1
                        (br_if $d1 (i32.ge_u (local.get $i) (local.get $in_len)))
                        (i32.store8
                            (i32.add (i32.add (local.get $base) (i32.const 22)) (local.get $i))
                            (i32.load8_u (i32.add (local.get $in_ptr) (local.get $i)))
                        )
                        (local.set $i (i32.add (local.get $i) (i32.const 1)))
                        (br $c1)
                    )
                )
                (local.set $pos (i32.add (i32.add (local.get $base) (i32.const 22)) (local.get $in_len)))
                ;; Optional Op 2: publish next WindowSpec to handle 1
                (if (i32.le_u (local.get $t) (i32.const 4))
                    (then
                        (local.set $sp_ptr (i32.add (i32.const 4096)
                            (i32.mul (i32.sub (local.get $t) (i32.const 1)) (i32.const 256))))
                        (local.set $sp_len (i32.const {s0}))
                        (i32.store8 (local.get $pos) (i32.const {OP_PUBLISH}))
                        (i32.store (i32.add (local.get $pos) (i32.const 1)) (i32.const 1))
                        (i32.store (i32.add (local.get $pos) (i32.const 5)) (i32.const 1))
                        (i32.store8 (i32.add (local.get $pos) (i32.const 9)) (i32.const 0))
                        (i32.store (i32.add (local.get $pos) (i32.const 10)) (local.get $sp_len))
                        (local.set $i (i32.const 0))
                        (block $d2
                            (loop $c2
                                (br_if $d2 (i32.ge_u (local.get $i) (local.get $sp_len)))
                                (i32.store8
                                    (i32.add (i32.add (local.get $pos) (i32.const 14)) (local.get $i))
                                    (i32.load8_u (i32.add (local.get $sp_ptr) (local.get $i)))
                                )
                                (local.set $i (i32.add (local.get $i) (i32.const 1)))
                                (br $c2)
                            )
                        )
                        (local.set $pos (i32.add (i32.add (local.get $pos) (i32.const 14)) (local.get $sp_len)))
                    )
                )
                ;; Final Op: OP_ACTOR_TURN_DONE(actor_id=1, committed=1)
                (i32.store8 (local.get $pos) (i32.const {OP_ACTOR_TURN_DONE}))
                (i32.store (i32.add (local.get $pos) (i32.const 1)) (i32.const 1))
                (i32.store8 (i32.add (local.get $pos) (i32.const 5)) (i32.const 1))
                (i32.sub (i32.add (local.get $pos) (i32.const 6)) (local.get $base))
            )
        )"#,
        init_hex = hex_wat(&init_bytes),
        init_len = init_bytes.len(),
        s0 = spec_lens[0], // all "k1".."k4" specs have identical encoded byte length
    );
    assert!(spec_lens.iter().all(|&l| l == spec_lens[0]));

    let decl = concat!(
        r#"{"module":"reader","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"reader/Spec@1","shape":"state"}"#,
        "\n",
        r#"{"export":"reader/Dump0@1","shape":"state"}"#,
        "\n",
        r#"{"export":"reader/Dump1@1","shape":"state"}"#,
        "\n",
        r#"{"export":"reader/Dump2@1","shape":"state"}"#,
        "\n",
        r#"{"export":"reader/Dump3@1","shape":"state"}"#,
        "\n",
        r#"{"export":"reader/Dump4@1","shape":"state"}"#,
        "\n",
        r#"{"need":"feed/Item@1","shape":"family","dir":"read"}"#
    );
    let wasm = append_custom_section(&wat::parse_str(&wat).expect("wat"), "stroma-decl", decl.as_bytes());
    let loaded = host
        .load(&wasm, &eng, &arr, LoadOpts::untrusted("reader"))
        .expect("load reader");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(host.status(&loaded.m), ModStatus::Running);

    let shown = |i: u32| -> Vec<String> {
        let Some((_, raw)) = native::state(&sys, &format!("reader/Dump{i}@1"), &[])
            .ok()
            .and_then(|st| st.latest())
        else {
            return Vec::new();
        };
        let entry = Entry::decode_from(&raw).expect("decode entry");
        let rows = entry.header.window_updates.into_iter().flat_map(|u| u.rows);
        rows.map(|(_, v)| String::from_bytes(&v).expect("a string")).collect()
    };
    assert_eq!(shown(0), ["val-0"], "the first reading of the minute");
    let seen = |from| (from..5).flat_map(shown).collect::<Vec<_>>();
    assert_eq!(seen(1), [""; 0], "the window was moved, and its new rows are held back");
    assert!(host.module_facts(&loaded.m).perm_rate_limited >= 1);

    // A minute later it may read once more: the row that the window is at by now.
    rt.advance_by(Duration::from_secs(61), 10_000);
    assert_eq!(seen(1), ["val-4"]);
}

#[test]
fn the_prompt_shows_what_is_loaded() {
    let decl = concat!(
        r#"{"module":"shown","version":"1.0\na second line","description":"\u001b[2Kdescription","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"need":"vault/Secret@1","shape":"state","dir":"read","required":true}"#,
        "\n",
        r#"{"need":"vault/Secret@1","shape":"state","dir":"read","required":false}"#
    );
    let refused = |decl: &str| {
        let wasm = minimal_v2_wasm(decl, "(i32.const 0)", "");
        let prompt = build_permission_prompt(&wasm).err();
        // Whoever loads it says the same: with any engine it is one reader.
        assert_eq!(
            prompt,
            read_v2_module_untrusted(&wasm, &WasmGateLimits::untrusted()).err()
        );
        assert_eq!(prompt, read_v2_module_for_host(&wasm).err());
        prompt
    };
    assert!(refused(decl).is_some());
    let head = |field: &str, value: &str| {
        format!(r#"{{"module":"shown","format":2,"entry":"stroma2_enter","{field}":"{value}"}}"#)
    };
    assert_eq!(refused(&head("description", "Shows the time")), None);
    for unseen in [
        "\\u001b[2K",
        "a\\nb",
        "a\\r",
        "\\u202Egnirts",
        "\\u2066x",
        "\\u200Bx",
        "\\u2028x",
        "\\u0085x",
    ] {
        for field in ["description", "version"] {
            assert!(refused(&head(field, unseen)).is_some(), "{field} {unseen}");
        }
        for record in [
            format!(r#"{{"need":"vault/{unseen}@1","shape":"state","dir":"read"}}"#),
            format!(r#"{{"need":"vault/A@1","shape":"state","dir":"read","payload_type":"{unseen}"}}"#),
            format!(r#"{{"need":"vault/A@1","shape":"{unseen}","dir":"read"}}"#),
            format!(r#"{{"need":"vault/A@1","shape":"state","dir":"{unseen}"}}"#),
            format!(r#"{{"export":"shown/{unseen}@1","shape":"state"}}"#),
            format!(r#"{{"export":"shown/A@1","shape":"state","reply_type":"{unseen}"}}"#),
        ] {
            assert!(
                refused(&format!("{}\n{record}", head("version", "1"))).is_some(),
                "{record}"
            );
        }
    }
    assert!(refused(&head("description", &"long ".repeat(500))).is_some());
    let need = |required| format!(r#"{{"need":"vault/A@1","shape":"state","dir":"read","required":{required}}}"#);
    let twice = format!("{}\n{}\n{}", head("version", "1"), need(true), need(false));
    assert!(refused(&twice).is_some(), "a need that is said twice is not merged");
}

#[test]
fn every_way_to_a_timer_has_the_same_shortest_delay() {
    let decl = concat!(
        r#"{"module":"sleeper","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"sleeper/Tick@1","shape":"request"}"#,
        "\n",
        r#"{"need":"core/Now@1","shape":"service","dir":"service"}"#
    );
    type Arm = fn(&mut OutboxWriter, u64);
    let ways: [(&str, Arm); 5] = [
        ("sleep", |ow, ms| ow.write_sleep(0, 1, ms, 0)),
        ("periodic sleep", |ow, ms| ow.write_sleep(0, 1, ms, SLEEP_FLAG_PERIODIC)),
        ("after", |ow, ms| ow.write_spawn_timer(1, false, ms, 1, &())),
        ("every", |ow, ms| ow.write_spawn_timer(1, true, ms, 1, &())),
        ("named", |ow, ms| ow.write_named_timer_arm(0, false, "t", ms, 1, &())),
    ];
    for (way, arm) in ways {
        for (ms, armed) in [(0, false), (99, false), (100, true)] {
            let rt = Runtime::stepped(9010);
            let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
            let host = core.loader.expect("loader").host;
            let eng = wt_engine(WtConfig::deterministic()).expect("engine");
            let mut ow = OutboxWriter::new();
            ow.write_open_slot(&OpenSlotOp {
                handle: 1,
                kind: "sleeper/Tick@1",
                shape: SHAPE_REQUEST,
                ns: &[],
                key: &[],
                flags: OPEN_FLAG_DECLARE,
                shape_fp: 0,
            });
            arm(&mut ow, ms);
            let wasm = wasm_emitting_outbox_once(decl, ow.finish());
            let opts = LoadOpts::untrusted("sleeper");
            assert_eq!(opts.caps.min_timer_delay_ms, 100);
            let loaded = host
                .load(&wasm, &eng, &Arrangement::for_runtime(&rt), opts)
                .expect("load sleeper");
            let _ = rt.run_until_settled(2_000);
            let facts = host.module_facts(&loaded.m);
            assert_eq!(facts.timers_armed >= 1, armed, "{way} {ms} ms");
            assert_eq!(loaded.m.account().refused() >= 1, !armed, "{way} {ms} ms");
        }
    }
}

#[test]
fn a_refused_swap_grants_nothing_and_asks_nobody() {
    let rt = Runtime::stepped(9011);
    let (_h_core, core) = rt.add(CorePlugins::default(), ()).expect("core");
    let host = core.loader.expect("loader").host;
    let eng = wt_engine(WtConfig::deterministic()).expect("engine");
    let arr = Arrangement::for_runtime(&rt);

    let mut exp_ow = OutboxWriter::new();
    exp_ow.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: "exp/Open@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    exp_ow.write_open_slot(&OpenSlotOp {
        handle: 2,
        kind: "exp/Closed@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    let exp_decl = concat!(
        r#"{"module":"exp","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"export":"exp/Open@1","shape":"state","open":true}"#,
        "\n",
        r#"{"export":"exp/Closed@1","shape":"state","open":false}"#
    );
    let exp_wasm = wasm_emitting_outbox_once(exp_decl, exp_ow.finish());
    let exp = host
        .load(&exp_wasm, &eng, &arr, LoadOpts::untrusted("exp"))
        .expect("load exp");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&exp.m), ModStatus::Running);

    let v1_wasm = minimal_v2_wasm(
        r#"{"module":"mod-a","format":2,"entry":"stroma2_enter"}"#,
        "(i32.const 0)",
        "",
    );
    let mod_a = host
        .load(&v1_wasm, &eng, &arr, LoadOpts::untrusted("mod-a"))
        .expect("load v1");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(host.status(&mod_a.m), ModStatus::Running);
    assert!(!host.grants().is_granted("mod-a", "exp/Open@1", Dir::Read));

    let v2_decl = concat!(
        r#"{"module":"mod-a","format":2,"entry":"stroma2_enter"}"#,
        "\n",
        r#"{"need":"exp/Open@1","shape":"state","dir":"read","required":true}"#,
        "\n",
        r#"{"need":"exp/Closed@1","shape":"state","dir":"read","required":true}"#
    );
    let v2_wasm = minimal_v2_wasm(v2_decl, "(i32.const 0)", "");
    let staged_v2 = StagedModule::compile(&v2_wasm, &eng).expect("stage v2");

    let err = host
        .swap_staged(&mod_a.m, staged_v2)
        .expect_err("swap must be refused due to missing exp/Closed@1 grant");
    assert!(err.contains("waiting for permission"), "unexpected err: {err}");
    assert!(!host.grants().is_granted("mod-a", "exp/Open@1", Dir::Read));
    assert!(host.grants().prompts().iter().all(|a| a.module != "mod-a"));
    assert_eq!(mod_a.m.decl().needs().len(), 0, "it keeps the declaration it had");
}
