#![cfg(feature = "faults")]
//! Fault sweep: inject `Fault::Full` once at each chat message kind across seeds 0..8 and
//! verify that peers still converge on messages, attachments, and healthy module state.

use chat_harness::{
    ClusterConfig, EncryptedClusterOpts, SendAttachmentArgs, SteppedCluster, load_crypto_wasm_bytes,
    load_room_wasm_bytes, room_instance_name, shared_stepped_engine, stage_cached,
};
use chat_proto::{CmdOutcome, EventId, PresenceState};
use funga_stroma::faults::{Fault, Plan};
use funga_stroma_host::manager::StagedModule;
use funga_stroma_host::module::ModStatus;
use funga_stroma_host::wt::WtEngine;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

struct SharedStages {
    engine: Arc<WtEngine>,
    room_wasm: Arc<Vec<u8>>,
    crypto_wasm: Arc<Vec<u8>>,
    staged_room: StagedModule,
    staged_crypto: StagedModule,
}

impl SharedStages {
    fn get() -> &'static Self {
        static STAGES: OnceLock<SharedStages> = OnceLock::new();
        STAGES.get_or_init(|| {
            let engine = shared_stepped_engine().expect("stepped wt engine");
            let room_wasm = Arc::new(load_room_wasm_bytes().expect("build chat_room.wasm first"));
            let crypto_wasm = Arc::new(load_crypto_wasm_bytes().expect("build chat_crypto.wasm first"));
            let staged_room = stage_cached(&engine, &room_wasm).expect("stage room");
            let staged_crypto = stage_cached(&engine, &crypto_wasm).expect("stage crypto");
            SharedStages {
                engine,
                room_wasm,
                crypto_wasm,
                staged_room,
                staged_crypto,
            }
        })
    }

    fn encrypted_cluster(&self, seed: u64) -> Result<SteppedCluster, String> {
        let cfg = ClusterConfig {
            chunk_min: 16,
            chunk_max: 65_536,
            anti_entropy_ms: 500,
            sweep_ms: 0,
            adv_min_ms: 200,
            intro_min_ms: 200,
            verify_max: 128,
            ..ClusterConfig::encrypted_default(false)
        };
        SteppedCluster::with_encrypted_opts(EncryptedClusterOpts {
            room_wasm: self.room_wasm.clone(),
            crypto_wasm: self.crypto_wasm.clone(),
            peers: vec!["A".into(), "B".into()],
            genesis: vec!["A".into(), "B".into()],
            seed,
            cfg,
            engine: Some(self.engine.clone()),
            staged_room: Some(self.staged_room.clone()),
            staged_crypto: Some(self.staged_crypto.clone()),
        })
    }

    fn plaintext_cluster(&self, seed: u64) -> Result<SteppedCluster, String> {
        let cfg = ClusterConfig {
            chunk_min: 16,
            chunk_max: 65_536,
            anti_entropy_ms: 500,
            sweep_ms: 0,
            ..ClusterConfig::extended_default()
        };
        SteppedCluster::with_config(
            self.room_wasm.clone(),
            vec!["A".into(), "B".into()],
            vec!["A".into(), "B".into()],
            seed,
            cfg,
            Some(self.engine.clone()),
            Some(self.staged_room.clone()),
        )
    }
}

fn seeds() -> Vec<u64> {
    let n: u64 = std::env::var("STROMA_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n >= 1)
        .unwrap_or(8);
    (0..n).collect()
}

fn is_transient_full_err(err: &str) -> bool {
    err.contains("mailbox full") || err.contains("Full")
}

/// Retry a user command when a `Fault::Full` propagated cleanly back to the caller.
fn retry_on_full<T>(
    cluster: &SteppedCluster,
    label: &str,
    mut op: impl FnMut() -> Result<T, String>,
) -> Result<T, String> {
    let mut last_err = String::new();
    for attempt in 0..4 {
        match op() {
            Ok(v) => return Ok(v),
            Err(e) if is_transient_full_err(&e) && attempt < 3 => {
                last_err = e;
                let _ = cluster.advance_all_clocks(Duration::from_millis(50));
                let _ = cluster.step_all_quiescent();
            }
            Err(e) => return Err(format!("{label}: {e}")),
        }
    }
    Err(format!("{label}: still full after retries: {last_err}"))
}

fn run_workload_and_assert_converged(
    cluster: &SteppedCluster,
    room: &str,
    a: &str,
    b: &str,
    encrypted: bool,
    label: &str,
) -> Result<(), String> {
    let att_bytes: Vec<u8> = (0u8..96).map(|i| i.wrapping_mul(7).wrapping_add(3)).collect();

    // 1. A sends text, an attachment, and presence (plus key rotation in encrypted mode); B replies.
    let out_a = retry_on_full(cluster, &format!("{label}/send-a1"), || {
        cluster.send(room, a, "msg-a1", None)
    })?;
    if !matches!(out_a, CmdOutcome::Recorded { .. }) {
        return Err(format!("{label}: msg-a1 not recorded: {out_a:?}"));
    }

    let att_id: EventId = match retry_on_full(cluster, &format!("{label}/send-att"), || {
        cluster.send_attachment(
            room,
            a,
            SendAttachmentArgs {
                text: "att-a1".into(),
                reply: None,
                data: att_bytes.clone(),
                chunk_size: 48,
                name: "sample.bin".into(),
                mime: "application/octet-stream".into(),
            },
        )
    })? {
        CmdOutcome::Recorded { id, .. } => id,
        other => return Err(format!("{label}: att-a1 not recorded: {other:?}")),
    };

    let _ = retry_on_full(cluster, &format!("{label}/presence"), || {
        cluster.set_presence(room, a, PresenceState::Online)
    })?;

    if encrypted {
        let _ = retry_on_full(cluster, &format!("{label}/rotate-key"), || cluster.rotate_key(a, false))?;
        let _ = cluster.advance_all_clocks(Duration::from_millis(50));
        cluster.settle(4)?;
    }

    let out_b = retry_on_full(cluster, &format!("{label}/send-b1"), || {
        cluster.send(room, b, "msg-b1", None)
    })?;
    if !matches!(out_b, CmdOutcome::Recorded { .. }) {
        return Err(format!("{label}: msg-b1 not recorded: {out_b:?}"));
    }

    // 2. Drive retry timers (20 ms), anti-entropy (500 ms), pull, and settle.
    let _ = cluster.advance_all_clocks(Duration::from_millis(600));
    cluster.settle(6)?;
    let _ = retry_on_full(cluster, &format!("{label}/pull-1"), || cluster.pull_all());
    cluster.settle(6)?;

    // If a lossy inbound attachment frame (ChunkReq / Have / Chunk) was dropped on Full,
    // advance past REQ_TIMEOUT so the puller re-requests and completes the download.
    let fetched = retry_on_full(cluster, &format!("{label}/fetch-1"), || {
        cluster.att_fetch(room, b, att_id.clone())
    })?;
    let downloaded = if fetched.as_deref() == Some(att_bytes.as_slice()) {
        fetched
    } else {
        let _ = cluster.advance_all_clocks(Duration::from_millis(25_000));
        cluster.settle(6)?;
        let _ = retry_on_full(cluster, &format!("{label}/pull-2"), || cluster.pull_all());
        cluster.settle(6)?;
        retry_on_full(cluster, &format!("{label}/fetch-2"), || {
            cluster.att_fetch(room, b, att_id.clone())
        })?
    };

    if downloaded.as_deref() != Some(att_bytes.as_slice()) {
        return Err(format!(
            "{label}: B did not converge on attachment bytes (got {:?})",
            downloaded.map(|v| v.len())
        ));
    }

    // 3. Assert full convergence and healthy state on both peers.
    let snap = cluster.snap()?;
    let pa = snap
        .peers
        .get(a)
        .ok_or_else(|| format!("{label}: missing snap for A"))?;
    let pb = snap
        .peers
        .get(b)
        .ok_or_else(|| format!("{label}: missing snap for B"))?;
    if pa.debug.store_corrupt.is_some() || pb.debug.store_corrupt.is_some() {
        return Err(format!(
            "{label}: store_corrupt latched: A={:?}, B={:?}",
            pa.debug.store_corrupt, pb.debug.store_corrupt
        ));
    }
    if cluster.peer_room_status(room, a) != Some(ModStatus::Running)
        || cluster.peer_room_status(room, b) != Some(ModStatus::Running)
    {
        return Err(format!(
            "{label}: room module not Running: A={:?}, B={:?}",
            cluster.peer_room_status(room, a),
            cluster.peer_room_status(room, b)
        ));
    }

    let texts_a: Vec<&str> = pa.shown.iter().map(|e| e.text.as_str()).collect();
    let texts_b: Vec<&str> = pb.shown.iter().map(|e| e.text.as_str()).collect();
    if texts_a != texts_b {
        return Err(format!("{label}: shown order diverged: A={texts_a:?}, B={texts_b:?}"));
    }
    for want in ["msg-a1", "att-a1", "msg-b1"] {
        if !texts_a.contains(&want) {
            return Err(format!("{label}: missing `{want}` in converged shown {texts_a:?}"));
        }
    }
    Ok(())
}

fn run_one_kind_trial(cluster: SteppedCluster, kind_tpl: &str, seed: u64, mode_tag: &str) -> Result<(), String> {
    let ids = cluster.peer_ids().to_vec();
    let a = ids[0].clone();
    let b = ids[1].clone();
    let room = cluster.main_room_id().to_string();
    let inst = room_instance_name(&room);
    let target = kind_tpl.replace("{inst}", &inst);
    let label = format!("{mode_tag}[seed={seed}, kind={target}]");

    let plan = Plan::default().once(&target, Fault::Full);
    let rt_a = cluster
        .peer_runtime(&a)
        .ok_or_else(|| format!("{label}: missing runtime for A"))?;
    let encrypted = mode_tag == "encrypted";
    let report = rt_a.fault_case(plan, || {
        run_workload_and_assert_converged(&cluster, &room, &a, &b, encrypted, &label)
    });
    cluster.shutdown();
    let report = report.map_err(|e| format!("{label}: {e}"))?;
    if report.hits.is_empty() {
        return Err(format!("{label}: Fault::Full never fired on `{target}`"));
    }
    Ok(())
}

#[test]
fn fault_sweep_full_at_each_message_kind_converges() {
    let stages = SharedStages::get();

    // Every message kind exercised on peer A's runtime during encrypted send + attachment + presence + key rotation.
    let encrypted_kinds: &[&str] = &[
        "{inst}/Cmd@1",
        "{inst}/LogCmd@2",
        "{inst}/LogActCmd@1",
        "{inst}/AttCmd@2",
        "{inst}/AttActCmd@1",
        "{inst}/AttDelta@1",
        "{inst}/PresenceCmd@2",
        "{inst}/PresenceActCmd@1",
        "{inst}/PresenceDelta@1",
        "crypto/Cmd@1",
        "crypto/CryptoAct@1",
        "crypto/CryptoLifecycleRun@1",
        "crypto/CryptoPrepareLifecycleStep@1",
        "crypto/RoomSend@1",
        "crypto/RoomBridge@1",
        "crypto/RoomCheckRelCap@1",
        "crypto/RoomCheckBulkCap@1",
        "crypto/CryptoRoomSendFwd@1",
        "crypto/CryptoRoomBridgeFwd@1",
        "wire/SendRaw@1",
        "wire/CheckRelCap@1",
        "wire/CheckBulkCap@1",
        "store/Put@1",
        "store/Get@1",
    ];

    // Plaintext network transport kinds exercised on peer A's runtime.
    let plaintext_kinds: &[&str] = &["net/SendFrame@1", "net/CheckRelCap@1", "net/CheckBulkCap@1"];

    let all_seeds = seeds();
    let workers = 4usize.min(all_seeds.len()).max(1);
    let chunk_size = all_seeds.len().div_ceil(workers);
    let mut failures = Vec::new();

    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for seed_chunk in all_seeds.chunks(chunk_size) {
            handles.push(scope.spawn(move || {
                let mut local_failures = Vec::new();
                for &seed in seed_chunk {
                    for &kind in encrypted_kinds {
                        let cluster = match stages.encrypted_cluster(8100 + seed) {
                            Ok(c) => c,
                            Err(e) => {
                                local_failures.push(format!("encrypted[seed={seed}, kind={kind}]: init failed: {e}"));
                                continue;
                            }
                        };
                        if let Err(e) = run_one_kind_trial(cluster, kind, seed, "encrypted") {
                            local_failures.push(e);
                        }
                    }
                    for &kind in plaintext_kinds {
                        let cluster = match stages.plaintext_cluster(9100 + seed) {
                            Ok(c) => c,
                            Err(e) => {
                                local_failures.push(format!("plaintext[seed={seed}, kind={kind}]: init failed: {e}"));
                                continue;
                            }
                        };
                        if let Err(e) = run_one_kind_trial(cluster, kind, seed, "plaintext") {
                            local_failures.push(e);
                        }
                    }
                }
                local_failures
            }));
        }
        for h in handles {
            failures.extend(h.join().expect("fault sweep worker thread"));
        }
    });

    assert!(
        failures.is_empty(),
        "Full fault sweep had {} failures:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
