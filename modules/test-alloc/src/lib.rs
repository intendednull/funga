//! Guest single-encode allocation audit module.
//!
//! Wraps the WASM global allocator in a counting `#[global_allocator]` so host tests can verify
//! zero warm guest heap allocations across `StateSlot::publish`, `FamilySlot::put`, `Emit::emit`,
//! and `To::try_send`, plus batch writes for the host apply allocator check.

use funga_stroma::{CallError, Config, Emit, FamilySlot, In, Message, Reply, Setup, SetupError, StateSlot, To};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};
use test_abi_types::{AllocCmd, AllocEv, AllocPing, AllocReport, AllocRow, AllocState};

struct CountingGuestAlloc;

static GUEST_ALLOC_CALLS: AtomicU64 = AtomicU64::new(0);
static GUEST_ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);

// SAFETY: Delegates directly to `std::alloc::System` while incrementing relaxed atomic counters.
unsafe impl GlobalAlloc for CountingGuestAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        GUEST_ALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
        GUEST_ALLOC_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        GUEST_ALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
        GUEST_ALLOC_BYTES.fetch_add(new_size as u64, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingGuestAlloc = CountingGuestAlloc;

fn snapshot_allocs() -> (u64, u64) {
    (
        GUEST_ALLOC_CALLS.load(Ordering::Relaxed),
        GUEST_ALLOC_BYTES.load(Ordering::Relaxed),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/AuditStateInt@1", key = (), reply = Result<AllocReport, CallError>)]
struct AuditStateInt(u32);

#[derive(Clone, Copy)]
struct AllocStateCfg(StateSlot<AllocState>);

fn on_audit_state_int(
    m: In<AuditStateInt>,
    grp_st: &mut AllocState,
    st: Config<AllocStateCfg>,
) -> Reply<Result<AllocReport, CallError>> {
    let warm_iters = m.0;
    let (c0, b0) = snapshot_allocs();
    if let Err(e) = st.0.publish(AllocState {
        seq: 1,
        tag: [0x11; 32],
    }) {
        return Reply(Err(e));
    }
    let (c1, b1) = snapshot_allocs();
    for i in 0..warm_iters {
        let seq = u64::from(i).saturating_add(2);
        let next = AllocState {
            seq,
            tag: [(i & 0xff) as u8; 32],
        };
        if let Err(e) = st.0.publish(next) {
            return Reply(Err(e));
        }
        *grp_st = next;
    }
    let (c2, b2) = snapshot_allocs();
    Reply(Ok(AllocReport {
        cold_allocs: c1.saturating_sub(c0),
        cold_bytes: b1.saturating_sub(b0),
        warm_allocs: c2.saturating_sub(c1),
        warm_bytes: b2.saturating_sub(b1),
        iters: warm_iters,
    }))
}

async fn on_alloc_cmd(
    cmd: In<AllocCmd>,
    audit_state: To<AuditStateInt>,
    fam: FamilySlot<AllocRow>,
    ev: Emit<AllocEv>,
    sink: To<AllocPing>,
) -> Reply<Result<AllocReport, CallError>> {
    let res = match cmd.into_inner() {
        AllocCmd::SanityVecAlloc => {
            let (c0, b0) = snapshot_allocs();
            let v: Vec<u8> = std::hint::black_box(Vec::with_capacity(32));
            let (c1, b1) = snapshot_allocs();
            drop(std::hint::black_box(v));
            Ok(AllocReport {
                cold_allocs: c1.saturating_sub(c0),
                cold_bytes: b1.saturating_sub(b0),
                warm_allocs: c1.saturating_sub(c0),
                warm_bytes: b1.saturating_sub(b0),
                iters: 1,
            })
        }
        AllocCmd::AuditStatePublish { warm_iters } => match audit_state.ask(AuditStateInt(warm_iters)).await {
            Ok(inner) => inner,
            Err(e) => Err(e),
        },
        AllocCmd::AuditFamilyPut { warm_iters } => {
            let (c0, b0) = snapshot_allocs();
            if let Err(e) = fam.put(
                0,
                AllocRow {
                    seq: 0,
                    data: [0x22; 32],
                },
            ) {
                return Reply(Err(e));
            }
            let (c1, b1) = snapshot_allocs();
            for i in 0..warm_iters {
                let k = u64::from(i).saturating_add(1);
                if let Err(e) = fam.put(
                    k,
                    AllocRow {
                        seq: k,
                        data: [(i & 0xff) as u8; 32],
                    },
                ) {
                    return Reply(Err(e));
                }
            }
            let (c2, b2) = snapshot_allocs();
            Ok(AllocReport {
                cold_allocs: c1.saturating_sub(c0),
                cold_bytes: b1.saturating_sub(b0),
                warm_allocs: c2.saturating_sub(c1),
                warm_bytes: b2.saturating_sub(b1),
                iters: warm_iters,
            })
        }
        AllocCmd::AuditEmit { warm_iters } => {
            let (c0, b0) = snapshot_allocs();
            if let Err(e) = ev.emit(AllocEv {
                seq: 0,
                data: [0x33; 32],
            }) {
                return Reply(Err(e));
            }
            let (c1, b1) = snapshot_allocs();
            for i in 0..warm_iters {
                let seq = u64::from(i).saturating_add(1);
                if let Err(e) = ev.emit(AllocEv {
                    seq,
                    data: [(i & 0xff) as u8; 32],
                }) {
                    return Reply(Err(e));
                }
            }
            let (c2, b2) = snapshot_allocs();
            Ok(AllocReport {
                cold_allocs: c1.saturating_sub(c0),
                cold_bytes: b1.saturating_sub(b0),
                warm_allocs: c2.saturating_sub(c1),
                warm_bytes: b2.saturating_sub(b1),
                iters: warm_iters,
            })
        }
        AllocCmd::AuditSend { warm_iters } => {
            let (c0, b0) = snapshot_allocs();
            if warm_iters == 0 {
                if let Err(e) = sink.try_send(AllocPing {
                    seq: 0,
                    data: [0x44; 32],
                }) {
                    return Reply(Err(e));
                }
                let (c1, b1) = snapshot_allocs();
                return Reply(Ok(AllocReport {
                    cold_allocs: c1.saturating_sub(c0),
                    cold_bytes: b1.saturating_sub(b0),
                    warm_allocs: 0,
                    warm_bytes: 0,
                    iters: 0,
                }));
            }
            for i in 0..warm_iters {
                let seq = u64::from(i).saturating_add(1);
                if let Err(e) = sink.try_send(AllocPing {
                    seq,
                    data: [(i & 0xff) as u8; 32],
                }) {
                    return Reply(Err(e));
                }
            }
            let (c1, b1) = snapshot_allocs();
            Ok(AllocReport {
                cold_allocs: 0,
                cold_bytes: 0,
                warm_allocs: c1.saturating_sub(c0),
                warm_bytes: b1.saturating_sub(b0),
                iters: warm_iters,
            })
        }
        AllocCmd::BatchPut16 { base_key } => {
            let (c0, b0) = snapshot_allocs();
            for off in 0..16u64 {
                let k = base_key.saturating_add(off);
                if let Err(e) = fam.put(
                    k,
                    AllocRow {
                        seq: k,
                        data: [(k & 0xff) as u8; 32],
                    },
                ) {
                    return Reply(Err(e));
                }
            }
            let (c1, b1) = snapshot_allocs();
            Ok(AllocReport {
                cold_allocs: 0,
                cold_bytes: 0,
                warm_allocs: c1.saturating_sub(c0),
                warm_bytes: b1.saturating_sub(b0),
                iters: 16,
            })
        }
    };
    Reply(res)
}

#[funga_stroma::module(
    name = "alloc-audit",
    description = "Single-encode guest and host allocation audit module",
    memory_soft = 16_777_216,
    exports = [AllocCmd, AllocState, AllocEv],
    export_dynamic = [AllocRow],
    needs = [opt_call(AllocPing)],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let cmd = s.message::<AllocCmd>(());
    let st = s.state::<AllocState>(());
    let audit_state = s.private_message::<AuditStateInt>(());
    s.group(st).on_with(audit_state, on_audit_state_int, AllocStateCfg(st));
    let fam = s.family_slot::<AllocRow>(());
    let ev = s.event::<AllocEv>(());
    let sink = s.import_message::<AllocPing>(());
    s.actor(on_alloc_cmd, (cmd, audit_state, fam, ev, sink));
    Ok(())
}
