//! Host-side allocation audit for applying module outboxes.
//!
//! Runs as a dedicated integration test binary with its own process-global `#[global_allocator]`
//! so no unrelated parallel test thread perturbs global allocation counts.

use funga_stroma::{In, Key, Plugin, Reply, Runtime, Setup, SetupError, To};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{Host, LoadOpts, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, try_engine};
use module_tests::wasm;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};
use test_abi_types::{AllocCmd, AllocPing, AllocReport};

struct CountingHostAlloc;

static HOST_ALLOC_CALLS: AtomicU64 = AtomicU64::new(0);
static HOST_ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);

// SAFETY: Delegates directly to `std::alloc::System` while incrementing relaxed atomic counters.
unsafe impl GlobalAlloc for CountingHostAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        HOST_ALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
        HOST_ALLOC_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        HOST_ALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
        HOST_ALLOC_BYTES.fetch_add(new_size as u64, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingHostAlloc = CountingHostAlloc;

struct AllocHarness;

impl Plugin for AllocHarness {
    type Face = To<AllocCmd>;

    fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let sink = s.message::<AllocPing>(());
        s.actor(|_m: In<AllocPing>| Reply(()), sink);
        Ok(s.import_message_from::<AllocCmd>("alloc-audit", ()))
    }
}

#[test]
fn host_apply_single_alloc_per_retained_write() {
    // 1. Sanity check: `CountingHostAlloc` intercepts real heap allocations.
    let c0 = HOST_ALLOC_CALLS.load(Ordering::Relaxed);
    let v: Vec<u8> = std::hint::black_box(Vec::with_capacity(64));
    let c1 = HOST_ALLOC_CALLS.load(Ordering::Relaxed);
    drop(std::hint::black_box(v));
    assert_eq!(
        c1.saturating_sub(c0),
        1,
        "CountingHostAlloc must intercept heap allocations"
    );

    // 2. Load `test-alloc` on a deterministic single-threaded stepped runtime so zero background
    //    threads run during the measurement window.
    let rt = Runtime::stepped(2310);
    let host = Host::new(rt.host_system().clone(), 32 << 20);
    host.grants()
        .grant("alloc-audit", "alloc_test/Sink@1", Dir::Call, None, "test");
    let (_, cli) = rt.add(AllocHarness, "harness").expect("harness");
    let eng = try_engine(WtConfig::without_ticker()).expect("wt");
    let arr = Arrangement::for_runtime(&rt);
    let bytes = wasm("test-alloc");
    let m = host
        .load(
            &bytes,
            &eng,
            &arr,
            LoadOpts {
                name: Some("alloc-audit".into()),
                ..Default::default()
            },
        )
        .expect("load test-alloc");
    let _ = rt.run_until_settled(5_000);
    assert_eq!(host.status(&m.m), ModStatus::Running);

    // 3. Seed keys `0..1024`, warm guest/host wire buffers, and reset key values so every one of
    //    the 1,001 measured writes stores a byte-distinct value (0 equal-publish no-ops).
    for batch_idx in 0..64u64 {
        let rep = rt
            .block_on(cli.ask(AllocCmd::BatchPut16 {
                base_key: batch_idx * 16,
            }))
            .expect("block_on")
            .expect("ask")
            .expect("seed batch");
        assert_eq!(rep.iters, 16);
    }
    let _ = rt
        .block_on(cli.ask(AllocCmd::AuditFamilyPut { warm_iters: 1_000 }))
        .expect("block_on")
        .expect("ask")
        .expect("warm outbox");
    for batch_idx in 0..64u64 {
        let _ = rt
            .block_on(cli.ask(AllocCmd::BatchPut16 {
                base_key: batch_idx * 16,
            }))
            .expect("block_on")
            .expect("ask")
            .expect("reset distinct values");
    }

    let noops_0 = rt.host_system().noop_publishes.load(Ordering::Relaxed);
    let h_alloc_0 = HOST_ALLOC_CALLS.load(Ordering::Relaxed);
    let rep: AllocReport = rt
        .block_on(cli.ask(AllocCmd::AuditFamilyPut { warm_iters: 1_000 }))
        .expect("block_on")
        .expect("ask")
        .expect("measured 1000 retained writes");
    let h_alloc_1 = HOST_ALLOC_CALLS.load(Ordering::Relaxed);
    let noops_1 = rt.host_system().noop_publishes.load(Ordering::Relaxed);

    assert_eq!(
        noops_1 - noops_0,
        0,
        "every single one of the 1,001 writes must store a distinct value"
    );
    assert_eq!(
        rep.warm_allocs, 0,
        "guest must perform 0 heap allocations across 1,000 warm FamilySlot::put writes"
    );

    let retained_writes = 1_001.0f64;
    let host_allocs = h_alloc_1.saturating_sub(h_alloc_0);
    let allocs_per_write = (host_allocs as f64) / retained_writes;
    assert!(
        (0.95..=1.05).contains(&allocs_per_write),
        "expected ~1.00 host heap allocation per retained write, got {allocs_per_write:.4} \
         ({host_allocs} allocs / 1001 retained writes)"
    );

    // 4. Negative control: inject 1 extra intermediate copy inside `HostState::apply_outbox` and
    //    verify the 1.05 ceiling catches it.
    for batch_idx in 0..64u64 {
        let _ = rt
            .block_on(cli.ask(AllocCmd::BatchPut16 {
                base_key: batch_idx * 16,
            }))
            .expect("block_on")
            .expect("ask")
            .expect("reset distinct values before negative control");
    }
    struct ResetInjectGuard;
    impl Drop for ResetInjectGuard {
        fn drop(&mut self) {
            Host::__set_inject_apply_alloc_for_test(false);
        }
    }
    Host::__set_inject_apply_alloc_for_test(true);
    let _reset_guard = ResetInjectGuard;
    let neg_0 = HOST_ALLOC_CALLS.load(Ordering::Relaxed);
    let _ = rt
        .block_on(cli.ask(AllocCmd::AuditFamilyPut { warm_iters: 1_000 }))
        .expect("block_on")
        .expect("ask")
        .expect("negative-control 1000 writes");
    let neg_1 = HOST_ALLOC_CALLS.load(Ordering::Relaxed);
    drop(_reset_guard);
    let neg_per_write = (neg_1.saturating_sub(neg_0) as f64) / retained_writes;
    assert!(
        neg_per_write > 1.90,
        "negative control with 1 injected alloc inside apply_outbox must exceed ceiling (got {neg_per_write:.4})"
    );

    // 5. Verify guest single-encode write kinds directly (0 warm guest allocs, <= 1 cold).
    let sanity = rt
        .block_on(cli.ask(AllocCmd::SanityVecAlloc))
        .expect("block_on")
        .expect("ask")
        .expect("sanity");
    assert_eq!(sanity.warm_allocs, 1, "guest allocator hook must catch 1 Vec alloc");

    let st_rep = rt
        .block_on(cli.ask(AllocCmd::AuditStatePublish { warm_iters: 1_000 }))
        .expect("block_on")
        .expect("ask")
        .expect("state publish");
    assert!(
        st_rep.cold_allocs <= 1 && st_rep.warm_allocs == 0,
        "StateSlot::publish allocs: cold={} warm={}",
        st_rep.cold_allocs,
        st_rep.warm_allocs
    );

    let ev_rep = rt
        .block_on(cli.ask(AllocCmd::AuditEmit { warm_iters: 1_000 }))
        .expect("block_on")
        .expect("ask")
        .expect("emit");
    assert!(
        ev_rep.cold_allocs <= 1 && ev_rep.warm_allocs == 0,
        "Emit::emit allocs: cold={} warm={}",
        ev_rep.cold_allocs,
        ev_rep.warm_allocs
    );

    let _ = rt
        .block_on(cli.ask(AllocCmd::AuditSend { warm_iters: 4 }))
        .expect("block_on")
        .expect("ask")
        .expect("send 4");
    let _ = rt.run_until_settled(500);
    let _ = rt
        .block_on(cli.ask(AllocCmd::AuditSend { warm_iters: 8 }))
        .expect("block_on")
        .expect("ask")
        .expect("send 8");
    let _ = rt.run_until_settled(500);
    let send_rep = rt
        .block_on(cli.ask(AllocCmd::AuditSend { warm_iters: 16 }))
        .expect("block_on")
        .expect("ask")
        .expect("send 16");
    assert_eq!(
        send_rep.warm_allocs, 0,
        "To::try_send must perform 0 warm guest heap allocations across 16 sends"
    );
}
