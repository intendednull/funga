//! Holding a family and pruning it when empty are each atomic with respect to the other.
use funga_stroma_core::rt_test::test_rt;
use funga_stroma_core::system::System;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// The family is looked up and forgotten by two threads at once, over and over: whoever holds it never has a dead one.
#[test]
fn a_family_is_never_forgotten_while_it_is_being_taken() {
    let rounds: u64 = std::env::var("FAMILY_HOLD_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100_000);
    let (rt, _ex) = test_rt(1);
    let sys = System::new(rt);
    let scope = sys.new_scope(sys.root, "reader", None);
    let dead = AtomicU64::new(0);
    std::thread::scope(|s| {
        s.spawn(|| {
            for _ in 0..rounds {
                // A member that comes and goes: at each end the family is forgotten if nobody holds it.
                let other = sys.new_scope(sys.root, "member", None);
                sys.hold_family("family/Raced@1", &[], other);
                sys.remove_scope(other);
            }
        });
        for _ in 0..rounds {
            let mine = sys.new_scope(scope, "one", None);
            let fam = sys.hold_family("family/Raced@1", &[], mine);
            let known = sys.family_by_id(fam.id).is_ok_and(|f| Arc::ptr_eq(&f, &fam));
            let named = sys
                .lookup_family_scoped("family/Raced@1", &[])
                .is_some_and(|f| Arc::ptr_eq(&f, &fam));
            if !(known && named) {
                dead.fetch_add(1, Ordering::Relaxed);
            }
            sys.remove_scope(mine);
        }
    });
    assert_eq!(dead.into_inner(), 0, "families held and not findable");
    sys.remove_scope(scope);
    assert_eq!(sys.live_family_count(), 0);
}
