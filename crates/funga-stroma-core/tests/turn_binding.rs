//! Thread-local runtime and turn bindings while a handler runs: a runtime entered later (nested)
//! must never be shadowed by an outer by-reference binding.
use funga_stroma_core::System;
use funga_stroma_core::sched::{Sched, SchedCfg};
use funga_stroma_core::seam::{self, Rt};
use funga_stroma_core::turn::{self, Turn};
use std::sync::Arc;

fn two_runtimes() -> (Sched, Sched, Rt, Rt) {
    let a = Sched::new(SchedCfg {
        native: 1,
        module: 0,
        main: false,
        ..Default::default()
    });
    let b = Sched::new(SchedCfg {
        native: 1,
        module: 0,
        main: false,
        ..Default::default()
    });
    let (ra, rb) = (a.rt(), b.rt());
    (a, b, ra, rb)
}

fn is(rt: &Option<Rt>, want: &Rt) -> bool {
    rt.as_ref().is_some_and(|r| Arc::ptr_eq(&r.0, &want.0))
}

#[test]
fn the_runtime_entered_last_is_the_one_seen() {
    let (sa, sb, ra, rb) = two_runtimes();
    {
        let _a = seam::enter_rt_ref(&ra);
        assert!(is(&seam::current_rt(), &ra));
        {
            // A nested runtime entered by value inside a by-reference binding.
            let _b = seam::enter_rt(rb.clone());
            assert!(
                is(&seam::current_rt(), &rb),
                "inner runtime shadowed by the outer by-ref binding"
            );
            assert!(seam::with_current_rt(|r| Arc::ptr_eq(&r.0, &rb.0)).unwrap_or(false));
            {
                // And the outer one entered again by reference inside that.
                let _a2 = seam::enter_rt_ref(&ra);
                assert!(is(&seam::current_rt(), &ra));
            }
            assert!(is(&seam::current_rt(), &rb));
        }
        assert!(is(&seam::current_rt(), &ra), "outer binding not restored");
    }
    assert!(seam::current_rt().is_none());
    {
        let _b = seam::enter_rt(rb.clone());
        let _a = seam::enter_rt_ref(&ra);
        assert!(is(&seam::current_rt(), &ra));
    }
    sa.shutdown();
    sb.shutdown();
}

#[test]
fn a_turn_is_used_only_inside_its_own_runtime() {
    let (sa, sb, ra, rb) = two_runtimes();
    let (sys_a, sys_b) = (System::new(ra), System::new(rb));
    let (ka, kb) = (sys_a.sys_key(), sys_b.sys_key());
    let ta = Turn::new(&sys_a);
    let tb = Turn::new(&sys_b);
    // Bound, but this thread is not inside runtime A: not used.
    {
        let _t = turn::enter(&ta);
        assert!(turn::with_current(ka, |_| ()).is_none());
        let _s = seam::enter_sys(ka);
        assert!(turn::with_current(ka, |t| t.sys_key()) == Some(ka));
        // A handle of runtime B asked for while A's turn is bound: never resolved through A.
        assert!(turn::with_current(kb, |_| ()).is_none());
        {
            // A nested runtime B entered inside A's handler, without B's own turn bound.
            let _sb = seam::enter_sys(kb);
            assert!(
                turn::with_current(ka, |_| ()).is_none(),
                "outer turn used inside a nested runtime"
            );
            assert!(turn::with_current(kb, |_| ()).is_none());
            // B's handler binds B's turn: B's handles resolve through it, A's do not.
            let _tb = turn::enter(&tb);
            assert!(turn::with_current(kb, |t| t.sys_key()) == Some(kb));
            assert!(turn::with_current(ka, |_| ()).is_none());
        }
        // Back in A: A's turn again.
        assert!(turn::with_current(ka, |t| t.sys_key()) == Some(ka));
        {
            let _hide = turn::suspend();
            assert!(turn::with_current(ka, |_| ()).is_none());
        }
        assert!(turn::with_current(ka, |t| t.sys_key()) == Some(ka));
    }
    let _s = seam::enter_sys(ka);
    assert!(
        turn::with_current(ka, |_| ()).is_none(),
        "turn still bound after its guard dropped"
    );
    drop((ta, tb, sys_a, sys_b));
    sa.shutdown();
    sb.shutdown();
}
