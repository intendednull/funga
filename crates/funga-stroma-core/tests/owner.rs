//! A task that belongs to a plugin acts for the module whose grants bind it, including when it is
//! dropped by another thread, before it ever ran, or after its scope is gone.
use funga_stroma_core::rt_test::test_rt;
use funga_stroma_core::seam::current_sender_mod_name;
use funga_stroma_core::system::System;
use std::sync::{Arc, Mutex};

type Seen = Arc<Mutex<Vec<(&'static str, Option<String>)>>>;
fn look(seen: &Seen, at: &'static str) {
    seen.lock()
        .unwrap()
        .push((at, current_sender_mod_name().map(|n| n.to_string())));
}
struct Looks(Seen, &'static str);
impl Drop for Looks {
    fn drop(&mut self) {
        look(&self.0, self.1);
    }
}

#[test]
fn a_task_that_is_dropped_by_others_still_acts_for_its_owner() {
    let (rt, mut ex) = test_rt(1);
    let sys = System::new(rt);
    ex.bind_system(&sys);
    let (bound, free) = (
        sys.new_scope(sys.root, "bound", None),
        sys.new_scope(sys.root, "free", None),
    );
    let seen = Seen::default();
    let task = |scope, names: [&'static str; 2]| {
        let (looks, seen) = (Looks(seen.clone(), names[1]), seen.clone());
        let body = async move {
            let _l = looks;
            look(&seen, names[0]);
            std::future::pending::<()>().await
        };
        sys.spawn_owned("task", scope, false, body).unwrap();
    };
    task(bound, ["runs", "dropped"]);
    // The plugin is bound after its task was made.
    sys.bind_scope_gated_module(bound, "mod-a");
    task(free, ["free runs", "free dropped"]);
    ex.run_ready(100);
    task(bound, ["never", "never ran"]);
    sys.remove_scope(bound);
    drop(ex);
    let mut seen = std::mem::take(&mut *seen.lock().unwrap());
    seen.sort();
    let a = Some("mod-a".to_string());
    assert_eq!(
        seen,
        [
            ("dropped", a.clone()),
            ("free dropped", None),
            ("free runs", None),
            ("never ran", a.clone()),
            ("runs", a)
        ]
    );
}
