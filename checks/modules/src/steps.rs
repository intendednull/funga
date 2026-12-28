//! Waiting for a module, on the stepped and on the real runtime.

use funga_stroma::Runtime;
use funga_stroma_host::ModHandle;
use funga_stroma_host::module::{Host, LoadOpts, ModShared, ModStatus, UnloadReport};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub fn load_opts(name: &str) -> LoadOpts {
    LoadOpts {
        name: Some(name.to_string()),
        allow_raw_probe: true,
        ..Default::default()
    }
}

pub fn step_unload<M: ModHandle + Clone + Send + Sync + 'static>(rt: &Runtime, host: &Host, m: &M) -> UnloadReport {
    let host_u = host.clone();
    let m_u = m.clone();
    let slot: Arc<Mutex<Option<Result<UnloadReport, String>>>> = Arc::new(Mutex::new(None));
    let slot_c = slot.clone();
    rt.spawn_background("step-unload", async move {
        let r = host_u.unload_graceful_async(&m_u, Duration::from_secs(2)).await;
        *slot_c.lock().unwrap() = Some(r);
    });
    for _ in 0..200 {
        if slot.lock().unwrap().is_some() {
            break;
        }
        let _ = rt.run_until_settled(2_000);
        let _ = rt.advance_by(Duration::from_millis(5), 2_000);
    }
    slot.lock().unwrap().take().unwrap().unwrap()
}

pub fn step_until_status(rt: &Runtime, m: &Arc<ModShared>, pred: impl Fn(&ModStatus) -> bool) -> ModStatus {
    for _ in 0..400 {
        let st = m.status();
        if pred(&st) {
            return st;
        }
        let _ = rt.run_until_settled(2_000);
        let st = m.status();
        if pred(&st) {
            return st;
        }
        let _ = rt.advance_by(Duration::from_millis(5), 2_000);
    }
    m.status()
}

pub fn wait_real_status(m: &Arc<ModShared>, pred: impl Fn(&ModStatus) -> bool, timeout: Duration) -> ModStatus {
    let deadline = Instant::now() + timeout;
    loop {
        let st = m.status();
        if pred(&st) || Instant::now() >= deadline {
            return st;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}
