//! Lightweight in-memory fake store plugin exporting `store/Put@2` and `store/Get@1`
//! for tests that only use a keyed store as a means (slow provider, inflight gauge, or
//! missing-import key hints).

use funga_stroma::{In, Key, Plugin, Reply, Setup, SetupError, To};
use funga_stroma_core::notify::Notify;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use test_perm_types::{StoreGet, StorePut, StorePutOutcome};

#[derive(Clone)]
pub struct FakeStoreFace {
    pub put: To<StorePut>,
    pub get: To<StoreGet>,
}

pub struct FakeStorePlugin {
    pub hold_key: Option<String>,
    pub hold_entered: Option<Arc<AtomicBool>>,
    pub hold_release: Option<Arc<Notify>>,
    pub slow_delay: Option<Duration>,
    pub slow_can_finish: Option<Arc<AtomicBool>>,
}

impl Default for FakeStorePlugin {
    fn default() -> Self {
        Self::memory()
    }
}

impl FakeStorePlugin {
    pub fn memory() -> Self {
        Self {
            hold_key: None,
            hold_entered: None,
            hold_release: None,
            slow_delay: None,
            slow_can_finish: None,
        }
    }

    pub fn with_hold(key: impl Into<String>, entered: Arc<AtomicBool>, release: Arc<Notify>) -> Self {
        Self {
            hold_key: Some(key.into()),
            hold_entered: Some(entered),
            hold_release: Some(release),
            slow_delay: None,
            slow_can_finish: None,
        }
    }

    pub fn with_slow_delay(delay: Duration, entered: Arc<AtomicBool>, can_finish: Arc<AtomicBool>) -> Self {
        Self {
            hold_key: None,
            hold_entered: Some(entered),
            hold_release: None,
            slow_delay: Some(delay),
            slow_can_finish: Some(can_finish),
        }
    }
}

impl Plugin for FakeStorePlugin {
    type Face = FakeStoreFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let map: Arc<Mutex<BTreeMap<String, Vec<u8>>>> = Arc::new(Mutex::new(BTreeMap::new()));
        let put = s.message::<StorePut>(key.clone());
        let get = s.message::<StoreGet>(key);

        let put_map = map.clone();
        let hold_key = self.hold_key;
        let hold_entered = self.hold_entered;
        let hold_release = self.hold_release;
        let slow_delay = self.slow_delay;
        let slow_can_finish = self.slow_can_finish;

        s.actor(
            move |m: In<StorePut>| {
                let put_map = put_map.clone();
                let hold_key = hold_key.clone();
                let hold_entered = hold_entered.clone();
                let hold_release = hold_release.clone();
                let slow_can_finish = slow_can_finish.clone();
                async move {
                    let StorePut { key, val } = m.into_inner();
                    if let Some(delay) = slow_delay {
                        if let Some(ent) = &hold_entered {
                            ent.store(true, Ordering::SeqCst);
                        }
                        let _ = funga_stroma::sleep(delay).await;
                        if let Some(cf) = &slow_can_finish {
                            while !cf.load(Ordering::SeqCst) {
                                let _ = funga_stroma::sleep(Duration::from_millis(2)).await;
                            }
                        }
                    } else if hold_key.as_deref() == Some(key.as_str())
                        && let Some(rel) = hold_release
                    {
                        let mut listener = rel.listener();
                        if let Some(ent) = &hold_entered {
                            ent.store(true, Ordering::SeqCst);
                        }
                        listener.changed().await;
                    }
                    put_map.lock().insert(key, val);
                    Reply(StorePutOutcome::Stored)
                }
            },
            put,
        );

        let get_map = map;
        s.actor(
            move |m: In<StoreGet>| -> Reply<Option<Vec<u8>>> { Reply(get_map.lock().get(&m.value().key).cloned()) },
            get,
        );

        s.export("store/Put@2", put);
        s.export("store/Get@1", get);

        Ok(FakeStoreFace { put, get })
    }
}
