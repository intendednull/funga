//! Native-side helpers for talking to slots by name, for callers holding a
//! `funga_stroma_core::System`. Erased state handles enforce single-writer protection so callers
//! cannot overwrite actor-, group-, or family-owned slots.
use funga_stroma_core::chan::state::{Cause, Meta};
use funga_stroma_core::erased::{Erased, ErasedReq, ErasedState, ErasedTable};
use funga_stroma_core::notify::Notify;
use funga_stroma_core::slot::{SlotCore, Visibility};
use funga_stroma_core::{Bytes, CallError, Codec, DecodeError, System};
use std::sync::Arc;

struct CheckedErasedState {
    core: Arc<SlotCore>,
    inner: Arc<dyn ErasedState>,
}

impl CheckedErasedState {
    fn check_writable(&self) -> Result<(), DecodeError> {
        if self.core.visibility() == Visibility::Private {
            return Err(DecodeError(format!(
                "refused (private-slot): cannot publish to private slot `{}` via native helper",
                self.core.label()
            )));
        }
        self.core
            .check_write(funga_stroma_core::seam::current_actor())
            .map_err(|e| DecodeError(e.to_string()))
    }
}

impl ErasedState for CheckedErasedState {
    fn latest(&self) -> Option<(Meta, Bytes)> {
        self.inner.latest()
    }
    fn latest_bounded(&self, max_bytes: Option<usize>) -> Result<Option<(Meta, Bytes)>, CallError> {
        self.inner.latest_bounded(max_bytes)
    }
    fn seed_cache(&self, version: u64, bytes: Bytes) {
        self.inner.seed_cache(version, bytes);
    }
    fn meta(&self) -> Option<Meta> {
        self.inner.meta()
    }
    fn publish(&self, b: &[u8], cause: Option<Cause>) -> Result<(), DecodeError> {
        self.check_writable()?;
        self.inner.publish(b, cause)
    }
    fn publish_if_changed(&self, b: &[u8], cause: Option<Cause>) -> Result<bool, DecodeError> {
        self.check_writable()?;
        self.inner.publish_if_changed(b, cause)
    }
    fn publish_quiet(&self, b: &[u8], cause: Option<Cause>) -> Result<(), DecodeError> {
        self.check_writable()?;
        self.inner.publish_quiet(b, cause)
    }
    fn init_once(&self, b: &[u8]) -> Result<bool, DecodeError> {
        self.check_writable()?;
        self.inner.init_once(b)
    }
    fn publish_quiet_committed(
        &self,
        b: &[u8],
        cause: Option<Cause>,
    ) -> Result<funga_stroma_core::erased::DeferredWriteHook, DecodeError> {
        self.check_writable()?;
        self.inner.publish_quiet_committed(b, cause)
    }
    fn notifier(&self) -> Arc<Notify> {
        self.inner.notifier()
    }
    fn table(&self) -> Option<&dyn ErasedTable> {
        if self.check_writable().is_ok() {
            self.inner.table()
        } else {
            None
        }
    }
    fn order_seq(&self) -> u64 {
        self.inner.order_seq()
    }
    fn add_order_seq_watcher(&self) {
        self.inner.add_order_seq_watcher();
    }
    fn remove_order_seq_watcher(&self) {
        self.inner.remove_order_seq_watcher();
    }
}

pub fn try_req(sys: &System, kind: &str, key: &[u8]) -> Result<Arc<dyn ErasedReq>, String> {
    let (c, _created) = sys.dyn_slot_ext(kind, "request", key, sys.root, Visibility::Exported, false, true)?;
    match sys.erased(&c) {
        Some(Erased::Req(r)) => Ok(r),
        _ => Err(format!("{kind} is not a request slot")),
    }
}
pub fn try_state(sys: &System, kind: &str, key: &[u8]) -> Result<Arc<dyn ErasedState>, String> {
    let (c, _created) = sys.dyn_slot_ext(kind, "state", key, sys.root, Visibility::Exported, false, true)?;
    match sys.erased(&c) {
        Some(Erased::State(s)) => Ok(Arc::new(CheckedErasedState { core: c, inner: s })),
        _ => Err(format!("{kind} is not a state slot")),
    }
}
pub fn try_event(
    sys: &System,
    kind: &str,
    key: &[u8],
) -> Result<Arc<dyn funga_stroma_core::erased::ErasedEvent>, String> {
    let (c, _created) = sys.dyn_slot_ext(kind, "event", key, sys.root, Visibility::Exported, false, true)?;
    match sys.erased(&c) {
        Some(Erased::Event(e)) => Ok(e),
        _ => Err(format!("{kind} is not an event slot")),
    }
}
pub fn req(sys: &System, kind: &str, key: &[u8]) -> Result<Arc<dyn ErasedReq>, String> {
    try_req(sys, kind, key)
}
pub fn state(sys: &System, kind: &str, key: &[u8]) -> Result<Arc<dyn ErasedState>, String> {
    try_state(sys, kind, key)
}
pub async fn ask(r: &Arc<dyn ErasedReq>, sys: &System, msg: &[u8]) -> Result<Bytes, CallError> {
    match r.send(msg, 0, true, None, None, sys.rt.now(), 0)? {
        Some(rx) => rx.await,
        None => Err(CallError::Failed("missing reply channel".into())),
    }
}
pub fn ask_blocking(
    r: &Arc<dyn ErasedReq>,
    sys: &System,
    msg: &[u8],
    timeout: std::time::Duration,
) -> Result<Bytes, CallError> {
    let rx = match r.send(msg, 0, true, None, None, sys.rt.now(), 0)? {
        Some(rx) => rx,
        None => return Err(CallError::Failed("missing reply channel".into())),
    };
    block_on_timeout(rx, timeout).unwrap_or(Err(CallError::Deadline))
}
pub fn enc<T: Codec>(v: &T) -> Vec<u8> {
    v.to_bytes()
}
pub fn dec<T: Codec>(b: &[u8]) -> Result<T, String> {
    T::from_bytes(b).map_err(|e| e.0)
}
use std::future::Future;

/// Look up an event slot by name for a native producer that emits raw encoded events.
pub fn event(sys: &System, kind: &str, key: &[u8]) -> Result<Arc<dyn funga_stroma_core::erased::ErasedEvent>, String> {
    try_event(sys, kind, key)
}

/// Block the calling thread on a future, woken by its waker (park/unpark, no polling loop).
pub fn block_on_timeout<F: Future + Unpin>(mut f: F, timeout: std::time::Duration) -> Option<F::Output> {
    use std::task::{Context, Poll, Wake, Waker};
    struct T(std::thread::Thread);
    impl Wake for T {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let w = Waker::from(Arc::new(T(std::thread::current())));
    let mut cx = Context::from_waker(&w);
    let t0 = std::time::Instant::now();
    loop {
        if let Poll::Ready(v) = std::pin::Pin::new(&mut f).poll(&mut cx) {
            return Some(v);
        }
        let el = t0.elapsed();
        if el >= timeout {
            return None;
        }
        std::thread::park_timeout(timeout - el);
    }
}
