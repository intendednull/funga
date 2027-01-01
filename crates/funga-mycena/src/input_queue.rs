//! Bounded, folding handoff for input events from an OS window loop to a Stroma host.
//!
//! A system event loop cannot block and hands each event once. [`InputInbox`] buffers what the
//! host has no room for in FIFO order—folding only consecutive moves, wheel steps, and resizes—and
//! lets one Stroma native task deliver events through [`funga_stroma::To::start_ask`], waking directly
//! when the mailbox has room or closes, with no polling.

use crate::proto::{InputEvent, InputEventKind};
use funga_stroma::{CallError, NativeTasks, Runtime, To};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::task::{Poll, Waker};

/// Far more than anyone types while the host is held up; beyond it the host is not coming back.
pub(crate) const MAX_WAITING_INPUTS: usize = 65_536;
/// Byte budget for buffered input waiting in front of a stalled host (holds one max-size pasted
/// picture plus ordinary keyboard/pointer events without growing without bound).
pub(crate) const MAX_WAITING_INPUT_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug)]
pub(crate) struct QueueBounds {
    pub(crate) max_inputs: usize,
    pub(crate) max_bytes: usize,
}

impl Default for QueueBounds {
    fn default() -> Self {
        Self {
            max_inputs: MAX_WAITING_INPUTS,
            max_bytes: MAX_WAITING_INPUT_BYTES,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct InFlight {
    bytes: usize,
    is_picture: bool,
}

/// Bounded FIFO queue for window input that folds consecutive moves, wheel steps, and resizes.
///
/// Charges the single event currently in flight so count, byte, and
/// single-picture budgets hold strictly across backpressure and refusals.
pub struct InputQueue {
    waiting: VecDeque<InputEvent>,
    waiting_bytes: usize,
    waiting_pictures: usize,
    in_flight: Option<InFlight>,
    bounds: QueueBounds,
    /// Events that found even this queue full.
    pub refused: u64,
}

impl Default for InputQueue {
    fn default() -> Self {
        Self::with_bounds(QueueBounds::default())
    }
}

impl InputQueue {
    pub(crate) fn with_bounds(bounds: QueueBounds) -> Self {
        Self {
            waiting: VecDeque::new(),
            waiting_bytes: 0,
            waiting_pictures: 0,
            in_flight: None,
            bounds,
            refused: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.total_count()
    }

    pub fn is_empty(&self) -> bool {
        self.waiting.is_empty() && self.in_flight.is_none()
    }

    /// Total events retained here, including the one currently being offered to the host.
    pub fn total_count(&self) -> usize {
        self.waiting.len().saturating_add(usize::from(self.in_flight.is_some()))
    }

    /// Total estimated bytes retained here, including the event currently in flight.
    pub fn total_bytes(&self) -> usize {
        self.waiting_bytes.saturating_add(self.in_flight.map_or(0, |f| f.bytes))
    }

    /// Total pasted pictures retained here, including one currently in flight.
    pub fn total_pictures(&self) -> usize {
        self.waiting_pictures
            .saturating_add(usize::from(self.in_flight.is_some_and(|f| f.is_picture)))
    }

    /// Queue `event`, folding into the tail when safe. Returns `false` if refused at capacity.
    pub fn push(&mut self, event: InputEvent) -> bool {
        if let Some(last) = self.waiting.back_mut()
            && fold(last, &event)
        {
            return true;
        }
        let is_picture = matches!(event.kind, InputEventKind::PasteImage { .. });
        let size = event_bytes(&event);
        let total_count = self.total_count();
        let over_count = total_count >= self.bounds.max_inputs;
        let over_bytes = self.total_bytes().saturating_add(size) > self.bounds.max_bytes;
        let over_pictures = is_picture && self.total_pictures() >= 1;
        if over_count || over_bytes || over_pictures {
            self.refused = self.refused.saturating_add(1);
            if self.refused.is_power_of_two() {
                funga_stroma::log(&format!(
                    "mycena: the host takes no input; {} events were refused",
                    self.refused
                ));
            }
            return false;
        }
        self.waiting_bytes = self.waiting_bytes.saturating_add(size);
        if is_picture {
            self.waiting_pictures = self.waiting_pictures.saturating_add(1);
        }
        self.waiting.push_back(event);
        true
    }

    /// Take the oldest waiting event to deliver next, keeping its count, bytes, and picture slot
    /// charged until [`Self::complete_in_flight`] or [`Self::restore_in_flight`] is called.
    fn take_next(&mut self) -> Option<InputEvent> {
        if self.in_flight.is_some() {
            return None;
        }
        let event = self.waiting.pop_front()?;
        let bytes = event_bytes(&event);
        let is_picture = matches!(event.kind, InputEventKind::PasteImage { .. });
        self.waiting_bytes = self.waiting_bytes.saturating_sub(bytes);
        if is_picture {
            self.waiting_pictures = self.waiting_pictures.saturating_sub(1);
        }
        self.in_flight = Some(InFlight { bytes, is_picture });
        Some(event)
    }

    /// Release the in-flight reservation after the host accepted or permanently rejected the event.
    fn complete_in_flight(&mut self) {
        self.in_flight = None;
    }

    /// Return a temporarily refused in-flight event to the front of the queue without changing
    /// order or retained byte/count/picture totals.
    fn restore_in_flight(&mut self, event: InputEvent) {
        let bytes = event_bytes(&event);
        let is_picture = matches!(event.kind, InputEventKind::PasteImage { .. });
        self.in_flight = None;
        self.waiting_bytes = self.waiting_bytes.saturating_add(bytes);
        if is_picture {
            self.waiting_pictures = self.waiting_pictures.saturating_add(1);
        }
        self.waiting.push_front(event);
    }

    /// Offer waiting events in order while `offer` accepts them (`Ok(())`). On `Err(event)`, puts
    /// `event` back at the front with bounds intact and returns `true`.
    pub fn drain_offer(&mut self, mut offer: impl FnMut(InputEvent) -> Result<(), InputEvent>) -> bool {
        while let Some(event) = self.take_next() {
            match offer(event) {
                Ok(()) => self.complete_in_flight(),
                Err(back) => {
                    self.restore_in_flight(back);
                    return true;
                }
            }
        }
        !self.waiting.is_empty()
    }

    /// Drop all queued waiting events and reset their byte and picture counters.
    fn clear_waiting(&mut self) {
        self.waiting.clear();
        self.waiting_bytes = 0;
        self.waiting_pictures = 0;
    }
}

pub(crate) fn copies_text(kind: &InputEventKind) -> bool {
    use crate::host::{MOD_CTRL, MOD_META};
    matches!(kind, InputEventKind::KeyDown { key, modifiers, .. }
        if modifiers & (MOD_CTRL | MOD_META) != 0 && matches!(key.as_str(), "C" | "c" | "X" | "x"))
}

pub(crate) fn paste_shortcut(key: &str, modifiers: u8) -> bool {
    use crate::host::{MOD_ALT, MOD_CTRL, MOD_META, MOD_SHIFT};
    let command = modifiers & (MOD_CTRL | MOD_META) != 0;
    modifiers & MOD_ALT == 0
        && ((command && key.eq_ignore_ascii_case("v")) || (!command && modifiers & MOD_SHIFT != 0 && key == "Insert"))
}

// A host-only window sends an ordinary KeyDown. Preserve key capture
// without falling back to the previous clipboard after a refused copy.
fn skip_host_paste(event: &mut InputEvent) {
    if let InputEventKind::KeyDown { key, modifiers, repeat } = &mut event.kind
        && paste_shortcut(key, *modifiers)
    {
        event.kind = InputEventKind::PasteKey {
            key: std::mem::take(key),
            modifiers: *modifiers,
            repeat: *repeat,
            text: String::new(),
        };
    }
}

// None means the input task stopped. Otherwise the result belongs to
// the most recent copy or cut, independently of primary selection reads.
type AfterInputs = Box<dyn FnOnce(Option<bool>) + Send>;

struct InboxState {
    queue: InputQueue,
    copy_refused: bool,
    after_inputs: Option<AfterInputs>,
    sender_closed: bool,
    receiver_closed: bool,
    /// Wakes the forwarder task while idle waiting for the next pushed event.
    next_waker: Option<Waker>,
    /// Wakes the forwarder task if the window closes while `To::send` is parked on a full mailbox.
    close_waker: Option<Waker>,
}

struct InboxInner {
    // outside the runtime: the OS window's event loop thread hands input events to the Stroma forwarder task
    state: Mutex<InboxState>,
}

impl InboxInner {
    fn new(bounds: QueueBounds) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(InboxState {
                queue: InputQueue::with_bounds(bounds),
                copy_refused: false,
                after_inputs: None,
                sender_closed: false,
                receiver_closed: false,
                next_waker: None,
                close_waker: None,
            }),
        })
    }
}

/// Nonblocking handoff from a window's OS event loop thread to a Stroma [`To<InputEvent>`].
///
/// One Stroma native task drains events in FIFO order via [`To::start_ask`], sleeping directly on the
/// target mailbox when backed up and waking when room opens or the target closes—with no polling
/// and no event loss to competing senders. Dropping `InputInbox` cancels any pending wait and
/// stops the forwarding task.
pub struct InputInbox {
    to: To<InputEvent>,
    inner: Arc<InboxInner>,
}

impl InputInbox {
    /// Start a plugin-owned native forwarding task delivering pushed events to `to`.
    pub fn connect(to: To<InputEvent>, tasks: &NativeTasks) -> Result<Self, CallError> {
        Self::connect_with_bounds(to, tasks, QueueBounds::default())
    }

    /// Start a runtime-owned background forwarding task delivering pushed events to `to`.
    pub fn on_runtime(to: To<InputEvent>, rt: &Runtime) -> Self {
        Self::on_runtime_with_bounds(to, rt, QueueBounds::default())
    }

    pub(crate) fn connect_with_bounds(
        to: To<InputEvent>,
        tasks: &NativeTasks,
        bounds: QueueBounds,
    ) -> Result<Self, CallError> {
        let inner = InboxInner::new(bounds);
        tasks.spawn("mycena-window-input", forward_loop(Arc::clone(&inner), to))?;
        Ok(Self { to, inner })
    }

    pub(crate) fn on_runtime_with_bounds(to: To<InputEvent>, rt: &Runtime, bounds: QueueBounds) -> Self {
        let inner = InboxInner::new(bounds);
        rt.spawn_background("mycena-window-input", forward_loop(Arc::clone(&inner), to));
        Self { to, inner }
    }

    /// Enqueue `event` without blocking. Returns `false` if the inbox is closed or at capacity.
    pub fn push(&self, mut event: InputEvent) -> bool {
        if self.target_gone() {
            return false;
        }
        let (accepted, waker) = {
            let mut st = self.inner.state.lock();
            if st.sender_closed || st.receiver_closed {
                return false;
            }
            if st.copy_refused {
                skip_host_paste(&mut event);
            }
            let copy = copies_text(&event.kind);
            let accepted = st.queue.push(event);
            if copy {
                st.copy_refused = !accepted;
            }
            let waker = if accepted { st.next_waker.take() } else { None };
            (accepted, waker)
        };
        if let Some(w) = waker {
            w.wake();
        }
        accepted
    }

    /// Returns `true` once the receiver has stopped accepting input or this inbox has closed.
    pub fn is_closed(&self) -> bool {
        if self.target_gone() {
            return true;
        }
        let st = self.inner.state.lock();
        st.sender_closed || st.receiver_closed
    }

    fn target_gone(&self) -> bool {
        use funga_stroma::Status;
        if matches!(self.to.status(), Status::Gone(_) | Status::Stopped | Status::Stopping) {
            self.inner.close_receiver();
            return true;
        }
        false
    }

    #[cfg(feature = "window")]
    pub(crate) fn missed_copy(&self) {
        self.inner.state.lock().copy_refused = true;
    }

    /// The window holds later input until this request resolves or expires.
    /// A new request supersedes an expired one still behind stalled input.
    #[cfg(feature = "window")]
    pub(crate) fn after_inputs(&self, which: crate::clipboard::Which, ready: impl FnOnce(bool) + Send + 'static) {
        if self.target_gone() {
            ready(false);
            return;
        }
        let wake = {
            let mut state = self.inner.state.lock();
            if state.sender_closed || state.receiver_closed {
                drop(state);
                ready(false);
                return;
            }
            let refused = state.copy_refused;
            state.after_inputs = Some(Box::new(move |result| {
                ready(result.is_some_and(|ok| which == crate::clipboard::Which::Selected || (ok && !refused)));
            }));
            state.next_waker.take()
        };
        if let Some(waker) = wake {
            waker.wake();
        }
    }

    /// Number of events refused because the bounded queue was full.
    pub fn refused(&self) -> u64 {
        self.inner.state.lock().queue.refused
    }
}

impl Drop for InputInbox {
    fn drop(&mut self) {
        let (next_waker, close_waker) = {
            let mut st = self.inner.state.lock();
            st.sender_closed = true;
            st.queue.clear_waiting();
            (st.next_waker.take(), st.close_waker.take())
        };
        if let Some(w) = next_waker {
            w.wake();
        }
        if let Some(w) = close_waker {
            w.wake();
        }
    }
}

struct TaskGuard(Arc<InboxInner>);

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.0.close_receiver();
    }
}

impl InboxInner {
    fn close_receiver(&self) {
        let mut st = self.state.lock();
        st.receiver_closed = true;
        st.queue.complete_in_flight();
        st.queue.clear_waiting();
        let next = st.next_waker.take();
        let close = st.close_waker.take();
        let pending = st.after_inputs.take();
        drop(st);
        for wake in [next, close].into_iter().flatten() {
            wake.wake();
        }
        if let Some(ready) = pending {
            ready(None);
        }
    }
}

enum Next {
    Input(InputEvent),
    AfterInputs(AfterInputs),
}

fn forward_loop(inner: Arc<InboxInner>, to: To<InputEvent>) -> impl Future<Output = ()> {
    // The executor can cancel the task before polling it for the first time.
    let guard = TaskGuard(inner.clone());
    async move {
        let _guard = guard;
        let mut acknowledged = true;
        let mut failures = 0u64;
        while let Some(item) = next_event(&inner).await {
            let mut event = match item {
                Next::AfterInputs(ready) => {
                    ready(Some(acknowledged));
                    continue;
                }
                Next::Input(event) => event,
            };
            if !acknowledged {
                skip_host_paste(&mut event);
            }
            let copy = copies_text(&event.kind);
            let delivery = async { to.start_ask(event).await?.await };
            let result = send_until_sender_closed(&inner, delivery).await;
            inner.state.lock().queue.complete_in_flight();
            match result {
                None => break,
                Some(Ok(())) => {
                    if copy {
                        acknowledged = true;
                    }
                }
                Some(Err(
                    err @ (CallError::Full | CallError::TooLarge { .. } | CallError::Failed(_) | CallError::Crashed(_)),
                )) => {
                    if copy {
                        acknowledged = false;
                    }
                    failures = failures.saturating_add(1);
                    if failures.is_power_of_two() {
                        funga_stroma::log(&format!("mycena: {failures} input event(s) failed: {err}"));
                    }
                }
                Some(Err(why)) => {
                    funga_stroma::log(&format!("mycena: the host stopped accepting input: {why}"));
                    break;
                }
            }
        }
    }
}

async fn next_event(inner: &Arc<InboxInner>) -> Option<Next> {
    std::future::poll_fn(|cx| {
        let mut st = inner.state.lock();
        if st.sender_closed || st.receiver_closed {
            return Poll::Ready(None);
        }
        if let Some(ev) = st.queue.take_next() {
            return Poll::Ready(Some(Next::Input(ev)));
        }
        if let Some(ready) = st.after_inputs.take() {
            return Poll::Ready(Some(Next::AfterInputs(ready)));
        }
        st.next_waker = Some(cx.waker().clone());
        Poll::Pending
    })
    .await
}

async fn send_until_sender_closed<F: Future<Output = Result<(), CallError>>>(
    inner: &Arc<InboxInner>,
    send: F,
) -> Option<Result<(), CallError>> {
    let mut send = std::pin::pin!(send);
    std::future::poll_fn(|cx| {
        {
            let mut st = inner.state.lock();
            if st.sender_closed || st.receiver_closed {
                st.close_waker = None;
                return Poll::Ready(None);
            }
            st.close_waker = Some(cx.waker().clone());
        }
        match send.as_mut().poll(cx) {
            Poll::Ready(res) => {
                inner.state.lock().close_waker = None;
                Poll::Ready(Some(res))
            }
            Poll::Pending => {
                let mut st = inner.state.lock();
                if st.sender_closed || st.receiver_closed {
                    st.close_waker = None;
                    return Poll::Ready(None);
                }
                st.close_waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    })
    .await
}

fn event_bytes(event: &InputEvent) -> usize {
    match &event.kind {
        InputEventKind::PasteKey { key, text, .. } => 40 + key.capacity() + text.capacity(),
        InputEventKind::KeyDown { key, .. } | InputEventKind::KeyUp { key, .. } => 32 + key.capacity(),
        InputEventKind::TextInsert { text }
        | InputEventKind::CompositionUpdate { text }
        | InputEventKind::CompositionEnd { text }
        | InputEventKind::Paste { text }
        | InputEventKind::Clipboard { text }
        | InputEventKind::PasteAt { text, .. } => 32 + text.capacity(),
        InputEventKind::PasteImage {
            target_id, mime, bytes, ..
        } => 64 + target_id.as_ref().map_or(0, String::capacity) + mime.capacity() + bytes.0.capacity(),
        _ => 32,
    }
}

fn fold(last: &mut InputEvent, next: &InputEvent) -> bool {
    match (&mut last.kind, &next.kind) {
        (InputEventKind::PointerMove { x, y }, InputEventKind::PointerMove { x: nx, y: ny }) => (*x, *y) = (*nx, *ny),
        (
            InputEventKind::Wheel { x, y, delta_x, delta_y },
            InputEventKind::Wheel {
                x: nx,
                y: ny,
                delta_x: dx,
                delta_y: dy,
            },
        ) if (*x, *y) == (*nx, *ny) && (*delta_x * *dx) >= 0.0 && (*delta_y * *dy) >= 0.0 => {
            *delta_x += dx;
            *delta_y += dy;
        }
        (InputEventKind::Resize { .. }, InputEventKind::Resize { .. }) => last.kind = next.kind.clone(),
        _ => return false,
    }
    last.seq = next.seq;
    last.ts_ns = next.ts_ns;
    true
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use funga_stroma::{In, Key, Plugin, Queue, Setup, SetupError};
    use std::sync::{Condvar, Mutex as StdMutex};
    use std::time::{Duration, Instant};

    fn move_to(x: f32) -> InputEventKind {
        InputEventKind::PointerMove { x, y: 0.0 }
    }
    fn wheel(delta_y: f32) -> InputEventKind {
        InputEventKind::Wheel {
            x: 1.0,
            y: 1.0,
            delta_x: 0.0,
            delta_y,
        }
    }
    fn text(t: &str) -> InputEventKind {
        InputEventKind::TextInsert { text: t.to_owned() }
    }
    fn key(k: &str) -> InputEventKind {
        InputEventKind::KeyDown {
            key: k.to_owned(),
            modifiers: 0,
            repeat: false,
        }
    }
    fn make_ev(seq: u64, kind: InputEventKind) -> InputEvent {
        InputEvent { seq, ts_ns: 0, kind }
    }
    fn make_pic(seq: u64, len: usize) -> InputEvent {
        InputEvent {
            seq,
            ts_ns: 0,
            kind: InputEventKind::PasteImage {
                target_id: None,
                mime: "image/png".to_owned(),
                bytes: crate::proto::BoundedList::try_new(vec![1; len]).unwrap(),
                width: 1,
                height: 1,
            },
        }
    }

    struct GateState {
        blocked: bool,
        in_gate: bool,
        received: Vec<InputEventKind>,
        freed_at: Option<Instant>,
        key_at: Option<Instant>,
    }

    #[derive(Clone)]
    struct GateControl {
        shared: Arc<(StdMutex<GateState>, Condvar)>,
    }

    impl GateControl {
        fn new(blocked: bool) -> Self {
            Self {
                shared: Arc::new((
                    StdMutex::new(GateState {
                        blocked,
                        in_gate: false,
                        received: Vec::new(),
                        freed_at: None,
                        key_at: None,
                    }),
                    Condvar::new(),
                )),
            }
        }

        fn wait_in_gate(&self) {
            let (lock, cv) = &*self.shared;
            let mut st = lock.lock().unwrap();
            while !st.in_gate {
                st = cv.wait(st).unwrap();
            }
        }

        fn release(&self) {
            let (lock, cv) = &*self.shared;
            let mut st = lock.lock().unwrap();
            st.blocked = false;
            cv.notify_all();
        }

        fn wait_for_count(&self, count: usize) -> Vec<InputEventKind> {
            let (lock, cv) = &*self.shared;
            let mut st = lock.lock().unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            while st.received.len() < count {
                let rem = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !rem.is_zero(),
                    "timed out waiting for {count} events, got {:?}",
                    st.received
                );
                let (next, _) = cv.wait_timeout(st, rem).unwrap();
                st = next;
            }
            st.received.clone()
        }
    }

    struct GatedReceiver {
        queue: Queue,
        ctrl: GateControl,
    }

    impl Plugin for GatedReceiver {
        type Face = To<InputEvent>;

        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let to = s.message_with::<InputEvent>((), self.queue);
            let shared = Arc::clone(&self.ctrl.shared);
            s.actor(
                move |m: In<InputEvent>| {
                    let ev = m.into_inner();
                    let (lock, cv) = &*shared;
                    if matches!(ev.kind, InputEventKind::FocusGained) {
                        let mut st = lock.lock().unwrap();
                        st.in_gate = true;
                        cv.notify_all();
                        while st.blocked {
                            st = cv.wait(st).unwrap();
                        }
                        st.in_gate = false;
                        st.freed_at = Some(Instant::now());
                        return;
                    }
                    let mut st = lock.lock().unwrap();
                    if matches!(ev.kind, InputEventKind::KeyDown { .. }) && st.key_at.is_none() {
                        st.key_at = Some(Instant::now());
                    }
                    st.received.push(ev.kind);
                    cv.notify_all();
                },
                to,
            );
            Ok(to)
        }
    }

    #[cfg(feature = "window")]
    #[test]
    fn clipboard_read_waits_for_the_handler_not_just_mailbox_admission() {
        let ctrl = GateControl::new(true);
        let rt = Runtime::builder().native_workers(2).build();
        let (_, to) = rt
            .add(
                GatedReceiver {
                    queue: Queue { places: 1, bytes: 256 },
                    ctrl: ctrl.clone(),
                },
                "sink",
            )
            .unwrap();
        let inbox = InputInbox::on_runtime(to, &rt);
        assert!(inbox.push(make_ev(1, InputEventKind::FocusGained)));
        ctrl.wait_in_gate();
        let (tx, rx) = std::sync::mpsc::channel();
        let signal = ctrl.clone();
        inbox.after_inputs(crate::clipboard::Which::Copied, move |ok| {
            let in_gate = signal.shared.0.lock().unwrap().in_gate;
            tx.send((ok, in_gate)).unwrap();
        });
        let early = rx.recv_timeout(Duration::from_millis(100));
        ctrl.release();
        assert!(early.is_err());
        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), (true, false));
    }

    #[cfg(feature = "window")]
    fn copy_key() -> InputEventKind {
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: crate::host::MOD_CTRL,
            repeat: false,
        }
    }

    #[cfg(feature = "window")]
    fn paste_allowed(rt: &Runtime, inbox: &InputInbox) -> bool {
        let (tx, rx) = std::sync::mpsc::channel();
        inbox.after_inputs(crate::clipboard::Which::Copied, move |ok| tx.send(ok).unwrap());
        rt.run_until_settled(2000);
        rx.try_recv().unwrap()
    }

    #[cfg(feature = "window")]
    #[test]
    fn host_only_paste_cannot_reuse_text_after_a_refused_copy() {
        use crate::host::{MOD_CTRL, MycenaConfig, MycenaHost};
        let rt = Runtime::stepped(81);
        let ctrl = GateControl::new(false);
        let (_, to) = rt
            .add(
                GatedReceiver {
                    queue: Queue { places: 1, bytes: 256 },
                    ctrl: ctrl.clone(),
                },
                "sink",
            )
            .unwrap();
        let inbox = InputInbox::on_runtime_with_bounds(
            to,
            &rt,
            QueueBounds {
                max_inputs: 1,
                max_bytes: 1024,
            },
        );
        assert!(inbox.push(make_ev(1, InputEventKind::Clipboard { text: "old".into() })));
        assert!(!inbox.push(make_ev(2, copy_key())));
        rt.run_until_settled(2000);
        for repeat in [false, true] {
            assert!(inbox.push(make_ev(
                3,
                InputEventKind::KeyDown {
                    key: "v".into(),
                    modifiers: MOD_CTRL,
                    repeat
                }
            )));
            rt.run_until_settled(2000);
        }
        let mut host = MycenaHost::new(MycenaConfig::headless(320.0, 120.0));
        host.set_root_view(crate::view::text_input("field", ""));
        host.set_focus(Some("field".into()));
        for kind in ctrl.wait_for_count(3) {
            host.handle_input(make_ev(0, kind));
        }
        assert_eq!(host.input_value("field"), Some(""));
        assert!(inbox.push(make_ev(4, copy_key())));
        rt.run_until_settled(2000);
        let paste = InputEventKind::KeyDown {
            key: "v".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        };
        assert!(inbox.push(make_ev(5, paste.clone())));
        rt.run_until_settled(2000);
        assert_eq!(ctrl.wait_for_count(5).last(), Some(&paste));
    }

    #[cfg(feature = "window")]
    #[test]
    fn paste_barrier_sees_a_refused_copy_before_it() {
        let rt = Runtime::stepped(77);
        let (_, to) = rt
            .add(
                GatedReceiver {
                    queue: Queue { places: 1, bytes: 256 },
                    ctrl: GateControl::new(false),
                },
                "sink",
            )
            .unwrap();
        let inbox = InputInbox::on_runtime_with_bounds(
            to,
            &rt,
            QueueBounds {
                max_inputs: 1,
                max_bytes: 1024,
            },
        );
        assert!(inbox.push(make_ev(1, key("k"))));
        assert!(!inbox.push(make_ev(2, copy_key())));
        let (tx, rx) = std::sync::mpsc::channel();
        inbox.after_inputs(crate::clipboard::Which::Selected, move |ok| tx.send(ok).unwrap());
        rt.run_until_settled(2000);
        assert!(rx.try_recv().unwrap(), "the primary selection remains independent");
        assert!(
            !paste_allowed(&rt, &inbox),
            "the primary selection cannot consume a copy refusal"
        );
        assert!(!paste_allowed(&rt, &inbox), "key repeat must not bypass a refused copy");
        assert!(inbox.push(make_ev(3, copy_key())));
        assert!(paste_allowed(&rt, &inbox));
    }

    #[cfg(feature = "window")]
    #[test]
    fn paste_barrier_can_recover_after_an_unrelated_oversize_event() {
        let rt = Runtime::stepped(78);
        let (_, to) = rt
            .add(
                GatedReceiver {
                    queue: Queue { places: 1, bytes: 256 },
                    ctrl: GateControl::new(false),
                },
                "sink",
            )
            .unwrap();
        let inbox = InputInbox::on_runtime(to, &rt);
        assert!(inbox.push(make_ev(1, text(&"x".repeat(512)))));
        assert!(inbox.push(make_ev(2, copy_key())));
        assert!(paste_allowed(&rt, &inbox));
    }

    #[cfg(feature = "window")]
    #[test]
    fn paste_barrier_refuses_an_idle_removed_target() {
        let rt = Runtime::stepped(79);
        let (handle, to) = rt
            .add(
                GatedReceiver {
                    queue: Queue { places: 1, bytes: 256 },
                    ctrl: GateControl::new(false),
                },
                "sink",
            )
            .unwrap();
        let inbox = InputInbox::on_runtime(to, &rt);
        rt.run_until_settled(2000);
        rt.remove(handle);
        assert!(!paste_allowed(&rt, &inbox));
    }

    #[cfg(feature = "window")]
    #[test]
    fn paste_barrier_tracks_a_filter_when_a_rival_takes_the_last_place() {
        #[derive(Debug, Default, Clone, PartialEq, funga_stroma::State)]
        #[state(name = "input_test/Filter@1", key=())]
        struct Filtering;
        struct Filter(To<InputEvent>, bool);
        impl Plugin for Filter {
            type Face = To<InputEvent>;
            fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
                let incoming = s.private_message::<InputEvent>(());
                let state = s.private_state_with((), Filtering);
                let group = s.group(state).on_with(
                    incoming,
                    |m: In<InputEvent>, _: &Filtering, to: To<InputEvent>| {
                        let (event, asker) = m.into_parts();
                        to.hand_on(event, asker)
                    },
                    self.0,
                );
                if self.1 {
                    group.declines_on(&self.0);
                }
                Ok(incoming)
            }
        }
        for park in [false, true] {
            let rt = Runtime::builder().native_workers(3).build();
            let ctrl = GateControl::new(true);
            let (_, to) = rt
                .add(
                    GatedReceiver {
                        queue: Queue { places: 1, bytes: 256 },
                        ctrl: ctrl.clone(),
                    },
                    "sink",
                )
                .unwrap();
            let (_, filter) = rt.add(Filter(to, park), "filter").unwrap();
            let inbox = InputInbox::on_runtime(filter, &rt);
            to.try_send(make_ev(1, InputEventKind::FocusGained)).unwrap();
            ctrl.wait_in_gate();
            to.try_send(make_ev(2, text("rival"))).unwrap();
            assert!(inbox.push(make_ev(3, copy_key())));
            let (tx, rx) = std::sync::mpsc::channel();
            inbox.after_inputs(crate::clipboard::Which::Copied, move |ok| {
                let _ = tx.send(ok);
            });
            if park {
                let deadline = Instant::now() + Duration::from_secs(2);
                while rt.decline_counts().declined == 0 && Instant::now() < deadline {
                    std::thread::yield_now();
                }
                let parked = rt.decline_counts().declined > 0;
                let early = rx.try_recv();
                ctrl.release();
                assert!(parked);
                assert!(early.is_err());
                assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap());
            } else {
                let early = rx.recv_timeout(Duration::from_secs(2));
                ctrl.release();
                assert_eq!(early, Ok(false));
                // Releasing the gate does not free the rival's mailbox place.
                // Test recovery only after the receiver has consumed that event.
                assert_eq!(ctrl.wait_for_count(1), [text("rival")]);
            }
            assert!(inbox.push(make_ev(4, key("z"))));
            let expected = if park {
                vec![text("rival"), copy_key(), key("z")]
            } else {
                vec![text("rival"), key("z")]
            };
            assert_eq!(ctrl.wait_for_count(expected.len()), expected);
        }
    }

    #[test]
    fn admission_rejects_even_the_first_oversized_input() {
        let mut queue = InputQueue::with_bounds(QueueBounds {
            max_inputs: 4,
            max_bytes: 40,
        });
        assert!(!queue.push(make_ev(1, text("too large"))));
        assert_eq!(queue.total_bytes(), 0);
        assert!(queue.push(make_ev(2, key("k"))));
    }

    #[test]
    fn admission_detects_idle_receiver_removal() {
        let rt = Runtime::stepped(71);
        let (handle, to) = rt
            .add(
                GatedReceiver {
                    queue: Queue { places: 1, bytes: 256 },
                    ctrl: GateControl::new(false),
                },
                "sink",
            )
            .unwrap();
        let inbox = InputInbox::on_runtime(to, &rt);
        rt.run_until_settled(2000);
        rt.remove(handle);
        rt.run_until_settled(2000);
        assert!(inbox.is_closed());
        assert!(!inbox.push(make_ev(1, key("late"))));
    }

    #[test]
    fn admission_cancellation_before_first_poll_releases_the_queue() {
        let rt = Runtime::stepped(72);
        let (_, to) = rt
            .add(
                GatedReceiver {
                    queue: Queue { places: 1, bytes: 256 },
                    ctrl: GateControl::new(false),
                },
                "sink",
            )
            .unwrap();
        let inner = InboxInner::new(QueueBounds::default());
        let task = forward_loop(inner.clone(), to);
        assert!(inner.state.lock().queue.push(make_ev(1, key("first"))));
        drop(task);
        let st = inner.state.lock();
        assert!(st.receiver_closed);
        assert!(st.queue.is_empty());
    }

    #[test]
    fn admission_restores_the_same_key_after_a_rival_fills_the_last_place() {
        let rt = Runtime::stepped(73);
        let ctrl = GateControl::new(false);
        let (_, to) = rt
            .add(
                GatedReceiver {
                    queue: Queue { places: 1, bytes: 256 },
                    ctrl: ctrl.clone(),
                },
                "sink",
            )
            .unwrap();
        rt.run_until_settled(2000);
        let mut queue = InputQueue::default();
        for (seq, kind) in (1..).zip([key("a"), move_to(1.0), move_to(2.0), key("b")]) {
            assert!(queue.push(make_ev(seq, kind)));
        }
        let cost = queue.total_bytes();
        assert!(queue.drain_offer(|ev| {
            assert!(to.has_room());
            to.try_send(make_ev(0, text("rival"))).unwrap();
            assert_eq!(to.try_send(ev.clone()), Err(CallError::Full));
            Err(ev)
        }));
        assert_eq!(queue.total_bytes(), cost);
        for _ in 0..3 {
            rt.run_until_settled(2000);
            queue.drain_offer(|ev| to.try_send(ev.clone()).map_err(|_| ev));
        }
        rt.run_until_settled(2000);
        assert!(queue.is_empty());
        assert_eq!(
            ctrl.wait_for_count(4),
            [text("rival"), key("a"), move_to(2.0), key("b")]
        );
    }

    #[test]
    fn keys_stay_in_order_and_only_moves_and_wheel_steps_are_folded() {
        let mut q = InputQueue::default();
        let all = [
            text("a"),
            move_to(1.0),
            move_to(2.0),
            text("b"),
            text("b"),
            wheel(3.0),
            wheel(4.0),
            move_to(3.0),
        ];
        for (seq, kind) in (0..).zip(all) {
            assert!(q.push(make_ev(seq, kind)));
        }
        let mut got = Vec::new();
        // Immediate refusal restores the front event without losing it or changing accounting.
        let bytes_before = q.total_bytes();
        assert!(q.drain_offer(Err));
        assert_eq!(q.total_bytes(), bytes_before);
        let mut left = 3usize;
        assert!(q.drain_offer(|e| {
            if left == 0 {
                return Err(e);
            }
            left -= 1;
            got.push(e.kind);
            Ok(())
        }));
        assert!(!q.drain_offer(|e| {
            got.push(e.kind);
            Ok(())
        }));
        assert_eq!(
            got,
            [text("a"), move_to(2.0), text("b"), text("b"), wheel(7.0), move_to(3.0)]
        );
    }

    #[test]
    fn byte_limit_and_single_waiting_picture_bound_stalled_queue_including_in_flight() {
        let mut q = InputQueue::default();
        // First picture is queued; second waiting picture is refused while the first is queued.
        assert!(q.push(make_pic(1, 1024)));
        assert!(!q.push(make_pic(2, 1024)));
        assert_eq!(q.refused, 1);

        // Even while the first picture is in flight (popped for sending), a second picture is
        // still refused and total_bytes stays exact.
        let pic = q.take_next().unwrap();
        let expected_bytes = event_bytes(&pic);
        assert_eq!(q.total_count(), 1);
        assert_eq!(q.total_bytes(), expected_bytes);
        assert_eq!(q.total_pictures(), 1);
        assert!(!q.push(make_pic(3, 1024)));
        assert_eq!(q.refused, 2);

        // Restoring the refused picture keeps totals exact.
        q.restore_in_flight(pic);
        assert_eq!(q.total_count(), 1);
        assert_eq!(q.total_bytes(), expected_bytes);
        assert_eq!(q.total_pictures(), 1);

        // Drain the first picture; a new picture is accepted again.
        let mut drained = 0usize;
        assert!(!q.drain_offer(|_| {
            drained += 1;
            Ok(())
        }));
        assert_eq!(drained, 1);
        assert_eq!(q.total_bytes(), 0);
        assert_eq!(q.total_pictures(), 0);

        // Fill near the 64 MiB byte cap with text pastes; once past MAX_WAITING_INPUT_BYTES, events are refused.
        let chunk = "x".repeat(1024 * 1024);
        for seq in 0..80 {
            q.push(make_ev(seq, InputEventKind::Paste { text: chunk.clone() }));
        }
        assert!(q.refused > 2, "events past 64 MiB byte budget must be refused");
        assert!(q.total_bytes() <= MAX_WAITING_INPUT_BYTES);
    }

    #[test]
    fn rival_sender_taking_last_place_never_loses_window_input() {
        let ctrl = GateControl::new(true);
        let rt = Runtime::builder().native_workers(2).build();
        let (_h, to) = rt
            .add(
                GatedReceiver {
                    queue: Queue {
                        places: 1,
                        bytes: 65_536,
                    },
                    ctrl: ctrl.clone(),
                },
                "recv",
            )
            .unwrap();
        let inbox = InputInbox::on_runtime(to, &rt);

        // Block the receiver handler, then let a rival sender take the 1-place mailbox.
        to.try_send(make_ev(1, InputEventKind::FocusGained)).unwrap();
        ctrl.wait_in_gate();
        to.try_send(make_ev(2, text("rival-1"))).unwrap();

        // Push window keys while full.
        assert!(inbox.push(make_ev(3, key("a"))));
        assert!(inbox.push(make_ev(4, key("b"))));
        assert!(inbox.push(make_ev(5, key("c"))));

        // Unblock receiver while a rival sender concurrently competes for the 1-place slot.
        let rival_to = to;
        let rival = std::thread::spawn(move || {
            let mut sent = 0u64;
            for i in 0..50u64 {
                if rival_to.try_send(make_ev(100 + i, text("rival"))).is_ok() {
                    sent += 1;
                }
                std::thread::yield_now();
            }
            sent
        });
        ctrl.release();
        let rival_sent = rival.join().unwrap();

        // Every window key must arrive in exact relative order despite rival competition.
        let got = ctrl.wait_for_count(1 + 3 + rival_sent as usize);
        let keys: Vec<&str> = got
            .iter()
            .filter_map(|k| match k {
                InputEventKind::KeyDown { key, .. } => Some(key.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(keys, ["a", "b", "c"]);
        drop(inbox);
    }

    #[test]
    fn closing_receiver_while_full_wakes_task_and_frees_queue() {
        let ctrl = GateControl::new(true);
        let rt = Runtime::builder().native_workers(2).build();
        let (handle, to) = rt
            .add(
                GatedReceiver {
                    queue: Queue {
                        places: 1,
                        bytes: 65_536,
                    },
                    ctrl: ctrl.clone(),
                },
                "recv",
            )
            .unwrap();
        let inbox = InputInbox::on_runtime(to, &rt);

        to.try_send(make_ev(1, InputEventKind::FocusGained)).unwrap();
        ctrl.wait_in_gate();
        to.try_send(make_ev(2, text("filler"))).unwrap();

        for i in 0..10 {
            assert!(inbox.push(make_ev(10 + i, text("waiting"))));
        }
        // Let the forwarder task park on `to.send`.
        let deadline = Instant::now() + Duration::from_secs(2);
        while inbox.inner.state.lock().queue.in_flight.is_none() {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }

        // Start removing the receiver plugin while the mailbox is full and stalled; once the
        // blocked handler exits, the actor stops without draining the full mailbox and closes it.
        handle.remove();
        ctrl.release();

        // The forwarder task wakes with Gone, marks closed, and frees all buffered events.
        let deadline = Instant::now() + Duration::from_secs(2);
        while !inbox.is_closed() {
            assert!(Instant::now() < deadline, "inbox did not close after receiver removal");
            std::thread::sleep(Duration::from_millis(2));
        }
        {
            let st = inbox.inner.state.lock();
            assert_eq!(st.queue.total_count(), 0);
            assert_eq!(st.queue.total_bytes(), 0);
        }
        // Subsequent pushes drop cleanly without retaining bytes.
        assert!(!inbox.push(make_ev(99, text("after-close"))));
        assert_eq!(inbox.inner.state.lock().queue.total_bytes(), 0);
    }

    #[test]
    fn dropping_inbox_while_full_cancels_wait_and_frees_queue() {
        let ctrl = GateControl::new(true);
        let rt = Runtime::builder().native_workers(2).build();
        let (_h, to) = rt
            .add(
                GatedReceiver {
                    queue: Queue {
                        places: 1,
                        bytes: 65_536,
                    },
                    ctrl: ctrl.clone(),
                },
                "recv",
            )
            .unwrap();
        let inbox = InputInbox::on_runtime(to, &rt);
        let inner = Arc::clone(&inbox.inner);

        to.try_send(make_ev(1, InputEventKind::FocusGained)).unwrap();
        ctrl.wait_in_gate();
        to.try_send(make_ev(2, text("filler"))).unwrap();

        for i in 0..8 {
            assert!(inbox.push(make_ev(10 + i, text("queued"))));
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while inner.state.lock().queue.in_flight.is_none() {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }

        // Drop the window's InputInbox while the receiver is STILL stalled and full!
        drop(inbox);

        // The task cancels `to.send` immediately, clears in-flight/waiting, and exits while rt stays alive.
        let deadline = Instant::now() + Duration::from_secs(2);
        while !inner.state.lock().receiver_closed {
            assert!(Instant::now() < deadline, "forwarder task did not exit on inbox drop");
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(inner.state.lock().queue.total_count(), 0);
        assert_eq!(inner.state.lock().queue.total_bytes(), 0);
        ctrl.release();
    }

    #[test]
    fn bounds_hold_across_refusal_and_too_large_event_does_not_wedge_stream() {
        let ctrl = GateControl::new(true);
        let rt = Runtime::builder().native_workers(2).build();
        // Tiny 256-byte mailbox budget so a 1 KiB paste triggers CallError::TooLarge while normal keys fit.
        let (_h, to) = rt
            .add(
                GatedReceiver {
                    queue: Queue { places: 1, bytes: 256 },
                    ctrl: ctrl.clone(),
                },
                "recv",
            )
            .unwrap();
        let bounds = QueueBounds {
            max_inputs: 4,
            max_bytes: 2048,
        };
        let inbox = InputInbox::on_runtime_with_bounds(to, &rt, bounds);

        to.try_send(make_ev(1, InputEventKind::FocusGained)).unwrap();
        ctrl.wait_in_gate();
        to.try_send(make_ev(2, text("fill"))).unwrap();

        // Push a 128-byte paste that fits in the 256-byte mailbox so it stays in flight while
        // the 1-place mailbox is full; a 1900-byte paste then exceeds the 2048-byte inbox budget.
        let small_paste = InputEventKind::Paste { text: "x".repeat(128) };
        assert!(inbox.push(make_ev(3, small_paste.clone())));
        let deadline = Instant::now() + Duration::from_secs(2);
        while inbox.inner.state.lock().queue.in_flight.is_none() {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert!(
            !inbox.push(make_ev(4, InputEventKind::Paste { text: "y".repeat(1900) })),
            "byte limit must include in-flight event"
        );
        assert_eq!(inbox.refused(), 1);
        assert!(inbox.inner.state.lock().queue.total_bytes() <= bounds.max_bytes);

        // Next, queue a 1 KiB paste (fits in the inbox budget, exceeds the 256-byte receiver limit
        // with CallError::TooLarge) followed by a small key; the key must still arrive in order.
        assert!(inbox.push(make_ev(5, InputEventKind::Paste { text: "t".repeat(1024) })));
        assert!(inbox.push(make_ev(6, key("z"))));
        ctrl.release();

        let got = ctrl.wait_for_count(3);
        assert_eq!(got, [text("fill"), small_paste, key("z")]);
        let deadline = Instant::now() + Duration::from_secs(2);
        while inbox.inner.state.lock().queue.total_bytes() != 0 {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        drop(inbox);
    }

    #[test]
    fn folded_moves_keep_key_order_while_front_is_in_flight() {
        let ctrl = GateControl::new(true);
        let rt = Runtime::builder().native_workers(2).build();
        let (_h, to) = rt
            .add(
                GatedReceiver {
                    queue: Queue {
                        places: 1,
                        bytes: 65_536,
                    },
                    ctrl: ctrl.clone(),
                },
                "recv",
            )
            .unwrap();
        let inbox = InputInbox::on_runtime(to, &rt);

        to.try_send(make_ev(1, InputEventKind::FocusGained)).unwrap();
        ctrl.wait_in_gate();
        to.try_send(make_ev(2, text("fill"))).unwrap();

        // First key enters in-flight wait on the full mailbox.
        assert!(inbox.push(make_ev(3, key("a"))));
        let deadline = Instant::now() + Duration::from_secs(2);
        while inbox.inner.state.lock().queue.in_flight.is_none() {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }

        // Subsequent moves fold with each other, never across keys.
        assert!(inbox.push(make_ev(4, move_to(1.0))));
        assert!(inbox.push(make_ev(5, move_to(2.0))));
        assert!(inbox.push(make_ev(6, key("b"))));
        assert!(inbox.push(make_ev(7, move_to(3.0))));
        assert!(inbox.push(make_ev(8, move_to(4.0))));
        assert!(inbox.push(make_ev(9, key("c"))));

        ctrl.release();
        let got = ctrl.wait_for_count(6);
        assert_eq!(
            got,
            [text("fill"), key("a"), move_to(2.0), key("b"), move_to(4.0), key("c")]
        );
        drop(inbox);
    }

    #[test]
    #[ignore = "latency measurement helper"]
    fn measure_key_delay_while_receiver_busy_after() {
        let ctrl = GateControl::new(true);
        let rt = Runtime::builder().native_workers(2).build();
        let (_h, to) = rt
            .add(
                GatedReceiver {
                    queue: Queue {
                        places: 1,
                        bytes: 65_536,
                    },
                    ctrl: ctrl.clone(),
                },
                "probe",
            )
            .unwrap();
        let inbox = InputInbox::on_runtime(to, &rt);

        let mut samples_us = Vec::new();
        for seq in 0..40u64 {
            {
                let (lock, _) = &*ctrl.shared;
                let mut st = lock.lock().unwrap();
                st.blocked = true;
                st.in_gate = false;
                st.received.clear();
                st.freed_at = None;
                st.key_at = None;
            }
            to.try_send(make_ev(seq * 10, InputEventKind::FocusGained)).unwrap();
            ctrl.wait_in_gate();
            to.try_send(make_ev(seq * 10 + 1, InputEventKind::FocusLost)).unwrap();

            assert!(inbox.push(make_ev(seq * 10 + 2, key("a"))));
            // Wait until the forwarder task has parked on `to.send` (same point as WaitUntil before).
            while inbox.inner.state.lock().queue.in_flight.is_none() {
                std::thread::yield_now();
            }
            std::thread::sleep(Duration::from_micros(500));
            ctrl.release();

            let _ = ctrl.wait_for_count(2);
            let (lock, _) = &*ctrl.shared;
            let st = lock.lock().unwrap();
            let delay = st.key_at.unwrap().saturating_duration_since(st.freed_at.unwrap());
            samples_us.push(delay.as_micros());
        }
        samples_us.sort_unstable();
        let median = samples_us[samples_us.len() / 2];
        let p95 = samples_us[(samples_us.len() * 95) / 100];
        let max = *samples_us.last().unwrap();
        eprintln!(
            "AFTER (To::send wake, n={}): median={median}us p95={p95}us max={max}us",
            samples_us.len()
        );
        drop(inbox);
    }
}
