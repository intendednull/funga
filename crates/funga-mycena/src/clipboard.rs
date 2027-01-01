//! The system's clipboard. Whoever holds it is another program, which may be slow or hang, so a thread of its own talks to it
//! and nobody waits: what is copied is handed over, and what is asked for comes with a callback.
//!
//! On X11 there are two: the one of Ctrl+C, and the one ("primary") that holds what is selected and is pasted with the
//! middle button.

use crate::host::CopySink;
use crate::proto::MAX_PASTE_IMAGE_BYTES;
use arboard::{Clipboard, ImageData};
use parking_lot::{Condvar, Mutex};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Instant;

/// Maximum queued paste requests waiting behind a slow or hung system clipboard.
///
/// Copies are bounded separately to at most one waiting text per clipboard (`Copied` and
/// `Selected`), with newer copies replacing older unstarted ones.
pub(crate) const MAX_QUEUED_GETS: usize = 32;

#[derive(Clone, Copy, Debug)]
pub(crate) struct QueueLimits {
    pub(crate) max_gets: usize,
    pub(crate) max_text_bytes: usize,
}

impl Default for QueueLimits {
    fn default() -> Self {
        Self {
            max_gets: MAX_QUEUED_GETS,
            max_text_bytes: 64 * 1024 * 1024,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestRefused {
    Busy,
    Closed,
}

/// What somebody put there.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Held {
    pub text: Option<String>,
    /// Only if there is no text.
    pub picture: Option<Picture>,
}

/// Without its `png` it could not be taken, as [`crate::proto::PastedImage`] says.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Picture {
    pub png: Vec<u8>,
    pub width: u32,
    pub height: u32,
}

impl std::fmt::Debug for Picture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Picture({}x{}, {} bytes)", self.width, self.height, self.png.len())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Which {
    Copied,
    Selected,
}

/// What is said to whoever asks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Said {
    /// There is no text; perhaps there is a picture, which takes longer. The answer still comes.
    Later,
    /// The answer. `None`: it could not be asked.
    Holds(Option<Held>),
}

type Answer = Box<dyn FnMut(Said) + Send>;

/// Dropping this handle cancels a queued clipboard read that nobody waits for any more, removing
/// its callback from the queue immediately even if the worker thread is stalled.
pub(crate) struct PendingGet {
    cancelled: Arc<AtomicBool>,
    queue: Arc<AskQueue>,
}

impl Drop for PendingGet {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        self.queue.cancel();
    }
}

enum Ask {
    Put(Which, String),
    Get(GetAsk),
}

struct GetAsk {
    which: Which,
    answer: Answer,
    cancelled: Option<Arc<AtomicBool>>,
    expires_at: Option<Instant>,
    /// When set, unavailable answers report an empty [`Held`] so a window clears the host's
    /// internal clipboard instead of pasting stale text copied earlier in the app.
    clear_on_unavailable: bool,
}

impl GetAsk {
    fn reply(&mut self, queue: &AskQueue, said: Said) {
        if self.cancelled.as_ref().is_some_and(|c| c.load(Ordering::Acquire)) {
            return;
        }
        let unavailable = queue.state.lock().closed || self.expires_at.is_some_and(|t| Instant::now() >= t);
        let said = match said {
            Said::Later if unavailable => return,
            Said::Later => {
                // The window now times the image phase and can cancel it.
                self.expires_at = None;
                Said::Later
            }
            Said::Holds(_) if unavailable => self.unavailable_said(),
            answer => answer,
        };
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| (self.answer)(said))).is_err() {
            funga_stroma::log("mycena: clipboard callback panicked");
        }
    }

    fn is_stale(&self, now: Instant) -> bool {
        self.cancelled.as_ref().is_some_and(|c| c.load(Ordering::Acquire))
            || self.expires_at.is_some_and(|deadline| deadline <= now)
    }

    fn unavailable_said(&self) -> Said {
        if self.clear_on_unavailable {
            Said::Holds(Some(Held::default()))
        } else {
            Said::Holds(None)
        }
    }
}

// A replaced copy can answer several earlier reads. Share the text until
// each callback is ready so a stalled producer never clones it per reader.
struct Ready {
    which: Which,
    text: Option<Arc<String>>,
    reads: VecDeque<GetAsk>,
}

struct QueueState {
    asks: VecDeque<Ask>,
    ready: VecDeque<Ready>,
    queued_gets: usize,
    closed: bool,
    busy_refused: u64,
}

struct AskQueue {
    limits: QueueLimits,
    state: Mutex<QueueState>,
    wake: Condvar,
    answers: Condvar,
}

impl AskQueue {
    fn new(limits: QueueLimits) -> Self {
        Self {
            limits,
            state: Mutex::new(QueueState {
                asks: VecDeque::new(),
                ready: VecDeque::new(),
                queued_gets: 0,
                closed: false,
                busy_refused: 0,
            }),
            wake: Condvar::new(),
            answers: Condvar::new(),
        }
    }

    fn prune_stale_locked(state: &mut QueueState, now: Instant) -> Vec<GetAsk> {
        let mut stale = Vec::new();
        let mut i = 0;
        while let Some(ask) = state.asks.get(i) {
            if matches!(ask, Ask::Get(g) if g.is_stale(now)) {
                if let Some(Ask::Get(g)) = state.asks.remove(i) {
                    state.queued_gets = state.queued_gets.saturating_sub(1);
                    stale.push(g);
                }
            } else {
                i += 1;
            }
        }
        for batch in &mut state.ready {
            let mut pos = 0;
            while let Some(req) = batch.reads.get(pos) {
                if req.is_stale(now) {
                    if let Some(req) = batch.reads.remove(pos) {
                        state.queued_gets = state.queued_gets.saturating_sub(1);
                        stale.push(req);
                    }
                } else {
                    pos += 1;
                }
            }
        }
        state.ready.retain(|b| !b.reads.is_empty());
        stale
    }

    fn note_busy_refused_locked(state: &mut QueueState) {
        state.busy_refused = state.busy_refused.saturating_add(1);
        if state.busy_refused.is_power_of_two() {
            funga_stroma::log(&format!(
                "mycena: the clipboard is busy; {} paste request(s) were refused",
                state.busy_refused
            ));
        }
    }

    fn push_put(&self, which: Which, text: &str) {
        if text.len() > self.limits.max_text_bytes {
            funga_stroma::log("mycena: clipboard copy exceeds the byte limit, previous copy retained");
            return;
        }
        let text = text.to_owned();
        let mut state = self.state.lock();
        if state.closed {
            return;
        }
        let stale = Self::prune_stale_locked(&mut state, Instant::now());
        // Copy A, read, copy B: B replaces the pending OS write, but
        // the intervening read must still observe A.
        if let Some(pos) = state
            .asks
            .iter()
            .position(|ask| matches!(ask, Ask::Put(w, _) if *w == which))
            && let Some(Ask::Put(_, old)) = state.asks.remove(pos)
        {
            let mut reads = VecDeque::new();
            let mut i = pos;
            while let Some(ask) = state.asks.get(i) {
                if matches!(ask, Ask::Get(g) if g.which == which) {
                    if let Some(Ask::Get(g)) = state.asks.remove(i) {
                        reads.push_back(g);
                    }
                } else {
                    i += 1;
                }
            }
            if !reads.is_empty() {
                let retained = state
                    .ready
                    .iter()
                    .filter(|r| r.which == which)
                    .filter_map(|r| r.text.as_ref())
                    .map(|s| s.len())
                    .sum::<usize>();
                let snapshot = if retained.saturating_add(old.len()) <= self.limits.max_text_bytes {
                    Some(Arc::new(old))
                } else {
                    funga_stroma::log("mycena: clipboard answers at the byte limit, paste unavailable");
                    None
                };
                state.ready.push_back(Ready {
                    which,
                    text: snapshot,
                    reads,
                });
                self.answers.notify_one();
            }
        }
        state.asks.push_back(Ask::Put(which, text));
        self.wake.notify_one();
        drop(state);
        drop(stale);
    }

    fn push_get(
        &self,
        which: Which,
        answer: Answer,
        cancelled: Option<Arc<AtomicBool>>,
        expires_at: Option<Instant>,
        clear_on_unavailable: bool,
    ) -> Result<(), (Answer, RequestRefused)> {
        let (result, stale) = {
            let mut state = self.state.lock();
            let stale = Self::prune_stale_locked(&mut state, Instant::now());
            if state.closed {
                (Err((answer, RequestRefused::Closed)), stale)
            } else if state.queued_gets >= self.limits.max_gets {
                Self::note_busy_refused_locked(&mut state);
                (Err((answer, RequestRefused::Busy)), stale)
            } else {
                state.queued_gets = state.queued_gets.saturating_add(1);
                state.asks.push_back(Ask::Get(GetAsk {
                    which,
                    answer,
                    cancelled,
                    expires_at,
                    clear_on_unavailable,
                }));
                self.wake.notify_one();
                (Ok(()), stale)
            }
        };
        drop(stale);
        result
    }

    fn cancel(&self) {
        // PendingGet has set the flag. Sweep both waiting queues and drop
        // callbacks only after releasing the lock.
        let stale = Self::prune_stale_locked(&mut self.state.lock(), Instant::now());
        drop(stale);
    }

    fn pop_wait(&self) -> Option<Ask> {
        loop {
            let skipped = {
                let mut state = self.state.lock();
                loop {
                    let Some(ask) = state.asks.pop_front() else {
                        if state.closed {
                            return None;
                        }
                        self.wake.wait(&mut state);
                        continue;
                    };
                    match ask {
                        Ask::Put(which, text) => return Some(Ask::Put(which, text)),
                        Ask::Get(req) => {
                            state.queued_gets = state.queued_gets.saturating_sub(1);
                            if req.is_stale(Instant::now()) {
                                break req;
                            }
                            return Some(Ask::Get(req));
                        }
                    }
                }
            };
            drop(skipped);
        }
    }

    fn begin_close(&self) {
        let mut state = self.state.lock();
        state.closed = true;
        for batch in &mut state.ready {
            batch.text = None;
        }
        let mut i = 0;
        while let Some(ask) = state.asks.get(i) {
            if matches!(ask, Ask::Get(_)) {
                if let Some(Ask::Get(req)) = state.asks.remove(i) {
                    state.ready.push_back(Ready {
                        which: req.which,
                        text: None,
                        reads: VecDeque::from([req]),
                    });
                }
            } else {
                i += 1;
            }
        }
        self.wake.notify_all();
        self.answers.notify_all();
    }

    fn abandon_remaining(&self) {
        let mut state = self.state.lock();
        state.queued_gets = 0;
        let discarded = (std::mem::take(&mut state.asks), std::mem::take(&mut state.ready));
        drop(state);
        drop(discarded);
    }

    fn next_answer(&self) -> Option<(GetAsk, Option<Arc<String>>)> {
        let mut state = self.state.lock();
        loop {
            if let Some(batch) = state.ready.front_mut() {
                let req = batch.reads.pop_front()?;
                let text = batch.text.clone();
                if batch.reads.is_empty() {
                    state.ready.pop_front();
                }
                state.queued_gets = state.queued_gets.saturating_sub(1);
                return Some((req, text));
            }
            if state.closed {
                return None;
            }
            self.answers.wait(&mut state);
        }
    }
}

pub(crate) enum GetOutcome {
    Held(Held),
    /// No system clipboard has ever been opened on this desktop (host's own clipboard may stand in).
    NoClipboard,
    /// A system clipboard was opened earlier but could not be reached now.
    Unavailable,
}

pub(crate) trait ClipboardBackend: Send + 'static {
    fn put(&mut self, which: Which, text: String);
    fn get(&mut self, which: Which, later: &mut dyn FnMut()) -> GetOutcome;
}

struct ArboardBackend {
    open: Option<Clipboard>,
    ever_opened: bool,
}

impl ArboardBackend {
    fn new() -> Self {
        Self {
            open: None,
            ever_opened: false,
        }
    }

    fn ensure_open(&mut self) -> Option<&mut Clipboard> {
        if self.open.is_none() {
            match Clipboard::new() {
                Ok(c) => {
                    self.ever_opened = true;
                    self.open = Some(c);
                }
                Err(e) => {
                    funga_stroma::log(&format!("mycena: the clipboard can't be opened: {e}"));
                }
            }
        }
        self.open.as_mut()
    }
}

impl ClipboardBackend for ArboardBackend {
    fn put(&mut self, which: Which, text: String) {
        let Some(clipboard) = self.ensure_open() else {
            return;
        };
        match put(clipboard, which, text) {
            // Some desktops have none for what is selected.
            Ok(()) | Err(arboard::Error::ClipboardNotSupported) => {}
            Err(e) => {
                funga_stroma::log(&format!("mycena: what was copied did not reach the clipboard: {e}"));
                // Perhaps the connection is gone; the next one opens another.
                self.open = None;
            }
        }
    }

    fn get(&mut self, which: Which, later: &mut dyn FnMut()) -> GetOutcome {
        let ever_opened = self.ever_opened;
        let Some(clipboard) = self.ensure_open() else {
            return if ever_opened {
                GetOutcome::Unavailable
            } else {
                GetOutcome::NoClipboard
            };
        };
        GetOutcome::Held(get(clipboard, which, later))
    }
}

pub struct SystemClipboard {
    queue: Arc<AskQueue>,
    finished: Mutex<Option<mpsc::Receiver<()>>>,
}

impl SystemClipboard {
    /// Nothing is opened before somebody copies or pastes.
    pub fn new() -> std::io::Result<Self> {
        Self::with_backend(ArboardBackend::new(), QueueLimits::default())
    }

    pub(crate) fn with_backend<B: ClipboardBackend>(backend: B, limits: QueueLimits) -> std::io::Result<Self> {
        let queue = Arc::new(AskQueue::new(limits));
        // outside the runtime: the OS clipboard and callbacks can each
        // block independently. Disconnection signals both workers exited.
        let (done, finished) = mpsc::channel();
        let worker_queue = queue.clone();
        let worker_done = done.clone();
        std::thread::Builder::new()
            .name("clipboard".to_owned())
            .spawn(move || {
                serve(worker_queue, backend);
                drop(worker_done);
            })?;
        let replies = queue.clone();
        if let Err(err) = std::thread::Builder::new()
            .name("clipboard answers".to_owned())
            .spawn(move || {
                while let Some((mut req, text)) = replies.next_answer() {
                    if req.is_stale(Instant::now()) {
                        continue;
                    }
                    let said = match text {
                        Some(text) => Said::Holds(Some(Held {
                            text: (!text.is_empty()).then(|| Arc::unwrap_or_clone(text)),
                            picture: None,
                        })),
                        None => req.unavailable_said(),
                    };
                    req.reply(&replies, said);
                }
                drop(done);
            })
        {
            queue.begin_close();
            return Err(err);
        }
        Ok(Self {
            queue,
            finished: Mutex::new(Some(finished)),
        })
    }

    /// `answer` is called from another thread, soon or late, or never if whoever holds the clipboard hangs.
    /// If the paste queue behind a stalled clipboard is full or the clipboard is closed, `answer` is called
    /// immediately with `Said::Holds(None)`.
    pub fn get(&self, which: Which, answer: impl FnMut(Said) + Send + 'static) {
        if let Err((mut refused, _)) = self.queue.push_get(which, Box::new(answer), None, None, false) {
            refused(Said::Holds(None));
        }
    }

    /// Enqueue a window paste read that expires after `deadline` while waiting in the queue and
    /// cancels immediately when the returned [`PendingGet`] is dropped. Returns `Err(RequestRefused)`
    /// at once if the paste queue is full or the clipboard is closed.
    pub(crate) fn request_for(
        &self,
        which: Which,
        deadline: Instant,
        answer: impl FnMut(Said) + Send + 'static,
    ) -> Result<PendingGet, RequestRefused> {
        let cancelled = Arc::new(AtomicBool::new(false));
        self.queue
            .push_get(
                which,
                Box::new(answer),
                Some(Arc::clone(&cancelled)),
                Some(deadline),
                true,
            )
            .map_err(|(_, why)| why)?;
        Ok(PendingGet {
            cancelled,
            queue: Arc::clone(&self.queue),
        })
    }

    /// What was copied is offered to a clipboard manager, if one runs, so that it is there when we are gone. That waits half a
    /// second at most; if another program holds us up, it is left.
    pub fn close(&self) {
        let Some(finished) = self.finished.lock().take() else {
            return;
        };
        self.queue.begin_close();
        if matches!(
            finished.recv_timeout(std::time::Duration::from_millis(500)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ) {
            self.queue.abandon_remaining();
        }
    }
}

impl Drop for SystemClipboard {
    fn drop(&mut self) {
        self.close();
    }
}

impl CopySink for SystemClipboard {
    fn copied(&self, text: &str) {
        self.queue.push_put(Which::Copied, text);
    }

    fn selected(&self, text: &str) {
        if cfg!(all(unix, not(target_os = "macos"))) {
            self.queue.push_put(Which::Selected, text);
        }
    }
}

fn serve(queue: Arc<AskQueue>, mut backend: impl ClipboardBackend) {
    while let Some(ask) = queue.pop_wait() {
        match ask {
            Ask::Put(which, text) => backend.put(which, text),
            Ask::Get(mut req) => {
                if req.is_stale(Instant::now()) {
                    continue;
                }
                let outcome = backend.get(req.which, &mut || req.reply(&queue, Said::Later));
                let said = match outcome {
                    GetOutcome::Held(held)
                        if held
                            .text
                            .as_ref()
                            .is_some_and(|t| t.len() > queue.limits.max_text_bytes) =>
                    {
                        funga_stroma::log("mycena: clipboard text exceeds the byte limit");
                        req.unavailable_said()
                    }
                    GetOutcome::Held(held) => Said::Holds(Some(held)),
                    GetOutcome::NoClipboard => Said::Holds(None),
                    GetOutcome::Unavailable => req.unavailable_said(),
                };
                req.reply(&queue, said);
            }
        }
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
fn put(c: &mut Clipboard, which: Which, text: String) -> Result<(), arboard::Error> {
    use arboard::{LinuxClipboardKind, SetExtLinux};
    let kind = if which == Which::Copied {
        LinuxClipboardKind::Clipboard
    } else {
        LinuxClipboardKind::Primary
    };
    c.set().clipboard(kind).text(text)
}

#[cfg(not(all(unix, not(target_os = "macos"))))]
fn put(c: &mut Clipboard, _: Which, text: String) -> Result<(), arboard::Error> {
    c.set_text(text)
}

fn get(c: &mut Clipboard, which: Which, later: impl FnOnce()) -> Held {
    #[cfg(all(unix, not(target_os = "macos")))]
    if which == Which::Selected {
        use arboard::{GetExtLinux, LinuxClipboardKind};
        return Held {
            text: c.get().clipboard(LinuxClipboardKind::Primary).text().ok(),
            picture: None,
        };
    }
    let _ = which;
    match c.get_text() {
        Ok(text) if !text.is_empty() => Held {
            text: Some(text),
            picture: None,
        },
        _ => {
            later();
            let picture = match c.get_image() {
                Ok(image) => Some(png_of(&image).unwrap_or_default()),
                Err(arboard::Error::ConversionFailure) => Some(Picture::default()),
                Err(_) => None,
            };
            Held { text: None, picture }
        }
    }
}

/// `None`: it is no picture. One that is larger than the host takes has its size only.
fn png_of(image: &ImageData<'_>) -> Option<Picture> {
    let (width, height) = (u32::try_from(image.width).ok()?, u32::try_from(image.height).ok()?);
    let mut png = Vec::new();
    let mut encoder = png::Encoder::new(&mut png, width, height);
    encoder.set_color(png::ColorType::Rgba);
    encoder.set_depth(png::BitDepth::Eight);
    // Somebody waits for it, and it may have a slow way before it. Measured (`examples/pasted_picture.rs`): faster ones make it up to
    // twelve times as large, and slower ones take seconds for a photo.
    encoder.set_compression(png::Compression::Fast);
    encoder.set_deflate_compression(png::DeflateCompression::Level(1));
    let mut writer = encoder.write_header().ok()?;
    writer.write_image_data(&image.bytes).ok()?;
    writer.finish().ok()?;
    if png.len() > MAX_PASTE_IMAGE_BYTES {
        funga_stroma::log(&format!(
            "mycena: a picture of {width}x{height} on the clipboard is too large to be pasted ({} bytes)",
            png.len()
        ));
        png = Vec::new();
    }
    png.shrink_to_fit();
    Some(Picture { png, width, height })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum FakeOp {
        Put(Which, String),
        Get(Which),
    }

    struct FakeState {
        stalled: bool,
        in_stall: bool,
        copied: Option<String>,
        selected: Option<String>,
        mode: FakeMode,
        ops: Vec<FakeOp>,
    }

    #[derive(Clone, Copy)]
    enum FakeMode {
        Normal,
        NoClipboard,
        Unavailable,
    }

    #[derive(Clone)]
    struct FakeControl {
        state: Arc<Mutex<FakeState>>,
        entered_stall: Arc<Condvar>,
        release_stall: Arc<Condvar>,
    }

    impl FakeControl {
        fn new(stalled: bool) -> (Self, FakeBackend) {
            let state = Arc::new(Mutex::new(FakeState {
                stalled,
                in_stall: false,
                copied: None,
                selected: None,
                mode: FakeMode::Normal,
                ops: Vec::new(),
            }));
            let entered_stall = Arc::new(Condvar::new());
            let release_stall = Arc::new(Condvar::new());
            let ctrl = Self {
                state: Arc::clone(&state),
                entered_stall: Arc::clone(&entered_stall),
                release_stall: Arc::clone(&release_stall),
            };
            let backend = FakeBackend {
                state,
                entered_stall,
                release_stall,
            };
            (ctrl, backend)
        }

        fn wait_until_stalled(&self) {
            let mut st = self.state.lock();
            while !st.in_stall {
                self.entered_stall.wait(&mut st);
            }
        }

        fn release(&self) {
            let mut st = self.state.lock();
            st.stalled = false;
            self.release_stall.notify_all();
        }

        fn set_mode(&self, mode: FakeMode) {
            self.state.lock().mode = mode;
        }

        fn ops(&self) -> Vec<FakeOp> {
            self.state.lock().ops.clone()
        }
    }

    struct FakeBackend {
        state: Arc<Mutex<FakeState>>,
        entered_stall: Arc<Condvar>,
        release_stall: Arc<Condvar>,
    }

    impl FakeBackend {
        fn maybe_stall(&self) {
            let mut st = self.state.lock();
            if st.stalled {
                st.in_stall = true;
                self.entered_stall.notify_all();
                while st.stalled {
                    self.release_stall.wait(&mut st);
                }
                st.in_stall = false;
            }
        }
    }

    impl ClipboardBackend for FakeBackend {
        fn put(&mut self, which: Which, text: String) {
            self.maybe_stall();
            let mut st = self.state.lock();
            st.ops.push(FakeOp::Put(which, text.clone()));
            match which {
                Which::Copied => st.copied = Some(text),
                Which::Selected => st.selected = Some(text),
            }
        }

        fn get(&mut self, which: Which, _later: &mut dyn FnMut()) -> GetOutcome {
            self.maybe_stall();
            let mut st = self.state.lock();
            st.ops.push(FakeOp::Get(which));
            match st.mode {
                FakeMode::Normal => {
                    let text = match which {
                        Which::Copied => st.copied.clone(),
                        Which::Selected => st.selected.clone(),
                    };
                    GetOutcome::Held(Held { text, picture: None })
                }
                FakeMode::NoClipboard => GetOutcome::NoClipboard,
                FakeMode::Unavailable => GetOutcome::Unavailable,
            }
        }
    }

    #[test]
    fn a_picture_becomes_a_png() {
        let image = ImageData {
            width: 2,
            height: 1,
            bytes: vec![255, 0, 0, 255, 0, 0, 255, 128].into(),
        };
        let p = png_of(&image).unwrap();
        assert_eq!((p.width, p.height), (2, 1));
        let mut reader = png::Decoder::new(std::io::Cursor::new(&p.png)).read_info().unwrap();
        let mut pixels = vec![0; reader.output_buffer_size().unwrap()];
        reader.next_frame(&mut pixels).unwrap();
        assert_eq!(pixels, [255, 0, 0, 255, 0, 0, 255, 128]);
        assert_eq!(
            png_of(&ImageData {
                width: 2,
                height: 2,
                bytes: vec![0; 4].into()
            }),
            None,
            "too few pixels"
        );
    }

    #[test]
    fn read_blocked_in_backend_cannot_paste_after_shutdown() {
        let (ctrl, backend) = FakeControl::new(true);
        ctrl.state.lock().copied = Some("stale".into());
        let cb = SystemClipboard::with_backend(backend, QueueLimits::default()).unwrap();
        let (tx, rx) = mpsc::channel();
        let _pending = cb
            .request_for(Which::Copied, Instant::now() + Duration::from_secs(5), move |v| {
                tx.send(v).unwrap()
            })
            .unwrap();
        ctrl.wait_until_stalled();
        cb.close();
        ctrl.release();
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            Said::Holds(Some(Held::default()))
        );
    }

    #[test]
    fn oversized_copy_preserves_the_previous_accepted_text() {
        let (ctrl, backend) = FakeControl::new(true);
        let cb = SystemClipboard::with_backend(
            backend,
            QueueLimits {
                max_text_bytes: 4,
                ..Default::default()
            },
        )
        .unwrap();
        cb.copied("gate");
        ctrl.wait_until_stalled();
        cb.copied("keep");
        cb.copied("ééé");
        ctrl.release();
        cb.close();
        assert_eq!(
            ctrl.ops(),
            [
                FakeOp::Put(Which::Copied, "gate".into()),
                FakeOp::Put(Which::Copied, "keep".into())
            ]
        );
    }

    #[test]
    fn oversized_clipboard_read_is_unavailable() {
        let (ctrl, backend) = FakeControl::new(false);
        ctrl.state.lock().copied = Some("ééé".into());
        let cb = SystemClipboard::with_backend(
            backend,
            QueueLimits {
                max_text_bytes: 4,
                ..Default::default()
            },
        )
        .unwrap();
        let (tx, rx) = mpsc::channel();
        let _pending = cb
            .request_for(Which::Copied, Instant::now() + Duration::from_secs(2), move |v| {
                tx.send(v).unwrap()
            })
            .unwrap();
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            Said::Holds(Some(Held::default()))
        );
    }

    #[test]
    fn admission_an_intervening_sender_cannot_change_the_pasted_text() {
        use crate::host::{MOD_CTRL, MycenaConfig, MycenaHost};
        use crate::proto::{InputEvent, InputEventKind};
        use crate::view::text_input;

        let mut host = MycenaHost::new(MycenaConfig::headless(320.0, 120.0));
        host.set_root_view(text_input("field", ""));
        host.set_focus(Some("field".into()));
        let by = InputEventKind::KeyDown {
            key: "v".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        };
        let held = Held {
            text: Some("requested".into()),
            picture: None,
        };
        let mut send = |kind| {
            host.handle_input(InputEvent { seq: 0, ts_ns: 0, kind });
        };
        for kind in crate::window::with_clipboard(by, Some(held)) {
            send(InputEventKind::Clipboard { text: "rival".into() });
            send(kind);
        }
        assert_eq!(host.input_value("field"), Some("requested"));
    }

    #[test]
    fn admission_callbacks_cannot_block_a_copy_or_shutdown() {
        for close in [false, true] {
            let (ctrl, backend) = FakeControl::new(true);
            let cb = Arc::new(SystemClipboard::with_backend(backend, QueueLimits::default()).unwrap());
            cb.copied("gate");
            ctrl.wait_until_stalled();
            cb.copied("first");
            let (release, gate) = mpsc::channel::<()>();
            cb.get(Which::Copied, move |_| {
                let _ = gate.recv_timeout(Duration::from_secs(3));
            });
            let (tx, rx) = mpsc::channel();
            let client = cb.clone();
            let task = std::thread::spawn(move || {
                if close {
                    client.close();
                } else {
                    client.copied("second");
                }
                tx.send(()).unwrap();
            });
            let ready = rx.recv_timeout(Duration::from_secs(1));
            let _ = release.send(());
            ctrl.release();
            task.join().unwrap();
            assert!(ready.is_ok(), "clipboard producer blocked by callback, close={close}");
        }
    }

    #[test]
    fn ten_mib_copy_goes_through_and_comes_back() {
        let (_ctrl, backend) = FakeControl::new(false);
        let cb = SystemClipboard::with_backend(backend, QueueLimits::default()).unwrap();

        let big = "L".repeat(10 * 1024 * 1024);
        cb.copied(&big);
        let (tx, rx) = mpsc::channel();
        cb.get(Which::Copied, move |s| {
            let _ = tx.send(s);
        });
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            Said::Holds(Some(Held {
                text: Some(big),
                picture: None,
            }))
        );
        cb.close();
    }

    #[test]
    fn hanging_clipboard_keeps_only_newest_copy_per_clipboard_and_bounds_gets() {
        let limits = QueueLimits {
            max_gets: 2,
            ..Default::default()
        };
        let (ctrl, backend) = FakeControl::new(true);
        let cb = SystemClipboard::with_backend(backend, limits).unwrap();

        // First copy enters the backend and stalls the worker thread.
        cb.copied("gate");
        ctrl.wait_until_stalled();

        // Many copies behind a hanging clipboard keep only the newest waiting text per clipboard.
        for i in 0..50 {
            cb.copied(&format!("copy-{i}"));
            cb.queue.push_put(Which::Selected, &format!("sel-{i}"));
        }
        {
            let st = cb.queue.state.lock();
            assert_eq!(st.asks.len(), 2, "at most one waiting copy per clipboard");
            assert_eq!(st.queued_gets, 0);
            assert_eq!(st.busy_refused, 0, "copies never trigger busy refusals");
        }

        // Fill the paste queue to max_gets=2; a third paste is refused immediately as Busy.
        let (tx1, rx1) = mpsc::channel();
        let (tx2, rx2) = mpsc::channel();
        cb.get(Which::Copied, move |s| {
            let _ = tx1.send(s);
        });
        cb.get(Which::Selected, move |s| {
            let _ = tx2.send(s);
        });

        let (refused_tx, refused_rx) = mpsc::channel();
        cb.get(Which::Copied, move |s| {
            let _ = refused_tx.send(s);
        });
        assert_eq!(refused_rx.try_recv().unwrap(), Said::Holds(None));
        assert_eq!(
            cb.request_for(Which::Copied, Instant::now() + Duration::from_secs(1), |_| {})
                .err(),
            Some(RequestRefused::Busy)
        );
        assert_eq!(cb.queue.state.lock().busy_refused, 2);

        // Even while the paste queue is full, a newer copy is still accepted and keeps the newest
        // text, answering the earlier queued paste with the older text it waited behind.
        cb.copied("copy-final");
        assert_eq!(
            rx1.recv_timeout(Duration::from_secs(1)).unwrap(),
            Said::Holds(Some(Held {
                text: Some("copy-49".to_owned()),
                picture: None,
            }))
        );

        ctrl.release();
        assert_eq!(
            rx2.recv_timeout(Duration::from_secs(2)).unwrap(),
            Said::Holds(Some(Held {
                text: Some("sel-49".to_owned()),
                picture: None,
            }))
        );
        let (tx3, rx3) = mpsc::channel();
        cb.get(Which::Copied, move |s| {
            let _ = tx3.send(s);
        });
        assert_eq!(
            rx3.recv_timeout(Duration::from_secs(2)).unwrap(),
            Said::Holds(Some(Held {
                text: Some("copy-final".to_owned()),
                picture: None,
            }))
        );
        cb.close();
    }

    #[test]
    fn copy_paste_copy_keeps_order_while_keeping_one_waiting_copy() {
        let (ctrl, backend) = FakeControl::new(true);
        let cb = SystemClipboard::with_backend(backend, QueueLimits::default()).unwrap();

        cb.copied("gate");
        ctrl.wait_until_stalled();

        // A paste asked for BEFORE the first copy must still see what the OS clipboard held ("gate").
        let (tx0, rx0) = mpsc::channel();
        cb.get(Which::Copied, move |s| {
            let _ = tx0.send(s);
        });

        cb.copied("first");
        let (tx1, rx1) = mpsc::channel();
        cb.get(Which::Copied, move |s| {
            let _ = tx1.send(s);
        });
        // Second copy replaces "first" as the single waiting copy and answers the paste before it with "first".
        cb.copied("second");
        let (tx2, rx2) = mpsc::channel();
        cb.get(Which::Copied, move |s| {
            let _ = tx2.send(s);
        });

        // Verify rx1 got "first" while only one Put ("second") waits behind rx0.
        assert_eq!(
            rx1.recv_timeout(Duration::from_secs(1)).unwrap(),
            Said::Holds(Some(Held {
                text: Some("first".to_owned()),
                picture: None,
            }))
        );
        {
            let st = cb.queue.state.lock();
            let waiting_puts = st.asks.iter().filter(|a| matches!(a, Ask::Put(..))).count();
            assert_eq!(waiting_puts, 1, "at most one waiting copy for this clipboard");
        }

        ctrl.release();
        assert_eq!(
            rx0.recv_timeout(Duration::from_secs(2)).unwrap(),
            Said::Holds(Some(Held {
                text: Some("gate".to_owned()),
                picture: None,
            }))
        );
        assert_eq!(
            rx2.recv_timeout(Duration::from_secs(2)).unwrap(),
            Said::Holds(Some(Held {
                text: Some("second".to_owned()),
                picture: None,
            }))
        );
        cb.close();

        assert_eq!(
            ctrl.ops(),
            vec![
                FakeOp::Put(Which::Copied, "gate".to_owned()),
                FakeOp::Get(Which::Copied),
                FakeOp::Put(Which::Copied, "second".to_owned()),
                FakeOp::Get(Which::Copied),
            ]
        );
    }

    #[test]
    fn cancelled_and_expired_gets_are_dropped_while_stalled() {
        let limits = QueueLimits {
            max_gets: 2,
            ..Default::default()
        };
        let (ctrl, backend) = FakeControl::new(true);
        let cb = SystemClipboard::with_backend(backend, limits).unwrap();

        cb.copied("gate");
        ctrl.wait_until_stalled();

        // 1. Explicit cancellation via dropping PendingGet frees callback and slot at once.
        let witness = Arc::new(());
        let w1 = Arc::clone(&witness);
        let pending = cb
            .request_for(Which::Copied, Instant::now() + Duration::from_secs(5), move |_| {
                let _keep = &w1;
            })
            .expect("room in queue");
        assert_eq!(Arc::strong_count(&witness), 2);
        assert_eq!(cb.queue.state.lock().queued_gets, 1);
        drop(pending);
        assert_eq!(
            Arc::strong_count(&witness),
            1,
            "cancelled callback must be dropped immediately while worker is stalled"
        );
        assert_eq!(cb.queue.state.lock().queued_gets, 0);

        // 2. Expired queued requests are pruned before enforcing paste queue capacity.
        let exp_witness = Arc::new(());
        let w2 = Arc::clone(&exp_witness);
        let _keep_expired_handle = cb
            .request_for(
                Which::Copied,
                Instant::now().checked_sub(Duration::from_millis(1)).unwrap(),
                move |_| {
                    let _keep = &w2;
                },
            )
            .expect("fits in queue");
        let _keep_expired_handle2 = cb
            .request_for(
                Which::Copied,
                Instant::now().checked_sub(Duration::from_millis(1)).unwrap(),
                |_| {},
            )
            .expect("fills queue");

        // Queue was at max_gets=2, but both are expired, so a live request succeeds and prunes them.
        let (live_tx, live_rx) = mpsc::channel();
        let _live = cb
            .request_for(Which::Copied, Instant::now() + Duration::from_secs(5), move |s| {
                let _ = live_tx.send(s);
            })
            .expect("pruning expired gets must free room for live request");
        assert_eq!(Arc::strong_count(&exp_witness), 1);
        assert_eq!(cb.queue.state.lock().queued_gets, 1);

        ctrl.release();
        assert_eq!(
            live_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            Said::Holds(Some(Held {
                text: Some("gate".to_owned()),
                picture: None,
            }))
        );
        cb.close();
        assert_eq!(
            ctrl.ops(),
            vec![
                FakeOp::Put(Which::Copied, "gate".to_owned()),
                FakeOp::Get(Which::Copied),
            ],
            "cancelled and expired requests must never reach the backend"
        );
    }

    #[test]
    fn refused_closed_or_unavailable_paste_never_inserts_old_text_in_host() {
        use crate::host::{MOD_CTRL, MycenaConfig, MycenaHost};
        use crate::proto::{InputEvent, InputEventKind};
        use crate::view::{column, text_input};
        use crate::window::with_clipboard;

        let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 200.0));
        host.set_root_view(column([text_input("field", "old secret")]));
        host.set_focus(Some("field".into()));
        let send = |host: &mut MycenaHost, kind: InputEventKind| {
            let _ = host.handle_input(InputEvent { seq: 0, ts_ns: 0, kind });
        };
        let key = |k: &str, modifiers: u8| InputEventKind::KeyDown {
            key: k.to_owned(),
            modifiers,
            repeat: false,
        };
        // Copy "old secret" into the host's internal clipboard, then clear the field.
        send(&mut host, key("a", MOD_CTRL));
        send(&mut host, key("c", MOD_CTRL));
        send(&mut host, key("Backspace", 0));
        assert_eq!(host.clipboard(), "old secret");
        assert_eq!(host.input_value("field"), Some(""));

        // Refused paste (queue full) -> WindowApp uses Some(Held::default()), never inserting old text.
        for ev in with_clipboard(key("v", MOD_CTRL), Some(Held::default())) {
            send(&mut host, ev);
        }
        assert_eq!(host.input_value("field"), Some(""));
        assert_eq!(host.clipboard(), "");

        // Re-populate host clipboard, then verify queued window request drained on close() also clears it.
        send(
            &mut host,
            InputEventKind::Clipboard {
                text: "stale again".into(),
            },
        );
        let (ctrl, backend) = FakeControl::new(true);
        let cb = SystemClipboard::with_backend(backend, QueueLimits::default()).unwrap();
        cb.copied("gate");
        ctrl.wait_until_stalled();
        let (tx, rx) = mpsc::channel();
        let _pending = cb
            .request_for(Which::Copied, Instant::now() + Duration::from_secs(5), move |s| {
                let _ = tx.send(s);
            })
            .expect("queued");
        cb.close();
        // Closed clipboard returns RequestRefused::Closed (not Busy).
        assert_eq!(
            cb.request_for(Which::Copied, Instant::now() + Duration::from_secs(1), |_| {})
                .err(),
            Some(RequestRefused::Closed)
        );
        let answer = Some(Held::default());
        assert_eq!(rx.try_recv().unwrap(), Said::Holds(answer.clone()));
        for ev in with_clipboard(key("v", MOD_CTRL), answer) {
            send(&mut host, ev);
        }
        assert_eq!(host.input_value("field"), Some(""));
        ctrl.release();

        // Unavailable after previously working -> clears host clipboard; NoClipboard -> None.
        let (ctrl2, backend2) = FakeControl::new(false);
        let cb2 = SystemClipboard::with_backend(backend2, QueueLimits::default()).unwrap();
        ctrl2.set_mode(FakeMode::Unavailable);
        let (u_tx, u_rx) = mpsc::channel();
        let _p1 = cb2
            .request_for(Which::Copied, Instant::now() + Duration::from_secs(5), move |s| {
                let _ = u_tx.send(s);
            })
            .unwrap();
        assert_eq!(
            u_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            Said::Holds(Some(Held::default()))
        );
        ctrl2.set_mode(FakeMode::NoClipboard);
        let (n_tx, n_rx) = mpsc::channel();
        let _p2 = cb2
            .request_for(Which::Copied, Instant::now() + Duration::from_secs(5), move |s| {
                let _ = n_tx.send(s);
            })
            .unwrap();
        assert_eq!(n_rx.recv_timeout(Duration::from_secs(2)).unwrap(), Said::Holds(None));
        cb2.close();
    }

    #[test]
    fn close_waits_only_bounded_time_when_stalled_and_frees_queued_copies() {
        let (ctrl, backend) = FakeControl::new(true);
        let cb = SystemClipboard::with_backend(backend, QueueLimits::default()).unwrap();

        cb.copied("gate");
        ctrl.wait_until_stalled();

        cb.copied(&"z".repeat(4096));
        let (tx, rx) = mpsc::channel();
        cb.get(Which::Copied, move |s| {
            let _ = tx.send(s);
        });

        let t0 = Instant::now();
        cb.close();
        let elapsed = t0.elapsed();

        assert_eq!(rx.try_recv().unwrap(), Said::Holds(None));
        assert!(
            elapsed < Duration::from_secs(2),
            "close waited too long behind stalled clipboard: {elapsed:?}"
        );
        {
            let st = cb.queue.state.lock();
            assert!(st.asks.is_empty(), "queued copies must be freed on close timeout");
            assert_eq!(st.queued_gets, 0);
        }
        // Let the detached worker exit cleanly before the test ends.
        ctrl.release();
    }
}
