//! OS window event loop (`winit 0.30` + `softbuffer 0.4`) driven strictly by public `funga-stroma` handles
//! and [`EventLoopProxy`] frame wakeups (zero `funga-stroma-core`, zero polling).

use crate::clipboard::{Held, PendingGet, RequestRefused, Said, SystemClipboard, Which};
use crate::font::{FontBundle, FontError};
use crate::host::{MOD_ALT, MOD_CTRL, MOD_META, MOD_SHIFT};
use crate::input_queue::{InputInbox, InputQueue, copies_text};
use crate::proto::{ColorScheme, CursorShape, DisplayList, InputEvent, InputEventKind, Rect};
use crate::raster::{CpuRasterizer, RasterError, RasterImage};
use funga_stroma::{Read, SetupError};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::fmt;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::{Duration, Instant};
use winit::application::ApplicationHandler;
use winit::dpi::{LogicalPosition, LogicalSize};
use winit::event::{ElementState, Ime, MouseButton, MouseScrollDelta, WindowEvent};
use winit::event_loop::{ActiveEventLoop, ControlFlow, EventLoop, EventLoopProxy};
use winit::keyboard::{Key, ModifiersState, NamedKey};
use winit::window::{CursorIcon, ResizeDirection, Theme, Window, WindowId};

const WHEEL_LINE_PX: f32 = 40.0;
/// Whoever holds the clipboard has this long to say what is in it.
const CLIPBOARD_WAIT: Duration = Duration::from_secs(1);
/// And this long, if there is no text, for a picture: a browser makes the file of a large one only when it is asked for it.
const PICTURE_WAIT: Duration = Duration::from_secs(6);

/// User wakeup event delivered to `winit` whenever `MycenaPlugin` produces a new [`DisplayList`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum MycenaWindowEvent {
    FrameReady,
    /// What the clipboard holds, for the question of this number. `None`: there is no clipboard.
    Clipboard(u64, Said),
    /// The host has processed all window input preceding the paste.
    ReadClipboard(u64, bool),
    Close,
    Ask(WindowAsk),
}

/// What the buttons of a frame that the app draws itself want of the window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WindowAsk {
    Minimize,
    /// Or back from it.
    Maximize,
    Close,
    Drag,
    SetTitle(String),
}

/// A window without the system's frame: the app draws the buttons, and the window is moved and sized by hand.
#[derive(Clone)]
pub struct OwnFrame {
    /// The ids of the views that move the window where nothing in them takes the press; one that ends in `*` stands for
    /// all that begin so. A double press maximises.
    pub moves: Vec<String>,
    /// Told when the window is there and whenever this changes.
    pub told: Arc<dyn Fn(FrameLook) + Send + Sync>,
}

impl fmt::Debug for OwnFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OwnFrame({:?})", self.moves)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FrameLook {
    pub maximized: bool,
    pub fullscreen: bool,
}

/// Initial window parameters for [`run_window_loop`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WindowConfig {
    pub title: String,
    /// By which a desktop knows the program: the app id on Wayland, the class on X11, the name of its `.desktop` file.
    pub app_id: String,
    pub initial_width: f32,
    pub initial_height: f32,
    /// `None`: the system's frame.
    pub frame: Option<OwnFrame>,
}

impl WindowConfig {
    pub fn new(title: impl Into<String>, width: f32, height: f32) -> Self {
        Self {
            title: title.into(),
            initial_width: width,
            initial_height: height,
            ..Self::default()
        }
    }

    pub fn with_title(mut self, title: impl Into<String>) -> Self {
        self.title = title.into();
        self
    }

    pub fn with_app_id(mut self, app_id: impl Into<String>) -> Self {
        self.app_id = app_id.into();
        self
    }

    pub fn with_size(mut self, width: f32, height: f32) -> Self {
        self.initial_width = width;
        self.initial_height = height;
        self
    }

    pub fn with_frame(mut self, frame: OwnFrame) -> Self {
        self.frame = Some(frame);
        self
    }
}

impl Default for WindowConfig {
    fn default() -> Self {
        Self {
            title: "Mycena".to_owned(),
            app_id: "mycena".to_owned(),
            initial_width: 1280.0,
            initial_height: 800.0,
            frame: None,
        }
    }
}

/// Errors produced when opening or running a native window.
#[non_exhaustive]
pub enum WindowError {
    Font(FontError),
    Setup(SetupError),
    Raster(RasterError),
    EventLoop(String),
    Window(String),
    Surface(String),
}

impl fmt::Debug for WindowError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for WindowError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Font(e) => write!(f, "{e}"),
            Self::Setup(e) => write!(f, "{e}"),
            Self::Raster(e) => write!(f, "{e}"),
            Self::EventLoop(msg) => write!(f, "event loop error: {msg}"),
            Self::Window(msg) => write!(f, "window error: {msg}"),
            Self::Surface(msg) => write!(f, "softbuffer surface error: {msg}"),
        }
    }
}

impl std::error::Error for WindowError {}

impl From<FontError> for WindowError {
    fn from(value: FontError) -> Self {
        Self::Font(value)
    }
}

impl From<SetupError> for WindowError {
    fn from(value: SetupError) -> Self {
        Self::Setup(value)
    }
}

impl From<RasterError> for WindowError {
    fn from(value: RasterError) -> Self {
        Self::Raster(value)
    }
}

/// Thread-safe frame handoff connecting `MycenaPlugin`'s `on_display_list` callback to `winit`'s
/// `EventLoopProxy` with zero polling.
#[derive(Default)]
pub struct FrameBridge {
    latest: Mutex<Option<DisplayList>>,
    proxy: Mutex<Option<EventLoopProxy<MycenaWindowEvent>>>,
}

impl FrameBridge {
    pub fn new() -> Self {
        Self::default()
    }

    /// Build a callback to pass to `MycenaConfig::with_on_display_list`.
    pub fn callback(self: &Arc<Self>) -> Arc<dyn Fn(&DisplayList) + Send + Sync> {
        let bridge = Arc::clone(self);
        Arc::new(move |dl: &DisplayList| {
            {
                let mut slot = bridge.latest.lock();
                *slot = Some(dl.clone());
            }
            let proxy_opt = bridge.proxy.lock().clone();
            if let Some(proxy) = proxy_opt {
                let _ = proxy.send_event(MycenaWindowEvent::FrameReady);
            }
        })
    }

    /// Nothing happens without a window.
    pub fn ask(&self, ask: WindowAsk) {
        if let Some(proxy) = self.proxy.lock().clone() {
            let _ = proxy.send_event(MycenaWindowEvent::Ask(ask));
        }
    }

    /// Request the window loop to exit cleanly.
    pub fn request_close(&self) {
        let proxy_opt = self.proxy.lock().clone();
        if let Some(proxy) = proxy_opt {
            let _ = proxy.send_event(MycenaWindowEvent::Close);
        }
    }

    fn attach_proxy(&self, proxy: EventLoopProxy<MycenaWindowEvent>) {
        let mut slot = self.proxy.lock();
        *slot = Some(proxy);
    }

    fn take_latest(&self) -> Option<DisplayList> {
        self.latest.lock().clone()
    }
}

struct WindowApp {
    config: WindowConfig,
    display_list: Read<DisplayList>,
    input: InputInbox,
    host_stopped_logged: bool,
    clipboard: Option<Arc<SystemClipboard>>,
    asked: Option<Asked>,
    questions: u64,
    bridge: Arc<FrameBridge>,
    rasterizer: CpuRasterizer,

    window: Option<Arc<Window>>,
    surface: Option<softbuffer::Surface<Arc<Window>, Arc<Window>>>,
    prev_dl: Option<DisplayList>,
    prev_img: Option<RasterImage>,
    changes: Changes,
    repaints: Repaints,
    start: Instant,
    next_seq: u64,
    pointer_pos: (f32, f32),
    scale_factor: f64,
    last_window_size: Option<(f32, f32, f32)>,
    last_color_scheme: Option<ColorScheme>,
    /// How the frame looks that is drawn for us or by us: as what is in it.
    frame_theme: Option<Theme>,
    modifiers: ModifiersState,
    /// Of a frame of our own: what was told last, the edge under the pointer, and the last press that moves the window.
    frame_look: Option<FrameLook>,
    edge: Option<ResizeDirection>,
    title_press: Option<(Instant, (f32, f32))>,
    /// Where the button went down on the title, until the pointer moves away from there or the button goes up.
    title_held: Option<(f32, f32)>,
    first_error: Option<WindowError>,
}

/// What a press takes hold of, in a window with a frame of its own.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Grip {
    Title,
    Edge(ResizeDirection),
}

/// So far from its edge a window is sized; at the top less, as there are buttons and tabs.
const EDGE_PX: f32 = 5.0;
const TOP_EDGE_PX: f32 = 4.0;
/// So far along the edge from a corner both sides move.
const CORNER_PX: f32 = 14.0;
/// A hand that shakes a little does not move the window.
const MOVES_FROM_PX: f32 = 3.0;
const DOUBLE_PRESS: Duration = Duration::from_millis(400);

/// `*` stands for any ending.
fn is_named(id: &str, name: &str) -> bool {
    name.strip_suffix('*').map_or(id == name, |start| id.starts_with(start))
}

fn grip_at(dl: &DisplayList, moves: &[String], (x, y): (f32, f32), has_edges: bool) -> Option<Grip> {
    let (w, h) = (dl.width, dl.height);
    if has_edges {
        let near = |edge: f32| (x < edge, x >= w - edge);
        let (top, bottom, (left, right)) = (y < TOP_EDGE_PX, y >= h - EDGE_PX, near(EDGE_PX));
        let (high, low, (west, east)) = (y < CORNER_PX, y >= h - CORNER_PX, near(CORNER_PX));
        let edge = match () {
            () if (top && west) || (left && high) => Some(ResizeDirection::NorthWest),
            () if (top && east) || (right && high) => Some(ResizeDirection::NorthEast),
            () if (bottom && west) || (left && low) => Some(ResizeDirection::SouthWest),
            () if (bottom && east) || (right && low) => Some(ResizeDirection::SouthEast),
            () if top => Some(ResizeDirection::North),
            () if bottom => Some(ResizeDirection::South),
            () if left => Some(ResizeDirection::West),
            () if right => Some(ResizeDirection::East),
            () => None,
        };
        if let Some(edge) = edge {
            return Some(Grip::Edge(edge));
        }
    }
    // A press beside an open menu or dialog closes that.
    if dl
        .semantics
        .iter()
        .any(|s| matches!(s.role.as_str(), "menu" | "dialog" | "alertdialog" | "listbox"))
    {
        return None;
    }
    let title = dl
        .semantics
        .iter()
        .find(|s| s.rect.contains(x, y) && moves.iter().any(|m| is_named(&s.id, m)))?
        .rect;
    // What is in the title and can be pressed; what lies around it, such as a whole pane, does not count.
    let is_in = |r: Rect| r.w * r.h < title.w * title.h;
    let is_taken = dl
        .hit_boxes
        .iter()
        .any(|b| b.rect.contains(x, y) && is_in(b.rect) && (b.action.is_some() || b.is_text_input));
    (!is_taken).then_some(Grip::Title)
}

fn edge_cursor(edge: ResizeDirection) -> CursorIcon {
    match edge {
        ResizeDirection::East | ResizeDirection::West => CursorIcon::EwResize,
        ResizeDirection::North | ResizeDirection::South => CursorIcon::NsResize,
        ResizeDirection::NorthEast | ResizeDirection::SouthWest => CursorIcon::NeswResize,
        ResizeDirection::NorthWest | ResizeDirection::SouthEast => CursorIcon::NwseResize,
    }
}

/// A key or a button pastes, and the clipboard was asked what is in it. What the user does meanwhile comes after it.
struct Asked {
    number: u64,
    until: Instant,
    by: InputEventKind,
    held: InputQueue,
    missed_copies: u64,
    pending: Option<PendingGet>,
}

/// Which clipboard this pastes from.
fn pastes_from(kind: &InputEventKind) -> Option<Which> {
    match kind {
        InputEventKind::KeyDown { key, modifiers, .. } => {
            let with = |of: u8| modifiers & of != 0;
            let v = key.eq_ignore_ascii_case("v") && with(MOD_CTRL | MOD_META) && !with(MOD_ALT);
            let ins = key == "Insert" && with(MOD_SHIFT) && !with(MOD_CTRL | MOD_META | MOD_ALT);
            (v || ins).then_some(Which::Copied)
        }
        InputEventKind::PointerUp { button: 2, .. } if cfg!(all(unix, not(target_os = "macos"))) => {
            Some(Which::Selected)
        }
        _ => None,
    }
}

/// What the host gets when `by` pastes and the clipboard has answered.
pub(crate) fn with_clipboard(by: InputEventKind, answer: Option<Held>) -> Vec<InputEventKind> {
    // Without a clipboard the host's own does.
    let Some(Held { text, picture }) = answer else {
        return vec![by];
    };
    if let InputEventKind::PointerUp { x, y, .. } = by {
        let paste = text
            .filter(|t| !t.is_empty())
            .map(|text| InputEventKind::PasteAt { x, y, text });
        return std::iter::once(by).chain(paste).collect();
    }
    let InputEventKind::KeyDown { key, modifiers, repeat } = by else {
        return vec![by];
    };
    let picture = if repeat {
        None
    } else {
        picture.map(|p| InputEventKind::PasteImage {
            target_id: None,
            mime: "image/png".to_owned(),
            bytes: crate::proto::BoundedList::try_new(p.png).unwrap_or_default(),
            width: p.width,
            height: p.height,
        })
    };
    std::iter::once(InputEventKind::PasteKey {
        key,
        modifiers,
        repeat,
        text: text.unwrap_or_default(),
    })
    .chain(picture)
    .collect()
}

fn to_color_scheme(theme: Option<Theme>) -> ColorScheme {
    match theme {
        Some(Theme::Light) => ColorScheme::Light,
        Some(Theme::Dark) => ColorScheme::Dark,
        None => ColorScheme::Unknown,
    }
}

impl WindowApp {
    fn next_input_event(&mut self, kind: InputEventKind) -> InputEvent {
        self.next_seq = self.next_seq.saturating_add(1);
        let elapsed_ns = self.start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        InputEvent {
            seq: self.next_seq,
            ts_ns: elapsed_ns,
            kind,
        }
    }

    fn send_input(&mut self, kind: InputEventKind) {
        if let Some(asked) = &mut self.asked {
            // Actual input sequence numbers are assigned on replay. Until
            // then, mark where a refused copy fell among the held keys.
            let copy = copies_text(&kind);
            if !asked.held.push(InputEvent {
                seq: asked.missed_copies,
                ts_ns: 0,
                kind,
            }) && copy
            {
                asked.missed_copies = asked.missed_copies.saturating_add(1);
            }
            return;
        }
        if let Some(which) = pastes_from(&kind)
            && self.clipboard.is_some()
            && let Some(proxy) = self.bridge.proxy.lock().clone()
        {
            self.questions = self.questions.wrapping_add(1);
            let number = self.questions;
            self.asked = Some(Asked {
                number,
                until: Instant::now() + CLIPBOARD_WAIT,
                by: kind,
                held: InputQueue::default(),
                missed_copies: 0,
                pending: None,
            });
            self.input.after_inputs(which, move |ok| {
                drop(proxy.send_event(MycenaWindowEvent::ReadClipboard(number, ok)));
            });
            return;
        }
        self.send_now(kind);
    }

    fn read_clipboard(&mut self, number: u64, ok: bool) {
        let Some(asked) = self.asked.as_mut().filter(|a| a.number == number) else {
            return;
        };
        if !ok {
            funga_stroma::log("mycena: paste skipped because earlier input could not be delivered");
        }
        let request = if ok
            && Instant::now() < asked.until
            && let Some(which) = pastes_from(&asked.by)
            && let Some(clipboard) = &self.clipboard
            && let Some(proxy) = self.bridge.proxy.lock().clone()
        {
            clipboard.request_for(which, asked.until, move |said| {
                drop(proxy.send_event(MycenaWindowEvent::Clipboard(number, said)))
            })
        } else {
            self.clipboard_says(number, Some(Held::default()));
            return;
        };
        match request {
            Ok(pending) => asked.pending = Some(pending),
            Err(why) => {
                funga_stroma::log(match why {
                    RequestRefused::Busy => "mycena: nothing is pasted, the clipboard is busy",
                    RequestRefused::Closed => "mycena: nothing is pasted, the clipboard is closed",
                });
                self.clipboard_says(number, Some(Held::default()));
            }
        }
    }

    /// Also check the deadline here. A reply can precede about_to_wait
    /// in the same iteration even though it arrived too late.
    fn clipboard_says(&mut self, number: u64, answer: Option<Held>) {
        let Some(mut asked) = self.asked.take_if(|a| a.number == number) else {
            return;
        };
        drop(asked.pending);
        let answer = if Instant::now() >= asked.until {
            Some(Held::default())
        } else {
            answer
        };
        for kind in with_clipboard(asked.by, answer) {
            self.send_now(kind);
        }
        let mut missed = 0;
        asked.held.drain_offer(|ev| {
            if ev.seq != missed {
                self.missed_copy();
                missed = ev.seq;
            }
            self.send_input(ev.kind);
            Ok(())
        });
        if missed != asked.missed_copies {
            self.missed_copy();
        }
    }

    fn missed_copy(&mut self) {
        if let Some(asked) = &mut self.asked {
            asked.missed_copies = asked.missed_copies.saturating_add(1);
        } else {
            self.input.missed_copy();
        }
    }

    fn send_now(&mut self, kind: InputEventKind) {
        let ev = self.next_input_event(kind);
        if !self.input.push(ev) && self.input.is_closed() && !self.host_stopped_logged {
            self.host_stopped_logged = true;
            funga_stroma::log("mycena: window input dropped because the host stopped accepting input");
        }
    }

    fn send_resize_if_changed(&mut self, width: f32, height: f32, scale_factor: f32) {
        let next = (width.round(), height.round(), scale_factor);
        if self.last_window_size == Some(next) {
            return;
        }
        self.last_window_size = Some(next);
        self.send_input(InputEventKind::Resize {
            width: next.0,
            height: next.1,
            scale_factor: next.2,
        });
    }

    fn send_color_scheme_if_changed(&mut self, scheme: ColorScheme) {
        if self.last_color_scheme == Some(scheme) {
            return;
        }
        self.last_color_scheme = Some(scheme);
        self.send_input(InputEventKind::ColorSchemeChanged { scheme });
    }

    /// What the pointer is on, if the frame is ours.
    fn grip(&self) -> Option<Grip> {
        let (frame, window) = (self.config.frame.as_ref()?, self.window.as_ref()?);
        let has_edges = !window.is_maximized() && window.fullscreen().is_none();
        grip_at(self.prev_dl.as_ref()?, &frame.moves, self.pointer_pos, has_edges)
    }

    /// A press that is the window's and nobody else's. From here on the system sizes it; it moves it as soon as the
    /// pointer moves, not before, or a window manager would keep the second press of two for itself.
    fn hold_window(&mut self, button: MouseButton) -> bool {
        let Some(grip) = self.grip() else { return false };
        let Some(window) = self.window.clone() else {
            return false;
        };
        let done = match (grip, button) {
            (Grip::Edge(edge), MouseButton::Left) => window.drag_resize_window(edge),
            (Grip::Title, MouseButton::Left) => {
                let (now, (x, y)) = (Instant::now(), self.pointer_pos);
                let before = self.title_press.replace((now, (x, y)));
                let again = before.is_some_and(|(then, at)| {
                    now.duration_since(then) < DOUBLE_PRESS && (x - at.0).hypot(y - at.1) < 5.0
                });
                if again {
                    self.title_press = None;
                    self.do_ask(WindowAsk::Maximize);
                    return true;
                }
                self.title_held = Some((x, y));
                Ok(())
            }
            (Grip::Title, MouseButton::Right) => {
                let (x, y) = self.pointer_pos;
                window.show_window_menu(LogicalPosition::new(x, y));
                Ok(())
            }
            _ => return false,
        };
        if let Err(e) = done {
            funga_stroma::log(&format!(
                "mycena: the window cannot be moved or sized by hand here: {e}"
            ));
        }
        true
    }

    /// `false`: the window is to go.
    fn do_ask(&mut self, ask: WindowAsk) -> bool {
        if let Some(window) = &self.window {
            match ask {
                WindowAsk::Minimize => window.set_minimized(true),
                WindowAsk::Maximize => window.set_maximized(!window.is_maximized()),
                WindowAsk::Close => return false,
                WindowAsk::Drag => {
                    if let Err(e) = window.drag_window() {
                        funga_stroma::log(&format!("mycena: the window cannot be moved by hand here: {e}"));
                    }
                }
                WindowAsk::SetTitle(title) => window.set_title(&title),
            }
        }
        self.tell_frame();
        true
    }

    fn tell_frame(&mut self) {
        let (Some(frame), Some(window)) = (&self.config.frame, &self.window) else {
            return;
        };
        let look = FrameLook {
            maximized: window.is_maximized(),
            fullscreen: window.fullscreen().is_some(),
        };
        if self.frame_look != Some(look) {
            self.frame_look = Some(look);
            (frame.told)(look);
        }
    }

    /// `whole`: nothing of what the window shows can be relied on.
    fn blit_current_frame(&mut self, whole: bool) {
        let Some(dl) = self
            .bridge
            .take_latest()
            .or_else(|| self.display_list.get().ok().flatten())
        else {
            return;
        };
        if let Some(window) = &self.window {
            window.set_cursor(self.edge.map_or_else(|| to_winit_cursor(dl.cursor), edge_cursor));
            if let Some(at) = dl.focused_input_rect.as_ref().map(|f| f.caret_rect) {
                // The input method opens its window beside the caret.
                window.set_ime_cursor_area(LogicalPosition::new(at.x, at.y), LogicalSize::new(at.w, at.h));
            }
        }
        let scale = dl.scale_factor;
        // What changed since the last frame; `None`: everything.
        let mut changed = None;
        let image = if let (Some(prev_dl), Some(prev_img)) = (self.prev_dl.as_ref(), self.prev_img.as_mut()) {
            match self.rasterizer.render_changes(prev_dl, &dl, prev_img) {
                Ok(boxes) => {
                    changed = Some(boxes);
                    self.prev_dl = Some(dl);
                    prev_img
                }
                Err(err) => {
                    self.first_error = Some(WindowError::Raster(err));
                    return;
                }
            }
        } else {
            match self.rasterizer.render(&dl) {
                Ok(img) => {
                    self.prev_dl = Some(dl);
                    self.prev_img = Some(img);
                    let Some(img_ref) = self.prev_img.as_ref() else {
                        return;
                    };
                    img_ref
                }
                Err(err) => {
                    self.first_error = Some(WindowError::Raster(err));
                    return;
                }
            }
        };
        let Some(surface) = self.surface.as_mut() else {
            return;
        };
        // Where a desktop leaves the frame to the program, winit draws one, and in white unless it is told otherwise.
        let theme = theme_of(image);
        if cfg!(target_os = "linux") && self.frame_theme != Some(theme) {
            self.frame_theme = Some(theme);
            if let Some(window) = &self.window {
                window.set_theme(self.frame_theme);
            }
        }
        self.changes.push(changed.filter(|_| !whole));
        if let Err(err) = present_image(surface, image, &self.changes, scale) {
            self.first_error = Some(err);
        }
    }
}

/// Dark or light, by the corner of the picture. A light window behind a dialog is dimmed and still light.
fn theme_of(image: &RasterImage) -> Theme {
    let of = |i: usize| u32::from(image.rgba.get(i).copied().unwrap_or_default());
    if of(0) * 2 + of(1) * 5 + of(2) < 8 * 90 {
        Theme::Dark
    } else {
        Theme::Light
    }
}

fn named(attrs: winit::window::WindowAttributes, app_id: &str) -> winit::window::WindowAttributes {
    #[cfg(all(unix, not(target_os = "macos")))]
    let attrs = {
        // One name for both, whichever it will be.
        use winit::platform::x11::WindowAttributesExtX11;
        attrs.with_name(app_id, app_id)
    };
    #[cfg(not(all(unix, not(target_os = "macos"))))]
    let _ = app_id;
    attrs
}

impl ApplicationHandler<MycenaWindowEvent> for WindowApp {
    fn resumed(&mut self, event_loop: &ActiveEventLoop) {
        if self.window.is_some() {
            return;
        }
        let attrs = Window::default_attributes()
            .with_title(self.config.title.clone())
            .with_inner_size(LogicalSize::new(
                f64::from(self.config.initial_width.max(1.0)),
                f64::from(self.config.initial_height.max(1.0)),
            ))
            .with_decorations(self.config.frame.is_none());
        let window = match event_loop.create_window(named(attrs, &self.config.app_id)) {
            Ok(w) => Arc::new(w),
            Err(err) => {
                self.first_error = Some(WindowError::Window(err.to_string()));
                event_loop.exit();
                return;
            }
        };
        window.set_ime_allowed(true);
        self.scale_factor = window.scale_factor();
        let context = match softbuffer::Context::new(Arc::clone(&window)) {
            Ok(c) => c,
            Err(err) => {
                self.first_error = Some(WindowError::Surface(err.to_string()));
                event_loop.exit();
                return;
            }
        };
        let surface = match softbuffer::Surface::new(&context, Arc::clone(&window)) {
            Ok(s) => s,
            Err(err) => {
                self.first_error = Some(WindowError::Surface(err.to_string()));
                event_loop.exit();
                return;
            }
        };
        let size = window.inner_size().to_logical::<f32>(self.scale_factor);
        self.send_resize_if_changed(size.width, size.height, self.scale_factor as f32);
        self.send_color_scheme_if_changed(to_color_scheme(window.theme()));
        window.request_redraw();
        self.window = Some(window);
        self.surface = Some(surface);
        self.tell_frame();
    }

    fn about_to_wait(&mut self, event_loop: &ActiveEventLoop) {
        let now = Instant::now();
        if let Some(number) = self.asked.as_ref().filter(|a| a.until <= now).map(|a| a.number) {
            funga_stroma::log("mycena: nothing is pasted, the program that holds the clipboard does not answer");
            self.clipboard_says(number, Some(Held::default()));
        }
        let next = self.asked.as_ref().map(|a| a.until);
        event_loop.set_control_flow(next.map_or(ControlFlow::Wait, ControlFlow::WaitUntil));
    }

    fn user_event(&mut self, event_loop: &ActiveEventLoop, event: MycenaWindowEvent) {
        match event {
            MycenaWindowEvent::FrameReady => {
                self.repaints.ask();
                if let Some(window) = &self.window {
                    window.request_redraw();
                }
            }
            MycenaWindowEvent::ReadClipboard(number, ok) => self.read_clipboard(number, ok),
            MycenaWindowEvent::Clipboard(number, Said::Holds(held)) => self.clipboard_says(number, held),
            MycenaWindowEvent::Clipboard(number, Said::Later) => {
                if let Some(asked) = self
                    .asked
                    .as_mut()
                    .filter(|a| a.number == number && Instant::now() < a.until)
                {
                    asked.until = Instant::now() + PICTURE_WAIT;
                }
            }
            MycenaWindowEvent::Close => event_loop.exit(),
            MycenaWindowEvent::Ask(ask) => {
                if !self.do_ask(ask) {
                    event_loop.exit();
                }
            }
        }
    }

    fn window_event(&mut self, event_loop: &ActiveEventLoop, _window_id: WindowId, event: WindowEvent) {
        match event {
            WindowEvent::CloseRequested => event_loop.exit(),
            WindowEvent::RedrawRequested => {
                let whole = self.repaints.comes();
                self.blit_current_frame(whole);
            }
            WindowEvent::ModifiersChanged(mods) => {
                self.modifiers = mods.state();
            }
            WindowEvent::Focused(true) => {
                self.send_input(InputEventKind::FocusGained);
            }
            WindowEvent::Focused(false) => {
                self.send_input(InputEventKind::FocusLost);
            }
            WindowEvent::CursorLeft { .. } => {
                self.send_input(InputEventKind::PointerLeave);
            }
            WindowEvent::Occluded(occluded) => {
                if !occluded {
                    self.repaints.lose();
                    if let Some(window) = &self.window {
                        window.request_redraw();
                    }
                }
                self.send_input(InputEventKind::WindowVisibility { visible: !occluded });
            }
            WindowEvent::Resized(phys_size) => {
                let logical = phys_size.to_logical::<f32>(self.scale_factor);
                self.send_resize_if_changed(logical.width, logical.height, self.scale_factor as f32);
                self.tell_frame();
            }
            WindowEvent::ScaleFactorChanged {
                scale_factor,
                inner_size_writer: _,
            } => {
                self.scale_factor = scale_factor;
                if let Some(window) = &self.window {
                    let logical = window.inner_size().to_logical::<f32>(scale_factor);
                    self.send_resize_if_changed(logical.width, logical.height, scale_factor as f32);
                }
            }
            WindowEvent::ThemeChanged(theme) => {
                self.send_color_scheme_if_changed(to_color_scheme(Some(theme)));
            }
            WindowEvent::CursorMoved { position, .. } => {
                let logical = position.to_logical::<f32>(self.scale_factor);
                self.pointer_pos = (logical.x, logical.y);
                if let Some(from) = self.title_held {
                    if (logical.x - from.0).hypot(logical.y - from.1) < MOVES_FROM_PX {
                        return;
                    }
                    self.title_held = None;
                    self.title_press = None;
                    if let Some(Err(e)) = self.window.as_ref().map(|w| w.drag_window()) {
                        funga_stroma::log(&format!("mycena: the window cannot be moved by hand here: {e}"));
                    }
                    return;
                }
                let edge = self
                    .grip()
                    .and_then(|g| if let Grip::Edge(e) = g { Some(e) } else { None });
                if edge != self.edge {
                    self.edge = edge;
                    let own = self.prev_dl.as_ref().map(|d| d.cursor).unwrap_or_default();
                    if let Some(window) = &self.window {
                        window.set_cursor(edge.map_or_else(|| to_winit_cursor(own), edge_cursor));
                    }
                }
                self.send_input(InputEventKind::PointerMove {
                    x: logical.x,
                    y: logical.y,
                });
            }
            WindowEvent::MouseInput {
                state: ElementState::Pressed,
                button,
                ..
            } if self.hold_window(button) => {}
            WindowEvent::MouseInput {
                state: ElementState::Released,
                button: MouseButton::Left,
                ..
            } if self.title_held.take().is_some() => {}
            WindowEvent::MouseInput { state, button, .. } => {
                let btn = match button {
                    MouseButton::Left => 0_u8,
                    MouseButton::Right => 1_u8,
                    MouseButton::Middle => 2_u8,
                    _ => 3_u8,
                };
                let (x, y) = self.pointer_pos;
                let mods = pack_modifiers(self.modifiers);
                match state {
                    ElementState::Pressed => {
                        self.send_input(InputEventKind::PointerDown {
                            x,
                            y,
                            button: btn,
                            modifiers: mods,
                        });
                    }
                    ElementState::Released => {
                        self.send_input(InputEventKind::PointerUp {
                            x,
                            y,
                            button: btn,
                            modifiers: mods,
                        });
                    }
                }
            }
            WindowEvent::MouseWheel { delta, .. } => {
                let (dx, dy) = match delta {
                    MouseScrollDelta::LineDelta(lx, ly) => (-lx * WHEEL_LINE_PX, -ly * WHEEL_LINE_PX),
                    MouseScrollDelta::PixelDelta(pos) => {
                        let logical = pos.to_logical::<f32>(self.scale_factor);
                        (-logical.x, -logical.y)
                    }
                };
                let (x, y) = self.pointer_pos;
                self.send_input(InputEventKind::Wheel {
                    x,
                    y,
                    delta_x: dx,
                    delta_y: dy,
                });
            }
            WindowEvent::Ime(ime) => match ime {
                Ime::Preedit(text, _cursor) => {
                    self.send_input(InputEventKind::CompositionUpdate { text });
                }
                Ime::Commit(text) => {
                    self.send_input(InputEventKind::CompositionEnd { text });
                }
                Ime::Enabled => {}
                Ime::Disabled => {
                    self.send_input(InputEventKind::CompositionUpdate { text: String::new() });
                }
            },
            WindowEvent::KeyboardInput { event: key_ev, .. } => {
                let mods = pack_modifiers(self.modifiers);
                let Some(key_name) = map_logical_key(&key_ev.logical_key) else {
                    return;
                };
                match key_ev.state {
                    ElementState::Pressed => {
                        self.send_input(InputEventKind::KeyDown {
                            key: key_name,
                            modifiers: mods,
                            repeat: key_ev.repeat,
                        });
                        let is_printable_key =
                            matches!(&key_ev.logical_key, Key::Character(_) | Key::Named(NamedKey::Space));
                        if is_printable_key
                            && (mods & (MOD_CTRL | MOD_META)) == 0
                            && let Some(text) = key_ev.text.as_deref()
                            && !text.is_empty()
                        {
                            self.send_input(InputEventKind::TextInsert { text: text.to_owned() });
                        }
                    }
                    ElementState::Released => {
                        self.send_input(InputEventKind::KeyUp {
                            key: key_name,
                            modifiers: mods,
                        });
                    }
                }
            }
            _ => {}
        }
    }
}

fn to_winit_cursor(shape: CursorShape) -> CursorIcon {
    match shape {
        CursorShape::Default => CursorIcon::Default,
        CursorShape::Pointer => CursorIcon::Pointer,
        CursorShape::Text => CursorIcon::Text,
        CursorShape::ColResize => CursorIcon::ColResize,
        CursorShape::RowResize => CursorIcon::RowResize,
        CursorShape::Grab => CursorIcon::Grab,
        CursorShape::Grabbing => CursorIcon::Grabbing,
        CursorShape::Move => CursorIcon::Move,
        CursorShape::NotAllowed => CursorIcon::NotAllowed,
    }
}

/// Whether a repaint is for a new frame of ours, or since the system has lost what the window showed: another window was over
/// it, it was minimised, it is shown for the first time. Then nothing need have changed, and all of it is to be painted.
#[derive(Default)]
struct Repaints {
    /// A frame of ours waits for its repaint.
    asked: bool,
    /// The next one has to be whole, whoever asks for it.
    lost: bool,
}

impl Repaints {
    fn ask(&mut self) {
        self.asked = true;
    }

    fn lose(&mut self) {
        self.lost = true;
    }

    /// A repaint comes. The system's own can come first, while one of ours is still on its way: then ours is the one that nobody
    /// has asked for, and it is whole. `true`: all of it.
    fn comes(&mut self) -> bool {
        let was_asked = std::mem::take(&mut self.asked);
        std::mem::take(&mut self.lost) || !was_asked
    }
}

/// What changed in the last frames, the newest last; `None`: everything.
///
/// The system can have several buffers in turn, two on Wayland: the one to paint shows not the last frame but an
/// older one, and needs what changed in all since.
#[derive(Default)]
struct Changes(VecDeque<Option<Vec<Rect>>>);

impl Changes {
    const KEPT: usize = 4;

    fn push(&mut self, changed: Option<Vec<Rect>>) {
        self.0.push_back(changed);
        if self.0.len() > Self::KEPT {
            self.0.pop_front();
        }
    }

    /// For a buffer that was painted `age` frames ago (0: never). `None`: it needs everything.
    fn missed_by(&self, age: u8) -> Option<impl Iterator<Item = &Rect>> {
        let first = self.0.len().checked_sub(usize::from(age)).filter(|_| age > 0)?;
        let missed = || self.0.iter().skip(first);
        missed().all(Option::is_some).then(|| missed().flatten().flatten())
    }
}

fn present_image(
    surface: &mut softbuffer::Surface<Arc<Window>, Arc<Window>>,
    image: &RasterImage,
    changes: &Changes,
    scale: f32,
) -> Result<(), WindowError> {
    let Some(w) = NonZeroU32::new(image.width) else {
        return Err(WindowError::Raster(RasterError::InvalidDimensions {
            width: image.width,
            height: image.height,
        }));
    };
    let Some(h) = NonZeroU32::new(image.height) else {
        return Err(WindowError::Raster(RasterError::InvalidDimensions {
            width: image.width,
            height: image.height,
        }));
    };
    surface.resize(w, h).map_err(|e| WindowError::Surface(e.to_string()))?;
    let mut buffer = surface.buffer_mut().map_err(|e| WindowError::Surface(e.to_string()))?;
    let damage: Vec<softbuffer::Rect> = match changes.missed_by(buffer.age()) {
        Some(boxes) => boxes.filter_map(|b| device_box(*b, scale, image)).collect(),
        None => device_box(Rect::new(0.0, 0.0, f32::MAX, f32::MAX), 1.0, image)
            .into_iter()
            .collect(),
    };
    let width = image.width as usize;
    let (pixels, _rem) = image.rgba.as_chunks::<4>();
    for d in &damage {
        let across = d.x as usize..(d.x + d.width.get()) as usize;
        let lines = pixels.chunks_exact(width).zip(buffer.chunks_exact_mut(width));
        for (from, to) in lines.skip(d.y as usize).take(d.height.get() as usize) {
            let (Some(from), Some(to)) = (from.get(across.clone()), to.get_mut(across.clone())) else {
                continue;
            };
            for (&[r, g, b, _], to) in from.iter().zip(to) {
                *to = (u32::from(r) << 16) | (u32::from(g) << 8) | u32::from(b);
            }
        }
    }
    buffer
        .present_with_damage(&damage)
        .map_err(|e| WindowError::Surface(e.to_string()))?;
    Ok(())
}

/// The device pixels a box touches, as far as they are in the picture.
fn device_box(b: Rect, scale: f32, image: &RasterImage) -> Option<softbuffer::Rect> {
    let edge = |v: f32, most: u32| (v.max(0.0) as u32).min(most);
    let (x0, y0) = (
        edge((b.x * scale).floor(), image.width),
        edge((b.y * scale).floor(), image.height),
    );
    let (x1, y1) = (
        edge((b.right() * scale).ceil(), image.width),
        edge((b.bottom() * scale).ceil(), image.height),
    );
    Some(softbuffer::Rect {
        x: x0,
        y: y0,
        width: NonZeroU32::new(x1.saturating_sub(x0))?,
        height: NonZeroU32::new(y1.saturating_sub(y0))?,
    })
}

fn pack_modifiers(mods: ModifiersState) -> u8 {
    let mut bits = 0_u8;
    if mods.shift_key() {
        bits |= MOD_SHIFT;
    }
    if mods.control_key() {
        bits |= MOD_CTRL;
    }
    if mods.alt_key() {
        bits |= MOD_ALT;
    }
    if mods.super_key() {
        bits |= MOD_META;
    }
    bits
}

fn map_logical_key(key: &Key) -> Option<String> {
    match key {
        Key::Named(named) => {
            let name = match named {
                NamedKey::Enter => "Enter",
                NamedKey::Tab => "Tab",
                NamedKey::Space => "Space",
                NamedKey::Backspace => "Backspace",
                NamedKey::Delete => "Delete",
                NamedKey::Escape => "Escape",
                NamedKey::ArrowLeft => "ArrowLeft",
                NamedKey::ArrowRight => "ArrowRight",
                NamedKey::ArrowUp => "ArrowUp",
                NamedKey::ArrowDown => "ArrowDown",
                NamedKey::Home => "Home",
                NamedKey::End => "End",
                NamedKey::PageUp => "PageUp",
                NamedKey::PageDown => "PageDown",
                NamedKey::Insert => "Insert",
                NamedKey::F1 => "F1",
                NamedKey::F2 => "F2",
                NamedKey::F3 => "F3",
                NamedKey::F4 => "F4",
                NamedKey::F5 => "F5",
                NamedKey::F6 => "F6",
                NamedKey::F7 => "F7",
                NamedKey::F8 => "F8",
                NamedKey::F9 => "F9",
                NamedKey::F10 => "F10",
                NamedKey::F11 => "F11",
                NamedKey::F12 => "F12",
                NamedKey::Control => "Control",
                NamedKey::Shift => "Shift",
                NamedKey::Alt => "Alt",
                NamedKey::Super | NamedKey::Meta => "Meta",
                _ => return None,
            };
            Some(name.to_owned())
        }
        Key::Character(s) => Some(s.to_string()),
        _ => None,
    }
}

/// Winit prefers Wayland when both displays are present. Only its X11 backend needs
/// this library. Check with the same loader before winit asks for the keyboard.
#[cfg(target_os = "linux")]
fn check_x11_keyboard() -> Result<(), WindowError> {
    let set = |name| std::env::var(name).is_ok_and(|value| !value.is_empty());
    if set("DISPLAY")
        && !set("WAYLAND_DISPLAY")
        && !set("WAYLAND_SOCKET")
        && xkbcommon_dl::x11::xkbcommon_x11_option().is_none()
    {
        return Err(WindowError::EventLoop(
            "X11 keyboard support is unavailable. Please install libxkbcommon-x11 (libxkbcommon-x11-0 on Debian or Ubuntu).".into(),
        ));
    }
    Ok(())
}

/// Run the native OS window loop on the current (main) thread while Stroma runs on its worker pool.
pub fn run_window_loop(
    config: WindowConfig,
    display_list: Read<DisplayList>,
    input: InputInbox,
    fonts: FontBundle,
    bridge: Arc<FrameBridge>,
    pictures: crate::pictures::PictureStore,
    clipboard: Option<Arc<SystemClipboard>>,
) -> Result<(), WindowError> {
    #[cfg(target_os = "linux")]
    check_x11_keyboard()?;
    let rasterizer = CpuRasterizer::new(&fonts)?.with_pictures(pictures);
    let event_loop = EventLoop::<MycenaWindowEvent>::with_user_event()
        .build()
        .map_err(|e| WindowError::EventLoop(e.to_string()))?;
    bridge.attach_proxy(event_loop.create_proxy());

    let mut app = WindowApp {
        config,
        display_list,
        input,
        host_stopped_logged: false,
        clipboard,
        asked: None,
        questions: 0,
        bridge,
        rasterizer,
        window: None,
        surface: None,
        prev_dl: None,
        prev_img: None,
        changes: Changes::default(),
        repaints: Repaints::default(),
        start: Instant::now(),
        next_seq: 0,
        pointer_pos: (0.0, 0.0),
        scale_factor: 1.0,
        last_window_size: None,
        last_color_scheme: None,
        frame_theme: None,
        modifiers: ModifiersState::empty(),
        frame_look: None,
        edge: None,
        title_press: None,
        title_held: None,
        first_error: None,
    };
    event_loop
        .run_app(&mut app)
        .map_err(|e| WindowError::EventLoop(e.to_string()))?;
    if let Some(err) = app.first_error {
        return Err(err);
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn a_buffer_gets_all_that_changed_since_it_was_painted() {
        let one = |x: f32| Rect::new(x, 0.0, 1.0, 1.0);
        let missed = |c: &Changes, age| c.missed_by(age).map(|b| b.map(|r| r.x).collect::<Vec<_>>());
        let mut c = Changes::default();
        assert_eq!(missed(&c, 1), None);
        c.push(None);
        c.push(Some(vec![one(1.0), one(2.0)]));
        c.push(Some(vec![]));
        c.push(Some(vec![one(3.0)]));
        assert_eq!(missed(&c, 0), None, "never painted");
        assert_eq!(missed(&c, 1), Some(vec![3.0]));
        assert_eq!(missed(&c, 2), Some(vec![3.0]));
        assert_eq!(missed(&c, 3), Some(vec![1.0, 2.0, 3.0]));
        assert_eq!(missed(&c, 4), None, "everything was new then");
        assert_eq!(missed(&c, 5), None, "longer ago than is kept");
        c.push(Some(vec![one(4.0)]));
        assert_eq!(missed(&c, 4), Some(vec![1.0, 2.0, 3.0, 4.0]));
    }

    #[test]
    fn a_title_of_our_own_moves_the_window_but_not_where_it_can_be_pressed() {
        use crate::view::{column, row, text, text_input};
        let mut host = crate::host::MycenaHost::new(crate::host::MycenaConfig::headless(400.0, 300.0));
        let title = row(vec![
            text("name").size(12.0),
            column(vec![text_input("field", "a").size(12.0)]).width(100.0),
        ])
        .id("title")
        .height(36.0)
        .width(400.0)
        .padding(10.0);
        host.set_root_view(column(vec![title, text("below").size(12.0)]).gap(0.0));
        let dl = host.display_list().clone();
        let moves = ["title".to_owned()];
        let at = |x: f32, y: f32| grip_at(&dl, &moves, (x, y), true);
        assert_eq!(
            [at(300.0, 20.0), at(20.0, 20.0)],
            [Some(Grip::Title); 2],
            "beside what is in it, and on its words"
        );
        let field = dl.hit_boxes.iter().find(|h| h.id == "field").unwrap().rect;
        assert_eq!(at(field.x + 5.0, field.y + 5.0), None);
        assert_eq!(at(200.0, 100.0), None);
        let edge = |x: f32, y: f32| match at(x, y) {
            Some(Grip::Edge(e)) => e,
            other => panic!("{x} {y}: {other:?}"),
        };
        use ResizeDirection as D;
        assert_eq!(
            [
                edge(200.0, 1.0),
                edge(200.0, 299.0),
                edge(1.0, 150.0),
                edge(399.0, 150.0)
            ],
            [D::North, D::South, D::West, D::East]
        );
        assert_eq!(
            [edge(1.0, 1.0), edge(396.0, 1.0), edge(10.0, 299.0), edge(399.0, 290.0)],
            [D::NorthWest, D::NorthEast, D::SouthWest, D::SouthEast]
        );
        // Maximised it has no edges: up to the top all of the title moves it.
        assert_eq!(grip_at(&dl, &moves, (200.0, 1.0), false), Some(Grip::Title));
    }

    #[test]
    fn the_frame_goes_with_the_picture() {
        let of = |r: u8, g: u8, b: u8| {
            theme_of(&RasterImage {
                width: 1,
                height: 1,
                rgba: vec![r, g, b, 255],
            })
        };
        assert_eq!([of(20, 23, 22), of(0, 43, 54)], [Theme::Dark; 2]);
        // Light, and light behind a dialog, which takes half of it.
        assert_eq!([of(243, 243, 243), of(121, 121, 121)], [Theme::Light; 2]);
    }

    #[test]
    fn what_the_system_asks_for_is_painted_whole() {
        let mut r = Repaints::default();
        assert!(r.comes(), "the first");
        r.ask();
        assert!(!r.comes(), "a frame of ours: only what is new in it");
        assert!(r.comes(), "nobody of us asked: something was over the window");
        // Both at once: two repaints come, and one of them is whole, in whatever order.
        r.ask();
        assert_eq!([r.comes(), r.comes()], [false, true]);
        // It is visible again, and a frame of ours is the first to be painted.
        r.ask();
        r.lose();
        assert!(r.comes());
        r.ask();
        assert!(!r.comes());
    }

    #[test]
    fn what_pastes_gets_what_the_clipboard_holds() {
        let key = |key: &str, modifiers| InputEventKind::KeyDown {
            key: key.to_owned(),
            modifiers,
            repeat: false,
        };
        for (k, from) in [
            (key("v", MOD_CTRL), Some(Which::Copied)),
            (key("V", MOD_CTRL | MOD_SHIFT), Some(Which::Copied)),
            (key("v", MOD_META), Some(Which::Copied)),
            (key("Insert", MOD_SHIFT), Some(Which::Copied)),
            (key("v", 0), None),
            (key("v", MOD_CTRL | MOD_ALT), None),
            (key("Insert", 0), None),
            (
                InputEventKind::PointerUp {
                    x: 1.0,
                    y: 2.0,
                    button: 0,
                    modifiers: 0,
                },
                None,
            ),
        ] {
            assert_eq!(pastes_from(&k), from, "{k:?}");
        }
        let v = || key("v", MOD_CTRL);
        let text = |t: &str| {
            Some(Held {
                text: Some(t.to_owned()),
                picture: None,
            })
        };
        let paste = |t: &str, repeat: bool| InputEventKind::PasteKey {
            key: "v".into(),
            modifiers: MOD_CTRL,
            repeat,
            text: t.to_owned(),
        };
        assert_eq!(with_clipboard(v(), text("hello")), [paste("hello", false)]);
        assert_eq!(
            with_clipboard(v(), None),
            [v()],
            "there is no clipboard, the host has its own"
        );
        assert_eq!(
            with_clipboard(v(), Some(Held::default())),
            [paste("", false)],
            "what was copied before is not pasted instead"
        );
        let picture = crate::clipboard::Picture {
            png: vec![7],
            width: 2,
            height: 3,
        };
        let image = InputEventKind::PasteImage {
            target_id: None,
            mime: "image/png".to_owned(),
            bytes: crate::proto::BoundedList::try_new(vec![7]).unwrap(),
            width: 2,
            height: 3,
        };
        assert_eq!(
            with_clipboard(
                v(),
                Some(Held {
                    text: None,
                    picture: Some(picture.clone())
                })
            ),
            [paste("", false), image]
        );
        let repeat_v = InputEventKind::KeyDown {
            key: "v".to_owned(),
            modifiers: MOD_CTRL,
            repeat: true,
        };
        assert_eq!(
            with_clipboard(
                repeat_v,
                Some(Held {
                    text: None,
                    picture: Some(picture)
                })
            ),
            [paste("", true)],
            "held paste key repeat must not emit repeated PasteImage events"
        );
        let up = || InputEventKind::PointerUp {
            x: 1.0,
            y: 2.0,
            button: 2,
            modifiers: 0,
        };
        assert_eq!(
            with_clipboard(up(), text("a")),
            [
                up(),
                InputEventKind::PasteAt {
                    x: 1.0,
                    y: 2.0,
                    text: "a".to_owned()
                }
            ]
        );
        assert_eq!(with_clipboard(up(), Some(Held::default())), [up()]);
    }

    #[test]
    fn boxes_become_whole_pixels_inside_the_picture() {
        let image = RasterImage {
            width: 100,
            height: 50,
            rgba: Vec::new(),
        };
        let of = |b: Rect, scale| device_box(b, scale, &image).map(|r| (r.x, r.y, r.width.get(), r.height.get()));
        assert_eq!(of(Rect::new(10.2, 4.0, 5.0, 5.0), 1.25), Some((12, 5, 7, 7)));
        assert_eq!(of(Rect::new(-5.0, 40.0, 500.0, 500.0), 1.0), Some((0, 40, 100, 10)));
        assert_eq!(of(Rect::new(0.0, 0.0, f32::MAX, f32::MAX), 1.0), Some((0, 0, 100, 50)));
        assert_eq!(of(Rect::new(200.0, 0.0, 5.0, 5.0), 1.0), None);
    }
}
