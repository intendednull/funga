//! Stepped, headless test harness for driving any [`Component`] without opening a window.
//!
//! Mounts the component on a deterministic `Runtime::stepped`, lets tests press controls by label
//! or id, click/hover/scroll at points, resize the viewport, focus/type/paste into text fields,
//! inspect visible text, switch system colour schemes, inspect copied text and window commands,
//! and advance the runtime clock.

use crate::component::{Component, ThemePlugin, Ui};
use crate::font::{FixedFallbackMeasurer, TextMeasurer};
use crate::host::{
    ActionRegistry, CopySink, FocusCmd, HostPointerTarget, MycenaConfig, MycenaFace, MycenaPlugin, TestHostProbe,
    WindowCmd,
};
use crate::proto::{ColorScheme, DisplayList, DrawCmd, HitBox, InputEvent, InputEventKind, Rect};
use crate::theme::Theme;
use crate::view::Px;
use funga_stroma::{In, Key, Local, Plugin, Read, Runtime, Setup, SetupError, State, To};
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

const DEFAULT_TEST_WIDTH: f32 = 800.0;
const DEFAULT_TEST_HEIGHT: f32 = 600.0;
const SETTLE_LIMIT: u64 = 10_000;

/// Errors returned by [`App`] test operations.
#[non_exhaustive]
pub enum TestError {
    Setup(SetupError),
    #[cfg(feature = "fonts")]
    Font(crate::font::FontError),
    NotFound {
        target: String,
        available_texts: Vec<String>,
        available_ids: Vec<String>,
    },
    Ambiguous {
        target: String,
        matches: Vec<String>,
    },
    NotInteractive {
        target: String,
    },
    Disabled {
        target: String,
    },
    Offscreen {
        target: String,
        rect: Rect,
        viewport: (f32, f32),
    },
    Covered {
        target: String,
        covered_by: String,
    },
    NoFocusedInput,
    DispatchFailed {
        target: String,
        unregistered: Vec<String>,
        failures: u64,
    },
    HandlerFailed {
        actor: String,
        error: String,
    },
    Input(String),
}

impl fmt::Debug for TestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for TestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Setup(e) => write!(f, "component setup failed: {e}"),
            #[cfg(feature = "fonts")]
            Self::Font(e) => write!(f, "font error: {e}"),
            Self::NotFound {
                target,
                available_texts,
                available_ids,
            } => write!(
                f,
                "could not find visible control `{target}` (visible texts: {available_texts:?}; ids: {available_ids:?})"
            ),
            Self::Ambiguous { target, matches } => write!(
                f,
                "label `{target}` matched {} controls ({}); give each an `.id(..)` and address it by id",
                matches.len(),
                matches.join(", ")
            ),
            Self::NotInteractive { target } => {
                write!(
                    f,
                    "`{target}` is not an interactive control (no action, copy, or input)"
                )
            }
            Self::Disabled { target } => write!(f, "control `{target}` is disabled"),
            Self::Offscreen { target, rect, viewport } => write!(
                f,
                "control `{target}` at ({:.1}, {:.1}, {:.1}x{:.1}) is outside the {:.0}x{:.0} window",
                rect.x, rect.y, rect.w, rect.h, viewport.0, viewport.1
            ),
            Self::Covered { target, covered_by } => {
                write!(f, "control `{target}` is covered at its press point by `{covered_by}`")
            }
            Self::NoFocusedInput => {
                write!(f, "no text input is focused; call `focus(..)` before typing or pasting")
            }
            Self::DispatchFailed {
                target,
                unregistered,
                failures,
            } => {
                if unregistered.is_empty() {
                    write!(
                        f,
                        "pressing `{target}` produced {failures} dispatch failure(s); check its target handler"
                    )
                } else {
                    write!(
                        f,
                        "pressing `{target}` sent unregistered message(s) {:?}; declare it with `ui.message` or `ui.action`, \
                         or map it with `ui.on_drag`, `ui.on_link` or `ui.on_paste_image`",
                        unregistered
                    )
                }
            }
            Self::HandlerFailed { actor, error } => {
                write!(f, "handler `{actor}` failed while settling: {error}")
            }
            Self::Input(msg) => write!(f, "failed to deliver test input: {msg}"),
        }
    }
}

impl std::error::Error for TestError {}

impl From<SetupError> for TestError {
    fn from(value: SetupError) -> Self {
        Self::Setup(value)
    }
}

#[cfg(feature = "fonts")]
impl From<crate::font::FontError> for TestError {
    fn from(value: crate::font::FontError) -> Self {
        Self::Font(value)
    }
}

/// Builder for configuring a stepped [`App`] test instance.
pub struct AppBuilder {
    width: f32,
    height: f32,
    seed: u64,
    theme: Option<Theme>,
    color_scheme: ColorScheme,
    measurer: Option<Arc<dyn TextMeasurer + Send + Sync>>,
    #[cfg(feature = "fonts")]
    fonts: Option<crate::font::FontBundle>,
}

impl Default for AppBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl AppBuilder {
    pub fn new() -> Self {
        Self {
            width: DEFAULT_TEST_WIDTH,
            height: DEFAULT_TEST_HEIGHT,
            seed: 1,
            theme: None,
            color_scheme: ColorScheme::Dark,
            measurer: None,
            #[cfg(feature = "fonts")]
            fonts: None,
        }
    }

    pub fn size(mut self, width: impl Px, height: impl Px) -> Self {
        self.width = width.into_px();
        self.height = height.into_px();
        self
    }

    pub fn seed(mut self, seed: u64) -> Self {
        self.seed = seed;
        self
    }

    /// Pin a fixed [`Theme`] instead of following `color_scheme`.
    pub fn theme(mut self, theme: Theme) -> Self {
        self.theme = Some(theme);
        self
    }

    /// Set the initial system [`ColorScheme`] (defaults to [`ColorScheme::Dark`]).
    pub fn color_scheme(mut self, scheme: ColorScheme) -> Self {
        self.color_scheme = scheme;
        self
    }

    pub fn measurer(mut self, measurer: Arc<dyn TextMeasurer + Send + Sync>) -> Self {
        self.measurer = Some(measurer);
        self
    }

    #[cfg(feature = "fonts")]
    pub fn fonts(mut self, bundle: crate::font::FontBundle) -> Self {
        self.fonts = Some(bundle);
        self
    }

    /// Mount `component` on a stepped runtime and settle until the first frame is laid out.
    pub fn mount<C: Component>(self, component: C) -> Result<App<C::Face>, TestError> {
        let measurer: Arc<dyn TextMeasurer + Send + Sync> = if let Some(m) = self.measurer {
            m
        } else {
            #[cfg(feature = "fonts")]
            if let Some(bundle) = &self.fonts {
                Arc::new(crate::font::FontMeasurer::from_bundle(bundle)?)
            } else {
                Arc::new(FixedFallbackMeasurer)
            }
            #[cfg(not(feature = "fonts"))]
            {
                Arc::new(FixedFallbackMeasurer)
            }
        };

        let actions = ActionRegistry::new().into_shared();
        let copies = Arc::new(TestCopySink::default());
        let window_cmds = Arc::new(Mutex::new(Vec::new()));
        let probe = TestHostProbe::default();
        let initial_theme = self.theme.unwrap_or_else(|| Theme::for_scheme(self.color_scheme));
        let follow_system = self.theme.is_none();

        let mut cfg = MycenaConfig::headless(self.width, self.height)
            .with_measurer(measurer)
            .with_actions(actions.clone())
            .with_theme(initial_theme)
            .with_follow_system_theme(follow_system)
            .with_color_scheme(self.color_scheme)
            .with_test_probe(probe.clone());
        cfg.copies = Some(Arc::clone(&copies) as Arc<dyn CopySink>);

        let rt = Runtime::stepped(self.seed);
        let (_ui_h, mycena) = rt.add(MycenaPlugin::new(cfg), "mycena")?;
        let (_th_h, theme_read) = rt.add(
            ThemePlugin {
                color_scheme: mycena.color_scheme,
                initial: initial_theme,
                fixed: !follow_system,
            },
            "mycena-theme",
        )?;
        let (_wc_h, window_cmd) = rt.add(
            TestWindowCmdPlugin {
                log: Arc::clone(&window_cmds),
                actions: actions.clone(),
            },
            "mycena-window-cmd",
        )?;
        let (_root_h, face) = rt.add(
            TestMountPlugin {
                component,
                face: mycena,
                actions,
                theme: theme_read,
                window_cmd,
            },
            "mycena-root",
        )?;

        let mut app = App {
            rt,
            mycena,
            face,
            dl: DisplayList::default(),
            next_seq: 0,
            elapsed_ns: 0,
            copies,
            window_cmds,
            probe,
        };
        app.settle();
        Ok(app)
    }
}

/// Stepped, headless driver for testing any [`Component`] without opening a window.
pub struct App<F> {
    rt: Runtime,
    mycena: MycenaFace,
    face: F,
    dl: DisplayList,
    next_seq: u64,
    elapsed_ns: u64,
    copies: Arc<TestCopySink>,
    window_cmds: Arc<Mutex<Vec<WindowCmd>>>,
    probe: TestHostProbe,
}

impl App<()> {
    /// Start an [`AppBuilder`] for custom viewport size, seed, fonts, or theme.
    pub fn builder() -> AppBuilder {
        AppBuilder::new()
    }
}

impl<F> App<F> {
    /// Mount `component` with default test settings (`800 x 600`, deterministic seed `1`,
    /// `FixedFallbackMeasurer`, dark scheme).
    pub fn new<C: Component<Face = F>>(component: C) -> Result<Self, TestError> {
        AppBuilder::new().mount(component)
    }

    /// Settle ready tasks without advancing the virtual clock, then refresh the [`DisplayList`].
    pub fn settle(&mut self) {
        let _ = self.rt.run_until_settled(SETTLE_LIMIT);
        if let Ok(Some(dl)) = self.mycena.display_list.get() {
            self.dl = dl;
        }
    }

    /// Advance the stepped runtime clock by `duration` and settle.
    pub fn advance(&mut self, duration: Duration) {
        let dt_ns = duration.as_nanos().min(u64::MAX as u128) as u64;
        self.elapsed_ns = self.elapsed_ns.saturating_add(dt_ns);
        let _ = self.rt.advance_by(duration, SETTLE_LIMIT);
        self.settle();
    }

    /// Simulate a system colour-scheme change and settle.
    pub fn set_color_scheme(&mut self, scheme: ColorScheme) -> Result<(), TestError> {
        let before = self.snapshot_actor_errors();
        self.send_input(InputEventKind::ColorSchemeChanged { scheme })?;
        self.settle();
        self.check_actor_errors(&before)
    }

    /// Press a visible interactive control (button, link, copy target, or text input) by its
    /// `.id(..)` (child ids are scoped as `"child/id"`) or its unique visible text label.
    ///
    /// Asks the host itself what lies at the press point and what took the press, failing if the
    /// control is missing, ambiguous, not interactive, disabled, outside the window, covered by
    /// another control or an open overlay/dialog, or if its message failed to dispatch or its
    /// handler failed.
    pub fn press(&mut self, id_or_label: &str) -> Result<(), TestError> {
        let target = self.resolve_target(id_or_label, false)?;
        let (x, y) = target.point();
        let actors_before = self.snapshot_actor_errors();
        // Move first and ask the host what would receive a press here so we never accidentally
        // click an unrelated button or dismiss a dialog when the requested target is covered.
        self.send_input(InputEventKind::PointerMove { x, y })?;
        self.settle();
        self.check_actor_errors(&actors_before)?;
        if let Some(hit) = self.probe.last_move()
            && !target.matches_host(&hit)
        {
            return Err(TestError::Covered {
                target: id_or_label.to_owned(),
                covered_by: self.describe_host_target(&hit),
            });
        }

        self.probe.clear_press();
        let facts_before = self.snapshot_facts();
        let actors_before = self.snapshot_actor_errors();
        self.send_input(InputEventKind::PointerDown {
            x,
            y,
            button: 0,
            modifiers: 0,
        })?;
        self.send_input(InputEventKind::PointerUp {
            x,
            y,
            button: 0,
            modifiers: 0,
        })?;
        self.settle();
        self.check_actor_errors(&actors_before)?;
        self.check_dispatch_facts(id_or_label, &facts_before)?;
        let outcome = self.probe.last_press().unwrap_or(HostPointerTarget::Nothing);
        if !target.matches_host(&outcome) {
            return Err(TestError::Covered {
                target: id_or_label.to_owned(),
                covered_by: self.describe_host_target(&outcome),
            });
        }
        Ok(())
    }

    /// Click at logical coordinates `(x, y)` through the same pointer events as a window.
    pub fn press_at(&mut self, x: f32, y: f32) -> Result<(), TestError> {
        let facts_before = self.snapshot_facts();
        let actors_before = self.snapshot_actor_errors();
        self.send_input(InputEventKind::PointerMove { x, y })?;
        self.send_input(InputEventKind::PointerDown {
            x,
            y,
            button: 0,
            modifiers: 0,
        })?;
        self.send_input(InputEventKind::PointerUp {
            x,
            y,
            button: 0,
            modifiers: 0,
        })?;
        self.settle();
        self.check_actor_errors(&actors_before)?;
        self.check_dispatch_facts(&format!("({x:.1}, {y:.1})"), &facts_before)?;
        Ok(())
    }

    /// Move the pointer onto a visible control by id or label and settle.
    pub fn hover(&mut self, id_or_label: &str) -> Result<(), TestError> {
        let rect = self.find_any_visible_rect(id_or_label)?;
        self.hover_at(rect.x + rect.w * 0.5, rect.y + rect.h * 0.5)
    }

    /// Move the pointer to logical coordinates `(x, y)` and settle.
    pub fn hover_at(&mut self, x: f32, y: f32) -> Result<(), TestError> {
        let actors_before = self.snapshot_actor_errors();
        self.send_input(InputEventKind::PointerMove { x, y })?;
        self.settle();
        self.check_actor_errors(&actors_before)
    }

    /// Send a wheel scroll event at logical coordinates `(x, y)` and settle.
    pub fn scroll(&mut self, x: f32, y: f32, delta_x: f32, delta_y: f32) -> Result<(), TestError> {
        let actors_before = self.snapshot_actor_errors();
        self.send_input(InputEventKind::Wheel { x, y, delta_x, delta_y })?;
        self.settle();
        self.check_actor_errors(&actors_before)
    }

    /// Resize the test window to logical dimensions `(width, height)` and settle.
    pub fn resize(&mut self, width: impl Px, height: impl Px) -> Result<(), TestError> {
        let actors_before = self.snapshot_actor_errors();
        let scale_factor = if self.dl.scale_factor > 0.0 {
            self.dl.scale_factor
        } else {
            1.0
        };
        self.send_input(InputEventKind::Resize {
            width: width.into_px(),
            height: height.into_px(),
            scale_factor,
        })?;
        self.settle();
        self.check_actor_errors(&actors_before)
    }

    /// Focus a visible text input, button, link, or other focusable element by its `.id(..)`
    /// (child ids are scoped as `"child/id"`), placeholder, or unique visible label.
    ///
    /// Text inputs are clicked directly; buttons and other focusable controls are focused via
    /// [`FocusCmd`] so focusing a button does not trigger its click action.
    pub fn focus(&mut self, id_or_label: &str) -> Result<(), TestError> {
        let target = self.resolve_target(id_or_label, true)?;
        let (x, y) = target.point();
        let actors_before = self.snapshot_actor_errors();
        self.send_input(InputEventKind::PointerMove { x, y })?;
        self.settle();
        self.check_actor_errors(&actors_before)?;
        if let Some(hit) = self.probe.last_move()
            && !target.matches_host(&hit)
        {
            return Err(TestError::Covered {
                target: id_or_label.to_owned(),
                covered_by: self.describe_host_target(&hit),
            });
        }

        let facts_before = self.snapshot_facts();
        let actors_before = self.snapshot_actor_errors();
        match &target {
            ResolvedTarget::HitBox {
                is_text_input: true, ..
            } => {
                self.probe.clear_press();
                self.send_input(InputEventKind::PointerDown {
                    x,
                    y,
                    button: 0,
                    modifiers: 0,
                })?;
                self.send_input(InputEventKind::PointerUp {
                    x,
                    y,
                    button: 0,
                    modifiers: 0,
                })?;
                self.settle();
                self.check_actor_errors(&actors_before)?;
                self.check_dispatch_facts(id_or_label, &facts_before)?;
                let outcome = self.probe.last_press().unwrap_or(HostPointerTarget::Nothing);
                if !target.matches_host(&outcome) {
                    return Err(TestError::Covered {
                        target: id_or_label.to_owned(),
                        covered_by: self.describe_host_target(&outcome),
                    });
                }
                Ok(())
            }
            ResolvedTarget::HitBox { id, .. }
            | ResolvedTarget::Link { id, .. }
            | ResolvedTarget::Focusable { id, .. } => {
                self.mycena
                    .focus_cmd
                    .try_send(FocusCmd::new(id.clone()))
                    .map_err(|e| TestError::Input(e.to_string()))?;
                self.settle();
                self.check_actor_errors(&actors_before)?;
                self.check_dispatch_facts(id_or_label, &facts_before)?;
                let focused = self.mycena.focus.get().ok().flatten().and_then(|f| f.focused_id);
                if focused.as_deref() != Some(id.as_str()) {
                    return Err(TestError::NotInteractive {
                        target: id_or_label.to_owned(),
                    });
                }
                Ok(())
            }
        }
    }

    /// Insert text into the currently focused text input and settle.
    ///
    /// Fails with [`TestError::NoFocusedInput`] if no enabled text input is focused.
    pub fn type_text(&mut self, text: &str) -> Result<(), TestError> {
        self.require_focused_input()?;
        let facts_before = self.snapshot_facts();
        let actors_before = self.snapshot_actor_errors();
        self.send_input(InputEventKind::TextInsert { text: text.to_owned() })?;
        self.settle();
        self.check_actor_errors(&actors_before)?;
        self.check_dispatch_facts("type_text", &facts_before)?;
        Ok(())
    }

    /// Paste plain text into the currently focused text input and settle.
    ///
    /// Fails with [`TestError::NoFocusedInput`] if no enabled text input is focused.
    pub fn paste(&mut self, text: &str) -> Result<(), TestError> {
        self.require_focused_input()?;
        let facts_before = self.snapshot_facts();
        let actors_before = self.snapshot_actor_errors();
        self.send_input(InputEventKind::Paste { text: text.to_owned() })?;
        self.settle();
        self.check_actor_errors(&actors_before)?;
        self.check_dispatch_facts("paste", &facts_before)?;
        Ok(())
    }

    /// Press and release a named key (e.g. `"Enter"`, `"Tab"`, `"Backspace"`, `"Escape"`) and settle.
    pub fn key(&mut self, key: &str) -> Result<(), TestError> {
        self.key_with(key, 0)
    }

    /// Press and release a key with modifier bitflags (`MOD_CTRL`, `MOD_SHIFT`, `MOD_ALT`, `MOD_META`).
    pub fn key_with(&mut self, key: &str, modifiers: u8) -> Result<(), TestError> {
        let facts_before = self.snapshot_facts();
        let actors_before = self.snapshot_actor_errors();
        self.send_input(InputEventKind::KeyDown {
            key: key.to_owned(),
            modifiers,
            repeat: false,
        })?;
        self.send_input(InputEventKind::KeyUp {
            key: key.to_owned(),
            modifiers,
        })?;
        self.settle();
        self.check_actor_errors(&actors_before)?;
        self.check_dispatch_facts(key, &facts_before)?;
        Ok(())
    }

    /// Visible text strings inside the current viewport and active clips, in paint order.
    pub fn texts(&self) -> Vec<&str> {
        visible_text_runs(&self.dl).into_iter().map(|(_, t)| t).collect()
    }

    /// All text strings in the current [`DisplayList`], including those clipped or below the window.
    pub fn texts_anywhere(&self) -> Vec<&str> {
        self.dl
            .cmds
            .iter()
            .filter_map(|cmd| match cmd {
                DrawCmd::Text { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }

    /// Join all visible text strings with newlines.
    pub fn text(&self) -> String {
        self.texts().join("\n")
    }

    /// True if any visible [`DrawCmd::Text`] inside the window equals `exact`.
    pub fn has_text(&self, exact: &str) -> bool {
        self.texts().contains(&exact)
    }

    /// True if any [`DrawCmd::Text`] anywhere in the [`DisplayList`] (even offscreen) equals `exact`.
    pub fn has_text_anywhere(&self, exact: &str) -> bool {
        self.texts_anywhere().contains(&exact)
    }

    /// True if any visible [`DrawCmd::Text`] inside the window contains `needle`.
    pub fn contains_text(&self, needle: &str) -> bool {
        self.texts().iter().any(|t| t.contains(needle))
    }

    /// True if any [`DrawCmd::Text`] anywhere in the [`DisplayList`] contains `needle`.
    pub fn contains_text_anywhere(&self, needle: &str) -> bool {
        self.texts_anywhere().iter().any(|t| t.contains(needle))
    }

    /// Most recent text copied through `.copies(..)` or [`Ui::copy_text`].
    pub fn copied_text(&self) -> Option<String> {
        self.copies.last_copied.lock().clone()
    }

    /// Window commands sent by components through [`Ui::window_cmd`], in order.
    pub fn window_commands(&self) -> Vec<WindowCmd> {
        self.window_cmds.lock().clone()
    }

    /// Latest laid-out [`DisplayList`].
    pub fn display_list(&self) -> &DisplayList {
        &self.dl
    }

    /// Face returned by the root [`Component`].
    pub fn face(&self) -> &F {
        &self.face
    }

    /// Underlying stepped [`Runtime`] for inspecting slots or advancing state directly.
    pub fn runtime(&self) -> &Runtime {
        &self.rt
    }

    /// Rasterize the current frame using `fonts` without opening any window.
    #[cfg(feature = "painter")]
    pub fn paint(
        &self,
        fonts: &crate::font::FontBundle,
    ) -> Result<crate::raster::RasterImage, crate::raster::RasterError> {
        let mut raster = crate::raster::CpuRasterizer::new(fonts)?;
        raster.render(&self.dl)
    }

    /// Rasterize the current frame and write it to `path` as a PNG without opening any window.
    #[cfg(feature = "painter")]
    pub fn save_png(
        &self,
        fonts: &crate::font::FontBundle,
        path: impl AsRef<std::path::Path>,
    ) -> Result<(), crate::raster::RasterError> {
        let img = self.paint(fonts)?;
        crate::raster::write_png(&img, path.as_ref())
    }

    /// Drop the runtime and wait up to `timeout` for clean shutdown (`end_watch`).
    pub fn close(self, timeout: Duration) -> bool {
        let end = self.rt.end_watch();
        drop(self.face);
        drop(self.rt);
        end.wait(timeout)
    }

    fn require_focused_input(&self) -> Result<(), TestError> {
        let focused = self.mycena.focus.get().ok().flatten().and_then(|f| f.focused_id);
        let Some(fid) = focused else {
            return Err(TestError::NoFocusedInput);
        };
        let valid = self
            .dl
            .hit_boxes
            .iter()
            .any(|hb| hb.id == fid && hb.is_text_input && !hb.disabled);
        if valid { Ok(()) } else { Err(TestError::NoFocusedInput) }
    }

    fn snapshot_facts(&self) -> (u64, BTreeSet<String>) {
        let facts = self.mycena.facts.get().ok().flatten().unwrap_or_default();
        (facts.dispatch_failures, facts.without_address)
    }

    fn check_dispatch_facts(&self, target: &str, before: &(u64, BTreeSet<String>)) -> Result<(), TestError> {
        let after = self.mycena.facts.get().ok().flatten().unwrap_or_default();
        let delta = after.dispatch_failures.saturating_sub(before.0);
        let unregistered: Vec<String> = after.without_address.difference(&before.1).cloned().collect();
        if delta > 0 || !unregistered.is_empty() {
            return Err(TestError::DispatchFailed {
                target: target.to_owned(),
                unregistered,
                failures: delta,
            });
        }
        Ok(())
    }

    fn snapshot_actor_errors(&self) -> BTreeMap<u64, u64> {
        self.rt
            .actor_facts()
            .into_iter()
            .map(|a| (a.id, a.errors.saturating_add(a.crashes)))
            .collect()
    }

    fn check_actor_errors(&self, before: &BTreeMap<u64, u64>) -> Result<(), TestError> {
        for a in self.rt.actor_facts() {
            let prev = before.get(&a.id).copied().unwrap_or(0);
            let now = a.errors.saturating_add(a.crashes);
            if now > prev {
                return Err(TestError::HandlerFailed {
                    actor: a.name,
                    error: a.last_error.unwrap_or_else(|| "actor failed".to_owned()),
                });
            }
        }
        Ok(())
    }

    fn send_input(&mut self, kind: InputEventKind) -> Result<(), TestError> {
        self.next_seq = self.next_seq.saturating_add(1);
        self.elapsed_ns = self.elapsed_ns.saturating_add(1_000_000);
        self.mycena
            .raw_input
            .try_send(InputEvent {
                seq: self.next_seq,
                ts_ns: self.elapsed_ns,
                kind,
            })
            .map_err(|e| TestError::Input(e.to_string()))
    }

    fn viewport_rect(&self) -> Rect {
        Rect::new(0.0, 0.0, self.dl.width, self.dl.height)
    }

    fn find_any_visible_rect(&self, id_or_label: &str) -> Result<Rect, TestError> {
        let vp = self.viewport_rect();
        if let Some(sem) = self.dl.semantics.iter().rev().find(|s| s.id == id_or_label) {
            let vis = intersect_rect(sem.rect, vp);
            if vis.w > 0.0 && vis.h > 0.0 {
                return Ok(vis);
            }
            return Err(TestError::Offscreen {
                target: id_or_label.to_owned(),
                rect: sem.rect,
                viewport: (vp.w, vp.h),
            });
        }
        let matches: Vec<(Rect, String)> = visible_text_runs(&self.dl)
            .into_iter()
            .filter(|(_, t)| t.trim() == id_or_label)
            .map(|(r, _)| (r, format!("text `{id_or_label}` at ({:.0},{:.0})", r.x, r.y)))
            .collect();
        if matches.len() > 1 {
            return Err(TestError::Ambiguous {
                target: id_or_label.to_owned(),
                matches: matches.into_iter().map(|(_, d)| d).collect(),
            });
        }
        if let Some((r, _)) = matches.into_iter().next() {
            return Ok(r);
        }
        Err(self.not_found_err(id_or_label))
    }

    fn resolve_target(&self, id_or_label: &str, for_focus: bool) -> Result<ResolvedTarget, TestError> {
        let is_eligible_hb = |hb: &HitBox| hb.action.is_some() || hb.is_copy_target || hb.is_text_input;

        // 1. Exact id lookup on HitBox or SemanticBox (links & focusable elements).
        let id_hits: Vec<usize> = self
            .dl
            .hit_boxes
            .iter()
            .enumerate()
            .filter(|(_, hb)| hb.id == id_or_label)
            .map(|(i, _)| i)
            .collect();
        if !id_hits.is_empty() {
            if id_hits.len() > 1 {
                let matches = id_hits
                    .iter()
                    .filter_map(|&i| self.dl.hit_boxes.get(i).map(describe_hitbox))
                    .collect();
                return Err(TestError::Ambiguous {
                    target: id_or_label.to_owned(),
                    matches,
                });
            }
            let Some(&idx) = id_hits.first() else {
                return Err(self.not_found_err(id_or_label));
            };
            let Some(hb) = self.dl.hit_boxes.get(idx) else {
                return Err(self.not_found_err(id_or_label));
            };
            if hb.disabled {
                return Err(TestError::Disabled {
                    target: id_or_label.to_owned(),
                });
            }
            if !is_eligible_hb(hb) {
                return Err(TestError::NotInteractive {
                    target: id_or_label.to_owned(),
                });
            }
            let (x, y) = self.visible_center(id_or_label, hb.rect)?;
            return Ok(ResolvedTarget::HitBox {
                id: hb.id.clone(),
                is_text_input: hb.is_text_input,
                x,
                y,
            });
        }

        if let Some(sem) = self.dl.semantics.iter().rev().find(|s| s.id == id_or_label) {
            if sem.disabled {
                return Err(TestError::Disabled {
                    target: id_or_label.to_owned(),
                });
            }
            if sem.role == "link" {
                let (x, y) = self.visible_center(id_or_label, sem.rect)?;
                return Ok(ResolvedTarget::Link {
                    id: sem.id.clone(),
                    x,
                    y,
                });
            }
            if for_focus && !matches!(sem.role.as_str(), "text" | "rich_text" | "icon" | "circle" | "image") {
                let (x, y) = self.visible_center(id_or_label, sem.rect)?;
                return Ok(ResolvedTarget::Focusable {
                    id: sem.id.clone(),
                    x,
                    y,
                });
            }
            return Err(TestError::NotInteractive {
                target: id_or_label.to_owned(),
            });
        }

        // 2. Match by semantic label (covers buttons, inputs, copy targets, and links).
        let mut matched: Vec<Candidate> = Vec::new();
        let mut saw_non_interactive = false;
        let mut saw_disabled = false;

        for sem in &self.dl.semantics {
            if sem.label != id_or_label {
                continue;
            }
            if let Some(idx) = self
                .dl
                .hit_boxes
                .iter()
                .position(|hb| hb.id == sem.id && (is_eligible_hb(hb) || hb.disabled))
            {
                let cand = Candidate::HitBox(idx);
                if !matched.contains(&cand) {
                    matched.push(cand);
                }
            } else if sem.role == "link" {
                let cand = Candidate::Link {
                    id: sem.id.clone(),
                    rect: sem.rect,
                    disabled: sem.disabled,
                };
                if !matched.contains(&cand) {
                    matched.push(cand);
                }
            } else if sem.disabled {
                saw_disabled = true;
            } else {
                saw_non_interactive = true;
            }
        }

        // 3. Fallback: match DrawCmd::Text enclosed in an interactive HitBox or link SemanticBox.
        let mut saw_covered = false;
        if matched.is_empty() {
            for (cmd_idx, text_rect, text_str) in all_text_runs(&self.dl) {
                if text_str.trim() != id_or_label {
                    continue;
                }
                let cx = text_rect.x + (text_rect.w * 0.25).clamp(1.0, 4.0);
                let cy = text_rect.y + text_rect.h * 0.5;
                if text_is_covered_in_cmds(&self.dl, cmd_idx, cx, cy) {
                    saw_covered = true;
                    continue;
                }
                if let Some(idx) = topmost_matching_hitbox(&self.dl.hit_boxes, cx, cy, |hb| {
                    if !(is_eligible_hb(hb) || hb.disabled) {
                        return false;
                    }
                    let other_label = self
                        .dl
                        .semantics
                        .iter()
                        .find(|s| s.id == hb.id && !s.label.is_empty())
                        .is_some_and(|s| s.label != id_or_label);
                    !other_label
                }) {
                    let cand = Candidate::HitBox(idx);
                    if !matched.contains(&cand) {
                        matched.push(cand);
                    }
                } else if let Some(sem) = self
                    .dl
                    .semantics
                    .iter()
                    .rev()
                    .find(|s| s.role == "link" && s.rect.contains(cx, cy))
                {
                    let cand = Candidate::Link {
                        id: sem.id.clone(),
                        rect: sem.rect,
                        disabled: sem.disabled,
                    };
                    if !matched.contains(&cand) {
                        matched.push(cand);
                    }
                } else {
                    saw_non_interactive = true;
                }
            }
        }

        if matched.len() > 1 {
            let matches = matched
                .iter()
                .filter_map(|c| match c {
                    Candidate::HitBox(i) => self.dl.hit_boxes.get(*i).map(describe_hitbox),
                    Candidate::Link { id, rect, .. } => Some(format!(
                        "link `{id}` at ({:.0},{:.0} {:.0}x{:.0})",
                        rect.x, rect.y, rect.w, rect.h
                    )),
                })
                .collect();
            return Err(TestError::Ambiguous {
                target: id_or_label.to_owned(),
                matches,
            });
        }

        if let Some(cand) = matched.into_iter().next() {
            match cand {
                Candidate::HitBox(idx) => {
                    let Some(hb) = self.dl.hit_boxes.get(idx) else {
                        return Err(self.not_found_err(id_or_label));
                    };
                    if hb.disabled {
                        return Err(TestError::Disabled {
                            target: id_or_label.to_owned(),
                        });
                    }
                    if !is_eligible_hb(hb) {
                        return Err(TestError::NotInteractive {
                            target: id_or_label.to_owned(),
                        });
                    }
                    let (x, y) = self.visible_center(id_or_label, hb.rect)?;
                    return Ok(ResolvedTarget::HitBox {
                        id: hb.id.clone(),
                        is_text_input: hb.is_text_input,
                        x,
                        y,
                    });
                }
                Candidate::Link { id, rect, disabled } => {
                    if disabled {
                        return Err(TestError::Disabled {
                            target: id_or_label.to_owned(),
                        });
                    }
                    let (x, y) = self.visible_center(id_or_label, rect)?;
                    return Ok(ResolvedTarget::Link { id, x, y });
                }
            }
        }

        if saw_covered {
            return Err(TestError::Covered {
                target: id_or_label.to_owned(),
                covered_by: "a layer painted in front of it".to_owned(),
            });
        }

        if saw_disabled {
            return Err(TestError::Disabled {
                target: id_or_label.to_owned(),
            });
        }

        if saw_non_interactive {
            return Err(TestError::NotInteractive {
                target: id_or_label.to_owned(),
            });
        }

        Err(self.not_found_err(id_or_label))
    }

    fn visible_center(&self, target: &str, rect: Rect) -> Result<(f32, f32), TestError> {
        let vp = self.viewport_rect();
        let vis = intersect_rect(rect, vp);
        if vis.w <= 0.0 || vis.h <= 0.0 {
            return Err(TestError::Offscreen {
                target: target.to_owned(),
                rect,
                viewport: (vp.w, vp.h),
            });
        }
        Ok((vis.x + vis.w * 0.5, vis.y + vis.h * 0.5))
    }

    fn describe_host_target(&self, got: &HostPointerTarget) -> String {
        match got {
            HostPointerTarget::Overlay { id, backdrop: true } => {
                format!("dialog/overlay backdrop (id `{id}`)")
            }
            HostPointerTarget::Overlay { id, backdrop: false } => {
                format!("open overlay (id `{id}`)")
            }
            HostPointerTarget::HitBox(id) => self
                .dl
                .semantics
                .iter()
                .find(|s| s.id == *id && !s.label.is_empty())
                .map(|s| format!("{} (id `{id}`)", s.label))
                .unwrap_or_else(|| format!("control `{id}`")),
            HostPointerTarget::Link { track_id, .. } => format!("link `{track_id}`"),
            HostPointerTarget::Drag(id) => format!("drag handle `{id}`"),
            HostPointerTarget::Scrollbar(id) => format!("scrollbar `{id}`"),
            HostPointerTarget::ForeignLinkDialog(id) => format!("link confirmation dialog (`{id}`)"),
            HostPointerTarget::Focusable(id) => format!("element `{id}`"),
            HostPointerTarget::Nothing => "nothing interactive at the press point".to_owned(),
        }
    }

    fn not_found_err(&self, target: &str) -> TestError {
        let available_texts = self.texts().into_iter().map(str::to_owned).collect();
        let available_ids = self.dl.semantics.iter().map(|s| s.id.clone()).collect();
        TestError::NotFound {
            target: target.to_owned(),
            available_texts,
            available_ids,
        }
    }
}

fn describe_hitbox(hb: &HitBox) -> String {
    format!(
        "id `{}` at ({:.0},{:.0} {:.0}x{:.0})",
        hb.id, hb.rect.x, hb.rect.y, hb.rect.w, hb.rect.h
    )
}

#[derive(Debug, Clone, PartialEq)]
enum Candidate {
    HitBox(usize),
    Link { id: String, rect: Rect, disabled: bool },
}

#[derive(Debug, Clone)]
enum ResolvedTarget {
    HitBox {
        id: String,
        is_text_input: bool,
        x: f32,
        y: f32,
    },
    Link {
        id: String,
        x: f32,
        y: f32,
    },
    Focusable {
        id: String,
        x: f32,
        y: f32,
    },
}

impl ResolvedTarget {
    fn point(&self) -> (f32, f32) {
        match *self {
            Self::HitBox { x, y, .. } | Self::Link { x, y, .. } | Self::Focusable { x, y, .. } => (x, y),
        }
    }

    fn matches_host(&self, got: &HostPointerTarget) -> bool {
        match (self, got) {
            (Self::HitBox { id, .. }, HostPointerTarget::HitBox(hid)) => id == hid,
            (Self::Link { id, .. }, HostPointerTarget::Link { track_id, focus_id }) => id == track_id || id == focus_id,
            (Self::Focusable { id, .. }, HostPointerTarget::Focusable(fid) | HostPointerTarget::HitBox(fid)) => {
                id == fid
            }
            _ => false,
        }
    }
}

fn intersect_rect(a: Rect, b: Rect) -> Rect {
    let x0 = a.x.max(b.x);
    let y0 = a.y.max(b.y);
    let x1 = a.right().min(b.right());
    let y1 = a.bottom().min(b.bottom());
    Rect::new(x0, y0, (x1 - x0).max(0.0), (y1 - y0).max(0.0))
}

fn topmost_matching_hitbox(hit_boxes: &[HitBox], x: f32, y: f32, pred: impl Fn(&HitBox) -> bool) -> Option<usize> {
    let mut best: Option<(usize, u32)> = None;
    for (i, hb) in hit_boxes.iter().enumerate() {
        if pred(hb) && hb.rect.contains(x, y) {
            match best {
                Some((_, best_po)) if hb.paint_order < best_po => {}
                _ => best = Some((i, hb.paint_order)),
            }
        }
    }
    best.map(|(i, _)| i)
}

fn text_run_rect(x: f32, y: f32, size: f32, text: &str) -> Rect {
    let h = size.max(1.0);
    let w = (h * text.chars().count().max(1) as f32 * 0.5).max(1.0);
    Rect::new(x, y, w, h)
}

fn all_text_runs(dl: &DisplayList) -> Vec<(usize, Rect, &str)> {
    dl.cmds
        .iter()
        .enumerate()
        .filter_map(|(i, cmd)| match cmd {
            DrawCmd::Text { x, y, size, text, .. } => Some((i, text_run_rect(*x, *y, *size, text), text.as_str())),
            _ => None,
        })
        .collect()
}

fn text_is_covered_in_cmds(dl: &DisplayList, text_cmd_idx: usize, px: f32, py: f32) -> bool {
    let vp = Rect::new(0.0, 0.0, dl.width, dl.height);
    let mut clips = vec![vp];
    let mut opacities = vec![1.0_f32];
    for (idx, cmd) in dl.cmds.iter().enumerate() {
        match cmd {
            DrawCmd::PushClip { x, y, w, h } => {
                let top = clips.last().copied().unwrap_or(vp);
                clips.push(intersect_rect(top, Rect::new(*x, *y, *w, *h)));
            }
            DrawCmd::PopClip => {
                if clips.len() > 1 {
                    clips.pop();
                }
            }
            DrawCmd::PushOpacity { alpha } => {
                let top = opacities.last().copied().unwrap_or(1.0);
                opacities.push(top * alpha.clamp(0.0, 1.0));
            }
            DrawCmd::PopOpacity => {
                if opacities.len() > 1 {
                    opacities.pop();
                }
            }
            _ if idx <= text_cmd_idx => {}
            DrawCmd::Rect { x, y, w, h, fill } if fill.a > 0 => {
                let alpha = opacities.last().copied().unwrap_or(1.0);
                let clip = clips.last().copied().unwrap_or(vp);
                if alpha > 0.0 && intersect_rect(Rect::new(*x, *y, *w, *h), clip).contains(px, py) {
                    return true;
                }
            }
            DrawCmd::RoundedRect { x, y, w, h, fill, .. } if fill.a > 0 => {
                let alpha = opacities.last().copied().unwrap_or(1.0);
                let clip = clips.last().copied().unwrap_or(vp);
                if alpha > 0.0 && intersect_rect(Rect::new(*x, *y, *w, *h), clip).contains(px, py) {
                    return true;
                }
            }
            DrawCmd::LinearGradient {
                x, y, w, h, gradient, ..
            } if gradient.stops.iter().any(|s| s.color.a > 0) => {
                let alpha = opacities.last().copied().unwrap_or(1.0);
                let clip = clips.last().copied().unwrap_or(vp);
                if alpha > 0.0 && intersect_rect(Rect::new(*x, *y, *w, *h), clip).contains(px, py) {
                    return true;
                }
            }
            DrawCmd::Image { x, y, w, h, .. } => {
                let alpha = opacities.last().copied().unwrap_or(1.0);
                let clip = clips.last().copied().unwrap_or(vp);
                if alpha > 0.0 && intersect_rect(Rect::new(*x, *y, *w, *h), clip).contains(px, py) {
                    return true;
                }
            }
            _ => {}
        }
    }
    false
}

fn visible_text_runs(dl: &DisplayList) -> Vec<(Rect, &str)> {
    let vp = Rect::new(0.0, 0.0, dl.width, dl.height);
    let mut clips = vec![vp];
    let mut out = Vec::new();
    for cmd in &dl.cmds {
        match cmd {
            DrawCmd::PushClip { x, y, w, h } => {
                let top = clips.last().copied().unwrap_or(vp);
                clips.push(intersect_rect(top, Rect::new(*x, *y, *w, *h)));
            }
            DrawCmd::PopClip => {
                if clips.len() > 1 {
                    clips.pop();
                }
            }
            DrawCmd::Text { x, y, size, text, .. } => {
                let clip = clips.last().copied().unwrap_or(vp);
                let r = text_run_rect(*x, *y, *size, text);
                let vis = intersect_rect(r, clip);
                if vis.w > 0.0 && vis.h > 0.0 {
                    out.push((vis, text.as_str()));
                }
            }
            _ => {}
        }
    }
    out
}

#[derive(Default)]
struct TestCopySink {
    last_copied: Mutex<Option<String>>,
}

impl CopySink for TestCopySink {
    fn copied(&self, text: &str) {
        *self.last_copied.lock() = Some(text.to_owned());
    }

    fn selected(&self, _text: &str) {}
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "mycena/TestWindowCmd@1")]
struct TestWindowCmdState;

#[derive(Clone)]
struct WindowCmdLogLocal(Arc<Mutex<Vec<WindowCmd>>>);

struct TestWindowCmdPlugin {
    log: Arc<Mutex<Vec<WindowCmd>>>,
    actions: crate::host::ActionRegistryHandle,
}

impl Plugin for TestWindowCmdPlugin {
    type Face = To<WindowCmd>;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let st = s.private_state_with((), TestWindowCmdState);
        let cmd = s.message::<WindowCmd>(());
        self.actions.register(cmd);
        let _ = s
            .group(st)
            .local(WindowCmdLogLocal(self.log))
            .on(
                cmd,
                |m: In<WindowCmd>, _st: &TestWindowCmdState, log: Local<WindowCmdLogLocal>| {
                    log.0.lock().push(m.into_inner());
                },
            )
            .finish();
        Ok(cmd)
    }
}

struct TestMountPlugin<C> {
    component: C,
    face: MycenaFace,
    actions: crate::host::ActionRegistryHandle,
    theme: Read<Theme>,
    window_cmd: To<WindowCmd>,
}

impl<C: Component> Plugin for TestMountPlugin<C> {
    type Face = C::Face;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        Ui::mount_root_with_window(self.component, &self.face, self.actions, self.theme, self.window_cmd, s)
    }
}
