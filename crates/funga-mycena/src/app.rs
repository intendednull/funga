//! High-level window runner (`funga_mycena::window("Counter").run(Counter)`).
//!
//! Assembles the Stroma runtime, `MycenaPlugin`, system or caller-supplied fonts, system-following
//! or fixed [`Theme`], root [`Component`], and OS window event loop, then ends the runtime cleanly
//! via `end_watch` when the window closes.

use crate::clipboard::SystemClipboard;
use crate::component::{Component, ThemePlugin, Ui};
use crate::font::{FontBundle, FontMeasurer};
use crate::host::{ActionRegistry, MycenaConfig, MycenaPlugin, WindowCmd};
use crate::input_queue::InputInbox;
use crate::proto::InputEvent;
use crate::system_fonts::load_system_fonts;
use crate::theme::{EmbeddedSlotChrome, ForeignLinkStrings, Theme, ViewportBreakpoints};
use crate::view::Px;
use crate::window::{FrameBridge, OwnFrame, WindowAsk, WindowConfig, WindowError, run_window_loop};
use funga_stroma::{In, Local, Runtime, SetupError, State, To};
use std::pin::Pin;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

type Closing = Pin<Box<dyn Future<Output = Result<(), WindowError>> + Send>>;

const DEFAULT_WINDOW_WIDTH: f32 = 800.0;
const DEFAULT_WINDOW_HEIGHT: f32 = 600.0;
const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Start configuring a native window with the given title.
///
/// ```no_run
/// # use funga_mycena::{Component, Ui, WindowError, text};
/// # use funga_stroma::{Setup, SetupError};
/// # struct App;
/// # impl Component for App {
/// #     type Face = ();
/// #     fn build(self, ui: &mut Ui, _s: &mut Setup) -> Result<(), SetupError> {
/// #         ui.static_view(text("Hello"));
/// #         Ok(())
/// #     }
/// # }
/// fn main() -> Result<(), WindowError> {
///     funga_mycena::window("Hello").run(App)
/// }
/// ```
pub fn window(title: impl Into<String>) -> WindowBuilder {
    WindowBuilder::new(title)
}

/// Builder for opening a native window driven by a root [`Component`].
pub struct WindowBuilder {
    title: String,
    app_id: Option<String>,
    width: f32,
    height: f32,
    fonts: Option<FontBundle>,
    theme: Option<Theme>,
    frame: Option<OwnFrame>,
    breakpoints: ViewportBreakpoints,
    embedded_chrome: EmbeddedSlotChrome,
    foreign_link_strings: ForeignLinkStrings,
    shutdown_timeout: Duration,
}

impl WindowBuilder {
    /// Create a builder with `title`, default size `800 x 600`, system fonts (including fallback
    /// scripts and colour emoji), and a theme that follows the system's light or dark preference
    /// on macOS and Windows (Linux X11/Wayland currently defaults to dark unless `.theme(...)` is
    /// set, because `winit 0.30` does not read desktop theme portals on Linux).
    pub fn new(title: impl Into<String>) -> Self {
        Self {
            title: title.into(),
            app_id: None,
            width: DEFAULT_WINDOW_WIDTH,
            height: DEFAULT_WINDOW_HEIGHT,
            fonts: None,
            theme: None,
            frame: None,
            breakpoints: ViewportBreakpoints::default(),
            embedded_chrome: EmbeddedSlotChrome::default(),
            foreign_link_strings: ForeignLinkStrings::default(),
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
        }
    }

    /// Initial logical window size in pixels.
    pub fn size(mut self, width: impl Px, height: impl Px) -> Self {
        self.width = width.into_px();
        self.height = height.into_px();
        self
    }

    /// Desktop application id (Wayland app_id / X11 WM_CLASS).
    pub fn app_id(mut self, app_id: impl Into<String>) -> Self {
        self.app_id = Some(app_id.into());
        self
    }

    /// Override automatic system font discovery with an explicit [`FontBundle`].
    pub fn fonts(mut self, fonts: FontBundle) -> Self {
        self.fonts = Some(fonts);
        self
    }

    /// Pin a specific [`Theme`] instead of following the system's light/dark preference.
    pub fn theme(mut self, theme: Theme) -> Self {
        self.theme = Some(theme);
        self
    }

    /// Use a custom app-drawn window frame instead of system decorations.
    pub fn frame(mut self, frame: OwnFrame) -> Self {
        self.frame = Some(frame);
        self
    }

    /// Override responsive viewport class breakpoints.
    pub fn breakpoints(mut self, breakpoints: ViewportBreakpoints) -> Self {
        self.breakpoints = breakpoints;
        self
    }

    /// Override text chrome for embedded untrusted view slots.
    pub fn embedded_chrome(mut self, chrome: EmbeddedSlotChrome) -> Self {
        self.embedded_chrome = chrome;
        self
    }

    /// Override labels shown in foreign-link preview tooltips and confirmation dialogs.
    pub fn foreign_link_strings(mut self, strings: ForeignLinkStrings) -> Self {
        self.foreign_link_strings = strings;
        self
    }

    /// Budget for closing work and runtime shutdown together (default five seconds).
    /// The system clipboard has its own half-second close limit.
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    /// Open the window, run `root` until the window closes, then wait for the Stroma runtime to
    /// finish shutting down cleanly (`end_watch`).
    pub fn run<C: Component>(self, root: C) -> Result<(), WindowError> {
        self.open(|_| Ok((root, None)))
    }

    /// Prepare the application on the window's runtime before mounting its root.
    ///
    /// Return the root and an unpolled future. Mycena runs the future on the live
    /// runtime after the event loop exits, also on window or root setup errors.
    /// Use it to stop children and flush storage. The runtime handle passed to
    /// `prepare` and its clones do not keep workers alive. If preparation itself
    /// fails, clean up anything already started before returning the error.
    ///
    /// [The shutdown budget](Self::shutdown_timeout) bounds the wait. On expiry
    /// Mycena starts shutdown and returns [`WindowError::Window`]. A timeout
    /// cannot undo external effects. Keep each future poll nonblocking.
    /// A window or mount error takes precedence over a logged closing error.
    pub fn run_with<C, F>(
        self,
        prepare: impl FnOnce(&Runtime) -> Result<(C, F), WindowError>,
    ) -> Result<(), WindowError>
    where
        C: Component,
        F: Future<Output = Result<(), WindowError>> + Send + 'static,
    {
        self.open(|rt| {
            let (root, closing) = prepare(rt)?;
            Ok((root, Some(Box::pin(closing))))
        })
    }

    fn open<C: Component>(
        self,
        prepare: impl FnOnce(&Runtime) -> Result<(C, Option<Closing>), WindowError>,
    ) -> Result<(), WindowError> {
        let fonts = match self.fonts {
            Some(bundle) => bundle,
            None => load_system_fonts()?,
        };
        let measurer = Arc::new(FontMeasurer::from_bundle(&fonts)?);
        let actions = ActionRegistry::new().into_shared();
        let bridge = Arc::new(FrameBridge::new());
        let clipboard = SystemClipboard::new().ok().map(Arc::new);

        let initial_theme = self.theme.unwrap_or_else(Theme::dark);
        let follow_system = self.theme.is_none();

        let mut cfg = MycenaConfig::headless(self.width, self.height)
            .with_measurer(measurer)
            .with_actions(actions.clone())
            .with_theme(initial_theme)
            .with_follow_system_theme(follow_system)
            .with_breakpoints(self.breakpoints)
            .with_embedded_chrome(self.embedded_chrome)
            .with_foreign_link_strings(self.foreign_link_strings)
            .with_on_display_list(bridge.callback());
        if let Some(cb) = &clipboard {
            cfg.copies = Some(Arc::clone(cb) as Arc<dyn crate::host::CopySink>);
        }
        let pictures = cfg.pictures.clone();

        let rt = Runtime::builder().build();
        let mut closing = None;
        let setup_res: Result<(crate::host::MycenaFace, InputInbox), WindowError> = (|| {
            let (_ui_h, face) = rt.add(MycenaPlugin::new(cfg), "mycena")?;
            let (_th_h, theme_read) = rt.add(
                ThemePlugin {
                    color_scheme: face.color_scheme,
                    initial: initial_theme,
                    fixed: !follow_system,
                },
                "mycena-theme",
            )?;
            let (_wc_h, (window_cmd, input_inbox)) = rt.add(
                WindowCmdPlugin {
                    bridge: Arc::clone(&bridge),
                    actions: actions.clone(),
                    raw_input: face.raw_input,
                },
                "mycena-window-cmd",
            )?;
            let (root, work) = prepare(&rt.for_inside())?;
            closing = work;
            let actions_clone = actions.clone();
            let (_root_h, _root_face) = rt.add(
                RootMountPlugin {
                    root,
                    face,
                    actions: actions_clone,
                    theme: theme_read,
                    window_cmd,
                },
                "mycena-root",
            )?;
            Ok((face, input_inbox))
        })();

        let (face, input_inbox) = match setup_res {
            Ok(pair) => pair,
            Err(err) => {
                return finish(rt, clipboard.as_deref(), self.shutdown_timeout, closing, Err(err));
            }
        };

        let app_id = self.app_id.unwrap_or_else(|| sanitize_app_id(&self.title));
        let win_cfg = WindowConfig {
            title: self.title,
            app_id,
            initial_width: self.width,
            initial_height: self.height,
            frame: self.frame,
        };

        let display_list = face.display_list;

        let loop_res = run_window_loop(
            win_cfg,
            display_list,
            input_inbox,
            fonts,
            bridge,
            pictures,
            clipboard.clone(),
        );
        finish(rt, clipboard.as_deref(), self.shutdown_timeout, closing, loop_res)
    }

    /// Mount `root` headlessly with the configured size, theme, and fonts, paint its initial
    /// frame, and write it as a PNG to `path` without opening an OS window.
    pub fn paint_png<C: Component>(self, root: C, path: impl AsRef<std::path::Path>) -> Result<(), WindowError> {
        let fonts = match self.fonts {
            Some(bundle) => bundle,
            None => load_system_fonts()?,
        };
        let mut builder = crate::testing::AppBuilder::new()
            .size(self.width, self.height)
            .fonts(fonts.clone());
        if let Some(theme) = self.theme {
            builder = builder.theme(theme);
        }
        let app = builder.mount(root).map_err(|e| WindowError::Window(e.to_string()))?;
        app.save_png(&fonts, path)?;
        Ok(())
    }
}

fn finish(
    rt: Runtime,
    clipboard: Option<&SystemClipboard>,
    budget: Duration,
    closing: Option<Closing>,
    primary: Result<(), WindowError>,
) -> Result<(), WindowError> {
    if let Some(cb) = clipboard {
        cb.close();
    }
    let start = Instant::now();
    let report_shutdown = closing.is_some();
    let mut result = if let Some(work) = closing {
        // outside the runtime: the window thread waits for one result. The
        // single slot lets the worker return even if the deadline passes.
        let (tx, rx) = mpsc::sync_channel(1);
        rt.spawn_background("window closing work", async move {
            let _ = tx.send(work.await);
        });
        rx.recv_timeout(budget.saturating_sub(start.elapsed()))
            .unwrap_or_else(|why| {
                let message = match why {
                    mpsc::RecvTimeoutError::Timeout => "closing work timed out",
                    mpsc::RecvTimeoutError::Disconnected => "closing work stopped without a result",
                };
                Err(WindowError::Window(message.into()))
            })
    } else {
        Ok(())
    };
    let end = rt.end_watch();
    drop(rt);
    if !end.wait(budget.saturating_sub(start.elapsed())) {
        let msg = format!("runtime shutdown timed out after a {} ms budget", budget.as_millis());
        if report_shutdown && result.is_ok() {
            result = Err(WindowError::Window(msg));
        } else {
            funga_stroma::log(&format!("mycena: {msg}"));
        }
    }
    if primary.is_err()
        && let Err(err) = &result
    {
        funga_stroma::log(&format!("mycena: {err}"));
    }
    primary.and(result)
}

fn sanitize_app_id(title: &str) -> String {
    let id: String = title
        .chars()
        .filter_map(|c| {
            if c.is_ascii_alphanumeric() {
                Some(c.to_ascii_lowercase())
            } else if matches!(c, ' ' | '-' | '_') {
                Some('-')
            } else {
                None
            }
        })
        .collect();
    if id.is_empty() { "mycena".to_owned() } else { id }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "mycena/WindowCmdBridge@1")]
struct WindowCmdBridgeState;

#[derive(Clone)]
struct BridgeLocal(Arc<FrameBridge>);

struct WindowCmdPlugin {
    bridge: Arc<FrameBridge>,
    actions: crate::host::ActionRegistryHandle,
    raw_input: To<InputEvent>,
}

impl funga_stroma::Plugin for WindowCmdPlugin {
    type Face = (To<WindowCmd>, InputInbox);

    fn build(self, _key: funga_stroma::Key, s: &mut funga_stroma::Setup) -> Result<Self::Face, SetupError> {
        let state = s.private_state_with((), WindowCmdBridgeState);
        let cmd = s.message::<WindowCmd>(());
        self.actions.register(cmd);
        let _ = s
            .group(state)
            .local(BridgeLocal(self.bridge))
            .on(
                cmd,
                |m: In<WindowCmd>, _st: &WindowCmdBridgeState, bridge: Local<BridgeLocal>| {
                    let ask = match m.into_inner() {
                        WindowCmd::Close => WindowAsk::Close,
                        WindowCmd::Minimize => WindowAsk::Minimize,
                        WindowCmd::Maximize => WindowAsk::Maximize,
                        WindowCmd::Drag => WindowAsk::Drag,
                        WindowCmd::SetTitle(title) => WindowAsk::SetTitle(title),
                    };
                    bridge.0.ask(ask);
                },
            )
            .finish();
        let inbox = InputInbox::connect(self.raw_input, &s.native_tasks()).map_err(|e| {
            SetupError::new(
                "mycena-window-cmd",
                format!("failed to start window input task: {e}"),
                "ensure the runtime has native workers enabled",
            )
        })?;
        Ok((cmd, inbox))
    }
}

struct RootMountPlugin<C> {
    root: C,
    face: crate::host::MycenaFace,
    actions: crate::host::ActionRegistryHandle,
    theme: funga_stroma::Read<Theme>,
    window_cmd: To<WindowCmd>,
}

impl<C: Component> funga_stroma::Plugin for RootMountPlugin<C> {
    type Face = C::Face;

    fn build(self, _key: funga_stroma::Key, s: &mut funga_stroma::Setup) -> Result<Self::Face, SetupError> {
        Ui::mount_root_with_window(self.root, &self.face, self.actions, self.theme, self.window_cmd, s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct RefuseRoot;

    impl Component for RefuseRoot {
        type Face = ();

        fn build(self, _: &mut Ui, _: &mut funga_stroma::Setup) -> Result<(), SetupError> {
            Err(SetupError::new("root", "rejected by test", "try a different root"))
        }
    }

    #[test]
    fn failed_mount_still_closes_and_keeps_the_original_error() {
        let (tx, rx) = mpsc::sync_channel(1);
        let result = window("refused").run_with(|rt| {
            let inside = rt.clone();
            Ok((RefuseRoot, async move {
                let _ = tx.send(inside.outside_handles());
                Err(WindowError::Window("secondary".into()))
            }))
        });
        assert!(matches!(result, Err(WindowError::Setup(_))), "{result:?}");
        assert_eq!(rx.try_recv(), Ok(1));
    }

    #[test]
    fn failed_close_is_reported() {
        let rt = Runtime::builder().native_workers(2).build();
        let work = async { Err(WindowError::Window("could not save".into())) };
        let result = finish(rt, None, Duration::from_secs(2), Some(Box::pin(work)), Ok(()));
        assert!(matches!(result, Err(WindowError::Window(reason)) if reason == "could not save"));
    }

    #[test]
    fn stalled_close_cannot_hold_the_runtime_open() {
        let rt = Runtime::builder().native_workers(2).build();
        let end = rt.end_watch();
        let result = finish(
            rt,
            None,
            Duration::from_millis(50),
            Some(Box::pin(std::future::pending())),
            Ok(()),
        );
        assert!(matches!(result, Err(WindowError::Window(reason)) if reason.contains("closing work timed out")));
        assert!(end.wait(Duration::from_secs(2)));
    }
}
