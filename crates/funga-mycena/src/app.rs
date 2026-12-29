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
use std::sync::Arc;
use std::time::Duration;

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

    /// Maximum time to wait for plugins to finish cleanup when the window closes (default `5s`).
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    /// Open the window, run `root` until the window closes, then wait for the Stroma runtime to
    /// finish shutting down cleanly (`end_watch`).
    pub fn run<C: Component>(self, root: C) -> Result<(), WindowError> {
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
        let setup_res: Result<(crate::host::MycenaFace, InputInbox), SetupError> = (|| {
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
                shutdown_runtime(rt, clipboard.as_deref(), self.shutdown_timeout);
                return Err(WindowError::Setup(err));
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
        shutdown_runtime(rt, clipboard.as_deref(), self.shutdown_timeout);
        loop_res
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

pub(crate) fn shutdown_runtime(rt: Runtime, clipboard: Option<&SystemClipboard>, timeout: Duration) -> bool {
    if let Some(cb) = clipboard {
        cb.close();
    }
    let end = rt.end_watch();
    drop(rt);
    let finished = end.wait(timeout);
    if !finished {
        funga_stroma::log(&format!(
            "mycena: runtime shutdown timed out after {} ms; some plugins did not finish cleanup",
            timeout.as_millis()
        ));
    }
    finished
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
