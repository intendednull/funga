//! Declarative UI components backed by Stroma plugins.
//!
//! A [`Component`] is a Stroma plugin that owns its state, messages, and handlers, and binds its
//! rendered [`View`] through [`Ui`]. Callers wire typed messages with [`Ui::message`] or
//! [`Ui::action`] and mount child components with [`Ui::mount`] without touching an
//! `ActionRegistry`, fragment string keys, or a root key.
//!
//! Element ids inside a mounted child component are scoped by the host to that child's mount path
//! (`"one/entry"`, `"a/b/save"`), so a component writes element ids as if it were alone.

use crate::host::{
    ActionRegistryHandle, Carries, CopyText, DEFAULT_ROOT_KEY, FocusCmd, Mount, MycenaFace, ScrollCmd, ScrollCmdKind,
    SetView, WindowCmd, bind_mount, scope_id, takes, takes_message,
};
use crate::proto::{ColorScheme, DragEvent, LinkClick, PastedImage, View, ViewportClass, WindowSize};
use crate::theme::Theme;
use funga_stroma::{
    ActorRef, Codec, Config, Handler, In, IntoWiring, Key, Out, Plugin, PluginHandle, Read, RequestKind, Ret, Setup,
    SetupError, State, StateData, StateKind, StateSlot, Status, To, Watch,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Key types that [`Ui::state`] and [`Ui::message`] can derive from a component's scoped key.
pub trait UiKey {
    fn from_ui_key(key: &Key) -> Self;
}

impl UiKey for () {
    fn from_ui_key(_key: &Key) -> Self {}
}

impl UiKey for Key {
    fn from_ui_key(key: &Key) -> Self {
        key.clone()
    }
}

impl UiKey for String {
    fn from_ui_key(key: &Key) -> Self {
        key.as_str().unwrap_or_default().to_owned()
    }
}

/// Handle referencing a mounted child component's view inside its parent's [`View`].
///
/// Cheap to clone and pass via `Config<ChildSlot>` or store in state. Call [`Self::view`] where
/// the child should appear in the parent's layout, and [`Self::id`] to address an element inside
/// the child from outside (such as in tests).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, Codec)]
pub struct ChildSlot {
    frag_key: String,
}

impl ChildSlot {
    /// Embed the mounted child component's latest view at this position.
    pub fn view(&self) -> View {
        crate::view::child(&self.frag_key)
    }

    /// Fragment key assigned to the child component.
    pub fn key(&self) -> &str {
        &self.frag_key
    }

    /// Host-scoped element id for `local_id` inside this child component (e.g. `"one/entry"`).
    pub fn id(&self, local_id: &str) -> String {
        scope_id(scope_of_frag_key(&self.frag_key), local_id)
    }
}

/// Result of mounting a child component with [`Ui::mount`] or [`Ui::mount_removable`].
pub struct Mounted<F> {
    pub face: F,
    pub slot: ChildSlot,
}

impl<F> Mounted<F> {
    /// Embed the mounted child component's latest view at this position.
    pub fn view(&self) -> View {
        self.slot.view()
    }

    /// Host-scoped element id for `local_id` inside this child component.
    pub fn id(&self, local_id: &str) -> String {
        self.slot.id(local_id)
    }
}

/// Owning handle for a child component mounted with [`Ui::mount_removable`].
///
/// Dropping this handle or calling [`Self::remove`] immediately unmounts the child plugin, removes
/// its view, clears its focus and text-field buffers, and unregisters its actions.
pub struct ChildHandle {
    inner: Option<PluginHandle>,
    label: String,
}

impl ChildHandle {
    pub fn label(&self) -> &str {
        &self.label
    }

    /// Current lifecycle status of this child plugin (`Running`, `Stopping`, `Stopped`, or `Failed`).
    pub fn status(&self) -> Status {
        self.inner.as_ref().map_or(Status::Stopped, PluginHandle::status)
    }

    /// Immediately unmount this child component and everything it owns.
    pub fn remove(mut self) {
        if let Some(handle) = self.inner.take() {
            handle.remove();
        }
    }
}

impl Drop for ChildHandle {
    fn drop(&mut self) {
        if let Some(handle) = self.inner.take() {
            handle.remove();
        }
    }
}

fn scope_of_frag_key(frag_key: &str) -> &str {
    frag_key
        .strip_prefix(DEFAULT_ROOT_KEY)
        .and_then(|rest| rest.strip_prefix('/'))
        .unwrap_or("")
}

fn validate_child_name(name: &str) -> Result<(), SetupError> {
    if name.is_empty() || name.contains('/') || name.contains(':') || name.chars().any(char::is_control) {
        return Err(SetupError::new(
            "Ui::mount",
            format!("invalid child component name `{name}`"),
            "choose a non-empty name without `/`, `:`, or control characters",
        ));
    }
    Ok(())
}

/// What every component of one tree has from its host.
#[derive(Clone)]
struct HostLinks {
    actions: ActionRegistryHandle,
    set_view: To<SetView>,
    theme: Read<Theme>,
    color_scheme: Read<ColorScheme>,
    window_size: Read<WindowSize>,
    viewport_class: Read<ViewportClass>,
    focus_cmd: To<FocusCmd>,
    scroll_cmd: To<ScrollCmd>,
    copy_text: To<CopyText>,
    window_cmd: To<WindowCmd>,
}

/// Host wiring context handed to [`Component::build`].
///
/// Scopes slots, element ids, focus/scroll commands, and fragment keys to the component instance,
/// registers typed view actions automatically, exposes the active [`Theme`] and window facts, and
/// mounts child components.
pub struct Ui {
    key: Key,
    scope: String,
    mount: Arc<Mount>,
    view_slot: StateSlot<View>,
    build_error: Option<SetupError>,
    has_view: bool,
    links: HostLinks,
    focus_cmd: To<FocusCmd>,
    scroll_cmd: To<ScrollCmd>,
}

impl Ui {
    /// Unique scoped key for this component instance (`"root"`, `"root/left"`, ...).
    pub fn key(&self) -> &Key {
        &self.key
    }

    /// Host-scoped element id for `local_id` inside this component (`"entry"` at root,
    /// `"one/entry"` inside child `"one"`).
    pub fn id(&self, local_id: &str) -> String {
        scope_id(&self.scope, local_id)
    }

    /// Scoped key for a named sub-slot inside this component instance.
    pub fn sub_key(&self, name: &str) -> Key {
        Key::from(format!("{}/{name}", self.mount.key()))
    }

    /// Declare a state slot scoped to this component instance.
    pub fn state<S>(&self, s: &mut Setup) -> StateSlot<S>
    where
        S: StateKind + Codec + StateData + Default,
        S::Key: UiKey,
    {
        s.state::<S>(S::Key::from_ui_key(&self.key))
    }

    /// Declare a state slot scoped to this component instance with an explicit initial value.
    pub fn state_with<S>(&self, init: S, s: &mut Setup) -> StateSlot<S>
    where
        S: StateKind + Codec + StateData,
        S::Key: UiKey,
    {
        s.state_with::<S>(S::Key::from_ui_key(&self.key), init)
    }

    /// Declare a typed message slot scoped to this component instance and register it for view
    /// actions (`.sends(..)`, `.on_edit(..)`, `.on_submit(..)`, `.on_list_key(..)`).
    pub fn message<M>(&mut self, s: &mut Setup) -> To<M>
    where
        M: RequestKind + Codec + Send + 'static,
        M::Reply: Codec,
        M::Key: UiKey,
    {
        let to = s.message::<M>(M::Key::from_ui_key(&self.key));
        self.action(to)
    }

    /// Declare a named sub-keyed message slot inside this component and register it for view
    /// actions (useful when one component owns two fields of the same message type).
    pub fn message_at<M>(&mut self, name: &str, s: &mut Setup) -> To<M>
    where
        M: RequestKind + Codec + Send + 'static,
        M::Reply: Codec,
        M::Key: UiKey,
    {
        let sub = self.sub_key(name);
        let to = s.message::<M>(M::Key::from_ui_key(&sub));
        self.action(to)
    }

    /// Register any typed `To<M>` handle so view controls can dispatch to it, returning the handle.
    ///
    /// Actions registered through [`Ui`] take effect once mounting succeeds and are unregistered
    /// when this component ends.
    pub fn action<M>(&mut self, to: To<M>) -> To<M>
    where
        M: RequestKind + Codec + Send + 'static,
        M::Reply: Codec,
    {
        self.mount.takes(takes_message(to));
        to
    }

    /// Take drags as messages of this component: what an element with
    /// [`.on_drag_mapped(to, ..)`](View::on_drag_mapped) reports goes through `map` to `to`.
    ///
    /// Like all that is named here, the mapping holds as long as the component is mounted. `to` may take
    /// messages and other mapped events as well.
    ///
    /// If `to` takes a [`DragEvent`] itself, the mapping also holds for [`.on_drag(to, ..)`](View::on_drag).
    pub fn on_drag<M>(&mut self, to: To<M>, map: impl Fn(DragEvent) -> M + Send + Sync + 'static) -> To<M>
    where
        M: RequestKind + Codec + Send + 'static,
        M::Reply: Codec,
    {
        self.mount.takes(takes(to, Carries::Drag, map));
        to
    }

    /// Like [`Self::on_drag`] for clicks on links with [`.on_link_mapped(to)`](View::on_link_mapped).
    pub fn on_link<M>(&mut self, to: To<M>, map: impl Fn(LinkClick) -> M + Send + Sync + 'static) -> To<M>
    where
        M: RequestKind + Codec + Send + 'static,
        M::Reply: Codec,
    {
        self.mount.takes(takes(to, Carries::Link, map));
        to
    }

    /// Like [`Self::on_drag`] for pictures pasted into a field with
    /// [`.on_paste_image_mapped(to)`](View::on_paste_image_mapped).
    ///
    /// If `M` holds the bytes of the [`PastedImage`] (up to [`crate::MAX_PASTE_IMAGE_BYTES`]), declare it
    /// with [`crate::PASTED_IMAGE_QUEUE`], so that the largest picture fits.
    pub fn on_paste_image<M>(&mut self, to: To<M>, map: impl Fn(PastedImage) -> M + Send + Sync + 'static) -> To<M>
    where
        M: RequestKind + Codec + Send + 'static,
        M::Reply: Codec,
    {
        self.mount.takes(takes(to, Carries::PastedImage, map));
        to
    }

    /// Active [`Theme`] (follows the system colour scheme on platforms that report it unless
    /// pinned by `.theme(...)`).
    pub fn theme(&self) -> Read<Theme> {
        self.links.theme
    }

    /// Current system colour scheme reported by the window or test harness.
    pub fn color_scheme(&self) -> Read<ColorScheme> {
        self.links.color_scheme
    }

    /// Current logical window dimensions and scale factor.
    pub fn window_size(&self) -> Read<WindowSize> {
        self.links.window_size
    }

    /// Current responsive viewport class (`Compact`, `Medium`, `Wide`).
    pub fn viewport_class(&self) -> Read<ViewportClass> {
        self.links.viewport_class
    }

    /// Send keyboard focus commands targeting this component's own element ids.
    pub fn focus_cmd(&self) -> To<FocusCmd> {
        self.focus_cmd
    }

    /// Send scroll commands targeting this component's own scroll boxes and virtual lists.
    pub fn scroll_cmd(&self) -> To<ScrollCmd> {
        self.scroll_cmd
    }

    /// Copy text to the system clipboard (or the test harness clipboard).
    pub fn copy_text(&self) -> To<CopyText> {
        self.links.copy_text
    }

    /// Ask the host window to close, minimize, maximize, begin dragging, or change its title.
    pub fn window_cmd(&self) -> To<WindowCmd> {
        self.links.window_cmd
    }

    /// Wire a Stroma view actor (`fn(...) -> Out<View>`) to render this component's view.
    pub fn view<M: 'static, W, WM, F>(&mut self, view_fn: F, wiring: W, s: &mut Setup) -> ActorRef
    where
        F: Handler<M>,
        F::Ret: Ret<OutSlot = StateSlot<View>>,
        W: IntoWiring<F::Params, F::Wiring, WM>,
    {
        self.has_view = true;
        s.actor_to(view_fn, wiring, self.view_slot)
    }

    /// Publish a single fixed [`View`] for this component.
    ///
    /// If publishing the view fails (for example, when another producer still owns the view slot),
    /// the mount fails with a [`SetupError`].
    pub fn static_view(&mut self, view: View) {
        self.has_view = true;
        if let Err(err) = self.view_slot.publish(view) {
            self.build_error.get_or_insert_with(|| {
                SetupError::new(
                    format!("mycena/component[{}]", self.mount.key()),
                    format!("failed to publish static view: {err}"),
                    "ensure no live view producer or prior mount still owns this component key",
                )
            });
        }
    }

    /// Mount a child [`Component`] under `name` inside this component's scope.
    ///
    /// Mounting the same component type under distinct names (or inside distinct parents) scopes
    /// its slots, element ids, focus/scroll commands, and fragment keys so nothing collides, while
    /// outbound edits, submits, drags, links, and pasted images report the child's own local id.
    /// Ancestor `.group(..)` names match the nearest ancestor element with that name, so a child
    /// reacts to its parent's group without sibling groups interfering. `name` must be non-empty
    /// and must not contain `/` or `:`.
    pub fn mount<C: Component>(
        &mut self,
        component: C,
        name: &str,
        s: &mut Setup,
    ) -> Result<Mounted<C::Face>, SetupError> {
        let (plugin, mount) = self.child(component, name)?;
        let face = s.add(plugin, mount.key())?;
        Ok(Mounted {
            face,
            slot: ChildSlot {
                frag_key: mount.key().to_owned(),
            },
        })
    }

    fn child<C: Component>(
        &self,
        component: C,
        name: &str,
    ) -> Result<(ComponentHostPlugin<C>, Arc<Mount>), SetupError> {
        validate_child_name(name)?;
        let key = format!("{}/{name}", self.mount.key());
        Ok(ComponentHostPlugin::new(
            component,
            key,
            Some(&self.mount),
            self.links.clone(),
        ))
    }

    /// Mount a child [`Component`] that is unmounted immediately when its [`ChildHandle`] is
    /// dropped or [`ChildHandle::remove`] is called (removing its view, focus, field buffers, and
    /// registered actions).
    pub fn mount_removable<C: Component>(
        &mut self,
        component: C,
        name: &str,
        s: &mut Setup,
    ) -> Result<(ChildHandle, Mounted<C::Face>), SetupError> {
        let (plugin, mount) = self.child(component, name)?;
        let (handle, face) = s.mount(plugin, mount.key())?;
        let label = handle.label().to_owned();
        Ok((
            ChildHandle {
                inner: Some(handle),
                label,
            },
            Mounted {
                face,
                slot: ChildSlot {
                    frag_key: mount.key().to_owned(),
                },
            },
        ))
    }

    /// Mount a root [`Component`] onto an already-assembled [`MycenaFace`] and [`ActionRegistryHandle`].
    ///
    /// Useful for programs that embed `MycenaPlugin` themselves and want to mount a [`Component`]
    /// as the root view. [`Ui::window_cmd`] is wired to a no-op sink here; pass your own
    /// `To<WindowCmd>` via [`Self::mount_root_with_window`] to receive window commands.
    pub fn mount_root<C: Component>(
        component: C,
        face: &MycenaFace,
        actions: ActionRegistryHandle,
        theme: Read<Theme>,
        s: &mut Setup,
    ) -> Result<C::Face, SetupError> {
        let window_cmd = s.private_message::<WindowCmd>(());
        Self::mount_on(component, face, actions, theme, window_cmd, true, s)
    }

    /// Like [`Self::mount_root`], wiring [`Ui::window_cmd`] to a caller-supplied `To<WindowCmd>`
    /// target (which should also be registered in `actions`).
    pub fn mount_root_with_window<C: Component>(
        component: C,
        face: &MycenaFace,
        actions: ActionRegistryHandle,
        theme: Read<Theme>,
        window_cmd: To<WindowCmd>,
        s: &mut Setup,
    ) -> Result<C::Face, SetupError> {
        Self::mount_on(component, face, actions, theme, window_cmd, false, s)
    }

    /// `takes_window_cmd`: nobody else registers `window_cmd` for the views.
    fn mount_on<C: Component>(
        component: C,
        face: &MycenaFace,
        actions: ActionRegistryHandle,
        theme: Read<Theme>,
        window_cmd: To<WindowCmd>,
        takes_window_cmd: bool,
        s: &mut Setup,
    ) -> Result<C::Face, SetupError> {
        let links = HostLinks {
            actions,
            set_view: face.set_view,
            theme,
            color_scheme: face.color_scheme,
            window_size: face.window_size,
            viewport_class: face.viewport_class,
            focus_cmd: face.focus_cmd,
            scroll_cmd: face.scroll_cmd,
            copy_text: face.copy_text,
            window_cmd,
        };
        let (plugin, mount) = ComponentHostPlugin::new(component, DEFAULT_ROOT_KEY.to_owned(), None, links);
        if takes_window_cmd {
            mount.takes(takes_message(window_cmd));
        }
        let out = s.add(plugin, DEFAULT_ROOT_KEY)?;
        Ok(out)
    }
}

/// Reusable UI component backed by a Stroma plugin.
///
/// Implement `build` to declare state, messages, handlers, child components, and the view actor
/// via [`Ui`].
pub trait Component: Sized + 'static {
    type Face;
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<Self::Face, SetupError>;
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "mycena/ScopedCmd@1", key = Key)]
struct ScopedCmdState;

struct ComponentHostPlugin<C> {
    component: C,
    mount: Arc<Mount>,
    links: HostLinks,
}

impl<C: Component> ComponentHostPlugin<C> {
    fn new(component: C, key: String, parent: Option<&Mount>, links: HostLinks) -> (Self, Arc<Mount>) {
        let mount = Mount::begin(key, parent, links.actions.clone(), links.set_view);
        let plugin = Self {
            component,
            mount: Arc::clone(&mount),
            links,
        };
        (plugin, mount)
    }
}

impl<C: Component> Plugin for ComponentHostPlugin<C> {
    type Face = C::Face;

    fn build(self, key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let Self {
            component,
            mount,
            links,
        } = self;
        let view_slot = s.state::<View>(&key);
        let scope = scope_of_frag_key(mount.key()).to_owned();
        let (focus_cmd, scroll_cmd) = if scope.is_empty() {
            (links.focus_cmd, links.scroll_cmd)
        } else {
            let scoped_state = s.private_state_with(key.clone(), ScopedCmdState);
            let local_focus = s.private_message::<FocusCmd>(key.clone());
            let local_scroll = s.private_message::<ScrollCmd>(key.clone());
            mount.takes(takes_message(local_focus));
            mount.takes(takes_message(local_scroll));
            let _ = s
                .group(scoped_state)
                .on_with(
                    local_focus,
                    |m: In<FocusCmd>, _st: &ScopedCmdState, scope: Config<String>, out: To<FocusCmd>| {
                        let mut cmd = m.into_inner();
                        cmd.id = scope_id(&scope, &cmd.id);
                        if let Err(e) = out.try_send(cmd) {
                            funga_stroma::log(&format!("mycena: scoped FocusCmd dropped: {e}"));
                        }
                    },
                    (scope.clone(), links.focus_cmd),
                )
                .on_with(
                    local_scroll,
                    |m: In<ScrollCmd>, _st: &ScopedCmdState, scope: Config<String>, out: To<ScrollCmd>| {
                        let mut cmd = m.into_inner();
                        cmd.scroll_id = scope_id(&scope, &cmd.scroll_id);
                        if let ScrollCmdKind::Show(id) = &mut cmd.kind {
                            *id = scope_id(&scope, id);
                        }
                        if let Err(e) = out.try_send(cmd) {
                            funga_stroma::log(&format!("mycena: scoped ScrollCmd dropped: {e}"));
                        }
                    },
                    (scope.clone(), links.scroll_cmd),
                )
                .finish();
            (local_focus, local_scroll)
        };

        let mut ui = Ui {
            key,
            scope,
            mount: Arc::clone(&mount),
            view_slot,
            build_error: None,
            has_view: false,
            links,
            focus_cmd,
            scroll_cmd,
        };
        let face = component.build(&mut ui, s)?;
        if !ui.has_view {
            // A mount runs from its first view on.
            ui.static_view(View::default());
        }
        if let Some(err) = ui.build_error.take() {
            return Err(err);
        }
        let _ = bind_mount(s, view_slot.read_only(), mount);
        Ok(face)
    }
}

/// Plugin publishing [`Read<Theme>`], either pinned to a caller-supplied theme or following
/// [`ColorScheme`] automatically.
pub struct ThemePlugin {
    pub(crate) color_scheme: Read<ColorScheme>,
    pub(crate) initial: Theme,
    pub(crate) fixed: bool,
}

impl ThemePlugin {
    /// Publish a [`Theme`] that follows `color_scheme` automatically (dark by default).
    pub fn following(color_scheme: Read<ColorScheme>) -> Self {
        Self {
            color_scheme,
            initial: Theme::dark(),
            fixed: false,
        }
    }

    /// Publish a fixed [`Theme`] that ignores system colour-scheme changes.
    pub fn fixed(color_scheme: Read<ColorScheme>, theme: Theme) -> Self {
        Self {
            color_scheme,
            initial: theme,
            fixed: true,
        }
    }
}

fn follow_color_scheme(scheme: Watch<ColorScheme>) -> Out<Theme> {
    Out(Theme::for_scheme(*scheme.value()))
}

impl Plugin for ThemePlugin {
    type Face = Read<Theme>;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Read<Theme>, SetupError> {
        let slot = s.state_with::<Theme>((), self.initial);
        if !self.fixed {
            let _ = s.actor_to(follow_color_scheme, (self.color_scheme,), slot);
        }
        Ok(slot.read_only())
    }
}
