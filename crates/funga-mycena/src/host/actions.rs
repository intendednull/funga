//! Control messages, owner-scoped [`ActionRegistry`], and bounded pending dispatch queue.

use crate::proto::{
    ActionTarget, BoundedList, ColorScheme, DisplayList, DragEvent, FocusState, LinkClick, MycenaFacts, PastedImage,
    PluginUiAction, View, ViewportClass, WindowSize,
};
use funga_stroma::{Codec, InKind, Kind, Queue, Reader, RequestKind, To};
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use super::inbox::Inbox;
use super::mounts::Mounts;
use super::{MAX_PENDING_DISPATCHES, MAX_PENDING_INPUT_BYTES, MAX_PENDING_INPUTS, MycenaHost};

pub(crate) const KIND_SET_VIEW: &str = "mycena/SetView@1";
pub(crate) const KIND_SET_VIEWS: &str = "mycena/SetViews@1";
pub(crate) const KIND_REMOVE_VIEW: &str = "mycena/RemoveView@1";
pub(crate) const KIND_SCROLL_CMD: &str = "mycena/ScrollCmd@1";
pub(super) const KIND_FLUSH_VIEWS: &str = "mycena/FlushViews@1";
pub(super) const KIND_FRAG_RETRY: &str = "mycena/FragmentRetry@1";
pub(super) const KIND_FRAG_BIND_STATE: &str = "mycena/FragmentBindingState@1";
pub(super) const KIND_RETRY_TICK: &str = "mycena/RetryTick@1";
pub(super) const KIND_MOTION_TICK: &str = "mycena/MotionTick@1";
pub(super) const KIND_SYNC_VP: &str = "mycena/SyncViewport@1";
pub(super) const KIND_SYNC_WINDOW_SIZE: &str = "mycena/SyncWindowSize@1";
pub(super) const KIND_SYNC_COLOR_SCHEME: &str = "mycena/SyncColorScheme@1";
pub(super) const KIND_SYNC_FOCUS: &str = "mycena/SyncFocus@1";
pub(super) const KIND_SYNC_FACTS: &str = "mycena/SyncFacts@1";
pub(super) const KIND_SYNC_DISPLAY_LIST: &str = "mycena/SyncDisplayList@1";

// ========================================================================= Control messages

/// Message updating or inserting a keyed view fragment (or the root view when `key == root_key`).
///
/// Fragment keys beginning with `<root_key>/` (such as child components mounted through `Ui::mount`)
/// have their element ids and scroll ids scoped under `<path>/` by the host; outbound edits, submits,
/// drags, links, and pasted images report the component's local id. Fragment keys outside `<root_key>/`
/// keep their element ids unchanged.
#[derive(Debug, Clone, PartialEq, Codec)]
pub struct SetView {
    pub key: String,
    pub view: View,
}

impl SetView {
    pub fn new(key: impl Into<String>, view: View) -> Self {
        Self { key: key.into(), view }
    }
}

impl Kind for SetView {
    const NAME: &'static str = KIND_SET_VIEW;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}

impl RequestKind for SetView {
    type Reply = ();
}

impl InKind for SetView {
    const IS_EVENT: bool = false;
}

pub const MAX_SET_VIEWS_BATCH: usize = 16_384;
/// Mailbox limits for [`SetViews`], allowing batches of many fragments up to 32 MiB per message.
pub const SET_VIEWS_QUEUE: Queue = Queue {
    places: 16,
    bytes: 16 * (32 * 1024 * 1024),
};

const SYNC_DISPLAY_LIST_QUEUE: Queue = Queue {
    places: 16,
    bytes: 16 * (32 * 1024 * 1024),
};

/// Message updating or inserting a batch of keyed view fragments in one mailbox slot and one
/// coalesced relayout (keeping the newest view per key when a key appears more than once).
#[derive(Debug, Clone, PartialEq, Default, Codec)]
pub struct SetViews(pub BoundedList<SetView, MAX_SET_VIEWS_BATCH>);

impl SetViews {
    pub fn try_new(views: Vec<SetView>) -> Result<Self, crate::proto::BoundedDecodeError> {
        Ok(Self(BoundedList::try_new(views)?))
    }
}

impl Kind for SetViews {
    const NAME: &'static str = KIND_SET_VIEWS;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}

impl RequestKind for SetViews {
    type Reply = ();
    const QUEUE: Queue = SET_VIEWS_QUEUE;
}

impl InKind for SetViews {
    const IS_EVENT: bool = false;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Codec)]
pub(super) struct FlushViews;

impl Kind for FlushViews {
    const NAME: &'static str = KIND_FLUSH_VIEWS;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}

impl RequestKind for FlushViews {
    type Reply = ();
}

impl InKind for FlushViews {
    const IS_EVENT: bool = false;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Codec)]
pub(super) struct FragmentRetry;

impl Kind for FragmentRetry {
    const NAME: &'static str = KIND_FRAG_RETRY;
    type Key = funga_stroma::Key;
    type Shape = funga_stroma::RequestShape;
}

impl RequestKind for FragmentRetry {
    type Reply = ();
}

impl InKind for FragmentRetry {
    const IS_EVENT: bool = false;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Codec)]
pub(super) struct FragBindState;

impl Kind for FragBindState {
    const NAME: &'static str = KIND_FRAG_BIND_STATE;
    type Key = funga_stroma::Key;
    type Shape = funga_stroma::StateShape;
}

impl funga_stroma::StateKind for FragBindState {
    type Backing = funga_stroma::SnapshotBacking;
    funga_stroma::compared_by_eq!();
    funga_stroma::copied_by_clone!();
}

impl funga_stroma::StateOut for FragBindState {}

/// Message removing a keyed view fragment from `MycenaPlugin`.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct RemoveView {
    pub key: String,
}

impl RemoveView {
    pub fn new(key: impl Into<String>) -> Self {
        Self { key: key.into() }
    }
}

impl Kind for RemoveView {
    const NAME: &'static str = KIND_REMOVE_VIEW;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}

impl RequestKind for RemoveView {
    type Reply = ();
}

impl InKind for RemoveView {
    const IS_EVENT: bool = false;
}

/// Give the keyboard to an element, now or as soon as it is on screen.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct FocusCmd {
    pub id: String,
    /// Select all of its text too, also if it has the keyboard already.
    pub select_text: bool,
}

impl FocusCmd {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            select_text: false,
        }
    }

    pub fn selecting(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            select_text: true,
        }
    }
}

impl Kind for FocusCmd {
    const NAME: &'static str = "mycena/FocusCmd@1";
    type Key = funga_stroma::Key;
    type Shape = funga_stroma::RequestShape;
}

impl RequestKind for FocusCmd {
    type Reply = ();
}

impl InKind for FocusCmd {
    const IS_EVENT: bool = false;
}

/// Logical scroll command sent to `MycenaFace::scroll_cmd`.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum ScrollCmdKind {
    JumpToBottom,
    JumpToTop,
    /// Move a `ScrollBox` as little as it takes for the element of this id to be seen whole.
    Show(String),
    /// Bring the item of this key of a virtual list to the middle of it, now or when it is in the list's slice.
    Middle(String),
    /// Move a virtual list as little as it takes for the item of this key to be seen whole, now or when it is in the slice.
    Nearest(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct ScrollCmd {
    pub scroll_id: String,
    pub kind: ScrollCmdKind,
}

impl ScrollCmd {
    pub fn jump_to_bottom(scroll_id: impl Into<String>) -> Self {
        Self {
            scroll_id: scroll_id.into(),
            kind: ScrollCmdKind::JumpToBottom,
        }
    }

    pub fn show(scroll_id: impl Into<String>, id: impl Into<String>) -> Self {
        Self {
            scroll_id: scroll_id.into(),
            kind: ScrollCmdKind::Show(id.into()),
        }
    }

    pub fn middle(scroll_id: impl Into<String>, key: impl Into<String>) -> Self {
        Self {
            scroll_id: scroll_id.into(),
            kind: ScrollCmdKind::Middle(key.into()),
        }
    }

    pub fn nearest(scroll_id: impl Into<String>, key: impl Into<String>) -> Self {
        Self {
            scroll_id: scroll_id.into(),
            kind: ScrollCmdKind::Nearest(key.into()),
        }
    }

    pub fn jump_to_top(scroll_id: impl Into<String>) -> Self {
        Self {
            scroll_id: scroll_id.into(),
            kind: ScrollCmdKind::JumpToTop,
        }
    }
}

impl Kind for ScrollCmd {
    const NAME: &'static str = KIND_SCROLL_CMD;
    type Key = funga_stroma::Key;
    type Shape = funga_stroma::RequestShape;
}

impl RequestKind for ScrollCmd {
    type Reply = ();
}

impl InKind for ScrollCmd {
    const IS_EVENT: bool = false;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Codec)]
pub(super) struct RetryTick;

impl Kind for RetryTick {
    const NAME: &'static str = KIND_RETRY_TICK;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}

impl RequestKind for RetryTick {
    type Reply = ();
}

impl InKind for RetryTick {
    const IS_EVENT: bool = false;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Codec)]
pub(super) struct MotionTick;

impl Kind for MotionTick {
    const NAME: &'static str = KIND_MOTION_TICK;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}

impl RequestKind for MotionTick {
    type Reply = ();
}

impl InKind for MotionTick {
    const IS_EVENT: bool = false;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub(super) struct SyncViewport(pub(super) ViewportClass);

impl Kind for SyncViewport {
    const NAME: &'static str = KIND_SYNC_VP;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}
impl RequestKind for SyncViewport {
    type Reply = ();
}
impl InKind for SyncViewport {
    const IS_EVENT: bool = false;
}

#[derive(Debug, Clone, Copy, PartialEq, Codec)]
pub(super) struct SyncWindowSize(pub(super) WindowSize);

impl Kind for SyncWindowSize {
    const NAME: &'static str = KIND_SYNC_WINDOW_SIZE;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}
impl RequestKind for SyncWindowSize {
    type Reply = ();
}
impl InKind for SyncWindowSize {
    const IS_EVENT: bool = false;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub(super) struct SyncColorScheme(pub(super) ColorScheme);

impl Kind for SyncColorScheme {
    const NAME: &'static str = KIND_SYNC_COLOR_SCHEME;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}
impl RequestKind for SyncColorScheme {
    type Reply = ();
}
impl InKind for SyncColorScheme {
    const IS_EVENT: bool = false;
}

#[derive(Debug, Clone, PartialEq, Codec)]
pub(super) struct SyncFocus(pub(super) FocusState);

impl Kind for SyncFocus {
    const NAME: &'static str = KIND_SYNC_FOCUS;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}
impl RequestKind for SyncFocus {
    type Reply = ();
}
impl InKind for SyncFocus {
    const IS_EVENT: bool = false;
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub(super) struct SyncFacts(pub(super) MycenaFacts);

impl Kind for SyncFacts {
    const NAME: &'static str = KIND_SYNC_FACTS;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}
impl RequestKind for SyncFacts {
    type Reply = ();
}
impl InKind for SyncFacts {
    const IS_EVENT: bool = false;
}

/// The newest picture list, on its way into the state others read.
#[derive(Debug, Clone, PartialEq, Codec)]
pub(super) struct SyncDisplayList(pub(super) DisplayList);

impl Kind for SyncDisplayList {
    const NAME: &'static str = KIND_SYNC_DISPLAY_LIST;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}
impl RequestKind for SyncDisplayList {
    type Reply = ();
    const QUEUE: Queue = SYNC_DISPLAY_LIST_QUEUE;
}
impl InKind for SyncDisplayList {
    const IS_EVENT: bool = false;
}

// ========================================================================= ActionRegistry

/// What a payload holds: a message as it is, or an event of the host that is mapped onto the message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Carries {
    Message,
    Drag,
    Link,
    PastedImage,
}

impl Carries {
    /// Whether a target of this kind takes what is carried as it is, without a mapping.
    fn is_for(self, kind: &str) -> bool {
        match self {
            Self::Message => true,
            Self::Drag => kind == DragEvent::NAME,
            Self::Link => kind == LinkClick::NAME,
            Self::PastedImage => kind == PastedImage::NAME,
        }
    }
}

/// Where a view sends to. The same target may take messages and, mapped onto them, events.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ActionAddress {
    kind: String,
    key: Vec<u8>,
    carries: Carries,
}

pub(crate) type SendFn = Arc<dyn Fn(&[u8]) -> Result<(), funga_stroma::CallError> + Send + Sync>;

/// How messages reach `to`. The payload has to be a whole message and nothing else.
pub(crate) fn takes_message<M>(to: To<M>) -> (ActionAddress, SendFn)
where
    M: RequestKind + Codec + Send + 'static,
    M::Reply: Codec,
{
    takes(to, Carries::Message, |message: M| message)
}

/// How what a payload carries reaches `to`, by way of `map`.
pub(crate) fn takes<E, M>(
    to: To<M>,
    carries: Carries,
    map: impl Fn(E) -> M + Send + Sync + 'static,
) -> (ActionAddress, SendFn)
where
    E: Codec + 'static,
    M: RequestKind + Codec + Send + 'static,
    M::Reply: Codec,
{
    let address = ActionAddress {
        kind: M::NAME.to_owned(),
        key: to.key_bytes(),
        carries,
    };
    let send: SendFn = Arc::new(move |payload: &[u8]| {
        let mut reader = Reader::new(payload);
        let carried = E::decode(&mut reader).map_err(|e| funga_stroma::CallError::Decode(e.0))?;
        if reader.at != reader.b.len() {
            return Err(funga_stroma::CallError::Decode(format!(
                "{} byte(s) too many in a payload for `{}`",
                reader.b.len().saturating_sub(reader.at),
                M::NAME
            )));
        }
        let mapped = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| map(carried))) {
            Ok(msg) => msg,
            Err(_) => {
                funga_stroma::log(&format!("mycena: action mapper for `{}` panicked", M::NAME));
                return Err(funga_stroma::CallError::Failed(format!(
                    "action mapper for `{}` panicked",
                    M::NAME
                )));
            }
        };
        to.try_send(mapped)
    });
    (address, send)
}

struct PluginActionEntry {
    allowed_action_ids: BTreeSet<String>,
    sink: To<PluginUiAction>,
}

const MAX_WITHOUT_ADDRESS: usize = 64;
const MAX_TAKEN_BACK: usize = 256;

/// Outcome of dispatching an interactive [`ActionTarget`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchOutcome {
    Sent,
    Retryable,
    BlockedForeign {
        owner: String,
    },
    /// Nobody registered the address that it is for: a mistake in whoever made the view.
    NoAddress {
        kind: String,
    },
    Failed,
}

/// Explicit typed action dispatcher held strictly inside host `Local` / shared mutex —
/// never stored inside `View` `State`.
#[derive(Default)]
pub struct ActionRegistry {
    typed: BTreeMap<ActionAddress, SendFn>,
    /// The last addresses that were taken back: what still comes for one is late, and no mistake in a view.
    taken_back: VecDeque<ActionAddress>,
    plugins: BTreeMap<String, PluginActionEntry>,
    foreign_link_sink: Option<To<LinkClick>>,
}

impl ActionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Wrap this registry in a shared handle for dynamic plugin registration/unregistration.
    pub fn into_shared(self) -> ActionRegistryHandle {
        ActionRegistryHandle::new(self)
    }

    /// Let views send to `to`. For programs that give the host their views themselves; a component
    /// names its targets with [`crate::Ui::message`] and [`crate::Ui::action`].
    pub fn register<M>(&mut self, to: To<M>)
    where
        M: RequestKind + Codec + Send + 'static,
        M::Reply: Codec,
    {
        let (address, send) = takes_message(to);
        self.typed.insert(address, send);
    }

    /// Register an optional host-authorized sink receiving confirmed clicks on links originating
    /// from foreign (plugin) views after the host's address preview dialog is confirmed.
    pub fn register_foreign_link_sink(&mut self, to: To<LinkClick>) {
        self.foreign_link_sink = Some(to);
    }

    /// Dispatch a confirmed foreign-plugin link click to the authorized sink, or fail cleanly if
    /// no foreign link sink is registered.
    pub fn dispatch_foreign_link(&self, click: LinkClick) -> DispatchOutcome {
        let Some(sink) = self.foreign_link_sink else {
            return DispatchOutcome::Failed;
        };
        map_send_result(sink.try_send(click))
    }

    /// Forget a target registered with [`ActionRegistry::register`], once its receiver is gone.
    pub fn unregister<M: RequestKind + Codec>(&mut self, to: To<M>) {
        let address = ActionAddress {
            kind: M::NAME.to_owned(),
            key: to.key_bytes(),
            carries: Carries::Message,
        };
        if self.typed.remove(&address).is_some() {
            self.note_taken_back(address);
        }
    }

    fn note_taken_back(&mut self, address: ActionAddress) {
        if self.taken_back.len() >= MAX_TAKEN_BACK {
            self.taken_back.pop_front();
        }
        self.taken_back.push_back(address);
    }

    /// Register a pre-bound action sink and strict allowlist for an authenticated plugin ID.
    pub fn register_plugin_actions(
        &mut self,
        plugin_id: String,
        allowed_action_ids: BTreeSet<String>,
        sink: To<PluginUiAction>,
    ) {
        self.plugins.insert(
            plugin_id,
            PluginActionEntry {
                allowed_action_ids,
                sink,
            },
        );
    }

    /// Remove a plugin's action allowlist and sink (for reload/unload).
    pub fn unregister_plugin_actions(&mut self, plugin_id: &str) {
        self.plugins.remove(plugin_id);
    }

    pub fn is_typed_registered(&self, kind: &str, key: &[u8]) -> bool {
        self.typed.contains_key(&ActionAddress {
            kind: kind.to_owned(),
            key: key.to_vec(),
            carries: Carries::Message,
        })
    }

    pub fn is_plugin_registered(&self, plugin_id: &str) -> bool {
        self.plugins.contains_key(plugin_id)
    }

    pub fn is_plugin_action_allowed(&self, plugin_id: &str, action_id: &str) -> bool {
        self.plugins
            .get(plugin_id)
            .is_some_and(|e| e.allowed_action_ids.contains(action_id))
    }

    /// Enforce owner isolation and send `action`.
    pub fn dispatch(&self, owner_plugin_id: Option<&str>, action: &ActionTarget) -> DispatchOutcome {
        match (owner_plugin_id, action) {
            (Some(pid), action) => self.dispatch_foreign(pid, action),
            (None, ActionTarget::Typed { kind, key, payload }) => {
                let address = ActionAddress {
                    kind: kind.0.clone(),
                    key: key.0.clone(),
                    carries: Carries::Message,
                };
                match self.typed.get(&address) {
                    Some(send) => map_send_result(send(payload)),
                    None => self.nobody_at(&[address]),
                }
            }
            (None, ActionTarget::PluginAction { .. }) => DispatchOutcome::Failed,
        }
    }

    fn dispatch_foreign(&self, pid: &str, action: &ActionTarget) -> DispatchOutcome {
        let blocked = DispatchOutcome::BlockedForeign { owner: pid.to_owned() };
        let ActionTarget::PluginAction { action_id, payload } = action else {
            return blocked;
        };
        let Some(entry) = self.plugins.get(pid) else {
            return blocked;
        };
        if !entry.allowed_action_ids.contains(action_id.as_ref()) {
            return blocked;
        }
        map_send_result(entry.sink.try_send(PluginUiAction {
            plugin_id: pid.to_owned(),
            action_id: action_id.0.clone(),
            payload: payload.0.clone(),
        }))
    }

    /// The outcome when none of the addresses that were asked has an answer.
    fn nobody_at(&self, asked: &[ActionAddress]) -> DispatchOutcome {
        let Some(address) = asked
            .last()
            .filter(|_| !asked.iter().any(|a| self.taken_back.contains(a)))
        else {
            return DispatchOutcome::Failed;
        };
        let kind = &address.kind;
        DispatchOutcome::NoAddress {
            kind: match address.carries {
                Carries::Message => kind.clone(),
                Carries::Drag => format!("{kind} (mapped from a drag)"),
                Carries::Link => format!("{kind} (mapped from a link)"),
                Carries::PastedImage => format!("{kind} (mapped from a pasted image)"),
            },
        }
    }
}

fn map_send_result(res: Result<(), funga_stroma::CallError>) -> DispatchOutcome {
    match res {
        Ok(()) => DispatchOutcome::Sent,
        Err(funga_stroma::CallError::Full) => DispatchOutcome::Retryable,
        Err(_) => DispatchOutcome::Failed,
    }
}

#[derive(Default)]
struct SharedRegistry {
    reg: Mutex<ActionRegistry>,
    mounts: Inbox<Mounts>,
}

/// Cloneable, thread-safe handle to an [`ActionRegistry`].
// outside the runtime: MycenaHost and mounted components share this typed dispatch table and mount inbox
#[derive(Clone, Default)]
pub struct ActionRegistryHandle(Arc<SharedRegistry>);

impl ActionRegistryHandle {
    pub fn new(registry: ActionRegistry) -> Self {
        Self(Arc::new(SharedRegistry {
            reg: Mutex::new(registry),
            mounts: Inbox::default(),
        }))
    }

    pub fn with<R>(&self, f: impl FnOnce(&ActionRegistry) -> R) -> R {
        f(&self.0.reg.lock())
    }

    pub fn with_mut<R>(&self, f: impl FnOnce(&mut ActionRegistry) -> R) -> R {
        f(&mut self.0.reg.lock())
    }

    pub fn register<M>(&self, to: To<M>)
    where
        M: RequestKind + Codec + Send + 'static,
        M::Reply: Codec,
    {
        self.0.reg.lock().register(to);
    }

    pub fn register_foreign_link_sink(&self, to: To<LinkClick>) {
        self.0.reg.lock().register_foreign_link_sink(to);
    }

    pub fn register_plugin_actions(
        &self,
        plugin_id: String,
        allowed_action_ids: BTreeSet<String>,
        sink: To<PluginUiAction>,
    ) {
        self.0
            .reg
            .lock()
            .register_plugin_actions(plugin_id, allowed_action_ids, sink);
    }

    pub fn unregister<M: RequestKind + Codec>(&self, to: To<M>) {
        self.0.reg.lock().unregister(to);
    }

    pub fn unregister_plugin_actions(&self, plugin_id: &str) {
        self.0.reg.lock().unregister_plugin_actions(plugin_id);
    }

    /// Enforce owner isolation and send `action`.
    pub fn dispatch(&self, owner_plugin_id: Option<&str>, action: &ActionTarget) -> DispatchOutcome {
        self.send(owner_plugin_id, action, Carries::Message)
    }

    pub(super) fn send(
        &self,
        owner_plugin_id: Option<&str>,
        action: &ActionTarget,
        carries: Carries,
    ) -> DispatchOutcome {
        let (None, ActionTarget::Typed { kind, key, payload }) = (owner_plugin_id, action) else {
            return self.0.reg.lock().dispatch(owner_plugin_id, action);
        };
        let mapped = ActionAddress {
            kind: kind.0.clone(),
            key: key.0.clone(),
            carries,
        };
        let plain = ActionAddress {
            carries: Carries::Message,
            ..mapped.clone()
        };
        // A mapping comes first, also when it makes the same kind of event of it.
        let mut addresses = vec![mapped];
        if carries != Carries::Message && carries.is_for(&kind.0) {
            addresses.push(plain);
        }
        let answer = addresses.iter().find_map(|address| {
            let of_mount = self.0.mounts.lock().answer(address);
            of_mount.or_else(|| self.0.reg.lock().typed.get(address).cloned())
        });
        match answer {
            Some(send) => map_send_result(send(payload)),
            None => self.0.reg.lock().nobody_at(&addresses),
        }
    }

    pub(super) fn mounts(&self) -> &Inbox<Mounts> {
        &self.0.mounts
    }

    /// What still comes for these addresses is late, and no mistake in a view.
    pub(super) fn taken_back(&self, addresses: impl IntoIterator<Item = ActionAddress>) {
        let mut reg = self.0.reg.lock();
        for address in addresses {
            reg.note_taken_back(address);
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct PendingDispatch {
    pub(super) owner_plugin_id: Option<String>,
    pub(super) action: ActionTarget,
    pub(super) carries: Carries,
    pub(super) fold: Fold,
}

/// Whether an action that waits may be joined with the next one for the same target.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Fold {
    /// A key, text, a click: each counts.
    Never,
    /// Says all that an earlier one of this name said: a move, a field's whole value.
    Newest(String),
}

impl PendingDispatch {
    /// Take the next one in, if both allow it.
    fn join(&mut self, next: &PendingDispatch) -> bool {
        match (&self.fold, &next.fold) {
            (Fold::Newest(a), Fold::Newest(b)) if a == b => {
                self.action = next.action.clone();
                true
            }
            _ => false,
        }
    }

    fn weight(&self) -> usize {
        match &self.action {
            ActionTarget::Typed { payload, .. } | ActionTarget::PluginAction { payload, .. } => payload.len(),
        }
    }

    pub(super) fn target_key(&self) -> (Option<String>, String, Vec<u8>) {
        match &self.action {
            ActionTarget::Typed { kind, key, .. } => (self.owner_plugin_id.clone(), kind.0.clone(), key.0.clone()),
            ActionTarget::PluginAction { .. } => (self.owner_plugin_id.clone(), String::new(), Vec::new()),
        }
    }
}

impl MycenaHost {
    /// Retry queued dispatches that previously returned `CallError::Full`.
    pub fn drain_pending_dispatches(&mut self) -> usize {
        if self.pending_dispatches.is_empty() {
            return 0;
        }
        let actions = self.actions.clone();
        let old = std::mem::take(&mut self.pending_dispatches);
        let mut kept: VecDeque<PendingDispatch> = VecDeque::new();
        let mut blocked_targets: BTreeSet<(Option<String>, String, Vec<u8>)> = BTreeSet::new();
        let mut sent = 0_usize;

        for item in old {
            let tkey = item.target_key();
            if blocked_targets.contains(&tkey) {
                kept.push_back(item);
                continue;
            }
            match actions.send(item.owner_plugin_id.as_deref(), &item.action, item.carries) {
                DispatchOutcome::Sent => sent = sent.saturating_add(1),
                DispatchOutcome::Retryable => {
                    blocked_targets.insert(tkey);
                    kept.push_back(item);
                }
                DispatchOutcome::BlockedForeign { owner } => {
                    self.record_blocked_foreign(&owner);
                }
                DispatchOutcome::NoAddress { kind } => self.sent_to_nobody(kind),
                DispatchOutcome::Failed => {
                    self.facts.dispatch_failures = self.facts.dispatch_failures.saturating_add(1);
                }
            }
        }
        self.pending_dispatches = kept;
        sent
    }

    /// Said once for each kind of message, and kept for a test to see.
    fn sent_to_nobody(&mut self, kind: String) {
        self.facts.dispatch_failures = self.facts.dispatch_failures.saturating_add(1);
        if self.facts.without_address.len() < MAX_WITHOUT_ADDRESS && self.facts.without_address.insert(kind.clone()) {
            funga_stroma::log(&format!(
                "mycena: a view sent `{kind}`, but nobody takes it. A component names its targets with `Ui::message` or \
                 `Ui::action`, and mappings with `Ui::on_drag`, `Ui::on_link` or `Ui::on_paste_image`."
            ));
        }
    }

    pub(super) fn record_blocked_foreign(&mut self, owner: &str) {
        let entry = self.action_blocked_by_owner.entry(owner.to_owned()).or_insert(0);
        *entry = entry.saturating_add(1);
    }

    pub(super) fn dispatch_or_enqueue(&mut self, owner_plugin_id: Option<String>, action: ActionTarget) {
        self.dispatch_folding(owner_plugin_id, action, Carries::Message, Fold::Never);
    }

    /// Send an action, or keep it until its target has room. Everything for one target stays in order.
    /// What `fold` allows is joined with one of its kind that waits since the last key or click; those
    /// are kept, each by itself.
    pub(super) fn dispatch_folding(
        &mut self,
        owner_plugin_id: Option<String>,
        action: ActionTarget,
        carries: Carries,
        fold: Fold,
    ) {
        let next = PendingDispatch {
            owner_plugin_id,
            action,
            carries,
            fold,
        };
        let target_key = next.target_key();
        let mut waits = false;
        for one in self
            .pending_dispatches
            .iter_mut()
            .rev()
            .filter(|p| p.target_key() == target_key)
        {
            waits = true;
            if one.join(&next) {
                return;
            }
            if one.fold == Fold::Never {
                break;
            }
        }
        if waits {
            return self.keep_dispatch(next);
        }
        let outcome = self
            .actions
            .send(next.owner_plugin_id.as_deref(), &next.action, next.carries);
        match outcome {
            DispatchOutcome::Sent => {}
            DispatchOutcome::Retryable => self.keep_dispatch(next),
            DispatchOutcome::BlockedForeign { owner } => self.record_blocked_foreign(&owner),
            DispatchOutcome::NoAddress { kind } => self.sent_to_nobody(kind),
            DispatchOutcome::Failed => {
                self.facts.dispatch_failures = self.facts.dispatch_failures.saturating_add(1);
            }
        }
    }

    fn keep_dispatch(&mut self, next: PendingDispatch) {
        let foreign = next.owner_plugin_id.is_some();
        // What can be folded takes no more places than there are keys and clicks between.
        let counts =
            |p: &&PendingDispatch| p.owner_plugin_id.is_some() == foreign && (foreign || p.fold == Fold::Never);
        let same_kind = self.pending_dispatches.iter().filter(counts);
        let (count, bytes) = same_kind.fold((0_usize, 0_usize), |(n, b), p| (n + 1, b.saturating_add(p.weight())));
        let room = if !foreign && next.fold != Fold::Never {
            true
        } else if foreign {
            count < MAX_PENDING_DISPATCHES
        } else {
            // One alone always has room, whatever its size: it was within the host's limits before.
            count == 0 || (count < MAX_PENDING_INPUTS && bytes.saturating_add(next.weight()) <= MAX_PENDING_INPUT_BYTES)
        };
        if room {
            self.pending_dispatches.push_back(next);
            return;
        }
        self.facts.dispatch_failures = self.facts.dispatch_failures.saturating_add(1);
        if !foreign {
            let refused = &mut self.facts.inputs_refused;
            *refused = refused.saturating_add(1);
            if refused.is_power_of_two() {
                funga_stroma::log(&format!(
                    "mycena: a target takes nothing; {refused} inputs of the user were refused"
                ));
            }
        }
    }
}
