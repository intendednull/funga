//! Public `funga_stroma::Plugin` (`MycenaPlugin` and `MycenaFace`) wrapping [`MycenaHost`] in a single
//! serialized handler group.

use super::actions::FocusCmd;
use super::wishes::{CopyText, TakeKeys, TextStyles};
use crate::motion::StromaClock;
use crate::proto::{
    ColorScheme, DisplayList, FocusState, InputEvent, MycenaFacts, ScrollState, View, ViewportClass, WindowSize,
};
use funga_stroma::{
    ActorRef, Config, Dep, Face, FamilyRead, In, Inputs, Key, Local, Out, Plugin, Read, Setup, SetupError, State, To,
    Watch,
};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use super::actions::{
    FlushViews, FragBindState, FragmentRetry, MotionTick, RemoveView, RetryTick, ScrollCmd, ScrollCmdKind, SetView,
    SetViews, SyncColorScheme, SyncDisplayList, SyncFacts, SyncFocus, SyncViewport, SyncWindowSize,
};
use super::mounts::{Change, Mount, MountId};
use super::{DisplayListCallback, MOTION_TIMER_KEY, MycenaConfig, MycenaHost, RETRY_DELAY_MS, RETRY_TIMER_KEY};
use crate::pictures::{Picture, PictureChanged, PictureCmd, Pictures};

/// Public face exposed by [`MycenaPlugin`].
///
/// Stroma enforces single-writer ownership for `FamilySlot`s, so `views` and `scrolls` are exposed
/// as read-only [`FamilyRead`] handles while mutations flow through `set_view`, `set_views`,
/// `remove_view`, `scroll_cmd`, and `raw_input` in one serialized handler group.
#[derive(Clone, Copy, Face)]
pub struct MycenaFace {
    pub raw_input: To<InputEvent>,
    pub set_view: To<SetView>,
    pub set_views: To<SetViews>,
    pub remove_view: To<RemoveView>,
    pub scroll_cmd: To<ScrollCmd>,
    /// Pictures to be decoded, and what became of them; see [`crate::pictures`].
    pub picture_cmd: To<PictureCmd>,
    pub pictures: FamilyRead<Picture>,
    /// Put the keyboard focus on an element.
    pub focus_cmd: To<FocusCmd>,
    /// Fonts and sizes that a person chose, for all views.
    pub text_styles: To<TextStyles>,
    /// Every key to one element's owner, before anybody else.
    pub take_keys: To<TakeKeys>,
    pub copy_text: To<CopyText>,
    pub views: FamilyRead<View>,
    pub display_list: Read<DisplayList>,
    pub viewport_class: Read<ViewportClass>,
    pub window_size: Read<WindowSize>,
    pub color_scheme: Read<ColorScheme>,
    pub focus: Read<FocusState>,
    pub scrolls: FamilyRead<ScrollState>,
    pub facts: Read<MycenaFacts>,
}

/// Lossless latest-wins outbox for components pushing many fragment views through `To<SetView>`
/// or `To<SetViews>`. If a target mailbox returns `CallError::Full`, unsent fragments keep their
/// newest view and are delivered on the next flush without losing any fragment.
#[derive(Debug, Clone, Default)]
pub struct FragmentOutbox {
    pending: BTreeMap<String, View>,
}

impl FragmentOutbox {
    pub fn new() -> Self {
        Self::default()
    }

    /// Stage `view` for `key`, replacing any earlier unsent view for that fragment.
    pub fn push(&mut self, key: impl Into<String>, view: View) {
        self.pending.insert(key.into(), view);
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn len(&self) -> usize {
        self.pending.len()
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.pending.contains_key(key)
    }

    /// Drain as many pending fragments as fit into `set_view`. On `CallError::Full`, keeps all
    /// unsent fragments (newest per key) intact and returns `Ok(sent_count)`.
    pub fn flush(&mut self, set_view: To<SetView>) -> Result<usize, funga_stroma::CallError> {
        let mut sent = 0_usize;
        while let Some((key, view)) = self.pending.pop_first() {
            match set_view.try_send(SetView::new(key.clone(), view.clone())) {
                Ok(()) => sent = sent.saturating_add(1),
                Err(funga_stroma::CallError::Full) => {
                    self.pending.insert(key, view);
                    break;
                }
                Err(err) => {
                    self.pending.insert(key, view);
                    return Err(err);
                }
            }
        }
        Ok(sent)
    }

    /// Deliver all pending fragments in one or more [`SetViews`] batches (bounded by both
    /// [`crate::MAX_SET_VIEWS_BATCH`] and the mailbox's per-message byte budget).
    /// On `CallError::Full`, keeps unsent fragments intact and returns the count sent so far.
    pub fn flush_batch(&mut self, set_views: To<SetViews>) -> Result<usize, funga_stroma::CallError> {
        use funga_stroma::{Codec, RequestKind};
        if self.pending.is_empty() {
            return Ok(0);
        }
        let max_bytes = SetViews::QUEUE.per_message();
        let mut sent = 0;
        while !self.pending.is_empty() {
            let mut keys: Vec<String> = Vec::new();
            let mut batch: Vec<SetView> = Vec::new();
            let mut used_bytes = 4_usize; // BoundedList u32 length prefix
            for (k, v) in &self.pending {
                if batch.len() >= crate::host::MAX_SET_VIEWS_BATCH {
                    break;
                }
                let item = SetView::new(k.clone(), v.clone());
                let item_len = item.encoded_len().unwrap_or(0);
                if !batch.is_empty() && used_bytes.saturating_add(item_len) > max_bytes {
                    break;
                }
                used_bytes = used_bytes.saturating_add(item_len);
                keys.push(k.clone());
                batch.push(item);
            }
            let count = batch.len();
            let msg = match SetViews::try_new(batch) {
                Ok(m) => m,
                Err(_) => break,
            };
            match set_views.try_send(msg) {
                Ok(()) => {
                    for k in keys {
                        self.pending.remove(&k);
                    }
                    sent += count;
                }
                Err(funga_stroma::CallError::Full) => return Ok(sent),
                Err(err) => return Err(err),
            }
        }
        Ok(sent)
    }
}

const FRAG_RETRY_TIMER_KEY: &str = "mycena-frag-retry";
const FRAG_RETRY_DELAY_MS: u64 = 10;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "mycena/FragRetry@1", key = Key)]
struct FragRetryState {
    dirty: bool,
}

fn send_or_schedule_fragment(
    st: &mut FragRetryState,
    key: &str,
    view: View,
    to_set: To<SetView>,
    to_retry: To<FragmentRetry>,
) {
    match to_set.try_send(SetView::new(key.to_owned(), view)) {
        Ok(()) => {
            st.dirty = false;
            let _ = funga_stroma::cancel_timer(FRAG_RETRY_TIMER_KEY);
        }
        Err(funga_stroma::CallError::Full) => {
            st.dirty = true;
            // may be lost: the named timer below retries if the retry mailbox is full
            let _ = to_retry.try_send(FragmentRetry);
            let _ = funga_stroma::after(
                FRAG_RETRY_TIMER_KEY,
                Duration::from_millis(FRAG_RETRY_DELAY_MS),
                to_retry,
                FragmentRetry,
            );
        }
        Err(e) => {
            funga_stroma::log(&format!("mycena: fragment `{key}` failed to send view: {e}"));
        }
    }
}

/// Bind a component's `Read<View>` slot to `MycenaFace::set_view` under `key` so that even when
/// more than 64 fragments update at once and hit `CallError::Full`, each fragment keeps its
/// newest view and retries until delivered — losing zero views.
///
/// Fragment keys beginning with `<root_key>/` (such as children mounted via `Ui::mount`) have
/// their element ids and scroll ids scoped under `<path>/` by the host. Keys outside `<root_key>/`
/// keep their element ids unchanged.
pub fn bind_fragment_view(s: &mut Setup, set_view: To<SetView>, key: impl Into<String>, view: Read<View>) -> ActorRef {
    let frag_key = key.into();
    let slot_key = Key::from(frag_key.as_str());
    let bind_state = s.private_state_with(slot_key.clone(), FragRetryState::default());
    let retry_to = s.private_message::<FragmentRetry>(slot_key);
    s.group(bind_state)
        .on_with(
            view,
            |v: Watch<View>,
             st: &mut FragRetryState,
             key: Config<String>,
             to_set: To<SetView>,
             to_retry: To<FragmentRetry>| {
                send_or_schedule_fragment(st, &key, v.value().clone(), to_set, to_retry);
            },
            (frag_key.clone(), set_view, retry_to),
        )
        .on_with(
            retry_to,
            |_m: In<FragmentRetry>,
             st: &mut FragRetryState,
             view: Dep<View>,
             key: Config<String>,
             to_set: To<SetView>,
             to_retry: To<FragmentRetry>| {
                if !st.dirty {
                    return;
                }
                send_or_schedule_fragment(st, &key, view.value().clone(), to_set, to_retry);
            },
            (view, frag_key, set_view, retry_to),
        )
        .finish()
}

#[derive(Clone)]
struct MountLocal(Arc<Mount>);

/// Give the views of a mounted component to the host, and hold its mount as long as it runs.
pub(crate) fn bind_mount(s: &mut Setup, view: Read<View>, mount: Arc<Mount>) -> ActorRef {
    // Not private: this is how Stroma refuses a second component under the key of one that runs, whatever
    // kind of view the two have.
    let state = s.state_with(Key::from(mount.key()), FragBindState);
    s.group(state)
        .local(MountLocal(mount))
        .on(view, |v: Watch<View>, _: &FragBindState, mount: Local<MountLocal>| {
            mount.0.show(v.value().clone());
        })
        .finish()
}

/// Public `funga_stroma::Plugin` wrapping [`MycenaHost`] in a single serialized handler group.
pub struct MycenaPlugin {
    config: MycenaConfig,
}

impl MycenaPlugin {
    pub fn new(config: MycenaConfig) -> Self {
        Self { config }
    }

    pub fn headless(width: f32, height: f32) -> Self {
        Self::new(MycenaConfig::headless(width, height))
    }
}

/// What the host keeps is in its [`HostCell`]; a group has a state all the same.
#[derive(Debug, Clone, PartialEq, State)]
#[state(name = "mycena/HostRuns@1")]
struct HostRuns;

struct HostCellInner {
    host: MycenaHost,
    on_display_list: Option<DisplayListCallback>,
    last_notified_frame_seq: u64,
    pending_views: BTreeMap<String, Option<View>>,
    /// Which mount is shown under a key.
    shown_mounts: BTreeMap<String, MountId>,
    flush_scheduled: bool,
    last_vp: ViewportClass,
    last_window_size: WindowSize,
    last_color_scheme: ColorScheme,
    last_focus: FocusState,
    last_scrolls: BTreeMap<String, ScrollState>,
    last_facts: MycenaFacts,
    motion_timer_armed: bool,
}

// outside the runtime: MycenaPlugin owns this non-Clone layout engine inside its single-writer group
#[derive(Clone)]
struct HostCell(Arc<Mutex<HostCellInner>>);

struct CommitOrRollback<C: FnOnce(), R: FnOnce()> {
    on_commit: Option<C>,
    on_rollback: Option<R>,
}

impl<C: FnOnce(), R: FnOnce()> CommitOrRollback<C, R> {
    fn commit(mut self) {
        self.on_rollback = None;
        if let Some(f) = self.on_commit.take() {
            f();
        }
    }
}

impl<C: FnOnce(), R: FnOnce()> Drop for CommitOrRollback<C, R> {
    fn drop(&mut self) {
        if let Some(f) = self.on_rollback.take() {
            f();
        }
    }
}

fn stage_commit_or_rollback(on_commit: impl FnOnce() + Send + 'static, on_rollback: impl FnOnce() + Send + 'static) {
    let guard = CommitOrRollback {
        on_commit: Some(on_commit),
        on_rollback: Some(on_rollback),
    };
    if let Err(e) = funga_stroma::at_commit(move || guard.commit()) {
        funga_stroma::log(&format!("mycena: failed to stage commit hook: {e}"));
    }
}

fn notify_display_list(cb: &Option<DisplayListCallback>, dl: &DisplayList) {
    if let Some(cb) = cb
        && std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cb(dl))).is_err()
    {
        funga_stroma::log("mycena: on_display_list callback panicked");
    }
}

#[derive(Inputs)]
struct PluginHandles {
    views_slot: funga_stroma::FamilySlot<View>,
    scrolls_slot: funga_stroma::FamilySlot<ScrollState>,
    vp_to: To<SyncViewport>,
    ws_to: To<SyncWindowSize>,
    cs_to: To<SyncColorScheme>,
    focus_to: To<SyncFocus>,
    facts_to: To<SyncFacts>,
    dl_to: To<SyncDisplayList>,
    flush_to: To<FlushViews>,
}

fn flush_pending_views(cell: &HostCell, inner: &mut HostCellInner, h: &PluginHandles) -> bool {
    let vs_slot = h.views_slot;
    inner.flush_scheduled = false;
    let changes = inner.host.take_changed_mounts();
    if inner.pending_views.is_empty() && changes.is_empty() {
        return false;
    }
    let mut over = Vec::new();
    let mut views = Vec::new();
    let mut prev_shown: Vec<(String, Option<MountId>)> = Vec::new();
    for Change { id, key, ended, view } in changes {
        let shown = inner.shown_mounts.get(&key).copied();
        if ended {
            // Under this key there may be a newer one by now.
            if shown == Some(id) {
                prev_shown.push((key.clone(), shown));
                inner.shown_mounts.remove(&key);
                over.push(key);
            }
            continue;
        }
        if shown != Some(id) {
            prev_shown.push((key.clone(), shown));
            if inner.shown_mounts.insert(key.clone(), id).is_some() {
                over.push(key.clone());
            }
        }
        views.extend(view.map(|view| (key, view)));
    }
    let mut staged_ops: Vec<(String, Option<View>)> = Vec::new();
    // First all that is over, with the fields, the focus and the children under its key: a component shows
    // its first view after those around it have been heard of, so nothing new can be under there yet.
    for key in &over {
        if let Err(e) = vs_slot.remove(Key::from(key.as_str())) {
            funga_stroma::log(&format!("mycena: failed to remove view `{key}`: {e}"));
        }
        staged_ops.push((key.clone(), None));
    }
    inner.host.stage_remove_views(&over);
    let batch = std::mem::take(&mut inner.pending_views);
    for (frag_key, maybe_view) in batch {
        match maybe_view {
            Some(view) => {
                if let Err(e) = vs_slot.put(Key::from(frag_key.as_str()), view.clone()) {
                    funga_stroma::log(&format!("mycena: failed to store view `{frag_key}`: {e}"));
                }
                staged_ops.push((frag_key.clone(), Some(view.clone())));
                let _ = inner.host.stage_view(&frag_key, view);
            }
            None => {
                if let Err(e) = vs_slot.remove(Key::from(frag_key.as_str())) {
                    funga_stroma::log(&format!("mycena: failed to remove view `{frag_key}`: {e}"));
                }
                staged_ops.push((frag_key.clone(), None));
                inner.host.stage_remove_view(&frag_key);
            }
        }
    }
    for (frag_key, view) in views {
        if let Err(e) = vs_slot.put(Key::from(frag_key.as_str()), view.clone()) {
            funga_stroma::log(&format!("mycena: failed to store view `{frag_key}`: {e}"));
        }
        staged_ops.push((frag_key.clone(), Some(view.clone())));
        let _ = inner.host.stage_view(&frag_key, view);
    }
    let cell_rb = cell.clone();
    let flush_to = h.flush_to;
    stage_commit_or_rollback(
        || {},
        move || {
            {
                let mut g = cell_rb.0.lock();
                for (k, v) in staged_ops {
                    g.pending_views.entry(k).or_insert(v);
                }
                for (k, prev) in prev_shown.into_iter().rev() {
                    match prev {
                        Some(id) => {
                            g.shown_mounts.insert(k, id);
                        }
                        None => {
                            g.shown_mounts.remove(&k);
                        }
                    }
                }
                g.flush_scheduled = false;
            }
            // may be lost: if flush_to is full another FlushViews is already queued
            let _ = flush_to.try_send(FlushViews);
        },
    );
    let _ = inner.host.drain_pending_dispatches();
    let _ = inner.host.relayout();
    true
}

fn schedule_or_flush_views(
    cell: &HostCell,
    inner: &mut HostCellInner,
    h: &PluginHandles,
    retry_to: To<RetryTick>,
    motion_to: To<MotionTick>,
) {
    if (inner.pending_views.is_empty() && !inner.host.has_changed_mounts()) || inner.flush_scheduled {
        return;
    }
    if h.flush_to.try_send(FlushViews).is_ok() {
        let cell_c = cell.clone();
        if let Err(e) = funga_stroma::at_commit(move || {
            cell_c.0.lock().flush_scheduled = true;
        }) {
            funga_stroma::log(&format!("mycena: failed to stage flush_scheduled: {e}"));
        }
    } else if flush_pending_views(cell, inner, h) {
        let st = SyncTargets::from_handles(h, retry_to, motion_to);
        sync_outputs(cell, inner, &st);
    }
}

#[derive(Clone, Copy)]
struct SyncTargets {
    vp_to: To<SyncViewport>,
    ws_to: To<SyncWindowSize>,
    cs_to: To<SyncColorScheme>,
    focus_to: To<SyncFocus>,
    facts_to: To<SyncFacts>,
    dl_to: To<SyncDisplayList>,
    retry_to: To<RetryTick>,
    motion_to: To<MotionTick>,
    scrolls_slot: funga_stroma::FamilySlot<ScrollState>,
}

impl SyncTargets {
    fn from_handles(h: &PluginHandles, retry_to: To<RetryTick>, motion_to: To<MotionTick>) -> Self {
        Self {
            vp_to: h.vp_to,
            ws_to: h.ws_to,
            cs_to: h.cs_to,
            focus_to: h.focus_to,
            facts_to: h.facts_to,
            dl_to: h.dl_to,
            retry_to,
            motion_to,
            scrolls_slot: h.scrolls_slot,
        }
    }
}

fn stage_changed_scrolls(
    current: BTreeMap<String, ScrollState>,
    last: &BTreeMap<String, ScrollState>,
    mut put: impl FnMut(String, ScrollState) -> Result<(), funga_stroma::CallError>,
) -> Vec<(String, ScrollState)> {
    let mut staged = Vec::new();
    for (scroll_id, state) in current {
        if last.get(&scroll_id) == Some(&state) {
            continue;
        }
        if let Err(e) = put(scroll_id.clone(), state.clone()) {
            funga_stroma::log(&format!("mycena: failed to publish scroll state: {e}"));
        } else {
            staged.push((scroll_id, state));
        }
    }
    staged
}

#[cfg(test)]
fn sync_changed_scrolls(
    current: BTreeMap<String, ScrollState>,
    last: &mut BTreeMap<String, ScrollState>,
    put: impl FnMut(String, ScrollState) -> Result<(), funga_stroma::CallError>,
) {
    for (scroll_id, state) in stage_changed_scrolls(current, last, put) {
        last.insert(scroll_id, state);
    }
}

fn sync_outputs(cell: &HostCell, inner: &mut HostCellInner, targets: &SyncTargets) {
    let dl = inner.host.display_list().clone();
    let dl_sent = targets.dl_to.try_send(SyncDisplayList(dl.clone())).is_ok();
    let mut unsent = !dl_sent;
    let dl_for_cb = if dl_sent && inner.on_display_list.is_some() && dl.frame_seq != inner.last_notified_frame_seq {
        Some(dl)
    } else {
        None
    };

    let vp = inner.host.viewport_class();
    let mut next_vp = None;
    if vp != inner.last_vp {
        if let Err(e) = targets.vp_to.try_send(SyncViewport(vp)) {
            unsent |= matches!(e, funga_stroma::CallError::Full);
            funga_stroma::log(&format!("mycena: failed to sync viewport_class: {e}"));
        } else {
            next_vp = Some(vp);
        }
    }
    let ws = inner.host.window_size();
    let mut next_ws = None;
    if ws != inner.last_window_size {
        if let Err(e) = targets.ws_to.try_send(SyncWindowSize(ws)) {
            unsent |= matches!(e, funga_stroma::CallError::Full);
            funga_stroma::log(&format!("mycena: failed to sync window_size: {e}"));
        } else {
            next_ws = Some(ws);
        }
    }
    let cs = inner.host.color_scheme();
    let mut next_cs = None;
    if cs != inner.last_color_scheme {
        if let Err(e) = targets.cs_to.try_send(SyncColorScheme(cs)) {
            unsent |= matches!(e, funga_stroma::CallError::Full);
            funga_stroma::log(&format!("mycena: failed to sync color_scheme: {e}"));
        } else {
            next_cs = Some(cs);
        }
    }
    let focus = inner.host.focus_state();
    let mut next_focus = None;
    if focus != &inner.last_focus {
        if let Err(e) = targets.focus_to.try_send(SyncFocus(focus.clone())) {
            unsent |= matches!(e, funga_stroma::CallError::Full);
            funga_stroma::log(&format!("mycena: failed to sync focus_state: {e}"));
        } else {
            next_focus = Some(focus.clone());
        }
    }
    let next_scrolls = stage_changed_scrolls(inner.host.scroll_states(), &inner.last_scrolls, |scroll_id, state| {
        targets.scrolls_slot.put(scroll_id, state)
    });
    let facts = inner.host.facts();
    let mut next_facts = None;
    if facts != &inner.last_facts {
        if let Err(e) = targets.facts_to.try_send(SyncFacts(facts.clone())) {
            unsent |= matches!(e, funga_stroma::CallError::Full);
            funga_stroma::log(&format!("mycena: failed to sync facts: {e}"));
        } else {
            next_facts = Some(facts.clone());
        }
    }
    // The next one may not come soon, so this one is sent again.
    if (unsent || inner.host.has_pending_dispatches())
        && let Err(e) = funga_stroma::after(
            RETRY_TIMER_KEY,
            Duration::from_millis(RETRY_DELAY_MS),
            targets.retry_to,
            RetryTick,
        )
    {
        funga_stroma::log(&format!("mycena: failed to arm retry timer: {e}"));
    }
    let mut next_motion_armed = None;
    if let Some(wait_ms) = inner.host.next_wake_ms() {
        if let Err(e) = funga_stroma::after(
            MOTION_TIMER_KEY,
            Duration::from_millis(wait_ms.max(1)),
            targets.motion_to,
            MotionTick,
        ) {
            funga_stroma::log(&format!("mycena: failed to arm motion timer: {e}"));
        } else {
            next_motion_armed = Some(true);
        }
    } else if inner.motion_timer_armed {
        let _ = funga_stroma::cancel_timer(MOTION_TIMER_KEY);
        next_motion_armed = Some(false);
    }

    let cell_c = cell.clone();
    if let Err(e) = funga_stroma::at_commit(move || {
        let cb = {
            let mut g = cell_c.0.lock();
            if let Some(vp) = next_vp {
                g.last_vp = vp;
            }
            if let Some(ws) = next_ws {
                g.last_window_size = ws;
            }
            if let Some(cs) = next_cs {
                g.last_color_scheme = cs;
            }
            if let Some(focus) = next_focus {
                g.last_focus = focus;
            }
            for (k, v) in next_scrolls {
                g.last_scrolls.insert(k, v);
            }
            if let Some(facts) = next_facts {
                g.last_facts = facts;
            }
            if let Some(armed) = next_motion_armed {
                g.motion_timer_armed = armed;
            }
            if let Some(dl) = &dl_for_cb {
                g.last_notified_frame_seq = dl.frame_seq;
                g.on_display_list.clone()
            } else {
                None
            }
        };
        if let Some(dl) = dl_for_cb {
            notify_display_list(&cb, &dl);
        }
    }) {
        funga_stroma::log(&format!("mycena: failed to stage sync_outputs commit: {e}"));
    }
}

impl Plugin for MycenaPlugin {
    type Face = MycenaFace;

    fn build(self, key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let pictures_key = key.child("pictures");
        let mut config = self.config;
        let root_view_sub = config.root_view;
        let on_display_list = config.on_display_list.take();
        if config.clock.is_none() {
            config.clock = Some(StromaClock::new());
        }
        let store = config.pictures.clone();
        let actions = config.actions.clone();
        let initial_host = MycenaHost::new(config);
        let initial_dl = initial_host.display_list().clone();
        notify_display_list(&on_display_list, &initial_dl);
        let initial_frame_seq = initial_dl.frame_seq;
        let initial_vp = initial_host.viewport_class();
        let initial_ws = initial_host.window_size();
        let initial_cs = initial_host.color_scheme();
        let initial_focus = initial_host.focus_state().clone();
        let initial_scrolls = initial_host.scroll_states();
        let initial_facts = initial_host.facts().clone();
        let host_cell = HostCell(Arc::new(Mutex::new(HostCellInner {
            host: initial_host,
            on_display_list,
            last_notified_frame_seq: initial_frame_seq,
            pending_views: BTreeMap::new(),
            shown_mounts: BTreeMap::new(),
            flush_scheduled: false,
            last_vp: initial_vp,
            last_window_size: initial_ws,
            last_color_scheme: initial_cs,
            last_focus: initial_focus.clone(),
            last_scrolls: initial_scrolls,
            last_facts: initial_facts.clone(),
            motion_timer_armed: false,
        })));

        let raw_input = s.message::<InputEvent>(());
        let set_view = s.message::<SetView>(());
        let set_views = s.message::<SetViews>(());
        let remove_view = s.message::<RemoveView>(());
        let scroll_cmd = s.message::<ScrollCmd>(());
        let flush_views = s.private_message::<FlushViews>(());
        let focus_cmd = s.message::<FocusCmd>(());
        let text_styles = s.message::<TextStyles>(());
        let take_keys = s.message::<TakeKeys>(());
        let copy_text = s.message::<CopyText>(());
        let retry_tick = s.private_message::<RetryTick>(());
        let motion_tick = s.private_message::<MotionTick>(());
        let sync_vp = s.private_message::<SyncViewport>(());
        let sync_ws = s.private_message::<SyncWindowSize>(());
        let sync_cs = s.private_message::<SyncColorScheme>(());
        let sync_focus = s.private_message::<SyncFocus>(());
        let sync_facts = s.private_message::<SyncFacts>(());
        let sync_dl = s.private_message::<SyncDisplayList>(());

        let views_slot = s.family_slot::<View>(key.clone());
        let dl_slot = s.state_with((), initial_dl);
        let vp_slot = s.state_with((), initial_vp);
        let ws_slot = s.state_with((), initial_ws);
        let cs_slot = s.state_with((), initial_cs);
        let focus_slot = s.state_with((), initial_focus);
        let scrolls_slot = s.family_slot::<ScrollState>(key);
        let facts_slot = s.state_with((), initial_facts);

        // Each secondary state slot has its own Stroma-registered single-writer group.
        let _ = s
            .group(vp_slot)
            .on(sync_vp, |m: In<SyncViewport>, st: &mut ViewportClass| {
                *st = m.into_inner().0;
            })
            .finish();
        let _ = s
            .group(ws_slot)
            .on(sync_ws, |m: In<SyncWindowSize>, st: &mut WindowSize| {
                *st = m.into_inner().0;
            })
            .finish();
        let _ = s
            .group(cs_slot)
            .on(sync_cs, |m: In<SyncColorScheme>, st: &mut ColorScheme| {
                *st = m.into_inner().0;
            })
            .finish();
        let _ = s
            .group(focus_slot)
            .on(sync_focus, |m: In<SyncFocus>, st: &mut FocusState| {
                *st = m.into_inner().0;
            })
            .finish();
        let _ = s
            .group(facts_slot)
            .on(sync_facts, |m: In<SyncFacts>, st: &mut MycenaFacts| {
                *st = m.into_inner().0;
            })
            .finish();

        // Not the state of the group below: a group reads its state from bytes before each input and writes it
        // back after, and a picture list is long. An actor's answer is only written.
        let _ = s.actor_to(|m: In<SyncDisplayList>| Out(m.into_inner().0), sync_dl, dl_slot);

        let picture_changed = s.private_message::<PictureChanged>(());
        let (picture_cmd, pictures) = s.add(
            funga_stroma::LongWork(Pictures {
                store,
                changed: picture_changed,
            }),
            pictures_key,
        )?;
        // A view may send here as to anybody else; whoever makes it need not know that it has to be allowed.
        actions.register(set_view);
        actions.register(set_views);
        actions.register(remove_view);
        actions.register(scroll_cmd);
        actions.register(focus_cmd);
        actions.register(text_styles);
        actions.register(take_keys);
        actions.register(copy_text);
        actions.register(picture_cmd);
        let face = MycenaFace {
            picture_cmd,
            pictures,
            raw_input,
            set_view,
            set_views,
            remove_view,
            scroll_cmd,
            focus_cmd,
            text_styles,
            take_keys,
            copy_text,
            views: views_slot.read_only(),
            display_list: dl_slot.read_only(),
            viewport_class: vp_slot.read_only(),
            window_size: ws_slot.read_only(),
            color_scheme: cs_slot.read_only(),
            focus: focus_slot.read_only(),
            scrolls: scrolls_slot.read_only(),
            facts: facts_slot.read_only(),
        };

        let wiring = PluginHandlesWiring {
            views_slot,
            scrolls_slot,
            vp_to: sync_vp,
            ws_to: sync_ws,
            cs_to: sync_cs,
            focus_to: sync_focus,
            facts_to: sync_facts,
            dl_to: sync_dl,
            flush_to: flush_views,
        };
        let sync_all = move |cell: &HostCell, inner: &mut HostCellInner, h: &PluginHandles| {
            let st = SyncTargets::from_handles(h, retry_tick, motion_tick);
            sync_outputs(cell, inner, &st);
        };

        let runs = s.private_state_with((), HostRuns);
        let mut grp = s
            .group(runs)
            .local(host_cell)
            .on_with(
                raw_input,
                move |msg: In<InputEvent>, _: &HostRuns, cell: Local<HostCell>, h: PluginHandles| {
                    let mut inner = cell.0.lock();
                    let _ = flush_pending_views(&cell, &mut inner, &h);
                    let _ = inner.host.handle_input(msg.into_inner());
                    sync_all(&cell, &mut inner, &h);
                },
                wiring,
            )
            .on_with(
                set_view,
                // One at a time, not as a batch: that would take pictures that were sent after a key before the key. They
                // are laid out together all the same, when `FlushViews` or an input comes.
                move |msg: In<SetView>, _: &HostRuns, cell: Local<HostCell>, h: PluginHandles| {
                    let mut inner = cell.0.lock();
                    let SetView { key: frag_key, view } = msg.into_inner();
                    // Without a key it only calls: a mount has changed.
                    if !frag_key.is_empty() {
                        inner.pending_views.insert(frag_key, Some(view));
                    }
                    schedule_or_flush_views(&cell, &mut inner, &h, retry_tick, motion_tick);
                },
                wiring,
            )
            .on_with(
                set_views,
                move |msg: In<SetViews>, _: &HostRuns, cell: Local<HostCell>, h: PluginHandles| {
                    let mut inner = cell.0.lock();
                    for SetView { key: frag_key, view } in msg.into_inner().0 {
                        inner.pending_views.insert(frag_key, Some(view));
                    }
                    schedule_or_flush_views(&cell, &mut inner, &h, retry_tick, motion_tick);
                },
                wiring,
            )
            .on_with(
                remove_view,
                move |msg: In<RemoveView>, _: &HostRuns, cell: Local<HostCell>, h: PluginHandles| {
                    let mut inner = cell.0.lock();
                    inner.pending_views.insert(msg.into_inner().key, None);
                    schedule_or_flush_views(&cell, &mut inner, &h, retry_tick, motion_tick);
                },
                wiring,
            )
            .on_with(
                flush_views,
                move |_msg: In<FlushViews>, _: &HostRuns, cell: Local<HostCell>, h: PluginHandles| {
                    let mut inner = cell.0.lock();
                    if flush_pending_views(&cell, &mut inner, &h) {
                        sync_all(&cell, &mut inner, &h);
                    }
                },
                wiring,
            )
            .on_with(
                scroll_cmd,
                move |msg: In<ScrollCmd>, _: &HostRuns, cell: Local<HostCell>, h: PluginHandles| {
                    let ScrollCmd { scroll_id, kind } = msg.into_inner();
                    let mut inner = cell.0.lock();
                    let _ = flush_pending_views(&cell, &mut inner, &h);
                    match kind {
                        ScrollCmdKind::JumpToBottom => {
                            let _ = inner.host.jump_to_bottom(&scroll_id);
                        }
                        ScrollCmdKind::Show(id) => {
                            let _ = inner.host.show_in(scroll_id, id);
                        }
                        ScrollCmdKind::Middle(key) => {
                            let _ = inner.host.middle_of(scroll_id, key);
                        }
                        ScrollCmdKind::Nearest(key) => {
                            let _ = inner.host.show_item(scroll_id, key);
                        }
                        ScrollCmdKind::JumpToTop => {
                            let _ = inner.host.jump_to_top(&scroll_id);
                        }
                    }
                    sync_all(&cell, &mut inner, &h);
                },
                wiring,
            )
            .on_with(
                picture_changed,
                move |msg: In<PictureChanged>, _: &HostRuns, cell: Local<HostCell>, h: PluginHandles| {
                    let mut inner = cell.0.lock();
                    let PictureChanged { key, size } = msg.into_inner();
                    if inner.host.picture_changed(&key, size) {
                        sync_all(&cell, &mut inner, &h);
                    }
                },
                wiring,
            )
            .on_with(
                focus_cmd,
                move |msg: In<FocusCmd>, _: &HostRuns, cell: Local<HostCell>, h: PluginHandles| {
                    let mut inner = cell.0.lock();
                    // What it is to go to may be in a view that has not been laid out.
                    let _ = flush_pending_views(&cell, &mut inner, &h);
                    let _ = inner.host.want_focus(msg.into_inner());
                    sync_all(&cell, &mut inner, &h);
                },
                wiring,
            )
            .on_with(
                text_styles,
                move |msg: In<TextStyles>, _: &HostRuns, cell: Local<HostCell>, h: PluginHandles| {
                    let mut inner = cell.0.lock();
                    if inner.host.set_text_styles(msg.into_inner()) {
                        let _ = inner.host.relayout();
                        sync_all(&cell, &mut inner, &h);
                    }
                },
                wiring,
            )
            .on(
                copy_text,
                move |msg: In<CopyText>, _: &HostRuns, cell: Local<HostCell>| {
                    cell.0.lock().host.copy(msg.into_inner().0)
                },
            )
            .on_with(
                take_keys,
                move |msg: In<TakeKeys>, _: &HostRuns, cell: Local<HostCell>, h: PluginHandles| {
                    let mut inner = cell.0.lock();
                    // The element may be in a view that has not been laid out.
                    inner.host.take_keys(msg.into_inner());
                    if flush_pending_views(&cell, &mut inner, &h) {
                        sync_all(&cell, &mut inner, &h);
                    } else {
                        inner.host.settle_taken_keys();
                    }
                },
                wiring,
            )
            .on_with(
                retry_tick,
                move |_msg: In<RetryTick>, _: &HostRuns, cell: Local<HostCell>, h: PluginHandles| {
                    let mut inner = cell.0.lock();
                    let _ = flush_pending_views(&cell, &mut inner, &h);
                    let _ = inner.host.drain_pending_dispatches();
                    sync_all(&cell, &mut inner, &h);
                },
                wiring,
            )
            .on_with(
                motion_tick,
                move |_msg: In<MotionTick>, _: &HostRuns, cell: Local<HostCell>, h: PluginHandles| {
                    let mut inner = cell.0.lock();
                    inner.motion_timer_armed = false;
                    let flushed = flush_pending_views(&cell, &mut inner, &h);
                    if inner.host.tick() || flushed {
                        sync_all(&cell, &mut inner, &h);
                    } else if let Some(wait_ms) = inner.host.next_wake_ms() {
                        if let Err(e) = funga_stroma::after(
                            MOTION_TIMER_KEY,
                            Duration::from_millis(wait_ms.max(1)),
                            motion_tick,
                            MotionTick,
                        ) {
                            funga_stroma::log(&format!("mycena: failed to re-arm motion timer: {e}"));
                        } else {
                            let cell_c = cell.clone();
                            let _ = funga_stroma::at_commit(move || {
                                cell_c.0.lock().motion_timer_armed = true;
                            });
                        }
                    }
                },
                wiring,
            );

        if let Some(root_view_read) = root_view_sub {
            grp = grp.on_with(
                root_view_read,
                move |view: Watch<View>, _: &HostRuns, cell: Local<HostCell>, h: PluginHandles| {
                    let v = view.value().clone();
                    let mut inner = cell.0.lock();
                    let root_key = inner.host.root_key.clone();
                    inner.pending_views.insert(root_key, Some(v));
                    schedule_or_flush_views(&cell, &mut inner, &h, retry_tick, motion_tick);
                },
                wiring,
            );
        }

        let _ = grp.finish();
        Ok(face)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sync_changed_scrolls_writes_only_on_change_and_retries_after_error() {
        let mut last = BTreeMap::new();
        let mut puts = Vec::new();
        let s0 = ScrollState::default();
        let mut cur = BTreeMap::new();
        cur.insert("items".to_owned(), s0.clone());

        // First call publishes initial state.
        sync_changed_scrolls(cur.clone(), &mut last, |k, v| {
            puts.push((k, v));
            Ok(())
        });
        assert_eq!(puts.len(), 1);

        // Identical state must not call put again.
        sync_changed_scrolls(cur.clone(), &mut last, |k, v| {
            puts.push((k, v));
            Ok(())
        });
        assert_eq!(puts.len(), 1);

        // Changed state whose put fails must not advance `last`, so the next sync retries it.
        let mut s1 = s0;
        s1.anchor_index = 42;
        cur.insert("items".to_owned(), s1.clone());
        let mut failed_once = false;
        sync_changed_scrolls(cur.clone(), &mut last, |k, v| {
            puts.push((k, v));
            failed_once = true;
            Err(funga_stroma::CallError::Full)
        });
        assert!(failed_once);
        assert_eq!(puts.len(), 2);

        // Next sync retries the failed changed state and then caches it.
        sync_changed_scrolls(cur.clone(), &mut last, |k, v| {
            puts.push((k, v));
            Ok(())
        });
        assert_eq!(puts.len(), 3);
        sync_changed_scrolls(cur, &mut last, |k, v| {
            puts.push((k, v));
            Ok(())
        });
        assert_eq!(puts.len(), 3);
    }
}
