//! Host-side serialized input state machine, owner-scoped `ActionRegistry`, and `MycenaPlugin`.
//!
//! Strictly uses Stroma's public `funga-stroma` API (zero `funga-stroma-core`, zero async runtime, zero
//! dynamic slot sends). The closures that send for a view live with the mount of its component, or in the
//! `ActionRegistry` of a program without components, never inside `View` `State`.

mod actions;
#[cfg(test)]
mod element_tests;
mod field_press;
mod inbox;
mod links;
mod lower;
mod motion_glue;
mod mounts;
mod overlays;
mod place;
mod plugin;
mod pointer;
mod selection_glue;
mod text_input;
mod wishes;

pub use actions::{
    ActionRegistry, ActionRegistryHandle, DispatchOutcome, FocusCmd, MAX_SET_VIEWS_BATCH, RemoveView, SET_VIEWS_QUEUE,
    ScrollCmd, ScrollCmdKind, SetView, SetViews,
};
pub(crate) use actions::{Carries, takes, takes_message};
pub use links::{APP_TARGET, ParsedLinkUrl, parse_safe_link_url};
pub(crate) use mounts::Mount;
use place::{Fragments, fragment_of_id};
pub(crate) use plugin::bind_mount;
pub use plugin::{FragmentOutbox, MycenaFace, MycenaPlugin, bind_fragment_view};
pub use wishes::{ChosenText, CopyText, KeyPress, SizeStep, TakeKeys, TextStyles, WindowCmd};

use crate::color::Color;
use crate::field::{FieldScroll, PlacedField};
use crate::font::{FixedFallbackMeasurer, TextMeasurer};
use crate::layout::{
    LayoutExtras, LayoutInput, LayoutOutput, ScrollBoxLayoutInfo, VirtualListLayoutInfo, VirtualListMeasureCache,
    layout_with_extras, sanitize_px,
};
use crate::motion::{HostClock, ManualClock, TransitionProperty};
use crate::overlay::OverlaySide;
use crate::proto::{
    ColorScheme, DecodeStats, DisplayList, FocusState, HOST_MAX_DEPTH, IconShape, InputEvent, InputEventKind,
    MycenaFacts, OwnerFacts, Rect, ScrollState, View, ViewBounds, ViewNode, ViewportClass, WindowSize, view_node_depth,
};
use crate::selection::{CopyResult, SelectableBlock, TextSelection};
use crate::theme::{EmbeddedSlotChrome, ForeignLinkStrings, Theme, ViewportBreakpoints};
use funga_stroma::Read;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use actions::PendingDispatch;
use field_press::FieldPress;
use links::{LinkRect, PendingForeignLink, build_foreign_link_confirm_overlay};
use lower::{CachedLoweredChild, Lowered};
use motion_glue::{ActiveTransition, PendingDeadline, TransitionVal};
use overlays::{ActiveOverlayInfo, PendingOverlay};
use pointer::{
    ActiveDrag, DragMeta, DragRect, HoverState, InternalScroll, PressState, ScrollbarDrag, TrackedNodeMeta,
    TrackedNodeRect, item_y_in_slice,
};
use text_input::{InputBuffer, TextInputMeta};

pub const DEFAULT_ROOT_KEY: &str = "root";
/// Actions of plugins that may wait for a target without room.
pub(crate) const MAX_PENDING_DISPATCHES: usize = 64;
pub(crate) const MAX_PENDING_INPUT_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_PASTE_BYTES: usize = 64 * 1024;
pub(crate) const MAX_UNDO_SNAPSHOTS: usize = 64;
pub const MAX_INPUT_TEXT_CHARS: usize = 65_536;

mod caps {
    /// What a person did (keys, text, clicks) waits much longer: losing it changes what they meant.
    /// Reaching the end is counted (`MycenaFacts::inputs_refused`) and logged.
    pub const MAX_PENDING_INPUTS: usize = 4_096;
    /// Duration in milliseconds that built-in `StyleState::Copied` / `GroupCopied` stays active.
    pub const COPIED_STATE_DURATION_MS: u64 = 1_500;
}

#[cfg(not(feature = "internals"))]
pub(crate) use caps::{COPIED_STATE_DURATION_MS, MAX_PENDING_INPUTS};
#[cfg(feature = "internals")]
pub use caps::{COPIED_STATE_DURATION_MS, MAX_PENDING_INPUTS};

pub const MOD_SHIFT: u8 = 1 << 0;
pub const MOD_CTRL: u8 = 1 << 1;
pub const MOD_ALT: u8 = 1 << 2;
pub const MOD_META: u8 = 1 << 3;

const RETRY_TIMER_KEY: &str = "mycena-dispatch-retry";
const MOTION_TIMER_KEY: &str = "mycena-motion";
const RETRY_DELAY_MS: u64 = 16;
const FALLBACK_ITEM_HEIGHT_PX: f32 = 32.0;
const FIELD_SCROLL_PREFIX: &str = "__tf_scroll:";
const SYNTH_ID_PREFIX: &str = "__mycena_n:";
const SYNTH_OV_PREFIX: &str = "__mycena_ov:";
const OVERLAY_PROBE_ID: &str = "__mycena_n:ov_probe";
const FOREIGN_LINK_DIALOG_ID: &str = "__mycena_foreign_link_dialog";
const FOREIGN_LINK_ANCHOR_ID: &str = "__mycena_n:foreign_link_anchor";
const FOREIGN_LINK_OPEN_ID: &str = "__mycena_foreign_link_open";
const FOREIGN_LINK_CANCEL_ID: &str = "__mycena_foreign_link_cancel";
const FOREIGN_LINK_CONFIRM_DELAY_MS: u64 = 500;
const UNTRUSTED_MIN_TOOLTIP_DELAY_MS: u32 = 300;
const PLUGIN_SLOT_HEADER_INSET_PX: f32 = 28.0;

// ========================================================================= MycenaConfig & MycenaHost

pub type DisplayListCallback = Arc<dyn Fn(&DisplayList) + Send + Sync>;

/// Hears what is copied and selected in a host.
pub trait CopySink: Send + Sync {
    fn copied(&self, text: &str);
    fn selected(&self, text: &str);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HostPointerTarget {
    Overlay { id: String, backdrop: bool },
    Scrollbar(String),
    Drag(String),
    ForeignLinkDialog(String),
    Link { track_id: String, focus_id: String },
    HitBox(String),
    Focusable(String),
    Nothing,
}

#[derive(Debug, Default)]
struct TestHostProbeInner {
    last_move: Option<HostPointerTarget>,
    last_press: Option<HostPointerTarget>,
}

/// Internal observer letting `testing::App` ask the host what a pointer move or press actually hit.
#[derive(Clone, Default)]
pub(crate) struct TestHostProbe(Arc<parking_lot::Mutex<TestHostProbeInner>>);

impl TestHostProbe {
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn clear_press(&self) {
        self.0.lock().last_press = None;
    }

    pub(crate) fn set_move(&self, target: HostPointerTarget) {
        self.0.lock().last_move = Some(target);
    }

    pub(crate) fn set_press(&self, target: HostPointerTarget) {
        self.0.lock().last_press = Some(target);
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn last_move(&self) -> Option<HostPointerTarget> {
        self.0.lock().last_move.clone()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn last_press(&self) -> Option<HostPointerTarget> {
        self.0.lock().last_press.clone()
    }
}

/// Configuration for [`MycenaHost`] and [`MycenaPlugin`].
#[derive(Clone)]
#[non_exhaustive]
pub struct MycenaConfig {
    pub root_key: String,
    pub viewport_w: f32,
    pub viewport_h: f32,
    pub scale_factor: f32,
    pub theme: Theme,
    pub bg: Color,
    pub breakpoints: ViewportBreakpoints,
    pub foreign_link_strings: ForeignLinkStrings,
    pub embedded_chrome: EmbeddedSlotChrome,
    pub measurer: Arc<dyn TextMeasurer + Send + Sync>,
    pub untrusted_bounds: ViewBounds,
    pub actions: ActionRegistryHandle,
    pub on_display_list: Option<DisplayListCallback>,
    pub root_view: Option<Read<View>>,
    /// Optional explicit host clock (tests pass [`ManualClock`]; `MycenaPlugin` defaults to
    /// [`crate::motion::StromaClock`] when `None`, and standalone [`MycenaHost`] defaults to `ManualClock(0)`).
    pub clock: Option<Arc<dyn HostClock>>,
    /// Host accessibility preference turning off transitions and repeating motion loops.
    pub reduce_motion: bool,
    /// Initial system colour scheme (defaults to [`ColorScheme::Unknown`]).
    pub color_scheme: ColorScheme,
    /// When `true`, `ColorSchemeChanged` updates the host's built-in [`Theme`] and background.
    pub follow_system_theme: bool,
    /// Hears what is copied and selected, for the system's clipboard.
    pub copies: Option<Arc<dyn CopySink>>,
    /// Where decoded pictures lie. Give the same one to whoever paints ([`crate::CpuRasterizer::with_pictures`]).
    pub pictures: crate::pictures::PictureStore,
    pub(crate) test_probe: Option<TestHostProbe>,
}

impl Default for MycenaConfig {
    fn default() -> Self {
        let theme = Theme::default();
        Self {
            root_key: DEFAULT_ROOT_KEY.to_owned(),
            viewport_w: 1280.0,
            viewport_h: 800.0,
            scale_factor: 1.0,
            bg: theme.bg,
            theme,
            breakpoints: ViewportBreakpoints::default(),
            foreign_link_strings: ForeignLinkStrings::default(),
            embedded_chrome: EmbeddedSlotChrome::default(),
            measurer: Arc::new(FixedFallbackMeasurer),
            untrusted_bounds: ViewBounds::untrusted(),
            actions: ActionRegistry::new().into_shared(),
            on_display_list: None,
            root_view: None,
            clock: None,
            reduce_motion: false,
            color_scheme: ColorScheme::Unknown,
            follow_system_theme: false,
            copies: None,
            pictures: crate::pictures::PictureStore::default(),
            test_probe: None,
        }
    }
}

impl MycenaConfig {
    pub fn headless(width: f32, height: f32) -> Self {
        Self {
            viewport_w: width,
            viewport_h: height,
            ..Self::default()
        }
    }

    pub fn with_theme(mut self, theme: Theme) -> Self {
        self.bg = theme.bg;
        self.theme = theme;
        self.follow_system_theme = false;
        self
    }

    pub fn with_follow_system_theme(mut self, follow: bool) -> Self {
        self.follow_system_theme = follow;
        self
    }

    pub fn with_breakpoints(mut self, breakpoints: ViewportBreakpoints) -> Self {
        self.breakpoints = breakpoints;
        self
    }

    pub fn with_foreign_link_strings(mut self, foreign_link_strings: ForeignLinkStrings) -> Self {
        self.foreign_link_strings = foreign_link_strings;
        self
    }

    pub fn with_embedded_chrome(mut self, embedded_chrome: EmbeddedSlotChrome) -> Self {
        self.embedded_chrome = embedded_chrome;
        self
    }

    pub fn with_measurer(mut self, measurer: Arc<dyn TextMeasurer + Send + Sync>) -> Self {
        self.measurer = measurer;
        self
    }

    pub fn with_actions(mut self, actions: ActionRegistryHandle) -> Self {
        self.actions = actions;
        self
    }

    pub fn with_copies(mut self, copies: Arc<dyn CopySink>) -> Self {
        self.copies = Some(copies);
        self
    }

    pub fn with_pictures(mut self, pictures: crate::pictures::PictureStore) -> Self {
        self.pictures = pictures;
        self
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn with_test_probe(mut self, probe: TestHostProbe) -> Self {
        self.test_probe = Some(probe);
        self
    }

    pub fn with_bg(mut self, bg: Color) -> Self {
        self.bg = bg;
        self
    }

    pub fn with_scale_factor(mut self, scale_factor: f32) -> Self {
        self.scale_factor = scale_factor;
        self
    }

    pub fn with_on_display_list(mut self, cb: DisplayListCallback) -> Self {
        self.on_display_list = Some(cb);
        self
    }

    pub fn with_root_key(mut self, root_key: impl Into<String>) -> Self {
        self.root_key = root_key.into();
        self
    }

    pub fn with_root_view(mut self, root_view: Read<View>) -> Self {
        self.root_view = Some(root_view);
        self
    }

    pub fn with_clock(mut self, clock: Arc<dyn HostClock>) -> Self {
        self.clock = Some(clock);
        self
    }

    pub fn with_reduce_motion(mut self, reduce_motion: bool) -> Self {
        self.reduce_motion = reduce_motion;
        self
    }

    pub fn with_color_scheme(mut self, color_scheme: ColorScheme) -> Self {
        self.color_scheme = color_scheme;
        self
    }
}

/// Pure, deterministically steppable Mycena host state machine.
///
/// Directly callable in unit tests and wired inside [`MycenaPlugin`]'s single serialized handler group.
pub struct MycenaHost {
    root_key: String,
    window_size: WindowSize,
    color_scheme: ColorScheme,
    follow_system_theme: bool,
    pub(super) theme: Theme,
    bg: Color,
    breakpoints: ViewportBreakpoints,
    pub(super) foreign_link_strings: ForeignLinkStrings,
    embedded_chrome: EmbeddedSlotChrome,
    measurer: Arc<dyn TextMeasurer + Send + Sync>,
    untrusted_bounds: ViewBounds,
    actions: ActionRegistryHandle,
    copies: Option<Arc<dyn CopySink>>,
    pub(super) test_probe: Option<TestHostProbe>,
    /// What was last said to be selected.
    selected: String,
    on_display_list: Option<DisplayListCallback>,
    clock: Arc<dyn HostClock>,

    root_view: ViewNode,
    child_views: BTreeMap<String, Arc<ViewNode>>,
    child_view_revs: BTreeMap<String, u64>,
    next_child_rev: u64,
    child_has_input: BTreeMap<String, bool>,
    child_cacheable: BTreeMap<String, bool>,
    interactive_epoch: u64,
    lowered_child_cache: RefCell<BTreeMap<String, CachedLoweredChild>>,
    vlist_measure_cache: RefCell<VirtualListMeasureCache>,
    last_virtual_items_measured: u64,

    frame_seq: u64,
    input_seq: u64,
    input_ts_ns: u64,
    pointer_pos: (f32, f32),
    /// The last press with the secondary button that opened a menu: whose, and where.
    context_at: Option<(String, (f32, f32))>,
    pointer_inside: bool,
    scrollbar_drag: Option<ScrollbarDrag>,

    // ---- Single-source-of-truth hover, press, and focus-chain state
    last_tracked_nodes: Vec<TrackedNodeRect>,
    /// All tracked elements of the last layout, also those that are scrolled out of sight.
    last_tracked_metas: Vec<TrackedNodeMeta>,
    hover: HoverState,
    press: PressState,
    focus_since: BTreeMap<String, u64>,
    group_focus_since: BTreeMap<pointer::GroupKey, u64>,
    scroll_cond_since: BTreeMap<(String, bool, u32), u64>,
    last_copy_targets: BTreeMap<String, String>,
    copied: BTreeMap<String, pointer::Copied>,
    fragments: Fragments,
    pending_deadlines: Vec<PendingDeadline>,

    // ---- Overlays
    active_overlays: Vec<ActiveOverlayInfo>,
    overlay_focus_stack: Vec<(String, Option<String>)>,
    reconciling_overlay_focus: bool,

    // ---- Tooltip
    last_input_was_keyboard: bool,
    dismissed_tooltip_anchors: BTreeSet<String>,

    // ---- Drag
    last_drags: Vec<DragRect>,
    active_drag: Option<ActiveDrag>,

    // ---- Selecting text
    last_selectable_blocks: Vec<SelectableBlock>,
    last_virtual_row_keys: BTreeMap<(String, u64), Option<String>>,
    text_selection: Option<TextSelection>,
    selecting_text: bool,
    last_select_click: Option<(u64, f32, f32, u8)>,
    virtual_row_index_keys: BTreeMap<(String, u64), String>,
    virtual_row_cache: BTreeMap<(String, String), Vec<String>>,
    virtual_row_cache_order: VecDeque<(String, String)>,
    last_copy_result: Option<CopyResult>,

    // ---- Links
    last_links: Vec<LinkRect>,
    pending_foreign_link: Option<PendingForeignLink>,

    // ---- Motion
    reduce_motion: bool,
    window_visible: bool,
    transition_targets: BTreeMap<(String, TransitionProperty), TransitionVal>,
    active_transitions: BTreeMap<(String, TransitionProperty), ActiveTransition>,

    focus: FocusState,
    input_buffers: BTreeMap<String, InputBuffer>,
    clipboard: String,
    scrolls: BTreeMap<String, InternalScroll>,
    pending_dispatches: VecDeque<PendingDispatch>,
    /// Gets the focus when it comes on screen.
    wanted_focus: Option<FocusCmd>,
    /// The element that had the keyboard until a newer view was without it, and nothing has it since.
    focus_went_with: Option<String>,
    text_styles: TextStyles,
    /// Who gets every key, and whether it was on screen with the last layout.
    keys_taken: Option<(TakeKeys, bool)>,

    // ---- Host state (icons, image sizes, 2D scroll boxes)
    host_icons: BTreeMap<String, IconShape>,
    image_sizes: BTreeMap<String, (u32, u32)>,
    scroll_xy: BTreeMap<String, (f32, f32)>,
    /// The fields as they stand on screen, and how far each is scrolled.
    fields: Vec<PlacedField>,
    field_scrolls: BTreeMap<String, FieldScroll>,
    field_press: Option<FieldPress>,
    last_scroll_boxes: BTreeMap<String, ScrollBoxLayoutInfo>,
    /// Which overlay a scroll box is in, if it is in one.
    scroll_box_overlay: BTreeMap<String, String>,
    /// A scroll box and the element that is to be seen in it, once both are on screen.
    wanted_in_view: Option<(String, String)>,
    /// A list and the key of its item that is to stand in its middle.
    wanted_in_middle: Option<(String, String)>,
    /// The same for one that is only to be seen.
    wanted_item: Option<(String, String)>,

    last_display_list: DisplayList,
    facts: MycenaFacts,
    host_views_rejected: u64,
    /// Report each kind of misplaced modifier once, even when a whole list uses it.
    reported_warnings: BTreeSet<(String, String)>,
    action_blocked_by_owner: BTreeMap<String, u64>,
    last_list_info: BTreeMap<String, VirtualListLayoutInfo>,
    last_inputs_meta: Vec<TextInputMeta>,
    /// On what the middle button went down.
    middle_press: Option<String>,
}

impl MycenaHost {
    pub fn new(config: MycenaConfig) -> Self {
        let vp_w = sanitize_px(config.viewport_w).round();
        let vp_h = sanitize_px(config.viewport_h).round();
        let scale = if config.scale_factor.is_finite() && config.scale_factor > 0.0 {
            config.scale_factor.clamp(0.25, 8.0)
        } else {
            1.0
        };
        let clock = config.clock.unwrap_or_else(|| ManualClock::new(0));
        let mut host = Self {
            root_key: config.root_key,
            window_size: WindowSize {
                width: vp_w,
                height: vp_h,
                scale_factor: scale,
            },
            color_scheme: config.color_scheme,
            follow_system_theme: config.follow_system_theme,
            theme: config.theme,
            bg: config.bg,
            breakpoints: config.breakpoints,
            foreign_link_strings: config.foreign_link_strings,
            embedded_chrome: config.embedded_chrome,
            measurer: config.measurer,
            untrusted_bounds: config.untrusted_bounds,
            actions: config.actions,
            on_display_list: config.on_display_list,
            copies: config.copies,
            test_probe: config.test_probe,
            selected: String::new(),
            clock,
            root_view: ViewNode::default(),
            child_views: BTreeMap::new(),
            child_view_revs: BTreeMap::new(),
            next_child_rev: 0,
            child_has_input: BTreeMap::new(),
            child_cacheable: BTreeMap::new(),
            interactive_epoch: 0,
            lowered_child_cache: RefCell::new(BTreeMap::new()),
            vlist_measure_cache: RefCell::new(VirtualListMeasureCache::new()),
            last_virtual_items_measured: 0,
            frame_seq: 0,
            input_seq: 0,
            input_ts_ns: 0,
            pointer_pos: (0.0, 0.0),
            context_at: None,
            pointer_inside: false,
            scrollbar_drag: None,
            last_tracked_nodes: Vec::new(),
            last_tracked_metas: Vec::new(),
            fragments: Fragments::default(),
            hover: HoverState::default(),
            press: PressState::default(),
            focus_since: BTreeMap::new(),
            group_focus_since: BTreeMap::new(),
            scroll_cond_since: BTreeMap::new(),
            last_copy_targets: BTreeMap::new(),
            copied: BTreeMap::new(),
            pending_deadlines: Vec::new(),
            active_overlays: Vec::new(),
            overlay_focus_stack: Vec::new(),
            reconciling_overlay_focus: false,
            last_input_was_keyboard: false,
            dismissed_tooltip_anchors: BTreeSet::new(),
            last_drags: Vec::new(),
            active_drag: None,
            last_selectable_blocks: Vec::new(),
            last_virtual_row_keys: BTreeMap::new(),
            text_selection: None,
            selecting_text: false,
            last_select_click: None,
            virtual_row_index_keys: BTreeMap::new(),
            virtual_row_cache: BTreeMap::new(),
            virtual_row_cache_order: VecDeque::new(),
            last_copy_result: None,
            last_links: Vec::new(),
            pending_foreign_link: None,
            reduce_motion: config.reduce_motion,
            window_visible: true,
            transition_targets: BTreeMap::new(),
            active_transitions: BTreeMap::new(),
            focus: FocusState::default(),
            input_buffers: BTreeMap::new(),
            clipboard: String::new(),
            scrolls: BTreeMap::new(),
            pending_dispatches: VecDeque::new(),
            wanted_focus: None,
            focus_went_with: None,
            text_styles: TextStyles::default(),
            keys_taken: None,
            host_icons: BTreeMap::new(),
            image_sizes: BTreeMap::new(),
            scroll_xy: BTreeMap::new(),
            fields: Vec::new(),
            field_scrolls: BTreeMap::new(),
            field_press: None,
            last_scroll_boxes: BTreeMap::new(),
            scroll_box_overlay: BTreeMap::new(),
            wanted_in_view: None,
            wanted_in_middle: None,
            wanted_item: None,
            last_display_list: DisplayList::default(),
            facts: MycenaFacts::default(),
            host_views_rejected: 0,
            reported_warnings: BTreeSet::new(),
            action_blocked_by_owner: BTreeMap::new(),
            last_list_info: BTreeMap::new(),
            last_inputs_meta: Vec::new(),
            middle_press: None,
        };
        let _ = host.relayout();
        host
    }

    pub fn display_list(&self) -> &DisplayList {
        &self.last_display_list
    }

    pub fn viewport_class(&self) -> ViewportClass {
        ViewportClass::from_width_with(self.window_size.width, self.breakpoints)
    }

    pub fn focus_state(&self) -> &FocusState {
        &self.focus
    }

    pub fn scroll_state(&self, scroll_id: &str) -> Option<&ScrollState> {
        self.scrolls.get(scroll_id).map(|s| &s.state)
    }

    pub fn scroll_states(&self) -> BTreeMap<String, ScrollState> {
        self.scrolls.iter().map(|(k, v)| (k.clone(), v.state.clone())).collect()
    }

    pub fn scroll_offset_px(&self, scroll_id: &str) -> Option<f32> {
        self.scrolls.get(scroll_id).map(|s| s.sub_row_offset_px)
    }

    pub fn window_size(&self) -> WindowSize {
        self.window_size
    }

    pub fn color_scheme(&self) -> ColorScheme {
        self.color_scheme
    }

    /// Number of `VirtualList` items actually measured (cache misses) on the most recent frame.
    pub fn last_virtual_items_measured(&self) -> u64 {
        self.last_virtual_items_measured
    }

    /// Invalidate cached `VirtualList` item heights after a font bundle or measurer change.
    pub fn bump_font_generation(&mut self) {
        self.vlist_measure_cache.borrow_mut().bump_font_generation();
        self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
    }

    /// Replace the active [`TextMeasurer`], bump the font generation so cached list item heights
    /// re-measure cleanly, and relayout.
    pub fn set_measurer(&mut self, measurer: Arc<dyn TextMeasurer + Send + Sync>) -> &DisplayList {
        self.measurer = measurer;
        self.bump_font_generation();
        self.relayout()
    }

    pub fn set_host_icons(&mut self, icons: BTreeMap<String, IconShape>) {
        self.host_icons = icons;
    }

    pub fn register_host_icon(&mut self, name: impl Into<String>, shape: IconShape) {
        self.host_icons.insert(name.into(), shape);
    }

    pub fn register_image_size(&mut self, image_id: impl Into<String>, width: u32, height: u32) {
        if self.image_sizes.insert(image_id.into(), (width, height)) != Some((width, height)) {
            self.vlist_measure_cache.borrow_mut().clear();
        }
    }

    /// Another picture, or none, is shown under this key. Returns whether there is a new frame.
    pub(crate) fn picture_changed(&mut self, key: &str, size: Option<(u32, u32)>) -> bool {
        let before = self.image_sizes.get(key).copied();
        match size {
            Some((width, height)) => self.register_image_size(key, width, height),
            None => self.remove_image_size(key),
        }
        // Without a size it was nowhere in the list; with the same size only its pixels are others.
        let shows =
            |c: &crate::proto::DrawCmd| matches!(c, crate::proto::DrawCmd::Image { image_id, .. } if image_id == key);
        if before == size && !self.last_display_list.cmds.iter().any(shows) {
            return false;
        }
        self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
        let _ = self.relayout();
        true
    }

    pub fn remove_image_size(&mut self, image_id: &str) {
        if self.image_sizes.remove(image_id).is_some() {
            self.vlist_measure_cache.borrow_mut().clear();
        }
    }

    pub fn scroll_box_offset(&self, scroll_id: &str) -> (f32, f32) {
        self.scroll_xy.get(scroll_id).copied().unwrap_or((0.0, 0.0))
    }

    pub fn set_scroll_box_offset(&mut self, scroll_id: impl Into<String>, x: f32, y: f32) {
        let id = scroll_id.into();
        let (cx, cy) = match self.last_scroll_boxes.get(&id) {
            Some(info) => (
                sanitize_px(x).min(info.max_scroll_x),
                sanitize_px(y).min(info.max_scroll_y),
            ),
            None => (sanitize_px(x), sanitize_px(y)),
        };
        self.scroll_xy.insert(id, (cx, cy));
        self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
    }

    pub fn scroll_boxes(&self) -> &BTreeMap<String, ScrollBoxLayoutInfo> {
        &self.last_scroll_boxes
    }

    pub(super) fn scroll_distance_from_end(&self, scoped_scroll_id: &str) -> f32 {
        if let Some(scroll) = self.scrolls.get(scoped_scroll_id) {
            if scroll.state.stick_to_bottom && self.last_list_info.get(scoped_scroll_id).is_none_or(|i| i.follows_end) {
                return 0.0;
            }
            let max_slice = (scroll.last_slice_h - scroll.last_viewport_h).max(0.0);
            let dist_in_slice = (max_slice - scroll.sub_row_offset_px).max(0.0);
            let tail_px = self
                .last_list_info
                .get(scoped_scroll_id)
                .map(|info| {
                    let slice_end = info.first_item_index.saturating_add(info.item_keys.len() as u64);
                    let tail_items = info.total_items.saturating_sub(slice_end);
                    (tail_items as f64) * f64::from(info.avg_stride_px.max(1.0))
                })
                .unwrap_or(0.0);
            return (f64::from(dist_in_slice) + tail_px) as f32;
        }
        if let Some(info) = self.last_scroll_boxes.get(scoped_scroll_id) {
            let (_, sy) = self.scroll_xy.get(scoped_scroll_id).copied().unwrap_or((0.0, 0.0));
            return (info.max_scroll_y - sy).max(0.0);
        }
        0.0
    }

    pub(super) fn scroll_distance_from_start(&self, scoped_scroll_id: &str) -> f32 {
        if let Some(scroll) = self.scrolls.get(scoped_scroll_id) {
            let head_px = self
                .last_list_info
                .get(scoped_scroll_id)
                .map(|info| (info.first_item_index as f64) * f64::from(info.avg_stride_px.max(1.0)))
                .unwrap_or(0.0);
            return (head_px + f64::from(scroll.sub_row_offset_px.max(0.0))) as f32;
        }
        if self.last_scroll_boxes.contains_key(scoped_scroll_id) {
            let (_, sy) = self.scroll_xy.get(scoped_scroll_id).copied().unwrap_or((0.0, 0.0));
            return sy.max(0.0);
        }
        0.0
    }

    pub(super) fn eval_scroll_state(&self, scoped_scroll_id: &str, from_end: bool, min_px: u32) -> bool {
        let dist = if from_end {
            self.scroll_distance_from_end(scoped_scroll_id)
        } else {
            self.scroll_distance_from_start(scoped_scroll_id)
        };
        dist > (min_px as f32).max(0.5)
    }

    fn sync_scroll_state_checks(&mut self, checks: &[(String, bool, u32, bool)], now_ms: u64) -> bool {
        let mut shifted = false;
        let mut seen = BTreeSet::new();
        for (sid, from_end, min_px, was_active) in checks {
            let key = (sid.clone(), *from_end, *min_px);
            seen.insert(key.clone());
            let now_active = self.eval_scroll_state(sid, *from_end, *min_px);
            if now_active {
                self.scroll_cond_since.entry(key).or_insert(now_ms);
            } else {
                self.scroll_cond_since.remove(&key);
            }
            if now_active != *was_active {
                shifted = true;
            }
        }
        self.scroll_cond_since.retain(|k, _| seen.contains(k));
        shifted
    }

    pub fn facts(&self) -> &MycenaFacts {
        &self.facts
    }

    pub fn has_pending_dispatches(&self) -> bool {
        !self.pending_dispatches.is_empty()
    }

    pub fn pending_dispatch_count(&self) -> usize {
        self.pending_dispatches.len()
    }

    /// Something was copied here.
    pub fn copy(&mut self, text: String) {
        if let Some(to) = &self.copies
            && std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| to.copied(&text))).is_err()
        {
            funga_stroma::log("mycena: copy sink panicked in copied()");
        }
        self.clipboard = text;
    }

    /// After a press: what is selected now, for a paste with the middle button.
    fn tell_selected(&mut self) {
        let Some(to) = &self.copies else { return };
        let now = match &self.text_selection {
            Some(sel) if !sel.is_empty() => {
                crate::selection::extract_selected_text_with_keyed_cache(
                    sel,
                    &self.last_selectable_blocks,
                    &self.virtual_row_index_keys,
                    &self.virtual_row_cache,
                )
                .text
            }
            _ => self.selected_in_field().unwrap_or_default(),
        };
        // That nothing is selected any more takes nothing away.
        if !now.is_empty() && now != self.selected {
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| to.selected(&now))).is_err() {
                funga_stroma::log("mycena: copy sink panicked in selected()");
            }
            self.selected = now;
        }
    }

    pub fn clipboard(&self) -> &str {
        &self.clipboard
    }

    pub(super) fn activate_copy_target(&mut self, hit_id: &str) -> bool {
        let Some(raw_text) = self.last_copy_targets.get(hit_id).cloned() else {
            return false;
        };
        let clipped = crate::selection::truncate_grapheme_bytes(&raw_text, MAX_PASTE_BYTES);
        self.copy(clipped.to_owned());
        let now_ms = self.clock.now_ms();
        let until = now_ms.saturating_add(COPIED_STATE_DURATION_MS);
        self.note_copied(hit_id, until);
        true
    }

    pub fn input_value(&self, id: &str) -> Option<&str> {
        self.input_buffers.get(id).map(|b| b.value.as_str())
    }

    pub fn is_composing(&self, id: &str) -> bool {
        self.input_buffers.get(id).is_some_and(|b| b.is_composing)
    }

    /// Current reading of the host's monotonic millisecond clock.
    pub fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    /// Whether the host `"reduce motion"` setting is currently active.
    pub fn reduce_motion(&self) -> bool {
        self.reduce_motion
    }

    /// Toggle `"reduce motion"` at runtime; turning it on cancels active transitions and stops
    /// all motion timers immediately.
    pub fn set_reduce_motion(&mut self, reduce: bool) -> &DisplayList {
        self.reduce_motion = reduce;
        if reduce {
            self.active_transitions.clear();
        }
        self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
        self.relayout()
    }

    /// Whether the host window is currently visible (hidden windows pause all motion wakeups).
    pub fn window_visible(&self) -> bool {
        self.window_visible
    }

    /// Update window visibility; hiding stops all motion timers and redraws until shown again.
    pub fn set_window_visible(&mut self, visible: bool) -> &DisplayList {
        self.window_visible = visible;
        self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
        self.relayout()
    }

    /// Milliseconds until the next scheduled state delay, tooltip, or motion step, or `None` when
    /// idle (nothing moving and no delayed state pending) or when the window is hidden.
    pub fn next_wake_ms(&self) -> Option<u64> {
        if !self.window_visible {
            return None;
        }
        let now = self.clock.now_ms();
        let earliest = self
            .pending_deadlines
            .iter()
            .map(|d| d.at_ms)
            .chain(self.field_press.as_ref().and_then(|p| p.scroll_at))
            .min()?;
        Some(earliest.saturating_sub(now).max(1))
    }

    /// Advance host timers against the host's clock. Returns `true` and redraws only if a timer
    /// expired or motion advanced; returns `false` with zero layout work and zero frames when idle
    /// or hidden.
    pub fn tick(&mut self) -> bool {
        if !self.window_visible {
            return false;
        }
        let now = self.clock.now_ms();
        if self.tick_field(now) {
            let _ = self.relayout();
            return true;
        }
        if !self.pending_deadlines.iter().any(|d| d.at_ms <= now) {
            return false;
        }
        self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
        let _ = self.relayout();
        true
    }

    /// Explicitly focus or blur an element by ID (useful for keyboard navigation and tests).
    pub fn set_focus(&mut self, id: Option<String>) -> &DisplayList {
        self.set_focused_id(id);
        self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
        self.relayout()
    }

    /// Focus an element now, or when it comes on screen; behind an open menu or dialog, when that has closed. A press in
    /// between puts the wish aside.
    pub fn want_focus(&mut self, wish: FocusCmd) -> &DisplayList {
        self.wanted_focus = Some(wish);
        self.relayout()
    }

    /// Bring an element into view in its scroll box, now or when both are on screen.
    pub fn show_in(&mut self, scroll_id: String, id: String) -> &DisplayList {
        self.wanted_in_view = Some((scroll_id, id));
        self.relayout()
    }

    /// Bring an item of a virtual list to its middle, now or when it is in the slice that is there.
    pub fn middle_of(&mut self, scroll_id: String, key: String) -> &DisplayList {
        self.wanted_in_middle = Some((scroll_id, key));
        self.relayout()
    }

    /// Bring an item of a virtual list into view, moving as little as it takes, now or when it is in the slice that is there.
    pub fn show_item(&mut self, scroll_id: String, key: String) -> &DisplayList {
        self.wanted_item = Some((scroll_id, key));
        self.relayout()
    }

    /// Whether a scroll box moved for it.
    fn bring_into_view(&mut self, sem_geo: &BTreeMap<String, (Rect, u32)>) -> bool {
        let Some((scroll_id, id)) = &self.wanted_in_view else {
            return false;
        };
        let (Some(info), Some((rect, _))) = (self.last_scroll_boxes.get(scroll_id), sem_geo.get(id)) else {
            return false;
        };
        let view = info.viewport_rect;
        let by = if rect.y < view.y || rect.h > view.h {
            rect.y - view.y
        } else {
            (rect.bottom() - view.bottom()).max(0.0)
        };
        let at = self.scroll_xy.entry(scroll_id.clone()).or_insert((0.0, 0.0));
        let to = (at.1 + by).clamp(0.0, info.max_scroll_y);
        let moved = (to - at.1).abs() > 1e-3;
        at.1 = to;
        self.wanted_in_view = None;
        moved
    }

    /// Whether the wished-for element is here now and something changed by it.
    fn grant_focus(&mut self, hit_boxes: &[crate::proto::HitBox], overlays: &[overlays::ActiveOverlayInfo]) -> bool {
        // The focus would be taken back from what lies behind it.
        let trap = overlays.iter().rev().find(|o| o.trap_focus);
        let is_behind = |id: &String| trap.is_some_and(|o| !o.focusable_ids.contains(id));
        let Some(FocusCmd { id, select_text }) = self
            .wanted_focus
            .take_if(|w| !is_behind(&w.id) && hit_boxes.iter().any(|h| h.id == w.id && !h.disabled))
        else {
            return false;
        };
        let moved = self.focus.focused_id.as_ref() != Some(&id);
        let mut selected = false;
        if select_text && let Some(buf) = self.input_buffers.get_mut(&id) {
            buf.selection_anchor_byte = Some(0);
            buf.caret_byte = buf.value.len();
            selected = true;
        }
        self.set_focused_id(Some(id));
        if selected {
            self.sync_focus_snapshot(true);
        }
        moved || selected
    }

    /// Single writer for `focus.focused_id` and its derived caret/selection snapshot + focus chain.
    pub(super) fn set_focused_id(&mut self, id: Option<String>) {
        self.focus_went_with = None;
        if self.focus.focused_id != id {
            self.clear_composing_on_focused();
            self.focus.focused_id = id;
            // Whoever moves the focus: a fragment lowered before may look different now.
            self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
            self.sync_focus_snapshot(true);
            self.sync_focus_chain();
        }
    }

    /// Derive `focus.hovered_id`, `focus.caret_byte`, and `focus.selection_anchor_byte` from their
    /// single sources of truth (`self.hover.hit_id` and `self.input_buffers[focused_id]`), bumping
    /// `focus.revision` once whenever any snapshot field changes (or when `force_bump` is true).
    pub(super) fn sync_focus_snapshot(&mut self, force_bump: bool) {
        let next_hovered = self.hover.hit_id.clone();
        let (next_caret, next_anchor, composing) = match self
            .focus
            .focused_id
            .as_deref()
            .and_then(|fid| self.input_buffers.get(fid))
        {
            Some(buf) => (buf.caret_byte, buf.selection_anchor_byte, buf.is_composing),
            None => (0, None, false),
        };
        let changed = force_bump
            || self.focus.hovered_id != next_hovered
            || self.focus.caret_byte != next_caret
            || self.focus.selection_anchor_byte != next_anchor
            || self.focus.composing != composing;
        self.focus.hovered_id = next_hovered;
        self.focus.caret_byte = next_caret;
        self.focus.selection_anchor_byte = next_anchor;
        self.focus.composing = composing;
        if changed {
            self.focus.revision = self.focus.revision.saturating_add(1);
        }
    }

    /// Number of currently open floating overlays.
    pub fn active_overlay_count(&self) -> usize {
        self.active_overlays.len()
    }

    /// Placed box and actual side used for an open overlay by ID.
    pub fn overlay_placement(&self, overlay_id: &str) -> Option<(Rect, OverlaySide)> {
        self.active_overlays
            .iter()
            .find(|ov| ov.overlay_id == overlay_id)
            .map(|ov| (ov.rect, ov.side_used))
    }

    /// Validate an incoming trusted view iteratively against `HOST_MAX_DEPTH` before storing it.
    /// Views deeper than `HOST_MAX_DEPTH` are refused cleanly with a log line and counted under
    /// `facts.owners["host"].views_rejected` instead of risking a stack overflow.
    fn accept_trusted_view(&mut self, key: &str, view: View) -> Option<ViewNode> {
        let depth = view_node_depth(&view.root);
        if depth > HOST_MAX_DEPTH {
            self.host_views_rejected = self.host_views_rejected.saturating_add(1);
            let entry = self
                .facts
                .owners
                .entry("host".to_owned())
                .or_insert_with(|| OwnerFacts::new("host"));
            entry.views_rejected = self.host_views_rejected;
            eprintln!(
                "funga-mycena: refused view `{key}` with depth {depth} exceeding HOST_MAX_DEPTH ({HOST_MAX_DEPTH})"
            );
            return None;
        }
        if cfg!(debug_assertions) || self.test_probe.is_some() {
            for warning in view.validate() {
                if self
                    .reported_warnings
                    .insert((warning.element.clone(), warning.modifier.clone()))
                {
                    eprintln!(
                        "mycena: view `{key}`, {}: {} {}",
                        warning.element, warning.modifier, warning.message
                    );
                }
            }
        }
        Some(view.root)
    }

    /// Stage a fragment view (or root view when `key == root_key`) without running `relayout()`.
    /// Returns `true` if accepted, `false` if rejected for exceeding `HOST_MAX_DEPTH`.
    pub(super) fn stage_view(&mut self, key: &str, view: View) -> bool {
        let Some(mut root) = self.accept_trusted_view(key, view) else {
            return false;
        };
        self.fragments.shown(key);
        if key == self.root_key {
            self.root_view = root;
        } else {
            if let Some(scope) = self.fragment_scope(key) {
                scope_view_node(&scope, &mut root);
            }
            let (has_input, cacheable) = inspect_child(&root, |_| {});
            self.next_child_rev = self.next_child_rev.wrapping_add(1);
            let rev = self.next_child_rev;
            let k = key.to_owned();
            self.child_views.insert(k.clone(), Arc::new(root));
            self.child_view_revs.insert(k.clone(), rev);
            self.child_has_input.insert(k.clone(), has_input);
            self.child_cacheable.insert(k.clone(), cacheable);
            self.lowered_child_cache.borrow_mut().remove(&k);
        }
        true
    }

    pub(super) fn fragment_scope(&self, key: &str) -> Option<String> {
        let rest = key.strip_prefix(&self.root_key)?.strip_prefix('/')?;
        if rest.is_empty() { None } else { Some(rest.to_owned()) }
    }

    pub(super) fn has_changed_mounts(&self) -> bool {
        self.actions.mounts().is_waiting()
    }

    pub(super) fn take_changed_mounts(&self) -> Vec<mounts::Change> {
        self.actions
            .mounts()
            .take(mounts::Mounts::take_changes)
            .unwrap_or_default()
    }

    /// Stage removal of many fragment views at once without O(K*N) rescans.
    pub(super) fn stage_remove_views(&mut self, keys: &[String]) {
        if keys.is_empty() {
            return;
        }
        let root_removed = keys.iter().any(|k| k == &self.root_key);
        if root_removed {
            self.root_view = ViewNode::default();
        }
        let mut to_remove: BTreeSet<String> = BTreeSet::new();
        let mut scope_prefixes: Vec<String> = Vec::new();
        for key in keys {
            if key == &self.root_key || self.child_views.contains_key(key) {
                to_remove.insert(key.clone());
            }
            let child_prefix = format!("{key}/");
            for (k, _) in self.child_views.range(child_prefix.clone()..) {
                if k.starts_with(&child_prefix) {
                    to_remove.insert(k.clone());
                } else {
                    break;
                }
            }
            if let Some(scope) = self.fragment_scope(key) {
                scope_prefixes.push(format!("{scope}/"));
            }
        }
        let mut names = BTreeSet::new();
        let mut removed_selection = root_removed;
        {
            let mut cache = self.lowered_child_cache.borrow_mut();
            for k in &to_remove {
                if let Some(view) = self.child_views.remove(k)
                    && !root_removed
                {
                    // A fragment outside the component tree has no scope prefix. Its local names
                    // are the names the host knows. Embedded views have their own prefix too.
                    let unscoped = self.fragment_scope(k).is_none();
                    inspect_child(&view, |node| {
                        match node {
                            ViewNode::PluginSlot { plugin_id, .. } => {
                                scope_prefixes
                                    .push(format!("plugin:{}:", crate::proto::sanitize_identifier(plugin_id)));
                            }
                            ViewNode::Selectable { .. } => removed_selection = true,
                            _ => {}
                        }
                        if unscoped {
                            if let Some(id) = place::own_id(node) {
                                names.insert(id.to_owned());
                            }
                            match node {
                                ViewNode::ScrollBox { scroll_id, .. } | ViewNode::VirtualList { scroll_id, .. } => {
                                    names.insert(scroll_id.clone());
                                }
                                ViewNode::Overlay { spec, .. } => names.extend(spec.id.iter().cloned()),
                                _ => {}
                            }
                        }
                    });
                }
                self.child_view_revs.remove(k);
                self.child_has_input.remove(k);
                self.child_cacheable.remove(k);
                cache.remove(k);
            }
        }
        let numbers = self.fragments.remove(|k| to_remove.contains(k));
        if removed_selection {
            // Document selections use reading order, which can change on removal.
            self.clear_selection();
        }
        scope_prefixes.sort();
        let mut minimal_prefixes: Vec<String> = Vec::with_capacity(scope_prefixes.len());
        for p in scope_prefixes {
            if minimal_prefixes.last().is_some_and(|prev| p.starts_with(prev.as_str())) {
                continue;
            }
            minimal_prefixes.push(p);
        }
        let in_any_scope = |id: &str| {
            if root_removed || names.contains(id) || fragment_of_id(id).is_some_and(|n| numbers.contains(&n)) {
                return true;
            }
            let idx = minimal_prefixes.partition_point(|p| p.as_str() <= id);
            idx > 0
                && minimal_prefixes
                    .get(idx - 1)
                    .is_some_and(|p| id.starts_with(p.as_str()))
        };
        self.forget_elements(in_any_scope);
    }

    /// All removals pass through here before a replacement can be laid out. Geometry and
    /// per-frame deadlines are rebuilt by layout. Only state used across frames needs pruning.
    fn forget_elements(&mut self, removed: impl Fn(&str) -> bool) {
        let in_scope = |id: &str| {
            removed(id)
                || id.strip_prefix(FIELD_SCROLL_PREFIX).is_some_and(&removed)
                || id.rsplit_once(":link:").is_some_and(|(parent, _)| removed(parent))
        };
        self.input_buffers.retain(|id, _| !in_scope(id));
        self.field_scrolls.retain(|id, _| !in_scope(id));
        self.field_press.take_if(|p| in_scope(&p.id));
        self.scrolls.retain(|id, _| !in_scope(id));
        self.scroll_xy.retain(|id, _| !in_scope(id));
        self.vlist_measure_cache.get_mut().forget(in_scope);
        self.scroll_cond_since.retain(|(id, _, _), _| !in_scope(id));
        self.scrollbar_drag.take_if(|drag| in_scope(&drag.scroll_id));
        self.active_transitions.retain(|(id, _), _| !in_scope(id));
        self.transition_targets.retain(|(id, _), _| !in_scope(id));
        self.context_at.take_if(|(id, _)| in_scope(id));
        self.pending_foreign_link.take_if(|link| in_scope(&link.id));
        self.keys_taken.take_if(|(wish, _)| in_scope(&wish.id));
        self.dismissed_tooltip_anchors.retain(|id| !in_scope(id));
        for (_, saved) in &mut self.overlay_focus_stack {
            saved.take_if(|id| in_scope(id));
        }
        if self.focus.focused_id.as_deref().is_some_and(&in_scope) {
            self.focus = FocusState::default();
        }
        self.wanted_focus.take_if(|f| in_scope(&f.id));
        self.focus_went_with.take_if(|id| in_scope(id));
        self.focus_since.retain(|id, _| !in_scope(id));
        self.group_focus_since.retain(|(_, id, _), _| !in_scope(id));
        self.forget_pointer_targets(in_scope);
        self.copied.retain(|id, _| !in_scope(id));
        self.active_drag.take_if(|d| in_scope(&d.track_id));
        self.middle_press.take_if(|id| in_scope(id));
        self.wanted_in_view.take_if(|(s, id)| in_scope(s) || in_scope(id));
        self.wanted_in_middle.take_if(|(s, _)| in_scope(s));
        self.wanted_item.take_if(|(s, _)| in_scope(s));
        self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
    }

    /// Stage removal of a fragment view without running `relayout()`.
    pub(super) fn stage_remove_view(&mut self, key: &str) {
        self.stage_remove_views(&[key.to_owned()]);
    }

    /// Replace a fragment view (or the root view when `key == root_key`) and relayout.
    pub fn set_view(&mut self, key: &str, view: View) -> &DisplayList {
        if !self.stage_view(key, view) {
            return &self.last_display_list;
        }
        let _ = self.drain_pending_dispatches();
        self.relayout()
    }

    /// Coalesce a batch of `(key, view)` updates (newest per key) into a single relayout.
    pub fn set_views_batch(&mut self, views: impl IntoIterator<Item = (String, View)>) -> &DisplayList {
        let mut latest = BTreeMap::new();
        for (k, v) in views {
            latest.insert(k, v);
        }
        if latest.is_empty() {
            return &self.last_display_list;
        }
        let mut any_accepted = false;
        for (k, v) in latest {
            any_accepted |= self.stage_view(&k, v);
        }
        if !any_accepted {
            return &self.last_display_list;
        }
        let _ = self.drain_pending_dispatches();
        self.relayout()
    }

    /// Replace the root view directly and relayout.
    pub fn set_root_view(&mut self, view: View) -> &DisplayList {
        let key = self.root_key.clone();
        if !self.stage_view(&key, view) {
            return &self.last_display_list;
        }
        let _ = self.drain_pending_dispatches();
        self.relayout()
    }

    /// Remove a fragment view (resets root to empty if `key == root_key`) and relayout.
    pub fn remove_view(&mut self, key: &str) -> &DisplayList {
        self.stage_remove_view(key);
        self.relayout()
    }

    /// Jump immediately to the bottom row of `scroll_id`, also re-engaging `stick_to_bottom`
    /// when the list is configured with `follows_end(true)`.
    pub fn jump_to_bottom(&mut self, scroll_id: &str) -> &DisplayList {
        if let Some(scroll) = self.scrolls.get_mut(scroll_id) {
            scroll.seeking_outside_slice = false;
            scroll.pending_jump_to_bottom = true;
            scroll.state.at_top = false;
            scroll.state.revision = scroll.state.revision.saturating_add(1);
        }
        self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
        self.relayout()
    }

    /// Disengage `stick_to_bottom` and jump immediately to the top of the current slice.
    pub fn jump_to_top(&mut self, scroll_id: &str) -> &DisplayList {
        if let Some(scroll) = self.scrolls.get_mut(scroll_id) {
            scroll.seeking_outside_slice = false;
            scroll.pending_jump_to_bottom = false;
            scroll.state.stick_to_bottom = false;
            scroll.state.anchor_key = None;
            scroll.state.anchor_index = 0;
            scroll.state.at_top = true;
            scroll.sub_row_offset_px = 0.0;
            scroll.anchor_viewport_offset_px = 0.0;
            scroll.visible_anchors.clear();
            scroll.state.revision = scroll.state.revision.saturating_add(1);
        }
        self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
        self.relayout()
    }

    /// Whether a pointer-captured drag gesture is currently active.
    pub fn has_active_drag(&self) -> bool {
        self.active_drag.as_ref().is_some_and(|d| d.started)
    }

    /// Current host-owned document/VirtualList text selection, if any.
    pub fn text_selection(&self) -> Option<&TextSelection> {
        self.text_selection.as_ref()
    }

    /// Result of the most recent `Ctrl/Cmd-C` document text selection copy (including truncation /
    /// missing virtual row reporting).
    pub fn last_copy_result(&self) -> Option<&CopyResult> {
        self.last_copy_result.as_ref()
    }

    /// Clear any active host-owned text selection.
    pub fn clear_selection(&mut self) {
        self.text_selection = None;
        self.selecting_text = false;
        self.clear_virtual_row_cache();
    }

    /// Destination address currently displayed in the host's foreign-link confirmation dialog.
    pub fn pending_foreign_link_target(&self) -> Option<&str> {
        self.pending_foreign_link.as_ref().map(|p| p.target.as_str())
    }

    /// Process a single [`InputEvent`] in strict arrival order and relayout when state changed.
    pub fn handle_input(&mut self, ev: InputEvent) -> &DisplayList {
        let needs_relayout = self.process_input_event(ev);
        if !needs_relayout {
            self.last_display_list.last_input_seq = self.input_seq;
            self.last_display_list.last_input_ts_ns = self.input_ts_ns;
            return &self.last_display_list;
        }
        self.relayout()
    }

    /// Process a frame batch of [`InputEvent`]s, coalescing consecutive `PointerMove` events to
    /// the newest position per frame, refreshing internal hit/scroll geometry whenever an earlier
    /// event changed it, and publishing the final frame once at the end.
    pub fn handle_input_batch(&mut self, events: &[InputEvent]) -> &DisplayList {
        let mut pending_move: Option<InputEvent> = None;
        let mut any_changed = false;
        let mut geometry_stale = false;
        for ev in events {
            if matches!(ev.kind, InputEventKind::PointerMove { .. }) {
                pending_move = Some(ev.clone());
                continue;
            }
            if let Some(mv) = pending_move.take() {
                if geometry_stale {
                    self.refresh_geometry();
                    geometry_stale = false;
                }
                let changed = self.process_input_event(mv);
                any_changed |= changed;
                if changed {
                    geometry_stale = true;
                }
            }
            if geometry_stale
                && matches!(
                    ev.kind,
                    InputEventKind::PointerDown { .. }
                        | InputEventKind::PointerUp { .. }
                        | InputEventKind::Wheel { .. }
                        | InputEventKind::PasteAt { .. }
                        | InputEventKind::KeyDown { .. }
                        | InputEventKind::PasteKey { .. }
                        | InputEventKind::PointerCancel
                        | InputEventKind::PointerLeave
                        | InputEventKind::FocusLost
                )
            {
                self.refresh_geometry();
                geometry_stale = false;
            }
            let changed = self.process_input_event(ev.clone());
            any_changed |= changed;
            if changed {
                geometry_stale = true;
            }
        }
        if let Some(mv) = pending_move.take() {
            if geometry_stale {
                self.refresh_geometry();
                geometry_stale = false;
            }
            let changed = self.process_input_event(mv);
            any_changed |= changed;
            if changed {
                geometry_stale = true;
            }
        }
        if !any_changed {
            self.last_display_list.last_input_seq = self.input_seq;
            self.last_display_list.last_input_ts_ns = self.input_ts_ns;
            return &self.last_display_list;
        }
        if geometry_stale {
            self.lay_out_inner(true)
        } else {
            self.frame_seq = self.frame_seq.saturating_add(1);
            self.last_display_list.frame_seq = self.frame_seq;
            self.last_display_list.last_input_seq = self.input_seq;
            self.last_display_list.last_input_ts_ns = self.input_ts_ns;
            self.facts.frames_laid_out = self.facts.frames_laid_out.saturating_add(1);
            if let Some(cb) = &self.on_display_list {
                cb(&self.last_display_list);
            }
            &self.last_display_list
        }
    }

    fn process_input_event(&mut self, ev: InputEvent) -> bool {
        let next_seq = if ev.seq > self.input_seq {
            ev.seq
        } else {
            self.input_seq.saturating_add(1)
        };
        self.input_seq = next_seq;
        self.input_ts_ns = ev.ts_ns.max(self.input_ts_ns);

        let drained = self.drain_pending_dispatches() > 0;

        if self.taken_key(&ev.kind) {
            return drained;
        }
        // Views know modifier keys through the bitmask carried on other key events.
        if let InputEventKind::KeyDown { key, .. } | InputEventKind::KeyUp { key, .. } = &ev.kind
            && wishes::modifier(key) != 0
        {
            return drained;
        }
        self.count_key_without_target(&ev.kind);
        let event_needs_relayout = match ev.kind {
            InputEventKind::PointerMove { x, y } => self.on_pointer_move(x, y),
            InputEventKind::PointerDown {
                x,
                y,
                button,
                modifiers,
            } => {
                self.wanted_focus = None;
                self.focus_went_with = None;
                if button == 0 {
                    self.on_pointer_down(x, y, modifiers);
                } else if button == 1 {
                    self.on_context_press(x, y);
                } else if button == 2 {
                    self.on_middle_press(x, y);
                }
                true
            }
            InputEventKind::PointerUp {
                x,
                y,
                button,
                modifiers,
            } => {
                if button == 0 {
                    self.on_pointer_up(x, y, modifiers);
                    self.tell_selected();
                } else if button == 2 {
                    self.on_middle_release(x, y);
                }
                true
            }
            InputEventKind::Wheel { x, y, delta_x, delta_y } => {
                self.on_wheel(x, y, delta_x, delta_y);
                true
            }
            InputEventKind::KeyDown {
                key,
                modifiers,
                repeat: _,
            } => {
                self.on_key_down(&key, modifiers);
                true
            }
            InputEventKind::KeyUp { .. } => true,
            InputEventKind::TextInsert { text } => {
                self.on_text_insert(&text);
                true
            }
            InputEventKind::CompositionUpdate { text } => {
                self.on_composition_update(&text);
                true
            }
            InputEventKind::CompositionEnd { text } => {
                self.on_composition_end(&text);
                true
            }
            InputEventKind::PasteKey {
                key, modifiers, text, ..
            } => {
                self.clipboard = text;
                self.on_key_down(&key, modifiers);
                true
            }
            InputEventKind::Paste { text } => {
                self.on_paste(&text);
                true
            }
            InputEventKind::Clipboard { text } => {
                self.clipboard = text;
                false
            }
            InputEventKind::PasteAt { x, y, text } => {
                if self.hit_test_topmost(x, y).is_some_and(|hit| hit.is_text_input) {
                    // The caret goes there first. It is no second click.
                    self.last_select_click = None;
                    self.on_pointer_down(x, y, 0);
                    self.on_pointer_up(x, y, 0);
                    self.last_select_click = None;
                    self.on_paste(&text);
                }
                true
            }
            InputEventKind::Resize {
                width,
                height,
                scale_factor,
            } => self.on_resize(width, height, scale_factor),
            InputEventKind::FocusLost => {
                self.on_focus_lost();
                true
            }
            InputEventKind::FocusGained => true,
            InputEventKind::PointerCancel => {
                self.on_pointer_cancel();
                true
            }
            InputEventKind::PasteImage {
                target_id,
                mime,
                bytes,
                width,
                height,
            } => {
                self.on_paste_image(target_id.as_deref(), &mime, bytes.into_vec(), width, height);
                true
            }
            InputEventKind::PointerLeave => {
                self.on_pointer_leave();
                true
            }
            InputEventKind::WindowVisibility { visible } => {
                self.window_visible = visible;
                true
            }
            InputEventKind::ColorSchemeChanged { scheme } => {
                if scheme == self.color_scheme {
                    false
                } else {
                    self.color_scheme = scheme;
                    if self.follow_system_theme {
                        let next = Theme::for_scheme(scheme);
                        self.theme = next;
                        self.bg = next.bg;
                    }
                    true
                }
            }
        };
        if event_needs_relayout {
            self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
        }
        drained || event_needs_relayout
    }

    /// What was typed for an element that had the keyboard and is no longer in the view does nothing. That is counted.
    fn count_key_without_target(&mut self, event: &InputEventKind) {
        let is_for_the_target = match event {
            InputEventKind::TextInsert { text }
            | InputEventKind::Paste { text }
            | InputEventKind::CompositionEnd { text } => !text.is_empty(),
            // Other keys that make a character bring it as text; those with a modifier are for anybody.
            InputEventKind::KeyDown { key, modifiers, .. } => {
                modifiers & (MOD_CTRL | MOD_META | MOD_ALT) == 0
                    && matches!(key.as_str(), "Enter" | "Backspace" | "Delete")
            }
            _ => false,
        };
        if is_for_the_target
            && self.focus.focused_id.is_none()
            && let Some(id) = &self.focus_went_with
        {
            let lost = &mut self.facts.keys_without_target;
            *lost = lost.saturating_add(1);
            if lost.is_power_of_two() {
                funga_stroma::log(&format!(
                    "mycena: `{id}` had the keyboard and is gone; {lost} keys found no target"
                ));
            }
        }
    }

    // ---- Relayout pipeline (named steps in one visible order)

    fn build_scroll_offset_map(&self) -> BTreeMap<String, f32> {
        self.scrolls
            .iter()
            .map(|(k, v)| (k.clone(), v.sub_row_offset_px))
            .collect()
    }

    fn commit_lowered_motion_state(&mut self, lowered: &mut Lowered) {
        self.transition_targets = std::mem::take(&mut lowered.next_tr_targets);
        self.active_transitions = std::mem::take(&mut lowered.next_tr_active);
        let raw_deadlines = std::mem::take(&mut lowered.pending_deadlines);
        // Drop motion-loop deadlines whose node was completely clipped out of view.
        self.pending_deadlines = raw_deadlines
            .into_iter()
            .filter(|d| {
                d.visible_node_id
                    .as_deref()
                    .is_none_or(|tid| self.tracked_by_id(tid).is_some())
            })
            .collect();
    }

    /// Where each virtual list stands, from the exact heights and places that the layout gave. Whether one is to be laid out
    /// again for it. The same for the lists of the main view and for those in an overlay.
    fn place_lists(
        &mut self,
        metrics: &[crate::proto::ScrollMetrics],
        lists: &BTreeMap<String, VirtualListLayoutInfo>,
        offsets: &mut BTreeMap<String, f32>,
    ) -> bool {
        let mut need_second_pass = false;
        for metric in metrics {
            let Some(info) = lists.get(&metric.scroll_id) else {
                continue;
            };
            let max_slice = (info.slice_height_px - metric.viewport_height).max(0.0);
            let scroll = self.scrolls.entry(metric.scroll_id.clone()).or_insert_with(|| {
                InternalScroll::new(
                    info.total_items,
                    info.first_item_index,
                    info.item_keys.first().cloned(),
                    info.follows_end,
                )
            });
            scroll.last_slice_h = info.slice_height_px;
            scroll.last_viewport_h = metric.viewport_height;
            scroll.state.total_items = info.total_items;

            let is_wanted =
                |(list, key): &mut (String, String)| *list == metric.scroll_id && info.item_keys.contains(key);
            // A list that has no height yet has no middle.
            if metric.viewport_height > 0.0
                && let Some((_, key)) = self.wanted_in_middle.take_if(is_wanted)
            {
                let at = info.item_keys.iter().position(|k| *k == key);
                let height = at.and_then(|at| info.item_heights.get(at)).copied().unwrap_or_default();
                scroll.seeking_outside_slice = false;
                scroll.pending_jump_to_bottom = false;
                scroll.state.stick_to_bottom = false;
                scroll.state.anchor_key = Some(key);
                scroll.state.at_top = false;
                scroll.anchor_viewport_offset_px = ((metric.viewport_height - height) / 2.0).round();
            }
            let shown = if metric.viewport_height > 0.0 {
                self.wanted_item.take_if(is_wanted)
            } else {
                None
            };
            if shown.is_some() {
                scroll.pending_jump_to_bottom = false;
                scroll.seeking_outside_slice = false;
                scroll.state.stick_to_bottom = false;
            }
            let target = if scroll.pending_jump_to_bottom {
                let covers_tail = info.first_item_index.saturating_add(info.item_keys.len() as u64) >= info.total_items;
                scroll.state.stick_to_bottom = info.follows_end;
                scroll.sub_row_offset_px = max_slice;
                scroll.wheeled = None;
                if covers_tail {
                    scroll.pending_jump_to_bottom = false;
                    scroll.seeking_outside_slice = false;
                    pointer::update_scroll_anchor_from_offset(scroll, info);
                } else {
                    scroll.seeking_outside_slice = true;
                    scroll.seek_slice_first_idx = info.first_item_index;
                    scroll.seek_slice_keys = info.item_keys.clone();
                    scroll.state.anchor_index = info.total_items.saturating_sub(1);
                    scroll.state.anchor_key = None;
                    scroll.state.at_top = false;
                    scroll.state.at_bottom = false;
                }
                max_slice
            } else if scroll.seeking_outside_slice {
                let slice_changed =
                    info.first_item_index != scroll.seek_slice_first_idx || info.item_keys != scroll.seek_slice_keys;
                if slice_changed && let Some(wanted) = scroll.wheeled_to(info) {
                    scroll.wheel_to(wanted, info);
                    scroll.sub_row_offset_px
                } else if slice_changed {
                    scroll.seeking_outside_slice = false;
                    let slice_end = info.first_item_index.saturating_add(info.item_keys.len() as u64);
                    if scroll.state.anchor_index >= info.first_item_index && scroll.state.anchor_index < slice_end {
                        let rel = scroll.state.anchor_index.saturating_sub(info.first_item_index) as usize;
                        item_y_in_slice(info, rel).clamp(0.0, max_slice)
                    } else {
                        scroll.sub_row_offset_px.clamp(0.0, max_slice)
                    }
                } else {
                    scroll.sub_row_offset_px.clamp(0.0, max_slice)
                }
            } else if scroll.state.stick_to_bottom && info.follows_end {
                max_slice
            } else if !info.follows_end && scroll.state.at_top && info.first_item_index == 0 {
                // Who reads the beginning sees what comes before it. A list that follows its end is a feed: there the
                // reader stays with the row, and what comes above it is older.
                scroll.state.anchor_key = info.item_keys.first().cloned();
                scroll.state.anchor_index = 0;
                scroll.anchor_viewport_offset_px = 0.0;
                0.0
            } else if let Some(anchor_key) = scroll.state.anchor_key.clone() {
                if let Some(new_pos) = info.item_keys.iter().position(|k| k == &anchor_key) {
                    let y_of_anchor = item_y_in_slice(info, new_pos);
                    scroll.state.anchor_index = info.first_item_index.saturating_add(new_pos as u64);
                    (y_of_anchor - scroll.anchor_viewport_offset_px).clamp(0.0, max_slice)
                } else if let Some((new_pos, key, vp_offset)) = scroll.visible_anchors.iter().find_map(|(k, vp_off)| {
                    info.item_keys
                        .iter()
                        .position(|cur| cur == k)
                        .map(|pos| (pos, k.clone(), *vp_off))
                }) {
                    let y_of_anchor = item_y_in_slice(info, new_pos);
                    scroll.state.anchor_key = Some(key);
                    scroll.state.anchor_index = info.first_item_index.saturating_add(new_pos as u64);
                    scroll.anchor_viewport_offset_px = vp_offset;
                    (y_of_anchor - vp_offset).clamp(0.0, max_slice)
                } else {
                    scroll.sub_row_offset_px.clamp(0.0, max_slice)
                }
            } else {
                scroll.sub_row_offset_px.clamp(0.0, max_slice)
            };
            let target = match shown.and_then(|(_, key)| info.item_keys.iter().position(|k| *k == key)) {
                Some(at) => {
                    let (top, height) = (
                        item_y_in_slice(info, at),
                        info.item_heights.get(at).copied().unwrap_or_default(),
                    );
                    let to = target
                        .max(top + height - metric.viewport_height)
                        .min(top)
                        .clamp(0.0, max_slice);
                    if (to - target).abs() > 1e-3 {
                        (scroll.seeking_outside_slice, scroll.state.stick_to_bottom) = (false, false);
                        scroll.sub_row_offset_px = to;
                        pointer::update_scroll_anchor_from_offset(scroll, info);
                    }
                    to
                }
                None => target,
            };

            let prev_passed = offsets.get(&metric.scroll_id).copied().unwrap_or(0.0);
            scroll.sub_row_offset_px = target;
            if (prev_passed - target).abs() > 0.5 {
                offsets.insert(metric.scroll_id.clone(), target);
                need_second_pass = true;
            }
        }
        need_second_pass
    }

    fn run_main_layout_with_scroll_reconcile(
        &mut self,
        lowered: &Lowered,
        caret: Option<&crate::layout::TextInputCaret>,
        offsets: &mut BTreeMap<String, f32>,
        publish: bool,
    ) -> LayoutOutput {
        if publish {
            self.frame_seq = self.frame_seq.saturating_add(1);
        }
        let lay_out = |host: &Self, offsets: &BTreeMap<String, f32>| {
            let extras = LayoutExtras {
                host_icons: Some(&host.host_icons),
                image_sizes: Some(&host.image_sizes),
                scroll_xy: Some(&host.scroll_xy),
                field_scrolls: Some(&host.field_scrolls),
                pre_decoded_plugins: Some(&lowered.pre_decoded_plugins),
                vlist_measure_cache: Some(&host.vlist_measure_cache),
                child_view_hashes: Some(&lowered.child_view_hashes),
                shared_child_views: Some(&lowered.shared_child_nodes),
                copy_target_ids: Some(&lowered.copy_target_ids),
                theme: Some(&host.theme),
                breakpoints: Some(host.breakpoints),
                embedded_chrome: Some(&host.embedded_chrome),
            };

            layout_with_extras(
                &LayoutInput {
                    root: &lowered.root_node,
                    viewport_w: host.window_size.width,
                    viewport_h: host.window_size.height,
                    scale_factor: host.window_size.scale_factor,
                    bg: host.bg,
                    frame_seq: host.frame_seq,
                    last_input_seq: host.input_seq,
                    last_input_ts_ns: host.input_ts_ns,
                    hovered_id: host.hover.hit_id.as_deref(),
                    focused_id: host.focus.focused_id.as_deref(),
                    caret,
                    scroll_offsets: offsets,
                    child_views: &lowered.child_nodes,
                    measurer: host.measurer.as_ref(),
                    untrusted_bounds: host.untrusted_bounds,
                },
                &extras,
            )
        };
        let mut out = lay_out(self, offsets);
        let mut total_virtual_measured = out.virtual_items_measured;
        if self.place_lists(&out.display_list.scroll_metrics, &out.virtual_lists, offsets) {
            out = lay_out(self, offsets);
            total_virtual_measured = total_virtual_measured.saturating_add(out.virtual_items_measured);
        }
        self.last_virtual_items_measured = total_virtual_measured;
        out
    }

    fn sync_layout_boxes_and_finalize_tracked(
        &mut self,
        lowered: &Lowered,
        out: &mut LayoutOutput,
    ) -> BTreeMap<String, (Rect, u32)> {
        self.window_size = out.window_size;
        self.fields = std::mem::take(&mut out.fields);
        self.last_scroll_boxes = out.scroll_boxes.clone();
        self.scroll_box_overlay.clear();
        for (sid, info) in &self.last_scroll_boxes {
            if let Some(pos) = self.scroll_xy.get_mut(sid) {
                pos.0 = pos.0.clamp(0.0, info.max_scroll_x);
                pos.1 = pos.1.clamp(0.0, info.max_scroll_y);
            }
        }
        self.last_list_info = out.virtual_lists.clone();
        self.finalize_tracked_nodes(
            &lowered.tracked_metas,
            &lowered.drag_metas,
            &lowered.selectable_metas,
            &lowered.link_metas,
            &out.text_runs,
            &out.subtree_text_runs,
            &mut out.display_list,
        )
    }

    fn append_foreign_link_overlay(
        &self,
        now_ms: u64,
        pending_overlays: &mut Vec<PendingOverlay>,
        pending_deadlines: &mut Vec<PendingDeadline>,
        sem_geo: &mut BTreeMap<String, (Rect, u32)>,
    ) {
        if let Some(pfl) = self.pending_foreign_link.clone() {
            let ready_at = pfl.opened_at_ms.saturating_add(FOREIGN_LINK_CONFIRM_DELAY_MS);
            let open_enabled = now_ms >= ready_at;
            if !open_enabled {
                pending_deadlines.push(PendingDeadline::full(ready_at));
            }
            sem_geo.insert(FOREIGN_LINK_ANCHOR_ID.to_owned(), (pfl.anchor_rect, u32::MAX / 2));
            pending_overlays.push(build_foreign_link_confirm_overlay(
                &pfl,
                open_enabled,
                &self.theme,
                &self.foreign_link_strings,
            ));
        }
    }

    fn reconcile_active_drag(&mut self, declared_drags: &[DragMeta]) {
        if let Some(active) = self.active_drag.as_ref() {
            let still_alive = declared_drags
                .iter()
                .any(|d| d.track_id == active.track_id && !d.disabled);
            if !still_alive {
                self.cancel_active_drag();
            }
        }
    }

    fn commit_layout(
        &mut self,
        mut out: LayoutOutput,
        plugin_decode_stats: &[(String, DecodeStats)],
        publish: bool,
    ) -> &DisplayList {
        self.field_scrolls = self.fields.iter().map(|f| (f.id.clone(), f.scroll)).collect();
        // Sync read_only flag onto FocusedInputRect and publish live caret_rect on FocusState.
        if let Some(fir) = out.display_list.focused_input_rect.as_mut() {
            if let Some(meta) = self.last_inputs_meta.iter().find(|m| m.id == fir.id) {
                fir.read_only = meta.read_only;
            }
            self.focus.caret_rect = Some(fir.caret_rect);
        } else {
            self.focus.caret_rect = None;
        }

        out.display_list.cursor = self.resolve_cursor(&out.display_list);

        self.update_scroll_states_from_metrics(&out.display_list.scroll_metrics);
        self.merge_facts(&out, plugin_decode_stats, publish);
        self.sync_focus_snapshot(false);
        self.last_display_list = out.display_list;
        self.settle_taken_keys();

        if publish && let Some(cb) = &self.on_display_list {
            cb(&self.last_display_list);
        }
        &self.last_display_list
    }

    /// Refresh hit boxes, scroll positions, focus, and hover without publishing a frame.
    fn refresh_geometry(&mut self) {
        let _ = self.lay_out_inner(false);
    }

    /// Re-run pure layout, update logical `ScrollState`s and `MycenaFacts`, and notify frame callback.
    pub fn relayout(&mut self) -> &DisplayList {
        self.lay_out_inner(true)
    }

    fn lay_out_inner(&mut self, publish: bool) -> &DisplayList {
        let (raw_root, raw_children) = self.sync_inputs();
        let now_ms = self.clock.now_ms();
        let prev_cp = self.copied.len();
        self.copied.retain(|_, c| c.until > now_ms);
        if self.copied.len() != prev_cp {
            self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
        }
        let mut lowered = self.lower_tree_for_layout(raw_root, raw_children, now_ms);

        let caret = self.build_caret();
        let mut offsets = self.build_scroll_offset_map();
        let mut out = self.run_main_layout_with_scroll_reconcile(&lowered, caret.as_ref(), &mut offsets, publish);
        let mut sem_geo = self.sync_layout_boxes_and_finalize_tracked(&lowered, &mut out);
        self.last_tracked_metas = std::mem::take(&mut lowered.tracked_metas);

        // Apply main-tree selection highlights and link underlines before painting overlays.
        self.apply_text_decorations_to_cmds(
            &self.last_selectable_blocks,
            &self.last_links,
            &mut out.text_runs,
            &mut out.subtree_cmd_ranges,
            &mut out.display_list.cmds,
        );

        self.append_foreign_link_overlay(
            now_ms,
            &mut lowered.pending_overlays,
            &mut lowered.pending_deadlines,
            &mut sem_geo,
        );
        let pending_overlays = std::mem::take(&mut lowered.pending_overlays);
        let mut declared_drags = std::mem::take(&mut lowered.drag_metas);
        let mut copy_targets = std::mem::take(&mut lowered.copy_targets);
        let new_overlays = self.layout_and_append_overlays(
            pending_overlays,
            &mut sem_geo,
            &lowered.child_nodes,
            &lowered.shared_child_nodes,
            &offsets,
            caret.as_ref(),
            now_ms,
            &mut lowered.next_tr_targets,
            &mut lowered.next_tr_active,
            &mut lowered.pending_deadlines,
            &mut declared_drags,
            &mut copy_targets,
            &mut lowered.plugin_decode_stats,
            &mut out.display_list,
        );
        self.last_copy_targets = copy_targets;
        self.commit_lowered_motion_state(&mut lowered);
        self.reconcile_active_drag(&declared_drags);

        let focus_shifted = self.reconcile_overlay_focus(&new_overlays, &out.display_list)
            | self.grant_focus(&out.display_list.hit_boxes, &new_overlays)
            | self.bring_into_view(&sem_geo);
        out.display_list.has_overlay = new_overlays.iter().any(|o| o.kind.takes_over());
        self.active_overlays = new_overlays;

        // Hover follows the new geometry, so that scrolling or a changed view under a resting pointer shows at
        // once. While something is dragged or selected it stays with its element.
        let hover_follows = self.pointer_inside
            && !self.selecting_text
            && self.scrollbar_drag.is_none()
            && self.active_drag.as_ref().is_none_or(|d| !d.started);
        let marks_shifted = self.mark_anew(hover_follows.then_some(self.pointer_pos), &out.display_list.hit_boxes);
        let scroll_state_shifted = self.sync_scroll_state_checks(&lowered.scroll_state_checks, now_ms);

        if (focus_shifted || marks_shifted || scroll_state_shifted) && !self.reconciling_overlay_focus {
            self.reconciling_overlay_focus = true;
            self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
            if publish {
                self.frame_seq = self.frame_seq.saturating_sub(1);
            }
            let _ = self.lay_out_inner(publish);
            self.reconciling_overlay_focus = false;
            return &self.last_display_list;
        }

        self.commit_layout(out, &lowered.plugin_decode_stats, publish)
    }

    fn merge_facts(&mut self, out: &LayoutOutput, lowered_plugin_stats: &[(String, DecodeStats)], publish: bool) {
        if publish {
            self.facts.frames_laid_out = self.facts.frames_laid_out.saturating_add(1);
        }
        self.facts.hit_boxes_clipped_out = out.hit_boxes_clipped_out;

        let mut merged_owners = out.owner_facts.clone();
        for (pid, stats) in lowered_plugin_stats {
            if let Some(entry) = merged_owners.get_mut(pid) {
                entry.record_decode_stats(stats);
            }
        }
        if self.host_views_rejected > 0 {
            let host_entry = merged_owners
                .entry("host".to_owned())
                .or_insert_with(|| OwnerFacts::new("host"));
            host_entry.views_rejected = host_entry.views_rejected.saturating_add(self.host_views_rejected);
        }
        let mut total_blocked = 0_u64;
        for (pid, count) in &self.action_blocked_by_owner {
            let entry = merged_owners.entry(pid.clone()).or_insert_with(|| OwnerFacts::new(pid));
            entry.blocked_foreign_actions = entry.blocked_foreign_actions.saturating_add(*count);
        }
        for entry in merged_owners.values() {
            total_blocked = total_blocked.saturating_add(entry.blocked_foreign_actions);
        }
        self.facts.blocked_foreign_actions = total_blocked;
        self.facts.owners = merged_owners;
    }
}

/// Inspect a child fragment once on `stage_view`: returns `(has_input_or_nested_child, cacheable)`.
fn inspect_child(root: &ViewNode, mut visit: impl FnMut(&ViewNode)) -> (bool, bool) {
    let mut has_input = false;
    let mut cacheable = true;
    let mut stack: Vec<&ViewNode> = vec![root];
    while let Some(node) = stack.pop() {
        visit(node);
        match node {
            ViewNode::TextInput { .. } => {
                has_input = true;
                cacheable = false;
            }
            ViewNode::TextField { child, .. } => {
                has_input = true;
                cacheable = false;
                stack.push(child);
            }
            ViewNode::Child { .. } => {
                has_input = true;
                cacheable = false;
            }
            ViewNode::Overlay { anchor, content, .. } => {
                cacheable = false;
                stack.push(anchor);
                if let Some(c) = content {
                    stack.push(c);
                }
            }
            ViewNode::PluginSlot { .. } => {
                cacheable = false;
            }
            ViewNode::Tooltip { child, content, .. } => {
                cacheable = false;
                stack.push(child);
                if let crate::proto::TooltipContent::View(v) = content {
                    stack.push(v);
                }
            }
            ViewNode::Motion { child, .. } => {
                cacheable = false;
                stack.push(child);
            }
            ViewNode::VirtualList { items, .. } => {
                cacheable = false;
                for it in items {
                    stack.push(it);
                }
            }
            ViewNode::ScrollBox { child, .. } => {
                cacheable = false;
                if let Some(ch) = child {
                    stack.push(ch);
                }
            }
            ViewNode::Box { child: Some(ch), .. }
            | ViewNode::StateWrap { child: ch, .. }
            | ViewNode::Drag { child: ch, .. }
            | ViewNode::Selectable { child: ch, .. }
            | ViewNode::Links { child: ch, .. } => {
                stack.push(ch);
            }
            ViewNode::Row { children, .. } | ViewNode::Column { children, .. } | ViewNode::Stack { children, .. } => {
                for ch in children {
                    stack.push(ch);
                }
            }
            _ => {}
        }
    }
    (has_input, cacheable)
}

pub(crate) fn scope_id(scope: &str, local: &str) -> String {
    if scope.is_empty() || local.is_empty() {
        local.to_owned()
    } else {
        format!("{scope}/{local}")
    }
}

fn scope_opt_id(scope: &str, id: &mut Option<String>) {
    if let Some(s) = id.as_mut()
        && !s.is_empty()
    {
        *s = scope_id(scope, s);
    }
}

fn scope_view_node(scope: &str, root: &mut ViewNode) {
    if scope.is_empty() {
        return;
    }
    let mut stack: Vec<&mut ViewNode> = vec![root];
    while let Some(node) = stack.pop() {
        match node {
            ViewNode::Box { style, child } => {
                scope_opt_id(scope, &mut style.id);
                if let Some(ch) = child {
                    stack.push(ch);
                }
            }
            ViewNode::Row { style, children, .. }
            | ViewNode::Column { style, children, .. }
            | ViewNode::Stack { style, children, .. } => {
                scope_opt_id(scope, &mut style.id);
                for ch in children {
                    stack.push(ch);
                }
            }
            ViewNode::ScrollBox {
                style,
                scroll_id,
                child,
                ..
            } => {
                scope_opt_id(scope, &mut style.id);
                *scroll_id = scope_id(scope, scroll_id);
                if let Some(ch) = child {
                    stack.push(ch);
                }
            }
            ViewNode::VirtualList {
                id, scroll_id, items, ..
            } => {
                scope_opt_id(scope, id);
                *scroll_id = scope_id(scope, scroll_id);
                for it in items {
                    stack.push(it);
                }
            }
            ViewNode::TextInput { id, .. } => {
                *id = scope_id(scope, id);
            }
            ViewNode::TextField { child, config } => {
                scope_opt_id(scope, &mut config.frame);
                stack.push(child);
            }
            ViewNode::Text { id, .. }
            | ViewNode::RichText { id, .. }
            | ViewNode::Icon { id, .. }
            | ViewNode::Circle { id, .. }
            | ViewNode::Image { id, .. }
            | ViewNode::PluginSlot { id, .. } => {
                scope_opt_id(scope, id);
            }
            ViewNode::StateWrap { state, child } => {
                scope_opt_id(scope, &mut state.id);
                // Group names stay unscoped so a child component can react to its parent's
                // `.group(..)`; matching uses the nearest ancestor element's track id.
                for rule in &mut state.rules {
                    match &mut rule.state {
                        crate::proto::StyleState::ScrolledFromEnd { scroll_id, .. }
                        | crate::proto::StyleState::ScrolledFromStart { scroll_id, .. } => {
                            *scroll_id = scope_id(scope, scroll_id);
                        }
                        crate::proto::StyleState::GroupHover(_)
                        | crate::proto::StyleState::GroupPressed(_)
                        | crate::proto::StyleState::GroupFocus(_)
                        | crate::proto::StyleState::GroupCopied(_)
                        | crate::proto::StyleState::Hover
                        | crate::proto::StyleState::Pressed
                        | crate::proto::StyleState::Focus
                        | crate::proto::StyleState::Disabled
                        | crate::proto::StyleState::Selected
                        | crate::proto::StyleState::Copied => {}
                    }
                }
                stack.push(child);
            }
            ViewNode::Overlay { spec, anchor, content } => {
                scope_opt_id(scope, &mut spec.id);
                scope_opt_id(scope, &mut spec.anchor_to_caret);
                stack.push(anchor);
                if let Some(c) = content {
                    stack.push(c);
                }
            }
            ViewNode::Tooltip { child, content, .. } => {
                stack.push(child);
                if let crate::proto::TooltipContent::View(v) = content {
                    stack.push(v);
                }
            }
            ViewNode::Selectable { child, .. } => {
                stack.push(child);
            }
            ViewNode::Links { id, child, .. } => {
                scope_opt_id(scope, id);
                stack.push(child);
            }
            ViewNode::Motion { spec, child } => {
                scope_opt_id(scope, &mut spec.id);
                stack.push(child);
            }
            ViewNode::Drag { spec, child } => {
                scope_opt_id(scope, &mut spec.id);
                stack.push(child);
            }
            ViewNode::Child { .. } | ViewNode::Divider { .. } | ViewNode::Spacer { .. } => {}
        }
    }
}
