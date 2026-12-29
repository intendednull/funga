//! Pre-layout lowering of interactive wrapper nodes into standard `ViewNode` primitives,
//! collecting tracked metadata, overlays, selectable blocks, links, motion loops, and transitions.

use crate::color::Color;
use crate::layout::{PreDecodedPlugin, hash_view_node_with_scratch};
use crate::motion::{MOTION_MIN_FRAME_MS, TransitionProperty, stepped_pulse_state};
use crate::overlay::{OverlayAlign, OverlayKind, OverlaySide};
use crate::proto::{
    Border, ContainerStyle, CursorShape, DecodeStats, Edges, FontFamily, FontWeight, MotionLoop, OverlaySpec, Radius,
    ScrollAxis, StateWrapStyle, StyleOverride, StyleState, TextOverflow, TooltipContent, UntrustedViewPayload,
    ViewNode, WhiteSpace, decode_view_bounded, sanitize_identifier,
};
use crate::selection::SelectableOrderKey;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::links::{
    LinkMeta, ParsedSpanLink, apply_link_hover_style, extract_span_texts, parse_safe_link_url, parse_trusted_link_url,
};
use super::motion_glue::{
    ActiveTransition, PendingDeadline, TransitionVal, apply_transition_val, eval_active_transition,
    extract_transition_val,
};
use super::overlays::PendingOverlay;
use super::place::{Place, PlacedIds, Siblings, own_id, place_of_id};
use super::pointer::{DragMeta, TrackedNodeMeta};
use super::selection_glue::SelectableMeta;
use super::text_input::apply_text_field_auto_grow;
use super::{COPIED_STATE_DURATION_MS, MycenaHost, SYNTH_ID_PREFIX, SYNTH_OV_PREFIX, UNTRUSTED_MIN_TOOLTIP_DELAY_MS};

/// Cached lowering result for an unchanged, pure-lowering child fragment.
pub(super) struct CachedLoweredChild {
    rev: u64,
    interactive_epoch: u64,
    parent_track_id: Option<String>,
    vlist_ctx: Option<(usize, String, u64, Option<String>)>,
    select_order_start: usize,
    select_order_delta: usize,
    lowered: Arc<ViewNode>,
    lowered_hash: u64,
    tracked_metas: Vec<TrackedNodeMeta>,
    drag_metas: Vec<DragMeta>,
    selectable_metas: Vec<SelectableMeta>,
    link_metas: Vec<LinkMeta>,
    copy_targets: Vec<(String, String)>,
    scroll_state_checks: Vec<(String, bool, u32, bool)>,
}

/// Complete output of pre-layout lowering for a frame.
pub(super) struct Lowered {
    pub(super) root_node: ViewNode,
    pub(super) child_nodes: BTreeMap<String, ViewNode>,
    pub(super) shared_child_nodes: BTreeMap<String, Arc<ViewNode>>,
    pub(super) child_view_hashes: BTreeMap<String, u64>,
    pub(super) tracked_metas: Vec<TrackedNodeMeta>,
    pub(super) drag_metas: Vec<DragMeta>,
    pub(super) selectable_metas: Vec<SelectableMeta>,
    pub(super) link_metas: Vec<LinkMeta>,
    pub(super) next_tr_targets: BTreeMap<(String, TransitionProperty), TransitionVal>,
    pub(super) next_tr_active: BTreeMap<(String, TransitionProperty), ActiveTransition>,
    pub(super) pending_deadlines: Vec<PendingDeadline>,
    pub(super) pending_overlays: Vec<PendingOverlay>,
    pub(super) plugin_decode_stats: Vec<(String, DecodeStats)>,
    pub(super) pre_decoded_plugins: BTreeMap<String, PreDecodedPlugin>,
    pub(super) scroll_state_checks: Vec<(String, bool, u32, bool)>,
    pub(super) copy_targets: BTreeMap<String, String>,
    pub(super) copy_target_ids: BTreeSet<String>,
}

pub(super) struct LowerEnv<'a> {
    pub(super) host: &'a MycenaHost,
    pub(super) now_ms: u64,
    pub(super) tracked_metas: Vec<TrackedNodeMeta>,
    pub(super) drag_metas: Vec<DragMeta>,
    pub(super) selectable_metas: Vec<SelectableMeta>,
    pub(super) link_metas: Vec<LinkMeta>,
    pub(super) next_transition_targets: BTreeMap<(String, TransitionProperty), TransitionVal>,
    pub(super) next_active_transitions: BTreeMap<(String, TransitionProperty), ActiveTransition>,
    pub(super) in_selectable: bool,
    pub(super) next_select_order: usize,
    pub(super) current_vlist: Option<(usize, String, u64, Option<String>, usize)>,
    pub(super) pending_deadlines: Vec<PendingDeadline>,
    pub(super) pending_overlays: Vec<PendingOverlay>,
    pub(super) submenu_anchors: BTreeSet<String>,
    pub(super) current_overlay_id: Option<String>,
    pub(super) current_overlay_depth: usize,
    pub(super) current_plugin_slot_id: Option<String>,
    pub(super) current_scope: Option<String>,
    pub(super) raw_children: BTreeMap<String, ViewNode>,
    pub(super) lowered_children: BTreeMap<String, ViewNode>,
    pub(super) shared_lowered_children: BTreeMap<String, Arc<ViewNode>>,
    pub(super) child_view_hashes: BTreeMap<String, u64>,
    pub(super) hash_scratch: Vec<u8>,
    pub(super) visiting_frags: BTreeSet<String>,
    pub(super) plugin_decode_stats: Vec<(String, DecodeStats)>,
    pub(super) pre_decoded_plugins: BTreeMap<String, PreDecodedPlugin>,
    pub(super) scroll_state_checks: Vec<(String, bool, u32, bool)>,
    pub(super) copy_targets: BTreeMap<String, String>,
    pub(super) placed_ids: PlacedIds,
    // Opening an overlay must not change the count of matching names on the page.
    pub(super) placed_overlay_ids: PlacedIds,
}

impl LowerEnv<'_> {
    /// The place of the outermost element of a fragment.
    fn fragment_place(&mut self, key: &str, root: &ViewNode) -> Place {
        let fragment = self.host.fragments.place(key);
        Siblings::default().place(fragment, root, &mut self.placed_ids)
    }
}

pub(super) fn is_synthetic_id(id: &str) -> bool {
    id.starts_with(SYNTH_ID_PREFIX) || id.contains(":__mycena_n:")
}

pub(super) fn host_scoped_id(raw_id: &str, owner_plugin_id: Option<&str>) -> String {
    let clean = sanitize_identifier(raw_id);
    match owner_plugin_id {
        Some(pid) => format!("plugin:{pid}:{clean}"),
        None => clean,
    }
}

fn unscope_id(scope: Option<&str>, track_id: &str) -> String {
    scope
        .and_then(|s| track_id.strip_prefix(s).and_then(|rest| rest.strip_prefix('/')))
        .unwrap_or(track_id)
        .to_owned()
}

pub(super) fn node_existing_raw_id(node: &ViewNode) -> Option<String> {
    own_id(node).map(str::to_owned)
}

pub(super) fn node_is_disabled(node: &ViewNode) -> bool {
    match node {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. }
        | ViewNode::ScrollBox { style, .. } => style.disabled,
        ViewNode::TextInput { disabled, .. } => *disabled,
        ViewNode::StateWrap { state, child } => state.disabled || node_is_disabled(child),
        ViewNode::Tooltip { child, .. }
        | ViewNode::Drag { child, .. }
        | ViewNode::Selectable { child, .. }
        | ViewNode::Links { child, .. }
        | ViewNode::TextField { child, .. }
        | ViewNode::Motion { child, .. } => node_is_disabled(child),
        ViewNode::Text { .. }
        | ViewNode::RichText { .. }
        | ViewNode::Icon { .. }
        | ViewNode::Circle { .. }
        | ViewNode::Divider { .. }
        | ViewNode::Spacer { .. }
        | ViewNode::VirtualList { .. }
        | ViewNode::PluginSlot { .. }
        | ViewNode::Child { .. }
        | ViewNode::Image { .. }
        | ViewNode::Overlay { .. } => false,
    }
}

pub(super) fn node_is_focusable(node: &ViewNode) -> bool {
    match node {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. }
        | ViewNode::ScrollBox { style, .. } => style.focusable,
        ViewNode::TextInput { .. } => true,
        ViewNode::StateWrap { state, child } => state.focusable || node_is_focusable(child),
        ViewNode::Tooltip { child, .. }
        | ViewNode::Drag { child, .. }
        | ViewNode::Selectable { child, .. }
        | ViewNode::Links { child, .. }
        | ViewNode::TextField { child, .. }
        | ViewNode::Motion { child, .. } => node_is_focusable(child),
        ViewNode::Text { .. }
        | ViewNode::RichText { .. }
        | ViewNode::Icon { .. }
        | ViewNode::Circle { .. }
        | ViewNode::Divider { .. }
        | ViewNode::Spacer { .. }
        | ViewNode::VirtualList { .. }
        | ViewNode::PluginSlot { .. }
        | ViewNode::Child { .. }
        | ViewNode::Image { .. }
        | ViewNode::Overlay { .. } => false,
    }
}

pub(super) fn node_has_clip(node: &ViewNode) -> bool {
    match node {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. } => style.clip,
        ViewNode::VirtualList { .. } | ViewNode::PluginSlot { .. } | ViewNode::ScrollBox { .. } => true,
        ViewNode::StateWrap { child, .. }
        | ViewNode::Tooltip { child, .. }
        | ViewNode::Drag { child, .. }
        | ViewNode::Selectable { child, .. }
        | ViewNode::Links { child, .. }
        | ViewNode::TextField { child, .. }
        | ViewNode::Motion { child, .. } => node_has_clip(child),
        ViewNode::Text { .. }
        | ViewNode::RichText { .. }
        | ViewNode::Icon { .. }
        | ViewNode::Circle { .. }
        | ViewNode::Divider { .. }
        | ViewNode::Spacer { .. }
        | ViewNode::TextInput { .. }
        | ViewNode::Child { .. }
        | ViewNode::Image { .. }
        | ViewNode::Overlay { .. } => false,
    }
}

pub(super) fn ensure_lowered_node_id(node: &mut ViewNode, raw_id: &str) {
    match node {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. }
        | ViewNode::ScrollBox { style, .. } => {
            if style.id.is_none() {
                style.id = Some(raw_id.to_owned());
            }
        }
        ViewNode::Text { id, .. }
        | ViewNode::RichText { id, .. }
        | ViewNode::Icon { id, .. }
        | ViewNode::Circle { id, .. }
        | ViewNode::VirtualList { id, .. }
        | ViewNode::PluginSlot { id, .. }
        | ViewNode::Image { id, .. } => {
            if id.is_none() {
                *id = Some(raw_id.to_owned());
            }
        }
        ViewNode::TextInput { .. } => {}
        ViewNode::Divider { .. }
        | ViewNode::Spacer { .. }
        | ViewNode::Child { .. }
        | ViewNode::StateWrap { .. }
        | ViewNode::Overlay { .. }
        | ViewNode::Tooltip { .. }
        | ViewNode::Drag { .. }
        | ViewNode::Selectable { .. }
        | ViewNode::Links { .. }
        | ViewNode::TextField { .. }
        | ViewNode::Motion { .. } => {
            let inner = std::mem::take(node);
            *node = ViewNode::Box {
                style: ContainerStyle {
                    id: Some(raw_id.to_owned()),
                    ..Default::default()
                },
                child: Some(Box::new(inner)),
            };
        }
    }
}

fn apply_style_override_to_node(node: &mut ViewNode, ov: &StyleOverride) {
    if let Some(bg) = ov.bg {
        match node {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => {
                style.bg = Some(bg);
                style.hover_bg = None;
            }
            ViewNode::TextInput { bg: slot, .. } => *slot = bg,
            ViewNode::PluginSlot { body_bg, .. } => *body_bg = bg,
            ViewNode::Text { .. }
            | ViewNode::RichText { .. }
            | ViewNode::Icon { .. }
            | ViewNode::Circle { .. }
            | ViewNode::Divider { .. }
            | ViewNode::Spacer { .. }
            | ViewNode::VirtualList { .. }
            | ViewNode::Child { .. }
            | ViewNode::Image { .. }
            | ViewNode::StateWrap { .. }
            | ViewNode::Overlay { .. }
            | ViewNode::Tooltip { .. }
            | ViewNode::Drag { .. }
            | ViewNode::Selectable { .. }
            | ViewNode::Links { .. }
            | ViewNode::TextField { .. }
            | ViewNode::Motion { .. } => {}
        }
    }
    if let Some(border) = ov.border {
        match node {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => {
                style.border = Some(border);
                style.hover_border = None;
                style.focused_border = None;
            }
            ViewNode::TextInput {
                border: b,
                focused_border: fb,
                ..
            } => {
                *b = border;
                *fb = border;
            }
            ViewNode::Circle {
                border_width,
                border_color,
                ..
            } => {
                *border_width = border.width;
                *border_color = border.color;
            }
            ViewNode::Text { .. }
            | ViewNode::RichText { .. }
            | ViewNode::Icon { .. }
            | ViewNode::Divider { .. }
            | ViewNode::Spacer { .. }
            | ViewNode::VirtualList { .. }
            | ViewNode::PluginSlot { .. }
            | ViewNode::Child { .. }
            | ViewNode::Image { .. }
            | ViewNode::StateWrap { .. }
            | ViewNode::Overlay { .. }
            | ViewNode::Tooltip { .. }
            | ViewNode::Drag { .. }
            | ViewNode::Selectable { .. }
            | ViewNode::Links { .. }
            | ViewNode::TextField { .. }
            | ViewNode::Motion { .. } => {}
        }
    }
    if let Some(color) = ov.color {
        match node {
            ViewNode::Text { color: slot, .. }
            | ViewNode::Icon { color: slot, .. }
            | ViewNode::Divider { color: slot, .. }
            | ViewNode::TextInput { color: slot, .. } => *slot = color,
            ViewNode::RichText { default_color, .. } => *default_color = color,
            ViewNode::Circle { fill, .. } => *fill = color,
            ViewNode::Box { child: Some(inner), .. } => match inner.as_mut() {
                ViewNode::Text { color: slot, .. } | ViewNode::Icon { color: slot, .. } => *slot = color,
                ViewNode::Box { .. }
                | ViewNode::Row { .. }
                | ViewNode::Column { .. }
                | ViewNode::Stack { .. }
                | ViewNode::RichText { .. }
                | ViewNode::Circle { .. }
                | ViewNode::Divider { .. }
                | ViewNode::Spacer { .. }
                | ViewNode::TextInput { .. }
                | ViewNode::VirtualList { .. }
                | ViewNode::PluginSlot { .. }
                | ViewNode::Child { .. }
                | ViewNode::Image { .. }
                | ViewNode::ScrollBox { .. }
                | ViewNode::StateWrap { .. }
                | ViewNode::Overlay { .. }
                | ViewNode::Tooltip { .. }
                | ViewNode::Drag { .. }
                | ViewNode::Selectable { .. }
                | ViewNode::Links { .. }
                | ViewNode::TextField { .. }
                | ViewNode::Motion { .. } => {}
            },
            ViewNode::Box { child: None, .. }
            | ViewNode::Row { .. }
            | ViewNode::Column { .. }
            | ViewNode::Stack { .. }
            | ViewNode::Spacer { .. }
            | ViewNode::VirtualList { .. }
            | ViewNode::PluginSlot { .. }
            | ViewNode::Child { .. }
            | ViewNode::Image { .. }
            | ViewNode::ScrollBox { .. }
            | ViewNode::StateWrap { .. }
            | ViewNode::Overlay { .. }
            | ViewNode::Tooltip { .. }
            | ViewNode::Drag { .. }
            | ViewNode::Selectable { .. }
            | ViewNode::Links { .. }
            | ViewNode::TextField { .. }
            | ViewNode::Motion { .. } => {}
        }
    }
}

pub(super) fn scale_color_alpha(c: Color, alpha: f32) -> Color {
    let a = ((f32::from(c.a)) * alpha).round().clamp(0.0, 255.0) as u8;
    Color { a, ..c }
}

fn scale_border_alpha(b: Border, alpha: f32) -> Border {
    Border {
        width: b.width,
        color: scale_color_alpha(b.color, alpha),
        style: b.style,
    }
}

fn is_single_alpha_leaf(node: &ViewNode) -> bool {
    match node {
        ViewNode::Text { .. } | ViewNode::Icon { .. } | ViewNode::Divider { .. } => true,
        ViewNode::Box { style, child: None } => {
            let no_border = style.border.is_none_or(|b| b.width <= 0.0 || b.color.a == 0)
                && style.hover_border.is_none_or(|b| b.width <= 0.0 || b.color.a == 0)
                && style.focused_border.is_none_or(|b| b.width <= 0.0 || b.color.a == 0)
                && style.border_sides.is_none_or(|bs| bs.is_empty());
            no_border && style.outline.is_none() && style.shadow.is_none() && style.gradient.is_none()
        }
        _ => false,
    }
}

fn apply_group_or_leaf_opacity(node: &mut ViewNode, alpha: f32) {
    let a = if alpha.is_finite() { alpha.clamp(0.0, 1.0) } else { 1.0 };
    if a >= 0.999 {
        return;
    }
    if is_single_alpha_leaf(node) {
        apply_opacity_subtree(node, a);
    } else {
        let prev = std::mem::take(node);
        *node = ViewNode::StateWrap {
            state: StateWrapStyle {
                opacity: Some(a),
                ..StateWrapStyle::default()
            },
            child: Box::new(prev),
        };
    }
}

fn apply_opacity_subtree(node: &mut ViewNode, alpha: f32) {
    let a = if alpha.is_finite() { alpha.clamp(0.0, 1.0) } else { 1.0 };
    if (a - 1.0).abs() <= 1e-4 {
        return;
    }
    match node {
        ViewNode::Box { style, child } => {
            scale_container_style_alpha(style, a);
            if let Some(ch) = child {
                apply_opacity_subtree(ch, a);
            }
        }
        ViewNode::Row { style, children, .. }
        | ViewNode::Column { style, children, .. }
        | ViewNode::Stack { style, children, .. } => {
            scale_container_style_alpha(style, a);
            for ch in children {
                apply_opacity_subtree(ch, a);
            }
        }
        ViewNode::Text { color, .. } | ViewNode::Icon { color, .. } | ViewNode::Divider { color, .. } => {
            *color = scale_color_alpha(*color, a);
        }
        ViewNode::RichText {
            spans, default_color, ..
        } => {
            *default_color = scale_color_alpha(*default_color, a);
            for sp in spans {
                if let Some(c) = sp.color {
                    sp.color = Some(scale_color_alpha(c, a));
                }
                if let Some(bg) = sp.bg {
                    sp.bg = Some(scale_color_alpha(bg, a));
                }
                if let Some(b) = sp.border {
                    sp.border = Some(scale_border_alpha(b, a));
                }
            }
        }
        ViewNode::Circle {
            fill,
            border_color,
            halo_color,
            ..
        } => {
            *fill = scale_color_alpha(*fill, a);
            *border_color = scale_color_alpha(*border_color, a);
            if let Some(hc) = halo_color {
                *hc = scale_color_alpha(*hc, a);
            }
        }
        ViewNode::TextInput {
            color,
            placeholder_color,
            bg,
            border,
            focused_border,
            ..
        } => {
            *color = scale_color_alpha(*color, a);
            *placeholder_color = scale_color_alpha(*placeholder_color, a);
            *bg = scale_color_alpha(*bg, a);
            *border = scale_border_alpha(*border, a);
            *focused_border = scale_border_alpha(*focused_border, a);
        }
        ViewNode::VirtualList {
            scrollbar_color, items, ..
        } => {
            *scrollbar_color = scale_color_alpha(*scrollbar_color, a);
            for item in items {
                apply_opacity_subtree(item, a);
            }
        }
        ViewNode::StateWrap { child, .. }
        | ViewNode::Tooltip { child, .. }
        | ViewNode::Drag { child, .. }
        | ViewNode::Selectable { child, .. }
        | ViewNode::Links { child, .. }
        | ViewNode::TextField { child, .. }
        | ViewNode::Motion { child, .. } => apply_opacity_subtree(child, a),
        ViewNode::Overlay { anchor, .. } => apply_opacity_subtree(anchor, a),
        ViewNode::ScrollBox { style, child, .. } => {
            scale_container_style_alpha(style, a);
            if let Some(ch) = child {
                apply_opacity_subtree(ch, a);
            }
        }
        ViewNode::Image { .. } | ViewNode::Spacer { .. } | ViewNode::PluginSlot { .. } | ViewNode::Child { .. } => {}
    }
}

fn scale_container_style_alpha(style: &mut ContainerStyle, alpha: f32) {
    if let Some(bg) = style.bg {
        style.bg = Some(scale_color_alpha(bg, alpha));
    }
    if let Some(hbg) = style.hover_bg {
        style.hover_bg = Some(scale_color_alpha(hbg, alpha));
    }
    if let Some(b) = style.border {
        style.border = Some(scale_border_alpha(b, alpha));
    }
    if let Some(hb) = style.hover_border {
        style.hover_border = Some(scale_border_alpha(hb, alpha));
    }
    if let Some(fb) = style.focused_border {
        style.focused_border = Some(scale_border_alpha(fb, alpha));
    }
    if let Some(sides) = style.border_sides.as_mut() {
        if let Some(b) = sides.top.as_mut() {
            *b = scale_border_alpha(*b, alpha);
        }
        if let Some(b) = sides.right.as_mut() {
            *b = scale_border_alpha(*b, alpha);
        }
        if let Some(b) = sides.bottom.as_mut() {
            *b = scale_border_alpha(*b, alpha);
        }
        if let Some(b) = sides.left.as_mut() {
            *b = scale_border_alpha(*b, alpha);
        }
    }
    if let Some(ol) = style.outline.as_mut() {
        ol.color = scale_color_alpha(ol.color, alpha);
    }
    if let Some(sh) = style.shadow.as_mut() {
        sh.color = scale_color_alpha(sh.color, alpha);
    }
    if let Some(gr) = style.gradient.as_mut() {
        for st in &mut gr.stops {
            st.color = scale_color_alpha(st.color, alpha);
        }
    }
}

fn alloc_selectable_key(env: &mut LowerEnv<'_>) -> (SelectableOrderKey, Option<String>) {
    if let Some((list_order, scroll_id, row_index, item_key, local_index)) = &mut env.current_vlist {
        let key = SelectableOrderKey::VirtualRow {
            list_order: *list_order,
            scroll_id: scroll_id.clone(),
            row_index: *row_index,
            local_index: *local_index,
        };
        let row_key = item_key.clone();
        *local_index = local_index.saturating_add(1);
        (key, row_key)
    } else {
        let ord = env.next_select_order;
        env.next_select_order = env.next_select_order.saturating_add(1);
        (SelectableOrderKey::Document(ord), None)
    }
}

impl MycenaHost {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn resolve_state_wrap(
        &self,
        state: &StateWrapStyle,
        track_id: &str,
        owner_plugin_id: Option<&str>,
        ancestor_groups: &[(String, String)],
        child_disabled: bool,
        now_ms: u64,
        pending_deadlines: &mut Vec<PendingDeadline>,
        scroll_state_checks: &mut Vec<(String, bool, u32, bool)>,
    ) -> (StyleOverride, bool, f32, Option<CursorShape>) {
        let effective_disabled = state.disabled || child_disabled;
        let mut combined = StyleOverride::default();
        let mut effective_visible = state.visible.unwrap_or(true);
        let mut effective_opacity = state.opacity.unwrap_or(1.0);
        let mut effective_cursor = state.cursor;

        let owner_key = owner_plugin_id.map(str::to_owned);
        // Match the nearest ancestor element (or self) carrying `g`, identified by its track id.
        let group_key = |g: &str| -> Option<super::pointer::GroupKey> {
            let group_track_id = if state.group.as_deref() == Some(g) {
                Some(track_id)
            } else {
                ancestor_groups
                    .iter()
                    .rev()
                    .find(|(name, _)| name == g)
                    .map(|(_, tid)| tid.as_str())
            }?;
            Some((owner_key.clone(), group_track_id.to_owned(), g.to_owned()))
        };

        for rule in &state.rules {
            let since_opt: Option<u64> = match &rule.state {
                StyleState::Hover => {
                    if effective_disabled {
                        None
                    } else {
                        self.hover.since.get(track_id).copied()
                    }
                }
                StyleState::Pressed => {
                    if effective_disabled {
                        None
                    } else {
                        self.press.since.get(track_id).copied()
                    }
                }
                StyleState::Focus => {
                    if effective_disabled {
                        None
                    } else {
                        self.focus_since.get(track_id).copied()
                    }
                }
                StyleState::Disabled => effective_disabled.then_some(0),
                StyleState::Selected => state.selected.then_some(0),
                StyleState::GroupHover(g) => {
                    if effective_disabled {
                        None
                    } else {
                        group_key(g).and_then(|k| self.hover.group_since.get(&k).copied())
                    }
                }
                StyleState::GroupPressed(g) => {
                    if effective_disabled {
                        None
                    } else {
                        group_key(g).and_then(|k| self.press.group_since.get(&k).copied())
                    }
                }
                StyleState::GroupFocus(g) => {
                    if effective_disabled {
                        None
                    } else {
                        group_key(g).and_then(|k| self.group_focus_since.get(&k).copied())
                    }
                }
                StyleState::ScrolledFromEnd { scroll_id, min_px } => {
                    let scoped = host_scoped_id(scroll_id, owner_plugin_id);
                    let active = self.eval_scroll_state(&scoped, true, *min_px);
                    scroll_state_checks.push((scoped.clone(), true, *min_px, active));
                    if active {
                        Some(
                            self.scroll_cond_since
                                .get(&(scoped, true, *min_px))
                                .copied()
                                .unwrap_or(now_ms),
                        )
                    } else {
                        None
                    }
                }
                StyleState::ScrolledFromStart { scroll_id, min_px } => {
                    let scoped = host_scoped_id(scroll_id, owner_plugin_id);
                    let active = self.eval_scroll_state(&scoped, false, *min_px);
                    scroll_state_checks.push((scoped.clone(), false, *min_px, active));
                    if active {
                        Some(
                            self.scroll_cond_since
                                .get(&(scoped, false, *min_px))
                                .copied()
                                .unwrap_or(now_ms),
                        )
                    } else {
                        None
                    }
                }
                StyleState::Copied => {
                    if effective_disabled {
                        None
                    } else if let Some(until) = self.copied.get(track_id).map(|c| c.until)
                        && now_ms < until
                    {
                        pending_deadlines.push(PendingDeadline::full(until));
                        Some(until.saturating_sub(COPIED_STATE_DURATION_MS))
                    } else {
                        None
                    }
                }
                StyleState::GroupCopied(g) => {
                    if effective_disabled {
                        None
                    } else if let Some(k) = group_key(g)
                        && let Some(until) = self
                            .copied
                            .values()
                            .filter(|c| c.groups.contains(&k))
                            .map(|c| c.until)
                            .max()
                        && now_ms < until
                    {
                        pending_deadlines.push(PendingDeadline::full(until));
                        Some(until.saturating_sub(COPIED_STATE_DURATION_MS))
                    } else {
                        None
                    }
                }
            };

            let Some(since) = since_opt else {
                continue;
            };
            let ready_at = since.saturating_add(u64::from(rule.delay_ms));
            if now_ms < ready_at {
                pending_deadlines.push(PendingDeadline::full(ready_at));
                continue;
            }
            if let Some(bg) = rule.style.bg {
                combined.bg = Some(bg);
            }
            if let Some(border) = rule.style.border {
                combined.border = Some(border);
            }
            if let Some(color) = rule.style.color {
                combined.color = Some(color);
            }
            if let Some(op) = rule.style.opacity {
                effective_opacity = op;
            }
            if let Some(vis) = rule.style.visible {
                effective_visible = vis;
            }
            if let Some(cur) = rule.style.cursor {
                effective_cursor = Some(cur);
            }
        }
        (combined, effective_visible, effective_opacity, effective_cursor)
    }

    pub(super) fn lower_tree_for_layout(
        &self,
        root: ViewNode,
        overridden_children: BTreeMap<String, ViewNode>,
        now_ms: u64,
    ) -> Lowered {
        let mut env = LowerEnv {
            host: self,
            now_ms,
            tracked_metas: Vec::new(),
            drag_metas: Vec::new(),
            selectable_metas: Vec::new(),
            link_metas: Vec::new(),
            next_transition_targets: BTreeMap::new(),
            next_active_transitions: BTreeMap::new(),
            in_selectable: false,
            next_select_order: 0,
            current_vlist: None,
            pending_deadlines: Vec::new(),
            pending_overlays: Vec::new(),
            submenu_anchors: BTreeSet::new(),
            current_overlay_id: None,
            current_overlay_depth: 0,
            current_plugin_slot_id: None,
            current_scope: None,
            raw_children: overridden_children,
            lowered_children: BTreeMap::new(),
            shared_lowered_children: BTreeMap::new(),
            child_view_hashes: BTreeMap::new(),
            hash_scratch: Vec::with_capacity(256),
            visiting_frags: BTreeSet::new(),
            plugin_decode_stats: Vec::new(),
            pre_decoded_plugins: BTreeMap::new(),
            scroll_state_checks: Vec::new(),
            copy_targets: BTreeMap::new(),
            placed_ids: PlacedIds::default(),
            placed_overlay_ids: PlacedIds::default(),
        };
        let place = env.fragment_place(&self.root_key, &root);
        let lowered_root = lower_node_recursive(root, place, None, None, &[], &mut env, 0);
        // Lower any unreferenced leftover child fragments after pre-order root lowering
        // (reusing cached lowered fragments where valid so unreferenced static rows stay O(1)).
        let remaining_overridden = std::mem::take(&mut env.raw_children);
        for (frag_key, frag_node) in remaining_overridden {
            if env.lowered_children.contains_key(&frag_key) || env.shared_lowered_children.contains_key(&frag_key) {
                continue;
            }
            let place = env.fragment_place(&frag_key, &frag_node);
            let lowered = lower_node_recursive(frag_node, place, None, None, &[], &mut env, 0);
            let h = hash_view_node_with_scratch(&lowered, &mut env.hash_scratch);
            env.child_view_hashes.insert(frag_key.clone(), h);
            env.lowered_children.insert(frag_key, lowered);
        }
        for frag_key in self.child_views.keys() {
            if env.lowered_children.contains_key(frag_key) || env.shared_lowered_children.contains_key(frag_key) {
                continue;
            }
            lower_child_fragment(frag_key, None, None, &[], &mut env, 0);
        }
        let copy_target_ids: BTreeSet<String> = env.copy_targets.keys().cloned().collect();
        Lowered {
            root_node: lowered_root,
            child_nodes: env.lowered_children,
            shared_child_nodes: env.shared_lowered_children,
            child_view_hashes: env.child_view_hashes,
            tracked_metas: env.tracked_metas,
            drag_metas: env.drag_metas,
            selectable_metas: env.selectable_metas,
            link_metas: env.link_metas,
            next_tr_targets: env.next_transition_targets,
            next_tr_active: env.next_active_transitions,
            pending_deadlines: env.pending_deadlines,
            pending_overlays: env.pending_overlays,
            plugin_decode_stats: env.plugin_decode_stats,
            pre_decoded_plugins: env.pre_decoded_plugins,
            scroll_state_checks: env.scroll_state_checks,
            copy_targets: env.copy_targets,
            copy_target_ids,
        }
    }
}

fn lower_child_fragment(
    frag_key: &str,
    owner_plugin_id: Option<&str>,
    parent_track_id: Option<&str>,
    ancestor_groups: &[(String, String)],
    env: &mut LowerEnv<'_>,
    depth: usize,
) {
    if env.lowered_children.contains_key(frag_key)
        || env.shared_lowered_children.contains_key(frag_key)
        || !env.visiting_frags.insert(frag_key.to_owned())
    {
        return;
    }

    let can_cache = owner_plugin_id.is_none()
        && ancestor_groups.is_empty()
        && !env.in_selectable
        && env.current_overlay_id.is_none()
        && !env.raw_children.contains_key(frag_key)
        && env.host.child_cacheable.get(frag_key).copied().unwrap_or(false);

    if can_cache {
        let rev = env.host.child_view_revs.get(frag_key).copied().unwrap_or(0);
        let epoch = env.host.interactive_epoch;
        let vlist_ctx = env
            .current_vlist
            .as_ref()
            .map(|(lo, sid, ri, rk, _)| (*lo, sid.clone(), *ri, rk.clone()));

        let hit = {
            let cache = env.host.lowered_child_cache.borrow();
            cache
                .get(frag_key)
                .filter(|c| {
                    c.rev == rev
                        && c.interactive_epoch == epoch
                        && c.parent_track_id.as_deref() == parent_track_id
                        && c.vlist_ctx == vlist_ctx
                        && (c.select_order_delta == 0 || c.select_order_start == env.next_select_order)
                })
                .map(|c| {
                    (
                        Arc::clone(&c.lowered),
                        c.lowered_hash,
                        c.select_order_delta,
                        c.tracked_metas.clone(),
                        c.drag_metas.clone(),
                        c.selectable_metas.clone(),
                        c.link_metas.clone(),
                        c.copy_targets.clone(),
                        c.scroll_state_checks.clone(),
                    )
                })
        };

        if let Some((
            lowered_arc,
            lowered_hash,
            select_order_delta,
            tracked,
            drags,
            selects,
            links,
            copies,
            scroll_checks,
        )) = hit
        {
            env.next_select_order = env.next_select_order.saturating_add(select_order_delta);
            env.shared_lowered_children.insert(frag_key.to_owned(), lowered_arc);
            env.child_view_hashes.insert(frag_key.to_owned(), lowered_hash);
            env.tracked_metas.extend(tracked);
            env.drag_metas.extend(drags);
            env.selectable_metas.extend(selects);
            env.link_metas.extend(links);
            for (k, v) in copies {
                env.copy_targets.insert(k, v);
            }
            env.scroll_state_checks.extend(scroll_checks);
            env.visiting_frags.remove(frag_key);
            return;
        }

        if let Some(raw_arc) = env.host.child_views.get(frag_key) {
            let start_tr = env.tracked_metas.len();
            let start_dr = env.drag_metas.len();
            let start_sel = env.selectable_metas.len();
            let start_lnk = env.link_metas.len();
            let start_sc = env.scroll_state_checks.len();
            let start_sel_ord = env.next_select_order;
            let start_dl = env.pending_deadlines.len();
            let start_ov = env.pending_overlays.len();
            let start_tt = env.next_transition_targets.len();
            let start_at = env.next_active_transitions.len();
            let start_pdp = env.pre_decoded_plugins.len();
            let prev_copy_targets = std::mem::take(&mut env.copy_targets);

            let prev_scope = std::mem::replace(&mut env.current_scope, env.host.fragment_scope(frag_key));
            let place = env.fragment_place(frag_key, raw_arc);
            let lowered = lower_node_recursive(
                raw_arc.as_ref().clone(),
                place,
                owner_plugin_id,
                parent_track_id,
                ancestor_groups,
                env,
                depth.saturating_add(1),
            );
            env.current_scope = prev_scope;
            let frag_copy_targets = std::mem::replace(&mut env.copy_targets, prev_copy_targets);
            let copy_vec: Vec<(String, String)> =
                frag_copy_targets.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            for (k, v) in frag_copy_targets {
                env.copy_targets.insert(k, v);
            }

            let lowered_hash = hash_view_node_with_scratch(&lowered, &mut env.hash_scratch);
            let lowered_arc = Arc::new(lowered);
            env.child_view_hashes.insert(frag_key.to_owned(), lowered_hash);
            env.shared_lowered_children
                .insert(frag_key.to_owned(), Arc::clone(&lowered_arc));

            if env.pending_deadlines.len() == start_dl
                && env.pending_overlays.len() == start_ov
                && env.next_transition_targets.len() == start_tt
                && env.next_active_transitions.len() == start_at
                && env.pre_decoded_plugins.len() == start_pdp
            {
                let entry = CachedLoweredChild {
                    rev,
                    interactive_epoch: epoch,
                    parent_track_id: parent_track_id.map(str::to_owned),
                    vlist_ctx,
                    select_order_start: start_sel_ord,
                    select_order_delta: env.next_select_order.saturating_sub(start_sel_ord),
                    lowered: lowered_arc,
                    lowered_hash,
                    tracked_metas: env
                        .tracked_metas
                        .get(start_tr..)
                        .map(ToOwned::to_owned)
                        .unwrap_or_default(),
                    drag_metas: env
                        .drag_metas
                        .get(start_dr..)
                        .map(ToOwned::to_owned)
                        .unwrap_or_default(),
                    selectable_metas: env
                        .selectable_metas
                        .get(start_sel..)
                        .map(ToOwned::to_owned)
                        .unwrap_or_default(),
                    link_metas: env
                        .link_metas
                        .get(start_lnk..)
                        .map(ToOwned::to_owned)
                        .unwrap_or_default(),
                    copy_targets: copy_vec,
                    scroll_state_checks: env
                        .scroll_state_checks
                        .get(start_sc..)
                        .map(ToOwned::to_owned)
                        .unwrap_or_default(),
                };
                env.host
                    .lowered_child_cache
                    .borrow_mut()
                    .insert(frag_key.to_owned(), entry);
            }
        }
        env.visiting_frags.remove(frag_key);
        return;
    }

    let raw_node_opt = env
        .raw_children
        .remove(frag_key)
        .or_else(|| env.host.child_views.get(frag_key).map(|a| a.as_ref().clone()));
    if let Some(frag_node) = raw_node_opt {
        let prev_scope = std::mem::replace(&mut env.current_scope, env.host.fragment_scope(frag_key));
        let place = env.fragment_place(frag_key, &frag_node);
        let lowered = lower_node_recursive(
            frag_node,
            place,
            owner_plugin_id,
            parent_track_id,
            ancestor_groups,
            env,
            depth.saturating_add(1),
        );
        env.current_scope = prev_scope;
        let h = hash_view_node_with_scratch(&lowered, &mut env.hash_scratch);
        env.child_view_hashes.insert(frag_key.to_owned(), h);
        env.lowered_children.insert(frag_key.to_owned(), lowered);
    }
    env.visiting_frags.remove(frag_key);
}

pub(super) fn lower_node_recursive(
    mut node: ViewNode,
    place: Place,
    owner_plugin_id: Option<&str>,
    parent_track_id: Option<&str>,
    ancestor_groups: &[(String, String)],
    env: &mut LowerEnv<'_>,
    depth: usize,
) -> ViewNode {
    lower_node_in_place(
        &mut node,
        place,
        owner_plugin_id,
        parent_track_id,
        ancestor_groups,
        env,
        depth,
    );
    node
}

/// Mutate container nodes (`Box`, `Row`, `Column`, `Stack`, `ScrollBox`, `Child`) in place so
/// recursion frames carry zero by-value `ViewNode` temporaries and hold cleanly on a 2 MiB debug
/// stack up to the depth limit. Heavy interactive wrapper and special arms delegate to `#[inline(never)]`.
fn lower_node_in_place(
    node: &mut ViewNode,
    place: Place,
    owner_plugin_id: Option<&str>,
    parent_track_id: Option<&str>,
    ancestor_groups: &[(String, String)],
    env: &mut LowerEnv<'_>,
    depth: usize,
) {
    if depth > 96 {
        return;
    }
    if !env.host.text_styles.is_plain() {
        env.host.text_styles.apply(node);
    }
    match node {
        ViewNode::Box { style, child } => {
            let (next_parent, should_track) =
                track_container_if_needed(style, place, owner_plugin_id, parent_track_id, env);
            let p_ref = if should_track {
                next_parent.as_deref()
            } else {
                parent_track_id
            };
            if let Some(ch) = child {
                let cplace = Siblings::default().place(place, ch, &mut env.placed_ids);
                lower_node_in_place(
                    ch,
                    cplace,
                    owner_plugin_id,
                    p_ref,
                    ancestor_groups,
                    env,
                    depth.saturating_add(1),
                );
            }
        }
        ViewNode::Row { style, children, .. }
        | ViewNode::Column { style, children, .. }
        | ViewNode::Stack { style, children, .. } => {
            let (next_parent, should_track) =
                track_container_if_needed(style, place, owner_plugin_id, parent_track_id, env);
            let p_ref = if should_track {
                next_parent.as_deref()
            } else {
                parent_track_id
            };
            let mut siblings = Siblings::default();
            for ch in children.iter_mut() {
                let cplace = siblings.place(place, ch, &mut env.placed_ids);
                lower_node_in_place(
                    ch,
                    cplace,
                    owner_plugin_id,
                    p_ref,
                    ancestor_groups,
                    env,
                    depth.saturating_add(1),
                );
            }
        }
        ViewNode::ScrollBox { style, child, .. } => {
            style.clip = true;
            let (next_parent, should_track) =
                track_container_if_needed(style, place, owner_plugin_id, parent_track_id, env);
            let p_ref = if should_track {
                next_parent.as_deref()
            } else {
                parent_track_id
            };
            if let Some(ch) = child {
                let cplace = Siblings::default().place(place, ch, &mut env.placed_ids);
                lower_node_in_place(
                    ch,
                    cplace,
                    owner_plugin_id,
                    p_ref,
                    ancestor_groups,
                    env,
                    depth.saturating_add(1),
                );
            }
        }
        ViewNode::Child { frag_key } => {
            lower_child_fragment(frag_key, owner_plugin_id, parent_track_id, ancestor_groups, env, depth);
        }
        ViewNode::Icon { .. }
        | ViewNode::Circle { .. }
        | ViewNode::Divider { .. }
        | ViewNode::Spacer { .. }
        | ViewNode::Image { .. } => {}
        // Known with its parents, so that a group around it learns when it has the keyboard.
        ViewNode::TextInput { id, disabled, .. } => {
            let track_id = host_scoped_id(id, owner_plugin_id);
            if !env.tracked_metas.iter().any(|m| m.track_id == track_id) {
                env.tracked_metas.push(TrackedNodeMeta {
                    context: None,
                    middle: None,
                    track_id,
                    is_synthetic: false,
                    owner_plugin_id: owner_plugin_id.map(str::to_owned),
                    parent_track_id: parent_track_id.map(str::to_owned),
                    group: None,
                    disabled: *disabled,
                    focusable: false,
                    cursor: None,
                    role_override: None,
                    name_override: None,
                    has_clip: false,
                    virtual_list_id: None,
                });
            }
        }
        _ => {
            let owned = std::mem::take(node);
            *node = lower_node_special(
                owned,
                place,
                owner_plugin_id,
                parent_track_id,
                ancestor_groups,
                env,
                depth,
            );
        }
    }
}

#[inline(never)]
fn lower_node_special(
    node: ViewNode,
    place: Place,
    owner_plugin_id: Option<&str>,
    parent_track_id: Option<&str>,
    ancestor_groups: &[(String, String)],
    env: &mut LowerEnv<'_>,
    depth: usize,
) -> ViewNode {
    match node {
        ViewNode::StateWrap { state, child } => {
            let existing_raw = state.id.clone().or_else(|| node_existing_raw_id(&child));
            let is_synthetic = existing_raw.is_none();
            let raw_track_id = existing_raw.unwrap_or_else(|| place.id());
            let scoped_track_id = host_scoped_id(&raw_track_id, owner_plugin_id);
            let child_disabled = node_is_disabled(&child);
            let child_has_clip = node_has_clip(&child);

            let (style_override, effective_visible, effective_opacity, effective_cursor) = env.host.resolve_state_wrap(
                &state,
                &scoped_track_id,
                owner_plugin_id,
                ancestor_groups,
                child_disabled,
                env.now_ms,
                &mut env.pending_deadlines,
                &mut env.scroll_state_checks,
            );

            let effective_disabled = state.disabled || child_disabled;
            let effective_focusable = state.focusable || node_is_focusable(&child);
            env.tracked_metas.push(TrackedNodeMeta {
                context: None,
                middle: None,
                track_id: scoped_track_id.clone(),
                is_synthetic,
                owner_plugin_id: owner_plugin_id.map(str::to_owned),
                parent_track_id: parent_track_id.map(str::to_owned),
                group: state.group.clone(),
                disabled: effective_disabled,
                focusable: effective_focusable,
                cursor: effective_cursor,
                role_override: state.role.clone(),
                name_override: state.accessible_name.clone(),
                has_clip: child_has_clip,
                virtual_list_id: None,
            });

            if !effective_visible {
                return ViewNode::Spacer { grow: 0.0, min_px: 0.0 };
            }

            if let Some(copy_text) = state.copies.as_deref() {
                env.copy_targets.insert(scoped_track_id.clone(), copy_text.to_owned());
            }

            let mut next_groups = ancestor_groups.to_vec();
            if let Some(g) = &state.group {
                next_groups.push((g.clone(), scoped_track_id.clone()));
            }

            let child_place = if matches!(*child, ViewNode::StateWrap { .. }) {
                place.part("within")
            } else {
                place
            };
            let mut lowered_child = lower_node_recursive(
                *child,
                child_place,
                owner_plugin_id,
                Some(&scoped_track_id),
                &next_groups,
                env,
                depth.saturating_add(1),
            );
            apply_style_override_to_node(&mut lowered_child, &style_override);
            ensure_lowered_node_id(&mut lowered_child, &raw_track_id);
            apply_group_or_leaf_opacity(&mut lowered_child, effective_opacity);
            lowered_child
        }
        ViewNode::Box { mut style, child } => {
            let (next_parent, should_track) =
                track_container_if_needed(&mut style, place, owner_plugin_id, parent_track_id, env);
            let p_ref = if should_track {
                next_parent.as_deref()
            } else {
                parent_track_id
            };
            let lowered_child = child.map(|ch| {
                let cplace = Siblings::default().place(place, &ch, &mut env.placed_ids);
                Box::new(lower_node_recursive(
                    *ch,
                    cplace,
                    owner_plugin_id,
                    p_ref,
                    ancestor_groups,
                    env,
                    depth.saturating_add(1),
                ))
            });
            ViewNode::Box {
                style,
                child: lowered_child,
            }
        }
        ViewNode::Row {
            mut style,
            gap,
            align,
            justify,
            wrap,
            children,
        } => {
            let (next_parent, should_track) =
                track_container_if_needed(&mut style, place, owner_plugin_id, parent_track_id, env);
            let p_ref = if should_track {
                next_parent.as_deref()
            } else {
                parent_track_id
            };
            let mut siblings = Siblings::default();
            let lowered_children = children
                .into_iter()
                .map(|ch| {
                    let cplace = siblings.place(place, &ch, &mut env.placed_ids);
                    lower_node_recursive(
                        ch,
                        cplace,
                        owner_plugin_id,
                        p_ref,
                        ancestor_groups,
                        env,
                        depth.saturating_add(1),
                    )
                })
                .collect();
            ViewNode::Row {
                style,
                gap,
                align,
                justify,
                wrap,
                children: lowered_children,
            }
        }
        ViewNode::Column {
            mut style,
            gap,
            align,
            justify,
            children,
        } => {
            let (next_parent, should_track) =
                track_container_if_needed(&mut style, place, owner_plugin_id, parent_track_id, env);
            let p_ref = if should_track {
                next_parent.as_deref()
            } else {
                parent_track_id
            };
            let mut siblings = Siblings::default();
            let lowered_children = children
                .into_iter()
                .map(|ch| {
                    let cplace = siblings.place(place, &ch, &mut env.placed_ids);
                    lower_node_recursive(
                        ch,
                        cplace,
                        owner_plugin_id,
                        p_ref,
                        ancestor_groups,
                        env,
                        depth.saturating_add(1),
                    )
                })
                .collect();
            ViewNode::Column {
                style,
                gap,
                align,
                justify,
                children: lowered_children,
            }
        }
        ViewNode::Stack {
            mut style,
            align,
            children,
        } => {
            let (next_parent, should_track) =
                track_container_if_needed(&mut style, place, owner_plugin_id, parent_track_id, env);
            let p_ref = if should_track {
                next_parent.as_deref()
            } else {
                parent_track_id
            };
            let mut siblings = Siblings::default();
            let lowered_children = children
                .into_iter()
                .map(|ch| {
                    let cplace = siblings.place(place, &ch, &mut env.placed_ids);
                    lower_node_recursive(
                        ch,
                        cplace,
                        owner_plugin_id,
                        p_ref,
                        ancestor_groups,
                        env,
                        depth.saturating_add(1),
                    )
                })
                .collect();
            ViewNode::Stack {
                style,
                align,
                children: lowered_children,
            }
        }
        ViewNode::VirtualList {
            mut id,
            scroll_id,
            total_items,
            first_item_index,
            item_keys,
            gap,
            padding,
            show_scrollbar,
            scrollbar_color,
            follows_end,
            items,
        } => {
            let is_synth = id.is_none();
            let raw_id = id.clone().unwrap_or_else(|| place.id());
            if id.is_none() {
                id = Some(raw_id.clone());
            }
            let scoped_tid = host_scoped_id(&raw_id, owner_plugin_id);
            let scoped_sid = host_scoped_id(&scroll_id, owner_plugin_id);
            env.tracked_metas.push(TrackedNodeMeta {
                context: None,
                middle: None,
                track_id: scoped_tid.clone(),
                is_synthetic: is_synth,
                owner_plugin_id: owner_plugin_id.map(str::to_owned),
                parent_track_id: parent_track_id.map(str::to_owned),
                group: None,
                disabled: false,
                focusable: false,
                cursor: None,
                role_override: None,
                name_override: None,
                has_clip: true,
                virtual_list_id: Some(scoped_sid.clone()),
            });
            let list_order = env.next_select_order;
            env.next_select_order = env.next_select_order.saturating_add(1);
            let lowered_items = items
                .into_iter()
                .enumerate()
                .map(|(idx, item)| {
                    let row_index = first_item_index.saturating_add(idx as u64);
                    let row_key = item_keys.get(idx).filter(|k| !k.is_empty()).cloned();
                    let cplace = match (own_id(&item), row_key.as_deref()) {
                        (Some(id), _) => place_of_id(place, id, &mut env.placed_ids),
                        (None, Some(k)) => place.part("key").part(k).distinct(&mut env.placed_ids),
                        (None, None) => place.part("item").nth(0, row_index),
                    };
                    let prev_vl = env.current_vlist.clone();
                    env.current_vlist = Some((list_order, scoped_sid.clone(), row_index, row_key, 0));
                    let texts_before = env.selectable_metas.len();
                    let lowered = lower_node_recursive(
                        item,
                        cplace,
                        owner_plugin_id,
                        Some(&scoped_tid),
                        ancestor_groups,
                        env,
                        depth.saturating_add(1),
                    );
                    if env.selectable_metas.len() == texts_before {
                        let (key, row_item_key) = alloc_selectable_key(env);
                        env.selectable_metas.push(SelectableMeta {
                            track_id: String::new(),
                            key,
                            row_item_key,
                            owner_plugin_id: owner_plugin_id.map(str::to_owned),
                            full_text: String::new(),
                            block_break_after: false,
                            is_bare_row: true,
                        });
                    }
                    env.current_vlist = prev_vl;
                    lowered
                })
                .collect();
            ViewNode::VirtualList {
                id,
                scroll_id,
                total_items,
                first_item_index,
                item_keys,
                gap,
                padding,
                show_scrollbar,
                scrollbar_color,
                follows_end,
                items: lowered_items,
            }
        }
        ViewNode::PluginSlot {
            mut id,
            plugin_id,
            title_badge,
            max_height,
            border_color,
            header_bg,
            header_fg,
            body_bg,
            radius,
            payload,
            fallback_text,
        } => {
            let clean_pid = sanitize_identifier(&plugin_id);
            let is_synth = id.is_none();
            let raw_id = id.clone().unwrap_or_else(|| place.id());
            if id.is_none() {
                id = Some(raw_id.clone());
            }
            let scoped_slot_id = host_scoped_id(&raw_id, owner_plugin_id);
            env.tracked_metas.push(TrackedNodeMeta {
                context: None,
                middle: None,
                track_id: scoped_slot_id.clone(),
                is_synthetic: is_synth,
                owner_plugin_id: owner_plugin_id.map(str::to_owned),
                parent_track_id: parent_track_id.map(str::to_owned),
                group: None,
                disabled: false,
                focusable: false,
                cursor: None,
                role_override: None,
                name_override: None,
                has_clip: true,
                virtual_list_id: None,
            });
            let lowered_payload = payload.map(|raw| {
                let mut bounds = env.host.untrusted_bounds;
                bounds.allow_typed_actions = false;
                // Check the plugin's own wire size and bounds before the host adds synthetic IDs.
                match decode_view_bounded(&raw.bytes, &bounds) {
                    Ok(mut decoded) => {
                        let decode_stats = decoded.stats;
                        let slot_place = Siblings::default().place(
                            place.part("slot").part(&clean_pid),
                            &decoded.view.root,
                            &mut env.placed_ids,
                        );
                        let prev_slot = env.current_plugin_slot_id.replace(scoped_slot_id.clone());
                        lower_node_in_place(
                            &mut decoded.view.root,
                            slot_place,
                            Some(&clean_pid),
                            Some(&scoped_slot_id),
                            &[],
                            env,
                            depth.saturating_add(1),
                        );
                        env.current_plugin_slot_id = prev_slot;
                        env.pre_decoded_plugins.insert(
                            scoped_slot_id.clone(),
                            PreDecodedPlugin::Ok {
                                root: Box::new(decoded.view.root),
                                stats: decode_stats,
                            },
                        );
                        UntrustedViewPayload::new(Vec::new())
                    }
                    Err(err) => {
                        eprintln!(
                            "funga-mycena: refused plugin `{clean_pid}` view ({} bytes): {err:?}",
                            raw.bytes.len()
                        );
                        env.pre_decoded_plugins
                            .insert(scoped_slot_id.clone(), PreDecodedPlugin::Err(err));
                        UntrustedViewPayload::new(Vec::new())
                    }
                }
            });
            ViewNode::PluginSlot {
                id,
                plugin_id,
                title_badge,
                max_height,
                border_color,
                header_bg,
                header_fg,
                body_bg,
                radius,
                payload: lowered_payload,
                fallback_text,
            }
        }
        ViewNode::ScrollBox {
            mut style,
            scroll_id,
            axis,
            child,
        } => {
            style.clip = true;
            let (next_parent, should_track) =
                track_container_if_needed(&mut style, place, owner_plugin_id, parent_track_id, env);
            let p_ref = if should_track {
                next_parent.as_deref()
            } else {
                parent_track_id
            };
            let lowered_child = child.map(|ch| {
                let cplace = Siblings::default().place(place, &ch, &mut env.placed_ids);
                Box::new(lower_node_recursive(
                    *ch,
                    cplace,
                    owner_plugin_id,
                    p_ref,
                    ancestor_groups,
                    env,
                    depth.saturating_add(1),
                ))
            });
            ViewNode::ScrollBox {
                style,
                scroll_id,
                axis,
                child: lowered_child,
            }
        }
        ViewNode::Child { frag_key } => {
            lower_child_fragment(&frag_key, owner_plugin_id, parent_track_id, ancestor_groups, env, depth);
            ViewNode::Child { frag_key }
        }
        ViewNode::Overlay { spec, anchor, content } => {
            let anchor_existing = node_existing_raw_id(&anchor);
            let anchor_raw = anchor_existing.clone().unwrap_or_else(|| place.id());
            let anchor_track_id = host_scoped_id(&anchor_raw, owner_plugin_id);
            let mut lowered_anchor = lower_node_recursive(
                *anchor,
                place,
                owner_plugin_id,
                parent_track_id,
                ancestor_groups,
                env,
                depth.saturating_add(1),
            );
            ensure_lowered_node_id(&mut lowered_anchor, &anchor_raw);
            let middle = spec.on_middle.clone().filter(|_| owner_plugin_id.is_none());
            if let Some(action) = spec.on_context.clone().filter(|_| owner_plugin_id.is_none()) {
                match env
                    .tracked_metas
                    .iter_mut()
                    .rev()
                    .find(|m| m.track_id == anchor_track_id)
                {
                    Some(meta) => meta.context = Some(*action),
                    None => env.tracked_metas.push(TrackedNodeMeta {
                        context: Some(*action),
                        middle: None,
                        track_id: anchor_track_id.clone(),
                        is_synthetic: anchor_existing.is_none(),
                        owner_plugin_id: None,
                        parent_track_id: parent_track_id.map(str::to_owned),
                        group: None,
                        disabled: node_is_disabled(&lowered_anchor),
                        focusable: false,
                        cursor: None,
                        role_override: None,
                        name_override: None,
                        has_clip: node_has_clip(&lowered_anchor),
                        virtual_list_id: None,
                    }),
                }
            }
            if let Some(action) = middle
                && let Some(meta) = env
                    .tracked_metas
                    .iter_mut()
                    .rev()
                    .find(|m| m.track_id == anchor_track_id)
            {
                meta.middle = Some(*action);
            }
            if env.current_overlay_id.is_some() {
                env.submenu_anchors.insert(anchor_track_id.clone());
            }
            if owner_plugin_id.is_none()
                && let Some(content_node) = content
            {
                let is_synth = spec.id.is_none();
                let overlay_id = spec
                    .id
                    .clone()
                    .unwrap_or_else(|| format!("{SYNTH_OV_PREFIX}{}", place.id()));
                let next_depth = if env.current_overlay_id.is_some() {
                    env.current_overlay_depth.saturating_add(1)
                } else {
                    0
                };
                let content_place = match &spec.id {
                    Some(id) => place_of_id(place, id, &mut env.placed_overlay_ids),
                    None => place.part("overlay"),
                };
                env.pending_overlays.push(PendingOverlay {
                    overlay_id,
                    is_synthetic_id: is_synth,
                    owner_plugin_id: None,
                    owner_slot_track_id: None,
                    anchor_track_id,
                    parent_overlay_id: env.current_overlay_id.clone(),
                    nesting_depth: next_depth,
                    place: content_place,
                    scope: env.current_scope.clone(),
                    spec,
                    content: *content_node,
                });
            }
            lowered_anchor
        }
        ViewNode::Tooltip { spec, content, child } => {
            let trigger_existing = node_existing_raw_id(&child);
            let trigger_raw = trigger_existing.clone().unwrap_or_else(|| place.part("tip").id());
            let trigger_track_id = host_scoped_id(&trigger_raw, owner_plugin_id);
            let is_synth = trigger_existing.is_none();

            let mut lowered_child = lower_node_recursive(
                *child,
                place.part("tip"),
                owner_plugin_id,
                parent_track_id,
                ancestor_groups,
                env,
                depth.saturating_add(1),
            );
            ensure_lowered_node_id(&mut lowered_child, &trigger_raw);
            if !env.tracked_metas.iter().any(|m| m.track_id == trigger_track_id) {
                env.tracked_metas.push(TrackedNodeMeta {
                    context: None,
                    middle: None,
                    track_id: trigger_track_id.clone(),
                    is_synthetic: is_synth,
                    owner_plugin_id: owner_plugin_id.map(str::to_owned),
                    parent_track_id: parent_track_id.map(str::to_owned),
                    group: None,
                    disabled: node_is_disabled(&lowered_child),
                    focusable: false,
                    cursor: None,
                    role_override: None,
                    name_override: None,
                    has_clip: node_has_clip(&lowered_child),
                    virtual_list_id: None,
                });
            }

            let dismissed = env.host.dismissed_tooltip_anchors.contains(&trigger_track_id);
            let active_since = if dismissed {
                None
            } else {
                env.host.hover.since.get(&trigger_track_id).copied().or_else(|| {
                    if env.host.last_input_was_keyboard {
                        env.host.focus_since.get(&trigger_track_id).copied()
                    } else {
                        None
                    }
                })
            };

            if let Some(since) = active_since {
                let effective_delay_ms = if owner_plugin_id.is_some() {
                    spec.delay_ms.max(UNTRUSTED_MIN_TOOLTIP_DELAY_MS)
                } else {
                    spec.delay_ms
                };
                let ready_at = since.saturating_add(u64::from(effective_delay_ms));
                if env.now_ms < ready_at {
                    env.pending_deadlines.push(PendingDeadline::full(ready_at));
                } else {
                    let allowed_node: Option<(ViewNode, String)> = match content {
                        TooltipContent::Text(s) => {
                            let displayed = match owner_plugin_id {
                                Some(pid) => format!("{pid}: {s}"),
                                None => s,
                            };
                            let label = displayed.clone();
                            let box_node = ViewNode::Box {
                                style: ContainerStyle {
                                    bg: Some(env.host.theme.panel),
                                    border: Some(Border::new(1.0, env.host.theme.border)),
                                    radius: Radius::all(8.0),
                                    padding: Edges::xy(8.0, 4.0),
                                    ..Default::default()
                                },
                                child: Some(Box::new(ViewNode::Text {
                                    id: None,
                                    text: displayed,
                                    size: 12.0,
                                    weight: FontWeight::Regular,
                                    family: FontFamily::Sans,
                                    color: env.host.theme.fg,
                                    overflow: TextOverflow::Wrap,
                                    max_lines: Some(3),
                                    italic: false,
                                    font_stack: Vec::new(),
                                    line_height: None,
                                    letter_spacing: 0.0,
                                    tabular_nums: false,
                                    underline: false,
                                    strikethrough: false,
                                    white_space: WhiteSpace::Normal,
                                })),
                            };
                            Some((box_node, label))
                        }
                        TooltipContent::View(v) => {
                            if owner_plugin_id.is_none() {
                                Some((*v, spec.accessible_name.clone().unwrap_or_default()))
                            } else {
                                None
                            }
                        }
                    };
                    if let Some((tt_node, tt_label)) = allowed_node {
                        let ov_id = format!("tooltip:{trigger_track_id}");
                        let next_depth = if env.current_overlay_id.is_some() {
                            env.current_overlay_depth.saturating_add(1)
                        } else {
                            0
                        };
                        env.pending_overlays.push(PendingOverlay {
                            overlay_id: ov_id,
                            is_synthetic_id: false,
                            owner_plugin_id: owner_plugin_id.map(str::to_owned),
                            owner_slot_track_id: if owner_plugin_id.is_some() {
                                env.current_plugin_slot_id.clone()
                            } else {
                                None
                            },
                            anchor_track_id: trigger_track_id,
                            parent_overlay_id: env.current_overlay_id.clone(),
                            nesting_depth: next_depth,
                            place: place.part("tip").part("shown"),
                            scope: env.current_scope.clone(),
                            spec: OverlaySpec {
                                id: None,
                                side: spec.side,
                                align: spec.align,
                                offset: spec.offset,
                                kind: OverlayKind::Tooltip,
                                flip_horizontal: true,
                                trap_focus: false,
                                anchor_to_caret: None,
                                on_dismiss: None,
                                backdrop: None,
                                on_context: None,
                                on_middle: None,
                                role: Some("tooltip".to_owned()),
                                accessible_name: Some(spec.accessible_name.unwrap_or(tt_label)),
                            },
                            content: tt_node,
                        });
                    }
                }
            }
            lowered_child
        }
        ViewNode::Drag { spec, child } => {
            let existing_raw = spec.id.clone().or_else(|| node_existing_raw_id(&child));
            let is_synth = existing_raw.is_none();
            let raw_id = existing_raw.unwrap_or_else(|| place.part("drag").id());
            let track_id = host_scoped_id(&raw_id, owner_plugin_id);
            let child_disabled = node_is_disabled(&child);
            let child_has_clip = node_has_clip(&child);

            let default_role = match spec.cursor {
                Some(CursorShape::ColResize | CursorShape::RowResize) => "separator",
                _ => "button",
            };
            let role_override = Some(spec.role.unwrap_or_else(|| default_role.to_owned()));
            let name_override = Some(spec.accessible_name.unwrap_or_else(|| spec.tag.clone()));

            env.tracked_metas.push(TrackedNodeMeta {
                context: None,
                middle: None,
                track_id: track_id.clone(),
                is_synthetic: is_synth,
                owner_plugin_id: owner_plugin_id.map(str::to_owned),
                parent_track_id: parent_track_id.map(str::to_owned),
                group: None,
                disabled: child_disabled,
                focusable: true,
                cursor: spec.cursor.or(Some(CursorShape::Grab)),
                role_override,
                name_override,
                has_clip: child_has_clip,
                virtual_list_id: None,
            });
            if owner_plugin_id.is_none() {
                let local_id = unscope_id(env.current_scope.as_deref(), &track_id);
                env.drag_metas.push(DragMeta {
                    track_id: track_id.clone(),
                    local_id,
                    tag: spec.tag,
                    target: spec.target,
                    threshold_px: spec.threshold_px.max(0.0),
                    cursor: spec.cursor,
                    disabled: child_disabled,
                });
            }

            let cplace = place.part("drag");
            let mut lowered_child = lower_node_recursive(
                *child,
                cplace,
                owner_plugin_id,
                Some(&track_id),
                ancestor_groups,
                env,
                depth.saturating_add(1),
            );
            ensure_lowered_node_id(&mut lowered_child, &raw_id);
            lowered_child
        }
        ViewNode::Selectable { enabled, child } => {
            let prev = env.in_selectable;
            env.in_selectable = enabled;
            let lowered = lower_node_recursive(
                *child,
                place,
                owner_plugin_id,
                parent_track_id,
                ancestor_groups,
                env,
                depth.saturating_add(1),
            );
            env.in_selectable = prev;
            lowered
        }
        ViewNode::Text {
            mut id,
            text,
            size,
            weight,
            family,
            color,
            overflow,
            max_lines,
            italic,
            font_stack,
            line_height,
            letter_spacing,
            tabular_nums,
            underline,
            strikethrough,
            white_space,
        } => {
            if env.in_selectable {
                let is_synth = id.is_none();
                let raw_id = id.clone().unwrap_or_else(|| place.part("text").id());
                if id.is_none() {
                    id = Some(raw_id.clone());
                }
                let scoped = host_scoped_id(&raw_id, owner_plugin_id);
                env.tracked_metas.push(TrackedNodeMeta {
                    context: None,
                    middle: None,
                    track_id: scoped.clone(),
                    is_synthetic: is_synth,
                    owner_plugin_id: owner_plugin_id.map(str::to_owned),
                    parent_track_id: parent_track_id.map(str::to_owned),
                    group: None,
                    disabled: false,
                    focusable: false,
                    cursor: Some(CursorShape::Text),
                    role_override: None,
                    name_override: None,
                    has_clip: false,
                    virtual_list_id: None,
                });
                let (key, row_item_key) = alloc_selectable_key(env);
                env.selectable_metas.push(SelectableMeta {
                    is_bare_row: false,
                    track_id: scoped,
                    key,
                    row_item_key,
                    owner_plugin_id: owner_plugin_id.map(str::to_owned),
                    full_text: text.clone(),
                    block_break_after: true,
                });
            }
            ViewNode::Text {
                id,
                text,
                size,
                weight,
                family,
                color,
                overflow,
                max_lines,
                italic,
                font_stack,
                line_height,
                letter_spacing,
                tabular_nums,
                underline,
                strikethrough,
                white_space,
            }
        }
        ViewNode::RichText {
            mut id,
            spans,
            default_size,
            default_weight,
            default_family,
            default_color,
            overflow,
            max_lines,
            default_italic,
            default_font_stack,
            line_height,
            default_letter_spacing,
            default_tabular_nums,
            default_underline,
            default_strikethrough,
            white_space,
        } => {
            if env.in_selectable {
                let is_synth = id.is_none();
                let raw_id = id.clone().unwrap_or_else(|| place.part("text").id());
                if id.is_none() {
                    id = Some(raw_id.clone());
                }
                let scoped = host_scoped_id(&raw_id, owner_plugin_id);
                env.tracked_metas.push(TrackedNodeMeta {
                    context: None,
                    middle: None,
                    track_id: scoped.clone(),
                    is_synthetic: is_synth,
                    owner_plugin_id: owner_plugin_id.map(str::to_owned),
                    parent_track_id: parent_track_id.map(str::to_owned),
                    group: None,
                    disabled: false,
                    focusable: false,
                    cursor: Some(CursorShape::Text),
                    role_override: None,
                    name_override: None,
                    has_clip: false,
                    virtual_list_id: None,
                });
                let full_text: String = spans.iter().map(|s| s.text.as_str()).collect();
                let (key, row_item_key) = alloc_selectable_key(env);
                env.selectable_metas.push(SelectableMeta {
                    is_bare_row: false,
                    track_id: scoped,
                    key,
                    row_item_key,
                    owner_plugin_id: owner_plugin_id.map(str::to_owned),
                    full_text,
                    block_break_after: true,
                });
            }
            ViewNode::RichText {
                id,
                spans,
                default_size,
                default_weight,
                default_family,
                default_color,
                overflow,
                max_lines,
                default_italic,
                default_font_stack,
                line_height,
                default_letter_spacing,
                default_tabular_nums,
                default_underline,
                default_strikethrough,
                white_space,
            }
        }
        ViewNode::Links {
            id,
            links,
            on_link,
            child,
        } => {
            let existing_raw = id.or_else(|| node_existing_raw_id(&child));
            let is_synth = existing_raw.is_none();
            let cplace = place.part("links");
            let mut lowered_child = lower_node_recursive(
                *child,
                cplace,
                owner_plugin_id,
                parent_track_id,
                ancestor_groups,
                env,
                depth.saturating_add(1),
            );
            // A child without an id of its own may have been given one below, as selectable text is. The
            // links go by that one: under another they would belong to nothing on the screen.
            let raw_id = existing_raw
                .or_else(|| node_existing_raw_id(&lowered_child))
                .unwrap_or_else(|| place.part("links").id());
            let track_id = host_scoped_id(&raw_id, owner_plugin_id);
            ensure_lowered_node_id(&mut lowered_child, &raw_id);

            let span_texts = extract_span_texts(&lowered_child);
            // Parse every link target once with WHATWG `url`; unparseable or disallowed schemes
            // are dropped so they are never clickable, hoverable, underlined, or focusable.
            let mut parsed_links: Vec<ParsedSpanLink> = Vec::with_capacity(links.len());
            for mut link in links {
                let parsed_opt = if owner_plugin_id.is_some() {
                    parse_safe_link_url(&link.target)
                } else {
                    parse_trusted_link_url(&link.target)
                };
                let Some(parsed) = parsed_opt else {
                    continue;
                };
                link.target = parsed.canonical;
                parsed_links.push(ParsedSpanLink {
                    span_link: link,
                    host_ascii: parsed.host_ascii,
                    display_url: parsed.display_url,
                });
            }
            if parsed_links.is_empty() {
                return lowered_child;
            }

            // Apply hover color/bg overrides onto matching span & show host address tooltip for foreign links.
            for pl in &parsed_links {
                let link = &pl.span_link;
                let is_hov = env
                    .host
                    .hover
                    .link
                    .as_ref()
                    .is_some_and(|(tid, idx)| tid == &track_id && *idx == link.span_index);
                if is_hov {
                    apply_link_hover_style(&mut lowered_child, link.span_index, &link.hover_style);
                    if owner_plugin_id.is_some() {
                        let host_line = format!("{}{}", env.host.foreign_link_strings.host_prefix, pl.host_ascii);
                        let tt_label = format!("{host_line} · {}", pl.display_url);
                        let tt_node = ViewNode::Column {
                            style: ContainerStyle {
                                bg: Some(env.host.theme.panel),
                                border: Some(Border::new(1.0, env.host.theme.border)),
                                radius: Radius::all(8.0),
                                padding: Edges::xy(8.0, 5.0),
                                max_width: Some(360.0),
                                ..Default::default()
                            },
                            gap: 2.0,
                            align: crate::proto::Align::Start,
                            justify: crate::proto::Justify::Start,
                            children: vec![
                                ViewNode::Text {
                                    id: None,
                                    text: host_line,
                                    size: 12.0,
                                    weight: FontWeight::Bold,
                                    family: FontFamily::Mono,
                                    color: env.host.theme.warning,
                                    overflow: TextOverflow::Wrap,
                                    max_lines: Some(1),
                                    italic: false,
                                    font_stack: Vec::new(),
                                    line_height: None,
                                    letter_spacing: 0.0,
                                    tabular_nums: false,
                                    underline: false,
                                    strikethrough: false,
                                    white_space: WhiteSpace::Normal,
                                },
                                ViewNode::Text {
                                    id: None,
                                    text: pl.display_url.clone(),
                                    size: 11.0,
                                    weight: FontWeight::Regular,
                                    family: FontFamily::Mono,
                                    color: env.host.theme.muted,
                                    overflow: TextOverflow::Wrap,
                                    max_lines: Some(2),
                                    italic: false,
                                    font_stack: Vec::new(),
                                    line_height: None,
                                    letter_spacing: 0.0,
                                    tabular_nums: false,
                                    underline: false,
                                    strikethrough: false,
                                    white_space: WhiteSpace::Normal,
                                },
                            ],
                        };
                        env.pending_overlays.push(PendingOverlay {
                            overlay_id: format!("tooltip:link:{track_id}:{}", link.span_index),
                            is_synthetic_id: false,
                            owner_plugin_id: None,
                            owner_slot_track_id: None,
                            anchor_track_id: track_id.clone(),
                            parent_overlay_id: env.current_overlay_id.clone(),
                            nesting_depth: env.current_overlay_depth,
                            place: place.part("links").part("preview"),
                            scope: env.current_scope.clone(),
                            spec: OverlaySpec {
                                id: None,
                                side: OverlaySide::Bottom,
                                align: OverlayAlign::Start,
                                offset: 6.0,
                                kind: OverlayKind::Tooltip,
                                flip_horizontal: true,
                                trap_focus: false,
                                anchor_to_caret: None,
                                on_dismiss: None,
                                backdrop: None,
                                on_context: None,
                                on_middle: None,
                                role: Some("tooltip".to_owned()),
                                accessible_name: Some(tt_label),
                            },
                            content: tt_node,
                        });
                    }
                }
            }

            if !env.tracked_metas.iter().any(|m| m.track_id == track_id) {
                env.tracked_metas.push(TrackedNodeMeta {
                    context: None,
                    middle: None,
                    track_id: track_id.clone(),
                    is_synthetic: is_synth,
                    owner_plugin_id: owner_plugin_id.map(str::to_owned),
                    parent_track_id: parent_track_id.map(str::to_owned),
                    group: None,
                    disabled: false,
                    focusable: false,
                    cursor: None,
                    role_override: None,
                    name_override: None,
                    has_clip: false,
                    virtual_list_id: None,
                });
            }
            let local_id = if owner_plugin_id.is_none() {
                unscope_id(env.current_scope.as_deref(), &track_id)
            } else {
                track_id.clone()
            };
            env.link_metas.push(LinkMeta {
                track_id,
                local_id,
                is_synthetic: is_synth,
                owner_plugin_id: owner_plugin_id.map(str::to_owned),
                links: parsed_links,
                on_link: if owner_plugin_id.is_none() { on_link } else { None },
                span_texts,
            });
            lowered_child
        }
        ViewNode::TextField { config, child } => {
            if owner_plugin_id.is_some() {
                return ViewNode::Spacer { grow: 0.0, min_px: 0.0 };
            }
            let cplace = place.part("field");
            let mut lowered_child = lower_node_recursive(
                *child,
                cplace,
                owner_plugin_id,
                parent_track_id,
                ancestor_groups,
                env,
                depth.saturating_add(1),
            );
            apply_text_field_auto_grow(&mut lowered_child, &config, env.host.measurer.as_ref());
            if let Some(raw_id) = node_existing_raw_id(&lowered_child)
                && (config.role.is_some() || config.accessible_name.is_some())
            {
                let tid = host_scoped_id(&raw_id, owner_plugin_id);
                env.tracked_metas.push(TrackedNodeMeta {
                    context: None,
                    middle: None,
                    track_id: tid,
                    is_synthetic: false,
                    owner_plugin_id: None,
                    parent_track_id: parent_track_id.map(str::to_owned),
                    group: None,
                    disabled: node_is_disabled(&lowered_child),
                    focusable: true,
                    cursor: Some(CursorShape::Text),
                    role_override: config.role.clone(),
                    name_override: config.accessible_name.clone(),
                    has_clip: false,
                    virtual_list_id: None,
                });
            }
            if config.min_height.is_some() || config.max_height.is_some() {
                let scroll_id = node_existing_raw_id(&lowered_child)
                    .map(|rid| format!("{}{rid}", super::FIELD_SCROLL_PREFIX))
                    .unwrap_or_else(|| format!("{}{}", super::FIELD_SCROLL_PREFIX, place.id()));
                ViewNode::ScrollBox {
                    style: ContainerStyle {
                        min_height: config.min_height,
                        max_height: config.max_height,
                        clip: true,
                        ..Default::default()
                    },
                    scroll_id,
                    axis: ScrollAxis::Y,
                    child: Some(Box::new(lowered_child)),
                }
            } else {
                lowered_child
            }
        }
        ViewNode::Motion { spec, child } => {
            let existing_raw = spec.id.clone().or_else(|| node_existing_raw_id(&child));
            let is_synth = existing_raw.is_none();
            let raw_id = existing_raw.unwrap_or_else(|| place.part("motion").id());
            let track_id = host_scoped_id(&raw_id, owner_plugin_id);
            let cplace = place.part("motion");
            let mut lowered_child = lower_node_recursive(
                *child,
                cplace,
                owner_plugin_id,
                Some(&track_id),
                ancestor_groups,
                env,
                depth.saturating_add(1),
            );
            ensure_lowered_node_id(&mut lowered_child, &raw_id);

            let has_a11y = spec.role.is_some() || spec.accessible_name.is_some();
            if !env.tracked_metas.iter().any(|m| m.track_id == track_id) || has_a11y {
                env.tracked_metas.push(TrackedNodeMeta {
                    context: None,
                    middle: None,
                    track_id: track_id.clone(),
                    is_synthetic: is_synth && !has_a11y,
                    owner_plugin_id: owner_plugin_id.map(str::to_owned),
                    parent_track_id: parent_track_id.map(str::to_owned),
                    group: None,
                    disabled: node_is_disabled(&lowered_child),
                    focusable: false,
                    cursor: None,
                    role_override: spec.role.clone(),
                    name_override: spec.accessible_name.clone(),
                    has_clip: node_has_clip(&lowered_child),
                    virtual_list_id: None,
                });
            }

            // 1. Property transitions (native views only; disabled when reduce_motion is true).
            if owner_plugin_id.is_none() && !env.host.reduce_motion {
                for tr in &spec.transitions {
                    let Some(target_val) = extract_transition_val(&lowered_child, tr.property) else {
                        continue;
                    };
                    let key = (track_id.clone(), tr.property);
                    let prev_target = env.host.transition_targets.get(&key).copied();
                    let prev_active = env.host.active_transitions.get(&key).copied();

                    let current_val = prev_active
                        .map(|a| eval_active_transition(a, env.now_ms))
                        .or(prev_target)
                        .unwrap_or(target_val);

                    let active_opt = if let Some(pt) = prev_target
                        && pt != target_val
                        && tr.duration_ms > 0
                    {
                        Some(ActiveTransition {
                            from: current_val,
                            to: target_val,
                            start_ms: env.now_ms,
                            duration_ms: tr.duration_ms,
                            curve: tr.curve,
                        })
                    } else if let Some(a) = prev_active
                        && env.now_ms < a.start_ms.saturating_add(u64::from(a.duration_ms))
                    {
                        Some(a)
                    } else {
                        None
                    };

                    env.next_transition_targets.insert(key.clone(), target_val);
                    if let Some(active) = active_opt {
                        let end_ms = active.start_ms.saturating_add(u64::from(active.duration_ms));
                        let displayed = eval_active_transition(active, env.now_ms);
                        apply_transition_val(&mut lowered_child, tr.property, displayed);
                        if env.now_ms < end_ms {
                            let next_tick = env.now_ms.saturating_add(MOTION_MIN_FRAME_MS).min(end_ms);
                            env.pending_deadlines.push(PendingDeadline::full(next_tick));
                            env.next_active_transitions.insert(key, active);
                        }
                    }
                }
            }

            // 2. Repeating stepped animation loops (host clock; disabled under reduce_motion).
            if let Some(anim) = spec.anim_loop {
                match anim {
                    MotionLoop::Pulse {
                        period_ms,
                        steps,
                        min_opacity,
                        max_opacity,
                    } => {
                        let (alpha, next_wake) = stepped_pulse_state(
                            env.now_ms,
                            period_ms,
                            steps,
                            min_opacity,
                            max_opacity,
                            env.host.reduce_motion,
                        );
                        if let Some(w) = next_wake {
                            env.pending_deadlines.push(PendingDeadline::visible_full(w, track_id));
                        }
                        apply_group_or_leaf_opacity(&mut lowered_child, alpha);
                    }
                }
            }
            lowered_child
        }
        node @ (ViewNode::Icon { .. }
        | ViewNode::Circle { .. }
        | ViewNode::Divider { .. }
        | ViewNode::Spacer { .. }
        | ViewNode::TextInput { .. }
        | ViewNode::Image { .. }) => node,
    }
}

fn track_container_if_needed(
    style: &mut ContainerStyle,
    place: Place,
    owner_plugin_id: Option<&str>,
    parent_track_id: Option<&str>,
    env: &mut LowerEnv<'_>,
) -> (Option<String>, bool) {
    if style.id.is_none() && !style.clip && style.action.is_none() && !style.focusable {
        return (None, false);
    }
    let is_synth = style.id.is_none();
    let raw_id = style.id.clone().unwrap_or_else(|| place.id());
    if style.id.is_none() {
        style.id = Some(raw_id.clone());
    }
    let scoped = host_scoped_id(&raw_id, owner_plugin_id);
    // Avoid duplicating a TrackedNodeMeta if an enclosing StateWrap already registered this exact ID.
    if parent_track_id == Some(scoped.as_str()) {
        return (Some(scoped), true);
    }
    env.tracked_metas.push(TrackedNodeMeta {
        context: None,
        middle: None,
        track_id: scoped.clone(),
        is_synthetic: is_synth,
        owner_plugin_id: owner_plugin_id.map(str::to_owned),
        parent_track_id: parent_track_id.map(str::to_owned),
        group: None,
        disabled: style.disabled,
        focusable: style.focusable,
        cursor: None,
        role_override: None,
        name_override: None,
        has_clip: style.clip,
        virtual_list_id: None,
    });
    (Some(scoped), true)
}
