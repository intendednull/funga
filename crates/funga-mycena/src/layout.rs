//! Pure deterministic two-pass measure + place layout engine producing a [`DisplayList`].
//!
//! Guarantees:
//! - Non-finite or out-of-range coordinates are sanitized (`[0.0, 32_768.0]`) and counted.
//! - Box edges snap to integer logical pixels so `+0.5` hairlines remain crisp.
//! - Two-pass flex allocates fixed-size items before `.grow(w)` children so ellipsized titles
//!   never push trailing action buttons out of the viewport.
//! - Every emitted [`HitBox`] is intersected with the active clip rect (empty intersection emits
//!   no `HitBox`), preventing clickjacking from clipped untrusted fragments.
//! - Untrusted [`ViewNode::PluginSlot`] chrome renders strictly outside the
//!   clipped content rect, prefixes untrusted IDs with `plugin:<id>:`, clamps `Stack` children,
//!   and drops any forged `ActionTarget::Typed`.

use crate::color::Color;
use crate::field::{FieldFont, FieldScroll, PlacedField};
use crate::font::{
    TextMeasurer, TextStyle, WrapOptions, css_line_box_baseline, truncate_ellipsis, truncate_ellipsis_styled,
    wrap_text, wrap_text_styled,
};
pub use crate::proto::Rect;
use crate::proto::{
    ActionTarget, Align, Border, BorderSides, BorderStyle, BoundedDecodeError, BoundedDecodeResult, ContainerStyle,
    CursorShape, DecodeStats, DisplayList, DrawCmd, Edges, FocusState, FocusedInputRect, FontFamily, FontWeight,
    HitBox, IconShape, IconSource, Insets, Justify, MAX_COORD_PX, OwnerFacts, Radius, ScrollAxis, ScrollMetrics,
    SemanticBox, SignedEdges, TextOverflow, TextSpan, View, ViewBounds, ViewNode, ViewportClass, WhiteSpace,
    WindowSize, decode_view_bounded, normalize_gradient_stops, sanitize_identifier,
};
use crate::theme::{EmbeddedSlotChrome, Theme, ViewportBreakpoints};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

const MAX_LAYOUT_DEPTH: usize = 96;
const MAX_LAYOUT_NODES: usize = 16_384;
const MAX_MEASURE_NODES: usize = 65_536;
/// Overlay scrollbar thumb width (4px pill inset 2px from container edge, taking zero content width).
const SCROLLBAR_THUMB_WIDTH_PX: f32 = 4.0;
const SCROLLBAR_INSET_PX: f32 = 2.0;
const SCROLLBAR_MIN_THUMB_PX: f32 = 24.0;
const PLUGIN_HEADER_HEIGHT_PX: f32 = 26.0;
/// Default maximum height in logical pixels enforced on any [`ViewNode::PluginSlot`] when the app
/// does not pass `.max_height(..)`, preventing an untrusted plugin from pushing host chrome offscreen.
pub const DEFAULT_PLUGIN_SLOT_MAX_HEIGHT_PX: f32 = 480.0;
const PLUGIN_FALLBACK_SHIELD_SIZE_PX: f32 = 13.0;
const PLUGIN_FALLBACK_SHIELD_GAP_PX: f32 = 6.0;
const MAX_INLINE_PILL_PAD_X: f32 = 16.0;
const MAX_INLINE_PILL_PAD_Y: f32 = 2.0;
const RICH_PILL_MIN_LINE_ADVANCE_PX: f32 = 23.0;

fn plugin_header_diamond_shape() -> IconShape {
    IconShape::stroke(vec!["M12 3L21 12L12 21L3 12Z".to_owned()]).with_stroke_width(2.0)
}

fn plugin_fallback_shield_shape() -> IconShape {
    IconShape::stroke(vec![
        "M12 3L19 6V12C19 16.5 16 19.5 12 21C8 19.5 5 16.5 5 12V6Z".to_owned(),
    ])
    .with_stroke_width(2.0)
}

/// Pre-validated, host-lowered plugin payload passed through [`LayoutExtras`] so original plugin
/// wire bytes are checked against `ViewBounds::max_wire_bytes` before the host adds synthetic IDs.
#[derive(Debug, Clone)]
#[cfg_attr(not(feature = "host"), allow(dead_code))]
pub(crate) enum PreDecodedPlugin {
    Ok { root: Box<ViewNode>, stats: DecodeStats },
    Err(BoundedDecodeError),
}

/// What the height of a list's item has to do with the list's own. A list changes its height with every
/// line typed into an input box under it; only what this says must then be measured again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum HeightUse {
    /// Nothing: texts, and boxes around them.
    None,
    /// Something in it is cut at the list's height. That shows only if the item is as high as the list.
    Capped,
    /// It fills the list, or a share of it.
    Fills,
}

impl VirtualItemMeasureEntry {
    fn holds_at(&self, avail_h: f32) -> bool {
        f32_key_bits(self.avail_h) == f32_key_bits(avail_h)
            || match self.height_use {
                HeightUse::None => true,
                HeightUse::Capped => self.height < self.avail_h && self.height < avail_h,
                HeightUse::Fills => false,
            }
    }
}

/// Cached measured height for one keyed item inside a [`ViewNode::VirtualList`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct VirtualItemMeasureEntry {
    pub(crate) content_hash: u64,
    pub(crate) width_bits: u32,
    /// The list's height when this was measured, and what the item takes from it.
    pub(crate) avail_h: f32,
    pub(crate) height_use: HeightUse,
    pub(crate) scale_bits: u32,
    pub(crate) font_gen: u64,
    pub(crate) height: f32,
}

/// Incremental per-item height cache for [`ViewNode::VirtualList`], keyed by
/// `(scoped_scroll_id, item_key)` and invalidated per item whenever its content hash/revision,
/// list inner width or height, display scale factor, or host font generation changes. The host clears it when
/// it learns the size of an image, which an item may take its own from.
#[derive(Debug, Clone, Default)]
pub(crate) struct VirtualListMeasureCache {
    lists: HashMap<String, HashMap<String, VirtualItemMeasureEntry>>,
    font_gen: u64,
}

#[allow(dead_code)]
impl VirtualListMeasureCache {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn font_generation(&self) -> u64 {
        self.font_gen
    }

    pub(crate) fn forget(&mut self, removed: impl Fn(&str) -> bool) {
        self.lists.retain(|id, _| !removed(id));
    }

    pub(crate) fn bump_font_generation(&mut self) {
        self.font_gen = self.font_gen.saturating_add(1);
        self.lists.clear();
    }

    pub(crate) fn clear(&mut self) {
        self.lists.clear();
    }

    pub(crate) fn len(&self) -> usize {
        self.lists.values().map(HashMap::len).sum()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

#[inline]
fn fnv1a_bytes(mut h: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(FNV_PRIME);
    }
    h
}

#[inline]
fn fnv1a_u64(h: u64, v: u64) -> u64 {
    fnv1a_bytes(h, &v.to_le_bytes())
}

pub(crate) fn hash_view_node_with_scratch(node: &ViewNode, scratch: &mut Vec<u8>) -> u64 {
    scratch.clear();
    node.encode_iterative(scratch);
    fnv1a_bytes(FNV_OFFSET_BASIS, scratch)
}

/// Optional host-supplied tables passed to [`layout_with_extras`] without altering [`LayoutInput`].
#[derive(Default)]
pub struct LayoutExtras<'a> {
    pub host_icons: Option<&'a BTreeMap<String, IconShape>>,
    pub image_sizes: Option<&'a BTreeMap<String, (u32, u32)>>,
    pub scroll_xy: Option<&'a BTreeMap<String, (f32, f32)>>,
    pub(crate) pre_decoded_plugins: Option<&'a BTreeMap<String, PreDecodedPlugin>>,
    pub(crate) vlist_measure_cache: Option<&'a RefCell<VirtualListMeasureCache>>,
    pub(crate) child_view_hashes: Option<&'a BTreeMap<String, u64>>,
    pub(crate) shared_child_views: Option<&'a BTreeMap<String, Arc<ViewNode>>>,
    pub(crate) copy_target_ids: Option<&'a BTreeSet<String>>,
    /// How far the fields are scrolled.
    pub(crate) field_scrolls: Option<&'a BTreeMap<String, FieldScroll>>,
    /// Theme used for scrollbars and input selection fills.
    pub theme: Option<&'a Theme>,
    /// Viewport width thresholds for [`ViewportClass`].
    pub breakpoints: Option<ViewportBreakpoints>,
    /// Configurable header prefix and fallback text for embedded slots.
    pub embedded_chrome: Option<&'a EmbeddedSlotChrome>,
}

impl<'a> LayoutExtras<'a> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_host_icons(mut self, host_icons: &'a BTreeMap<String, IconShape>) -> Self {
        self.host_icons = Some(host_icons);
        self
    }

    pub fn with_image_sizes(mut self, image_sizes: &'a BTreeMap<String, (u32, u32)>) -> Self {
        self.image_sizes = Some(image_sizes);
        self
    }

    pub fn with_scroll_xy(mut self, scroll_xy: Option<&'a BTreeMap<String, (f32, f32)>>) -> Self {
        self.scroll_xy = scroll_xy;
        self
    }

    pub fn with_theme(mut self, theme: &'a Theme) -> Self {
        self.theme = Some(theme);
        self
    }

    pub fn with_breakpoints(mut self, breakpoints: ViewportBreakpoints) -> Self {
        self.breakpoints = Some(breakpoints);
        self
    }

    pub fn with_embedded_chrome(mut self, embedded_chrome: &'a EmbeddedSlotChrome) -> Self {
        self.embedded_chrome = Some(embedded_chrome);
        self
    }
}

/// Exact layout-pass geometry for a `ViewNode::ScrollBox`.
#[derive(Debug, Clone, PartialEq)]
pub struct ScrollBoxLayoutInfo {
    pub scroll_id: String,
    pub viewport_rect: Rect,
    pub content_width: f32,
    pub content_height: f32,
    pub max_scroll_x: f32,
    pub max_scroll_y: f32,
    pub axis: ScrollAxis,
}

#[inline]
fn is_wrap_row(node: &ViewNode) -> bool {
    matches!(node, ViewNode::Row { wrap: true, .. })
}

/// If non-wrapping fixed siblings exceed `inner_aw`, shrink fixed `Row { wrap: true }` siblings
/// proportionally to fit the remaining width so their multi-line wrapped height is measured
/// accurately and siblings never overflow their parent container.
fn constrain_fixed_wrap_widths(
    children: &[ViewNode],
    sizes: &[Size],
    inner_aw: f32,
    total_gaps: f32,
) -> Option<Vec<(usize, f32)>> {
    let mut fixed_sum = total_gaps;
    let mut non_wrap_sum = total_gaps;
    let mut wrap_natural_sum = 0.0_f32;
    let mut wrap_indices = Vec::new();
    for (idx, ch) in children.iter().enumerate() {
        if node_flex_bounds(ch, true).0 > 0.0 {
            continue;
        }
        let m = node_margin(ch);
        let w = sizes.get(idx).map(|s| s.w).unwrap_or(0.0) + m.left + m.right;
        fixed_sum += w;
        if is_wrap_row(ch) {
            wrap_natural_sum += w;
            wrap_indices.push((idx, w));
        } else {
            non_wrap_sum += w;
        }
    }
    if wrap_indices.is_empty() || fixed_sum <= inner_aw + 0.01 {
        return None;
    }
    let avail_for_wrap = (inner_aw - non_wrap_sum).max(0.0);
    let mut allocs = Vec::with_capacity(wrap_indices.len());
    for (idx, nat_w) in wrap_indices {
        let share = if wrap_natural_sum > 0.0 {
            (avail_for_wrap * (nat_w / wrap_natural_sum)).min(nat_w)
        } else {
            0.0
        };
        allocs.push((idx, share));
    }
    Some(allocs)
}

// ========================================================================= Sanitization & snapping

mod sanitize_helpers {
    use super::{MAX_COORD_PX, Rect};

    /// Sanitize a non-negative pixel length/size into `[0.0, 32_768.0]`, mapping non-finite to `0.0`.
    pub fn sanitize_px(v: f32) -> f32 {
        if v.is_finite() { v.clamp(0.0, MAX_COORD_PX) } else { 0.0 }
    }

    /// Sanitize a signed pixel coordinate into `[-32_768.0, 32_768.0]`, mapping non-finite to `0.0`.
    pub fn sanitize_signed_px(v: f32) -> f32 {
        if v.is_finite() {
            v.clamp(-MAX_COORD_PX, MAX_COORD_PX)
        } else {
            0.0
        }
    }

    /// Sanitize a `(lo, hi)` pixel bound pair, guaranteeing `lo <= hi` and both in `[0.0, 32_768.0]`.
    #[cfg(feature = "internals")]
    pub fn sanitize_bounds(lo: f32, hi: f32) -> (f32, f32) {
        let lo_s = sanitize_px(lo);
        let hi_s = sanitize_px(hi);
        if lo_s > hi_s { (hi_s, hi_s) } else { (lo_s, hi_s) }
    }

    /// Snap a rectangle's edges to integer logical pixels (`x0 = round(x)`, `w = round(x + w) - x0`).
    pub fn snap_rect(x: f32, y: f32, w: f32, h: f32) -> Rect {
        let x0 = sanitize_signed_px(x).round();
        let y0 = sanitize_signed_px(y).round();
        let x1 = sanitize_signed_px(x + sanitize_px(w)).round().max(x0);
        let y1 = sanitize_signed_px(y + sanitize_px(h)).round().max(y0);
        Rect {
            x: x0,
            y: y0,
            w: x1 - x0,
            h: y1 - y0,
        }
    }
}

#[cfg(feature = "internals")]
pub use sanitize_helpers::{sanitize_bounds, sanitize_px, sanitize_signed_px, snap_rect};
#[cfg(not(feature = "internals"))]
pub(crate) use sanitize_helpers::{sanitize_px, sanitize_signed_px, snap_rect};

fn single_text_label(mut node: Option<&ViewNode>) -> &str {
    for _ in 0..6 {
        match node {
            Some(ViewNode::Text { text, .. }) => return text.as_str(),
            Some(ViewNode::Box { child, .. }) => node = child.as_deref(),
            Some(
                ViewNode::StateWrap { child, .. }
                | ViewNode::Tooltip { child, .. }
                | ViewNode::Selectable { child, .. }
                | ViewNode::Motion { child, .. },
            ) => node = Some(child),
            _ => return "",
        }
    }
    ""
}

#[inline]
fn clamp_to_rect(r: Rect, bounds: Rect) -> Rect {
    r.intersect(bounds)
}

#[inline]
fn track_px(v: f32, counter: &mut u64) -> f32 {
    if !v.is_finite() || v < 0.0 || v > MAX_COORD_PX {
        *counter = counter.saturating_add(1);
    }
    sanitize_px(v)
}

#[inline]
fn track_edges(e: Edges, counter: &mut u64) -> Edges {
    Edges {
        top: track_px(e.top, counter),
        right: track_px(e.right, counter),
        bottom: track_px(e.bottom, counter),
        left: track_px(e.left, counter),
    }
}

#[inline]
fn track_radius(r: Radius, counter: &mut u64) -> Radius {
    Radius {
        tl: track_px(r.tl, counter),
        tr: track_px(r.tr, counter),
        br: track_px(r.br, counter),
        bl: track_px(r.bl, counter),
    }
}

#[inline]
fn border_side_width(b: Option<Border>) -> f32 {
    match b {
        Some(b) if b.width.is_finite() && b.width > 0.0 => sanitize_px(b.width),
        _ => 0.0,
    }
}

#[inline]
fn add_edges(a: Edges, b: Edges) -> Edges {
    Edges {
        top: sanitize_px(a.top) + sanitize_px(b.top),
        right: sanitize_px(a.right) + sanitize_px(b.right),
        bottom: sanitize_px(a.bottom) + sanitize_px(b.bottom),
        left: sanitize_px(a.left) + sanitize_px(b.left),
    }
}

#[inline]
fn track_border(b: Border, counter: &mut u64) -> Border {
    Border {
        width: track_px(b.width, counter),
        color: b.color,
        style: b.style,
    }
}

#[inline]
fn sanitize_fraction(v: f32) -> f32 {
    if v.is_finite() { v.clamp(0.0, 1.0) } else { 0.0 }
}

#[inline]
fn track_grow(g: f32, counter: &mut u64) -> f32 {
    if !g.is_finite() || g < 0.0 || g > MAX_COORD_PX {
        *counter = counter.saturating_add(1);
    }
    sanitize_px(g)
}

#[inline]
fn node_style(node: &ViewNode) -> Option<&ContainerStyle> {
    match node {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. }
        | ViewNode::ScrollBox { style, .. } => Some(style),
        ViewNode::StateWrap { child, .. } => node_style(child),
        _ => None,
    }
}

#[inline]
fn f32_key_bits(v: f32) -> u32 {
    if v == 0.0 { 0.0_f32.to_bits() } else { v.to_bits() }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct MeasureKey {
    node_ptr: usize,
    aw_bits: u32,
    ah_bits: u32,
    flags: u8,
}

#[inline]
fn resolved_fixed_w(style: &ContainerStyle, avail_w: f32, indefinite: bool) -> Option<f32> {
    style.width.map(sanitize_px).or_else(|| {
        if indefinite {
            None
        } else {
            style.width_fraction.map(|f| sanitize_fraction(f) * avail_w)
        }
    })
}

#[inline]
fn resolved_fixed_h(style: &ContainerStyle, avail_h: f32, indefinite: bool) -> Option<f32> {
    style.height.map(sanitize_px).or_else(|| {
        if indefinite {
            None
        } else {
            style.height_fraction.map(|f| sanitize_fraction(f) * avail_h)
        }
    })
}

#[inline]
fn node_margin(node: &ViewNode) -> SignedEdges {
    let Some(s) = node_style(node) else {
        return SignedEdges::ZERO;
    };
    if s.margin.is_zero() {
        return SignedEdges::ZERO;
    }
    SignedEdges {
        top: sanitize_signed_px(s.margin.top),
        right: sanitize_signed_px(s.margin.right),
        bottom: sanitize_signed_px(s.margin.bottom),
        left: sanitize_signed_px(s.margin.left),
    }
}

fn resolve_inset_rect(inset: Insets, parent_inner: Rect, child_sz: Size, clamp_rect: Option<Rect>) -> Rect {
    let top = inset.top.map(sanitize_signed_px);
    let right = inset.right.map(sanitize_signed_px);
    let bottom = inset.bottom.map(sanitize_signed_px);
    let left = inset.left.map(sanitize_signed_px);
    let (x, w) = match (left, right) {
        (Some(l), Some(r)) => (parent_inner.x + l, (parent_inner.w - l - r).max(0.0)),
        (Some(l), None) => (parent_inner.x + l, child_sz.w),
        (None, Some(r)) => (parent_inner.right() - r - child_sz.w, child_sz.w),
        (None, None) => (parent_inner.x, child_sz.w),
    };
    let (y, h) = match (top, bottom) {
        (Some(t), Some(b)) => (parent_inner.y + t, (parent_inner.h - t - b).max(0.0)),
        (Some(t), None) => (parent_inner.y + t, child_sz.h),
        (None, Some(b)) => (parent_inner.bottom() - b - child_sz.h, child_sz.h),
        (None, None) => (parent_inner.y, child_sz.h),
    };
    let raw = Rect::new(x, y, w, h);
    match clamp_rect {
        Some(bound) => clamp_to_rect(raw, bound),
        None => raw,
    }
}

#[inline]
fn raw_grow(node: &ViewNode) -> Option<f32> {
    match node {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. }
        | ViewNode::ScrollBox { style, .. } => Some(style.grow),
        ViewNode::Spacer { grow, .. } => Some(*grow),
        // ---- Interactive wrapper passthrough
        ViewNode::StateWrap { child, .. } => raw_grow(child),
        ViewNode::Overlay { anchor, .. } => raw_grow(anchor),
        ViewNode::Tooltip { child, .. } => raw_grow(child),
        ViewNode::Drag { child, .. } => raw_grow(child),
        ViewNode::Selectable { child, .. } => raw_grow(child),
        ViewNode::Links { child, .. } => raw_grow(child),
        ViewNode::TextField { child, .. } => raw_grow(child),
        ViewNode::Motion { child, .. } => raw_grow(child),
        _ => None,
    }
}

#[inline]
fn container_grow(node: &ViewNode) -> f32 {
    raw_grow(node).map(sanitize_px).unwrap_or(0.0)
}

fn node_flex_bounds(node: &ViewNode, horizontal: bool) -> (f32, f32, f32) {
    let gr = container_grow(node);
    match node {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. }
        | ViewNode::ScrollBox { style, .. } => {
            let (mn, mx) = if horizontal {
                (style.min_width, style.max_width)
            } else {
                (style.min_height, style.max_height)
            };
            let min_d = mn.map(sanitize_px).unwrap_or(0.0);
            let max_d = mx.map(sanitize_px).unwrap_or(f32::INFINITY).max(min_d);
            (gr, min_d, max_d)
        }
        ViewNode::Spacer { min_px, .. } => (gr, sanitize_px(*min_px), f32::INFINITY),
        // ---- Interactive wrapper passthrough
        ViewNode::StateWrap { child, .. } => node_flex_bounds(child, horizontal),
        ViewNode::Overlay { anchor, .. } => node_flex_bounds(anchor, horizontal),
        ViewNode::Tooltip { child, .. } => node_flex_bounds(child, horizontal),
        ViewNode::Drag { child, .. } => node_flex_bounds(child, horizontal),
        ViewNode::Selectable { child, .. } => node_flex_bounds(child, horizontal),
        ViewNode::Links { child, .. } => node_flex_bounds(child, horizontal),
        ViewNode::TextField { child, .. } => node_flex_bounds(child, horizontal),
        ViewNode::Motion { child, .. } => node_flex_bounds(child, horizontal),
        _ => (0.0, 0.0, f32::INFINITY),
    }
}

/// Distribute `rem` across growing children respecting `(grow, min_dim, max_dim)` without ever
/// exceeding `rem`, redistributing surplus from `max_dim`-capped siblings to unlocked siblings.
fn distribute_flex_shares(rem: f32, specs: &[(f32, f32, f32)]) -> Vec<f32> {
    let n = specs.len();
    let mut shares = vec![0.0_f32; n];
    if n == 0 || rem <= 0.0 || !rem.is_finite() {
        return shares;
    }
    let mut locked = vec![false; n];
    let mut remaining = rem;
    for _ in 0..n {
        let mut grow_sum = 0.0_f32;
        for (idx, &(gr, _, _)) in specs.iter().enumerate() {
            if !locked.get(idx).copied().unwrap_or(true) && gr > 0.0 {
                grow_sum += gr;
            }
        }
        if grow_sum <= 0.0 || remaining <= 0.0 {
            break;
        }
        let mut max_locked_any = false;
        let mut max_deduct = 0.0_f32;
        let mut worst_min: Option<(usize, f32, f32)> = None;
        let mut tentative = vec![0.0_f32; n];
        for (idx, &(gr, mn, mx)) in specs.iter().enumerate() {
            if locked.get(idx).copied().unwrap_or(true) || gr <= 0.0 {
                continue;
            }
            let raw = remaining * (gr / grow_sum);
            if raw > mx {
                if let Some(s) = shares.get_mut(idx) {
                    *s = mx;
                }
                if let Some(l) = locked.get_mut(idx) {
                    *l = true;
                }
                max_deduct += mx;
                max_locked_any = true;
            } else if raw < mn {
                let deficit = mn - raw;
                let replace = worst_min.is_none_or(|(_, _, prev_def)| deficit > prev_def);
                if replace {
                    worst_min = Some((idx, mn.min(remaining), deficit));
                }
            }
            if let Some(t) = tentative.get_mut(idx) {
                *t = raw;
            }
        }
        if max_locked_any {
            remaining = (remaining - max_deduct).max(0.0);
        } else if let Some((idx, clamped_min, _)) = worst_min {
            if let Some(s) = shares.get_mut(idx) {
                *s = clamped_min;
            }
            if let Some(l) = locked.get_mut(idx) {
                *l = true;
            }
            remaining = (remaining - clamped_min).max(0.0);
        } else {
            for (idx, &val) in tentative.iter().enumerate() {
                if !locked.get(idx).copied().unwrap_or(true)
                    && let Some(s) = shares.get_mut(idx)
                {
                    *s = val;
                }
            }
            break;
        }
    }
    shares
}

#[inline]
fn sanitize_size_opt(v: Option<f32>, counter: &mut u64) -> Option<f32> {
    v.map(|x| track_px(x, counter))
}

fn clamp_dim(intrinsic: f32, min_opt: Option<f32>, max_opt: Option<f32>, fixed: Option<f32>) -> f32 {
    let mut val = if let Some(f) = fixed { f } else { intrinsic };
    if let Some(mx) = max_opt {
        val = val.min(mx);
    }
    if let Some(mn) = min_opt {
        val = val.max(mn);
    }
    sanitize_px(val)
}

// ========================================================================= Layout inputs & outputs

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextInputCaret {
    pub id: String,
    pub caret_byte: usize,
    pub selection_start_byte: Option<usize>,
    pub selection_end_byte: Option<usize>,
}

pub struct LayoutInput<'a> {
    pub root: &'a ViewNode,
    pub viewport_w: f32,
    pub viewport_h: f32,
    pub scale_factor: f32,
    pub bg: Color,
    pub frame_seq: u64,
    pub last_input_seq: u64,
    pub last_input_ts_ns: u64,
    pub hovered_id: Option<&'a str>,
    pub focused_id: Option<&'a str>,
    pub caret: Option<&'a TextInputCaret>,
    pub scroll_offsets: &'a BTreeMap<String, f32>,
    pub child_views: &'a BTreeMap<String, ViewNode>,
    pub measurer: &'a dyn TextMeasurer,
    pub untrusted_bounds: ViewBounds,
}

impl<'a> LayoutInput<'a> {
    pub fn from_focus(
        root: &'a ViewNode,
        viewport: (f32, f32),
        bg: Color,
        focus: &'a FocusState,
        scroll_offsets: &'a BTreeMap<String, f32>,
        child_views: &'a BTreeMap<String, ViewNode>,
        measurer: &'a dyn TextMeasurer,
    ) -> Self {
        Self {
            root,
            viewport_w: viewport.0,
            viewport_h: viewport.1,
            scale_factor: 1.0,
            bg,
            frame_seq: 0,
            last_input_seq: 0,
            last_input_ts_ns: 0,
            hovered_id: focus.hovered_id.as_deref(),
            focused_id: focus.focused_id.as_deref(),
            caret: None,
            scroll_offsets,
            child_views,
            measurer,
            untrusted_bounds: ViewBounds::untrusted(),
        }
    }
}

/// Exact layout-pass geometry and item heights for a single `ViewNode::VirtualList`.
#[derive(Debug, Clone, PartialEq)]
pub struct VirtualListLayoutInfo {
    pub scroll_id: String,
    pub viewport_rect: Rect,
    pub item_heights: Vec<f32>,
    pub slice_height_px: f32,
    pub gap: f32,
    pub total_items: u64,
    pub first_item_index: u64,
    pub item_keys: Vec<String>,
    pub avg_stride_px: f32,
    pub follows_end: bool,
}

/// Laid-out text draw command indexed back to its source node, span, byte range, and position.
#[derive(Debug, Clone, PartialEq)]
pub struct TextRun {
    /// Index of the corresponding `DrawCmd::Text` in `DisplayList::cmds`.
    pub cmd_index: usize,
    /// Scoped ID of the emitting `Text` or `RichText` node (when present).
    pub source_id: Option<String>,
    /// Span index within `RichText` (`0` for `Text`).
    pub span_index: u32,
    /// Start byte offset (inclusive) in the source node's full text.
    pub byte_start: usize,
    /// End byte offset (exclusive) in the source node's full text.
    pub byte_end: usize,
    /// Logical bounding box of this laid-out text run.
    pub rect: Rect,
    /// Baseline Y coordinate in logical pixels.
    pub baseline_y: f32,
    /// Rendered text string emitted into `DrawCmd::Text`.
    pub text: String,
    pub size: f32,
    pub weight: FontWeight,
    pub family: FontFamily,
    pub italic: bool,
    pub font_stack: Vec<String>,
    pub letter_spacing: f32,
    pub tabular_nums: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LayoutOutput {
    pub fields: Vec<PlacedField>,
    pub display_list: DisplayList,
    pub viewport_class: ViewportClass,
    pub window_size: WindowSize,
    pub owner_facts: BTreeMap<String, OwnerFacts>,
    pub virtual_lists: BTreeMap<String, VirtualListLayoutInfo>,
    pub scroll_boxes: BTreeMap<String, ScrollBoxLayoutInfo>,
    /// Every `Text` / `RichText` draw run emitted into `display_list.cmds`, in paint order.
    pub text_runs: Vec<TextRun>,
    /// Indices into `text_runs` emitted inside the subtree of each node with a scoped ID.
    pub subtree_text_runs: BTreeMap<String, Vec<usize>>,
    /// Half-open `[start, end)` range in `display_list.cmds` emitted for each node with a scoped ID.
    pub subtree_cmd_ranges: BTreeMap<String, (usize, usize)>,
    pub hit_boxes_clipped_out: u64,
    pub sanitized_floats: u64,
    /// Number of `measure` calls dropped due to `MAX_MEASURE_NODES` or `MAX_LAYOUT_DEPTH`.
    pub measures_dropped: u64,
    /// Number of `VirtualList` items actually measured during this layout pass (cache misses).
    pub virtual_items_measured: u64,
}

#[derive(Debug, Clone, Copy, Default)]
struct Size {
    w: f32,
    h: f32,
}

struct LayoutCtx<'a> {
    measurer: &'a dyn TextMeasurer,
    scale_factor: f32,
    hovered_id: Option<&'a str>,
    focused_id: Option<&'a str>,
    caret: Option<&'a TextInputCaret>,
    scroll_offsets: &'a BTreeMap<String, f32>,
    scroll_xy: Option<&'a BTreeMap<String, (f32, f32)>>,
    child_views: &'a BTreeMap<String, ViewNode>,
    shared_child_views: Option<&'a BTreeMap<String, Arc<ViewNode>>>,
    host_icons: Option<&'a BTreeMap<String, IconShape>>,
    image_sizes: Option<&'a BTreeMap<String, (u32, u32)>>,
    pre_decoded_plugins: Option<&'a BTreeMap<String, PreDecodedPlugin>>,
    vlist_measure_cache: Option<&'a RefCell<VirtualListMeasureCache>>,
    child_view_hashes: Option<&'a BTreeMap<String, u64>>,
    copy_target_ids: Option<&'a BTreeSet<String>>,
    untrusted_bounds: ViewBounds,
    fields: Vec<PlacedField>,
    field_scrolls: Option<&'a BTreeMap<String, FieldScroll>>,
    theme: Option<&'a Theme>,
    embedded_chrome: Option<&'a EmbeddedSlotChrome>,
    cmds: Vec<DrawCmd>,
    semantics: Vec<SemanticBox>,
    hit_boxes: Vec<HitBox>,
    scroll_metrics: Vec<ScrollMetrics>,
    virtual_lists: BTreeMap<String, VirtualListLayoutInfo>,
    scroll_boxes: BTreeMap<String, ScrollBoxLayoutInfo>,
    text_runs: Vec<TextRun>,
    subtree_text_runs: BTreeMap<String, Vec<usize>>,
    subtree_cmd_ranges: BTreeMap<String, (usize, usize)>,
    id_stack: Vec<(Option<String>, String)>,
    focused_input_rect: Option<FocusedInputRect>,
    clip_stack: Vec<Rect>,
    owner_facts: BTreeMap<String, OwnerFacts>,
    decoded_slots: BTreeMap<usize, Result<BoundedDecodeResult, BoundedDecodeError>>,
    measure_cache: HashMap<MeasureKey, Size>,
    hash_scratch: Vec<u8>,
    paint_seq: u32,
    nodes_measured: usize,
    nodes_placed: usize,
    hit_boxes_clipped_out: u64,
    sanitized_floats: u64,
    measures_dropped: u64,
    virtual_items_measured: u64,
}

#[derive(Clone)]
struct OwnerScope<'a> {
    plugin_id: Option<&'a str>,
    clamp_rect: Option<Rect>,
    indef_w: bool,
    indef_h: bool,
}

impl<'a> LayoutCtx<'a> {
    #[inline]
    fn resolve_child(&self, frag_key: &str) -> Option<&'a ViewNode> {
        if let Some(v) = self.child_views.get(frag_key) {
            return Some(v);
        }
        self.shared_child_views.and_then(|m| m.get(frag_key)).map(Arc::as_ref)
    }

    /// See [`HeightUse`]. Whatever is not known to be free of the list's height counts as filling it.
    fn height_use(&self, item: &ViewNode) -> HeightUse {
        let mut most = HeightUse::None;
        // Each node, whether it stands in a column, and how deep.
        let mut todo = vec![(item, false, 0_usize)];
        while let Some((node, in_column, depth)) = todo.pop() {
            let fills = depth >= MAX_LAYOUT_DEPTH
                || (in_column && node_flex_bounds(node, false).0 > 0.0)
                || node_style(node).is_some_and(|s| s.height_fraction.is_some());
            if fills {
                return HeightUse::Fills;
            }
            let mut add = |child, in_column| todo.push((child, in_column, depth + 1));
            match node {
                ViewNode::Text { .. }
                | ViewNode::RichText { .. }
                | ViewNode::TextInput { .. }
                | ViewNode::Icon { .. }
                | ViewNode::Circle { .. }
                | ViewNode::Spacer { .. } => {}
                ViewNode::Divider { .. } | ViewNode::Image { .. } => most = most.max(HeightUse::Capped),
                ViewNode::Box { child, .. } => child.iter().for_each(|c| add(c, false)),
                ViewNode::Row { children, .. } | ViewNode::Stack { children, .. } => {
                    children.iter().for_each(|c| add(c, false));
                }
                ViewNode::Column { children, .. } => children.iter().for_each(|c| add(c, true)),
                ViewNode::ScrollBox { child, .. } => {
                    most = most.max(HeightUse::Capped);
                    child.iter().for_each(|c| add(c, false));
                }
                // These are where they stand; what grows in them grows there.
                ViewNode::StateWrap { child, .. }
                | ViewNode::Tooltip { child, .. }
                | ViewNode::Drag { child, .. }
                | ViewNode::Selectable { child, .. }
                | ViewNode::Links { child, .. }
                | ViewNode::TextField { child, .. }
                | ViewNode::Motion { child, .. }
                | ViewNode::Overlay { anchor: child, .. } => add(child, in_column),
                ViewNode::Child { frag_key } => {
                    if let Some(child) = self.resolve_child(frag_key) {
                        add(child, false);
                    }
                }
                ViewNode::VirtualList { .. } | ViewNode::PluginSlot { .. } => {
                    return HeightUse::Fills;
                }
            }
        }
        most
    }

    fn hash_virtual_item(&mut self, item: &ViewNode, owner: &OwnerScope<'_>) -> u64 {
        let interactive_border_check = self.hovered_id.is_some() || self.focused_id.is_some();
        if let ViewNode::Child { frag_key } = item
            && !interactive_border_check
            && let Some(h) = self.child_view_hashes.and_then(|m| m.get(frag_key))
        {
            return *h;
        }
        let mut h = hash_view_node_with_scratch(item, &mut self.hash_scratch);
        // Mix in any referenced child fragments and active hover/focus border states iteratively.
        let mut stack: Vec<(&ViewNode, usize)> = vec![(item, 0)];
        let mut visited_frags: HashSet<&str> = HashSet::new();
        while let Some((node, d)) = stack.pop() {
            if d >= MAX_LAYOUT_DEPTH {
                continue;
            }
            if interactive_border_check
                && let Some(st) = node_style(node)
                && (st.hover_border.is_some() || st.focused_border.is_some())
            {
                let hov = u64::from(self.is_hovered(st.id.as_deref(), owner));
                let foc = u64::from(self.is_focused(st.id.as_deref(), owner));
                if hov != 0 || foc != 0 {
                    h = fnv1a_u64(h, 0xB04D_0000 | (hov << 1) | foc);
                }
            }
            match node {
                ViewNode::Child { frag_key } => {
                    h = fnv1a_bytes(h, b"\xFFchild:");
                    h = fnv1a_bytes(h, frag_key.as_bytes());
                    if let Some(ch_hash) = self.child_view_hashes.and_then(|m| m.get(frag_key))
                        && !interactive_border_check
                    {
                        h = fnv1a_u64(h, *ch_hash);
                    } else if visited_frags.insert(frag_key.as_str())
                        && let Some(ch_node) = self.resolve_child(frag_key)
                    {
                        let ch_h = hash_view_node_with_scratch(ch_node, &mut self.hash_scratch);
                        h = fnv1a_u64(h, ch_h);
                        stack.push((ch_node, d.saturating_add(1)));
                    }
                }
                ViewNode::Box { child: Some(ch), .. }
                | ViewNode::ScrollBox { child: Some(ch), .. }
                | ViewNode::StateWrap { child: ch, .. }
                | ViewNode::Tooltip { child: ch, .. }
                | ViewNode::Drag { child: ch, .. }
                | ViewNode::Selectable { child: ch, .. }
                | ViewNode::Links { child: ch, .. }
                | ViewNode::TextField { child: ch, .. }
                | ViewNode::Motion { child: ch, .. } => {
                    stack.push((ch, d.saturating_add(1)));
                }
                ViewNode::Overlay { anchor, .. } => {
                    stack.push((anchor, d.saturating_add(1)));
                }
                ViewNode::Row { children, .. }
                | ViewNode::Column { children, .. }
                | ViewNode::Stack { children, .. } => {
                    for ch in children {
                        stack.push((ch, d.saturating_add(1)));
                    }
                }
                _ => {}
            }
        }
        h
    }

    fn current_clip(&self) -> Rect {
        self.clip_stack.last().copied().unwrap_or(Rect::ZERO)
    }

    fn push_clip(&mut self, r: Rect) {
        let next = self.current_clip().intersect(r);
        self.clip_stack.push(next);
        self.cmds.push(DrawCmd::PushClip {
            x: next.x,
            y: next.y,
            w: next.w,
            h: next.h,
        });
    }

    fn pop_clip(&mut self) {
        if self.clip_stack.len() > 1 {
            let _ = self.clip_stack.pop();
        }
        self.cmds.push(DrawCmd::PopClip);
    }

    fn next_paint_order(&mut self) -> u32 {
        let cur = self.paint_seq;
        self.paint_seq = self.paint_seq.saturating_add(1);
        cur
    }

    fn record_sanitized(&mut self, owner: &OwnerScope<'_>, delta: u64) {
        if delta == 0 {
            return;
        }
        self.sanitized_floats = self.sanitized_floats.saturating_add(delta);
        if let Some(pid) = owner.plugin_id {
            let entry = self
                .owner_facts
                .entry(pid.to_owned())
                .or_insert_with(|| OwnerFacts::new(pid));
            entry.sanitized_floats = entry.sanitized_floats.saturating_add(delta);
        }
    }

    fn scoped_id(&self, raw_id: &str, owner: &OwnerScope<'_>) -> String {
        let clean = sanitize_identifier(raw_id);
        match owner.plugin_id {
            Some(pid) => format!("plugin:{pid}:{clean}"),
            None => clean,
        }
    }

    fn record_text_run(&mut self, run: TextRun, owner: &OwnerScope<'_>) {
        let idx = self.text_runs.len();
        self.text_runs.push(run);
        for (stack_owner, sid) in &self.id_stack {
            if stack_owner.as_deref() == owner.plugin_id {
                let entry = self.subtree_text_runs.entry(sid.clone()).or_default();
                if entry.last() != Some(&idx) {
                    entry.push(idx);
                }
            }
        }
    }

    #[inline]
    fn is_copy_target_id(&self, raw_id: &str, owner: &OwnerScope<'_>) -> bool {
        let Some(ids) = self.copy_target_ids else {
            return false;
        };
        let scoped = self.scoped_id(raw_id, owner);
        ids.contains(&scoped)
    }

    fn emit_semantic(
        &mut self,
        raw_id: &str,
        role: &str,
        rect: Rect,
        label: &str,
        disabled: bool,
        owner: &OwnerScope<'_>,
    ) {
        let id = self.scoped_id(raw_id, owner);
        let paint_order = self.next_paint_order();
        self.semantics.push(SemanticBox {
            id,
            role: role.to_owned(),
            rect,
            label: label.to_owned(),
            paint_order,
            disabled,
            owner_plugin_id: owner.plugin_id.map(str::to_owned),
        });
        if !matches!(role, "box" | "row" | "column" | "stack" | "scroll_box" | "text_input")
            && self.is_copy_target_id(raw_id, owner)
        {
            self.emit_hit_box(raw_id, rect, None, disabled, false, true, owner);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_hit_box(
        &mut self,
        raw_id: &str,
        rect: Rect,
        action: Option<&ActionTarget>,
        disabled: bool,
        is_text_input: bool,
        is_copy_target: bool,
        owner: &OwnerScope<'_>,
    ) {
        if let Some(pid) = owner.plugin_id
            && matches!(action, Some(ActionTarget::Typed { .. }))
        {
            let entry = self
                .owner_facts
                .entry(pid.to_owned())
                .or_insert_with(|| OwnerFacts::new(pid));
            entry.blocked_foreign_actions = entry.blocked_foreign_actions.saturating_add(1);
            return;
        }
        let clipped = rect.intersect(self.current_clip());
        if clipped.is_empty() {
            self.hit_boxes_clipped_out = self.hit_boxes_clipped_out.saturating_add(1);
            return;
        }
        let id = self.scoped_id(raw_id, owner);
        let paint_order = self.next_paint_order();
        self.hit_boxes.push(HitBox {
            id,
            rect: clipped,
            paint_order,
            action: action.cloned(),
            disabled,
            owner_plugin_id: owner.plugin_id.map(str::to_owned),
            is_text_input,
            is_copy_target,
        });
    }

    fn decode_slot_cached(
        &mut self,
        slot_id: Option<&str>,
        slot_node: &ViewNode,
        bytes: &[u8],
        owner: &OwnerScope<'_>,
    ) -> Result<BoundedDecodeResult, BoundedDecodeError> {
        let key = slot_node as *const ViewNode as usize;
        if let Some(cached) = self.decoded_slots.get(&key) {
            return cached.clone();
        }
        if let (Some(map), Some(raw_id)) = (self.pre_decoded_plugins, slot_id) {
            let scoped = self.scoped_id(raw_id, owner);
            if let Some(pre) = map.get(&scoped) {
                let res = match pre {
                    PreDecodedPlugin::Ok { root, stats } => Ok(BoundedDecodeResult {
                        view: View::from_node(root.as_ref().clone()),
                        stats: *stats,
                    }),
                    PreDecodedPlugin::Err(err) => Err(err.clone()),
                };
                self.decoded_slots.insert(key, res.clone());
                return res;
            }
        }
        let mut bounds = self.untrusted_bounds;
        bounds.allow_typed_actions = false;
        let res = decode_view_bounded(bytes, &bounds);
        self.decoded_slots.insert(key, res.clone());
        res
    }

    fn is_hovered(&self, raw_id: Option<&str>, owner: &OwnerScope<'_>) -> bool {
        let (Some(hov), Some(id)) = (self.hovered_id, raw_id) else {
            return false;
        };
        let scoped = self.scoped_id(id, owner);
        hov == scoped
    }

    fn is_focused(&self, raw_id: Option<&str>, owner: &OwnerScope<'_>) -> bool {
        let (Some(foc), Some(id)) = (self.focused_id, raw_id) else {
            return false;
        };
        let scoped = self.scoped_id(id, owner);
        foc == scoped
    }

    fn style_border_edges(&self, style: &ContainerStyle, owner: &OwnerScope<'_>) -> Edges {
        if let Some(cs) = style.border_sides {
            let top = border_side_width(cs.top);
            let right = border_side_width(cs.right);
            let bottom = border_side_width(cs.bottom);
            let left = border_side_width(cs.left);
            if top > 0.0 || right > 0.0 || bottom > 0.0 || left > 0.0 {
                return Edges {
                    top,
                    right,
                    bottom,
                    left,
                };
            }
        }
        let hovered = self.is_hovered(style.id.as_deref(), owner);
        let focused = self.is_focused(style.id.as_deref(), owner);
        let border = if focused {
            style.focused_border.or(style.border)
        } else if hovered && !style.disabled {
            style.hover_border.or(style.border)
        } else {
            style.border
        };
        Edges::all(border_side_width(border))
    }

    fn draw_container_bg(&mut self, rect: Rect, style: &ContainerStyle, owner: &OwnerScope<'_>) {
        let mut s_count = 0_u64;
        let radius = track_radius(style.radius, &mut s_count);
        let hovered = self.is_hovered(style.id.as_deref(), owner);
        let focused = self.is_focused(style.id.as_deref(), owner);

        let fill = if hovered && !style.disabled {
            style.hover_bg.or(style.bg).unwrap_or(Color::TRANSPARENT)
        } else {
            style.bg.unwrap_or(Color::TRANSPARENT)
        };
        let border = if focused {
            style.focused_border.or(style.border)
        } else if hovered && !style.disabled {
            style.hover_border.or(style.border)
        } else {
            style.border
        }
        .map(|b| track_border(b, &mut s_count))
        .unwrap_or(Border::NONE);

        self.record_sanitized(owner, s_count);

        // ---- Effects
        if let Some(sh) = style.shadow
            && sh.color.a > 0
            && (sh.blur > 0.0 || sh.spread != 0.0 || sh.offset_x != 0.0 || sh.offset_y != 0.0)
        {
            self.cmds.push(DrawCmd::BoxShadow {
                x: rect.x,
                y: rect.y,
                w: rect.w,
                h: rect.h,
                radius,
                shadow: sh,
            });
        }
        let has_gradient = style.gradient.as_ref().is_some_and(|g| !g.stops.is_empty());
        if let Some(grad) = &style.gradient
            && !grad.stops.is_empty()
        {
            let mut normalized = grad.clone();
            normalize_gradient_stops(&mut normalized.stops);
            self.cmds.push(DrawCmd::LinearGradient {
                x: rect.x,
                y: rect.y,
                w: rect.w,
                h: rect.h,
                radius,
                gradient: normalized,
            });
        }
        let effective_fill = if has_gradient { Color::TRANSPARENT } else { fill };

        // ---- Edges
        let custom_sides = style.border_sides.filter(|bs| !bs.is_empty());
        let has_uniform_border = border.width > 0.0 && border.color.a > 0;
        let uniform_non_solid = has_uniform_border && border.style != BorderStyle::Solid;

        if custom_sides.is_some() || uniform_non_solid {
            if effective_fill.a > 0 {
                if radius.is_zero() {
                    self.cmds.push(DrawCmd::Rect {
                        x: rect.x,
                        y: rect.y,
                        w: rect.w,
                        h: rect.h,
                        fill: effective_fill,
                    });
                } else {
                    self.cmds.push(DrawCmd::RoundedRect {
                        x: rect.x,
                        y: rect.y,
                        w: rect.w,
                        h: rect.h,
                        radius,
                        fill: effective_fill,
                        border_width: 0.0,
                        border_color: Color::TRANSPARENT,
                    });
                }
            }
            let sides: BorderSides = if let Some(cs) = custom_sides {
                cs
            } else {
                BorderSides {
                    top: Some(border),
                    right: Some(border),
                    bottom: Some(border),
                    left: Some(border),
                }
            };
            self.cmds.push(DrawCmd::BorderSides {
                x: rect.x,
                y: rect.y,
                w: rect.w,
                h: rect.h,
                radius,
                top: sides.top,
                right: sides.right,
                bottom: sides.bottom,
                left: sides.left,
            });
        } else if effective_fill.a > 0 || has_uniform_border {
            if radius.is_zero() && !has_uniform_border {
                self.cmds.push(DrawCmd::Rect {
                    x: rect.x,
                    y: rect.y,
                    w: rect.w,
                    h: rect.h,
                    fill: effective_fill,
                });
            } else {
                self.cmds.push(DrawCmd::RoundedRect {
                    x: rect.x,
                    y: rect.y,
                    w: rect.w,
                    h: rect.h,
                    radius,
                    fill: effective_fill,
                    border_width: border.width,
                    border_color: border.color,
                });
            }
        }

        if let Some(ol) = style.outline
            && ol.width > 0.0
            && ol.color.a > 0
        {
            self.cmds.push(DrawCmd::Outline {
                x: rect.x,
                y: rect.y,
                w: rect.w,
                h: rect.h,
                radius,
                outline: ol,
            });
        }
    }

    // ---- Measurement (pure intrinsic sizing within available width/height)

    fn measure(&mut self, node: &ViewNode, avail_w: f32, avail_h: f32, depth: usize, owner: &OwnerScope<'_>) -> Size {
        self.measure_with_indef(node, avail_w, avail_h, depth, owner, false, false)
    }

    #[allow(clippy::too_many_arguments)]
    fn measure_with_indef(
        &mut self,
        node: &ViewNode,
        avail_w: f32,
        avail_h: f32,
        depth: usize,
        owner: &OwnerScope<'_>,
        indef_w: bool,
        indef_h: bool,
    ) -> Size {
        if depth > MAX_LAYOUT_DEPTH || self.nodes_measured >= MAX_MEASURE_NODES {
            self.measures_dropped = self.measures_dropped.saturating_add(1);
            return Size::default();
        }
        let aw = sanitize_px(avail_w);
        let ah = sanitize_px(avail_h);
        // Only cache host-owned nodes whose `ViewNode` address is pinned for the whole layout call
        // (`PluginSlot` decodes into a temporary clone whose stack address can be reused).
        let can_cache = owner.plugin_id.is_none();
        let cache_key = MeasureKey {
            node_ptr: node as *const ViewNode as usize,
            aw_bits: f32_key_bits(aw),
            ah_bits: f32_key_bits(ah),
            flags: (indef_w as u8) | ((indef_h as u8) << 1),
        };
        if can_cache && let Some(&cached) = self.measure_cache.get(&cache_key) {
            return cached;
        }
        self.nodes_measured = self.nodes_measured.saturating_add(1);
        let dropped_before = self.measures_dropped;
        let result = match node {
            ViewNode::Box { style, child } => {
                self.measure_box(style, child.as_deref(), aw, ah, depth, owner, indef_w, indef_h)
            }
            ViewNode::Row {
                style,
                gap,
                wrap,
                children,
                ..
            } => self.measure_row(style, *gap, *wrap, children, aw, ah, depth, owner, indef_w, indef_h),
            ViewNode::Column {
                style, gap, children, ..
            } => self.measure_column(style, *gap, children, aw, ah, depth, owner, indef_w, indef_h),
            ViewNode::Stack { style, children, .. } => {
                self.measure_stack(style, children, aw, ah, depth, owner, indef_w, indef_h)
            }
            ViewNode::StateWrap { state, child } => {
                if state.visible == Some(false) {
                    Size::default()
                } else {
                    self.measure_with_indef(child, aw, ah, depth.saturating_add(1), owner, indef_w, indef_h)
                }
            }
            ViewNode::Overlay { anchor, .. } => {
                self.measure_with_indef(anchor, aw, ah, depth.saturating_add(1), owner, indef_w, indef_h)
            }
            ViewNode::Tooltip { child, .. }
            | ViewNode::Drag { child, .. }
            | ViewNode::Selectable { child, .. }
            | ViewNode::Links { child, .. }
            | ViewNode::TextField { child, .. }
            | ViewNode::Motion { child, .. } => {
                self.measure_with_indef(child, aw, ah, depth.saturating_add(1), owner, indef_w, indef_h)
            }
            other => self.measure_leaf_or_special(other, aw, ah, depth, owner, indef_w, indef_h),
        };
        if can_cache && self.measures_dropped == dropped_before {
            self.measure_cache.insert(cache_key, result);
        }
        result
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn measure_box(
        &mut self,
        style: &ContainerStyle,
        child: Option<&ViewNode>,
        aw: f32,
        ah: f32,
        depth: usize,
        owner: &OwnerScope<'_>,
        indef_w: bool,
        indef_h: bool,
    ) -> Size {
        let inset = add_edges(style.padding, self.style_border_edges(style, owner));
        let max_w = style.max_width.map(sanitize_px);
        let fixed_w = resolved_fixed_w(style, aw, indef_w);
        let fixed_h = resolved_fixed_h(style, ah, indef_h);
        let ch_indef_w = if fixed_w.is_some() { false } else { indef_w };
        let ch_indef_h = if fixed_h.is_some() { false } else { indef_h };
        let effective_aw = fixed_w.or(max_w).map(|cap| cap.min(aw)).unwrap_or(aw);
        let inner_aw = (effective_aw - inset.horiz()).max(0.0);
        let inner_ah = (fixed_h
            .or(style.max_height.map(sanitize_px))
            .map(|cap| cap.min(ah))
            .unwrap_or(ah)
            - inset.vert())
        .max(0.0);
        let ch_sz = child
            .map(|c| {
                let cm = node_margin(c);
                let caw = (inner_aw - (cm.left + cm.right)).max(0.0);
                let cah = (inner_ah - (cm.top + cm.bottom)).max(0.0);
                let s = self.measure_with_indef(c, caw, cah, depth.saturating_add(1), owner, ch_indef_w, ch_indef_h);
                Size {
                    w: s.w + cm.left + cm.right,
                    h: s.h + cm.top + cm.bottom,
                }
            })
            .unwrap_or_default();
        let w = clamp_dim(
            ch_sz.w + inset.horiz(),
            style.min_width.map(sanitize_px),
            max_w,
            fixed_w,
        );
        let h = clamp_dim(
            ch_sz.h + inset.vert(),
            style.min_height.map(sanitize_px),
            style.max_height.map(sanitize_px),
            fixed_h,
        );
        Size { w, h }
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn measure_row(
        &mut self,
        style: &ContainerStyle,
        gap: f32,
        wrap: bool,
        children: &[ViewNode],
        aw: f32,
        ah: f32,
        depth: usize,
        owner: &OwnerScope<'_>,
        indef_w: bool,
        indef_h: bool,
    ) -> Size {
        let gap = &gap;
        let wrap = &wrap;
        let inset = add_edges(style.padding, self.style_border_edges(style, owner));
        let pad_h = inset.horiz();
        let pad_v = inset.vert();
        let g = sanitize_px(*gap);
        let max_w = style.max_width.map(sanitize_px);
        let fixed_w = resolved_fixed_w(style, aw, indef_w);
        let fixed_h = resolved_fixed_h(style, ah, indef_h);
        let ch_indef_w = if fixed_w.is_some() { false } else { indef_w };
        let ch_indef_h = if fixed_h.is_some() { false } else { indef_h };
        let eff_aw = fixed_w.or(max_w).map(|c| c.min(aw)).unwrap_or(aw);
        let eff_ah = fixed_h
            .or(style.max_height.map(sanitize_px))
            .map(|c| c.min(ah))
            .unwrap_or(ah);
        let inner_aw = (eff_aw - pad_h).max(0.0);
        let inner_ah = (eff_ah - pad_v).max(0.0);

        if *wrap && inner_aw > 0.0 {
            let mut line_w = 0.0_f32;
            let mut line_h = 0.0_f32;
            let mut max_line_w = 0.0_f32;
            let mut total_h = 0.0_f32;
            let mut count_on_line = 0_usize;
            for ch in children {
                if node_style(ch).is_some_and(|s| s.inset.is_some()) {
                    continue;
                }
                let cm = node_margin(ch);
                let mh = cm.left + cm.right;
                let mv = cm.top + cm.bottom;
                let mut sz = self.measure_with_indef(
                    ch,
                    (inner_aw - mh).max(0.0),
                    (inner_ah - mv).max(0.0),
                    depth.saturating_add(1),
                    owner,
                    ch_indef_w,
                    ch_indef_h,
                );
                let outer_w = (sz.w + mh).min(inner_aw);
                sz.h += mv;
                let need_w = if count_on_line > 0 { g + outer_w } else { outer_w };
                if count_on_line > 0 && line_w + need_w > inner_aw + 0.01 {
                    max_line_w = max_line_w.max(line_w);
                    total_h += line_h + g;
                    line_w = outer_w;
                    line_h = sz.h;
                    count_on_line = 1;
                } else {
                    line_w += need_w;
                    line_h = line_h.max(sz.h);
                    count_on_line = count_on_line.saturating_add(1);
                }
            }
            if count_on_line > 0 {
                max_line_w = max_line_w.max(line_w);
                total_h += line_h;
            }
            // Ceil wrapped dimensions so integer `snap_rect` edges never shave sub-pixels
            // off the allocated width and cause spurious re-wrapping during placement.
            let w = clamp_dim(
                max_line_w.ceil() + pad_h.ceil(),
                style.min_width.map(sanitize_px),
                max_w,
                fixed_w,
            );
            let h = clamp_dim(
                total_h.ceil() + pad_v.ceil(),
                style.min_height.map(sanitize_px),
                style.max_height.map(sanitize_px),
                fixed_h,
            );
            Size { w, h }
        } else {
            let flow_count = children
                .iter()
                .filter(|c| node_style(c).is_none_or(|s| s.inset.is_none()))
                .count();
            let mut sum_w = 0.0_f32;
            let mut max_h = 0.0_f32;
            let total_gaps = g * flow_count.saturating_sub(1) as f32;
            let mut fixed_sum = total_gaps;
            let mut flex_specs = Vec::with_capacity(children.len());
            let mut measured: Vec<Size> = vec![Size::default(); children.len()];
            let mut margins: Vec<SignedEdges> = vec![SignedEdges::ZERO; children.len()];
            for (idx, ch) in children.iter().enumerate() {
                if node_style(ch).is_some_and(|s| s.inset.is_some()) {
                    flex_specs.push((0.0, 0.0, f32::INFINITY));
                    continue;
                }
                let cm = node_margin(ch);
                if let Some(mslot) = margins.get_mut(idx) {
                    *mslot = cm;
                }
                let spec = node_flex_bounds(ch, true);
                flex_specs.push(spec);
                if spec.0 <= 0.0 {
                    let sz = self.measure_with_indef(
                        ch,
                        (inner_aw - (cm.left + cm.right)).max(0.0),
                        (inner_ah - (cm.top + cm.bottom)).max(0.0),
                        depth.saturating_add(1),
                        owner,
                        ch_indef_w,
                        ch_indef_h,
                    );
                    if let Some(slot) = measured.get_mut(idx) {
                        *slot = sz;
                    }
                }
            }
            if let Some(wrap_allocs) = constrain_fixed_wrap_widths(children, &measured, inner_aw, total_gaps) {
                for (idx, share_w) in wrap_allocs {
                    if let Some(ch) = children.get(idx) {
                        let cm = margins.get(idx).copied().unwrap_or(SignedEdges::ZERO);
                        let box_w = (share_w - (cm.left + cm.right)).max(0.0);
                        let sz = self.measure_with_indef(
                            ch,
                            box_w,
                            (inner_ah - (cm.top + cm.bottom)).max(0.0),
                            depth.saturating_add(1),
                            owner,
                            false,
                            ch_indef_h,
                        );
                        if let Some(slot) = measured.get_mut(idx) {
                            *slot = Size { w: box_w, h: sz.h };
                        }
                    }
                }
            }
            for (idx, spec) in flex_specs.iter().enumerate() {
                if spec.0 <= 0.0
                    && let Some(sz) = measured.get(idx)
                {
                    let cm = margins.get(idx).copied().unwrap_or(SignedEdges::ZERO);
                    fixed_sum += sz.w + cm.left + cm.right;
                    max_h = max_h.max(sz.h + cm.top + cm.bottom);
                }
            }
            let rem_w = (inner_aw - fixed_sum).max(0.0);
            let shares = distribute_flex_shares(rem_w, &flex_specs);
            for (idx, ch) in children.iter().enumerate() {
                if flex_specs.get(idx).is_some_and(|sp| sp.0 > 0.0) {
                    let cm = margins.get(idx).copied().unwrap_or(SignedEdges::ZERO);
                    let share = shares.get(idx).copied().unwrap_or(0.0);
                    let box_w = (share - (cm.left + cm.right)).max(0.0);
                    let sz = self.measure_with_indef(
                        ch,
                        box_w,
                        (inner_ah - (cm.top + cm.bottom)).max(0.0),
                        depth.saturating_add(1),
                        owner,
                        false,
                        ch_indef_h,
                    );
                    max_h = max_h.max(sz.h + cm.top + cm.bottom);
                    if let Some(slot) = measured.get_mut(idx) {
                        *slot = Size { w: box_w, h: sz.h };
                    }
                }
            }
            for (idx, sz) in measured.iter().enumerate() {
                if children
                    .get(idx)
                    .and_then(node_style)
                    .is_some_and(|s| s.inset.is_some())
                {
                    continue;
                }
                let cm = margins.get(idx).copied().unwrap_or(SignedEdges::ZERO);
                sum_w += sz.w + cm.left + cm.right;
            }
            sum_w += total_gaps;
            let w = clamp_dim(sum_w + pad_h, style.min_width.map(sanitize_px), max_w, fixed_w);
            let h = clamp_dim(
                max_h + pad_v,
                style.min_height.map(sanitize_px),
                style.max_height.map(sanitize_px),
                fixed_h,
            );
            Size { w, h }
        }
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn measure_column(
        &mut self,
        style: &ContainerStyle,
        gap: f32,
        children: &[ViewNode],
        aw: f32,
        ah: f32,
        depth: usize,
        owner: &OwnerScope<'_>,
        indef_w: bool,
        indef_h: bool,
    ) -> Size {
        let gap = &gap;
        let inset = add_edges(style.padding, self.style_border_edges(style, owner));
        let pad_h = inset.horiz();
        let pad_v = inset.vert();
        let g = sanitize_px(*gap);
        let max_w = style.max_width.map(sanitize_px);
        let fixed_w = resolved_fixed_w(style, aw, indef_w);
        let fixed_h = resolved_fixed_h(style, ah, indef_h);
        let ch_indef_w = if fixed_w.is_some() { false } else { indef_w };
        let ch_indef_h = if fixed_h.is_some() { false } else { indef_h };
        let eff_aw = fixed_w.or(max_w).map(|c| c.min(aw)).unwrap_or(aw);
        let inner_aw = (eff_aw - pad_h).max(0.0);
        let inner_ah = (ah - pad_v).max(0.0);
        let flow_count = children
            .iter()
            .filter(|c| node_style(c).is_none_or(|s| s.inset.is_none()))
            .count();
        let total_gaps = g * flow_count.saturating_sub(1) as f32;
        let mut max_w_child = 0.0_f32;
        let mut fixed_h_sum = total_gaps;
        let mut flex_specs = Vec::with_capacity(children.len());
        let mut margins: Vec<SignedEdges> = vec![SignedEdges::ZERO; children.len()];
        for (idx, ch) in children.iter().enumerate() {
            if node_style(ch).is_some_and(|s| s.inset.is_some()) {
                flex_specs.push((0.0, 0.0, f32::INFINITY));
                continue;
            }
            let cm = node_margin(ch);
            if let Some(mslot) = margins.get_mut(idx) {
                *mslot = cm;
            }
            let spec = node_flex_bounds(ch, false);
            flex_specs.push(spec);
            if spec.0 <= 0.0 {
                let sz = self.measure_with_indef(
                    ch,
                    (inner_aw - (cm.left + cm.right)).max(0.0),
                    (inner_ah - (cm.top + cm.bottom)).max(0.0),
                    depth.saturating_add(1),
                    owner,
                    ch_indef_w,
                    ch_indef_h,
                );
                max_w_child = max_w_child.max(sz.w + cm.left + cm.right);
                fixed_h_sum += sz.h + cm.top + cm.bottom;
            }
        }
        let rem_h = (inner_ah - fixed_h_sum).max(0.0);
        let shares = distribute_flex_shares(rem_h, &flex_specs);
        let mut sum_h = fixed_h_sum;
        for (idx, ch) in children.iter().enumerate() {
            if flex_specs.get(idx).is_some_and(|sp| sp.0 > 0.0) {
                let cm = margins.get(idx).copied().unwrap_or(SignedEdges::ZERO);
                let share = shares.get(idx).copied().unwrap_or(0.0);
                let box_h = (share - (cm.top + cm.bottom)).max(0.0);
                let sz = self.measure_with_indef(
                    ch,
                    (inner_aw - (cm.left + cm.right)).max(0.0),
                    box_h,
                    depth.saturating_add(1),
                    owner,
                    ch_indef_w,
                    false,
                );
                max_w_child = max_w_child.max(sz.w + cm.left + cm.right);
                sum_h += box_h + cm.top + cm.bottom;
            }
        }
        let w = clamp_dim(max_w_child + pad_h, style.min_width.map(sanitize_px), max_w, fixed_w);
        let h = clamp_dim(
            sum_h + pad_v,
            style.min_height.map(sanitize_px),
            style.max_height.map(sanitize_px),
            fixed_h,
        );
        Size { w, h }
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn measure_stack(
        &mut self,
        style: &ContainerStyle,
        children: &[ViewNode],
        aw: f32,
        ah: f32,
        depth: usize,
        owner: &OwnerScope<'_>,
        indef_w: bool,
        indef_h: bool,
    ) -> Size {
        let inset = add_edges(style.padding, self.style_border_edges(style, owner));
        let pad_h = inset.horiz();
        let pad_v = inset.vert();
        let max_w = style.max_width.map(sanitize_px);
        let fixed_w = resolved_fixed_w(style, aw, indef_w);
        let fixed_h = resolved_fixed_h(style, ah, indef_h);
        let ch_indef_w = if fixed_w.is_some() { false } else { indef_w };
        let ch_indef_h = if fixed_h.is_some() { false } else { indef_h };
        let eff_aw = fixed_w.or(max_w).map(|c| c.min(aw)).unwrap_or(aw);
        let inner_aw = (eff_aw - pad_h).max(0.0);
        let inner_ah = (ah - pad_v).max(0.0);
        let mut max_w_child = 0.0_f32;
        let mut max_h_child = 0.0_f32;
        for ch in children {
            if node_style(ch).is_some_and(|s| s.inset.is_some()) {
                continue;
            }
            let cm = node_margin(ch);
            let sz = self.measure_with_indef(
                ch,
                (inner_aw - (cm.left + cm.right)).max(0.0),
                (inner_ah - (cm.top + cm.bottom)).max(0.0),
                depth.saturating_add(1),
                owner,
                ch_indef_w,
                ch_indef_h,
            );
            max_w_child = max_w_child.max(sz.w + cm.left + cm.right);
            max_h_child = max_h_child.max(sz.h + cm.top + cm.bottom);
        }
        let w = clamp_dim(max_w_child + pad_h, style.min_width.map(sanitize_px), max_w, fixed_w);
        let h = clamp_dim(
            max_h_child + pad_v,
            style.min_height.map(sanitize_px),
            style.max_height.map(sanitize_px),
            fixed_h,
        );
        Size { w, h }
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn measure_leaf_or_special(
        &mut self,
        node: &ViewNode,
        aw: f32,
        ah: f32,
        depth: usize,
        owner: &OwnerScope<'_>,
        indef_w: bool,
        indef_h: bool,
    ) -> Size {
        match node {
            ViewNode::Text {
                text,
                size,
                weight,
                family,
                overflow,
                max_lines,
                italic,
                font_stack,
                line_height,
                letter_spacing,
                tabular_nums,
                white_space,
                ..
            } => {
                let sz = sanitize_px(*size);
                let ts = TextStyle {
                    weight: *weight,
                    family: *family,
                    italic: *italic,
                    font_stack,
                    letter_spacing: *letter_spacing,
                    tabular_nums: *tabular_nums,
                };
                let m = self.measurer.metrics_styled(sz, ts);
                let (lh, _) = css_line_box_baseline(m, *line_height);
                match overflow {
                    TextOverflow::Wrap => {
                        let lines = wrap_text_styled(
                            self.measurer,
                            text,
                            sz,
                            ts,
                            *white_space,
                            WrapOptions::new(aw, *max_lines, false),
                        );
                        let raw_w = lines
                            .iter()
                            .map(|l| self.measurer.measure_width_styled(l, sz, ts))
                            .fold(0.0_f32, f32::max);
                        let w = if matches!(*white_space, WhiteSpace::Pre | WhiteSpace::NoWrap) {
                            raw_w.ceil()
                        } else {
                            raw_w.ceil().min(aw.ceil())
                        };
                        let h = (lines.len().max(1) as f32 * lh).ceil();
                        Size {
                            w: sanitize_px(w),
                            h: sanitize_px(h),
                        }
                    }
                    TextOverflow::Clip | TextOverflow::Ellipsis => {
                        let raw_w = self.measurer.measure_width_styled(text, sz, ts);
                        Size {
                            w: sanitize_px(raw_w.ceil()).min(sanitize_px(aw.ceil())),
                            h: sanitize_px(lh.ceil()),
                        }
                    }
                }
            }
            ViewNode::RichText {
                spans,
                default_size,
                default_weight,
                default_family,
                overflow,
                max_lines,
                default_italic,
                default_font_stack,
                line_height,
                default_letter_spacing,
                default_tabular_nums,
                white_space,
                ..
            } => {
                let d_ls = if default_letter_spacing.is_finite() {
                    *default_letter_spacing
                } else {
                    0.0
                };
                let lh = line_height.filter(|v| v.is_finite() && *v > 0.0).map(sanitize_px);
                let layout = self.layout_rich_text(
                    spans,
                    RichStyle {
                        default_size: sanitize_px(*default_size),
                        default_weight: *default_weight,
                        default_family: *default_family,
                        default_italic: *default_italic,
                        default_font_stack,
                        line_height: lh,
                        default_letter_spacing: d_ls,
                        default_tabular_nums: *default_tabular_nums,
                        white_space: *white_space,
                        max_width: aw,
                        overflow: *overflow,
                        max_lines: *max_lines,
                    },
                );
                let w = if matches!(*white_space, WhiteSpace::NoWrap | WhiteSpace::Pre)
                    && *overflow != TextOverflow::Ellipsis
                {
                    sanitize_px(layout.max_line_w.ceil())
                } else {
                    sanitize_px(layout.max_line_w.ceil()).min(sanitize_px(aw.ceil()))
                };
                Size {
                    w,
                    h: sanitize_px(layout.total_h.ceil()),
                }
            }
            ViewNode::Icon { size, .. } => {
                let s = sanitize_px(*size);
                Size { w: s, h: s }
            }
            ViewNode::Circle {
                radius,
                border_width,
                halo_radius,
                ..
            } => {
                let r = sanitize_px(*radius);
                let bw = sanitize_px(*border_width);
                let hr = halo_radius.map(sanitize_px).unwrap_or(0.0);
                let d = r.max(hr) * 2.0 + bw;
                Size {
                    w: sanitize_px(d),
                    h: sanitize_px(d),
                }
            }
            ViewNode::Divider {
                horizontal, thickness, ..
            } => {
                let t = sanitize_px(*thickness).max(1.0);
                if *horizontal {
                    Size { w: aw, h: t }
                } else {
                    Size { w: t, h: ah.min(16.0) }
                }
            }
            ViewNode::Spacer { min_px, .. } => {
                let mp = sanitize_px(*min_px);
                Size { w: mp, h: mp }
            }
            ViewNode::TextInput {
                id,
                value,
                placeholder,
                multiline,
                max_lines,
                masked,
                size,
                weight,
                family,
                border,
                focused_border,
                padding,
                disabled,
                line_height,
                ..
            } => {
                let sz = sanitize_px(*size);
                let m = self.measurer.metrics(sz, *weight, *family);
                let focused = self.is_focused(Some(id.as_str()), owner) && !*disabled;
                let bw = border_side_width(Some(if focused { *focused_border } else { *border }));
                let pad_h = sanitize_px(padding.left) + sanitize_px(padding.right) + 2.0 * bw;
                let pad_v = sanitize_px(padding.top) + sanitize_px(padding.bottom) + 2.0 * bw;
                let inner_w = (aw - pad_h).max(0.0);
                let vis_lines = if *multiline {
                    let cap = (*max_lines).max(1) as usize;
                    let text = if value.is_empty() { placeholder } else { value };
                    let font = FieldFont {
                        size: sz,
                        weight: *weight,
                        family: *family,
                    };
                    let lines = if *masked {
                        1
                    } else {
                        PlacedField::break_lines(self.measurer, text, font, inner_w).len()
                    };
                    lines.clamp(1, cap)
                } else {
                    1
                };
                Size {
                    w: aw,
                    h: sanitize_px(vis_lines as f32 * line_height.map_or(m.line_height, sanitize_px) + pad_v),
                }
            }
            ViewNode::VirtualList { padding, .. } => {
                if owner.plugin_id.is_some() {
                    return Size::default();
                }
                let pad_h = sanitize_px(padding.left) + sanitize_px(padding.right);
                let pad_v = sanitize_px(padding.top) + sanitize_px(padding.bottom);
                Size {
                    w: aw.max(pad_h),
                    h: ah.max(pad_v),
                }
            }
            ViewNode::PluginSlot {
                id,
                plugin_id,
                title_badge,
                max_height,
                payload,
                fallback_text,
                ..
            } => {
                if owner.plugin_id.is_some() {
                    return Size::default();
                }
                let hdr_total = PLUGIN_HEADER_HEIGHT_PX + 1.0;
                let eff_max_h = max_height
                    .and_then(|mh| (mh.is_finite() && mh > 0.0).then_some(sanitize_px(mh)))
                    .unwrap_or(DEFAULT_PLUGIN_SLOT_MAX_HEIGHT_PX)
                    .max(hdr_total);
                let inner_w = (aw - 16.0).max(0.0);
                let is_contained_badge = title_badge
                    .as_deref()
                    .map(sanitize_identifier)
                    .is_some_and(|b| b.eq_ignore_ascii_case("contained"));
                let body_h = if let Some(raw) = payload {
                    match self.decode_slot_cached(id.as_deref(), node, &raw.bytes, owner) {
                        Ok(decoded) => {
                            let clean_pid = sanitize_identifier(plugin_id);
                            let child_owner = OwnerScope {
                                plugin_id: Some(&clean_pid),
                                clamp_rect: None,
                                indef_w: false,
                                indef_h: false,
                            };
                            let inner_h = (eff_max_h - hdr_total).max(0.0).min(ah);
                            self.measure(
                                &decoded.view.root,
                                inner_w,
                                inner_h,
                                depth.saturating_add(1),
                                &child_owner,
                            )
                            .h
                            .max(24.0)
                        }
                        Err(_) => self.measure_fallback_height(fallback_text, inner_w, true),
                    }
                } else {
                    self.measure_fallback_height(fallback_text, inner_w, is_contained_badge)
                };
                let total_h = (hdr_total + body_h + 16.0).min(eff_max_h);
                Size {
                    w: aw,
                    h: sanitize_px(total_h),
                }
            }
            ViewNode::Child { frag_key } => {
                if owner.plugin_id.is_some() {
                    return Size::default();
                }
                if let Some(child_node) = self.resolve_child(frag_key) {
                    self.measure(child_node, aw, ah, depth.saturating_add(1), owner)
                } else {
                    Size::default()
                }
            }
            ViewNode::Image {
                image_id,
                width,
                height,
                ..
            } => {
                if owner.plugin_id.is_some() {
                    return Size::default();
                }
                let intrinsic = self
                    .image_sizes
                    .and_then(|m| m.get(image_id))
                    .copied()
                    .map(|(iw, ih)| (iw as f32, ih as f32));
                match (width.map(sanitize_px), height.map(sanitize_px), intrinsic) {
                    (Some(w), Some(h), _) => Size { w, h },
                    (Some(w), None, Some((iw, ih))) if iw > 0.0 => Size {
                        w,
                        h: sanitize_px(w * (ih / iw)),
                    },
                    (None, Some(h), Some((iw, ih))) if ih > 0.0 => Size {
                        w: sanitize_px(h * (iw / ih)),
                        h,
                    },
                    (Some(w), None, _) => Size { w, h: 0.0 },
                    (None, Some(h), _) => Size { w: 0.0, h },
                    (None, None, Some((iw, ih))) => Size {
                        w: sanitize_px(iw.min(aw)),
                        h: sanitize_px(ih.min(ah)),
                    },
                    (None, None, None) => Size::default(),
                }
            }
            // ---- Scroll
            ViewNode::ScrollBox { style, axis, child, .. } => {
                let inset = add_edges(style.padding, self.style_border_edges(style, owner));
                let pad_h = inset.horiz();
                let pad_v = inset.vert();
                let max_w = style.max_width.map(sanitize_px);
                let max_h = style.max_height.map(sanitize_px);
                let fixed_w = resolved_fixed_w(style, aw, indef_w);
                let fixed_h = resolved_fixed_h(style, ah, indef_h);
                let scroll_x = matches!(axis, ScrollAxis::X | ScrollAxis::Both);
                let scroll_y = matches!(axis, ScrollAxis::Y | ScrollAxis::Both);
                let child_aw = if scroll_x {
                    MAX_COORD_PX
                } else {
                    (fixed_w.or(max_w).map(|c| c.min(aw)).unwrap_or(aw) - pad_h).max(0.0)
                };
                let child_ah = if scroll_y {
                    MAX_COORD_PX
                } else {
                    (fixed_h.or(max_h).map(|c| c.min(ah)).unwrap_or(ah) - pad_v).max(0.0)
                };
                let child_indef_w = scroll_x || (fixed_w.is_none() && indef_w);
                let child_indef_h = scroll_y || (fixed_h.is_none() && indef_h);
                let ch_sz = child
                    .as_ref()
                    .map(|c| {
                        self.measure_with_indef(
                            c,
                            child_aw,
                            child_ah,
                            depth.saturating_add(1),
                            owner,
                            child_indef_w,
                            child_indef_h,
                        )
                    })
                    .unwrap_or_default();
                let w = clamp_dim(ch_sz.w + pad_h, style.min_width.map(sanitize_px), max_w, fixed_w).min(aw);
                let h = clamp_dim(ch_sz.h + pad_v, style.min_height.map(sanitize_px), max_h, fixed_h).min(ah);
                Size { w, h }
            }
            _ => Size::default(),
        }
    }

    fn measure_fallback_height(&self, fallback: &str, avail_w: f32, with_shield: bool) -> f32 {
        let m = self.measurer.metrics(12.0, FontWeight::Regular, FontFamily::Sans);
        let text_w = if with_shield {
            (avail_w - (PLUGIN_FALLBACK_SHIELD_SIZE_PX + PLUGIN_FALLBACK_SHIELD_GAP_PX)).max(0.0)
        } else {
            avail_w.max(0.0)
        };
        let lines = wrap_text(
            self.measurer,
            fallback,
            12.0,
            FontWeight::Regular,
            FontFamily::Sans,
            WrapOptions::new(text_w, Some(3), true),
        );
        let text_h = lines.len().max(1) as f32 * m.line_height;
        if with_shield {
            text_h.max(PLUGIN_FALLBACK_SHIELD_SIZE_PX)
        } else {
            text_h
        }
    }

    // ---- Placement

    fn place(&mut self, node: &ViewNode, rect: Rect, depth: usize, owner: &OwnerScope<'_>) {
        if depth > MAX_LAYOUT_DEPTH || self.nodes_placed >= MAX_LAYOUT_NODES {
            return;
        }
        self.nodes_placed = self.nodes_placed.saturating_add(1);

        let snapped = snap_rect(rect.x, rect.y, rect.w, rect.h);
        let placed_rect = match owner.clamp_rect {
            Some(bound) => clamp_to_rect(snapped, bound),
            None => snapped,
        };
        if placed_rect.is_empty() && !matches!(node, ViewNode::Divider { .. }) {
            return;
        }

        let pushed_id = node_raw_id(node).map(|raw| self.scoped_id(raw, owner));
        let cmd_start = self.cmds.len();
        if let Some(ref sid) = pushed_id {
            self.id_stack.push((owner.plugin_id.map(str::to_owned), sid.clone()));
        }
        self.place_inner(node, placed_rect, depth, owner);
        if let Some(sid) = pushed_id {
            let _ = self.id_stack.pop();
            self.subtree_cmd_ranges.insert(sid, (cmd_start, self.cmds.len()));
        }
    }

    fn place_inner(&mut self, node: &ViewNode, placed_rect: Rect, depth: usize, owner: &OwnerScope<'_>) {
        match node {
            ViewNode::Box { style, child } => {
                self.place_box(placed_rect, style, child.as_deref(), depth, owner);
            }
            ViewNode::Row {
                style,
                gap,
                align,
                justify,
                wrap,
                children,
            } => {
                self.place_row(
                    placed_rect,
                    style,
                    FlexLayout {
                        gap: *gap,
                        align: *align,
                        justify: *justify,
                        wrap: *wrap,
                    },
                    children,
                    depth,
                    owner,
                );
            }
            ViewNode::Column {
                style,
                gap,
                align,
                justify,
                children,
            } => {
                self.place_column(
                    placed_rect,
                    style,
                    FlexLayout {
                        gap: *gap,
                        align: *align,
                        justify: *justify,
                        wrap: false,
                    },
                    children,
                    depth,
                    owner,
                );
            }
            ViewNode::Stack { style, align, children } => {
                self.place_stack(placed_rect, style, *align, children, depth, owner);
            }
            ViewNode::ScrollBox {
                style,
                scroll_id,
                axis,
                child,
            } => {
                self.place_scroll_box(placed_rect, style, scroll_id, *axis, child.as_deref(), depth, owner);
            }
            ViewNode::StateWrap { state, child } => {
                if state.visible == Some(false) {
                    return;
                }
                let group_alpha = state
                    .opacity
                    .filter(|a| a.is_finite())
                    .map(|a| a.clamp(0.0, 1.0))
                    .filter(|a| *a < 0.999);
                let before = (self.cmds.len(), self.text_runs.len());
                if let Some(alpha) = group_alpha {
                    self.cmds.push(DrawCmd::PushOpacity { alpha });
                }
                if let Some(raw_id) = state.id.as_deref() {
                    let role = state.role.as_deref().unwrap_or("group");
                    let label = state
                        .accessible_name
                        .as_deref()
                        .unwrap_or_else(|| single_text_label(Some(child)));
                    self.emit_semantic(raw_id, role, placed_rect, label, state.disabled, owner);
                }
                self.place(child, placed_rect, depth.saturating_add(1), owner);
                if group_alpha == Some(0.0) {
                    // Nobody can see it. It keeps its place, and can be pointed at and found by its name.
                    self.take_back(before);
                } else if group_alpha.is_some() {
                    self.cmds.push(DrawCmd::PopOpacity);
                }
            }
            ViewNode::Overlay { anchor, .. } => {
                self.place(anchor, placed_rect, depth.saturating_add(1), owner);
            }
            ViewNode::Tooltip { child, .. }
            | ViewNode::Drag { child, .. }
            | ViewNode::Selectable { child, .. }
            | ViewNode::Links { child, .. }
            | ViewNode::TextField { child, .. }
            | ViewNode::Motion { child, .. } => {
                self.place(child, placed_rect, depth.saturating_add(1), owner);
            }
            other => {
                self.place_leaf_or_special(other, placed_rect, depth, owner);
            }
        }
    }

    /// Forget what was drawn since there were `cmds` commands and `runs` pieces of text, and every
    /// reference to it.
    fn take_back(&mut self, (cmds, runs): (usize, usize)) {
        self.cmds.truncate(cmds);
        if self.text_runs.len() > runs {
            self.text_runs.truncate(runs);
            for of in self.subtree_text_runs.values_mut() {
                of.retain(|run| *run < runs);
            }
        }
        for range in self.subtree_cmd_ranges.values_mut() {
            *range = (range.0.min(cmds), range.1.min(cmds));
        }
    }

    #[inline(never)]
    fn place_leaf_or_special(&mut self, node: &ViewNode, placed_rect: Rect, depth: usize, owner: &OwnerScope<'_>) {
        match node {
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
            } => {
                let mut s_count = 0_u64;
                let sz = track_px(*size, &mut s_count);
                let ls = if letter_spacing.is_finite() {
                    *letter_spacing
                } else {
                    s_count = s_count.saturating_add(1);
                    0.0
                };
                self.record_sanitized(owner, s_count);
                let source_id = id.as_deref().map(|raw_id| self.scoped_id(raw_id, owner));
                if let Some(raw_id) = id {
                    self.emit_semantic(raw_id, "text", placed_rect, text, false, owner);
                }
                let ts = TextStyle {
                    weight: *weight,
                    family: *family,
                    italic: *italic,
                    font_stack,
                    letter_spacing: ls,
                    tabular_nums: *tabular_nums,
                };
                let m = self.measurer.metrics_styled(sz, ts);
                let (lh, baseline_off) = css_line_box_baseline(m, *line_height);
                let synth_italic = self.measurer.resolve_italic(ts);
                let run_h = lh.max(m.line_height).max(sz).max(1.0);
                match overflow {
                    TextOverflow::Wrap => {
                        let lines = wrap_text_styled(
                            self.measurer,
                            text,
                            sz,
                            ts,
                            *white_space,
                            WrapOptions::new(placed_rect.w, *max_lines, *white_space != WhiteSpace::NoWrap),
                        );
                        let ranges = map_wrapped_lines_to_source_ranges(text, &lines);
                        let mut y = placed_rect.y;
                        for (idx, line) in lines.into_iter().enumerate() {
                            if y >= placed_rect.bottom() + lh {
                                break;
                            }
                            let (byte_start, byte_end) = ranges.get(idx).copied().unwrap_or((0, text.len()));
                            let run_w = self.measurer.measure_width_styled(&line, sz, ts).max(1.0);
                            let cmd_index = self.cmds.len();
                            self.cmds.push(DrawCmd::Text {
                                x: placed_rect.x,
                                y,
                                baseline_y: y + baseline_off,
                                size: sz,
                                weight: *weight,
                                family: *family,
                                color: *color,
                                text: line.clone(),
                                italic: *italic,
                                synthesize_italic: synth_italic,
                                font_stack: font_stack.clone(),
                                letter_spacing: ls,
                                tabular_nums: *tabular_nums,
                                underline: *underline,
                                strikethrough: *strikethrough,
                                gradient: None,
                            });
                            self.record_text_run(
                                TextRun {
                                    cmd_index,
                                    source_id: source_id.clone(),
                                    span_index: 0,
                                    byte_start,
                                    byte_end,
                                    rect: Rect::new(placed_rect.x, y, run_w, run_h),
                                    baseline_y: y + baseline_off,
                                    text: line,
                                    size: sz,
                                    weight: *weight,
                                    family: *family,
                                    italic: *italic,
                                    font_stack: font_stack.clone(),
                                    letter_spacing: ls,
                                    tabular_nums: *tabular_nums,
                                },
                                owner,
                            );
                            y += lh;
                        }
                    }
                    TextOverflow::Ellipsis => {
                        let collapsed;
                        let src = if *white_space == WhiteSpace::NoWrap {
                            collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
                            collapsed.as_str()
                        } else {
                            text.as_str()
                        };
                        let fitted = truncate_ellipsis_styled(self.measurer, src, sz, ts, placed_rect.w);
                        let run_w = self.measurer.measure_width_styled(&fitted, sz, ts).max(1.0);
                        let cmd_index = self.cmds.len();
                        self.cmds.push(DrawCmd::Text {
                            x: placed_rect.x,
                            y: placed_rect.y,
                            baseline_y: placed_rect.y + baseline_off,
                            size: sz,
                            weight: *weight,
                            family: *family,
                            color: *color,
                            text: fitted.clone(),
                            italic: *italic,
                            synthesize_italic: synth_italic,
                            font_stack: font_stack.clone(),
                            letter_spacing: ls,
                            tabular_nums: *tabular_nums,
                            underline: *underline,
                            strikethrough: *strikethrough,
                            gradient: None,
                        });
                        self.record_text_run(
                            TextRun {
                                cmd_index,
                                source_id,
                                span_index: 0,
                                byte_start: 0,
                                byte_end: text.len(),
                                rect: Rect::new(placed_rect.x, placed_rect.y, run_w, run_h),
                                baseline_y: placed_rect.y + baseline_off,
                                text: fitted,
                                size: sz,
                                weight: *weight,
                                family: *family,
                                italic: *italic,
                                font_stack: font_stack.clone(),
                                letter_spacing: ls,
                                tabular_nums: *tabular_nums,
                            },
                            owner,
                        );
                    }
                    TextOverflow::Clip => {
                        self.push_clip(placed_rect);
                        let run_w = self.measurer.measure_width_styled(text, sz, ts).max(1.0);
                        let cmd_index = self.cmds.len();
                        self.cmds.push(DrawCmd::Text {
                            x: placed_rect.x,
                            y: placed_rect.y,
                            baseline_y: placed_rect.y + baseline_off,
                            size: sz,
                            weight: *weight,
                            family: *family,
                            color: *color,
                            text: text.clone(),
                            italic: *italic,
                            synthesize_italic: synth_italic,
                            font_stack: font_stack.clone(),
                            letter_spacing: ls,
                            tabular_nums: *tabular_nums,
                            underline: *underline,
                            strikethrough: *strikethrough,
                            gradient: None,
                        });
                        self.record_text_run(
                            TextRun {
                                cmd_index,
                                source_id,
                                span_index: 0,
                                byte_start: 0,
                                byte_end: text.len(),
                                rect: Rect::new(placed_rect.x, placed_rect.y, run_w, run_h),
                                baseline_y: placed_rect.y + baseline_off,
                                text: text.clone(),
                                size: sz,
                                weight: *weight,
                                family: *family,
                                italic: *italic,
                                font_stack: font_stack.clone(),
                                letter_spacing: ls,
                                tabular_nums: *tabular_nums,
                            },
                            owner,
                        );
                        self.pop_clip();
                    }
                }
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
            } => {
                let mut s_count = 0_u64;
                let d_sz = track_px(*default_size, &mut s_count);
                let d_ls = if default_letter_spacing.is_finite() {
                    *default_letter_spacing
                } else {
                    s_count = s_count.saturating_add(1);
                    0.0
                };
                let lh = line_height.and_then(|v| {
                    if v.is_finite() && v > 0.0 {
                        Some(track_px(v, &mut s_count))
                    } else {
                        s_count = s_count.saturating_add(1);
                        None
                    }
                });
                self.record_sanitized(owner, s_count);
                let source_id = id.as_deref().map(|raw_id| self.scoped_id(raw_id, owner));
                if let Some(raw_id) = id {
                    let combined: String = spans.iter().map(|s| s.text.as_str()).collect();
                    self.emit_semantic(raw_id, "rich_text", placed_rect, &combined, false, owner);
                }
                let rich = self.layout_rich_text(
                    spans,
                    RichStyle {
                        default_size: d_sz,
                        default_weight: *default_weight,
                        default_family: *default_family,
                        default_italic: *default_italic,
                        default_font_stack,
                        line_height: lh,
                        default_letter_spacing: d_ls,
                        default_tabular_nums: *default_tabular_nums,
                        white_space: *white_space,
                        max_width: placed_rect.w,
                        overflow: *overflow,
                        max_lines: *max_lines,
                    },
                );
                if matches!(*overflow, TextOverflow::Clip | TextOverflow::Ellipsis) {
                    self.push_clip(placed_rect);
                }
                let mut line_y = placed_rect.y;
                for line in rich.lines {
                    let baseline_y = line_y + line.baseline_off;
                    for seg in line.segments {
                        let seg_x = placed_rect.x + seg.x;
                        let seg_y = baseline_y - seg.metrics.ascent;
                        if seg.has_pill {
                            let pill_y = (seg_y - seg.pad_y).round();
                            let pill_h = (seg.metrics.ascent + seg.metrics.descent + 2.0 * seg.pad_y).round();
                            let bw = seg.border.map(|b| sanitize_px(b.width)).unwrap_or(0.0);
                            let bc = seg.border.map(|b| b.color).unwrap_or(Color::TRANSPARENT);
                            self.cmds.push(DrawCmd::RoundedRect {
                                x: seg_x.round(),
                                y: pill_y,
                                w: seg.box_w.round().max(1.0),
                                h: pill_h.max(1.0),
                                radius: seg.radius,
                                fill: seg.bg.unwrap_or(Color::TRANSPARENT),
                                border_width: bw,
                                border_color: bc,
                            });
                        }
                        let seg_italic = seg.italic.unwrap_or(*default_italic);
                        let seg_stack = seg.font_stack.as_deref().unwrap_or(default_font_stack.as_slice());
                        let seg_ls = seg.letter_spacing.unwrap_or(d_ls);
                        let seg_tab = seg.tabular_nums.unwrap_or(*default_tabular_nums);
                        let seg_ul = seg.underline.unwrap_or(*default_underline);
                        let seg_st = seg.strikethrough.unwrap_or(*default_strikethrough);
                        let synth_italic = self.measurer.resolve_italic(TextStyle {
                            weight: seg.weight,
                            family: seg.family,
                            italic: seg_italic,
                            font_stack: seg_stack,
                            letter_spacing: seg_ls,
                            tabular_nums: seg_tab,
                        });
                        let run_x = seg_x + seg.pad_x;
                        let run_w = (seg.box_w - 2.0 * seg.pad_x).max(1.0);
                        let run_h = seg.metrics.line_height.max(seg.size).max(1.0);
                        let cmd_index = self.cmds.len();
                        if seg.text != "\t" {
                            self.cmds.push(DrawCmd::Text {
                                x: run_x,
                                y: seg_y,
                                baseline_y,
                                size: seg.size,
                                weight: seg.weight,
                                family: seg.family,
                                color: seg.color.unwrap_or(*default_color),
                                text: seg.text.clone(),
                                italic: seg_italic,
                                synthesize_italic: synth_italic,
                                font_stack: seg_stack.to_vec(),
                                letter_spacing: seg_ls,
                                tabular_nums: seg_tab,
                                underline: seg_ul,
                                strikethrough: seg_st,
                                gradient: None,
                            });
                        } else if seg_ul || seg_st {
                            let col = seg.color.unwrap_or(*default_color);
                            let thick = (seg.size / 14.0).max(1.0);
                            if seg_ul {
                                let uy = (baseline_y + (seg.metrics.descent * 0.35).max(1.5)).round();
                                self.cmds.push(DrawCmd::Rect {
                                    x: run_x,
                                    y: uy,
                                    w: run_w,
                                    h: thick,
                                    fill: col,
                                });
                            }
                            if seg_st {
                                let sy = (baseline_y - seg.metrics.ascent * 0.35).round();
                                self.cmds.push(DrawCmd::Rect {
                                    x: run_x,
                                    y: sy,
                                    w: run_w,
                                    h: thick,
                                    fill: col,
                                });
                            }
                        }
                        self.record_text_run(
                            TextRun {
                                cmd_index,
                                source_id: source_id.clone(),
                                span_index: seg.span_index,
                                byte_start: seg.byte_start,
                                byte_end: seg.byte_end,
                                rect: Rect::new(run_x, seg_y, run_w, run_h),
                                baseline_y,
                                text: seg.text,
                                size: seg.size,
                                weight: seg.weight,
                                family: seg.family,
                                italic: seg_italic,
                                font_stack: seg_stack.to_vec(),
                                letter_spacing: seg_ls,
                                tabular_nums: seg_tab,
                            },
                            owner,
                        );
                    }
                    line_y += line.line_advance;
                }
                if matches!(*overflow, TextOverflow::Clip | TextOverflow::Ellipsis) {
                    self.pop_clip();
                }
            }
            ViewNode::Icon {
                id,
                source,
                size,
                stroke_width,
                rotate_deg,
                color,
            } => {
                let mut s_count = 0_u64;
                let sz = track_px(*size, &mut s_count);
                let rot = if rotate_deg.is_finite() {
                    *rotate_deg
                } else {
                    s_count = s_count.saturating_add(1);
                    0.0
                };
                self.record_sanitized(owner, s_count);
                let icon_box = snap_rect(
                    placed_rect.x,
                    placed_rect.y,
                    sz.min(placed_rect.w),
                    sz.min(placed_rect.h),
                );
                if let Some(raw_id) = id {
                    self.emit_semantic(raw_id, "icon", icon_box, "", false, owner);
                }
                let resolved_shape = match source {
                    IconSource::Shape(shape) => {
                        if owner.plugin_id.is_some() {
                            if let Some(pid) = owner.plugin_id {
                                let entry = self
                                    .owner_facts
                                    .entry(pid.to_owned())
                                    .or_insert_with(|| OwnerFacts::new(pid));
                                entry.blocked_foreign_actions = entry.blocked_foreign_actions.saturating_add(1);
                            }
                            None
                        } else {
                            Some(shape.clone())
                        }
                    }
                    IconSource::Named(name) => self.host_icons.and_then(|map| map.get(name).cloned()),
                };
                if let Some(shape) = resolved_shape {
                    let sw_raw = stroke_width.unwrap_or(shape.stroke_width);
                    let sw = if sw_raw.is_finite() && sw_raw > 0.0 {
                        sw_raw
                    } else {
                        1.5
                    };
                    self.cmds.push(DrawCmd::Icon {
                        x: icon_box.x,
                        y: icon_box.y,
                        size: icon_box.w.min(icon_box.h),
                        shape,
                        stroke_width: sw,
                        rotate_deg: rot,
                        color: *color,
                    });
                }
            }
            ViewNode::Circle {
                id,
                radius,
                fill,
                border_width,
                border_color,
                halo_radius,
                halo_color,
            } => {
                let mut s_count = 0_u64;
                let r = track_px(*radius, &mut s_count);
                let bw = track_px(*border_width, &mut s_count);
                let hr = halo_radius.map(|v| track_px(v, &mut s_count));
                self.record_sanitized(owner, s_count);
                let cx = placed_rect.x + placed_rect.w * 0.5;
                let cy = placed_rect.y + placed_rect.h * 0.5;
                if let Some(raw_id) = id {
                    self.emit_semantic(raw_id, "circle", placed_rect, "", false, owner);
                }
                if let (Some(halo_r), Some(halo_c)) = (hr, *halo_color)
                    && halo_r > 0.0
                    && halo_c.a > 0
                {
                    self.cmds.push(DrawCmd::Circle {
                        cx,
                        cy,
                        r: halo_r,
                        fill: halo_c,
                        border_width: 0.0,
                        border_color: Color::TRANSPARENT,
                    });
                }
                self.cmds.push(DrawCmd::Circle {
                    cx,
                    cy,
                    r,
                    fill: *fill,
                    border_width: bw,
                    border_color: *border_color,
                });
            }
            ViewNode::Divider {
                horizontal,
                thickness,
                color,
            } => {
                if placed_rect.intersect(self.current_clip()).is_empty() {
                    return;
                }
                let mut s_count = 0_u64;
                let t = track_px(*thickness, &mut s_count).max(1.0);
                self.record_sanitized(owner, s_count);
                if *horizontal {
                    let y = placed_rect.y.round() + 0.5;
                    self.cmds.push(DrawCmd::Line {
                        x1: placed_rect.x.round(),
                        y1: y,
                        x2: placed_rect.right().round(),
                        y2: y,
                        width: t,
                        color: *color,
                    });
                } else {
                    let x = placed_rect.x.round() + 0.5;
                    self.cmds.push(DrawCmd::Line {
                        x1: x,
                        y1: placed_rect.y.round(),
                        x2: x,
                        y2: placed_rect.bottom().round(),
                        width: t,
                        color: *color,
                    });
                }
            }
            ViewNode::Spacer { .. } => {}
            ViewNode::TextInput {
                id,
                value,
                placeholder,
                multiline,
                max_lines: _,
                masked,
                size,
                weight,
                family,
                color,
                placeholder_color,
                bg,
                border,
                focused_border,
                radius,
                padding,
                disabled,
                on_edit,
                on_submit: _,
                line_height,
            } => {
                if let Some(parent_pid) = owner.plugin_id {
                    let entry = self
                        .owner_facts
                        .entry(parent_pid.to_owned())
                        .or_insert_with(|| OwnerFacts::new(parent_pid));
                    entry.views_rejected = entry.views_rejected.saturating_add(1);
                    return;
                }
                let mut s_count = 0_u64;
                let sz = track_px(*size, &mut s_count);
                let pad = track_edges(*padding, &mut s_count);
                let rad = track_radius(*radius, &mut s_count);
                let b_norm = track_border(*border, &mut s_count);
                let b_foc = track_border(*focused_border, &mut s_count);
                self.record_sanitized(owner, s_count);

                let focused = self.is_focused(Some(id.as_str()), owner) && !*disabled;
                let active_border = if focused { b_foc } else { b_norm };

                self.cmds.push(DrawCmd::RoundedRect {
                    x: placed_rect.x,
                    y: placed_rect.y,
                    w: placed_rect.w,
                    h: placed_rect.h,
                    radius: rad,
                    fill: *bg,
                    border_width: active_border.width,
                    border_color: active_border.color,
                });

                self.emit_semantic(id, "text_input", placed_rect, value, *disabled, owner);
                // Emit focusable hit box with real `Option<&ActionTarget>` (no dummy empty action).
                if owner.plugin_id.is_none() || on_edit.is_some() {
                    self.emit_hit_box(id, placed_rect, on_edit.as_ref(), *disabled, true, false, owner);
                }

                let bw = active_border.width;
                let inner = snap_rect(
                    placed_rect.x + bw + pad.left,
                    placed_rect.y + bw + pad.top,
                    (placed_rect.w - 2.0 * bw - pad.horiz()).max(0.0),
                    (placed_rect.h - 2.0 * bw - pad.vert()).max(0.0),
                );
                let m = self.measurer.metrics(sz, *weight, *family);
                // The letters stand in the middle of a line that is higher than they need.
                let line_h = line_height.map_or(m.line_height, sanitize_px);
                let lead = (line_h - m.line_height) / 2.0;
                let scoped_input_id = self.scoped_id(id, owner);
                let caret = self.caret.filter(|c| focused && c.id == scoped_input_id);
                let empty = PlacedField {
                    id: scoped_input_id.clone(),
                    inner,
                    value: String::new(),
                    mask: masked.then(|| mask_letter(self.measurer, *weight, *family)),
                    multiline: *multiline,
                    font: FieldFont {
                        size: sz,
                        weight: *weight,
                        family: *family,
                    },
                    line_height: line_h,
                    lines: Vec::new(),
                    scroll: self
                        .field_scrolls
                        .and_then(|all| all.get(&scoped_input_id))
                        .copied()
                        .unwrap_or_default(),
                };
                let mut field = empty.with_text(self.measurer, value);
                let caret_byte = caret.map_or(value.len(), |c| clamp_char_boundary(value, c.caret_byte));
                field.settle(self.measurer, focused.then_some(caret_byte));
                let is_placeholder = value.is_empty();
                let hint =
                    is_placeholder.then(|| PlacedField { mask: None, ..empty }.with_text(self.measurer, placeholder));
                let drawn = hint.as_ref().unwrap_or(&field);
                let draw_color = if is_placeholder { *placeholder_color } else { *color };

                self.push_clip(inner);
                // What is selected, as Chrome shows it: a fill, the text white, and no caret.
                let selected = caret
                    .and_then(|c| Some((c.selection_start_byte?, c.selection_end_byte?)))
                    .map(|(a, b)| {
                        (
                            clamp_char_boundary(value, a.min(b)),
                            clamp_char_boundary(value, a.max(b)),
                        )
                    })
                    .filter(|(a, b)| a < b);
                let fill = match self.theme {
                    Some(t) => t.input_selection,
                    None => {
                        if color.relative_luminance() > 0.5 {
                            Theme::dark().input_selection
                        } else {
                            Theme::light().input_selection
                        }
                    }
                };
                let selected_fg = self
                    .theme
                    .map_or(Theme::dark().input_selection_fg, |t| t.input_selection_fg);
                for (at, line) in drawn.lines.iter().enumerate() {
                    let y = drawn.top_of(at);
                    if y + line_h <= inner.y || y >= inner.bottom() {
                        continue;
                    }
                    let x = inner.x - drawn.scroll.x;
                    let mut text = drawn.shown(line.clone());
                    if *multiline {
                        text.truncate(text.trim_end_matches(' ').len());
                    }
                    let span = selected
                        .filter(|(a, b)| *a <= line.end && *b > line.start)
                        .map(|(a, b)| {
                            let (from, to) = (
                                drawn.x_in_line(self.measurer, at, a),
                                drawn.x_in_line(self.measurer, at, b),
                            );
                            // A line break that is selected can be seen, too.
                            let has_break =
                                b > line.end && drawn.lines.get(at + 1).is_some_and(|next| next.start > line.end);
                            let more = if has_break {
                                self.measurer.measure_width(" ", sz, *weight, *family)
                            } else {
                                0.0
                            };
                            Rect::new(x + from, y, to - from + more, line_h)
                        });
                    if let Some(r) = span {
                        self.cmds.push(DrawCmd::Rect {
                            x: r.x,
                            y: r.y,
                            w: r.w,
                            h: r.h,
                            fill,
                        });
                    }
                    let draw = |color: Color| DrawCmd::Text {
                        x,
                        y,
                        baseline_y: y + lead + m.ascent,
                        size: sz,
                        weight: *weight,
                        family: *family,
                        color,
                        text: text.clone(),
                        italic: false,
                        synthesize_italic: false,
                        font_stack: Vec::new(),
                        letter_spacing: 0.0,
                        tabular_nums: false,
                        underline: false,
                        strikethrough: false,
                        gradient: None,
                    };
                    self.cmds.push(draw(draw_color));
                    if let Some(r) = span {
                        self.push_clip(r.intersect(inner));
                        self.cmds.push(draw(selected_fg));
                        self.pop_clip();
                    }
                }
                if focused {
                    let (x, y) = field.caret_at(self.measurer, caret_byte);
                    let caret_rect = snap_rect(x, y + lead, 2.0, m.line_height.max(sz));
                    if selected.is_none() {
                        self.cmds.push(DrawCmd::Rect {
                            x: caret_rect.x,
                            y: caret_rect.y,
                            w: caret_rect.w,
                            h: caret_rect.h,
                            fill: *color,
                        });
                    }
                    self.focused_input_rect = Some(FocusedInputRect {
                        id: scoped_input_id,
                        rect: placed_rect,
                        multiline: *multiline,
                        masked: *masked,
                        font_size: sz,
                        family: *family,
                        caret_rect,
                        read_only: false,
                    });
                }
                self.pop_clip();
                self.fields.push(field);
            }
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
                items,
            } => {
                if let Some(parent_pid) = owner.plugin_id {
                    let entry = self
                        .owner_facts
                        .entry(parent_pid.to_owned())
                        .or_insert_with(|| OwnerFacts::new(parent_pid));
                    entry.views_rejected = entry.views_rejected.saturating_add(1);
                    return;
                }
                let scoped_scroll_id = self.scoped_id(scroll_id, owner);
                let mut s_count = 0_u64;
                let g = track_px(*gap, &mut s_count);
                let pad = track_edges(*padding, &mut s_count);
                self.record_sanitized(owner, s_count);

                if let Some(raw_id) = id {
                    self.emit_semantic(raw_id, "virtual_list", placed_rect, &scoped_scroll_id, false, owner);
                }

                let inner_h = (placed_rect.h - pad.vert()).max(0.0);
                let item_w = (placed_rect.w - pad.horiz()).max(0.0);
                let measure_w = item_w;

                let mut heights = Vec::with_capacity(items.len());
                let mut slice_h = 0.0_f32;
                let mut visible_rows_hint = 0_u32;
                let width_bits = f32_key_bits(measure_w);
                let scale_bits = f32_key_bits(self.scale_factor);
                let font_gen = self.vlist_measure_cache.map(|c| c.borrow().font_gen).unwrap_or(0);
                for (idx, item) in items.iter().enumerate() {
                    let item_key = item_keys.get(idx).filter(|k| !k.is_empty());
                    let h = if let (Some(cache_cell), Some(key_str)) = (self.vlist_measure_cache, item_key) {
                        let content_hash = self.hash_virtual_item(item, owner);
                        let cached_h = cache_cell
                            .borrow()
                            .lists
                            .get(&scoped_scroll_id)
                            .and_then(|m| m.get(key_str.as_str()))
                            .filter(|e| {
                                e.content_hash == content_hash
                                    && e.width_bits == width_bits
                                    && e.holds_at(inner_h)
                                    && e.scale_bits == scale_bits
                                    && e.font_gen == font_gen
                            })
                            .map(|e| e.height);
                        if let Some(hit_h) = cached_h {
                            hit_h
                        } else {
                            let measured_h = self.measure(item, measure_w, inner_h, depth.saturating_add(1), owner).h;
                            self.virtual_items_measured = self.virtual_items_measured.saturating_add(1);
                            let height_use = self.height_use(item);
                            cache_cell
                                .borrow_mut()
                                .lists
                                .entry(scoped_scroll_id.clone())
                                .or_default()
                                .insert(
                                    key_str.clone(),
                                    VirtualItemMeasureEntry {
                                        content_hash,
                                        width_bits,
                                        avail_h: inner_h,
                                        height_use,
                                        scale_bits,
                                        font_gen,
                                        height: measured_h,
                                    },
                                );
                            measured_h
                        }
                    } else {
                        let measured_h = self.measure(item, measure_w, inner_h, depth.saturating_add(1), owner).h;
                        self.virtual_items_measured = self.virtual_items_measured.saturating_add(1);
                        measured_h
                    };
                    if slice_h < inner_h {
                        visible_rows_hint = visible_rows_hint.saturating_add(1);
                    }
                    slice_h += h;
                    if idx + 1 < items.len() {
                        slice_h += g;
                    }
                    heights.push(h);
                }
                if let Some(cache_cell) = self.vlist_measure_cache {
                    let mut cache = cache_cell.borrow_mut();
                    if let Some(list_map) = cache.lists.get_mut(&scoped_scroll_id)
                        && list_map.len() > 4_096
                        && list_map.len() > items.len().saturating_mul(2)
                    {
                        let live: HashSet<&str> =
                            item_keys.iter().filter(|k| !k.is_empty()).map(String::as_str).collect();
                        list_map.retain(|k, _| live.contains(k.as_str()));
                    }
                }
                let visible_rows_hint = visible_rows_hint.max(1);
                let needs_scrollbar =
                    *show_scrollbar && (*total_items > u64::from(visible_rows_hint) || slice_h > inner_h + 0.5);

                let avg_item_h = if !items.is_empty() {
                    heights.iter().sum::<f32>() / items.len() as f32
                } else {
                    32.0
                };
                let content_height_f64 = if *total_items > items.len() as u64 {
                    let est = f64::from(avg_item_h) * (*total_items as f64)
                        + f64::from(g) * (total_items.saturating_sub(1) as f64);
                    est.max(f64::from(slice_h))
                } else {
                    f64::from(slice_h)
                };
                let max_scroll_f64 = (content_height_f64 - f64::from(inner_h)).max(0.0);
                let raw_offset = self.scroll_offsets.get(&scoped_scroll_id).copied().unwrap_or(0.0);
                let sub_offset_f64 = if raw_offset.is_finite() && raw_offset >= 0.0 {
                    f64::from(raw_offset)
                } else {
                    self.record_sanitized(owner, 1);
                    0.0
                };
                let max_slice_offset_f64 = f64::from((slice_h - inner_h).max(0.0));
                let slice_offset = sub_offset_f64.min(max_slice_offset_f64) as f32;
                let stride_f64 = f64::from(avg_item_h) + f64::from(g);
                let global_offset_f64 = (*first_item_index as f64) * stride_f64 + sub_offset_f64;
                let scroll_offset_px = global_offset_f64.clamp(0.0, max_scroll_f64) as f32;
                let content_height = content_height_f64 as f32;
                let max_scroll_px = max_scroll_f64 as f32;

                let list_clip = snap_rect(placed_rect.x + pad.left, placed_rect.y + pad.top, item_w, inner_h);
                self.push_clip(list_clip);
                let mut cur_y = list_clip.y - slice_offset;
                let mut pinned: Option<(usize, f32, f32)> = None;
                let mut item_tops = Vec::with_capacity(items.len());
                for (idx, (item, h)) in items.iter().zip(heights.iter().copied()).enumerate() {
                    item_tops.push(cur_y);
                    if node_style(item).is_some_and(|s| s.sticky) && cur_y <= list_clip.y {
                        pinned = Some((idx, cur_y, h));
                    }
                    cur_y += h + g;
                }
                let pinned_idx = pinned.map(|(i, _, _)| i);
                let pinned_y = pinned.map(|(p_idx, _, p_h)| {
                    let mut next_top = None;
                    for (idx, item) in items.iter().enumerate().skip(p_idx.saturating_add(1)) {
                        if node_style(item).is_some_and(|s| s.sticky) {
                            next_top = item_tops.get(idx).copied();
                            break;
                        }
                    }
                    next_top.map(|nt| (nt - p_h).min(list_clip.y)).unwrap_or(list_clip.y)
                });
                for (idx, (item, (top_y, h))) in items
                    .iter()
                    .zip(item_tops.iter().copied().zip(heights.iter().copied()))
                    .enumerate()
                {
                    if Some(idx) == pinned_idx {
                        continue;
                    }
                    if top_y + h >= list_clip.y && top_y <= list_clip.bottom() {
                        self.place(
                            item,
                            Rect::new(list_clip.x, top_y, item_w, h),
                            depth.saturating_add(1),
                            owner,
                        );
                    }
                }
                if let (Some((p_idx, _, p_h)), Some(py)) = (pinned, pinned_y)
                    && let Some(item) = items.get(p_idx)
                {
                    self.place(
                        item,
                        Rect::new(list_clip.x, py, item_w, p_h),
                        depth.saturating_add(1),
                        owner,
                    );
                }
                self.pop_clip();

                let thumb_rect = if needs_scrollbar && inner_h > 0.0 {
                    let track_x = placed_rect.right() - SCROLLBAR_THUMB_WIDTH_PX - SCROLLBAR_INSET_PX;
                    let track_y = list_clip.y + SCROLLBAR_INSET_PX;
                    let track_h = (inner_h - 2.0 * SCROLLBAR_INSET_PX).max(0.0);
                    let thumb_h = ((f64::from(inner_h) / content_height_f64.max(1.0)) * f64::from(track_h))
                        .max(f64::from(SCROLLBAR_MIN_THUMB_PX))
                        .min(f64::from(track_h)) as f32;
                    let frac = if max_scroll_f64 > 0.0 {
                        (f64::from(scroll_offset_px) / max_scroll_f64).clamp(0.0, 1.0) as f32
                    } else {
                        0.0
                    };
                    let thumb_y = track_y + frac * (track_h - thumb_h).max(0.0);
                    let tr = snap_rect(track_x, thumb_y, SCROLLBAR_THUMB_WIDTH_PX, thumb_h);
                    self.cmds.push(DrawCmd::RoundedRect {
                        x: tr.x,
                        y: tr.y,
                        w: tr.w,
                        h: tr.h,
                        radius: Radius::all(SCROLLBAR_THUMB_WIDTH_PX * 0.5),
                        fill: *scrollbar_color,
                        border_width: 0.0,
                        border_color: Color::TRANSPARENT,
                    });
                    Some(tr)
                } else {
                    None
                };

                self.virtual_lists.insert(
                    scoped_scroll_id.clone(),
                    VirtualListLayoutInfo {
                        scroll_id: scoped_scroll_id.clone(),
                        viewport_rect: placed_rect,
                        item_heights: heights,
                        slice_height_px: slice_h,
                        gap: g,
                        total_items: *total_items,
                        first_item_index: *first_item_index,
                        item_keys: item_keys.clone(),
                        avg_stride_px: stride_f64 as f32,
                        follows_end: *follows_end,
                    },
                );
                self.scroll_metrics.push(ScrollMetrics {
                    scroll_id: scoped_scroll_id,
                    visible_rows_hint,
                    content_height,
                    viewport_height: inner_h,
                    max_scroll_px,
                    scroll_offset_px,
                    thumb_rect,
                    scroll_x_px: 0.0,
                    content_width: item_w,
                    viewport_width: item_w,
                    max_scroll_x_px: 0.0,
                    thumb_rect_x: None,
                    viewport_rect: Some(placed_rect),
                });
            }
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
                payload,
                fallback_text,
            } => {
                // Refuse nested PluginSlot inside an untrusted slot.
                if let Some(parent_pid) = owner.plugin_id {
                    let entry = self
                        .owner_facts
                        .entry(parent_pid.to_owned())
                        .or_insert_with(|| OwnerFacts::new(parent_pid));
                    entry.views_rejected = entry.views_rejected.saturating_add(1);
                    return;
                }
                let clean_pid = sanitize_identifier(plugin_id);
                let mut s_count = 0_u64;
                let rad = track_radius(*radius, &mut s_count);
                let max_h = sanitize_size_opt(*max_height, &mut s_count);
                self.record_sanitized(owner, s_count);

                let eff_max_h = max_h
                    .unwrap_or(DEFAULT_PLUGIN_SLOT_MAX_HEIGHT_PX)
                    .max(PLUGIN_HEADER_HEIGHT_PX + 1.0);
                let outer_h = placed_rect.h.min(eff_max_h);
                let outer = snap_rect(placed_rect.x, placed_rect.y, placed_rect.w, outer_h);
                if let Some(raw_id) = id {
                    self.emit_semantic(raw_id, "plugin_slot", outer, &clean_pid, false, owner);
                }

                // 1. Host card body fill (border drawn on top after clip pop).
                self.cmds.push(DrawCmd::RoundedRect {
                    x: outer.x,
                    y: outer.y,
                    w: outer.w,
                    h: outer.h,
                    radius: rad,
                    fill: *body_bg,
                    border_width: 0.0,
                    border_color: Color::TRANSPARENT,
                });

                // 2. Host anti-imitation header bar strictly OUTSIDE the plugin clip rect.
                let hdr_h = PLUGIN_HEADER_HEIGHT_PX.min(outer.h);
                let top_rad = Radius {
                    tl: rad.tl,
                    tr: rad.tr,
                    br: 0.0,
                    bl: 0.0,
                };
                self.cmds.push(DrawCmd::RoundedRect {
                    x: outer.x,
                    y: outer.y,
                    w: outer.w,
                    h: hdr_h,
                    radius: top_rad,
                    fill: *header_bg,
                    border_width: 0.0,
                    border_color: Color::TRANSPARENT,
                });
                let div_y = outer.y + hdr_h;
                self.cmds.push(DrawCmd::Line {
                    x1: outer.x,
                    y1: div_y.round() + 0.5,
                    x2: outer.right(),
                    y2: div_y.round() + 0.5,
                    width: 1.0,
                    color: *border_color,
                });

                let hdr_font_sz = 11.0_f32;
                let hm = self.measurer.metrics(hdr_font_sz, FontWeight::Bold, FontFamily::Sans);
                let text_y = outer.y + ((hdr_h - hm.line_height) * 0.5).max(0.0);
                let icon_sz = 10.0_f32;
                let diamond = plugin_header_diamond_shape();
                let diamond_sw = diamond.stroke_width;
                self.cmds.push(DrawCmd::Icon {
                    x: outer.x + 10.0,
                    y: outer.y + ((hdr_h - icon_sz) * 0.5).max(0.0),
                    size: icon_sz,
                    shape: diamond,
                    stroke_width: diamond_sw,
                    rotate_deg: 0.0,
                    color: *header_fg,
                });

                let clean_badge = title_badge.as_deref().map(sanitize_identifier);
                let is_contained_badge = clean_badge
                    .as_deref()
                    .is_some_and(|b| b.eq_ignore_ascii_case("contained"));
                let badge_pill_pad_x = if is_contained_badge { 6.0_f32 } else { 0.0_f32 };
                let badge_w = clean_badge
                    .as_deref()
                    .map(|b| {
                        self.measurer.measure_width(b, 11.0, FontWeight::Bold, FontFamily::Sans)
                            + 2.0 * badge_pill_pad_x
                            + 12.0
                    })
                    .unwrap_or(0.0);
                let prefix = self.embedded_chrome.map_or("Embedded · ", |c| c.header_prefix.as_str());
                let prefix_w = self
                    .measurer
                    .measure_width(prefix, hdr_font_sz, FontWeight::Bold, FontFamily::Sans);
                let label_x = outer.x + 25.0;
                let id_budget = (outer.right() - label_x - 10.0 - badge_w - prefix_w).max(0.0);
                let fitted_id = truncate_ellipsis(
                    self.measurer,
                    &clean_pid,
                    hdr_font_sz,
                    FontWeight::Bold,
                    FontFamily::Sans,
                    id_budget,
                );
                let full_label = format!("{prefix}{fitted_id}");
                self.cmds.push(DrawCmd::Text {
                    x: label_x,
                    y: text_y,
                    baseline_y: text_y + hm.ascent,
                    size: hdr_font_sz,
                    weight: FontWeight::Bold,
                    family: FontFamily::Sans,
                    color: *header_fg,
                    text: full_label,
                    italic: false,
                    synthesize_italic: false,
                    font_stack: Vec::new(),
                    letter_spacing: 0.0,
                    tabular_nums: false,
                    underline: false,
                    strikethrough: false,
                    gradient: None,
                });
                if let Some(cb) = clean_badge {
                    let bw = self
                        .measurer
                        .measure_width(&cb, 11.0, FontWeight::Bold, FontFamily::Sans);
                    let pill_w = bw + 2.0 * badge_pill_pad_x;
                    if outer.right() - 10.0 - pill_w > label_x + prefix_w {
                        let pill_x = outer.right() - 10.0 - pill_w;
                        if is_contained_badge {
                            let pill_h = 17.0_f32.min(hdr_h - 4.0).max(12.0);
                            let pill_y = (outer.y + (hdr_h - pill_h) * 0.5).round();
                            self.cmds.push(DrawCmd::RoundedRect {
                                x: pill_x.round(),
                                y: pill_y,
                                w: pill_w.round().max(1.0),
                                h: pill_h.round(),
                                radius: Radius::all(4.0),
                                fill: Color::TRANSPARENT,
                                border_width: 1.0,
                                border_color: *header_fg,
                            });
                        }
                        self.cmds.push(DrawCmd::Text {
                            x: pill_x + badge_pill_pad_x,
                            y: text_y,
                            baseline_y: text_y + hm.ascent,
                            size: 11.0,
                            weight: FontWeight::Bold,
                            family: FontFamily::Sans,
                            color: *header_fg,
                            text: cb,
                            italic: false,
                            synthesize_italic: false,
                            font_stack: Vec::new(),
                            letter_spacing: 0.0,
                            tabular_nums: false,
                            underline: false,
                            strikethrough: false,
                            gradient: None,
                        });
                    }
                }

                // 3. Strictly clipped untrusted content region below the header divider.
                let content_rect = snap_rect(outer.x, div_y + 1.0, outer.w, (outer.h - hdr_h - 1.0).max(0.0));
                self.push_clip(content_rect);
                let inner_padded = snap_rect(
                    content_rect.x + 8.0,
                    content_rect.y + 8.0,
                    (content_rect.w - 16.0).max(0.0),
                    (content_rect.h - 16.0).max(0.0),
                );
                let mut facts = self
                    .owner_facts
                    .remove(&clean_pid)
                    .unwrap_or_else(|| OwnerFacts::new(&clean_pid));

                if let Some(raw) = payload {
                    match self.decode_slot_cached(id.as_deref(), node, &raw.bytes, owner) {
                        Ok(decoded) => {
                            facts.views_accepted = facts.views_accepted.saturating_add(1);
                            facts.record_decode_stats(&decoded.stats);
                            self.owner_facts.insert(clean_pid.clone(), facts);
                            let child_owner = OwnerScope {
                                plugin_id: Some(&clean_pid),
                                clamp_rect: Some(content_rect),
                                indef_w: false,
                                indef_h: false,
                            };
                            self.place(&decoded.view.root, inner_padded, depth.saturating_add(1), &child_owner);
                        }
                        Err(err) => {
                            facts.views_rejected = facts.views_rejected.saturating_add(1);
                            if matches!(
                                err,
                                BoundedDecodeError::TypedActionForbidden
                                    | BoundedDecodeError::PluginSlotNotAllowed
                                    | BoundedDecodeError::ChildNotAllowed
                                    | BoundedDecodeError::VirtualListNotAllowed
                                    | BoundedDecodeError::TextInputNotAllowed
                                    | BoundedDecodeError::ForeignGroupNotOwned { .. }
                                    | BoundedDecodeError::StateRuleLimitExceeded { .. }
                                    | BoundedDecodeError::InvalidDelayMs { .. }
                                    | BoundedDecodeError::OverlayNotAllowed
                                    | BoundedDecodeError::TooltipViewNotAllowed
                                    | BoundedDecodeError::DragNotAllowed
                                    | BoundedDecodeError::LinkLimitExceeded { .. }
                                    | BoundedDecodeError::DisallowedLinkScheme { .. }
                                    | BoundedDecodeError::TransitionNotAllowed
                                    | BoundedDecodeError::AnimationLoopLimitExceeded { .. }
                                    | BoundedDecodeError::InvalidAnimationPeriod { .. }
                            ) {
                                facts.blocked_foreign_actions = facts.blocked_foreign_actions.saturating_add(1);
                            }
                            self.owner_facts.insert(clean_pid.clone(), facts);
                            self.draw_fallback_text(inner_padded, fallback_text, *header_fg, true);
                        }
                    }
                } else {
                    self.owner_facts.insert(clean_pid, facts);
                    self.draw_fallback_text(inner_padded, fallback_text, *header_fg, is_contained_badge);
                }
                self.pop_clip();

                // 4. Crisp outer card border drawn after clip pop.
                self.cmds.push(DrawCmd::RoundedRect {
                    x: outer.x,
                    y: outer.y,
                    w: outer.w,
                    h: outer.h,
                    radius: rad,
                    fill: Color::TRANSPARENT,
                    border_width: 1.0,
                    border_color: *border_color,
                });
            }
            ViewNode::Child { frag_key } => {
                if let Some(parent_pid) = owner.plugin_id {
                    let entry = self
                        .owner_facts
                        .entry(parent_pid.to_owned())
                        .or_insert_with(|| OwnerFacts::new(parent_pid));
                    entry.views_rejected = entry.views_rejected.saturating_add(1);
                    return;
                }
                if let Some(child_node) = self.resolve_child(frag_key) {
                    self.place(child_node, placed_rect, depth.saturating_add(1), owner);
                }
            }
            ViewNode::Image {
                id,
                image_id,
                fit,
                radius,
                ..
            } => {
                if let Some(parent_pid) = owner.plugin_id {
                    let entry = self
                        .owner_facts
                        .entry(parent_pid.to_owned())
                        .or_insert_with(|| OwnerFacts::new(parent_pid));
                    entry.views_rejected = entry.views_rejected.saturating_add(1);
                    return;
                }
                let mut s_count = 0_u64;
                let rad = track_radius(*radius, &mut s_count);
                self.record_sanitized(owner, s_count);
                if let Some(raw_id) = id {
                    self.emit_semantic(raw_id, "image", placed_rect, image_id, false, owner);
                }
                self.cmds.push(DrawCmd::Image {
                    x: placed_rect.x,
                    y: placed_rect.y,
                    w: placed_rect.w,
                    h: placed_rect.h,
                    image_id: image_id.clone(),
                    fit: *fit,
                    radius: rad,
                });
            }
            _ => {}
        }
    }

    fn draw_fallback_text(&mut self, rect: Rect, text: &str, color: Color, with_shield: bool) {
        let m = self.measurer.metrics(12.0, FontWeight::Regular, FontFamily::Sans);
        let text_x = if with_shield {
            let icon_y = rect.y + ((m.line_height - PLUGIN_FALLBACK_SHIELD_SIZE_PX) * 0.5).max(0.0);
            let shield = plugin_fallback_shield_shape();
            let shield_sw = shield.stroke_width;
            self.cmds.push(DrawCmd::Icon {
                x: rect.x,
                y: icon_y.round(),
                size: PLUGIN_FALLBACK_SHIELD_SIZE_PX,
                shape: shield,
                stroke_width: shield_sw,
                rotate_deg: 0.0,
                color,
            });
            rect.x + PLUGIN_FALLBACK_SHIELD_SIZE_PX + PLUGIN_FALLBACK_SHIELD_GAP_PX
        } else {
            rect.x
        };
        let wrap_w = (rect.right() - text_x).max(0.0);
        let lines = wrap_text(
            self.measurer,
            text,
            12.0,
            FontWeight::Regular,
            FontFamily::Sans,
            WrapOptions::new(wrap_w, Some(3), true),
        );
        let mut y = rect.y;
        for line in lines {
            self.cmds.push(DrawCmd::Text {
                x: text_x,
                y,
                baseline_y: y + m.ascent,
                size: 12.0,
                weight: FontWeight::Regular,
                family: FontFamily::Sans,
                color,
                text: line,
                italic: false,
                synthesize_italic: false,
                font_stack: Vec::new(),
                letter_spacing: 0.0,
                tabular_nums: false,
                underline: false,
                strikethrough: false,
                gradient: None,
            });
            y += m.line_height;
        }
    }

    fn layout_rich_text(&self, spans: &[TextSpan], style: RichStyle<'_>) -> RichLayout {
        build_rich_lines(self.measurer, spans, style)
    }

    fn place_container_chrome(&mut self, rect: Rect, style: &ContainerStyle, role: &str, owner: &OwnerScope<'_>) {
        self.place_container_chrome_labeled(rect, style, role, "", owner);
    }

    fn place_container_chrome_labeled(
        &mut self,
        rect: Rect,
        style: &ContainerStyle,
        role: &str,
        label: &str,
        owner: &OwnerScope<'_>,
    ) {
        self.draw_container_bg(rect, style, owner);
        let is_copy_target = style
            .id
            .as_deref()
            .is_some_and(|raw| self.is_copy_target_id(raw, owner));
        let is_interactive = style.action.is_some() || is_copy_target;
        let fallback_id;
        let hit_id = match style.id.as_deref() {
            Some(id) => id,
            None => {
                fallback_id = format!("{role}@{}", self.paint_seq);
                &fallback_id
            }
        };
        if style.id.is_some() || (is_interactive && !label.is_empty()) {
            self.emit_semantic(hit_id, role, rect, label, style.disabled, owner);
        }
        if is_interactive {
            self.emit_hit_box(
                hit_id,
                rect,
                style.action.as_ref(),
                style.disabled,
                false,
                is_copy_target,
                owner,
            );
        }
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn place_scroll_box(
        &mut self,
        rect: Rect,
        style: &ContainerStyle,
        scroll_id: &str,
        axis: ScrollAxis,
        child: Option<&ViewNode>,
        depth: usize,
        owner: &OwnerScope<'_>,
    ) {
        let mut s_count = 0_u64;
        let pad = track_edges(style.padding, &mut s_count);
        self.record_sanitized(owner, s_count);
        let b = self.style_border_edges(style, owner);
        let inset = add_edges(pad, b);
        let scoped_scroll_id = self.scoped_id(scroll_id, owner);

        let fade_active = self.push_edge_fade_if_any(rect, style);
        self.place_container_chrome(rect, style, "scroll_box", owner);
        let inner = snap_rect(
            rect.x + inset.left,
            rect.y + inset.top,
            (rect.w - inset.horiz()).max(0.0),
            (rect.h - inset.vert()).max(0.0),
        );
        let scroll_x = matches!(axis, ScrollAxis::X | ScrollAxis::Both);
        let scroll_y = matches!(axis, ScrollAxis::Y | ScrollAxis::Both);
        let child_owner = OwnerScope {
            plugin_id: owner.plugin_id,
            clamp_rect: owner.clamp_rect,
            indef_w: scroll_x,
            indef_h: scroll_y,
        };
        let (content_w, content_h) = if let Some(ch) = child {
            let mw = if scroll_x { MAX_COORD_PX } else { inner.w };
            let mh = if scroll_y { MAX_COORD_PX } else { inner.h };
            let sz = self.measure_with_indef(ch, mw, mh, depth.saturating_add(1), owner, scroll_x, scroll_y);
            (
                if scroll_x { sz.w } else { inner.w },
                if scroll_y { sz.h } else { inner.h },
            )
        } else {
            (inner.w, inner.h)
        };
        let max_sx = if scroll_x { (content_w - inner.w).max(0.0) } else { 0.0 };
        let max_sy = if scroll_y { (content_h - inner.h).max(0.0) } else { 0.0 };
        let (raw_sx, raw_sy) = self
            .scroll_xy
            .and_then(|m| m.get(&scoped_scroll_id).copied())
            .unwrap_or_else(|| {
                let sy = self.scroll_offsets.get(&scoped_scroll_id).copied().unwrap_or(0.0);
                (0.0, sy)
            });
        let sx = sanitize_px(raw_sx).min(max_sx);
        let sy = sanitize_px(raw_sy).min(max_sy);

        self.push_clip(inner);
        if let Some(ch) = child {
            self.place(
                ch,
                Rect::new(inner.x - sx, inner.y - sy, content_w, content_h),
                depth.saturating_add(1),
                &child_owner,
            );
        }
        self.pop_clip();

        let pad_box = snap_rect(
            rect.x + b.left,
            rect.y + b.top,
            (rect.w - b.horiz()).max(0.0),
            (rect.h - b.vert()).max(0.0),
        );
        let thumb_color = self.theme.map_or(Theme::dark().scrollbar, |t| t.scrollbar);
        let thumb_rect = if scroll_y && max_sy > 0.5 && pad_box.h > 8.0 {
            let track_h = (pad_box.h - 2.0 * SCROLLBAR_INSET_PX).max(0.0);
            let th = ((inner.h / content_h.max(1.0)) * track_h)
                .max(SCROLLBAR_MIN_THUMB_PX)
                .min(track_h);
            let ty = pad_box.y + SCROLLBAR_INSET_PX + (sy / max_sy) * (track_h - th).max(0.0);
            let tr = snap_rect(
                pad_box.right() - SCROLLBAR_THUMB_WIDTH_PX - SCROLLBAR_INSET_PX,
                ty,
                SCROLLBAR_THUMB_WIDTH_PX,
                th,
            );
            self.cmds.push(DrawCmd::RoundedRect {
                x: tr.x,
                y: tr.y,
                w: tr.w,
                h: tr.h,
                radius: Radius::all(SCROLLBAR_THUMB_WIDTH_PX * 0.5),
                fill: thumb_color,
                border_width: 0.0,
                border_color: Color::TRANSPARENT,
            });
            Some(tr)
        } else {
            None
        };
        let thumb_rect_x = if scroll_x && max_sx > 0.5 && pad_box.w > 8.0 {
            let track_w = (pad_box.w - 2.0 * SCROLLBAR_INSET_PX).max(0.0);
            let tw = ((inner.w / content_w.max(1.0)) * track_w)
                .max(SCROLLBAR_MIN_THUMB_PX)
                .min(track_w);
            let tx = pad_box.x + SCROLLBAR_INSET_PX + (sx / max_sx) * (track_w - tw).max(0.0);
            let tr = snap_rect(
                tx,
                pad_box.bottom() - SCROLLBAR_THUMB_WIDTH_PX - SCROLLBAR_INSET_PX,
                tw,
                SCROLLBAR_THUMB_WIDTH_PX,
            );
            self.cmds.push(DrawCmd::RoundedRect {
                x: tr.x,
                y: tr.y,
                w: tr.w,
                h: tr.h,
                radius: Radius::all(SCROLLBAR_THUMB_WIDTH_PX * 0.5),
                fill: thumb_color,
                border_width: 0.0,
                border_color: Color::TRANSPARENT,
            });
            Some(tr)
        } else {
            None
        };

        self.scroll_boxes.insert(
            scoped_scroll_id.clone(),
            ScrollBoxLayoutInfo {
                scroll_id: scoped_scroll_id.clone(),
                viewport_rect: rect,
                content_width: content_w,
                content_height: content_h,
                max_scroll_x: max_sx,
                max_scroll_y: max_sy,
                axis,
            },
        );
        self.scroll_metrics.push(ScrollMetrics {
            scroll_id: scoped_scroll_id,
            visible_rows_hint: 1,
            content_height: content_h,
            viewport_height: inner.h,
            max_scroll_px: max_sy,
            scroll_offset_px: sy,
            thumb_rect,
            scroll_x_px: sx,
            content_width: content_w,
            viewport_width: inner.w,
            max_scroll_x_px: max_sx,
            thumb_rect_x,
            viewport_rect: Some(rect),
        });
        if fade_active {
            self.cmds.push(DrawCmd::PopEdgeFade);
        }
    }

    fn push_edge_fade_if_any(&mut self, rect: Rect, style: &ContainerStyle) -> bool {
        if let Some(fade) = style.edge_fade
            && !fade.is_empty()
        {
            self.cmds.push(DrawCmd::PushEdgeFade {
                x: rect.x,
                y: rect.y,
                w: rect.w,
                h: rect.h,
                fade,
            });
            true
        } else {
            false
        }
    }

    #[inline(never)]
    fn place_box(
        &mut self,
        rect: Rect,
        style: &ContainerStyle,
        child: Option<&ViewNode>,
        depth: usize,
        owner: &OwnerScope<'_>,
    ) {
        let mut s_count = 0_u64;
        let pad = track_edges(style.padding, &mut s_count);
        self.record_sanitized(owner, s_count);
        let b = self.style_border_edges(style, owner);
        let inset = add_edges(pad, b);

        let fade_active = self.push_edge_fade_if_any(rect, style);
        let label = single_text_label(child);
        self.place_container_chrome_labeled(rect, style, "box", label, owner);
        if style.clip {
            let pad_box = snap_rect(
                rect.x + b.left,
                rect.y + b.top,
                (rect.w - b.horiz()).max(0.0),
                (rect.h - b.vert()).max(0.0),
            );
            self.push_clip(pad_box);
        }
        if let Some(ch) = child {
            let inner = snap_rect(
                rect.x + inset.left,
                rect.y + inset.top,
                (rect.w - inset.horiz()).max(0.0),
                (rect.h - inset.vert()).max(0.0),
            );
            let target = match node_style(ch).and_then(|s| s.inset) {
                Some(ins) => {
                    let sz = self.measure_with_indef(
                        ch,
                        inner.w,
                        inner.h,
                        depth.saturating_add(1),
                        owner,
                        if style.width.is_some() { false } else { owner.indef_w },
                        if style.height.is_some() { false } else { owner.indef_h },
                    );
                    resolve_inset_rect(ins, inner, sz, owner.clamp_rect)
                }
                None => {
                    let cm = node_margin(ch);
                    Rect::new(
                        inner.x + cm.left,
                        inner.y + cm.top,
                        (inner.w - (cm.left + cm.right)).max(0.0),
                        (inner.h - (cm.top + cm.bottom)).max(0.0),
                    )
                }
            };
            let child_owner = OwnerScope {
                plugin_id: owner.plugin_id,
                clamp_rect: owner.clamp_rect,
                indef_w: if style.width.is_some() { false } else { owner.indef_w },
                indef_h: if style.height.is_some() { false } else { owner.indef_h },
            };
            self.place(ch, target, depth.saturating_add(1), &child_owner);
        }
        if style.clip {
            self.pop_clip();
        }
        if fade_active {
            self.cmds.push(DrawCmd::PopEdgeFade);
        }
    }

    #[inline(never)]
    fn place_row(
        &mut self,
        rect: Rect,
        style: &ContainerStyle,
        flex: FlexLayout,
        children: &[ViewNode],
        depth: usize,
        owner: &OwnerScope<'_>,
    ) {
        let mut s_count = 0_u64;
        let pad = track_edges(style.padding, &mut s_count);
        let g = track_px(flex.gap, &mut s_count);
        let align = flex.align;
        let justify = flex.justify;
        let wrap = flex.wrap;
        self.record_sanitized(owner, s_count);
        let b = self.style_border_edges(style, owner);
        let inset = add_edges(pad, b);

        let fade_active = self.push_edge_fade_if_any(rect, style);
        self.place_container_chrome(rect, style, "row", owner);
        if style.clip {
            let pad_box = snap_rect(
                rect.x + b.left,
                rect.y + b.top,
                (rect.w - b.horiz()).max(0.0),
                (rect.h - b.vert()).max(0.0),
            );
            self.push_clip(pad_box);
        }
        let inner = snap_rect(
            rect.x + inset.left,
            rect.y + inset.top,
            (rect.w - inset.horiz()).max(0.0),
            (rect.h - inset.vert()).max(0.0),
        );

        let child_indef_w = if style.width.is_some() { false } else { owner.indef_w };
        let child_indef_h = if style.height.is_some() { false } else { owner.indef_h };
        let child_owner = OwnerScope {
            plugin_id: owner.plugin_id,
            clamp_rect: owner.clamp_rect,
            indef_w: child_indef_w,
            indef_h: child_indef_h,
        };
        let mut placements: Vec<(usize, i32, Rect)> = Vec::with_capacity(children.len());
        let mut any_nonzero_z = false;

        if wrap && inner.w > 0.0 {
            struct WrapRow {
                items: Vec<(usize, Size, SignedEdges)>,
                line_w: f32,
                line_h: f32,
            }
            let mut lines: Vec<WrapRow> = Vec::new();
            let mut cur_items: Vec<(usize, Size, SignedEdges)> = Vec::new();
            let mut cur_w = 0.0_f32;
            let mut cur_h = 0.0_f32;
            for (idx, ch) in children.iter().enumerate() {
                if let Some(ins) = node_style(ch).and_then(|s| s.inset) {
                    let sz = self.measure_with_indef(
                        ch,
                        inner.w,
                        inner.h,
                        depth.saturating_add(1),
                        owner,
                        child_indef_w,
                        child_indef_h,
                    );
                    let r = resolve_inset_rect(ins, inner, sz, owner.clamp_rect);
                    let z = node_style(ch).map(|s| s.z_index).unwrap_or(0);
                    any_nonzero_z |= z != 0;
                    placements.push((idx, z, r));
                    continue;
                }
                let cm = node_margin(ch);
                let mh = cm.left + cm.right;
                let mv = cm.top + cm.bottom;
                let mut sz = self.measure_with_indef(
                    ch,
                    (inner.w - mh).max(0.0),
                    (inner.h - mv).max(0.0),
                    depth.saturating_add(1),
                    owner,
                    child_indef_w,
                    child_indef_h,
                );
                let outer_w = (sz.w + mh).min(inner.w);
                sz.w = (outer_w - mh).max(0.0);
                let outer_h = sz.h + mv;
                let need = if cur_items.is_empty() { outer_w } else { g + outer_w };
                if !cur_items.is_empty() && cur_w + need > inner.w + 0.01 {
                    lines.push(WrapRow {
                        items: std::mem::take(&mut cur_items),
                        line_w: cur_w,
                        line_h: cur_h,
                    });
                    cur_w = outer_w;
                    cur_h = outer_h;
                } else {
                    cur_w += need;
                    cur_h = cur_h.max(outer_h);
                }
                cur_items.push((idx, sz, cm));
            }
            if !cur_items.is_empty() {
                lines.push(WrapRow {
                    items: cur_items,
                    line_w: cur_w,
                    line_h: cur_h,
                });
            }
            let mut y = inner.y;
            for line in lines {
                let (mut x, between) = justify_offsets(inner.x, inner.w, line.line_w, g, line.items.len(), justify);
                for (idx, sz, cm) in line.items {
                    let (cy, ch_h) = align_cross_with_margin(y, line.line_h, sz.h, cm.top, cm.bottom, align);
                    let st = children.get(idx).and_then(node_style);
                    let r = Rect::new(x + cm.left, cy, sz.w, ch_h);
                    let z = st.map(|s| s.z_index).unwrap_or(0);
                    any_nonzero_z |= z != 0;
                    placements.push((idx, z, r));
                    x += sz.w + cm.left + cm.right + between;
                }
                y += line.line_h + g;
            }
        } else {
            // Two-pass flex allocation: measure fixed children first so `.grow` titles shrink
            // and ellipsis cleanly without pushing trailing action buttons off-screen.
            let flow_indices: Vec<usize> = children
                .iter()
                .enumerate()
                .filter(|(_, c)| node_style(c).is_none_or(|s| s.inset.is_none()))
                .map(|(i, _)| i)
                .collect();
            let total_gaps = g * flow_indices.len().saturating_sub(1) as f32;
            let mut sizes: Vec<Size> = vec![Size::default(); children.len()];
            let mut margins: Vec<SignedEdges> = vec![SignedEdges::ZERO; children.len()];
            let mut fixed_w = total_gaps;
            let mut flex_specs = Vec::with_capacity(children.len());
            for (idx, ch) in children.iter().enumerate() {
                if let Some(ins) = node_style(ch).and_then(|s| s.inset) {
                    let sz = self.measure_with_indef(
                        ch,
                        inner.w,
                        inner.h,
                        depth.saturating_add(1),
                        owner,
                        child_indef_w,
                        child_indef_h,
                    );
                    let r = resolve_inset_rect(ins, inner, sz, owner.clamp_rect);
                    let z = node_style(ch).map(|s| s.z_index).unwrap_or(0);
                    any_nonzero_z |= z != 0;
                    placements.push((idx, z, r));
                    flex_specs.push((0.0, 0.0, f32::INFINITY));
                    continue;
                }
                let cm = node_margin(ch);
                if let Some(mslot) = margins.get_mut(idx) {
                    *mslot = cm;
                }
                let mut sg = 0_u64;
                let gr = raw_grow(ch).map(|v| track_grow(v, &mut sg)).unwrap_or(0.0);
                self.record_sanitized(owner, sg);
                let mut spec = node_flex_bounds(ch, true);
                spec.0 = gr;
                flex_specs.push(spec);
                if gr <= 0.0 {
                    let sz = self.measure_with_indef(
                        ch,
                        (inner.w - (cm.left + cm.right)).max(0.0),
                        (inner.h - (cm.top + cm.bottom)).max(0.0),
                        depth.saturating_add(1),
                        owner,
                        child_indef_w,
                        child_indef_h,
                    );
                    if let Some(slot) = sizes.get_mut(idx) {
                        *slot = sz;
                    }
                }
            }
            if let Some(wrap_allocs) = constrain_fixed_wrap_widths(children, &sizes, inner.w, total_gaps) {
                for (idx, share_w) in wrap_allocs {
                    if let Some(ch) = children.get(idx) {
                        let cm = margins.get(idx).copied().unwrap_or(SignedEdges::ZERO);
                        let box_w = (share_w - (cm.left + cm.right)).max(0.0);
                        let sz = self.measure_with_indef(
                            ch,
                            box_w,
                            (inner.h - (cm.top + cm.bottom)).max(0.0),
                            depth.saturating_add(1),
                            owner,
                            false,
                            child_indef_h,
                        );
                        if let Some(slot) = sizes.get_mut(idx) {
                            *slot = Size { w: box_w, h: sz.h };
                        }
                    }
                }
            }
            for &idx in &flow_indices {
                if flex_specs.get(idx).is_some_and(|sp| sp.0 <= 0.0)
                    && let Some(sz) = sizes.get(idx)
                {
                    let cm = margins.get(idx).copied().unwrap_or(SignedEdges::ZERO);
                    fixed_w += sz.w + cm.left + cm.right;
                }
            }
            let rem_w = (inner.w - fixed_w).max(0.0);
            let shares = distribute_flex_shares(rem_w, &flex_specs);
            let mut total_used_w = total_gaps;
            for &idx in &flow_indices {
                let Some(ch) = children.get(idx) else { continue };
                let cm = margins.get(idx).copied().unwrap_or(SignedEdges::ZERO);
                if flex_specs.get(idx).is_some_and(|sp| sp.0 > 0.0) {
                    let share = shares.get(idx).copied().unwrap_or(0.0);
                    let box_w = (share - (cm.left + cm.right)).max(0.0);
                    let mut sz = self.measure_with_indef(
                        ch,
                        box_w,
                        (inner.h - (cm.top + cm.bottom)).max(0.0),
                        depth.saturating_add(1),
                        owner,
                        false,
                        child_indef_h,
                    );
                    sz.w = box_w;
                    if let Some(slot) = sizes.get_mut(idx) {
                        *slot = sz;
                    }
                    total_used_w += box_w + cm.left + cm.right;
                } else if let Some(sz) = sizes.get(idx) {
                    total_used_w += sz.w + cm.left + cm.right;
                }
            }
            let (mut x, between) = justify_offsets(inner.x, inner.w, total_used_w, g, flow_indices.len(), justify);
            for idx in flow_indices {
                let Some(sz) = sizes.get(idx).copied() else {
                    continue;
                };
                let cm = margins.get(idx).copied().unwrap_or(SignedEdges::ZERO);
                let (cy, ch_h) = align_cross_with_margin(inner.y, inner.h, sz.h, cm.top, cm.bottom, align);
                let st = children.get(idx).and_then(node_style);
                let r = Rect::new(x + cm.left, cy, sz.w, ch_h);
                let z = st.map(|s| s.z_index).unwrap_or(0);
                any_nonzero_z |= z != 0;
                placements.push((idx, z, r));
                x += sz.w + cm.left + cm.right + between;
            }
        }
        if any_nonzero_z {
            placements.sort_by_key(|&(_, z, _)| z);
        }
        for (idx, _, r) in placements {
            if let Some(node) = children.get(idx) {
                self.place(node, r, depth.saturating_add(1), &child_owner);
            }
        }
        if style.clip {
            self.pop_clip();
        }
        if fade_active {
            self.cmds.push(DrawCmd::PopEdgeFade);
        }
    }

    #[inline(never)]
    fn place_column(
        &mut self,
        rect: Rect,
        style: &ContainerStyle,
        flex: FlexLayout,
        children: &[ViewNode],
        depth: usize,
        owner: &OwnerScope<'_>,
    ) {
        let mut s_count = 0_u64;
        let pad = track_edges(style.padding, &mut s_count);
        let g = track_px(flex.gap, &mut s_count);
        let align = flex.align;
        let justify = flex.justify;
        self.record_sanitized(owner, s_count);
        let b = self.style_border_edges(style, owner);
        let inset = add_edges(pad, b);

        let fade_active = self.push_edge_fade_if_any(rect, style);
        self.place_container_chrome(rect, style, "column", owner);
        if style.clip {
            let pad_box = snap_rect(
                rect.x + b.left,
                rect.y + b.top,
                (rect.w - b.horiz()).max(0.0),
                (rect.h - b.vert()).max(0.0),
            );
            self.push_clip(pad_box);
        }
        let inner = snap_rect(
            rect.x + inset.left,
            rect.y + inset.top,
            (rect.w - inset.horiz()).max(0.0),
            (rect.h - inset.vert()).max(0.0),
        );

        let child_indef_w = if style.width.is_some() { false } else { owner.indef_w };
        let child_indef_h = if style.height.is_some() { false } else { owner.indef_h };
        let child_owner = OwnerScope {
            plugin_id: owner.plugin_id,
            clamp_rect: owner.clamp_rect,
            indef_w: child_indef_w,
            indef_h: child_indef_h,
        };
        let mut placements: Vec<(usize, i32, Rect)> = Vec::with_capacity(children.len());
        let mut any_nonzero_z = false;
        let flow_indices: Vec<usize> = children
            .iter()
            .enumerate()
            .filter(|(_, c)| node_style(c).is_none_or(|s| s.inset.is_none()))
            .map(|(i, _)| i)
            .collect();

        let total_gaps = g * flow_indices.len().saturating_sub(1) as f32;
        let mut sizes: Vec<Size> = vec![Size::default(); children.len()];
        let mut margins: Vec<SignedEdges> = vec![SignedEdges::ZERO; children.len()];
        let mut fixed_h = total_gaps;
        let mut flex_specs = Vec::with_capacity(children.len());
        for (idx, ch) in children.iter().enumerate() {
            if let Some(ins) = node_style(ch).and_then(|s| s.inset) {
                let sz = self.measure_with_indef(
                    ch,
                    inner.w,
                    inner.h,
                    depth.saturating_add(1),
                    owner,
                    child_indef_w,
                    child_indef_h,
                );
                let r = resolve_inset_rect(ins, inner, sz, owner.clamp_rect);
                let z = node_style(ch).map(|s| s.z_index).unwrap_or(0);
                any_nonzero_z |= z != 0;
                placements.push((idx, z, r));
                flex_specs.push((0.0, 0.0, f32::INFINITY));
                continue;
            }
            let cm = node_margin(ch);
            if let Some(mslot) = margins.get_mut(idx) {
                *mslot = cm;
            }
            let mut sg = 0_u64;
            let gr = raw_grow(ch).map(|v| track_grow(v, &mut sg)).unwrap_or(0.0);
            self.record_sanitized(owner, sg);
            let mut spec = node_flex_bounds(ch, false);
            spec.0 = gr;
            flex_specs.push(spec);
            if gr <= 0.0 {
                let sz = self.measure_with_indef(
                    ch,
                    (inner.w - (cm.left + cm.right)).max(0.0),
                    (inner.h - (cm.top + cm.bottom)).max(0.0),
                    depth.saturating_add(1),
                    owner,
                    child_indef_w,
                    child_indef_h,
                );
                fixed_h += sz.h + cm.top + cm.bottom;
                if let Some(slot) = sizes.get_mut(idx) {
                    *slot = sz;
                }
            }
        }
        let rem_h = (inner.h - fixed_h).max(0.0);
        let shares = distribute_flex_shares(rem_h, &flex_specs);
        let mut total_used_h = total_gaps;
        for &idx in &flow_indices {
            let Some(ch) = children.get(idx) else { continue };
            let cm = margins.get(idx).copied().unwrap_or(SignedEdges::ZERO);
            if flex_specs.get(idx).is_some_and(|sp| sp.0 > 0.0) {
                let share = shares.get(idx).copied().unwrap_or(0.0);
                let box_h = (share - (cm.top + cm.bottom)).max(0.0);
                let mut sz = self.measure_with_indef(
                    ch,
                    (inner.w - (cm.left + cm.right)).max(0.0),
                    box_h,
                    depth.saturating_add(1),
                    owner,
                    child_indef_w,
                    false,
                );
                sz.h = box_h;
                if let Some(slot) = sizes.get_mut(idx) {
                    *slot = sz;
                }
                total_used_h += box_h + cm.top + cm.bottom;
            } else if let Some(sz) = sizes.get(idx) {
                total_used_h += sz.h + cm.top + cm.bottom;
            }
        }
        let (mut y, between) = justify_offsets(inner.y, inner.h, total_used_h, g, flow_indices.len(), justify);
        for idx in flow_indices {
            let Some(sz) = sizes.get(idx).copied() else {
                continue;
            };
            let cm = margins.get(idx).copied().unwrap_or(SignedEdges::ZERO);
            let (cx, ch_w) = align_cross_with_margin(inner.x, inner.w, sz.w, cm.left, cm.right, align);
            let st = children.get(idx).and_then(node_style);
            let r = Rect::new(cx, y + cm.top, ch_w, sz.h);
            let z = st.map(|s| s.z_index).unwrap_or(0);
            any_nonzero_z |= z != 0;
            placements.push((idx, z, r));
            y += sz.h + cm.top + cm.bottom + between;
        }
        if any_nonzero_z {
            placements.sort_by_key(|&(_, z, _)| z);
        }
        for (idx, _, r) in placements {
            if let Some(node) = children.get(idx) {
                self.place(node, r, depth.saturating_add(1), &child_owner);
            }
        }
        if style.clip {
            self.pop_clip();
        }
        if fade_active {
            self.cmds.push(DrawCmd::PopEdgeFade);
        }
    }

    #[inline(never)]
    fn place_stack(
        &mut self,
        rect: Rect,
        style: &ContainerStyle,
        align: Align,
        children: &[ViewNode],
        depth: usize,
        owner: &OwnerScope<'_>,
    ) {
        let mut s_count = 0_u64;
        let pad = track_edges(style.padding, &mut s_count);
        self.record_sanitized(owner, s_count);
        let b = self.style_border_edges(style, owner);
        let inset = add_edges(pad, b);

        let fade_active = self.push_edge_fade_if_any(rect, style);
        self.place_container_chrome(rect, style, "stack", owner);
        if style.clip {
            let pad_box = snap_rect(
                rect.x + b.left,
                rect.y + b.top,
                (rect.w - b.horiz()).max(0.0),
                (rect.h - b.vert()).max(0.0),
            );
            self.push_clip(pad_box);
        }
        let inner = snap_rect(
            rect.x + inset.left,
            rect.y + inset.top,
            (rect.w - inset.horiz()).max(0.0),
            (rect.h - inset.vert()).max(0.0),
        );
        let child_indef_w = if style.width.is_some() { false } else { owner.indef_w };
        let child_indef_h = if style.height.is_some() { false } else { owner.indef_h };
        // Untrusted stacks are strictly clamped inside the slot content bounds.
        let child_owner = if owner.plugin_id.is_some() {
            OwnerScope {
                plugin_id: owner.plugin_id,
                clamp_rect: Some(owner.clamp_rect.map(|c| c.intersect(inner)).unwrap_or(inner)),
                indef_w: child_indef_w,
                indef_h: child_indef_h,
            }
        } else {
            OwnerScope {
                plugin_id: None,
                clamp_rect: owner.clamp_rect,
                indef_w: child_indef_w,
                indef_h: child_indef_h,
            }
        };
        let mut placements: Vec<(usize, i32, Rect)> = Vec::with_capacity(children.len());
        let mut any_nonzero_z = false;
        for (idx, ch) in children.iter().enumerate() {
            let cm = node_margin(ch);
            let sz = self.measure_with_indef(
                ch,
                (inner.w - (cm.left + cm.right)).max(0.0),
                (inner.h - (cm.top + cm.bottom)).max(0.0),
                depth.saturating_add(1),
                &child_owner,
                child_indef_w,
                child_indef_h,
            );
            let st = node_style(ch);
            let r = match st.and_then(|s| s.inset) {
                Some(ins) => resolve_inset_rect(ins, inner, sz, child_owner.clamp_rect),
                None => {
                    let (cx, ch_w) = align_cross_with_margin(inner.x, inner.w, sz.w, cm.left, cm.right, align);
                    let (cy, ch_h) = align_cross_with_margin(inner.y, inner.h, sz.h, cm.top, cm.bottom, align);
                    Rect::new(cx, cy, ch_w, ch_h)
                }
            };
            let z = st.map(|s| s.z_index).unwrap_or(0);
            any_nonzero_z |= z != 0;
            placements.push((idx, z, r));
        }
        if any_nonzero_z {
            placements.sort_by_key(|&(_, z, _)| z);
        }
        for (idx, _, r) in placements {
            if let Some(node) = children.get(idx) {
                self.place(node, r, depth.saturating_add(1), &child_owner);
            }
        }
        if style.clip {
            self.pop_clip();
        }
        if fade_active {
            self.cmds.push(DrawCmd::PopEdgeFade);
        }
    }
}

fn justify_offsets(start: f32, avail: f32, used: f32, gap: f32, count: usize, justify: Justify) -> (f32, f32) {
    let slack = (avail - used).max(0.0);
    match justify {
        Justify::Start => (start, gap),
        Justify::Center => (start + slack * 0.5, gap),
        Justify::End => (start + slack, gap),
        Justify::SpaceBetween => {
            if count > 1 {
                (start, gap + slack / (count - 1) as f32)
            } else {
                (start, gap)
            }
        }
    }
}

fn align_cross_with_margin(
    start: f32,
    avail: f32,
    child_len: f32,
    m_start: f32,
    m_end: f32,
    align: Align,
) -> (f32, f32) {
    let m_sum = m_start + m_end;
    match align {
        Align::Stretch => (start + m_start, (avail - m_sum).max(0.0)),
        Align::Start => {
            let outer = (child_len + m_sum).min(avail);
            let inner = (outer - m_sum).max(0.0);
            (start + m_start, inner)
        }
        Align::Center => {
            let outer = (child_len + m_sum).min(avail);
            let inner = (outer - m_sum).max(0.0);
            (start + (avail - outer) * 0.5 + m_start, inner)
        }
        Align::End => {
            let outer = (child_len + m_sum).min(avail);
            let inner = (outer - m_sum).max(0.0);
            (start + (avail - outer) + m_start, inner)
        }
    }
}

fn mask_letter(measurer: &dyn TextMeasurer, weight: FontWeight, family: FontFamily) -> char {
    if measurer.has_glyph('•', weight, family) {
        '•'
    } else {
        '*'
    }
}

fn clamp_char_boundary(s: &str, byte_idx: usize) -> usize {
    crate::selection::clamp_grapheme_boundary(s, byte_idx)
}

// ========================================================================= TextRun source mapping & RichText shared-baseline layout

fn node_raw_id(node: &ViewNode) -> Option<&str> {
    match node {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. }
        | ViewNode::ScrollBox { style, .. } => style.id.as_deref(),
        ViewNode::Text { id, .. }
        | ViewNode::RichText { id, .. }
        | ViewNode::Icon { id, .. }
        | ViewNode::Circle { id, .. }
        | ViewNode::VirtualList { id, .. }
        | ViewNode::PluginSlot { id, .. }
        | ViewNode::Image { id, .. } => id.as_deref(),
        ViewNode::TextInput { id, .. } => Some(id.as_str()),
        ViewNode::StateWrap { state, .. } => state.id.as_deref(),
        ViewNode::Links { id, .. } => id.as_deref(),
        ViewNode::Motion { spec, .. } => spec.id.as_deref(),
        ViewNode::Drag { spec, .. } => spec.id.as_deref(),
        ViewNode::Divider { .. }
        | ViewNode::Spacer { .. }
        | ViewNode::Child { .. }
        | ViewNode::Overlay { .. }
        | ViewNode::Tooltip { .. }
        | ViewNode::Selectable { .. }
        | ViewNode::TextField { .. } => None,
    }
}

fn map_wrapped_lines_to_source_ranges(source: &str, lines: &[String]) -> Vec<(usize, usize)> {
    let mut ranges = Vec::with_capacity(lines.len());
    let mut cursor = 0_usize;
    let total_lines = lines.len();

    for (line_idx, line) in lines.iter().enumerate() {
        let is_last = line_idx.saturating_add(1) == total_lines;
        if line.is_empty() {
            if let Some(tail) = source.get(cursor..)
                && tail.starts_with('\n')
            {
                cursor = cursor.saturating_add(1);
            }
            ranges.push((cursor, cursor));
            continue;
        }
        if !line.starts_with([' ', '\t']) {
            while let Some(ch) = source.get(cursor..).and_then(|t| t.chars().next()) {
                if matches!(ch, ' ' | '\t' | '\n' | '\r') {
                    cursor = cursor.saturating_add(ch.len_utf8());
                } else {
                    break;
                }
            }
        } else if let Some(tail) = source.get(cursor..)
            && tail.starts_with('\n')
        {
            cursor = cursor.saturating_add(1);
        }

        let start = cursor;
        let mut line_pos = 0_usize;
        let mut ellipsized = false;
        while let Some(lch) = line.get(line_pos..).and_then(|t| t.chars().next()) {
            let lrem = line.get(line_pos..).unwrap_or("");
            let srem = source.get(cursor..).unwrap_or("");
            if let Some(sch) = srem.chars().next() {
                if lch == ' ' && matches!(sch, ' ' | '\t' | '\n' | '\r') {
                    let next_lch = line.get(line_pos.saturating_add(1)..).and_then(|t| t.chars().next());
                    if next_lch.is_some_and(|c| c == ' ' || c == '\t') {
                        cursor = cursor.saturating_add(sch.len_utf8());
                        line_pos = line_pos.saturating_add(1);
                        continue;
                    }
                    while let Some(wch) = source.get(cursor..).and_then(|t| t.chars().next()) {
                        if matches!(wch, ' ' | '\t' | '\n' | '\r') {
                            cursor = cursor.saturating_add(wch.len_utf8());
                        } else {
                            break;
                        }
                    }
                    line_pos = line_pos.saturating_add(1);
                    continue;
                }
                if sch == lch {
                    cursor = cursor.saturating_add(sch.len_utf8());
                    line_pos = line_pos.saturating_add(lch.len_utf8());
                    continue;
                }
            }
            if is_last && (lrem == "…" || lrem == "...") {
                ellipsized = true;
                break;
            }
            break;
        }
        let end = if ellipsized {
            source.len()
        } else {
            cursor.max(start).min(source.len())
        };
        ranges.push((start.min(source.len()), end));
    }
    ranges
}

struct RichSegment {
    text: String,
    span_index: u32,
    byte_start: usize,
    byte_end: usize,
    x: f32,
    box_w: f32,
    size: f32,
    weight: FontWeight,
    family: FontFamily,
    color: Option<Color>,
    bg: Option<Color>,
    border: Option<Border>,
    radius: Radius,
    pad_x: f32,
    pad_y: f32,
    has_pill: bool,
    metrics: crate::font::FontMetrics,
    italic: Option<bool>,
    font_stack: Option<Vec<String>>,
    letter_spacing: Option<f32>,
    tabular_nums: Option<bool>,
    underline: Option<bool>,
    strikethrough: Option<bool>,
}

struct RichLine {
    segments: Vec<RichSegment>,
    baseline_off: f32,
    line_advance: f32,
}

struct RichLayout {
    lines: Vec<RichLine>,
    max_line_w: f32,
    total_h: f32,
}

struct RichToken {
    text: String,
    span_index: u32,
    byte_start: usize,
    byte_end: usize,
    is_ws: bool,
    size: f32,
    weight: FontWeight,
    family: FontFamily,
    color: Option<Color>,
    bg: Option<Color>,
    border: Option<Border>,
    radius: Radius,
    pad_x: f32,
    pad_y: f32,
    has_pill: bool,
    italic: Option<bool>,
    font_stack: Option<Vec<String>>,
    letter_spacing: Option<f32>,
    tabular_nums: Option<bool>,
    underline: Option<bool>,
    strikethrough: Option<bool>,
}

fn starts_with_closing_punct(s: &str) -> bool {
    matches!(s.chars().next(), Some(',' | '.' | ';' | ':' | ')' | ']'))
}

#[derive(Debug, Clone, Copy)]
struct FlexLayout {
    gap: f32,
    align: Align,
    justify: Justify,
    wrap: bool,
}

#[derive(Debug, Clone, Copy)]
struct RichStyle<'a> {
    default_size: f32,
    default_weight: FontWeight,
    default_family: FontFamily,
    default_italic: bool,
    default_font_stack: &'a [String],
    line_height: Option<f32>,
    default_letter_spacing: f32,
    default_tabular_nums: bool,
    white_space: WhiteSpace,
    max_width: f32,
    overflow: TextOverflow,
    max_lines: Option<u32>,
}

fn tokenize_rich_spans(spans: &[TextSpan], style: RichStyle<'_>) -> Vec<RichToken> {
    let default_size = style.default_size;
    let default_weight = style.default_weight;
    let default_family = style.default_family;
    let mut out = Vec::new();
    let mut span_offset = 0_usize;
    for (s_idx, sp) in spans.iter().enumerate() {
        let span_index = s_idx as u32;
        let span_start = span_offset;
        let span_end = span_offset.saturating_add(sp.text.len());
        span_offset = span_end;
        let size = sp.size.map(sanitize_px).unwrap_or(default_size);
        let weight = sp.weight.unwrap_or(default_weight);
        let family = sp.family.unwrap_or(default_family);
        let has_pill = sp.has_pill();
        let pad_x = if has_pill {
            sanitize_px(sp.pad_x).min(MAX_INLINE_PILL_PAD_X)
        } else {
            0.0
        };
        let pad_y = if has_pill {
            sanitize_px(sp.pad_y).min(MAX_INLINE_PILL_PAD_Y)
        } else {
            0.0
        };
        let radius = sp.radius.unwrap_or(Radius::all(4.0));
        if has_pill {
            out.push(RichToken {
                text: sp.text.clone(),
                span_index,
                byte_start: span_start,
                byte_end: span_end,
                is_ws: false,
                size,
                weight,
                family,
                color: sp.color,
                bg: sp.bg,
                border: sp.border,
                radius,
                pad_x,
                pad_y,
                has_pill: true,
                italic: sp.italic,
                font_stack: sp.font_stack.clone(),
                letter_spacing: sp.letter_spacing,
                tabular_nums: sp.tabular_nums,
                underline: sp.underline,
                strikethrough: sp.strikethrough,
            });
            continue;
        }
        let mut buf = String::new();
        let mut buf_start = span_start;
        let mut mode: Option<bool> = None;
        for (rel_idx, ch) in sp.text.char_indices() {
            if ch == '\n' || ch == '\t' {
                if !buf.is_empty() {
                    let b_end = buf_start.saturating_add(buf.len());
                    out.push(RichToken {
                        text: std::mem::take(&mut buf),
                        span_index,
                        byte_start: buf_start,
                        byte_end: b_end,
                        is_ws: mode.unwrap_or(false),
                        size,
                        weight,
                        family,
                        color: sp.color,
                        bg: None,
                        border: None,
                        radius: Radius::ZERO,
                        pad_x: 0.0,
                        pad_y: 0.0,
                        has_pill: false,
                        italic: sp.italic,
                        font_stack: sp.font_stack.clone(),
                        letter_spacing: sp.letter_spacing,
                        tabular_nums: sp.tabular_nums,
                        underline: sp.underline,
                        strikethrough: sp.strikethrough,
                    });
                    mode = None;
                }
                let ctrl_start = span_start.saturating_add(rel_idx);
                out.push(RichToken {
                    text: if ch == '\n' { "\n".into() } else { "\t".into() },
                    span_index,
                    byte_start: ctrl_start,
                    byte_end: ctrl_start.saturating_add(1),
                    is_ws: true,
                    size,
                    weight,
                    family,
                    color: sp.color,
                    bg: None,
                    border: None,
                    radius: Radius::ZERO,
                    pad_x: 0.0,
                    pad_y: 0.0,
                    has_pill: false,
                    italic: sp.italic,
                    font_stack: sp.font_stack.clone(),
                    letter_spacing: sp.letter_spacing,
                    tabular_nums: sp.tabular_nums,
                    underline: sp.underline,
                    strikethrough: sp.strikethrough,
                });
                continue;
            }
            let is_ws = ch == ' ';
            if mode == Some(is_ws) {
                buf.push(ch);
            } else {
                if !buf.is_empty() {
                    let b_end = buf_start.saturating_add(buf.len());
                    out.push(RichToken {
                        text: std::mem::take(&mut buf),
                        span_index,
                        byte_start: buf_start,
                        byte_end: b_end,
                        is_ws: mode.unwrap_or(false),
                        size,
                        weight,
                        family,
                        color: sp.color,
                        bg: None,
                        border: None,
                        radius: Radius::ZERO,
                        pad_x: 0.0,
                        pad_y: 0.0,
                        has_pill: false,
                        italic: sp.italic,
                        font_stack: sp.font_stack.clone(),
                        letter_spacing: sp.letter_spacing,
                        tabular_nums: sp.tabular_nums,
                        underline: sp.underline,
                        strikethrough: sp.strikethrough,
                    });
                }
                buf_start = span_start.saturating_add(rel_idx);
                buf.push(ch);
                mode = Some(is_ws);
            }
        }
        if !buf.is_empty() {
            let b_end = buf_start.saturating_add(buf.len());
            out.push(RichToken {
                text: buf,
                span_index,
                byte_start: buf_start,
                byte_end: b_end,
                is_ws: mode.unwrap_or(false),
                size,
                weight,
                family,
                color: sp.color,
                bg: None,
                border: None,
                radius: Radius::ZERO,
                pad_x: 0.0,
                pad_y: 0.0,
                has_pill: false,
                italic: sp.italic,
                font_stack: sp.font_stack.clone(),
                letter_spacing: sp.letter_spacing,
                tabular_nums: sp.tabular_nums,
                underline: sp.underline,
                strikethrough: sp.strikethrough,
            });
        }
    }
    out
}

/// How much of a line of `height` lies above the baseline and how much below, for a run in this font. A
/// browser counts a font's ascent and descent, and half of what is left over, in whole pixels.
fn css_share(font: crate::font::FontMetrics, height: f32) -> (f32, f32) {
    let (ascent, descent) = (font.ascent.round(), font.descent.round());
    let above = ascent + ((height - ascent - descent) / 2.0).floor();
    (above, height - above)
}

fn build_rich_lines(measurer: &dyn TextMeasurer, spans: &[TextSpan], style: RichStyle<'_>) -> RichLayout {
    let line_limit = match (style.white_space, style.overflow, style.max_lines) {
        (_, _, Some(0)) => {
            return RichLayout {
                lines: Vec::new(),
                max_line_w: 0.0,
                total_h: 0.0,
            };
        }
        (WhiteSpace::NoWrap, _, _) | (_, TextOverflow::Ellipsis, None) => Some(1),
        (_, _, lim) => lim.map(|n| n as usize),
    };
    let total_source_bytes: usize = spans.iter().map(|s| s.text.len()).sum();
    let tokens = tokenize_rich_spans(spans, style);
    let max_width = style.max_width;
    let overflow = style.overflow;
    let preserve_ws = matches!(style.white_space, WhiteSpace::Pre | WhiteSpace::PreWrap);
    let no_wrap = matches!(style.white_space, WhiteSpace::NoWrap | WhiteSpace::Pre);
    let safe_max_w = if overflow != TextOverflow::Clip
        && !(no_wrap && overflow != TextOverflow::Ellipsis)
        && max_width.is_finite()
        && max_width > 0.0
    {
        max_width
    } else {
        f32::INFINITY
    };
    let base_style = TextStyle {
        weight: style.default_weight,
        family: style.default_family,
        italic: style.default_italic,
        font_stack: style.default_font_stack,
        letter_spacing: style.default_letter_spacing,
        tabular_nums: style.default_tabular_nums,
    };
    let base_metrics = measurer.metrics_styled(style.default_size, base_style);

    let mut lines: Vec<RichLine> = Vec::new();
    let mut cur_segs: Vec<RichSegment> = Vec::new();
    let mut cur_x = 0.0_f32;
    let mut max_ascent = base_metrics.ascent;
    let mut max_descent = base_metrics.descent;
    let mut max_line_h = base_metrics.line_height;
    // Under a line height of its own each run takes that height, set around its own font; the paragraph's font
    // counts in every line. What a line needs is the most above the baseline and the most below it.
    let fixed_height = style.line_height.filter(|h| h.is_finite() && *h > 0.0);
    let share = |m: crate::font::FontMetrics| css_share(m, fixed_height.unwrap_or(0.0));
    let base_share = share(base_metrics);
    let mut line_share = base_share;
    let mut line_has_pill = false;
    let mut prev_was_pill = false;
    let mut prev_was_ws = true;
    let mut max_line_w = 0.0_f32;

    let flush_line = |lines: &mut Vec<RichLine>,
                      cur_segs: &mut Vec<RichSegment>,
                      cur_x: &mut f32,
                      max_ascent: &mut f32,
                      max_descent: &mut f32,
                      max_line_h: &mut f32,
                      line_share: &mut (f32, f32),
                      line_has_pill: &mut bool,
                      max_line_w: &mut f32| {
        // Padding and borders of a run have no part in it.
        let (line_advance, baseline_off) = if fixed_height.is_some() {
            let (_, baseline) = css_line_box_baseline(base_metrics, fixed_height);
            (line_share.0 + line_share.1, baseline + line_share.0 - base_share.0)
        } else {
            let min_pill_adv = if *line_has_pill {
                RICH_PILL_MIN_LINE_ADVANCE_PX
            } else {
                0.0
            };
            let natural_advance = if *line_has_pill {
                *max_ascent + *max_descent + 4.0
            } else {
                *max_ascent + *max_descent
            }
            .max(*max_line_h)
            .max(min_pill_adv);
            (natural_advance, *max_ascent)
        };
        *max_line_w = (*max_line_w).max(*cur_x);
        lines.push(RichLine {
            segments: std::mem::take(cur_segs),
            baseline_off,
            line_advance,
        });
        *cur_x = 0.0;
        *max_ascent = base_metrics.ascent;
        *max_descent = base_metrics.descent;
        *max_line_h = base_metrics.line_height;
        *line_share = base_share;
        *line_has_pill = false;
    };

    'tok: for tok in tokens {
        if let Some(lim) = line_limit
            && lines.len() >= lim
        {
            break;
        }
        if tok.text == "\n" {
            if style.white_space == WhiteSpace::NoWrap {
                if !cur_segs.is_empty() && !prev_was_ws {
                    let sp_w = measurer.measure_width_styled(" ", tok.size, base_style);
                    cur_segs.push(RichSegment {
                        text: " ".to_owned(),
                        span_index: tok.span_index,
                        byte_start: tok.byte_start,
                        byte_end: tok.byte_end,
                        x: cur_x,
                        box_w: sp_w,
                        size: tok.size,
                        weight: tok.weight,
                        family: tok.family,
                        color: tok.color,
                        bg: None,
                        border: None,
                        radius: Radius::ZERO,
                        pad_x: 0.0,
                        pad_y: 0.0,
                        has_pill: false,
                        metrics: base_metrics,
                        italic: tok.italic,
                        font_stack: tok.font_stack,
                        letter_spacing: tok.letter_spacing,
                        tabular_nums: tok.tabular_nums,
                        underline: tok.underline,
                        strikethrough: tok.strikethrough,
                    });
                    cur_x += sp_w;
                    prev_was_pill = false;
                    prev_was_ws = true;
                }
                continue;
            }
            if overflow == TextOverflow::Ellipsis && line_limit.is_some_and(|lim| lines.len().saturating_add(1) >= lim)
            {
                append_ellipsis_to_segments(
                    measurer,
                    &mut cur_segs,
                    &mut cur_x,
                    safe_max_w,
                    style,
                    total_source_bytes,
                );
                break;
            }
            flush_line(
                &mut lines,
                &mut cur_segs,
                &mut cur_x,
                &mut max_ascent,
                &mut max_descent,
                &mut max_line_h,
                &mut line_share,
                &mut line_has_pill,
                &mut max_line_w,
            );
            prev_was_pill = false;
            prev_was_ws = true;
            continue;
        }
        if !preserve_ws && tok.is_ws && cur_segs.is_empty() {
            continue;
        }
        let tok_italic = tok.italic.unwrap_or(style.default_italic);
        let tok_stack = tok.font_stack.as_deref().unwrap_or(style.default_font_stack);
        let tok_ls = tok.letter_spacing.unwrap_or(style.default_letter_spacing);
        let tok_tab = tok.tabular_nums.unwrap_or(style.default_tabular_nums);
        let tok_style = TextStyle {
            weight: tok.weight,
            family: tok.family,
            italic: tok_italic,
            font_stack: tok_stack,
            letter_spacing: tok_ls,
            tabular_nums: tok_tab,
        };
        let metrics = measurer.metrics_styled(tok.size, tok_style);
        let is_tab = tok.text == "\t";
        let (tok_text, text_w) = if is_tab {
            let space_w = measurer.measure_width_styled(" ", tok.size, tok_style).max(1.0);
            if preserve_ws {
                // CSS Text 3 `tab-size: 8`: advance to the next 8-space tab stop from line start.
                let tab_unit = 8.0 * space_w;
                let next_stop = ((cur_x / tab_unit + 1e-4).floor() + 1.0) * tab_unit;
                (tok.text, (next_stop - cur_x).max(space_w))
            } else {
                (" ".to_owned(), space_w)
            }
        } else {
            let w = measurer.measure_width_styled(&tok.text, tok.size, tok_style);
            (tok.text, w)
        };
        let box_w = text_w + 2.0 * tok.pad_x;
        let run_kern = if !tok.has_pill
            && !is_tab
            && let Some(prev) = cur_segs.last()
            && !prev.has_pill
            && prev.text != "\t"
            && prev.size == tok.size
            && prev.weight == tok.weight
            && prev.family == tok.family
            && prev.italic.unwrap_or(style.default_italic) == tok_italic
            && prev.font_stack.as_deref().unwrap_or(style.default_font_stack) == tok_stack
            && let (Some(a), Some(b)) = (prev.text.chars().last(), tok_text.chars().next())
            && !(prev.tabular_nums.unwrap_or(style.default_tabular_nums) && a.is_ascii_digit())
            && !(tok_tab && b.is_ascii_digit())
        {
            measurer.kern_styled(a, b, tok.size, tok_style)
        } else {
            0.0
        };
        let outer_gap = if cur_segs.is_empty() {
            0.0
        } else if prev_was_pill {
            if tok.is_ws || starts_with_closing_punct(&tok_text) {
                0.0
            } else {
                1.0
            }
        } else if tok.has_pill && !prev_was_ws {
            1.0
        } else {
            run_kern
        };

        if !tok.is_ws && cur_x + outer_gap + box_w > safe_max_w + 0.01 {
            if overflow == TextOverflow::Ellipsis && line_limit.is_some_and(|lim| lines.len().saturating_add(1) >= lim)
            {
                let gap_here = if cur_segs.is_empty() { 0.0 } else { outer_gap };
                let text_budget = (safe_max_w - cur_x - gap_here - 2.0 * tok.pad_x).max(0.0);
                let fitted = truncate_ellipsis_styled(measurer, &tok_text, tok.size, tok_style, text_budget);
                if !fitted.is_empty() {
                    let fw = measurer.measure_width_styled(&fitted, tok.size, tok_style) + 2.0 * tok.pad_x;
                    cur_x += gap_here;
                    max_ascent = max_ascent.max(metrics.ascent + tok.pad_y);
                    max_descent = max_descent.max(metrics.descent + tok.pad_y);
                    max_line_h = max_line_h.max(metrics.line_height + 2.0 * tok.pad_y);
                    let (above, below) = share(metrics);
                    line_share = (line_share.0.max(above), line_share.1.max(below));
                    if tok.has_pill {
                        line_has_pill = true;
                    }
                    cur_segs.push(RichSegment {
                        text: fitted,
                        span_index: tok.span_index,
                        byte_start: tok.byte_start,
                        byte_end: total_source_bytes,
                        x: cur_x,
                        box_w: fw,
                        size: tok.size,
                        weight: tok.weight,
                        family: tok.family,
                        color: tok.color,
                        bg: tok.bg,
                        border: tok.border,
                        radius: tok.radius,
                        pad_x: tok.pad_x,
                        pad_y: tok.pad_y,
                        has_pill: tok.has_pill,
                        metrics,
                        italic: tok.italic,
                        font_stack: tok.font_stack,
                        letter_spacing: tok.letter_spacing,
                        tabular_nums: tok.tabular_nums,
                        underline: tok.underline,
                        strikethrough: tok.strikethrough,
                    });
                    cur_x += fw;
                } else {
                    append_ellipsis_to_segments(
                        measurer,
                        &mut cur_segs,
                        &mut cur_x,
                        safe_max_w,
                        style,
                        total_source_bytes,
                    );
                }
                break;
            }
            if !cur_segs.is_empty() {
                flush_line(
                    &mut lines,
                    &mut cur_segs,
                    &mut cur_x,
                    &mut max_ascent,
                    &mut max_descent,
                    &mut max_line_h,
                    &mut line_share,
                    &mut line_has_pill,
                    &mut max_line_w,
                );
                if let Some(lim) = line_limit
                    && lines.len() >= lim
                {
                    break;
                }
            }
            // Break an oversized non-whitespace token across lines at grapheme boundaries,
            // matching plain-text `wrap_text_styled`.
            if !tok.has_pill && safe_max_w.is_finite() && box_w > safe_max_w + 0.01 {
                let text_budget = (safe_max_w - 2.0 * tok.pad_x).max(0.0);
                let mut piece = String::new();
                let mut piece_start = 0_usize;
                let mut piece_w = 0.0_f32;
                let mut prev_ch: Option<char> = None;
                for (rel_idx, g) in unicode_segmentation::UnicodeSegmentation::grapheme_indices(tok_text.as_str(), true)
                {
                    let step = match (prev_ch, g.chars().next()) {
                        (Some(p), Some(c)) => measurer.kern_styled(p, c, tok.size, tok_style),
                        _ => 0.0,
                    };
                    let adv = measurer.letter_width(g, tok.size, tok_style);
                    if !piece.is_empty() && piece_w + step + adv > text_budget + 0.01 {
                        if overflow == TextOverflow::Ellipsis
                            && line_limit.is_some_and(|lim| lines.len().saturating_add(1) >= lim)
                        {
                            let tail = tok_text.get(piece_start..).unwrap_or_default();
                            let fitted = truncate_ellipsis_styled(measurer, tail, tok.size, tok_style, text_budget);
                            if !fitted.is_empty() {
                                let fw = measurer.measure_width_styled(&fitted, tok.size, tok_style) + 2.0 * tok.pad_x;
                                max_ascent = max_ascent.max(metrics.ascent + tok.pad_y);
                                max_descent = max_descent.max(metrics.descent + tok.pad_y);
                                max_line_h = max_line_h.max(metrics.line_height + 2.0 * tok.pad_y);
                                let (above, below) = share(metrics);
                                line_share = (line_share.0.max(above), line_share.1.max(below));
                                cur_segs.push(RichSegment {
                                    text: fitted,
                                    span_index: tok.span_index,
                                    byte_start: tok.byte_start.saturating_add(piece_start),
                                    byte_end: total_source_bytes,
                                    x: 0.0,
                                    box_w: fw,
                                    size: tok.size,
                                    weight: tok.weight,
                                    family: tok.family,
                                    color: tok.color,
                                    bg: tok.bg,
                                    border: tok.border,
                                    radius: tok.radius,
                                    pad_x: tok.pad_x,
                                    pad_y: tok.pad_y,
                                    has_pill: false,
                                    metrics,
                                    italic: tok.italic,
                                    font_stack: tok.font_stack.clone(),
                                    letter_spacing: tok.letter_spacing,
                                    tabular_nums: tok.tabular_nums,
                                    underline: tok.underline,
                                    strikethrough: tok.strikethrough,
                                });
                                cur_x = fw;
                            }
                            break 'tok;
                        }
                        let pw = piece_w + 2.0 * tok.pad_x;
                        max_ascent = max_ascent.max(metrics.ascent + tok.pad_y);
                        max_descent = max_descent.max(metrics.descent + tok.pad_y);
                        max_line_h = max_line_h.max(metrics.line_height + 2.0 * tok.pad_y);
                        let (above, below) = share(metrics);
                        line_share = (line_share.0.max(above), line_share.1.max(below));
                        cur_segs.push(RichSegment {
                            text: std::mem::take(&mut piece),
                            span_index: tok.span_index,
                            byte_start: tok.byte_start.saturating_add(piece_start),
                            byte_end: tok.byte_start.saturating_add(rel_idx),
                            x: 0.0,
                            box_w: pw,
                            size: tok.size,
                            weight: tok.weight,
                            family: tok.family,
                            color: tok.color,
                            bg: tok.bg,
                            border: tok.border,
                            radius: tok.radius,
                            pad_x: tok.pad_x,
                            pad_y: tok.pad_y,
                            has_pill: false,
                            metrics,
                            italic: tok.italic,
                            font_stack: tok.font_stack.clone(),
                            letter_spacing: tok.letter_spacing,
                            tabular_nums: tok.tabular_nums,
                            underline: tok.underline,
                            strikethrough: tok.strikethrough,
                        });
                        cur_x = pw;
                        flush_line(
                            &mut lines,
                            &mut cur_segs,
                            &mut cur_x,
                            &mut max_ascent,
                            &mut max_descent,
                            &mut max_line_h,
                            &mut line_share,
                            &mut line_has_pill,
                            &mut max_line_w,
                        );
                        if let Some(lim) = line_limit
                            && lines.len() >= lim
                        {
                            break 'tok;
                        }
                        piece.push_str(g);
                        piece_start = rel_idx;
                        piece_w = adv;
                        prev_ch = g.chars().next_back();
                        continue;
                    }
                    piece.push_str(g);
                    piece_w += step + adv;
                    prev_ch = g.chars().next_back();
                }
                if !piece.is_empty() {
                    let pw = piece_w + 2.0 * tok.pad_x;
                    max_ascent = max_ascent.max(metrics.ascent + tok.pad_y);
                    max_descent = max_descent.max(metrics.descent + tok.pad_y);
                    max_line_h = max_line_h.max(metrics.line_height + 2.0 * tok.pad_y);
                    let (above, below) = share(metrics);
                    line_share = (line_share.0.max(above), line_share.1.max(below));
                    cur_segs.push(RichSegment {
                        text: piece,
                        span_index: tok.span_index,
                        byte_start: tok.byte_start.saturating_add(piece_start),
                        byte_end: tok.byte_end,
                        x: 0.0,
                        box_w: pw,
                        size: tok.size,
                        weight: tok.weight,
                        family: tok.family,
                        color: tok.color,
                        bg: tok.bg,
                        border: tok.border,
                        radius: tok.radius,
                        pad_x: tok.pad_x,
                        pad_y: tok.pad_y,
                        has_pill: false,
                        metrics,
                        italic: tok.italic,
                        font_stack: tok.font_stack,
                        letter_spacing: tok.letter_spacing,
                        tabular_nums: tok.tabular_nums,
                        underline: tok.underline,
                        strikethrough: tok.strikethrough,
                    });
                    cur_x = pw;
                    prev_was_pill = false;
                    prev_was_ws = false;
                }
                continue;
            }
        }

        let gap_here = if cur_segs.is_empty() { 0.0 } else { outer_gap };
        cur_x += gap_here;
        max_ascent = max_ascent.max(metrics.ascent + tok.pad_y);
        max_descent = max_descent.max(metrics.descent + tok.pad_y);
        max_line_h = max_line_h.max(metrics.line_height + 2.0 * tok.pad_y);
        let (above, below) = share(metrics);
        line_share = (line_share.0.max(above), line_share.1.max(below));
        if tok.has_pill {
            line_has_pill = true;
        }

        cur_segs.push(RichSegment {
            text: tok_text,
            span_index: tok.span_index,
            byte_start: tok.byte_start,
            byte_end: tok.byte_end,
            x: cur_x,
            box_w,
            size: tok.size,
            weight: tok.weight,
            family: tok.family,
            color: tok.color,
            bg: tok.bg,
            border: tok.border,
            radius: tok.radius,
            pad_x: tok.pad_x,
            pad_y: tok.pad_y,
            has_pill: tok.has_pill,
            metrics,
            italic: tok.italic,
            font_stack: tok.font_stack,
            letter_spacing: tok.letter_spacing,
            tabular_nums: tok.tabular_nums,
            underline: tok.underline,
            strikethrough: tok.strikethrough,
        });
        cur_x += box_w;
        prev_was_pill = tok.has_pill;
        prev_was_ws = tok.is_ws;
    }

    if !cur_segs.is_empty() || lines.is_empty() {
        flush_line(
            &mut lines,
            &mut cur_segs,
            &mut cur_x,
            &mut max_ascent,
            &mut max_descent,
            &mut max_line_h,
            &mut line_share,
            &mut line_has_pill,
            &mut max_line_w,
        );
    }

    let total_h: f32 = lines.iter().map(|l| l.line_advance).sum();
    RichLayout {
        lines,
        max_line_w,
        total_h,
    }
}

fn append_ellipsis_to_segments(
    measurer: &dyn TextMeasurer,
    cur_segs: &mut Vec<RichSegment>,
    cur_x: &mut f32,
    max_w: f32,
    style: RichStyle<'_>,
    total_source_bytes: usize,
) {
    while let Some(mut last) = cur_segs.pop() {
        let trimmed = last.text.trim_end();
        if trimmed.is_empty() {
            *cur_x = last.x;
            continue;
        }
        let seg_style = TextStyle {
            weight: last.weight,
            family: last.family,
            italic: last.italic.unwrap_or(style.default_italic),
            font_stack: last.font_stack.as_deref().unwrap_or(style.default_font_stack),
            letter_spacing: last.letter_spacing.unwrap_or(style.default_letter_spacing),
            tabular_nums: last.tabular_nums.unwrap_or(style.default_tabular_nums),
        };
        let budget = (max_w - last.x - 2.0 * last.pad_x).max(0.0);
        let fitted = truncate_ellipsis_styled(measurer, &format!("{trimmed}…"), last.size, seg_style, budget);
        if !fitted.is_empty() {
            let fw = measurer.measure_width_styled(&fitted, last.size, seg_style) + 2.0 * last.pad_x;
            last.text = fitted;
            last.byte_end = total_source_bytes;
            last.box_w = fw;
            *cur_x = last.x + fw;
            cur_segs.push(last);
            return;
        }
        *cur_x = last.x;
    }
    let d_style = TextStyle {
        weight: style.default_weight,
        family: style.default_family,
        italic: style.default_italic,
        font_stack: style.default_font_stack,
        letter_spacing: style.default_letter_spacing,
        tabular_nums: style.default_tabular_nums,
    };
    let m = measurer.metrics_styled(style.default_size, d_style);
    let fitted = truncate_ellipsis_styled(measurer, "…", style.default_size, d_style, max_w.max(0.0));
    if !fitted.is_empty() {
        let fw = measurer.measure_width_styled(&fitted, style.default_size, d_style);
        cur_segs.push(RichSegment {
            text: fitted,
            span_index: 0,
            byte_start: 0,
            byte_end: total_source_bytes,
            x: 0.0,
            box_w: fw,
            size: style.default_size,
            weight: style.default_weight,
            family: style.default_family,
            color: None,
            bg: None,
            border: None,
            radius: Radius::ZERO,
            pad_x: 0.0,
            pad_y: 0.0,
            has_pill: false,
            metrics: m,
            italic: None,
            font_stack: None,
            letter_spacing: None,
            tabular_nums: None,
            underline: None,
            strikethrough: None,
        });
        *cur_x = fw;
    }
}

// ========================================================================= Public entry point

fn root_placement_rect(root: &ViewNode, vp_rect: Rect) -> Rect {
    let (w, h) = match root {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. }
        | ViewNode::ScrollBox { style, .. } => {
            let mut rw = resolved_fixed_w(style, vp_rect.w, false)
                .unwrap_or(vp_rect.w)
                .min(vp_rect.w);
            if let Some(mx) = style.max_width.map(sanitize_px) {
                rw = rw.min(mx);
            }
            let mut rh = resolved_fixed_h(style, vp_rect.h, false)
                .unwrap_or(vp_rect.h)
                .min(vp_rect.h);
            if let Some(my) = style.max_height.map(sanitize_px) {
                rh = rh.min(my);
            }
            (rw, rh)
        }
        ViewNode::PluginSlot { max_height, .. } => {
            let cap = max_height
                .and_then(|mh| (mh.is_finite() && mh > 0.0).then_some(sanitize_px(mh)))
                .unwrap_or(DEFAULT_PLUGIN_SLOT_MAX_HEIGHT_PX);
            let rh = cap.min(vp_rect.h);
            (vp_rect.w, rh)
        }
        ViewNode::Image { width, height, .. } => {
            let rw = width.map(sanitize_px).unwrap_or(vp_rect.w).min(vp_rect.w);
            let rh = height.map(sanitize_px).unwrap_or(vp_rect.h).min(vp_rect.h);
            (rw, rh)
        }
        // ---- Interactive wrapper passthrough
        ViewNode::StateWrap { child, .. } => return root_placement_rect(child, vp_rect),
        ViewNode::Overlay { anchor, .. } => return root_placement_rect(anchor, vp_rect),
        ViewNode::Tooltip { child, .. } => return root_placement_rect(child, vp_rect),
        ViewNode::Drag { child, .. } => return root_placement_rect(child, vp_rect),
        ViewNode::Selectable { child, .. } => return root_placement_rect(child, vp_rect),
        ViewNode::Links { child, .. } => return root_placement_rect(child, vp_rect),
        ViewNode::TextField { child, .. } => return root_placement_rect(child, vp_rect),
        ViewNode::Motion { child, .. } => return root_placement_rect(child, vp_rect),
        _ => (vp_rect.w, vp_rect.h),
    };
    snap_rect(vp_rect.x, vp_rect.y, w, h)
}

/// Run pure two-pass layout over `input.root` and produce a [`DisplayList`] plus diagnostics.
pub fn layout(input: &LayoutInput<'_>) -> LayoutOutput {
    layout_with_extras(input, &LayoutExtras::default())
}

/// Run pure two-pass layout with optional host-supplied icon/image/scroll extras.
pub fn layout_with_extras(input: &LayoutInput<'_>, extras: &LayoutExtras<'_>) -> LayoutOutput {
    let mut sanitized_floats = 0_u64;
    let vp_w = track_px(input.viewport_w, &mut sanitized_floats);
    let vp_h = track_px(input.viewport_h, &mut sanitized_floats);
    let scale = if input.scale_factor.is_finite() && input.scale_factor > 0.0 {
        input.scale_factor.clamp(0.25, 8.0)
    } else {
        sanitized_floats = sanitized_floats.saturating_add(1);
        1.0
    };
    let viewport_class = match extras.breakpoints {
        Some(bp) => ViewportClass::from_width_with(vp_w, bp),
        None => ViewportClass::from_width(vp_w),
    };
    let vp_rect = snap_rect(0.0, 0.0, vp_w, vp_h);

    let mut ctx = LayoutCtx {
        measurer: input.measurer,
        scale_factor: scale,
        hovered_id: input.hovered_id,
        focused_id: input.focused_id,
        caret: input.caret,
        scroll_offsets: input.scroll_offsets,
        scroll_xy: extras.scroll_xy,
        child_views: input.child_views,
        shared_child_views: extras.shared_child_views,
        host_icons: extras.host_icons,
        image_sizes: extras.image_sizes,
        pre_decoded_plugins: extras.pre_decoded_plugins,
        vlist_measure_cache: extras.vlist_measure_cache,
        child_view_hashes: extras.child_view_hashes,
        copy_target_ids: extras.copy_target_ids,
        untrusted_bounds: input.untrusted_bounds,
        fields: Vec::new(),
        field_scrolls: extras.field_scrolls,
        theme: extras.theme,
        embedded_chrome: extras.embedded_chrome,
        cmds: Vec::new(),
        semantics: Vec::new(),
        hit_boxes: Vec::new(),
        scroll_metrics: Vec::new(),
        virtual_lists: BTreeMap::new(),
        scroll_boxes: BTreeMap::new(),
        text_runs: Vec::new(),
        subtree_text_runs: BTreeMap::new(),
        subtree_cmd_ranges: BTreeMap::new(),
        id_stack: Vec::new(),
        focused_input_rect: None,
        clip_stack: vec![vp_rect],
        owner_facts: BTreeMap::new(),
        decoded_slots: BTreeMap::new(),
        measure_cache: HashMap::new(),
        hash_scratch: Vec::with_capacity(256),
        paint_seq: 0,
        nodes_measured: 0,
        nodes_placed: 0,
        hit_boxes_clipped_out: 0,
        sanitized_floats,
        measures_dropped: 0,
        virtual_items_measured: 0,
    };

    let root_owner = OwnerScope {
        plugin_id: None,
        clamp_rect: None,
        indef_w: false,
        indef_h: false,
    };
    let root_rect = root_placement_rect(input.root, vp_rect);
    let root_bg = if root_rect.w >= vp_rect.w && root_rect.h >= vp_rect.h {
        match input.root {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. }
                if style.radius.is_zero() =>
            {
                style.bg.filter(|c| c.a == 255).unwrap_or(input.bg)
            }
            _ => input.bg,
        }
    } else {
        input.bg
    };
    ctx.place(input.root, root_rect, 0, &root_owner);

    let display_list = DisplayList {
        has_overlay: false,
        frame_seq: input.frame_seq,
        last_input_seq: input.last_input_seq,
        last_input_ts_ns: input.last_input_ts_ns,
        width: vp_rect.w,
        height: vp_rect.h,
        scale_factor: scale,
        bg: root_bg,
        cmds: ctx.cmds,
        semantics: ctx.semantics,
        hit_boxes: ctx.hit_boxes,
        scroll_metrics: ctx.scroll_metrics,
        focused_input_rect: ctx.focused_input_rect,
        cursor: CursorShape::Default,
    };

    LayoutOutput {
        fields: ctx.fields,
        display_list,
        viewport_class,
        window_size: WindowSize {
            width: vp_rect.w,
            height: vp_rect.h,
            scale_factor: scale,
        },
        owner_facts: ctx.owner_facts,
        virtual_lists: ctx.virtual_lists,
        scroll_boxes: ctx.scroll_boxes,
        text_runs: ctx.text_runs,
        subtree_text_runs: ctx.subtree_text_runs,
        subtree_cmd_ranges: ctx.subtree_cmd_ranges,
        hit_boxes_clipped_out: ctx.hit_boxes_clipped_out,
        sanitized_floats: ctx.sanitized_floats,
        measures_dropped: ctx.measures_dropped,
        virtual_items_measured: ctx.virtual_items_measured,
    }
}
