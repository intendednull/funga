//! Pointer hit-testing, hover/press/focus ancestor chains, scrolling, drag capture,
//! tracked-node geometry finalization, and cursor resolution.

use crate::layout::{ScrollBoxLayoutInfo, TextRun, VirtualListLayoutInfo, sanitize_px, sanitize_signed_px};
use crate::overlay::OverlayKind;
use crate::proto::{
    ActionTarget, CursorShape, DisplayList, DragEvent, DragPhase, HitBox, Rect, ScrollAxis, ScrollMetrics, ScrollState,
};
use crate::selection::{
    MULTI_CLICK_MAX_DIST_PX, MULTI_CLICK_WINDOW_MS, SelectableOrderKey, TextSelection, block_range,
    hit_test_selectable_exact, hit_test_selectable_nearest, word_range_at,
};
use funga_stroma::Codec;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::actions::{Carries, Fold};
use super::links::LinkMeta;
use super::lower::is_synthetic_id;
use super::overlays::ActiveOverlayInfo;
use super::selection_glue::SelectableMeta;
use super::{
    FALLBACK_ITEM_HEIGHT_PX, FOREIGN_LINK_CANCEL_ID, FOREIGN_LINK_DIALOG_ID, FOREIGN_LINK_OPEN_ID, MycenaHost,
};

/// Key identifying an active group element: `(owner_plugin_id, group_track_id, group_name)`.
pub(super) type GroupKey = (Option<String>, String, String);

/// Single source of truth for pointer hover state (hit box, tracked chain, groups, and link).
#[derive(Debug, Default)]
pub(super) struct HoverState {
    pub(super) hit_id: Option<String>,
    pub(super) since: BTreeMap<String, u64>,
    pub(super) group_since: BTreeMap<GroupKey, u64>,
    pub(super) link: Option<(String, u32)>,
    /// The innermost hovered element.
    on: Option<String>,
}

/// Active pointer-pressed target (mutually exclusive across hit boxes, links, and dialog buttons).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PressedTarget {
    HitBox(String),
    Link { track_id: String, span_index: u32 },
    ForeignLinkDialogBtn(String),
}

/// Single source of truth for pointer press state (target, tracked chain, and groups).
#[derive(Debug, Default)]
pub(super) struct PressState {
    pub(super) target: Option<PressedTarget>,
    pub(super) since: BTreeMap<String, u64>,
    pub(super) group_since: BTreeMap<GroupKey, u64>,
    /// The innermost pressed element.
    on: Option<String>,
}

/// An element whose text was copied a moment ago.
#[derive(Debug)]
pub(super) struct Copied {
    pub(super) until: u64,
    owner_plugin_id: Option<String>,
    pub(super) groups: BTreeSet<GroupKey>,
}

#[derive(Debug, Clone)]
pub(super) struct InternalScroll {
    pub(super) sub_row_offset_px: f32,
    pub(super) anchor_viewport_offset_px: f32,
    pub(super) state: ScrollState,
    pub(super) last_slice_h: f32,
    pub(super) last_viewport_h: f32,
    pub(super) seeking_outside_slice: bool,
    pub(super) seek_slice_first_idx: u64,
    pub(super) seek_slice_keys: Vec<String>,
    /// Where the wheel went beyond the rows there are.
    pub(super) wheeled: Option<Wheeled>,
    /// One-shot jump to bottom requested by `jump_to_bottom`, honored even when `follows_end` is false.
    pub(super) pending_jump_to_bottom: bool,
    /// Non-empty keys visible in the viewport at the last settled layout, with each row's offset from viewport top.
    pub(super) visible_anchors: Vec<(String, f32)>,
}

/// A place outside the rows that a list has at the moment.
#[derive(Debug, Clone)]
pub(super) struct Wheeled {
    /// The row at that edge of them, and how far from its top the place is. That is exact.
    edge: String,
    px: f32,
    /// How far into the row `anchor_index` the place is thought to be, for when the rows between are never made.
    into: f32,
}

impl InternalScroll {
    /// Go to `wanted`, in pixels of the rows there are, which it may lie outside of: then the owner is told which row
    /// to make next, and the way goes on when it is there.
    pub(super) fn wheel_to(&mut self, wanted: f32, info: &VirtualListLayoutInfo) {
        let max_slice = (info.slice_height_px - self.last_viewport_h).max(0.0);
        let after = info.first_item_index.saturating_add(info.item_keys.len() as u64);
        let is_beyond = (wanted < 0.0 && info.first_item_index > 0) || (wanted > max_slice && after < info.total_items);
        self.sub_row_offset_px = wanted.clamp(0.0, max_slice);
        self.wheeled = None;
        self.seeking_outside_slice = false;
        let edge_at = if wanted < 0.0 {
            0
        } else {
            info.item_keys.len().saturating_sub(1)
        };
        // Without a key there is nothing to go on from.
        let Some(edge) = info.item_keys.get(edge_at).filter(|k| is_beyond && !k.is_empty()) else {
            return update_scroll_anchor_from_offset(self, info);
        };
        let stride = info.avg_stride_px.max(1.0);
        let edge_y = item_y_in_slice(info, edge_at);
        let from_end = wanted - info.slice_height_px - info.gap;
        let (row, into) = if wanted < 0.0 {
            let rows = (-wanted / stride).ceil();
            // Above the first row there is nothing to be in.
            let into = if rows as u64 > info.first_item_index {
                0.0
            } else {
                rows * stride + wanted
            };
            (info.first_item_index.saturating_sub(rows as u64), into)
        } else if from_end >= 0.0 {
            let rows = (from_end / stride).floor();
            (after.saturating_add(rows as u64), from_end - rows * stride)
        } else {
            let at = (0..=edge_at)
                .rev()
                .find(|i| item_y_in_slice(info, *i) <= wanted)
                .unwrap_or(0);
            (
                info.first_item_index.saturating_add(at as u64),
                wanted - item_y_in_slice(info, at),
            )
        };
        self.wheeled = Some(Wheeled {
            edge: edge.clone(),
            px: wanted - edge_y,
            into,
        });
        self.seeking_outside_slice = true;
        self.seek_slice_first_idx = info.first_item_index;
        self.seek_slice_keys = info.item_keys.clone();
        self.state.anchor_index = row.min(info.total_items.saturating_sub(1));
        self.state.anchor_key = None;
        self.state.at_top = false;
        self.state.at_bottom = false;
        self.state.stick_to_bottom = false;
    }

    /// The place that the wheel wants, in pixels of these rows.
    pub(super) fn wheeled_to(&self, info: &VirtualListLayoutInfo) -> Option<f32> {
        let w = self.wheeled.as_ref().filter(|_| self.seeking_outside_slice)?;
        if let Some(at) = info.item_keys.iter().position(|k| *k == w.edge) {
            return Some(item_y_in_slice(info, at) + w.px);
        }
        let rows = info.item_keys.len() as u64;
        let (row, first) = (self.state.anchor_index, info.first_item_index);
        Some(match row.checked_sub(first) {
            Some(at) if at < rows => item_y_in_slice(info, at as usize) + w.into,
            Some(at) => info.slice_height_px + info.gap + (at - rows) as f32 * info.avg_stride_px + w.into,
            None => (first - row) as f32 * -info.avg_stride_px + w.into,
        })
    }
}

impl InternalScroll {
    pub(super) fn new(total_items: u64, first_item_index: u64, first_key: Option<String>, follows_end: bool) -> Self {
        Self {
            sub_row_offset_px: 0.0,
            anchor_viewport_offset_px: 0.0,
            state: ScrollState {
                anchor_key: first_key,
                anchor_index: first_item_index,
                visible_rows_hint: 1,
                total_items,
                stick_to_bottom: follows_end,
                at_top: first_item_index == 0,
                at_bottom: follows_end,
                revision: 1,
            },
            last_slice_h: 0.0,
            last_viewport_h: 0.0,
            seeking_outside_slice: false,
            seek_slice_first_idx: 0,
            seek_slice_keys: Vec::new(),
            wheeled: None,
            pending_jump_to_bottom: false,
            visible_anchors: Vec::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct ScrollbarDrag {
    pub(super) scroll_id: String,
    pub(super) start_y: f32,
    pub(super) start_offset_px: f64,
    pub(super) max_scroll_px: f64,
    pub(super) usable_track_px: f64,
    pub(super) stride_px: f64,
    pub(super) total_items: u64,
    pub(super) first_item_index: u64,
    pub(super) items_len: u64,
}

/// Tracked node metadata collected during pre-layout lowering for hit-testing, groups, cursors,
/// and accessibility patching.
#[derive(Debug, Clone)]
pub(super) struct TrackedNodeMeta {
    pub(super) track_id: String,
    pub(super) is_synthetic: bool,
    pub(super) owner_plugin_id: Option<String>,
    pub(super) parent_track_id: Option<String>,
    pub(super) group: Option<String>,
    pub(super) disabled: bool,
    pub(super) focusable: bool,
    pub(super) cursor: Option<CursorShape>,
    pub(super) role_override: Option<String>,
    pub(super) name_override: Option<String>,
    pub(super) has_clip: bool,
    pub(super) virtual_list_id: Option<String>,
    /// What a press with the secondary button sends.
    pub(super) context: Option<ActionTarget>,
    /// What a click with the middle button sends.
    pub(super) middle: Option<ActionTarget>,
}

/// Resolved post-layout tracked node geometry (intersected with active ancestor clips).
#[derive(Debug, Clone)]
pub(super) struct TrackedNodeRect {
    pub(super) track_id: String,
    pub(super) parent_track_id: Option<String>,
    pub(super) disabled: bool,
    pub(super) focusable: bool,
    pub(super) cursor: Option<CursorShape>,
    pub(super) context: Option<ActionTarget>,
    /// What a click with the middle button sends.
    pub(super) middle: Option<ActionTarget>,
    pub(super) rect: Rect,
    pub(super) paint_order: u32,
}

/// Pre-layout metadata for a native `ViewNode::Drag` wrapper.
#[derive(Debug, Clone)]
pub(super) struct DragMeta {
    pub(super) track_id: String,
    pub(super) local_id: String,
    pub(super) tag: String,
    pub(super) target: ActionTarget,
    pub(super) threshold_px: f32,
    pub(super) cursor: Option<CursorShape>,
    pub(super) disabled: bool,
}

/// Resolved post-layout drag handle geometry.
#[derive(Debug, Clone)]
pub(super) struct DragRect {
    pub(super) track_id: String,
    pub(super) local_id: String,
    pub(super) tag: String,
    pub(super) target: ActionTarget,
    pub(super) threshold_px: f32,
    pub(super) cursor: Option<CursorShape>,
    pub(super) disabled: bool,
    pub(super) rect: Rect,
    pub(super) paint_order: u32,
}

/// Live pointer-captured drag session.
#[derive(Debug, Clone)]
pub(super) struct ActiveDrag {
    pub(super) track_id: String,
    pub(super) local_id: String,
    pub(super) tag: String,
    pub(super) target: ActionTarget,
    pub(super) threshold_px: f32,
    pub(super) cursor: Option<CursorShape>,
    pub(super) start_x: f32,
    pub(super) start_y: f32,
    pub(super) last_x: f32,
    pub(super) last_y: f32,
    pub(super) modifiers: u8,
    pub(super) started: bool,
}

pub(super) fn item_y_in_slice(info: &VirtualListLayoutInfo, index: usize) -> f32 {
    let mut y = 0.0_f32;
    for idx in 0..index {
        let h = info.item_heights.get(idx).copied().unwrap_or(FALLBACK_ITEM_HEIGHT_PX);
        y += h + info.gap;
    }
    y
}

/// The reading place is the first visible item, but never one without a key while another is visible:
/// such an item is a place of the list and not a part of what is read, and what comes above goes below it.
pub(super) fn update_scroll_anchor_from_offset(scroll: &mut InternalScroll, info: &VirtualListLayoutInfo) {
    let mut y = 0.0_f32;
    let offset = scroll.sub_row_offset_px.max(0.0);
    let end = offset + scroll.last_viewport_h;
    let mut first: Option<(usize, f32)> = None;
    let mut keyed: Option<(usize, f32)> = None;
    scroll.visible_anchors.clear();
    for (idx, key) in info.item_keys.iter().enumerate() {
        let h = info.item_heights.get(idx).copied().unwrap_or(FALLBACK_ITEM_HEIGHT_PX);
        if y + h + info.gap > offset || idx + 1 == info.item_keys.len() {
            if first.is_some() && y >= end {
                break;
            }
            first = first.or(Some((idx, y - offset)));
            if !key.is_empty() {
                if keyed.is_none() {
                    keyed = Some((idx, y - offset));
                }
                scroll.visible_anchors.push((key.clone(), y - offset));
            }
        }
        y += h + info.gap;
    }
    let (anchor_local, anchor_vp_offset) = keyed.or(first).unwrap_or_default();
    scroll.anchor_viewport_offset_px = anchor_vp_offset;
    scroll.state.anchor_key = info.item_keys.get(anchor_local).cloned();
    scroll.state.anchor_index = info.first_item_index.saturating_add(anchor_local as u64);
    scroll.state.at_top = info.first_item_index == 0 && offset <= 0.5;
    let max_slice = (info.slice_height_px - scroll.last_viewport_h).max(0.0);
    let covers_tail = info.first_item_index.saturating_add(info.item_keys.len() as u64) >= info.total_items;
    scroll.state.at_bottom = covers_tail && offset >= max_slice - 0.5;
}

struct HoverTargets {
    hit: Option<String>,
    link: Option<(String, u32)>,
    chain: Vec<(String, Option<GroupKey>)>,
}

/// Keep the times of what is still active and note `now_ms` for what is new. True if either happened.
fn keep_since<K: Ord>(since: &mut BTreeMap<K, u64>, active: BTreeSet<K>, now_ms: u64) -> bool {
    let before = since.len();
    since.retain(|k, _| active.contains(k));
    let mut changed = since.len() != before;
    for k in active {
        since.entry(k).or_insert_with(|| {
            changed = true;
            now_ms
        });
    }
    changed
}

fn ids_and_groups(chain: Vec<(String, Option<GroupKey>)>) -> (BTreeSet<String>, BTreeSet<GroupKey>) {
    let (ids, groups): (BTreeSet<_>, Vec<_>) = chain.into_iter().unzip();
    (ids, groups.into_iter().flatten().collect())
}

fn hit_test_topmost_in(hit_boxes: &[HitBox], x: f32, y: f32, covered_until: u32) -> Option<&HitBox> {
    let mut best: Option<&HitBox> = None;
    for hb in hit_boxes.iter().rev() {
        if hb.disabled || hb.paint_order < covered_until || !hb.rect.contains(x, y) {
            continue;
        }
        let replace = match best {
            None => true,
            Some(cur) => hb.paint_order > cur.paint_order,
        };
        if replace {
            best = Some(hb);
        }
    }
    best
}

impl MycenaHost {
    pub(super) fn hit_test_topmost(&self, x: f32, y: f32) -> Option<&HitBox> {
        hit_test_topmost_in(&self.last_display_list.hit_boxes, x, y, self.covered_until(x, y))
    }

    pub(super) fn topmost_tracked_at(&self, x: f32, y: f32) -> Option<&TrackedNodeRect> {
        let mut best: Option<&TrackedNodeRect> = None;
        let covered_until = self.covered_until(x, y);
        for node in self.last_tracked_nodes.iter().rev() {
            if node.paint_order < covered_until || !node.rect.contains(x, y) {
                continue;
            }
            let replace = match best {
                None => true,
                Some(cur) => node.paint_order > cur.paint_order,
            };
            if replace {
                best = Some(node);
            }
        }
        best
    }

    pub(super) fn tracked_by_id(&self, track_id: &str) -> Option<&TrackedNodeRect> {
        self.last_tracked_nodes.iter().rev().find(|n| n.track_id == track_id)
    }

    /// Where the element of this id is among those of the last layout, in sight or not. What is around an
    /// element mostly comes before it, so a whole chain is found in one go from the end: `from` is where the
    /// one before was found.
    fn meta_before(&self, from: usize, track_id: &str) -> Option<usize> {
        let is_it = |m: &TrackedNodeMeta| m.track_id == track_id;
        let (before, after) = self.last_tracked_metas.split_at_checked(from)?;
        let found = before.iter().rposition(is_it);
        found.or_else(|| after.iter().rposition(is_it).map(|at| from + at))
    }

    /// What surrounds an element: its own id and those of its ancestors, from the inside out, with the
    /// group of each. Nothing if it is not in the last layout.
    fn ancestors_of(&self, start_id: &str) -> Vec<(String, Option<GroupKey>)> {
        let mut chain: Vec<(String, Option<GroupKey>)> = Vec::new();
        let mut from = self.last_tracked_metas.len();
        let mut cur_id = Some(start_id.to_owned());
        while let Some(id) = cur_id {
            if chain.len() >= 128 || chain.iter().any(|(seen, _)| *seen == id) {
                break;
            }
            let at = self.meta_before(from, &id);
            if let Some((at, m)) = at.and_then(|at| Some((at, self.last_tracked_metas.get(at)?))) {
                from = at;
                let group = m.group.as_ref().filter(|_| !m.disabled);
                let group = group.map(|g| (m.owner_plugin_id.clone(), id.clone(), g.clone()));
                cur_id = m.parent_track_id.clone();
                chain.push((id, group));
            } else if let Some(overlay) = self.tracked_by_id(&id) {
                // An overlay itself has no meta, only a place.
                cur_id = overlay.parent_track_id.clone();
                chain.push((id, None));
            } else {
                break;
            }
        }
        chain
    }

    pub(super) fn is_tracked_focusable(&self, track_id: &str) -> bool {
        self.tracked_by_id(track_id).is_some_and(|n| !n.disabled && n.focusable)
    }

    pub(super) fn collect_ancestor_chain_from(&self, start_id: &str) -> (BTreeSet<String>, BTreeSet<GroupKey>) {
        ids_and_groups(self.ancestors_of(start_id))
    }

    fn compute_hover_targets(&self, pos: Option<(f32, f32)>, hit_boxes: &[HitBox]) -> HoverTargets {
        match pos {
            Some((x, y)) => {
                let hit = hit_test_topmost_in(hit_boxes, x, y, self.covered_until(x, y)).map(|hb| hb.id.clone());
                let link = self.topmost_link_at(x, y).map(|l| (l.track_id.clone(), l.span_index));
                let top = self.topmost_tracked_at(x, y);
                let chain = top.map(|t| self.ancestors_of(&t.track_id)).unwrap_or_default();
                HoverTargets { hit, link, chain }
            }
            None => HoverTargets {
                hit: None,
                link: None,
                chain: Vec::new(),
            },
        }
    }

    fn apply_hover_targets(&mut self, targets: HoverTargets) -> bool {
        let HoverTargets {
            hit: new_hit,
            link: new_link,
            chain,
        } = targets;
        let now_ms = self.clock.now_ms();
        let hit_changed = self.hover.hit_id != new_hit;
        let link_changed = self.hover.link != new_link;
        self.hover.hit_id = new_hit;
        self.hover.link = new_link;
        self.hover.on = chain.first().map(|(id, _)| id.clone());
        let (ids, groups) = ids_and_groups(chain);
        for id in &ids {
            if !self.hover.since.contains_key(id) {
                self.dismissed_tooltip_anchors.remove(id);
            }
        }
        let ids_changed = keep_since(&mut self.hover.since, ids, now_ms);
        let groups_changed = keep_since(&mut self.hover.group_since, groups, now_ms);
        self.dismissed_tooltip_anchors
            .retain(|id| self.hover.since.contains_key(id) || self.focus_since.contains_key(id));
        self.sync_focus_snapshot(false);
        hit_changed || link_changed || ids_changed || groups_changed
    }

    pub(super) fn sync_hover(&mut self, pos: Option<(f32, f32)>) -> bool {
        let targets = self.compute_hover_targets(pos, &self.last_display_list.hit_boxes);
        self.apply_hover_targets(targets)
    }

    pub(super) fn sync_hover_against(&mut self, pos: Option<(f32, f32)>, hit_boxes: &[HitBox]) -> bool {
        let targets = self.compute_hover_targets(pos, hit_boxes);
        self.apply_hover_targets(targets)
    }

    pub(super) fn on_pointer_leave(&mut self) {
        self.pointer_inside = false;
        let _ = self.sync_hover(None);
    }

    /// The field whose frame is under this place. `hit` is what else would take the press: what lies around the frame,
    /// such as a whole pane, comes after it, and what lies in it comes first.
    fn field_framed_at(&self, x: f32, y: f32, hit: Option<&str>) -> Option<String> {
        let top = self
            .topmost_tracked_at(x, y)
            .filter(|n| !n.focusable || hit == Some(n.track_id.as_str()))?;
        let (around, _) = self.collect_ancestor_chain_from(&top.track_id);
        let within = hit.map(|id| self.collect_ancestor_chain_from(id).0).unwrap_or_default();
        let is_it = |m: &&super::text_input::TextInputMeta| {
            m.frame
                .as_ref()
                .is_some_and(|f| around.contains(f) && (hit == Some(f.as_str()) || !within.contains(f)))
        };
        self.last_inputs_meta
            .iter()
            .find(is_it)
            .filter(|m| !m.disabled)
            .map(|m| m.id.clone())
    }

    /// The ids and groups to be marked for an element: its own, and those around it.
    fn marks_of(&self, on: Option<&String>) -> (BTreeSet<String>, BTreeSet<GroupKey>) {
        on.map(|id| self.collect_ancestor_chain_from(id)).unwrap_or_default()
    }

    /// Work out anew from the last layout what is marked as hovered, pressed, focused and copied, and the
    /// groups around it. Nothing is taken over from before but which elements are meant, and since when.
    /// `hover_at` is where the pointer is, unless what it does keeps the hover where it was. True if
    /// anything is marked otherwise than before.
    pub(super) fn mark_anew(&mut self, hover_at: Option<(f32, f32)>, hit_boxes: &[HitBox]) -> bool {
        let now_ms = self.clock.now_ms();
        let hover = if hover_at.is_some() {
            self.sync_hover_against(hover_at, hit_boxes)
        } else {
            let (ids, groups) = self.marks_of(self.hover.on.as_ref());
            keep_since(&mut self.hover.since, ids, now_ms) | keep_since(&mut self.hover.group_since, groups, now_ms)
        };
        let (ids, groups) = self.marks_of(self.press.on.as_ref());
        let press =
            keep_since(&mut self.press.since, ids, now_ms) | keep_since(&mut self.press.group_since, groups, now_ms);
        // Without groups, no copied element needs an ancestor search. Still drop any group
        // marks it had in the previous layout.
        let mut copied = std::mem::take(&mut self.copied);
        let has_groups = !copied.is_empty() && self.last_tracked_metas.iter().any(|m| m.group.is_some());
        let mut copies = false;
        for (id, c) in &mut copied {
            let groups = if has_groups {
                self.groups_of_copied(id, c.owner_plugin_id.as_ref())
            } else {
                BTreeSet::new()
            };
            copies |= groups != c.groups;
            c.groups = groups;
        }
        self.copied = copied;
        hover | press | self.sync_focus_chain() | copies
    }

    pub(super) fn sync_press_chain(&mut self, pos: Option<(f32, f32)>) {
        let top = pos.and_then(|(x, y)| self.topmost_tracked_at(x, y));
        let chain = top.map(|t| self.ancestors_of(&t.track_id)).unwrap_or_default();
        let now_ms = self.clock.now_ms();
        self.press.on = chain.first().map(|(id, _)| id.clone());
        let (ids, groups) = ids_and_groups(chain);
        let _ = keep_since(&mut self.press.since, ids, now_ms);
        let _ = keep_since(&mut self.press.group_since, groups, now_ms);
    }

    /// A press and a hover each own their whole chain of marks, including ancestor groups.
    pub(super) fn forget_pointer_targets(&mut self, removed: impl Fn(&str) -> bool) {
        if self.hover.on.as_deref().is_some_and(&removed)
            || self.hover.hit_id.as_deref().is_some_and(&removed)
            || self.hover.link.as_ref().is_some_and(|(id, _)| removed(id))
        {
            self.hover = HoverState::default();
        }
        if self.press.on.as_deref().is_some_and(&removed)
            || self.press.target.as_ref().is_some_and(|target| match target {
                PressedTarget::HitBox(id) | PressedTarget::ForeignLinkDialogBtn(id) => removed(id),
                PressedTarget::Link { track_id, .. } => removed(track_id),
            })
        {
            self.clear_press();
        }
        if self
            .last_select_click
            .is_some_and(|(_, x, y, _)| self.topmost_tracked_at(x, y).is_some_and(|t| removed(&t.track_id)))
        {
            self.last_select_click = None;
        }
    }

    pub(super) fn clear_press(&mut self) {
        self.press = PressState::default();
    }

    /// Work out what surrounds the focused element. True if that is something else than before.
    pub(super) fn sync_focus_chain(&mut self) -> bool {
        let now_ms = self.clock.now_ms();
        let focused = self.focus.focused_id.as_ref();
        let (mut ids, groups) = self.marks_of(focused);
        // A link has the focus without being an element of its own.
        ids.extend(focused.cloned());
        keep_since(&mut self.focus_since, ids, now_ms) | keep_since(&mut self.group_focus_since, groups, now_ms)
    }

    pub(super) fn note_copied(&mut self, hit_id: &str, until: u64) {
        let owner_plugin_id = self
            .meta_before(self.last_tracked_metas.len(), hit_id)
            .and_then(|at| self.last_tracked_metas.get(at)?.owner_plugin_id.clone());
        let copied = Copied {
            until,
            groups: self.groups_of_copied(&hit_id.to_owned(), owner_plugin_id.as_ref()),
            owner_plugin_id,
        };
        self.copied.insert(hit_id.to_owned(), copied);
    }

    fn groups_of_copied(&self, id: &String, owner_plugin_id: Option<&String>) -> BTreeSet<GroupKey> {
        let (_, mut groups) = self.marks_of(Some(id));
        groups.retain(|g| g.0.as_ref() == owner_plugin_id);
        groups
    }

    /// Handle a pointer move and return `true` iff host state/visuals changed and require a
    /// relayout. A move that does not change hover targets, cursor, active drag, text selection,
    /// or scrollbar drag returns `false` so the host skips full relayout.
    pub(super) fn probe_pointer_target(&self, x: f32, y: f32) -> super::HostPointerTarget {
        use super::HostPointerTarget;
        let in_toast = self
            .active_overlays
            .iter()
            .any(|ov| ov.kind == OverlayKind::Toast && ov.rect.contains(x, y));
        if !in_toast {
            let modal_overlays: Vec<&super::overlays::ActiveOverlayInfo> =
                self.active_overlays.iter().filter(|ov| ov.kind.takes_over()).collect();
            if !modal_overlays.is_empty()
                && !modal_overlays.iter().any(|ov| ov.rect.contains(x, y))
                && modal_overlays.iter().any(|ov| ov.trap_focus)
                && let Some(top) = modal_overlays.last()
            {
                return HostPointerTarget::Overlay {
                    id: top.overlay_id.clone(),
                    backdrop: top.has_backdrop,
                };
            }
        }
        for metric in &self.last_display_list.scroll_metrics {
            if let Some(thumb) = metric.thumb_rect
                && thumb.contains(x, y)
            {
                return HostPointerTarget::Scrollbar(metric.scroll_id.clone());
            }
        }
        if let Some(drag_target) = self.topmost_drag_at(x, y) {
            return HostPointerTarget::Drag(drag_target.track_id.clone());
        }
        if self.pending_foreign_link.is_some()
            && let Some(top) = self.topmost_tracked_at(x, y)
            && (top.track_id == FOREIGN_LINK_OPEN_ID || top.track_id == FOREIGN_LINK_CANCEL_ID)
        {
            return HostPointerTarget::ForeignLinkDialog(top.track_id.clone());
        }
        if let Some(link) = self.topmost_link_at(x, y) {
            return HostPointerTarget::Link {
                track_id: link.track_id.clone(),
                focus_id: link.focus_id.clone(),
            };
        }
        let hit_opt = self.hit_test_topmost(x, y).map(|hb| hb.id.clone());
        if let Some(field) = self.field_framed_at(x, y, hit_opt.as_deref()) {
            return HostPointerTarget::HitBox(field);
        }
        if let Some(hit_id) = hit_opt {
            return HostPointerTarget::HitBox(hit_id);
        }
        if let Some(ov) = self
            .active_overlays
            .iter()
            .rev()
            .find(|o| o.kind != OverlayKind::Tooltip && o.rect.contains(x, y))
        {
            return HostPointerTarget::Overlay {
                id: ov.overlay_id.clone(),
                backdrop: ov.has_backdrop,
            };
        }
        if let Some(top) = self.topmost_tracked_at(x, y).filter(|n| !n.disabled && n.focusable) {
            return HostPointerTarget::Focusable(top.track_id.clone());
        }
        HostPointerTarget::Nothing
    }

    pub(super) fn on_pointer_move(&mut self, raw_x: f32, raw_y: f32) -> bool {
        let x = sanitize_signed_px(raw_x);
        let y = sanitize_signed_px(raw_y);
        let was_keyboard = self.last_input_was_keyboard;
        self.pointer_pos = (x, y);
        self.pointer_inside = true;
        self.last_input_was_keyboard = false;
        if let Some(probe) = &self.test_probe {
            probe.set_move(self.probe_pointer_target(x, y));
        }

        // Captured pointer drag continues even when (x, y) leaves the window bounds.
        if let Some(mut drag) = self.active_drag.take() {
            let dx = x - drag.start_x;
            let dy = y - drag.start_y;
            let mut emit_start = false;
            if !drag.started && dx.hypot(dy) >= drag.threshold_px {
                drag.started = true;
                emit_start = true;
            }
            drag.last_x = x;
            drag.last_y = y;
            let drag_snapshot = drag.clone();
            self.active_drag = Some(drag);
            if emit_start {
                self.dispatch_drag_event(
                    &drag_snapshot,
                    DragPhase::Start,
                    drag_snapshot.start_x,
                    drag_snapshot.start_y,
                    drag_snapshot.modifiers,
                );
            }
            if drag_snapshot.started {
                self.dispatch_drag_event(&drag_snapshot, DragPhase::Move, x, y, drag_snapshot.modifiers);
                return true;
            }
        }

        if self.field_press.is_some() {
            return self.drag_in_field(x, y);
        }

        // Host-only text drag selection (zero app-group wakeups).
        if self.selecting_text
            && let Some(sel) = self.text_selection.as_mut()
        {
            if let Some(pt) = hit_test_selectable_nearest(
                &self.last_selectable_blocks,
                x,
                y,
                sel.owner_plugin_id.as_deref(),
                self.measurer.as_ref(),
            ) && sel.focus != pt
            {
                sel.focus = pt;
                return true;
            }
            return false;
        }

        if let Some(drag) = self.scrollbar_drag.clone() {
            let delta_px = f64::from(y - drag.start_y);
            let scroll_delta = if drag.usable_track_px > 0.0 {
                (delta_px / drag.usable_track_px) * drag.max_scroll_px
            } else {
                0.0
            };
            let new_global = (drag.start_offset_px + scroll_delta).clamp(0.0, drag.max_scroll_px);
            let info_opt = self.last_list_info.get(&drag.scroll_id).cloned();
            let follows_end = info_opt.as_ref().is_some_and(|i| i.follows_end);
            if let Some(scroll) = self.scrolls.get_mut(&drag.scroll_id) {
                scroll.pending_jump_to_bottom = false;
                let stride = drag.stride_px.max(1.0);
                let max_slice = f64::from((scroll.last_slice_h - scroll.last_viewport_h).max(0.0));
                let slice_start_px = (drag.first_item_index as f64) * stride;
                let slice_end_px = slice_start_px + max_slice;
                let covers_tail = drag.first_item_index.saturating_add(drag.items_len) >= drag.total_items;

                if new_global >= slice_start_px && new_global <= slice_end_px + 0.5 {
                    let new_slice = (new_global - slice_start_px).clamp(0.0, max_slice) as f32;
                    scroll.seeking_outside_slice = false;
                    if new_slice + 0.5 < scroll.sub_row_offset_px {
                        scroll.state.stick_to_bottom = false;
                    }
                    if follows_end && covers_tail && new_global >= drag.max_scroll_px - 0.5 {
                        scroll.state.stick_to_bottom = true;
                    }
                    scroll.sub_row_offset_px = new_slice;
                    if let Some(info) = info_opt.as_ref() {
                        update_scroll_anchor_from_offset(scroll, info);
                    }
                } else {
                    let target_idx = ((new_global / stride).floor() as u64).min(drag.total_items.saturating_sub(1));
                    let at_end = covers_tail && new_global >= drag.max_scroll_px - 1.0;
                    scroll.state.anchor_index = target_idx;
                    scroll.state.anchor_key = None;
                    scroll.state.stick_to_bottom = follows_end && at_end;
                    scroll.state.at_top = target_idx == 0;
                    scroll.state.at_bottom = at_end;
                    scroll.sub_row_offset_px = if new_global < slice_start_px {
                        0.0
                    } else {
                        max_slice as f32
                    };
                    scroll.wheeled = None;
                    scroll.seeking_outside_slice = true;
                    scroll.seek_slice_first_idx = drag.first_item_index;
                    scroll.seek_slice_keys = info_opt.map(|i| i.item_keys).unwrap_or_default();
                }
                scroll.state.revision = scroll.state.revision.saturating_add(1);
            }
            return true;
        }

        let prev_cursor = self.last_display_list.cursor;
        let hover_changed = self.sync_hover(Some((x, y)));
        let next_cursor = self.resolve_cursor(&self.last_display_list);
        hover_changed || next_cursor != prev_cursor || was_keyboard
    }

    /// Overlay outside-press dismissal (backdrop semantics; tooltips never block). Whether the press is used up.
    fn press_beside_overlays(&mut self, x: f32, y: f32) -> bool {
        if self
            .active_overlays
            .iter()
            .any(|ov| ov.kind == OverlayKind::Toast && ov.rect.contains(x, y))
        {
            return false;
        }
        let modal_overlays: Vec<&ActiveOverlayInfo> =
            self.active_overlays.iter().filter(|ov| ov.kind.takes_over()).collect();
        if !modal_overlays.is_empty() {
            let hit_ov_idx = modal_overlays
                .iter()
                .enumerate()
                .rev()
                .find(|(_, ov)| ov.rect.contains(x, y))
                .map(|(i, _)| i);
            match hit_ov_idx {
                Some(idx) => {
                    // Clicking an ancestor overlay dismisses any nested submenus above it.
                    let dismiss_above: Vec<ActionTarget> = modal_overlays
                        .iter()
                        .skip(idx.saturating_add(1))
                        .rev()
                        .filter_map(|ov| ov.on_dismiss.clone())
                        .collect();
                    for act in dismiss_above {
                        self.dispatch_or_enqueue(None, act);
                    }
                }
                None => {
                    let should_swallow = modal_overlays.iter().any(|ov| ov.trap_focus);
                    if modal_overlays.iter().any(|ov| ov.overlay_id == FOREIGN_LINK_DIALOG_ID) {
                        self.pending_foreign_link = None;
                    }
                    // The press falls on the topmost backdrop: what stands above it goes, or else its own overlay.
                    let below = modal_overlays.iter().rposition(|ov| ov.has_backdrop);
                    let from = below.map_or(0, |i| i.saturating_add(1).min(modal_overlays.len().saturating_sub(1)));
                    let dismiss_all: Vec<ActionTarget> = modal_overlays
                        .iter()
                        .skip(from)
                        .rev()
                        .filter_map(|ov| ov.on_dismiss.clone())
                        .collect();
                    for act in dismiss_all {
                        self.dispatch_or_enqueue(None, act);
                    }
                    return should_swallow;
                }
            }
        }
        false
    }

    /// A press with the secondary button: the innermost thing under it that has a menu opens it there.
    pub(super) fn on_context_press(&mut self, raw_x: f32, raw_y: f32) {
        let (x, y) = (sanitize_signed_px(raw_x), sanitize_signed_px(raw_y));
        self.pointer_pos = (x, y);
        self.last_input_was_keyboard = false;
        // As with the other button, a tooltip goes.
        for id in self.hover.since.keys() {
            self.dismissed_tooltip_anchors.insert(id.clone());
        }
        if self.press_beside_overlays(x, y) {
            return;
        }
        let mut at = self.topmost_tracked_at(x, y).map(|n| n.track_id.clone());
        for _ in 0..128 {
            let Some(node) = at.as_deref().and_then(|id| self.tracked_by_id(id)) else {
                return;
            };
            if let Some(action) = node.context.clone().filter(|_| !node.disabled) {
                self.context_at = Some((node.track_id.clone(), (x, y)));
                self.dispatch_or_enqueue(None, action);
                return;
            }
            at = node.parent_track_id.clone();
        }
    }

    /// The middle button goes down on something that takes a click with it.
    pub(super) fn on_middle_press(&mut self, raw_x: f32, raw_y: f32) {
        let (x, y) = (sanitize_signed_px(raw_x), sanitize_signed_px(raw_y));
        self.pointer_pos = (x, y);
        self.middle_press = if self.press_beside_overlays(x, y) {
            None
        } else {
            self.middle_at(x, y).map(|(id, _)| id)
        };
    }

    /// And up: on the same thing it is a click.
    pub(super) fn on_middle_release(&mut self, raw_x: f32, raw_y: f32) {
        let (x, y) = (sanitize_signed_px(raw_x), sanitize_signed_px(raw_y));
        self.pointer_pos = (x, y);
        let pressed = self.middle_press.take();
        if let Some((_, action)) = self.middle_at(x, y).filter(|(id, _)| Some(id) == pressed.as_ref()) {
            self.dispatch_or_enqueue(None, action);
        }
    }

    fn middle_at(&self, x: f32, y: f32) -> Option<(String, ActionTarget)> {
        let mut node = self.topmost_tracked_at(x, y)?;
        for _ in 0..128 {
            if let Some(action) = node.middle.clone().filter(|_| !node.disabled) {
                return Some((node.track_id.clone(), action));
            }
            node = self.tracked_by_id(node.parent_track_id.as_deref()?)?;
        }
        None
    }

    /// The how-manieth press in one place this is, up to three.
    pub(super) fn count_click(&mut self, x: f32, y: f32) -> u8 {
        let now_ms = self.clock.now_ms();
        let count = match self.last_select_click {
            Some((prev_ms, prev_x, prev_y, prev_n))
                if now_ms.saturating_sub(prev_ms) <= MULTI_CLICK_WINDOW_MS
                    && (x - prev_x).hypot(y - prev_y) <= MULTI_CLICK_MAX_DIST_PX
                    && prev_n < 3 =>
            {
                prev_n.saturating_add(1)
            }
            _ => 1,
        };
        self.last_select_click = Some((now_ms, x, y, count));
        count
    }

    pub(super) fn on_pointer_down(&mut self, raw_x: f32, raw_y: f32, modifiers: u8) {
        let x = sanitize_signed_px(raw_x);
        let y = sanitize_signed_px(raw_y);
        self.pointer_pos = (x, y);
        self.pointer_inside = true;
        self.last_input_was_keyboard = false;
        let _ = self.sync_hover(Some((x, y)));
        // Dismiss any active tooltip on click without swallowing the press.
        for id in self.hover.since.keys() {
            self.dismissed_tooltip_anchors.insert(id.clone());
        }

        if self.press_beside_overlays(x, y) {
            if let Some(probe) = &self.test_probe {
                let ov = self
                    .active_overlays
                    .iter()
                    .rev()
                    .find(|o| o.kind.takes_over())
                    .map(|o| (o.overlay_id.clone(), o.has_backdrop))
                    .unwrap_or_else(|| ("overlay".to_owned(), true));
                probe.set_press(super::HostPointerTarget::Overlay {
                    id: ov.0,
                    backdrop: ov.1,
                });
            }
            self.clear_press();
            return;
        }

        self.sync_press_chain(Some((x, y)));

        // Check scrollbar thumbs first so dragging never clicks through to underlying rows.
        for metric in &self.last_display_list.scroll_metrics {
            if let Some(thumb) = metric.thumb_rect
                && thumb.contains(x, y)
            {
                let track_h = (metric.viewport_height - 4.0).max(0.0);
                let usable_track_px = f64::from((track_h - thumb.h).max(1.0));
                let (total_items, first_item_index, items_len, stride_px) = self
                    .last_list_info
                    .get(&metric.scroll_id)
                    .map(|m| {
                        (
                            m.total_items,
                            m.first_item_index,
                            m.item_keys.len() as u64,
                            f64::from(m.avg_stride_px.max(1.0)),
                        )
                    })
                    .unwrap_or((0, 0, 0, f64::from(FALLBACK_ITEM_HEIGHT_PX)));
                self.scrollbar_drag = Some(ScrollbarDrag {
                    scroll_id: metric.scroll_id.clone(),
                    start_y: y,
                    start_offset_px: f64::from(metric.scroll_offset_px),
                    max_scroll_px: f64::from(metric.max_scroll_px),
                    usable_track_px,
                    stride_px,
                    total_items,
                    first_item_index,
                    items_len,
                });
                self.press.target = None;
                if let Some(probe) = &self.test_probe {
                    probe.set_press(super::HostPointerTarget::Scrollbar(metric.scroll_id.clone()));
                }
                return;
            }
        }

        // Capture pointer if pressing a native drag handle.
        if let Some(drag_target) = self.topmost_drag_at(x, y).cloned() {
            let immediate = drag_target.threshold_px <= 0.0;
            let active = ActiveDrag {
                track_id: drag_target.track_id,
                local_id: drag_target.local_id,
                tag: drag_target.tag,
                target: drag_target.target,
                threshold_px: drag_target.threshold_px,
                cursor: drag_target.cursor,
                start_x: x,
                start_y: y,
                last_x: x,
                last_y: y,
                modifiers,
                started: immediate,
            };
            if immediate {
                if let Some(probe) = &self.test_probe {
                    probe.set_press(super::HostPointerTarget::Drag(active.track_id.clone()));
                }
                self.dispatch_drag_event(&active, DragPhase::Start, x, y, modifiers);
                self.active_drag = Some(active);
                self.press.target = None;
                return;
            }
            self.active_drag = Some(active);
        }

        // Host-owned foreign-link confirmation dialog buttons ("Open" / "Cancel").
        if self.pending_foreign_link.is_some()
            && let Some(top) = self.topmost_tracked_at(x, y)
            && (top.track_id == FOREIGN_LINK_OPEN_ID || top.track_id == FOREIGN_LINK_CANCEL_ID)
        {
            self.press.target = Some(PressedTarget::ForeignLinkDialogBtn(top.track_id.clone()));
            return;
        }

        // Pressing a clickable link span (takes precedence over text selection).
        if let Some(link) = self.topmost_link_at(x, y) {
            self.press.target = Some(PressedTarget::Link {
                track_id: link.track_id.clone(),
                span_index: link.span_index,
            });
            self.clear_selection();
            return;
        }

        let hit_opt = self
            .hit_test_topmost(x, y)
            .map(|hb| (hb.id.clone(), hb.is_text_input, hb.action.is_some()));

        // Beside the text, but in the field's own frame.
        if let Some(field) = self.field_framed_at(x, y, hit_opt.as_ref().map(|hit| hit.0.as_str())) {
            if let Some(probe) = &self.test_probe {
                probe.set_press(super::HostPointerTarget::HitBox(field.clone()));
            }
            self.clear_selection();
            self.press.target = None;
            if self.focus.focused_id.as_ref() != Some(&field) {
                self.set_focused_id(Some(field));
            }
            return;
        }

        if let Some((hit_id, is_text_input, has_action)) = hit_opt {
            self.clear_selection();
            self.press.target = Some(PressedTarget::HitBox(hit_id.clone()));
            let _ = has_action;
            if is_text_input {
                if let Some(probe) = &self.test_probe {
                    probe.set_press(super::HostPointerTarget::HitBox(hit_id.clone()));
                }
                let changing = self.focus.focused_id.as_deref() != Some(hit_id.as_str());
                self.focus.focused_id = Some(hit_id.clone());
                if changing && let Some(buf) = self.input_buffers.get_mut(&hit_id) {
                    buf.is_composing = false;
                    buf.composition_text.clear();
                }
                let extends = modifiers & super::MOD_SHIFT != 0 && !changing;
                self.press_field(&hit_id, x, y, extends);
                self.sync_focus_snapshot(true);
            } else if self.is_tracked_focusable(&hit_id) {
                self.set_focused_id(Some(hit_id));
                return;
            } else if self.focus.focused_id.is_some() {
                self.set_focused_id(None);
                return;
            }
        } else {
            self.press.target = None;
            // Start single-click drag, double-click word, or triple-click block selection.
            if let Some((pt, owner_pid)) =
                hit_test_selectable_exact(&self.last_selectable_blocks, x, y, self.measurer.as_ref())
            {
                let click_count = self.count_click(x, y);

                if click_count == 2
                    && let Some(blk) = self
                        .last_selectable_blocks
                        .iter()
                        .find(|b| b.key == pt.key && b.owner_plugin_id == owner_pid)
                {
                    let (lo, hi) = word_range_at(&blk.full_text, pt.byte_offset);
                    let mut a = pt.clone();
                    let mut f = pt;
                    a.byte_offset = lo;
                    f.byte_offset = hi;
                    self.clear_virtual_row_cache();
                    self.text_selection = Some(TextSelection {
                        anchor: a,
                        focus: f,
                        owner_plugin_id: owner_pid,
                    });
                    self.selecting_text = false;
                } else if click_count >= 3
                    && let Some(blk) = self
                        .last_selectable_blocks
                        .iter()
                        .find(|b| b.key == pt.key && b.owner_plugin_id == owner_pid)
                {
                    let (lo, hi) = block_range(blk);
                    let mut a = pt.clone();
                    let mut f = pt;
                    a.byte_offset = lo;
                    f.byte_offset = hi;
                    self.clear_virtual_row_cache();
                    self.text_selection = Some(TextSelection {
                        anchor: a,
                        focus: f,
                        owner_plugin_id: owner_pid,
                    });
                    self.selecting_text = false;
                } else {
                    self.clear_virtual_row_cache();
                    self.text_selection = Some(TextSelection {
                        anchor: pt.clone(),
                        focus: pt,
                        owner_plugin_id: owner_pid,
                    });
                    self.selecting_text = true;
                }
                let live_blocks = self.last_selectable_blocks.clone();
                let live_keys = self.last_virtual_row_keys.clone();
                self.update_virtual_row_cache(&live_blocks, &live_keys);
            } else {
                self.clear_selection();
            }
            let focusable_tracked = self
                .topmost_tracked_at(x, y)
                .filter(|n| !n.disabled && n.focusable)
                .map(|n| n.track_id.clone());
            if let Some(tid) = focusable_tracked {
                if let Some(probe) = &self.test_probe {
                    probe.set_press(super::HostPointerTarget::Focusable(tid.clone()));
                }
                self.set_focused_id(Some(tid));
                return;
            } else {
                if let Some(probe) = &self.test_probe {
                    let target = self
                        .active_overlays
                        .iter()
                        .rev()
                        .find(|o| o.kind != OverlayKind::Tooltip && o.rect.contains(x, y))
                        .map(|o| super::HostPointerTarget::Overlay {
                            id: o.overlay_id.clone(),
                            backdrop: o.has_backdrop,
                        })
                        .unwrap_or(super::HostPointerTarget::Nothing);
                    probe.set_press(target);
                }
                if self.focus.focused_id.is_some() {
                    self.set_focused_id(None);
                    return;
                }
            }
        }
        self.sync_focus_chain();
    }

    pub(super) fn on_pointer_up(&mut self, raw_x: f32, raw_y: f32, modifiers: u8) {
        let x = sanitize_signed_px(raw_x);
        let y = sanitize_signed_px(raw_y);
        self.pointer_pos = (x, y);
        self.scrollbar_drag = None;
        self.selecting_text = false;
        self.field_press = None;
        let pressed = self.press.target.take();
        self.sync_press_chain(None);

        if let Some(drag) = self.active_drag.take()
            && drag.started
        {
            if let Some(probe) = &self.test_probe {
                probe.set_press(super::HostPointerTarget::Drag(drag.track_id.clone()));
            }
            self.dispatch_drag_event(&drag, DragPhase::End, x, y, modifiers);
            self.sync_hover(Some((x, y)));
            return;
        }

        self.sync_hover(Some((x, y)));

        match pressed {
            Some(PressedTarget::ForeignLinkDialogBtn(target_btn)) => {
                if self.pending_foreign_link.is_some()
                    && self.topmost_tracked_at(x, y).is_some_and(|t| t.track_id == target_btn)
                {
                    if let Some(probe) = &self.test_probe {
                        probe.set_press(super::HostPointerTarget::ForeignLinkDialog(target_btn.clone()));
                    }
                    if target_btn == FOREIGN_LINK_OPEN_ID {
                        self.confirm_pending_foreign_link();
                    } else {
                        self.pending_foreign_link = None;
                    }
                } else if let Some(probe) = &self.test_probe {
                    probe.set_press(self.probe_pointer_target(x, y));
                }
            }
            Some(PressedTarget::Link {
                track_id: pid_track,
                span_index: pid_span,
            }) => {
                if let Some(link) = self.topmost_link_at(x, y).cloned()
                    && link.track_id == pid_track
                    && link.span_index == pid_span
                {
                    if let Some(probe) = &self.test_probe {
                        probe.set_press(super::HostPointerTarget::Link {
                            track_id: link.track_id.clone(),
                            focus_id: link.focus_id.clone(),
                        });
                    }
                    self.activate_link(&link, modifiers);
                } else if let Some(probe) = &self.test_probe {
                    probe.set_press(self.probe_pointer_target(x, y));
                }
            }
            Some(PressedTarget::HitBox(pressed_id)) => {
                let Some(hit) = self.hit_test_topmost(x, y).cloned() else {
                    if let Some(probe) = &self.test_probe {
                        probe.set_press(self.probe_pointer_target(x, y));
                    }
                    return;
                };
                if pressed_id != hit.id {
                    if let Some(probe) = &self.test_probe {
                        probe.set_press(self.probe_pointer_target(x, y));
                    }
                    return;
                }
                if hit.is_text_input {
                    return;
                }
                if let Some(probe) = &self.test_probe {
                    probe.set_press(super::HostPointerTarget::HitBox(hit.id.clone()));
                }
                if hit.is_copy_target {
                    let _ = self.activate_copy_target(&hit.id);
                }
                if let Some(action) = hit.action {
                    self.dispatch_or_enqueue(hit.owner_plugin_id, action);
                }
            }
            None => {}
        }
    }

    /// `above`: the overlay under the pointer.
    fn find_wheel_target_scroll_id(&self, x: f32, y: f32, above: Option<&String>) -> Option<String> {
        let mut matched: Option<&str> = None;
        for (id, info) in &self.last_list_info {
            if self.scroll_box_overlay.get(id) == above && info.viewport_rect.contains(x, y) {
                matched = Some(id.as_str());
            }
        }
        matched.map(str::to_owned)
    }

    pub(super) fn on_wheel(&mut self, raw_x: f32, raw_y: f32, raw_delta_x: f32, raw_delta_y: f32) {
        let x = sanitize_signed_px(raw_x);
        let y = sanitize_signed_px(raw_y);
        self.last_input_was_keyboard = false;
        for id in self.hover.since.keys() {
            self.dismissed_tooltip_anchors.insert(id.clone());
        }
        let dx = if raw_delta_x.is_finite() { raw_delta_x } else { 0.0 };
        let dy = if raw_delta_y.is_finite() { raw_delta_y } else { 0.0 };
        if dx == 0.0 && dy == 0.0 {
            return;
        }
        if let Some(at) = self.active_overlays.iter().rposition(|ov| ov.has_backdrop)
            && !self.active_overlays.iter().skip(at).any(|ov| ov.rect.contains(x, y))
        {
            return;
        }
        if self.wheel_in_field(x, y, dy) {
            return;
        }
        // deliver wheel to innermost ScrollBox containing (x, y) until its end, then bubble.
        // Only what is in the overlay under the pointer moves, and nothing behind it.
        let above = self
            .active_overlays
            .iter()
            .rev()
            .find(|ov| ov.kind != OverlayKind::Tooltip && ov.rect.contains(x, y))
            .map(|ov| ov.overlay_id.clone());
        let mut candidates: Vec<ScrollBoxLayoutInfo> = self
            .last_scroll_boxes
            .values()
            .filter(|info| self.scroll_box_overlay.get(&info.scroll_id) == above.as_ref())
            .filter(|info| info.viewport_rect.contains(x, y))
            .cloned()
            .collect();
        candidates.sort_by(|a, b| {
            let aa = a.viewport_rect.w * a.viewport_rect.h;
            let bb = b.viewport_rect.w * b.viewport_rect.h;
            aa.total_cmp(&bb)
        });
        for info in candidates {
            let (cur_x, cur_y) = self.scroll_xy.get(&info.scroll_id).copied().unwrap_or((0.0, 0.0));
            let allow_x = matches!(info.axis, ScrollAxis::X | ScrollAxis::Both);
            let allow_y = matches!(info.axis, ScrollAxis::Y | ScrollAxis::Both);
            let next_x = if allow_x {
                (cur_x + dx).clamp(0.0, info.max_scroll_x)
            } else {
                cur_x
            };
            let next_y = if allow_y {
                (cur_y + dy).clamp(0.0, info.max_scroll_y)
            } else {
                cur_y
            };
            if (next_x - cur_x).abs() > 1e-3 || (next_y - cur_y).abs() > 1e-3 {
                self.scroll_xy.insert(info.scroll_id, (next_x, next_y));
                return;
            }
        }
        if dy == 0.0 {
            return;
        }
        let Some(scroll_id) = self.find_wheel_target_scroll_id(x, y, above.as_ref()) else {
            return;
        };
        let Some(info) = self.last_list_info.get(&scroll_id).cloned() else {
            return;
        };
        let Some(scroll) = self.scrolls.get_mut(&scroll_id) else {
            return;
        };
        scroll.pending_jump_to_bottom = false;

        let max_slice = (info.slice_height_px - scroll.last_viewport_h).max(0.0);
        let shown = scroll.sub_row_offset_px.clamp(0.0, max_slice);
        // Who turns back begins at what is seen.
        let owed = scroll.wheeled_to(&info).filter(|w| (*w - shown) * dy > 0.0);
        let next = owed.unwrap_or(shown) + dy;

        if dy < 0.0 {
            scroll.state.stick_to_bottom = false;
        } else {
            let covers_tail = info.first_item_index.saturating_add(info.item_keys.len() as u64) >= info.total_items;
            if info.follows_end && covers_tail && next >= max_slice - 0.5 {
                scroll.state.stick_to_bottom = true;
            }
        }

        scroll.wheel_to(next, &info);
        scroll.state.revision = scroll.state.revision.saturating_add(1);
    }

    pub(super) fn on_resize(&mut self, width: f32, height: f32, scale_factor: f32) -> bool {
        let next_w = sanitize_px(width).round();
        let next_h = sanitize_px(height).round();
        let next_scale = if scale_factor.is_finite() && scale_factor > 0.0 {
            scale_factor.clamp(0.25, 8.0)
        } else {
            self.window_size.scale_factor
        };
        let next = crate::proto::WindowSize {
            width: next_w,
            height: next_h,
            scale_factor: next_scale,
        };
        if next == self.window_size {
            return false;
        }
        self.window_size = next;
        true
    }

    pub(super) fn on_focus_lost(&mut self) {
        self.cancel_active_drag();
        self.selecting_text = false;
        self.field_press = None;
        self.clear_press();
        self.scrollbar_drag = None;
        self.pointer_inside = false;
        let _ = self.sync_hover(None);
        self.dismissed_tooltip_anchors.clear();
        self.clear_composing_on_focused();
        self.sync_focus_chain();
    }

    pub(super) fn on_pointer_cancel(&mut self) {
        self.cancel_active_drag();
        self.selecting_text = false;
        self.field_press = None;
        self.clear_press();
        self.scrollbar_drag = None;
        self.pointer_inside = false;
        let _ = self.sync_hover(None);
    }

    pub(super) fn topmost_drag_at(&self, x: f32, y: f32) -> Option<&DragRect> {
        let covered_until = self.covered_until(x, y);
        let mut best: Option<&DragRect> = None;
        for d in self.last_drags.iter().rev() {
            if d.disabled || d.paint_order < covered_until || !d.rect.contains(x, y) {
                continue;
            }
            if best.is_none_or(|cur| d.paint_order > cur.paint_order) {
                best = Some(d);
            }
        }
        best
    }

    pub(super) fn dispatch_drag_event(&mut self, drag: &ActiveDrag, phase: DragPhase, x: f32, y: f32, modifiers: u8) {
        let ev = DragEvent {
            id: drag.local_id.clone(),
            tag: drag.tag.clone(),
            phase,
            x,
            y,
            start_x: drag.start_x,
            start_y: drag.start_y,
            dx: x - drag.start_x,
            dy: y - drag.start_y,
            modifiers,
        };
        let action = drag.target.with_payload(ev.to_bytes());
        let fold = match phase {
            DragPhase::Move => Fold::Newest(format!("drag {}", drag.track_id)),
            _ => Fold::Never,
        };
        self.dispatch_folding(None, action, Carries::Drag, fold);
    }

    pub(super) fn cancel_active_drag(&mut self) {
        if let Some(drag) = self.active_drag.take()
            && drag.started
        {
            self.dispatch_drag_event(&drag, DragPhase::Cancel, drag.last_x, drag.last_y, drag.modifiers);
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn finalize_tracked_nodes(
        &mut self,
        metas: &[TrackedNodeMeta],
        drag_metas: &[DragMeta],
        selectable_metas: &[SelectableMeta],
        link_metas: &[LinkMeta],
        text_runs: &[TextRun],
        subtree_text_runs: &BTreeMap<String, Vec<usize>>,
        dl: &mut DisplayList,
    ) -> BTreeMap<String, (Rect, u32)> {
        let vp_rect = Rect::new(0.0, 0.0, dl.width, dl.height);
        let mut sem_geo: BTreeMap<String, (Rect, u32)> = BTreeMap::new();
        for sem in &dl.semantics {
            sem_geo.insert(sem.id.clone(), (sem.rect, sem.paint_order));
        }
        let mut meta_by_id: BTreeMap<&str, &TrackedNodeMeta> = BTreeMap::new();
        for m in metas {
            meta_by_id.insert(m.track_id.as_str(), m);
        }

        // Compute clip-intersected rect for every tracked node.
        let mut tracked: Vec<TrackedNodeRect> = Vec::with_capacity(metas.len());
        let mut explicit_a11y_ids: BTreeSet<String> = BTreeSet::new();
        for m in metas {
            if !m.is_synthetic || m.role_override.is_some() || m.name_override.is_some() {
                explicit_a11y_ids.insert(m.track_id.clone());
            }
            let Some(&(raw_rect, paint_order)) = sem_geo.get(&m.track_id) else {
                continue;
            };
            let mut clipped = raw_rect.intersect(vp_rect);
            let mut cur_parent = m.parent_track_id.as_deref();
            let mut steps = 0_usize;
            while let Some(pid) = cur_parent {
                if steps >= 128 {
                    break;
                }
                steps = steps.saturating_add(1);
                if let Some(pm) = meta_by_id.get(pid) {
                    if let Some(vl_id) = pm.virtual_list_id.as_deref()
                        && let Some(vl_info) = self.last_list_info.get(vl_id)
                    {
                        clipped = clipped.intersect(vl_info.viewport_rect);
                    } else if pm.has_clip
                        && let Some(&(prect, _)) = sem_geo.get(pid)
                    {
                        clipped = clipped.intersect(prect);
                    }
                    cur_parent = pm.parent_track_id.as_deref();
                } else {
                    break;
                }
            }
            if clipped.is_empty() {
                continue;
            }
            tracked.push(TrackedNodeRect {
                context: m.context.clone(),
                middle: m.middle.clone(),
                track_id: m.track_id.clone(),
                parent_track_id: m.parent_track_id.clone(),
                disabled: m.disabled,
                focusable: m.focusable,
                cursor: m.cursor,
                rect: clipped,
                paint_order,
            });
        }
        self.last_tracked_nodes = tracked;

        // Resolve post-layout drag handles against the clipped tracked geometry.
        let places = if drag_metas.is_empty() {
            &[][..]
        } else {
            &self.last_tracked_nodes[..]
        };
        let places: HashMap<&str, &TrackedNodeRect> = places.iter().map(|n| (n.track_id.as_str(), n)).collect();
        let mut resolved_drags = Vec::with_capacity(drag_metas.len());
        for dm in drag_metas {
            if let Some(tr) = places.get(dm.track_id.as_str()) {
                resolved_drags.push(DragRect {
                    track_id: dm.track_id.clone(),
                    local_id: dm.local_id.clone(),
                    tag: dm.tag.clone(),
                    target: dm.target.clone(),
                    threshold_px: dm.threshold_px,
                    cursor: dm.cursor,
                    disabled: dm.disabled || tr.disabled,
                    rect: tr.rect,
                    paint_order: tr.paint_order,
                });
            }
        }
        self.last_drags = resolved_drags;

        // Resolve selectable text blocks (including unlaid-out VirtualList rows) and
        // update the bounded item-keyed virtual_row_cache only while a selection is active.
        let mut row_item_keys: BTreeMap<(String, u64), Option<String>> = BTreeMap::new();
        for sm in selectable_metas {
            if let SelectableOrderKey::VirtualRow {
                scroll_id, row_index, ..
            } = &sm.key
            {
                row_item_keys
                    .entry((scroll_id.clone(), *row_index))
                    .or_insert_with(|| sm.row_item_key.clone());
            }
        }
        let blocks = self.build_selectable_blocks(selectable_metas, text_runs, subtree_text_runs);
        self.update_virtual_row_cache(&blocks, &row_item_keys);
        self.last_virtual_row_keys = row_item_keys;
        self.last_selectable_blocks = blocks;

        // Resolve per-span clickable link rects & emit ARIA role="link" semantics.
        self.last_links = self.build_link_rects(link_metas, text_runs, subtree_text_runs, &mut dl.semantics);

        // Patch accessibility role/name overrides and strip internal synthetic semantics entries.
        for sem in &mut dl.semantics {
            if let Some(meta) = meta_by_id.get(sem.id.as_str()) {
                if let Some(role) = &meta.role_override {
                    sem.role = role.clone();
                }
                if let Some(name) = &meta.name_override {
                    sem.label = name.clone();
                }
            }
        }
        dl.semantics
            .retain(|sem| !is_synthetic_id(&sem.id) || explicit_a11y_ids.contains(&sem.id) || sem.role == "link");

        // Resolve cursor shape for this frame from pointer position + active tracked/hit nodes.
        dl.cursor = self.resolve_cursor(dl);
        sem_geo
    }

    pub(super) fn resolve_cursor(&self, dl: &DisplayList) -> CursorShape {
        // Lock drag cursor shape throughout an active drag, even outside the window.
        if let Some(drag) = &self.active_drag
            && drag.started
        {
            return drag.cursor.unwrap_or(CursorShape::Grabbing);
        }
        if self.selecting_text {
            return CursorShape::Text;
        }
        if !self.pointer_inside {
            return CursorShape::Default;
        }
        let (x, y) = self.pointer_pos;
        if self.topmost_link_at(x, y).is_some() {
            return CursorShape::Pointer;
        }
        if let Some(top) = self.topmost_tracked_at(x, y) {
            let mut cur_id = Some(top.track_id.as_str());
            let mut steps = 0_usize;
            while let Some(id) = cur_id {
                if steps >= 128 {
                    break;
                }
                steps = steps.saturating_add(1);
                if let Some(node) = self.tracked_by_id(id) {
                    if let Some(cur) = node.cursor {
                        return cur;
                    }
                    if node.disabled {
                        return CursorShape::NotAllowed;
                    }
                    cur_id = node.parent_track_id.as_deref();
                } else {
                    break;
                }
            }
        }
        let mut best_hb: Option<&HitBox> = None;
        for hb in dl.hit_boxes.iter().rev() {
            if !hb.rect.contains(x, y) {
                continue;
            }
            if best_hb.is_none_or(|cur| hb.paint_order > cur.paint_order) {
                best_hb = Some(hb);
            }
        }
        if let Some(hb) = best_hb {
            if hb.disabled {
                return CursorShape::NotAllowed;
            }
            if hb.is_text_input {
                return CursorShape::Text;
            }
            if hb.action.is_some() || hb.is_copy_target {
                return CursorShape::Pointer;
            }
        }
        CursorShape::Default
    }

    pub(super) fn update_scroll_states_from_metrics(&mut self, metrics: &[ScrollMetrics]) {
        for metric in metrics {
            let (Some(scroll), Some(info)) = (
                self.scrolls.get_mut(&metric.scroll_id),
                self.last_list_info.get(&metric.scroll_id),
            ) else {
                continue;
            };
            scroll.last_slice_h = info.slice_height_px;
            scroll.last_viewport_h = metric.viewport_height;
            scroll.state.visible_rows_hint = metric.visible_rows_hint;
            scroll.state.total_items = info.total_items;

            let max_slice = (info.slice_height_px - metric.viewport_height).max(0.0);
            scroll.sub_row_offset_px = scroll.sub_row_offset_px.clamp(0.0, max_slice);
            if !scroll.seeking_outside_slice {
                update_scroll_anchor_from_offset(scroll, info);
            }
        }
    }
}
