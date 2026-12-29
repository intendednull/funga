//! Floating overlay measurement, placement, painting, focus trapping/restoration, and keyboard
//! navigation (menus, dialogs, popovers, hover cards, tooltips).

use crate::color::Color;
use crate::layout::{LayoutExtras, LayoutInput, TextInputCaret, TextRun, layout_with_extras};
use crate::motion::TransitionProperty;
use crate::overlay::{
    OVERLAY_EDGE_PADDING_PX, OverlayKind, OverlayPlacementInput, OverlaySide, next_menu_item_index,
    place_in_the_middle, place_overlay,
};
use crate::proto::{
    ActionTarget, Align, ContainerStyle, DecodeStats, DisplayList, DrawCmd, HitBox, Justify, OverlaySpec, Rect,
    SemanticBox, ViewNode,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use super::lower::{LowerEnv, is_synthetic_id, lower_node_recursive};
use super::motion_glue::{ActiveTransition, PendingDeadline, TransitionVal};
use super::place::{Place, PlacedIds, Siblings};
use super::pointer::{DragMeta, DragRect, TrackedNodeMeta, TrackedNodeRect};
use super::text_input::collect_focus_order;
use super::{
    FOREIGN_LINK_DIALOG_ID, FOREIGN_LINK_OPEN_ID, MOD_ALT, MOD_CTRL, MOD_META, MOD_SHIFT, MycenaHost, OVERLAY_PROBE_ID,
    PLUGIN_SLOT_HEADER_INSET_PX,
};

/// What covers the window behind an overlay goes by the overlay's id and this.
pub(super) const BACKDROP_ID_SUFFIX: &str = ":backdrop";

/// Overlay discovered during lowering, queued for post-layout placement above everything.
#[derive(Debug, Clone)]
pub(super) struct PendingOverlay {
    pub(super) overlay_id: String,
    pub(super) is_synthetic_id: bool,
    pub(super) owner_plugin_id: Option<String>,
    pub(super) owner_slot_track_id: Option<String>,
    pub(super) anchor_track_id: String,
    pub(super) parent_overlay_id: Option<String>,
    pub(super) nesting_depth: usize,
    /// Where it was declared, for the elements in it.
    pub(super) place: Place,
    /// The component that declared it.
    pub(super) scope: Option<String>,
    pub(super) spec: OverlaySpec,
    pub(super) content: ViewNode,
}

/// Live geometry and keyboard/focus metadata for an open overlay in bottom-to-top stack order.
#[derive(Debug, Clone)]
pub(super) struct ActiveOverlayInfo {
    pub(super) overlay_id: String,
    pub(super) nesting_depth: usize,
    pub(super) rect: Rect,
    /// All that is in it is painted from here on, and all that lies under it before.
    pub(super) from_order: u32,
    pub(super) side_used: OverlaySide,
    pub(super) kind: OverlayKind,
    pub(super) trap_focus: bool,
    /// Covers the window behind it.
    pub(super) has_backdrop: bool,
    pub(super) on_dismiss: Option<ActionTarget>,
    pub(super) anchor_track_id: String,
    pub(super) focusable_ids: Vec<String>,
    pub(super) submenu_trigger_ids: BTreeSet<String>,
}

fn translate_draw_cmd(cmd: DrawCmd, dx: f32, dy: f32) -> DrawCmd {
    match cmd {
        DrawCmd::Rect { x, y, w, h, fill } => DrawCmd::Rect {
            x: x + dx,
            y: y + dy,
            w,
            h,
            fill,
        },
        DrawCmd::RoundedRect {
            x,
            y,
            w,
            h,
            radius,
            fill,
            border_width,
            border_color,
        } => DrawCmd::RoundedRect {
            x: x + dx,
            y: y + dy,
            w,
            h,
            radius,
            fill,
            border_width,
            border_color,
        },
        DrawCmd::Line {
            x1,
            y1,
            x2,
            y2,
            width,
            color,
        } => DrawCmd::Line {
            x1: x1 + dx,
            y1: y1 + dy,
            x2: x2 + dx,
            y2: y2 + dy,
            width,
            color,
        },
        DrawCmd::Circle {
            cx,
            cy,
            r,
            fill,
            border_width,
            border_color,
        } => DrawCmd::Circle {
            cx: cx + dx,
            cy: cy + dy,
            r,
            fill,
            border_width,
            border_color,
        },
        DrawCmd::StyledLine {
            x1,
            y1,
            x2,
            y2,
            width,
            color,
            style,
        } => DrawCmd::StyledLine {
            x1: x1 + dx,
            y1: y1 + dy,
            x2: x2 + dx,
            y2: y2 + dy,
            width,
            color,
            style,
        },
        DrawCmd::Icon {
            x,
            y,
            size,
            shape,
            stroke_width,
            rotate_deg,
            color,
        } => DrawCmd::Icon {
            x: x + dx,
            y: y + dy,
            size,
            shape,
            stroke_width,
            rotate_deg,
            color,
        },
        DrawCmd::Image {
            x,
            y,
            w,
            h,
            image_id,
            fit,
            radius,
        } => DrawCmd::Image {
            x: x + dx,
            y: y + dy,
            w,
            h,
            image_id,
            fit,
            radius,
        },
        DrawCmd::BorderSides {
            x,
            y,
            w,
            h,
            radius,
            top,
            right,
            bottom,
            left,
        } => DrawCmd::BorderSides {
            x: x + dx,
            y: y + dy,
            w,
            h,
            radius,
            top,
            right,
            bottom,
            left,
        },
        DrawCmd::Outline {
            x,
            y,
            w,
            h,
            radius,
            outline,
        } => DrawCmd::Outline {
            x: x + dx,
            y: y + dy,
            w,
            h,
            radius,
            outline,
        },
        DrawCmd::BoxShadow {
            x,
            y,
            w,
            h,
            radius,
            shadow,
        } => DrawCmd::BoxShadow {
            x: x + dx,
            y: y + dy,
            w,
            h,
            radius,
            shadow,
        },
        DrawCmd::LinearGradient {
            x,
            y,
            w,
            h,
            radius,
            gradient,
        } => DrawCmd::LinearGradient {
            x: x + dx,
            y: y + dy,
            w,
            h,
            radius,
            gradient,
        },
        DrawCmd::PushEdgeFade { x, y, w, h, fade } => DrawCmd::PushEdgeFade {
            x: x + dx,
            y: y + dy,
            w,
            h,
            fade,
        },
        DrawCmd::PopEdgeFade => DrawCmd::PopEdgeFade,
        DrawCmd::PushOpacity { alpha } => DrawCmd::PushOpacity { alpha },
        DrawCmd::PopOpacity => DrawCmd::PopOpacity,
        DrawCmd::Text {
            x,
            y,
            baseline_y,
            size,
            weight,
            family,
            color,
            text,
            italic,
            synthesize_italic,
            font_stack,
            letter_spacing,
            tabular_nums,
            underline,
            strikethrough,
            gradient,
        } => DrawCmd::Text {
            x: x + dx,
            y: y + dy,
            baseline_y: baseline_y + dy,
            size,
            weight,
            family,
            color,
            text,
            italic,
            synthesize_italic,
            font_stack,
            letter_spacing,
            tabular_nums,
            underline,
            strikethrough,
            gradient: gradient.map(|mut g| {
                g.x0 += dx;
                g.x1 += dx;
                g
            }),
        },
        DrawCmd::PushClip { x, y, w, h } => DrawCmd::PushClip {
            x: x + dx,
            y: y + dy,
            w,
            h,
        },
        DrawCmd::PopClip => DrawCmd::PopClip,
    }
}

fn translate_rect(r: Rect, dx: f32, dy: f32) -> Rect {
    Rect::new(r.x + dx, r.y + dy, r.w, r.h)
}

impl MycenaHost {
    fn measure_intrinsic_node(
        &self,
        node: &ViewNode,
        avail_w: f32,
        avail_h: f32,
        child_nodes: &BTreeMap<String, ViewNode>,
        shared_child_nodes: &BTreeMap<String, Arc<ViewNode>>,
        offsets: &BTreeMap<String, f32>,
    ) -> (f32, f32) {
        let probe = ViewNode::Row {
            style: Default::default(),
            gap: 0.0,
            align: Align::Start,
            justify: Justify::Start,
            wrap: false,
            children: vec![ViewNode::Column {
                style: Default::default(),
                gap: 0.0,
                align: Align::Start,
                justify: Justify::Start,
                children: vec![ViewNode::Box {
                    style: ContainerStyle {
                        id: Some(OVERLAY_PROBE_ID.to_owned()),
                        ..Default::default()
                    },
                    child: Some(Box::new(node.clone())),
                }],
            }],
        };
        let extras = LayoutExtras {
            host_icons: Some(&self.host_icons),
            image_sizes: Some(&self.image_sizes),
            scroll_xy: Some(&self.scroll_xy),
            field_scrolls: Some(&self.field_scrolls),
            shared_child_views: Some(shared_child_nodes),
            theme: Some(&self.theme),
            breakpoints: Some(self.breakpoints),
            embedded_chrome: Some(&self.embedded_chrome),
            ..LayoutExtras::default()
        };
        let out = layout_with_extras(
            &LayoutInput {
                root: &probe,
                viewport_w: avail_w.max(1.0),
                viewport_h: avail_h.max(1.0),
                scale_factor: self.window_size.scale_factor,
                bg: Color::TRANSPARENT,
                frame_seq: 0,
                last_input_seq: 0,
                last_input_ts_ns: 0,
                hovered_id: None,
                focused_id: None,
                caret: None,
                scroll_offsets: offsets,
                child_views: child_nodes,
                measurer: self.measurer.as_ref(),
                untrusted_bounds: self.untrusted_bounds,
            },
            &extras,
        );
        if let Some(sem) = out.display_list.semantics.iter().find(|s| s.id == OVERLAY_PROBE_ID) {
            (sem.rect.w.max(1.0), sem.rect.h.max(1.0))
        } else {
            (avail_w.min(200.0), avail_h.min(100.0))
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn layout_and_append_overlays(
        &mut self,
        initial_overlays: Vec<PendingOverlay>,
        sem_geo: &mut BTreeMap<String, (Rect, u32)>,
        child_nodes: &BTreeMap<String, ViewNode>,
        shared_child_nodes: &BTreeMap<String, Arc<ViewNode>>,
        offsets: &BTreeMap<String, f32>,
        caret: Option<&TextInputCaret>,
        now_ms: u64,
        next_tr_targets: &mut BTreeMap<(String, TransitionProperty), TransitionVal>,
        next_tr_active: &mut BTreeMap<(String, TransitionProperty), ActiveTransition>,
        pending_deadlines: &mut Vec<PendingDeadline>,
        declared_drags: &mut Vec<DragMeta>,
        copy_targets: &mut BTreeMap<String, String>,
        plugin_decode_stats: &mut Vec<(String, DecodeStats)>,
        dl: &mut DisplayList,
    ) -> Vec<ActiveOverlayInfo> {
        if initial_overlays.is_empty() {
            return Vec::new();
        }
        // Paint any plugin-owned tooltips before all host-owned overlays so nothing
        // belonging to a plugin's view ever paints above a host overlay.
        let (plugin_overlays, host_overlays): (Vec<PendingOverlay>, Vec<PendingOverlay>) = initial_overlays
            .into_iter()
            .partition(|ov| ov.owner_plugin_id.is_some());
        let mut queue: VecDeque<PendingOverlay> = plugin_overlays.into_iter().chain(host_overlays).collect();
        let mut active: Vec<ActiveOverlayInfo> = Vec::new();
        let mut next_paint_order = dl
            .semantics
            .iter()
            .map(|s| s.paint_order)
            .chain(dl.hit_boxes.iter().map(|h| h.paint_order))
            .max()
            .unwrap_or(0)
            .saturating_add(16);

        let window_rect = Rect::new(0.0, 0.0, self.window_size.width, self.window_size.height);
        let max_avail_w = (self.window_size.width - 2.0 * OVERLAY_EDGE_PADDING_PX).max(1.0);
        let max_avail_h = (self.window_size.height - 2.0 * OVERLAY_EDGE_PADDING_PX).max(1.0);
        let mut guard = 0_usize;

        // Messages come last, after whatever opens within the others.
        let is_message = |o: &PendingOverlay| o.spec.kind == OverlayKind::Toast && o.owner_plugin_id.is_none();
        while let Some(pend) = queue
            .iter()
            .position(|o| !is_message(o))
            .or(Some(0))
            .and_then(|i| queue.remove(i))
        {
            if guard >= 32 {
                break;
            }
            guard = guard.saturating_add(1);

            let anchor_rect = if pend.spec.backdrop.is_some() {
                window_rect
            } else if pend.spec.on_context.is_some()
                && let Some((_, (x, y))) = self.context_at.as_ref().filter(|(id, _)| *id == pend.anchor_track_id)
            {
                Rect::new(*x, *y, 0.0, 0.0)
            } else if let Some(caret_inp_id) = pend.spec.anchor_to_caret.as_deref()
                && let Some(fir) = dl.focused_input_rect.as_ref()
                && fir.id == caret_inp_id
            {
                fir.caret_rect
            } else if let Some(caret_inp_id) = pend.spec.anchor_to_caret.as_deref()
                && self.focus.focused_id.as_deref() == Some(caret_inp_id)
                && let Some(crect) = self.focus.caret_rect
            {
                crect
            } else if let Some(&(rect, _)) = sem_geo.get(&pend.anchor_track_id) {
                rect
            } else {
                continue;
            };

            let mut sub_env = LowerEnv {
                host: self,
                now_ms,
                tracked_metas: Vec::new(),
                drag_metas: Vec::new(),
                selectable_metas: Vec::new(),
                link_metas: Vec::new(),
                next_transition_targets: BTreeMap::new(),
                next_active_transitions: BTreeMap::new(),
                in_selectable: false,
                next_select_order: 100_000_usize.saturating_add(guard.saturating_mul(1_000)),
                current_vlist: None,
                pending_deadlines: Vec::new(),
                pending_overlays: Vec::new(),
                submenu_anchors: BTreeSet::new(),
                current_overlay_id: Some(pend.overlay_id.clone()),
                current_overlay_depth: pend.nesting_depth,
                current_plugin_slot_id: pend.owner_slot_track_id.clone(),
                current_scope: pend.scope,
                raw_children: BTreeMap::new(),
                lowered_children: BTreeMap::new(),
                shared_lowered_children: BTreeMap::new(),
                child_view_hashes: BTreeMap::new(),
                hash_scratch: Vec::new(),
                visiting_frags: BTreeSet::new(),
                plugin_decode_stats: Vec::new(),
                pre_decoded_plugins: BTreeMap::new(),
                scroll_state_checks: Vec::new(),
                copy_targets: BTreeMap::new(),
                placed_ids: PlacedIds::default(),
                placed_overlay_ids: PlacedIds::default(),
            };
            let place = Siblings::default().place(pend.place.overlay(), &pend.content, &mut sub_env.placed_ids);
            let lowered_content = lower_node_recursive(pend.content, place, None, None, &[], &mut sub_env, 0);
            let LowerEnv {
                host: _,
                now_ms: _,
                tracked_metas: sub_tracked_metas,
                drag_metas: sub_drag_metas,
                selectable_metas: sub_selectable_metas,
                link_metas: sub_link_metas,
                next_transition_targets: sub_next_tr_targets,
                next_active_transitions: sub_next_tr_active,
                in_selectable: _,
                next_select_order: _,
                current_vlist: _,
                pending_deadlines: sub_pending_deadlines,
                pending_overlays: sub_pending_overlays,
                submenu_anchors: sub_submenu_anchors,
                current_overlay_id: _,
                current_overlay_depth: _,
                current_plugin_slot_id: _,
                current_scope: _,
                raw_children: _,
                lowered_children: _,
                shared_lowered_children: _,
                child_view_hashes: _,
                hash_scratch: _,
                visiting_frags: _,
                plugin_decode_stats: sub_plugin_decode_stats,
                pre_decoded_plugins: sub_pre_decoded_plugins,
                scroll_state_checks: _,
                copy_targets: sub_copy_targets,
                placed_ids: _,
                placed_overlay_ids: _,
            } = sub_env;
            next_tr_targets.extend(sub_next_tr_targets);
            next_tr_active.extend(sub_next_tr_active);
            pending_deadlines.extend(sub_pending_deadlines);
            declared_drags.extend(sub_drag_metas.iter().cloned());
            let sub_copy_target_ids: BTreeSet<String> = sub_copy_targets.keys().cloned().collect();
            copy_targets.extend(sub_copy_targets);
            plugin_decode_stats.extend(sub_plugin_decode_stats);

            // Plugin-owned tooltips stay strictly inside their PluginSlot body cut by every
            // ancestor clip (viewport, ScrollBox, clipped containers). If no visible clipped slot
            // rectangle exists, emit no tooltip — never fall back to the window.
            let (bounds_rect, edge_pad) = if pend.owner_plugin_id.is_some() {
                let Some(slot_id) = pend.owner_slot_track_id.as_deref() else {
                    continue;
                };
                let Some(visible_slot_rect) = self.tracked_by_id(slot_id).map(|t| t.rect) else {
                    continue;
                };
                let Some(&(raw_slot_rect, _)) = sem_geo.get(slot_id) else {
                    continue;
                };
                let body_top = raw_slot_rect.y + PLUGIN_SLOT_HEADER_INSET_PX;
                let body_h = (raw_slot_rect.bottom() - body_top - 1.0).max(0.0);
                let body_w = (raw_slot_rect.w - 2.0).max(0.0);
                let unclipped_body = Rect::new(raw_slot_rect.x + 1.0, body_top, body_w, body_h);
                let clipped_body = unclipped_body.intersect(visible_slot_rect);
                if clipped_body.is_empty() {
                    continue;
                }
                let pad = 2.0_f32.min(clipped_body.w * 0.25).min(clipped_body.h * 0.25);
                (clipped_body, pad)
            } else {
                (window_rect, OVERLAY_EDGE_PADDING_PX)
            };
            let avail_w = (bounds_rect.w - 2.0 * edge_pad).max(1.0).min(max_avail_w);
            let avail_h = (bounds_rect.h - 2.0 * edge_pad).max(1.0).min(max_avail_h);

            let (cw, ch) = self.measure_intrinsic_node(
                &lowered_content,
                avail_w,
                avail_h,
                child_nodes,
                shared_child_nodes,
                offsets,
            );
            let mut placed = place_overlay(
                OverlayPlacementInput::new(
                    anchor_rect,
                    (cw, ch),
                    bounds_rect,
                    pend.spec.side,
                    pend.spec.align,
                    pend.spec.offset,
                )
                .with_edge_padding(edge_pad)
                .with_flip_horizontal(pend.spec.flip_horizontal)
                .with_align_side_axis(pend.spec.kind == OverlayKind::Tooltip),
            );
            if pend.spec.backdrop.is_some() {
                placed.rect = place_in_the_middle((cw, ch), window_rect, edge_pad);
                if pend.spec.side == OverlaySide::Top {
                    placed.rect.y = (window_rect.y + pend.spec.offset)
                        .min(window_rect.y + window_rect.h - placed.rect.h)
                        .max(window_rect.y);
                }
            }
            if pend.owner_plugin_id.is_some() {
                placed.rect = placed.rect.intersect(bounds_rect);
            }
            if placed.rect.is_empty() {
                continue;
            }

            let lay_out = |host: &Self, offsets: &BTreeMap<String, f32>| {
                let extras = LayoutExtras {
                    host_icons: Some(&host.host_icons),
                    image_sizes: Some(&host.image_sizes),
                    scroll_xy: Some(&host.scroll_xy),
                    field_scrolls: Some(&host.field_scrolls),
                    pre_decoded_plugins: Some(&sub_pre_decoded_plugins),
                    shared_child_views: Some(shared_child_nodes),
                    copy_target_ids: Some(&sub_copy_target_ids),
                    theme: Some(&host.theme),
                    breakpoints: Some(host.breakpoints),
                    embedded_chrome: Some(&host.embedded_chrome),
                    ..LayoutExtras::default()
                };
                layout_with_extras(
                    &LayoutInput {
                        root: &lowered_content,
                        viewport_w: placed.rect.w,
                        viewport_h: placed.rect.h,
                        scale_factor: host.window_size.scale_factor,
                        bg: Color::TRANSPARENT,
                        frame_seq: host.frame_seq,
                        last_input_seq: host.input_seq,
                        last_input_ts_ns: host.input_ts_ns,
                        hovered_id: host.hover.hit_id.as_deref(),
                        focused_id: host.focus.focused_id.as_deref(),
                        caret,
                        scroll_offsets: offsets,
                        child_views: child_nodes,
                        measurer: host.measurer.as_ref(),
                        untrusted_bounds: host.untrusted_bounds,
                    },
                    &extras,
                )
            };
            let mut ov_out = lay_out(self, offsets);
            if !ov_out.virtual_lists.is_empty() {
                let mut own = offsets.clone();
                if self.place_lists(&ov_out.display_list.scroll_metrics, &ov_out.virtual_lists, &mut own) {
                    ov_out = lay_out(self, &own);
                }
            }

            let dx = placed.rect.x;
            let dy = placed.rect.y;
            let base_order = next_paint_order;
            let mut max_order_seen = base_order;

            for mut field in ov_out.fields {
                field.inner = translate_rect(field.inner, dx, dy);
                self.fields.push(field);
            }
            // The scroll boxes in it, in the window's coordinates.
            for (id, mut info) in ov_out.scroll_boxes {
                info.viewport_rect = translate_rect(info.viewport_rect, dx, dy).intersect(placed.rect);
                if let Some(pos) = self.scroll_xy.get_mut(&id) {
                    pos.0 = pos.0.clamp(0.0, info.max_scroll_x);
                    pos.1 = pos.1.clamp(0.0, info.max_scroll_y);
                }
                self.scroll_box_overlay.insert(id.clone(), pend.overlay_id.clone());
                self.last_scroll_boxes.insert(id, info);
            }

            // And the long lists.
            for mut metric in ov_out.display_list.scroll_metrics {
                let Some(mut info) = ov_out.virtual_lists.remove(&metric.scroll_id) else {
                    continue;
                };
                let place = |r: Rect| translate_rect(r, dx, dy);
                info.viewport_rect = place(info.viewport_rect).intersect(placed.rect);
                metric.thumb_rect = metric.thumb_rect.map(place);
                metric.viewport_rect = metric.viewport_rect.map(place);
                self.scroll_box_overlay
                    .insert(metric.scroll_id.clone(), pend.overlay_id.clone());
                self.last_list_info.insert(metric.scroll_id.clone(), info);
                dl.scroll_metrics.push(metric);
            }

            // Emit root overlay SemanticBox with proper ARIA role & name.
            let ov_role = pend
                .spec
                .role
                .clone()
                .unwrap_or_else(|| pend.spec.kind.default_role().to_owned());
            let ov_label = pend.spec.accessible_name.clone().unwrap_or_default();
            if !pend.is_synthetic_id
                || !ov_label.is_empty()
                || pend.spec.role.is_some()
                || pend.spec.kind != OverlayKind::Popover
            {
                dl.semantics.push(SemanticBox {
                    id: pend.overlay_id.clone(),
                    role: ov_role,
                    rect: placed.rect,
                    label: ov_label,
                    paint_order: base_order,
                    disabled: false,
                    owner_plugin_id: pend.owner_plugin_id.clone(),
                });
            }
            sem_geo.insert(pend.overlay_id.clone(), (placed.rect, base_order));

            let mut meta_by_id: BTreeMap<&str, &TrackedNodeMeta> = BTreeMap::new();
            let mut explicit_a11y: BTreeSet<String> = BTreeSet::new();
            for m in &sub_tracked_metas {
                meta_by_id.insert(m.track_id.as_str(), m);
                if m.role_override.is_some() || m.name_override.is_some() {
                    explicit_a11y.insert(m.track_id.clone());
                }
            }

            let mut ov_sem_geo: BTreeMap<String, (Rect, u32)> = BTreeMap::new();
            for mut sem in ov_out.display_list.semantics {
                sem.rect = translate_rect(sem.rect, dx, dy);
                sem.paint_order = base_order.saturating_add(1).saturating_add(sem.paint_order);
                max_order_seen = max_order_seen.max(sem.paint_order);
                sem_geo.insert(sem.id.clone(), (sem.rect, sem.paint_order));
                ov_sem_geo.insert(sem.id.clone(), (sem.rect, sem.paint_order));
                if let Some(meta) = meta_by_id.get(sem.id.as_str()) {
                    if let Some(r) = &meta.role_override {
                        sem.role = r.clone();
                    }
                    if let Some(n) = &meta.name_override {
                        sem.label = n.clone();
                    }
                }
                if !is_synthetic_id(&sem.id) || explicit_a11y.contains(&sem.id) {
                    dl.semantics.push(sem);
                }
            }

            // Nothing behind a backdrop is under the pointer any more.
            if pend.spec.backdrop.is_some() {
                let id = format!("{}{BACKDROP_ID_SUFFIX}", pend.overlay_id);
                dl.hit_boxes.push(HitBox {
                    id: id.clone(),
                    rect: window_rect,
                    paint_order: base_order,
                    action: None,
                    disabled: false,
                    owner_plugin_id: None,
                    is_text_input: false,
                    is_copy_target: false,
                });
                self.last_tracked_nodes.push(TrackedNodeRect {
                    context: None,
                    middle: None,
                    track_id: id,
                    parent_track_id: None,
                    disabled: false,
                    focusable: false,
                    cursor: None,
                    rect: window_rect,
                    paint_order: base_order,
                });
            }

            // Append overlay hit_boxes and tracked nodes, then compute reading-order focusables
            // with the same shared `collect_focus_order` helper used for the main view.
            let ov_hit_boxes_start = dl.hit_boxes.len();
            for mut hb in ov_out.display_list.hit_boxes {
                hb.rect = translate_rect(hb.rect, dx, dy).intersect(placed.rect);
                if hb.rect.is_empty() {
                    continue;
                }
                hb.paint_order = base_order.saturating_add(1).saturating_add(hb.paint_order);
                max_order_seen = max_order_seen.max(hb.paint_order);
                dl.hit_boxes.push(hb);
            }

            // Append tracked nodes for overlay so hover/group/cursor/motion work inside overlays too.
            let ov_tracked_start = self.last_tracked_nodes.len();
            self.last_tracked_nodes.push(TrackedNodeRect {
                context: None,
                middle: None,
                track_id: pend.overlay_id.clone(),
                parent_track_id: pend.parent_overlay_id.clone(),
                disabled: false,
                focusable: false,
                cursor: None,
                rect: placed.rect,
                paint_order: base_order,
            });
            for m in &sub_tracked_metas {
                if let Some(&(raw_rect, po)) = ov_sem_geo.get(&m.track_id) {
                    let clipped = raw_rect.intersect(placed.rect);
                    if !clipped.is_empty() {
                        self.last_tracked_nodes.push(TrackedNodeRect {
                            context: m.context.clone(),
                            middle: m.middle.clone(),
                            track_id: m.track_id.clone(),
                            parent_track_id: m.parent_track_id.clone().or_else(|| Some(pend.overlay_id.clone())),
                            disabled: m.disabled,
                            focusable: m.focusable,
                            cursor: m.cursor,
                            rect: clipped,
                            paint_order: po,
                        });
                    }
                }
            }

            self.last_tracked_metas
                .extend(sub_tracked_metas.iter().cloned().map(|mut m| {
                    m.parent_track_id.get_or_insert_with(|| pend.overlay_id.clone());
                    m
                }));

            for dm in &sub_drag_metas {
                if let Some(&(raw_rect, po)) = ov_sem_geo.get(&dm.track_id) {
                    let clipped = raw_rect.intersect(placed.rect);
                    if !clipped.is_empty() {
                        self.last_drags.push(DragRect {
                            track_id: dm.track_id.clone(),
                            local_id: dm.local_id.clone(),
                            tag: dm.tag.clone(),
                            target: dm.target.clone(),
                            threshold_px: dm.threshold_px,
                            cursor: dm.cursor,
                            disabled: dm.disabled,
                            rect: clipped,
                            paint_order: po,
                        });
                    }
                }
            }

            // Translate overlay text runs & cmds to window space, then apply this overlay's own
            // selection highlights, link underlines, and motion loops strictly inside its clip.
            let mut ov_text_runs: Vec<TextRun> = ov_out
                .text_runs
                .into_iter()
                .map(|mut run| {
                    run.rect = translate_rect(run.rect, dx, dy);
                    run.baseline_y += dy;
                    run
                })
                .collect();
            let mut ov_cmd_ranges = ov_out.subtree_cmd_ranges;
            let mut ov_cmds: Vec<DrawCmd> = ov_out
                .display_list
                .cmds
                .into_iter()
                .map(|cmd| translate_draw_cmd(cmd, dx, dy))
                .collect();

            let ov_blocks = if sub_selectable_metas.is_empty() {
                Vec::new()
            } else {
                self.build_selectable_blocks(&sub_selectable_metas, &ov_text_runs, &ov_out.subtree_text_runs)
            };
            let ov_links = if sub_link_metas.is_empty() {
                Vec::new()
            } else {
                self.build_link_rects(
                    &sub_link_metas,
                    &ov_text_runs,
                    &ov_out.subtree_text_runs,
                    &mut dl.semantics,
                )
            };
            self.apply_text_decorations_to_cmds(
                &ov_blocks,
                &ov_links,
                &mut ov_text_runs,
                &mut ov_cmd_ranges,
                &mut ov_cmds,
            );
            let focusable_ids = collect_focus_order(
                dl.hit_boxes.get(ov_hit_boxes_start..).unwrap_or(&[]),
                self.last_tracked_nodes.get(ov_tracked_start..).unwrap_or(&[]),
                &ov_links,
            );
            self.last_selectable_blocks.extend(ov_blocks);
            self.last_links.extend(ov_links);

            if let Some(fill) = pend.spec.backdrop {
                dl.cmds.push(DrawCmd::Rect {
                    x: 0.0,
                    y: 0.0,
                    w: window_rect.w,
                    h: window_rect.h,
                    fill,
                });
            }
            // Push clip strictly to overlay placed box (outside any main-tree clip).
            dl.cmds.push(DrawCmd::PushClip {
                x: placed.rect.x,
                y: placed.rect.y,
                w: placed.rect.w,
                h: placed.rect.h,
            });
            dl.cmds.extend(ov_cmds);
            dl.cmds.push(DrawCmd::PopClip);

            if let Some(mut fir) = ov_out.display_list.focused_input_rect {
                fir.rect = translate_rect(fir.rect, dx, dy);
                fir.caret_rect = translate_rect(fir.caret_rect, dx, dy);
                dl.focused_input_rect = Some(fir);
            }

            for child_ov in sub_pending_overlays {
                queue.push_back(child_ov);
            }

            active.push(ActiveOverlayInfo {
                overlay_id: pend.overlay_id,
                nesting_depth: pend.nesting_depth,
                rect: placed.rect,
                from_order: base_order,
                side_used: placed.side_used,
                kind: pend.spec.kind,
                trap_focus: pend.spec.trap_focus,
                has_backdrop: pend.spec.backdrop.is_some(),
                on_dismiss: pend.spec.on_dismiss,
                anchor_track_id: pend.anchor_track_id,
                focusable_ids,
                submenu_trigger_ids: sub_submenu_anchors,
            });

            next_paint_order = max_order_seen.saturating_add(16);
        }

        active
    }

    /// What was painted before this lies under a menu or a dialog there, and hears nothing of the pointer, also where
    /// the overlay itself has nothing to press: a line between two items, one that is switched off.
    pub(super) fn covered_until(&self, x: f32, y: f32) -> u32 {
        let over = self
            .active_overlays
            .iter()
            .filter(|o| o.kind != OverlayKind::Tooltip && o.rect.contains(x, y));
        over.map(|o| o.from_order).max().unwrap_or(0)
    }

    pub(super) fn is_focusable_target(&self, id: &str, dl: &DisplayList) -> bool {
        dl.hit_boxes
            .iter()
            .any(|h| h.id == id && !h.disabled && (h.is_text_input || h.action.is_some()))
            || self
                .last_tracked_nodes
                .iter()
                .any(|t| t.track_id == id && !t.disabled && t.focusable)
            || self.last_links.iter().any(|l| l.focus_id == id)
    }

    pub(super) fn reconcile_overlay_focus(&mut self, new_overlays: &[ActiveOverlayInfo], dl: &DisplayList) -> bool {
        let new_ids: BTreeSet<&str> = new_overlays.iter().map(|ov| ov.overlay_id.as_str()).collect();
        let mut focus_changed = false;

        // 1. Reconcile closed trapping overlays in true open order (LIFO), collapsing saved focus
        //    along the chain if an earlier overlay closes while a later overlay remains open.
        let mut restore_candidates: Vec<Option<String>> = Vec::new();
        let old_stack = std::mem::take(&mut self.overlay_focus_stack);
        let mut next_stack: Vec<(String, Option<String>)> = Vec::with_capacity(old_stack.len());
        let mut pending_closed_saved: Option<Option<String>> = None;
        for (oid, mut saved) in old_stack {
            if new_ids.contains(oid.as_str()) {
                if let Some(earlier) = pending_closed_saved.as_ref() {
                    let saved_valid = saved.as_deref().is_some_and(|t| self.is_focusable_target(t, dl));
                    if !saved_valid {
                        saved = earlier.clone();
                        pending_closed_saved = None;
                    }
                }
                next_stack.push((oid, saved));
            } else {
                let saved_valid = saved.as_deref().is_some_and(|t| self.is_focusable_target(t, dl));
                let effective = if saved_valid {
                    saved
                } else if let Some(earlier) = pending_closed_saved.take() {
                    earlier
                } else {
                    saved
                };
                pending_closed_saved = Some(effective.clone());
                restore_candidates.push(effective);
            }
        }
        self.overlay_focus_stack = next_stack;

        // 2. Move focus into newly opened focus-trapping overlays only (tooltips and other
        //    non-trapping overlays never save or move focus). Run before enforcing the open-trap
        //    invariant so newly opened overlays record the true pre-overlay focus target.
        for ov in new_overlays {
            if !ov.trap_focus {
                continue;
            }
            if self.overlay_focus_stack.iter().any(|(id, _)| id == &ov.overlay_id) {
                continue;
            }
            let prev = self
                .focus
                .focused_id
                .as_deref()
                .filter(|fid| self.is_focusable_target(fid, dl))
                .map(str::to_owned)
                .or_else(|| {
                    restore_candidates
                        .iter()
                        .rev()
                        .flatten()
                        .find(|t| self.is_focusable_target(t, dl))
                        .cloned()
                })
                .or_else(|| {
                    self.is_focusable_target(&ov.anchor_track_id, dl)
                        .then(|| ov.anchor_track_id.clone())
                });
            self.overlay_focus_stack.push((ov.overlay_id.clone(), prev));
            let first_target = ov
                .focusable_ids
                .first()
                .cloned()
                .or_else(|| Some(ov.overlay_id.clone()));
            if self.focus.focused_id != first_target {
                self.set_focused_id(first_target);
                focus_changed = true;
            }
        }

        // 3. Enforce focus invariant: if any focus-trapping overlay remains open, focus must not
        //    escape behind it when an earlier overlay closes (e.g. closing A while trapping B stays
        //    open). Only when NO trapping overlay remains open do we restore to `restore_candidates`.
        if let Some(top_trapping) = new_overlays.iter().rev().find(|ov| ov.trap_focus) {
            let focus_inside_top = self.focus.focused_id.as_deref().is_some_and(|fid| {
                top_trapping.focusable_ids.iter().any(|id| id == fid)
                    || (top_trapping.focusable_ids.is_empty() && top_trapping.overlay_id == fid)
            });
            if !focus_inside_top {
                let target = restore_candidates
                    .iter()
                    .rev()
                    .flatten()
                    .find(|cand| top_trapping.focusable_ids.iter().any(|id| id == *cand))
                    .cloned()
                    .or_else(|| top_trapping.focusable_ids.first().cloned())
                    .or_else(|| Some(top_trapping.overlay_id.clone()));
                if self.focus.focused_id != target {
                    self.set_focused_id(target);
                    focus_changed = true;
                }
            }
        } else {
            let focus_still_valid = self
                .focus
                .focused_id
                .as_deref()
                // A field that is only scrolled out of view keeps the keyboard, as in a browser.
                .is_some_and(|fid| {
                    self.is_focusable_target(fid, dl)
                        || self.last_inputs_meta.iter().any(|m| m.id == fid && !m.disabled)
                });
            if !focus_still_valid {
                let mut restored = false;
                for target_opt in restore_candidates.into_iter().rev() {
                    if let Some(target) = target_opt
                        && self.is_focusable_target(&target, dl)
                    {
                        self.set_focused_id(Some(target));
                        focus_changed = true;
                        restored = true;
                        break;
                    }
                }
                if !restored && let Some(gone) = self.focus.focused_id.clone() {
                    self.set_focused_id(None);
                    self.focus_went_with = Some(gone);
                    focus_changed = true;
                }
            }
        }

        focus_changed
    }

    pub(super) fn handle_overlay_key_down(&mut self, key: &str, modifiers: u8) -> bool {
        let Some(top) = self
            .active_overlays
            .iter()
            .rfind(|o| o.kind != OverlayKind::Toast)
            .cloned()
        else {
            return false;
        };
        let shift = (modifiers & MOD_SHIFT) != 0;
        let has_non_shift_mod = (modifiers & (MOD_CTRL | MOD_ALT | MOD_META)) != 0;

        // Escape always targets only the topmost open overlay.
        if key == "Escape" {
            if top.overlay_id == FOREIGN_LINK_DIALOG_ID {
                self.pending_foreign_link = None;
                return true;
            }
            if top.kind == OverlayKind::Tooltip {
                self.dismissed_tooltip_anchors.insert(top.anchor_track_id);
                return true;
            }
            if let Some(act) = top.on_dismiss {
                self.dispatch_or_enqueue(None, act);
            }
            if top.kind == OverlayKind::HoverCard
                && self
                    .focus
                    .focused_id
                    .as_deref()
                    .is_some_and(|fid| fid == top.overlay_id || top.focusable_ids.iter().any(|x| x == fid))
            {
                self.set_focused_id(Some(top.anchor_track_id));
            }
            return true;
        }

        // Plain Tab / Shift+Tab wraps focus strictly within the topmost trapping overlay
        // (modified chords like Ctrl+Tab are left alone).
        if top.overlay_id == FOREIGN_LINK_DIALOG_ID && (key == "Enter" || key == " " || key == "Space") {
            if self.focus.focused_id.as_deref() == Some(FOREIGN_LINK_OPEN_ID) {
                self.confirm_pending_foreign_link();
            } else {
                self.pending_foreign_link = None;
            }
            return true;
        }
        if key == "Tab" && !has_non_shift_mod && top.trap_focus {
            if top.focusable_ids.is_empty() {
                self.set_focused_id(Some(top.overlay_id));
            } else {
                let cur = self
                    .focus
                    .focused_id
                    .as_deref()
                    .and_then(|fid| top.focusable_ids.iter().position(|id| id == fid));
                let next_idx = match (cur, shift) {
                    (None, false) => 0,
                    (None, true) => top.focusable_ids.len().saturating_sub(1),
                    (Some(i), false) => (i.saturating_add(1)) % top.focusable_ids.len(),
                    (Some(0), true) => top.focusable_ids.len().saturating_sub(1),
                    (Some(i), true) => i.saturating_sub(1),
                };
                if let Some(next_id) = top.focusable_ids.get(next_idx) {
                    self.set_focused_id(Some(next_id.clone()));
                }
            }
            return true;
        }

        // Menu keyboard navigation (arrows, Home/End, Enter/Space, submenu open/close).
        if top.kind == OverlayKind::Menu {
            let cur = self
                .focus
                .focused_id
                .as_deref()
                .and_then(|fid| top.focusable_ids.iter().position(|id| id == fid));
            if let Some(next_idx) = next_menu_item_index(cur, top.focusable_ids.len(), key) {
                if let Some(next_id) = top.focusable_ids.get(next_idx) {
                    self.set_focused_id(Some(next_id.clone()));
                    let its_box = self.scroll_box_overlay.iter().find(|(_, of)| **of == top.overlay_id);
                    self.wanted_in_view = its_box.map(|(list, _)| (list.clone(), next_id.clone()));
                }
                return true;
            }
            if (key == "Enter" || key == " " || key == "Space")
                && let Some(foc_id) = self.focus.focused_id.clone()
                && top.focusable_ids.iter().any(|id| id == &foc_id)
                && !self.last_inputs_meta.iter().any(|m| m.id == foc_id)
            {
                // As a press does: what it copies is copied, and what it sends is sent.
                self.activate_copy_target(&foc_id);
                if let Some(hb) = self
                    .last_display_list
                    .hit_boxes
                    .iter()
                    .rev()
                    .find(|h| h.id == foc_id && !h.disabled)
                    .cloned()
                    && let Some(act) = hb.action
                {
                    self.dispatch_or_enqueue(hb.owner_plugin_id, act);
                    return true;
                }
                if let Some(link) = self.last_links.iter().rev().find(|l| l.focus_id == foc_id).cloned() {
                    self.activate_link(&link, modifiers);
                    return true;
                }
                return true;
            }
            if (key == "ArrowRight" || key == "Right")
                && let Some(foc_id) = self.focus.focused_id.clone()
                && top.submenu_trigger_ids.contains(&foc_id)
            {
                if let Some(hb) = self
                    .last_display_list
                    .hit_boxes
                    .iter()
                    .rev()
                    .find(|h| h.id == foc_id && !h.disabled)
                    .cloned()
                    && let Some(act) = hb.action
                {
                    self.dispatch_or_enqueue(hb.owner_plugin_id, act);
                }
                return true;
            }
            if (key == "ArrowLeft" || key == "Left") && top.nesting_depth > 0 {
                if let Some(act) = top.on_dismiss {
                    self.dispatch_or_enqueue(None, act);
                }
                return true;
            }
        }

        false
    }
}
