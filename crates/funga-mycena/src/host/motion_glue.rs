//! Host-clock property transition evaluation and scheduled wakeup deadlines.

use crate::color::Color;
use crate::motion::{EasingCurve, TransitionProperty, lerp_color, lerp_f32};
use crate::proto::ViewNode;

/// Scheduled host wakeup deadline, optionally tied to a visible node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PendingDeadline {
    pub(super) at_ms: u64,
    /// If `Some(track_id)`, drop this deadline when `track_id` is completely clipped out of view.
    pub(super) visible_node_id: Option<String>,
}

impl PendingDeadline {
    pub(super) fn full(at_ms: u64) -> Self {
        Self {
            at_ms,
            visible_node_id: None,
        }
    }

    pub(super) fn visible_full(at_ms: u64, track_id: String) -> Self {
        Self {
            at_ms,
            visible_node_id: Some(track_id),
        }
    }
}

/// Interpolatable property value cached by the host between frames.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum TransitionVal {
    Color(Color),
    Scalar(f32),
}

/// Live running property transition evaluated strictly on the host clock.
#[derive(Debug, Clone, Copy)]
pub(super) struct ActiveTransition {
    pub(super) from: TransitionVal,
    pub(super) to: TransitionVal,
    pub(super) start_ms: u64,
    pub(super) duration_ms: u32,
    pub(super) curve: EasingCurve,
}

pub(super) fn extract_transition_val(node: &ViewNode, prop: TransitionProperty) -> Option<TransitionVal> {
    match prop {
        TransitionProperty::Bg => match node {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.bg.map(TransitionVal::Color),
            ViewNode::TextInput { bg, .. } => Some(TransitionVal::Color(*bg)),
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
            | ViewNode::StateWrap { .. }
            | ViewNode::Overlay { .. }
            | ViewNode::Tooltip { .. }
            | ViewNode::Drag { .. }
            | ViewNode::Selectable { .. }
            | ViewNode::Links { .. }
            | ViewNode::TextField { .. }
            | ViewNode::Motion { .. } => None,
        },
        TransitionProperty::Color => match node {
            ViewNode::Text { color, .. } | ViewNode::Icon { color, .. } => Some(TransitionVal::Color(*color)),
            ViewNode::Circle { fill, .. } => Some(TransitionVal::Color(*fill)),
            ViewNode::Box { .. }
            | ViewNode::Row { .. }
            | ViewNode::Column { .. }
            | ViewNode::Stack { .. }
            | ViewNode::RichText { .. }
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
            | ViewNode::Motion { .. } => None,
        },
        TransitionProperty::Width => match node {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.width.map(TransitionVal::Scalar),
            ViewNode::Text { .. }
            | ViewNode::RichText { .. }
            | ViewNode::Icon { .. }
            | ViewNode::Circle { .. }
            | ViewNode::Divider { .. }
            | ViewNode::Spacer { .. }
            | ViewNode::TextInput { .. }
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
            | ViewNode::Motion { .. } => None,
        },
        TransitionProperty::Height => match node {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.height.map(TransitionVal::Scalar),
            ViewNode::Text { .. }
            | ViewNode::RichText { .. }
            | ViewNode::Icon { .. }
            | ViewNode::Circle { .. }
            | ViewNode::Divider { .. }
            | ViewNode::Spacer { .. }
            | ViewNode::TextInput { .. }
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
            | ViewNode::Motion { .. } => None,
        },
        TransitionProperty::Opacity => match node {
            ViewNode::StateWrap { state, .. } => state.opacity.map(TransitionVal::Scalar),
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.bg.map(|c| TransitionVal::Scalar(f32::from(c.a) / 255.0)),
            ViewNode::Text { color, .. } | ViewNode::Icon { color, .. } => {
                Some(TransitionVal::Scalar(f32::from(color.a) / 255.0))
            }
            ViewNode::Circle { fill, .. } => Some(TransitionVal::Scalar(f32::from(fill.a) / 255.0)),
            ViewNode::RichText { .. }
            | ViewNode::Divider { .. }
            | ViewNode::Spacer { .. }
            | ViewNode::TextInput { .. }
            | ViewNode::VirtualList { .. }
            | ViewNode::PluginSlot { .. }
            | ViewNode::Child { .. }
            | ViewNode::Image { .. }
            | ViewNode::Overlay { .. }
            | ViewNode::Tooltip { .. }
            | ViewNode::Drag { .. }
            | ViewNode::Selectable { .. }
            | ViewNode::Links { .. }
            | ViewNode::TextField { .. }
            | ViewNode::Motion { .. } => None,
        },
        TransitionProperty::OffsetX => match node {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => Some(TransitionVal::Scalar(style.padding.left)),
            ViewNode::Text { .. }
            | ViewNode::RichText { .. }
            | ViewNode::Icon { .. }
            | ViewNode::Circle { .. }
            | ViewNode::Divider { .. }
            | ViewNode::Spacer { .. }
            | ViewNode::TextInput { .. }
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
            | ViewNode::Motion { .. } => None,
        },
        TransitionProperty::OffsetY => match node {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => Some(TransitionVal::Scalar(style.padding.top)),
            ViewNode::Text { .. }
            | ViewNode::RichText { .. }
            | ViewNode::Icon { .. }
            | ViewNode::Circle { .. }
            | ViewNode::Divider { .. }
            | ViewNode::Spacer { .. }
            | ViewNode::TextInput { .. }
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
            | ViewNode::Motion { .. } => None,
        },
    }
}

pub(super) fn eval_active_transition(active: ActiveTransition, now_ms: u64) -> TransitionVal {
    let elapsed = now_ms.saturating_sub(active.start_ms);
    let dur = u64::from(active.duration_ms.max(1));
    let raw_t = if elapsed >= dur {
        1.0
    } else {
        (elapsed as f32) / (dur as f32)
    };
    let eased = active.curve.evaluate(raw_t);
    match (active.from, active.to) {
        (TransitionVal::Color(a), TransitionVal::Color(b)) => TransitionVal::Color(lerp_color(a, b, eased)),
        (TransitionVal::Scalar(a), TransitionVal::Scalar(b)) => TransitionVal::Scalar(lerp_f32(a, b, eased)),
        (TransitionVal::Color(_), b @ TransitionVal::Scalar(_))
        | (TransitionVal::Scalar(_), b @ TransitionVal::Color(_)) => b,
    }
}

pub(super) fn apply_transition_val(node: &mut ViewNode, prop: TransitionProperty, val: TransitionVal) {
    match (prop, val) {
        (TransitionProperty::Bg, TransitionVal::Color(c)) => match node {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.bg = Some(c),
            ViewNode::TextInput { bg, .. } => *bg = c,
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
            | ViewNode::StateWrap { .. }
            | ViewNode::Overlay { .. }
            | ViewNode::Tooltip { .. }
            | ViewNode::Drag { .. }
            | ViewNode::Selectable { .. }
            | ViewNode::Links { .. }
            | ViewNode::TextField { .. }
            | ViewNode::Motion { .. } => {}
        },
        (TransitionProperty::Color, TransitionVal::Color(c)) => match node {
            ViewNode::Text { color, .. } | ViewNode::Icon { color, .. } => *color = c,
            ViewNode::Circle { fill, .. } => *fill = c,
            ViewNode::Box { .. }
            | ViewNode::Row { .. }
            | ViewNode::Column { .. }
            | ViewNode::Stack { .. }
            | ViewNode::RichText { .. }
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
        (TransitionProperty::Width, TransitionVal::Scalar(w)) => {
            let safe_w = if w.is_finite() { w.max(0.0) } else { 0.0 };
            match node {
                ViewNode::Box { style, .. }
                | ViewNode::Row { style, .. }
                | ViewNode::Column { style, .. }
                | ViewNode::Stack { style, .. }
                | ViewNode::ScrollBox { style, .. } => style.width = Some(safe_w),
                ViewNode::Text { .. }
                | ViewNode::RichText { .. }
                | ViewNode::Icon { .. }
                | ViewNode::Circle { .. }
                | ViewNode::Divider { .. }
                | ViewNode::Spacer { .. }
                | ViewNode::TextInput { .. }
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
        (TransitionProperty::Height, TransitionVal::Scalar(h)) => {
            let safe_h = if h.is_finite() { h.max(0.0) } else { 0.0 };
            match node {
                ViewNode::Box { style, .. }
                | ViewNode::Row { style, .. }
                | ViewNode::Column { style, .. }
                | ViewNode::Stack { style, .. }
                | ViewNode::ScrollBox { style, .. } => style.height = Some(safe_h),
                ViewNode::Text { .. }
                | ViewNode::RichText { .. }
                | ViewNode::Icon { .. }
                | ViewNode::Circle { .. }
                | ViewNode::Divider { .. }
                | ViewNode::Spacer { .. }
                | ViewNode::TextInput { .. }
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
        (TransitionProperty::Opacity, TransitionVal::Scalar(a)) => {
            let alpha = if a.is_finite() { a.clamp(0.0, 1.0) } else { 1.0 };
            let byte = (alpha * 255.0).round().clamp(0.0, 255.0) as u8;
            match node {
                ViewNode::StateWrap { state, .. } => state.opacity = Some(alpha),
                ViewNode::Box { style, .. }
                | ViewNode::Row { style, .. }
                | ViewNode::Column { style, .. }
                | ViewNode::Stack { style, .. }
                | ViewNode::ScrollBox { style, .. } => {
                    if let Some(bg) = &mut style.bg {
                        bg.a = byte;
                    }
                }
                ViewNode::Text { color, .. } | ViewNode::Icon { color, .. } => color.a = byte,
                ViewNode::Circle { fill, .. } => fill.a = byte,
                ViewNode::RichText { .. }
                | ViewNode::Divider { .. }
                | ViewNode::Spacer { .. }
                | ViewNode::TextInput { .. }
                | ViewNode::VirtualList { .. }
                | ViewNode::PluginSlot { .. }
                | ViewNode::Child { .. }
                | ViewNode::Image { .. }
                | ViewNode::Overlay { .. }
                | ViewNode::Tooltip { .. }
                | ViewNode::Drag { .. }
                | ViewNode::Selectable { .. }
                | ViewNode::Links { .. }
                | ViewNode::TextField { .. }
                | ViewNode::Motion { .. } => {}
            }
        }
        (TransitionProperty::OffsetX, TransitionVal::Scalar(x)) => match node {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.padding.left = x.max(0.0),
            ViewNode::Text { .. }
            | ViewNode::RichText { .. }
            | ViewNode::Icon { .. }
            | ViewNode::Circle { .. }
            | ViewNode::Divider { .. }
            | ViewNode::Spacer { .. }
            | ViewNode::TextInput { .. }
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
        },
        (TransitionProperty::OffsetY, TransitionVal::Scalar(y)) => match node {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.padding.top = y.max(0.0),
            ViewNode::Text { .. }
            | ViewNode::RichText { .. }
            | ViewNode::Icon { .. }
            | ViewNode::Circle { .. }
            | ViewNode::Divider { .. }
            | ViewNode::Spacer { .. }
            | ViewNode::TextInput { .. }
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
        },
        (TransitionProperty::Bg | TransitionProperty::Color, TransitionVal::Scalar(_))
        | (
            TransitionProperty::Width
            | TransitionProperty::Height
            | TransitionProperty::Opacity
            | TransitionProperty::OffsetX
            | TransitionProperty::OffsetY,
            TransitionVal::Color(_),
        ) => {}
    }
}
