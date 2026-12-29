//! Floating popup placement and nested submenu navigation.
//!
//! Coordinates are 2D logical units with the origin at top-left (`x` right, `y` down). Non-finite
//! inputs are replaced with `0.0` and sizes are clamped to non-negative values so outputs stay
//! finite and well-formed.

use crate::layout::Rect;
use serde::{Deserialize, Serialize};

/// Default clearance kept between a floating popup and each edge of the viewport.
pub const OVERLAY_EDGE_PADDING_PX: f32 = 8.0;

/// Minimum clamping displacement (in logical units) reported as a shift.
const SHIFT_THRESHOLD: f64 = 0.01;

/// Preferred side of the anchor on which to place a popup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum OverlaySide {
    Top,
    #[default]
    Bottom,
    Left,
    Right,
}

impl OverlaySide {
    /// Return the side directly opposite `self`.
    #[must_use]
    pub const fn opposite(self) -> Self {
        match self {
            Self::Top => Self::Bottom,
            Self::Bottom => Self::Top,
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }

    #[must_use]
    pub(crate) const fn to_tag(self) -> u8 {
        match self {
            Self::Top => 0,
            Self::Bottom => 1,
            Self::Left => 2,
            Self::Right => 3,
        }
    }

    #[must_use]
    pub(crate) const fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            0 => Some(Self::Top),
            1 => Some(Self::Bottom),
            2 => Some(Self::Left),
            3 => Some(Self::Right),
            _ => None,
        }
    }
}

/// Cross-axis alignment of a popup relative to its anchor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum OverlayAlign {
    #[default]
    Start,
    Center,
    End,
}

impl OverlayAlign {
    #[must_use]
    pub(crate) const fn to_tag(self) -> u8 {
        match self {
            Self::Start => 0,
            Self::Center => 1,
            Self::End => 2,
        }
    }

    #[must_use]
    pub(crate) const fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            0 => Some(Self::Start),
            1 => Some(Self::Center),
            2 => Some(Self::End),
            _ => None,
        }
    }
}

/// Category of a floating surface, determining accessibility and focus defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum OverlayKind {
    #[default]
    Popover,
    Menu,
    Dialog,
    HoverCard,
    Tooltip,
    Toast,
}

impl OverlayKind {
    /// Accessibility role string for this popup kind.
    #[must_use]
    pub const fn default_role(self) -> &'static str {
        match self {
            Self::Menu => "menu",
            Self::Dialog => "dialog",
            Self::Tooltip => "tooltip",
            Self::Popover | Self::HoverCard | Self::Toast => "region",
        }
    }

    /// Whether this popup intercepts keyboard and pointer focus above underlying content.
    #[must_use]
    pub const fn takes_over(self) -> bool {
        !matches!(self, Self::Tooltip | Self::Toast)
    }

    /// Whether focus is trapped inside this popup by default.
    #[must_use]
    pub const fn default_trap_focus(self) -> bool {
        matches!(self, Self::Popover | Self::Menu | Self::Dialog)
    }

    /// Whether horizontal flipping is enabled by default for this popup kind.
    #[must_use]
    pub const fn default_flip_horizontal(self) -> bool {
        matches!(self, Self::HoverCard | Self::Tooltip)
    }

    #[must_use]
    pub(crate) const fn to_tag(self) -> u8 {
        match self {
            Self::Popover => 0,
            Self::Menu => 1,
            Self::Dialog => 2,
            Self::HoverCard => 3,
            Self::Tooltip => 4,
            Self::Toast => 5,
        }
    }

    #[must_use]
    pub(crate) const fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            0 => Some(Self::Popover),
            1 => Some(Self::Menu),
            2 => Some(Self::Dialog),
            3 => Some(Self::HoverCard),
            4 => Some(Self::Tooltip),
            5 => Some(Self::Toast),
            _ => None,
        }
    }
}

/// Input parameters describing an anchored floating popup placement request.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OverlayPlacementInput {
    pub anchor: Rect,
    pub content_w: f32,
    pub content_h: f32,
    pub window: Rect,
    pub side: OverlaySide,
    pub align: OverlayAlign,
    pub offset: f32,
    pub edge_padding: f32,
    pub flip_horizontal: bool,
    pub align_side_axis: bool,
}

impl OverlayPlacementInput {
    /// Create a placement request with default edge padding (`OVERLAY_EDGE_PADDING_PX`),
    /// horizontal flipping disabled, and top-aligned side placement.
    #[must_use]
    pub const fn new(
        anchor: Rect,
        content_size: (f32, f32),
        window: Rect,
        side: OverlaySide,
        align: OverlayAlign,
        offset: f32,
    ) -> Self {
        Self {
            anchor,
            content_w: content_size.0,
            content_h: content_size.1,
            window,
            side,
            align,
            offset,
            edge_padding: OVERLAY_EDGE_PADDING_PX,
            flip_horizontal: false,
            align_side_axis: false,
        }
    }

    /// Enable or disable flipping between `Left` and `Right` when space is tight.
    #[must_use]
    pub const fn with_flip_horizontal(mut self, flip_horizontal: bool) -> Self {
        self.flip_horizontal = flip_horizontal;
        self
    }

    /// Enable or disable applying `align` vertically when placed on `Left` or `Right`.
    #[must_use]
    pub const fn with_align_side_axis(mut self, align_side_axis: bool) -> Self {
        self.align_side_axis = align_side_axis;
        self
    }

    /// Override the minimum clearance kept from every edge of `window`.
    #[must_use]
    pub const fn with_edge_padding(mut self, edge_padding: f32) -> Self {
        self.edge_padding = edge_padding;
        self
    }
}

/// Resolved geometry and placement metadata returned by [`place_overlay`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OverlayPlacement {
    pub rect: Rect,
    pub side_used: OverlaySide,
    pub flipped: bool,
    pub shifted_x: bool,
    pub shifted_y: bool,
}

/// Convert a coordinate or signed offset to `f64`, replacing non-finite values with `0.0`.
fn finite_coord(v: f32) -> f64 {
    if v.is_finite() { f64::from(v) } else { 0.0 }
}

/// Convert a size or margin to a non-negative finite `f64`, collapsing non-finite or negative
/// values to `0.0`.
fn finite_non_neg(v: f32) -> f64 {
    if v.is_finite() && v > 0.0 { f64::from(v) } else { 0.0 }
}

/// Convert an `f64` back to a finite `f32`, saturating at `±f32::MAX` so extreme inputs cannot
/// overflow to infinity.
fn to_finite_f32(v: f64) -> f32 {
    if !v.is_finite() {
        return 0.0;
    }
    let max = f64::from(f32::MAX);
    v.clamp(-max, max) as f32
}

/// Compute the cross-axis origin for a popup aligned against an anchor span.
fn align_on_axis(origin: f64, anchor_len: f64, content_len: f64, align: OverlayAlign) -> f64 {
    match align {
        OverlayAlign::Start => origin,
        OverlayAlign::Center => origin + (anchor_len - content_len) * 0.5,
        OverlayAlign::End => origin + anchor_len - content_len,
    }
}

/// Compute the clamped viewport rectangle for an anchored popup.
///
/// Intermediate arithmetic runs in `f64` so large finite `f32` coordinates cannot overflow to
/// infinity or produce `NaN` during space comparisons and clamping.
#[must_use]
pub fn place_overlay(input: OverlayPlacementInput) -> OverlayPlacement {
    let ax = finite_coord(input.anchor.x);
    let ay = finite_coord(input.anchor.y);
    let aw = finite_non_neg(input.anchor.w);
    let ah = finite_non_neg(input.anchor.h);

    let bx = finite_coord(input.window.x);
    let by = finite_coord(input.window.y);
    let bw = finite_non_neg(input.window.w);
    let bh = finite_non_neg(input.window.h);

    let content_w = finite_non_neg(input.content_w);
    let content_h = finite_non_neg(input.content_h);
    let gap = finite_coord(input.offset);
    let margin = finite_non_neg(input.edge_padding);

    // Cap margins to half the viewport span so the safe inner region never inverts.
    let margin_x = margin.min(bw * 0.5);
    let margin_y = margin.min(bh * 0.5);

    let above = ay - (by + margin_y);
    let below = (by + bh - margin_y) - (ay + ah);
    let left_of = ax - (bx + margin_x);
    let right_of = (bx + bw - margin_x) - (ax + aw);

    let need_h = content_h + gap;
    let need_w = content_w + gap;

    let side_used = match input.side {
        OverlaySide::Bottom if below < need_h && above > below => OverlaySide::Top,
        OverlaySide::Top if above < need_h && below > above => OverlaySide::Bottom,
        OverlaySide::Right if input.flip_horizontal && right_of < need_w && left_of > right_of => OverlaySide::Left,
        OverlaySide::Left if input.flip_horizontal && left_of < need_w && right_of > left_of => OverlaySide::Right,
        other => other,
    };

    let (raw_x, raw_y) = match side_used {
        OverlaySide::Bottom => (align_on_axis(ax, aw, content_w, input.align), ay + ah + gap),
        OverlaySide::Top => (align_on_axis(ax, aw, content_w, input.align), ay - content_h - gap),
        OverlaySide::Left => {
            let y = if input.align_side_axis {
                align_on_axis(ay, ah, content_h, input.align)
            } else {
                ay
            };
            (ax - content_w - gap, y)
        }
        OverlaySide::Right => {
            let y = if input.align_side_axis {
                align_on_axis(ay, ah, content_h, input.align)
            } else {
                ay
            };
            (ax + aw + gap, y)
        }
    };

    let max_w = (bw - 2.0 * margin_x).max(0.0);
    let max_h = (bh - 2.0 * margin_y).max(0.0);
    let final_w = content_w.min(max_w);
    let final_h = content_h.min(max_h);

    let min_x = bx + margin_x;
    let max_x = (bx + bw - final_w - margin_x).max(min_x);
    let min_y = by + margin_y;
    let max_y = (by + bh - final_h - margin_y).max(min_y);

    let x = raw_x.clamp(min_x, max_x);
    let y = raw_y.clamp(min_y, max_y);

    OverlayPlacement {
        rect: Rect {
            x: to_finite_f32(x),
            y: to_finite_f32(y),
            w: to_finite_f32(final_w),
            h: to_finite_f32(final_h),
        },
        side_used,
        flipped: side_used != input.side,
        shifted_x: (x - raw_x).abs() > SHIFT_THRESHOLD,
        shifted_y: (y - raw_y).abs() > SHIFT_THRESHOLD,
    }
}

/// Cap a requested surface width to the safe horizontal span of `window_width`.
#[must_use]
pub fn fit_surface_width(requested: f32, window_width: f32, edge_padding: f32) -> f32 {
    let req = finite_non_neg(requested);
    let win_w = finite_non_neg(window_width);
    let pad = finite_non_neg(edge_padding).min(win_w * 0.5);
    let max_w = (win_w - 2.0 * pad).max(0.0);
    to_finite_f32(req.min(max_w))
}

/// Clamp a surface to the viewport's safe area and centre it inside `window`.
#[must_use]
pub fn place_in_the_middle(content_size: (f32, f32), window: Rect, edge_padding: f32) -> Rect {
    let content_w = finite_non_neg(content_size.0);
    let content_h = finite_non_neg(content_size.1);
    let bx = finite_coord(window.x);
    let by = finite_coord(window.y);
    let bw = finite_non_neg(window.w);
    let bh = finite_non_neg(window.h);
    let pad = finite_non_neg(edge_padding);

    let pad_x = pad.min(bw * 0.5);
    let pad_y = pad.min(bh * 0.5);
    let w = content_w.min((bw - 2.0 * pad_x).max(0.0));
    let h = content_h.min((bh - 2.0 * pad_y).max(0.0));
    let x = bx + (bw - w) * 0.5;
    let y = by + (bh - h) * 0.5;

    Rect {
        x: to_finite_f32(x),
        y: to_finite_f32(y),
        w: to_finite_f32(w),
        h: to_finite_f32(h),
    }
}

/// Open or switch to submenu `id` at `level` in the open submenu path.
///
/// Switching to a sibling at `level` replaces that entry and discards any deeper submenus.
#[must_use]
pub fn submenu_opened(path: &[String], id: &str, level: usize) -> Vec<String> {
    if level.checked_add(1) == Some(path.len()) && path.get(level).is_some_and(|cur| cur == id) {
        return path.to_vec();
    }
    let keep = level.min(path.len());
    let mut out = Vec::with_capacity(keep.saturating_add(1));
    out.extend(path.iter().take(keep).cloned());
    out.push(id.to_owned());
    out
}

/// Close the submenu at `level` and every deeper submenu beneath it.
#[must_use]
pub fn submenus_closed_from(path: &[String], level: usize) -> Vec<String> {
    if path.len() <= level {
        return path.to_vec();
    }
    path.iter().take(level).cloned().collect()
}

/// Close the innermost open submenu, returning an empty path if none are open.
#[must_use]
pub fn submenu_left(path: &[String]) -> Vec<String> {
    let keep = path.len().saturating_sub(1);
    path.iter().take(keep).cloned().collect()
}

/// Compute the next focused menu item index for a linear keyboard navigation key.
///
/// Returns `None` when the menu is empty or `key` is not a recognised navigation key.
#[must_use]
pub fn next_menu_item_index(current: Option<usize>, count: usize, key: &str) -> Option<usize> {
    let last = count.checked_sub(1)?;
    match key {
        "ArrowDown" | "Down" => Some(match current {
            None => 0,
            Some(i) if i >= last => 0,
            Some(i) => i + 1,
        }),
        "ArrowUp" | "Up" => Some(match current {
            None | Some(0) => last,
            Some(i) if i > last => last,
            Some(i) => i - 1,
        }),
        "Home" => Some(0),
        "End" => Some(last),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(x: f32, y: f32, w: f32, h: f32) -> Rect {
        Rect { x, y, w, h }
    }

    fn approx(a: f32, b: f32) -> bool {
        (a - b).abs() <= 1e-4
    }

    fn rect_approx(a: Rect, b: Rect) -> bool {
        approx(a.x, b.x) && approx(a.y, b.y) && approx(a.w, b.w) && approx(a.h, b.h)
    }

    fn s(v: &str) -> String {
        v.to_owned()
    }

    #[test]
    fn enum_defaults_tags_and_kind_metadata() {
        assert_eq!(OverlaySide::default(), OverlaySide::Bottom);
        assert_eq!(OverlayAlign::default(), OverlayAlign::Start);
        assert_eq!(OverlayKind::default(), OverlayKind::Popover);

        assert_eq!(OverlaySide::Top.opposite(), OverlaySide::Bottom);
        assert_eq!(OverlaySide::Bottom.opposite(), OverlaySide::Top);
        assert_eq!(OverlaySide::Left.opposite(), OverlaySide::Right);
        assert_eq!(OverlaySide::Right.opposite(), OverlaySide::Left);

        for (tag, side) in [
            (0, OverlaySide::Top),
            (1, OverlaySide::Bottom),
            (2, OverlaySide::Left),
            (3, OverlaySide::Right),
        ] {
            assert_eq!(side.to_tag(), tag);
            assert_eq!(OverlaySide::from_tag(tag), Some(side));
        }
        assert_eq!(OverlaySide::from_tag(4), None);

        for (tag, align) in [
            (0, OverlayAlign::Start),
            (1, OverlayAlign::Center),
            (2, OverlayAlign::End),
        ] {
            assert_eq!(align.to_tag(), tag);
            assert_eq!(OverlayAlign::from_tag(tag), Some(align));
        }
        assert_eq!(OverlayAlign::from_tag(3), None);

        let kinds = [
            (0, OverlayKind::Popover, "region", true, true, false),
            (1, OverlayKind::Menu, "menu", true, true, false),
            (2, OverlayKind::Dialog, "dialog", true, true, false),
            (3, OverlayKind::HoverCard, "region", true, false, true),
            (4, OverlayKind::Tooltip, "tooltip", false, false, true),
            (5, OverlayKind::Toast, "region", false, false, false),
        ];
        for (tag, kind, role, takes_over, trap, flip_h) in kinds {
            assert_eq!(kind.to_tag(), tag);
            assert_eq!(OverlayKind::from_tag(tag), Some(kind));
            assert_eq!(kind.default_role(), role);
            assert_eq!(kind.takes_over(), takes_over);
            assert_eq!(kind.default_trap_focus(), trap);
            assert_eq!(kind.default_flip_horizontal(), flip_h);
        }
        assert_eq!(OverlayKind::from_tag(6), None);
    }

    #[test]
    fn placement_four_sides_and_alignments() {
        let win = r(0.0, 0.0, 1000.0, 800.0);
        let anchor = r(400.0, 300.0, 100.0, 40.0);

        // Bottom: Start, Center, End
        let b_start = place_overlay(OverlayPlacementInput::new(
            anchor,
            (160.0, 80.0),
            win,
            OverlaySide::Bottom,
            OverlayAlign::Start,
            6.0,
        ));
        assert!(rect_approx(b_start.rect, r(400.0, 346.0, 160.0, 80.0)));
        assert_eq!(b_start.side_used, OverlaySide::Bottom);
        assert!(!b_start.flipped && !b_start.shifted_x && !b_start.shifted_y);

        let b_center = place_overlay(OverlayPlacementInput::new(
            anchor,
            (160.0, 80.0),
            win,
            OverlaySide::Bottom,
            OverlayAlign::Center,
            6.0,
        ));
        assert!(rect_approx(b_center.rect, r(370.0, 346.0, 160.0, 80.0)));

        let b_end = place_overlay(OverlayPlacementInput::new(
            anchor,
            (160.0, 80.0),
            win,
            OverlaySide::Bottom,
            OverlayAlign::End,
            6.0,
        ));
        assert!(rect_approx(b_end.rect, r(340.0, 346.0, 160.0, 80.0)));

        // Top: Start, Center, End
        let t_start = place_overlay(OverlayPlacementInput::new(
            anchor,
            (60.0, 50.0),
            win,
            OverlaySide::Top,
            OverlayAlign::Start,
            4.0,
        ));
        assert!(rect_approx(t_start.rect, r(400.0, 246.0, 60.0, 50.0)));

        let t_center = place_overlay(OverlayPlacementInput::new(
            anchor,
            (60.0, 50.0),
            win,
            OverlaySide::Top,
            OverlayAlign::Center,
            4.0,
        ));
        assert!(rect_approx(t_center.rect, r(420.0, 246.0, 60.0, 50.0)));

        let t_end = place_overlay(OverlayPlacementInput::new(
            anchor,
            (60.0, 50.0),
            win,
            OverlaySide::Top,
            OverlayAlign::End,
            4.0,
        ));
        assert!(rect_approx(t_end.rect, r(440.0, 246.0, 60.0, 50.0)));

        // Left & Right with align_side_axis = false (always aligned to anchor.y)
        for align in [OverlayAlign::Start, OverlayAlign::Center, OverlayAlign::End] {
            let left = place_overlay(OverlayPlacementInput::new(
                anchor,
                (120.0, 90.0),
                win,
                OverlaySide::Left,
                align,
                5.0,
            ));
            assert!(rect_approx(left.rect, r(275.0, 300.0, 120.0, 90.0)));

            let right = place_overlay(OverlayPlacementInput::new(
                anchor,
                (120.0, 90.0),
                win,
                OverlaySide::Right,
                align,
                5.0,
            ));
            assert!(rect_approx(right.rect, r(505.0, 300.0, 120.0, 90.0)));
        }

        // Left & Right with align_side_axis = true
        let right_center = place_overlay(
            OverlayPlacementInput::new(
                anchor,
                (120.0, 100.0),
                win,
                OverlaySide::Right,
                OverlayAlign::Center,
                5.0,
            )
            .with_align_side_axis(true),
        );
        assert!(rect_approx(right_center.rect, r(505.0, 270.0, 120.0, 100.0)));

        let left_end = place_overlay(
            OverlayPlacementInput::new(anchor, (120.0, 100.0), win, OverlaySide::Left, OverlayAlign::End, 5.0)
                .with_align_side_axis(true),
        );
        assert!(rect_approx(left_end.rect, r(275.0, 240.0, 120.0, 100.0)));
    }

    #[test]
    fn vertical_and_horizontal_flipping_rules() {
        let win = r(0.0, 0.0, 600.0, 400.0);

        // Cramped below with more space above -> flips Bottom to Top.
        let near_bottom = r(200.0, 320.0, 80.0, 30.0);
        let res = place_overlay(OverlayPlacementInput::new(
            near_bottom,
            (100.0, 120.0),
            win,
            OverlaySide::Bottom,
            OverlayAlign::Start,
            4.0,
        ));
        assert_eq!(res.side_used, OverlaySide::Top);
        assert!(res.flipped);
        assert!(rect_approx(res.rect, r(200.0, 196.0, 100.0, 120.0)));

        // Cramped above with more space below -> flips Top to Bottom.
        let near_top = r(200.0, 20.0, 80.0, 30.0);
        let res = place_overlay(OverlayPlacementInput::new(
            near_top,
            (100.0, 120.0),
            win,
            OverlaySide::Top,
            OverlayAlign::Start,
            4.0,
        ));
        assert_eq!(res.side_used, OverlaySide::Bottom);
        assert!(res.flipped);
        assert!(rect_approx(res.rect, r(200.0, 54.0, 100.0, 120.0)));

        // Content taller than viewport with equal space above and below -> no flip.
        let mid = r(200.0, 180.0, 80.0, 40.0);
        let no_flip = place_overlay(OverlayPlacementInput::new(
            mid,
            (100.0, 500.0),
            win,
            OverlaySide::Bottom,
            OverlayAlign::Start,
            0.0,
        ));
        assert_eq!(no_flip.side_used, OverlaySide::Bottom);
        assert!(!no_flip.flipped);
        assert!(rect_approx(no_flip.rect, r(200.0, 8.0, 100.0, 384.0)));
        assert!(no_flip.shifted_y);

        // Horizontal flip disabled by default near right edge -> stays Right and clamps.
        let near_right = r(520.0, 100.0, 60.0, 30.0);
        let stay_right = place_overlay(OverlayPlacementInput::new(
            near_right,
            (150.0, 60.0),
            win,
            OverlaySide::Right,
            OverlayAlign::Start,
            4.0,
        ));
        assert_eq!(stay_right.side_used, OverlaySide::Right);
        assert!(!stay_right.flipped);
        assert!(stay_right.shifted_x);
        assert!(rect_approx(stay_right.rect, r(442.0, 100.0, 150.0, 60.0)));

        // Horizontal flip enabled -> flips Right to Left.
        let flip_left = place_overlay(
            OverlayPlacementInput::new(
                near_right,
                (150.0, 60.0),
                win,
                OverlaySide::Right,
                OverlayAlign::Start,
                4.0,
            )
            .with_flip_horizontal(true),
        );
        assert_eq!(flip_left.side_used, OverlaySide::Left);
        assert!(flip_left.flipped);
        assert!(!flip_left.shifted_x);
        assert!(rect_approx(flip_left.rect, r(366.0, 100.0, 150.0, 60.0)));

        // Horizontal flip enabled near left edge -> flips Left to Right.
        let near_left = r(20.0, 100.0, 60.0, 30.0);
        let flip_right = place_overlay(
            OverlayPlacementInput::new(
                near_left,
                (150.0, 60.0),
                win,
                OverlaySide::Left,
                OverlayAlign::Start,
                4.0,
            )
            .with_flip_horizontal(true),
        );
        assert_eq!(flip_right.side_used, OverlaySide::Right);
        assert!(flip_right.flipped);
        assert!(rect_approx(flip_right.rect, r(84.0, 100.0, 150.0, 60.0)));
    }

    #[test]
    fn flip_accounts_for_gap_and_edge_padding() {
        let win = r(0.0, 0.0, 600.0, 400.0);

        // Anchor bottom is 354 -> 46px to the window bottom, which exceeds content_h (44),
        // but 354 + gap(6) + 44 + margin(8) = 412 > 400. Staying Bottom would clamp y to 348
        // and cover the bottom 6px of the anchor; flipping Top leaves the anchor uncovered.
        let near_bottom = r(200.0, 330.0, 80.0, 24.0);
        let bot = place_overlay(OverlayPlacementInput::new(
            near_bottom,
            (120.0, 44.0),
            win,
            OverlaySide::Bottom,
            OverlayAlign::Start,
            6.0,
        ));
        assert_eq!(bot.side_used, OverlaySide::Top);
        assert!(bot.flipped);
        assert!(bot.rect.y + bot.rect.h <= near_bottom.y);
        assert!(rect_approx(bot.rect, r(200.0, 280.0, 120.0, 44.0)));

        // Mirror near the top edge: 46px above anchor fits 44px raw, not with gap(6)+margin(8).
        let near_top = r(200.0, 46.0, 80.0, 24.0);
        let top = place_overlay(OverlayPlacementInput::new(
            near_top,
            (120.0, 44.0),
            win,
            OverlaySide::Top,
            OverlayAlign::Start,
            6.0,
        ));
        assert_eq!(top.side_used, OverlaySide::Bottom);
        assert!(top.flipped);
        assert!(top.rect.y >= near_top.y + near_top.h);
        assert!(rect_approx(top.rect, r(200.0, 76.0, 120.0, 44.0)));

        // Horizontal flip near right edge with gap + edge padding.
        let near_right = r(474.0, 100.0, 80.0, 24.0);
        let right = place_overlay(
            OverlayPlacementInput::new(
                near_right,
                (44.0, 60.0),
                win,
                OverlaySide::Right,
                OverlayAlign::Start,
                6.0,
            )
            .with_flip_horizontal(true),
        );
        assert_eq!(right.side_used, OverlaySide::Left);
        assert!(right.flipped);
        assert!(right.rect.x + right.rect.w <= near_right.x);

        // Horizontal flip near left edge with gap + edge padding.
        let near_left = r(46.0, 100.0, 80.0, 24.0);
        let left = place_overlay(
            OverlayPlacementInput::new(
                near_left,
                (44.0, 60.0),
                win,
                OverlaySide::Left,
                OverlayAlign::Start,
                6.0,
            )
            .with_flip_horizontal(true),
        );
        assert_eq!(left.side_used, OverlaySide::Right);
        assert!(left.flipped);
        assert!(left.rect.x >= near_left.x + near_left.w);
    }

    #[test]
    fn clamping_all_edges_and_oversized_content() {
        let win = r(10.0, 20.0, 300.0, 200.0);

        // Left edge clamp
        let left_res = place_overlay(OverlayPlacementInput::new(
            r(12.0, 100.0, 20.0, 20.0),
            (100.0, 40.0),
            win,
            OverlaySide::Bottom,
            OverlayAlign::End,
            0.0,
        ));
        assert!(approx(left_res.rect.x, 18.0));
        assert!(left_res.shifted_x);

        // Right edge clamp
        let right_res = place_overlay(OverlayPlacementInput::new(
            r(290.0, 100.0, 20.0, 20.0),
            (100.0, 40.0),
            win,
            OverlaySide::Bottom,
            OverlayAlign::Start,
            0.0,
        ));
        assert!(approx(right_res.rect.x, 202.0));
        assert!(right_res.shifted_x);

        // Top edge clamp
        let top_res = place_overlay(OverlayPlacementInput::new(
            r(100.0, 22.0, 20.0, 20.0),
            (60.0, 40.0),
            win,
            OverlaySide::Left,
            OverlayAlign::Start,
            0.0,
        ));
        assert!(approx(top_res.rect.y, 28.0));
        assert!(top_res.shifted_y);

        // Bottom edge clamp
        let bot_res = place_overlay(OverlayPlacementInput::new(
            r(100.0, 205.0, 20.0, 20.0),
            (60.0, 40.0),
            win,
            OverlaySide::Right,
            OverlayAlign::Start,
            0.0,
        ));
        assert!(approx(bot_res.rect.y, 172.0));
        assert!(bot_res.shifted_y);

        // Oversized content clamped to safe area
        let over = place_overlay(
            OverlayPlacementInput::new(
                r(100.0, 100.0, 20.0, 20.0),
                (900.0, 900.0),
                win,
                OverlaySide::Bottom,
                OverlayAlign::Start,
                0.0,
            )
            .with_edge_padding(12.0),
        );
        assert!(rect_approx(over.rect, r(22.0, 32.0, 276.0, 176.0)));
        assert!(over.shifted_x && over.shifted_y);

        // Tiny shift <= 0.01 does not set shifted flags
        let tiny = place_overlay(OverlayPlacementInput::new(
            r(17.995, 100.0, 20.0, 20.0),
            (50.0, 40.0),
            win,
            OverlaySide::Bottom,
            OverlayAlign::Start,
            0.0,
        ));
        assert!(approx(tiny.rect.x, 18.0));
        assert!(!tiny.shifted_x);
    }

    #[test]
    fn non_finite_and_negative_inputs_stay_safe() {
        let bad = OverlayPlacementInput::new(
            r(f32::NAN, f32::INFINITY, f32::NEG_INFINITY, -10.0),
            (f32::NAN, -50.0),
            r(f32::NEG_INFINITY, f32::NAN, f32::INFINITY, -20.0),
            OverlaySide::Bottom,
            OverlayAlign::Center,
            f32::INFINITY,
        )
        .with_edge_padding(f32::NAN);

        let res = place_overlay(bad);
        assert!(res.rect.x.is_finite() && res.rect.y.is_finite());
        assert!(res.rect.w.is_finite() && res.rect.h.is_finite());
        assert!(res.rect.w >= 0.0 && res.rect.h >= 0.0);

        let extreme = place_overlay(OverlayPlacementInput::new(
            r(f32::MAX, -f32::MAX, f32::MAX, f32::MAX),
            (f32::MAX, f32::MAX),
            r(f32::MAX, f32::MAX, f32::MAX, f32::MAX),
            OverlaySide::Right,
            OverlayAlign::End,
            f32::MAX,
        ));
        assert!(extreme.rect.x.is_finite() && extreme.rect.y.is_finite());
        assert!(extreme.rect.w.is_finite() && extreme.rect.h.is_finite());
        assert!(extreme.rect.w >= 0.0 && extreme.rect.h >= 0.0);
    }

    #[test]
    fn auxiliary_width_cap_and_centered_placement() {
        assert!(approx(fit_surface_width(200.0, 500.0, 8.0), 200.0));
        assert!(approx(fit_surface_width(600.0, 500.0, 8.0), 484.0));
        assert!(approx(fit_surface_width(100.0, 10.0, 50.0), 0.0));
        assert!(approx(fit_surface_width(-5.0, 500.0, 8.0), 0.0));
        assert!(approx(fit_surface_width(f32::NAN, f32::INFINITY, f32::NAN), 0.0));

        let win = r(20.0, 30.0, 400.0, 300.0);
        let mid = place_in_the_middle((200.0, 100.0), win, 8.0);
        assert!(rect_approx(mid, r(120.0, 130.0, 200.0, 100.0)));

        let big = place_in_the_middle((800.0, 700.0), win, 10.0);
        assert!(rect_approx(big, r(30.0, 40.0, 380.0, 280.0)));

        let huge_pad = place_in_the_middle((100.0, 100.0), win, 500.0);
        assert!(rect_approx(huge_pad, r(220.0, 180.0, 0.0, 0.0)));

        let bad_mid = place_in_the_middle((f32::NAN, f32::INFINITY), r(f32::NAN, 0.0, -5.0, f32::NAN), -4.0);
        assert!(bad_mid.x.is_finite() && bad_mid.y.is_finite() && bad_mid.w == 0.0 && bad_mid.h == 0.0);
    }

    #[test]
    fn submenu_trail_operations() {
        let p0: Vec<String> = Vec::new();
        let p1 = submenu_opened(&p0, "file", 0);
        assert_eq!(p1, vec![s("file")]);

        // Re-opening same leaf is a no-op.
        assert_eq!(submenu_opened(&p1, "file", 0), vec![s("file")]);

        // Open nested child, then grandchild.
        let p2 = submenu_opened(&p1, "export", 1);
        let p3 = submenu_opened(&p2, "pdf", 2);
        assert_eq!(p3, vec![s("file"), s("export"), s("pdf")]);

        // Switching sibling at level 1 replaces branch and discards level 2.
        let switched = submenu_opened(&p3, "share", 1);
        assert_eq!(switched, vec![s("file"), s("share")]);

        // Level larger than path length appends at the end.
        let clamped = submenu_opened(&p1, "recent", 5);
        assert_eq!(clamped, vec![s("file"), s("recent")]);
        assert_eq!(submenu_opened(&p1, "max", usize::MAX), vec![s("file"), s("max")]);

        // Trim from level.
        assert_eq!(submenus_closed_from(&p3, 1), vec![s("file")]);
        assert_eq!(submenus_closed_from(&p3, 0), Vec::<String>::new());
        assert_eq!(submenus_closed_from(&p3, 3), p3);
        assert_eq!(submenus_closed_from(&p3, 10), p3);

        // Step back.
        assert_eq!(submenu_left(&p3), vec![s("file"), s("export")]);
        assert_eq!(submenu_left(&p1), Vec::<String>::new());
        assert_eq!(submenu_left(&p0), Vec::<String>::new());
    }

    #[test]
    fn linear_menu_navigation_and_wrap() {
        // Empty list always returns None.
        for key in ["ArrowDown", "Down", "ArrowUp", "Up", "Home", "End", "Enter"] {
            assert_eq!(next_menu_item_index(None, 0, key), None);
            assert_eq!(next_menu_item_index(Some(0), 0, key), None);
        }

        // Single-item list wraps onto itself.
        assert_eq!(next_menu_item_index(None, 1, "ArrowDown"), Some(0));
        assert_eq!(next_menu_item_index(Some(0), 1, "Down"), Some(0));
        assert_eq!(next_menu_item_index(None, 1, "ArrowUp"), Some(0));
        assert_eq!(next_menu_item_index(Some(0), 1, "Up"), Some(0));

        // Multi-item wrap-around.
        assert_eq!(next_menu_item_index(None, 4, "ArrowDown"), Some(0));
        assert_eq!(next_menu_item_index(Some(0), 4, "Down"), Some(1));
        assert_eq!(next_menu_item_index(Some(3), 4, "ArrowDown"), Some(0));
        assert_eq!(next_menu_item_index(None, 4, "ArrowUp"), Some(3));
        assert_eq!(next_menu_item_index(Some(0), 4, "Up"), Some(3));
        assert_eq!(next_menu_item_index(Some(2), 4, "ArrowUp"), Some(1));
        assert_eq!(next_menu_item_index(Some(2), 4, "Home"), Some(0));
        assert_eq!(next_menu_item_index(Some(1), 4, "End"), Some(3));
        assert_eq!(next_menu_item_index(Some(1), 4, "Tab"), None);

        // Out-of-range current stays within bounds without overflow.
        assert_eq!(next_menu_item_index(Some(usize::MAX), 4, "ArrowDown"), Some(0));
        assert_eq!(next_menu_item_index(Some(usize::MAX), 4, "ArrowUp"), Some(3));
    }

    struct Rng(u64);

    impl Rng {
        fn next_u64(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }

        fn f32_range(&mut self, lo: f32, hi: f32) -> f32 {
            let unit = ((self.next_u64() >> 40) as f32) / ((1u32 << 24) as f32);
            lo + (hi - lo) * unit
        }

        fn weird_f32(&mut self, lo: f32, hi: f32) -> f32 {
            match self.next_u64() % 20 {
                0 => f32::NAN,
                1 => f32::INFINITY,
                2 => f32::NEG_INFINITY,
                3 => 0.0,
                4 => -0.0,
                _ => self.f32_range(lo, hi),
            }
        }
    }

    #[test]
    fn randomized_placement_invariants() {
        let mut rng = Rng(0x5EED_CAFE_1234_5678);
        let sides = [
            OverlaySide::Top,
            OverlaySide::Bottom,
            OverlaySide::Left,
            OverlaySide::Right,
        ];
        let aligns = [OverlayAlign::Start, OverlayAlign::Center, OverlayAlign::End];

        for _ in 0..5_000 {
            let win = r(
                rng.f32_range(-500.0, 500.0),
                rng.f32_range(-500.0, 500.0),
                rng.f32_range(0.0, 2000.0),
                rng.f32_range(0.0, 2000.0),
            );
            let anchor = r(
                rng.f32_range(-800.0, 2500.0),
                rng.f32_range(-800.0, 2500.0),
                rng.f32_range(-50.0, 400.0),
                rng.f32_range(-50.0, 400.0),
            );
            let cw = rng.f32_range(-20.0, 2500.0);
            let ch = rng.f32_range(-20.0, 2500.0);
            let offset = rng.f32_range(-40.0, 40.0);
            let pad = rng.f32_range(-10.0, 1200.0);
            let side = sides[(rng.next_u64() as usize) % sides.len()];
            let align = aligns[(rng.next_u64() as usize) % aligns.len()];
            let flip_h = (rng.next_u64() & 1) != 0;
            let align_side = (rng.next_u64() & 2) != 0;

            let input = OverlayPlacementInput::new(anchor, (cw, ch), win, side, align, offset)
                .with_edge_padding(pad)
                .with_flip_horizontal(flip_h)
                .with_align_side_axis(align_side);
            let out = place_overlay(input);

            assert!(out.rect.x.is_finite() && out.rect.y.is_finite());
            assert!(out.rect.w.is_finite() && out.rect.h.is_finite());
            assert!(out.rect.w >= 0.0 && out.rect.h >= 0.0);
            assert_eq!(out.flipped, out.side_used != side);

            let pad_clean = pad.max(0.0);
            let mx = pad_clean.min(win.w * 0.5);
            let my = pad_clean.min(win.h * 0.5);
            let eps = 1e-3;
            assert!(out.rect.x + eps >= win.x + mx);
            assert!(out.rect.y + eps >= win.y + my);
            assert!(out.rect.x + out.rect.w <= win.x + win.w - mx + eps);
            assert!(out.rect.y + out.rect.h <= win.y + win.h - my + eps);

            let mid = place_in_the_middle((cw, ch), win, pad);
            assert!(mid.x.is_finite() && mid.y.is_finite() && mid.w >= 0.0 && mid.h >= 0.0);
            assert!(mid.x + eps >= win.x + mx);
            assert!(mid.y + eps >= win.y + my);
            assert!(mid.x + mid.w <= win.x + win.w - mx + eps);
            assert!(mid.y + mid.h <= win.y + win.h - my + eps);

            let fitted = fit_surface_width(cw, win.w, pad);
            assert!(fitted.is_finite() && fitted >= 0.0 && fitted <= win.w - 2.0 * mx + eps);
        }

        // Chaos pass with NaN / ±Inf mixed into every field.
        for _ in 0..2_000 {
            let win = r(
                rng.weird_f32(-1e5, 1e5),
                rng.weird_f32(-1e5, 1e5),
                rng.weird_f32(-1e5, 1e5),
                rng.weird_f32(-1e5, 1e5),
            );
            let anchor = r(
                rng.weird_f32(-1e5, 1e5),
                rng.weird_f32(-1e5, 1e5),
                rng.weird_f32(-1e5, 1e5),
                rng.weird_f32(-1e5, 1e5),
            );
            let cw = rng.weird_f32(-1e5, 1e5);
            let ch = rng.weird_f32(-1e5, 1e5);
            let offset = rng.weird_f32(-1e5, 1e5);
            let pad = rng.weird_f32(-1e5, 1e5);
            let side = sides[(rng.next_u64() as usize) % sides.len()];
            let align = aligns[(rng.next_u64() as usize) % aligns.len()];

            let out = place_overlay(
                OverlayPlacementInput::new(anchor, (cw, ch), win, side, align, offset)
                    .with_edge_padding(pad)
                    .with_flip_horizontal((rng.next_u64() & 1) != 0)
                    .with_align_side_axis((rng.next_u64() & 2) != 0),
            );
            assert!(out.rect.x.is_finite() && out.rect.y.is_finite());
            assert!(out.rect.w.is_finite() && out.rect.h.is_finite());
            assert!(out.rect.w >= 0.0 && out.rect.h >= 0.0);

            let mid = place_in_the_middle((cw, ch), win, pad);
            assert!(mid.x.is_finite() && mid.y.is_finite() && mid.w.is_finite() && mid.h.is_finite());
            assert!(mid.w >= 0.0 && mid.h >= 0.0);

            let fitted = fit_surface_width(cw, win.w, pad);
            assert!(fitted.is_finite() && fitted >= 0.0);
        }
    }
}
