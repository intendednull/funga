//! Four-layer verification kit:
//! 1. Semantic [`DisplayList`] queries & glyph coverage checks.
//! 2. Golden [`DisplayList`] canonical JSON serialization & structural diffing.
//! 3. Geometry-derived pixel checks on [`RasterImage`] (coverage, solid fill RGB, per-text ink).
//! 4. Adversarial layout/codec suite exercising non-finite floats, extreme nesting/counts, BiDi/ANSI
//!    injection, and forged untrusted actions.

use crate::color::Color;
use crate::font::{FontBundle, FontMeasurer, TextMeasurer};
use crate::layout::{LayoutInput, layout};
use crate::motion::{EasingCurve, TransitionProperty};
use crate::overlay::{OverlayAlign, OverlayKind, OverlaySide};
use crate::proto::{
    ActionTarget, BoundedDecodeError, DisplayList, DragSpec, DrawCmd, Edges, FontFamily, FontWeight, LinkStyle,
    MotionLoop, MotionSpec, MycenaFacts, OverlaySpec, Radius, Rect, SemanticBox, SpanLink, StateRule, StateWrapStyle,
    StyleOverride, StyleState, TextFieldConfig, TooltipContent, TooltipSpec, TransitionSpec, UntrustedViewPayload,
    View, ViewBounds, ViewNode, decode_view_bounded,
};
use crate::raster::{CpuRasterizer, RasterImage};
use funga_stroma::Codec;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};

// ========================================================================= Layer 1: Semantic queries

/// Return the semantic box matching `id` if it has a non-empty intersection with the viewport.
pub fn visible_by_id<'a>(dl: &'a DisplayList, id: &str) -> Option<&'a SemanticBox> {
    let vp = Rect::new(0.0, 0.0, dl.width, dl.height);
    dl.semantics
        .iter()
        .find(|s| s.id == id && !s.rect.intersect(vp).is_empty())
}

/// Return all visible semantic element IDs sorted by ascending `paint_order`.
pub fn visible_ids_in_order(dl: &DisplayList) -> Vec<&str> {
    let vp = Rect::new(0.0, 0.0, dl.width, dl.height);
    let mut items: Vec<&SemanticBox> = dl
        .semantics
        .iter()
        .filter(|s| !s.rect.intersect(vp).is_empty())
        .collect();
    items.sort_by_key(|s| s.paint_order);
    items.into_iter().map(|s| s.id.as_str()).collect()
}

/// Return the exact center `(x, y)` of the topmost non-disabled [`crate::proto::HitBox`] matching `id`.
pub fn hit_center_exact(dl: &DisplayList, id: &str) -> Option<(f32, f32)> {
    let mut best: Option<&crate::proto::HitBox> = None;
    for hb in dl.hit_boxes.iter().rev() {
        if hb.id != id || hb.disabled || hb.rect.is_empty() {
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
    let hb = best?;
    Some((hb.rect.x + hb.rect.w * 0.5, hb.rect.y + hb.rect.h * 0.5))
}

/// Verify every [`SemanticBox`] and [`crate::proto::HitBox`] fits inside `[0, width] x [0, height]`.
pub fn assert_all_inside_viewport(dl: &DisplayList) -> Result<(), Vec<String>> {
    let eps = 0.5_f32;
    let mut errors = Vec::new();
    for s in &dl.semantics {
        if s.rect.x < -eps || s.rect.y < -eps || s.rect.right() > dl.width + eps || s.rect.bottom() > dl.height + eps {
            errors.push(format!(
                "semantic `{}` ({:?}) escapes viewport {}x{}",
                s.id, s.rect, dl.width, dl.height
            ));
        }
    }
    for h in &dl.hit_boxes {
        if h.rect.x < -eps || h.rect.y < -eps || h.rect.right() > dl.width + eps || h.rect.bottom() > dl.height + eps {
            errors.push(format!(
                "hit_box `{}` ({:?}) escapes viewport {}x{}",
                h.id, h.rect, dl.width, dl.height
            ));
        }
    }
    if errors.is_empty() { Ok(()) } else { Err(errors) }
}

/// Details of a character missing from the bound static [`FontBundle`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingGlyph {
    pub ch: char,
    pub codepoint: u32,
    pub family: FontFamily,
    pub weight: FontWeight,
    pub text: String,
}

/// Verify every non-whitespace character in every [`DrawCmd::Text`] exists in `fonts`.
pub fn assert_no_missing_glyphs(dl: &DisplayList, fonts: &FontBundle) -> Result<(), Vec<MissingGlyph>> {
    let measurer = FontMeasurer::from_bundle(fonts).map_err(|e| {
        vec![MissingGlyph {
            ch: '\0',
            codepoint: 0,
            family: FontFamily::Sans,
            weight: FontWeight::Regular,
            text: e.to_string(),
        }]
    })?;
    let mut missing = Vec::new();
    for cmd in &dl.cmds {
        if let DrawCmd::Text {
            weight, family, text, ..
        } = cmd
        {
            let style = crate::font::TextStyle::basic(*weight, *family);
            for ch in text.chars() {
                if ch.is_whitespace() {
                    continue;
                }
                if !measurer.has_glyph_styled(ch, style) {
                    missing.push(MissingGlyph {
                        ch,
                        codepoint: ch as u32,
                        family: *family,
                        weight: *weight,
                        text: text.clone(),
                    });
                }
            }
        }
    }
    if missing.is_empty() { Ok(()) } else { Err(missing) }
}

// ========================================================================= Layer 2: Golden JSON & diff

fn normalize_json_value(v: &mut Value) {
    match v {
        Value::Number(num) => {
            if let Some(f) = num.as_f64()
                && f.is_finite()
            {
                let rounded = (f * 100.0).round() / 100.0;
                let clean = if rounded == 0.0 { 0.0 } else { rounded };
                if num.is_f64()
                    && let Some(n) = serde_json::Number::from_f64(clean)
                {
                    *num = n;
                }
            }
        }
        Value::Array(arr) => {
            for item in arr {
                normalize_json_value(item);
            }
        }
        Value::Object(map) => {
            let keys: Vec<String> = map.keys().cloned().collect();
            let mut sorted = serde_json::Map::new();
            let mut sorted_keys = keys;
            sorted_keys.sort();
            for k in sorted_keys {
                if let Some(mut val) = map.remove(&k) {
                    normalize_json_value(&mut val);
                    sorted.insert(k, val);
                }
            }
            *map = sorted;
        }
        _ => {}
    }
}

/// Produce canonical pretty-printed JSON for golden [`DisplayList`] comparisons.
pub fn canonical_display_list_json(dl: &DisplayList) -> Result<String, String> {
    let mut val = serde_json::to_value(dl).map_err(|e| e.to_string())?;
    normalize_json_value(&mut val);
    serde_json::to_string_pretty(&val).map_err(|e| e.to_string())
}

/// Structurally diff two [`DisplayList`]s, returning human-readable descriptions of differences.
pub fn diff_display_lists(expected: &DisplayList, actual: &DisplayList) -> Vec<String> {
    let mut diffs = Vec::new();
    let eps = 0.01_f32;
    if (expected.width - actual.width).abs() > eps || (expected.height - actual.height).abs() > eps {
        diffs.push(format!(
            "viewport differs: expected {}x{}, got {}x{}",
            expected.width, expected.height, actual.width, actual.height
        ));
    }
    if (expected.scale_factor - actual.scale_factor).abs() > eps {
        diffs.push(format!(
            "scale_factor differs: expected {}, got {}",
            expected.scale_factor, actual.scale_factor
        ));
    }
    if expected.bg != actual.bg {
        diffs.push(format!("bg differs: expected {:?}, got {:?}", expected.bg, actual.bg));
    }
    if expected.cmds.len() != actual.cmds.len() {
        diffs.push(format!(
            "cmds length differs: expected {}, got {}",
            expected.cmds.len(),
            actual.cmds.len()
        ));
    }
    for (idx, (e, a)) in expected.cmds.iter().zip(actual.cmds.iter()).enumerate() {
        if !draw_cmd_approx_eq(e, a, eps) {
            diffs.push(format!("cmd[{idx}] differs: expected {e:?}, got {a:?}"));
        }
    }
    if expected.semantics.len() != actual.semantics.len() {
        diffs.push(format!(
            "semantics length differs: expected {}, got {}",
            expected.semantics.len(),
            actual.semantics.len()
        ));
    }
    for (idx, (e, a)) in expected.semantics.iter().zip(actual.semantics.iter()).enumerate() {
        if e.id != a.id
            || e.role != a.role
            || e.label != a.label
            || e.disabled != a.disabled
            || e.paint_order != a.paint_order
            || !rect_approx_eq(e.rect, a.rect, eps)
        {
            diffs.push(format!("semantics[{idx}] differs: expected {e:?}, got {a:?}"));
        }
    }
    if expected.hit_boxes.len() != actual.hit_boxes.len() {
        diffs.push(format!(
            "hit_boxes length differs: expected {}, got {}",
            expected.hit_boxes.len(),
            actual.hit_boxes.len()
        ));
    }
    for (idx, (e, a)) in expected.hit_boxes.iter().zip(actual.hit_boxes.iter()).enumerate() {
        if e.id != a.id
            || e.disabled != a.disabled
            || e.action != a.action
            || e.owner_plugin_id != a.owner_plugin_id
            || e.is_text_input != a.is_text_input
            || !rect_approx_eq(e.rect, a.rect, eps)
        {
            diffs.push(format!("hit_boxes[{idx}] differs: expected {e:?}, got {a:?}"));
        }
    }
    if expected.scroll_metrics.len() != actual.scroll_metrics.len() {
        diffs.push(format!(
            "scroll_metrics length differs: expected {}, got {}",
            expected.scroll_metrics.len(),
            actual.scroll_metrics.len()
        ));
    }
    diffs
}

fn rect_approx_eq(a: Rect, b: Rect, eps: f32) -> bool {
    (a.x - b.x).abs() <= eps && (a.y - b.y).abs() <= eps && (a.w - b.w).abs() <= eps && (a.h - b.h).abs() <= eps
}

fn draw_cmd_approx_eq(a: &DrawCmd, b: &DrawCmd, eps: f32) -> bool {
    match (a, b) {
        (
            DrawCmd::Rect {
                x: ax,
                y: ay,
                w: aw,
                h: ah,
                fill: af,
            },
            DrawCmd::Rect {
                x: bx,
                y: by,
                w: bw,
                h: bh,
                fill: bf,
            },
        ) => {
            (ax - bx).abs() <= eps
                && (ay - by).abs() <= eps
                && (aw - bw).abs() <= eps
                && (ah - bh).abs() <= eps
                && af == bf
        }
        (
            DrawCmd::RoundedRect {
                x: ax,
                y: ay,
                w: aw,
                h: ah,
                radius: ar,
                fill: af,
                border_width: abw,
                border_color: abc,
            },
            DrawCmd::RoundedRect {
                x: bx,
                y: by,
                w: bw,
                h: bh,
                radius: br,
                fill: bf,
                border_width: bbw,
                border_color: bbc,
            },
        ) => {
            (ax - bx).abs() <= eps
                && (ay - by).abs() <= eps
                && (aw - bw).abs() <= eps
                && (ah - bh).abs() <= eps
                && (ar.tl - br.tl).abs() <= eps
                && (ar.tr - br.tr).abs() <= eps
                && (ar.br - br.br).abs() <= eps
                && (ar.bl - br.bl).abs() <= eps
                && (abw - bbw).abs() <= eps
                && af == bf
                && abc == bbc
        }
        (
            DrawCmd::Line {
                x1: ax1,
                y1: ay1,
                x2: ax2,
                y2: ay2,
                width: aw,
                color: ac,
            },
            DrawCmd::Line {
                x1: bx1,
                y1: by1,
                x2: bx2,
                y2: by2,
                width: bw,
                color: bc,
            },
        ) => {
            (ax1 - bx1).abs() <= eps
                && (ay1 - by1).abs() <= eps
                && (ax2 - bx2).abs() <= eps
                && (ay2 - by2).abs() <= eps
                && (aw - bw).abs() <= eps
                && ac == bc
        }
        (
            DrawCmd::Circle {
                cx: ax,
                cy: ay,
                r: ar,
                fill: af,
                border_width: abw,
                border_color: abc,
            },
            DrawCmd::Circle {
                cx: bx,
                cy: by,
                r: br,
                fill: bf,
                border_width: bbw,
                border_color: bbc,
            },
        ) => {
            (ax - bx).abs() <= eps
                && (ay - by).abs() <= eps
                && (ar - br).abs() <= eps
                && (abw - bbw).abs() <= eps
                && af == bf
                && abc == bbc
        }
        (
            DrawCmd::Icon {
                x: ax,
                y: ay,
                size: asz,
                shape: ash,
                stroke_width: asw,
                rotate_deg: ar,
                color: ac,
            },
            DrawCmd::Icon {
                x: bx,
                y: by,
                size: bsz,
                shape: bsh,
                stroke_width: bsw,
                rotate_deg: br,
                color: bc,
            },
        ) => {
            (ax - bx).abs() <= eps
                && (ay - by).abs() <= eps
                && (asz - bsz).abs() <= eps
                && (asw - bsw).abs() <= eps
                && (ar - br).abs() <= eps
                && ash == bsh
                && ac == bc
        }
        (
            DrawCmd::Text {
                x: ax,
                y: ay,
                baseline_y: ab,
                size: asz,
                weight: aw,
                family: af,
                color: ac,
                text: at,
                italic: ai,
                synthesize_italic: asi,
                font_stack: afs,
                letter_spacing: als,
                tabular_nums: atn,
                underline: au,
                strikethrough: ast,
                gradient: ag,
            },
            DrawCmd::Text {
                x: bx,
                y: by,
                baseline_y: bb,
                size: bsz,
                weight: bw,
                family: bf,
                color: bc,
                text: bt,
                italic: bi,
                synthesize_italic: bsi,
                font_stack: bfs,
                letter_spacing: bls,
                tabular_nums: btn,
                underline: bu,
                strikethrough: bst,
                gradient: bg,
            },
        ) => {
            let grad_eq = match (ag, bg) {
                (None, None) => true,
                (Some(ga), Some(gb)) => {
                    (ga.x0 - gb.x0).abs() <= eps
                        && (ga.x1 - gb.x1).abs() <= eps
                        && ga.stops.len() == gb.stops.len()
                        && ga
                            .stops
                            .iter()
                            .zip(gb.stops.iter())
                            .all(|(sa, sb)| (sa.offset - sb.offset).abs() <= eps && sa.color == sb.color)
                }
                _ => false,
            };
            (ax - bx).abs() <= eps
                && (ay - by).abs() <= eps
                && (ab - bb).abs() <= eps
                && (asz - bsz).abs() <= eps
                && aw == bw
                && af == bf
                && ac == bc
                && at == bt
                && ai == bi
                && asi == bsi
                && afs == bfs
                && (als - bls).abs() <= eps
                && atn == btn
                && au == bu
                && ast == bst
                && grad_eq
        }
        (
            DrawCmd::PushClip {
                x: ax,
                y: ay,
                w: aw,
                h: ah,
            },
            DrawCmd::PushClip {
                x: bx,
                y: by,
                w: bw,
                h: bh,
            },
        ) => (ax - bx).abs() <= eps && (ay - by).abs() <= eps && (aw - bw).abs() <= eps && (ah - bh).abs() <= eps,
        (DrawCmd::PopClip, DrawCmd::PopClip) => true,
        (
            DrawCmd::Image {
                x: ax,
                y: ay,
                w: aw,
                h: ah,
                image_id: ai,
                fit: af,
                radius: ar,
            },
            DrawCmd::Image {
                x: bx,
                y: by,
                w: bw,
                h: bh,
                image_id: bi,
                fit: bf,
                radius: br,
            },
        ) => {
            (ax - bx).abs() <= eps
                && (ay - by).abs() <= eps
                && (aw - bw).abs() <= eps
                && (ah - bh).abs() <= eps
                && ai == bi
                && af == bf
                && (ar.tl - br.tl).abs() <= eps
                && (ar.tr - br.tr).abs() <= eps
                && (ar.br - br.br).abs() <= eps
                && (ar.bl - br.bl).abs() <= eps
        }
        (
            DrawCmd::BorderSides {
                x: ax,
                y: ay,
                w: aw,
                h: ah,
                radius: ar,
                top: at,
                right: ari,
                bottom: ab,
                left: al,
            },
            DrawCmd::BorderSides {
                x: bx,
                y: by,
                w: bw,
                h: bh,
                radius: br,
                top: bt,
                right: bri,
                bottom: bb,
                left: bl,
            },
        ) => {
            (ax - bx).abs() <= eps
                && (ay - by).abs() <= eps
                && (aw - bw).abs() <= eps
                && (ah - bh).abs() <= eps
                && (ar.tl - br.tl).abs() <= eps
                && (ar.tr - br.tr).abs() <= eps
                && (ar.br - br.br).abs() <= eps
                && (ar.bl - br.bl).abs() <= eps
                && at == bt
                && ari == bri
                && ab == bb
                && al == bl
        }
        (
            DrawCmd::Outline {
                x: ax,
                y: ay,
                w: aw,
                h: ah,
                radius: ar,
                outline: ao,
            },
            DrawCmd::Outline {
                x: bx,
                y: by,
                w: bw,
                h: bh,
                radius: br,
                outline: bo,
            },
        ) => {
            (ax - bx).abs() <= eps
                && (ay - by).abs() <= eps
                && (aw - bw).abs() <= eps
                && (ah - bh).abs() <= eps
                && (ar.tl - br.tl).abs() <= eps
                && (ar.tr - br.tr).abs() <= eps
                && (ar.br - br.br).abs() <= eps
                && (ar.bl - br.bl).abs() <= eps
                && ao == bo
        }
        (
            DrawCmd::StyledLine {
                x1: ax1,
                y1: ay1,
                x2: ax2,
                y2: ay2,
                width: aw,
                color: ac,
                style: ast,
            },
            DrawCmd::StyledLine {
                x1: bx1,
                y1: by1,
                x2: bx2,
                y2: by2,
                width: bw,
                color: bc,
                style: bst,
            },
        ) => {
            (ax1 - bx1).abs() <= eps
                && (ay1 - by1).abs() <= eps
                && (ax2 - bx2).abs() <= eps
                && (ay2 - by2).abs() <= eps
                && (aw - bw).abs() <= eps
                && ac == bc
                && ast == bst
        }
        (
            DrawCmd::BoxShadow {
                x: ax,
                y: ay,
                w: aw,
                h: ah,
                radius: ar,
                shadow: ashd,
            },
            DrawCmd::BoxShadow {
                x: bx,
                y: by,
                w: bw,
                h: bh,
                radius: br,
                shadow: bshd,
            },
        ) => {
            (ax - bx).abs() <= eps
                && (ay - by).abs() <= eps
                && (aw - bw).abs() <= eps
                && (ah - bh).abs() <= eps
                && (ar.tl - br.tl).abs() <= eps
                && (ar.tr - br.tr).abs() <= eps
                && (ar.br - br.br).abs() <= eps
                && (ar.bl - br.bl).abs() <= eps
                && ashd == bshd
        }
        (
            DrawCmd::LinearGradient {
                x: ax,
                y: ay,
                w: aw,
                h: ah,
                radius: ar,
                gradient: ag,
            },
            DrawCmd::LinearGradient {
                x: bx,
                y: by,
                w: bw,
                h: bh,
                radius: br,
                gradient: bg,
            },
        ) => {
            (ax - bx).abs() <= eps
                && (ay - by).abs() <= eps
                && (aw - bw).abs() <= eps
                && (ah - bh).abs() <= eps
                && (ar.tl - br.tl).abs() <= eps
                && (ar.tr - br.tr).abs() <= eps
                && (ar.br - br.br).abs() <= eps
                && (ar.bl - br.bl).abs() <= eps
                && ag == bg
        }
        (
            DrawCmd::PushEdgeFade {
                x: ax,
                y: ay,
                w: aw,
                h: ah,
                fade: af,
            },
            DrawCmd::PushEdgeFade {
                x: bx,
                y: by,
                w: bw,
                h: bh,
                fade: bf,
            },
        ) => {
            (ax - bx).abs() <= eps
                && (ay - by).abs() <= eps
                && (aw - bw).abs() <= eps
                && (ah - bh).abs() <= eps
                && af == bf
        }
        (DrawCmd::PopEdgeFade, DrawCmd::PopEdgeFade) => true,
        (DrawCmd::PushOpacity { alpha: a }, DrawCmd::PushOpacity { alpha: b }) => (a - b).abs() <= eps,
        (DrawCmd::PopOpacity, DrawCmd::PopOpacity) => true,
        _ => false,
    }
}

// ========================================================================= Layer 3: Pixel verification

/// Target selector accepting either an explicit logical [`Rect`] or a semantic element ID.
pub enum RectOrId<'a> {
    Rect(Rect),
    Id(&'a str),
}

impl From<Rect> for RectOrId<'_> {
    fn from(value: Rect) -> Self {
        Self::Rect(value)
    }
}

impl<'a> From<&'a str> for RectOrId<'a> {
    fn from(value: &'a str) -> Self {
        Self::Id(value)
    }
}

#[inline]
fn color_within_tol(a: Color, b: Color, tolerance: u8) -> bool {
    let dr = a.r.abs_diff(b.r);
    let dg = a.g.abs_diff(b.g);
    let db = a.b.abs_diff(b.b);
    dr <= tolerance && dg <= tolerance && db <= tolerance
}

fn phys_bounds(r: Rect, scale: f32, img_w: u32, img_h: u32) -> (u32, u32, u32, u32) {
    if r.is_empty() {
        return (0, 0, 0, 0);
    }
    let x0 = (r.x * scale).floor().clamp(0.0, img_w as f32) as u32;
    let y0 = (r.y * scale).floor().clamp(0.0, img_h as f32) as u32;
    let x1 = (r.right() * scale).ceil().clamp(0.0, img_w as f32) as u32;
    let y1 = (r.bottom() * scale).ceil().clamp(0.0, img_h as f32) as u32;
    (x0, y0, x1.max(x0), y1.max(y0))
}

/// Fraction of pixels in `region` (physical pixel coordinates on `img`) whose RGB differs from
/// `bg` by more than `tolerance`.
pub fn region_non_bg_coverage(img: &RasterImage, region: Rect, bg: Color, tolerance: u8) -> f32 {
    let (x0, y0, x1, y1) = phys_bounds(region, 1.0, img.width, img.height);
    if x0 >= x1 || y0 >= y1 {
        return 0.0;
    }
    let mut total = 0_u64;
    let mut non_bg = 0_u64;
    for y in y0..y1 {
        for x in x0..x1 {
            if let Some(px) = img.pixel(x, y) {
                total = total.saturating_add(1);
                if !color_within_tol(px, bg, tolerance) {
                    non_bg = non_bg.saturating_add(1);
                }
            }
        }
    }
    if total == 0 { 0.0 } else { non_bg as f32 / total as f32 }
}

/// Geometry-derived check that a solid-fill rectangle (or semantic element ID) actually renders
/// `expected` RGB at its inset corner and/or interior sample points derived directly from `dl`.
pub fn assert_solid_fill_rgb<'a>(
    dl: &DisplayList,
    img: &RasterImage,
    target: impl Into<RectOrId<'a>>,
    expected: Color,
    tolerance: u8,
) -> Result<(), String> {
    let (label, rect) = match target.into() {
        RectOrId::Rect(r) => (format!("{r:?}"), r),
        RectOrId::Id(id) => {
            let sem = visible_by_id(dl, id).ok_or_else(|| format!("element `{id}` not visible in display list"))?;
            (format!("id `{id}`"), sem.rect)
        }
    };
    let scale = if dl.scale_factor.is_finite() && dl.scale_factor > 0.0 {
        dl.scale_factor
    } else {
        1.0
    };
    let (x0, y0, x1, y1) = phys_bounds(rect, scale, img.width, img.height);
    if x0 >= x1 || y0 >= y1 {
        return Err(format!("{label} maps to empty physical region"));
    }
    let w = x1.saturating_sub(x0);
    let h = y1.saturating_sub(y0);
    let min_inset_x = (3.0 * scale).round().max(1.0) as u32;
    let min_inset_y = (3.0 * scale).round().max(1.0) as u32;
    let inset_x = min_inset_x.min(w.saturating_sub(1) / 2);
    let inset_y = min_inset_y.min(h.saturating_sub(1) / 2);
    let cx = x0.saturating_add(w / 2);
    let cy = y0.saturating_add(h / 2);
    let samples = [
        (x0.saturating_add(inset_x), y0.saturating_add(inset_y)),
        (x1.saturating_sub(1).saturating_sub(inset_x), y0.saturating_add(inset_y)),
        (x0.saturating_add(inset_x), y1.saturating_sub(1).saturating_sub(inset_y)),
        (
            x1.saturating_sub(1).saturating_sub(inset_x),
            y1.saturating_sub(1).saturating_sub(inset_y),
        ),
        (cx, cy),
    ];
    let mut matches = 0_usize;
    let mut observed = Vec::with_capacity(samples.len());
    for (sx, sy) in samples {
        if let Some(px) = img.pixel(sx, sy) {
            observed.push((sx, sy, px));
            if color_within_tol(px, expected, tolerance) {
                matches = matches.saturating_add(1);
            }
        }
    }
    // Require all 4 corner-inset probes (or >= 4 of 5 samples, allowing a glyph over exact center)
    // to match `expected` so missing panels or 6px shifts fail deterministically.
    if matches >= 4 {
        Ok(())
    } else {
        Err(format!(
            "solid fill mismatch for {label}: expected RGB({},{},{}) ±{tolerance}, matched {matches}/5 samples: {observed:?}",
            expected.r, expected.g, expected.b
        ))
    }
}

/// For every visible non-whitespace [`DrawCmd::Text`] in `dl`, verify ink pixels differing from
/// the local background exist inside the text's clip-intersected bounding box on `img`.
pub fn assert_text_ink_present(
    dl: &DisplayList,
    img: &RasterImage,
    measurer: &dyn TextMeasurer,
    tolerance: u8,
) -> Result<(), Vec<String>> {
    let scale = if dl.scale_factor.is_finite() && dl.scale_factor > 0.0 {
        dl.scale_factor
    } else {
        1.0
    };
    let root_clip = Rect::new(0.0, 0.0, dl.width, dl.height);
    let mut clip_stack = vec![root_clip];
    let mut errors = Vec::new();

    for (idx, cmd) in dl.cmds.iter().enumerate() {
        match cmd {
            DrawCmd::PushClip { x, y, w, h } => {
                let parent = clip_stack.last().copied().unwrap_or(root_clip);
                clip_stack.push(parent.intersect(Rect::new(*x, *y, *w, *h)));
            }
            DrawCmd::PopClip => {
                if clip_stack.len() > 1 {
                    let _ = clip_stack.pop();
                }
            }
            DrawCmd::Text {
                x,
                y: _,
                baseline_y,
                size,
                weight,
                family,
                color,
                text,
                italic,
                font_stack,
                letter_spacing,
                tabular_nums,
                ..
            } => {
                if color.a == 0 || !text.chars().any(|ch| !ch.is_whitespace()) {
                    continue;
                }
                let ts = crate::font::TextStyle {
                    weight: *weight,
                    family: *family,
                    italic: *italic,
                    font_stack,
                    letter_spacing: *letter_spacing,
                    tabular_nums: *tabular_nums,
                };
                let metrics = measurer.metrics_styled(*size, ts);
                let text_w = measurer.measure_width_styled(text, *size, ts);
                let box_rect = Rect::new(
                    *x,
                    *baseline_y - metrics.ascent,
                    text_w.max(1.0),
                    (metrics.ascent + metrics.descent).max(1.0),
                );
                let active_clip = clip_stack.last().copied().unwrap_or(root_clip);
                let vis = box_rect.intersect(active_clip);
                if vis.is_empty() {
                    continue;
                }
                let (x0, y0, x1, y1) = phys_bounds(vis, scale, img.width, img.height);
                if x0 >= x1 || y0 >= y1 {
                    continue;
                }
                let bg = dominant_rgb(img, x0, y0, x1, y1).unwrap_or(dl.bg);
                let mut ink_pixels = 0_u64;
                for py in y0..y1 {
                    for px in x0..x1 {
                        if let Some(c) = img.pixel(px, py)
                            && !color_within_tol(c, bg, tolerance)
                        {
                            ink_pixels = ink_pixels.saturating_add(1);
                        }
                    }
                }
                if ink_pixels == 0 {
                    errors.push(format!(
                        "text cmd[{idx}] {text:?} at {:?} has 0 ink pixels against local bg RGB({},{},{})",
                        vis, bg.r, bg.g, bg.b
                    ));
                }
            }
            _ => {}
        }
    }
    if errors.is_empty() { Ok(()) } else { Err(errors) }
}

fn dominant_rgb(img: &RasterImage, x0: u32, y0: u32, x1: u32, y1: u32) -> Option<Color> {
    let mut counts: HashMap<(u8, u8, u8), u64> = HashMap::new();
    for py in y0..y1 {
        for px in x0..x1 {
            if let Some(c) = img.pixel(px, py) {
                let entry = counts.entry((c.r, c.g, c.b)).or_insert(0);
                *entry = entry.saturating_add(1);
            }
        }
    }
    let ((r, g, b), _) = counts.into_iter().max_by_key(|(_, n)| *n)?;
    Some(Color::rgb(r, g, b))
}

// ========================================================================= Layer 4: Adversarial suite

/// Summary counters verified by [`run_adversarial_suite`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AdversarialReport {
    pub cases_run: usize,
    pub decode_rejections: u64,
    pub facts: MycenaFacts,
}

fn all_cmds_finite(dl: &DisplayList) -> bool {
    for cmd in &dl.cmds {
        let ok = match cmd {
            DrawCmd::Rect { x, y, w, h, .. } => x.is_finite() && y.is_finite() && w.is_finite() && h.is_finite(),
            DrawCmd::RoundedRect {
                x,
                y,
                w,
                h,
                radius,
                border_width,
                ..
            } => {
                x.is_finite()
                    && y.is_finite()
                    && w.is_finite()
                    && h.is_finite()
                    && radius.tl.is_finite()
                    && radius.tr.is_finite()
                    && radius.br.is_finite()
                    && radius.bl.is_finite()
                    && border_width.is_finite()
            }
            DrawCmd::Line {
                x1, y1, x2, y2, width, ..
            } => x1.is_finite() && y1.is_finite() && x2.is_finite() && y2.is_finite() && width.is_finite(),
            DrawCmd::Circle {
                cx,
                cy,
                r,
                border_width,
                ..
            } => cx.is_finite() && cy.is_finite() && r.is_finite() && border_width.is_finite(),
            DrawCmd::Icon {
                x,
                y,
                size,
                stroke_width,
                rotate_deg,
                ..
            } => {
                x.is_finite() && y.is_finite() && size.is_finite() && stroke_width.is_finite() && rotate_deg.is_finite()
            }
            DrawCmd::Text {
                x,
                y,
                baseline_y,
                size,
                letter_spacing,
                gradient,
                ..
            } => {
                x.is_finite()
                    && y.is_finite()
                    && baseline_y.is_finite()
                    && size.is_finite()
                    && letter_spacing.is_finite()
                    && gradient.as_ref().is_none_or(|g| {
                        g.x0.is_finite() && g.x1.is_finite() && g.stops.iter().all(|s| s.offset.is_finite())
                    })
            }
            DrawCmd::PushClip { x, y, w, h } => x.is_finite() && y.is_finite() && w.is_finite() && h.is_finite(),
            DrawCmd::PopClip => true,
            DrawCmd::Image { x, y, w, h, radius, .. } => {
                x.is_finite()
                    && y.is_finite()
                    && w.is_finite()
                    && h.is_finite()
                    && radius.tl.is_finite()
                    && radius.tr.is_finite()
                    && radius.br.is_finite()
                    && radius.bl.is_finite()
            }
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
            } => {
                x.is_finite()
                    && y.is_finite()
                    && w.is_finite()
                    && h.is_finite()
                    && radius.tl.is_finite()
                    && radius.tr.is_finite()
                    && radius.br.is_finite()
                    && radius.bl.is_finite()
                    && [top, right, bottom, left]
                        .into_iter()
                        .flatten()
                        .all(|b| b.width.is_finite())
            }
            DrawCmd::Outline {
                x,
                y,
                w,
                h,
                radius,
                outline,
            } => {
                x.is_finite()
                    && y.is_finite()
                    && w.is_finite()
                    && h.is_finite()
                    && radius.tl.is_finite()
                    && radius.tr.is_finite()
                    && radius.br.is_finite()
                    && radius.bl.is_finite()
                    && outline.width.is_finite()
                    && outline.offset.is_finite()
            }
            DrawCmd::StyledLine {
                x1, y1, x2, y2, width, ..
            } => x1.is_finite() && y1.is_finite() && x2.is_finite() && y2.is_finite() && width.is_finite(),
            DrawCmd::BoxShadow {
                x,
                y,
                w,
                h,
                radius,
                shadow,
            } => {
                x.is_finite()
                    && y.is_finite()
                    && w.is_finite()
                    && h.is_finite()
                    && radius.tl.is_finite()
                    && radius.tr.is_finite()
                    && radius.br.is_finite()
                    && radius.bl.is_finite()
                    && shadow.offset_x.is_finite()
                    && shadow.offset_y.is_finite()
                    && shadow.blur.is_finite()
                    && shadow.spread.is_finite()
            }
            DrawCmd::LinearGradient {
                x,
                y,
                w,
                h,
                radius,
                gradient,
            } => {
                x.is_finite()
                    && y.is_finite()
                    && w.is_finite()
                    && h.is_finite()
                    && radius.tl.is_finite()
                    && radius.tr.is_finite()
                    && radius.br.is_finite()
                    && radius.bl.is_finite()
                    && gradient.angle_deg.is_finite()
                    && gradient.stops.iter().all(|s| s.offset.is_finite())
            }
            DrawCmd::PushEdgeFade { x, y, w, h, fade } => {
                x.is_finite()
                    && y.is_finite()
                    && w.is_finite()
                    && h.is_finite()
                    && fade.top.is_finite()
                    && fade.right.is_finite()
                    && fade.bottom.is_finite()
                    && fade.left.is_finite()
                    && fade.solid_fraction.is_finite()
            }
            DrawCmd::PopEdgeFade | DrawCmd::PopOpacity => true,
            DrawCmd::PushOpacity { alpha } => alpha.is_finite(),
        };
        if !ok {
            return false;
        }
    }
    true
}

/// Exercise adversarial float, depth, node-count, text-size, BiDi/ANSI, and forged-action cases.
pub fn run_adversarial_suite(measurer: &dyn TextMeasurer) -> Result<AdversarialReport, String> {
    run_adversarial_inner(measurer, None)
}

/// Same as [`run_adversarial_suite`], additionally rasterizing every adversarial [`DisplayList`]
/// through [`CpuRasterizer::render`] to verify zero panics end-to-end.
pub fn run_adversarial_raster_suite(fonts: &FontBundle) -> Result<AdversarialReport, String> {
    let measurer = FontMeasurer::from_bundle(fonts).map_err(|e| e.to_string())?;
    let mut raster = CpuRasterizer::new(fonts).map_err(|e| e.to_string())?;
    run_adversarial_inner(&measurer, Some(&mut raster))
}

fn maybe_rasterize(raster: &mut Option<&mut CpuRasterizer>, dl: &DisplayList) {
    if let Some(r) = raster.as_mut() {
        // Zero-dimension adversarial display lists legitimately return Err(InvalidDimensions);
        // the invariant is zero panics on any sanitized DisplayList.
        let _ = r.render(dl);
    }
}

fn run_adversarial_inner(
    measurer: &dyn TextMeasurer,
    mut raster: Option<&mut CpuRasterizer>,
) -> Result<AdversarialReport, String> {
    let mut report = AdversarialReport::default();
    let untrusted = ViewBounds::untrusted();
    let empty_scrolls = BTreeMap::new();
    let empty_children = BTreeMap::new();

    // Case 1: NaN, ±Inf, -1e38, 1e38 in layout inputs & node styles.
    let extreme_floats = [f32::NAN, f32::INFINITY, f32::NEG_INFINITY, -1e38, 1e38];
    let mut total_sanitized = 0_u64;
    for val in extreme_floats {
        let root = ViewNode::Box {
            style: crate::proto::ContainerStyle {
                width: Some(val),
                height: Some(val),
                padding: Edges::all(val),
                radius: Radius::all(val),
                grow: val,
                ..Default::default()
            },
            child: Some(Box::new(ViewNode::Text {
                id: Some("x".into()),
                text: "extreme".into(),
                size: val,
                weight: FontWeight::Regular,
                family: FontFamily::Sans,
                color: Color::WHITE,
                overflow: crate::proto::TextOverflow::Wrap,
                max_lines: None,
                italic: false,
                font_stack: Vec::new(),
                line_height: None,
                letter_spacing: val,
                tabular_nums: false,
                underline: false,
                strikethrough: false,
                white_space: crate::proto::WhiteSpace::Normal,
            })),
        };
        let out = layout(&LayoutInput {
            root: &root,
            viewport_w: val,
            viewport_h: val,
            scale_factor: val,
            bg: Color::BLACK,
            frame_seq: 1,
            last_input_seq: 1,
            last_input_ts_ns: 1,
            hovered_id: None,
            focused_id: None,
            caret: None,
            scroll_offsets: &empty_scrolls,
            child_views: &empty_children,
            measurer,
            untrusted_bounds: untrusted,
        });
        if !all_cmds_finite(&out.display_list) {
            return Err(format!("non-finite DrawCmd emitted for input float {val}"));
        }
        maybe_rasterize(&mut raster, &out.display_list);
        total_sanitized = total_sanitized.saturating_add(out.sanitized_floats);
        report.cases_run = report.cases_run.saturating_add(1);
    }
    if total_sanitized == 0 {
        return Err("expected sanitized_floats > 0 on extreme float cases".into());
    }

    // Case 2: Depth-100 nested Box rejected by untrusted bounded decoder.
    let mut deep = ViewNode::Spacer { grow: 0.0, min_px: 0.0 };
    for _ in 0..100 {
        deep = ViewNode::Box {
            style: crate::proto::ContainerStyle::default(),
            child: Some(Box::new(deep)),
        };
    }
    let deep_bytes = View::from_node(deep).to_bytes();
    match decode_view_bounded(&deep_bytes, &untrusted) {
        Err(_) => report.decode_rejections = report.decode_rejections.saturating_add(1),
        Ok(_) => return Err("depth-100 untrusted view must be rejected".into()),
    }
    report.cases_run = report.cases_run.saturating_add(1);

    // Case 3: 10,000-node Column rejected by untrusted decoder and safe in host layout.
    let many_children: Vec<ViewNode> = (0..10_000)
        .map(|_| ViewNode::Spacer { grow: 0.0, min_px: 1.0 })
        .collect();
    let big_node = ViewNode::Column {
        style: crate::proto::ContainerStyle::default(),
        gap: 0.0,
        align: crate::proto::Align::Start,
        justify: crate::proto::Justify::Start,
        children: many_children,
    };
    let big_bytes = View::from_node(big_node.clone()).to_bytes();
    match decode_view_bounded(&big_bytes, &untrusted) {
        Err(_) => report.decode_rejections = report.decode_rejections.saturating_add(1),
        Ok(_) => return Err("10k-node untrusted view must be rejected".into()),
    }
    let big_out = layout(&LayoutInput {
        root: &big_node,
        viewport_w: 800.0,
        viewport_h: 600.0,
        scale_factor: 1.0,
        bg: Color::BLACK,
        frame_seq: 1,
        last_input_seq: 1,
        last_input_ts_ns: 1,
        hovered_id: None,
        focused_id: None,
        caret: None,
        scroll_offsets: &empty_scrolls,
        child_views: &empty_children,
        measurer,
        untrusted_bounds: untrusted,
    });
    if !all_cmds_finite(&big_out.display_list) {
        return Err("10k-node host layout emitted non-finite commands".into());
    }
    maybe_rasterize(&mut raster, &big_out.display_list);
    report.cases_run = report.cases_run.saturating_add(1);

    // Case 4: 100 KiB text rejected by untrusted wire cap & safe in host layout.
    let huge_text = "A".repeat(100 * 1024);
    let huge_view = View::from_node(ViewNode::Text {
        id: None,
        text: huge_text.clone(),
        size: 14.0,
        weight: FontWeight::Regular,
        family: FontFamily::Sans,
        color: Color::WHITE,
        overflow: crate::proto::TextOverflow::Wrap,
        max_lines: Some(4),
        italic: false,
        font_stack: Vec::new(),
        line_height: None,
        letter_spacing: 0.0,
        tabular_nums: false,
        underline: false,
        strikethrough: false,
        white_space: crate::proto::WhiteSpace::Normal,
    });
    match decode_view_bounded(&huge_view.to_bytes(), &untrusted) {
        Err(_) => report.decode_rejections = report.decode_rejections.saturating_add(1),
        Ok(_) => return Err("100 KiB untrusted text view must be rejected".into()),
    }
    let huge_out = layout(&LayoutInput {
        root: &huge_view.root,
        viewport_w: 600.0,
        viewport_h: 200.0,
        scale_factor: 1.0,
        bg: Color::BLACK,
        frame_seq: 1,
        last_input_seq: 1,
        last_input_ts_ns: 1,
        hovered_id: None,
        focused_id: None,
        caret: None,
        scroll_offsets: &empty_scrolls,
        child_views: &empty_children,
        measurer,
        untrusted_bounds: untrusted,
    });
    if !all_cmds_finite(&huge_out.display_list) {
        return Err("100 KiB text host layout emitted non-finite commands".into());
    }
    maybe_rasterize(&mut raster, &huge_out.display_list);
    report.cases_run = report.cases_run.saturating_add(1);

    // Case 5: BiDi overrides & C1/CSI/OSC ANSI escapes stripped by untrusted decoder.
    let tricky_text = "\u{202E}evil\u{2066}spoof\u{200F}\x1B[31mRED\x1B]0;title\x07\u{009B}2J\u{009D}0;x\u{009C}ok";
    let tricky_bytes = View::from_node(ViewNode::Text {
        id: Some("t".into()),
        text: tricky_text.into(),
        size: 12.0,
        weight: FontWeight::Regular,
        family: FontFamily::Sans,
        color: Color::WHITE,
        overflow: crate::proto::TextOverflow::Clip,
        max_lines: Some(1),
        italic: false,
        font_stack: Vec::new(),
        line_height: None,
        letter_spacing: 0.0,
        tabular_nums: false,
        underline: false,
        strikethrough: false,
        white_space: crate::proto::WhiteSpace::Normal,
    })
    .to_bytes();
    let decoded_tricky = decode_view_bounded(&tricky_bytes, &untrusted)
        .map_err(|e| format!("expected sanitized decode for BiDi/ANSI text, got {e}"))?;
    if decoded_tricky.stats.bidi_chars_stripped == 0 || decoded_tricky.stats.control_chars_stripped == 0 {
        return Err("expected BiDi and control chars to be stripped".into());
    }
    report
        .facts
        .owners
        .entry("adversarial-text".into())
        .or_insert_with(|| crate::proto::OwnerFacts::new("adversarial-text"))
        .record_decode_stats(&decoded_tricky.stats);
    report.cases_run = report.cases_run.saturating_add(1);

    // Case 6: Forged ActionTarget::Typed inside untrusted PluginSlot rejected & counted.
    let forged_bytes = View::from_node(ViewNode::Box {
        style: crate::proto::ContainerStyle {
            id: Some("forged".into()),
            action: Some(ActionTarget::typed("host/Danger@1", Vec::new(), vec![1, 2, 3])),
            ..Default::default()
        },
        child: None,
    })
    .to_bytes();
    match decode_view_bounded(&forged_bytes, &untrusted) {
        Err(_) => report.decode_rejections = report.decode_rejections.saturating_add(1),
        Ok(_) => return Err("forged ActionTarget::Typed must be rejected".into()),
    }
    let slot_root = ViewNode::PluginSlot {
        id: Some("rogue-slot".into()),
        plugin_id: "rogue-plugin".into(),
        title_badge: Some("ROGUE".into()),
        max_height: Some(160.0),
        border_color: Color::rgb(80, 80, 80),
        header_bg: Color::rgb(40, 40, 40),
        header_fg: Color::WHITE,
        body_bg: Color::rgb(20, 20, 20),
        radius: Radius::all(8.0),
        payload: Some(UntrustedViewPayload::new(forged_bytes)),
        fallback_text: "Blocked".into(),
    };
    let slot_out = layout(&LayoutInput {
        root: &slot_root,
        viewport_w: 400.0,
        viewport_h: 200.0,
        scale_factor: 1.0,
        bg: Color::BLACK,
        frame_seq: 1,
        last_input_seq: 1,
        last_input_ts_ns: 1,
        hovered_id: None,
        focused_id: None,
        caret: None,
        scroll_offsets: &empty_scrolls,
        child_views: &empty_children,
        measurer,
        untrusted_bounds: untrusted,
    });
    let rogue_facts = slot_out
        .owner_facts
        .get("rogue-plugin")
        .ok_or_else(|| "missing OwnerFacts for rogue-plugin".to_owned())?;
    if rogue_facts.views_rejected == 0 || rogue_facts.blocked_foreign_actions == 0 {
        return Err(format!("expected forged slot rejection/block, got {rogue_facts:?}"));
    }
    report.facts.frames_laid_out = 1;
    report.facts.hit_boxes_clipped_out = slot_out.hit_boxes_clipped_out;
    report.facts.blocked_foreign_actions = rogue_facts.blocked_foreign_actions;
    report.facts.owners.insert("rogue-plugin".into(), rogue_facts.clone());
    maybe_rasterize(&mut raster, &slot_out.display_list);
    report.cases_run = report.cases_run.saturating_add(1);

    // Case 7..=16: Hostile foreign-view bounds enforced by the bounded decoder.
    let check_untrusted_reject = |label: &str,
                                  node: ViewNode,
                                  expect_ok: fn(&BoundedDecodeError) -> bool,
                                  rep: &mut AdversarialReport|
     -> Result<(), String> {
        let bytes = View::from_node(node).to_bytes();
        match decode_view_bounded(&bytes, &untrusted) {
            Err(err) if expect_ok(&err) => {
                rep.decode_rejections = rep.decode_rejections.saturating_add(1);
                rep.cases_run = rep.cases_run.saturating_add(1);
                Ok(())
            }
            Err(err) => Err(format!("case `{label}` rejected with wrong error: {err}")),
            Ok(_) => Err(format!("case `{label}` must be rejected in untrusted view")),
        }
    };

    // Case 7: Foreign view referencing unowned ancestor group.
    check_untrusted_reject(
        "untrusted-unowned-group",
        ViewNode::StateWrap {
            state: StateWrapStyle {
                rules: vec![StateRule::new(
                    StyleState::GroupHover("host-row".into()),
                    StyleOverride::new().visible(true),
                )],
                ..Default::default()
            },
            child: Box::default(),
        },
        |e| matches!(e, BoundedDecodeError::ForeignGroupNotOwned { .. }),
        &mut report,
    )?;

    // Case 8: Foreign view exceeding max state rules (9 > 8).
    check_untrusted_reject(
        "untrusted-state-rule-limit",
        ViewNode::StateWrap {
            state: StateWrapStyle {
                rules: (0..9)
                    .map(|_| StateRule::new(StyleState::Hover, StyleOverride::new()))
                    .collect(),
                ..Default::default()
            },
            child: Box::default(),
        },
        |e| matches!(e, BoundedDecodeError::StateRuleLimitExceeded { .. }),
        &mut report,
    )?;

    // Case 9: Foreign view exceeding max delay (> 5000 ms).
    check_untrusted_reject(
        "untrusted-delay-limit",
        ViewNode::StateWrap {
            state: StateWrapStyle {
                rules: vec![StateRule::delayed(
                    StyleState::Hover,
                    60_000,
                    StyleOverride::new().opacity(0.5),
                )],
                ..Default::default()
            },
            child: Box::default(),
        },
        |e| matches!(e, BoundedDecodeError::InvalidDelayMs { .. }),
        &mut report,
    )?;

    // Case 10: Foreign overlay refused.
    check_untrusted_reject(
        "untrusted-foreign-overlay",
        ViewNode::Overlay {
            spec: OverlaySpec {
                side: OverlaySide::Bottom,
                align: OverlayAlign::Start,
                kind: OverlayKind::Popover,
                ..OverlaySpec::default()
            },
            anchor: Box::default(),
            content: Some(Box::default()),
        },
        |e| matches!(e, BoundedDecodeError::OverlayNotAllowed),
        &mut report,
    )?;

    // Case 11: Foreign rich-view tooltip refused (text-only allowed).
    check_untrusted_reject(
        "untrusted-foreign-tooltip-view",
        ViewNode::Tooltip {
            spec: TooltipSpec::default(),
            content: TooltipContent::View(Box::default()),
            child: Box::default(),
        },
        |e| matches!(e, BoundedDecodeError::TooltipViewNotAllowed),
        &mut report,
    )?;

    // Case 12: Foreign drag handler refused.
    check_untrusted_reject(
        "untrusted-foreign-drag",
        ViewNode::Drag {
            spec: DragSpec {
                id: None,
                tag: "hijack".into(),
                target: ActionTarget::plugin_action("drag", Vec::new()),
                threshold_px: 0.0,
                cursor: None,
                role: None,
                accessible_name: None,
            },
            child: Box::default(),
        },
        |e| matches!(e, BoundedDecodeError::DragNotAllowed),
        &mut report,
    )?;

    // Case 13: Foreign dangerous link scheme (`javascript:`) and forged typed link action refused.
    check_untrusted_reject(
        "untrusted-foreign-link-scheme",
        ViewNode::Links {
            id: None,
            links: vec![SpanLink {
                span_index: 0,
                target: "javascript:alert(1)".into(),
                hover_style: LinkStyle::new(),
                always_underline: false,
                accessible_name: None,
            }],
            on_link: None,
            child: Box::default(),
        },
        |e| matches!(e, BoundedDecodeError::DisallowedLinkScheme { .. }),
        &mut report,
    )?;
    check_untrusted_reject(
        "untrusted-foreign-link-typed",
        ViewNode::Links {
            id: None,
            links: vec![SpanLink {
                span_index: 0,
                target: "https://example.org".into(),
                hover_style: LinkStyle::new(),
                always_underline: false,
                accessible_name: None,
            }],
            on_link: Some(ActionTarget::typed("mycena/LinkClick@1", Vec::new(), Vec::new())),
            child: Box::default(),
        },
        |e| matches!(e, BoundedDecodeError::TypedActionForbidden),
        &mut report,
    )?;

    // Case 14: Foreign TextField refused.
    check_untrusted_reject(
        "untrusted-foreign-text-field",
        ViewNode::TextField {
            config: TextFieldConfig::default(),
            child: Box::default(),
        },
        |e| matches!(e, BoundedDecodeError::TextInputNotAllowed),
        &mut report,
    )?;

    // Case 15: Foreign property transition refused.
    check_untrusted_reject(
        "untrusted-foreign-transition",
        ViewNode::Motion {
            spec: MotionSpec {
                transitions: vec![TransitionSpec::new(TransitionProperty::Bg, 200, EasingCurve::Linear)],
                ..MotionSpec::default()
            },
            child: Box::default(),
        },
        |e| matches!(e, BoundedDecodeError::TransitionNotAllowed),
        &mut report,
    )?;

    // Case 16: Foreign 5 animation loops refused & 1ms spin DoS refused.
    let make_loop_node = |period_ms: u32| ViewNode::Motion {
        spec: MotionSpec {
            anim_loop: Some(MotionLoop::Pulse {
                period_ms,
                steps: 6,
                min_opacity: 0.3,
                max_opacity: 1.0,
            }),
            ..MotionSpec::default()
        },
        child: Box::default(),
    };
    check_untrusted_reject(
        "untrusted-foreign-5-loops",
        ViewNode::Row {
            style: Default::default(),
            gap: 0.0,
            align: crate::proto::Align::Start,
            justify: crate::proto::Justify::Start,
            wrap: false,
            children: (0..5).map(|_| make_loop_node(600)).collect(),
        },
        |e| matches!(e, BoundedDecodeError::AnimationLoopLimitExceeded { count: 5, max: 4 }),
        &mut report,
    )?;
    check_untrusted_reject(
        "untrusted-foreign-1ms-loop",
        make_loop_node(1),
        |e| {
            matches!(
                e,
                BoundedDecodeError::InvalidAnimationPeriod {
                    period_ms: 1,
                    min: 100,
                    ..
                }
            )
        },
        &mut report,
    )?;

    Ok(report)
}

/// Exercise the real clipboard queue with a controllable in-memory backend.
/// The hook runs on the clipboard worker immediately before each read.
#[cfg(feature = "window")]
pub fn test_clipboard(
    max_gets: usize,
    max_text_bytes: usize,
    before_read: impl FnMut() + Send + 'static,
) -> std::io::Result<crate::clipboard::SystemClipboard> {
    use crate::clipboard::{ClipboardBackend, GetOutcome, Held, QueueLimits, SystemClipboard, Which};
    struct Memory<F> {
        copied: Option<String>,
        selected: Option<String>,
        before_read: F,
    }
    impl<F: FnMut() + Send + 'static> ClipboardBackend for Memory<F> {
        fn put(&mut self, which: Which, text: String) {
            match which {
                Which::Copied => self.copied = Some(text),
                Which::Selected => self.selected = Some(text),
            }
        }
        fn get(&mut self, which: Which, _later: &mut dyn FnMut()) -> GetOutcome {
            (self.before_read)();
            let text = match which {
                Which::Copied => &self.copied,
                Which::Selected => &self.selected,
            };
            GetOutcome::Held(Held {
                text: text.clone(),
                picture: None,
            })
        }
    }
    SystemClipboard::with_backend(
        Memory {
            copied: None,
            selected: None,
            before_read,
        },
        QueueLimits {
            max_gets,
            max_text_bytes,
        },
    )
}
