//! Exact CPU raster effects matching Chromium/Skia math:
//! - Separable Gaussian alpha blur (`sigma = blur_radius * 0.5`) for CSS `box-shadow`.
//! - CSS Images 3 linear-gradient endpoint geometry (`0deg` = to top, `90deg` = to right).
//! - Blink-matched dashed and dotted border stroke patterns.
//! - Edge fade alpha mask compositing.

use crate::proto::{BorderStyle, EdgeFade};
use std::f32::consts::PI;
use tiny_skia::{Pixmap, PremultipliedColorU8};

const MAX_BLUR_RADIUS: usize = 128;

/// Build a normalized 1D symmetric Gaussian kernel for `sigma` (truncated at `ceil(3.0 * sigma)`).
pub fn build_gaussian_kernel(sigma: f32) -> Vec<f32> {
    if !sigma.is_finite() || sigma <= 0.05 {
        return vec![1.0];
    }
    let radius = ((sigma * 3.0).ceil() as usize).clamp(1, MAX_BLUR_RADIUS);
    let inv_2s2 = 1.0 / (2.0 * sigma * sigma);
    let mut k = Vec::with_capacity(radius * 2 + 1);
    let mut sum = 0.0_f32;
    for i in -(radius as isize)..=(radius as isize) {
        let x = i as f32;
        let w = (-(x * x) * inv_2s2).exp();
        k.push(w);
        sum += w;
    }
    if sum > 0.0 {
        for w in &mut k {
            *w /= sum;
        }
    }
    k
}

/// Apply an exact separable Gaussian blur directly to a single-channel alpha mask (`w * h`).
/// Uses zero-padded boundary conditions matching CSS `box-shadow` in Chromium/Skia.
pub fn blur_alpha_separable(buf: &mut [u8], w: usize, h: usize, sigma: f32) {
    if w == 0 || h == 0 || buf.len() < w.saturating_mul(h) || !sigma.is_finite() || sigma <= 0.05 {
        return;
    }
    let kernel = build_gaussian_kernel(sigma);
    let radius = kernel.len() / 2;
    if radius == 0 {
        return;
    }

    let mut tmp = vec![0.0_f32; w.saturating_mul(h)];

    // Horizontal pass: u8 -> f32
    for y in 0..h {
        let row_off = y.saturating_mul(w);
        for x in 0..w {
            let mut acc = 0.0_f32;
            let k_start = radius.saturating_sub(x);
            let k_end = kernel.len().min(radius.saturating_add(w.saturating_sub(x)));
            for ki in k_start..k_end {
                let sx = x.saturating_add(ki).saturating_sub(radius);
                if let (Some(&kw), Some(&pv)) = (kernel.get(ki), buf.get(row_off.saturating_add(sx))) {
                    acc += kw * f32::from(pv);
                }
            }
            if let Some(dst) = tmp.get_mut(row_off.saturating_add(x)) {
                *dst = acc;
            }
        }
    }

    // Vertical pass: f32 -> u8
    for y in 0..h {
        let k_start = radius.saturating_sub(y);
        let k_end = kernel.len().min(radius.saturating_add(h.saturating_sub(y)));
        let row_off = y.saturating_mul(w);
        for x in 0..w {
            let mut acc = 0.0_f32;
            for ki in k_start..k_end {
                let sy = y.saturating_add(ki).saturating_sub(radius);
                if let (Some(&kw), Some(&pv)) = (kernel.get(ki), tmp.get(sy.saturating_mul(w).saturating_add(x))) {
                    acc += kw * pv;
                }
            }
            if let Some(dst) = buf.get_mut(row_off.saturating_add(x)) {
                *dst = acc.round().clamp(0.0, 255.0) as u8;
            }
        }
    }
}

/// Compute CSS Images 3 §6.1 linear-gradient `(p0, p1)` endpoints for box `(x, y, w, h)` and
/// clockwise angle in degrees (`0deg` = bottom-to-top, `90deg` = left-to-right, `180deg` = top-to-bottom).
pub fn css_linear_gradient_points(x: f32, y: f32, w: f32, h: f32, angle_deg: f32) -> ((f32, f32), (f32, f32)) {
    let rad = angle_deg * (PI / 180.0);
    let dx = rad.sin();
    let dy = -rad.cos();
    let len = (w * dx).abs() + (h * dy).abs();
    let cx = x + w * 0.5;
    let cy = y + h * 0.5;
    let half = len * 0.5;
    ((cx - dx * half, cy - dy * half), (cx + dx * half, cy + dy * half))
}

/// Compute Blink-matched `(dash_array, phase)` for a `Dashed` or `Dotted` border segment of
/// stroke thickness `width` and segment length `side_len`.
///
/// Chromium's `StyledStrokeData::SelectDashLength` uses:
/// - Dashed: `dash = 3*w, gap = 2*w` for `w < 3`, else `dash = 2*w, gap = w`.
/// - Dotted: round dots with period `2*w` (or `1*w` on/off for `w <= 1.5`).
pub fn border_dash_pattern(style: BorderStyle, width: f32, side_len: f32) -> Option<(Vec<f32>, f32)> {
    let w = width.max(0.5);
    match style {
        BorderStyle::Solid => None,
        BorderStyle::Dashed => {
            let (base_dash, base_gap) = if w < 3.0 { (3.0 * w, 2.0 * w) } else { (2.0 * w, w) };
            let period = base_dash + base_gap;
            if side_len > period {
                // Adjust gap symmetrically so both endpoints start/end on a dash (Blink rule).
                let count = ((side_len - base_dash) / period).round().max(1.0);
                let gap = ((side_len - (count + 1.0) * base_dash) / count).max(w * 0.5);
                Some((vec![base_dash, gap], 0.0))
            } else {
                Some((vec![base_dash, base_gap], 0.0))
            }
        }
        BorderStyle::Dotted => {
            if w <= 1.5 {
                Some((vec![w, w], 0.0))
            } else {
                // With butt cap square dots in raster/canvas we match 1:1 on/off pixel period.
                Some((vec![w, w], 0.0))
            }
        }
    }
}

/// Multiply premultiplied pixels inside `pixmap` (bounded to logical region `(rx, ry, rw, rh)`
/// scaled by `scale`) by the linear alpha mask described by `fade`.
pub fn apply_edge_fade_mask(pixmap: &mut Pixmap, x: f32, y: f32, w: f32, h: f32, scale: f32, fade: EdgeFade) {
    let pw = pixmap.width() as usize;
    let ph = pixmap.height() as usize;
    let x0 = (x * scale).floor().clamp(0.0, pw as f32) as usize;
    let y0 = (y * scale).floor().clamp(0.0, ph as f32) as usize;
    let x1 = ((x + w) * scale).ceil().clamp(0.0, pw as f32) as usize;
    let y1 = ((y + h) * scale).ceil().clamp(0.0, ph as f32) as usize;
    if x0 >= x1 || y0 >= y1 {
        return;
    }

    let top_px = (fade.top.max(0.0) * scale).max(0.0);
    let right_px = (fade.right.max(0.0) * scale).max(0.0);
    let bot_px = (fade.bottom.max(0.0) * scale).max(0.0);
    let left_px = (fade.left.max(0.0) * scale).max(0.0);
    let solid = fade.solid_fraction.clamp(0.0, 0.99);

    let ramp = |dist: f32, len: f32| -> f32 {
        if len <= 0.0 || dist >= len {
            return 1.0;
        }
        let s_end = len * solid;
        if dist <= s_end {
            0.0
        } else {
            ((dist - s_end) / (len - s_end).max(1e-4)).clamp(0.0, 1.0)
        }
    };

    let pixels = pixmap.pixels_mut();
    for py in y0..y1 {
        let fy = py as f32 + 0.5 - y * scale;
        let fy_b = (y + h) * scale - (py as f32 + 0.5);
        let ay = ramp(fy, top_px) * ramp(fy_b, bot_px);
        let row_off = py.saturating_mul(pw);
        for px in x0..x1 {
            let fx = px as f32 + 0.5 - x * scale;
            let fx_r = (x + w) * scale - (px as f32 + 0.5);
            let alpha = ay * ramp(fx, left_px) * ramp(fx_r, right_px);
            if alpha >= 0.999 {
                continue;
            }
            if let Some(slot) = pixels.get_mut(row_off.saturating_add(px)) {
                let r = (f32::from(slot.red()) * alpha).round().clamp(0.0, 255.0) as u8;
                let g = (f32::from(slot.green()) * alpha).round().clamp(0.0, 255.0) as u8;
                let b = (f32::from(slot.blue()) * alpha).round().clamp(0.0, 255.0) as u8;
                let a = (f32::from(slot.alpha()) * alpha).round().clamp(0.0, 255.0) as u8;
                if let Some(c) = PremultipliedColorU8::from_rgba(r, g, b, a) {
                    *slot = c;
                }
            }
        }
    }
}
