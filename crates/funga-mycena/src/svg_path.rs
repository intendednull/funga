//! Spec-compliant SVG path `d` parser converting vector commands into `tiny_skia::Path`.
//!
//! Supports `M/m`, `L/l`, `H/h`, `V/v`, `C/c`, `S/s`, `Q/q`, `T/t`, `A/a`, and `Z/z`, including
//! compact numbers (`.5.5`, `1-2`, scientific notation) and compact single-digit arc flags
//! (`a6 6 0 118.49 8.49`). Pure safe Rust (zero panics, zero indexing).

use std::f32::consts::{FRAC_PI_2, PI, TAU};
use tiny_skia::{Path, PathBuilder};

const MAX_PATH_BYTES: usize = 65_536;
const MAX_PATH_COMMANDS: usize = 4_096;

struct PathCursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> PathCursor<'a> {
    fn new(d: &'a str) -> Self {
        let len = d.len().min(MAX_PATH_BYTES);
        Self {
            bytes: d.as_bytes().get(..len).unwrap_or(&[]),
            pos: 0,
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_ws_comma(&mut self) {
        while let Some(b) = self.peek() {
            if matches!(b, b' ' | b'\t' | b'\r' | b'\n' | b',') {
                self.pos = self.pos.saturating_add(1);
            } else {
                break;
            }
        }
    }

    fn peek_cmd(&mut self) -> Option<u8> {
        self.skip_ws_comma();
        let b = self.peek()?;
        if b.is_ascii_alphabetic() { Some(b) } else { None }
    }

    fn read_cmd(&mut self) -> Option<u8> {
        let b = self.peek_cmd()?;
        self.pos = self.pos.saturating_add(1);
        Some(b)
    }

    fn read_num(&mut self) -> Option<f32> {
        self.skip_ws_comma();
        let start = self.pos;
        if let Some(b'+' | b'-') = self.peek() {
            self.pos = self.pos.saturating_add(1);
        }
        let mut has_digits = false;
        while let Some(b) = self.peek() {
            if b.is_ascii_digit() {
                has_digits = true;
                self.pos = self.pos.saturating_add(1);
            } else {
                break;
            }
        }
        if let Some(b'.') = self.peek() {
            self.pos = self.pos.saturating_add(1);
            while let Some(b) = self.peek() {
                if b.is_ascii_digit() {
                    has_digits = true;
                    self.pos = self.pos.saturating_add(1);
                } else {
                    break;
                }
            }
        }
        if !has_digits {
            self.pos = start;
            return None;
        }
        if let Some(b'e' | b'E') = self.peek() {
            let exp_start = self.pos;
            self.pos = self.pos.saturating_add(1);
            if let Some(b'+' | b'-') = self.peek() {
                self.pos = self.pos.saturating_add(1);
            }
            let mut exp_digits = false;
            while let Some(b) = self.peek() {
                if b.is_ascii_digit() {
                    exp_digits = true;
                    self.pos = self.pos.saturating_add(1);
                } else {
                    break;
                }
            }
            if !exp_digits {
                self.pos = exp_start;
            }
        }
        let slice = self.bytes.get(start..self.pos)?;
        let s = std::str::from_utf8(slice).ok()?;
        let val = s.parse::<f32>().ok()?;
        val.is_finite().then_some(val)
    }

    fn read_flag(&mut self) -> Option<bool> {
        self.skip_ws_comma();
        match self.peek()? {
            b'0' => {
                self.pos = self.pos.saturating_add(1);
                Some(false)
            }
            b'1' => {
                self.pos = self.pos.saturating_add(1);
                Some(true)
            }
            _ => None,
        }
    }
}

/// Parse an SVG path `d` attribute into a `tiny_skia::Path` in the path's own coordinate space.
pub fn parse_svg_path(d: &str) -> Option<Path> {
    let mut cur = PathCursor::new(d);
    let mut pb = PathBuilder::new();
    let mut cmd: u8 = 0;
    let mut cx = 0.0_f32;
    let mut cy = 0.0_f32;
    let mut sx = 0.0_f32;
    let mut sy = 0.0_f32;
    let mut last_ctrl_x = 0.0_f32;
    let mut last_ctrl_y = 0.0_f32;
    let mut last_cmd: u8 = 0;
    let mut count = 0_usize;

    while count < MAX_PATH_COMMANDS {
        if let Some(next_c) = cur.read_cmd() {
            cmd = next_c;
        } else if cmd == 0 {
            break;
        } else {
            cur.skip_ws_comma();
            if cur.peek().is_none() {
                break;
            }
        }
        count = count.saturating_add(1);
        let rel = cmd.is_ascii_lowercase();
        let upper = cmd.to_ascii_uppercase();

        match upper {
            b'M' => {
                let Some(dx) = cur.read_num() else { break };
                let Some(dy) = cur.read_num() else { break };
                let x = if rel { cx + dx } else { dx };
                let y = if rel { cy + dy } else { dy };
                pb.move_to(x, y);
                cx = x;
                cy = y;
                sx = x;
                sy = y;
                last_cmd = b'M';
                // Subsequent coordinate pairs implicitly act as LineTo.
                cmd = if rel { b'l' } else { b'L' };
            }
            b'L' => {
                let Some(dx) = cur.read_num() else { break };
                let Some(dy) = cur.read_num() else { break };
                let x = if rel { cx + dx } else { dx };
                let y = if rel { cy + dy } else { dy };
                pb.line_to(x, y);
                cx = x;
                cy = y;
                last_cmd = b'L';
            }
            b'H' => {
                let Some(dx) = cur.read_num() else { break };
                let x = if rel { cx + dx } else { dx };
                pb.line_to(x, cy);
                cx = x;
                last_cmd = b'L';
            }
            b'V' => {
                let Some(dy) = cur.read_num() else { break };
                let y = if rel { cy + dy } else { dy };
                pb.line_to(cx, y);
                cy = y;
                last_cmd = b'L';
            }
            b'C' => {
                let (Some(dx1), Some(dy1), Some(dx2), Some(dy2), Some(dx), Some(dy)) = (
                    cur.read_num(),
                    cur.read_num(),
                    cur.read_num(),
                    cur.read_num(),
                    cur.read_num(),
                    cur.read_num(),
                ) else {
                    break;
                };
                let (x1, y1) = if rel { (cx + dx1, cy + dy1) } else { (dx1, dy1) };
                let (x2, y2) = if rel { (cx + dx2, cy + dy2) } else { (dx2, dy2) };
                let (x, y) = if rel { (cx + dx, cy + dy) } else { (dx, dy) };
                pb.cubic_to(x1, y1, x2, y2, x, y);
                last_ctrl_x = x2;
                last_ctrl_y = y2;
                cx = x;
                cy = y;
                last_cmd = b'C';
            }
            b'S' => {
                let (Some(dx2), Some(dy2), Some(dx), Some(dy)) =
                    (cur.read_num(), cur.read_num(), cur.read_num(), cur.read_num())
                else {
                    break;
                };
                let (x1, y1) = if matches!(last_cmd, b'C' | b'S') {
                    (2.0 * cx - last_ctrl_x, 2.0 * cy - last_ctrl_y)
                } else {
                    (cx, cy)
                };
                let (x2, y2) = if rel { (cx + dx2, cy + dy2) } else { (dx2, dy2) };
                let (x, y) = if rel { (cx + dx, cy + dy) } else { (dx, dy) };
                pb.cubic_to(x1, y1, x2, y2, x, y);
                last_ctrl_x = x2;
                last_ctrl_y = y2;
                cx = x;
                cy = y;
                last_cmd = b'C';
            }
            b'Q' => {
                let (Some(dx1), Some(dy1), Some(dx), Some(dy)) =
                    (cur.read_num(), cur.read_num(), cur.read_num(), cur.read_num())
                else {
                    break;
                };
                let (x1, y1) = if rel { (cx + dx1, cy + dy1) } else { (dx1, dy1) };
                let (x, y) = if rel { (cx + dx, cy + dy) } else { (dx, dy) };
                pb.quad_to(x1, y1, x, y);
                last_ctrl_x = x1;
                last_ctrl_y = y1;
                cx = x;
                cy = y;
                last_cmd = b'Q';
            }
            b'T' => {
                let (Some(dx), Some(dy)) = (cur.read_num(), cur.read_num()) else {
                    break;
                };
                let (x1, y1) = if matches!(last_cmd, b'Q' | b'T') {
                    (2.0 * cx - last_ctrl_x, 2.0 * cy - last_ctrl_y)
                } else {
                    (cx, cy)
                };
                let (x, y) = if rel { (cx + dx, cy + dy) } else { (dx, dy) };
                pb.quad_to(x1, y1, x, y);
                last_ctrl_x = x1;
                last_ctrl_y = y1;
                cx = x;
                cy = y;
                last_cmd = b'Q';
            }
            b'A' => {
                let (Some(rx), Some(ry), Some(x_rot_deg), Some(large_arc), Some(sweep), Some(dx), Some(dy)) = (
                    cur.read_num(),
                    cur.read_num(),
                    cur.read_num(),
                    cur.read_flag(),
                    cur.read_flag(),
                    cur.read_num(),
                    cur.read_num(),
                ) else {
                    break;
                };
                let (x, y) = if rel { (cx + dx, cy + dy) } else { (dx, dy) };
                push_svg_arc(&mut pb, cx, cy, x, y, rx, ry, x_rot_deg, large_arc, sweep);
                cx = x;
                cy = y;
                last_cmd = b'A';
            }
            b'Z' => {
                pb.close();
                cx = sx;
                cy = sy;
                last_cmd = b'Z';
                cmd = 0;
            }
            _ => break,
        }
    }

    pb.finish()
}

/// SVG 1.1 Appendix F.6.5–F.6.6 endpoint-to-center elliptical arc converted into cubic Beziers.
#[allow(clippy::too_many_arguments)]
fn push_svg_arc(
    pb: &mut PathBuilder,
    x1: f32,
    y1: f32,
    x2: f32,
    y2: f32,
    rx_in: f32,
    ry_in: f32,
    phi_deg: f32,
    large_arc: bool,
    sweep: bool,
) {
    if (x1 - x2).abs() < 1e-6 && (y1 - y2).abs() < 1e-6 {
        return;
    }
    let mut rx = rx_in.abs();
    let mut ry = ry_in.abs();
    if rx < 1e-6 || ry < 1e-6 {
        pb.line_to(x2, y2);
        return;
    }

    let phi = (phi_deg % 360.0) * (PI / 180.0);
    let cos_p = phi.cos();
    let sin_p = phi.sin();

    let dx2 = (x1 - x2) * 0.5;
    let dy2 = (y1 - y2) * 0.5;
    let x1p = cos_p * dx2 + sin_p * dy2;
    let y1p = -sin_p * dx2 + cos_p * dy2;

    // F.6.6.3: Ensure radii are large enough.
    let rx_sq = rx * rx;
    let ry_sq = ry * ry;
    let x1p_sq = x1p * x1p;
    let y1p_sq = y1p * y1p;
    let lambda = x1p_sq / rx_sq + y1p_sq / ry_sq;
    if lambda > 1.0 {
        let s = lambda.sqrt();
        rx *= s;
        ry *= s;
    }
    let rx_sq = rx * rx;
    let ry_sq = ry * ry;

    let num = (rx_sq * ry_sq - rx_sq * y1p_sq - ry_sq * x1p_sq).max(0.0);
    let den = (rx_sq * y1p_sq + ry_sq * x1p_sq).max(1e-12);
    let sign = if large_arc == sweep { -1.0 } else { 1.0 };
    let coef = sign * (num / den).sqrt();
    let cxp = coef * (rx * y1p / ry);
    let cyp = coef * (-ry * x1p / rx);

    let cx = cos_p * cxp - sin_p * cyp + (x1 + x2) * 0.5;
    let cy = sin_p * cxp + cos_p * cyp + (y1 + y2) * 0.5;

    let ux = (x1p - cxp) / rx;
    let uy = (y1p - cyp) / ry;
    let vx = (-x1p - cxp) / rx;
    let vy = (-y1p - cyp) / ry;

    let theta1 = vec_angle(1.0, 0.0, ux, uy);
    let mut dtheta = vec_angle(ux, uy, vx, vy);
    if !sweep && dtheta > 0.0 {
        dtheta -= TAU;
    } else if sweep && dtheta < 0.0 {
        dtheta += TAU;
    }
    if !theta1.is_finite() || !dtheta.is_finite() {
        pb.line_to(x2, y2);
        return;
    }

    let segs = ((dtheta.abs() / FRAC_PI_2).ceil() as usize).clamp(1, 8);
    let seg_angle = dtheta / segs as f32;
    let alpha = (4.0 / 3.0) * (seg_angle * 0.25).tan();

    let mut ang = theta1;
    for _ in 0..segs {
        let ang_next = ang + seg_angle;
        let (s1, c1) = ang.sin_cos();
        let (s2, c2) = ang_next.sin_cos();

        let p1x = c1 - alpha * s1;
        let p1y = s1 + alpha * c1;
        let p2x = c2 + alpha * s2;
        let p2y = s2 - alpha * c2;

        let map_pt = |px: f32, py: f32| -> (f32, f32) {
            let ex = rx * px;
            let ey = ry * py;
            (cos_p * ex - sin_p * ey + cx, sin_p * ex + cos_p * ey + cy)
        };
        let (cp1x, cp1y) = map_pt(p1x, p1y);
        let (cp2x, cp2y) = map_pt(p2x, p2y);
        let (ex, ey) = map_pt(c2, s2);
        pb.cubic_to(cp1x, cp1y, cp2x, cp2y, ex, ey);
        ang = ang_next;
    }
}

fn vec_angle(ux: f32, uy: f32, vx: f32, vy: f32) -> f32 {
    let dot = ux * vx + uy * vy;
    let len = ((ux * ux + uy * uy) * (vx * vx + vy * vy)).sqrt().max(1e-12);
    let cos_v = (dot / len).clamp(-1.0, 1.0);
    let ang = cos_v.acos();
    if ux * vy - uy * vx < 0.0 { -ang } else { ang }
}
