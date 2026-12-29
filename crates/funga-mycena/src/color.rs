//! RGBA8 color math, strict hex parsing, alpha compositing, WCAG 2.1 contrast, and surface derivation.

use funga_stroma::Codec;
use serde::{Deserialize, Serialize};
use std::fmt;

/// Straight (non-premultiplied) 8-bit sRGB color with alpha.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, Codec)]
pub struct Color {
    pub r: u8,
    pub g: u8,
    pub b: u8,
    pub a: u8,
}

/// Errors produced by strict hex color parsing.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ColorParseError {
    Empty,
    MissingHash,
    InvalidLength(usize),
    InvalidHexDigit { byte: u8, pos: usize },
    TranslucentNotAllowed { alpha: u8 },
}

impl fmt::Display for ColorParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("empty color string; expected #RGB or #RRGGBB"),
            Self::MissingHash => f.write_str("color hex string must start with '#'"),
            Self::InvalidLength(len) => {
                write!(f, "invalid hex color digit count {len}; expected 3, 6, 4, or 8 digits")
            }
            Self::InvalidHexDigit { byte, pos } => {
                write!(f, "invalid hex byte 0x{byte:02x} at position {pos}")
            }
            Self::TranslucentNotAllowed { alpha } => {
                write!(
                    f,
                    "translucent alpha 0x{alpha:02x} is not allowed; expected opaque #RGB or #RRGGBB"
                )
            }
        }
    }
}

impl std::error::Error for ColorParseError {}

impl Color {
    pub const TRANSPARENT: Color = Color { r: 0, g: 0, b: 0, a: 0 };
    pub const WHITE: Color = Color::rgb(255, 255, 255);
    pub const BLACK: Color = Color::rgb(0, 0, 0);

    pub const fn rgb(r: u8, g: u8, b: u8) -> Self {
        Self { r, g, b, a: 255 }
    }

    pub const fn rgba(r: u8, g: u8, b: u8, a: u8) -> Self {
        Self { r, g, b, a }
    }

    pub const fn with_alpha(self, a: u8) -> Self {
        Self { a, ..self }
    }

    pub const fn is_opaque(self) -> bool {
        self.a == 255
    }

    /// Strict opaque hex parser: accepts `#RGB` or `#RRGGBB` only.
    /// Rejects translucent `#RGBA` / `#RRGGBBAA` (`alpha < 0xFF`) with
    /// [`ColorParseError::TranslucentNotAllowed`], and rejects opaque 4/8-digit
    /// forms with [`ColorParseError::InvalidLength`].
    pub fn parse_hex_opaque(s: &str) -> Result<Self, ColorParseError> {
        let parsed = parse_hex_inner(s)?;
        match parsed.digits {
            3 | 6 => Ok(parsed.color),
            4 | 8 if parsed.color.a < 255 => Err(ColorParseError::TranslucentNotAllowed { alpha: parsed.color.a }),
            other => Err(ColorParseError::InvalidLength(other)),
        }
    }

    /// Strict RGBA hex parser: accepts `#RGB`, `#RRGGBB`, `#RGBA`, or `#RRGGBBAA`.
    pub fn parse_hex_rgba(s: &str) -> Result<Self, ColorParseError> {
        Ok(parse_hex_inner(s)?.color)
    }

    /// Format as uppercase `#RRGGBB`.
    pub fn to_hex_rgb(self) -> String {
        format!("#{:02X}{:02X}{:02X}", self.r, self.g, self.b)
    }

    /// Format as uppercase `#RRGGBBAA`.
    pub fn to_hex_rgba(self) -> String {
        format!("#{:02X}{:02X}{:02X}{:02X}", self.r, self.g, self.b, self.a)
    }

    /// Porter-Duff source-over compositing (`self` painted over `dst`).
    pub fn blend_over(self, dst: Color) -> Color {
        if self.a == 255 {
            return self;
        }
        if self.a == 0 {
            return dst;
        }
        let sa = f64::from(self.a) / 255.0;
        let da = f64::from(dst.a) / 255.0;
        let out_a = sa + da * (1.0 - sa);
        if out_a <= 0.0 {
            return Color::TRANSPARENT;
        }
        let blend_ch = |sc: u8, dc: u8| -> u8 {
            let num = f64::from(sc) * sa + f64::from(dc) * da * (1.0 - sa);
            (num / out_a).round().clamp(0.0, 255.0) as u8
        };
        Color {
            r: blend_ch(self.r, dst.r),
            g: blend_ch(self.g, dst.g),
            b: blend_ch(self.b, dst.b),
            a: (out_a * 255.0).round().clamp(0.0, 255.0) as u8,
        }
    }

    /// Linearly interpolate sRGB channels between `self` (`t = 0.0`) and `other` (`t = 1.0`).
    pub fn mix(self, other: Color, t: f32) -> Color {
        let t = if t.is_finite() {
            f64::from(t.clamp(0.0, 1.0))
        } else {
            0.0
        };
        let inv = 1.0 - t;
        let ch = |a: u8, b: u8| -> u8 { (f64::from(a) * inv + f64::from(b) * t).round().clamp(0.0, 255.0) as u8 };
        Color {
            r: ch(self.r, other.r),
            g: ch(self.g, other.g),
            b: ch(self.b, other.b),
            a: ch(self.a, other.a),
        }
    }

    /// WCAG 2.1 relative luminance in `[0.0, 1.0]`.
    pub fn relative_luminance(self) -> f64 {
        let r = srgb_to_linear(self.r);
        let g = srgb_to_linear(self.g);
        let b = srgb_to_linear(self.b);
        0.2126 * r + 0.7152 * g + 0.0722 * b
    }

    /// Returns `true` when relative luminance is below `0.5`.
    pub fn is_dark(self) -> bool {
        self.relative_luminance() < 0.5
    }

    /// WCAG 2.1 contrast ratio in `[1.0, 21.0]`.
    /// If `self` is translucent and `bg` is opaque, composites `self` over `bg` first.
    pub fn contrast_ratio(self, bg: Color) -> f64 {
        let fg = if self.a < 255 && bg.a == 255 {
            self.blend_over(bg)
        } else {
            self
        };
        let l1 = fg.relative_luminance();
        let l2 = bg.relative_luminance();
        let (hi, lo) = if l1 >= l2 { (l1, l2) } else { (l2, l1) };
        (hi + 0.05) / (lo + 0.05)
    }

    /// Adjust `self` toward white or black (whichever yields higher contrast against `bg`)
    /// until `contrast_ratio(bg) >= min_ratio`. Leaves `self` unchanged if it already meets
    /// the threshold or if `min_ratio` is non-finite / `<= 1.0`.
    pub fn ensure_contrast(self, bg: Color, min_ratio: f64) -> Color {
        if !min_ratio.is_finite() || min_ratio <= 1.0 {
            return self;
        }
        let base = if self.a < 255 && bg.a == 255 {
            self.blend_over(bg)
        } else {
            self.with_alpha(255)
        };
        if base.contrast_ratio(bg) >= min_ratio {
            return self;
        }
        let target = if Color::WHITE.contrast_ratio(bg) >= Color::BLACK.contrast_ratio(bg) {
            Color::WHITE
        } else {
            Color::BLACK
        };
        if target.contrast_ratio(bg) < min_ratio {
            return target;
        }
        let mut lo = 0.0_f64;
        let mut hi = 1.0_f64;
        let mut best = target;
        for _ in 0..24 {
            let mid = (lo + hi) * 0.5;
            let cand = base.mix(target, mid as f32).with_alpha(255);
            if cand.contrast_ratio(bg) >= min_ratio {
                best = cand;
                hi = mid;
            } else {
                lo = mid;
            }
        }
        best
    }

    /// Derive a subtle hover fill from a surface color (lightens dark, darkens light).
    pub fn derive_hover(self) -> Color {
        if self.is_dark() {
            self.mix(Color::WHITE, 0.06).with_alpha(self.a)
        } else {
            self.mix(Color::BLACK, 0.05).with_alpha(self.a)
        }
    }

    /// Derive a selected-row surface fill by tinting `self` with a subtle wash of `accent`.
    pub fn derive_selected(self, accent: Color) -> Color {
        let wash = if self.is_dark() { 34_u8 } else { 24_u8 };
        accent
            .with_alpha(wash)
            .blend_over(self.with_alpha(255))
            .with_alpha(self.a)
    }

    /// Derive a subtle secondary foreground from `self` against `bg`, enforcing WCAG AA (`4.5:1`).
    pub fn derive_subtle(self, bg: Color) -> Color {
        let muted = self.mix(bg, 0.35).with_alpha(255);
        muted.ensure_contrast(bg, 4.5)
    }
}

struct ParsedHex {
    color: Color,
    digits: usize,
}

fn hex_nibble(byte: u8, pos: usize) -> Result<u8, ColorParseError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(ColorParseError::InvalidHexDigit { byte, pos }),
    }
}

fn parse_hex_pair(bytes: &[u8], idx: usize) -> Result<u8, ColorParseError> {
    let hi = bytes
        .get(idx)
        .copied()
        .ok_or(ColorParseError::InvalidLength(bytes.len()))?;
    let lo = bytes
        .get(idx.saturating_add(1))
        .copied()
        .ok_or(ColorParseError::InvalidLength(bytes.len()))?;
    Ok((hex_nibble(hi, idx.saturating_add(1))? << 4) | hex_nibble(lo, idx.saturating_add(2))?)
}

fn parse_hex_single(bytes: &[u8], idx: usize) -> Result<u8, ColorParseError> {
    let b = bytes
        .get(idx)
        .copied()
        .ok_or(ColorParseError::InvalidLength(bytes.len()))?;
    let n = hex_nibble(b, idx.saturating_add(1))?;
    Ok((n << 4) | n)
}

fn parse_hex_inner(s: &str) -> Result<ParsedHex, ColorParseError> {
    if s.is_empty() {
        return Err(ColorParseError::Empty);
    }
    let Some(rest) = s.strip_prefix('#') else {
        return Err(ColorParseError::MissingHash);
    };
    let bytes = rest.as_bytes();
    let color = match bytes.len() {
        3 => Color::rgb(
            parse_hex_single(bytes, 0)?,
            parse_hex_single(bytes, 1)?,
            parse_hex_single(bytes, 2)?,
        ),
        4 => Color::rgba(
            parse_hex_single(bytes, 0)?,
            parse_hex_single(bytes, 1)?,
            parse_hex_single(bytes, 2)?,
            parse_hex_single(bytes, 3)?,
        ),
        6 => Color::rgb(
            parse_hex_pair(bytes, 0)?,
            parse_hex_pair(bytes, 2)?,
            parse_hex_pair(bytes, 4)?,
        ),
        8 => Color::rgba(
            parse_hex_pair(bytes, 0)?,
            parse_hex_pair(bytes, 2)?,
            parse_hex_pair(bytes, 4)?,
            parse_hex_pair(bytes, 6)?,
        ),
        other => return Err(ColorParseError::InvalidLength(other)),
    };
    Ok(ParsedHex {
        color,
        digits: bytes.len(),
    })
}

fn srgb_to_linear(channel: u8) -> f64 {
    let c = f64::from(channel) / 255.0;
    if c <= 0.04045 {
        c / 12.92
    } else {
        ((c + 0.055) / 1.055).powf(2.4)
    }
}
