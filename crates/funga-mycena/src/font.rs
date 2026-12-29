//! Explicit 4-face static font bundle, kerned text metrics matching Chrome, wrapping, ellipsis,
//! and missing-glyph verification. Zero environment or filesystem scanning.

use crate::emoji;
#[cfg(feature = "fonts")]
use crate::face::Face;
use crate::proto::{FontFamily, FontWeight, WhiteSpace};
use std::fmt;
#[cfg(not(target_arch = "wasm32"))]
use std::path::Path;
use std::sync::Arc;
#[cfg(feature = "fonts")]
use std::{
    collections::HashMap,
    sync::{Mutex, OnceLock},
};
use unicode_segmentation::UnicodeSegmentation;

/// Errors produced when loading or parsing a static [`FontBundle`].
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum FontError {
    Io {
        path: String,
        message: String,
    },
    Parse {
        face: &'static str,
        message: String,
    },
    NoSystemFonts {
        missing: &'static str,
        searched: Vec<String>,
    },
}

impl fmt::Debug for FontError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for FontError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { path, message } => write!(f, "failed to read font `{path}`: {message}"),
            Self::Parse { face, message } => write!(f, "failed to parse `{face}` font: {message}"),
            Self::NoSystemFonts { missing, searched } => {
                write!(
                    f,
                    "no system {missing} font found (searched {}); install a sans-serif and monospace font such as DejaVu or Liberation, or pass `.fonts(...)` to `funga_mycena::window(...)`",
                    if searched.is_empty() {
                        "fontconfig and standard system directories".to_owned()
                    } else {
                        searched.join(", ")
                    }
                )
            }
        }
    }
}

impl std::error::Error for FontError {}

/// The bytes of a font, shared by everyone who draws or measures with it: read, built in, or mapped.
#[derive(Clone)]
pub struct FontBytes(Arc<dyn AsRef<[u8]> + Send + Sync>);

impl FontBytes {
    pub fn new(bytes: impl AsRef<[u8]> + Send + Sync + 'static) -> Self {
        Self(Arc::new(bytes))
    }

    pub fn as_slice(&self) -> &[u8] {
        (*self.0).as_ref()
    }
}

impl From<Vec<u8>> for FontBytes {
    fn from(bytes: Vec<u8>) -> Self {
        Self::new(bytes)
    }
}

impl fmt::Debug for FontBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FontBytes({})", self.as_slice().len())
    }
}

/// Metadata and raw font bytes for one static TTF/OTF face registered in a [`FontBundle`].
#[derive(Debug, Clone)]
pub struct FontFaceSpec {
    pub role: FontFamily,
    pub family_name: String,
    pub weight: FontWeight,
    pub italic: bool,
    pub bytes: FontBytes,
    /// The font's index in a font collection (`0` for single-face files).
    pub index: u32,
}

/// Text style bundle used by style-aware metrics and CSS Fonts Level 4 §5.2 matching.
#[derive(Debug, Clone, Copy, Default)]
pub struct TextStyle<'a> {
    pub weight: FontWeight,
    pub family: FontFamily,
    pub italic: bool,
    pub font_stack: &'a [String],
    pub letter_spacing: f32,
    pub tabular_nums: bool,
}

impl<'a> TextStyle<'a> {
    pub const fn basic(weight: FontWeight, family: FontFamily) -> Self {
        Self {
            weight,
            family,
            italic: false,
            font_stack: &[],
            letter_spacing: 0.0,
            tabular_nums: false,
        }
    }
}

/// Explicit 4-face base static TTF/OTF byte bundle plus optional extra faces (weights/italics/named families).
#[derive(Debug, Clone)]
pub struct FontBundle {
    pub regular: FontBytes,
    pub bold: FontBytes,
    pub mono: FontBytes,
    pub mono_bold: FontBytes,
    pub faces: Vec<FontFaceSpec>,
    pub placing: LetterPlacing,
    /// For letters that none of the asked-for fonts has.
    pub others: OtherFonts,
}

/// The fonts of the system in its own order, opened one by one as letters are missing. `n` counts from 0;
/// `None` ends the list. A font that cannot be opened gives no bytes of use and is passed over.
pub trait FontList: Send + Sync {
    fn font(&self, n: usize) -> Option<(FontBytes, u32)>;

    /// The font of a family, if the system has that family; for [`LOCAL`]. It is asked once for each.
    fn family(&self, _name: &str, _bold: bool, _italic: bool) -> Option<(FontBytes, u32)> {
        None
    }

    /// Fonts with emoji in colour, the best first. The first that can be read is taken for all of them.
    fn emoji(&self, _n: usize) -> Option<(FontBytes, u32)> {
        None
    }
}

/// Before a family's name in a stack: take it as the system has it, which is asked when the name first comes up. A
/// name without it stands for a face of the [`FontBundle`] and for nothing else.
pub const LOCAL: &str = "local:";

#[derive(Clone, Default)]
pub struct OtherFonts(Option<Arc<dyn FontList>>);

impl OtherFonts {
    pub fn new(list: impl FontList + 'static) -> Self {
        Self(Some(Arc::new(list)))
    }
}

impl fmt::Debug for OtherFonts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OtherFonts({})", self.0.is_some())
    }
}

/// Where letters may stand. It is the host's to say, once, for measuring and drawing alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LetterPlacing {
    /// On quarters of a pixel, each as wide as the font says: Chrome without a window, and at higher scales.
    #[default]
    Quarter,
    /// On whole pixels, and as many wide: what a browser does at scale 1 on a desk that does not allow for more.
    Whole,
}

impl FontBundle {
    pub fn from_bytes(
        regular: impl Into<FontBytes>,
        bold: impl Into<FontBytes>,
        mono: impl Into<FontBytes>,
        mono_bold: impl Into<FontBytes>,
    ) -> Self {
        Self {
            regular: regular.into(),
            bold: bold.into(),
            mono: mono.into(),
            mono_bold: mono_bold.into(),
            faces: Vec::new(),
            placing: LetterPlacing::default(),
            others: OtherFonts::default(),
        }
    }

    pub fn add_face(mut self, role: FontFamily, weight: FontWeight, italic: bool, bytes: impl Into<FontBytes>) -> Self {
        let family_name = match role {
            FontFamily::Sans => "sans".to_owned(),
            FontFamily::Mono => "mono".to_owned(),
        };
        self.faces.push(FontFaceSpec {
            role,
            family_name,
            weight,
            italic,
            bytes: bytes.into(),
            index: 0,
        });
        self
    }

    pub fn add_named_face(
        mut self,
        family_name: impl Into<String>,
        role: FontFamily,
        weight: FontWeight,
        italic: bool,
        bytes: impl Into<FontBytes>,
    ) -> Self {
        self.faces.push(FontFaceSpec {
            role,
            family_name: family_name.into(),
            weight,
            italic,
            bytes: bytes.into(),
            index: 0,
        });
        self
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn from_paths(regular: &Path, bold: &Path, mono: &Path, mono_bold: &Path) -> Result<Self, FontError> {
        let read = |p: &Path| -> Result<Vec<u8>, FontError> {
            std::fs::read(p).map_err(|e| FontError::Io {
                path: p.display().to_string(),
                message: e.to_string(),
            })
        };
        Ok(Self::from_bytes(
            read(regular)?,
            read(bold)?,
            read(mono)?,
            read(mono_bold)?,
        ))
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn add_named_face_path(
        self,
        family_name: impl Into<String>,
        role: FontFamily,
        weight: FontWeight,
        italic: bool,
        path: &Path,
    ) -> Result<Self, FontError> {
        let bytes = std::fs::read(path).map_err(|e| FontError::Io {
            path: path.display().to_string(),
            message: e.to_string(),
        })?;
        Ok(self.add_named_face(family_name, role, weight, italic, bytes))
    }

    pub fn bytes(&self, weight: FontWeight, family: FontFamily) -> &[u8] {
        let is_bold = weight.as_u16() >= 600;
        match (family, is_bold) {
            (FontFamily::Sans, false) => self.regular.as_slice(),
            (FontFamily::Sans, true) => self.bold.as_slice(),
            (FontFamily::Mono, false) => self.mono.as_slice(),
            (FontFamily::Mono, true) => self.mono_bold.as_slice(),
        }
    }
}

/// CSS Fonts Level 4 §5.2 weight selection returning whether candidate `cand_w` beats `cur_w`
/// for `target_w` (`100..=900`). Pure stack comparison (zero heap allocations).
fn css_weight_better(target_w: u16, cand_w: u16, cur_w: u16) -> bool {
    let w = target_w.clamp(100, 900);
    if cur_w == w {
        return false;
    }
    if cand_w == w {
        return true;
    }
    let rank = |cw: u16| -> (u8, u16) {
        if (400..=500).contains(&w) {
            if cw > w && cw <= 500 {
                (0, cw)
            } else if cw < w {
                (1, 1000 - cw)
            } else {
                (2, cw)
            }
        } else if w < 400 {
            if cw < w { (0, 1000 - cw) } else { (1, cw) }
        } else if cw > w {
            (0, cw)
        } else {
            (1, 1000 - cw)
        }
    };
    rank(cand_w) < rank(cur_w)
}

/// Metadata entry kept alongside a loaded font face for CSS Fonts Level 4 §5.2 resolution.
#[derive(Debug, Clone)]
pub struct FaceMeta {
    pub role: FontFamily,
    pub family_name: String,
    pub weight: u16,
    pub italic: bool,
}

/// Resolve `(face_index, synthesize_italic)` from `metas` using CSS Fonts Level 4 §5.2 rules
/// with zero heap allocations.
pub fn resolve_face_meta(
    metas: &[FaceMeta],
    role: FontFamily,
    font_stack: &[String],
    weight: FontWeight,
    italic: bool,
) -> (usize, bool) {
    let target_w = weight.as_u16();
    let pick = |predicate: &dyn Fn(&FaceMeta) -> bool| -> Option<(usize, bool)> {
        let mut best_same: Option<(usize, u16)> = None;
        let mut best_other: Option<(usize, u16)> = None;
        for (i, m) in metas.iter().enumerate() {
            if !predicate(m) {
                continue;
            }
            if m.italic == italic {
                if best_same.is_none_or(|(_, cw)| css_weight_better(target_w, m.weight, cw)) {
                    best_same = Some((i, m.weight));
                }
            } else if best_other.is_none_or(|(_, cw)| css_weight_better(target_w, m.weight, cw)) {
                best_other = Some((i, m.weight));
            }
        }
        if let Some((idx, _)) = best_same {
            Some((idx, false))
        } else {
            best_other.map(|(idx, _)| (idx, italic))
        }
    };

    // 1. Try named font stack entries in priority order.
    for raw_name in font_stack {
        let needle = raw_name.trim().trim_matches('"').trim_matches('\'');
        if needle.is_empty() {
            continue;
        }
        if let Some(res) = pick(&|m| m.family_name.eq_ignore_ascii_case(needle)) {
            return res;
        }
    }

    // 2. Fallback to the role bucket (Sans / Mono).
    if let Some(res) = pick(&|m| m.role == role) {
        return res;
    }

    (0, italic && metas.first().is_some_and(|m| !m.italic))
}

/// Vertical line metrics in logical pixels (`descent` is a positive magnitude below baseline).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FontMetrics {
    pub ascent: f32,
    pub descent: f32,
    pub line_height: f32,
}

impl FontMetrics {
    pub const ZERO: FontMetrics = FontMetrics {
        ascent: 0.0,
        descent: 0.0,
        line_height: 0.0,
    };
}

/// Text measurement contract shared by layout and glyph-presence verification.
pub trait TextMeasurer {
    fn metrics(&self, size: f32, weight: FontWeight, family: FontFamily) -> FontMetrics;
    fn advance_char(&self, ch: char, size: f32, weight: FontWeight, family: FontFamily) -> f32;

    /// Horizontal kerning adjustment between `prev` and `next` at `size` logical px.
    /// Monospace faces have no kerning pairs and return `0.0`.
    fn kern(&self, _prev: char, _next: char, _size: f32, _weight: FontWeight, _family: FontFamily) -> f32 {
        0.0
    }

    fn kern_styled(&self, prev: char, next: char, size: f32, style: TextStyle<'_>) -> f32 {
        if style.tabular_nums && (prev.is_ascii_digit() || next.is_ascii_digit()) {
            return 0.0;
        }
        self.kern(prev, next, size, style.weight, style.family)
    }

    /// Total horizontal advance with font kerning enabled (matching `<canvas>` `fontKerning = "normal"`).
    fn measure_width(&self, text: &str, size: f32, weight: FontWeight, family: FontFamily) -> f32 {
        let mut total = 0.0_f32;
        let mut prev: Option<char> = None;
        for ch in text.chars() {
            if let Some(p) = prev {
                total += self.kern(p, ch, size, weight, family);
            }
            total += self.advance_char(ch, size, weight, family);
            prev = Some(ch);
        }
        total.max(0.0)
    }

    /// How far the pen moves over what a reader takes for one letter (a grapheme cluster), its spacing with it. An
    /// emoji of several characters is as wide as its picture, not as they are.
    fn letter_width(&self, letter: &str, size: f32, style: TextStyle<'_>) -> f32 {
        self.measure_width_styled(letter, size, style)
    }

    fn has_glyph(&self, ch: char, weight: FontWeight, family: FontFamily) -> bool;

    /// Resolve whether the selected face requires synthetic oblique slanting (`italic == true`
    /// when no true italic/oblique face is loaded for the matched family).
    fn resolve_italic(&self, _style: TextStyle<'_>) -> bool {
        false
    }

    fn metrics_styled(&self, size: f32, style: TextStyle<'_>) -> FontMetrics {
        self.metrics(size, style.weight, style.family)
    }

    fn advance_char_styled(&self, ch: char, size: f32, style: TextStyle<'_>) -> f32 {
        if style.tabular_nums && ch.is_ascii_digit() {
            let mut max_w = 0.0_f32;
            for d in '0'..='9' {
                max_w = max_w.max(self.advance_char(d, size, style.weight, style.family));
            }
            return max_w;
        }
        self.advance_char(ch, size, style.weight, style.family)
    }

    fn measure_width_styled(&self, text: &str, size: f32, style: TextStyle<'_>) -> f32 {
        let ls = if style.letter_spacing.is_finite() {
            style.letter_spacing
        } else {
            0.0
        };
        let mut total = 0.0_f32;
        let mut prev: Option<char> = None;
        for ch in text.chars() {
            if let Some(p) = prev {
                total += self.kern_styled(p, ch, size, style);
            }
            total += self.advance_char_styled(ch, size, style) + ls;
            prev = Some(ch);
        }
        total.max(0.0)
    }

    fn has_glyph_styled(&self, ch: char, style: TextStyle<'_>) -> bool {
        self.has_glyph(ch, style.weight, style.family)
    }

    /// Return deduplicated printable characters in `text` that lack a glyph in the face or its fallbacks.
    fn missing_glyphs(&self, text: &str, weight: FontWeight, family: FontFamily) -> Vec<char> {
        let style = TextStyle::basic(weight, family);
        let mut missing = Vec::new();
        for ch in text.chars() {
            if matches!(ch, '\n' | '\r' | '\t') {
                continue;
            }
            if !self.has_glyph_styled(ch, style) && !missing.contains(&ch) {
                missing.push(ch);
            }
        }
        missing
    }

    fn assert_glyphs_present(&self, text: &str, weight: FontWeight, family: FontFamily) -> Result<(), Vec<char>> {
        let missing = self.missing_glyphs(text, weight, family);
        if missing.is_empty() { Ok(()) } else { Err(missing) }
    }
}

#[inline]
fn clean_font_size(size: f32) -> f32 {
    if size.is_finite() && size > 0.0 {
        size.min(512.0)
    } else {
        0.0
    }
}

/// Deterministic fallback measurer for `no-default-features` and `wasm32` checks.
#[derive(Debug, Clone, Copy, Default)]
pub struct FixedFallbackMeasurer;

impl TextMeasurer for FixedFallbackMeasurer {
    fn metrics(&self, size: f32, _weight: FontWeight, _family: FontFamily) -> FontMetrics {
        let s = clean_font_size(size);
        if s == 0.0 {
            return FontMetrics::ZERO;
        }
        FontMetrics {
            ascent: s * 0.80,
            descent: s * 0.22,
            line_height: s * 1.35,
        }
    }

    fn advance_char(&self, ch: char, size: f32, weight: FontWeight, family: FontFamily) -> f32 {
        let s = clean_font_size(size);
        if s == 0.0 {
            return 0.0;
        }
        if is_cjk_breakable(ch) {
            return s;
        }
        let ratio = match (family, weight.as_u16() >= 600) {
            (FontFamily::Mono, _) => 0.60,
            (FontFamily::Sans, true) => 0.58,
            (FontFamily::Sans, false) => 0.54,
        };
        match ch {
            ' ' => s * 0.30,
            'i' | 'l' | '!' | '.' | ',' | ':' | ';' | '|' if family == FontFamily::Sans => s * 0.28,
            'm' | 'w' | 'M' | 'W' if family == FontFamily::Sans => s * 0.80,
            _ => s * ratio,
        }
    }

    fn has_glyph(&self, ch: char, _weight: FontWeight, _family: FontFamily) -> bool {
        ch.is_ascii_graphic() || ch == ' ' || matches!(ch, '…' | '•' | '·' | '×' | '—' | '–')
    }
}

/// Measures with the fonts of a bundle, kerned.
#[cfg(feature = "fonts")]
pub struct FontMeasurer {
    first: Face,
    faces: Vec<Face>,
    metas: Vec<FaceMeta>,
    placing: LetterPlacing,
    others: OtherFonts,
    /// Those of `others` that have been opened; `None` for one that could not be.
    opened: Vec<OnceLock<Option<Face>>>,
    /// Which face has a letter that the asked-for one lacks, for each asked before.
    found: Mutex<HashMap<char, Option<usize>>>,
    /// Faces of families that were asked for by [`LOCAL`], numbered after `opened`.
    locals: Vec<OnceLock<Face>>,
    /// By family, bold, italic: which of `locals` it is.
    local_index: Mutex<HashMap<(String, bool, bool), Option<usize>>>,
    /// The font for emoji, numbered after `locals`.
    emoji: OnceLock<Option<Face>>,
    /// The glyphs of each emoji asked for.
    sequences: Mutex<HashMap<String, Arc<[u32]>>>,
}

/// So many faces of families that a person named; each family has up to four.
#[cfg(feature = "fonts")]
const MAX_LOCALS: usize = 128;

/// So many fonts of the system are looked through for a letter.
#[cfg(feature = "fonts")]
const MAX_OTHERS: usize = 256;

/// So many fonts with emoji are tried.
#[cfg(feature = "fonts")]
const MAX_EMOJI_FONTS: usize = 16;

/// So many emoji are known before they are looked up anew; Unicode has some 4,000.
#[cfg(feature = "fonts")]
const MAX_SEQUENCES: usize = 8_192;

#[cfg(feature = "fonts")]
impl FontMeasurer {
    pub fn from_bundle(bundle: &FontBundle) -> Result<Self, FontError> {
        let load = |bytes: &FontBytes, index: u32, face: &'static str| {
            Face::new(bytes, index).map_err(|message| FontError::Parse { face, message })
        };
        let base = [
            (&bundle.regular, "regular", FontFamily::Sans, 400),
            (&bundle.bold, "bold", FontFamily::Sans, 700),
            (&bundle.mono, "mono", FontFamily::Mono, 400),
            (&bundle.mono_bold, "mono_bold", FontFamily::Mono, 700),
        ];
        let mut faces = Vec::with_capacity(4 + bundle.faces.len());
        let mut metas = Vec::with_capacity(4 + bundle.faces.len());
        for (bytes, name, role, weight) in base {
            faces.push(load(bytes, 0, name)?);
            let family_name = if role == FontFamily::Sans { "sans" } else { "mono" }.to_owned();
            metas.push(FaceMeta {
                role,
                family_name,
                weight,
                italic: false,
            });
        }
        for spec in &bundle.faces {
            faces.push(load(&spec.bytes, spec.index, "extra_face")?);
            metas.push(FaceMeta {
                role: spec.role,
                family_name: spec.family_name.clone(),
                weight: spec.weight.as_u16(),
                italic: spec.italic,
            });
        }
        Ok(Self {
            first: load(&bundle.regular, 0, "regular")?,
            faces,
            metas,
            placing: bundle.placing,
            others: bundle.others.clone(),
            opened: (0..MAX_OTHERS).map(|_| OnceLock::new()).collect(),
            found: Mutex::default(),
            locals: (0..MAX_LOCALS).map(|_| OnceLock::new()).collect(),
            local_index: Mutex::default(),
            emoji: OnceLock::new(),
            sequences: Mutex::default(),
        })
    }

    pub fn placing(&self) -> LetterPlacing {
        self.placing
    }

    /// How far the pen moves over a letter of this face.
    pub fn advance_in(&self, face: &Face, ch: char, px: f32) -> f32 {
        let a = self.placed(face.advance(ch, px));
        if a.is_finite() && a > 0.0 { a } else { 0.0 }
    }

    /// What is added between two letters of this face.
    pub fn kern_in(&self, face: &Face, left: char, right: char, px: f32) -> f32 {
        let k = self.placed(face.kern(left, right, px));
        if k.is_finite() { k } else { 0.0 }
    }

    /// The width every digit gets where digits are to stand under each other.
    pub fn digit_in(&self, face: &Face, px: f32) -> f32 {
        ('0'..='9').map(|d| self.advance_in(face, d, px)).fold(0.0, f32::max)
    }

    fn placed(&self, v: f32) -> f32 {
        match self.placing {
            LetterPlacing::Quarter => v,
            LetterPlacing::Whole => v.round(),
        }
    }

    pub fn resolve_index(&self, style: TextStyle<'_>) -> (usize, bool) {
        if style.font_stack.is_empty() && !style.italic && self.metas.len() == 4 {
            let idx = match (style.family, style.weight.as_u16() >= 600) {
                (FontFamily::Sans, false) => 0,
                (FontFamily::Sans, true) => 1,
                (FontFamily::Mono, false) => 2,
                (FontFamily::Mono, true) => 3,
            };
            return (idx, false);
        }
        for name in style.font_stack {
            let Some(family) = name.strip_prefix(LOCAL) else { break };
            // The family may be one of the bundle's, which are at hand.
            let known = self.metas.iter().any(|m| m.family_name.eq_ignore_ascii_case(family));
            if known {
                let rest = [family.to_owned()];
                return resolve_face_meta(&self.metas, style.family, &rest, style.weight, style.italic);
            }
            if let Some(local) = self.local(family, style.weight.as_u16() >= 600, style.italic) {
                return (local, false);
            }
        }
        resolve_face_meta(&self.metas, style.family, style.font_stack, style.weight, style.italic)
    }

    /// The face for one character: the one the style asks for, else the first of the stack's
    /// families that has it, else any that has it. `true` if it must be slanted.
    pub fn face_with_glyph(&self, ch: char, style: TextStyle<'_>) -> (usize, bool) {
        let has = |i: usize| self.face(i).is_some_and(|f| f.has(ch));
        let first = self.resolve_index(style);
        if has(first.0) {
            return first;
        }
        let named = (0..style.font_stack.len()).filter_map(|i| {
            let rest = style.font_stack.get(i..)?;
            Some(self.resolve_index(TextStyle {
                font_stack: rest,
                ..style
            }))
        });
        let any = (0..self.faces.len())
            .filter(|&i| has(i))
            .map(|i| (i, style.italic && self.metas.get(i).is_some_and(|m| !m.italic)));
        // CSS ends each list with a generic family, and only then asks the system.
        let kind = |i: usize| self.metas.get(i).is_some_and(|m| m.role == style.family);
        let bold = |i: usize| {
            self.metas
                .get(i)
                .is_some_and(|m| (m.weight >= 600) == (style.weight.as_u16() >= 600))
        };
        let alike = |i: &usize| has(*i) && kind(*i);
        let alike = (0..self.faces.len()).filter(alike).min_by_key(|i| !bold(*i));
        let alike = alike.map(|i| (i, style.italic && self.metas.get(i).is_some_and(|m| !m.italic)));
        let other = || self.other(ch).map(|i| (i, style.italic));
        named
            .into_iter()
            .find(|(i, _)| has(*i))
            .or(alike)
            .or_else(other)
            .or_else(|| any.into_iter().next())
            .unwrap_or(first)
    }

    /// The first font of the system that has this letter.
    fn other(&self, ch: char) -> Option<usize> {
        self.others.0.as_ref()?;
        if let Some(known) = self.found.lock().ok()?.get(&ch) {
            return *known;
        }
        let n = (0..MAX_OTHERS).map_while(|n| self.opened(n).map(|f| (n, f)));
        let found = n
            .filter_map(|(n, f)| f.as_ref().filter(|f| f.has(ch)).map(|_| self.faces.len() + n))
            .next();
        self.found.lock().ok()?.insert(ch, found);
        found
    }

    /// The `n`th font of the system; the outer `None` where the list ends.
    fn opened(&self, n: usize) -> Option<&Option<Face>> {
        let slot = self.opened.get(n)?;
        if slot.get().is_none() {
            let (bytes, index) = self.others.0.as_ref()?.font(n)?;
            let _ = slot.set(Face::new(&bytes, index).ok());
        }
        slot.get()
    }

    fn local(&self, family: &str, bold: bool, italic: bool) -> Option<usize> {
        let mut known = self.local_index.lock().ok()?;
        let key = (family.to_owned(), bold, italic);
        if let Some(index) = known.get(&key) {
            return *index;
        }
        let place = self.locals.iter().position(|slot| slot.get().is_none())?;
        let found = self
            .others
            .0
            .as_ref()
            .and_then(|list| list.family(family, bold, italic));
        let face = found.and_then(|(bytes, index)| Face::new(&bytes, index).ok());
        let index = face.is_some().then_some(self.faces.len() + self.opened.len() + place);
        if let (Some(face), Some(slot)) = (face, self.locals.get(place)) {
            let _ = slot.set(face);
        }
        known.insert(key, index);
        index
    }

    /// The font for emoji, its number, and the glyphs of this one. `None` without such a font, or if it lacks this
    /// emoji: then its characters are letters like others.
    pub fn emoji(&self, emoji: &str) -> Option<(&Face, usize, Arc<[u32]>)> {
        let list = self.others.0.as_ref()?;
        let open = || {
            (0..MAX_EMOJI_FONTS)
                .map_while(|n| list.emoji(n))
                .find_map(|(b, i)| Face::new(&b, i).ok().filter(Face::has_pictures))
        };
        let face = self.emoji.get_or_init(open).as_ref()?;
        let index = self.faces.len() + self.opened.len() + self.locals.len();
        let mut known = self.sequences.lock().ok()?;
        let glyphs = match known.get(emoji) {
            Some(glyphs) => Arc::clone(glyphs),
            None => {
                if known.len() >= MAX_SEQUENCES {
                    known.clear();
                }
                let glyphs: Arc<[u32]> = face.emoji(emoji).into();
                known.insert(emoji.to_owned(), Arc::clone(&glyphs));
                glyphs
            }
        };
        (!glyphs.is_empty()).then_some((face, index, glyphs))
    }

    /// How far the pen moves over a glyph of this face.
    pub fn advance_of(&self, face: &Face, glyph: u32, px: f32) -> f32 {
        let a = self.placed(face.advance_of(glyph, px));
        if a.is_finite() && a > 0.0 { a } else { 0.0 }
    }

    /// Walk over a text as it stands on a line, from a pen at 0: each glyph with its face, that face's number,
    /// whether to slant it, and where the pen stands for it. Returns where the pen ends. What is measured and what is
    /// painted both come from here.
    pub fn walk<'a>(
        &'a self,
        text: &str,
        px: f32,
        style: TextStyle<'_>,
        mut letter: impl FnMut(u32, &'a Face, usize, bool, f32),
    ) -> f32 {
        let spacing = if style.letter_spacing.is_finite() {
            style.letter_spacing
        } else {
            0.0
        };
        let (own, own_index, own_slant) = self.face_for_style(style);
        let digit = if style.tabular_nums {
            self.digit_in(own, px)
        } else {
            0.0
        };
        let is_digit = |ch: char| style.tabular_nums && ch.is_ascii_digit();
        let mut pen = 0.0_f32;
        let mut before: Option<(char, usize)> = None;
        let mut rest = text;
        while let Some(ch) = rest.chars().next() {
            if let Some((one, after)) = emoji::at(rest).and_then(|n| rest.split_at_checked(n))
                && let Some((face, index, glyphs)) = self.emoji(one)
            {
                for &glyph in glyphs.iter() {
                    letter(glyph, face, index, style.italic, pen);
                    pen += self.advance_of(face, glyph, px);
                }
                pen += spacing;
                before = None;
                rest = after;
                continue;
            }
            rest = rest.get(ch.len_utf8()..).unwrap_or_default();
            if emoji::is_unseen(ch) {
                continue;
            }
            let (face, index, slant) = if own.has(ch) {
                (own, own_index, own_slant)
            } else {
                let (index, slant) = self.face_with_glyph(ch, style);
                (self.face(index).unwrap_or(own), index, slant)
            };
            if let Some((p, i)) = before
                && i == index
                && !is_digit(p)
                && !is_digit(ch)
            {
                pen += self.kern_in(face, p, ch, px);
            }
            let advance = self.advance_in(face, ch, px);
            let (advance, inset) = if is_digit(ch) {
                (digit, (digit - advance) * 0.5)
            } else {
                (advance, 0.0)
            };
            letter(face.glyph(ch), face, index, slant, pen + inset);
            pen += advance + spacing;
            before = Some((ch, index));
        }
        pen
    }

    pub fn face(&self, idx: usize) -> Option<&Face> {
        match idx.checked_sub(self.faces.len()) {
            None => self.faces.get(idx),
            Some(n) if n < self.opened.len() => self.opened.get(n)?.get()?.as_ref(),
            Some(n) if n < self.opened.len() + self.locals.len() => self.locals.get(n - self.opened.len())?.get(),
            Some(_) => self.emoji.get()?.as_ref(),
        }
    }

    pub fn face_for_style(&self, style: TextStyle<'_>) -> (&Face, usize, bool) {
        let (idx, synth) = self.resolve_index(style);
        let f = self.face(idx).unwrap_or(&self.first);
        (f, idx, synth)
    }

    fn basic(&self, weight: FontWeight, family: FontFamily) -> &Face {
        self.face_for_style(TextStyle::basic(weight, family)).0
    }

    fn metrics_of(face: &Face, size: f32) -> FontMetrics {
        let s = clean_font_size(size);
        if s == 0.0 {
            return FontMetrics::ZERO;
        }
        let (ascent, descent, line) = face.line(s);
        FontMetrics {
            ascent,
            descent,
            line_height: line.max(ascent + descent),
        }
    }
}

#[cfg(feature = "fonts")]
impl TextMeasurer for FontMeasurer {
    fn metrics(&self, size: f32, weight: FontWeight, family: FontFamily) -> FontMetrics {
        Self::metrics_of(self.basic(weight, family), size)
    }

    fn advance_char(&self, ch: char, size: f32, weight: FontWeight, family: FontFamily) -> f32 {
        self.advance_char_styled(ch, size, TextStyle::basic(weight, family))
    }

    fn measure_width(&self, text: &str, size: f32, weight: FontWeight, family: FontFamily) -> f32 {
        self.measure_width_styled(text, size, TextStyle::basic(weight, family))
    }

    fn kern(&self, prev: char, next: char, size: f32, weight: FontWeight, family: FontFamily) -> f32 {
        self.kern_in(self.basic(weight, family), prev, next, clean_font_size(size))
    }

    fn kern_styled(&self, prev: char, next: char, size: f32, style: TextStyle<'_>) -> f32 {
        if style.tabular_nums && (prev.is_ascii_digit() || next.is_ascii_digit()) {
            return 0.0;
        }
        self.kern_in(self.face_for_style(style).0, prev, next, clean_font_size(size))
    }

    fn has_glyph(&self, ch: char, weight: FontWeight, family: FontFamily) -> bool {
        self.basic(weight, family).has(ch)
    }

    fn resolve_italic(&self, style: TextStyle<'_>) -> bool {
        self.resolve_index(style).1
    }

    fn metrics_styled(&self, size: f32, style: TextStyle<'_>) -> FontMetrics {
        Self::metrics_of(self.face_for_style(style).0, size)
    }

    fn measure_width_styled(&self, text: &str, size: f32, style: TextStyle<'_>) -> f32 {
        let s = clean_font_size(size);
        if s == 0.0 || text.is_empty() {
            return 0.0;
        }
        self.walk(text, s, style, |_, _, _, _, _| {}).max(0.0)
    }

    fn advance_char_styled(&self, ch: char, size: f32, style: TextStyle<'_>) -> f32 {
        let s = clean_font_size(size);
        let plain = TextStyle {
            letter_spacing: 0.0,
            ..style
        };
        self.walk(ch.encode_utf8(&mut [0; 4]), s, plain, |_, _, _, _, _| {})
    }

    fn has_glyph_styled(&self, ch: char, style: TextStyle<'_>) -> bool {
        let one = &mut [0; 4];
        let one = &*ch.encode_utf8(one);
        if emoji::is_emoji(one) && self.emoji(one).is_some() {
            return true;
        }
        let (index, _) = self.face_with_glyph(ch, style);
        self.face(index).is_some_and(|f| f.has(ch))
    }
}

/// Returns `true` for CJK ideographs, kana, and hangul syllables that allow line breaking between
/// adjacent characters without whitespace.
pub(crate) fn is_cjk_breakable(ch: char) -> bool {
    matches!(
        ch,
        '\u{3040}'..='\u{30FF}'
            | '\u{3400}'..='\u{4DBF}'
            | '\u{4E00}'..='\u{9FFF}'
            | '\u{AC00}'..='\u{D7AF}'
            | '\u{F900}'..='\u{FAFF}'
            | '\u{FF00}'..='\u{FFEF}'
    )
}

pub(crate) fn ellipsis_marker_styled(measurer: &dyn TextMeasurer, style: TextStyle<'_>) -> &'static str {
    if measurer.has_glyph_styled('…', style) {
        "…"
    } else {
        "..."
    }
}

/// Fit `text` into `max_width` using kerned style metrics (including kerning into the ellipsis marker).
pub fn truncate_ellipsis_styled(
    measurer: &dyn TextMeasurer,
    text: &str,
    size: f32,
    style: TextStyle<'_>,
    max_width: f32,
) -> String {
    if !max_width.is_finite() || max_width <= 0.0 {
        return String::new();
    }
    if measurer.measure_width_styled(text, size, style) <= max_width + 0.01 {
        return text.to_owned();
    }
    let marker = ellipsis_marker_styled(measurer, style);
    let marker_w = measurer.measure_width_styled(marker, size, style);
    if marker_w > max_width {
        return String::new();
    }
    let marker_first = marker.chars().next();
    let mut out = String::new();
    let mut width = 0.0_f32;
    let mut prev: Option<char> = None;
    for (letter, ch, end) in letters(text) {
        let step = match prev {
            Some(p) => measurer.kern_styled(p, ch, size, style),
            None => 0.0,
        };
        let cw = measurer.letter_width(letter, size, style);
        let tail_k = match marker_first {
            Some(mf) => measurer.kern_styled(end, mf, size, style),
            None => 0.0,
        };
        if width + step + cw + tail_k + marker_w > max_width + 0.01 {
            break;
        }
        out.push_str(letter);
        width += step + cw;
        prev = Some(end);
    }
    out.push_str(marker);
    out
}

/// Fit `text` into `max_width`, appending `"…"` (or `"..."` if missing) when truncated.
pub fn truncate_ellipsis(
    measurer: &dyn TextMeasurer,
    text: &str,
    size: f32,
    weight: FontWeight,
    family: FontFamily,
    max_width: f32,
) -> String {
    truncate_ellipsis_styled(measurer, text, size, TextStyle::basic(weight, family), max_width)
}

/// Options controlling [`wrap_text`] line width, line limit, and ellipsis truncation.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WrapOptions {
    pub max_width: f32,
    pub max_lines: Option<u32>,
    pub ellipsis: bool,
}

impl WrapOptions {
    pub const fn new(max_width: f32, max_lines: Option<u32>, ellipsis: bool) -> Self {
        Self {
            max_width,
            max_lines,
            ellipsis,
        }
    }
}

/// Deterministic word-wrapper supporting explicit newlines, long-token breaking, CJK char breaks,
/// `max_lines` clamping, kerning, and exact `"…"` ellipsis fitting.
pub fn wrap_text(
    measurer: &dyn TextMeasurer,
    text: &str,
    size: f32,
    weight: FontWeight,
    family: FontFamily,
    opts: WrapOptions,
) -> Vec<String> {
    wrap_text_styled(
        measurer,
        text,
        size,
        TextStyle::basic(weight, family),
        WhiteSpace::Normal,
        opts,
    )
}

struct WrapUnit {
    text: String,
    is_ws: bool,
}

/// What a reader takes for one letter each, with its first and last character.
fn letters(text: &str) -> impl Iterator<Item = (&str, char, char)> {
    let (mut rest, is_plain) = (text, text.is_ascii());
    std::iter::from_fn(move || {
        let len = if is_plain {
            1
        } else {
            rest.graphemes(true).next()?.len()
        };
        let (letter, after) = rest.split_at_checked(len)?;
        rest = after;
        Some((letter, letter.chars().next()?, letter.chars().next_back()?))
    })
}

/// A sign that no line breaks from an emoji beside it.
pub(crate) fn holds_on(ch: char) -> bool {
    ch.is_ascii_punctuation() || matches!(ch, '\u{2010}'..='\u{203a}' | '«' | '»' | '、' | '。')
}

fn tokenize_wrap_units(para: &str) -> Vec<WrapUnit> {
    let mut out = Vec::new();
    let mut buf = String::new();
    let mut mode: Option<bool> = None; // Some(true) = ws, Some(false) = word
    let mut after_emoji = false;

    for (letter, ch, _) in letters(para) {
        let is_emoji = emoji::at(letter).is_some();
        // A line may break before and after an emoji as it may at a Han character, but not between it and a sign.
        let may =
            (is_emoji || after_emoji) && !(after_emoji && holds_on(ch)) && !buf.chars().last().is_some_and(holds_on);
        if may && mode == Some(false) && !buf.is_empty() {
            out.push(WrapUnit {
                text: std::mem::take(&mut buf),
                is_ws: false,
            });
            mode = None;
        }
        after_emoji = is_emoji;
        if is_cjk_breakable(ch) {
            if !buf.is_empty() {
                out.push(WrapUnit {
                    text: std::mem::take(&mut buf),
                    is_ws: mode.unwrap_or(false),
                });
                mode = None;
            }
            let mut single = String::new();
            single.push_str(letter);
            out.push(WrapUnit {
                text: single,
                is_ws: false,
            });
            continue;
        }
        let is_ws = ch == ' ' || ch == '\t';
        if mode == Some(is_ws) {
            buf.push_str(letter);
        } else {
            if !buf.is_empty() {
                out.push(WrapUnit {
                    text: std::mem::take(&mut buf),
                    is_ws: mode.unwrap_or(false),
                });
            }
            buf.push_str(letter);
            mode = Some(is_ws);
        }
    }
    if buf.is_empty() {
        out
    } else {
        out.push(WrapUnit {
            text: buf,
            is_ws: mode.unwrap_or(false),
        });
        out
    }
}

/// Style-aware wrapper implementing CSS `white-space` (`Normal`, `Pre`, `PreWrap`, `NoWrap`),
/// kerning, `letter_spacing`, `tabular_nums`, font-stack resolution, and oversized-word breaking.
pub fn wrap_text_styled(
    measurer: &dyn TextMeasurer,
    text: &str,
    size: f32,
    style: TextStyle<'_>,
    white_space: WhiteSpace,
    opts: WrapOptions,
) -> Vec<String> {
    let limit = opts.max_lines.map(|n| n as usize);
    if limit == Some(0) {
        return Vec::new();
    }
    if white_space == WhiteSpace::Pre {
        let mut lines: Vec<String> = text.split('\n').map(str::to_owned).collect();
        if lines.is_empty() {
            lines.push(String::new());
        }
        if let Some(lim) = limit
            && lines.len() > lim
        {
            lines.truncate(lim);
        }
        return lines;
    }
    if white_space == WhiteSpace::NoWrap {
        let mut collapsed = String::with_capacity(text.len());
        let mut first = true;
        for part in text.split_whitespace() {
            if !first {
                collapsed.push(' ');
            }
            collapsed.push_str(part);
            first = false;
        }
        if opts.ellipsis && opts.max_width.is_finite() && opts.max_width > 0.0 {
            collapsed = truncate_ellipsis_styled(measurer, &collapsed, size, style, opts.max_width);
        }
        return vec![collapsed];
    }

    let safe_max_w = if opts.max_width.is_finite() && opts.max_width > 0.0 {
        opts.max_width
    } else {
        f32::INFINITY
    };
    let preserve_ws = white_space == WhiteSpace::PreWrap;
    let mut lines: Vec<String> = Vec::new();
    let mut truncated = false;

    for para in text.split('\n') {
        if let Some(lim) = limit
            && lines.len() >= lim
        {
            truncated = true;
            break;
        }
        if para.is_empty() {
            lines.push(String::new());
            continue;
        }
        let tokens = tokenize_wrap_units(para);
        let para_start_line = lines.len();
        let mut current = String::new();
        let mut current_w = 0.0_f32;
        let mut current_last: Option<char> = None;
        let mut pending_ws = String::new();
        let mut pending_ws_w = 0.0_f32;

        'tok: for tok in tokens {
            if tok.is_ws {
                let ws_str = if preserve_ws || (current.is_empty() && lines.len() == para_start_line) {
                    tok.text.as_str()
                } else {
                    " "
                };
                if !current.is_empty() {
                    if preserve_ws {
                        if let (Some(p), Some(n)) = (pending_ws.chars().last(), ws_str.chars().next()) {
                            pending_ws_w += measurer.kern_styled(p, n, size, style);
                        }
                        pending_ws.push_str(ws_str);
                        pending_ws_w += measurer.measure_width_styled(ws_str, size, style);
                    } else if pending_ws.is_empty() {
                        pending_ws.push_str(ws_str);
                        pending_ws_w = measurer.measure_width_styled(ws_str, size, style);
                    }
                } else if preserve_ws || lines.len() == para_start_line {
                    for ch in ws_str.chars() {
                        let step = match current_last {
                            Some(p) => measurer.kern_styled(p, ch, size, style),
                            None => 0.0,
                        };
                        let adv = measurer.letter_width(ch.encode_utf8(&mut [0; 4]), size, style);
                        if !current.is_empty() && current_w + step + adv > safe_max_w + 0.01 {
                            if let Some(lim) = limit
                                && lines.len().saturating_add(1) >= lim
                            {
                                truncated = true;
                                break 'tok;
                            }
                            lines.push(std::mem::take(&mut current));
                            current_w = 0.0;
                            current_last = None;
                            continue;
                        }
                        current.push(ch);
                        current_w += step + adv;
                        current_last = Some(ch);
                    }
                }
                continue;
            }
            let tok_w = measurer.measure_width_styled(&tok.text, size, style);
            let tok_first = tok.text.chars().next();
            let join_delta = if let Some(cur_l) = current_last {
                if !pending_ws.is_empty() {
                    let k1 = pending_ws
                        .chars()
                        .next()
                        .map_or(0.0, |wf| measurer.kern_styled(cur_l, wf, size, style));
                    let k2 = match (pending_ws.chars().last(), tok_first) {
                        (Some(wl), Some(tf)) => measurer.kern_styled(wl, tf, size, style),
                        _ => 0.0,
                    };
                    k1 + pending_ws_w + k2
                } else {
                    tok_first.map_or(0.0, |tf| measurer.kern_styled(cur_l, tf, size, style))
                }
            } else {
                0.0
            };

            if !current.is_empty() && current_w + join_delta + tok_w <= safe_max_w + 0.01 {
                if !pending_ws.is_empty() {
                    current.push_str(&pending_ws);
                }
                current.push_str(&tok.text);
                current_w += join_delta + tok_w;
                current_last = tok.text.chars().last();
                pending_ws.clear();
                pending_ws_w = 0.0;
                continue;
            }

            if !current.is_empty() {
                if let Some(lim) = limit
                    && lines.len().saturating_add(1) >= lim
                {
                    truncated = true;
                    break 'tok;
                }
                lines.push(std::mem::take(&mut current));
                current_w = 0.0;
                current_last = None;
                pending_ws.clear();
                pending_ws_w = 0.0;
            }

            if tok_w <= safe_max_w + 0.01 {
                current.push_str(&tok.text);
                current_w = tok_w;
                current_last = tok.text.chars().last();
            } else {
                for (letter, ch, end) in letters(&tok.text) {
                    let step = match current_last {
                        Some(p) => measurer.kern_styled(p, ch, size, style),
                        None => 0.0,
                    };
                    let adv = measurer.letter_width(letter, size, style);
                    if !current.is_empty() && current_w + step + adv > safe_max_w + 0.01 {
                        if let Some(lim) = limit
                            && lines.len().saturating_add(1) >= lim
                        {
                            truncated = true;
                            break 'tok;
                        }
                        lines.push(std::mem::take(&mut current));
                        current.push_str(letter);
                        current_w = adv;
                        current_last = Some(end);
                        continue;
                    }
                    current.push_str(letter);
                    current_w += step + adv;
                    current_last = Some(end);
                }
            }
        }
        if preserve_ws && !pending_ws.is_empty() {
            current.push_str(&pending_ws);
        }
        lines.push(current);
        if truncated {
            break;
        }
    }

    if lines.is_empty() {
        lines.push(String::new());
    }
    if truncated
        && opts.ellipsis
        && safe_max_w.is_finite()
        && let Some(last) = lines.last_mut()
    {
        let marker = ellipsis_marker_styled(measurer, style);
        let with_marker = format!("{last}{marker}");
        *last = truncate_ellipsis_styled(measurer, &with_marker, size, style, safe_max_w);
    }
    lines
}

/// Compute CSS line-box height and baseline offset from top of line box:
/// `half_leading = (line_height - (ascent + descent)) * 0.5`,
/// `baseline = half_leading + ascent`. With a line height of its own, a font's ascent and descent and half of
/// what is left over count in whole pixels, as in a browser.
#[inline]
pub fn css_line_box_baseline(metrics: FontMetrics, explicit_line_height: Option<f32>) -> (f32, f32) {
    let natural = metrics.ascent + metrics.descent;
    let lh = match explicit_line_height {
        Some(v) if v.is_finite() && v > 0.0 => {
            let (up, down) = (metrics.ascent.round(), metrics.descent.round());
            return (v, up + ((v - up - down) * 0.5).floor());
        }
        _ => metrics.line_height.max(natural),
    };
    let half_leading = (lh - natural) * 0.5;
    (lh, half_leading + metrics.ascent)
}
