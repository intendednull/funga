//! One font file: which letters it has, how wide they are, and what lies between them. Letters are read
//! when they are asked for, so a collection of a hundred megabytes costs what is used of it.
//!
//! Numbers are the font's own, unhinted: a line is as wide at every scale, as in a browser.

use crate::emoji;
use crate::font::FontBytes;
use skrifa::bitmap::BitmapFormat;
use skrifa::instance::{Location, Size};
use skrifa::raw::TableProvider;
use skrifa::raw::tables::gsub::{LigatureSubstFormat1, SubstitutionSubtables};
use skrifa::raw::tables::kern::SubtableKind;
use skrifa::raw::types::GlyphId16;
use skrifa::{FontRef, GlyphId, MetadataProvider};
use std::collections::HashMap;

/// Characters below this are looked up once, when the font is loaded.
const COMMON: usize = 0x250;

/// The number of no glyph, not even of the box for a missing one.
const NOTHING: u32 = u32::MAX;

/// A font to measure and draw with.
pub struct Face {
    bytes: FontBytes,
    /// Number in the collection, 0 for a file with one font.
    index: u32,
    location: Location,
    units: f32,
    ascent: f32,
    descent: f32,
    gap: f32,
    /// Glyph and width in font units of each common character.
    common: Vec<(u32, f32)>,
    /// Font units between two glyphs, by both numbers.
    kerns: HashMap<(u32, u32), i32>,
    has_pictures: bool,
}

impl Face {
    /// `index` as fontconfig gives it: the font's number in a collection, and in the upper half which
    /// named instance of a variable font (counted from 1).
    pub fn new(bytes: &FontBytes, index: u32) -> Result<Self, String> {
        let font = FontRef::from_index(bytes.as_slice(), index & 0xffff).map_err(|e| e.to_string())?;
        let head = font.head().map_err(|e| e.to_string())?;
        let hhea = font.hhea().map_err(|e| e.to_string())?;
        let instance = usize::try_from(index >> 16).unwrap_or(0).checked_sub(1);
        let location = instance
            .and_then(|i| font.named_instances().get(i))
            .map(|i| i.location())
            .unwrap_or_default();
        let mut face = Self {
            bytes: bytes.clone(),
            index: index & 0xffff,
            location,
            units: f32::from(head.units_per_em().max(1)),
            ascent: f32::from(hhea.ascender().to_i16()),
            descent: f32::from(hhea.descender().to_i16()),
            gap: f32::from(hhea.line_gap().to_i16()),
            common: Vec::new(),
            kerns: kerns(&font),
            has_pictures: matches!(
                font.bitmap_strikes().format(),
                Some(BitmapFormat::Cbdt | BitmapFormat::Sbix)
            ),
        };
        let one = |c: usize| char::from_u32(c as u32).map_or((0, 0.0), |c| face.look_up(c));
        face.common = (0..COMMON).map(one).collect();
        Ok(face)
    }

    pub(crate) fn font(&self) -> Option<FontRef<'_>> {
        FontRef::from_index(self.bytes.as_slice(), self.index).ok()
    }

    #[cfg(feature = "painter")]
    pub(crate) fn location(&self) -> &Location {
        &self.location
    }

    /// Control characters are not letters: a tab that is left in a text is a space, the others are nothing.
    fn look_up(&self, ch: char) -> (u32, f32) {
        if ch.is_control() {
            return if ch == '\t' { self.look_up(' ') } else { (NOTHING, 0.0) };
        }
        let Some(font) = self.font() else { return (0, 0.0) };
        let glyph = font.charmap().map(ch).unwrap_or_default();
        let width = font
            .glyph_metrics(Size::unscaled(), &self.location)
            .advance_width(glyph);
        (glyph.to_u32(), width.unwrap_or(0.0))
    }

    fn known(&self, ch: char) -> (u32, f32) {
        self.common
            .get(ch as usize)
            .copied()
            .unwrap_or_else(|| self.look_up(ch))
    }

    /// The letter's number in the font, 0 if it has none.
    pub fn glyph(&self, ch: char) -> u32 {
        self.known(ch).0
    }

    pub fn has(&self, ch: char) -> bool {
        self.glyph(ch) != 0
    }

    /// How far the pen moves; for a letter the font lacks, over the box that stands for it.
    pub fn advance(&self, ch: char, px: f32) -> f32 {
        px / self.units * self.known(ch).1
    }

    /// Whether its letters are pictures in colour (tables `CBDT` or `sbix`). Those with coloured outlines (`COLR`, `SVG `)
    /// are not read.
    pub fn has_pictures(&self) -> bool {
        self.has_pictures
    }

    /// Font units in pixels.
    #[cfg(feature = "painter")]
    pub(crate) fn units_to(&self, units: f32, px: f32) -> f32 {
        px / self.units * units
    }

    /// How far the pen moves over a glyph.
    pub fn advance_of(&self, glyph: u32, px: f32) -> f32 {
        let width = self.font().and_then(|f| {
            f.glyph_metrics(Size::unscaled(), &self.location)
                .advance_width(GlyphId::new(glyph))
        });
        px / self.units * width.unwrap_or(0.0)
    }

    /// The glyphs of an emoji: one if the font has it as one picture, else those of its parts. Empty if it lacks a part.
    pub fn emoji(&self, text: &str) -> Vec<u32> {
        let quiet = |c: char| emoji::is_unseen(c) || matches!(c, '\u{e0020}'..='\u{e007f}');
        if text.chars().any(|c| !quiet(c) && !self.has(c)) {
            return Vec::new();
        }
        let glyphs = |marks: bool| {
            text.chars()
                .filter(move |c| marks || *c != emoji::AS_PICTURE)
                .map(|c| self.glyph(c))
                .filter(|g| *g != 0)
        };
        // Fonts differ in whether U+FE0F is a part of their sequences.
        let whole = [true, false]
            .into_iter()
            .map(|marks| self.joined(glyphs(marks).collect()));
        let shortest = whole.min_by_key(Vec::len).unwrap_or_default();
        if shortest.len() < 2 {
            return shortest;
        }
        let unseen: Vec<u32> = text.chars().filter(|c| quiet(*c)).map(|c| self.glyph(c)).collect();
        shortest.into_iter().filter(|g| !unseen.contains(g)).collect()
    }

    /// Put together what the font's ligatures do (GSUB, the features that are always on). Its other substitutions are
    /// for sequences that are none.
    fn joined(&self, mut glyphs: Vec<u32>) -> Vec<u32> {
        let Some(gsub) = self.font().and_then(|f| f.gsub().ok()) else {
            return glyphs;
        };
        let (Ok(features), Ok(lookups)) = (gsub.feature_list(), gsub.lookup_list()) else {
            return glyphs;
        };
        let on = |tag: [u8; 4]| [b"ccmp", b"rlig", b"liga", b"clig"].contains(&&tag);
        let records = features
            .feature_records()
            .iter()
            .filter(|r| on(r.feature_tag().to_be_bytes()));
        let mut order: Vec<u16> = records
            .filter_map(|r| r.feature(features.offset_data()).ok())
            .flat_map(|f| f.lookup_list_indices().iter().map(|i| i.get()).collect::<Vec<_>>())
            .collect();
        order.sort_unstable();
        order.dedup();
        for lookup in order
            .into_iter()
            .filter_map(|i| lookups.lookups().get(usize::from(i)).ok())
        {
            let Ok(SubstitutionSubtables::Ligature(parts)) = lookup.subtables() else {
                continue;
            };
            let parts: Vec<_> = parts.iter().filter_map(Result::ok).collect();
            let mut at = 0;
            while let Some(rest) = glyphs.get(at..).filter(|rest| rest.len() > 1) {
                if let Some((one, n)) = parts.iter().find_map(|p| ligature(p, rest)) {
                    glyphs.splice(at..at + n, [one]);
                }
                at += 1;
            }
        }
        glyphs
    }

    /// What is added between two letters.
    pub fn kern(&self, left: char, right: char, px: f32) -> f32 {
        if self.kerns.is_empty() {
            return 0.0;
        }
        self.kerns
            .get(&(self.glyph(left), self.glyph(right)))
            .map_or(0.0, |k| *k as f32 * (px / self.units))
    }

    /// Above the baseline, below it (both positive), and from line to line.
    pub fn line(&self, px: f32) -> (f32, f32, f32) {
        let s = px / self.units;
        let (up, down) = (self.ascent * s, self.descent * s);
        (
            up.max(0.0),
            (-down).max(0.0),
            (self.ascent - self.descent + self.gap) * s,
        )
    }
}

/// What the first glyphs become, and how many they are.
fn ligature(part: &LigatureSubstFormat1<'_>, glyphs: &[u32]) -> Option<(u32, usize)> {
    let (first, rest) = glyphs.split_first()?;
    let set = part.coverage().ok()?.get(GlyphId16::new(u16::try_from(*first).ok()?))?;
    let set = part.ligature_sets().get(usize::from(set)).ok()?;
    set.ligatures().iter().filter_map(Result::ok).find_map(|l| {
        let others = l.component_glyph_ids();
        let is_it =
            rest.len() >= others.len() && others.iter().zip(rest).all(|(a, b)| u32::from(a.get().to_u16()) == *b);
        is_it.then(|| (u32::from(l.ligature_glyph().to_u16()), others.len() + 1))
    })
}

/// The pairs of the `kern` table's first horizontal part, which is what browsers use where there is no GPOS.
fn kerns(font: &FontRef<'_>) -> HashMap<(u32, u32), i32> {
    let Ok(table) = font.kern() else { return HashMap::new() };
    let parts = table.subtables().filter_map(Result::ok).filter(|s| s.is_horizontal());
    for part in parts {
        if let Ok(SubtableKind::Format0(pairs)) = part.kind() {
            let pairs = pairs.pairs().iter();
            return pairs
                .map(|p| ((p.left().to_u32(), p.right().to_u32()), i32::from(p.value())))
                .collect();
        }
    }
    HashMap::new()
}
