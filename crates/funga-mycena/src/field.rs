//! How the text of a field lies in its box: which bytes stand in which line, and which byte is where the pointer is.
//!
//! Fields lay out, draw, and move the caret in logical left-to-right order; right-to-left (RTL) and bidirectional
//! editing are not supported yet.

use crate::emoji;
use crate::font::{TextMeasurer, holds_on, is_cjk_breakable};
use crate::proto::{FontFamily, FontWeight, Rect};
use std::ops::Range;
use unicode_segmentation::UnicodeSegmentation;

/// Room for the caret behind the last letter of a line.
const CARET_ROOM: f32 = 4.0;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FieldFont {
    pub size: f32,
    pub weight: FontWeight,
    pub family: FontFamily,
}

impl FieldFont {
    fn width(self, m: &dyn TextMeasurer, text: &str) -> f32 {
        m.measure_width(text, self.size, self.weight, self.family)
    }
}

/// How far a field is scrolled, and where the caret was that it was scrolled to.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct FieldScroll {
    pub x: f32,
    pub y: f32,
    pub seen_caret: Option<usize>,
}

/// Which place a point means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Means {
    /// Of the caret: the nearest between two letters, in the line under the pointer.
    Caret,
    /// The end of what is being selected: the same, but behind a line it is the end of it.
    End,
    /// The letter under the pointer.
    Letter,
}

/// A field as it stands on screen.
#[derive(Debug, Clone, PartialEq)]
pub struct PlacedField {
    pub id: String,
    /// The box of its text, in the window.
    pub inner: Rect,
    pub value: String,
    /// Stands for each letter in a field that hides them.
    pub mask: Option<char>,
    pub multiline: bool,
    pub font: FieldFont,
    pub line_height: f32,
    /// The bytes of each line, the spaces at its end with it, a line break not.
    pub lines: Vec<Range<usize>>,
    pub scroll: FieldScroll,
}

impl PlacedField {
    /// How this text breaks in this width. As a text area does it: no space goes away, those at the end of a line hang over.
    pub fn break_lines(m: &dyn TextMeasurer, text: &str, font: FieldFont, width: f32) -> Vec<Range<usize>> {
        let width = if width > 0.0 { width + 0.01 } else { f32::INFINITY };
        let mut lines = Vec::new();
        let mut at = 0;
        for para in text.split('\n') {
            break_paragraph(m, para, at, font, width, &mut lines);
            at += para.len() + 1;
        }
        lines
    }

    /// The same field with another text, as it will stand.
    pub fn with_text(&self, m: &dyn TextMeasurer, text: &str) -> Self {
        let lines = if self.wraps() {
            Self::break_lines(m, text, self.font, self.inner.w)
        } else {
            whole(text)
        };
        Self {
            value: text.to_owned(),
            lines,
            ..self.clone()
        }
    }

    fn wraps(&self) -> bool {
        self.multiline && self.mask.is_none()
    }

    pub fn shown(&self, bytes: Range<usize>) -> String {
        let text = self.value.get(bytes).unwrap_or_default();
        match self.mask {
            Some(mask) => text.chars().map(|_| mask).collect(),
            None => text.to_owned(),
        }
    }

    /// The caret stands between two lines at the start of the second.
    pub fn line_of(&self, byte: usize) -> usize {
        self.lines.partition_point(|l| l.start <= byte).saturating_sub(1)
    }

    /// From the start of its line.
    pub fn x_in_line(&self, m: &dyn TextMeasurer, line: usize, byte: usize) -> f32 {
        let Some(l) = self.lines.get(line) else { return 0.0 };
        let x = self.font.width(m, &self.shown(l.start..byte.clamp(l.start, l.end)));
        if self.wraps() {
            x.min((self.inner.w - 1.0).max(0.0))
        } else {
            x
        }
    }

    /// Where the caret stands in the window.
    pub fn caret_at(&self, m: &dyn TextMeasurer, byte: usize) -> (f32, f32) {
        let line = self.line_of(byte);
        (
            self.inner.x - self.scroll.x + self.x_in_line(m, line, byte),
            self.top_of(line),
        )
    }

    pub fn top_of(&self, line: usize) -> f32 {
        self.inner.y - self.scroll.y + line as f32 * self.line_height
    }

    /// Which byte this point means; above the field it is in its first line, below it in its last.
    pub fn byte_at(&self, m: &dyn TextMeasurer, x: f32, y: f32, means: Means) -> usize {
        let line = ((y - self.inner.y + self.scroll.y) / self.line_height.max(1.0))
            .floor()
            .max(0.0) as usize;
        self.byte_in_line(
            m,
            line.min(self.lines.len().saturating_sub(1)),
            x - self.inner.x + self.scroll.x,
            means,
        )
    }

    /// The same in a line, `x` from its start.
    pub fn byte_in_line(&self, m: &dyn TextMeasurer, line: usize, x: f32, means: Means) -> usize {
        let Some(l) = self.lines.get(line).cloned() else {
            return self.value.len();
        };
        let f = self.font;
        let (mut left, mut before, mut last) = (0.0, None, l.start);
        for (at, letter) in self.value.get(l.clone()).unwrap_or_default().grapheme_indices(true) {
            let at = l.start + at;
            let mut width = 0.0;
            if let Some(mask) = self.mask {
                for ch in letter.chars().map(|_| mask) {
                    width += before.map_or(0.0, |p| m.kern(p, ch, f.size, f.weight, f.family))
                        + m.advance_char(ch, f.size, f.weight, f.family);
                    before = Some(ch);
                }
            } else {
                width = width_after(m, before, letter, f);
                before = letter.chars().next_back();
            }
            let share = if means == Means::Letter { 1.0 } else { 0.5 };
            if x < left + width * share {
                return at;
            }
            left += width;
            last = at;
        }
        let goes_on = self.lines.get(line + 1).is_some_and(|next| next.start == l.end);
        // The end of a line that was broken is the start of the next one: the caret would jump there.
        if means == Means::Letter || (means == Means::Caret && goes_on) {
            last
        } else {
            l.end
        }
    }

    /// Scroll by what the text and the box allow.
    pub fn most(&self, m: &dyn TextMeasurer) -> (f32, f32) {
        let x = if self.multiline {
            0.0
        } else {
            self.x_in_line(m, 0, self.value.len()) + CARET_ROOM - self.inner.w
        };
        let y = if self.multiline {
            self.lines.len() as f32 * self.line_height - self.inner.h
        } else {
            0.0
        };
        // The box stands on whole pixels, the lines need not.
        (x.max(0.0), if y < 1.0 { 0.0 } else { y })
    }

    /// Keep its place if there is still something, and bring a caret that has moved into view.
    pub fn settle(&mut self, m: &dyn TextMeasurer, caret: Option<usize>) {
        let most = self.most(m);
        if let Some(caret) = caret
            && self.scroll.seen_caret != Some(caret)
        {
            let line = self.line_of(caret);
            let (x, y) = (self.x_in_line(m, line, caret), line as f32 * self.line_height);
            self.scroll.x = self.scroll.x.min(x).max(x + CARET_ROOM - self.inner.w);
            self.scroll.y = self.scroll.y.min(y).max(y + self.line_height - self.inner.h);
        }
        self.scroll.x = self.scroll.x.clamp(0.0, most.0);
        self.scroll.y = self.scroll.y.clamp(0.0, most.1);
        self.scroll.seen_caret = caret;
        if caret.is_none() && !self.multiline {
            self.scroll.x = 0.0;
        }
    }
}

pub fn whole(text: &str) -> Vec<Range<usize>> {
    std::iter::once(0..text.len()).collect()
}

/// How wide a letter is that stands after `before`.
fn width_after(m: &dyn TextMeasurer, before: Option<char>, letter: &str, f: FieldFont) -> f32 {
    let kern = before
        .zip(letter.chars().next())
        .map_or(0.0, |(p, ch)| m.kern(p, ch, f.size, f.weight, f.family));
    kern + m.measure_width(letter, f.size, f.weight, f.family)
}

fn break_paragraph(
    m: &dyn TextMeasurer,
    para: &str,
    at: usize,
    f: FieldFont,
    width: f32,
    lines: &mut Vec<Range<usize>>,
) {
    // The line goes from `start`; it can be broken at `can`, where it is `can_w` wide.
    let (mut start, mut w) = (0, 0.0);
    let mut can: Option<(usize, f32)> = None;
    let mut before: Option<char> = None;
    let mut after_emoji = false;
    for (i, letter) in para.grapheme_indices(true) {
        let is_space = letter == " " || letter == "\t";
        let is_cjk = letter.chars().next().is_some_and(is_cjk_breakable);
        let is_after_hyphen = before == Some('-')
            && letter.chars().all(char::is_alphabetic)
            && !para.get(start..i).unwrap_or_default().trim_end_matches('-').is_empty();
        // As in a text that is only shown: at an emoji, but not between it and a sign.
        let is_emoji = emoji::at(letter).is_some();
        let here = (is_emoji && !before.is_some_and(holds_on)) || (after_emoji && !letter.starts_with(holds_on));
        after_emoji = is_emoji;
        if (is_cjk || is_after_hyphen || here) && i > start {
            can = Some((i, w));
        }
        let own = width_after(m, before, letter, f);
        before = letter.chars().next_back();
        while !is_space && i > start && w + own > width {
            let (to, to_w) = can.take().unwrap_or((i, w));
            lines.push(at + start..at + to);
            start = to;
            w -= to_w;
        }
        w += own;
        if is_space || is_cjk {
            can = Some((i + letter.len(), w));
        }
    }
    lines.push(at + start..at + para.len());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::font::FixedFallbackMeasurer;

    const FONT: FieldFont = FieldFont {
        size: 10.0,
        weight: FontWeight::Regular,
        family: FontFamily::Mono,
    };

    fn letter() -> f32 {
        FixedFallbackMeasurer.advance_char('a', FONT.size, FONT.weight, FONT.family)
    }

    fn field(text: &str, letters: f32, lines: f32) -> PlacedField {
        let inner = Rect::new(100.0, 50.0, letters * letter(), lines * 20.0);
        let empty = PlacedField {
            id: "f".into(),
            inner,
            value: String::new(),
            mask: None,
            multiline: true,
            font: FONT,
            line_height: 20.0,
            lines: Vec::new(),
            scroll: FieldScroll::default(),
        };
        empty.with_text(&FixedFallbackMeasurer, text)
    }

    fn lines(text: &str, letters: f32) -> Vec<String> {
        let f = field(text, letters, 9.0);
        f.lines
            .iter()
            .map(|l| text.get(l.clone()).unwrap_or("?").to_owned())
            .collect()
    }

    #[test]
    fn lines_break_as_in_a_text_area_and_lose_nothing() {
        assert_eq!(lines("", 5.0), [""]);
        assert_eq!(lines("aa bb cc", 5.0), ["aa bb ", "cc"]);
        assert_eq!(lines("aa   bb", 5.0), ["aa   ", "bb"]);
        assert_eq!(lines("aaaaa      bb", 5.0), ["aaaaa      ", "bb"], "spaces hang over");
        assert_eq!(
            lines("aaaaaaaa b", 5.0),
            ["aaaaa", "aaa b"],
            "a word longer than the line"
        );
        assert_eq!(lines("a bbbbbbbb", 5.0), ["a ", "bbbbb", "bbb"]);
        assert_eq!(lines("a\n\nb\n", 5.0), ["a", "", "b", ""]);
        assert_eq!(lines("aa-bb-c", 4.0), ["aa-", "bb-c"]);
        assert_eq!(lines("ab 中中中", 4.0).concat(), "ab 中中中");
        assert_eq!(lines("aaa bb", 0.0), ["aaa bb"], "no width, no lines without end");
    }

    #[test]
    fn a_point_means_the_nearest_place_in_its_line() {
        let (m, w) = (&FixedFallbackMeasurer, letter());
        let f = field("aa bb cc\nd", 5.0, 9.0);
        let at = |x: f32, line: f32, means| f.byte_at(m, 100.0 + x * w, 50.0 + line * 20.0 + 5.0, means);
        assert_eq!(
            [
                at(0.4, 0.0, Means::Caret),
                at(0.6, 0.0, Means::Caret),
                at(0.6, 0.0, Means::Letter)
            ],
            [0, 1, 0]
        );
        assert_eq!(
            [
                at(1.2, 1.0, Means::Caret),
                at(9.0, 1.0, Means::Caret),
                at(9.0, 2.0, Means::Caret)
            ],
            [7, 8, 10]
        );
        // Behind a line that was broken: the caret stays in it, a selection takes all of it.
        assert_eq!([at(9.0, 0.0, Means::Caret), at(9.0, 0.0, Means::End)], [5, 6]);
        assert_eq!([at(0.0, -7.0, Means::End), at(0.0, 7.0, Means::End)], [0, 9]);
        assert_eq!((f.line_of(5), f.line_of(6), f.line_of(8), f.line_of(9)), (0, 1, 1, 2));
        assert_eq!(f.caret_at(m, 7), (100.0 + w, 70.0));
    }

    #[test]
    fn it_scrolls_to_a_caret_that_moves_and_else_stays() {
        let m = &FixedFallbackMeasurer;
        let mut f = field("a\nb\nc\nd\ne", 5.0, 2.0);
        f.settle(m, Some(9));
        assert_eq!(f.scroll.y, 60.0);
        f.scroll.y = 10.0;
        f.settle(m, Some(9));
        assert_eq!(f.scroll.y, 10.0, "the wheel has moved it");
        f.settle(m, Some(8));
        assert_eq!(f.scroll.y, 60.0);
        f.settle(m, Some(0));
        assert_eq!(f.scroll.y, 0.0);
        f.scroll.y = 500.0;
        f.settle(m, None);
        assert_eq!(f.scroll.y, 60.0, "no farther than there is text");
        let mut hidden = PlacedField {
            mask: Some('*'),
            multiline: false,
            ..field("äbcdefgh", 5.0, 1.0)
        }
        .with_text(m, "äbcdefgh");
        hidden.settle(m, Some(9));
        assert!(
            (hidden.scroll.x - (3.0 * letter() + CARET_ROOM)).abs() < 0.01,
            "{:?}",
            hidden.scroll
        );
        assert_eq!(
            hidden.byte_at(m, 100.0 + letter() * 1.2 - hidden.scroll.x, 55.0, Means::Caret),
            2
        );
    }
}
