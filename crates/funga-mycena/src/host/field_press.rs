//! The pointer in a field: a press sets the caret, a drag selects by letters, words or paragraphs, and beyond the edge it scrolls.

use super::MycenaHost;
use super::text_input::InputBuffer;
use crate::field::{Means, PlacedField};
use crate::selection::word_range_at;
use std::sync::Arc;

/// While the pointer is held beyond the edge, a step this often.
const EDGE_STEP_MS: u64 = 50;

/// The button was pressed in a field and is held.
#[derive(Debug, Clone)]
pub(super) struct FieldPress {
    pub(super) id: String,
    /// Two presses select words, three paragraphs.
    clicks: u8,
    /// What the press itself has selected, or its place.
    first: (usize, usize),
    /// The next step beyond the edge.
    pub(super) scroll_at: Option<u64>,
}

/// The word, or the paragraph with its line break, at this place.
fn piece(f: &PlacedField, letter: usize, clicks: u8) -> (usize, usize) {
    let text = f.value.as_str();
    if clicks == 2 && f.mask.is_none() {
        return word_range_at(text, letter);
    }
    if f.mask.is_some() {
        return (0, text.len());
    }
    let start = text.get(..letter).and_then(|t| t.rfind('\n')).map_or(0, |at| at + 1);
    let end = text
        .get(letter..)
        .and_then(|t| t.find('\n'))
        .map_or(text.len(), |at| letter + at + 1);
    (start, end)
}

impl MycenaHost {
    /// The field with the text that is in it now: several keys can come before the next picture.
    pub(super) fn field_now(&self, id: &str) -> Option<PlacedField> {
        let f = self.fields.iter().find(|f| f.id == id)?;
        let value = &self.input_buffers.get(id)?.value;
        Some(if f.value == *value {
            f.clone()
        } else {
            f.with_text(self.measurer.as_ref(), value)
        })
    }

    pub(super) fn press_field(&mut self, id: &str, x: f32, y: f32, extends: bool) {
        let clicks = self.count_click(x, y);
        let Some(f) = self.field_now(id) else { return };
        let at = f.byte_at(self.measurer.as_ref(), x, y, Means::Caret);
        let letter = f.byte_at(self.measurer.as_ref(), x, y, Means::Letter);
        let buf = self
            .input_buffers
            .entry(id.to_owned())
            .or_insert_with(|| InputBuffer::new(""));
        buf.goal_x = None;
        let first = if extends {
            let from = buf.selection_anchor_byte.unwrap_or(buf.caret_byte);
            (buf.selection_anchor_byte, buf.caret_byte) = (Some(from), at);
            (from, from)
        } else if clicks == 1 {
            (buf.selection_anchor_byte, buf.caret_byte) = (None, at);
            (at, at)
        } else {
            let (from, to) = piece(&f, letter, clicks);
            (buf.selection_anchor_byte, buf.caret_byte) = (Some(from), to);
            (from, to)
        };
        let clicks = if extends { 1 } else { clicks };
        self.field_press = Some(FieldPress {
            id: id.to_owned(),
            clicks,
            first,
            scroll_at: None,
        });
    }

    /// The pointer has moved with the button held, or time has gone by beyond the edge. Whether something changed.
    pub(super) fn drag_in_field(&mut self, x: f32, y: f32) -> bool {
        let Some(press) = self.field_press.clone() else {
            return false;
        };
        let Some(f) = self.field_now(&press.id) else {
            self.field_press = None;
            return false;
        };
        let is_beyond = if f.multiline {
            y < f.inner.y || y >= f.inner.bottom()
        } else {
            x < f.inner.x || x >= f.inner.right()
        };
        let now = self.clock.now_ms();
        if let Some(p) = &mut self.field_press {
            p.scroll_at = is_beyond.then(|| {
                p.scroll_at
                    .filter(|at| *at > now)
                    .unwrap_or(now.saturating_add(EDGE_STEP_MS))
            });
        }
        let m = Arc::clone(&self.measurer);
        let (from, to) = if press.clicks == 1 {
            (press.first.0, f.byte_at(m.as_ref(), x, y, Means::End))
        } else {
            let (lo, hi) = piece(&f, f.byte_at(m.as_ref(), x, y, Means::Letter), press.clicks);
            if lo < press.first.0 {
                (press.first.1, lo)
            } else {
                (press.first.0, hi.max(press.first.1))
            }
        };
        let Some(buf) = self.input_buffers.get_mut(&press.id) else {
            return false;
        };
        let next = ((from != to).then_some(from), to);
        if (buf.selection_anchor_byte, buf.caret_byte) == next {
            return false;
        }
        (buf.selection_anchor_byte, buf.caret_byte) = next;
        self.sync_focus_snapshot(true);
        true
    }

    /// Whether a drag beyond the edge has gone on.
    pub(super) fn tick_field(&mut self, now: u64) -> bool {
        let is_due = self
            .field_press
            .as_ref()
            .and_then(|p| p.scroll_at)
            .is_some_and(|at| at <= now);
        if !is_due {
            return false;
        }
        let went_on = self.drag_in_field(self.pointer_pos.0, self.pointer_pos.1);
        if let Some(p) = self.field_press.as_mut().filter(|_| !went_on) {
            p.scroll_at = None; // it is at the end
        }
        went_on
    }

    /// The wheel over a field moves its text. At its end it moves what is around it.
    pub(super) fn wheel_in_field(&mut self, x: f32, y: f32, dy: f32) -> bool {
        let Some(id) = self
            .hit_test_topmost(x, y)
            .filter(|h| h.is_text_input)
            .map(|h| h.id.clone())
        else {
            return false;
        };
        let Some(f) = self.fields.iter().find(|f| f.id == id) else {
            return false;
        };
        let to = (f.scroll.y + dy).clamp(0.0, f.most(self.measurer.as_ref()).1);
        if (to - f.scroll.y).abs() < 1e-3 {
            return false;
        }
        self.field_scrolls.entry(id).or_insert(f.scroll).y = to;
        true
    }
}
