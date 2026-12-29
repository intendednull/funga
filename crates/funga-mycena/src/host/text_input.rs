//! Host-owned text input buffers, caret/selection editing, IME composition guard, clipboard,
//! and keyboard handling.

use crate::field::{Means, PlacedField};
use crate::font::TextMeasurer;
use crate::layout::{TextInputCaret, sanitize_px};
use crate::proto::{
    ActionTarget, DecodeStats, HitBox, MAX_PASTE_IMAGE_BYTES, PastedImage, SubmitKey, TextEditCmd, TextFieldConfig,
    TextSubmit, ViewNode, sanitize_text,
};
use crate::selection::{
    clamp_grapheme_boundary, extract_selected_text_with_keyed_cache, is_word_grapheme, next_grapheme_boundary,
    prev_grapheme_boundary, truncate_grapheme_bytes,
};
use funga_stroma::Codec;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use unicode_segmentation::UnicodeSegmentation;

use super::actions::{Carries, Fold};
use super::links::LinkRect;
use super::pointer::TrackedNodeRect;
use super::wishes::KeyPress;
use super::{
    MAX_INPUT_TEXT_CHARS, MAX_PASTE_BYTES, MAX_UNDO_SNAPSHOTS, MOD_ALT, MOD_CTRL, MOD_META, MOD_SHIFT, MycenaHost,
};

/// Single shared reading-order focus-sequence builder used for both the main view (`Tab`) and
/// floating overlays (`trap_focus` Tab cycling & initial focus), including multi-span `RichText`
/// links with any `span_index`.
pub(super) fn collect_focus_order(
    hit_boxes: &[HitBox],
    tracked_nodes: &[TrackedNodeRect],
    links: &[LinkRect],
) -> Vec<String> {
    let mut candidates: Vec<(u32, u32, String)> = Vec::new();
    for hb in hit_boxes {
        if !hb.disabled && (hb.is_text_input || hb.action.is_some() || hb.is_copy_target) {
            candidates.push((hb.paint_order, 0, hb.id.clone()));
        }
    }
    for tr in tracked_nodes {
        if !tr.disabled && tr.focusable {
            candidates.push((tr.paint_order, 0, tr.track_id.clone()));
        }
    }
    for lnk in links {
        candidates.push((lnk.paint_order, lnk.span_index.saturating_add(1), lnk.focus_id.clone()));
    }
    candidates.sort_by_key(|(po, sub, _)| (*po, *sub));
    let mut focusable: Vec<String> = Vec::with_capacity(candidates.len());
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for (_, _, id) in candidates {
        if seen.insert(id.clone()) {
            focusable.push(id);
        }
    }
    focusable
}

#[derive(Debug, Clone)]
pub(super) struct InputBuffer {
    pub(super) value: String,
    pub(super) last_app_value: String,
    pub(super) caret_byte: usize,
    pub(super) selection_anchor_byte: Option<usize>,
    pub(super) undo_stack: VecDeque<(String, usize)>,
    pub(super) redo_stack: VecDeque<(String, usize)>,
    pub(super) is_composing: bool,
    pub(super) composition_text: String,
    pub(super) revision: u64,
    /// Where in a line the caret would be if all were long enough, while it goes up and down.
    pub(super) goal_x: Option<f32>,
    /// Submits that emptied it, and when the last one was.
    pub(super) submits: u64,
    pub(super) submitted_at: u64,
    /// Values sent to the app that it has not shown yet, oldest first.
    pub(super) sent: VecDeque<String>,
}

/// More unseen values than this and the oldest are forgotten.
const MAX_UNSEEN_VALUES: usize = 256;
/// How long an app may take to say that it has dealt with a submit.
const SUBMIT_WAIT_MS: u64 = 2_000;

impl InputBuffer {
    pub(super) fn new(initial: &str) -> Self {
        let len = initial.len();
        Self {
            value: initial.to_owned(),
            last_app_value: initial.to_owned(),
            caret_byte: len,
            selection_anchor_byte: None,
            undo_stack: VecDeque::new(),
            redo_stack: VecDeque::new(),
            is_composing: false,
            composition_text: String::new(),
            revision: 0,
            goal_x: None,
            submits: 0,
            submitted_at: 0,
            sent: VecDeque::new(),
        }
    }

    pub(super) fn note_sent(&mut self, value: &str) {
        if self.sent.len() >= MAX_UNSEEN_VALUES {
            let _ = self.sent.pop_front();
        }
        self.sent.push_back(value.to_owned());
    }

    /// It was submitted, and is empty for what comes next.
    fn submitted(&mut self, now_ms: u64) {
        let revision = self.revision;
        let submits = self.submits.saturating_add(1);
        *self = Self {
            revision,
            submits,
            submitted_at: now_ms,
            ..Self::new("")
        };
        // The app shows the empty field, too, perhaps when there is something in it again.
        self.note_sent("");
    }

    /// Whether what the app shows is from before the last submit. If the app never counts it, it is believed after a while.
    fn is_from_before(&mut self, taken: Option<u64>, now_ms: u64) -> bool {
        let Some(taken) = taken else { return false };
        if taken < self.submits && now_ms.saturating_sub(self.submitted_at) < SUBMIT_WAIT_MS {
            return true;
        }
        self.submits = taken;
        false
    }

    /// Take a value the app shows. One that this field sent a moment ago is the app catching up
    /// with the typing, not a new value: taking it would undo what was typed since.
    pub(super) fn sync_from_app(&mut self, app_value: &str) {
        if app_value == self.last_app_value {
            return;
        }
        if app_value == self.value {
            self.last_app_value = app_value.to_owned();
            self.sent.clear();
            return;
        }
        if let Some(at) = self.sent.iter().position(|v| v == app_value) {
            self.sent.drain(..=at);
            self.last_app_value = app_value.to_owned();
            return;
        }
        self.sent.clear();
        self.value = app_value.to_owned();
        self.last_app_value = app_value.to_owned();
        self.caret_byte = self.value.len();
        self.selection_anchor_byte = None;
        self.undo_stack.clear();
        self.redo_stack.clear();
        self.is_composing = false;
        self.composition_text.clear();
    }

    pub(super) fn push_undo(&mut self) {
        if self.undo_stack.len() >= MAX_UNDO_SNAPSHOTS {
            let _ = self.undo_stack.pop_front();
        }
        self.undo_stack.push_back((self.value.clone(), self.caret_byte));
        self.redo_stack.clear();
    }

    pub(super) fn push_redo(&mut self) {
        if self.redo_stack.len() >= MAX_UNDO_SNAPSHOTS {
            let _ = self.redo_stack.pop_front();
        }
        self.redo_stack.push_back((self.value.clone(), self.caret_byte));
    }

    pub(super) fn selection_range(&self) -> Option<(usize, usize)> {
        let anchor = self.selection_anchor_byte?;
        let a = clamp_grapheme_boundary(&self.value, anchor);
        let b = clamp_grapheme_boundary(&self.value, self.caret_byte);
        if a == b {
            None
        } else if a < b {
            Some((a, b))
        } else {
            Some((b, a))
        }
    }

    /// Atomically replace the byte range `lo..hi` with `replacement` and place the caret on a
    /// grapheme boundary.
    pub(super) fn replace_range(&mut self, lo: usize, hi: usize, replacement: &str) {
        let lo = clamp_grapheme_boundary(&self.value, lo);
        let hi = clamp_grapheme_boundary(&self.value, hi).max(lo);
        let mut next = String::with_capacity(
            self.value
                .len()
                .saturating_sub(hi.saturating_sub(lo))
                .saturating_add(replacement.len()),
        );
        if let Some(head) = self.value.get(..lo) {
            next.push_str(head);
        }
        next.push_str(replacement);
        if let Some(tail) = self.value.get(hi..) {
            next.push_str(tail);
        }
        self.value = next;
        let raw_caret = lo.saturating_add(replacement.len());
        // On deletion, clamp down to the cluster start if neighboring codepoints joined. On
        // insertion or replacement, advance past any cluster that absorbed the end of the inserted
        // text so the caret never lands mid-grapheme.
        self.caret_byte = if replacement.is_empty() {
            clamp_grapheme_boundary(&self.value, raw_caret)
        } else {
            ceil_grapheme_boundary(&self.value, raw_caret)
        };
        self.selection_anchor_byte = None;
    }

    pub(super) fn delete_selection(&mut self) -> bool {
        let Some((lo, hi)) = self.selection_range() else {
            return false;
        };
        self.replace_range(lo, hi, "");
        true
    }

    pub(super) fn replace_selection_or_insert(&mut self, insert: &str) {
        let (lo, hi) = self.selection_range().unwrap_or_else(|| {
            let caret = clamp_grapheme_boundary(&self.value, self.caret_byte);
            (caret, caret)
        });
        self.replace_range(lo, hi, insert);
    }

    pub(super) fn bump_revision(&mut self) -> u64 {
        self.revision = self.revision.saturating_add(1);
        self.revision
    }
}

#[derive(Debug, Clone)]
pub(super) struct TextInputMeta {
    pub(super) id: String,
    pub(super) local_id: String,
    pub(super) value: String,
    pub(super) multiline: bool,
    #[allow(dead_code)]
    pub(super) masked: bool,
    pub(super) disabled: bool,
    pub(super) read_only: bool,
    pub(super) escape_clears: bool,
    pub(super) escape_stays: bool,
    pub(super) frame: Option<String>,
    pub(super) submit_key: SubmitKey,
    pub(super) owner_plugin_id: Option<String>,
    pub(super) on_edit: Option<ActionTarget>,
    pub(super) on_submit: Option<ActionTarget>,
    pub(super) on_paste_image: Option<ActionTarget>,
    pub(super) on_list_key: Option<ActionTarget>,
    pub(super) list_has_tabs: bool,
    pub(super) submits_taken: Option<u64>,
}

impl MycenaHost {
    pub(super) fn clear_composing_on_focused(&mut self) {
        if let Some(id) = self.focus.focused_id.as_deref()
            && let Some(buf) = self.input_buffers.get_mut(id)
        {
            buf.is_composing = false;
            buf.composition_text.clear();
        }
    }

    pub(super) fn focused_input_meta(&self) -> Option<TextInputMeta> {
        let foc = self.focus.focused_id.as_deref()?;
        self.last_inputs_meta
            .iter()
            .find(|m| m.id == foc && !m.disabled)
            .cloned()
    }

    /// A key for the list that the field stands over.
    fn goes_to_list(&mut self, key: &str, modifiers: u8) -> bool {
        let Some(meta) = self.focused_input_meta() else {
            return false;
        };
        let is_empty = || {
            self.input_buffers
                .get(&meta.id)
                .map_or(meta.value.is_empty(), |b| b.value.is_empty())
        };
        let is_for_list = match key {
            "ArrowUp" | "ArrowDown" => modifiers == 0,
            "Tab" => meta.list_has_tabs && modifiers & !MOD_SHIFT == 0,
            "Backspace" => meta.list_has_tabs && modifiers == 0 && is_empty(),
            "Escape" => meta.list_has_tabs && modifiers == 0,
            _ => false,
        };
        let Some(list) = meta.on_list_key.as_ref().filter(|_| is_for_list) else {
            return false;
        };
        let press = KeyPress {
            key: key.to_owned(),
            modifiers,
            repeat: false,
            down: true,
        };
        self.dispatch_or_enqueue(meta.owner_plugin_id.clone(), with_payload(list, press.to_bytes()));
        true
    }

    pub(super) fn cycle_focus(&mut self, reverse: bool) {
        let focusable = collect_focus_order(
            &self.last_display_list.hit_boxes,
            &self.last_tracked_nodes,
            &self.last_links,
        );
        if focusable.is_empty() {
            return;
        }
        let cur_idx = self
            .focus
            .focused_id
            .as_deref()
            .and_then(|id| focusable.iter().position(|fid| fid == id));
        let next_idx = match (cur_idx, reverse) {
            (None, false) => 0,
            (None, true) => focusable.len().saturating_sub(1),
            (Some(i), false) => (i.saturating_add(1)) % focusable.len(),
            (Some(0), true) => focusable.len().saturating_sub(1),
            (Some(i), true) => i.saturating_sub(1),
        };
        let Some(next_id) = focusable.get(next_idx).cloned() else {
            return;
        };
        self.clear_composing_on_focused();
        self.focus.focused_id = Some(next_id.clone());
        if let Some(meta) = self.last_inputs_meta.iter().find(|m| m.id == next_id && !m.disabled) {
            let next_value = meta.value.clone();
            let buf = self
                .input_buffers
                .entry(next_id)
                .or_insert_with(|| InputBuffer::new(&next_value));
            buf.caret_byte = buf.value.len();
            buf.selection_anchor_byte = None;
        }
        self.sync_focus_snapshot(true);
        self.sync_focus_chain();
    }

    pub(super) fn on_key_down(&mut self, key: &str, modifiers: u8) {
        self.last_input_was_keyboard = true;
        let ctrl = (modifiers & (MOD_CTRL | MOD_META)) != 0;
        let shift = (modifiers & MOD_SHIFT) != 0;
        let alt = (modifiers & MOD_ALT) != 0;

        // IME composing guard: block Enter/Escape/Backspace/Delete/Tab (and navigation) while composing.
        if let Some(foc_id) = self.focus.focused_id.as_deref()
            && self.input_buffers.get(foc_id).is_some_and(|b| b.is_composing)
        {
            return;
        }

        // Before a dialog takes Tab to go round in it, and Escape to go away.
        if matches!(key, "Tab" | "Backspace" | "Escape") && self.goes_to_list(key, modifiers) {
            return;
        }

        // Topmost active overlay gets first refusal on Escape, plain Tab, and menu keys.
        if self.handle_overlay_key_down(key, modifiers) {
            return;
        }

        // Escape cancels an active drag gesture cleanly.
        if key == "Escape" && self.active_drag.as_ref().is_some_and(|d| d.started) {
            self.cancel_active_drag();
            return;
        }

        if key == "Tab" {
            self.cycle_focus(shift);
            return;
        }

        // Non-input keyboard actions: Enter/Space activate focused element; Ctrl/Cmd-C & Escape
        // manage document/VirtualList selection.
        if self.focused_input_meta().is_none() {
            if (key == "Enter" || key == " " || key == "Space")
                && let Some(foc_id) = self.focus.focused_id.clone()
            {
                if let Some(hb) = self
                    .last_display_list
                    .hit_boxes
                    .iter()
                    .rev()
                    .find(|h| h.id == foc_id && !h.disabled)
                    .cloned()
                    && (hb.action.is_some() || hb.is_copy_target)
                {
                    if hb.is_copy_target {
                        let _ = self.activate_copy_target(&hb.id);
                    }
                    if let Some(act) = hb.action {
                        self.dispatch_or_enqueue(hb.owner_plugin_id, act);
                    }
                    return;
                }
                if let Some(link) = self.last_links.iter().rev().find(|l| l.focus_id == foc_id).cloned() {
                    self.activate_link(&link, modifiers);
                    return;
                }
            }
            if ctrl && (key == "c" || key == "C") {
                if let Some(sel) = &self.text_selection
                    && !sel.is_empty()
                {
                    let res = extract_selected_text_with_keyed_cache(
                        sel,
                        &self.last_selectable_blocks,
                        &self.virtual_row_index_keys,
                        &self.virtual_row_cache,
                    );
                    self.copy(res.text.clone());
                    self.last_copy_result = Some(res);
                }
                return;
            }
            if key == "Escape" && self.text_selection.is_some() {
                self.clear_selection();
                return;
            }
        }

        let Some(meta) = self.focused_input_meta() else {
            return;
        };
        if self.goes_to_list(key, modifiers) {
            return;
        }

        let mut emit_edit = false;
        let mut emit_submit = false;
        let mut blur = false;
        let mut copied = None;

        // The lines on screen, of the text as it is now.
        let field = self.field_now(&meta.id);
        let measurer = Arc::clone(&self.measurer);

        let (val_snapshot, caret_snapshot, rev_snapshot) = {
            let buf = self
                .input_buffers
                .entry(meta.id.clone())
                .or_insert_with(|| InputBuffer::new(&meta.value));
            let goal_x = buf.goal_x.take();
            match key {
                "Left" | "ArrowLeft" => {
                    let target = if ctrl {
                        prev_word_boundary(&buf.value, buf.caret_byte)
                    } else if !shift && let Some((lo, _)) = buf.selection_range() {
                        lo
                    } else {
                        prev_grapheme_boundary(&buf.value, buf.caret_byte)
                    };
                    move_caret(buf, target, shift);
                }
                "Right" | "ArrowRight" => {
                    let target = if ctrl {
                        next_word_boundary(&buf.value, buf.caret_byte)
                    } else if !shift && let Some((_, hi)) = buf.selection_range() {
                        hi
                    } else {
                        next_grapheme_boundary(&buf.value, buf.caret_byte)
                    };
                    move_caret(buf, target, shift);
                }
                "Home" => {
                    let line = field.as_ref().map(|f| (f, f.line_of(buf.caret_byte)));
                    let target = line
                        .filter(|_| !ctrl)
                        .and_then(|(f, at)| f.lines.get(at))
                        .map_or(0, |l| l.start);
                    move_caret(buf, target, shift);
                }
                "End" => {
                    let line = field.as_ref().map(|f| (f, f.line_of(buf.caret_byte)));
                    let target = line.filter(|_| !ctrl).map_or(buf.value.len(), |(f, at)| {
                        f.byte_in_line(measurer.as_ref(), at, f32::MAX, Means::Caret)
                    });
                    move_caret(buf, target, shift);
                }
                "Up" | "ArrowUp" => {
                    let (target, x) = line_beside(field.as_ref(), measurer.as_ref(), buf, goal_x, key.ends_with("Up"));
                    move_caret(buf, target, shift);
                    buf.goal_x = x;
                }
                "Down" | "ArrowDown" => {
                    let (target, x) = line_beside(field.as_ref(), measurer.as_ref(), buf, goal_x, key.ends_with("Up"));
                    move_caret(buf, target, shift);
                    buf.goal_x = x;
                }
                "Backspace" => {
                    if !meta.read_only {
                        if buf.selection_range().is_some() {
                            buf.push_undo();
                            let _ = buf.delete_selection();
                            emit_edit = true;
                        } else if buf.caret_byte > 0 {
                            buf.push_undo();
                            let lo = if ctrl {
                                prev_word_boundary(&buf.value, buf.caret_byte)
                            } else {
                                prev_grapheme_boundary(&buf.value, buf.caret_byte)
                            };
                            let hi = clamp_grapheme_boundary(&buf.value, buf.caret_byte);
                            buf.replace_range(lo, hi, "");
                            emit_edit = true;
                        }
                    }
                }
                "Delete" => {
                    if !meta.read_only {
                        if buf.selection_range().is_some() {
                            buf.push_undo();
                            let _ = buf.delete_selection();
                            emit_edit = true;
                        } else if buf.caret_byte < buf.value.len() {
                            buf.push_undo();
                            let lo = clamp_grapheme_boundary(&buf.value, buf.caret_byte);
                            let hi = if ctrl {
                                next_word_boundary(&buf.value, buf.caret_byte)
                            } else {
                                next_grapheme_boundary(&buf.value, buf.caret_byte)
                            };
                            buf.replace_range(lo, hi, "");
                            emit_edit = true;
                        }
                    }
                }
                "Escape" if meta.escape_clears && !meta.read_only => {
                    if !buf.value.is_empty() {
                        buf.push_undo();
                        let end = buf.value.len();
                        buf.replace_range(0, end, "");
                        emit_edit = true;
                    }
                }
                "Escape" => {
                    if buf.selection_range().is_some() {
                        buf.selection_anchor_byte = None;
                    } else if !meta.escape_stays {
                        blur = true;
                    }
                }
                "Enter" => {
                    if !meta.read_only {
                        match meta.submit_key {
                            SubmitKey::Enter => {
                                if ctrl {
                                    if meta.on_submit.is_some() {
                                        emit_submit = true;
                                    }
                                } else if shift && meta.multiline {
                                    buf.push_undo();
                                    buf.replace_selection_or_insert("\n");
                                    emit_edit = true;
                                } else if meta.on_submit.is_some() {
                                    emit_submit = true;
                                } else if meta.multiline {
                                    buf.push_undo();
                                    buf.replace_selection_or_insert("\n");
                                    emit_edit = true;
                                }
                            }
                            SubmitKey::ModEnter => {
                                if ctrl {
                                    if meta.on_submit.is_some() {
                                        emit_submit = true;
                                    }
                                } else if meta.multiline {
                                    buf.push_undo();
                                    buf.replace_selection_or_insert("\n");
                                    emit_edit = true;
                                }
                            }
                            SubmitKey::None => {
                                if meta.multiline {
                                    buf.push_undo();
                                    buf.replace_selection_or_insert("\n");
                                    emit_edit = true;
                                }
                            }
                        }
                    }
                }
                k if ctrl && (k == "a" || k == "A") => {
                    buf.selection_anchor_byte = Some(0);
                    buf.caret_byte = buf.value.len();
                }
                k if ctrl && (k == "c" || k == "C") => {
                    if !meta.masked
                        && let Some((lo, hi)) = buf.selection_range()
                        && let Some(slice) = buf.value.get(lo..hi)
                    {
                        copied = Some(truncate_utf8_bytes(slice, MAX_PASTE_BYTES).to_owned());
                    }
                }
                k if ctrl && (k == "x" || k == "X") => {
                    if let Some((lo, hi)) = buf.selection_range() {
                        if !meta.masked
                            && let Some(slice) = buf.value.get(lo..hi)
                        {
                            copied = Some(truncate_utf8_bytes(slice, MAX_PASTE_BYTES).to_owned());
                        }
                        if !meta.read_only {
                            buf.push_undo();
                            let _ = buf.delete_selection();
                            emit_edit = true;
                        }
                    }
                }
                k if (ctrl && !alt && (k == "v" || k == "V")) || (shift && !ctrl && !alt && k == "Insert") => {
                    if !meta.read_only {
                        let mut stats = DecodeStats::default();
                        let clipped = truncate_utf8_bytes(&self.clipboard, MAX_PASTE_BYTES);
                        let clean = sanitize_text(clipped, meta.multiline, MAX_INPUT_TEXT_CHARS, &mut stats);
                        let bounded = cap_insert_to_max_chars(buf, &clean, MAX_INPUT_TEXT_CHARS);
                        if !bounded.is_empty() {
                            buf.push_undo();
                            buf.replace_selection_or_insert(&bounded);
                            emit_edit = true;
                        }
                    }
                }
                k if ctrl && ((shift && (k == "z" || k == "Z")) || (!shift && (k == "y" || k == "Y"))) => {
                    if !meta.read_only
                        && let Some((next_val, next_caret)) = buf.redo_stack.pop_back()
                    {
                        if buf.undo_stack.len() >= MAX_UNDO_SNAPSHOTS {
                            let _ = buf.undo_stack.pop_front();
                        }
                        buf.undo_stack.push_back((buf.value.clone(), buf.caret_byte));
                        buf.value = next_val;
                        buf.caret_byte = clamp_grapheme_boundary(&buf.value, next_caret);
                        buf.selection_anchor_byte = None;
                        emit_edit = true;
                    }
                }
                k if ctrl && !shift && (k == "z" || k == "Z") => {
                    if !meta.read_only
                        && let Some((prev_val, prev_caret)) = buf.undo_stack.pop_back()
                    {
                        buf.push_redo();
                        buf.value = prev_val;
                        buf.caret_byte = clamp_grapheme_boundary(&buf.value, prev_caret);
                        buf.selection_anchor_byte = None;
                        emit_edit = true;
                    }
                }
                _ => {}
            }

            let rev = if emit_edit { buf.bump_revision() } else { buf.revision };
            (buf.value.clone(), buf.caret_byte, rev)
        };

        if let Some(text) = copied {
            self.copy(text);
        }
        if blur {
            self.set_focused_id(None);
        } else {
            self.sync_focus_snapshot(true);
        }
        if emit_edit {
            self.dispatch_text_edit(&meta, val_snapshot.clone(), caret_snapshot, rev_snapshot);
        }
        if emit_submit {
            self.dispatch_text_submit(&meta, val_snapshot, modifiers);
            let now_ms = self.clock.now_ms();
            if let Some(buf) = self
                .input_buffers
                .get_mut(&meta.id)
                .filter(|_| meta.submits_taken.is_some())
            {
                buf.submitted(now_ms);
                self.sync_focus_snapshot(true);
            }
        }
    }

    pub(super) fn on_text_insert(&mut self, text: &str) {
        let Some(meta) = self.focused_input_meta() else {
            return;
        };
        if meta.read_only {
            return;
        }
        let (val_snapshot, caret_snapshot, rev_snapshot) = {
            let buf = self
                .input_buffers
                .entry(meta.id.clone())
                .or_insert_with(|| InputBuffer::new(&meta.value));
            if buf.is_composing {
                return;
            }
            let mut stats = DecodeStats::default();
            let clean = sanitize_text(text, meta.multiline, MAX_INPUT_TEXT_CHARS, &mut stats);
            let bounded = cap_insert_to_max_chars(buf, &clean, MAX_INPUT_TEXT_CHARS);
            if bounded.is_empty() {
                return;
            }
            buf.push_undo();
            buf.replace_selection_or_insert(&bounded);
            let rev = buf.bump_revision();
            (buf.value.clone(), buf.caret_byte, rev)
        };
        self.sync_focus_snapshot(true);
        self.dispatch_text_edit(&meta, val_snapshot, caret_snapshot, rev_snapshot);
    }

    pub(super) fn on_composition_update(&mut self, text: &str) {
        let Some(meta) = self.focused_input_meta() else {
            return;
        };
        if meta.read_only {
            return;
        }
        let buf = self
            .input_buffers
            .entry(meta.id.clone())
            .or_insert_with(|| InputBuffer::new(&meta.value));
        if text.is_empty() {
            buf.is_composing = false;
            buf.composition_text.clear();
        } else {
            buf.is_composing = true;
            buf.composition_text = text.to_owned();
        }
        self.sync_focus_snapshot(true);
    }

    pub(super) fn on_composition_end(&mut self, text: &str) {
        let Some(meta) = self.focused_input_meta() else {
            return;
        };
        if meta.read_only {
            return;
        }
        let maybe_edit = {
            let buf = self
                .input_buffers
                .entry(meta.id.clone())
                .or_insert_with(|| InputBuffer::new(&meta.value));
            buf.is_composing = false;
            buf.composition_text.clear();
            let mut stats = DecodeStats::default();
            let clean = sanitize_text(text, meta.multiline, MAX_INPUT_TEXT_CHARS, &mut stats);
            let bounded = cap_insert_to_max_chars(buf, &clean, MAX_INPUT_TEXT_CHARS);
            if bounded.is_empty() {
                None
            } else {
                buf.push_undo();
                buf.replace_selection_or_insert(&bounded);
                let rev = buf.bump_revision();
                Some((buf.value.clone(), buf.caret_byte, rev))
            }
        };
        if let Some((val, caret, rev)) = maybe_edit {
            self.sync_focus_snapshot(true);
            self.dispatch_text_edit(&meta, val, caret, rev);
        }
    }

    /// What is selected in the field with the keyboard; never of one that hides what is in it.
    pub(super) fn selected_in_field(&self) -> Option<String> {
        let meta = self.focused_input_meta().filter(|m| !m.masked)?;
        let buf = self.input_buffers.get(&meta.id)?;
        let (lo, hi) = buf.selection_range()?;
        buf.value.get(lo..hi).map(str::to_owned)
    }

    pub(super) fn on_paste(&mut self, text: &str) {
        let Some(meta) = self.focused_input_meta() else {
            return;
        };
        if meta.read_only {
            return;
        }
        let clipped = truncate_utf8_bytes(text, MAX_PASTE_BYTES);
        let mut stats = DecodeStats::default();
        let clean = sanitize_text(clipped, meta.multiline, MAX_INPUT_TEXT_CHARS, &mut stats);
        if clean.is_empty() {
            return;
        }
        let (val_snapshot, caret_snapshot, rev_snapshot) = {
            let buf = self
                .input_buffers
                .entry(meta.id.clone())
                .or_insert_with(|| InputBuffer::new(&meta.value));
            if buf.is_composing {
                return;
            }
            let bounded = cap_insert_to_max_chars(buf, &clean, MAX_INPUT_TEXT_CHARS);
            if bounded.is_empty() {
                return;
            }
            buf.push_undo();
            buf.replace_selection_or_insert(&bounded);
            let rev = buf.bump_revision();
            (buf.value.clone(), buf.caret_byte, rev)
        };
        self.sync_focus_snapshot(true);
        self.dispatch_text_edit(&meta, val_snapshot, caret_snapshot, rev_snapshot);
    }

    pub(super) fn on_paste_image(
        &mut self,
        target_id: Option<&str>,
        mime: &str,
        mut bytes: Vec<u8>,
        width: u32,
        height: u32,
    ) {
        let Some(meta) = (match target_id {
            Some(id) => self
                .last_inputs_meta
                .iter()
                .find(|m| m.id == id && !m.disabled)
                .cloned(),
            None => self.focused_input_meta(),
        }) else {
            return;
        };
        if meta.read_only {
            return;
        }
        if self.input_buffers.get(&meta.id).is_some_and(|b| b.is_composing) {
            return;
        }
        let Some(target) = &meta.on_paste_image else {
            return;
        };
        let mut stats = DecodeStats::default();
        let clean_mime = sanitize_text(mime, false, 64, &mut stats);
        if !clean_mime.to_ascii_lowercase().starts_with("image/") {
            return;
        }
        if bytes.len() > MAX_PASTE_IMAGE_BYTES {
            // A part of it would be a damaged one.
            bytes = Vec::new();
        }
        let msg = PastedImage {
            id: meta.local_id.clone(),
            mime: clean_mime,
            bytes: crate::proto::BoundedList::try_new(bytes).unwrap_or_default(),
            width,
            height,
        };
        let action = target.with_payload(msg.to_bytes());
        self.dispatch_folding(meta.owner_plugin_id.clone(), action, Carries::PastedImage, Fold::Never);
    }

    pub(super) fn dispatch_text_edit(&mut self, meta: &TextInputMeta, value: String, cursor_byte: usize, rev: u64) {
        let Some(target) = &meta.on_edit else {
            return;
        };
        if let Some(buf) = self.input_buffers.get_mut(&meta.id) {
            buf.note_sent(&value);
        }
        let cmd = TextEditCmd {
            id: meta.local_id.clone(),
            value,
            cursor_byte,
            revision: rev,
        };
        let action = target.with_payload(cmd.to_bytes());
        // Each edit carries the whole value.
        self.dispatch_folding(
            meta.owner_plugin_id.clone(),
            action,
            Carries::Message,
            Fold::Newest(format!("edit {}", meta.id)),
        );
    }

    pub(super) fn dispatch_text_submit(&mut self, meta: &TextInputMeta, value: String, modifiers: u8) {
        let Some(target) = &meta.on_submit else {
            return;
        };
        let cmd = TextSubmit {
            id: meta.local_id.clone(),
            value,
            modifiers,
        };
        let action = target.with_payload(cmd.to_bytes());
        self.dispatch_or_enqueue(meta.owner_plugin_id.clone(), action);
    }

    pub(super) fn sync_inputs(&mut self) -> (ViewNode, BTreeMap<String, ViewNode>) {
        let mut inputs_meta = Vec::new();
        collect_inputs(
            &self.root_view,
            &self.root_key,
            None,
            &self.child_views,
            &self.child_has_input,
            None,
            None,
            &mut inputs_meta,
            0,
        );

        let now_ms = self.clock.now_ms();
        for meta in &inputs_meta {
            if let Some(buf) = self.input_buffers.get_mut(&meta.id) {
                if !buf.is_from_before(meta.submits_taken, now_ms) {
                    buf.sync_from_app(&meta.value);
                }
            } else {
                self.input_buffers
                    .insert(meta.id.clone(), InputBuffer::new(&meta.value));
            }
        }
        self.last_inputs_meta = inputs_meta;

        // Apply live host-owned input buffer values onto the tree before layout, cloning only
        // child fragments that actually contain a text input.
        let mut root_clone = self.root_view.clone();
        if !self.input_buffers.is_empty() {
            apply_input_overrides(&mut root_clone, &self.input_buffers);
        }
        let mut overridden_children = BTreeMap::new();
        if !self.input_buffers.is_empty() {
            for (k, has_in) in &self.child_has_input {
                if *has_in && let Some(node_arc) = self.child_views.get(k) {
                    let mut cloned = node_arc.as_ref().clone();
                    apply_input_overrides(&mut cloned, &self.input_buffers);
                    overridden_children.insert(k.clone(), cloned);
                }
            }
        }
        (root_clone, overridden_children)
    }

    pub(super) fn build_caret(&self) -> Option<TextInputCaret> {
        let foc_id = self.focus.focused_id.as_deref()?;
        let buf = self.input_buffers.get(foc_id)?;
        let (sel_s, sel_e) = match buf.selection_range() {
            Some((a, b)) => (Some(a), Some(b)),
            None => (None, None),
        };
        Some(TextInputCaret {
            id: foc_id.to_owned(),
            caret_byte: clamp_grapheme_boundary(&buf.value, buf.caret_byte),
            selection_start_byte: sel_s,
            selection_end_byte: sel_e,
        })
    }
}

/// The message that a target stands for, with what is in it now.
fn with_payload(target: &ActionTarget, payload: Vec<u8>) -> ActionTarget {
    target.with_payload(payload)
}

// ========================================================================= Pure grapheme & tree helpers

fn prev_word_boundary(s: &str, byte_idx: usize) -> usize {
    let cur = clamp_grapheme_boundary(s, byte_idx);
    let Some(head) = s.get(..cur) else {
        return 0;
    };
    let mut iter = head.grapheme_indices(true).rev().peekable();
    while let Some(&(_, g)) = iter.peek() {
        if is_word_grapheme(g) {
            break;
        }
        let _ = iter.next();
    }
    let mut pos = 0_usize;
    for (idx, g) in iter {
        if !is_word_grapheme(g) {
            return idx.saturating_add(g.len());
        }
        pos = idx;
    }
    pos
}

fn next_word_boundary(s: &str, byte_idx: usize) -> usize {
    let cur = clamp_grapheme_boundary(s, byte_idx);
    let Some(tail) = s.get(cur..) else {
        return s.len();
    };
    let mut iter = tail.grapheme_indices(true).peekable();
    while let Some(&(_, g)) = iter.peek() {
        if is_word_grapheme(g) {
            break;
        }
        let _ = iter.next();
    }
    for (rel, g) in iter {
        if !is_word_grapheme(g) {
            return cur.saturating_add(rel);
        }
    }
    s.len()
}

/// The place in the line above or below, and how far from its start the caret would like to be: it comes back there behind a short line.
fn line_beside(
    f: Option<&PlacedField>,
    m: &dyn TextMeasurer,
    buf: &InputBuffer,
    goal_x: Option<f32>,
    up: bool,
) -> (usize, Option<f32>) {
    let Some(f) = f else {
        return (if up { 0 } else { buf.value.len() }, None);
    };
    let line = f.line_of(buf.caret_byte);
    let x = goal_x.unwrap_or_else(|| f.x_in_line(m, line, buf.caret_byte));
    let to = if up {
        line.checked_sub(1)
    } else {
        line.checked_add(1).filter(|to| *to < f.lines.len())
    };
    match to {
        Some(to) => (f.byte_in_line(m, to, x, Means::Caret), Some(x)),
        None => (if up { 0 } else { buf.value.len() }, None),
    }
}

fn move_caret(buf: &mut InputBuffer, target: usize, shift: bool) {
    let next = clamp_grapheme_boundary(&buf.value, target);
    if shift {
        if buf.selection_anchor_byte.is_none() {
            buf.selection_anchor_byte = Some(clamp_grapheme_boundary(&buf.value, buf.caret_byte));
        }
    } else {
        buf.selection_anchor_byte = None;
    }
    buf.caret_byte = next;
}

fn ceil_grapheme_boundary(s: &str, byte_idx: usize) -> usize {
    let target = byte_idx.min(s.len());
    for (idx, g) in s.grapheme_indices(true) {
        if idx == target {
            return idx;
        }
        let end = idx.saturating_add(g.len());
        if target < end {
            return end;
        }
    }
    s.len()
}

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    truncate_grapheme_bytes(s, max_bytes)
}

fn cap_insert_to_max_chars(buf: &InputBuffer, clean: &str, max_chars: usize) -> String {
    let selected_chars = match buf.selection_range() {
        Some((lo, hi)) => buf.value.get(lo..hi).map(|s| s.chars().count()).unwrap_or(0),
        None => 0,
    };
    let kept_existing = buf.value.chars().count().saturating_sub(selected_chars);
    let room = max_chars.saturating_sub(kept_existing);
    let mut out = String::new();
    let mut used = 0_usize;
    for g in clean.graphemes(true) {
        let gc = g.chars().count();
        if used.saturating_add(gc) > room {
            break;
        }
        out.push_str(g);
        used = used.saturating_add(gc);
    }
    out
}

pub(super) fn apply_text_field_auto_grow(node: &mut ViewNode, config: &TextFieldConfig, measurer: &dyn TextMeasurer) {
    match node {
        ViewNode::TextInput {
            multiline,
            max_lines,
            size,
            weight,
            family,
            padding,
            line_height,
            ..
        } => {
            if let Some(max_h) = config.max_height {
                let sz = sanitize_px(*size);
                let m = measurer.metrics(sz, *weight, *family);
                let line_h = line_height.unwrap_or(m.line_height).max(1.0);
                let pad_v = sanitize_px(padding.top) + sanitize_px(padding.bottom);
                let vis_lines = ((max_h - pad_v) / line_h).floor().max(1.0) as u32;
                *multiline = true;
                *max_lines = vis_lines;
            }
        }
        ViewNode::Box { child: Some(ch), .. } => apply_text_field_auto_grow(ch, config, measurer),
        ViewNode::Box { child: None, .. }
        | ViewNode::Row { .. }
        | ViewNode::Column { .. }
        | ViewNode::Stack { .. }
        | ViewNode::Text { .. }
        | ViewNode::RichText { .. }
        | ViewNode::Icon { .. }
        | ViewNode::Circle { .. }
        | ViewNode::Divider { .. }
        | ViewNode::Spacer { .. }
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
    }
}

#[allow(clippy::too_many_arguments)]
fn collect_inputs(
    node: &ViewNode,
    root_key: &str,
    frag_scope: Option<&str>,
    children: &BTreeMap<String, Arc<ViewNode>>,
    child_has_input: &BTreeMap<String, bool>,
    owner_plugin_id: Option<&str>,
    field_cfg: Option<&TextFieldConfig>,
    inputs: &mut Vec<TextInputMeta>,
    depth: usize,
) {
    if depth > 64 {
        return;
    }
    match node {
        ViewNode::Box { child: Some(ch), .. } => {
            collect_inputs(
                ch,
                root_key,
                frag_scope,
                children,
                child_has_input,
                owner_plugin_id,
                field_cfg,
                inputs,
                depth + 1,
            );
        }
        ViewNode::Row { children: chs, .. }
        | ViewNode::Column { children: chs, .. }
        | ViewNode::Stack { children: chs, .. } => {
            for ch in chs {
                collect_inputs(
                    ch,
                    root_key,
                    frag_scope,
                    children,
                    child_has_input,
                    owner_plugin_id,
                    field_cfg,
                    inputs,
                    depth + 1,
                );
            }
        }
        ViewNode::TextInput {
            id,
            value,
            multiline,
            masked,
            disabled,
            on_edit,
            on_submit,
            ..
        } => {
            if owner_plugin_id.is_some() {
                return;
            }
            let local_id = frag_scope
                .and_then(|s| id.strip_prefix(s).and_then(|r| r.strip_prefix('/')))
                .unwrap_or(id)
                .to_owned();
            let effective_multiline = *multiline || field_cfg.is_some_and(|c| c.max_height.is_some());
            inputs.push(TextInputMeta {
                id: id.clone(),
                local_id,
                value: value.clone(),
                multiline: effective_multiline,
                masked: *masked,
                disabled: *disabled,
                read_only: field_cfg.is_some_and(|c| c.read_only),
                escape_clears: field_cfg.is_some_and(|c| c.escape_clears),
                escape_stays: field_cfg.is_some_and(|c| c.escape_stays),
                frame: field_cfg.and_then(|c| c.frame.clone()),
                submit_key: field_cfg.map(|c| c.submit_key).unwrap_or_else(|| {
                    if effective_multiline {
                        SubmitKey::ModEnter
                    } else {
                        SubmitKey::Enter
                    }
                }),
                owner_plugin_id: None,
                on_edit: on_edit.clone(),
                on_submit: on_submit.clone(),
                on_paste_image: field_cfg.and_then(|c| c.on_paste_image.clone()),
                on_list_key: field_cfg.and_then(|c| c.on_list_key.clone()),
                list_has_tabs: field_cfg.is_some_and(|c| c.list_has_tabs),
                submits_taken: field_cfg.and_then(|c| c.submits_taken),
            });
        }
        ViewNode::VirtualList { items, .. } => {
            for item in items {
                collect_inputs(
                    item,
                    root_key,
                    frag_scope,
                    children,
                    child_has_input,
                    owner_plugin_id,
                    field_cfg,
                    inputs,
                    depth + 1,
                );
            }
        }
        ViewNode::ScrollBox { child: Some(ch), .. } => {
            collect_inputs(
                ch,
                root_key,
                frag_scope,
                children,
                child_has_input,
                owner_plugin_id,
                field_cfg,
                inputs,
                depth + 1,
            );
        }
        ViewNode::Child { frag_key } => {
            if child_has_input.get(frag_key).copied().unwrap_or(true)
                && let Some(ch) = children.get(frag_key)
            {
                let child_scope = frag_key
                    .strip_prefix(root_key)
                    .and_then(|r| r.strip_prefix('/'))
                    .filter(|s| !s.is_empty());
                collect_inputs(
                    ch,
                    root_key,
                    child_scope,
                    children,
                    child_has_input,
                    owner_plugin_id,
                    field_cfg,
                    inputs,
                    depth + 1,
                );
            }
        }
        ViewNode::StateWrap { child, .. } => {
            collect_inputs(
                child,
                root_key,
                frag_scope,
                children,
                child_has_input,
                owner_plugin_id,
                field_cfg,
                inputs,
                depth + 1,
            );
        }
        ViewNode::Overlay { anchor, content, .. } => {
            collect_inputs(
                anchor,
                root_key,
                frag_scope,
                children,
                child_has_input,
                owner_plugin_id,
                field_cfg,
                inputs,
                depth + 1,
            );
            if let Some(c) = content {
                collect_inputs(
                    c,
                    root_key,
                    frag_scope,
                    children,
                    child_has_input,
                    owner_plugin_id,
                    None,
                    inputs,
                    depth + 1,
                );
            }
        }
        ViewNode::Tooltip { child, .. }
        | ViewNode::Drag { child, .. }
        | ViewNode::Selectable { child, .. }
        | ViewNode::Links { child, .. }
        | ViewNode::Motion { child, .. } => {
            collect_inputs(
                child,
                root_key,
                frag_scope,
                children,
                child_has_input,
                owner_plugin_id,
                field_cfg,
                inputs,
                depth + 1,
            );
        }
        ViewNode::TextField { config, child } => {
            collect_inputs(
                child,
                root_key,
                frag_scope,
                children,
                child_has_input,
                owner_plugin_id,
                Some(config),
                inputs,
                depth + 1,
            );
        }
        ViewNode::Box { child: None, .. }
        | ViewNode::ScrollBox { child: None, .. }
        | ViewNode::Text { .. }
        | ViewNode::RichText { .. }
        | ViewNode::Icon { .. }
        | ViewNode::Circle { .. }
        | ViewNode::Divider { .. }
        | ViewNode::Spacer { .. }
        | ViewNode::PluginSlot { .. }
        | ViewNode::Image { .. } => {}
    }
}

fn apply_input_overrides(node: &mut ViewNode, buffers: &BTreeMap<String, InputBuffer>) {
    match node {
        ViewNode::Box { child: Some(ch), .. } | ViewNode::ScrollBox { child: Some(ch), .. } => {
            apply_input_overrides(ch, buffers)
        }
        ViewNode::Row { children, .. } | ViewNode::Column { children, .. } | ViewNode::Stack { children, .. } => {
            for ch in children {
                apply_input_overrides(ch, buffers);
            }
        }
        ViewNode::VirtualList { items, .. } => {
            for item in items {
                apply_input_overrides(item, buffers);
            }
        }
        ViewNode::TextInput { id, value, .. } => {
            if let Some(buf) = buffers.get(id) {
                *value = buf.value.clone();
            }
        }
        ViewNode::StateWrap { child, .. } => apply_input_overrides(child, buffers),
        ViewNode::Overlay { anchor, content, .. } => {
            apply_input_overrides(anchor, buffers);
            if let Some(c) = content {
                apply_input_overrides(c, buffers);
            }
        }
        ViewNode::Tooltip { child, .. }
        | ViewNode::Drag { child, .. }
        | ViewNode::Selectable { child, .. }
        | ViewNode::Links { child, .. }
        | ViewNode::TextField { child, .. }
        | ViewNode::Motion { child, .. } => apply_input_overrides(child, buffers),
        ViewNode::Box { child: None, .. }
        | ViewNode::ScrollBox { child: None, .. }
        | ViewNode::Text { .. }
        | ViewNode::RichText { .. }
        | ViewNode::Icon { .. }
        | ViewNode::Circle { .. }
        | ViewNode::Divider { .. }
        | ViewNode::Spacer { .. }
        | ViewNode::PluginSlot { .. }
        | ViewNode::Child { .. }
        | ViewNode::Image { .. } => {}
    }
}
