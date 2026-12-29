//! Pure reading-order text selection, grapheme-cluster boundaries, styled word/block hit-testing,
//! highlight geometry, and copy extraction across neighbouring texts and `VirtualList` rows.
//!
//! `wasm32`-clean with zero panicking indexing or string slicing.

#![cfg_attr(not(feature = "host"), allow(dead_code, unused_imports))]

use crate::font::TextMeasurer;
use crate::proto::Rect;
use std::collections::BTreeMap;
use unicode_segmentation::UnicodeSegmentation;

/// Maximum number of scrolled-out `VirtualList` rows cached by the host while a selection is open.
pub(crate) const MAX_SELECTION_VIRTUAL_ROWS: usize = 512;

/// Maximum UTF-8 byte length produced when copying a text selection (matches `MAX_PASTE_BYTES`).
pub const MAX_SELECTION_COPY_BYTES: usize = 64 * 1024;

/// Maximum interval between consecutive clicks for double-click (word) and triple-click (block).
pub(crate) const MULTI_CLICK_WINDOW_MS: u64 = 400;

/// Maximum pointer travel in logical pixels between consecutive clicks in a multi-click sequence.
pub(crate) const MULTI_CLICK_MAX_DIST_PX: f32 = 5.0;

mod internal_types {
    use crate::font::TextStyle;
    use crate::proto::{FontFamily, FontWeight, Rect};

    /// Stable reading-order key for a selectable text block.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum SelectableOrderKey {
        /// Non-virtualized text block in pre-order traversal of the document.
        Document(usize),
        /// Text block inside a `VirtualList`, ordered globally by `list_order` relative to document
        /// blocks, then `(scroll_id, row_index, local_index)` within that list.
        VirtualRow {
            list_order: usize,
            scroll_id: String,
            row_index: u64,
            local_index: usize,
        },
    }

    impl SelectableOrderKey {
        #[inline]
        fn order_slot(&self) -> usize {
            match self {
                Self::Document(ord) => *ord,
                Self::VirtualRow { list_order, .. } => *list_order,
            }
        }
    }

    impl Ord for SelectableOrderKey {
        fn cmp(&self, other: &Self) -> std::cmp::Ordering {
            self.order_slot()
                .cmp(&other.order_slot())
                .then_with(|| match (self, other) {
                    (Self::Document(a), Self::Document(b)) => a.cmp(b),
                    (Self::Document(_), Self::VirtualRow { .. }) => std::cmp::Ordering::Less,
                    (Self::VirtualRow { .. }, Self::Document(_)) => std::cmp::Ordering::Greater,
                    (
                        Self::VirtualRow {
                            scroll_id: sa,
                            row_index: ra,
                            local_index: la,
                            ..
                        },
                        Self::VirtualRow {
                            scroll_id: sb,
                            row_index: rb,
                            local_index: lb,
                            ..
                        },
                    ) => sa.cmp(sb).then_with(|| ra.cmp(rb)).then_with(|| la.cmp(lb)),
                })
        }
    }

    impl PartialOrd for SelectableOrderKey {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
            Some(self.cmp(other))
        }
    }

    /// One laid-out visual line belonging to a [`SelectableBlock`].
    #[derive(Debug, Clone)]
    pub struct SelectableLine {
        pub rect: Rect,
        #[cfg_attr(not(feature = "internals"), allow(dead_code))]
        pub baseline_y: f32,
        pub text: String,
        pub byte_start: usize,
        pub byte_end: usize,
        pub size: f32,
        pub weight: FontWeight,
        pub family: FontFamily,
        pub italic: bool,
        pub font_stack: Vec<String>,
        pub letter_spacing: f32,
        pub tabular_nums: bool,
        pub cmd_index: Option<usize>,
    }

    impl SelectableLine {
        pub fn text_style(&self) -> TextStyle<'_> {
            TextStyle {
                weight: self.weight,
                family: self.family,
                italic: self.italic,
                font_stack: &self.font_stack,
                letter_spacing: self.letter_spacing,
                tabular_nums: self.tabular_nums,
            }
        }
    }

    /// A selectable `Text` or `RichText` block in reading order.
    #[derive(Debug, Clone)]
    pub struct SelectableBlock {
        pub key: SelectableOrderKey,
        pub owner_plugin_id: Option<String>,
        pub full_text: String,
        pub lines: Vec<SelectableLine>,
        pub bounds: Option<Rect>,
        pub paint_order: u32,
        pub block_break_after: bool,
    }
}

#[cfg(not(feature = "internals"))]
pub(crate) use internal_types::{SelectableBlock, SelectableLine, SelectableOrderKey};
#[cfg(feature = "internals")]
pub use internal_types::{SelectableBlock, SelectableLine, SelectableOrderKey};

/// One endpoint (anchor or focus) of an active text selection.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SelectionPoint {
    pub(crate) key: SelectableOrderKey,
    pub byte_offset: usize,
}

impl SelectionPoint {
    #[cfg(feature = "internals")]
    pub fn new(key: SelectableOrderKey, byte_offset: usize) -> Self {
        Self { key, byte_offset }
    }
}

/// Active host-owned text selection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextSelection {
    pub anchor: SelectionPoint,
    pub focus: SelectionPoint,
    pub owner_plugin_id: Option<String>,
}

impl TextSelection {
    pub fn ordered(&self) -> (&SelectionPoint, &SelectionPoint) {
        if self.anchor <= self.focus {
            (&self.anchor, &self.focus)
        } else {
            (&self.focus, &self.anchor)
        }
    }

    pub fn is_empty(&self) -> bool {
        self.anchor == self.focus
    }
}

/// Result of copying an active [`TextSelection`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CopyResult {
    pub text: String,
    /// `true` if copying hit `MAX_SELECTION_COPY_BYTES`, `MAX_SELECTION_VIRTUAL_ROWS`, or a gap
    /// of unvisited `VirtualList` rows never sent to the host.
    pub truncated: bool,
    /// Number of unvisited `VirtualList` rows skipped/halted at because the host never received them.
    pub missing_virtual_rows: u64,
}

/// Clamp `byte_idx` downward to a valid extended grapheme cluster boundary in `s`.
pub(crate) fn clamp_grapheme_boundary(s: &str, byte_idx: usize) -> usize {
    if byte_idx >= s.len() {
        return s.len();
    }
    let mut last = 0_usize;
    for (idx, _) in s.grapheme_indices(true) {
        if idx > byte_idx {
            break;
        }
        last = idx;
    }
    last
}

/// Clamp `byte_idx` downward to a valid grapheme cluster (and therefore UTF-8) boundary in `s`.
#[allow(dead_code)]
pub(crate) fn clamp_utf8_boundary(s: &str, byte_idx: usize) -> usize {
    clamp_grapheme_boundary(s, byte_idx)
}

/// Step backward by one extended grapheme cluster from `byte_idx`.
pub(crate) fn prev_grapheme_boundary(s: &str, byte_idx: usize) -> usize {
    let cur = clamp_grapheme_boundary(s, byte_idx);
    if cur == 0 {
        return 0;
    }
    s.get(..cur)
        .and_then(|head| head.grapheme_indices(true).next_back().map(|(idx, _)| idx))
        .unwrap_or(0)
}

/// Step forward by one extended grapheme cluster from `byte_idx`.
pub(crate) fn next_grapheme_boundary(s: &str, byte_idx: usize) -> usize {
    let cur = clamp_grapheme_boundary(s, byte_idx);
    s.get(cur..)
        .and_then(|tail| tail.graphemes(true).next().map(|g| cur.saturating_add(g.len())))
        .unwrap_or(s.len())
}

/// Truncate `s` to at most `max_bytes` without ever cutting inside an extended grapheme cluster.
pub(crate) fn truncate_grapheme_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut cut = 0_usize;
    for (idx, g) in s.grapheme_indices(true) {
        let end = idx.saturating_add(g.len());
        if end > max_bytes {
            break;
        }
        cut = end;
    }
    s.get(..cut).unwrap_or("")
}

#[inline]
pub(crate) fn is_word_grapheme(g: &str) -> bool {
    g.chars().any(|ch| ch.is_alphanumeric() || ch == '_')
}

#[inline]
fn grapheme_class(g: &str) -> u8 {
    if is_word_grapheme(g) {
        0
    } else if g.chars().all(char::is_whitespace) {
        1
    } else {
        2
    }
}

/// Compute the grapheme-aligned byte range `(lo, hi)` of the word (or punctuation/space run) at
/// `byte_idx` for double-click selection.
fn word_range_at_impl(text: &str, byte_idx: usize) -> (usize, usize) {
    if text.is_empty() {
        return (0, 0);
    }
    let cur = clamp_grapheme_boundary(text, byte_idx);
    let (pivot_start, pivot_g) = match text.get(cur..).and_then(|t| t.graphemes(true).next()) {
        Some(g) => (cur, g),
        None => match text.grapheme_indices(true).next_back() {
            Some((idx, g)) => (idx, g),
            None => return (0, 0),
        },
    };
    let class = grapheme_class(pivot_g);
    let mut lo = pivot_start;
    if let Some(head) = text.get(..pivot_start) {
        for (idx, g) in head.grapheme_indices(true).rev() {
            if grapheme_class(g) != class {
                break;
            }
            lo = idx;
        }
    }
    let mut hi = pivot_start.saturating_add(pivot_g.len());
    if let Some(tail) = text.get(hi..) {
        for (rel, g) in tail.grapheme_indices(true) {
            if grapheme_class(g) != class {
                hi = hi.saturating_add(rel);
                return (lo, hi);
            }
        }
        hi = text.len();
    }
    (lo, hi)
}

/// Compute the full block range `(0, full_text.len())` for triple-click selection.
pub(crate) fn block_range(block: &SelectableBlock) -> (usize, usize) {
    (0, block.full_text.len())
}

/// Measure the grapheme-aligned relative byte offset within `line.text` closest to `px`,
/// respecting all text styling (`letter_spacing`, `tabular_nums`, `italic`, `font_stack`).
fn rendered_byte_offset_in_line(line: &SelectableLine, px: f32, measurer: &dyn TextMeasurer) -> usize {
    if line.text.is_empty() || px <= line.rect.x {
        return 0;
    }
    let style = line.text_style();
    let target = px - line.rect.x;
    let mut acc = 0.0_f32;
    let mut prev: Option<char> = None;
    for (rel, g) in line.text.grapheme_indices(true) {
        let kern = prev
            .zip(g.chars().next())
            .map_or(0.0, |(p, ch)| measurer.kern_styled(p, ch, line.size, style));
        let cluster_w = kern + measurer.letter_width(g, line.size, style);
        prev = g.chars().next_back();
        if target < acc + cluster_w * 0.5 {
            return rel;
        }
        acc += cluster_w;
    }
    line.text.len()
}

/// Measure the grapheme-aligned byte offset within `line` closest to pointer coordinate `px`.
fn byte_offset_in_line_impl(line: &SelectableLine, px: f32, measurer: &dyn TextMeasurer) -> usize {
    let rel = rendered_byte_offset_in_line(line, px, measurer);
    if rel >= line.text.len() {
        line.byte_end
    } else {
        line.byte_start.saturating_add(rel).min(line.byte_end)
    }
}

/// Build monotonic `(rendered_byte, source_byte)` anchors mapping a laid-out line string (which
/// may have collapsed whitespace or trailing ellipsis) to its original slice in `full_text`.
fn build_rendered_source_anchors(rendered: &str, source_slice: &str) -> Vec<(usize, usize)> {
    let mut anchors = Vec::with_capacity(rendered.len().min(64).saturating_add(2));
    anchors.push((0, 0));
    if rendered == source_slice {
        for (idx, g) in rendered.grapheme_indices(true) {
            let end = idx.saturating_add(g.len());
            anchors.push((end, end));
        }
        return anchors;
    }

    let mut r_pos = 0_usize;
    let mut s_pos = 0_usize;
    while r_pos < rendered.len() {
        let r_rem = rendered.get(r_pos..).unwrap_or("");
        let s_rem = source_slice.get(s_pos..).unwrap_or("");
        let Some(g) = r_rem.graphemes(true).next() else {
            break;
        };
        if s_rem.starts_with(g) {
            if g == " " {
                // Distinguish preserved spaces (Pre/PreWrap) from collapsed whitespace runs.
                let next_r = r_rem.get(g.len()..).and_then(|t| t.chars().next());
                let next_s = s_rem.get(g.len()..).and_then(|t| t.chars().next());
                if !next_r.is_some_and(|c| c == ' ' || c == '\t')
                    && next_s.is_some_and(|c| matches!(c, ' ' | '\t' | '\n' | '\r'))
                {
                    while let Some(wch) = source_slice.get(s_pos..).and_then(|t| t.chars().next()) {
                        if matches!(wch, ' ' | '\t' | '\n' | '\r') {
                            s_pos = s_pos.saturating_add(wch.len_utf8());
                        } else {
                            break;
                        }
                    }
                    r_pos = r_pos.saturating_add(1);
                    anchors.push((r_pos, s_pos));
                    continue;
                }
            }
            r_pos = r_pos.saturating_add(g.len());
            s_pos = s_pos.saturating_add(g.len());
            anchors.push((r_pos, s_pos));
            continue;
        }
        if g == " "
            && s_rem
                .chars()
                .next()
                .is_some_and(|c| matches!(c, ' ' | '\t' | '\n' | '\r'))
        {
            while let Some(wch) = source_slice.get(s_pos..).and_then(|t| t.chars().next()) {
                if matches!(wch, ' ' | '\t' | '\n' | '\r') {
                    s_pos = s_pos.saturating_add(wch.len_utf8());
                } else {
                    break;
                }
            }
            r_pos = r_pos.saturating_add(1);
            anchors.push((r_pos, s_pos));
            continue;
        }
        if r_rem == "…" || r_rem == "..." {
            r_pos = rendered.len();
            s_pos = source_slice.len();
            anchors.push((r_pos, s_pos));
            break;
        }
        r_pos = rendered.len();
        s_pos = source_slice.len();
        anchors.push((r_pos, s_pos));
        break;
    }
    if anchors
        .last()
        .is_none_or(|&(r, s)| r < rendered.len() || s < source_slice.len())
    {
        anchors.push((rendered.len(), source_slice.len()));
    }
    anchors
}

fn rendered_rel_to_source_rel(rendered: &str, source_slice: &str, r_rel: usize) -> usize {
    if r_rel == 0 {
        return 0;
    }
    if r_rel >= rendered.len() {
        return source_slice.len();
    }
    let anchors = build_rendered_source_anchors(rendered, source_slice);
    let mut best_s = 0_usize;
    for (ra, sa) in anchors {
        if ra > r_rel {
            break;
        }
        best_s = sa;
    }
    clamp_grapheme_boundary(source_slice, best_s)
}

fn source_rel_to_rendered_rel(rendered: &str, source_slice: &str, s_rel: usize, is_end: bool) -> usize {
    if s_rel == 0 {
        return 0;
    }
    if s_rel >= source_slice.len() {
        return rendered.len();
    }
    let anchors = build_rendered_source_anchors(rendered, source_slice);
    let mut prev_r = 0_usize;
    for (ra, sa) in anchors {
        if sa == s_rel {
            return clamp_grapheme_boundary(rendered, ra);
        }
        if sa > s_rel {
            let chosen = if is_end { ra } else { prev_r };
            return clamp_grapheme_boundary(rendered, chosen);
        }
        prev_r = ra;
    }
    rendered.len()
}

fn source_byte_offset_in_line(
    block: &SelectableBlock,
    line: &SelectableLine,
    px: f32,
    measurer: &dyn TextMeasurer,
) -> usize {
    let r_rel = rendered_byte_offset_in_line(line, px, measurer);
    let source_slice = block
        .full_text
        .get(line.byte_start..line.byte_end)
        .unwrap_or(&line.text);
    let s_rel = rendered_rel_to_source_rel(&line.text, source_slice, r_rel);
    clamp_grapheme_boundary(&block.full_text, line.byte_start.saturating_add(s_rel))
}

/// Hit-test `(x, y)` directly inside a laid-out selectable block.
pub(crate) fn hit_test_selectable_exact(
    blocks: &[SelectableBlock],
    x: f32,
    y: f32,
    measurer: &dyn TextMeasurer,
) -> Option<(SelectionPoint, Option<String>)> {
    let mut best_block: Option<&SelectableBlock> = None;
    for block in blocks.iter().rev() {
        let Some(bounds) = block.bounds else {
            continue;
        };
        if !bounds.contains(x, y) {
            continue;
        }
        if best_block.is_none_or(|cur| block.paint_order > cur.paint_order) {
            best_block = Some(block);
        }
    }
    let block = best_block?;
    let byte_offset = find_byte_in_block(block, x, y, measurer);
    Some((
        SelectionPoint {
            key: block.key.clone(),
            byte_offset,
        },
        block.owner_plugin_id.clone(),
    ))
}

/// Hit-test `(x, y)` for drag-extending a selection across neighbouring blocks in reading order,
/// snapping to the nearest line/block if the pointer moves into inter-row gaps or margins.
pub(crate) fn hit_test_selectable_nearest(
    blocks: &[SelectableBlock],
    x: f32,
    y: f32,
    owner_filter: Option<&str>,
    measurer: &dyn TextMeasurer,
) -> Option<SelectionPoint> {
    if let Some((pt, owner)) = hit_test_selectable_exact(blocks, x, y, measurer)
        && owner.as_deref() == owner_filter
    {
        return Some(pt);
    }

    let mut best: Option<(f32, &SelectableBlock, &SelectableLine)> = None;
    for block in blocks {
        if block.owner_plugin_id.as_deref() != owner_filter {
            continue;
        }
        if block.bounds.is_none() {
            continue;
        }
        for line in &block.lines {
            let dy = if y < line.rect.y {
                line.rect.y - y
            } else if y > line.rect.bottom() {
                y - line.rect.bottom()
            } else {
                0.0
            };
            let dx = if x < line.rect.x {
                line.rect.x - x
            } else if x > line.rect.right() {
                x - line.rect.right()
            } else {
                0.0
            };
            // Strongly prefer vertical row proximity first, then horizontal distance.
            let score = dy * 1000.0 + dx;
            if best.is_none_or(|(prev_score, _, _)| score < prev_score) {
                best = Some((score, block, line));
            }
        }
    }
    let (_, block, line) = best?;
    let byte_offset = if y < line.rect.y {
        clamp_grapheme_boundary(&block.full_text, line.byte_start)
    } else if y > line.rect.bottom() {
        clamp_grapheme_boundary(&block.full_text, line.byte_end)
    } else {
        source_byte_offset_in_line(block, line, x, measurer)
    };
    Some(SelectionPoint {
        key: block.key.clone(),
        byte_offset,
    })
}

fn find_byte_in_block(block: &SelectableBlock, x: f32, y: f32, measurer: &dyn TextMeasurer) -> usize {
    if block.lines.is_empty() {
        return 0;
    }
    let mut best: Option<(f32, &SelectableLine)> = None;
    for line in &block.lines {
        let dy = if y < line.rect.y {
            line.rect.y - y
        } else if y > line.rect.bottom() {
            y - line.rect.bottom()
        } else {
            0.0
        };
        if best.is_none_or(|(d, _)| dy < d) {
            best = Some((dy, line));
        }
    }
    let Some((_, line)) = best else {
        return 0;
    };
    source_byte_offset_in_line(block, line, x, measurer)
}

fn push_capped(out: &mut String, piece: &str, truncated: &mut bool) {
    if piece.is_empty() {
        return;
    }
    let rem = MAX_SELECTION_COPY_BYTES.saturating_sub(out.len());
    if rem == 0 {
        *truncated = true;
        return;
    }
    if piece.len() <= rem {
        out.push_str(piece);
        return;
    }
    *truncated = true;
    out.push_str(truncate_grapheme_bytes(piece, rem));
}

/// Extract plain text with exact line breaks from `selection` across `blocks` and a flat
/// `(scroll_id, row_index) -> text` virtual-row cache.
fn extract_selected_text_impl(
    selection: &TextSelection,
    blocks: &[SelectableBlock],
    virtual_row_cache: &BTreeMap<(String, u64), String>,
) -> CopyResult {
    let mut row_index_keys: BTreeMap<(String, u64), String> = BTreeMap::new();
    let mut cache_by_key: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
    for ((sid, idx), text) in virtual_row_cache {
        let synthetic_key = format!("__idx:{idx}");
        row_index_keys.insert((sid.clone(), *idx), synthetic_key.clone());
        cache_by_key.insert((sid.clone(), synthetic_key), vec![text.clone()]);
    }
    extract_selected_text_with_keyed_cache(selection, blocks, &row_index_keys, &cache_by_key)
}

/// Extract plain text with exact line breaks from `selection` across `blocks` and the host's
/// item-keyed multi-block `virtual_row_cache` (keyed by `(scroll_id, item_key)` rather than row index).
pub(crate) fn extract_selected_text_with_keyed_cache(
    selection: &TextSelection,
    blocks: &[SelectableBlock],
    row_index_keys: &BTreeMap<(String, u64), String>,
    virtual_row_cache: &BTreeMap<(String, String), Vec<String>>,
) -> CopyResult {
    if selection.is_empty() {
        return CopyResult::default();
    }
    let (start, end) = selection.ordered();
    let mut out = String::new();
    let mut truncated = false;
    let mut missing_virtual_rows = 0_u64;

    // Fast/exact path when both endpoints belong to the same VirtualList (handles unlaid-out and
    // scrolled-out rows across arbitrary row indices and multi-text rows cleanly).
    if let (
        SelectableOrderKey::VirtualRow {
            scroll_id: s_id,
            row_index: s_row,
            local_index: s_local,
            ..
        },
        SelectableOrderKey::VirtualRow {
            scroll_id: e_id,
            row_index: e_row,
            local_index: e_local,
            ..
        },
    ) = (&start.key, &end.key)
        && s_id == e_id
    {
        let mut live_by_row: BTreeMap<u64, Vec<&SelectableBlock>> = BTreeMap::new();
        for b in blocks {
            if let SelectableOrderKey::VirtualRow {
                scroll_id, row_index, ..
            } = &b.key
                && scroll_id == s_id
            {
                live_by_row.entry(*row_index).or_default().push(b);
            }
        }
        let span_rows = e_row.saturating_sub(*s_row).saturating_add(1);
        let limit_rows = span_rows.min(MAX_SELECTION_VIRTUAL_ROWS as u64);
        if span_rows > limit_rows {
            truncated = true;
        }
        let mut emitted_any = false;
        for step in 0..limit_rows {
            let row_idx = s_row.saturating_add(step);
            if let Some(row_blocks) = live_by_row.get(&row_idx) {
                for b in row_blocks {
                    let SelectableOrderKey::VirtualRow { local_index, .. } = b.key else {
                        continue;
                    };
                    if row_idx == *s_row && local_index < *s_local {
                        continue;
                    }
                    if row_idx == *e_row && local_index > *e_local {
                        continue;
                    }
                    let lo = if row_idx == *s_row && local_index == *s_local {
                        clamp_grapheme_boundary(&b.full_text, start.byte_offset)
                    } else {
                        0
                    };
                    let hi = if row_idx == *e_row && local_index == *e_local {
                        clamp_grapheme_boundary(&b.full_text, end.byte_offset)
                    } else {
                        b.full_text.len()
                    };
                    if lo <= hi
                        && let Some(slice) = b.full_text.get(lo..hi)
                    {
                        if emitted_any {
                            push_capped(&mut out, "\n", &mut truncated);
                        }
                        push_capped(&mut out, slice, &mut truncated);
                        emitted_any = true;
                    }
                }
            } else if let Some(item_key) = row_index_keys.get(&(s_id.clone(), row_idx))
                && let Some(parts) = virtual_row_cache.get(&(s_id.clone(), item_key.clone()))
            {
                for (local_index, part) in parts.iter().enumerate() {
                    if row_idx == *s_row && local_index < *s_local {
                        continue;
                    }
                    if row_idx == *e_row && local_index > *e_local {
                        continue;
                    }
                    let lo = if row_idx == *s_row && local_index == *s_local {
                        clamp_grapheme_boundary(part, start.byte_offset)
                    } else {
                        0
                    };
                    let hi = if row_idx == *e_row && local_index == *e_local {
                        clamp_grapheme_boundary(part, end.byte_offset)
                    } else {
                        part.len()
                    };
                    if lo <= hi
                        && let Some(slice) = part.get(lo..hi)
                    {
                        if emitted_any {
                            push_capped(&mut out, "\n", &mut truncated);
                        }
                        push_capped(&mut out, slice, &mut truncated);
                        emitted_any = true;
                    }
                }
            } else {
                // Unvisited row never sent by the app: stop cleanly at the contiguous known span
                // rather than fabricating text or waking the app group.
                missing_virtual_rows = missing_virtual_rows.saturating_add(1);
                truncated = true;
                break;
            }
            if out.len() >= MAX_SELECTION_COPY_BYTES {
                truncated = true;
                break;
            }
        }
        return CopyResult {
            text: out,
            truncated,
            missing_virtual_rows,
        };
    }

    // General document reading-order extraction across neighbouring blocks.
    let mut emitted_any = false;
    let mut prev_break = false;
    for block in blocks {
        if block.owner_plugin_id != selection.owner_plugin_id {
            continue;
        }
        if block.key < start.key || block.key > end.key {
            continue;
        }
        let lo = if block.key == start.key {
            clamp_grapheme_boundary(&block.full_text, start.byte_offset)
        } else {
            0
        };
        let hi = if block.key == end.key {
            clamp_grapheme_boundary(&block.full_text, end.byte_offset)
        } else {
            block.full_text.len()
        };
        if lo <= hi
            && let Some(slice) = block.full_text.get(lo..hi)
        {
            if emitted_any && prev_break {
                push_capped(&mut out, "\n", &mut truncated);
            }
            push_capped(&mut out, slice, &mut truncated);
            emitted_any = true;
            prev_break = block.block_break_after;
        }
        if out.len() >= MAX_SELECTION_COPY_BYTES {
            truncated = true;
            break;
        }
    }

    CopyResult {
        text: out,
        truncated,
        missing_virtual_rows,
    }
}

/// Compute screen-space highlight rectangles for every visible selected line segment.
fn compute_selection_highlights_impl(
    selection: &TextSelection,
    blocks: &[SelectableBlock],
    measurer: &dyn TextMeasurer,
) -> Vec<Rect> {
    compute_selection_highlights_with_cmd(selection, blocks, measurer)
        .into_iter()
        .map(|(_, r)| r)
        .collect()
}

/// Compute `(cmd_index, rect)` highlight pairs so the host can insert each highlight `DrawCmd::Rect`
/// directly behind the matching `DrawCmd::Text` inside its active clip stack.
pub(crate) fn compute_selection_highlights_with_cmd(
    selection: &TextSelection,
    blocks: &[SelectableBlock],
    measurer: &dyn TextMeasurer,
) -> Vec<(Option<usize>, Rect)> {
    if selection.is_empty() {
        return Vec::new();
    }
    let (start, end) = selection.ordered();
    let mut rects = Vec::new();

    for block in blocks {
        if block.owner_plugin_id != selection.owner_plugin_id {
            continue;
        }
        let Some(bounds) = block.bounds else {
            continue;
        };
        if block.key < start.key || block.key > end.key {
            continue;
        }
        let sel_lo = if block.key == start.key {
            clamp_grapheme_boundary(&block.full_text, start.byte_offset)
        } else {
            0
        };
        let sel_hi = if block.key == end.key {
            clamp_grapheme_boundary(&block.full_text, end.byte_offset)
        } else {
            block.full_text.len()
        };
        if sel_lo >= sel_hi {
            continue;
        }

        for line in &block.lines {
            let line_lo = sel_lo.max(line.byte_start);
            let line_hi = sel_hi.min(line.byte_end);
            if line_lo >= line_hi {
                continue;
            }
            let source_slice = block
                .full_text
                .get(line.byte_start..line.byte_end)
                .unwrap_or(&line.text);
            let s_rel_lo = line_lo.saturating_sub(line.byte_start);
            let s_rel_hi = line_hi.saturating_sub(line.byte_start);
            let r_lo = source_rel_to_rendered_rel(&line.text, source_slice, s_rel_lo, false);
            let r_hi = source_rel_to_rendered_rel(&line.text, source_slice, s_rel_hi, true);
            if r_lo >= r_hi {
                continue;
            }
            let style = line.text_style();
            let prefix = line.text.get(..r_lo).unwrap_or("");
            let selected = line.text.get(r_lo..r_hi).unwrap_or("");
            let boundary_kern = match (prefix.chars().last(), selected.chars().next()) {
                (Some(a), Some(b)) => measurer.kern_styled(a, b, line.size, style),
                _ => 0.0,
            };
            let x0 = line.rect.x + measurer.measure_width_styled(prefix, line.size, style) + boundary_kern;
            let w = measurer.measure_width_styled(selected, line.size, style).max(2.0);
            let raw_rect = Rect::new(x0, line.rect.y, w, line.rect.h);
            let clipped = raw_rect.intersect(bounds);
            if !clipped.is_empty() {
                rects.push((line.cmd_index, clipped));
            }
        }
    }
    rects
}

mod testing_fns {
    use super::*;

    pub fn word_range_at(text: &str, byte_idx: usize) -> (usize, usize) {
        word_range_at_impl(text, byte_idx)
    }

    #[allow(dead_code)]
    pub fn byte_offset_in_line(line: &SelectableLine, px: f32, measurer: &dyn TextMeasurer) -> usize {
        byte_offset_in_line_impl(line, px, measurer)
    }

    #[allow(dead_code)]
    pub fn extract_selected_text(
        selection: &TextSelection,
        blocks: &[SelectableBlock],
        virtual_row_cache: &BTreeMap<(String, u64), String>,
    ) -> CopyResult {
        extract_selected_text_impl(selection, blocks, virtual_row_cache)
    }

    #[allow(dead_code)]
    pub fn compute_selection_highlights(
        selection: &TextSelection,
        blocks: &[SelectableBlock],
        measurer: &dyn TextMeasurer,
    ) -> Vec<Rect> {
        compute_selection_highlights_impl(selection, blocks, measurer)
    }
}

#[cfg(not(feature = "internals"))]
pub(crate) use testing_fns::word_range_at;
#[cfg(feature = "internals")]
pub use testing_fns::{byte_offset_in_line, compute_selection_highlights, extract_selected_text, word_range_at};
