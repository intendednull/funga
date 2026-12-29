//! Host-side text selection block resolution, scrolled VirtualList row caching, and highlight /
//! link-underline decoration passes.

use crate::layout::TextRun;
use crate::proto::{DrawCmd, Rect};
use crate::selection::{
    MAX_SELECTION_VIRTUAL_ROWS, SelectableBlock, SelectableLine, SelectableOrderKey,
    compute_selection_highlights_with_cmd,
};
use std::collections::{BTreeMap, BTreeSet};

use super::MycenaHost;
use super::links::LinkRect;

/// Pre-layout metadata for a selectable `Text` or `RichText` block in reading order.
#[derive(Debug, Clone)]
pub(super) struct SelectableMeta {
    pub(super) track_id: String,
    pub(super) key: SelectableOrderKey,
    pub(super) row_item_key: Option<String>,
    pub(super) owner_plugin_id: Option<String>,
    pub(super) full_text: String,
    pub(super) block_break_after: bool,
    /// No text: it stands for a row of a list that has none to select, so that one knows the row was there.
    pub(super) is_bare_row: bool,
}

impl MycenaHost {
    pub(super) fn build_selectable_blocks(
        &self,
        metas: &[SelectableMeta],
        text_runs: &[TextRun],
        subtree_text_runs: &BTreeMap<String, Vec<usize>>,
    ) -> Vec<SelectableBlock> {
        if metas.is_empty() {
            return Vec::new();
        }
        let mut blocks = Vec::with_capacity(metas.len());
        for meta in metas.iter().filter(|m| !m.is_bare_row) {
            let tracked = self
                .last_tracked_nodes
                .iter()
                .rev()
                .find(|n| n.track_id == meta.track_id);
            let (bounds, paint_order) = match tracked {
                Some(t) => (Some(t.rect), t.paint_order),
                None => (None, 0),
            };
            let mut lines: Vec<SelectableLine> = Vec::new();
            if bounds.is_some()
                && let Some(run_indices) = subtree_text_runs.get(&meta.track_id)
            {
                for &r_idx in run_indices {
                    let Some(run) = text_runs.get(r_idx) else {
                        continue;
                    };
                    if run.text.is_empty() {
                        continue;
                    }
                    lines.push(SelectableLine {
                        rect: run.rect,
                        baseline_y: run.baseline_y,
                        text: run.text.clone(),
                        byte_start: run.byte_start.min(meta.full_text.len()),
                        byte_end: run.byte_end.min(meta.full_text.len()),
                        size: run.size,
                        weight: run.weight,
                        family: run.family,
                        italic: run.italic,
                        font_stack: run.font_stack.clone(),
                        letter_spacing: run.letter_spacing,
                        tabular_nums: run.tabular_nums,
                        cmd_index: Some(run.cmd_index),
                    });
                }
            }
            blocks.push(SelectableBlock {
                key: meta.key.clone(),
                owner_plugin_id: meta.owner_plugin_id.clone(),
                full_text: meta.full_text.clone(),
                lines,
                bounds,
                paint_order,
                block_break_after: meta.block_break_after,
            });
        }
        blocks
    }

    pub(super) fn clear_virtual_row_cache(&mut self) {
        self.virtual_row_cache.clear();
        self.virtual_row_cache_order.clear();
        self.virtual_row_index_keys.clear();
    }

    pub(super) fn update_virtual_row_cache(
        &mut self,
        blocks: &[SelectableBlock],
        row_item_keys: &BTreeMap<(String, u64), Option<String>>,
    ) {
        if self.text_selection.is_none() {
            self.clear_virtual_row_cache();
            return;
        }
        let mut by_row: BTreeMap<(String, u64), Vec<String>> = BTreeMap::new();
        for blk in blocks {
            if let SelectableOrderKey::VirtualRow {
                scroll_id, row_index, ..
            } = &blk.key
            {
                by_row
                    .entry((scroll_id.clone(), *row_index))
                    .or_default()
                    .push(blk.full_text.clone());
            }
        }
        // A row without such text is nothing to copy, and nothing that is missing.
        for rk in row_item_keys.keys() {
            by_row.entry(rk.clone()).or_default();
        }
        // Detect row swaps, reorders, prepends, or conversation switches: if any live row's
        // item_key differs from the key previously seen at that index OR moved from another index,
        // drop all non-live index->key mappings for that scroll_id so stale offscreen rows can
        // never be copied under a swapped index. The text cache itself is keyed by (scroll_id, item_key).
        let mut swapped_lists: BTreeSet<String> = BTreeSet::new();
        for rk in by_row.keys() {
            let live_key = row_item_keys.get(rk).and_then(|k| k.as_deref());
            if let Some(prev_key) = self.virtual_row_index_keys.get(rk)
                && Some(prev_key.as_str()) != live_key
            {
                swapped_lists.insert(rk.0.clone());
            }
            if let Some(lk) = live_key
                && self
                    .virtual_row_index_keys
                    .iter()
                    .any(|((sid, idx), k)| sid == &rk.0 && *idx != rk.1 && k == lk)
            {
                swapped_lists.insert(rk.0.clone());
            }
        }
        if !swapped_lists.is_empty() {
            self.virtual_row_index_keys
                .retain(|rk, _| !swapped_lists.contains(&rk.0) || by_row.contains_key(rk));
        }

        for (rk, parts) in by_row {
            let Some(item_key) = row_item_keys
                .get(&rk)
                .and_then(|k| k.as_ref())
                .filter(|k| !k.is_empty())
                .cloned()
            else {
                self.virtual_row_index_keys.remove(&rk);
                continue;
            };
            self.virtual_row_index_keys.insert(rk.clone(), item_key.clone());
            let cache_key = (rk.0, item_key);
            let existed = self.virtual_row_cache.insert(cache_key.clone(), parts).is_some();
            if !existed {
                self.virtual_row_cache_order.push_back(cache_key);
                while self.virtual_row_cache.len() > MAX_SELECTION_VIRTUAL_ROWS {
                    if let Some(evict) = self.virtual_row_cache_order.pop_front() {
                        self.virtual_row_cache.remove(&evict);
                    } else {
                        break;
                    }
                }
            }
        }
    }

    /// Apply selection highlights and link underlines onto `cmds`, remapping `text_runs` and
    /// `subtree_cmd_ranges` whenever highlight rectangles shift command indices.
    pub(super) fn apply_text_decorations_to_cmds(
        &self,
        selectable_blocks: &[SelectableBlock],
        links: &[LinkRect],
        text_runs: &mut [TextRun],
        subtree_cmd_ranges: &mut BTreeMap<String, (usize, usize)>,
        cmds: &mut Vec<DrawCmd>,
    ) {
        let mut before_cmd: BTreeMap<usize, Vec<Rect>> = BTreeMap::new();
        if let Some(sel) = &self.text_selection
            && !sel.is_empty()
        {
            let pairs = compute_selection_highlights_with_cmd(sel, selectable_blocks, self.measurer.as_ref());
            for (idx_opt, rect) in pairs {
                if let Some(idx) = idx_opt {
                    before_cmd.entry(idx).or_default().push(rect);
                }
            }
        }

        // Apply link underline via DrawCmd::Text decoration.
        let mut underline_cmds: BTreeSet<usize> = BTreeSet::new();
        for link in links {
            if link.draw_underline {
                underline_cmds.insert(link.cmd_index);
            }
        }

        if before_cmd.is_empty() && underline_cmds.is_empty() {
            return;
        }
        if before_cmd.is_empty() {
            for idx in underline_cmds {
                if let Some(DrawCmd::Text { underline, .. }) = cmds.get_mut(idx) {
                    *underline = true;
                }
            }
            return;
        }

        let old_len = cmds.len();
        let old = std::mem::take(cmds);
        let extra: usize = before_cmd.values().map(Vec::len).sum();
        let mut rebuilt = Vec::with_capacity(old_len.saturating_add(extra));
        let mut new_pos_of: Vec<usize> = Vec::with_capacity(old_len.saturating_add(1));

        for (idx, mut cmd) in old.into_iter().enumerate() {
            if let Some(rects) = before_cmd.remove(&idx) {
                for r in rects {
                    rebuilt.push(DrawCmd::Rect {
                        x: r.x,
                        y: r.y,
                        w: r.w,
                        h: r.h,
                        fill: self.theme.selection,
                    });
                }
            }
            new_pos_of.push(rebuilt.len());
            if underline_cmds.contains(&idx)
                && let DrawCmd::Text { underline, .. } = &mut cmd
            {
                *underline = true;
            }
            rebuilt.push(cmd);
        }
        let new_len = rebuilt.len();
        new_pos_of.push(new_len);
        *cmds = rebuilt;

        for run in text_runs {
            if let Some(&mapped) = new_pos_of.get(run.cmd_index) {
                run.cmd_index = mapped;
            }
        }
        for (start, end) in subtree_cmd_ranges.values_mut() {
            if let Some(&ms) = new_pos_of.get(*start) {
                *start = ms;
            }
            if let Some(&me) = new_pos_of.get(*end) {
                *end = me;
            }
        }
    }
}
