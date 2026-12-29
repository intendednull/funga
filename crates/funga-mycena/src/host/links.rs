//! Clickable link spans, hover styling, and foreign-link host confirmation dialog.

use crate::color::Color;
use crate::layout::TextRun;
use crate::overlay::{OverlayAlign, OverlayKind, OverlaySide};
use crate::proto::{
    ActionTarget, Align, Border, CursorShape, Edges, FontFamily, FontWeight, Justify, LinkClick, LinkStyle,
    OverlaySpec, Radius, Rect, SemanticBox, SpanLink, StateWrapStyle, TextOverflow, ViewNode, WhiteSpace,
};
use crate::theme::{ForeignLinkStrings, Theme};
use funga_stroma::Codec;
use std::collections::BTreeMap;

use super::actions::{Carries, DispatchOutcome, Fold};
use super::overlays::PendingOverlay;
use super::place::Place;
use super::{
    FOREIGN_LINK_ANCHOR_ID, FOREIGN_LINK_CANCEL_ID, FOREIGN_LINK_CONFIRM_DELAY_MS, FOREIGN_LINK_DIALOG_ID,
    FOREIGN_LINK_OPEN_ID, MycenaHost,
};

/// Pre-layout metadata for a `ViewNode::Links` wrapper (all link targets already parsed via WHATWG `url`).
#[derive(Debug, Clone)]
pub(super) struct LinkMeta {
    pub(super) track_id: String,
    pub(super) local_id: String,
    pub(super) is_synthetic: bool,
    pub(super) owner_plugin_id: Option<String>,
    pub(super) links: Vec<ParsedSpanLink>,
    pub(super) on_link: Option<ActionTarget>,
    pub(super) span_texts: Vec<String>,
}

/// A validated `SpanLink` with its WHATWG-parsed canonical URL, ASCII host, and display text.
#[derive(Debug, Clone)]
pub(super) struct ParsedSpanLink {
    pub(super) span_link: SpanLink,
    pub(super) host_ascii: String,
    pub(super) display_url: String,
}

/// Resolved post-layout clickable link span geometry.
#[derive(Debug, Clone)]
pub(super) struct LinkRect {
    pub(super) focus_id: String,
    pub(super) track_id: String,
    pub(super) local_id: String,
    pub(super) span_index: u32,
    pub(super) owner_plugin_id: Option<String>,
    pub(super) target: String,
    pub(super) host_ascii: String,
    pub(super) display_url: String,
    pub(super) on_link: Option<ActionTarget>,
    pub(super) rect: Rect,
    pub(super) draw_underline: bool,
    pub(super) cmd_index: usize,
    pub(super) paint_order: u32,
}

fn link_focus_id(track_id: &str, span_index: u32, is_single_text_link: bool) -> String {
    if is_single_text_link {
        track_id.to_owned()
    } else {
        format!("{track_id}:link:{span_index}")
    }
}

/// Foreign plugin link awaiting explicit user confirmation in the host address preview overlay.
#[derive(Debug, Clone)]
pub(super) struct PendingForeignLink {
    pub(super) id: String,
    pub(super) owner_plugin_id: String,
    pub(super) target: String,
    pub(super) host_ascii: String,
    pub(super) display_url: String,
    pub(super) modifiers: u8,
    pub(super) anchor_rect: Rect,
    pub(super) opened_at_ms: u64,
}

/// Result of parsing a link target once with the WHATWG `url` crate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedLinkUrl {
    /// Canonical serialized URL from WHATWG `url::Url::as_str()` — always what gets opened.
    pub canonical: String,
    /// ASCII host (punycode `xn--...` for IDN, bracketed IPv6, lowercase) — shown apart and first.
    pub host_ascii: String,
    /// Safe display copy of `canonical` with control and bidi/direction marks percent-encoded.
    pub display_url: String,
}

fn is_bidi_or_direction_char(ch: char) -> bool {
    matches!(
        ch,
        '\u{061C}'
            | '\u{200E}'
            | '\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2066}'..='\u{2069}'
    )
}

/// Percent-encode any control character or Unicode bidi/direction mark so it is never shown raw.
pub(super) fn sanitize_display_url(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut buf = [0_u8; 4];
    for ch in input.chars() {
        if ch.is_control() || is_bidi_or_direction_char(ch) {
            let encoded = ch.encode_utf8(&mut buf);
            for b in encoded.as_bytes() {
                let hi = b >> 4;
                let lo = b & 0x0f;
                let hex = |n: u8| -> char {
                    if n < 10 {
                        (b'0' + n) as char
                    } else {
                        (b'A' + (n - 10)) as char
                    }
                };
                out.push('%');
                out.push(hex(hi));
                out.push(hex(lo));
            }
        } else {
            out.push(ch);
        }
    }
    out
}

/// Parse a link target once with WHATWG `url` rules.
///
/// Only `http`, `https`, and `mailto` are permitted; any unparseable address, disallowed scheme,
/// missing/invalid host, or malformed `mailto:` returns `None` (treated as no link).
pub fn parse_safe_link_url(raw: &str) -> Option<ParsedLinkUrl> {
    let parsed = url::Url::parse(raw).ok()?;
    match parsed.scheme() {
        "http" | "https" => {
            let host = parsed.host()?;
            let host_ascii = sanitize_display_url(&host.to_string());
            if host_ascii.is_empty() {
                return None;
            }
            let canonical = parsed.as_str().to_owned();
            let display_url = sanitize_display_url(&canonical);
            Some(ParsedLinkUrl {
                canonical,
                host_ascii,
                display_url,
            })
        }
        "mailto" => {
            let addr = parsed.path();
            if addr.contains(['\\', '/', ' ', '\t', '\r', '\n']) {
                return None;
            }
            let mut parts = addr.split('@');
            let local = parts.next()?;
            let domain = parts.next()?;
            if parts.next().is_some() || local.is_empty() || domain.is_empty() {
                return None;
            }
            if local.chars().any(|c| c.is_control() || is_bidi_or_direction_char(c)) {
                return None;
            }
            let host = url::Host::parse(domain).ok()?;
            let host_ascii = sanitize_display_url(&host.to_string());
            if host_ascii.is_empty() {
                return None;
            }
            let mut rebuilt = format!("mailto:{local}@{host_ascii}");
            if let Some(q) = parsed.query() {
                rebuilt.push('?');
                rebuilt.push_str(q);
            }
            if let Some(f) = parsed.fragment() {
                rebuilt.push('#');
                rebuilt.push_str(f);
            }
            let reparsed = url::Url::parse(&rebuilt).ok()?;
            let canonical = reparsed.as_str().to_owned();
            let display_url = sanitize_display_url(&canonical);
            Some(ParsedLinkUrl {
                canonical,
                host_ascii,
                display_url,
            })
        }
        _ => None,
    }
}

/// What a target begins with that only the application understands: the host never opens it, and hands it over with the
/// click as it is. A foreign view cannot have one.
pub const APP_TARGET: &str = "app:";

/// Parse a link target for trusted host views (`http`, `https`, `mailto`, host-local `file`, and [`APP_TARGET`]).
/// Foreign plugin links always use [`parse_safe_link_url`], which refuses `file://`.
pub(super) fn parse_trusted_link_url(raw: &str) -> Option<ParsedLinkUrl> {
    if let Some(parsed) = parse_safe_link_url(raw) {
        return Some(parsed);
    }
    if raw.starts_with(APP_TARGET) {
        return Some(ParsedLinkUrl {
            canonical: raw.to_owned(),
            host_ascii: String::new(),
            display_url: String::new(),
        });
    }
    let parsed = url::Url::parse(raw).ok()?;
    if parsed.scheme() != "file" {
        return None;
    }
    let host_ascii = parsed
        .host()
        .map(|h| sanitize_display_url(&h.to_string()))
        .unwrap_or_default();
    let canonical = parsed.as_str().to_owned();
    let display_url = sanitize_display_url(&canonical);
    Some(ParsedLinkUrl {
        canonical,
        host_ascii,
        display_url,
    })
}

pub(super) fn extract_span_texts(node: &ViewNode) -> Vec<String> {
    match node {
        ViewNode::Text { text, .. } => vec![text.clone()],
        ViewNode::RichText { spans, .. } => spans.iter().map(|s| s.text.clone()).collect(),
        ViewNode::Box { child: Some(ch), .. } => extract_span_texts(ch),
        ViewNode::Box { child: None, .. }
        | ViewNode::Row { .. }
        | ViewNode::Column { .. }
        | ViewNode::Stack { .. }
        | ViewNode::Icon { .. }
        | ViewNode::Circle { .. }
        | ViewNode::Divider { .. }
        | ViewNode::Spacer { .. }
        | ViewNode::TextInput { .. }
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
        | ViewNode::Motion { .. } => Vec::new(),
    }
}

pub(super) fn apply_link_hover_style(node: &mut ViewNode, span_index: u32, hover_style: &LinkStyle) {
    match node {
        ViewNode::Text { color, .. } => {
            if span_index == 0
                && let Some(c) = hover_style.color
            {
                *color = c;
            }
        }
        ViewNode::RichText { spans, .. } => {
            if let Some(sp) = spans.get_mut(span_index as usize) {
                if let Some(c) = hover_style.color {
                    sp.color = Some(c);
                }
                if let Some(bg) = hover_style.bg {
                    sp.bg = Some(bg);
                }
            }
        }
        ViewNode::Box { child: Some(ch), .. } => apply_link_hover_style(ch, span_index, hover_style),
        ViewNode::Box { child: None, .. }
        | ViewNode::Row { .. }
        | ViewNode::Column { .. }
        | ViewNode::Stack { .. }
        | ViewNode::Icon { .. }
        | ViewNode::Circle { .. }
        | ViewNode::Divider { .. }
        | ViewNode::Spacer { .. }
        | ViewNode::TextInput { .. }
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

pub(super) fn build_foreign_link_confirm_overlay(
    pfl: &PendingForeignLink,
    open_enabled: bool,
    theme: &Theme,
    strings: &ForeignLinkStrings,
) -> PendingOverlay {
    let make_btn = |id: &str, label: &str, bg: Color, fg: Color| ViewNode::StateWrap {
        state: StateWrapStyle {
            id: Some(id.to_owned()),
            focusable: true,
            cursor: Some(CursorShape::Pointer),
            role: Some("button".to_owned()),
            accessible_name: Some(label.to_owned()),
            ..Default::default()
        },
        child: Box::new(ViewNode::Box {
            style: crate::proto::ContainerStyle {
                id: Some(id.to_owned()),
                bg: Some(bg),
                radius: Radius::all(6.0),
                padding: Edges::xy(10.0, 5.0),
                ..Default::default()
            },
            child: Some(Box::new(ViewNode::Text {
                id: None,
                text: label.to_owned(),
                size: 12.0,
                weight: FontWeight::Bold,
                family: FontFamily::Sans,
                color: fg,
                overflow: TextOverflow::Clip,
                max_lines: Some(1),
                italic: false,
                font_stack: Vec::new(),
                line_height: None,
                letter_spacing: 0.0,
                tabular_nums: false,
                underline: false,
                strikethrough: false,
                white_space: WhiteSpace::Normal,
            })),
        }),
    };

    let host_display = pfl.host_ascii.as_str();
    let open_bg = if open_enabled {
        theme.accent
    } else {
        theme.accent_disabled
    };
    let open_fg = if open_enabled {
        theme.accent_fg
    } else {
        theme.accent_disabled_fg
    };

    let dialog_content = ViewNode::Column {
        style: crate::proto::ContainerStyle {
            bg: Some(theme.surface),
            border: Some(Border::new(1.0, theme.border)),
            radius: Radius::all(8.0),
            padding: Edges::all(12.0),
            max_width: Some(360.0),
            ..Default::default()
        },
        gap: 8.0,
        align: Align::Stretch,
        justify: Justify::Start,
        children: vec![
            ViewNode::Text {
                id: None,
                text: format!("{} `{}`?", strings.dialog_title_prefix, pfl.owner_plugin_id),
                size: 12.5,
                weight: FontWeight::Bold,
                family: FontFamily::Sans,
                color: theme.fg,
                overflow: TextOverflow::Wrap,
                max_lines: Some(2),
                italic: false,
                font_stack: Vec::new(),
                line_height: None,
                letter_spacing: 0.0,
                tabular_nums: false,
                underline: false,
                strikethrough: false,
                white_space: WhiteSpace::Normal,
            },
            ViewNode::Text {
                id: None,
                text: format!("{}{host_display}", strings.host_prefix),
                size: 13.0,
                weight: FontWeight::Bold,
                family: FontFamily::Mono,
                color: theme.warning,
                overflow: TextOverflow::Wrap,
                max_lines: Some(2),
                italic: false,
                font_stack: Vec::new(),
                line_height: None,
                letter_spacing: 0.0,
                tabular_nums: false,
                underline: false,
                strikethrough: false,
                white_space: WhiteSpace::Normal,
            },
            ViewNode::Text {
                id: None,
                text: pfl.display_url.clone(),
                size: 11.5,
                weight: FontWeight::Regular,
                family: FontFamily::Mono,
                color: theme.link,
                overflow: TextOverflow::Wrap,
                max_lines: Some(3),
                italic: false,
                font_stack: Vec::new(),
                line_height: None,
                letter_spacing: 0.0,
                tabular_nums: false,
                underline: false,
                strikethrough: false,
                white_space: WhiteSpace::Normal,
            },
            ViewNode::Row {
                style: Default::default(),
                gap: 8.0,
                align: Align::Center,
                justify: Justify::End,
                wrap: false,
                children: vec![
                    make_btn(FOREIGN_LINK_CANCEL_ID, &strings.cancel_label, theme.panel, theme.fg),
                    make_btn(FOREIGN_LINK_OPEN_ID, &strings.open_label, open_bg, open_fg),
                ],
            },
        ],
    };

    PendingOverlay {
        overlay_id: FOREIGN_LINK_DIALOG_ID.to_owned(),
        is_synthetic_id: false,
        owner_plugin_id: None,
        owner_slot_track_id: None,
        anchor_track_id: FOREIGN_LINK_ANCHOR_ID.to_owned(),
        parent_overlay_id: None,
        nesting_depth: 0,
        place: Place::new(0).of_id(FOREIGN_LINK_DIALOG_ID, 0),
        scope: None,
        spec: OverlaySpec {
            id: Some(FOREIGN_LINK_DIALOG_ID.to_owned()),
            side: OverlaySide::Bottom,
            align: OverlayAlign::Start,
            offset: 6.0,
            kind: OverlayKind::Dialog,
            flip_horizontal: true,
            trap_focus: true,
            anchor_to_caret: None,
            on_dismiss: None,
            role: Some("dialog".to_owned()),
            accessible_name: Some(format!("{}{}", strings.confirm_a11y_prefix, pfl.display_url)),
            backdrop: None,
            on_context: None,
            on_middle: None,
        },
        content: dialog_content,
    }
}

impl MycenaHost {
    pub(super) fn topmost_link_at(&self, x: f32, y: f32) -> Option<&LinkRect> {
        let mut best: Option<&LinkRect> = None;
        for l in self.last_links.iter().rev() {
            if !l.rect.contains(x, y) {
                continue;
            }
            if best.is_none_or(|cur| l.paint_order > cur.paint_order) {
                best = Some(l);
            }
        }
        best
    }

    pub(super) fn activate_link(&mut self, link: &LinkRect, modifiers: u8) {
        if let Some(pid) = &link.owner_plugin_id {
            // Foreign plugin link: always show host address preview confirmation first.
            self.pending_foreign_link = Some(PendingForeignLink {
                id: link.track_id.clone(),
                owner_plugin_id: pid.clone(),
                target: link.target.clone(),
                host_ascii: link.host_ascii.clone(),
                display_url: link.display_url.clone(),
                modifiers,
                anchor_rect: link.rect,
                opened_at_ms: self.clock.now_ms(),
            });
            return;
        }
        let Some(target) = &link.on_link else {
            return;
        };
        let click = LinkClick {
            id: link.local_id.clone(),
            target: link.target.clone(),
            modifiers,
            owner_plugin_id: None,
        };
        let action = target.with_payload(click.to_bytes());
        self.dispatch_folding(None, action, Carries::Link, Fold::Never);
    }

    pub(super) fn confirm_pending_foreign_link(&mut self) {
        let Some(pfl_ref) = self.pending_foreign_link.as_ref() else {
            return;
        };
        let ready_at = pfl_ref.opened_at_ms.saturating_add(FOREIGN_LINK_CONFIRM_DELAY_MS);
        if self.clock.now_ms() < ready_at {
            return;
        }
        let Some(pfl) = self.pending_foreign_link.take() else {
            return;
        };
        let click = LinkClick {
            id: pfl.id,
            target: pfl.target,
            modifiers: pfl.modifiers,
            owner_plugin_id: Some(pfl.owner_plugin_id),
        };
        let outcome = self.actions.with(|registry| registry.dispatch_foreign_link(click));
        if outcome == DispatchOutcome::Failed {
            self.facts.dispatch_failures = self.facts.dispatch_failures.saturating_add(1);
        }
    }

    pub(super) fn build_link_rects(
        &self,
        metas: &[LinkMeta],
        text_runs: &[TextRun],
        subtree_text_runs: &BTreeMap<String, Vec<usize>>,
        semantics: &mut Vec<SemanticBox>,
    ) -> Vec<LinkRect> {
        if metas.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        for meta in metas {
            let Some(tracked) = self
                .last_tracked_nodes
                .iter()
                .rev()
                .find(|n| n.track_id == meta.track_id)
            else {
                continue;
            };
            let bounds = tracked.rect;
            let paint_order = tracked.paint_order;
            let Some(run_indices) = subtree_text_runs.get(&meta.track_id) else {
                continue;
            };

            for parsed_link in &meta.links {
                let link = &parsed_link.span_link;
                let is_hov = self
                    .hover
                    .link
                    .as_ref()
                    .is_some_and(|(tid, idx)| tid == &meta.track_id && *idx == link.span_index);
                let draw_underline = link.always_underline || (is_hov && link.hover_style.underline);
                let label = link.accessible_name.clone().unwrap_or_else(|| {
                    meta.span_texts
                        .get(link.span_index as usize)
                        .cloned()
                        .unwrap_or_default()
                });

                let mut seg_i = 0_usize;
                for &r_idx in run_indices {
                    let Some(run) = text_runs.get(r_idx) else {
                        continue;
                    };
                    if run.span_index != link.span_index || run.text.is_empty() {
                        continue;
                    }
                    let clipped = run.rect.intersect(bounds);
                    if clipped.is_empty() {
                        continue;
                    }
                    let is_single_text_link = meta.span_texts.len() == 1 && !meta.is_synthetic;
                    let focus_id = link_focus_id(&meta.track_id, link.span_index, is_single_text_link);
                    if seg_i == 0 {
                        if is_single_text_link {
                            if let Some(existing) = semantics.iter_mut().rev().find(|s| s.id == meta.track_id) {
                                existing.role = "link".to_owned();
                                existing.label = label.clone();
                            }
                        } else {
                            semantics.push(SemanticBox {
                                id: focus_id.clone(),
                                role: "link".to_owned(),
                                rect: clipped,
                                label: label.clone(),
                                paint_order: paint_order.saturating_add(1),
                                disabled: false,
                                owner_plugin_id: meta.owner_plugin_id.clone(),
                            });
                        }
                    }
                    seg_i = seg_i.saturating_add(1);
                    out.push(LinkRect {
                        focus_id,
                        track_id: meta.track_id.clone(),
                        local_id: meta.local_id.clone(),
                        span_index: link.span_index,
                        owner_plugin_id: meta.owner_plugin_id.clone(),
                        target: link.target.clone(),
                        host_ascii: parsed_link.host_ascii.clone(),
                        display_url: parsed_link.display_url.clone(),
                        on_link: meta.on_link.clone(),
                        rect: clipped,
                        draw_underline,
                        cmd_index: run.cmd_index,
                        paint_order,
                    });
                }
            }
        }
        out
    }
}
