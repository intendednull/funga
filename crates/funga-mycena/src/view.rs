//! Plain-function view constructors, unified modifiers, helper builders, and `ViewWarning`
//! breadcrumb collection.
//!
//! `card`, `badge`, `progress_bar`, `button`, `dot`, and `running_dot` are plain Rust helper
//! functions returning [`View`] — keeping the wire AST minimal.

use crate::color::Color;
use crate::motion::{EasingCurve, TransitionProperty};
use crate::overlay::{OverlayAlign, OverlayKind, OverlaySide};
use crate::proto::{
    ActionTarget, Align, Border, BorderStyle, BoxShadow, ContainerStyle, CursorShape, DragEvent, DragSpec, EdgeFade,
    Edges, FontFamily, FontWeight, HOST_MAX_SPANS, HOST_MAX_STATE_RULES, HOST_MAX_TEXT_CHARS, HOST_MAX_TRANSITIONS,
    HOST_MAX_WARNINGS, IconShape, IconSource, ImageFit, Insets, Justify, LinearGradient, LinkClick, LinkStyle,
    MAX_FONT_STACK_LEN, MotionLoop, MotionSpec, Outline, OverlaySpec, PastedImage, Radius, ScrollAxis, SignedEdges,
    SpanLink, StateRule, StateWrapStyle, StyleOverride, StyleState, SubmitKey, TextEditCmd, TextFieldConfig,
    TextOverflow, TextSpan, TextSubmit, TooltipContent, TooltipSpec, TransitionSpec, UntrustedViewPayload, View,
    ViewBounds, ViewNode, ViewWarning, WhiteSpace,
};
use crate::theme::{EmbeddedSlotChrome, Theme};
use funga_stroma::{Codec, Kind, RequestKind, To};

/// Pixel / size conversion accepting integer or floating-point literals (`.size(14)`, `.gap(8)`).
pub trait Px {
    fn into_px(self) -> f32;
}
impl Px for f32 {
    fn into_px(self) -> f32 {
        self
    }
}
impl Px for f64 {
    fn into_px(self) -> f32 {
        self as f32
    }
}
impl Px for i32 {
    fn into_px(self) -> f32 {
        self as f32
    }
}
impl Px for u32 {
    fn into_px(self) -> f32 {
        self as f32
    }
}
impl Px for u16 {
    fn into_px(self) -> f32 {
        self as f32
    }
}
impl Px for usize {
    fn into_px(self) -> f32 {
        self as f32
    }
}

fn node_kind_name(node: &ViewNode) -> &'static str {
    match node {
        ViewNode::Box { .. } => "Box",
        ViewNode::Row { .. } => "Row",
        ViewNode::Column { .. } => "Column",
        ViewNode::Stack { .. } => "Stack",
        ViewNode::Text { .. } => "Text",
        ViewNode::RichText { .. } => "RichText",
        ViewNode::Icon { .. } => "Icon",
        ViewNode::Circle { .. } => "Circle",
        ViewNode::Divider { .. } => "Divider",
        ViewNode::Spacer { .. } => "Spacer",
        ViewNode::TextInput { .. } => "TextInput",
        ViewNode::VirtualList { .. } => "VirtualList",
        ViewNode::PluginSlot { .. } => "PluginSlot",
        ViewNode::Child { .. } => "Child",
        ViewNode::Image { .. } => "Image",
        // ---- Scroll
        ViewNode::ScrollBox { .. } => "ScrollBox",
        // ---- States of a style
        ViewNode::StateWrap { child, .. } => node_kind_name(child),
        // ---- Overlays
        ViewNode::Overlay { .. } => "Overlay",
        // ---- Tooltip
        ViewNode::Tooltip { child, .. } => node_kind_name(child),
        // ---- Drag
        ViewNode::Drag { child, .. } => node_kind_name(child),
        // ---- Selecting text
        ViewNode::Selectable { child, .. } => node_kind_name(child),
        // ---- Links
        ViewNode::Links { child, .. } => node_kind_name(child),
        // ---- Text field
        ViewNode::TextField { child, .. } => node_kind_name(child),
        // ---- Motion
        ViewNode::Motion { child, .. } => node_kind_name(child),
    }
}

fn node_label(node: &ViewNode) -> String {
    match node {
        ViewNode::Box { style, .. } => style
            .id
            .as_deref()
            .map(|id| format!("box#{id}"))
            .unwrap_or_else(|| "box".into()),
        ViewNode::Row { style, .. } => style
            .id
            .as_deref()
            .map(|id| format!("row#{id}"))
            .unwrap_or_else(|| "row".into()),
        ViewNode::Column { style, .. } => style
            .id
            .as_deref()
            .map(|id| format!("column#{id}"))
            .unwrap_or_else(|| "column".into()),
        ViewNode::Stack { style, .. } => style
            .id
            .as_deref()
            .map(|id| format!("stack#{id}"))
            .unwrap_or_else(|| "stack".into()),
        ViewNode::Text { id, text, .. } => {
            if let Some(id) = id {
                format!("text#{id}")
            } else {
                let preview: String = text.chars().take(16).collect();
                format!("text({preview:?})")
            }
        }
        ViewNode::RichText { id, .. } => id
            .as_deref()
            .map(|id| format!("rich_text#{id}"))
            .unwrap_or_else(|| "rich_text".into()),
        ViewNode::Icon { id, source, .. } => {
            id.as_deref()
                .map(|id| format!("icon#{id}"))
                .unwrap_or_else(|| match source {
                    IconSource::Named(name) => format!("icon({name})"),
                    IconSource::Shape(_) => "icon(shape)".into(),
                })
        }
        ViewNode::Circle { id, .. } => id
            .as_deref()
            .map(|id| format!("circle#{id}"))
            .unwrap_or_else(|| "circle".into()),
        ViewNode::Divider { horizontal, .. } => {
            if *horizontal {
                "divider".into()
            } else {
                "vdivider".into()
            }
        }
        ViewNode::Spacer { .. } => "spacer".into(),
        ViewNode::TextInput { id, .. } => format!("text_input#{id}"),
        ViewNode::VirtualList { scroll_id, .. } => format!("virtual_list#{scroll_id}"),
        ViewNode::PluginSlot { plugin_id, .. } => format!("plugin_slot({plugin_id})"),
        ViewNode::Child { frag_key } => format!("child({frag_key})"),
        ViewNode::Image { id, image_id, .. } => id
            .as_deref()
            .map(|id| format!("image#{id}"))
            .unwrap_or_else(|| format!("image({image_id})")),
        // ---- Scroll
        ViewNode::ScrollBox { style, scroll_id, .. } => style
            .id
            .as_deref()
            .map(|id| format!("scroll#{id}"))
            .unwrap_or_else(|| format!("scroll({scroll_id})")),
        // ---- States of a style
        ViewNode::StateWrap { state, child } => state
            .id
            .as_deref()
            .map(|id| format!("state#{id}"))
            .unwrap_or_else(|| node_label(child)),
        // ---- Overlays
        ViewNode::Overlay { spec, .. } => spec
            .id
            .as_deref()
            .map(|id| format!("overlay#{id}"))
            .unwrap_or_else(|| "overlay".into()),
        // ---- Tooltip
        ViewNode::Tooltip { child, .. } => node_label(child),
        // ---- Drag
        ViewNode::Drag { spec, child } => spec
            .id
            .as_deref()
            .map(|id| format!("drag#{id}"))
            .unwrap_or_else(|| node_label(child)),
        // ---- Selecting text
        ViewNode::Selectable { child, .. } => node_label(child),
        // ---- Links
        ViewNode::Links { id, child, .. } => id
            .as_deref()
            .map(|id| format!("link#{id}"))
            .unwrap_or_else(|| node_label(child)),
        // ---- Text field
        ViewNode::TextField { child, .. } => node_label(child),
        // ---- Motion
        ViewNode::Motion { spec, child } => spec
            .id
            .as_deref()
            .map(|id| format!("motion#{id}"))
            .unwrap_or_else(|| node_label(child)),
    }
}

fn unwrap_wrappers_mut(mut node: &mut ViewNode) -> &mut ViewNode {
    loop {
        node = match node {
            ViewNode::StateWrap { child, .. }
            | ViewNode::Tooltip { child, .. }
            | ViewNode::Drag { child, .. }
            | ViewNode::Selectable { child, .. }
            | ViewNode::Links { child, .. }
            | ViewNode::TextField { child, .. }
            | ViewNode::Motion { child, .. } => child.as_mut(),
            ViewNode::Overlay { anchor, .. } => anchor.as_mut(),
            _ => return node,
        };
    }
}

fn container_style_mut(node: &mut ViewNode) -> Option<&mut ContainerStyle> {
    match unwrap_wrappers_mut(node) {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. }
        | ViewNode::ScrollBox { style, .. } => Some(style),
        _ => None,
    }
}

impl View {
    /// Wrap a root [`ViewNode`] in a [`View`].
    pub fn from_node(root: ViewNode) -> Self {
        Self {
            root,
            ver: 0,
            state_epoch: 0,
            input_seq: 0,
            input_ts_ns: 0,
            warnings: Vec::new(),
        }
    }

    fn warn(&mut self, modifier: &'static str, message: impl Into<String>) {
        self.push_warning(ViewWarning {
            path: vec![node_label(&self.root)],
            element: node_kind_name(&self.root).into(),
            modifier: modifier.into(),
            message: message.into(),
        });
    }

    /// A reader keeps no more than [`HOST_MAX_WARNINGS`]: the last of them says that there were others.
    fn push_warning(&mut self, mut w: ViewWarning) {
        let last = HOST_MAX_WARNINGS.saturating_sub(1);
        if self.warnings.len() > last {
            return;
        }
        if self.warnings.len() == last {
            w.message = format!("{HOST_MAX_WARNINGS} warnings are kept; this one and all after it are not shown");
        }
        self.warnings.push(w);
    }

    /// This has more of something than whoever reads a view that was written out takes. It is drawn whole where it is not written
    /// out, in the process of the app; from a module it would be cut or refused.
    fn warn_over(&mut self, modifier: &'static str, len: usize, max: usize, what: &str) {
        if len > max {
            self.warn(
                modifier,
                format!("{len} {what}, and a view that a module sends may have {max}: split it"),
            );
        }
    }

    /// The names of a font stack, at most [`MAX_FONT_STACK_LEN`] of them.
    fn whole_stack(&mut self, modifier: &'static str, stack: &mut Vec<String>) {
        if stack.len() > MAX_FONT_STACK_LEN {
            self.warn(
                modifier,
                format!("{} families; only the first {MAX_FONT_STACK_LEN} are used", stack.len()),
            );
            stack.truncate(MAX_FONT_STACK_LEN);
        }
    }

    fn adopt_child_warnings(&mut self, parent_label: &str, idx: Option<usize>, child_warnings: Vec<ViewWarning>) {
        let seg = match idx {
            Some(i) => format!("{parent_label}[{i}]"),
            None => parent_label.to_owned(),
        };
        for mut w in child_warnings {
            w.path.insert(0, seg.clone());
            self.push_warning(w);
        }
    }

    /// Return all inapplicable-modifier warnings collected in this view tree (with breadcrumbs).
    pub fn validate(&self) -> &[ViewWarning] {
        &self.warnings
    }

    /// Set the explicit causal state epoch on this view.
    pub fn with_epoch(mut self, epoch: u64) -> Self {
        self.state_epoch = epoch;
        self
    }

    /// Attach causal input sequence and monotonic timestamp markers.
    pub fn with_input(mut self, input_seq: u64, input_ts_ns: u64) -> Self {
        if input_seq >= self.input_seq {
            self.input_seq = input_seq;
            self.input_ts_ns = input_ts_ns;
        }
        self
    }

    /// Set the view revision counter.
    pub fn with_ver(mut self, ver: u64) -> Self {
        self.ver = ver;
        self
    }

    /// Encode this view to bytes and verify it fits within `bounds.max_wire_bytes`.
    pub fn encode_checked(&self, bounds: &ViewBounds) -> Result<Vec<u8>, String> {
        let bytes = self.to_bytes();
        if bytes.len() > bounds.max_wire_bytes {
            return Err(format!(
                "encoded view size {} exceeds bound {}",
                bytes.len(),
                bounds.max_wire_bytes
            ));
        }
        Ok(bytes)
    }

    // ---- Identity & interactivity

    /// Assign an element identifier for focus, hit-testing, overlays, and tests.
    ///
    /// Inside a mounted child `Component`, the host prefixes ids with the child's scope path
    /// separated by `/`; avoid `/` in manual element ids so they cannot resemble a nested child's id.
    ///
    /// An element without an id is known by the nearest one around it that has an id, and by its place
    /// among its like below that. So give ids to rows, cards and the like that come, go or change places:
    /// hover, focus and all else that is remembered goes along with them, for everything in them. Where
    /// nothing around has an id, only the place counts, and another element may get into it.
    pub fn id(mut self, id: impl Into<String>) -> Self {
        let id = id.into();
        match &mut self.root {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.id = Some(id),
            ViewNode::Text { id: slot, .. }
            | ViewNode::RichText { id: slot, .. }
            | ViewNode::Icon { id: slot, .. }
            | ViewNode::Circle { id: slot, .. }
            | ViewNode::VirtualList { id: slot, .. }
            | ViewNode::PluginSlot { id: slot, .. } => *slot = Some(id),
            ViewNode::TextInput { id: slot, .. } => *slot = id,
            // ---- States of a style
            ViewNode::StateWrap { state, child } => {
                state.id = Some(id.clone());
                set_node_id(child, id);
            }
            // ---- Overlays
            ViewNode::Overlay { spec, .. } => {
                spec.id = Some(id);
            }
            // ---- Tooltip
            ViewNode::Tooltip { child, .. } => set_node_id(child, id),
            // ---- Drag
            ViewNode::Drag { spec, child } => {
                spec.id = Some(id.clone());
                set_node_id(child, id);
            }
            // ---- Selecting text
            ViewNode::Selectable { child, .. } => set_node_id(child, id),
            // ---- Links
            ViewNode::Links { id: lid, child, .. } => {
                *lid = Some(id.clone());
                set_node_id(child, id);
            }
            // ---- Text field
            ViewNode::TextField { child, .. } => set_node_id(child, id),
            // ---- Motion
            ViewNode::Motion { spec, child } => {
                spec.id = Some(id.clone());
                set_node_id(child, id);
            }
            _ => self.warn(".id(..)", "does not apply to this element"),
        }
        self
    }

    /// Bind a typed native send target on `button(..)` or any clickable container
    /// (`row`, `column`, `panel`, `stack`).
    pub fn sends<M>(mut self, to: To<M>, value: M) -> Self
    where
        M: RequestKind + Codec,
        M::Reply: Codec,
    {
        if let Some(style) = container_style_mut(&mut self.root) {
            style.action = Some(ActionTarget::typed(M::NAME, to.key_bytes(), value.to_bytes()));
            style.focusable = true;
        } else {
            self.warn(
                ".sends(..)",
                "only applies to `button(..)` or containers (`row`, `column`, `panel`, `stack`)",
            );
        }
        self
    }

    /// Bind an untrusted plugin action target (`action_id <= 64 B`, `payload <= 4 KiB`).
    pub fn plugin_action(mut self, action_id: impl Into<String>, payload: Vec<u8>) -> Self {
        let action_id = action_id.into();
        if let Some(style) = container_style_mut(&mut self.root) {
            style.action = Some(ActionTarget::plugin_action(action_id, payload));
            style.focusable = true;
        } else {
            self.warn(
                ".plugin_action(..)",
                "only applies to `button(..)` or containers (`row`, `column`, `panel`, `stack`)",
            );
        }
        self
    }

    /// Copy `text` directly to the host clipboard on press (pointer, Enter, or Space) without
    /// waking the application, activating `StyleState::Copied` / `GroupCopied` for ~1.5 s. Without an
    /// [`.id(..)`](Self::id) on it or around it, these states may go to another element that gets its place.
    pub fn copies(self, text: impl Into<String>) -> Self {
        let copy_text = text.into();
        self.with_state_wrap(|s| {
            s.copies = Some(copy_text);
            s.focusable = true;
        })
    }

    pub fn focusable(mut self, focusable: bool) -> Self {
        if let ViewNode::StateWrap { state, .. } = &mut self.root {
            state.focusable = focusable;
        }
        if let Some(style) = container_style_mut(&mut self.root) {
            style.focusable = focusable;
        } else if !matches!(self.root, ViewNode::StateWrap { .. }) {
            self.warn(".focusable(..)", "only applies to containers");
        }
        self
    }

    pub fn disabled(mut self, is_disabled: bool) -> Self {
        match &mut self.root {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.disabled = is_disabled,
            ViewNode::TextInput { disabled, .. } => *disabled = is_disabled,
            // ---- States of a style
            ViewNode::StateWrap { state, child } => {
                state.disabled = is_disabled;
                set_node_disabled(child, is_disabled);
            }
            _ => self.warn(".disabled(..)", "only applies to containers or `text_input(..)`"),
        }
        self
    }

    // ---- Surface, border, radius, spacing

    pub fn bg(mut self, c: Color) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.bg = Some(c),
            ViewNode::TextInput { bg, .. } => *bg = c,
            ViewNode::PluginSlot { body_bg, .. } => *body_bg = c,
            _ => self.warn(
                ".bg(..)",
                "only applies to containers, `text_input(..)`, or `plugin_slot(..)`",
            ),
        }
        self
    }

    pub fn hover_bg(mut self, c: Color) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            style.hover_bg = Some(c);
        } else {
            self.warn(".hover_bg(..)", "only applies to containers");
        }
        self
    }

    pub fn border(mut self, width: impl Px, color: Color) -> Self {
        let b = Border::new(width.into_px(), color);
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.border = Some(b),
            ViewNode::TextInput { border, .. } => *border = b,
            ViewNode::Circle {
                border_width,
                border_color,
                ..
            } => {
                *border_width = b.width;
                *border_color = b.color;
            }
            ViewNode::PluginSlot { border_color, .. } => *border_color = b.color,
            _ => self.warn(
                ".border(..)",
                "only applies to containers, `text_input(..)`, `dot(..)`, or `plugin_slot(..)`",
            ),
        }
        self
    }

    pub fn hover_border(mut self, width: impl Px, color: Color) -> Self {
        let b = Border::new(width.into_px(), color);
        if let Some(style) = container_style_mut(&mut self.root) {
            style.hover_border = Some(b);
        } else {
            self.warn(".hover_border(..)", "only applies to containers");
        }
        self
    }

    pub fn focused_border(mut self, width: impl Px, color: Color) -> Self {
        let b = Border::new(width.into_px(), color);
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.focused_border = Some(b),
            ViewNode::TextInput { focused_border, .. } => *focused_border = b,
            _ => self.warn(".focused_border(..)", "only applies to containers or `text_input(..)`"),
        }
        self
    }

    pub fn radius(mut self, r: impl Into<Radius>) -> Self {
        let r = r.into();
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.radius = r,
            ViewNode::TextInput { radius, .. }
            | ViewNode::PluginSlot { radius, .. }
            | ViewNode::Image { radius, .. } => *radius = r,
            _ => self.warn(
                ".radius(..)",
                "only applies to containers, `text_input(..)`, or `plugin_slot(..)`",
            ),
        }
        self
    }

    /// Unified padding modifier accepting `f32`, `(f32, f32)`, or [`Edges`].
    pub fn padding(mut self, p: impl Into<Edges>) -> Self {
        let edges = p.into();
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.padding = edges,
            ViewNode::TextInput { padding, .. } | ViewNode::VirtualList { padding, .. } => *padding = edges,
            _ => self.warn(
                ".padding(..)",
                "only applies to containers, `text_input(..)`, or `virtual_list(..)`",
            ),
        }
        self
    }

    pub fn gap(mut self, g: impl Px) -> Self {
        let g = g.into_px();
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Row { gap, .. } | ViewNode::Column { gap, .. } | ViewNode::VirtualList { gap, .. } => *gap = g,
            _ => self.warn(
                ".gap(..)",
                "only applies to `row(..)`, `column(..)`, or `virtual_list(..)`",
            ),
        }
        self
    }

    pub fn align(mut self, a: Align) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Row { align, .. } | ViewNode::Column { align, .. } | ViewNode::Stack { align, .. } => *align = a,
            _ => self.warn(".align(..)", "only applies to `row(..)`, `column(..)`, or `stack(..)`"),
        }
        self
    }

    pub fn justify(mut self, j: Justify) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Row { justify, .. } | ViewNode::Column { justify, .. } => *justify = j,
            _ => self.warn(".justify(..)", "only applies to `row(..)` or `column(..)`"),
        }
        self
    }

    pub fn wrap(mut self, should_wrap: bool) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Row { wrap, .. } => *wrap = should_wrap,
            _ => self.warn(".wrap(..)", "only applies to `row(..)`"),
        }
        self
    }

    pub fn width(mut self, w: impl Px) -> Self {
        let w = w.into_px();
        if let Some(style) = container_style_mut(&mut self.root) {
            style.width = Some(w);
        } else if let ViewNode::Image { width, .. } = &mut self.root {
            *width = Some(w);
        } else {
            self.warn(".width(..)", "only applies to containers or `image(..)`");
        }
        self
    }

    pub fn height(mut self, h: impl Px) -> Self {
        let h = h.into_px();
        if let Some(style) = container_style_mut(&mut self.root) {
            style.height = Some(h);
        } else if let ViewNode::Image { height, .. } = &mut self.root {
            *height = Some(h);
        } else {
            self.warn(".height(..)", "only applies to containers or `image(..)`");
        }
        self
    }

    /// Strictly caps width without implicitly centering the element.
    pub fn max_width(mut self, w: impl Px) -> Self {
        let w = w.into_px();
        if let Some(style) = container_style_mut(&mut self.root) {
            style.max_width = Some(w);
        } else {
            self.warn(".max_width(..)", "only applies to containers");
        }
        self
    }

    pub fn max_height(mut self, h: impl Px) -> Self {
        let h = h.into_px();
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.max_height = Some(h),
            ViewNode::PluginSlot { max_height, .. } => *max_height = Some(h),
            _ => self.warn(".max_height(..)", "only applies to containers or `plugin_slot(..)`"),
        }
        self
    }

    pub fn min_width(mut self, w: impl Px) -> Self {
        let w = w.into_px();
        if let Some(style) = container_style_mut(&mut self.root) {
            style.min_width = Some(w);
        } else {
            self.warn(".min_width(..)", "only applies to containers");
        }
        self
    }

    pub fn min_height(mut self, h: impl Px) -> Self {
        let h = h.into_px();
        if let Some(style) = container_style_mut(&mut self.root) {
            style.min_height = Some(h);
        } else {
            self.warn(".min_height(..)", "only applies to containers");
        }
        self
    }

    pub fn grow(mut self, weight: f32) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Box { style, .. }
            | ViewNode::Row { style, .. }
            | ViewNode::Column { style, .. }
            | ViewNode::Stack { style, .. }
            | ViewNode::ScrollBox { style, .. } => style.grow = weight,
            ViewNode::Spacer { grow, .. } => *grow = weight,
            _ => self.warn(".grow(..)", "only applies to containers or `spacer()`"),
        }
        self
    }

    pub fn clip(mut self, enable: bool) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            style.clip = enable;
        } else {
            self.warn(".clip(..)", "only applies to containers");
        }
        self
    }

    // ---- Typography, icons, dots, dividers

    pub fn size(mut self, px: impl Px) -> Self {
        let px = px.into_px();
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Text { size, .. }
            | ViewNode::Icon { size, .. }
            | ViewNode::TextInput { size, .. } => *size = px,
            ViewNode::RichText { default_size, .. } => *default_size = px,
            ViewNode::Box {
                child: Some(inner), ..
            } => match inner.as_mut() {
                ViewNode::Text { size, .. } | ViewNode::Icon { size, .. } => *size = px,
                _ => self.warn(".size(..)", "does not apply to this container's child"),
            },
            _ => self.warn(
                ".size(..)",
                "only applies to `text(..)`, `rich_text(..)`, `icon(..)`, `text_input(..)`, `button(..)`, or `badge(..)`",
            ),
        }
        self
    }

    pub fn color(mut self, c: Color) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Text { color, .. }
            | ViewNode::Icon { color, .. }
            | ViewNode::Divider { color, .. }
            | ViewNode::TextInput { color, .. } => *color = c,
            ViewNode::RichText { default_color, .. } => *default_color = c,
            ViewNode::Circle { fill, .. } => *fill = c,
            ViewNode::Box {
                child: Some(inner), ..
            } => match inner.as_mut() {
                ViewNode::Text { color, .. } | ViewNode::Icon { color, .. } => *color = c,
                _ => self.warn(".color(..)", "does not apply to this container's child"),
            },
            _ => self.warn(
                ".color(..)",
                "only applies to `text(..)`, `rich_text(..)`, `icon(..)`, `dot(..)`, `divider()`, `text_input(..)`, `button(..)`, or `badge(..)`",
            ),
        }
        self
    }

    pub fn weight(mut self, w: FontWeight) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Text { weight, .. } | ViewNode::TextInput { weight, .. } => *weight = w,
            ViewNode::RichText { default_weight, .. } => *default_weight = w,
            ViewNode::Box { child: Some(inner), .. } => match inner.as_mut() {
                ViewNode::Text { weight, .. } => *weight = w,
                _ => self.warn(".weight(..)", "does not apply to this container's child"),
            },
            _ => self.warn(".weight(..)", "only applies to text elements"),
        }
        self
    }

    pub fn bold(self) -> Self {
        self.weight(FontWeight::Bold)
    }

    pub fn regular(self) -> Self {
        self.weight(FontWeight::Regular)
    }

    pub fn family(mut self, f: FontFamily) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Text { family, .. } | ViewNode::TextInput { family, .. } => *family = f,
            ViewNode::RichText { default_family, .. } => *default_family = f,
            ViewNode::Box { child: Some(inner), .. } => match inner.as_mut() {
                ViewNode::Text { family, .. } => *family = f,
                _ => self.warn(".family(..)", "does not apply to this container's child"),
            },
            _ => self.warn(".family(..)", "only applies to text elements"),
        }
        self
    }

    pub fn mono(self) -> Self {
        self.family(FontFamily::Mono)
    }

    pub fn sans(self) -> Self {
        self.family(FontFamily::Sans)
    }

    pub fn overflow(mut self, o: TextOverflow) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Text { overflow, .. } | ViewNode::RichText { overflow, .. } => *overflow = o,
            ViewNode::Box { child: Some(inner), .. } => match inner.as_mut() {
                ViewNode::Text { overflow, .. } | ViewNode::RichText { overflow, .. } => *overflow = o,
                _ => self.warn(".overflow(..)", "does not apply to this container's child"),
            },
            _ => self.warn(
                ".overflow(..)",
                "only applies to `text(..)`, `rich_text(..)` or `text_input(..)`",
            ),
        }
        self
    }

    pub fn ellipsis(mut self) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Text {
                overflow, max_lines, ..
            }
            | ViewNode::RichText {
                overflow, max_lines, ..
            } => {
                *overflow = TextOverflow::Ellipsis;
                *max_lines = Some(1);
            }
            ViewNode::Box { child: Some(inner), .. } => match inner.as_mut() {
                ViewNode::Text {
                    overflow, max_lines, ..
                }
                | ViewNode::RichText {
                    overflow, max_lines, ..
                } => {
                    *overflow = TextOverflow::Ellipsis;
                    *max_lines = Some(1);
                }
                _ => self.warn(".ellipsis()", "does not apply to this container's child"),
            },
            _ => self.warn(".ellipsis()", "only applies to `text(..)` or `rich_text(..)`"),
        }
        self
    }

    pub fn max_lines(mut self, lines: u32) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Text { max_lines, .. } | ViewNode::RichText { max_lines, .. } => *max_lines = Some(lines),
            ViewNode::TextInput { max_lines, .. } => *max_lines = lines.max(1),
            ViewNode::Box { child: Some(inner), .. } => match inner.as_mut() {
                ViewNode::Text { max_lines, .. } | ViewNode::RichText { max_lines, .. } => *max_lines = Some(lines),
                _ => self.warn(".max_lines(..)", "does not apply to this container's child"),
            },
            _ => self.warn(
                ".max_lines(..)",
                "only applies to `text(..)`, `rich_text(..)`, or `text_input(..)`",
            ),
        }
        self
    }

    pub fn thickness(mut self, px: impl Px) -> Self {
        let px = px.into_px();
        match &mut self.root {
            ViewNode::Divider { thickness, .. } => *thickness = px,
            _ => self.warn(".thickness(..)", "only applies to `divider()` / `vdivider()`"),
        }
        self
    }

    pub fn halo(mut self, radius: impl Px, color: Color) -> Self {
        let radius = radius.into_px();
        match &mut self.root {
            ViewNode::Circle {
                halo_radius,
                halo_color,
                ..
            } => {
                *halo_radius = Some(radius);
                *halo_color = Some(color);
            }
            _ => self.warn(".halo(..)", "only applies to `dot(..)` / `running_dot(..)`"),
        }
        self
    }

    // ---- Icons
    pub fn stroke_width(mut self, width: impl Px) -> Self {
        let w = width.into_px();
        match &mut self.root {
            ViewNode::Icon { stroke_width, .. } => *stroke_width = Some(w),
            ViewNode::Box { child: Some(inner), .. } => {
                if let ViewNode::Icon { stroke_width, .. } = inner.as_mut() {
                    *stroke_width = Some(w);
                } else {
                    self.warn(".stroke_width(..)", "only applies to `icon(..)`");
                }
            }
            _ => self.warn(".stroke_width(..)", "only applies to `icon(..)`"),
        }
        self
    }

    pub fn rotate(mut self, degrees: f32) -> Self {
        match &mut self.root {
            ViewNode::Icon { rotate_deg, .. } => *rotate_deg = degrees,
            ViewNode::Box { child: Some(inner), .. } => {
                if let ViewNode::Icon { rotate_deg, .. } = inner.as_mut() {
                    *rotate_deg = degrees;
                } else {
                    self.warn(".rotate(..)", "only applies to `icon(..)`");
                }
            }
            _ => self.warn(".rotate(..)", "only applies to `icon(..)`"),
        }
        self
    }

    // ---- Text
    pub fn italic(mut self, enabled: bool) -> Self {
        match &mut self.root {
            ViewNode::Text { italic, .. } => *italic = enabled,
            ViewNode::RichText { default_italic, .. } => *default_italic = enabled,
            ViewNode::Box { child: Some(inner), .. } => match inner.as_mut() {
                ViewNode::Text { italic, .. } => *italic = enabled,
                ViewNode::RichText { default_italic, .. } => *default_italic = enabled,
                _ => self.warn(".italic(..)", "only applies to text elements"),
            },
            _ => self.warn(".italic(..)", "only applies to text elements"),
        }
        self
    }

    pub fn font_stack(mut self, stack: impl Into<Vec<String>>) -> Self {
        let mut stack = stack.into();
        self.whole_stack(".font_stack(..)", &mut stack);
        match &mut self.root {
            ViewNode::Text { font_stack, .. } => *font_stack = stack,
            ViewNode::RichText { default_font_stack, .. } => *default_font_stack = stack,
            _ => self.warn(".font_stack(..)", "only applies to `text(..)` or `rich_text(..)`"),
        }
        self
    }

    pub fn line_height(mut self, px: impl Px) -> Self {
        let lh = px.into_px();
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::Text { line_height, .. }
            | ViewNode::RichText { line_height, .. }
            | ViewNode::TextInput { line_height, .. } => *line_height = Some(lh),
            _ => self.warn(
                ".line_height(..)",
                "only applies to `text(..)`, `rich_text(..)` or `text_input(..)`",
            ),
        }
        self
    }

    pub fn letter_spacing(mut self, px: impl Px) -> Self {
        let ls = px.into_px();
        match &mut self.root {
            ViewNode::Text { letter_spacing, .. } => *letter_spacing = ls,
            ViewNode::RichText {
                default_letter_spacing, ..
            } => *default_letter_spacing = ls,
            _ => self.warn(".letter_spacing(..)", "only applies to `text(..)` or `rich_text(..)`"),
        }
        self
    }

    pub fn tabular_nums(mut self, enabled: bool) -> Self {
        match &mut self.root {
            ViewNode::Text { tabular_nums, .. } => *tabular_nums = enabled,
            ViewNode::RichText {
                default_tabular_nums, ..
            } => *default_tabular_nums = enabled,
            _ => self.warn(".tabular_nums(..)", "only applies to `text(..)` or `rich_text(..)`"),
        }
        self
    }

    pub fn underline(mut self, enabled: bool) -> Self {
        match &mut self.root {
            ViewNode::Text { underline, .. } => *underline = enabled,
            ViewNode::RichText { default_underline, .. } => *default_underline = enabled,
            _ => self.warn(".underline(..)", "only applies to `text(..)` or `rich_text(..)`"),
        }
        self
    }

    pub fn strikethrough(mut self, enabled: bool) -> Self {
        match &mut self.root {
            ViewNode::Text { strikethrough, .. } => *strikethrough = enabled,
            ViewNode::RichText {
                default_strikethrough, ..
            } => *default_strikethrough = enabled,
            _ => self.warn(".strikethrough(..)", "only applies to `text(..)` or `rich_text(..)`"),
        }
        self
    }

    pub fn white_space(mut self, ws: WhiteSpace) -> Self {
        match &mut self.root {
            ViewNode::Text { white_space, .. } | ViewNode::RichText { white_space, .. } => *white_space = ws,
            _ => self.warn(".white_space(..)", "only applies to `text(..)` or `rich_text(..)`"),
        }
        self
    }

    // ---- Images
    pub fn fit(mut self, mode: ImageFit) -> Self {
        match &mut self.root {
            ViewNode::Image { fit, .. } => *fit = mode,
            _ => self.warn(".fit(..)", "only applies to `image(..)`"),
        }
        self
    }

    // ---- Edges
    pub fn border_style(mut self, style_kind: BorderStyle) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            if let Some(b) = &mut style.border {
                b.style = style_kind;
            }
            if let Some(bs) = &mut style.border_sides {
                for b in [&mut bs.top, &mut bs.right, &mut bs.bottom, &mut bs.left]
                    .into_iter()
                    .flatten()
                {
                    b.style = style_kind;
                }
            }
        } else {
            self.warn(".border_style(..)", "only applies to containers");
        }
        self
    }

    pub fn border_top(mut self, width: impl Px, color: Color, border_style: BorderStyle) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            let mut sides = style.border_sides.unwrap_or_default();
            sides.top = Some(Border::styled(width.into_px(), color, border_style));
            style.border_sides = Some(sides);
        } else {
            self.warn(".border_top(..)", "only applies to containers");
        }
        self
    }

    pub fn border_right(mut self, width: impl Px, color: Color, border_style: BorderStyle) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            let mut sides = style.border_sides.unwrap_or_default();
            sides.right = Some(Border::styled(width.into_px(), color, border_style));
            style.border_sides = Some(sides);
        } else {
            self.warn(".border_right(..)", "only applies to containers");
        }
        self
    }

    pub fn border_bottom(mut self, width: impl Px, color: Color, border_style: BorderStyle) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            let mut sides = style.border_sides.unwrap_or_default();
            sides.bottom = Some(Border::styled(width.into_px(), color, border_style));
            style.border_sides = Some(sides);
        } else {
            self.warn(".border_bottom(..)", "only applies to containers");
        }
        self
    }

    pub fn border_left(mut self, width: impl Px, color: Color, border_style: BorderStyle) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            let mut sides = style.border_sides.unwrap_or_default();
            sides.left = Some(Border::styled(width.into_px(), color, border_style));
            style.border_sides = Some(sides);
        } else {
            self.warn(".border_left(..)", "only applies to containers");
        }
        self
    }

    pub fn outline(mut self, width: impl Px, offset: f32, color: Color, border_style: BorderStyle) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            style.outline = Some(Outline::new(width.into_px(), offset, color, border_style));
        } else {
            self.warn(".outline(..)", "only applies to containers");
        }
        self
    }

    // ---- Effects
    pub fn shadow(mut self, shadow: BoxShadow) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            style.shadow = Some(shadow);
        } else {
            self.warn(".shadow(..)", "only applies to containers");
        }
        self
    }

    pub fn gradient(mut self, gradient: LinearGradient) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            style.gradient = Some(gradient);
        } else {
            self.warn(".gradient(..)", "only applies to containers");
        }
        self
    }

    pub fn edge_fade(mut self, fade: EdgeFade) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            style.edge_fade = Some(fade);
        } else {
            self.warn(".edge_fade(..)", "only applies to containers");
        }
        self
    }

    // ---- Placement
    pub fn at(mut self, top: Option<f32>, right: Option<f32>, bottom: Option<f32>, left: Option<f32>) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            style.inset = Some(Insets::trbl(top, right, bottom, left));
        } else {
            self.warn(".at(..)", "only applies to containers");
        }
        self
    }

    pub fn margin(mut self, margin: SignedEdges) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            style.margin = margin;
        } else {
            self.warn(".margin(..)", "only applies to containers");
        }
        self
    }

    /// Set paint order relative to siblings of the same container.
    ///
    /// Unlike CSS stacking contexts, `z_index` sorts only among direct siblings and a negative
    /// value still paints above the parent container's background.
    pub fn z_index(mut self, z: i32) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            style.z_index = z;
        } else {
            self.warn(".z_index(..)", "only applies to containers");
        }
        self
    }

    // ---- Scroll
    /// Mark a heading container as sticky when scrolling.
    ///
    /// Sticky headings work only inside `VirtualList` and only while the heading row is inside
    /// the provided row window.
    pub fn sticky(mut self, enabled: bool) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            style.sticky = enabled;
        } else {
            self.warn(".sticky(..)", "only applies to containers");
        }
        self
    }

    // ---- Sizes
    pub fn width_share(mut self, fraction: f32) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            style.width_fraction = Some(fraction);
        } else {
            self.warn(".width_share(..)", "only applies to containers");
        }
        self
    }

    pub fn height_share(mut self, fraction: f32) -> Self {
        if let Some(style) = container_style_mut(&mut self.root) {
            style.height_fraction = Some(fraction);
        } else {
            self.warn(".height_share(..)", "only applies to containers");
        }
        self
    }

    // ---- TextInput modifiers

    pub fn placeholder(mut self, text: impl Into<String>) -> Self {
        let text = text.into();
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::TextInput { placeholder, .. } => *placeholder = text,
            _ => self.warn(".placeholder(..)", "only applies to `text_input(..)`"),
        }
        self
    }

    pub fn placeholder_color(mut self, c: Color) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::TextInput { placeholder_color, .. } => *placeholder_color = c,
            _ => self.warn(".placeholder_color(..)", "only applies to `text_input(..)`"),
        }
        self
    }

    pub fn multiline(mut self, is_multiline: bool) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::TextInput { multiline, .. } => *multiline = is_multiline,
            _ => self.warn(".multiline(..)", "only applies to `text_input(..)`"),
        }
        self
    }

    pub fn masked(mut self, is_masked: bool) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::TextInput { masked, .. } => *masked = is_masked,
            _ => self.warn(".masked(..)", "only applies to `text_input(..)`"),
        }
        self
    }

    pub fn on_edit(mut self, to: To<TextEditCmd>) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::TextInput { on_edit, .. } => {
                *on_edit = Some(ActionTarget::typed(TextEditCmd::NAME, to.key_bytes(), Vec::new()));
            }
            _ => self.warn(".on_edit(..)", "only applies to `text_input(..)`"),
        }
        self
    }

    pub fn on_submit(mut self, to: To<TextSubmit>) -> Self {
        match unwrap_wrappers_mut(&mut self.root) {
            ViewNode::TextInput { on_submit, .. } => {
                *on_submit = Some(ActionTarget::typed(TextSubmit::NAME, to.key_bytes(), Vec::new()));
            }
            _ => self.warn(".on_submit(..)", "only applies to `text_input(..)`"),
        }
        self
    }

    // ---- VirtualList modifiers

    pub fn show_scrollbar(mut self, show: bool) -> Self {
        match &mut self.root {
            ViewNode::VirtualList { show_scrollbar, .. } => *show_scrollbar = show,
            _ => self.warn(".show_scrollbar(..)", "only applies to `virtual_list(..)`"),
        }
        self
    }

    /// Whether a list that is scrolled to its end stays there while it grows. Defaults to `false`
    /// (the list stays at its beginning when items are prepended); pass `true` for end-following feeds or logs.
    pub fn follows_end(mut self, follows: bool) -> Self {
        match &mut self.root {
            ViewNode::VirtualList { follows_end, .. } => *follows_end = follows,
            _ => self.warn(".follows_end(..)", "only applies to `virtual_list(..)`"),
        }
        self
    }

    pub fn scrollbar_color(mut self, c: Color) -> Self {
        match &mut self.root {
            ViewNode::VirtualList { scrollbar_color, .. } => *scrollbar_color = c,
            _ => self.warn(".scrollbar_color(..)", "only applies to `virtual_list(..)`"),
        }
        self
    }

    // ---- PluginSlot modifiers

    pub fn title_badge(mut self, badge: impl Into<String>) -> Self {
        let badge = badge.into();
        match &mut self.root {
            ViewNode::PluginSlot { title_badge, .. } => *title_badge = Some(badge),
            _ => self.warn(".title_badge(..)", "only applies to `plugin_slot(..)`"),
        }
        self
    }

    pub fn fallback_text(mut self, text: impl Into<String>) -> Self {
        let text = text.into();
        match &mut self.root {
            ViewNode::PluginSlot { fallback_text, .. } => *fallback_text = text,
            _ => self.warn(".fallback_text(..)", "only applies to `plugin_slot(..)`"),
        }
        self
    }

    pub fn slot_colors(mut self, border: Color, header_bg: Color, header_fg: Color, body_bg: Color) -> Self {
        match &mut self.root {
            ViewNode::PluginSlot {
                border_color,
                header_bg: hbg,
                header_fg: hfg,
                body_bg: bbg,
                ..
            } => {
                *border_color = border;
                *hbg = header_bg;
                *hfg = header_fg;
                *bbg = body_bg;
            }
            _ => self.warn(".slot_colors(..)", "only applies to `plugin_slot(..)`"),
        }
        self
    }
}

// ========================================================================= Plain-function constructors

pub fn column(children: impl Into<Vec<View>>) -> View {
    let items: Vec<View> = children.into();
    let mut nodes = Vec::with_capacity(items.len());
    let mut out = View::from_node(ViewNode::Column {
        style: ContainerStyle::default(),
        gap: 6.0,
        align: Align::Stretch,
        justify: Justify::Start,
        children: Vec::new(),
    });
    for (idx, ch) in items.into_iter().enumerate() {
        out.adopt_child_warnings("column", Some(idx), ch.warnings);
        nodes.push(ch.root);
    }
    if let ViewNode::Column { children, .. } = &mut out.root {
        *children = nodes;
    }
    out
}

pub fn row(children: impl Into<Vec<View>>) -> View {
    let items: Vec<View> = children.into();
    let mut nodes = Vec::with_capacity(items.len());
    let mut out = View::from_node(ViewNode::Row {
        style: ContainerStyle::default(),
        gap: 6.0,
        align: Align::Center,
        justify: Justify::Start,
        wrap: false,
        children: Vec::new(),
    });
    for (idx, ch) in items.into_iter().enumerate() {
        out.adopt_child_warnings("row", Some(idx), ch.warnings);
        nodes.push(ch.root);
    }
    if let ViewNode::Row { children, .. } = &mut out.root {
        *children = nodes;
    }
    out
}

pub fn stack(children: impl Into<Vec<View>>) -> View {
    let items: Vec<View> = children.into();
    let mut nodes = Vec::with_capacity(items.len());
    let mut out = View::from_node(ViewNode::Stack {
        style: ContainerStyle::default(),
        align: Align::Start,
        children: Vec::new(),
    });
    for (idx, ch) in items.into_iter().enumerate() {
        out.adopt_child_warnings("stack", Some(idx), ch.warnings);
        nodes.push(ch.root);
    }
    if let ViewNode::Stack { children, .. } = &mut out.root {
        *children = nodes;
    }
    out
}

pub fn panel(child_view: View) -> View {
    let mut out = View::from_node(ViewNode::Box {
        style: ContainerStyle {
            padding: Edges::all(8.0),
            radius: Radius::all(6.0),
            ..ContainerStyle::default()
        },
        child: Some(Box::new(child_view.root)),
    });
    out.adopt_child_warnings("panel", None, child_view.warnings);
    out
}

pub fn empty() -> View {
    View::from_node(ViewNode::Box {
        style: ContainerStyle::default(),
        child: None,
    })
}

pub fn text(s: impl Into<String>) -> View {
    let t = Theme::dark();
    let text = s.into();
    let chars = if text.len() > HOST_MAX_TEXT_CHARS {
        text.chars().count()
    } else {
        0
    };
    let mut out = View::from_node(ViewNode::Text {
        id: None,
        text,
        size: 14.0,
        weight: FontWeight::Regular,
        family: FontFamily::Sans,
        color: t.fg,
        overflow: TextOverflow::Wrap,
        max_lines: None,
        italic: false,
        font_stack: Vec::new(),
        line_height: None,
        letter_spacing: 0.0,
        tabular_nums: false,
        underline: false,
        strikethrough: false,
        white_space: WhiteSpace::Normal,
    });
    out.warn_over("text(..)", chars, HOST_MAX_TEXT_CHARS, "characters");
    out
}

pub fn rich_text(spans: impl Into<Vec<TextSpan>>) -> View {
    let t = Theme::dark();
    let mut spans = spans.into();
    let mut out = empty();
    for stack in spans.iter_mut().filter_map(|s| s.font_stack.as_mut()) {
        out.whole_stack("rich_text(..)", stack);
    }
    let count = spans.len();
    out.root = ViewNode::RichText {
        id: None,
        spans,
        default_size: 14.0,
        default_weight: FontWeight::Regular,
        default_family: FontFamily::Sans,
        default_color: t.fg,
        overflow: TextOverflow::Wrap,
        max_lines: None,
        default_italic: false,
        default_font_stack: Vec::new(),
        line_height: None,
        default_letter_spacing: 0.0,
        default_tabular_nums: false,
        default_underline: false,
        default_strikethrough: false,
        white_space: WhiteSpace::Normal,
    };
    out.warn_over("rich_text(..)", count, HOST_MAX_SPANS, "spans");
    out
}

pub fn span(s: impl Into<String>) -> TextSpan {
    TextSpan::plain(s)
}

pub fn code_span(s: impl Into<String>) -> TextSpan {
    let t = Theme::dark();
    TextSpan::plain(s)
        .mono()
        .size(12.5)
        .bg(t.panel)
        .border(1.0, t.border)
        .radius(4.0)
        .pad_x(4.0)
        .pad_y(1.5)
}

pub fn button(label: impl Into<String>) -> View {
    let t = Theme::dark();
    let label_str = label.into();
    View::from_node(ViewNode::Box {
        style: ContainerStyle {
            bg: Some(t.accent),
            radius: Radius::all(6.0),
            padding: Edges::xy(12.0, 6.0),
            focusable: true,
            ..ContainerStyle::default()
        },
        child: Some(Box::new(ViewNode::Text {
            id: None,
            text: label_str,
            size: 12.5,
            weight: FontWeight::Bold,
            family: FontFamily::Sans,
            color: t.accent_fg,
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
    })
}

pub fn icon(shape: IconShape) -> View {
    let t = Theme::dark();
    View::from_node(ViewNode::Icon {
        id: None,
        source: IconSource::Shape(shape),
        size: 14.0,
        stroke_width: None,
        rotate_deg: 0.0,
        color: t.fg,
    })
}

pub fn icon_named(name: impl Into<String>) -> View {
    let t = Theme::dark();
    View::from_node(ViewNode::Icon {
        id: None,
        source: IconSource::Named(name.into()),
        size: 14.0,
        stroke_width: None,
        rotate_deg: 0.0,
        color: t.fg,
    })
}

pub fn image(image_id: impl Into<String>) -> View {
    View::from_node(ViewNode::Image {
        id: None,
        image_id: image_id.into(),
        width: None,
        height: None,
        fit: ImageFit::Contain,
        radius: Radius::ZERO,
    })
}

pub fn scroll(axis: ScrollAxis, scroll_id: impl Into<String>, child_view: View) -> View {
    let mut out = View::from_node(ViewNode::ScrollBox {
        style: ContainerStyle {
            clip: true,
            ..ContainerStyle::default()
        },
        scroll_id: scroll_id.into(),
        axis,
        child: Some(Box::new(child_view.root)),
    });
    out.adopt_child_warnings("scroll", None, child_view.warnings);
    out
}

pub fn dot(radius: f32, color: Color) -> View {
    View::from_node(ViewNode::Circle {
        id: None,
        radius,
        fill: color,
        border_width: 0.0,
        border_color: Color::TRANSPARENT,
        halo_radius: None,
        halo_color: None,
    })
}

/// Status dot with a deterministic concentric translucent halo (no blur primitive needed).
pub fn running_dot(radius: f32, color: Color) -> View {
    View::from_node(ViewNode::Circle {
        id: None,
        radius,
        fill: color,
        border_width: 0.0,
        border_color: Color::TRANSPARENT,
        halo_radius: Some(radius + 3.0),
        halo_color: Some(color.with_alpha(56)),
    })
}

pub fn divider() -> View {
    View::from_node(ViewNode::Divider {
        horizontal: true,
        thickness: 1.0,
        color: Theme::dark().divider,
    })
}

pub fn vdivider() -> View {
    View::from_node(ViewNode::Divider {
        horizontal: false,
        thickness: 1.0,
        color: Theme::dark().divider,
    })
}

pub fn spacer() -> View {
    View::from_node(ViewNode::Spacer { grow: 1.0, min_px: 0.0 })
}

pub fn spacer_px(px: impl Px) -> View {
    View::from_node(ViewNode::Spacer {
        grow: 0.0,
        min_px: px.into_px(),
    })
}

/// Editable text field. Right-to-left (RTL) and bidirectional text editing are not supported yet.
pub fn text_input(id: impl Into<String>, value: impl Into<String>) -> View {
    let t = Theme::dark();
    View::from_node(ViewNode::TextInput {
        id: id.into(),
        value: value.into(),
        placeholder: String::new(),
        multiline: false,
        max_lines: 1,
        masked: false,
        size: 13.5,
        weight: FontWeight::Regular,
        family: FontFamily::Sans,
        color: t.fg,
        placeholder_color: t.subtle,
        bg: t.panel,
        border: Border::new(1.0, t.border),
        focused_border: Border::new(1.5, t.accent),
        radius: Radius::all(6.0),
        padding: Edges::xy(10.0, 8.0),
        disabled: false,
        on_edit: None,
        on_submit: None,
        line_height: None,
    })
}

pub fn virtual_list(
    scroll_id: impl Into<String>,
    total_items: u64,
    first_item_index: u64,
    item_keys: Vec<String>,
    items: Vec<View>,
) -> View {
    let t = Theme::dark();
    let mut nodes = Vec::with_capacity(items.len());
    let mut out = View::from_node(ViewNode::VirtualList {
        id: None,
        scroll_id: scroll_id.into(),
        total_items,
        first_item_index,
        item_keys,
        gap: 6.0,
        padding: Edges::ZERO,
        show_scrollbar: true,
        scrollbar_color: t.scrollbar,
        follows_end: false,
        items: Vec::new(),
    });
    for (idx, item) in items.into_iter().enumerate() {
        out.adopt_child_warnings("virtual_list", Some(idx), item.warnings);
        nodes.push(item.root);
    }
    if let ViewNode::VirtualList { items, .. } = &mut out.root {
        *items = nodes;
    }
    out
}

/// Create a host-owned sandboxed slot for an untrusted embedded view.
///
/// An embedded slot always enforces a maximum height so an untrusted view cannot push host chrome
/// offscreen. When `.max_height(..)` is omitted, layout caps the slot at
/// [`crate::layout::DEFAULT_PLUGIN_SLOT_MAX_HEIGHT_PX`] (`480.0` logical px).
pub fn plugin_slot(plugin_id: impl Into<String>, payload: Option<UntrustedViewPayload>) -> View {
    let t = Theme::dark();
    View::from_node(ViewNode::PluginSlot {
        id: None,
        plugin_id: plugin_id.into(),
        title_badge: None,
        max_height: None,
        border_color: t.border,
        header_bg: t.panel,
        header_fg: t.muted,
        body_bg: t.surface,
        radius: Radius::all(8.0),
        payload,
        fallback_text: EmbeddedSlotChrome::default().fallback_text,
    })
}

pub fn child(frag_key: impl Into<String>) -> View {
    View::from_node(ViewNode::Child {
        frag_key: frag_key.into(),
    })
}

// Helper builders

/// Plain helper function building a titled card from `column` + `text` + `divider`.
pub fn card(title: impl Into<String>, body: View) -> View {
    let t = Theme::dark();
    let title_str = title.into();
    let mut parts = Vec::with_capacity(3);
    if !title_str.is_empty() {
        parts.push(text(title_str).size(11.0).bold().color(t.subtle));
        parts.push(divider());
    }
    parts.push(body);
    column(parts)
        .bg(t.surface)
        .border(1.0, t.divider)
        .radius(8.0)
        .padding(12.0)
        .gap(8.0)
}

/// Plain helper function building a compact rounded badge.
pub fn badge(label: impl Into<String>) -> View {
    let t = Theme::dark();
    View::from_node(ViewNode::Box {
        style: ContainerStyle {
            bg: Some(t.panel),
            radius: Radius::all(4.0),
            padding: Edges::xy(6.0, 2.0),
            ..ContainerStyle::default()
        },
        child: Some(Box::new(ViewNode::Text {
            id: None,
            text: label.into(),
            size: 11.0,
            weight: FontWeight::Bold,
            family: FontFamily::Sans,
            color: t.muted,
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
    })
}

/// Plain helper function building a horizontal progress bar (`fraction` clamped to `[0.0, 1.0]`).
pub fn progress_bar(fraction: f32, track_color: Color, fill_color: Color) -> View {
    let f = if fraction.is_finite() {
        fraction.clamp(0.0, 1.0)
    } else {
        0.0
    };
    let rem = (1.0 - f).max(0.0);
    let mut segments = Vec::with_capacity(2);
    if f > 0.0 {
        segments.push(empty().bg(fill_color).height(6.0).radius(3.0).grow(f));
    }
    if rem > 0.0 {
        segments.push(empty().height(6.0).grow(rem));
    }
    row(segments)
        .bg(track_color)
        .height(6.0)
        .radius(3.0)
        .gap(0.0)
        .clip(true)
}

// ========================================================================= States of a style

fn set_node_id(node: &mut ViewNode, id: String) {
    match node {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. } => style.id = Some(id),
        ViewNode::Text { id: slot, .. }
        | ViewNode::RichText { id: slot, .. }
        | ViewNode::Icon { id: slot, .. }
        | ViewNode::Circle { id: slot, .. }
        | ViewNode::VirtualList { id: slot, .. }
        | ViewNode::PluginSlot { id: slot, .. } => *slot = Some(id),
        ViewNode::TextInput { id: slot, .. } => *slot = id,
        ViewNode::StateWrap { state, child } => {
            state.id = Some(id.clone());
            set_node_id(child, id);
        }
        ViewNode::Tooltip { child, .. } => set_node_id(child, id),
        ViewNode::Drag { spec, child } => {
            spec.id = Some(id.clone());
            set_node_id(child, id);
        }
        ViewNode::Selectable { child, .. } => set_node_id(child, id),
        ViewNode::Links { id: lid, child, .. } => {
            *lid = Some(id.clone());
            set_node_id(child, id);
        }
        ViewNode::TextField { child, .. } => set_node_id(child, id),
        ViewNode::Motion { spec, child } => {
            spec.id = Some(id.clone());
            set_node_id(child, id);
        }
        _ => {}
    }
}

fn set_node_disabled(node: &mut ViewNode, is_disabled: bool) {
    match node {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. } => style.disabled = is_disabled,
        ViewNode::TextInput { disabled, .. } => *disabled = is_disabled,
        ViewNode::StateWrap { state, child } => {
            state.disabled = is_disabled;
            set_node_disabled(child, is_disabled);
        }
        ViewNode::Tooltip { child, .. } => set_node_disabled(child, is_disabled),
        ViewNode::Drag { child, .. } => set_node_disabled(child, is_disabled),
        ViewNode::Selectable { child, .. } => set_node_disabled(child, is_disabled),
        ViewNode::Links { child, .. } => set_node_disabled(child, is_disabled),
        ViewNode::TextField { child, .. } => set_node_disabled(child, is_disabled),
        ViewNode::Motion { child, .. } => set_node_disabled(child, is_disabled),
        _ => {}
    }
}

fn extract_node_id(node: &ViewNode) -> Option<String> {
    match node {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. } => style.id.clone(),
        ViewNode::Text { id, .. }
        | ViewNode::RichText { id, .. }
        | ViewNode::Icon { id, .. }
        | ViewNode::Circle { id, .. }
        | ViewNode::VirtualList { id, .. }
        | ViewNode::PluginSlot { id, .. } => id.clone(),
        ViewNode::TextInput { id, .. } => Some(id.clone()),
        ViewNode::StateWrap { state, child } => state.id.clone().or_else(|| extract_node_id(child)),
        ViewNode::Tooltip { child, .. } => extract_node_id(child),
        ViewNode::Drag { spec, child } => spec.id.clone().or_else(|| extract_node_id(child)),
        ViewNode::Selectable { child, .. } => extract_node_id(child),
        ViewNode::Links { id, child, .. } => id.clone().or_else(|| extract_node_id(child)),
        ViewNode::TextField { child, .. } => extract_node_id(child),
        ViewNode::Motion { spec, child } => spec.id.clone().or_else(|| extract_node_id(child)),
        _ => None,
    }
}

fn extract_node_disabled(node: &ViewNode) -> bool {
    match node {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. } => style.disabled,
        ViewNode::TextInput { disabled, .. } => *disabled,
        ViewNode::StateWrap { state, child } => state.disabled || extract_node_disabled(child),
        ViewNode::Tooltip { child, .. } => extract_node_disabled(child),
        ViewNode::Drag { child, .. } => extract_node_disabled(child),
        ViewNode::Selectable { child, .. } => extract_node_disabled(child),
        ViewNode::Links { child, .. } => extract_node_disabled(child),
        ViewNode::TextField { child, .. } => extract_node_disabled(child),
        ViewNode::Motion { child, .. } => extract_node_disabled(child),
        _ => false,
    }
}

fn extract_node_focusable(node: &ViewNode) -> bool {
    match node {
        ViewNode::Box { style, .. }
        | ViewNode::Row { style, .. }
        | ViewNode::Column { style, .. }
        | ViewNode::Stack { style, .. } => style.focusable,
        ViewNode::TextInput { disabled, .. } => !*disabled,
        ViewNode::StateWrap { state, child } => state.focusable || extract_node_focusable(child),
        ViewNode::Tooltip { child, .. } => extract_node_focusable(child),
        ViewNode::Drag { child, .. } => extract_node_focusable(child),
        ViewNode::Selectable { child, .. } => extract_node_focusable(child),
        ViewNode::Links { child, .. } => extract_node_focusable(child),
        ViewNode::TextField { child, .. } => extract_node_focusable(child),
        ViewNode::Motion { child, .. } => extract_node_focusable(child),
        _ => false,
    }
}

impl View {
    fn with_state_wrap(mut self, f: impl FnOnce(&mut StateWrapStyle)) -> Self {
        if let ViewNode::StateWrap { state, .. } = &mut self.root {
            f(state);
            return self;
        }
        let prev = std::mem::take(&mut self.root);
        let mut state = StateWrapStyle {
            id: extract_node_id(&prev),
            disabled: extract_node_disabled(&prev),
            focusable: extract_node_focusable(&prev),
            ..StateWrapStyle::default()
        };
        f(&mut state);
        self.root = ViewNode::StateWrap {
            state,
            child: Box::new(prev),
        };
        self
    }

    /// Apply a style override when `state` is active (resolved in the host without running the app).
    pub fn when(self, state: StyleState, style: StyleOverride) -> Self {
        self.with_rule(StateRule::new(state, style))
    }

    fn with_rule(self, rule: StateRule) -> Self {
        let mut count = 0;
        let mut out = self.with_state_wrap(|s| {
            s.rules.push(rule);
            count = s.rules.len();
        });
        out.warn_over(".when(..)", count, HOST_MAX_STATE_RULES, "rules on one element");
        out
    }

    /// Apply a style override once `state` has remained active for `delay_ms` on the host clock.
    pub fn when_delayed(self, state: StyleState, delay_ms: u32, style: StyleOverride) -> Self {
        self.with_rule(StateRule::delayed(state, delay_ms, style))
    }

    /// Name this subtree as an ancestor group so descendants (including mounted child components)
    /// can react via `StyleState::GroupHover(name)` and sibling group states.
    pub fn group(self, name: impl Into<String>) -> Self {
        let name = name.into();
        self.with_state_wrap(|s| s.group = Some(name))
    }

    /// Mark this element as selected (activates `StyleState::Selected`).
    pub fn selected(self, is_selected: bool) -> Self {
        self.with_state_wrap(|s| s.selected = is_selected)
    }

    /// Set base opacity in `[0.0, 1.0]` for this subtree.
    pub fn opacity(self, alpha: f32) -> Self {
        self.with_state_wrap(|s| s.opacity = Some(alpha))
    }

    /// Set base visibility for this subtree (`false` hides it unless overridden by an active state).
    pub fn visible(self, is_visible: bool) -> Self {
        self.with_state_wrap(|s| s.visible = Some(is_visible))
    }

    /// Set the pointer cursor shape while hovering or dragging this element.
    pub fn cursor(self, shape: CursorShape) -> Self {
        self.with_state_wrap(|s| s.cursor = Some(shape))
    }

    /// Set an explicit accessibility role emitted on this element's [`crate::proto::SemanticBox`].
    pub fn role(self, role: impl Into<String>) -> Self {
        let role = role.into();
        self.with_state_wrap(|s| s.role = Some(role))
    }

    /// Set an explicit accessible name emitted as `label` on this element's [`crate::proto::SemanticBox`].
    pub fn accessible_name(self, name: impl Into<String>) -> Self {
        let name = name.into();
        self.with_state_wrap(|s| s.accessible_name = Some(name))
    }
}

// ========================================================================= Overlays

/// Attach a floating overlay to `anchor`, drawn above everything and kept inside the window
/// (flip + shift). Pass `content = None` when closed and `Some(view)` when open.
pub fn overlay(anchor: View, side: OverlaySide, align: OverlayAlign, content: Option<View>) -> View {
    let mut out = View::from_node(ViewNode::Overlay {
        spec: OverlaySpec {
            side,
            align,
            ..OverlaySpec::default()
        },
        anchor: Box::new(anchor.root),
        content: None,
    });
    out.adopt_child_warnings("overlay.anchor", None, anchor.warnings);
    if let Some(c) = content {
        out.adopt_child_warnings("overlay.content", None, c.warnings);
        if let ViewNode::Overlay { content: slot, .. } = &mut out.root {
            *slot = Some(Box::new(c.root));
        }
    }
    out
}

impl View {
    /// Set the pixel gap between the overlay and its anchor (negative values overlap, e.g. submenus).
    pub fn overlay_offset(mut self, px: impl Px) -> Self {
        let px = px.into_px();
        match &mut self.root {
            ViewNode::Overlay { spec, .. } => spec.offset = px,
            _ => self.warn(".overlay_offset(..)", "only applies to `overlay(..)`"),
        }
        self
    }

    /// Set the semantic kind (`Popover`, `Menu`, `Dialog`, `HoverCard`) and its default focus/flip policy.
    pub fn overlay_kind(mut self, kind: OverlayKind) -> Self {
        match &mut self.root {
            ViewNode::Overlay { spec, .. } => {
                spec.kind = kind;
                spec.trap_focus = kind.default_trap_focus();
                spec.flip_horizontal = kind.default_flip_horizontal();
            }
            _ => self.warn(".overlay_kind(..)", "only applies to `overlay(..)`"),
        }
        self
    }

    /// Control whether `Left`/`Right` placements flip to the opposite side when cramped.
    pub fn flip_horizontal(mut self, flip: bool) -> Self {
        match &mut self.root {
            ViewNode::Overlay { spec, .. } => spec.flip_horizontal = flip,
            _ => self.warn(".flip_horizontal(..)", "only applies to `overlay(..)`"),
        }
        self
    }

    /// Control whether opening this overlay moves focus inside and traps plain Tab navigation.
    pub fn trap_focus(mut self, trap: bool) -> Self {
        match &mut self.root {
            ViewNode::Overlay { spec, .. } => spec.trap_focus = trap,
            _ => self.warn(".trap_focus(..)", "only applies to `overlay(..)`"),
        }
        self
    }

    /// Anchor this overlay to the live caret box of the named `text_input(input_id, ..)` when focused.
    pub fn anchor_to_caret(mut self, input_id: impl Into<String>) -> Self {
        let id = input_id.into();
        match &mut self.root {
            ViewNode::Overlay { spec, .. } => spec.anchor_to_caret = Some(id),
            _ => self.warn(".anchor_to_caret(..)", "only applies to `overlay(..)`"),
        }
        self
    }

    /// Bind the typed message sent when this overlay is dismissed by Escape or a press outside.
    pub fn on_dismiss<M>(mut self, to: To<M>, value: M) -> Self
    where
        M: RequestKind + Codec,
        M::Reply: Codec,
    {
        match &mut self.root {
            ViewNode::Overlay { spec, .. } => {
                spec.on_dismiss = Some(ActionTarget::typed(M::NAME, to.key_bytes(), value.to_bytes()));
            }
            _ => self.warn(".on_dismiss(..)", "only applies to `overlay(..)`"),
        }
        self
    }

    /// Bind the message sent when the anchor is pressed with the secondary button. An overlay with it is a
    /// context menu: it stands where the press was.
    pub fn on_context<M>(mut self, to: To<M>, value: M) -> Self
    where
        M: RequestKind + Codec,
        M::Reply: Codec,
    {
        match &mut self.root {
            ViewNode::Overlay { spec, .. } => {
                let target = ActionTarget::typed(M::NAME, to.key_bytes(), value.to_bytes());
                spec.on_context = Some(Box::new(target));
            }
            _ => self.warn(".on_context(..)", "only applies to `overlay(..)`"),
        }
        self
    }

    /// Bind the message sent when the anchor is clicked with the middle button, as a tab is that is to go.
    pub fn on_middle<M>(mut self, to: To<M>, value: M) -> Self
    where
        M: RequestKind + Codec,
        M::Reply: Codec,
    {
        match &mut self.root {
            ViewNode::Overlay { spec, .. } => {
                let target = ActionTarget::typed(M::NAME, to.key_bytes(), value.to_bytes());
                spec.on_middle = Some(Box::new(target));
            }
            _ => self.warn(".on_middle(..)", "only applies to `overlay(..)`"),
        }
        self
    }

    /// Make this a sheet: the whole window behind it takes this colour and no input, and it stands in the
    /// middle of the window, wherever its anchor is; with [`OverlaySide::Top`] so far from its upper edge as
    /// `overlay_offset` says. A press beside it asks to dismiss it, or only what is
    /// open above it.
    pub fn backdrop(mut self, color: Color) -> Self {
        match &mut self.root {
            ViewNode::Overlay { spec, .. } => spec.backdrop = Some(color),
            _ => self.warn(".backdrop(..)", "only applies to `overlay(..)`"),
        }
        self
    }

    /// Set the overlay's accessibility role and name (also works directly on `overlay(..)`).
    pub fn overlay_a11y(mut self, role: impl Into<String>, name: impl Into<String>) -> Self {
        let role = role.into();
        let name = name.into();
        match &mut self.root {
            ViewNode::Overlay { spec, .. } => {
                spec.role = Some(role);
                spec.accessible_name = Some(name);
            }
            _ => self.warn(".overlay_a11y(..)", "only applies to `overlay(..)`"),
        }
        self
    }
}

// ========================================================================= Tooltip

impl View {
    /// Attach a host-only plain-text tooltip shown after `delay_ms` on hover or keyboard focus.
    pub fn tooltip(mut self, text: impl Into<String>, delay_ms: u32) -> Self {
        let prev = std::mem::take(&mut self.root);
        self.root = ViewNode::Tooltip {
            spec: TooltipSpec {
                delay_ms,
                ..TooltipSpec::default()
            },
            content: TooltipContent::Text(text.into()),
            child: Box::new(prev),
        };
        self
    }

    /// Attach a host-only rich-view tooltip shown after `delay_ms` (native views only).
    pub fn tooltip_view(mut self, content: View, delay_ms: u32) -> Self {
        let prev = std::mem::take(&mut self.root);
        self.adopt_child_warnings("tooltip.content", None, content.warnings);
        self.root = ViewNode::Tooltip {
            spec: TooltipSpec {
                delay_ms,
                ..TooltipSpec::default()
            },
            content: TooltipContent::View(Box::new(content.root)),
            child: Box::new(prev),
        };
        self
    }

    /// Configure the preferred side for a `.tooltip(..)` / `.tooltip_view(..)` wrapper.
    pub fn tooltip_side(mut self, side: OverlaySide) -> Self {
        match &mut self.root {
            ViewNode::Tooltip { spec, .. } => spec.side = side,
            _ => self.warn(".tooltip_side(..)", "only applies after `.tooltip(..)`"),
        }
        self
    }

    /// Configure the cross-axis alignment for a `.tooltip(..)` / `.tooltip_view(..)` wrapper.
    pub fn tooltip_align(mut self, align: OverlayAlign) -> Self {
        match &mut self.root {
            ViewNode::Tooltip { spec, .. } => spec.align = align,
            _ => self.warn(".tooltip_align(..)", "only applies after `.tooltip(..)`"),
        }
        self
    }

    /// Configure the pixel offset from the anchor for a `.tooltip(..)` / `.tooltip_view(..)` wrapper.
    pub fn tooltip_offset(mut self, px: impl Px) -> Self {
        let px = px.into_px();
        match &mut self.root {
            ViewNode::Tooltip { spec, .. } => spec.offset = px,
            _ => self.warn(".tooltip_offset(..)", "only applies after `.tooltip(..)`"),
        }
        self
    }
}

// ========================================================================= Drag

impl View {
    /// Attach a pointer-captured drag handler sending [`DragEvent`] directly to `to`.
    ///
    /// Moves coalesce to the newest per frame; pointer stays captured outside the window;
    /// focus loss, pointer cancel, Escape, or element removal always ends in `DragPhase::Cancel`.
    pub fn on_drag(mut self, to: To<DragEvent>, tag: impl Into<String>) -> Self {
        let prev = std::mem::take(&mut self.root);
        let id = extract_node_id(&prev);
        self.root = ViewNode::Drag {
            spec: DragSpec {
                id,
                tag: tag.into(),
                target: ActionTarget::typed(DragEvent::NAME, to.key_bytes(), Vec::new()),
                threshold_px: 0.0,
                cursor: None,
                role: None,
                accessible_name: None,
            },
            child: Box::new(prev),
        };
        self
    }

    /// Attach a pointer-captured drag handler routed to a message of the application. The component says
    /// with `Ui::on_drag` how a [`DragEvent`] becomes an `M`.
    pub fn on_drag_mapped<M>(mut self, to: To<M>, tag: impl Into<String>) -> Self
    where
        M: RequestKind + Codec + Send + 'static,
        M::Reply: Codec,
    {
        let prev = std::mem::take(&mut self.root);
        let id = extract_node_id(&prev);
        self.root = ViewNode::Drag {
            spec: DragSpec {
                id,
                tag: tag.into(),
                target: ActionTarget::typed(M::NAME, to.key_bytes(), Vec::new()),
                threshold_px: 0.0,
                cursor: None,
                role: None,
                accessible_name: None,
            },
            child: Box::new(prev),
        };
        self
    }

    /// Minimum pointer travel in logical pixels before a drag starts (default `0.0`).
    pub fn drag_threshold(mut self, px: impl Px) -> Self {
        let px = px.into_px().max(0.0);
        match &mut self.root {
            ViewNode::Drag { spec, .. } => spec.threshold_px = px,
            _ => self.warn(".drag_threshold(..)", "only applies after `.on_drag(..)`"),
        }
        self
    }

    /// Cursor shape displayed on hover and locked while dragging (e.g., `ColResize`, `RowResize`).
    pub fn drag_cursor(mut self, cursor: CursorShape) -> Self {
        match &mut self.root {
            ViewNode::Drag { spec, .. } => spec.cursor = Some(cursor),
            _ => self.warn(".drag_cursor(..)", "only applies after `.on_drag(..)`"),
        }
        self
    }

    /// Explicit accessibility role and name for a drag handle (e.g. `"separator"`, `"Resize sidebar"`).
    pub fn drag_a11y(mut self, role: impl Into<String>, name: impl Into<String>) -> Self {
        match &mut self.root {
            ViewNode::Drag { spec, .. } => {
                spec.role = Some(role.into());
                spec.accessible_name = Some(name.into());
            }
            _ => self.warn(".drag_a11y(..)", "only applies after `.on_drag(..)`"),
        }
        self
    }
}

// ========================================================================= Selecting text

impl View {
    /// Mark this text or container subtree as host-selectable for reading-order drag, double-click
    /// word, triple-click block selection, and `Ctrl/Cmd-C` clipboard copy (never wakes the app).
    pub fn selectable(mut self, enabled: bool) -> Self {
        let prev = std::mem::take(&mut self.root);
        self.root = ViewNode::Selectable {
            enabled,
            child: Box::new(prev),
        };
        self
    }
}

// ========================================================================= Links

/// Construct a standalone clickable text link (pointer cursor, underline on hover, ARIA `link`).
/// Chain `.on_link(to)` for native views; foreign views omit `.on_link` and go through the host's
/// address preview confirmation.
pub fn link(label: impl Into<String>, target: impl Into<String>) -> View {
    let t = Theme::dark();
    let label_str = label.into();
    let child = text(label_str.clone()).color(t.link);
    View {
        root: ViewNode::Links {
            id: None,
            links: vec![SpanLink {
                span_index: 0,
                target: target.into(),
                hover_style: LinkStyle {
                    color: Some(t.link_hover),
                    bg: None,
                    underline: true,
                },
                always_underline: false,
                accessible_name: Some(label_str),
            }],
            on_link: None,
            child: Box::new(child.root),
        },
        ..View::default()
    }
}

impl View {
    /// Annotate span `span_index` of a `RichText` (or `0` for `Text`) as a clickable link.
    pub fn link_span(mut self, span_index: usize, target: impl Into<String>, hover_style: LinkStyle) -> Self {
        let entry = SpanLink {
            span_index: span_index as u32,
            target: target.into(),
            hover_style,
            always_underline: false,
            accessible_name: None,
        };
        let mut count = 1;
        match &mut self.root {
            ViewNode::Links { links, .. } => {
                links.push(entry);
                count = links.len();
            }
            _ => {
                let prev = std::mem::take(&mut self.root);
                let id = extract_node_id(&prev);
                self.root = ViewNode::Links {
                    id,
                    links: vec![entry],
                    on_link: None,
                    child: Box::new(prev),
                };
            }
        }
        self.warn_over(".link_span(..)", count, HOST_MAX_SPANS, "links in one text");
        self
    }

    /// Always underline links in this wrapper even before hover (thickness scales with font size, at least 1px).
    pub fn link_always_underline(mut self, always: bool) -> Self {
        match &mut self.root {
            ViewNode::Links { links, .. } => {
                for l in links {
                    l.always_underline = always;
                }
            }
            _ => self.warn(
                ".link_always_underline(..)",
                "only applies to `link(..)` or `.link_span(..)`",
            ),
        }
        self
    }

    /// Route clicks on links in this element directly to `To<LinkClick>` (native views only).
    pub fn on_link(mut self, to: To<LinkClick>) -> Self {
        let target = ActionTarget::typed(LinkClick::NAME, to.key_bytes(), Vec::new());
        match &mut self.root {
            ViewNode::Links { on_link, .. } => *on_link = Some(target),
            _ => self.warn(".on_link(..)", "only applies to `link(..)` or `.link_span(..)`"),
        }
        self
    }

    /// Route clicks on links in this element to a message of the application. The component says with
    /// `Ui::on_link` how a [`LinkClick`] becomes an `M`.
    pub fn on_link_mapped<M>(mut self, to: To<M>) -> Self
    where
        M: RequestKind + Codec + Send + 'static,
        M::Reply: Codec,
    {
        let target = ActionTarget::typed(M::NAME, to.key_bytes(), Vec::new());
        match &mut self.root {
            ViewNode::Links { on_link, .. } => *on_link = Some(target),
            _ => self.warn(".on_link_mapped(..)", "only applies to `link(..)` or `.link_span(..)`"),
        }
        self
    }
}

// ========================================================================= Text field

fn with_text_field_config(root: &mut ViewNode, f: impl FnOnce(&mut TextFieldConfig)) {
    if let ViewNode::TextField { config, .. } = root {
        f(config);
        return;
    }
    let prev = std::mem::take(root);
    let mut config = TextFieldConfig::default();
    f(&mut config);
    *root = ViewNode::TextField {
        config,
        child: Box::new(prev),
    };
}

impl View {
    /// Auto-grow a multiline `text_input` between `min_h` and `max_h` logical pixels, then scroll
    /// vertically inside once content exceeds `max_h`.
    pub fn min_max_height(mut self, min_h: impl Px, max_h: impl Px) -> Self {
        let lo = min_h.into_px().max(0.0);
        let hi = max_h.into_px().max(lo);
        with_text_field_config(&mut self.root, |cfg| {
            cfg.min_height = Some(lo);
            cfg.max_height = Some(hi);
        });
        self
    }

    /// Configure whether plain `Enter`, `Ctrl/Cmd+Enter`, or neither submits this text field.
    pub fn submit_key(mut self, key: SubmitKey) -> Self {
        with_text_field_config(&mut self.root, |cfg| {
            cfg.submit_key = key;
        });
        self
    }

    /// Mark a text field read-only (focusable, navigable, selectable, copyable; edits/paste blocked).
    pub fn read_only(mut self, read_only: bool) -> Self {
        with_text_field_config(&mut self.root, |cfg| {
            cfg.read_only = read_only;
        });
        self
    }

    /// Escape does not take the keyboard out of this field.
    #[must_use]
    pub fn escape_stays(mut self) -> Self {
        with_text_field_config(&mut self.root, |cfg| cfg.escape_stays = true);
        self
    }

    /// Escape empties this field, in the order of what was typed, instead of taking the keyboard from it.
    pub fn escape_clears(mut self) -> Self {
        with_text_field_config(&mut self.root, |cfg| {
            cfg.escape_clears = true;
        });
        self
    }

    /// A press beside the text, but inside the view with this id, gives this field the keyboard, as a press on a
    /// label does.
    pub fn frame(mut self, id: impl Into<String>) -> Self {
        let id = id.into();
        with_text_field_config(&mut self.root, |cfg| {
            cfg.frame = Some(id);
        });
        self
    }

    /// Receive pasted images directly as [`PastedImage`] messages when this field is focused.
    pub fn on_paste_image(mut self, to: To<PastedImage>) -> Self {
        let target = ActionTarget::typed(PastedImage::NAME, to.key_bytes(), Vec::new());
        with_text_field_config(&mut self.root, |cfg| {
            cfg.on_paste_image = Some(target);
        });
        self
    }

    /// The key that submits empties the field at once, so that what is typed next stands alone. The app counts the submits that
    /// it has dealt with, whether it took the text or not, and shows with this picture how many: until then what it shows is
    /// from before. A text that it did not take comes back with the count.
    pub fn clears_on_submit(mut self, taken: u64) -> Self {
        with_text_field_config(&mut self.root, |cfg| cfg.submits_taken = Some(taken));
        self
    }

    /// The field stands over a list: the arrows up and down go to `to` and through that, and not through the text.
    pub fn on_list_key(mut self, to: To<crate::proto::KeyPress>) -> Self {
        let target = ActionTarget::typed(crate::proto::KeyPress::NAME, to.key_bytes(), Vec::new());
        with_text_field_config(&mut self.root, |cfg| cfg.on_list_key = Some(target));
        self
    }

    /// The list under the field has tabs: Tab, with Shift or without, and Backspace when the field is empty go to where
    /// `.on_list_key(..)` sends the arrows, and so does Escape, which may lead out of a list within the list. In a dialog too,
    /// where Tab else goes round and Escape closes it.
    pub fn list_has_tabs(mut self) -> Self {
        with_text_field_config(&mut self.root, |cfg| cfg.list_has_tabs = true);
        self
    }

    /// Receive pasted images as a message of the application. The component says with
    /// `Ui::on_paste_image` how a [`PastedImage`] becomes an `M`.
    pub fn on_paste_image_mapped<M>(mut self, to: To<M>) -> Self
    where
        M: RequestKind + Codec + Send + 'static,
        M::Reply: Codec,
    {
        let target = ActionTarget::typed(M::NAME, to.key_bytes(), Vec::new());
        with_text_field_config(&mut self.root, |cfg| {
            cfg.on_paste_image = Some(target);
        });
        self
    }

    /// Explicit accessibility role and label for a text field (defaults to `"textbox"`).
    pub fn text_field_a11y(mut self, role: impl Into<String>, name: impl Into<String>) -> Self {
        let r = role.into();
        let n = name.into();
        with_text_field_config(&mut self.root, |cfg| {
            cfg.role = Some(r);
            cfg.accessible_name = Some(n);
        });
        self
    }
}

// ========================================================================= Motion

fn with_motion_spec(root: &mut ViewNode, f: impl FnOnce(&mut MotionSpec)) {
    if let ViewNode::Motion { spec, .. } = root {
        f(spec);
        return;
    }
    let prev = std::mem::take(root);
    let id = extract_node_id(&prev);
    let mut spec = MotionSpec {
        id,
        ..MotionSpec::default()
    };
    f(&mut spec);
    *root = ViewNode::Motion {
        spec,
        child: Box::new(prev),
    };
}

impl View {
    /// Interpolate changes to `property` over `duration_ms` using `curve` on the host clock
    /// (native views only; disabled when `reduce_motion` is enabled).
    pub fn transition(mut self, property: TransitionProperty, duration_ms: u32, curve: EasingCurve) -> Self {
        let mut count = 0;
        with_motion_spec(&mut self.root, |spec| {
            spec.transitions.push(TransitionSpec::new(property, duration_ms, curve));
            count = spec.transitions.len();
        });
        self.warn_over(
            ".transition(..)",
            count,
            HOST_MAX_TRANSITIONS,
            "transitions on one element",
        );
        self
    }

    /// Attach a repeating host-clock animation loop (stepped or cyclic; disabled under `reduce_motion`).
    pub fn animate(mut self, anim_loop: MotionLoop) -> Self {
        with_motion_spec(&mut self.root, |spec| {
            spec.anim_loop = Some(anim_loop);
        });
        self
    }

    /// Explicit accessibility role and name for an animated status indicator.
    pub fn motion_a11y(mut self, role: impl Into<String>, name: impl Into<String>) -> Self {
        let r = role.into();
        let n = name.into();
        with_motion_spec(&mut self.root, |spec| {
            spec.role = Some(r);
            spec.accessible_name = Some(n);
        });
        self
    }
}
