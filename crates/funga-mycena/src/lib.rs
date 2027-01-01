#![cfg_attr(feature = "window", doc = include_str!("first_page.md"))]
#![cfg_attr(
    not(feature = "window"),
    doc = "The part of Mycena, a UI library on Stroma, that these features select. To begin with, turn on `window`: \
           its documentation starts with `window(..)`, `Component`, `Ui` and `testing::App`. Without it there are \
           the views and, with `host`, what keeps them alive."
)]

#[cfg(feature = "window")]
pub mod app;
#[cfg(feature = "window")]
pub mod clipboard;
pub mod color;
#[cfg(feature = "host")]
pub mod component;
mod emoji;
#[cfg(feature = "fonts")]
mod face;
#[cfg(feature = "internals")]
pub mod field;
#[cfg(not(feature = "internals"))]
mod field;
pub mod font;
#[cfg(feature = "host")]
pub mod host;
#[cfg(feature = "painter")]
mod ink;
#[cfg(feature = "host")]
pub mod input_queue;
pub mod layout;
pub mod motion;
pub mod overlay;
#[cfg(feature = "host")]
pub mod pictures;
pub mod proto;
#[cfg(feature = "painter")]
pub mod raster;
#[cfg(all(feature = "painter", feature = "internals"))]
pub mod raster_effects;
#[cfg(all(feature = "painter", not(feature = "internals")))]
mod raster_effects;
pub mod selection;
#[cfg(feature = "painter")]
mod svg_path;
#[cfg(feature = "window")]
pub mod system_fonts;
#[cfg(all(feature = "host", not(target_arch = "wasm32")))]
pub mod testing;
pub mod theme;
#[cfg(all(feature = "painter", feature = "internals"))]
pub mod verify;
pub mod view;
#[cfg(feature = "window")]
pub mod window;

#[cfg(feature = "window")]
pub use app::{WindowBuilder, window};
pub use color::{Color, ColorParseError};
#[cfg(feature = "host")]
pub use component::{ChildHandle, ChildSlot, Component, Mounted, Ui, UiKey};
#[cfg(feature = "fonts")]
pub use font::FontMeasurer;
pub use font::{
    FaceMeta, FixedFallbackMeasurer, FontBundle, FontBytes, FontError, FontFaceSpec, FontList, FontMetrics, LOCAL,
    LetterPlacing, OtherFonts, TextMeasurer, TextStyle, WrapOptions, css_line_box_baseline, resolve_face_meta,
    truncate_ellipsis, wrap_text, wrap_text_styled,
};
#[cfg(feature = "host")]
pub use host::{
    ActionRegistry, ActionRegistryHandle, ChosenText, CopyText, DEFAULT_ROOT_KEY, DispatchOutcome, DisplayListCallback,
    FocusCmd, FragmentOutbox, MAX_PASTE_BYTES, MAX_SET_VIEWS_BATCH, MOD_ALT, MOD_CTRL, MOD_META, MOD_SHIFT,
    MycenaConfig, MycenaFace, MycenaHost, MycenaPlugin, RemoveView, SET_VIEWS_QUEUE, ScrollCmd, ScrollCmdKind, SetView,
    SetViews, SizeStep, TakeKeys, TextStyles, WindowCmd, bind_fragment_view,
};
#[cfg(feature = "host")]
pub use input_queue::InputInbox;
pub use layout::{
    LayoutExtras, LayoutInput, LayoutOutput, ScrollBoxLayoutInfo, TextInputCaret, TextRun, VirtualListLayoutInfo,
    layout, layout_with_extras,
};
#[cfg(not(target_arch = "wasm32"))]
pub use motion::SystemClock;
pub use motion::{EasingCurve, HostClock, ManualClock, StromaClock, TransitionProperty};
pub use overlay::{
    OVERLAY_EDGE_PADDING_PX, OverlayAlign, OverlayKind, OverlayPlacement, OverlayPlacementInput, OverlaySide,
    fit_surface_width, next_menu_item_index, place_in_the_middle, place_overlay,
};
pub use proto::{
    ActionId, ActionTarget, Align, Border, BorderSides, BorderStyle, BoundedDecodeError, BoundedDecodeResult,
    BoundedList, BoundedText, BoxShadow, ColorScheme, ContainerStyle, CursorShape, DecodeStats, DisplayList, DragEvent,
    DragPhase, DragSpec, DrawCmd, EdgeFade, Edges, FocusState, FocusedInputRect, FontFamily, FontWeight, GradientStop,
    HitBox, INPUT_EVENT_QUEUE, IconPath, IconShape, IconSource, ImageFit, InputEvent, InputEventKind, Insets, Justify,
    KeyPress, LinearGradient, LinkClick, LinkStyle, MAX_GRADIENT_STOPS, MAX_PASTE_IMAGE_BYTES, MotionLoop, MotionSpec,
    MycenaFacts, Outline, OverlaySpec, OwnerFacts, PASTED_IMAGE_QUEUE, PastedImage, PluginUiAction, Radius, Rect,
    ScrollAxis, ScrollMetrics, ScrollState, SemanticBox, SignedEdges, SizeClassThreshold, SpanLink, StateRule,
    StateWrapStyle, StyleOverride, StyleState, SubmitKey, TextEditCmd, TextFieldConfig, TextGradient, TextOverflow,
    TextSpan, TextSubmit, TooltipContent, TooltipSpec, TransitionSpec, UNTRUSTED_MAX_ANIMATION_LOOPS,
    UNTRUSTED_MAX_COPY_CHARS, UNTRUSTED_MIN_ANIMATION_PERIOD_MS, UntrustedViewPayload, View, ViewBounds, ViewNode,
    ViewWarning, ViewportClass, WhiteSpace, WindowSize, decode_view_bounded, is_safe_foreign_link_target,
    resolve_size_class, view_node_depth,
};
#[cfg(feature = "painter")]
pub use raster::{CpuRasterizer, MAX_RASTER_DIM, RasterError, RasterImage, encode_png, write_png};
pub use selection::{CopyResult, MAX_SELECTION_COPY_BYTES, SelectionPoint, TextSelection};
#[cfg(feature = "window")]
pub use system_fonts::load_system_fonts;
pub use theme::{EmbeddedSlotChrome, ForeignLinkStrings, Theme, ViewportBreakpoints};
#[cfg(all(feature = "painter", feature = "internals"))]
pub use verify::{
    AdversarialReport, MissingGlyph, RectOrId, assert_all_inside_viewport, assert_no_missing_glyphs,
    assert_solid_fill_rgb, assert_text_ink_present, canonical_display_list_json, diff_display_lists, hit_center_exact,
    region_non_bg_coverage, run_adversarial_raster_suite, run_adversarial_suite, visible_by_id, visible_ids_in_order,
};
pub use view::{
    Px, badge, button, card, child, code_span, column, divider, dot, empty, icon, icon_named, image, link, overlay,
    panel, plugin_slot, progress_bar, rich_text, row, running_dot, scroll, spacer, spacer_px, span, stack, text,
    text_input, vdivider, virtual_list,
};
#[cfg(feature = "window")]
pub use window::{FrameBridge, MycenaWindowEvent, OwnFrame, WindowConfig, WindowError, run_window_loop};
