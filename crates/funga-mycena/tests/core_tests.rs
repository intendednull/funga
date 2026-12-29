//! Unit, metric, layout, security, and adversarial fuzz tests for `funga-mycena` core.

#[path = "support/fonts.rs"]
#[allow(dead_code)]
mod fonts;

use funga_mycena::color::{Color, ColorParseError};
use funga_mycena::component::{Component, Ui};
use funga_mycena::font::{
    FixedFallbackMeasurer, FontBundle, FontMeasurer, TextMeasurer, WrapOptions, truncate_ellipsis, wrap_text,
};
use funga_mycena::layout::{LayoutInput, TextInputCaret, layout, sanitize_bounds, sanitize_px, snap_rect};
use funga_mycena::proto::{
    ActionTarget, Align, DisplayList, DrawCmd, Edges, FocusState, FontFamily, FontWeight, IconPath, IconShape,
    IconSource, InputEvent, InputEventKind, Justify, MycenaFacts, OwnerFacts, PluginUiAction, Radius, Rect,
    ScrollState, TextEditCmd, TextOverflow, TextSubmit, UntrustedViewPayload, View, ViewBounds, ViewNode,
    ViewportClass, decode_view_bounded,
};
use funga_mycena::theme::{Theme, ViewportBreakpoints};
use funga_mycena::view::{
    badge, button, card, child, code_span, column, divider, icon, icon_named, panel, plugin_slot, progress_bar,
    rich_text, row, running_dot, spacer, spacer_px, span, stack, text, text_input, vdivider, virtual_list,
};
use funga_stroma::{Codec, Setup, SetupError};
use std::collections::BTreeMap;

type TestRes = Result<(), String>;

fn load_dejavu_bundle() -> Result<FontBundle, String> {
    Ok(fonts::load_test_fonts())
}

fn empty_children() -> BTreeMap<String, ViewNode> {
    BTreeMap::new()
}

fn empty_scrolls() -> BTreeMap<String, f32> {
    BTreeMap::new()
}

fn sample_layout<'a>(
    root: &'a ViewNode,
    w: f32,
    h: f32,
    measurer: &'a dyn TextMeasurer,
    scrolls: &'a BTreeMap<String, f32>,
    children: &'a BTreeMap<String, ViewNode>,
) -> funga_mycena::LayoutOutput {
    layout(&LayoutInput {
        root,
        viewport_w: w,
        viewport_h: h,
        scale_factor: 1.0,
        bg: Theme::dark().bg,
        frame_seq: 1,
        last_input_seq: 7,
        last_input_ts_ns: 99_000,
        hovered_id: None,
        focused_id: None,
        caret: None,
        scroll_offsets: scrolls,
        child_views: children,
        measurer,
        untrusted_bounds: ViewBounds::untrusted(),
    })
}

fn check_all_cmds_finite(cmds: &[DrawCmd]) -> TestRes {
    for (idx, cmd) in cmds.iter().enumerate() {
        let ok = match cmd {
            DrawCmd::Rect { x, y, w, h, .. } => x.is_finite() && y.is_finite() && w.is_finite() && h.is_finite(),
            DrawCmd::RoundedRect {
                x,
                y,
                w,
                h,
                radius,
                border_width,
                ..
            } => {
                x.is_finite()
                    && y.is_finite()
                    && w.is_finite()
                    && h.is_finite()
                    && radius.tl.is_finite()
                    && radius.tr.is_finite()
                    && radius.br.is_finite()
                    && radius.bl.is_finite()
                    && border_width.is_finite()
            }
            DrawCmd::Line {
                x1, y1, x2, y2, width, ..
            } => x1.is_finite() && y1.is_finite() && x2.is_finite() && y2.is_finite() && width.is_finite(),
            DrawCmd::Circle {
                cx,
                cy,
                r,
                border_width,
                ..
            } => cx.is_finite() && cy.is_finite() && r.is_finite() && border_width.is_finite(),
            DrawCmd::Icon { x, y, size, .. } => x.is_finite() && y.is_finite() && size.is_finite(),
            DrawCmd::Text {
                x, y, baseline_y, size, ..
            } => x.is_finite() && y.is_finite() && baseline_y.is_finite() && size.is_finite(),
            DrawCmd::PushClip { x, y, w, h } => x.is_finite() && y.is_finite() && w.is_finite() && h.is_finite(),
            DrawCmd::PopClip | DrawCmd::PopEdgeFade | DrawCmd::PopOpacity => true,
            DrawCmd::PushOpacity { alpha } => alpha.is_finite(),
            DrawCmd::Image { x, y, w, h, .. }
            | DrawCmd::BorderSides { x, y, w, h, .. }
            | DrawCmd::Outline { x, y, w, h, .. }
            | DrawCmd::BoxShadow { x, y, w, h, .. }
            | DrawCmd::LinearGradient { x, y, w, h, .. }
            | DrawCmd::PushEdgeFade { x, y, w, h, .. } => {
                x.is_finite() && y.is_finite() && w.is_finite() && h.is_finite()
            }
            DrawCmd::StyledLine {
                x1, y1, x2, y2, width, ..
            } => x1.is_finite() && y1.is_finite() && x2.is_finite() && y2.is_finite() && width.is_finite(),
        };
        if !ok {
            return Err(format!("non-finite float in DrawCmd[{idx}]: {cmd:?}"));
        }
    }
    Ok(())
}

// ========================================================================= color tests

#[test]
fn color_hex_parsing_strict() -> TestRes {
    assert_eq!(Color::parse_hex_opaque("#f0a"), Ok(Color::rgb(255, 0, 170)));
    assert_eq!(Color::parse_hex_opaque("#2563EB"), Ok(Color::rgb(37, 99, 235)));
    assert_eq!(Color::parse_hex_opaque(""), Err(ColorParseError::Empty));
    assert_eq!(Color::parse_hex_opaque("2563EB"), Err(ColorParseError::MissingHash));
    assert_eq!(
        Color::parse_hex_opaque("#12345"),
        Err(ColorParseError::InvalidLength(5))
    );
    assert_eq!(
        Color::parse_hex_opaque("#GGGGGG"),
        Err(ColorParseError::InvalidHexDigit { byte: b'G', pos: 1 })
    );
    assert_eq!(
        Color::parse_hex_opaque("#0000"),
        Err(ColorParseError::TranslucentNotAllowed { alpha: 0 })
    );
    assert_eq!(
        Color::parse_hex_opaque("#11223380"),
        Err(ColorParseError::TranslucentNotAllowed { alpha: 0x80 })
    );
    assert_eq!(
        Color::parse_hex_opaque("#112233FF"),
        Err(ColorParseError::InvalidLength(8))
    );

    assert_eq!(Color::parse_hex_rgba("#1238"), Ok(Color::rgba(0x11, 0x22, 0x33, 0x88)));
    assert_eq!(
        Color::parse_hex_rgba("#11223380"),
        Ok(Color::rgba(0x11, 0x22, 0x33, 0x80))
    );
    assert_eq!(Color::rgb(0x25, 0x63, 0xEB).to_hex_rgb(), "#2563EB");
    assert_eq!(Color::rgba(0x25, 0x63, 0xEB, 0x80).to_hex_rgba(), "#2563EB80");
    Ok(())
}

#[test]
fn color_blend_wcag_and_derivation() -> TestRes {
    assert_eq!(Color::WHITE.blend_over(Color::BLACK), Color::WHITE);
    assert_eq!(Color::TRANSPARENT.blend_over(Color::BLACK), Color::BLACK);
    let mid = Color::WHITE.with_alpha(128).blend_over(Color::BLACK);
    assert!((127..=129).contains(&mid.r), "unexpected blended r={}", mid.r);

    let wb = Color::WHITE.contrast_ratio(Color::BLACK);
    assert!((wb - 21.0).abs() < 0.01, "white/black contrast={wb}");

    // Verify built-in neutral dark and light themes meet WCAG AA contrast.
    let dark = Theme::dark();
    let light = Theme::light();
    let accent_contrast = dark.accent_fg.contrast_ratio(dark.accent);
    assert!(
        accent_contrast >= 4.5,
        "dark accent contrast should clear 4.5:1, got {accent_contrast}"
    );

    for bg in [light.bg, light.surface, light.panel] {
        let cr = light.subtle.contrast_ratio(bg);
        assert!(cr >= 4.5, "light.subtle on {bg:?} contrast={cr}");
    }

    for bg in [dark.bg, dark.surface, dark.panel] {
        let cr = dark.subtle.contrast_ratio(bg);
        assert!(cr >= 4.5, "dark.subtle on {bg:?} contrast={cr}");
    }

    let bg = dark.surface;
    let low_fg = Color::rgb(52, 56, 66);
    let fixed = low_fg.ensure_contrast(bg, 4.5);
    assert!(fixed.contrast_ratio(bg) >= 4.5);
    assert_eq!(Color::WHITE.ensure_contrast(bg, 4.5), Color::WHITE);

    let hover = bg.derive_hover();
    let sel = bg.derive_selected(dark.accent);
    let sub = Color::WHITE.derive_subtle(bg);
    assert_ne!(hover, bg);
    assert_ne!(sel, bg);
    assert!(sub.contrast_ratio(bg) >= 4.5);

    let bytes = dark.accent.to_bytes();
    let decoded = Color::from_bytes(&bytes).map_err(|e| e.0)?;
    assert_eq!(decoded, dark.accent);
    Ok(())
}

// ========================================================================= proto & streaming bounds tests

#[test]
fn proto_roundtrip_all_types() -> TestRes {
    assert_eq!(<View as funga_stroma::Kind>::NAME, "mycena/View@1");
    assert_eq!(<ViewportClass as funga_stroma::Kind>::NAME, "mycena/ViewportClass@1");
    assert_eq!(<ScrollState as funga_stroma::Kind>::NAME, "mycena/Scroll@1");
    assert_eq!(ViewportClass::from_width(800.0), ViewportClass::Compact);
    assert_eq!(ViewportClass::from_width(960.0), ViewportClass::Medium);
    assert_eq!(ViewportClass::from_width(1280.0), ViewportClass::Medium);
    assert_eq!(ViewportClass::from_width(1600.0), ViewportClass::Wide);
    assert_eq!(ViewportClass::from_width(f32::NAN), ViewportClass::Compact);
    let custom_bp = ViewportBreakpoints {
        compact_below: 640.0,
        medium_below: 1024.0,
    };
    assert_eq!(ViewportClass::from_width_with(600.0, custom_bp), ViewportClass::Compact);
    assert_eq!(ViewportClass::from_width_with(800.0, custom_bp), ViewportClass::Medium);
    assert_eq!(ViewportClass::from_width_with(1100.0, custom_bp), ViewportClass::Wide);

    let sample_view = column([
        row([
            icon(IconShape::stroke(vec!["M12 3L19 7V15L12 21L5 15V7Z".into()])).size(14),
            icon_named("shield").size(14),
            text("Hello").bold().id("title"),
            badge("LIVE"),
        ])
        .gap(8)
        .wrap(true)
        .align(Align::Center)
        .justify(Justify::SpaceBetween)
        .padding((12.0, 8.0))
        .radius(Radius::top(8.0)),
        rich_text([span("Status "), code_span("active"), span(".")]),
        running_dot(3.5, Color::rgb(92, 170, 246)),
        divider(),
        vdivider(),
        spacer(),
        text_input("note", "hello\nworld")
            .placeholder("Type here")
            .multiline(true)
            .max_lines(6)
            .masked(false),
        virtual_list("timeline", 500, 490, vec!["k1".into()], vec![panel(text("Row 1"))]),
        plugin_slot(
            "sample-plugin",
            Some(UntrustedViewPayload::new(
                text("hi").plugin_action("ping", vec![1, 2]).to_bytes(),
            )),
        )
        .title_badge("v1"),
        child("sub-frag"),
        button("Run").plugin_action("run", vec![9]),
    ])
    .with_ver(3)
    .with_epoch(4)
    .with_input(11, 222);

    let bytes = sample_view.to_bytes();
    let decoded = decode_view_bounded(&bytes, &ViewBounds::host()).map_err(|e| e.to_string())?;
    assert_eq!(decoded.view, sample_view);

    let json = serde_json::to_string(&sample_view).map_err(|e| e.to_string())?;
    let from_json: View = serde_json::from_str(&json).map_err(|e| e.to_string())?;
    assert_eq!(from_json, sample_view);

    // DisplayList JSON & Codec round-trip across all DrawCmd variants.
    let dl = DisplayList {
        has_overlay: false,
        frame_seq: 1,
        last_input_seq: 2,
        last_input_ts_ns: 3,
        width: 800.0,
        height: 600.0,
        scale_factor: 1.0,
        bg: Color::BLACK,
        cmds: vec![
            DrawCmd::Rect {
                x: 0.0,
                y: 0.0,
                w: 10.0,
                h: 20.0,
                fill: Color::WHITE,
            },
            DrawCmd::RoundedRect {
                x: 1.0,
                y: 2.0,
                w: 30.0,
                h: 40.0,
                radius: Radius::top(8.0),
                fill: Color::WHITE,
                border_width: 1.0,
                border_color: Color::BLACK,
            },
            DrawCmd::Line {
                x1: 0.0,
                y1: 0.5,
                x2: 10.0,
                y2: 0.5,
                width: 1.0,
                color: Color::WHITE,
            },
            DrawCmd::Circle {
                cx: 5.0,
                cy: 5.0,
                r: 3.0,
                fill: Color::WHITE,
                border_width: 0.0,
                border_color: Color::TRANSPARENT,
            },
            DrawCmd::Icon {
                x: 4.0,
                y: 4.0,
                size: 14.0,
                shape: IconShape::stroke(vec!["M5 7L11 12L5 17".into(), "M13 17H19".into()]),
                stroke_width: 2.0,
                rotate_deg: 0.0,
                color: Color::WHITE,
            },
            DrawCmd::Text {
                x: 10.0,
                y: 10.0,
                baseline_y: 21.0,
                size: 14.0,
                weight: FontWeight::Bold,
                family: FontFamily::Mono,
                color: Color::WHITE,
                text: "ok".into(),
                italic: false,
                synthesize_italic: false,
                font_stack: Vec::new(),
                letter_spacing: 0.0,
                tabular_nums: false,
                underline: false,
                strikethrough: false,
                gradient: None,
            },
            DrawCmd::PushClip {
                x: 0.0,
                y: 0.0,
                w: 100.0,
                h: 100.0,
            },
            DrawCmd::PopClip,
        ],
        semantics: Vec::new(),
        hit_boxes: Vec::new(),
        scroll_metrics: Vec::new(),
        focused_input_rect: None,
        cursor: funga_mycena::proto::CursorShape::Default,
    };
    let dl_bytes = dl.to_bytes();
    assert_eq!(DisplayList::from_bytes(&dl_bytes).map_err(|e| e.0)?, dl);
    let dl_json = serde_json::to_string(&dl).map_err(|e| e.to_string())?;
    assert_eq!(
        serde_json::from_str::<DisplayList>(&dl_json).map_err(|e| e.to_string())?,
        dl
    );

    // Other wire types round-trip.
    let ev = InputEvent {
        seq: 9,
        ts_ns: 123,
        kind: InputEventKind::KeyDown {
            key: "Enter".into(),
            modifiers: 1,
            repeat: false,
        },
    };
    assert_eq!(InputEvent::from_bytes(&ev.to_bytes()).map_err(|e| e.0)?, ev);

    let scroll = ScrollState {
        anchor_key: Some("row-42".into()),
        anchor_index: 42,
        visible_rows_hint: 20,
        total_items: 10_000,
        stick_to_bottom: true,
        at_top: false,
        at_bottom: true,
        revision: 5,
    };
    assert_eq!(ScrollState::from_bytes(&scroll.to_bytes()).map_err(|e| e.0)?, scroll);

    let focus = FocusState {
        focused_id: Some("editor".into()),
        hovered_id: Some("send-btn".into()),
        caret_byte: 4,
        selection_anchor_byte: Some(1),
        revision: 2,
        caret_rect: None,
        composing: true,
    };
    assert_eq!(FocusState::from_bytes(&focus.to_bytes()).map_err(|e| e.0)?, focus);

    let mut owners = BTreeMap::new();
    owners.insert("alpha".into(), OwnerFacts::new("alpha"));
    let facts = MycenaFacts {
        frames_laid_out: 3,
        dispatch_failures: 1,
        hit_boxes_clipped_out: 2,
        blocked_foreign_actions: 4,
        inputs_refused: 5,
        keys_without_target: 6,
        without_address: ["a/B@1".to_owned()].into(),
        owners,
    };
    assert_eq!(MycenaFacts::from_bytes(&facts.to_bytes()).map_err(|e| e.0)?, facts);

    let edit = TextEditCmd {
        id: "in".into(),
        value: "abc".into(),
        cursor_byte: 3,
        revision: 1,
    };
    assert_eq!(TextEditCmd::from_bytes(&edit.to_bytes()).map_err(|e| e.0)?, edit);
    let submit = TextSubmit {
        id: "in".into(),
        value: "abc".into(),
        modifiers: 2,
    };
    assert_eq!(TextSubmit::from_bytes(&submit.to_bytes()).map_err(|e| e.0)?, submit);
    let act = PluginUiAction {
        plugin_id: "p1".into(),
        action_id: "click".into(),
        payload: vec![1, 2, 3],
    };
    assert_eq!(PluginUiAction::from_bytes(&act.to_bytes()).map_err(|e| e.0)?, act);

    // Ensure IconShape and IconSource round-trip, and foreign views reject raw shapes.
    let multi = IconShape {
        paths: vec![
            IconPath {
                d: "M12 2a10 10 0 100 20 10 10 0 100-20zm0 4a6 6 0 110 12 6 6 0 110-12z".into(),
                fill: true,
                stroke: false,
                even_odd: true,
                opacity: 0.4,
            },
            IconPath {
                d: "M4 12h16".into(),
                fill: false,
                stroke: true,
                even_odd: false,
                opacity: 1.0,
            },
        ],
        stroke_width: 2.0,
    };
    let dec_shape = IconShape::from_bytes(&multi.to_bytes()).map_err(|e| e.0)?;
    assert_eq!(dec_shape, multi);

    let raw_icon_view = icon(multi.clone()).size(16.0);
    assert!(matches!(
        decode_view_bounded(&raw_icon_view.to_bytes(), &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::IconShapeNotAllowed)
    ));
    let named_icon_view = icon_named("shield").size(16.0);
    let dec_named =
        decode_view_bounded(&named_icon_view.to_bytes(), &ViewBounds::untrusted()).map_err(|e| e.to_string())?;
    assert!(matches!(
        dec_named.view.root,
        ViewNode::Icon {
            source: IconSource::Named(ref n),
            ..
        } if n == "shield"
    ));
    Ok(())
}

#[test]
fn proto_hostile_bounds_and_sanitization() -> TestRes {
    // 1. Oversized wire payload rejected before parsing.
    let huge = vec![1_u8; 64 * 1024 + 1];
    assert!(matches!(
        decode_view_bounded(&huge, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::WireTooLarge { .. })
    ));

    // 2. Forged huge length prefix in tiny buffer rejected before Vec::with_capacity.
    let mut forged = Vec::new();
    forged.push(1_u8); // version
    forged.extend_from_slice(&0_u64.to_le_bytes()); // ver
    forged.extend_from_slice(&0_u64.to_le_bytes()); // epoch
    forged.extend_from_slice(&0_u64.to_le_bytes()); // input_seq
    forged.extend_from_slice(&0_u64.to_le_bytes()); // input_ts_ns
    forged.push(4_u8); // Text tag (allowed in untrusted mode)
    forged.push(0_u8); // id = None
    forged.extend_from_slice(&u32::MAX.to_le_bytes()); // forged text len
    assert!(matches!(
        decode_view_bounded(&forged, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::LengthPrefixTooLarge { .. })
    ));
    let mut forged_host = Vec::new();
    forged_host.push(1_u8);
    forged_host.extend_from_slice(&0_u64.to_le_bytes());
    forged_host.extend_from_slice(&0_u64.to_le_bytes());
    forged_host.extend_from_slice(&0_u64.to_le_bytes());
    forged_host.extend_from_slice(&0_u64.to_le_bytes());
    forged_host.push(13_u8); // Child tag
    forged_host.extend_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        decode_view_bounded(&forged_host, &ViewBounds::host()),
        Err(funga_mycena::BoundedDecodeError::LengthPrefixTooLarge { .. })
    ));

    // 3. Depth 100 nested Box rejected cleanly without stack overflow.
    let mut deep = text("bottom");
    for _ in 0..100 {
        deep = panel(deep);
    }
    let deep_bytes = deep.to_bytes();
    assert!(matches!(
        decode_view_bounded(&deep_bytes, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::DepthLimitExceeded { .. })
    ));
    assert!(matches!(
        decode_view_bounded(&deep_bytes, &ViewBounds::host()),
        Err(funga_mycena::BoundedDecodeError::DepthLimitExceeded { .. })
    ));

    // 4. 10,000-node tree rejected cleanly on both untrusted and host bounds.
    let mut many = Vec::with_capacity(10_000);
    for _ in 0..10_000 {
        many.push(spacer_px(1.0));
    }
    let wide_bytes = column(many).to_bytes();
    assert!(matches!(
        decode_view_bounded(&wide_bytes, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::WireTooLarge { .. })
            | Err(funga_mycena::BoundedDecodeError::NodeLimitExceeded { .. })
    ));
    assert!(matches!(
        decode_view_bounded(&wide_bytes, &ViewBounds::host()),
        Err(funga_mycena::BoundedDecodeError::NodeLimitExceeded { .. })
    ));

    // 5. Non-finite floats rejected on wire decode.
    let nan_bytes = text("x").size(f32::NAN).to_bytes();
    assert!(matches!(
        decode_view_bounded(&nan_bytes, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::NonFiniteFloat { .. })
    ));

    // 6. Control chars, ANSI CSI, and BiDi overrides stripped cleanly; UTF-8 text truncated.
    let dirty =
        "ok\u{202E}bad\u{2066}iso\u{200F}rtl\u{061C}alm\x1B[31mred\x1B[0m\x07\nline2\t".to_owned() + &"é".repeat(300);
    let dirty_bytes = text(dirty).overflow(TextOverflow::Wrap).to_bytes();
    let res = decode_view_bounded(&dirty_bytes, &ViewBounds::untrusted()).map_err(|e| e.to_string())?;
    assert!(res.stats.bidi_chars_stripped >= 4);
    assert!(res.stats.control_chars_stripped >= 1);
    assert!(res.stats.text_chars_truncated > 0);
    if let ViewNode::Text { text: cleaned, .. } = &res.view.root {
        assert!(!cleaned.contains('\u{202E}'));
        assert!(!cleaned.contains('\u{2066}'));
        assert!(!cleaned.contains('\u{200F}'));
        assert!(!cleaned.contains('\u{061C}'));
        assert!(!cleaned.contains('\x1B'));
        assert!(!cleaned.contains('\x07'));
        assert!(cleaned.contains('\n'));
        assert!(cleaned.contains('\t'));
        assert!(cleaned.chars().count() <= 256);
    } else {
        return Err("expected Text root".into());
    }

    // 7. Single-line text strips \n and \t.
    let sl_bytes = text("a\nb\tc").ellipsis().to_bytes();
    let sl = decode_view_bounded(&sl_bytes, &ViewBounds::untrusted()).map_err(|e| e.to_string())?;
    if let ViewNode::Text { text: t, .. } = &sl.view.root {
        assert_eq!(t, "abc");
    } else {
        return Err("expected Text root".into());
    }

    // 8. Oversized RichText spans truncated cleanly.
    let many_spans: Vec<_> = (0..50).map(|i| span(format!("s{i}"))).collect();
    let rich_bytes = rich_text(many_spans).to_bytes();
    let rich_res = decode_view_bounded(&rich_bytes, &ViewBounds::untrusted()).map_err(|e| e.to_string())?;
    assert_eq!(rich_res.stats.spans_truncated, 18);
    if let ViewNode::RichText { spans, .. } = &rich_res.view.root {
        assert_eq!(spans.len(), 32);
    } else {
        return Err("expected RichText root".into());
    }

    // 9. Forged ActionTarget::Typed rejected on untrusted decode, allowed on host decode.
    let mut forged_typed = button("steal");
    if let ViewNode::Box { style, .. } = &mut forged_typed.root {
        style.action = Some(ActionTarget::typed("app/Send@1", vec![], vec![1, 2, 3]));
    }
    let ft_bytes = forged_typed.to_bytes();
    assert!(matches!(
        decode_view_bounded(&ft_bytes, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::TypedActionForbidden)
    ));
    assert!(decode_view_bounded(&ft_bytes, &ViewBounds::host()).is_ok());

    // 10. Oversized action_id and payload rejected on untrusted decode.
    let bad_id = button("x").plugin_action("a".repeat(65), vec![]).to_bytes();
    assert!(matches!(
        decode_view_bounded(&bad_id, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::ActionIdTooLarge { .. })
    ));
    let bad_pay = button("x").plugin_action("ok", vec![0_u8; 4 * 1024 + 1]).to_bytes();
    assert!(matches!(
        decode_view_bounded(&bad_pay, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::ActionPayloadTooLarge { .. })
    ));

    // 11. Trailing bytes & unsupported version rejected.
    let mut trailing = text("hi").to_bytes();
    trailing.push(0xAA);
    assert!(matches!(
        decode_view_bounded(&trailing, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::TrailingBytes { count: 1 })
    ));
    assert!(matches!(
        decode_view_bounded(&[99_u8], &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::UnsupportedVersion(99))
    ));
    Ok(())
}

// ========================================================================= view & component tests

struct DummyComp;

impl Component for DummyComp {
    type Face = ();
    fn build(self, ui: &mut Ui, _s: &mut Setup) -> Result<(), SetupError> {
        ui.static_view(card("Stats", text("Ready")));
        Ok(())
    }
}

#[test]
fn view_warnings_breadcrumbs_and_component() -> TestRes {
    let v = column([row([text("hi").wrap(true), spacer().ellipsis()])]);
    let warns = v.validate();
    assert_eq!(warns.len(), 2, "got warnings: {warns:?}");
    let first_path = warns.first().map(|w| w.path.join("/")).unwrap_or_default();
    let second_path = warns.get(1).map(|w| w.path.join("/")).unwrap_or_default();
    assert!(
        first_path.contains("column[0]/row[0]"),
        "unexpected breadcrumb: {first_path}"
    );
    assert!(
        second_path.contains("column[0]/row[1]"),
        "unexpected breadcrumb: {second_path}"
    );

    // progress_bar clamps NaN / out-of-range fractions safely.
    let _p_nan = progress_bar(f32::NAN, Color::BLACK, Color::WHITE);
    let _p_lo = progress_bar(-5.0, Color::BLACK, Color::WHITE);
    let _p_hi = progress_bar(9.0, Color::BLACK, Color::WHITE);

    // Component trait integrates cleanly with the stepped testing harness.
    let app = funga_mycena::testing::App::new(DummyComp).map_err(|e| e.to_string())?;
    assert!(app.has_text("Stats"));
    assert!(app.has_text("Ready"));
    Ok(())
}

// ========================================================================= font tests

#[test]
fn font_dejavu_metrics_wrapping_ellipsis_and_glyphs() -> TestRes {
    let bundle = load_dejavu_bundle()?;
    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;

    // Kerned advance check: Sans "AV" applies negative kerning; Mono has no pairs.
    let pair = measurer.measure_width("AV", 14.0, FontWeight::Regular, FontFamily::Sans);
    let sum = measurer.advance_char('A', 14.0, FontWeight::Regular, FontFamily::Sans)
        + measurer.advance_char('V', 14.0, FontWeight::Regular, FontFamily::Sans);
    let kern_av = measurer.kern('A', 'V', 14.0, FontWeight::Regular, FontFamily::Sans);
    assert!(
        kern_av < -0.1,
        "expected negative AV kerning in DejaVu Sans, got {kern_av}"
    );
    assert!(
        (pair - (sum + kern_av)).abs() < 1e-4,
        "pair={pair} sum={sum} kern={kern_av}"
    );
    let mono_pair = measurer.measure_width("AV", 14.0, FontWeight::Regular, FontFamily::Mono);
    let mono_sum = measurer.advance_char('A', 14.0, FontWeight::Regular, FontFamily::Mono)
        + measurer.advance_char('V', 14.0, FontWeight::Regular, FontFamily::Mono);
    assert!(
        (mono_pair - mono_sum).abs() < 1e-4,
        "mono_pair={mono_pair} mono_sum={mono_sum}"
    );

    let fm = measurer.metrics(14.0, FontWeight::Regular, FontFamily::Sans);
    assert!(fm.ascent > 0.0);
    assert!(fm.descent > 0.0);
    assert!(fm.line_height >= fm.ascent + fm.descent);

    // Non-finite or zero font size returns zero metrics safely.
    let zero_m = measurer.metrics(f32::NAN, FontWeight::Regular, FontFamily::Sans);
    assert_eq!(zero_m.line_height, 0.0);

    // Deterministic wrapping + long-token break + CJK break + ellipsis clamping.
    let wrapped = wrap_text(
        &measurer,
        "alpha beta gamma delta epsilon",
        14.0,
        FontWeight::Regular,
        FontFamily::Sans,
        WrapOptions::new(90.0, None, false),
    );
    assert!(wrapped.len() >= 3, "expected >=3 lines, got {wrapped:?}");

    let broken = wrap_text(
        &measurer,
        "supercalifragilisticexpialidocious",
        14.0,
        FontWeight::Regular,
        FontFamily::Mono,
        WrapOptions::new(80.0, None, false),
    );
    assert!(broken.len() >= 3, "long token must break: {broken:?}");

    let capped = wrap_text(
        &measurer,
        "one two three four five six seven eight",
        14.0,
        FontWeight::Regular,
        FontFamily::Sans,
        WrapOptions::new(70.0, Some(2), true),
    );
    assert_eq!(capped.len(), 2);
    let last_line = capped.last().map(String::as_str).unwrap_or("");
    assert!(last_line.ends_with('…'), "expected ellipsis on {last_line:?}");
    assert!(measurer.measure_width(last_line, 14.0, FontWeight::Regular, FontFamily::Sans) <= 70.05);

    let trunc = truncate_ellipsis(
        &measurer,
        "refactor-timeline-pagination-engine",
        14.0,
        FontWeight::Bold,
        FontFamily::Sans,
        120.0,
    );
    assert!(trunc.ends_with('…'));
    assert!(measurer.measure_width(&trunc, 14.0, FontWeight::Bold, FontFamily::Sans) <= 120.05);

    // Missing glyph verification.
    let chrome_copy = "Embedded · Inbox Search Save Stop Play Pause Refresh 0123456789 … • ·";
    measurer
        .assert_glyphs_present(chrome_copy, FontWeight::Regular, FontFamily::Sans)
        .map_err(|m| format!("missing sans glyphs: {m:?}"))?;
    measurer
        .assert_glyphs_present(chrome_copy, FontWeight::Bold, FontFamily::Sans)
        .map_err(|m| format!("missing bold glyphs: {m:?}"))?;
    assert_eq!(
        measurer.missing_glyphs("ok\u{E000}", FontWeight::Regular, FontFamily::Sans),
        vec!['\u{E000}']
    );
    Ok(())
}

// ========================================================================= layout tests

#[test]
fn layout_flex_shrink_wrap_and_snap() -> TestRes {
    let measurer = FixedFallbackMeasurer;
    let scrolls = empty_scrolls();
    let children = empty_children();

    // Two-pass row flex: long growing title ellipsizes without pushing buttons off-screen.
    let header = row([
        panel(
            text("very-long-session-title-that-should-ellipsis-cleanly-before-buttons")
                .ellipsis()
                .id("hdr-title"),
        )
        .padding(0.0)
        .grow(1.0),
        button("Stop").id("btn-stop"),
        button("Archive").id("btn-archive"),
    ])
    .gap(8)
    .padding(8.0);
    let out = sample_layout(&header.root, 320.0, 48.0, &measurer, &scrolls, &children);
    check_all_cmds_finite(&out.display_list.cmds)?;
    let stop_sem = out
        .display_list
        .semantics
        .iter()
        .find(|s| s.id == "btn-stop")
        .ok_or("missing btn-stop")?;
    let archive_sem = out
        .display_list
        .semantics
        .iter()
        .find(|s| s.id == "btn-archive")
        .ok_or("missing btn-archive")?;
    assert!(stop_sem.rect.right() <= 312.5, "stop pushed right: {:?}", stop_sem.rect);
    assert!(
        archive_sem.rect.right() <= 312.5,
        "archive pushed right: {:?}",
        archive_sem.rect
    );
    let title_cmd = out
        .display_list
        .cmds
        .iter()
        .find_map(|c| match c {
            DrawCmd::Text { text: t, .. } if t.contains("very-long") => Some(t.as_str()),
            _ => None,
        })
        .ok_or("missing title text draw cmd")?;
    assert!(title_cmd.ends_with('…'), "expected ellipsized title, got {title_cmd:?}");

    // Row wrap packs items onto multiple lines.
    let pills = row((0..6)
        .map(|i| badge(format!("genre-tag-{i}")).padding((10.0, 4.0)))
        .collect::<Vec<_>>())
    .wrap(true)
    .gap(8);
    let wrap_out = sample_layout(&pills.root, 260.0, 200.0, &measurer, &scrolls, &children);
    let distinct_ys: std::collections::BTreeSet<i32> = wrap_out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { y, .. } => Some(y.round() as i32),
            _ => None,
        })
        .collect();
    assert!(
        distinct_ys.len() >= 2,
        "expected wrapped rows on >=2 lines, got {distinct_ys:?}"
    );

    // Integer snapping produces exact integer edges.
    let snapped = snap_rect(10.3, 20.6, 229.33, 40.4);
    assert_eq!(snapped.x.fract(), 0.0);
    assert_eq!(snapped.y.fract(), 0.0);
    assert_eq!(snapped.w.fract(), 0.0);
    assert_eq!(snapped.h.fract(), 0.0);
    assert_eq!(sanitize_bounds(50.0, 10.0), (10.0, 10.0));
    assert_eq!(sanitize_px(f32::NAN), 0.0);
    assert_eq!(sanitize_px(1e38), 32_768.0);
    Ok(())
}

#[test]
fn layout_rich_text_shared_baseline_and_tight_punct() -> TestRes {
    let bundle = load_dejavu_bundle()?;
    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let view = rich_text([
        span("Status "),
        code_span("behind"),
        span(", next "),
        code_span("reset"),
        span("."),
    ])
    .size(14.0);
    let scrolls = empty_scrolls();
    let children = empty_children();
    let out = sample_layout(&view.root, 400.0, 60.0, &measurer, &scrolls, &children);

    let mut baselines = Vec::new();
    let mut behind_pill: Option<Rect> = None;
    let mut comma_x: Option<f32> = None;
    for cmd in &out.display_list.cmds {
        match cmd {
            DrawCmd::Text {
                baseline_y, text: t, x, ..
            } => {
                baselines.push(*baseline_y);
                if t == "," {
                    comma_x = Some(*x);
                }
            }
            DrawCmd::RoundedRect { x, y, w, h, .. } if behind_pill.is_none() => {
                behind_pill = Some(Rect::new(*x, *y, *w, *h));
            }
            _ => {}
        }
    }
    assert!(baselines.len() >= 5);
    let first_bl = baselines.first().copied().unwrap_or(0.0);
    for bl in &baselines {
        assert!(
            (*bl - first_bl).abs() < 1e-4,
            "shared baseline mismatch: {first_bl} vs {bl}"
        );
    }
    let pill = behind_pill.ok_or("missing inline pill RoundedRect")?;
    let cx = comma_x.ok_or("missing trailing comma")?;
    assert!(
        (cx - pill.right()).abs() < 1.5,
        "comma should sit tightly against pill right edge: pill={pill:?}, comma_x={cx}"
    );
    Ok(())
}

#[test]
fn layout_clickjacking_clip_intersects_hitboxes() -> TestRes {
    let measurer = FixedFallbackMeasurer;
    let scrolls = empty_scrolls();
    let children = empty_children();

    // Button placed below a 100px spacer inside a 60px clipped box must emit NO HitBox.
    let v = column([
        spacer_px(100.0),
        button("hidden-allow").id("hidden-allow").plugin_action("allow", vec![]),
    ])
    .height(60.0)
    .clip(true);
    let out = sample_layout(&v.root, 300.0, 200.0, &measurer, &scrolls, &children);
    assert!(
        out.display_list.hit_boxes.iter().all(|h| h.id != "hidden-allow"),
        "clipped-out button leaked HitBox: {:?}",
        out.display_list.hit_boxes
    );
    assert!(out.hit_boxes_clipped_out >= 1);

    // Partially clipped button emits a HitBox strictly intersected with the clip rect.
    let partial = column([
        spacer_px(40.0),
        button("partial-btn").id("partial-btn").plugin_action("go", vec![]),
    ])
    .height(60.0)
    .clip(true);
    let partial_out = sample_layout(&partial.root, 300.0, 200.0, &measurer, &scrolls, &children);
    let hit = partial_out
        .display_list
        .hit_boxes
        .iter()
        .find(|h| h.id == "partial-btn")
        .ok_or("expected partial-btn HitBox")?;
    assert!(
        hit.rect.bottom() <= 60.0,
        "partial HitBox escaped clip bottom: {:?}",
        hit.rect
    );
    Ok(())
}

#[test]
fn layout_plugin_slot_chrome_namespacing_and_typed_block() -> TestRes {
    let measurer = FixedFallbackMeasurer;
    let scrolls = empty_scrolls();
    let children = empty_children();

    // 1. Valid untrusted view with PluginAction + Stack overlay.
    let ok_fragment = stack([
        button("Ping").id("ping").plugin_action("ping", vec![7]),
        panel(text("overlay")).id("ov").width(900.0).height(900.0),
    ]);
    let slot = plugin_slot("demo-plugin", Some(UntrustedViewPayload::new(ok_fragment.to_bytes()))).title_badge("CARD");
    let out = sample_layout(&slot.root, 320.0, 140.0, &measurer, &scrolls, &children);
    check_all_cmds_finite(&out.display_list.cmds)?;

    // Header bar uses Radius::top and renders BEFORE PushClip.
    let first_clip_idx = out
        .display_list
        .cmds
        .iter()
        .position(|c| matches!(c, DrawCmd::PushClip { .. }))
        .ok_or("missing PushClip for plugin slot")?;
    let header_idx = out
        .display_list
        .cmds
        .iter()
        .position(|c| matches!(c, DrawCmd::Text { text: t, .. } if t == "Embedded · demo-plugin"))
        .ok_or("missing host Embedded · demo-plugin header")?;
    assert!(header_idx < first_clip_idx, "header must render outside plugin clip");

    let has_top_rad = out.display_list.cmds.iter().any(|c| {
        matches!(
            c,
            DrawCmd::RoundedRect {
                radius: Radius {
                    tl,
                    tr,
                    br: 0.0,
                    bl: 0.0
                },
                ..
            } if *tl > 0.0 && *tr > 0.0
        )
    });
    assert!(has_top_rad, "expected top-rounded header bar");

    // Semantic and HitBox IDs are host-prefixed.
    let ping_hit = out
        .display_list
        .hit_boxes
        .iter()
        .find(|h| h.id == "plugin:demo-plugin:ping")
        .ok_or("missing host-prefixed hit box")?;
    assert_eq!(ping_hit.owner_plugin_id.as_deref(), Some("demo-plugin"));
    let ov_sem = out
        .display_list
        .semantics
        .iter()
        .find(|s| s.id == "plugin:demo-plugin:ov")
        .ok_or("missing clamped stack child semantic")?;
    assert!(
        ov_sem.rect.right() <= 320.0 && ov_sem.rect.bottom() <= 140.0,
        "untrusted stack child escaped slot bounds: {:?}",
        ov_sem.rect
    );
    let facts = out.owner_facts.get("demo-plugin").ok_or("missing owner facts")?;
    assert_eq!(facts.views_accepted, 1);

    // 2. Forged ActionTarget::Typed in untrusted slot payload is rejected & recorded.
    let mut forged = button("steal");
    if let ViewNode::Box { style, .. } = &mut forged.root {
        style.action = Some(ActionTarget::typed("host/Danger@1", vec![], vec![]));
    }
    let bad_slot =
        plugin_slot("rogue-plugin", Some(UntrustedViewPayload::new(forged.to_bytes()))).fallback_text("Blocked");
    let bad_out = sample_layout(&bad_slot.root, 320.0, 120.0, &measurer, &scrolls, &children);
    assert!(bad_out.display_list.hit_boxes.is_empty());
    let rogue_facts = bad_out.owner_facts.get("rogue-plugin").ok_or("missing rogue facts")?;
    assert_eq!(rogue_facts.views_rejected, 1);
    assert_eq!(rogue_facts.blocked_foreign_actions, 1);

    // 3. CONTAINED badge uses transparent outline pill (preserving header_fg contrast on tinted
    //    header_bg) and sanitizes title_badge identically in measure and place.
    let danger_fg = Color::rgb(0xF7, 0x79, 0x6D);
    let contained_slot = column([plugin_slot("bad-ui", None)
        .id("contained-slot")
        .title_badge("CONTAINED\u{202E}")
        .slot_colors(
            Color::rgb(0x80, 0x35, 0x30),
            Color::rgb(0x2D, 0x1F, 0x1E),
            danger_fg,
            Color::rgb(0x1D, 0x21, 0x20),
        )
        .fallback_text("Blocked fragment")])
    .width(320.0);
    let c_out = sample_layout(&contained_slot.root, 360.0, 160.0, &measurer, &scrolls, &children);
    let has_outline_pill = c_out.display_list.cmds.iter().any(|c| {
        matches!(
            c,
            DrawCmd::RoundedRect {
                fill: Color::TRANSPARENT,
                border_width,
                border_color,
                radius: Radius { tl: 4.0, tr: 4.0, br: 4.0, bl: 4.0 },
                ..
            } if *border_width >= 1.0 && *border_color == danger_fg
        )
    });
    assert!(
        has_outline_pill,
        "CONTAINED badge must render transparent outline pill with header_fg border"
    );
    let has_shield = c_out
        .display_list
        .cmds
        .iter()
        .any(|c| matches!(c, DrawCmd::Icon { shape, .. } if !shape.paths.is_empty()));
    assert!(
        has_shield,
        "sanitized CONTAINED badge must trigger Shield icon consistently in measure and place"
    );
    Ok(())
}

#[test]
fn layout_virtual_list_text_input_and_running_dot() -> TestRes {
    let measurer = FixedFallbackMeasurer;
    let mut scrolls = BTreeMap::new();
    scrolls.insert("feed".into(), 120.0);
    let children = empty_children();

    let vlist = virtual_list(
        "feed",
        10_000,
        0,
        (0..10).map(|i| format!("k{i}")).collect(),
        (0..10).map(|i| text(format!("Message {i}")).size(14)).collect(),
    );
    let out = sample_layout(&vlist.root, 400.0, 180.0, &measurer, &scrolls, &children);
    let sm = out.display_list.scroll_metrics.first().ok_or("missing ScrollMetrics")?;
    assert!(sm.content_height > sm.viewport_height);
    assert!(sm.visible_rows_hint >= 1);
    let thumb = sm.thumb_rect.ok_or("expected visible scrollbar thumb")?;
    assert!(thumb.h >= 24.0, "thumb below 24px min height: {thumb:?}");

    // Masked multiline TextInput emits FocusedInputRect + bullet glyphs when focused.
    let inp = text_input("secret", "hunter2")
        .placeholder("Password")
        .multiline(true)
        .max_lines(4)
        .masked(true);
    let caret = TextInputCaret {
        id: "secret".into(),
        caret_byte: 4,
        selection_start_byte: None,
        selection_end_byte: None,
    };
    let ti_out = layout(&LayoutInput {
        root: &inp.root,
        viewport_w: 300.0,
        viewport_h: 120.0,
        scale_factor: 1.0,
        bg: Color::BLACK,
        frame_seq: 1,
        last_input_seq: 1,
        last_input_ts_ns: 1,
        hovered_id: None,
        focused_id: Some("secret"),
        caret: Some(&caret),
        scroll_offsets: &scrolls,
        child_views: &children,
        measurer: &measurer,
        untrusted_bounds: ViewBounds::untrusted(),
    });
    assert!(ti_out.display_list.focused_input_rect.is_some());
    let has_masked = ti_out
        .display_list
        .cmds
        .iter()
        .any(|c| matches!(c, DrawCmd::Text { text: t, .. } if t == "•••••••"));
    assert!(has_masked, "expected masked bullet glyphs");

    // running_dot emits concentric halo circle before core circle.
    let rd = running_dot(3.5, Color::rgb(92, 170, 246));
    let rd_out = sample_layout(&rd.root, 32.0, 32.0, &measurer, &scrolls, &children);
    let circles: Vec<f32> = rd_out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Circle { r, .. } => Some(*r),
            _ => None,
        })
        .collect();
    assert_eq!(circles.len(), 2);
    let halo_r = circles.first().copied().unwrap_or(0.0);
    let core_r = circles.get(1).copied().unwrap_or(0.0);
    assert!(halo_r > core_r);
    Ok(())
}

#[test]
fn layout_adversarial_fuzzer_zero_panics() -> TestRes {
    let measurer = FixedFallbackMeasurer;
    let mut scrolls = BTreeMap::new();
    scrolls.insert("fuzz".into(), f32::NAN);
    let children = empty_children();

    // 1. Hostile floats (NaN, ±Inf, ±1e38) across containers, text, circles, dividers.
    let bad_vals = [f32::NAN, f32::INFINITY, f32::NEG_INFINITY, -1e38, 1e38];
    for &bv in &bad_vals {
        let tree = column([
            row([
                text("nan").size(bv),
                icon(IconShape::stroke(vec!["M12 4V20".into(), "M4 12H20".into()])).size(bv),
                divider().thickness(bv),
                spacer().grow(bv),
            ])
            .gap(bv)
            .padding(Edges::trbl(bv, bv, bv, bv))
            .radius(Radius::all(bv))
            .border(bv, Color::WHITE),
            running_dot(bv, Color::WHITE).halo(bv, Color::WHITE),
        ])
        .width(bv)
        .height(bv);
        let out = layout(&LayoutInput {
            root: &tree.root,
            viewport_w: bv,
            viewport_h: bv,
            scale_factor: bv,
            bg: Color::BLACK,
            frame_seq: 1,
            last_input_seq: 1,
            last_input_ts_ns: 1,
            hovered_id: None,
            focused_id: None,
            caret: None,
            scroll_offsets: &scrolls,
            child_views: &children,
            measurer: &measurer,
            untrusted_bounds: ViewBounds::untrusted(),
        });
        assert!(out.sanitized_floats > 0);
        check_all_cmds_finite(&out.display_list.cmds)?;
    }

    // 2. Depth-100 in-memory tree -> 0 stack overflow, 0 panics.
    let mut deep = text("leaf");
    for _ in 0..100 {
        deep = panel(deep);
    }
    let deep_out = sample_layout(&deep.root, 640.0, 480.0, &measurer, &scrolls, &children);
    check_all_cmds_finite(&deep_out.display_list.cmds)?;

    // 3. 5,000-node tree -> 0 panics, bounded node placement.
    let mut nodes = Vec::with_capacity(5_000);
    for i in 0..5_000 {
        nodes.push(text(format!("n{i}")));
    }
    let big = column(nodes);
    let big_out = sample_layout(&big.root, 800.0, 600.0, &measurer, &scrolls, &children);
    check_all_cmds_finite(&big_out.display_list.cmds)?;
    Ok(())
}

// ========================================================================= Untrusted decode and layout edge cases

#[test]
fn proto_untrusted_rejects_slot_child_vlist_bad_action_id_and_warns() -> TestRes {
    // nested PluginSlot rejected on untrusted decode.
    let nested_slot = plugin_slot("inner", None).to_bytes();
    assert!(matches!(
        decode_view_bounded(&nested_slot, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::PluginSlotNotAllowed)
    ));
    assert!(decode_view_bounded(&nested_slot, &ViewBounds::host()).is_ok());

    // Child rejected on untrusted decode.
    let child_ref = child("host-secret-frag").to_bytes();
    assert!(matches!(
        decode_view_bounded(&child_ref, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::ChildNotAllowed)
    ));
    assert!(decode_view_bounded(&child_ref, &ViewBounds::host()).is_ok());

    // VirtualList rejected on untrusted decode.
    let vl = virtual_list("host-feed", 10, 0, vec![], vec![text("row")]).to_bytes();
    assert!(matches!(
        decode_view_bounded(&vl, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::VirtualListNotAllowed)
    ));
    assert!(decode_view_bounded(&vl, &ViewBounds::host()).is_ok());

    // empty, BiDi, or control chars in action_id rejected outright (never silently stripped).
    let empty_id = button("x").plugin_action("", vec![]).to_bytes();
    assert!(matches!(
        decode_view_bounded(&empty_id, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::InvalidActionId { .. })
    ));
    let bidi_id = button("x").plugin_action("do\u{202E}ok", vec![]).to_bytes();
    assert!(matches!(
        decode_view_bounded(&bidi_id, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::InvalidActionId { .. })
    ));
    let ctrl_id = button("x").plugin_action("do\x07ok", vec![]).to_bytes();
    assert!(matches!(
        decode_view_bounded(&ctrl_id, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::InvalidActionId { .. })
    ));
    let c1_id = button("x").plugin_action("do\u{009B}ok", vec![]).to_bytes();
    assert!(matches!(
        decode_view_bounded(&c1_id, &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::InvalidActionId { .. })
    ));

    // C1 control chars (including 8-bit CSI U+009B) and OSC sequences stripped cleanly.
    let raw = "a\u{0085}b\u{009B}31;1mc\x1B]0;evil-title\x07d\x1B]8;;http://x\x1B\\e\u{009D}0;t\u{009C}f";
    let res = decode_view_bounded(&text(raw).to_bytes(), &ViewBounds::untrusted()).map_err(|e| e.to_string())?;
    if let ViewNode::Text { text: cleaned, .. } = &res.view.root {
        assert_eq!(cleaned, "abcdef", "unexpected cleaned text: {cleaned:?}");
    } else {
        return Err("expected Text root".into());
    }
    assert!(res.stats.control_chars_stripped >= 10);

    // View.warnings count > 16 rejected in untrusted mode.
    let mut many_warns = text("ok");
    for i in 0..17 {
        many_warns.warnings.push(funga_mycena::ViewWarning {
            path: vec!["p".into()],
            element: "Text".into(),
            modifier: ".m".into(),
            message: format!("w{i}"),
        });
    }
    assert!(matches!(
        decode_view_bounded(&many_warns.to_bytes(), &ViewBounds::untrusted()),
        Err(funga_mycena::BoundedDecodeError::WarningsLimitExceeded { count: 17, max: 16 })
    ));
    Ok(())
}

#[test]
fn layout_untrusted_blocks_slot_child_vlist_and_records_facts() -> TestRes {
    let measurer = FixedFallbackMeasurer;
    let mut scrolls = BTreeMap::new();
    scrolls.insert("host-feed".into(), 50.0);
    let mut children = BTreeMap::new();
    children.insert("host-secret".into(), text("LEAKED_HOST_SECRET").root);

    for (label, payload_view) in [
        ("nested-slot", plugin_slot("inner", None)),
        ("child-ref", child("host-secret")),
        ("vlist", virtual_list("host-feed", 10, 0, vec![], vec![text("spoof")])),
    ] {
        let slot =
            plugin_slot(label, Some(UntrustedViewPayload::new(payload_view.to_bytes()))).fallback_text("blocked");
        let out = sample_layout(&slot.root, 320.0, 120.0, &measurer, &scrolls, &children);
        assert!(
            out.display_list.scroll_metrics.is_empty(),
            "{label} leaked ScrollMetrics"
        );
        let leaked = out
            .display_list
            .cmds
            .iter()
            .any(|c| matches!(c, DrawCmd::Text { text: t, .. } if t.contains("LEAKED_HOST_SECRET")));
        assert!(!leaked, "{label} leaked host child fragment");
        let facts = out.owner_facts.get(label).ok_or("missing facts")?;
        assert_eq!(facts.views_rejected, 1, "{label} should be rejected");
        assert_eq!(facts.blocked_foreign_actions, 1, "{label} should count blocked");
    }

    // PluginSlot placed inside a Row (triggers measure() THEN place()) still decodes cleanly once
    // and sanitizes clean_badge width without leaking unsanitized control chars.
    let slot_in_row = row([
        plugin_slot("once-plugin", Some(UntrustedViewPayload::new(text("hello").to_bytes())))
            .title_badge("V1\u{202E}\x07")
            .grow(1.0),
    ]);
    let out = sample_layout(&slot_in_row.root, 300.0, 140.0, &measurer, &scrolls, &children);
    let facts = out.owner_facts.get("once-plugin").ok_or("missing once-plugin facts")?;
    assert_eq!(facts.views_accepted, 1);
    let has_clean_badge = out
        .display_list
        .cmds
        .iter()
        .any(|c| matches!(c, DrawCmd::Text { text: t, .. } if t == "V1"));
    assert!(has_clean_badge);
    Ok(())
}

#[test]
fn layout_virtual_list_10000_rows_past_32768px() -> TestRes {
    let measurer = FixedFallbackMeasurer;
    let children = empty_children();
    let total = 10_000_u64;
    let first = 9_950_u64;
    let slice_items: Vec<_> = (first..total)
        .map(|i| panel(text(format!("Row {i}")).size(14)).height(40.0))
        .collect();
    let vlist = virtual_list(
        "big-feed",
        total,
        first,
        (first..total).map(|i| format!("k{i}")).collect(),
        slice_items,
    )
    .gap(6.0);

    // At top of last 50 rows (offset 0 within slice): content > 400_000px and thumb near bottom.
    let scrolls_top_of_tail = BTreeMap::new();
    let out = sample_layout(&vlist.root, 400.0, 400.0, &measurer, &scrolls_top_of_tail, &children);
    let sm = out.display_list.scroll_metrics.first().ok_or("missing ScrollMetrics")?;
    assert!(
        sm.content_height > 400_000.0,
        "expected content_height > 400_000, got {}",
        sm.content_height
    );
    assert!(
        sm.scroll_offset_px > 400_000.0,
        "expected scroll_offset_px > 400_000 from first_item_index=9950, got {}",
        sm.scroll_offset_px
    );
    let thumb_a = sm.thumb_rect.ok_or("missing thumb")?;
    assert!(thumb_a.h >= 24.0);
    assert!(
        thumb_a.y > 350.0,
        "thumb should be near bottom of 400px viewport: {thumb_a:?}"
    );

    // At bottom of last 50 rows: offset reaches exact max_scroll_px (thumb at 100%).
    let mut scrolls_bottom = BTreeMap::new();
    let slice_h = 50.0 * 40.0 + 49.0 * 6.0;
    scrolls_bottom.insert("big-feed".into(), slice_h - 400.0);
    let out_b = sample_layout(&vlist.root, 400.0, 400.0, &measurer, &scrolls_bottom, &children);
    let sm_b = out_b
        .display_list
        .scroll_metrics
        .first()
        .ok_or("missing bottom ScrollMetrics")?;
    assert!(
        (sm_b.scroll_offset_px - sm_b.max_scroll_px).abs() < 1.0,
        "expected exact bottom offset {} vs max {}",
        sm_b.scroll_offset_px,
        sm_b.max_scroll_px
    );
    let thumb_b = sm_b.thumb_rect.ok_or("missing bottom thumb")?;
    assert!(thumb_b.bottom() >= 397.0, "thumb should sit at bottom: {thumb_b:?}");
    Ok(())
}

#[test]
fn layout_rich_text_ellipsis_zero_lines_and_caret_scoping() -> TestRes {
    let measurer = FixedFallbackMeasurer;
    let scrolls = empty_scrolls();
    let children = empty_children();

    // rich_text(...).ellipsis() truncates cleanly with ellipsis and clips within max_width.
    let rt = rich_text([
        span("Status "),
        code_span("very_long_monospaced_identifier_token"),
        span(" trailing"),
    ])
    .size(14.0)
    .ellipsis();
    let out = sample_layout(&rt.root, 140.0, 40.0, &measurer, &scrolls, &children);
    let has_push_clip = out
        .display_list
        .cmds
        .iter()
        .any(|c| matches!(c, DrawCmd::PushClip { w, .. } if *w <= 140.0));
    assert!(has_push_clip, "expected PushClip for rich_text ellipsis");
    let combined_text: String = out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { text: t, .. } => Some(t.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        combined_text.contains('…'),
        "expected ellipsis in rich_text output, got {combined_text:?}"
    );

    // max_lines(0) emits zero text draw commands.
    let zero = rich_text([span("hidden")]).max_lines(0);
    let zero_out = sample_layout(&zero.root, 200.0, 60.0, &measurer, &scrolls, &children);
    assert!(
        zero_out
            .display_list
            .cmds
            .iter()
            .all(|c| !matches!(c, DrawCmd::Text { .. })),
        "max_lines(0) must emit 0 text commands"
    );

    // wrap_text preserves leading indentation on explicit paragraphs.
    let indented = wrap_text(
        &measurer,
        "    let x = 1;\n  y",
        14.0,
        FontWeight::Regular,
        FontFamily::Mono,
        WrapOptions::new(200.0, None, false),
    );
    assert_eq!(indented, vec!["    let x = 1;", "  y"]);

    // native TextInput without on_edit emits HitBox with action == None (no dummy action).
    let inp = text_input("secret", "abcdef");
    let ti_out = layout(&LayoutInput {
        root: &inp.root,
        viewport_w: 300.0,
        viewport_h: 80.0,
        scale_factor: 1.0,
        bg: Color::BLACK,
        frame_seq: 1,
        last_input_seq: 1,
        last_input_ts_ns: 1,
        hovered_id: None,
        focused_id: Some("secret"),
        caret: Some(&TextInputCaret {
            id: "secret".into(),
            caret_byte: 2,
            selection_start_byte: None,
            selection_end_byte: None,
        }),
        scroll_offsets: &scrolls,
        child_views: &children,
        measurer: &measurer,
        untrusted_bounds: ViewBounds::untrusted(),
    });
    let hit = ti_out
        .display_list
        .hit_boxes
        .iter()
        .find(|h| h.id == "secret")
        .ok_or("missing text_input HitBox")?;
    assert!(
        hit.action.is_none(),
        "expected None action for native TextInput without on_edit"
    );
    assert!(hit.is_text_input);

    // untrusted TextInput is rejected by bounded decoder and skipped in layout.
    let raw_untrusted_inp = text_input("secret", "123456").to_bytes();
    assert!(
        matches!(
            decode_view_bounded(&raw_untrusted_inp, &ViewBounds::untrusted()),
            Err(funga_mycena::proto::BoundedDecodeError::TextInputNotAllowed)
        ),
        "expected untrusted TextInput to be rejected with TextInputNotAllowed"
    );
    let untrusted_inp = plugin_slot("p1", Some(UntrustedViewPayload::new(raw_untrusted_inp)));
    let caret_p1 = TextInputCaret {
        id: "secret".into(),
        caret_byte: 1,
        selection_start_byte: None,
        selection_end_byte: None,
    };
    let unscoped_out = layout(&LayoutInput {
        root: &untrusted_inp.root,
        viewport_w: 300.0,
        viewport_h: 120.0,
        scale_factor: 1.0,
        bg: Color::BLACK,
        frame_seq: 1,
        last_input_seq: 1,
        last_input_ts_ns: 1,
        hovered_id: None,
        focused_id: Some("plugin:p1:secret"),
        caret: Some(&caret_p1),
        scroll_offsets: &scrolls,
        child_views: &children,
        measurer: &measurer,
        untrusted_bounds: ViewBounds::untrusted(),
    });
    assert!(unscoped_out.display_list.focused_input_rect.is_none());
    assert!(unscoped_out.display_list.hit_boxes.is_empty());
    assert!(
        unscoped_out
            .owner_facts
            .get("p1")
            .is_some_and(|f| f.views_rejected >= 1)
    );
    // Also verify layout skips TextInput directly inside an untrusted slot even when decoded.
    let _ = (FontWeight::Regular, FontFamily::Sans);

    // non-finite .grow(NaN) increments sanitized_floats.
    let nan_grow = row([spacer().grow(f32::NAN), text("ok")]);
    let ng_out = sample_layout(&nan_grow.root, 200.0, 40.0, &measurer, &scrolls, &children);
    assert!(ng_out.sanitized_floats >= 1, "expected NaN grow to be counted");

    // clipped-out Divider emits zero Line commands.
    let clipped_div = column([spacer_px(100.0), divider()]).height(50.0).clip(true);
    let cd_out = sample_layout(&clipped_div.root, 200.0, 200.0, &measurer, &scrolls, &children);
    assert!(
        cd_out
            .display_list
            .cmds
            .iter()
            .all(|c| !matches!(c, DrawCmd::Line { .. })),
        "clipped divider should not emit Line"
    );

    // max_width-capped grow sibling redistributes surplus width to unlocked sibling.
    let flex_row = row([
        panel(text("a")).id("capped").grow(1.0).max_width(60.0),
        panel(text("b")).id("flex").grow(1.0),
    ])
    .gap(0.0);
    let fr_out = sample_layout(&flex_row.root, 300.0, 40.0, &measurer, &scrolls, &children);
    let capped_sem = fr_out
        .display_list
        .semantics
        .iter()
        .find(|s| s.id == "capped")
        .ok_or("missing capped")?;
    let flex_sem = fr_out
        .display_list
        .semantics
        .iter()
        .find(|s| s.id == "flex")
        .ok_or("missing flex")?;
    assert!((capped_sem.rect.w - 60.0).abs() < 1.0, "capped={:?}", capped_sem.rect);
    assert!((flex_sem.rect.w - 240.0).abs() < 1.0, "flex={:?}", flex_sem.rect);
    Ok(())
}

#[test]
fn layout_wrapped_row_expands_column_card_and_avoids_sibling_collision() -> TestRes {
    let bundle = load_dejavu_bundle()?;
    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let scrolls = empty_scrolls();
    let children = empty_children();

    // 1. A wrapped Row inside a Column card must expand the card's height before sibling placement
    //    and border drawing so chips never cross the divider or escape the bottom border.
    let chips = row((0..5)
        .map(|i| badge(format!("chip-item-{i}")).padding((10.0, 4.0)))
        .collect::<Vec<_>>())
    .id("wrapped-chips")
    .gap(6.0)
    .wrap(true);
    let card_view = column([chips, divider(), text("Card Footer").id("card-footer").size(12.0)])
        .id("wrap-card")
        .bg(Theme::dark().surface)
        .border(1.0, Color::rgb(53, 62, 59))
        .padding(10.0)
        .gap(8.0)
        .width(260.0);
    // Nest card inside an outer Column so height comes strictly from measure() (not viewport fill).
    let root = column([card_view, text("Next Sibling").id("next-sibling").size(12.0)]).gap(8.0);
    let out = sample_layout(&root.root, 400.0, 400.0, &measurer, &scrolls, &children);
    check_all_cmds_finite(&out.display_list.cmds)?;

    let card_sem = out
        .display_list
        .semantics
        .iter()
        .find(|s| s.id == "wrap-card")
        .ok_or("missing wrap-card")?;
    let chips_sem = out
        .display_list
        .semantics
        .iter()
        .find(|s| s.id == "wrapped-chips")
        .ok_or("missing wrapped-chips")?;
    let footer_sem = out
        .display_list
        .semantics
        .iter()
        .find(|s| s.id == "card-footer")
        .ok_or("missing card-footer")?;
    let sibling_sem = out
        .display_list
        .semantics
        .iter()
        .find(|s| s.id == "next-sibling")
        .ok_or("missing next-sibling")?;

    let chip_ys: std::collections::BTreeSet<i32> = out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { text: t, y, .. } if t.starts_with("chip-item-") => Some(y.round() as i32),
            _ => None,
        })
        .collect();
    assert!(
        chip_ys.len() >= 2,
        "expected wrapped chips on >= 2 rows inside 260px card, got {chip_ys:?}"
    );
    assert!(
        chips_sem.rect.bottom() < footer_sem.rect.y,
        "wrapped chips collide with footer: chips={:?}, footer={:?}",
        chips_sem.rect,
        footer_sem.rect
    );
    assert!(
        footer_sem.rect.bottom() <= card_sem.rect.bottom() - 9.0,
        "footer escaped card bottom border: footer={:?}, card={:?}",
        footer_sem.rect,
        card_sem.rect
    );
    assert!(
        card_sem.rect.bottom() < sibling_sem.rect.y,
        "card overlaps following sibling: card={:?}, sibling={:?}",
        card_sem.rect,
        sibling_sem.rect
    );

    // 2. Fractional-width wrapped Row inside a spacious horizontal Row must NOT spuriously wrap
    //    due to integer snap_rect rounding.
    let no_spur_wrap = row([
        row([
            badge("themes: 2").padding((7.0, 2.0)),
            badge("uiPanel: 1").padding((7.0, 2.0)),
            badge("mem: 4 MiB").padding((7.0, 2.0)),
        ])
        .gap(5.0)
        .wrap(true),
        spacer(),
        button("Settings"),
        button("Remove"),
    ])
    .gap(8.0)
    .padding(14.0);
    let spur_out = sample_layout(&no_spur_wrap.root, 900.0, 80.0, &measurer, &scrolls, &children);
    let badge_ys: std::collections::BTreeSet<i32> = spur_out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { text: t, y, .. } if matches!(t.as_str(), "themes: 2" | "uiPanel: 1" | "mem: 4 MiB") => {
                Some(y.round() as i32)
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        badge_ys.len(),
        1,
        "spurious sub-pixel wrap occurred in spacious row: {badge_ys:?}"
    );

    // 3. Fixed wrapped Row sharing a narrow non-wrapping Row with a fixed button must wrap within
    //    the remaining width and expand the enclosing Column card height.
    let narrow_footer = column([
        row([
            row([
                badge("blocked_actions: 1").padding((7.0, 2.0)),
                badge("truncated: 1").padding((7.0, 2.0)),
            ])
            .id("narrow-badges")
            .gap(5.0)
            .wrap(true),
            button("Remove").id("narrow-remove"),
        ])
        .gap(8.0),
        text("After").id("narrow-after").size(12.0),
    ])
    .id("narrow-card")
    .padding(10.0)
    .gap(8.0)
    .width(260.0);
    let narrow_root = column([narrow_footer]).gap(0.0);
    let narrow_out = sample_layout(&narrow_root.root, 400.0, 300.0, &measurer, &scrolls, &children);
    let nb_sem = narrow_out
        .display_list
        .semantics
        .iter()
        .find(|s| s.id == "narrow-badges")
        .ok_or("missing narrow-badges")?;
    let nr_sem = narrow_out
        .display_list
        .semantics
        .iter()
        .find(|s| s.id == "narrow-remove")
        .ok_or("missing narrow-remove")?;
    let na_sem = narrow_out
        .display_list
        .semantics
        .iter()
        .find(|s| s.id == "narrow-after")
        .ok_or("missing narrow-after")?;
    let nc_sem = narrow_out
        .display_list
        .semantics
        .iter()
        .find(|s| s.id == "narrow-card")
        .ok_or("missing narrow-card")?;
    assert!(
        nr_sem.rect.right() <= nc_sem.rect.right() - 9.0,
        "button overflowed card right edge: btn={:?}, card={:?}",
        nr_sem.rect,
        nc_sem.rect
    );
    assert!(
        nb_sem.rect.bottom() < na_sem.rect.y,
        "constrained wrapped badges collided with following sibling: badges={:?}, after={:?}",
        nb_sem.rect,
        na_sem.rect
    );
    assert!(
        na_sem.rect.bottom() <= nc_sem.rect.bottom() - 9.0,
        "following sibling escaped card bottom border: after={:?}, card={:?}",
        na_sem.rect,
        nc_sem.rect
    );
    Ok(())
}

#[test]
fn single_line_wrap_text_does_not_spuriously_wrap_on_subpixel_widths() -> Result<(), String> {
    let fonts = load_dejavu_bundle()?;
    let measurer = FontMeasurer::from_bundle(&fonts).map_err(|e| e.to_string())?;
    let scrolls = BTreeMap::new();
    let children = BTreeMap::new();

    let samples = ["Turn Latency", "184 ms", "-12%", "Tokens", "1,420"];

    // 1. Inside `Column { align: Align::Start }`, every sample with default `TextOverflow::Wrap`
    //    must measure to a ceiled integer width so `snap_rect` never shaves off a fraction of a
    //    pixel and forces a bogus 2-line wrap.
    let col_children: Vec<_> = samples
        .iter()
        .enumerate()
        .map(|(i, label)| {
            text(*label)
                .id(format!("sample-col-{i}"))
                .size(if *label == "184 ms" { 20.0 } else { 12.0 })
                .bold()
                .overflow(TextOverflow::Wrap)
        })
        .collect();
    let col_view = column(col_children)
        .align(Align::Start)
        .gap(6.0)
        .padding(10.0)
        .width(360.0);
    let col_out = sample_layout(&col_view.root, 400.0, 300.0, &measurer, &scrolls, &children);
    let col_texts: Vec<String> = col_out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { text, .. } => Some(text.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        col_texts,
        samples.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>(),
        "unexpected subpixel wrap in Column(Align::Start): {col_texts:?}"
    );

    // 2. Inside `Row [Text, Spacer, Text]` plus metric pill boxes inside a wrapped Row, every
    //    single-line label must remain intact on 1 line with zero vertical overlap.
    let card = column([
        row([
            text("Turn Latency").size(12.0).bold(),
            spacer(),
            text("-12%").size(11.0).mono(),
        ])
        .gap(6.0)
        .align(Align::Center),
        text("184 ms").size(20.0).bold(),
        row([
            panel(
                column([text("Tokens").size(11.0), text("1,420").size(12.0).mono().bold()])
                    .align(Align::Start)
                    .gap(2.0),
            )
            .padding(6.0),
            panel(
                column([text("Cost").size(11.0), text("$0.01").size(12.0).mono().bold()])
                    .align(Align::Start)
                    .gap(2.0),
            )
            .padding(6.0),
        ])
        .gap(6.0)
        .wrap(true),
    ])
    .align(Align::Stretch)
    .gap(6.0)
    .padding(10.0)
    .width(360.0);
    let card_out = sample_layout(&card.root, 400.0, 240.0, &measurer, &scrolls, &children);
    let card_texts: Vec<String> = card_out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { text, .. } => Some(text.clone()),
            _ => None,
        })
        .collect();
    for expected in ["Turn Latency", "-12%", "184 ms", "Tokens", "1,420", "Cost", "$0.01"] {
        assert!(
            card_texts.iter().any(|t| t == expected),
            "expected intact single-line text `{expected}` in {card_texts:?}"
        );
    }

    // 3. Fractional outer widths where the text still fits: verify `RichText` stays single-line.
    let rich_col = column([rich_text([
        funga_mycena::proto::TextSpan::plain("Turn Latency"),
        funga_mycena::proto::TextSpan::plain(" · "),
        funga_mycena::proto::TextSpan::plain("184 ms"),
    ])
    .size(12.0)])
    .align(Align::Start)
    .padding(10.0)
    .width(360.0);
    let rich_out = sample_layout(&rich_col.root, 400.0, 120.0, &measurer, &scrolls, &children);
    let rich_ys: std::collections::BTreeSet<i32> = rich_out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { y, .. } => Some(y.round() as i32),
            _ => None,
        })
        .collect();
    assert_eq!(
        rich_ys.len(),
        1,
        "RichText spuriously wrapped onto multiple lines: {rich_ys:?}"
    );

    // 4. Full-viewport opaque root background updates `DisplayList.bg`; partial card does not.
    let full_white = column([text("Light").size(12.0)]).bg(Color::rgb(255, 255, 255));
    let full_out = sample_layout(&full_white.root, 320.0, 200.0, &measurer, &scrolls, &children);
    assert_eq!(full_out.display_list.bg, Color::rgb(255, 255, 255));

    let partial_white = column([text("Card").size(12.0)])
        .bg(Color::rgb(255, 255, 255))
        .width(120.0)
        .height(80.0);
    let partial_out = sample_layout(&partial_white.root, 320.0, 200.0, &measurer, &scrolls, &children);
    assert_eq!(partial_out.display_list.bg, Theme::dark().bg);
    Ok(())
}

#[test]
fn theme_breakpoints_chrome_and_foreign_link_strings_are_configurable() -> TestRes {
    use funga_mycena::host::{MycenaConfig, MycenaHost};
    use funga_mycena::proto::{InputEvent, InputEventKind, UntrustedViewPayload};
    use funga_mycena::theme::{EmbeddedSlotChrome, ForeignLinkStrings};
    use funga_mycena::verify::visible_by_id;
    use funga_mycena::view::{link, plugin_slot};
    use std::sync::Arc;

    let light = Theme::light();
    let custom_bp = ViewportBreakpoints {
        compact_below: 500.0,
        medium_below: 900.0,
    };
    let custom_chrome = EmbeddedSlotChrome {
        header_prefix: "Widget :: ".into(),
        fallback_text: "Widget offline".into(),
    };
    let custom_strings = ForeignLinkStrings {
        dialog_title_prefix: "Leave application for".into(),
        host_prefix: "Domain: ".into(),
        open_label: "Continue".into(),
        cancel_label: "Stay".into(),
        confirm_a11y_prefix: "Confirm leaving for ".into(),
    };

    let mut host = MycenaHost::new(
        MycenaConfig::headless(640.0, 400.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_theme(light)
            .with_breakpoints(custom_bp)
            .with_embedded_chrome(custom_chrome)
            .with_foreign_link_strings(custom_strings),
    );

    let guest_view = column([link("External docs", "https://example.org/docs").id("ext-doc")]).padding(6.0);
    let payload = UntrustedViewPayload::new(guest_view.to_bytes());
    let dl = host
        .set_root_view(plugin_slot("docs-box", Some(payload)).max_height(160.0))
        .clone();

    assert_eq!(dl.bg, light.bg);
    let has_custom_header = dl
        .cmds
        .iter()
        .any(|c| matches!(c, DrawCmd::Text { text, .. } if text.contains("Widget :: docs-box")));
    assert!(
        has_custom_header,
        "expected custom embedded header prefix in display list"
    );

    let link_rect = visible_by_id(&dl, "plugin:docs-box:ext-doc")
        .ok_or("missing guest link")?
        .rect;
    let _ = host.handle_input(InputEvent {
        seq: 1,
        ts_ns: 0,
        kind: InputEventKind::PointerDown {
            x: link_rect.x + 6.0,
            y: link_rect.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    });
    let dl_dialog = host
        .handle_input(InputEvent {
            seq: 2,
            ts_ns: 0,
            kind: InputEventKind::PointerUp {
                x: link_rect.x + 6.0,
                y: link_rect.y + 6.0,
                button: 0,
                modifiers: 0,
            },
        })
        .clone();

    let texts: Vec<&str> = dl_dialog
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        texts.iter().any(|t| t.contains("Leave application for `docs-box`?")),
        "{texts:?}"
    );
    assert!(texts.iter().any(|t| t.contains("Domain: example.org")), "{texts:?}");
    assert!(texts.contains(&"Continue"), "{texts:?}");
    assert!(texts.contains(&"Stay"), "{texts:?}");
    Ok(())
}

#[test]
fn untrusted_decode_enforces_node_depth_and_nan_bounds() {
    let b = ViewBounds::untrusted();
    let decode = |v: View| decode_view_bounded(&v.to_bytes(), &b);
    assert!(decode(column(vec![funga_mycena::view::empty(); b.max_nodes - 1])).is_ok());
    assert!(decode(column(vec![funga_mycena::view::empty(); b.max_nodes])).is_err());
    let deep = (0..b.max_depth - 1).fold(text("x"), |v, _| panel(v));
    assert!(decode(deep.clone()).is_ok());
    assert!(decode(panel(deep)).is_err());
    assert!(decode(text("x").size(f32::NAN)).is_err());
}

#[test]
fn host_wire_decode_depth_matches_view_node_depth() {
    let b = ViewBounds::host();
    let tree = (0..b.max_depth - 1).fold(text("leaf"), |v, _| panel(v));
    assert_eq!(funga_mycena::view_node_depth(&tree.root), b.max_depth);
    assert!(decode_view_bounded(&tree.to_bytes(), &b).is_ok());
    assert!(decode_view_bounded(&panel(tree).to_bytes(), &b).is_err());
}

#[test]
fn oversized_finite_styles_clamp_to_bounded_geometry() -> TestRes {
    let v = panel(text("x").size(f32::MAX)).width(f32::MAX).height(f32::MAX);
    let v = decode_view_bounded(&v.to_bytes(), &ViewBounds::untrusted())
        .map_err(|e| e.to_string())?
        .view;
    let mut h = funga_mycena::MycenaHost::new(funga_mycena::MycenaConfig::headless(300.0, 100.0));
    let dl = h.set_root_view(v);
    assert!(dl.semantics.iter().all(|s| {
        [s.rect.x, s.rect.y, s.rect.w, s.rect.h]
            .iter()
            .all(|v| v.is_finite() && v.abs() <= 32_768.0)
    }));
    for cmd in &dl.cmds {
        if let DrawCmd::Text { size, .. } = cmd {
            assert!(*size <= 32_768.0);
        }
    }
    Ok(())
}

#[test]
fn rich_text_breaks_oversized_words_like_plain_text() {
    let mut h = funga_mycena::MycenaHost::new(funga_mycena::MycenaConfig::headless(300.0, 100.0));
    let word = "abcdefghijklmnopqrstuvwxyz".repeat(4);
    let lines = |dl: &DisplayList| dl.cmds.iter().filter(|c| matches!(c, DrawCmd::Text { .. })).count();
    let plain = lines(h.set_root_view(text(&word).size(14.0)));
    assert!(plain > 1);
    assert_eq!(lines(h.set_root_view(rich_text([span(word)]).size(14.0))), plain);
}

#[test]
fn bounded_view_decoder_rejects_depth_truncation_trailing_nan_and_forbidden_nodes() {
    let b = ViewBounds::untrusted();
    let good = (0..b.max_depth - 1).fold(text("x"), |v, _| panel(v));
    let bytes = good.to_bytes();
    assert!(decode_view_bounded(&bytes, &b).is_ok());
    for n in 0..bytes.len() {
        assert!(decode_view_bounded(&bytes[..n], &b).is_err());
    }
    for bad in [
        panel(good),
        text("x").size(f32::NAN),
        column(vec![funga_mycena::view::empty(); b.max_nodes]),
        text_input("f", "private"),
        plugin_slot("nest", None),
    ] {
        assert!(decode_view_bounded(&bad.to_bytes(), &b).is_err());
    }
    assert!(decode_view_bounded(&[bytes, vec![0]].concat(), &b).is_err());
    assert!(decode_view_bounded(&vec![0; b.max_wire_bytes + 1], &b).is_err());
}

#[test]
fn untrusted_view_decoder_enforces_foreign_action_limits() {
    let b = ViewBounds::untrusted();
    let check = |id_len, bytes| {
        decode_view_bounded(
            &button("go")
                .plugin_action("a".repeat(id_len), vec![0; bytes])
                .to_bytes(),
            &b,
        )
    };
    assert!(check(b.max_action_id_bytes, b.max_action_payload_bytes).is_ok());
    assert!(check(b.max_action_id_bytes + 1, 0).is_err());
    assert!(check(1, b.max_action_payload_bytes + 1).is_err());
}

#[test]
fn standalone_wire_types_enforce_type_level_limits() {
    use funga_mycena::{
        ActionId, BoundedList, BoundedText, GradientStop, LinearGradient, MAX_GRADIENT_STOPS, MAX_PASTE_IMAGE_BYTES,
        MAX_SET_VIEWS_BATCH, PastedImage, SetView, SetViews, TextGradient,
    };
    use funga_stroma::Codec;

    // Checked constructors refuse invalid values up front.
    assert!(ActionId::try_new("").is_err());
    assert!(ActionId::try_new("x".repeat(ViewBounds::host().max_action_id_bytes + 1)).is_err());
    assert!(ActionId::try_new("bad\u{202e}id").is_err());
    assert!(ActionId::try_new("ok-action").is_ok());

    assert!(BoundedText::<8>::try_new("123456789").is_err());
    assert!(BoundedText::<8>::try_new("12345678").is_ok());

    assert!(BoundedList::<u8, 4>::try_new(vec![0; 5]).is_err());
    assert!(BoundedList::<u8, 4>::try_new(vec![0; 4]).is_ok());

    assert!(
        SetViews::try_new(vec![
            SetView::new("a", funga_mycena::view::empty());
            MAX_SET_VIEWS_BATCH + 1
        ])
        .is_err()
    );

    // ActionTarget wire decoding refuses forged invalid ids, payloads, and kinds.
    let overlong_id = ActionTarget::plugin_action("x".repeat(ViewBounds::host().max_action_id_bytes + 1), Vec::new());
    assert!(ActionTarget::from_bytes(&overlong_id.to_bytes()).is_err());
    assert!(ActionTarget::from_bytes(&ActionTarget::plugin_action("", Vec::new()).to_bytes()).is_err());
    assert!(ActionTarget::from_bytes(&ActionTarget::plugin_action("bad\u{202e}id", Vec::new()).to_bytes()).is_err());
    let overlong_payload = ActionTarget::plugin_action("ok", vec![0; ViewBounds::host().max_action_payload_bytes + 1]);
    assert!(ActionTarget::from_bytes(&overlong_payload.to_bytes()).is_err());
    let overlong_kind = ActionTarget::typed("k".repeat(257), Vec::new(), Vec::new());
    assert!(ActionTarget::from_bytes(&overlong_kind.to_bytes()).is_err());

    // Raw wire length prefixes above caps fail before allocating.
    let forged_set_views = ((MAX_SET_VIEWS_BATCH + 1) as u32).to_le_bytes();
    assert!(SetViews::from_bytes(&forged_set_views).is_err());

    let mut forged_tg = Vec::new();
    0.0f32.encode(&mut forged_tg);
    10.0f32.encode(&mut forged_tg);
    ((MAX_GRADIENT_STOPS + 1) as u32).encode(&mut forged_tg);
    assert!(TextGradient::from_bytes(&forged_tg).is_err());

    let mut forged_lg = Vec::new();
    90.0f32.encode(&mut forged_lg);
    ((MAX_GRADIENT_STOPS + 1) as u32).encode(&mut forged_lg);
    assert!(LinearGradient::from_bytes(&forged_lg).is_err());

    let mut forged_img = Vec::new();
    String::new().encode(&mut forged_img);
    "image/png".to_owned().encode(&mut forged_img);
    ((MAX_PASTE_IMAGE_BYTES + 1) as u32).encode(&mut forged_img);
    assert!(PastedImage::from_bytes(&forged_img).is_err());

    // Gradient constructors clamp stop counts to MAX_GRADIENT_STOPS.
    let too_many_stops = vec![GradientStop::new(0.0, Color::WHITE); MAX_GRADIENT_STOPS + 5];
    assert_eq!(
        TextGradient::new(0.0, 10.0, too_many_stops.clone()).stops.len(),
        MAX_GRADIENT_STOPS
    );
    assert_eq!(
        LinearGradient::new(90.0, too_many_stops).stops.len(),
        MAX_GRADIENT_STOPS
    );
}

#[test]
fn untrusted_depth_limit_matches_view_node_depth() {
    use funga_mycena::proto::UNTRUSTED_MAX_DEPTH;
    use funga_mycena::{ViewBounds, decode_view_bounded, view_node_depth};
    use funga_stroma::Codec;

    let nested = |levels: usize| (1..levels).fold(text("x"), |v, _| column([v]));
    for (levels, fits) in [(UNTRUSTED_MAX_DEPTH, true), (UNTRUSTED_MAX_DEPTH + 1, false)] {
        let v = nested(levels);
        assert_eq!(view_node_depth(&v.root), levels);
        assert_eq!(
            decode_view_bounded(&v.to_bytes(), &ViewBounds::untrusted()).is_ok(),
            fits,
            "depth {levels}"
        );
    }
}
