//! Host fault, security, overlay isolation, URL parsing, and selection regression tests.

#[path = "support/fonts.rs"]
#[allow(dead_code)]
mod fonts;

use funga_mycena::color::Color;
use funga_mycena::font::{FixedFallbackMeasurer, FontBundle, FontMeasurer, TextMeasurer, TextStyle};
use funga_mycena::host::{ActionRegistry, MOD_CTRL, MOD_SHIFT, MycenaConfig, MycenaHost, parse_safe_link_url};
use funga_mycena::layout::{DEFAULT_PLUGIN_SLOT_MAX_HEIGHT_PX, LayoutExtras, LayoutInput, layout_with_extras};
use funga_mycena::motion::{EasingCurve, ManualClock, TransitionProperty, stepped_pulse_state};
use funga_mycena::overlay::{OverlayAlign, OverlayKind, OverlaySide};
use funga_mycena::proto::{
    BorderStyle, CursorShape, DisplayList, DragEvent, DrawCmd, FontFamily, FontWeight, GradientStop, HOST_MAX_DEPTH,
    IconShape, InputEvent, InputEventKind, LinearGradient, LinkClick, MotionLoop, Rect, ScrollAxis, StyleOverride,
    StyleState, TextGradient, UNTRUSTED_MAX_WIRE_BYTES, UntrustedViewPayload, ViewBounds, view_node_depth,
};
use funga_mycena::raster::CpuRasterizer;
use funga_mycena::selection::{
    MAX_SELECTION_COPY_BYTES, SelectableBlock, SelectableLine, SelectableOrderKey, SelectionPoint, TextSelection,
    byte_offset_in_line, compute_selection_highlights, extract_selected_text, word_range_at,
};
use funga_mycena::verify::visible_by_id;
use funga_mycena::view::{
    button, child, column, divider, dot, icon_named, link, overlay, panel, plugin_slot, rich_text, row, scroll,
    spacer_px, span, stack, text, text_input, virtual_list,
};
use funga_stroma::{
    Codec, Face, In, InKind, Key, Kind, Plugin, Read, RequestKind, Runtime, Setup, SetupError, StateKind, StateOut, To,
};
use std::collections::BTreeMap;
use std::sync::Arc;

type TestRes = Result<(), String>;

fn load_dejavu_bundle() -> Result<FontBundle, String> {
    Ok(fonts::load_test_fonts())
}

fn ev(seq: u64, kind: InputEventKind) -> InputEvent {
    InputEvent {
        seq,
        ts_ns: seq.saturating_mul(1_000_000),
        kind,
    }
}

// =========================================================================

#[test]
fn plugin_nodes_decorations_and_animations_never_paint_above_host_overlays() -> TestRes {
    let fonts = load_dejavu_bundle()?;
    let measurer = Arc::new(FontMeasurer::from_bundle(&fonts).map_err(|e| e.to_string())?);
    let clock = ManualClock::new(0);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(640.0, 400.0)
            .with_measurer(measurer)
            .with_clock(clock.clone()),
    );
    host.register_host_icon(
        "star",
        IconShape::stroke(vec![
            "M 12 2 L 15 9 L 22 9 L 16 14 L 18 21 L 12 17 L 6 21 L 8 14 L 2 9 L 9 9 Z".into(),
        ]),
    );

    // Plugin with link + large red animated panel.
    let rogue_red = Color::rgb(255, 0, 0);
    let plugin_view = column([
        link("Click evil link", "https://evil.example/phish").id("p-lnk"),
        panel(text("big anim").color(rogue_red))
            .id("p-ring")
            .width(500.0)
            .height(200.0)
            .bg(rogue_red)
            .animate(MotionLoop::Pulse {
                period_ms: 900,
                steps: 12,
                min_opacity: 0.4,
                max_opacity: 1.0,
            }),
        panel(text("Animated plugin label").color(rogue_red))
            .id("p-pulse")
            .animate(MotionLoop::Pulse {
                period_ms: 600,
                steps: 6,
                min_opacity: 0.5,
                max_opacity: 1.0,
            }),
    ])
    .padding(8.0)
    .gap(4.0);
    let payload = UntrustedViewPayload::new(plugin_view.to_bytes());

    let dl0 = host
        .set_root_view(
            plugin_slot("rogue-anim", Some(payload))
                .id("slot-anim")
                .max_height(320.0),
        )
        .clone();
    let link_rect = visible_by_id(&dl0, "plugin:rogue-anim:p-lnk")
        .ok_or("missing plugin link")?
        .rect;

    // Click the plugin link to open the host's "Open external link?" dialog.
    let _ = host.handle_input(ev(
        1,
        InputEventKind::PointerDown {
            x: link_rect.x + 8.0,
            y: link_rect.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let dl_dialog = host
        .handle_input(ev(
            2,
            InputEventKind::PointerUp {
                x: link_rect.x + 8.0,
                y: link_rect.y + 6.0,
                button: 0,
                modifiers: 0,
            },
        ))
        .clone();

    let dlg_sem =
        visible_by_id(&dl_dialog, "__mycena_foreign_link_dialog").ok_or("missing host foreign link dialog")?;
    let dlg_clip_idx = dl_dialog
        .cmds
        .iter()
        .position(|c| {
            matches!(
                c,
                DrawCmd::PushClip { x, y, w, h }
                    if (*x - dlg_sem.rect.x).abs() < 0.5
                        && (*y - dlg_sem.rect.y).abs() < 0.5
                        && (*w - dlg_sem.rect.w).abs() < 0.5
                        && (*h - dlg_sem.rect.h).abs() < 0.5
            )
        })
        .ok_or("missing host dialog PushClip in DisplayList::cmds")?;

    // Verify the plugin actually emitted red primitives BEFORE the dialog, and NOTHING belonging
    // to the plugin (red panels, rounded rects, text, circles, icons, gradients, borders, outlines)
    // appears at or after `dlg_clip_idx`.
    let is_red = |c: Color| c.r == 255 && c.g == 0 && c.b == 0 && c.a > 0;
    let has_red = |c: &DrawCmd| match c {
        DrawCmd::Rect { fill, .. } => is_red(*fill),
        DrawCmd::RoundedRect { fill, border_color, .. } => is_red(*fill) || is_red(*border_color),
        DrawCmd::Line { color, .. } | DrawCmd::StyledLine { color, .. } | DrawCmd::Icon { color, .. } => is_red(*color),
        DrawCmd::Circle { fill, border_color, .. } => is_red(*fill) || is_red(*border_color),
        DrawCmd::Text { color, gradient, .. } => {
            is_red(*color)
                || gradient
                    .as_ref()
                    .is_some_and(|g| g.stops.iter().any(|s| is_red(s.color)))
        }
        DrawCmd::LinearGradient { gradient, .. } => gradient.stops.iter().any(|s| is_red(s.color)),
        DrawCmd::BorderSides {
            top,
            right,
            bottom,
            left,
            ..
        } => [top, right, bottom, left]
            .into_iter()
            .flatten()
            .any(|b| is_red(b.color)),
        DrawCmd::Outline { outline, .. } => is_red(outline.color),
        _ => false,
    };
    let cmds_before_dialog = dl_dialog.cmds.get(..dlg_clip_idx).unwrap_or(&[]);
    assert!(
        cmds_before_dialog.iter().any(has_red),
        "fixture must emit red plugin primitives before the host link dialog"
    );
    let cmds_after_dialog = dl_dialog.cmds.get(dlg_clip_idx..).unwrap_or(&[]);
    let leaked_red_after_dialog = cmds_after_dialog.iter().any(has_red);
    assert!(
        !leaked_red_after_dialog,
        "plugin animation painted AFTER host link dialog (dlg_clip_idx={dlg_clip_idx}): cmds={:?}",
        cmds_after_dialog
    );

    // Also verify rasterized dialog has zero pure-red pixels anywhere strictly inside the dialog's
    // rounded rect (radius = 8.0, checking every pixel center inside the rounded shape).
    let mut raster = CpuRasterizer::new(&fonts).map_err(|e| e.to_string())?;
    let img = raster.render(&dl_dialog).map_err(|e| e.to_string())?;
    let x0 = (dlg_sem.rect.x.ceil().max(0.0) as u32).min(img.width);
    let y0 = (dlg_sem.rect.y.ceil().max(0.0) as u32).min(img.height);
    let x1 = (dlg_sem.rect.right().floor().max(0.0) as u32).min(img.width);
    let y1 = (dlg_sem.rect.bottom().floor().max(0.0) as u32).min(img.height);
    let corner_r = 9.0_f32;
    for py in y0..y1 {
        for px in x0..x1 {
            let fx = px as f32 + 0.5;
            let fy = py as f32 + 0.5;
            if fx < dlg_sem.rect.x + 1.0
                || fx > dlg_sem.rect.right() - 1.0
                || fy < dlg_sem.rect.y + 1.0
                || fy > dlg_sem.rect.bottom() - 1.0
            {
                continue;
            }
            let in_left = fx < dlg_sem.rect.x + corner_r;
            let in_right = fx > dlg_sem.rect.right() - corner_r;
            let in_top = fy < dlg_sem.rect.y + corner_r;
            let in_bottom = fy > dlg_sem.rect.bottom() - corner_r;
            if (in_left || in_right) && (in_top || in_bottom) {
                continue;
            }
            let off = ((py * img.width + px) * 4) as usize;
            let r = img.rgba.get(off).copied().unwrap_or(0);
            let g = img.rgba.get(off + 1).copied().unwrap_or(0);
            let b = img.rgba.get(off + 2).copied().unwrap_or(0);
            assert!(
                !(r > 200 && g < 40 && b < 40),
                "pure red plugin pixel ({r},{g},{b}) leaked onto host dialog {:?} at ({px},{py})",
                dlg_sem.rect
            );
        }
    }

    // Case 2: Every plugin-allowed node & decoration kind painted together while a host overlay is
    // open over the plugin slot — NONE may paint after the host overlay's PushClip.
    let marker_magenta = Color::rgb(255, 0, 255);
    let all_kinds_plugin = column([
        row([
            panel(text("Box text").id("pk-txt").color(marker_magenta))
                .id("pk-box")
                .bg(Color::rgb(255, 0, 250))
                .border(1.0, marker_magenta)
                .border_top(2.0, marker_magenta, BorderStyle::Solid)
                .outline(2.0, 1.0, marker_magenta, BorderStyle::Solid)
                .gradient(LinearGradient::new(
                    90.0,
                    vec![
                        GradientStop::new(0.0, marker_magenta),
                        GradientStop::new(1.0, Color::rgb(250, 0, 255)),
                    ],
                ))
                .tooltip("plugin tip", 0),
            rich_text([span("Rich ").color(marker_magenta), span("link").color(marker_magenta)])
                .id("pk-rich")
                .link_span(1, "https://example.org", Default::default())
                .link_always_underline(true),
            icon_named("star").size(16.0).color(marker_magenta),
            dot(6.0, marker_magenta),
            divider().color(marker_magenta),
            spacer_px(4.0),
        ])
        .group("pg")
        .when(
            StyleState::GroupHover("pg".into()),
            StyleOverride::new().bg(marker_magenta),
        )
        .selectable(true),
        stack([
            panel(text("Pulse A").color(marker_magenta))
                .id("pk-pulse-a")
                .animate(MotionLoop::Pulse {
                    period_ms: 400,
                    steps: 8,
                    min_opacity: 0.4,
                    max_opacity: 1.0,
                }),
            panel(text("Pulse B").color(marker_magenta))
                .id("pk-pulse-b")
                .animate(MotionLoop::Pulse {
                    period_ms: 600,
                    steps: 6,
                    min_opacity: 0.5,
                    max_opacity: 1.0,
                }),
        ]),
        scroll(
            ScrollAxis::Y,
            "pk-scroll",
            column([text("Scrollable plugin line").color(marker_magenta)]),
        )
        .max_height(30.0),
    ])
    .padding(4.0)
    .gap(4.0);
    let all_payload = UntrustedViewPayload::new(all_kinds_plugin.to_bytes());

    let host_overlay_content = panel(text("Host Secure Dialog").color(Color::WHITE))
        .width(240.0)
        .height(100.0)
        .bg(Color::rgb(20, 40, 30))
        .padding(12.0);
    let root_with_overlay = column([
        overlay(
            button("Open").id("ov-anchor"),
            OverlaySide::Bottom,
            OverlayAlign::Start,
            Some(host_overlay_content),
        )
        .id("host-ov")
        .overlay_kind(OverlayKind::Dialog),
        plugin_slot("all-kinds", Some(all_payload.clone()))
            .id("slot-all")
            .max_height(260.0),
    ])
    .padding(8.0);

    // First mount without dialog to select plugin text, then open host dialog while hovering plugin tooltip.
    let root_no_overlay = column([
        button("Open").id("ov-anchor"),
        plugin_slot("all-kinds", Some(all_payload))
            .id("slot-all")
            .max_height(260.0),
    ])
    .padding(8.0);
    let dl_pre = host.set_root_view(root_no_overlay).clone();
    if let Some(ptxt) = visible_by_id(&dl_pre, "plugin:all-kinds:pk-txt") {
        let _ = host.handle_input(ev(
            7,
            InputEventKind::PointerDown {
                x: ptxt.rect.x + 1.0,
                y: ptxt.rect.y + 4.0,
                button: 0,
                modifiers: 0,
            },
        ));
        let _ = host.handle_input(ev(
            8,
            InputEventKind::PointerMove {
                x: ptxt.rect.right() - 1.0,
                y: ptxt.rect.y + 4.0,
            },
        ));
        let _ = host.handle_input(ev(
            9,
            InputEventKind::PointerUp {
                x: ptxt.rect.right() - 1.0,
                y: ptxt.rect.y + 4.0,
                button: 0,
                modifiers: 0,
            },
        ));
    }

    let dl_all = host.set_root_view(root_with_overlay).clone();
    // Hover over plugin box (triggers tooltip) and advance clock.
    if let Some(pbox) = visible_by_id(&dl_all, "plugin:all-kinds:pk-box") {
        let _ = host.handle_input(ev(
            10,
            InputEventKind::PointerMove {
                x: pbox.rect.x + 4.0,
                y: pbox.rect.y + 4.0,
            },
        ));
    }
    clock.advance_ms(600);
    let _ = host.tick();
    let dl_final = host.display_list().clone();

    let host_ov_sem = visible_by_id(&dl_final, "host-ov").ok_or("missing host-ov")?;
    let host_ov_clip = dl_final
        .cmds
        .iter()
        .position(|c| {
            matches!(
                c,
                DrawCmd::PushClip { x, y, w, h }
                    if (*x - host_ov_sem.rect.x).abs() < 0.5
                        && (*y - host_ov_sem.rect.y).abs() < 0.5
                        && (*w - host_ov_sem.rect.w).abs() < 0.5
                        && (*h - host_ov_sem.rect.h).abs() < 0.5
            )
        })
        .ok_or("missing host-ov PushClip")?;

    let is_magenta = |c: Color| c.r >= 240 && c.g == 0 && c.b >= 240 && c.a > 0;
    let is_sel_hl = |c: Color| c.r == 56 && c.g == 132 && c.b == 244 && c.a > 0;
    for (idx, cmd) in dl_final.cmds.iter().enumerate().skip(host_ov_clip) {
        let leaked = match cmd {
            DrawCmd::Rect { fill, .. } => is_magenta(*fill) || is_sel_hl(*fill),
            DrawCmd::RoundedRect { fill, border_color, .. } => is_magenta(*fill) || is_magenta(*border_color),
            DrawCmd::Line { color, .. } | DrawCmd::StyledLine { color, .. } | DrawCmd::Icon { color, .. } => {
                is_magenta(*color)
            }
            DrawCmd::Circle { fill, border_color, .. } => is_magenta(*fill) || is_magenta(*border_color),
            DrawCmd::Text {
                color, text, gradient, ..
            } => {
                is_magenta(*color)
                    || text.contains("plugin tip")
                    || gradient
                        .as_ref()
                        .is_some_and(|g| g.stops.iter().any(|s| is_magenta(s.color)))
            }
            DrawCmd::LinearGradient { gradient, .. } => gradient.stops.iter().any(|s| is_magenta(s.color)),
            DrawCmd::BorderSides {
                top,
                right,
                bottom,
                left,
                ..
            } => [top, right, bottom, left]
                .into_iter()
                .flatten()
                .any(|b| is_magenta(b.color)),
            DrawCmd::Outline { outline, .. } => is_magenta(outline.color),
            _ => false,
        };
        assert!(
            !leaked,
            "plugin draw command at idx={idx} painted AFTER host overlay PushClip at {host_ov_clip}: {cmd:?}"
        );
    }
    Ok(())
}

// =========================================================================

#[test]
fn reading_order_enters_fragments_and_virtual_lists_in_pre_order() -> TestRes {
    let clock = ManualClock::new(0);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(500.0, 400.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_clock(clock.clone()),
    );

    // root [text "AAAA", child("f"), text "ZZZZ"], f = text "MMMM".
    let _ = host.set_view("f", text("MMMM").id("frag-m"));
    let dl = host
        .set_root_view(
            column([text("AAAA").id("root-a"), child("f"), text("ZZZZ").id("root-z")])
                .selectable(true)
                .padding(10.0)
                .gap(8.0),
        )
        .clone();

    let ra = visible_by_id(&dl, "root-a").ok_or("missing root-a")?.rect;
    let rm = visible_by_id(&dl, "frag-m").ok_or("missing frag-m")?.rect;

    // Drag from start of "AAAA" to end of "MMMM".
    let _ = host.handle_input(ev(
        1,
        InputEventKind::PointerDown {
            x: ra.x + 1.0,
            y: ra.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        2,
        InputEventKind::PointerMove {
            x: rm.right() + 20.0,
            y: rm.y + 4.0,
        },
    ));
    let _ = host.handle_input(ev(
        3,
        InputEventKind::PointerUp {
            x: rm.right() + 20.0,
            y: rm.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        4,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert_eq!(
        host.clipboard(),
        "AAAA\nMMMM",
        "dragging from AAAA into child fragment MMMM must NOT include ZZZZ"
    );

    // Case 2: text before VirtualList, VirtualList rows, text after VirtualList.
    clock.advance_ms(1_000);
    let vlist = panel(virtual_list(
        "vl-ord",
        2,
        0,
        vec!["r0".into(), "r1".into()],
        vec![
            panel(text("ROW0").id("vl-r0")).height(24.0),
            panel(text("ROW1").id("vl-r1")).height(24.0),
        ],
    ))
    .height(60.0);
    let dl2 = host
        .set_root_view(
            column([text("HEADER").id("doc-hdr"), vlist, text("FOOTER").id("doc-ftr")])
                .selectable(true)
                .padding(10.0)
                .gap(8.0),
        )
        .clone();
    let rh = visible_by_id(&dl2, "doc-hdr").ok_or("missing doc-hdr")?.rect;
    let r0 = visible_by_id(&dl2, "vl-r0").ok_or("missing vl-r0")?.rect;
    let r1 = visible_by_id(&dl2, "vl-r1").ok_or("missing vl-r1")?.rect;
    let rf = visible_by_id(&dl2, "doc-ftr").ok_or("missing doc-ftr")?.rect;

    // Drag from HEADER into ROW0 -> must NOT include FOOTER!
    let _ = host.handle_input(ev(
        5,
        InputEventKind::PointerDown {
            x: rh.x + 1.0,
            y: rh.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        6,
        InputEventKind::PointerMove {
            x: r0.right() + 20.0,
            y: r0.y + 4.0,
        },
    ));
    let _ = host.handle_input(ev(
        7,
        InputEventKind::PointerUp {
            x: r0.right() + 20.0,
            y: r0.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        8,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert_eq!(
        host.clipboard(),
        "HEADER\nROW0",
        "dragging from HEADER into VirtualList ROW0 must NOT include FOOTER"
    );

    // Drag from ROW1 into FOOTER -> copies ROW1\nFOOTER!
    let _ = host.handle_input(ev(
        9,
        InputEventKind::PointerDown {
            x: r1.x + 1.0,
            y: r1.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        10,
        InputEventKind::PointerMove {
            x: rf.right() + 20.0,
            y: rf.y + 4.0,
        },
    ));
    let _ = host.handle_input(ev(
        11,
        InputEventKind::PointerUp {
            x: rf.right() + 20.0,
            y: rf.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        12,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert_eq!(
        host.clipboard(),
        "ROW1\nFOOTER",
        "dragging from VirtualList ROW1 into FOOTER must copy ROW1\\nFOOTER"
    );
    Ok(())
}

// =========================================================================

#[test]
fn tooltip_never_moves_focus_on_close() -> TestRes {
    let clock = ManualClock::new(0);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(500.0, 300.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_clock(clock.clone()),
    );

    let plugin_view = column([
        text("plug hint").id("p-tt").tooltip("plugin tip", 0),
        link("plug link", "https://example.org").id("p-link"),
    ])
    .padding(8.0)
    .gap(8.0);
    let payload = UntrustedViewPayload::new(plugin_view.to_bytes());

    let dl0 = host
        .set_root_view(
            column([
                text("hint me").id("tt").tooltip("hello", 0),
                plugin_slot("ext-tt", Some(payload)).max_height(120.0),
            ])
            .padding(16.0)
            .gap(16.0),
        )
        .clone();

    // 1. Hover text("hint me").tooltip("hello", 0), move away -> focus stays None.
    let tt_rect = visible_by_id(&dl0, "tt").ok_or("missing tt")?.rect;
    let _ = host.handle_input(ev(
        1,
        InputEventKind::PointerMove {
            x: tt_rect.x + 4.0,
            y: tt_rect.y + 4.0,
        },
    ));
    assert_eq!(host.focus_state().focused_id, None);
    let _ = host.handle_input(ev(2, InputEventKind::PointerMove { x: 450.0, y: 280.0 }));
    assert_eq!(
        host.focus_state().focused_id,
        None,
        "closing a tooltip must NEVER move focus onto its anchor"
    );

    // 2. Plugin link hover tooltip -> move away -> focus stays None (must not move into plugin!).
    let pl_rect = visible_by_id(&dl0, "plugin:ext-tt:p-link")
        .ok_or("missing plugin link")?
        .rect;
    let _ = host.handle_input(ev(
        3,
        InputEventKind::PointerMove {
            x: pl_rect.x + 4.0,
            y: pl_rect.y + 4.0,
        },
    ));
    let _ = host.handle_input(ev(4, InputEventKind::PointerMove { x: 450.0, y: 280.0 }));
    assert_eq!(
        host.focus_state().focused_id,
        None,
        "closing a plugin link tooltip must NEVER move focus into the plugin"
    );
    Ok(())
}

// =========================================================================

#[test]
fn focus_cleared_when_focused_element_removed() -> TestRes {
    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 200.0).with_measurer(Arc::new(FixedFallbackMeasurer)));
    let dl0 = host
        .set_root_view(column([panel(text("Focusable")).id("f").focusable(true).height(32.0)]).padding(10.0))
        .clone();
    let f_rect = visible_by_id(&dl0, "f").ok_or("missing f")?.rect;
    let _ = host.handle_input(ev(
        1,
        InputEventKind::PointerDown {
            x: f_rect.x + 4.0,
            y: f_rect.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("f"));

    // Remove element `f` -> focused_id MUST become None immediately.
    let _ = host.set_root_view(column([text("Other")]).padding(10.0));
    assert_eq!(
        host.focus_state().focused_id,
        None,
        "removing the focused element must clear focused_id"
    );

    // Mounting a brand-new element reusing id `f` later must NOT silently inherit focus.
    let _ = host.set_root_view(column([panel(text("New F")).id("f").focusable(true).height(32.0)]).padding(10.0));
    assert_eq!(
        host.focus_state().focused_id,
        None,
        "new element reusing removed id must not inherit cleared focus"
    );
    Ok(())
}

// =========================================================================

#[test]
fn transitions_inside_overlays_run() -> TestRes {
    let clock = ManualClock::new(0);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(500.0, 300.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_clock(clock.clone()),
    );
    let make_view = |bg: Color| {
        let ov_content = panel(text("Overlay Box"))
            .id("ov-anim-box")
            .width(120.0)
            .height(40.0)
            .bg(bg)
            .transition(TransitionProperty::Bg, 200, EasingCurve::Linear);
        column([overlay(
            button("Trigger").id("ov-trig"),
            OverlaySide::Bottom,
            OverlayAlign::Start,
            Some(ov_content),
        )
        .id("tr-ov")
        .overlay_kind(OverlayKind::Popover)])
        .padding(10.0)
    };

    let _ = host.set_root_view(make_view(Color::rgb(0, 0, 0)));
    let _ = host.set_root_view(make_view(Color::rgb(200, 200, 200)));
    assert!(
        host.next_wake_ms().is_some(),
        "transition inside overlay must arm a wakeup"
    );
    clock.advance_ms(100);
    assert!(host.tick(), "transition inside overlay must advance on tick");

    let dl = host.display_list();
    let has_mid_gray = dl.cmds.iter().any(|c| match c {
        DrawCmd::Rect { fill, .. } | DrawCmd::RoundedRect { fill, .. } => {
            (75..=125).contains(&fill.r) && (75..=125).contains(&fill.g) && (75..=125).contains(&fill.b)
        }
        _ => false,
    });
    assert!(
        has_mid_gray,
        "transition inside overlay must interpolate bg halfway at 100ms/200ms"
    );
    Ok(())
}

// =========================================================================

#[test]
fn overlays_closed_out_of_order_restore_focus_along_chain() -> TestRes {
    let mut host = MycenaHost::new(MycenaConfig::headless(600.0, 400.0).with_measurer(Arc::new(FixedFallbackMeasurer)));
    let make_view = |a_open: bool, b_open: bool| {
        let popover_a = panel(button("Item A1").id("a1").focusable(true))
            .width(140.0)
            .height(40.0)
            .bg(Color::rgb(40, 40, 40));
        let dialog_b = panel(button("Btn B1").id("b1").focusable(true))
            .width(160.0)
            .height(50.0)
            .bg(Color::rgb(50, 50, 50));
        column([
            overlay(
                button("Opener X").id("opener-x").focusable(true),
                OverlaySide::Bottom,
                OverlayAlign::Start,
                a_open.then_some(popover_a),
            )
            .id("ov-a")
            .overlay_kind(OverlayKind::Popover),
            // Overlay B is declared outside A (a sibling overlay).
            overlay(
                text("B anchor").id("b-anchor"),
                OverlaySide::Bottom,
                OverlayAlign::Start,
                b_open.then_some(dialog_b),
            )
            .id("ov-b")
            .overlay_kind(OverlayKind::Dialog),
        ])
        .padding(16.0)
        .gap(16.0)
    };

    // Start focused on opener-x.
    let _ = host.set_root_view(make_view(false, false));
    let _ = host.set_focus(Some("opener-x".into()));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("opener-x"));

    // Open A -> focus enters a1.
    let _ = host.set_root_view(make_view(true, false));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("a1"));

    // Open B while a1 is focused -> focus enters b1.
    let _ = host.set_root_view(make_view(true, true));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("b1"));

    // Close A FIRST while B remains open -> focus stays on b1.
    let _ = host.set_root_view(make_view(false, true));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("b1"));

    // Now close B -> focus MUST walk back along the saved chain and restore to opener-x!
    let _ = host.set_root_view(make_view(false, false));
    assert_eq!(
        host.focus_state().focused_id.as_deref(),
        Some("opener-x"),
        "closing overlays out of order must restore focus to opener-x"
    );
    Ok(())
}

// ========================================================================= Grapheme clusters

#[test]
fn grapheme_clusters_preserved_in_selection_and_text_input() -> TestRes {
    let fonts = load_dejavu_bundle()?;
    let measurer = Arc::new(FontMeasurer::from_bundle(&fonts).map_err(|e| e.to_string())?);

    // 1. word_range_at("cafe\u{301} x", 1) must include the combining acute accent -> (0, 6).
    let cafe = "cafe\u{301} x";
    assert_eq!(
        word_range_at(cafe, 1),
        (0, 6),
        "combining mark U+0301 must stay attached to word"
    );
    let family = "👨‍👩‍👧‍👦 ok";
    assert_eq!(
        word_range_at(family, 4),
        (0, "👨‍👩‍👧‍👦".len()),
        "ZWJ emoji sequence must never be split by word_range_at"
    );

    // 2. With DejaVu, clicking at 0.9 * advance('e') in "e\u{301}x" returns offset 3, not 1.
    let accented = "e\u{301}x";
    let e_adv = measurer.advance_char('e', 14.0, FontWeight::Regular, FontFamily::Sans);
    let line = SelectableLine {
        rect: Rect::new(0.0, 0.0, 100.0, 18.0),
        baseline_y: 14.0,
        text: accented.to_owned(),
        byte_start: 0,
        byte_end: accented.len(),
        size: 14.0,
        weight: FontWeight::Regular,
        family: FontFamily::Sans,
        italic: false,
        font_stack: Vec::new(),
        letter_spacing: 0.0,
        tabular_nums: false,
        cmd_index: Some(0),
    };
    let hit_hi = byte_offset_in_line(&line, 0.9 * e_adv, measurer.as_ref());
    assert_eq!(
        hit_hi, 3,
        "clicking at 0.9*advance('e') in \"e\\u{{301}}x\" must snap after combining mark (3), not 1"
    );
    let hit_lo = byte_offset_in_line(&line, 0.2 * e_adv, measurer.as_ref());
    assert_eq!(hit_lo, 0);

    // ZWJ emoji hit-test never returns an interior byte offset.
    let zwj_text = "👩\u{200D}🔬x";
    let zwj_len = "👩\u{200D}🔬".len();
    let zwj_line = SelectableLine {
        rect: Rect::new(0.0, 0.0, 100.0, 18.0),
        baseline_y: 14.0,
        text: zwj_text.to_owned(),
        byte_start: 0,
        byte_end: zwj_text.len(),
        size: 14.0,
        weight: FontWeight::Regular,
        family: FontFamily::Sans,
        italic: false,
        font_stack: Vec::new(),
        letter_spacing: 0.0,
        tabular_nums: false,
        cmd_index: Some(0),
    };
    for step in 0..=40 {
        let px = (step as f32) * 1.5;
        let off = byte_offset_in_line(&zwj_line, px, measurer.as_ref());
        assert!(
            off == 0 || off == zwj_len || off == zwj_text.len(),
            "hit-test on ZWJ emoji at px={px} landed at interior offset {off}"
        );
    }

    // 3. Highlight computation & copy snap interior offsets to grapheme boundaries.
    let blk = SelectableBlock {
        key: SelectableOrderKey::Document(0),
        owner_plugin_id: None,
        full_text: accented.to_owned(),
        lines: vec![line],
        bounds: Some(Rect::new(0.0, 0.0, 100.0, 18.0)),
        paint_order: 1,
        block_break_after: true,
    };
    let bad_sel = TextSelection {
        anchor: SelectionPoint::new(SelectableOrderKey::Document(0), 0),
        focus: SelectionPoint::new(SelectableOrderKey::Document(0), 1),
        owner_plugin_id: None,
    };
    let copied = extract_selected_text(&bad_sel, std::slice::from_ref(&blk), &BTreeMap::new());
    assert_eq!(copied.text, "");
    let hl = compute_selection_highlights(&bad_sel, &[blk], measurer.as_ref());
    assert!(hl.is_empty());

    // Copy byte cap (64 KiB) must NOT split a trailing grapheme cluster.
    let pad = "a".repeat(MAX_SELECTION_COPY_BYTES.saturating_sub(2));
    let capped_src = format!("{pad}e\u{301}");
    let cap_blk = SelectableBlock {
        key: SelectableOrderKey::Document(0),
        owner_plugin_id: None,
        full_text: capped_src.clone(),
        lines: Vec::new(),
        bounds: None,
        paint_order: 1,
        block_break_after: true,
    };
    let cap_sel = TextSelection {
        anchor: SelectionPoint::new(SelectableOrderKey::Document(0), 0),
        focus: SelectionPoint::new(SelectableOrderKey::Document(0), capped_src.len()),
        owner_plugin_id: None,
    };
    let cap_res = extract_selected_text(&cap_sel, &[cap_blk], &BTreeMap::new());
    assert!(cap_res.truncated);
    assert!(!cap_res.text.ends_with('e'));

    // 4. TextInput caret navigation (Left/Right/Shift/Ctrl-Word/Backspace/Delete) respects grapheme clusters!
    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 200.0).with_measurer(measurer));
    let initial = "cafe\u{301} 👩\u{200D}🔬";
    let _ = host.set_root_view(text_input("inp", initial));
    let _ = host.set_focus(Some("inp".into()));
    let _ = host.handle_input(ev(
        1,
        InputEventKind::KeyDown {
            key: "ArrowLeft".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert_eq!(host.focus_state().caret_byte, "cafe\u{301} ".len());
    let _ = host.handle_input(ev(
        2,
        InputEventKind::KeyDown {
            key: "ArrowRight".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    let _ = host.handle_input(ev(
        3,
        InputEventKind::KeyDown {
            key: "Backspace".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert_eq!(host.input_value("inp"), Some("cafe\u{301} "));
    let _ = host.handle_input(ev(
        4,
        InputEventKind::KeyDown {
            key: "Backspace".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    let _ = host.handle_input(ev(
        5,
        InputEventKind::KeyDown {
            key: "Backspace".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert_eq!(host.input_value("inp"), Some("caf"));

    let _ = host.set_root_view(text_input("inp2", "cafe\u{301} z"));
    let _ = host.set_focus(Some("inp2".into()));
    let _ = host.handle_input(ev(
        6,
        InputEventKind::KeyDown {
            key: "Home".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    let _ = host.handle_input(ev(
        7,
        InputEventKind::KeyDown {
            key: "ArrowRight".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert_eq!(host.focus_state().caret_byte, 6);
    let _ = host.handle_input(ev(
        8,
        InputEventKind::KeyDown {
            key: "Home".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    for s in 9..=11 {
        let _ = host.handle_input(ev(
            s,
            InputEventKind::KeyDown {
                key: "ArrowRight".into(),
                modifiers: 0,
                repeat: false,
            },
        ));
    }
    let _ = host.handle_input(ev(
        12,
        InputEventKind::KeyDown {
            key: "Delete".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert_eq!(host.input_value("inp2"), Some("caf z"));

    let _ = host.set_root_view(text_input("inp3", "a👩\u{200D}🔬"));
    let _ = host.set_focus(Some("inp3".into()));
    let _ = host.handle_input(ev(
        13,
        InputEventKind::KeyDown {
            key: "ArrowLeft".into(),
            modifiers: MOD_SHIFT,
            repeat: false,
        },
    ));
    let _ = host.handle_input(ev(
        14,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert_eq!(host.clipboard(), "👩\u{200D}🔬");
    Ok(())
}

// =========================================================================

#[test]
fn virtual_row_cache_keyed_by_item_key_cleared_on_selection_start_and_multi_text_row() -> TestRes {
    let clock = ManualClock::new(0);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(500.0, 200.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_clock(clock.clone()),
    );

    let make_conv = |prefix: &str, first: u64, count: usize| {
        let keys: Vec<String> = (0..count).map(|i| format!("{prefix}-k-{}", first + i as u64)).collect();
        let items: Vec<_> = (0..count)
            .map(|i| {
                let idx = first + i as u64;
                column([
                    text(format!("{prefix} Title {idx}")).size(14.0).id(format!("t-{idx}")),
                    text(format!("{prefix} Body {idx}")).size(14.0).id(format!("b-{idx}")),
                ])
                .height(48.0)
            })
            .collect();
        panel(virtual_list("feed-vl", 30, first, keys, items))
            .height(144.0)
            .selectable(true)
    };

    // Populate conversation A while NO selection is active, then switch to conversation B.
    let _ = host.set_root_view(make_conv("ConvA", 0, 10));
    let _ = host.jump_to_top("feed-vl");

    // Select from ConvB row 0's SECOND text ("ConvB Body 0" byte 6 -> "Body 0"), slide slice to 5..15,
    // extend selection to row 6's Title!
    let _ = host.set_root_view(make_conv("ConvB", 0, 10));
    let dl_b0 = host.jump_to_top("feed-vl").clone();
    let b0 = visible_by_id(&dl_b0, "b-0").ok_or("missing b-0")?.rect;
    let prefix_w = FixedFallbackMeasurer.measure_width("ConvB ", 14.0, FontWeight::Regular, FontFamily::Sans);
    let _ = host.handle_input(ev(
        1,
        InputEventKind::PointerDown {
            x: b0.x + prefix_w + 0.5,
            y: b0.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.set_root_view(make_conv("ConvB", 5, 10));
    let dl_b5 = host.jump_to_top("feed-vl").clone();
    let t6 = visible_by_id(&dl_b5, "t-6").ok_or("missing t-6")?.rect;
    let _ = host.handle_input(ev(
        2,
        InputEventKind::PointerMove {
            x: t6.right() + 20.0,
            y: t6.y + 4.0,
        },
    ));
    let _ = host.handle_input(ev(
        3,
        InputEventKind::PointerUp {
            x: t6.right() + 20.0,
            y: t6.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        4,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    let clip = host.clipboard().to_owned();
    assert!(
        !clip.contains("ConvA"),
        "switched conversation must NEVER copy stale ConvA text: {clip:?}"
    );
    assert!(
        clip.starts_with("Body 0\nConvB Title 1"),
        "multi-text cached start row must slice local_index 1 ('Body 0'), not Title 0: {clip:?}"
    );

    // Case 2: Mid-selection conversation switch invalidates cached ConvB rows on key mismatch!
    let _ = host.set_root_view(make_conv("ConvC", 5, 10));
    let _ = host.handle_input(ev(
        5,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert!(
        !host.clipboard().contains("ConvB"),
        "switching conversation mid-selection must invalidate stale cached rows: {:?}",
        host.clipboard()
    );
    Ok(())
}

// =========================================================================

#[test]
fn selection_respects_text_styling_collapsed_spaces_and_ellipsis() -> TestRes {
    let fonts = load_dejavu_bundle()?;
    let measurer = Arc::new(FontMeasurer::from_bundle(&fonts).map_err(|e| e.to_string())?);
    let clock = ManualClock::new(0);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(500.0, 260.0)
            .with_measurer(measurer.clone())
            .with_clock(clock.clone()),
    );

    // letter_spacing(10.0) — clicking at styled offset of 'C' selects "CD", not "".
    let ls = 10.0_f32;
    let dl_ls = host
        .set_root_view(
            column([text("ABCD").id("ls-txt").size(14.0).letter_spacing(ls)])
                .selectable(true)
                .padding(10.0),
        )
        .clone();
    let r_ls = visible_by_id(&dl_ls, "ls-txt").ok_or("missing ls-txt")?.rect;
    let ts = TextStyle {
        weight: FontWeight::Regular,
        family: FontFamily::Sans,
        italic: false,
        font_stack: &[],
        letter_spacing: ls,
        tabular_nums: false,
    };
    let styled_ab = measurer.measure_width_styled("AB", 14.0, ts);
    let _ = host.handle_input(ev(
        1,
        InputEventKind::PointerDown {
            x: r_ls.x + styled_ab + 1.0,
            y: r_ls.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        2,
        InputEventKind::PointerMove {
            x: r_ls.right() + 40.0,
            y: r_ls.y + 6.0,
        },
    ));
    let _ = host.handle_input(ev(
        3,
        InputEventKind::PointerUp {
            x: r_ls.right() + 40.0,
            y: r_ls.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        4,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert_eq!(
        host.clipboard(),
        "CD",
        "selection hit-testing must respect letter_spacing"
    );

    let sel_fill = funga_mycena::theme::Theme::dark().selection;
    let hl_x = host
        .display_list()
        .cmds
        .iter()
        .find_map(|c| match c {
            DrawCmd::Rect { x, fill, .. } if *fill == sel_fill => Some(*x),
            _ => None,
        })
        .ok_or("missing highlight rect for letter_spacing text")?;
    assert!(
        (hl_x - (r_ls.x + styled_ab)).abs() <= 2.0,
        "highlight x ({hl_x}) must match styled prefix width ({})",
        r_ls.x + styled_ab
    );

    // Case 2: collapsed whitespace ("a   b" rendered as "a b") and ellipsized text.
    clock.advance_ms(1_000);
    let dl_ce = host
        .set_root_view(
            column([
                text("a   b").id("coll-txt").size(14.0),
                panel(text("Supercalifragilistic").id("ell-txt").size(14.0).ellipsis()).width(55.0),
            ])
            .selectable(true)
            .padding(10.0)
            .gap(12.0),
        )
        .clone();
    let r_coll = visible_by_id(&dl_ce, "coll-txt").ok_or("missing coll-txt")?.rect;
    let a_sp_w = measurer.measure_width("a ", 14.0, FontWeight::Regular, FontFamily::Sans);
    let _ = host.handle_input(ev(
        5,
        InputEventKind::PointerDown {
            x: r_coll.x + a_sp_w + 0.5,
            y: r_coll.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        6,
        InputEventKind::PointerMove {
            x: r_coll.right() + 20.0,
            y: r_coll.y + 6.0,
        },
    ));
    let _ = host.handle_input(ev(
        7,
        InputEventKind::PointerUp {
            x: r_coll.right() + 20.0,
            y: r_coll.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        8,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert_eq!(
        host.clipboard(),
        "b",
        "selecting 'b' in collapsed-whitespace \"a   b\" must copy \"b\""
    );

    clock.advance_ms(1_000);
    let r_ell = visible_by_id(&dl_ce, "ell-txt").ok_or("missing ell-txt")?.rect;
    let _ = host.handle_input(ev(
        9,
        InputEventKind::PointerDown {
            x: r_ell.x + 1.0,
            y: r_ell.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        10,
        InputEventKind::PointerMove {
            x: r_ell.right() + 20.0,
            y: r_ell.y + 6.0,
        },
    ));
    let _ = host.handle_input(ev(
        11,
        InputEventKind::PointerUp {
            x: r_ell.right() + 20.0,
            y: r_ell.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        12,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert_eq!(
        host.clipboard(),
        "Supercalifragilistic",
        "dragging across ellipsized line must select and copy full text cleanly"
    );
    Ok(())
}

// ========================================================================= Shared test plugin for press/drag

#[derive(Debug, Clone, PartialEq, Eq, Default, Codec)]
struct TestPressMsg(String);
impl Kind for TestPressMsg {
    const NAME: &'static str = "test/PressMsg@1";
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}
impl RequestKind for TestPressMsg {
    type Reply = ();
}
impl InKind for TestPressMsg {
    const IS_EVENT: bool = false;
}
#[derive(Debug, Clone, PartialEq, Eq, Default, Codec)]
struct TestPressLog(Vec<String>);
impl Kind for TestPressLog {
    const NAME: &'static str = "test/PressLog@1";
    type Key = ();
    type Shape = funga_stroma::StateShape;
}
impl StateKind for TestPressLog {
    type Backing = funga_stroma::SnapshotBacking;
}
impl StateOut for TestPressLog {}
#[derive(Face)]
struct TestPressFace {
    press: To<TestPressMsg>,
    drag: To<DragEvent>,
    link: To<LinkClick>,
    log: Read<TestPressLog>,
}
struct TestPressPlugin;
impl Plugin for TestPressPlugin {
    type Face = TestPressFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let press = s.message::<TestPressMsg>(());
        let drag = s.message::<DragEvent>(());
        let link = s.message::<LinkClick>(());
        let st = s.state::<TestPressLog>(());
        let _ = s
            .group(st)
            .on(press, |m: In<TestPressMsg>, log: &mut TestPressLog| {
                log.0.push(m.into_inner().0);
            })
            .on(drag, |m: In<DragEvent>, log: &mut TestPressLog| {
                log.0.push(format!("{:?}", m.into_inner().phase));
            })
            .on(link, |m: In<LinkClick>, log: &mut TestPressLog| {
                log.0.push(m.into_inner().target);
            })
            .finish();
        Ok(TestPressFace {
            press,
            drag,
            link,
            log: st.read_only(),
        })
    }
}

// =========================================================================

#[test]
fn hover_updates_after_wheel_and_view_change_without_pointer_move() -> TestRes {
    let rt = Runtime::stepped(19);
    let (_, face) = rt.add(TestPressPlugin, "scroll-press").map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(face.press);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(400.0, 200.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(reg.into_shared()),
    );
    let hov_bg = Color::rgb(70, 140, 210);
    let base_bg = Color::rgb(30, 34, 32);
    let rows: Vec<_> = (0..20)
        .map(|i| {
            button(format!("Row {i}"))
                .id(format!("row-{i}"))
                .height(24.0)
                .bg(base_bg)
                .sends(face.press, TestPressMsg(format!("r{i}")))
                .when(StyleState::Hover, StyleOverride::new().bg(hov_bg))
        })
        .collect();
    let _ = host.set_root_view(
        scroll(ScrollAxis::Y, "sb-scroll", column(rows))
            .height(120.0)
            .width(240.0),
    );

    // Move pointer to (50, 12) -> over row-0.
    let _ = host.handle_input(ev(1, InputEventKind::PointerMove { x: 50.0, y: 12.0 }));
    assert_eq!(host.focus_state().hovered_id.as_deref(), Some("row-0"));

    // Scroll down 48px (2 rows) WITHOUT moving the pointer -> row-2 is now under (50, 12)!
    let dl_after_wheel = host
        .handle_input(ev(
            2,
            InputEventKind::Wheel {
                x: 50.0,
                y: 12.0,
                delta_x: 0.0,
                delta_y: 48.0,
            },
        ))
        .clone();
    assert_eq!(
        host.focus_state().hovered_id.as_deref(),
        Some("row-2"),
        "wheel scroll under still pointer must update hovered_id to row-2"
    );
    let r2 = visible_by_id(&dl_after_wheel, "row-2").ok_or("missing row-2")?.rect;
    let r2_has_hov_bg = dl_after_wheel.cmds.iter().any(|c| match c {
        DrawCmd::Rect { x, y, fill, .. } | DrawCmd::RoundedRect { x, y, fill, .. } => {
            (*x - r2.x).abs() < 2.0 && (*y - r2.y).abs() < 2.0 && *fill == hov_bg
        }
        _ => false,
    });
    assert!(
        r2_has_hov_bg,
        "row-2 under still pointer after wheel must immediately render hover fill"
    );

    // View update swaps element under the still pointer without any PointerMove.
    let _ = host.set_root_view(
        column([button("Swapped Top")
            .id("swapped-top")
            .height(32.0)
            .sends(face.press, TestPressMsg("swap".into()))])
        .width(240.0),
    );
    assert_eq!(
        host.focus_state().hovered_id.as_deref(),
        Some("swapped-top"),
        "view update shifting content under still pointer must update hovered_id"
    );
    Ok(())
}

// =========================================================================

#[test]
fn drag_survives_handle_clipped_out_of_view_but_cancels_on_removal() -> TestRes {
    let rt = Runtime::stepped(17);
    let (_, face) = rt.add(TestPressPlugin, "clip-press").map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(face.drag);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(400.0, 200.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(reg.into_shared()),
    );
    let make_view = |include_handle: bool| {
        let mut kids = Vec::new();
        if include_handle {
            kids.push(
                panel(text("Drag Me"))
                    .id("dh-clip")
                    .height(28.0)
                    .on_drag(face.drag, "resize")
                    .drag_threshold(0.0),
            );
        }
        for i in 0..12 {
            kids.push(panel(text(format!("Filler {i}"))).height(30.0));
        }
        scroll(ScrollAxis::Y, "sb-drag", column(kids))
            .height(100.0)
            .width(240.0)
    };

    let dl0 = host.set_root_view(make_view(true)).clone();
    let dh = visible_by_id(&dl0, "dh-clip").ok_or("missing dh-clip")?.rect;
    let _ = host.handle_input(ev(
        1,
        InputEventKind::PointerDown {
            x: dh.x + 6.0,
            y: dh.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    assert!(host.has_active_drag(), "drag must be active after pointer down");

    // Scroll handle completely out of the ScrollBox clip -> drag MUST survive!
    let _ = host.handle_input(ev(
        2,
        InputEventKind::Wheel {
            x: 50.0,
            y: 50.0,
            delta_x: 0.0,
            delta_y: 120.0,
        },
    ));
    assert!(
        host.has_active_drag(),
        "clipping drag handle out of scroll viewport must NOT cancel an active drag"
    );

    // Removing the drag handle node from the view MUST cancel the drag!
    let _ = host.set_root_view(make_view(false));
    assert!(
        !host.has_active_drag(),
        "removing drag handle node from view must cancel active drag"
    );
    let _ = rt.run_until_idle(10_000);
    let log = face.log.get().map_err(|e| e.to_string())?.unwrap_or_default().0;
    assert_eq!(log, vec!["Start", "Cancel"]);
    Ok(())
}

// =========================================================================

#[test]
fn pointer_leave_clears_hover_and_touch_press_sets_then_clears_hover() -> TestRes {
    let rt = Runtime::stepped(23);
    let (_, face) = rt.add(TestPressPlugin, "overlay-press").map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(face.press);
    reg.register(face.drag);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(400.0, 200.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(reg.into_shared()),
    );
    let hov_bg = Color::rgb(90, 160, 230);
    let dl0 = host
        .set_root_view(
            column([
                button("Tap Me")
                    .id("tap-btn")
                    .height(30.0)
                    .sends(face.press, TestPressMsg("tap".into()))
                    .tooltip("Hint", 0)
                    .when(StyleState::Hover, StyleOverride::new().bg(hov_bg)),
                panel(text("Drag"))
                    .id("dh-leave")
                    .height(28.0)
                    .on_drag(face.drag, "move")
                    .drag_threshold(0.0),
            ])
            .padding(10.0)
            .gap(8.0),
        )
        .clone();

    let btn = visible_by_id(&dl0, "tap-btn").ok_or("missing tap-btn")?.rect;
    // 1. Touch tap with NO prior PointerMove: PointerDown sets hovered_id, PointerUp + PointerLeave clears hover & tooltip!
    let _ = host.handle_input(ev(
        1,
        InputEventKind::PointerDown {
            x: btn.x + 6.0,
            y: btn.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    assert_eq!(
        host.focus_state().hovered_id.as_deref(),
        Some("tap-btn"),
        "touch press without prior PointerMove must set hovered_id"
    );
    let _ = host.handle_input(ev(
        2,
        InputEventKind::PointerUp {
            x: btn.x + 6.0,
            y: btn.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let dl_left = host.handle_input(ev(3, InputEventKind::PointerLeave)).clone();
    assert_eq!(host.focus_state().hovered_id, None);
    assert_eq!(dl_left.cursor, CursorShape::Default);
    assert!(visible_by_id(&dl_left, "tooltip:tap-btn").is_none());

    // 2. PointerMove triggers hover + tooltip -> PointerLeave clears both, and codec roundtrips PointerLeave.
    let dl_hov = host
        .handle_input(ev(
            4,
            InputEventKind::PointerMove {
                x: btn.x + 6.0,
                y: btn.y + 6.0,
            },
        ))
        .clone();
    assert_eq!(host.focus_state().hovered_id.as_deref(), Some("tap-btn"));
    assert!(visible_by_id(&dl_hov, "tooltip:tap-btn").is_some());
    let dl_after_leave = host.handle_input(ev(5, InputEventKind::PointerLeave)).clone();
    assert_eq!(host.focus_state().hovered_id, None);
    assert!(visible_by_id(&dl_after_leave, "tooltip:tap-btn").is_none());

    // 3. PointerLeave during an active drag does NOT cancel the captured drag!
    let dh = visible_by_id(&dl0, "dh-leave").ok_or("missing dh-leave")?.rect;
    let _ = host.handle_input(ev(
        6,
        InputEventKind::PointerDown {
            x: dh.x + 6.0,
            y: dh.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    assert!(host.has_active_drag());
    let _ = host.handle_input(ev(7, InputEventKind::PointerLeave));
    assert!(
        host.has_active_drag(),
        "PointerLeave must NOT cancel an active captured drag"
    );

    // Codec roundtrip for new InputEventKind variants.
    for kind in [
        InputEventKind::PointerLeave,
        InputEventKind::WindowVisibility { visible: false },
        InputEventKind::WindowVisibility { visible: true },
    ] {
        let e = ev(99, kind);
        let bytes = e.to_bytes();
        let decoded = InputEvent::from_bytes(&bytes).map_err(|err| err.0)?;
        assert_eq!(decoded, e);
    }
    Ok(())
}

// ========================================================================= Keyboard focus & Enter/Space

#[test]
fn keyboard_focus_cycles_all_focusables_and_enter_space_activate() -> TestRes {
    let rt = Runtime::stepped(11);
    let (_, face) = rt.add(TestPressPlugin, "tp").map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(face.press);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(500.0, 300.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(reg.into_shared()),
    );
    let _ = host.set_root_view(
        column([
            panel(text("Focusable Panel")).id("p-foc").focusable(true).height(24.0),
            button("Run").id("b-run").sends(face.press, TestPressMsg("run".into())),
            text_input("ti-1", "hi"),
        ])
        .padding(10.0)
        .gap(8.0),
    );

    let _ = host.handle_input(ev(
        1,
        InputEventKind::KeyDown {
            key: "Tab".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("p-foc"));

    let _ = host.handle_input(ev(
        2,
        InputEventKind::KeyDown {
            key: "Tab".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("b-run"));

    // Enter and Space both activate the focused button!
    let _ = host.handle_input(ev(
        3,
        InputEventKind::KeyDown {
            key: "Enter".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    let _ = host.handle_input(ev(
        4,
        InputEventKind::KeyDown {
            key: " ".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    let _ = rt.run_until_idle(10_000);
    let log = face.log.get().map_err(|e| e.to_string())?.unwrap_or_default().0;
    assert_eq!(log, vec!["run", "run"]);

    let _ = host.handle_input(ev(
        5,
        InputEventKind::KeyDown {
            key: "Tab".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("ti-1"));

    // Shift+Tab steps backward to b-run.
    let _ = host.handle_input(ev(
        6,
        InputEventKind::KeyDown {
            key: "Tab".into(),
            modifiers: MOD_SHIFT,
            repeat: false,
        },
    ));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("b-run"));
    Ok(())
}

// ========================================================================= Hidden Window

#[test]
fn clipped_out_animations_no_wakeups_and_hidden_window_pauses() -> TestRes {
    let clock = ManualClock::new(0);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(400.0, 200.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_clock(clock.clone()),
    );

    // Pulse loop in row 18 of a VirtualList scrolled to row 0 (clipped out of view).
    let keys: Vec<String> = (0..20).map(|i| format!("k-{i}")).collect();
    let items: Vec<_> = (0..20)
        .map(|i| {
            if i == 18 {
                panel(text("Offscreen"))
                    .id("offscreen-pulse")
                    .animate(MotionLoop::Pulse {
                        period_ms: 600,
                        steps: 6,
                        min_opacity: 0.3,
                        max_opacity: 1.0,
                    })
                    .height(40.0)
            } else {
                panel(text(format!("Item {i}"))).height(40.0)
            }
        })
        .collect();
    let _ = host.set_root_view(panel(virtual_list("vl-vis", 20, 0, keys, items)).height(80.0));
    let _ = host.jump_to_top("vl-vis");
    assert_eq!(
        host.next_wake_ms(),
        None,
        "clipped-out animation inside VirtualList must arm zero wakeups"
    );

    // Visible pulse loop steps on host clock.
    let _ = host.set_root_view(
        column([panel(text("Working")).id("vis-pulse").animate(MotionLoop::Pulse {
            period_ms: 600,
            steps: 6,
            min_opacity: 0.3,
            max_opacity: 1.0,
        })])
        .padding(12.0)
        .gap(8.0),
    );
    assert!(host.next_wake_ms().is_some());
    let seq_before = host.display_list().frame_seq;
    let cmds_before = host.display_list().cmds.clone();

    clock.advance_ms(200);
    assert!(host.tick());
    assert!(host.display_list().frame_seq > seq_before);
    assert_ne!(host.display_list().cmds, cmds_before);

    // Hidden window stops all motion and wakeups, then resumes when visible again.
    let _ = host.handle_input(ev(1, InputEventKind::WindowVisibility { visible: false }));
    assert!(!host.window_visible());
    assert_eq!(
        host.next_wake_ms(),
        None,
        "hidden window must stop all scheduled motion wakeups"
    );
    let seq_hidden = host.display_list().frame_seq;
    clock.advance_ms(1_000);
    assert!(
        !host.tick(),
        "tick() while window is hidden must not advance motion or repaint"
    );
    assert_eq!(host.display_list().frame_seq, seq_hidden);

    let _ = host.handle_input(ev(2, InputEventKind::WindowVisibility { visible: true }));
    assert!(host.window_visible());
    assert!(
        host.next_wake_ms().is_some(),
        "making window visible again must restore motion wakeups"
    );
    clock.advance_ms(200);
    assert!(host.tick());
    assert!(host.display_list().frame_seq > seq_hidden);
    Ok(())
}

// ========================================================================= NaN opacity

#[test]
fn nan_opacity_never_panics() -> TestRes {
    let (a1, _) = stepped_pulse_state(100, 500, 10, f32::NAN, 1.0, false);
    assert!(a1.is_finite() && (0.0..=1.0).contains(&a1));
    let (a2, _) = stepped_pulse_state(100, 500, 10, 0.2, f32::NAN, false);
    assert!(a2.is_finite() && (0.0..=1.0).contains(&a2));
    let (a3, _) = stepped_pulse_state(100, 500, 10, 0.9, 0.1, false);
    assert!(a3.is_finite() && (0.0..=1.0).contains(&a3));

    let mut host = MycenaHost::new(MycenaConfig::headless(300.0, 200.0).with_measurer(Arc::new(FixedFallbackMeasurer)));
    let _ = host.set_root_view(panel(text("NaN Pulse")).animate(MotionLoop::Pulse {
        period_ms: 500,
        steps: 10,
        min_opacity: f32::NAN,
        max_opacity: 1.0,
    }));
    Ok(())
}

// ========================================================================= Link dialog 500ms & host first

#[test]
fn link_dialog_500ms_guard_and_host_shown_apart_first() -> TestRes {
    let clock = ManualClock::new(1_000);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(640.0, 400.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_clock(clock.clone()),
    );
    let spoof_url = "https://trusted.example.com@example.org/login?next=home";
    let plugin_view = column([link("Verify account", spoof_url).id("p-spoof")]).padding(8.0);
    let payload = UntrustedViewPayload::new(plugin_view.to_bytes());
    let dl0 = host
        .set_root_view(plugin_slot("ext-phish", Some(payload)).max_height(200.0))
        .clone();
    let lr = visible_by_id(&dl0, "plugin:ext-phish:p-spoof")
        .ok_or("missing plugin link")?
        .rect;

    let _ = host.handle_input(ev(
        1,
        InputEventKind::PointerDown {
            x: lr.x + 6.0,
            y: lr.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let dl_dlg = host
        .handle_input(ev(
            2,
            InputEventKind::PointerUp {
                x: lr.x + 6.0,
                y: lr.y + 6.0,
                button: 0,
                modifiers: 0,
            },
        ))
        .clone();
    assert_eq!(host.pending_foreign_link_target(), Some(spoof_url));

    // 1. Host part ("example.org", not "trusted.example.com") must be shown apart and before full URL
    //    inside the foreign-link confirmation dialog.
    let dlg_sem = visible_by_id(&dl_dlg, "__mycena_foreign_link_dialog").ok_or("missing foreign link dialog")?;
    let dlg_clip_idx = dl_dlg
        .cmds
        .iter()
        .position(|c| {
            matches!(
                c,
                DrawCmd::PushClip { x, y, w, h }
                    if (*x - dlg_sem.rect.x).abs() < 0.5
                        && (*y - dlg_sem.rect.y).abs() < 0.5
                        && (*w - dlg_sem.rect.w).abs() < 0.5
                        && (*h - dlg_sem.rect.h).abs() < 0.5
            )
        })
        .ok_or("missing foreign link dialog PushClip")?;
    let dlg_texts: Vec<&str> = dl_dlg
        .cmds
        .get(dlg_clip_idx..)
        .unwrap_or(&[])
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    let host_idx = dlg_texts
        .iter()
        .position(|t| t.contains("example.org") && !t.contains("trusted.example.com"))
        .ok_or_else(|| format!("host 'example.org' must be shown apart from userinfo: {dlg_texts:?}"))?;
    let full_idx = dlg_texts
        .iter()
        .position(|t| t.contains("trusted.example.com@example.org"))
        .ok_or_else(|| format!("full url missing from dialog: {dlg_texts:?}"))?;
    assert!(
        host_idx < full_idx,
        "host line ({host_idx}) must appear BEFORE full address ({full_idx})"
    );

    // 2. Clicking Open or pressing Enter in the first 500ms MUST be ignored!
    let open_rect = visible_by_id(&dl_dlg, "__mycena_foreign_link_open")
        .ok_or("missing open btn")?
        .rect;
    let _ = host.handle_input(ev(
        3,
        InputEventKind::PointerDown {
            x: open_rect.x + 4.0,
            y: open_rect.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        4,
        InputEventKind::PointerUp {
            x: open_rect.x + 4.0,
            y: open_rect.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    assert!(
        host.pending_foreign_link_target().is_some(),
        "Open click at 0ms must be ignored"
    );

    clock.advance_ms(499);
    let _ = host.set_focus(Some("__mycena_foreign_link_open".into()));
    let _ = host.handle_input(ev(
        5,
        InputEventKind::KeyDown {
            key: "Enter".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert!(
        host.pending_foreign_link_target().is_some(),
        "Enter on Open at 499ms must be ignored"
    );

    // 3. At 500ms, Open works!
    clock.advance_ms(1);
    let _ = host.tick();
    let _ = host.handle_input(ev(
        6,
        InputEventKind::PointerDown {
            x: open_rect.x + 4.0,
            y: open_rect.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        7,
        InputEventKind::PointerUp {
            x: open_rect.x + 4.0,
            y: open_rect.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    assert_eq!(
        host.pending_foreign_link_target(),
        None,
        "Open click at 500ms must confirm and close dialog"
    );
    Ok(())
}

// ========================================================================= Plugin tooltips

#[test]
fn plugin_tooltip_clamped_to_slot_and_enforces_min_delay() -> TestRes {
    let clock = ManualClock::new(0);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(640.0, 400.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_clock(clock.clone()),
    );
    let plugin_view = column([text("Edge").id("p-edge").tooltip(
        "Long plugin tooltip trying to escape the plugin slot onto host chrome",
        0,
    )])
    .padding(4.0);
    let payload = UntrustedViewPayload::new(plugin_view.to_bytes());
    let dl0 = host
        .set_root_view(
            column([
                panel(text("Host Header")).height(60.0),
                plugin_slot("p-clamp", Some(payload)).id("slot-tt").max_height(100.0),
            ])
            .padding(12.0),
        )
        .clone();

    let slot_rect = visible_by_id(&dl0, "slot-tt").ok_or("missing slot-tt")?.rect;
    let edge_rect = visible_by_id(&dl0, "plugin:p-clamp:p-edge")
        .ok_or("missing p-edge")?
        .rect;

    // Hover at t=0 -> MUST NOT appear immediately even though plugin asked for delay=0!
    let dl_h0 = host
        .handle_input(ev(
            1,
            InputEventKind::PointerMove {
                x: edge_rect.x + 4.0,
                y: edge_rect.y + 4.0,
            },
        ))
        .clone();
    assert!(
        visible_by_id(&dl_h0, "tooltip:plugin:p-clamp:p-edge").is_none(),
        "plugin tooltip with delay=0 must wait at least minimum delay"
    );
    clock.advance_ms(200);
    let _ = host.tick();
    assert!(
        visible_by_id(host.display_list(), "tooltip:plugin:p-clamp:p-edge").is_none(),
        "plugin tooltip must still not appear at 200ms"
    );

    // At 350ms, tooltip appears AND stays strictly inside its PluginSlot rect!
    clock.advance_ms(150);
    assert!(host.tick());
    let tt_rect = visible_by_id(host.display_list(), "tooltip:plugin:p-clamp:p-edge")
        .ok_or("plugin tooltip should appear after minimum delay")?
        .rect;
    assert!(
        tt_rect.x >= slot_rect.x - 0.5
            && tt_rect.y >= slot_rect.y + 24.0
            && tt_rect.right() <= slot_rect.right() + 0.5
            && tt_rect.bottom() <= slot_rect.bottom() + 0.5,
        "plugin tooltip {tt_rect:?} escaped its PluginSlot body {slot_rect:?}"
    );
    Ok(())
}

// Text gradient rasterization and roundtrip

#[test]
fn text_gradient_paints_through_glyph_mask_not_overlay_rect() -> TestRes {
    let fonts = load_dejavu_bundle()?;
    let measurer = Arc::new(FontMeasurer::from_bundle(&fonts).map_err(|e| e.to_string())?);
    let bg = Color::rgb(20, 20, 20);
    let base = Color::rgb(110, 110, 110);
    let peak = Color::rgb(255, 255, 255);
    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 120.0).with_bg(bg).with_measurer(measurer));
    let mut dl = host
        .set_root_view(column([text("Streaming plan steps").id("shim-g").size(18.0).color(base)]).padding(16.0))
        .clone();
    let srect = visible_by_id(&dl, "shim-g").ok_or("missing shim-g")?.rect;
    for cmd in &mut dl.cmds {
        if let DrawCmd::Text { gradient, .. } = cmd {
            *gradient = Some(TextGradient::new(
                srect.x,
                srect.right(),
                vec![
                    GradientStop::new(0.0, base),
                    GradientStop::new(0.5, peak),
                    GradientStop::new(1.0, base),
                ],
            ));
        }
    }

    // Binary & JSON roundtrip of DisplayList containing DrawCmd::Text with gradient.
    let bytes = dl.to_bytes();
    let decoded = DisplayList::from_bytes(&bytes).map_err(|e| e.0)?;
    assert_eq!(decoded, dl);
    let json = serde_json::to_string(&dl).map_err(|e| e.to_string())?;
    let from_json: DisplayList = serde_json::from_str(&json).map_err(|e| e.to_string())?;
    assert_eq!(from_json, dl);

    // Rasterize and verify:
    // 1. Pixels strictly above/between glyphs inside the text rect remain pure bg (20, 20, 20).
    // 2. Glyph pixels span a clear brightness contrast between peak (>200) and base (~110).
    let mut raster = CpuRasterizer::new(&fonts).map_err(|e| e.to_string())?;
    let img = raster.render(&dl).map_err(|e| e.to_string())?;
    let x0 = (srect.x.floor().max(0.0) as u32).min(img.width);
    let y0 = (srect.y.floor().max(0.0) as u32).min(img.height);
    let x1 = (srect.right().ceil().max(0.0) as u32).min(img.width);
    let y1 = (srect.bottom().ceil().max(0.0) as u32).min(img.height);

    let mut pure_bg_count = 0_usize;
    let mut bright_glyph_count = 0_usize;
    let mut dim_glyph_count = 0_usize;
    for py in y0..y1 {
        for px in x0..x1 {
            let off = ((py * img.width + px) * 4) as usize;
            let r = img.rgba.get(off).copied().unwrap_or(0);
            let g = img.rgba.get(off + 1).copied().unwrap_or(0);
            let b = img.rgba.get(off + 2).copied().unwrap_or(0);
            if r == 20 && g == 20 && b == 20 {
                pure_bg_count += 1;
            } else if r >= 200 && g >= 200 && b >= 200 {
                bright_glyph_count += 1;
            } else if (80..=140).contains(&r) {
                dim_glyph_count += 1;
            }
        }
    }
    assert!(
        pure_bg_count > 100,
        "background pixels inside gradient text label must stay pure bg (got {pure_bg_count})"
    );
    assert!(
        bright_glyph_count > 10 && dim_glyph_count > 10,
        "gradient text glyphs must show bright peak ({bright_glyph_count}) and base ({dim_glyph_count}) ink"
    );
    Ok(())
}

// ========================================================================= WHATWG URL parsing & host spoofing

#[test]
fn url_parsing_host_and_tooltip_security() -> TestRes {
    // 1. Unit matrix of every adversarial URL shape via WHATWG `url` parser.
    let valid_cases: &[(&str, &str, &str)] = &[
        // Backslash before @: browser treats `\` as path separator -> host MUST be evil.example!
        (
            "https://evil.example\\@trusted.example/login",
            "evil.example",
            "https://evil.example/@trusted.example/login",
        ),
        // Tabs and line breaks inside URL stripped per WHATWG rules.
        (
            "https://ev\til.ex\nample/pa\rth",
            "evil.example",
            "https://evil.example/path",
        ),
        // Single `@` userinfo spoof.
        (
            "https://trusted.example.com@example.org/login",
            "example.org",
            "https://trusted.example.com@example.org/login",
        ),
        // Several `@` symbols.
        (
            "https://a@b@example.org/x",
            "example.org",
            "https://a%40b@example.org/x",
        ),
        // IPv6 host + port.
        (
            "https://[2001:db8::1]:8443/path",
            "[2001:db8::1]",
            "https://[2001:db8::1]:8443/path",
        ),
        // Explicit port.
        (
            "http://evil.example:8080/api",
            "evil.example",
            "http://evil.example:8080/api",
        ),
        // Uppercase scheme & host normalized to ASCII lowercase.
        ("HTTPS://EVIL.EXAMPLE/Path", "evil.example", "https://evil.example/Path"),
        // IDN homograph look-alike (Cyrillic 'а' U+0430) must show ASCII punycode `xn--..`.
        (
            "https://ex\u{0430}mple.org/login",
            "xn--exmple-4nf.org",
            "https://xn--exmple-4nf.org/login",
        ),
        // Trailing dot in host preserved cleanly as ASCII host.
        (
            "https://evil.example./login",
            "evil.example.",
            "https://evil.example./login",
        ),
    ];
    for &(raw, want_host, want_canonical) in valid_cases {
        let parsed = parse_safe_link_url(raw).ok_or_else(|| format!("expected valid WHATWG URL for {raw:?}"))?;
        assert_eq!(parsed.host_ascii, want_host, "host mismatch for {raw:?}");
        assert_eq!(parsed.canonical, want_canonical, "canonical URL mismatch for {raw:?}");
    }

    // mailto with IDN domain normalized to punycode ASCII host.
    let idn_mailto =
        parse_safe_link_url("mailto:ops@ex\u{0430}mple.org?subject=hi").ok_or("expected valid IDN mailto")?;
    assert_eq!(idn_mailto.host_ascii, "xn--exmple-4nf.org");
    assert_eq!(
        idn_mailto.canonical,
        format!("mailto:ops@{}?subject=hi", "xn--exmple-4nf.org")
    );

    // Control and bidi/direction marks must never be shown raw in display_url.
    let bidi_raw = "https://evil.example/\u{202E}gro.elpmaxe/\u{200F}x";
    let bidi_parsed = parse_safe_link_url(bidi_raw).ok_or("bidi path URL should parse")?;
    assert_eq!(bidi_parsed.host_ascii, "evil.example");
    assert!(
        !bidi_parsed.display_url.contains('\u{202E}') && !bidi_parsed.display_url.contains('\u{200F}'),
        "direction marks leaked raw into display_url: {:?}",
        bidi_parsed.display_url
    );

    // Percent-coded separators in host, disallowed schemes, and unparseable URLs must be rejected.
    let rejected_cases = [
        "https://evil.example%2ftrusted.example/x",
        "https://trusted.example%40evil.example/",
        "javascript:alert(1)",
        "file:///etc/passwd",
        "not a url at all",
        "https://",
        "mailto:no-at-sign",
        "mailto:a@b@example.org",
        "mailto:user@example.org\\@example.com",
    ];
    for bad in rejected_cases {
        assert!(
            parse_safe_link_url(bad).is_none(),
            "malformed/disallowed URL {bad:?} MUST be rejected (no link)"
        );
    }

    // 2. End-to-end plugin link: backslash spoof + unparseable link.
    //    - Hover tooltip shows host apart (`Host: evil.example`) and NOT `trusted.example` as host.
    //    - Dialog shows `Host: evil.example` apart & first.
    //    - Confirming Open after 500ms dispatches the PARSED canonical URL (`https://evil.example/@trusted.example/login`), NEVER the raw backslash string!
    //    - Unparseable link (`https://evil.example%2ftrusted.example/x`) is NOT a link at all.
    let rt = Runtime::stepped(41);
    let (_, face) = rt.add(TestPressPlugin, "r2url").map_err(|e| e.to_string())?;
    let clock = ManualClock::new(1_000);
    let mut reg = ActionRegistry::new();
    reg.register_foreign_link_sink(face.link);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(640.0, 400.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_clock(clock.clone())
            .with_actions(reg.into_shared()),
    );
    let spoof = "https://evil.example\\@trusted.example/login";
    let unparseable = "https://evil.example%2ftrusted.example/x";
    let plugin_view = column([
        link("Click Backslash", spoof).id("p-bs"),
        link("Bad Link", unparseable).id("p-bad"),
    ])
    .padding(8.0)
    .gap(8.0);
    let dl0 = host
        .set_root_view(
            plugin_slot("ext-url", Some(UntrustedViewPayload::new(plugin_view.to_bytes()))).max_height(200.0),
        )
        .clone();

    // Unparseable link MUST NOT emit role="link" or open dialog on click.
    assert_ne!(
        visible_by_id(&dl0, "plugin:ext-url:p-bad").map(|s| s.role.as_str()),
        Some("link"),
        "unparseable URL must not be treated as a link"
    );
    if let Some(br) = visible_by_id(&dl0, "plugin:ext-url:p-bad") {
        let _ = host.handle_input(ev(
            1,
            InputEventKind::PointerDown {
                x: br.rect.x + 6.0,
                y: br.rect.y + 6.0,
                button: 0,
                modifiers: 0,
            },
        ));
        let _ = host.handle_input(ev(
            2,
            InputEventKind::PointerUp {
                x: br.rect.x + 6.0,
                y: br.rect.y + 6.0,
                button: 0,
                modifiers: 0,
            },
        ));
        assert_eq!(host.pending_foreign_link_target(), None);
    }

    // Hover the backslash link -> host hover tooltip shows `Host: evil.example` apart!
    let lr = visible_by_id(&dl0, "plugin:ext-url:p-bs").ok_or("missing p-bs")?.rect;
    let dl_hov = host
        .handle_input(ev(
            3,
            InputEventKind::PointerMove {
                x: lr.x + 6.0,
                y: lr.y + 6.0,
            },
        ))
        .clone();
    let tt_sem =
        visible_by_id(&dl_hov, "tooltip:link:plugin:ext-url:p-bs:0").ok_or("missing foreign link hover tooltip")?;
    let tt_clip = dl_hov
        .cmds
        .iter()
        .position(|c| {
            matches!(
                c,
                DrawCmd::PushClip { x, y, w, h }
                    if (*x - tt_sem.rect.x).abs() < 0.5 && (*y - tt_sem.rect.y).abs() < 0.5
                        && (*w - tt_sem.rect.w).abs() < 0.5 && (*h - tt_sem.rect.h).abs() < 0.5
            )
        })
        .ok_or("missing tooltip PushClip")?;
    let tt_texts: Vec<&str> = dl_hov
        .cmds
        .get(tt_clip..)
        .unwrap_or(&[])
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        tt_texts
            .iter()
            .any(|t| t.contains("evil.example") && !t.contains("trusted.example")),
        "foreign link hover tooltip must show parsed host apart: {tt_texts:?}"
    );

    // Click -> dialog shows parsed canonical URL and host `evil.example`; Open after 500ms opens parsed URL!
    let _ = host.handle_input(ev(
        4,
        InputEventKind::PointerDown {
            x: lr.x + 6.0,
            y: lr.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let dl_dlg = host
        .handle_input(ev(
            5,
            InputEventKind::PointerUp {
                x: lr.x + 6.0,
                y: lr.y + 6.0,
                button: 0,
                modifiers: 0,
            },
        ))
        .clone();
    assert_eq!(
        host.pending_foreign_link_target(),
        Some("https://evil.example/@trusted.example/login")
    );
    clock.advance_ms(500);
    let _ = host.tick();
    let open_r = visible_by_id(&dl_dlg, "__mycena_foreign_link_open")
        .ok_or("missing open btn")?
        .rect;
    let _ = host.handle_input(ev(
        6,
        InputEventKind::PointerDown {
            x: open_r.x + 4.0,
            y: open_r.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        7,
        InputEventKind::PointerUp {
            x: open_r.x + 4.0,
            y: open_r.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = rt.run_until_idle(10_000);
    let clicks = face.log.get().map_err(|e| e.to_string())?.unwrap_or_default().0;
    assert_eq!(
        clicks,
        vec!["https://evil.example/@trusted.example/login".to_owned()],
        "foreign link must open the parsed WHATWG canonical URL, never the raw string"
    );
    Ok(())
}

// ========================================================================= Plugin tooltip clipped by ALL ancestor clips

#[test]
fn plugin_tooltip_clipped_to_all_ancestors_never_falls_back_to_window() -> TestRes {
    let clock = ManualClock::new(0);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(640.0, 400.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_clock(clock.clone()),
    );
    let plugin_view = column([text("Hover inside clipped slot")
        .id("p-item")
        .tooltip("Sneaky tip trying to escape outer clip", 0)])
    .padding(4.0);
    let payload = UntrustedViewPayload::new(plugin_view.to_bytes());

    // Place a 200px tall PluginSlot inside an 80px clipped ScrollBox!
    let make_root = || {
        column([
            panel(text("Host Top Chrome")).height(40.0),
            scroll(
                ScrollAxis::Y,
                "outer-sb",
                column([
                    plugin_slot("clip-plug", Some(payload.clone()))
                        .id("clipped-slot")
                        .max_height(200.0),
                    panel(text("Below slot")).height(300.0),
                ]),
            )
            .id("outer-sb-box")
            .height(80.0),
        ])
        .padding(8.0)
    };

    let dl0 = host.set_root_view(make_root()).clone();
    let sb_rect = visible_by_id(&dl0, "outer-sb-box").ok_or("missing outer-sb-box")?.rect;
    let item_rect = visible_by_id(&dl0, "plugin:clip-plug:p-item")
        .ok_or("missing p-item")?
        .rect;

    // Hover inside the visible top strip of the clipped slot and wait past min delay.
    let _ = host.handle_input(ev(
        1,
        InputEventKind::PointerMove {
            x: item_rect.x + 6.0,
            y: item_rect.y + 4.0,
        },
    ));
    clock.advance_ms(350);
    assert!(host.tick());
    let dl_tt = host.display_list().clone();
    let tt_sem = visible_by_id(&dl_tt, "tooltip:plugin:clip-plug:p-item")
        .ok_or("tooltip should appear inside visible clipped slot strip")?;
    assert!(
        tt_sem.rect.bottom() <= sb_rect.bottom() + 0.5
            && tt_sem.rect.y >= sb_rect.y - 0.5
            && tt_sem.rect.x >= sb_rect.x - 0.5
            && tt_sem.rect.right() <= sb_rect.right() + 0.5,
        "plugin tooltip {:?} escaped outer ScrollBox clip {:?}",
        tt_sem.rect,
        sb_rect
    );
    // Quick note: plugin tooltip carries the plugin's name!
    assert!(
        tt_sem.label.contains("clip-plug"),
        "plugin tooltip must carry plugin name: {:?}",
        tt_sem.label
    );

    // Scroll the outer ScrollBox down 250px so the PluginSlot is COMPLETELY clipped out of view!
    // Tooltip MUST disappear completely (never fall back to window bounds)!
    host.set_scroll_box_offset("outer-sb", 0.0, 250.0);
    let dl_scrolled = host.relayout().clone();
    assert!(
        visible_by_id(&dl_scrolled, "tooltip:plugin:clip-plug:p-item").is_none(),
        "when PluginSlot is completely clipped out, plugin tooltip must NOT render"
    );
    Ok(())
}

// ========================================================================= Virtual row cache keyed by item_key on row swaps

#[test]
fn virtual_row_cache_keyed_by_item_key_on_row_swap() -> TestRes {
    let clock = ManualClock::new(0);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(500.0, 200.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_clock(clock.clone()),
    );

    let make_list = |first: u64, pairs: &[(&str, &str)]| {
        let keys: Vec<String> = pairs.iter().map(|(k, _)| (*k).to_owned()).collect();
        let items: Vec<_> = pairs
            .iter()
            .map(|(k, label)| panel(text(*label).id(format!("lbl-{k}"))).height(30.0))
            .collect();
        panel(virtual_list("swap-vl", 8, first, keys, items))
            .height(90.0)
            .selectable(true)
    };

    // Start selection at row 0, swap rows 0 & 1 in place, then slide to rows 2..4 & copy.
    // Must copy the swapped order ("Beta\nAlpha\nGamma\nDelta"), NOT old pre-swap ("Alpha\nBeta")!
    let dl0 = host
        .set_root_view(make_list(0, &[("k0", "Alpha"), ("k1", "Beta")]))
        .clone();
    let r0 = visible_by_id(&dl0, "lbl-k0").ok_or("missing lbl-k0")?.rect;
    let _ = host.handle_input(ev(
        1,
        InputEventKind::PointerDown {
            x: r0.x + 1.0,
            y: r0.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    // Swap rows 0 & 1 under the active selection!
    let _ = host.set_root_view(make_list(0, &[("k1", "Beta"), ("k0", "Alpha")]));
    // Slide slice down to rows 2..4 and extend selection through row 3.
    let dl2 = host
        .set_root_view(make_list(2, &[("k2", "Gamma"), ("k3", "Delta")]))
        .clone();
    let r3 = visible_by_id(&dl2, "lbl-k3").ok_or("missing lbl-k3")?.rect;
    let _ = host.handle_input(ev(
        2,
        InputEventKind::PointerMove {
            x: r3.right() + 20.0,
            y: r3.y + 4.0,
        },
    ));
    let _ = host.handle_input(ev(
        3,
        InputEventKind::PointerUp {
            x: r3.right() + 20.0,
            y: r3.y + 4.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        4,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert_eq!(
        host.clipboard(),
        "Beta\nAlpha\nGamma\nDelta",
        "swapped rows under selection must copy post-swap text keyed by item_key"
    );

    // Case 2: Now k0 moves from offscreen row 1 into live row 2 with updated text; stale offscreen
    // row mappings MUST be invalidated so row 0/1 never copy old pre-swap text!
    let _ = host.set_root_view(make_list(2, &[("k0", "Alpha-Moved"), ("k3", "Delta")]));
    let _ = host.handle_input(ev(
        5,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert!(
        !host.clipboard().contains("Beta"),
        "offscreen rows invalidated by key swap must not copy old text: {:?}",
        host.clipboard()
    );
    Ok(())
}

// ========================================================================= Unified focus order for RichText links & overlays

#[test]
fn unified_focus_order_includes_richtext_links_and_overlays() -> TestRes {
    let rt = Runtime::stepped(44);
    let (_, face) = rt.add(TestPressPlugin, "focus-press").map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(face.press);
    reg.register(face.link);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(640.0, 400.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(reg.into_shared()),
    );

    // Main view with panel -> RichText containing links at span 1 and span 3 -> button.
    let _ = host.set_root_view(
        column([
            panel(text("First Panel")).id("m-pan").focusable(true).height(22.0),
            rich_text([span("Read "), span("Docs"), span(" and "), span("Guide")])
                .id("m-rt")
                .link_span(1, "https://example.org/docs", Default::default())
                .link_span(3, "https://example.org/guide", Default::default())
                .on_link(face.link),
            button("Done")
                .id("m-btn")
                .sends(face.press, TestPressMsg("done".into())),
        ])
        .padding(10.0)
        .gap(8.0),
    );

    let mut visited = Vec::new();
    for seq in 1..=4 {
        let _ = host.handle_input(ev(
            seq,
            InputEventKind::KeyDown {
                key: "Tab".into(),
                modifiers: 0,
                repeat: false,
            },
        ));
        visited.push(host.focus_state().focused_id.clone());
    }
    assert_eq!(
        visited,
        vec![
            Some("m-pan".to_owned()),
            Some("m-rt:link:1".to_owned()),
            Some("m-rt:link:3".to_owned()),
            Some("m-btn".to_owned()),
        ],
        "Tab must visit RichText links with span_index > 0 in exact reading order"
    );

    // Shift+Tab back to m-rt:link:3 and press Enter -> activates the span-3 link!
    let _ = host.handle_input(ev(
        5,
        InputEventKind::KeyDown {
            key: "Tab".into(),
            modifiers: MOD_SHIFT,
            repeat: false,
        },
    ));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("m-rt:link:3"));
    let _ = host.handle_input(ev(
        6,
        InputEventKind::KeyDown {
            key: "Enter".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    let _ = rt.run_until_idle(10_000);
    let log = face.log.get().map_err(|e| e.to_string())?.unwrap_or_default().0;
    assert_eq!(log, vec!["https://example.org/guide".to_owned()]);

    // Case 2: Overlay with focusable panel -> RichText link (span 1) -> button -> input.
    // Focus order MUST match reading order (NOT hit_boxes-before-tracked, NOT skipping links)!
    let dlg_content = column([
        panel(text("Header Focus")).id("ov-pan").focusable(true).height(20.0),
        rich_text([span("Open "), span("Help")])
            .id("ov-rt")
            .link_span(1, "https://example.org/help", Default::default())
            .on_link(face.link),
        button("Save")
            .id("ov-btn")
            .sends(face.press, TestPressMsg("save".into())),
        text_input("ov-inp", "v"),
    ])
    .width(240.0)
    .padding(8.0)
    .gap(6.0);
    let _ = host.set_root_view(
        overlay(
            button("Trigger").id("ov-trig"),
            OverlaySide::Bottom,
            OverlayAlign::Start,
            Some(dlg_content),
        )
        .id("ov-order")
        .overlay_kind(OverlayKind::Dialog),
    );
    // Initial focus in trapping overlay must land on first reading-order element: ov-pan!
    let mut ov_visited = vec![host.focus_state().focused_id.clone()];
    for seq in 10..=13 {
        let _ = host.handle_input(ev(
            seq,
            InputEventKind::KeyDown {
                key: "Tab".into(),
                modifiers: 0,
                repeat: false,
            },
        ));
        ov_visited.push(host.focus_state().focused_id.clone());
    }
    assert_eq!(
        ov_visited,
        vec![
            Some("ov-pan".to_owned()),
            Some("ov-rt:link:1".to_owned()),
            Some("ov-btn".to_owned()),
            Some("ov-inp".to_owned()),
            Some("ov-pan".to_owned()),
        ],
        "Overlay Tab order must match unified reading order and include RichText links"
    );
    Ok(())
}

// ========================================================================= Closing overlay A while trapping B open never focuses behind B

#[test]
fn closing_overlay_a_while_trapping_b_open_never_focuses_behind_b() -> TestRes {
    let mut host = MycenaHost::new(MycenaConfig::headless(640.0, 400.0).with_measurer(Arc::new(FixedFallbackMeasurer)));
    let make_view = |show_a: bool, show_b: bool| {
        let a_content = panel(panel(text("A1")).id("ov5-a1").focusable(true).height(24.0))
            .width(120.0)
            .height(50.0)
            .padding(6.0);
        let b_content = panel(panel(text("B1")).id("ov5-b1").focusable(true).height(24.0))
            .width(120.0)
            .height(50.0)
            .padding(6.0);
        column([
            overlay(
                panel(text("Opener X")).id("ov5-x").focusable(true).height(24.0),
                OverlaySide::Bottom,
                OverlayAlign::Start,
                show_a.then_some(a_content),
            )
            .id("ov5-a")
            .overlay_kind(OverlayKind::Dialog),
            overlay(
                panel(text("Anchor B")).id("ov5-anc-b").height(24.0),
                OverlaySide::Bottom,
                OverlayAlign::Start,
                show_b.then_some(b_content),
            )
            .id("ov5-b")
            .overlay_kind(OverlayKind::Dialog),
        ])
        .padding(12.0)
        .gap(12.0)
    };

    let _ = host.set_root_view(make_view(false, false));
    let _ = host.set_focus(Some("ov5-x".into()));
    let _ = host.set_root_view(make_view(true, false));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("ov5-a1"));
    let _ = host.set_root_view(make_view(true, true));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("ov5-b1"));

    // Suppose focus moved to ov5-a1 while trapping ov5-b is still open, and then ov5-a closes!
    // Focus MUST be pulled into trapping ov5-b (ov5-b1), NEVER behind ov5-b onto ov5-x!
    let _ = host.set_focus(Some("ov5-a1".into()));
    let _ = host.set_root_view(make_view(false, true));
    assert_eq!(
        host.focus_state().focused_id.as_deref(),
        Some("ov5-b1"),
        "closing overlay A while trapping B is open must keep focus inside B, never behind B"
    );

    // When B finally closes, focus restores back along the chain to ov5-x!
    let _ = host.set_root_view(make_view(false, false));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("ov5-x"));
    Ok(())
}

/// Whoever chooses in a list says where the keyboard goes next while the list is still there.
#[test]
fn a_wish_for_the_focus_behind_a_list_waits_until_it_has_closed() {
    let mut host = MycenaHost::new(MycenaConfig::headless(640.0, 400.0).with_measurer(Arc::new(FixedFallbackMeasurer)));
    let view = |open: bool| {
        let list = panel(panel(text("One")).id("one").focusable(true).height(24.0))
            .width(120.0)
            .height(50.0);
        let button = panel(text("Choose")).id("button").focusable(true).height(24.0);
        column([
            text_input("words", "").height(24.0),
            overlay(button, OverlaySide::Bottom, OverlayAlign::Start, open.then_some(list))
                .id("list")
                .overlay_kind(OverlayKind::Menu),
        ])
    };
    let focused = |host: &MycenaHost| host.focus_state().focused_id.clone();
    let _ = host.set_root_view(view(false));
    let _ = host.set_focus(Some("button".into()));
    let _ = host.set_root_view(view(true));
    assert!(host.display_list().has_overlay);
    let _ = host.want_focus(funga_mycena::FocusCmd::new("words"));
    assert_eq!(focused(&host).as_deref(), Some("one"), "not behind the list");
    let _ = host.set_root_view(view(false));
    assert_eq!(
        (focused(&host).as_deref(), host.display_list().has_overlay),
        (Some("words"), false)
    );
}

// ========================================================================= Near-64 KiB plugin view keeps interactive wrappers; refused view logs & counts

#[test]
fn plugin_view_near_64k_keeps_wrappers_and_refused_view_logs_and_counts() -> TestRes {
    let clock = ManualClock::new(0);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(640.0, 500.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_clock(clock.clone()),
    );

    // Build a valid plugin view whose wire size lands within ~200 bytes of 64 KiB (<= 65,536)
    // while staying well inside UNTRUSTED_MAX_NODES (128) and UNTRUSTED_MAX_SPANS (32).
    // Include unnamed hover panels so host synthetic IDs would exceed 64 KiB if re-encoded.
    let mut children2 = vec![
        link("Near64k Link", "https://example.org/near64k")
            .id("n64-lnk")
            .tooltip("near64k tip", 0)
            .when(StyleState::Hover, StyleOverride::new().bg(Color::rgb(90, 90, 200))),
        panel(text("Pulse")).id("n64-ldr").animate(MotionLoop::Pulse {
            period_ms: 800,
            steps: 6,
            min_opacity: 0.4,
            max_opacity: 1.0,
        }),
    ];
    for _ in 0..15 {
        children2.push(
            panel(text("p"))
                .height(2.0)
                .when(StyleState::Hover, StyleOverride::new().bg(Color::rgb(40, 40, 40))),
        );
    }
    let chunk = "x".repeat(240);
    let make_big_rt = |n_spans: usize| rich_text((0..n_spans).map(|_| span(chunk.clone())).collect::<Vec<_>>());
    while children2.len() < 40 {
        let cur_len = column(children2.clone()).padding(4.0).to_bytes().len();
        if cur_len >= 65_100 {
            break;
        }
        let rem = UNTRUSTED_MAX_WIRE_BYTES.saturating_sub(cur_len);
        if rem > 9_000 {
            children2.push(make_big_rt(30));
        } else {
            let n_spans = (rem / 290).clamp(1, 30);
            children2.push(make_big_rt(n_spans));
            let probe = column(children2.clone()).padding(4.0).to_bytes().len();
            if probe > UNTRUSTED_MAX_WIRE_BYTES {
                let _ = children2.pop();
                if n_spans > 1 {
                    children2.push(make_big_rt(n_spans - 1));
                }
            }
            break;
        }
    }
    let raw_bytes = column(children2).padding(4.0).to_bytes();
    assert!(
        raw_bytes.len() > 64_000 && raw_bytes.len() <= UNTRUSTED_MAX_WIRE_BYTES,
        "expected near-64 KiB valid plugin payload, got {} bytes",
        raw_bytes.len()
    );

    let dl = host
        .set_root_view(plugin_slot("near64k", Some(UntrustedViewPayload::new(raw_bytes))).max_height(400.0))
        .clone();
    // Link MUST survive!
    let lsem = visible_by_id(&dl, "plugin:near64k:n64-lnk").ok_or("near-64 KiB plugin link must not be dropped")?;
    assert_eq!(lsem.role, "link");
    // Motion loop MUST schedule wakeups!
    assert!(
        host.next_wake_ms().is_some(),
        "near-64 KiB plugin pulse loop must stay active"
    );
    // Hover + tooltip MUST work!
    let _ = host.handle_input(ev(
        1,
        InputEventKind::PointerMove {
            x: lsem.rect.x + 6.0,
            y: lsem.rect.y + 4.0,
        },
    ));
    clock.advance_ms(350);
    let _ = host.tick();
    assert!(
        visible_by_id(host.display_list(), "tooltip:plugin:near64k:n64-lnk").is_some(),
        "near-64 KiB plugin tooltip must stay active"
    );

    // Oversized (> 64 KiB) plugin payload MUST be refused completely (counted in views_rejected,
    // fallback shown, ZERO partial links/motion).
    let oversized = vec![0xFF_u8; UNTRUSTED_MAX_WIRE_BYTES + 128];
    let _ = host.set_root_view(plugin_slot("too-big", Some(UntrustedViewPayload::new(oversized))).max_height(120.0));
    let big_facts = host
        .facts()
        .owners
        .get("too-big")
        .ok_or("missing OwnerFacts for refused too-big plugin")?;
    assert!(
        big_facts.views_rejected >= 1,
        "refused >64 KiB plugin view must increment views_rejected: {big_facts:?}"
    );
    assert_eq!(big_facts.views_accepted, 0);
    assert_eq!(host.next_wake_ms(), None);
    Ok(())
}

// ========================================================================= Deep views refused cleanly; limit depth holds on 2 MiB debug stack

#[test]
fn deep_view_refused_and_limit_depth_holds_on_2mib_debug_stack() -> TestRes {
    let handle = std::thread::Builder::new()
        .name("mycena-2mib-depth-test".into())
        .stack_size(2 * 1024 * 1024)
        .spawn(|| -> TestRes {
            let mut host =
                MycenaHost::new(MycenaConfig::headless(400.0, 300.0).with_measurer(Arc::new(FixedFallbackMeasurer)));

            // Depth == HOST_MAX_DEPTH (64 levels) MUST hold on a 2 MiB debug stack!
            let mut at_limit = text("deep-ok").id("deep-leaf");
            for i in 0..(HOST_MAX_DEPTH - 1) {
                at_limit = match i % 3 {
                    0 => panel(at_limit).padding(0.0),
                    1 => column([at_limit]),
                    _ => row([at_limit]),
                };
            }
            assert_eq!(view_node_depth(&at_limit.root), HOST_MAX_DEPTH);
            let dl_ok = host.set_root_view(at_limit).clone();
            assert!(
                visible_by_id(&dl_ok, "deep-leaf").is_some(),
                "view at HOST_MAX_DEPTH must lay out cleanly on 2 MiB stack"
            );

            // Case 2: Depth 80 (> HOST_MAX_DEPTH) MUST be refused cleanly (counted, no crash,
            // previous valid view preserved)!
            let mut too_deep = text("never-shown").id("too-deep-leaf");
            for _ in 0..79 {
                too_deep = column([too_deep]);
            }
            assert_eq!(view_node_depth(&too_deep.root), 80);
            let dl_refused = host.set_root_view(too_deep).clone();
            assert!(
                visible_by_id(&dl_refused, "too-deep-leaf").is_none(),
                "depth-80 view must be refused"
            );
            assert!(
                visible_by_id(&dl_refused, "deep-leaf").is_some(),
                "previous valid view must remain after refusing too-deep view"
            );
            let host_rej = host.facts().owners.get("host").map(|o| o.views_rejected).unwrap_or(0);
            assert!(
                host_rej >= 1,
                "refused too-deep trusted view must increment host views_rejected"
            );

            // Standalone layout_with_extras at MAX_LAYOUT_DEPTH (96) also holds on 2 MiB stack.
            let mut layout_96 = text("l96").id("leaf-96");
            for i in 0..96 {
                layout_96 = if i % 2 == 0 {
                    panel(layout_96).padding(0.0)
                } else {
                    column([layout_96])
                };
            }
            let out96 = layout_with_extras(
                &LayoutInput {
                    root: &layout_96.root,
                    viewport_w: 300.0,
                    viewport_h: 200.0,
                    scale_factor: 1.0,
                    bg: Color::BLACK,
                    frame_seq: 1,
                    last_input_seq: 0,
                    last_input_ts_ns: 0,
                    hovered_id: None,
                    focused_id: None,
                    caret: None,
                    scroll_offsets: &BTreeMap::new(),
                    child_views: &BTreeMap::new(),
                    measurer: &FixedFallbackMeasurer,
                    untrusted_bounds: ViewBounds::untrusted(),
                },
                &LayoutExtras::default(),
            );
            assert!(visible_by_id(&out96.display_list, "leaf-96").is_some());
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    handle
        .join()
        .map_err(|_| "2 MiB depth test thread panicked".to_owned())?
}

// ========================================================================= PointerCancel clears hover

#[test]
fn pointer_cancel_clears_hover() -> TestRes {
    let rt = Runtime::stepped(48);
    let (_, face) = rt.add(TestPressPlugin, "hover-press").map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(face.press);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(400.0, 200.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(reg.into_shared()),
    );
    let dl0 = host
        .set_root_view(
            column([button("Cancel Hover")
                .id("pc-btn")
                .height(30.0)
                .sends(face.press, TestPressMsg("pc".into()))
                .tooltip("PC Tip", 0)
                .when(StyleState::Hover, StyleOverride::new().bg(Color::rgb(80, 120, 200)))])
            .padding(10.0),
        )
        .clone();
    let r = visible_by_id(&dl0, "pc-btn").ok_or("missing pc-btn")?.rect;
    let dl_hov = host
        .handle_input(ev(
            1,
            InputEventKind::PointerMove {
                x: r.x + 8.0,
                y: r.y + 8.0,
            },
        ))
        .clone();
    assert_eq!(host.focus_state().hovered_id.as_deref(), Some("pc-btn"));
    assert!(visible_by_id(&dl_hov, "tooltip:pc-btn").is_some());

    let dl_cancelled = host.handle_input(ev(2, InputEventKind::PointerCancel)).clone();
    assert_eq!(
        host.focus_state().hovered_id,
        None,
        "PointerCancel must clear hovered_id"
    );
    assert_eq!(dl_cancelled.cursor, CursorShape::Default);
    assert!(
        visible_by_id(&dl_cancelled, "tooltip:pc-btn").is_none(),
        "PointerCancel must dismiss hover tooltips"
    );
    Ok(())
}

// ========================================================================= PluginSlot always caps height with default

#[test]
fn plugin_slot_without_max_height_clamped_to_default() -> TestRes {
    let mut host = MycenaHost::new(MycenaConfig::headless(640.0, 900.0).with_measurer(Arc::new(FixedFallbackMeasurer)));
    let giant_plugin = panel(text("Giant plugin attempting to push host chrome away"))
        .height(32_000.0)
        .padding(8.0);
    let payload = UntrustedViewPayload::new(giant_plugin.to_bytes());

    // App omits `.max_height(...)` on plugin_slot!
    let dl = host
        .set_root_view(
            column([
                plugin_slot("giant-plug", Some(payload)).id("giant-slot"),
                panel(text("Host Footer Chrome")).id("host-footer").height(32.0),
            ])
            .padding(8.0)
            .gap(8.0),
        )
        .clone();

    let slot_rect = visible_by_id(&dl, "giant-slot").ok_or("missing giant-slot")?.rect;
    let footer_rect = visible_by_id(&dl, "host-footer")
        .ok_or("host-footer must remain visible inside viewport")?
        .rect;
    assert!(
        slot_rect.h <= DEFAULT_PLUGIN_SLOT_MAX_HEIGHT_PX + 0.5,
        "PluginSlot without max_height must clamp to default ({DEFAULT_PLUGIN_SLOT_MAX_HEIGHT_PX}px), got {}",
        slot_rect.h
    );
    assert!(
        footer_rect.bottom() <= 900.0,
        "host footer must not be pushed offscreen by giant plugin: {footer_rect:?}"
    );
    Ok(())
}

// ========================================================================= No-op PointerMove skips relayout

#[test]
fn pointer_move_without_hover_change_skips_relayout() -> TestRes {
    let rt = Runtime::stepped(50);
    let (_, face) = rt.add(TestPressPlugin, "drag-press").map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(face.press);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(400.0, 300.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(reg.into_shared()),
    );
    let rows: Vec<_> = (0..200)
        .map(|i| {
            button(format!("Row {i}"))
                .id(format!("perf-row-{i}"))
                .height(24.0)
                .sends(face.press, TestPressMsg(format!("r{i}")))
                .when(StyleState::Hover, StyleOverride::new().bg(Color::rgb(60, 90, 120)))
        })
        .collect();
    let dl0 = host
        .set_root_view(scroll(ScrollAxis::Y, "perf-sb", column(rows)).height(280.0))
        .clone();
    let r0 = visible_by_id(&dl0, "perf-row-0").ok_or("missing perf-row-0")?.rect;
    let r1 = visible_by_id(&dl0, "perf-row-1").ok_or("missing perf-row-1")?.rect;

    // First move into row 0 changes hover -> triggers relayout.
    let _ = host.handle_input(ev(
        1,
        InputEventKind::PointerMove {
            x: r0.x + 10.0,
            y: r0.y + 8.0,
        },
    ));
    assert_eq!(host.focus_state().hovered_id.as_deref(), Some("perf-row-0"));
    let laid_out_after_enter = host.facts().frames_laid_out;

    // 20 pointer moves staying inside row 0 MUST do ZERO relayouts!
    for step in 0..20_u64 {
        let _ = host.handle_input(ev(
            2 + step,
            InputEventKind::PointerMove {
                x: r0.x + 12.0 + step as f32,
                y: r0.y + 10.0,
            },
        ));
    }
    assert_eq!(
        host.facts().frames_laid_out,
        laid_out_after_enter,
        "PointerMove within the same hovered node must NOT run relayout"
    );
    assert_eq!(host.display_list().last_input_seq, 21);

    // Batch of no-op PointerMoves also does ZERO relayouts!
    let batch = [
        ev(
            22,
            InputEventKind::PointerMove {
                x: r0.x + 14.0,
                y: r0.y + 11.0,
            },
        ),
        ev(
            23,
            InputEventKind::PointerMove {
                x: r0.x + 18.0,
                y: r0.y + 12.0,
            },
        ),
    ];
    let _ = host.handle_input_batch(&batch);
    assert_eq!(
        host.facts().frames_laid_out,
        laid_out_after_enter,
        "handle_input_batch of no-op PointerMoves must NOT run relayout"
    );

    // Moving onto row 1 DOES change hover -> triggers relayout!
    let _ = host.handle_input(ev(
        24,
        InputEventKind::PointerMove {
            x: r1.x + 10.0,
            y: r1.y + 8.0,
        },
    ));
    assert_eq!(host.focus_state().hovered_id.as_deref(), Some("perf-row-1"));
    assert_eq!(host.facts().frames_laid_out, laid_out_after_enter + 1);
    Ok(())
}
