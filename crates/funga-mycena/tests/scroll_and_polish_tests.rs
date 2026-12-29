//! Feature and regression tests for rich text, virtual-list scroll states, overlay scrollbars,
//! group opacity, incremental measurement, and fragment batching.

#[path = "support/fonts.rs"]
#[allow(dead_code)]
mod fonts;

use funga_mycena::color::Color;
use funga_mycena::font::{FontBundle, FontMeasurer};
use funga_mycena::host::{
    COPIED_STATE_DURATION_MS, FragmentOutbox, MycenaConfig, MycenaHost, MycenaPlugin, SetView, SetViews,
    bind_fragment_view,
};
use funga_mycena::layout::{LayoutExtras, LayoutInput, layout_with_extras};
use funga_mycena::motion::ManualClock;
use funga_mycena::proto::{
    Align, BorderStyle, ColorScheme, DrawCmd, FontFamily, InputEvent, InputEventKind, Justify, ScrollAxis,
    StyleOverride, StyleState, UNTRUSTED_MAX_COPY_CHARS, UntrustedViewPayload, ViewBounds, WhiteSpace, WindowSize,
};
use funga_mycena::raster::CpuRasterizer;
use funga_mycena::verify::visible_by_id;
use funga_mycena::view::{
    button, child, code_span, column, empty, image, panel, plugin_slot, rich_text, row, scroll, spacer_px, span, stack,
    text, virtual_list,
};
use funga_stroma::Codec;
use std::collections::BTreeMap;

type TestRes = Result<(), String>;

fn load_dejavu_bundle() -> Result<FontBundle, String> {
    Ok(fonts::load_test_fonts())
}

fn run_layout(view: &funga_mycena::View, meas: &FontMeasurer, vw: f32, vh: f32) -> funga_mycena::layout::LayoutOutput {
    layout_with_extras(
        &LayoutInput {
            root: &view.root,
            viewport_w: vw,
            viewport_h: vh,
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
            measurer: meas,
            untrusted_bounds: ViewBounds::untrusted(),
        },
        &LayoutExtras::default(),
    )
}

// RichText line_height

#[test]
fn rich_text_line_height_measured_and_placed_matches_chrome() -> TestRes {
    // Headless Chrome reference (DejaVu Sans 15px, line-height 21px, width 120px):
    //   rt-line:   h = 63.00 (3 lines * 21px)
    //   rt-next: y = 63.00 (zero overlap with the 3rd line)
    let fonts = load_dejavu_bundle()?;
    let meas = FontMeasurer::from_bundle(&fonts).map_err(|e| e.to_string())?;
    let view = column([
        rich_text([span("Alpha "), span("Beta Gamma "), span("Delta Epsilon Zeta")])
            .id("rt-line")
            .size(15.0)
            .line_height(21.0),
        panel(text("Next")).id("rt-next").padding(0.0).height(20.0),
    ])
    .gap(0.0)
    .width(120.0);

    let out = run_layout(&view, &meas, 200.0, 200.0);
    let rt = visible_by_id(&out.display_list, "rt-line")
        .ok_or("missing rt-line")?
        .rect;
    let next = visible_by_id(&out.display_list, "rt-next")
        .ok_or("missing rt-next")?
        .rect;

    assert!(
        (rt.h - 63.0).abs() <= 0.5,
        "RichText height must match Chrome (63.0px = 3 * 21px), got {}",
        rt.h
    );
    assert!(
        (next.y - 63.0).abs() <= 0.5,
        "Following block y must match Chrome (63.0px) with no overlap, got {}",
        next.y
    );

    // Every drawn text line baseline in rt-line must stay strictly above next.y.
    let mut ys: Vec<f32> = out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { baseline_y, text, .. } if text != "Next" => Some(*baseline_y),
            _ => None,
        })
        .collect();
    ys.sort_by(f32::total_cmp);
    ys.dedup_by(|a, b| (*a - *b).abs() < 0.5);
    assert_eq!(ys.len(), 3, "expected 3 wrapped rich text lines, got {ys:?}");
    let [y0, y1, y2] = ys.as_slice() else {
        return Err(format!("expected 3 baselines, got {ys:?}"));
    };
    assert!(
        ((*y1 - *y0) - 21.0).abs() <= 0.5 && ((*y2 - *y1) - 21.0).abs() <= 0.5,
        "line spacing must equal 21px, got baselines {ys:?}"
    );
    assert!(
        *y2 < next.y,
        "3rd line baseline ({y2}) must sit strictly above next block ({})",
        next.y
    );
    Ok(())
}

// RichText Pre & PreWrap leading spaces & tabs

#[test]
fn rich_text_preserves_leading_spaces_wrapped_start_and_tabs_matches_chrome() -> TestRes {
    // Headless Chrome reference (DejaVu Sans Mono 13px, line-height 18px):
    //   space width = 7.8267px; 4 spaces = 31.31px; 1 tab (tab-size 8) = 62.63px
    //   Pre (`width: 120px`):
    //     "    fn main()\n\ttabbed()" -> "fn" at x=31.31, "tabbed()" at x=62.63 (line 2), h=36
    //     "ab\tcd"                   -> "cd" at x=62.63 (8-col tab stop from col 2)
    //     "    long_unwrapped_line" in width 60px -> h=18 (1 line, never wraps)
    //   PreWrap (`width: 100px`):
    //     "    aaaa    bbbb"        -> "aaaa" at x=31.31 (line 1), "bbbb" at x=0 (line 2), h=36
    //   PreWrap (`width: 80px`):
    //     "aa\n    bb"              -> "bb" at x=31.31 (line 2), h=36
    //     "            x" (12 spaces + "x") -> "x" at x=0 (line 2), h=36
    //     "\t\tx"                   -> "x" at x=0 (line 2), h=36
    let fonts = load_dejavu_bundle()?;
    let meas = FontMeasurer::from_bundle(&fonts).map_err(|e| e.to_string())?;

    // 1. WhiteSpace::Pre — leading spaces on line 1, leading tab on line 2.
    let pre_view = rich_text([
        span("    "),
        span("fn"),
        span(" main()\n"),
        span("\t"),
        span("tabbed()"),
    ])
    .id("text-pre")
    .family(FontFamily::Mono)
    .size(13.0)
    .line_height(18.0)
    .white_space(WhiteSpace::Pre);
    let out_pre = run_layout(&column([pre_view]).gap(0.0).width(120.0), &meas, 200.0, 200.0);
    let fn_x = out_pre
        .display_list
        .cmds
        .iter()
        .find_map(|c| match c {
            DrawCmd::Text { x, text, .. } if text == "fn" => Some(*x),
            _ => None,
        })
        .ok_or("missing 'fn' text command")?;
    let tab_x = out_pre
        .display_list
        .cmds
        .iter()
        .find_map(|c| match c {
            DrawCmd::Text { x, text, .. } if text == "tabbed()" => Some(*x),
            _ => None,
        })
        .ok_or("missing 'tabbed()' text command")?;
    assert!(
        (fn_x - 31.31).abs() <= 0.5,
        "Pre 4-space indent must place 'fn' at Chrome x=31.31, got {fn_x}"
    );
    assert!(
        (tab_x - 62.63).abs() <= 0.5,
        "Pre leading tab must place 'tabbed()' at Chrome 8-space tab stop x=62.63, got {tab_x}"
    );
    // Ensure no raw "\t" DrawCmd::Text is emitted (prevents missing-glyph tofu boxes).
    assert!(
        !out_pre
            .display_list
            .cmds
            .iter()
            .any(|c| matches!(c, DrawCmd::Text { text, .. } if text.contains('\t'))),
        "tab must not emit raw '\\t' glyph draw command"
    );
    let pre_h = visible_by_id(&out_pre.display_list, "text-pre")
        .ok_or("missing text-pre")?
        .rect
        .h;
    assert!((pre_h - 36.0).abs() <= 0.5, "Pre 2 lines h=36, got {pre_h}");

    // 2. Mid-line tab stop: "ab\tcd" -> "cd" at 8-col tab stop (62.63px).
    let mid_tab_view = rich_text([span("ab\t"), span("cd")])
        .family(FontFamily::Mono)
        .size(13.0)
        .line_height(18.0)
        .white_space(WhiteSpace::Pre);
    let out_mt = run_layout(&column([mid_tab_view]).gap(0.0).width(200.0), &meas, 220.0, 100.0);
    let cd_x = out_mt
        .display_list
        .cmds
        .iter()
        .find_map(|c| match c {
            DrawCmd::Text { x, text, .. } if text == "cd" => Some(*x),
            _ => None,
        })
        .ok_or("missing 'cd'")?;
    assert!(
        (cd_x - 62.63).abs() <= 0.5,
        "Mid-line tab 'ab\\tcd' must align 'cd' at Chrome x=62.63, got {cd_x}"
    );

    // 3. WhiteSpace::Pre never soft-wraps even when line exceeds box width.
    let pre_nowrap = rich_text([span("    long_unwrapped_line")])
        .id("text-pre-nw")
        .family(FontFamily::Mono)
        .size(13.0)
        .line_height(18.0)
        .white_space(WhiteSpace::Pre);
    let out_nw = run_layout(&column([pre_nowrap]).gap(0.0).width(60.0), &meas, 200.0, 100.0);
    let nw_h = visible_by_id(&out_nw.display_list, "text-pre-nw")
        .ok_or("missing text-pre-nw")?
        .rect
        .h;
    assert!(
        (nw_h - 18.0).abs() <= 0.5,
        "WhiteSpace::Pre must stay 1 line (18px) without soft-wrapping, got {nw_h}"
    );

    // 4. WhiteSpace::PreWrap preserves leading indent after newline & tab after newline.
    let pw_after_nl = rich_text([span("aa\n"), span("    "), span("bb\n"), span("\t"), span("cc")])
        .id("text-pw-nl")
        .family(FontFamily::Mono)
        .size(13.0)
        .line_height(18.0)
        .white_space(WhiteSpace::PreWrap);
    let out_pw_nl = run_layout(&column([pw_after_nl]).gap(0.0).width(100.0), &meas, 200.0, 100.0);
    let bb_x = out_pw_nl
        .display_list
        .cmds
        .iter()
        .find_map(|c| match c {
            DrawCmd::Text { x, text, .. } if text == "bb" => Some(*x),
            _ => None,
        })
        .ok_or("missing 'bb'")?;
    let cc_x = out_pw_nl
        .display_list
        .cmds
        .iter()
        .find_map(|c| match c {
            DrawCmd::Text { x, text, .. } if text == "cc" => Some(*x),
            _ => None,
        })
        .ok_or("missing 'cc'")?;
    assert!(
        (bb_x - 31.31).abs() <= 0.5,
        "PreWrap line after newline must keep 4-space indent (x=31.31), got {bb_x}"
    );
    assert!(
        (cc_x - 62.63).abs() <= 0.5,
        "PreWrap line after newline must keep 8-col tab stop (x=62.63), got {cc_x}"
    );

    // 5. 12 leading spaces (93.9px > 80px) + "x" and "\t\t" + "x" in PreWrap match Chrome (h=36, x at x=0).
    let pw_lead_wrap = rich_text([span("            "), span("x")])
        .id("text-pw-lw")
        .family(FontFamily::Mono)
        .size(13.0)
        .line_height(18.0)
        .white_space(WhiteSpace::PreWrap);
    let out_lw = run_layout(&column([pw_lead_wrap]).gap(0.0).width(80.0), &meas, 200.0, 100.0);
    let lw_h = visible_by_id(&out_lw.display_list, "text-pw-lw")
        .ok_or("missing text-pw-lw")?
        .rect
        .h;
    let lw_x = out_lw
        .display_list
        .cmds
        .iter()
        .find_map(|c| match c {
            DrawCmd::Text { x, text, .. } if text == "x" => Some(*x),
            _ => None,
        })
        .ok_or("missing 'x'")?;
    assert!(
        (lw_h - 36.0).abs() <= 0.5 && lw_x.abs() <= 0.5,
        "PreWrap 12 spaces + 'x' in 80px must match Chrome (h=36, x=0), got ({lw_h}, {lw_x})"
    );

    let pw_tab_wrap = rich_text([span("\t\t"), span("x")])
        .id("text-pw-tw")
        .family(FontFamily::Mono)
        .size(13.0)
        .line_height(18.0)
        .white_space(WhiteSpace::PreWrap);
    let out_tw = run_layout(&column([pw_tab_wrap]).gap(0.0).width(80.0), &meas, 200.0, 100.0);
    let tw_h = visible_by_id(&out_tw.display_list, "text-pw-tw")
        .ok_or("missing text-pw-tw")?
        .rect
        .h;
    assert!(
        (tw_h - 36.0).abs() <= 0.5,
        "PreWrap '\\t\\tx' in 80px must match Chrome h=36, got {tw_h}"
    );

    // 6. PreWrap "    aaaa    bbbb" in 100px: "aaaa" at x=31.31 (line 1), "bbbb" at x=0 (line 2), h=36.
    let pw_wrap_start = rich_text([span("    "), span("aaaa"), span("    "), span("bbbb")])
        .id("text-pw-ws")
        .family(FontFamily::Mono)
        .size(13.0)
        .line_height(18.0)
        .white_space(WhiteSpace::PreWrap);
    let out_ws = run_layout(&column([pw_wrap_start]).gap(0.0).width(100.0), &meas, 200.0, 100.0);
    let aaaa_x = out_ws
        .display_list
        .cmds
        .iter()
        .find_map(|c| match c {
            DrawCmd::Text { x, text, .. } if text == "aaaa" => Some(*x),
            _ => None,
        })
        .ok_or("missing 'aaaa'")?;
    let bbbb_x = out_ws
        .display_list
        .cmds
        .iter()
        .find_map(|c| match c {
            DrawCmd::Text { x, text, .. } if text == "bbbb" => Some(*x),
            _ => None,
        })
        .ok_or("missing 'bbbb'")?;
    let ws_h = visible_by_id(&out_ws.display_list, "text-pw-ws")
        .ok_or("missing text-pw-ws")?
        .rect
        .h;
    assert!(
        (aaaa_x - 31.31).abs() <= 0.5 && bbbb_x.abs() <= 0.5 && (ws_h - 36.0).abs() <= 0.5,
        "PreWrap '    aaaa    bbbb' in 100px must match Chrome (aaaa_x=31.31, bbbb_x=0, h=36), got ({aaaa_x}, {bbbb_x}, {ws_h})"
    );
    Ok(())
}

// Border takes room (box-sizing: border-box)

#[test]
fn border_takes_room_border_box_per_side_matches_chrome() -> TestRes {
    // Headless Chrome reference (`box-sizing: border-box`):
    //   box-fixed: width 100, height 60, border 4px, padding 8px
    //     -> outer: 100x60; child (100%x100%): x=12, y=12, w=76, h=36
    //   box-auto:  border-left 3, border-right 1, border-top 2, border-bottom 5, padding (10, 6)
    //     around 50x20 child -> outer: 74x39; child: x=13, y=8, w=50, h=20
    let fonts = load_dejavu_bundle()?;
    let meas = FontMeasurer::from_bundle(&fonts).map_err(|e| e.to_string())?;

    // 1. Fixed outer size stays 100x60; child inside Box starts at (+12, +12) with 76x36.
    let fixed_box = panel(empty().id("fixed-ch"))
        .id("box-fixed")
        .width(100.0)
        .height(60.0)
        .border(4.0, Color::rgb(200, 40, 40))
        .padding(8.0);
    let out_f = run_layout(&fixed_box, &meas, 300.0, 200.0);
    let outer_f = visible_by_id(&out_f.display_list, "box-fixed")
        .ok_or("missing box-fixed")?
        .rect;
    let ch_f = visible_by_id(&out_f.display_list, "fixed-ch")
        .ok_or("missing fixed-ch")?
        .rect;
    assert_eq!(
        (outer_f.w, outer_f.h),
        (100.0, 60.0),
        "border-box outer size must stay 100x60, got {outer_f:?}"
    );
    assert_eq!(
        (ch_f.x - outer_f.x, ch_f.y - outer_f.y, ch_f.w, ch_f.h),
        (12.0, 12.0, 76.0, 36.0),
        "child inside 4px border + 8px padding must match Chrome (12, 12, 76, 36), got {ch_f:?}"
    );

    // 2. Per-side borders on auto-sized Column: outer grows by exact per-side border + padding.
    let auto_col = column([empty().id("auto-ch").width(50.0).height(20.0)])
        .id("box-auto")
        .border_left(3.0, Color::rgb(200, 40, 40), BorderStyle::Solid)
        .border_right(1.0, Color::rgb(200, 40, 40), BorderStyle::Solid)
        .border_top(2.0, Color::rgb(200, 40, 40), BorderStyle::Solid)
        .border_bottom(5.0, Color::rgb(200, 40, 40), BorderStyle::Solid)
        .padding((10.0, 6.0));
    let out_a = run_layout(&row([auto_col]), &meas, 300.0, 200.0);
    let outer_a = visible_by_id(&out_a.display_list, "box-auto")
        .ok_or("missing box-auto")?
        .rect;
    let ch_a = visible_by_id(&out_a.display_list, "auto-ch")
        .ok_or("missing auto-ch")?
        .rect;
    assert_eq!(
        (outer_a.w, outer_a.h),
        (74.0, 39.0),
        "auto outer size with per-side borders must match Chrome 74x39, got {outer_a:?}"
    );
    assert_eq!(
        (ch_a.x - outer_a.x, ch_a.y - outer_a.y, ch_a.w, ch_a.h),
        (13.0, 8.0, 50.0, 20.0),
        "child offset inside per-side borders must match Chrome (13, 8, 50, 20), got {ch_a:?}"
    );

    // 3. Row with uniform 2px border + 4px padding around two 30x16 items with 6px gap:
    //    outer = (30+6+30) + 2*(2+4) = 78 x (16 + 2*(2+4)) = 28; first child at (+6, +6).
    let bordered_row = row([
        empty().id("r-c0").width(30.0).height(16.0),
        empty().id("r-c1").width(30.0).height(16.0),
    ])
    .id("box-row")
    .gap(6.0)
    .border(2.0, Color::WHITE)
    .padding(4.0);
    let out_r = run_layout(&column([bordered_row]).align(Align::Start), &meas, 300.0, 200.0);
    let outer_r = visible_by_id(&out_r.display_list, "box-row")
        .ok_or("missing box-row")?
        .rect;
    let rc0 = visible_by_id(&out_r.display_list, "r-c0").ok_or("missing r-c0")?.rect;
    assert_eq!((outer_r.w, outer_r.h), (78.0, 28.0));
    assert_eq!((rc0.x - outer_r.x, rc0.y - outer_r.y), (6.0, 6.0));

    // 4. Clipped bordered container clips to padding box (strictly inside border).
    let clipped = panel(empty().id("clip-ch").width(200.0).height(200.0))
        .id("box-clip")
        .width(80.0)
        .height(40.0)
        .border(3.0, Color::WHITE)
        .padding(0.0)
        .clip(true);
    let out_c = run_layout(&clipped, &meas, 200.0, 200.0);
    let clip_cmd = out_c
        .display_list
        .cmds
        .iter()
        .find_map(|c| match c {
            DrawCmd::PushClip { x, y, w, h } => Some((*x, *y, *w, *h)),
            _ => None,
        })
        .ok_or("missing PushClip")?;
    assert_eq!(
        clip_cmd,
        (3.0, 3.0, 74.0, 34.0),
        "clip must be padding box inside 3px border"
    );
    Ok(())
}

// ScrolledFromEnd & ScrolledFromStart

#[test]
fn scrolled_from_end_and_start_without_app_wakeups() -> TestRes {
    let clock = ManualClock::new(100);
    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 200.0).with_clock(clock));

    let keys: Vec<String> = (0..30).map(|i| format!("r{i}")).collect();
    let items: Vec<_> = (0..30).map(|i| panel(text(format!("Row {i}"))).height(30.0)).collect();
    let list = virtual_list("mail-list", 30, 0, keys, items)
        .id("mail-vl")
        .follows_end(true)
        .height(200.0);
    let jump_btn = button("Jump to bottom").id("jump-btn").visible(false).when(
        StyleState::scrolled_from_end_px("mail-list", 50),
        StyleOverride::new().visible(true),
    );
    let top_badge = panel(text("Scrolled past top")).id("top-badge").visible(false).when(
        StyleState::scrolled_from_start_px("mail-list", 50),
        StyleOverride::new().visible(true),
    );
    // Also a plugin trying to observe the host's "mail-list" must NOT see host scroll state!
    let plugin_view = panel(text("Spy")).id("spy-badge").visible(false).when(
        StyleState::scrolled_from_end_px("mail-list", 10),
        StyleOverride::new().visible(true),
    );
    let mut plugin_bytes = Vec::new();
    plugin_view.encode(&mut plugin_bytes);
    let slot = plugin_slot("evil", Some(UntrustedViewPayload::new(plugin_bytes)))
        .id("evil-slot")
        .height(60.0);

    let root = stack([column([list, slot]).gap(0.0), jump_btn, top_badge]);
    let dl0 = host.set_root_view(root).clone();

    // Initially stuck to bottom: jump-btn hidden, top-badge visible (scrolled well past top).
    assert!(
        visible_by_id(&dl0, "jump-btn").is_none(),
        "jump-btn must be hidden while stuck at bottom"
    );
    assert!(
        visible_by_id(&dl0, "top-badge").is_some(),
        "top-badge must be visible when at bottom of a 900px list"
    );

    // Wheel UP by 120px (> 50px threshold): jump-btn appears on the SAME frame, 0 app wakeups!
    let dl1 = host
        .handle_input(InputEvent {
            seq: 1,
            ts_ns: 1_000,
            kind: InputEventKind::Wheel {
                x: 100.0,
                y: 100.0,
                delta_x: 0.0,
                delta_y: -120.0,
            },
        })
        .clone();
    assert!(
        visible_by_id(&dl1, "jump-btn").is_some(),
        "jump-btn must appear immediately after scrolling 120px away from bottom"
    );
    assert!(
        visible_by_id(&dl1, "plugin:evil:spy-badge").is_none(),
        "foreign plugin must NOT observe host scroll_id 'mail-list'"
    );
    assert_eq!(
        host.pending_dispatch_count(),
        0,
        "scroll-away state transitions must wake the app 0 times"
    );

    // Jump back to bottom -> jump-btn hides immediately, still 0 app wakeups!
    let dl2 = host.jump_to_bottom("mail-list").clone();
    assert!(
        visible_by_id(&dl2, "jump-btn").is_none(),
        "jump-btn must hide immediately after jump_to_bottom"
    );
    assert_eq!(host.pending_dispatch_count(), 0);

    // Jump to top -> top-badge hides, jump-btn appears!
    let dl3 = host.jump_to_top("mail-list").clone();
    assert!(visible_by_id(&dl3, "top-badge").is_none(), "top-badge must hide at top");
    assert!(
        visible_by_id(&dl3, "jump-btn").is_some(),
        "jump-btn must be visible when at top of tall list"
    );

    // Also verify ScrollBox support for both ScrolledFromStart and ScrolledFromEnd.
    let sb = scroll(
        ScrollAxis::Y,
        "sb-1",
        column(
            (0..20)
                .map(|i| panel(text(format!("SB {i}"))).height(30.0))
                .collect::<Vec<_>>(),
        ),
    )
    .width(300.0)
    .height(150.0);
    let sb_end = panel(text("More below")).id("sb-end").visible(false).when(
        StyleState::scrolled_from_end_px("sb-1", 40),
        StyleOverride::new().visible(true),
    );
    let sb_start = panel(text("More above")).id("sb-start").visible(false).when(
        StyleState::scrolled_from_start_px("sb-1", 40),
        StyleOverride::new().visible(true),
    );
    let dl_sb0 = host.set_root_view(stack([sb, sb_end, sb_start])).clone();
    assert!(visible_by_id(&dl_sb0, "sb-end").is_some());
    assert!(visible_by_id(&dl_sb0, "sb-start").is_none());

    let dl_sb1 = host
        .handle_input(InputEvent {
            seq: 2,
            ts_ns: 2_000,
            kind: InputEventKind::Wheel {
                x: 100.0,
                y: 80.0,
                delta_x: 0.0,
                delta_y: 80.0,
            },
        })
        .clone();
    assert!(
        visible_by_id(&dl_sb1, "sb-start").is_some(),
        "ScrollBox ScrolledFromStart must activate after scrolling 80px down"
    );
    Ok(())
}

// Overlay scrollbar takes no room

#[test]
fn overlay_scrollbar_takes_no_room_from_content() -> TestRes {
    let fonts = load_dejavu_bundle()?;
    let meas = FontMeasurer::from_bundle(&fonts).map_err(|e| e.to_string())?;

    let make_row = |i: usize| {
        row([empty().id(format!("card-{i}")).width(200.0).height(24.0)])
            .id(format!("row-{i}"))
            .justify(Justify::Center)
    };
    let short_list = virtual_list(
        "vl-short",
        2,
        0,
        vec!["0".into(), "1".into()],
        vec![make_row(0), make_row(1)],
    )
    .show_scrollbar(true);
    let long_keys: Vec<String> = (0..40).map(|i| format!("{i}")).collect();
    let long_items: Vec<_> = (0..40).map(make_row).collect();
    let long_list = virtual_list("vl-long", 40, 0, long_keys, long_items).show_scrollbar(true);

    let out_short = run_layout(&short_list, &meas, 400.0, 200.0);
    let out_long = run_layout(&long_list, &meas, 400.0, 200.0);

    let row_s = visible_by_id(&out_short.display_list, "row-0")
        .ok_or("missing short row-0")?
        .rect;
    let row_l = visible_by_id(&out_long.display_list, "row-0")
        .ok_or("missing long row-0")?
        .rect;
    let card_s = visible_by_id(&out_short.display_list, "card-0")
        .ok_or("missing short card-0")?
        .rect;
    let card_l = visible_by_id(&out_long.display_list, "card-0")
        .ok_or("missing long card-0")?
        .rect;

    assert_eq!(
        row_l.w, 400.0,
        "overlay scrollbar must take 0 px from VirtualList row width (was 390px), got {}",
        row_l.w
    );
    assert_eq!(row_l.w, row_s.w, "short and long lists must give identical row width");
    assert_eq!(
        (card_s.x, card_l.x),
        (100.0, 100.0),
        "centered content in a long list must NOT shift 5px left, got short={} long={}",
        card_s.x,
        card_l.x
    );

    let sm = out_long
        .display_list
        .scroll_metrics
        .first()
        .ok_or("missing scroll_metrics")?;
    let thumb = sm.thumb_rect.ok_or("expected overlay scrollbar thumb on long list")?;
    assert_eq!(thumb.w, 4.0, "overlay scrollbar thumb width must be 4px");
    assert_eq!(thumb.x, 394.0, "overlay thumb must lie 2px inside right edge (x=394)");
    Ok(())
}

// Group opacity

#[test]
fn group_opacity_blends_as_whole_not_per_part() -> TestRes {
    let fonts = load_dejavu_bundle()?;
    let mut raster = CpuRasterizer::new(&fonts).map_err(|e| e.to_string())?;
    let mut host = MycenaHost::new(MycenaConfig::headless(100.0, 100.0).with_bg(Color::BLACK));

    // 1. Overlapping green child covering red parent inside opacity(0.5) group over black bg:
    //    Per-part alpha would bleed red through green -> (64, 128, 0).
    //    CSS group opacity composites green over red at 100% -> (0, 255, 0), then blends at 0.5 -> (0, 128, 0).
    let group_view = panel(
        panel(empty())
            .bg(Color::rgb(0, 255, 0))
            .width(40.0)
            .height(40.0)
            .padding(0.0)
            .radius(0.0),
    )
    .bg(Color::rgb(255, 0, 0))
    .width(40.0)
    .height(40.0)
    .padding(0.0)
    .radius(0.0)
    .opacity(0.5);

    let dl = host.set_root_view(group_view).clone();
    assert!(
        dl.cmds
            .iter()
            .any(|c| matches!(c, DrawCmd::PushOpacity { alpha } if (*alpha - 0.5).abs() < 1e-3)),
        "container group with opacity 0.5 must emit PushOpacity"
    );
    assert!(
        dl.cmds.iter().any(|c| matches!(c, DrawCmd::PopOpacity)),
        "container group with opacity 0.5 must emit PopOpacity"
    );

    // Codec roundtrip of DisplayList containing PushOpacity / PopOpacity.
    let bytes = dl.to_bytes();
    let mut reader = funga_stroma::Reader::new(&bytes);
    let decoded = funga_mycena::proto::DisplayList::decode(&mut reader).map_err(|e| e.0)?;
    assert_eq!(decoded, dl);

    let img = raster.render(&dl).map_err(|e| e.to_string())?;
    let px = img.pixel(20, 20).ok_or("missing center pixel")?;
    assert_eq!(
        px.r, 0,
        "group opacity must NOT let red parent bleed through opaque green child, got {px:?}"
    );
    assert!(
        (126..=129).contains(&px.g) && px.b == 0,
        "group opacity 0.5 of green over black must be ~(0,128,0), got {px:?}"
    );

    // 2. Opacity 1.0 emits ZERO PushOpacity / PopOpacity commands (zero cost).
    let opaque_view = panel(text("Opaque"))
        .bg(Color::rgb(40, 40, 40))
        .width(80.0)
        .height(30.0)
        .opacity(1.0);
    let dl_opaque = host.set_root_view(opaque_view).clone();
    assert!(
        !dl_opaque
            .cmds
            .iter()
            .any(|c| matches!(c, DrawCmd::PushOpacity { .. } | DrawCmd::PopOpacity)),
        "opacity(1.0) must emit zero PushOpacity/PopOpacity commands"
    );
    Ok(())
}

/// What lies under an opacity of 0 is not drawn, but keeps its place and can be pointed at; what comes
/// after it is as if it were not there.
#[test]
fn nothing_is_drawn_under_an_opacity_of_zero() -> TestRes {
    let mut host = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
    let view = |alpha: f32| {
        column(vec![
            column(vec![text("unseen").id("t"), button("press").id("b")])
                .id("box")
                .opacity(alpha),
            text("seen").id("s").selectable(true),
        ])
    };
    let seen = host.set_root_view(view(1.0)).clone();
    let dl = host.set_root_view(view(0.0)).clone();
    let texts = |dl: &funga_mycena::DisplayList| {
        dl.cmds
            .iter()
            .filter_map(|c| match c {
                DrawCmd::Text { text, y, .. } => Some((text.clone(), y.to_bits())),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        texts(&dl),
        texts(&seen)
            .into_iter()
            .filter(|(t, _)| t == "seen")
            .collect::<Vec<_>>()
    );
    assert!(
        !dl.cmds
            .iter()
            .any(|c| matches!(c, DrawCmd::PushOpacity { .. } | DrawCmd::PopOpacity))
    );
    assert_eq!((&dl.hit_boxes, &dl.semantics), (&seen.hit_boxes, &seen.semantics));
    // Selecting the text after it marks that text and nothing else.
    let s = dl.semantics.iter().find(|s| s.id == "s").ok_or("no text")?.rect;
    for (kind, x) in [(0, s.x + 0.5), (1, s.x + s.w)] {
        let y = s.y + s.h / 2.0;
        let kind = match kind {
            0 => InputEventKind::PointerDown {
                x,
                y,
                button: 0,
                modifiers: 0,
            },
            _ => InputEventKind::PointerMove { x, y },
        };
        host.handle_input(InputEvent { seq: 1, ts_ns: 1, kind });
    }
    let dl = host.display_list();
    let at = dl
        .cmds
        .iter()
        .position(|c| matches!(c, DrawCmd::Text { text, .. } if text == "seen"))
        .ok_or("not drawn")?;
    assert!(
        matches!(dl.cmds.get(at - 1), Some(DrawCmd::Rect { y, .. }) if (*y - s.y).abs() < 2.0),
        "{:?}",
        dl.cmds
    );
    Ok(())
}

// Inline code line height

#[test]
fn inline_code_does_not_expand_fixed_line_height_matches_chrome() -> TestRes {
    // Headless Chrome reference (DejaVu Sans 15px, line-height 21px, width 400px,
    // inline <code> 12.5px Mono with padding 1.5px 4px & 1px border):
    //   line-plain: h = 21.00
    //   line-code:  h = 21.00 (NOT 23.00!)
    // That is so for these two fonts; one that reaches lower does make its line higher, see
    // `a_run_in_a_smaller_font_makes_its_line_higher_as_in_the_reference`.
    //   line-next:  y = 42.00
    let fonts = load_dejavu_bundle()?;
    let meas = FontMeasurer::from_bundle(&fonts).map_err(|e| e.to_string())?;

    let plain_p = rich_text([span("Hello world plain line")])
        .id("line-plain")
        .size(15.0)
        .line_height(21.0);
    let code_p = rich_text([span("Hello "), code_span("inline_code").pad_y(2.0), span(" world")])
        .id("line-code")
        .size(15.0)
        .line_height(21.0);
    let next_p = rich_text([span("Next paragraph")])
        .id("line-next")
        .size(15.0)
        .line_height(21.0);

    let out = run_layout(
        &column([plain_p, code_p, next_p]).gap(0.0).width(400.0),
        &meas,
        420.0,
        200.0,
    );
    let r_plain = visible_by_id(&out.display_list, "line-plain")
        .ok_or("missing line-plain")?
        .rect;
    let r_code = visible_by_id(&out.display_list, "line-code")
        .ok_or("missing line-code")?
        .rect;
    let r_next = visible_by_id(&out.display_list, "line-next")
        .ok_or("missing line-next")?
        .rect;

    assert!(
        (r_plain.h - 21.0).abs() <= 0.5,
        "plain line height must be 21px, got {}",
        r_plain.h
    );
    assert!(
        (r_code.h - 21.0).abs() <= 0.5,
        "inline code line height must match Chrome 21.0px (not 23px), got {}",
        r_code.h
    );
    assert!(
        (r_next.y - 42.0).abs() <= 0.5,
        "following paragraph y must match Chrome 42.0px, got {}",
        r_next.y
    );

    // Baselines of all 3 lines must step by exact 21.0px (inline code padding must NOT shift baseline!).
    let mut bls: Vec<f32> = out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { baseline_y, .. } => Some(*baseline_y),
            _ => None,
        })
        .collect();
    bls.sort_by(f32::total_cmp);
    bls.dedup_by(|a, b| (*a - *b).abs() < 0.05);
    assert_eq!(
        bls.len(),
        3,
        "expected exactly 3 aligned baselines across plain/code/next lines, got {bls:?}"
    );
    let [b0, b1, b2] = bls.as_slice() else {
        return Err(format!("expected 3 baselines, got {bls:?}"));
    };
    assert!(
        ((*b1 - *b0) - 21.0).abs() <= 0.05 && ((*b2 - *b1) - 21.0).abs() <= 0.05,
        "baseline step must be exact 21.0px across inline code line, got {bls:?}"
    );
    Ok(())
}

// Copy from a button

#[test]
fn copy_button_copies_on_press_and_shows_copied_state_without_app_wakeup() -> TestRes {
    let clock = ManualClock::new(1_000);
    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 300.0).with_clock(clock.clone()));

    let copy_btn = row([
        text("Copy").id("icon-copy").visible(true).when(
            StyleState::GroupCopied("cp-grp".into()),
            StyleOverride::new().visible(false),
        ),
        text("Check").id("icon-check").visible(false).when(
            StyleState::GroupCopied("cp-grp".into()),
            StyleOverride::new().visible(true),
        ),
    ])
    .id("cp-btn")
    .group("cp-grp")
    .copies("fn main() {\n    println!(\"hi\");\n}")
    .height(30.0)
    .bg(Color::rgb(30, 30, 30))
    .when(StyleState::Copied, StyleOverride::new().bg(Color::rgb(37, 99, 235)));

    let kb_btn = button("Copy KB").id("kb-btn").copies("keyboard-secret-1");
    let sp_btn = button("Copy Space").id("sp-btn").copies("space-secret-2");

    // Foreign plugin with one visible bounded copy button (with BiDi char + > max len)
    // and one clipped-out copy button below the slot height.
    let huge_plugin_copy = format!("\u{202E}{}", "A".repeat(UNTRUSTED_MAX_COPY_CHARS + 50));
    let plugin_view = column([
        button("PluginCopy").id("p-cp").copies(huge_plugin_copy).height(24.0),
        spacer_px(300.0),
        button("HiddenCopy").id("p-hidden").copies("NEVER_COPY").height(24.0),
    ]);
    let mut plugin_bytes = Vec::new();
    plugin_view.encode(&mut plugin_bytes);
    let slot = plugin_slot("p1", Some(UntrustedViewPayload::new(plugin_bytes)))
        .id("first-slot")
        .max_height(80.0);
    let wrapped_slot = column([
        slot,
        text("HostSpy").id("host-group-spy").visible(false).when(
            StyleState::GroupCopied("host-wrap".into()),
            StyleOverride::new().visible(true),
        ),
    ])
    .group("host-wrap");

    let dl0 = host
        .set_root_view(column([copy_btn, kb_btn, sp_btn, wrapped_slot]).gap(8.0))
        .clone();

    // 1. Nothing copies by itself; copy text is NOT leaked into DisplayList JSON!
    assert_eq!(host.clipboard(), "", "nothing may copy by itself on render");
    let dl_json = serde_json::to_string(&dl0).map_err(|e| e.to_string())?;
    assert!(
        !dl_json.contains("keyboard-secret-1") && !dl_json.contains("NEVER_COPY") && !dl_json.contains("println!"),
        "copy payloads must not leak into DisplayList"
    );
    assert!(visible_by_id(&dl0, "icon-copy").is_some());
    assert!(visible_by_id(&dl0, "icon-check").is_none());
    assert_eq!(host.next_wake_ms(), None, "idle copy button arms 0 timers");

    // 2. Pointer press + release copies with 0 app wakeups and activates Copied + GroupCopied for 1.5 s.
    let btn_rect = visible_by_id(&dl0, "cp-btn").ok_or("missing cp-btn")?.rect;
    let cx = btn_rect.x + 10.0;
    let cy = btn_rect.y + 10.0;
    let _ = host.handle_input(InputEvent {
        seq: 1,
        ts_ns: 1_000,
        kind: InputEventKind::PointerDown {
            x: cx,
            y: cy,
            button: 0,
            modifiers: 0,
        },
    });
    let dl_after = host
        .handle_input(InputEvent {
            seq: 2,
            ts_ns: 2_000,
            kind: InputEventKind::PointerUp {
                x: cx,
                y: cy,
                button: 0,
                modifiers: 0,
            },
        })
        .clone();
    assert_eq!(host.clipboard(), "fn main() {\n    println!(\"hi\");\n}");
    assert_eq!(host.pending_dispatch_count(), 0, "copy must not wake app");
    assert!(
        visible_by_id(&dl_after, "icon-copy").is_none() && visible_by_id(&dl_after, "icon-check").is_some(),
        "GroupCopied must swap copy child for check child immediately"
    );
    assert!(
        dl_after.cmds.iter().any(|c| matches!(
            c,
            DrawCmd::Rect { fill, .. } | DrawCmd::RoundedRect { fill, .. }
                if *fill == Color::rgb(37, 99, 235)
        )),
        "StyleState::Copied bg override must be active"
    );
    assert!(host.next_wake_ms().is_some(), "timer armed until 1.5s expiry");

    // Advance 1,499 ms: still copied.
    clock.advance_ms(COPIED_STATE_DURATION_MS - 1);
    assert!(!host.tick(), "copied state must remain active before 1500 ms");

    // Advance 1 ms (total 1,500 ms): expires cleanly, swaps back to Copy, arms 0 timers!
    clock.advance_ms(1);
    assert!(host.tick(), "copied state must expire at 1500 ms");
    assert!(visible_by_id(host.display_list(), "icon-copy").is_some());
    assert!(visible_by_id(host.display_list(), "icon-check").is_none());
    assert_eq!(host.next_wake_ms(), None, "0 timers armed after expiry");

    // 3. Keyboard activation via Enter and Space on focused copy buttons.
    let _ = host.set_focus(Some("kb-btn".into()));
    let _ = host.handle_input(InputEvent {
        seq: 3,
        ts_ns: 3_000,
        kind: InputEventKind::KeyDown {
            key: "Enter".into(),
            modifiers: 0,
            repeat: false,
        },
    });
    assert_eq!(host.clipboard(), "keyboard-secret-1");

    let _ = host.set_focus(Some("sp-btn".into()));
    let _ = host.handle_input(InputEvent {
        seq: 4,
        ts_ns: 4_000,
        kind: InputEventKind::KeyDown {
            key: "Space".into(),
            modifiers: 0,
            repeat: false,
        },
    });
    assert_eq!(host.clipboard(), "space-secret-2");

    // 4. Plugin copy: clipped-out button has no HitBox; real press inside slot copies bounded sanitized text.
    assert!(
        !dl0.hit_boxes.iter().any(|h| h.id.contains("p-hidden")),
        "clipped-out plugin copy button must not have a HitBox"
    );
    let p_hb = dl0
        .hit_boxes
        .iter()
        .find(|h| h.id == "plugin:p1:p-cp")
        .ok_or("missing visible plugin copy HitBox")?
        .rect;
    let _ = host.handle_input(InputEvent {
        seq: 5,
        ts_ns: 5_000,
        kind: InputEventKind::PointerDown {
            x: p_hb.x + 5.0,
            y: p_hb.y + 5.0,
            button: 0,
            modifiers: 0,
        },
    });
    let _ = host.handle_input(InputEvent {
        seq: 6,
        ts_ns: 6_000,
        kind: InputEventKind::PointerUp {
            x: p_hb.x + 5.0,
            y: p_hb.y + 5.0,
            button: 0,
            modifiers: 0,
        },
    });
    assert!(
        !host.clipboard().contains('\u{202E}'),
        "plugin copied text must strip BiDi overrides"
    );
    assert_eq!(
        host.clipboard().chars().count(),
        UNTRUSTED_MAX_COPY_CHARS,
        "plugin copied text must be bounded to UNTRUSTED_MAX_COPY_CHARS"
    );
    assert!(
        visible_by_id(host.display_list(), "host-group-spy").is_none(),
        "plugin copy press must not activate an enclosing host GroupCopied state"
    );
    Ok(())
}

// Incremental VirtualList measure + reading position

#[test]
fn virtual_list_incremental_measure_and_reading_position() -> TestRes {
    let fonts = load_dejavu_bundle()?;
    let meas = std::sync::Arc::new(FontMeasurer::from_bundle(&fonts).map_err(|e| e.to_string())?);
    let rows = 2_000_usize;
    let keys: Vec<String> = (0..rows).map(|i| format!("row-{i}")).collect();
    let make_row = |i: usize, extra: &str| {
        column([
            text(format!("Message #{i} — author")).size(12.0),
            rich_text([
                span(format!(
                    "Body text for row {i}: wrapping inbox message prose across multiple tokens so skrifa shapes and wraps it.{extra}"
                ))
                .size(14.0),
                code_span("inline_code()")
                    .size(12.5)
                    .bg(Color::rgb(40, 40, 46)),
            ])
            .line_height(20.0),
        ])
        .id(format!("row-{i}"))
        .gap(4.0)
        .padding((12.0, 6.0))
    };

    let build_list = |stream_suffix: &str| {
        let items: Vec<_> = (0..rows)
            .map(|i| {
                if i == rows - 1 {
                    make_row(i, stream_suffix)
                } else {
                    make_row(i, "")
                }
            })
            .collect();
        virtual_list("mail-2k", rows as u64, 0, keys.clone(), items)
            .follows_end(true)
            .height(600.0)
    };

    // --- BEFORE (uncached layout_with_extras, measures all 2,000 rows every frame)
    let view_a = build_list(" [token 1]");
    let view_b = build_list(" [token 1] [token 2] streaming more words");
    let empty_children = BTreeMap::new();
    let offsets = BTreeMap::new();
    let uncached_input = LayoutInput {
        root: &view_b.root,
        viewport_w: 640.0,
        viewport_h: 600.0,
        scale_factor: 1.0,
        bg: Color::rgb(20, 20, 20),
        frame_seq: 1,
        last_input_seq: 0,
        last_input_ts_ns: 0,
        hovered_id: None,
        focused_id: None,
        caret: None,
        scroll_offsets: &offsets,
        child_views: &empty_children,
        measurer: meas.as_ref(),
        untrusted_bounds: ViewBounds::untrusted(),
    };
    let t_before_0 = std::time::Instant::now();
    let out_uncached = layout_with_extras(&uncached_input, &LayoutExtras::default());
    let before_ms = t_before_0.elapsed().as_secs_f64() * 1_000.0;
    assert_eq!(
        out_uncached.virtual_items_measured, rows as u64,
        "uncached layout must measure all {rows} rows"
    );

    // --- AFTER (MycenaHost with incremental VirtualListMeasureCache)
    let mut host = MycenaHost::new(MycenaConfig::headless(640.0, 600.0).with_measurer(meas.clone()));
    let _ = host.set_root_view(view_a);
    assert_eq!(
        host.last_virtual_items_measured(),
        rows as u64,
        "initial cold render measures all {rows} rows once"
    );

    // Stream 1 changed row (row 1999): must measure ONLY 1 row!
    let t_after_0 = std::time::Instant::now();
    let _ = host.set_root_view(view_b);
    let after_ms = t_after_0.elapsed().as_secs_f64() * 1_000.0;
    let after_measured = host.last_virtual_items_measured();
    eprintln!(
        "BENCH_P2_2000_ROWS: before_ms={before_ms:.2} before_measured={} after_ms={after_ms:.2} after_measured={after_measured}",
        out_uncached.virtual_items_measured
    );
    assert_eq!(
        after_measured, 1,
        "streaming 1 of {rows} rows must measure ONLY 1 row, measured {after_measured}"
    );

    // Identical view again -> 0 rows measured!
    let view_b_again = build_list(" [token 1] [token 2] streaming more words");
    let _ = host.set_root_view(view_b_again);
    assert_eq!(
        host.last_virtual_items_measured(),
        0,
        "unchanged 2,000-row list must measure 0 rows"
    );

    // Invalidation checks: width change, scale change, font generation bump must re-measure!
    let _ = host.handle_input(InputEvent {
        seq: 1,
        ts_ns: 1_000,
        kind: InputEventKind::Resize {
            width: 520.0,
            height: 600.0,
            scale_factor: 1.0,
        },
    });
    assert_eq!(
        host.last_virtual_items_measured(),
        rows as u64,
        "width change must re-measure all rows"
    );
    let _ = host.handle_input(InputEvent {
        seq: 2,
        ts_ns: 2_000,
        kind: InputEventKind::Resize {
            width: 520.0,
            height: 600.0,
            scale_factor: 2.0,
        },
    });
    assert_eq!(
        host.last_virtual_items_measured(),
        rows as u64,
        "scale change must re-measure all rows"
    );
    host.bump_font_generation();
    let _ = host.relayout();
    assert_eq!(
        host.last_virtual_items_measured(),
        rows as u64,
        "font generation bump must re-measure all rows"
    );

    // --- Reading position preservation when heights ABOVE the viewport grow!
    let mut host_rp = MycenaHost::new(MycenaConfig::headless(400.0, 200.0).with_measurer(meas));
    let rp_keys: Vec<String> = (0..100).map(|i| format!("r{i}")).collect();
    let build_rp = |r5_h: f32| {
        let items: Vec<_> = (0..100)
            .map(|i| {
                let h = if i == 5 { r5_h } else { 30.0 };
                panel(text(format!("Item {i}"))).id(format!("rp-{i}")).height(h)
            })
            .collect();
        virtual_list("rp-list", 100, 0, rp_keys.clone(), items)
            .follows_end(true)
            .gap(0.0)
            .height(200.0)
    };
    let _ = host_rp.set_root_view(build_rp(30.0));
    // Scroll up from bottom so row r50 is anchored in view (disengages stick_to_bottom).
    let _ = host_rp.jump_to_top("rp-list");
    let dl_mid = host_rp
        .handle_input(InputEvent {
            seq: 10,
            ts_ns: 10_000,
            kind: InputEventKind::Wheel {
                x: 100.0,
                y: 100.0,
                delta_x: 0.0,
                delta_y: 1_480.0,
            },
        })
        .clone();
    let r50_before = visible_by_id(&dl_mid, "rp-50")
        .ok_or("rp-50 should be visible after scrolling to y=1480")?
        .rect;

    // Grow row r5 (far above r50) from 30px to 150px (+120px):
    // 1. Only 1 row (r5) is re-measured across pass 1 + pass 2!
    // 2. rp-50 stays at the EXACT same viewport y!
    let dl_grown = host_rp.set_root_view(build_rp(150.0)).clone();
    assert_eq!(
        host_rp.last_virtual_items_measured(),
        1,
        "growing 1 row above reading position must measure ONLY 1 row across scroll-reconcile passes"
    );
    let r50_after = visible_by_id(&dl_grown, "rp-50")
        .ok_or("rp-50 must stay visible after row above grows")?
        .rect;
    assert!(
        (r50_after.y - r50_before.y).abs() <= 0.5,
        "reading position drifted when row above grew: before y={} after y={}",
        r50_before.y,
        r50_after.y
    );
    Ok(())
}

/// A list that becomes lower or higher, as when an input box under it grows, measures only the items whose height has
/// to do with its own, and shows what a new host shows.
#[test]
fn a_lists_own_height_concerns_few_items() -> TestRes {
    let meas = std::sync::Arc::new(FontMeasurer::from_bundle(&load_dejavu_bundle()?).map_err(|e| e.to_string())?);
    let long = "word ".repeat(3_000);
    let list = |height: f32| {
        let mut items: Vec<_> = (0..200)
            .map(|i| match i {
                6 => text(long.clone()),
                1 => column(vec![text("a share")]).height_share(0.5),
                2 => column(vec![text("grows"), column(vec![text("in it")]).grow(1.0)]),
                3 => image("low"),
                4 => image("high"),
                5 => scroll(ScrollAxis::X, "code", text("x".repeat(400))),
                _ => row(vec![text(format!("row {i}")), column(vec![text("beside")]).grow(1.0)]),
            })
            .collect();
        for (i, item) in items.iter_mut().enumerate() {
            *item = std::mem::replace(item, empty()).id(format!("i{i}"));
        }
        let keys = (0..200).map(|i| format!("k{i}")).collect();
        // As the root it would take the window's height, whatever it asks for.
        column(vec![
            column(vec![virtual_list("l", 200, 0, keys, items)]).height(height),
        ])
    };
    let host = |height: f32| {
        let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 900.0).with_measurer(meas.clone()));
        host.register_image_size("low", 100, 50);
        host.register_image_size("high", 100, 550);
        let _ = host.set_root_view(list(height));
        host
    };
    let mut lives = host(600.0);
    for (height, again) in [(580.0, 2), (560.0, 2), (500.0, 3), (700.0, 3), (600.0, 2)] {
        let _ = lives.set_root_view(list(height));
        let measured = lives.last_virtual_items_measured();
        let new = host(height);
        assert_eq!(lives.display_list().cmds, new.display_list().cmds, "at {height}");
        assert_eq!(lives.scroll_states(), new.scroll_states(), "at {height}");
        assert_eq!(
            measured, again,
            "at {height}: the share, the growing one, and the cut image"
        );
    }
    Ok(())
}

/// What an item was measured at is used again only if all it was measured from is the same: the list shows what a
/// host shows that never had another state.
#[test]
fn item_heights_follow_the_lists_height_and_the_size_of_an_image() -> TestRes {
    let meas = std::sync::Arc::new(FontMeasurer::from_bundle(&load_dejavu_bundle()?).map_err(|e| e.to_string())?);
    let list = |height: f32| {
        let items = vec![image("pic"), panel(text("under it")).id("under").height(30.0)];
        virtual_list("pics", 2, 0, vec!["pic".into(), "under".into()], items).height(height)
    };
    let host = |height: f32, size: Option<(u32, u32)>| {
        let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 600.0).with_measurer(meas.clone()));
        if let Some((w, h)) = size {
            host.register_image_size("pic", w, h);
        }
        let _ = host.set_root_view(list(height));
        host
    };
    let under = |host: &MycenaHost| visible_by_id(host.display_list(), "under").map(|b| b.rect);

    let mut grows = host(500.0, Some((100, 300)));
    let _ = grows.set_root_view(list(200.0));
    assert_eq!(
        under(&grows),
        under(&host(200.0, Some((100, 300)))),
        "the list became lower"
    );
    let _ = grows.set_root_view(list(500.0));
    assert_eq!(under(&grows), under(&host(500.0, Some((100, 300)))), "and higher again");

    let mut learns = host(500.0, None);
    learns.register_image_size("pic", 100, 300);
    let _ = learns.relayout();
    assert_eq!(
        under(&learns),
        under(&host(500.0, Some((100, 300)))),
        "the size became known"
    );
    assert_ne!(under(&learns), under(&host(500.0, None)), "it matters");
    learns.remove_image_size("pic");
    let _ = learns.relayout();
    assert_eq!(under(&learns), under(&host(500.0, None)), "and was forgotten");
    Ok(())
}

// Coalesced SetViews, lossless > 64 burst, & 2,000 per-row fragments

#[test]
fn coalesced_set_views_lossless_burst_and_2000_fragment_rows() -> TestRes {
    use funga_stroma::Runtime;
    use funga_stroma::{Key, Plugin, Read, Setup, SetupError, To};
    use std::sync::Arc;

    let fonts = load_dejavu_bundle()?;
    let meas = Arc::new(FontMeasurer::from_bundle(&fonts).map_err(|e| e.to_string())?);

    // --- 3A. Coalesce 50 SetView messages arriving before next frame into ONE relayout (newest wins)
    let rt = Runtime::stepped(42);
    let (_, ui) = rt
        .add(
            MycenaPlugin::new(MycenaConfig::headless(640.0, 480.0).with_measurer(meas.clone())),
            "ui",
        )
        .map_err(|e| e.to_string())?;
    let _ = rt.run_until_settled(10_000);
    let base_frames = ui
        .facts
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("missing facts")?
        .frames_laid_out;

    let child_keys: Vec<String> = (0..20).map(|i| format!("frag-{i}")).collect();
    let root_kids: Vec<_> = child_keys.iter().map(|k| child(k.as_str())).collect();
    ui.set_view
        .try_send(SetView::new("root", column(root_kids).gap(0.0)))
        .map_err(|e| e.to_string())?;
    // Push 49 more SetViews (50 total), overwriting frag-0 three times and frag-1 twice!
    for i in 0..20_usize {
        ui.set_view
            .try_send(SetView::new(
                format!("frag-{i}"),
                text(format!("v1-{i}")).id(format!("id-{i}")),
            ))
            .map_err(|e| e.to_string())?;
    }
    for i in 0..20_usize {
        ui.set_view
            .try_send(SetView::new(
                format!("frag-{i}"),
                text(format!("v2-{i}")).id(format!("id-{i}")),
            ))
            .map_err(|e| e.to_string())?;
    }
    for _ in 0..5 {
        ui.set_view
            .try_send(SetView::new("frag-0", text("v-intermediate").id("id-0")))
            .map_err(|e| e.to_string())?;
    }
    ui.set_view
        .try_send(SetView::new("frag-0", text("v-newest-0").id("id-0")))
        .map_err(|e| e.to_string())?;
    ui.set_view
        .try_send(SetView::new("frag-1", text("v-newest-1").id("id-1")))
        .map_err(|e| e.to_string())?;
    for _ in 0..2 {
        ui.set_view
            .try_send(SetView::new("frag-2", text("v-newest-2").id("id-2")))
            .map_err(|e| e.to_string())?;
    }

    let _ = rt.run_until_settled(20_000);
    let after_frames = ui
        .facts
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("missing facts")?
        .frames_laid_out;
    assert_eq!(
        after_frames - base_frames,
        1,
        "50 SetView messages arriving before next frame must coalesce into 1 relayout (got {})",
        after_frames - base_frames
    );
    let dl = ui.display_list.get().map_err(|e| e.to_string())?.ok_or("missing dl")?;
    assert_eq!(visible_by_id(&dl, "id-0").ok_or("missing id-0")?.label, "v-newest-0");
    assert_eq!(visible_by_id(&dl, "id-1").ok_or("missing id-1")?.label, "v-newest-1");
    assert_eq!(visible_by_id(&dl, "id-2").ok_or("missing id-2")?.label, "v-newest-2");
    assert_eq!(visible_by_id(&dl, "id-19").ok_or("missing id-19")?.label, "v2-19");
    assert_eq!(
        rt.pending_oneshot_timers(),
        0,
        "coalescing must leave 0 timers armed at rest"
    );
    rt.shutdown();

    // --- 3B. Lossless > 64 burst: 150 concurrent fragments via bind_fragment_view + FragmentOutbox
    #[derive(Clone, funga_stroma::Message)]
    #[message(name = "test/UpdateFragView@1", key = Key)]
    struct UpdateFragView(funga_mycena::proto::View);

    struct BurstSource {
        count: usize,
        set_view: To<SetView>,
    }
    struct BurstFace {
        updates: Vec<To<UpdateFragView>>,
    }
    impl Plugin for BurstSource {
        type Face = BurstFace;
        fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let mut updates = Vec::with_capacity(self.count);
            for i in 0..self.count {
                let key = format!("b-{i}");
                let k = Key::from(key.as_str());
                let slot = s.state_with(k.clone(), text(format!("init-{i}")).id(format!("bid-{i}")));
                let upd = s.message::<UpdateFragView>(k);
                let _ = s
                    .group(slot)
                    .on(
                        upd,
                        |m: funga_stroma::In<UpdateFragView>, st: &mut funga_mycena::proto::View| {
                            *st = m.into_inner().0;
                        },
                    )
                    .finish();
                let rd: Read<funga_mycena::proto::View> = slot.read_only();
                let _ = bind_fragment_view(s, self.set_view, key, rd);
                updates.push(upd);
            }
            Ok(BurstFace { updates })
        }
    }

    let rt_burst = Runtime::stepped(77);
    let (_, ui_b) = rt_burst
        .add(
            MycenaPlugin::new(MycenaConfig::headless(400.0, 400.0).with_measurer(meas.clone())),
            "ui-burst",
        )
        .map_err(|e| e.to_string())?;
    let (_, src) = rt_burst
        .add(
            BurstSource {
                count: 150,
                set_view: ui_b.set_view,
            },
            "src",
        )
        .map_err(|e| e.to_string())?;
    // Immediately send newer views to fragments 100..150 while > 64 are already queued!
    for (i, upd) in src.updates.iter().enumerate().skip(100) {
        upd.try_send(UpdateFragView(text(format!("newer-{i}")).id(format!("bid-{i}"))))
            .map_err(|e| e.to_string())?;
    }
    let outcome = rt_burst.run_until_settled(200_000);
    assert!(
        outcome.is_quiescent_except_periodic(),
        "150-fragment burst must settle cleanly, got {outcome:?}"
    );
    // Verify EVERY SINGLE ONE of the 150 fragments landed in ui_b.views with its newest view!
    for i in 0..150_usize {
        let key = Key::from(format!("b-{i}").as_str());
        let stored = rt_burst
            .block_on(ui_b.views.get(key))
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("fragment b-{i} was LOST in >64 burst!"))?;
        let expected_txt = if i >= 100 {
            format!("newer-{i}")
        } else {
            format!("init-{i}")
        };
        let got_txt = match &stored.root {
            funga_mycena::proto::ViewNode::Text { text, .. } => text.as_str(),
            other => return Err(format!("unexpected node for b-{i}: {other:?}")),
        };
        assert_eq!(got_txt, expected_txt, "fragment b-{i} must keep its newest view");
    }

    // Also verify FragmentOutbox over 64-slot ui_b.set_view (150 items pushed, overwritten while full).
    let mut outbox = FragmentOutbox::new();
    for i in 0..150_usize {
        outbox.push(format!("ob-{i}"), text(format!("ob-v1-{i}")));
    }
    let first_sent = outbox.flush(ui_b.set_view).map_err(|e| e.to_string())?;
    assert!(
        first_sent > 0 && !outbox.is_empty(),
        "first flush of 150 into 64-slot mailbox should partially drain and retain the rest"
    );
    // Overwrite all still-unsent items with v2 before draining!
    for i in 0..150_usize {
        let k = format!("ob-{i}");
        if outbox.contains_key(&k) {
            outbox.push(k, text(format!("ob-v2-{i}")));
        }
    }
    let mut guard = 0_usize;
    while !outbox.is_empty() && guard < 16 {
        let _ = rt_burst.run_until_settled(50_000);
        let _ = outbox.flush(ui_b.set_view).map_err(|e| e.to_string())?;
        guard += 1;
    }
    assert!(outbox.is_empty(), "outbox must completely drain");
    let _ = rt_burst.run_until_settled(50_000);
    for i in 0..150_usize {
        let key = Key::from(format!("ob-{i}").as_str());
        assert!(
            rt_burst
                .block_on(ui_b.views.get(key))
                .map_err(|e| e.to_string())?
                .is_some(),
            "outbox fragment ob-{i} must not be lost"
        );
    }
    rt_burst.shutdown();

    // 2,000-row per-row-fragment mail list (40 visible): incremental row update measurement.
    let rows = 2_000_usize;
    let row_h = 30.0_f32;
    let vp_h = 1_200.0_f32; // 1200 / 30 = exactly 40 visible rows!
    let make_frag_row = |i: usize, suffix: &str| {
        row([
            rich_text([
                span(format!("Row {i}: mail message content{suffix}")).size(13.0),
                code_span("fn_ok()").size(12.0).bg(Color::rgb(40, 42, 46)),
            ])
            .id(format!("txt-{i}"))
            .selectable(true)
            .grow(1.0),
            button("Copy")
                .id(format!("cp-{i}"))
                .copies(format!("copy-{i}"))
                .visible(false)
                .when(
                    StyleState::GroupHover(format!("grp-{i}")),
                    StyleOverride::new().visible(true),
                ),
        ])
        .id(format!("mail-row-{i}"))
        .group(format!("grp-{i}"))
        .height(row_h)
        .padding((8.0, 4.0))
    };

    let keys: Vec<String> = (0..rows).map(|i| format!("mail-row-{i}")).collect();
    let stubs: Vec<_> = keys.iter().map(|k| child(k.as_str())).collect();
    let root_vl = virtual_list("mail-frag-vl", rows as u64, 0, keys, stubs)
        .follows_end(true)
        .gap(0.0)
        .height(vp_h);

    // Measure on MycenaHost directly
    let mut host = MycenaHost::new(MycenaConfig::headless(720.0, vp_h).with_measurer(meas.clone()));
    let mut init_batch = Vec::with_capacity(rows + 1);
    for i in 0..rows {
        init_batch.push((format!("mail-row-{i}"), make_frag_row(i, "")));
    }
    init_batch.push(("root".to_owned(), root_vl.clone()));
    let dl_cold = host.set_views_batch(init_batch).clone();
    let visible_rows = dl_cold
        .semantics
        .iter()
        .filter(|s| s.id.starts_with("mail-row-") && s.rect.bottom() > 0.0 && s.rect.y < vp_h)
        .count();
    assert_eq!(
        visible_rows, 40,
        "expected exactly 40 visible rows out of 2,000 (1200px / 30px), got {visible_rows}"
    );

    // Warm one streaming frame, then measure average over 10 streaming token updates to row 1999!
    let _ = host.set_view("mail-row-1999", make_frag_row(1999, " warm"));
    assert_eq!(
        host.last_virtual_items_measured(),
        1,
        "updating 1 fragment row out of 2,000 must measure ONLY 1 row"
    );
    let stream_iters = 10_usize;
    let t_host = std::time::Instant::now();
    for k in 0..stream_iters {
        let _ = host.set_view("mail-row-1999", make_frag_row(1999, &format!(" tok-{k}")));
        assert_eq!(host.last_virtual_items_measured(), 1);
    }
    let host_stream_ms = t_host.elapsed().as_secs_f64() * 1_000.0 / (stream_iters as f64);

    // Measure end-to-end through MycenaPlugin (SetViews initial mount -> 1 relayout, then streaming SetView)
    let rt_feed = Runtime::stepped(99);
    let (_, ui_feed) = rt_feed
        .add(
            MycenaPlugin::new(MycenaConfig::headless(720.0, vp_h).with_measurer(meas)),
            "ui-feed",
        )
        .map_err(|e| e.to_string())?;
    let _ = rt_feed.run_until_settled(10_000);
    let frames_before_mount = ui_feed
        .facts
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("missing facts")?
        .frames_laid_out;
    let mut mount_msgs = Vec::with_capacity(rows + 1);
    for i in 0..rows {
        mount_msgs.push(SetView::new(format!("mail-row-{i}"), make_frag_row(i, "")));
    }
    mount_msgs.push(SetView::new("root", root_vl));
    ui_feed
        .set_views
        .try_send(SetViews::try_new(mount_msgs).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    let _ = rt_feed.run_until_settled(20_000);
    let frames_after_mount = ui_feed
        .facts
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("missing facts")?
        .frames_laid_out;
    assert_eq!(
        frames_after_mount - frames_before_mount,
        1,
        "mounting 2,000 row fragments + root via SetViews must run 1 relayout"
    );

    let t_plugin = std::time::Instant::now();
    for k in 0..stream_iters {
        ui_feed
            .set_view
            .try_send(SetView::new(
                "mail-row-1999",
                make_frag_row(1999, &format!(" plug-{k}")),
            ))
            .map_err(|e| e.to_string())?;
        let _ = rt_feed.run_until_settled(20_000);
    }
    let plugin_stream_ms = t_plugin.elapsed().as_secs_f64() * 1_000.0 / (stream_iters as f64);
    let frames_after_stream = ui_feed
        .facts
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("missing facts")?
        .frames_laid_out;
    assert_eq!(
        frames_after_stream - frames_after_mount,
        stream_iters as u64,
        "each settled streaming update produces 1 frame"
    );
    eprintln!(
        "BENCH_P3_2000_FRAG_40_VIS: visible_rows={visible_rows} host_stream_ms={host_stream_ms:.2} plugin_stream_ms={plugin_stream_ms:.2} rows_measured=1"
    );
    rt_feed.shutdown();
    Ok(())
}

// Read<WindowSize> & Read<ColorScheme>

#[test]
fn window_size_and_color_scheme_publish_only_on_change() -> TestRes {
    use funga_stroma::Runtime;
    use funga_stroma::{Key, Plugin, Read, Setup, SetupError, Watch};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // 1. Codec roundtrip for ColorScheme and InputEventKind::ColorSchemeChanged
    for scheme in [ColorScheme::Unknown, ColorScheme::Light, ColorScheme::Dark] {
        let decoded = ColorScheme::from_bytes(&scheme.to_bytes()).map_err(|e| e.0)?;
        assert_eq!(decoded, scheme);
        let ev = InputEvent {
            seq: 7,
            ts_ns: 99,
            kind: InputEventKind::ColorSchemeChanged { scheme },
        };
        let dec_ev = InputEvent::from_bytes(&ev.to_bytes()).map_err(|e| e.0)?;
        assert_eq!(dec_ev, ev);
    }

    // 2. Stepped runtime watchers counting every publication of window_size and color_scheme
    struct EnvWatchers {
        window_size: Read<WindowSize>,
        color_scheme: Read<ColorScheme>,
        ws_updates: Arc<AtomicUsize>,
        cs_updates: Arc<AtomicUsize>,
    }
    impl Plugin for EnvWatchers {
        type Face = ();
        fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let ws_n = self.ws_updates;
            let cs_n = self.cs_updates;
            s.actor(
                move |_w: Watch<WindowSize>| {
                    ws_n.fetch_add(1, Ordering::SeqCst);
                },
                self.window_size,
            );
            s.actor(
                move |_c: Watch<ColorScheme>| {
                    cs_n.fetch_add(1, Ordering::SeqCst);
                },
                self.color_scheme,
            );
            Ok(())
        }
    }

    let rt = Runtime::stepped(104);
    let (_, ui) = rt
        .add(MycenaPlugin::new(MycenaConfig::headless(800.0, 600.0)), "ui-env")
        .map_err(|e| e.to_string())?;
    let ws_updates = Arc::new(AtomicUsize::new(0));
    let cs_updates = Arc::new(AtomicUsize::new(0));
    let _ = rt
        .add(
            EnvWatchers {
                window_size: ui.window_size,
                color_scheme: ui.color_scheme,
                ws_updates: Arc::clone(&ws_updates),
                cs_updates: Arc::clone(&cs_updates),
            },
            "watchers",
        )
        .map_err(|e| e.to_string())?;
    let _ = rt.run_until_settled(10_000);

    assert_eq!(
        ui.window_size.get().map_err(|e| e.to_string())?,
        Some(WindowSize {
            width: 800.0,
            height: 600.0,
            scale_factor: 1.0,
        })
    );
    assert_eq!(
        ui.color_scheme.get().map_err(|e| e.to_string())?,
        Some(ColorScheme::Unknown)
    );
    let ws0 = ws_updates.load(Ordering::SeqCst);
    let cs0 = cs_updates.load(Ordering::SeqCst);
    let frames0 = ui
        .facts
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("missing facts")?
        .frames_laid_out;

    // Duplicate resize (exact + sub-pixel identical after snap) -> 0 updates, 0 relayouts!
    for (seq, (w, h)) in [(1, (800.0, 600.0)), (2, (800.2, 599.8))] {
        ui.raw_input
            .try_send(InputEvent {
                seq,
                ts_ns: seq * 1_000,
                kind: InputEventKind::Resize {
                    width: w,
                    height: h,
                    scale_factor: 1.0,
                },
            })
            .map_err(|e| e.to_string())?;
    }
    let _ = rt.run_until_settled(10_000);
    assert_eq!(
        ws_updates.load(Ordering::SeqCst),
        ws0,
        "identical Resize must NOT re-publish window_size"
    );
    assert_eq!(
        ui.facts
            .get()
            .map_err(|e| e.to_string())?
            .ok_or("missing facts")?
            .frames_laid_out,
        frames0,
        "identical Resize must trigger 0 relayouts"
    );

    // Real resize -> exactly +1 update!
    ui.raw_input
        .try_send(InputEvent {
            seq: 3,
            ts_ns: 3_000,
            kind: InputEventKind::Resize {
                width: 1024.0,
                height: 768.0,
                scale_factor: 2.0,
            },
        })
        .map_err(|e| e.to_string())?;
    let _ = rt.run_until_settled(10_000);
    assert_eq!(ws_updates.load(Ordering::SeqCst), ws0 + 1);
    assert_eq!(
        ui.window_size.get().map_err(|e| e.to_string())?,
        Some(WindowSize {
            width: 1024.0,
            height: 768.0,
            scale_factor: 2.0,
        })
    );

    // Duplicate ColorSchemeChanged(Unknown) -> 0 updates!
    ui.raw_input
        .try_send(InputEvent {
            seq: 4,
            ts_ns: 4_000,
            kind: InputEventKind::ColorSchemeChanged {
                scheme: ColorScheme::Unknown,
            },
        })
        .map_err(|e| e.to_string())?;
    let _ = rt.run_until_settled(10_000);
    assert_eq!(cs_updates.load(Ordering::SeqCst), cs0);

    // Real change -> Dark (+1), duplicate Dark (+0), real change -> Light (+1)!
    for (seq, scheme) in [(5, ColorScheme::Dark), (6, ColorScheme::Dark), (7, ColorScheme::Light)] {
        ui.raw_input
            .try_send(InputEvent {
                seq,
                ts_ns: seq * 1_000,
                kind: InputEventKind::ColorSchemeChanged { scheme },
            })
            .map_err(|e| e.to_string())?;
        let _ = rt.run_until_settled(10_000);
    }
    assert_eq!(
        cs_updates.load(Ordering::SeqCst),
        cs0 + 2,
        "color_scheme must publish only on real change (Dark, then Light)"
    );
    assert_eq!(
        ui.color_scheme.get().map_err(|e| e.to_string())?,
        Some(ColorScheme::Light)
    );
    assert_eq!(
        ws_updates.load(Ordering::SeqCst),
        ws0 + 1,
        "ColorSchemeChanged must NOT re-publish window_size"
    );

    rt.shutdown();
    Ok(())
}

/// A list with a place of 48 above its rows that is not a row itself: it has no key.
fn keyless_top(rows: std::ops::Range<u32>, slot: bool) -> funga_mycena::View {
    let mut keys: Vec<String> = rows.clone().map(|n| format!("r{n}")).collect();
    let mut items: Vec<funga_mycena::View> = rows
        .map(|n| column(vec![text(format!("row {n}")).id(format!("row-{n}"))]).height(30.0))
        .collect();
    if slot {
        keys.insert(0, String::new());
        items.insert(0, empty().height(48.0));
    }
    virtual_list("older", keys.len() as u64, 0, keys, items)
        .follows_end(true)
        .gap(0.0)
        .height(300.0)
}

fn row_y(dl: &funga_mycena::proto::DisplayList, n: u32) -> Result<f32, String> {
    visible_by_id(dl, &format!("row-{n}"))
        .map(|b| b.rect.y)
        .ok_or_else(|| format!("row {n} is not shown"))
}

fn wheel(host: &mut MycenaHost, seq: u64, delta_y: f32) {
    let kind = InputEventKind::Wheel {
        x: 50.0,
        y: 100.0,
        delta_x: 0.0,
        delta_y,
    };
    let _ = host.handle_input(InputEvent {
        seq,
        ts_ns: seq * 1_000,
        kind,
    });
}

#[test]
fn an_item_without_a_key_is_not_the_place_that_is_read() -> TestRes {
    // (the place goes away with the older rows, scrolled down from the top)
    for (slot_stays, down) in [(true, 0.0), (false, 0.0), (true, 20.0), (false, 20.0), (true, 75.0)] {
        let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 300.0));
        let _ = host.set_root_view(keyless_top(100..140, true));
        wheel(&mut host, 1, -10_000.0);
        if down > 0.0 {
            wheel(&mut host, 2, down);
        }
        let before = row_y(host.display_list(), 103)?;
        let dl = host.set_root_view(keyless_top(60..140, slot_stays)).clone();
        let after = row_y(&dl, 103)?;
        if (before - after).abs() > 0.5 {
            return Err(format!(
                "slot stays {slot_stays}, {down} down: row 103 went from {before} to {after}"
            ));
        }
    }
    Ok(())
}

#[test]
fn a_list_without_keys_scrolls_as_before() -> TestRes {
    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 300.0));
    let list = |last: u32| {
        let items = (0..last)
            .map(|n| column(vec![text("x").id(format!("row-{n}"))]).height(30.0))
            .collect();
        virtual_list("older", u64::from(last), 0, vec![String::new(); last as usize], items)
            .follows_end(true)
            .gap(0.0)
            .height(300.0)
    };
    let _ = host.set_root_view(list(40));
    wheel(&mut host, 1, -10_000.0);
    wheel(&mut host, 2, 60.0);
    let before = row_y(host.display_list(), 5)?;
    let dl = host.set_root_view(list(41)).clone();
    let after = row_y(&dl, 5)?;
    if (before - after).abs() > 0.5 {
        return Err(format!("row 5 went from {before} to {after}"));
    }
    Ok(())
}
