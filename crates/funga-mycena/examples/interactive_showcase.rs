//! Runnable showcase exercising states and groups, overlays, tooltips, drag handles, text
//! selection, links, auto-growing text fields, and motion loops through `MycenaHost`,
//! `CpuRasterizer`, and the verification kit.
//!
//! Run with `--export <dir>` to write `<dir>/display-list.json` and `<dir>/native.png` for
//! browser parity verification with `node browser/verify-browsers.mjs`.

use funga_mycena::color::Color;
use funga_mycena::font::{FontBundle, FontMeasurer};
use funga_mycena::host::{ActionRegistry, MycenaConfig, MycenaHost};
use funga_mycena::motion::{EasingCurve, ManualClock, TransitionProperty};
use funga_mycena::overlay::{OverlayAlign, OverlayKind, OverlaySide};
use funga_mycena::proto::{
    Align, CursorShape, Edges, InputEvent, InputEventKind, LinkStyle, MotionLoop, StyleOverride, StyleState, SubmitKey,
    UntrustedViewPayload,
};
use funga_mycena::raster::{CpuRasterizer, write_png};
use funga_mycena::theme::Theme;
use funga_mycena::verify::{
    assert_all_inside_viewport, assert_no_missing_glyphs, assert_solid_fill_rgb, assert_text_ink_present,
    canonical_display_list_json, run_adversarial_raster_suite, visible_by_id,
};
use funga_mycena::view::{
    button, column, link, overlay, panel, plugin_slot, rich_text, row, spacer_px, span, text, text_input,
};
use funga_stroma::Codec;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn find_font_dir() -> Result<PathBuf, String> {
    if let Ok(env_dir) = std::env::var("MYCENA_TEST_FONT_DIR") {
        let dir = PathBuf::from(env_dir);
        if dir.join("DejaVuSans.ttf").is_file() {
            return Ok(dir);
        }
    }
    if let Ok(out) = std::process::Command::new("fc-list")
        .args(["--format", "%{file}\n"])
        .output()
    {
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            if let Some(parent) = Path::new(line.trim()).parent()
                && parent.join("DejaVuSans.ttf").is_file()
                && parent.join("DejaVuSansMono-Bold.ttf").is_file()
            {
                return Ok(parent.to_path_buf());
            }
        }
    }
    for candidate in [
        "/usr/share/fonts/truetype/dejavu",
        "/usr/share/fonts/dejavu",
        "/usr/share/fonts/TTF",
    ] {
        let dir = PathBuf::from(candidate);
        if dir.join("DejaVuSans.ttf").is_file() {
            return Ok(dir);
        }
    }
    Err("no static DejaVu font directory found".into())
}

fn load_fonts() -> Result<FontBundle, String> {
    let dir = find_font_dir()?;
    FontBundle::from_paths(
        &dir.join("DejaVuSans.ttf"),
        &dir.join("DejaVuSans-Bold.ttf"),
        &dir.join("DejaVuSansMono.ttf"),
        &dir.join("DejaVuSansMono-Bold.ttf"),
    )
    .map_err(|e| e.to_string())
}

fn ev(seq: u64, kind: InputEventKind) -> InputEvent {
    InputEvent {
        seq,
        ts_ns: seq.saturating_mul(1_000_000),
        kind,
    }
}

fn main() -> Result<(), String> {
    let args: Vec<String> = std::env::args().collect();
    let export_dir: Option<PathBuf> = args
        .windows(2)
        .find(|w| w.first().is_some_and(|a| a == "--export"))
        .and_then(|w| w.get(1))
        .map(PathBuf::from);

    let fonts = load_fonts()?;
    let measurer = Arc::new(FontMeasurer::from_bundle(&fonts).map_err(|e| e.to_string())?);
    let clock = ManualClock::new(0);
    let actions = ActionRegistry::new().into_shared();

    let theme = Theme::dark();
    let mut host = MycenaHost::new(
        MycenaConfig::headless(960.0, 620.0)
            .with_theme(theme)
            .with_measurer(measurer.clone())
            .with_actions(actions)
            .with_clock(clock.clone()),
    );

    let surface_sidebar = Color::rgb(16, 18, 22);
    let surface_card = theme.surface;
    let surface_hover = theme.panel;
    let border_col = theme.border;
    let fg = theme.fg;
    let fg_muted = theme.muted;
    let accent = theme.accent;
    let blue_link = theme.link;
    let blue_hover = theme.link_hover;

    // Sidebar: group-hover reveal, floating menu overlay, and stepped pulse loop.
    let sidebar_menu = column([
        button("Rename item").id("m-rename").role("menuitem"),
        button("Archive item").id("m-archive").role("menuitem"),
        button("Inspect state").id("m-inspect").role("menuitem"),
    ])
    .width(176.0)
    .bg(theme.panel)
    .border(1.0, border_col)
    .radius(8.0)
    .padding(6.0)
    .gap(4.0);

    let sidebar = column([
        text("SIDEBAR").size(11.0).bold().color(fg_muted),
        row([
            text("hovered-row").size(13.0).bold().color(fg),
            panel(text("...").size(12.0).bold().color(theme.accent_fg))
                .id("row-actions")
                .padding(Edges::xy(7.0, 2.0))
                .radius(4.0)
                .bg(accent)
                .opacity(0.0)
                .when(
                    StyleState::GroupHover("list-row".into()),
                    StyleOverride::new().opacity(1.0),
                ),
        ])
        .id("hovered-row-card")
        .group("list-row")
        .bg(surface_card)
        .when(StyleState::Hover, StyleOverride::new().bg(surface_hover))
        .padding(10.0)
        .radius(8.0)
        .gap(8.0),
        row([text("Working...").size(12.5).color(fg_muted)])
            .id("pulse-indicator")
            .animate(MotionLoop::Pulse {
                period_ms: 900,
                steps: 6,
                min_opacity: 0.4,
                max_opacity: 1.0,
            })
            .bg(surface_card)
            .radius(8.0)
            .padding(10.0)
            .gap(8.0),
        overlay(
            button("Open Menu")
                .id("menu-btn")
                .bg(surface_card)
                .border(1.0, border_col),
            OverlaySide::Bottom,
            OverlayAlign::Start,
            Some(sidebar_menu),
        )
        .id("sidebar-menu")
        .overlay_kind(OverlayKind::Menu)
        .trap_focus(false)
        .overlay_a11y("menu", "Sidebar actions"),
    ])
    .id("sidebar")
    .width(240.0)
    .bg(surface_sidebar)
    .padding(14.0)
    .gap(12.0);

    // Split-pane resize handle (ColResize cursor, separator role).
    let split_handle = panel(text(""))
        .id("split-handle")
        .width(6.0)
        .bg(border_col)
        .cursor(CursorShape::ColResize)
        .role("separator")
        .accessible_name("Resize sidebar");

    // Foreign plugin card exercising allowed untrusted features: selectable text, safe link, 1 pulse loop.
    let plugin_body = row([
        text("Foreign view: safe text + 1 loop + ").size(12.0).color(fg_muted),
        link("https://example.org", "https://example.org").id("plug-link"),
    ])
    .animate(MotionLoop::Pulse {
        period_ms: 1000,
        steps: 4,
        min_opacity: 0.7,
        max_opacity: 1.0,
    })
    .selectable(true)
    .padding(8.0)
    .gap(6.0);
    let plugin_payload = UntrustedViewPayload::new(plugin_body.to_bytes());

    // Main pane: tooltip, selection highlight, links, auto-grow text field + caret overlay + read-only field,
    // and foreign plugin slot.
    let main_pane = column([
        text("Mycena Interactive Showcase").size(16.0).bold().color(fg),
        column([
            text("Selectable prose: drag highlights across lines in reading order.")
                .id("sel-1")
                .size(13.0)
                .color(fg),
            text("Double-click selects a word, triple-click a block, Ctrl-C copies without waking the app.")
                .id("sel-2")
                .size(12.5)
                .color(fg_muted),
        ])
        .selectable(true)
        .padding(12.0)
        .bg(surface_card)
        .border(1.0, border_col)
        .radius(8.0)
        .gap(6.0),
        row([
            rich_text([
                span("Links: inspect ").color(fg_muted),
                span("crates/funga-mycena/src/host/mod.rs").color(blue_link),
                span(" · ").color(fg_muted),
            ])
            .id("prose-links")
            .link_span(
                1,
                "https://example.org/mycena/host",
                LinkStyle::new().color(blue_hover).underline(true),
            )
            .link_always_underline(true),
            link("Read docs", "https://example.org/docs")
                .id("docs-link")
                .link_always_underline(true),
        ])
        .gap(4.0),
        row([
            panel(text("Solid accent swatch").size(12.0).bold().color(Color::WHITE))
                .id("accent-swatch")
                .width(210.0)
                .height(34.0)
                .bg(accent)
                .radius(6.0)
                .padding(Edges::xy(12.0, 8.0))
                .transition(TransitionProperty::Bg, 160, EasingCurve::EaseOut),
            panel(text("Tooltip trigger").size(12.0).color(fg))
                .id("tooltip-trigger")
                .bg(surface_card)
                .border(1.0, border_col)
                .radius(6.0)
                .padding(Edges::xy(10.0, 8.0))
                .tooltip("Host-only tooltip (150ms delay, 0 app runs)", 150)
                .tooltip_side(OverlaySide::Right),
        ])
        .gap(12.0),
        overlay(
            text_input(
                "note-field",
                "Auto-grow note field (line 1)\nCaret box published on FocusState -> popover anchored below",
            )
            .multiline(true)
            .min_max_height(56.0, 120.0)
            .submit_key(SubmitKey::ModEnter)
            .text_field_a11y("textbox", "Note editor"),
            OverlaySide::Bottom,
            OverlayAlign::Start,
            Some(
                panel(text("alpha   beta   gamma").size(12.0).color(blue_hover))
                    .bg(theme.panel)
                    .border(1.0, border_col)
                    .radius(6.0)
                    .padding(Edges::xy(10.0, 6.0)),
            ),
        )
        .id("caret-ac")
        .overlay_kind(OverlayKind::Popover)
        .trap_focus(false)
        .anchor_to_caret("note-field"),
        spacer_px(34.0),
        text_input(
            "ro-field",
            "Read-only field: focusable, navigable, copyable; edits/paste blocked",
        )
        .read_only(true)
        .text_field_a11y("textbox", "Read-only output"),
        plugin_slot("demo-ext", Some(plugin_payload))
            .id("demo-plugin-slot")
            .title_badge("FOREIGN VIEW")
            .max_height(78.0),
    ])
    .grow(1.0)
    .padding(18.0)
    .gap(12.0);

    let root = row([sidebar, split_handle, main_pane]).align(Align::Stretch).gap(0.0);
    assert!(
        root.warnings.is_empty(),
        "showcase view must have zero ViewWarnings: {:?}",
        root.warnings
    );
    let dl0 = host.set_root_view(root).clone();

    // Activate text selection on sel-1.
    if let Some(sel1) = visible_by_id(&dl0, "sel-1") {
        let r = sel1.rect;
        let _ = host.handle_input(ev(
            1,
            InputEventKind::PointerDown {
                x: r.x + 2.0,
                y: r.y + 6.0,
                button: 0,
                modifiers: 0,
            },
        ));
        let _ = host.handle_input(ev(
            2,
            InputEventKind::PointerMove {
                x: r.x + 230.0,
                y: r.y + 6.0,
            },
        ));
        let _ = host.handle_input(ev(
            3,
            InputEventKind::PointerUp {
                x: r.x + 230.0,
                y: r.y + 6.0,
                button: 0,
                modifiers: 0,
            },
        ));
    }
    // Focus the multiline field so live caret_rect anchors the popover.
    let _ = host.set_focus(Some("note-field".into()));
    // Hover tooltip trigger so tooltip appears after 150ms without overlapping text.
    if let Some(tt) = visible_by_id(host.display_list(), "tooltip-trigger") {
        let r = tt.rect;
        let _ = host.handle_input(ev(
            4,
            InputEventKind::PointerMove {
                x: r.x + 12.0,
                y: r.y + 12.0,
            },
        ));
    }
    // Advance host clock to 320ms so tooltip is open and loops are mid-cycle.
    clock.advance_ms(320);
    let _ = host.tick();
    let dl = host.display_list().clone();

    // Also capture a second frame with group-hover revealed on `hovered-row-card`.
    if let Some(row_box) = visible_by_id(&dl, "hovered-row-card") {
        let r = row_box.rect;
        let _ = host.handle_input(ev(
            5,
            InputEventKind::PointerMove {
                x: r.x + 16.0,
                y: r.y + 12.0,
            },
        ));
    }
    clock.advance_ms(160);
    let _ = host.tick();
    let dl_hover = host.display_list().clone();

    // Run 4-layer verification kit on both frames.
    assert_all_inside_viewport(&dl).map_err(|errs| errs.join("; "))?;
    assert_all_inside_viewport(&dl_hover).map_err(|errs| errs.join("; "))?;
    assert_no_missing_glyphs(&dl, &fonts).map_err(|m| format!("{} missing glyph(s): {m:?}", m.len()))?;
    assert_no_missing_glyphs(&dl_hover, &fonts)
        .map_err(|m| format!("{} missing glyph(s) on hover frame: {m:?}", m.len()))?;
    let mut raster = CpuRasterizer::new(&fonts).map_err(|e| e.to_string())?;
    let img = raster.render(&dl).map_err(|e| e.to_string())?;
    let img_hover = raster.render(&dl_hover).map_err(|e| e.to_string())?;
    assert_solid_fill_rgb(&dl, &img, "accent-swatch", accent, 2)?;
    assert_text_ink_present(&dl, &img, measurer.as_ref(), 4).map_err(|errs| errs.join("; "))?;
    assert_text_ink_present(&dl_hover, &img_hover, measurer.as_ref(), 4).map_err(|errs| errs.join("; "))?;
    let adv = run_adversarial_raster_suite(&fonts)?;

    if let Some(dir) = export_dir {
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let json = canonical_display_list_json(&dl)?;
        std::fs::write(dir.join("display-list.json"), json).map_err(|e| e.to_string())?;
        write_png(&img, &dir.join("native.png")).map_err(|e| e.to_string())?;
        write_png(&img_hover, &dir.join("native-group-hover.png")).map_err(|e| e.to_string())?;
        println!("exported showcase artifacts to {}", dir.display());
    }

    println!(
        "interactive_showcase OK: frame_seq={}, cmds={}, semantics={}, overlays={}, adversarial_cases={}, rejections={}",
        dl.frame_seq,
        dl.cmds.len(),
        dl.semantics.len(),
        host.active_overlay_count(),
        adv.cases_run,
        adv.decode_rejections,
    );
    Ok(())
}
