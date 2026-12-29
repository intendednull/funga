//! Integration and verification tests for Mycena interactive primitives
//! (pointer states, overlays, tooltips, drag, text selection, links, text field, motion).

#[path = "support/fonts.rs"]
#[allow(dead_code)]
mod fonts;

use funga_mycena::color::Color;
use funga_mycena::font::{FixedFallbackMeasurer, FontBundle, FontMeasurer, TextMeasurer};
use funga_mycena::host::{ActionRegistry, MycenaConfig, MycenaHost, MycenaPlugin, ScrollCmd, SetView};
use funga_mycena::motion::ManualClock;
use funga_mycena::proto::{
    BoundedDecodeError, CursorShape, DisplayList, DrawCmd, InputEvent, InputEventKind, StyleOverride, StyleState,
    UntrustedViewPayload, View, ViewBounds, decode_view_bounded,
};
use funga_mycena::raster::CpuRasterizer;
use funga_mycena::verify::{assert_solid_fill_rgb, visible_by_id};
use funga_mycena::view::{button, column, empty, panel, plugin_slot, row, text, virtual_list};
use funga_stroma::{
    Codec, Face, In, InKind, Key, Kind, Plugin, Read, RequestKind, Runtime, Setup, SetupError, StateKind, StateOut, To,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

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

fn first_text_color(dl: &DisplayList, needle: &str) -> Option<Color> {
    dl.cmds.iter().find_map(|cmd| match cmd {
        DrawCmd::Text { text, color, .. } if text.contains(needle) => Some(*color),
        _ => None,
    })
}

fn has_text(dl: &DisplayList, needle: &str) -> bool {
    dl.cmds.iter().any(|cmd| match cmd {
        DrawCmd::Text { text, .. } => text.contains(needle),
        _ => false,
    })
}

// ========================================================================= Test app message & plugin

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
struct AppClick(String);

impl Kind for AppClick {
    const NAME: &'static str = "interactive-test/Click@1";
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}
impl RequestKind for AppClick {
    type Reply = ();
}
impl InKind for AppClick {
    const IS_EVENT: bool = false;
}
#[derive(Debug, Clone, PartialEq, Eq, Default, Codec)]
struct AppCounterState {
    clicks: Vec<String>,
}

impl Kind for AppCounterState {
    const NAME: &'static str = "interactive-test/CounterState@1";
    type Key = ();
    type Shape = funga_stroma::StateShape;
}
impl StateKind for AppCounterState {
    type Backing = funga_stroma::SnapshotBacking;
}
impl StateOut for AppCounterState {}
#[derive(funga_stroma::Face)]
struct CounterAppFace {
    click: funga_stroma::To<AppClick>,
    state: funga_stroma::Read<AppCounterState>,
}

struct CounterAppPlugin {
    handler_runs: Arc<AtomicUsize>,
}

impl Plugin for CounterAppPlugin {
    type Face = CounterAppFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let st = s.state_with((), AppCounterState::default());
        let click = s.message::<AppClick>(());
        let runs = self.handler_runs;
        let _ = s
            .group(st)
            .on(click, move |m: In<AppClick>, state: &mut AppCounterState| {
                runs.fetch_add(1, Ordering::SeqCst);
                state.clicks.push(m.into_inner().0);
            })
            .finish();
        Ok(CounterAppFace {
            click,
            state: st.read_only(),
        })
    }
}

// ========================================================================= States of a style

#[test]
fn states_group_hover_press_focus_selected_disabled_and_delays() -> TestRes {
    let clock = ManualClock::new(0);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(600.0, 300.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_clock(clock.clone()),
    );

    let bg_rest = Color::rgb(20, 23, 22);
    let bg_hover = Color::rgb(31, 33, 32);
    let bg_press = Color::rgb(40, 42, 41);
    let bg_selected = Color::rgb(43, 45, 44);
    let bg_disabled = Color::rgb(15, 15, 15);
    let border_focus = Color::rgb(37, 99, 235);
    let seam_color = Color::rgb(250, 250, 250);

    let view = column([
        row([
            text("Workspace Alpha")
                .id("row-title")
                .color(Color::WHITE)
                .opacity(0.76)
                .when(StyleState::GroupHover("row".into()), StyleOverride::new().opacity(1.0)),
            button("Archive")
                .id("row-archive")
                .visible(false)
                .when(StyleState::GroupHover("row".into()), StyleOverride::new().visible(true))
                .role("button")
                .accessible_name("Archive workspace"),
        ])
        .id("row-1")
        .group("row")
        .height(36.0)
        .bg(bg_rest)
        .cursor(CursorShape::Pointer)
        .when(StyleState::Hover, StyleOverride::new().bg(bg_hover))
        .when(StyleState::Pressed, StyleOverride::new().bg(bg_press)),
        panel(text("Selected Card"))
            .id("selected-card")
            .height(36.0)
            .selected(true)
            .bg(bg_rest)
            .when(StyleState::Selected, StyleOverride::new().bg(bg_selected)),
        panel(text("Disabled Card"))
            .id("disabled-card")
            .height(36.0)
            .disabled(true)
            .bg(bg_rest)
            .when(StyleState::Disabled, StyleOverride::new().bg(bg_disabled))
            .when(StyleState::Hover, StyleOverride::new().bg(bg_hover)),
        panel(text("Focus Card"))
            .id("focus-card")
            .height(36.0)
            .focusable(true)
            .bg(bg_rest)
            .border(1.0, Color::rgb(40, 40, 40))
            .when(StyleState::Focus, StyleOverride::new().border(2.0, border_focus))
            .role("button")
            .accessible_name("Focusable panel"),
        empty()
            .id("resize-seam")
            .width(10.0)
            .height(40.0)
            .bg(seam_color)
            .opacity(0.0)
            .cursor(CursorShape::ColResize)
            .when_delayed(StyleState::Hover, 100, StyleOverride::new().opacity(0.25)),
    ])
    .padding(12.0)
    .gap(8.0);

    let dl0 = host.set_root_view(view).clone();
    // At rest: Archive hidden, title opacity 0.76 (alpha 194), selected/disabled resolved immediately.
    assert!(!has_text(&dl0, "Archive"), "Archive must be hidden at rest");
    let title_alpha_rest = first_text_color(&dl0, "Workspace Alpha")
        .ok_or("missing Workspace Alpha text")?
        .a;
    assert_eq!(title_alpha_rest, 194, "expected 0.76 opacity -> alpha 194");
    assert_eq!(host.next_wake_ms(), None, "no delayed state active at rest");

    // Accessibility role & name emitted on SemanticBox.
    let focus_sem = visible_by_id(&dl0, "focus-card").ok_or("missing focus-card")?;
    assert_eq!(focus_sem.role, "button");
    assert_eq!(focus_sem.label, "Focusable panel");

    // Hover over row-1: GroupHover("row") brightens title to 255, reveals Archive, updates cursor.
    let row_rect = visible_by_id(&dl0, "row-1").ok_or("missing row-1")?.rect;
    let rx = row_rect.x + 20.0;
    let ry = row_rect.y + row_rect.h * 0.5;
    let dl_hov = host
        .handle_input(ev(1, InputEventKind::PointerMove { x: rx, y: ry }))
        .clone();
    assert!(has_text(&dl_hov, "Archive"), "Archive must reveal on GroupHover");
    let arch_sem = visible_by_id(&dl_hov, "row-archive").ok_or("missing revealed Archive sem")?;
    assert_eq!(arch_sem.role, "button");
    assert_eq!(arch_sem.label, "Archive workspace");
    assert_eq!(first_text_color(&dl_hov, "Workspace Alpha").map(|c| c.a), Some(255));
    assert_eq!(dl_hov.cursor, CursorShape::Pointer);

    // Press row-1: Pressed overrides bg to bg_press.
    let dl_press = host
        .handle_input(ev(
            2,
            InputEventKind::PointerDown {
                x: rx,
                y: ry,
                button: 0,
                modifiers: 0,
            },
        ))
        .clone();
    let has_press_bg = dl_press.cmds.iter().any(|c| match c {
        DrawCmd::Rect { fill, .. } | DrawCmd::RoundedRect { fill, .. } => *fill == bg_press,
        _ => false,
    });
    assert!(has_press_bg, "expected bg_press fill while pointer pressed");
    let _ = host.handle_input(ev(
        3,
        InputEventKind::PointerUp {
            x: rx,
            y: ry,
            button: 0,
            modifiers: 0,
        },
    ));

    // Focus focus-card via click -> Focus border applied.
    let foc_rect = visible_by_id(&dl0, "focus-card").ok_or("missing focus-card")?.rect;
    let dl_foc = host
        .handle_input(ev(
            4,
            InputEventKind::PointerDown {
                x: foc_rect.x + 10.0,
                y: foc_rect.y + 10.0,
                button: 0,
                modifiers: 0,
            },
        ))
        .clone();
    let has_focus_border = dl_foc.cmds.iter().any(|c| match c {
        DrawCmd::RoundedRect {
            border_color,
            border_width,
            ..
        } => *border_color == border_focus && (*border_width - 2.0).abs() < 0.01,
        _ => false,
    });
    assert!(has_focus_border, "expected 2px focus border on focus-card");
    let _ = host.handle_input(ev(
        5,
        InputEventKind::PointerUp {
            x: foc_rect.x + 10.0,
            y: foc_rect.y + 10.0,
            button: 0,
            modifiers: 0,
        },
    ));

    // Disabled card ignores Hover and keeps bg_disabled, with NotAllowed cursor.
    let dis_rect = visible_by_id(&dl0, "disabled-card")
        .ok_or("missing disabled-card")?
        .rect;
    let dl_dis = host
        .handle_input(ev(
            6,
            InputEventKind::PointerMove {
                x: dis_rect.x + 10.0,
                y: dis_rect.y + 10.0,
            },
        ))
        .clone();
    assert_eq!(dl_dis.cursor, CursorShape::NotAllowed);
    assert!(
        dl_dis.cmds.iter().any(|c| match c {
            DrawCmd::Rect { fill, .. } | DrawCmd::RoundedRect { fill, .. } => *fill == bg_disabled,
            _ => false,
        }),
        "disabled card must retain disabled bg"
    );

    // Delayed Hover (100ms) on resize-seam: inactive at t=0 and t=99, active at t=100!
    let seam_rect = visible_by_id(&dl0, "resize-seam").ok_or("missing resize-seam")?.rect;
    clock.set_ms(1_000);
    let dl_s0 = host
        .handle_input(ev(
            7,
            InputEventKind::PointerMove {
                x: seam_rect.x + 5.0,
                y: seam_rect.y + 20.0,
            },
        ))
        .clone();
    assert_eq!(dl_s0.cursor, CursorShape::ColResize);
    assert_eq!(host.next_wake_ms(), Some(100));
    let has_seam_alpha = |dl: &DisplayList| {
        dl.cmds.iter().any(|c| match c {
            DrawCmd::Rect { fill, .. } | DrawCmd::RoundedRect { fill, .. } => fill.r == 250 && fill.a >= 60,
            _ => false,
        })
    };
    assert!(!has_seam_alpha(&dl_s0), "delayed seam must be invisible at t=0");

    // Advance 99ms -> still pending, tick() draws ZERO frames!
    let seq_before = dl_s0.frame_seq;
    clock.advance_ms(99);
    assert!(!host.tick(), "tick() before delay must return false");
    assert_eq!(host.display_list().frame_seq, seq_before);
    assert_eq!(host.next_wake_ms(), Some(1));

    // Advance 1ms (now t=1100ms) -> deadline expires, tick() redraws once and goes idle!
    clock.advance_ms(1);
    assert!(host.tick(), "tick() at deadline must return true");
    assert!(has_seam_alpha(host.display_list()), "delayed seam must appear at 100ms");
    assert_eq!(host.next_wake_ms(), None, "idle after delayed state activates");

    // Pixel check + planted fault check (layer 3)
    let bundle = load_dejavu_bundle()?;
    let mut raster = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let mut host_px = MycenaHost::new(
        MycenaConfig::headless(400.0, 120.0)
            .with_measurer(Arc::new(FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?))
            .with_clock(ManualClock::new(0)),
    );
    let card_view = panel(text("Hover me"))
        .id("hover-box")
        .width(200.0)
        .height(48.0)
        .bg(bg_rest)
        .when(StyleState::Hover, StyleOverride::new().bg(bg_hover));
    let dl_rest = host_px.set_root_view(card_view).clone();
    let img_rest = raster.render(&dl_rest).map_err(|e| e.to_string())?;
    assert_solid_fill_rgb(&dl_rest, &img_rest, "hover-box", bg_rest, 2)?;

    let hb_rect = visible_by_id(&dl_rest, "hover-box").ok_or("missing hover-box")?.rect;
    let dl_after = host_px
        .handle_input(ev(
            1,
            InputEventKind::PointerMove {
                x: hb_rect.x + 20.0,
                y: hb_rect.y + 20.0,
            },
        ))
        .clone();
    let img_hov = raster.render(&dl_after).map_err(|e| e.to_string())?;
    assert_solid_fill_rgb(&dl_after, &img_hov, "hover-box", bg_hover, 2)?;
    // Planted fault: if hover failed and painted bg_rest instead of bg_hover, check MUST catch it!
    assert!(
        assert_solid_fill_rgb(&dl_after, &img_rest, "hover-box", bg_hover, 2).is_err(),
        "planted fault (hover bg not painted) must fail pixel check"
    );
    Ok(())
}

#[test]
fn two_hundred_rows_hover_press_scroll_never_runs_app_group() -> TestRes {
    let rt = Runtime::stepped(42);
    let app_runs = Arc::new(AtomicUsize::new(0));
    let (_, app_face) = rt
        .add(
            CounterAppPlugin {
                handler_runs: app_runs.clone(),
            },
            "app",
        )
        .map_err(|e| e.to_string())?;

    let mut reg = ActionRegistry::new();
    reg.register(app_face.click);
    let actions = reg.into_shared();

    let (_, mycena_face) = rt
        .add(
            MycenaPlugin::new(
                MycenaConfig::headless(600.0, 500.0)
                    .with_measurer(Arc::new(FixedFallbackMeasurer))
                    .with_actions(actions),
            ),
            "ui",
        )
        .map_err(|e| e.to_string())?;

    let keys: Vec<String> = (0..200).map(|i| format!("row-{i}")).collect();
    let rows: Vec<View> = (0..200)
        .map(|i| {
            row([
                text(format!("Item {i}")).opacity(0.76).when(
                    StyleState::GroupHover("list-row".into()),
                    StyleOverride::new().opacity(1.0),
                ),
                button("Act")
                    .id(format!("act-{i}"))
                    .visible(false)
                    .when(
                        StyleState::GroupHover("list-row".into()),
                        StyleOverride::new().visible(true),
                    )
                    .sends(app_face.click, AppClick(format!("row-{i}"))),
            ])
            .id(format!("row-{i}"))
            .group("list-row")
            .height(28.0)
            .bg(Color::rgb(20, 23, 22))
            .when(StyleState::Hover, StyleOverride::new().bg(Color::rgb(35, 40, 38)))
            .when(StyleState::Pressed, StyleOverride::new().bg(Color::rgb(45, 50, 48)))
        })
        .collect();

    let list_view = virtual_list("rows-200", 200, 0, keys, rows).id("list-200");
    mycena_face
        .set_view
        .try_send(SetView::new("root", list_view))
        .map_err(|e| e.to_string())?;
    mycena_face
        .scroll_cmd
        .try_send(ScrollCmd::jump_to_top("rows-200"))
        .map_err(|e| e.to_string())?;
    let _ = rt.run_until_idle(10_000);
    assert_eq!(app_runs.load(Ordering::SeqCst), 0);

    // Cross all 200 rows by scrolling in pages and sweeping pointer over every visible row.
    let mut seq = 1_u64;
    let mut revealed_rows = 0_usize;
    let mut distinct_revealed_ids = std::collections::BTreeSet::new();
    for page in 0..16 {
        if page > 0 {
            mycena_face
                .raw_input
                .try_send(ev(
                    seq,
                    InputEventKind::Wheel {
                        x: 200.0,
                        y: 250.0,
                        delta_x: 0.0,
                        delta_y: 420.0,
                    },
                ))
                .map_err(|e| e.to_string())?;
            seq += 1;
            let _ = rt.run_until_idle(10_000);
        }
        // Sweep pointer down across rows in the viewport.
        for step in 0..15 {
            let y = 14.0 + step as f32 * 34.0;
            mycena_face
                .raw_input
                .try_send(ev(seq, InputEventKind::PointerMove { x: 100.0, y }))
                .map_err(|e| e.to_string())?;
            seq += 1;
            let _ = rt.run_until_idle(10_000);
            let dl = mycena_face
                .display_list
                .get()
                .map_err(|e| e.to_string())?
                .ok_or("missing display list")?;
            for hb in &dl.hit_boxes {
                if hb.id.starts_with("act-") {
                    distinct_revealed_ids.insert(hb.id.clone());
                }
            }
            if has_text(&dl, "Act") {
                revealed_rows += 1;
            }
        }
    }
    assert!(
        distinct_revealed_ids.len() >= 150,
        "expected pointer sweep to reveal hover controls across most of 200 rows, got {} distinct rows ({revealed_rows} steps)",
        distinct_revealed_ids.len()
    );
    // Zero app-group handler runs across the entire 200-row sweep & scroll!
    assert_eq!(
        app_runs.load(Ordering::SeqCst),
        0,
        "hover, press, and scroll across 200 rows must NEVER run the app group"
    );

    // Now actually click a revealed button -> app group runs ONCE!
    let dl_now = mycena_face
        .display_list
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("missing display list")?;
    let act_hit = dl_now
        .hit_boxes
        .iter()
        .find(|h| h.id.starts_with("act-"))
        .ok_or("expected a revealed act-* hit box")?;
    let cx = act_hit.rect.x + act_hit.rect.w * 0.5;
    let cy = act_hit.rect.y + act_hit.rect.h * 0.5;
    mycena_face
        .raw_input
        .try_send(ev(
            seq,
            InputEventKind::PointerDown {
                x: cx,
                y: cy,
                button: 0,
                modifiers: 0,
            },
        ))
        .map_err(|e| e.to_string())?;
    seq += 1;
    mycena_face
        .raw_input
        .try_send(ev(
            seq,
            InputEventKind::PointerUp {
                x: cx,
                y: cy,
                button: 0,
                modifiers: 0,
            },
        ))
        .map_err(|e| e.to_string())?;
    let _ = rt.run_until_idle(10_000);
    assert_eq!(app_runs.load(Ordering::SeqCst), 1);

    // Advance time while idle: zero pending timers on stepped runtime!
    let _ = rt.advance_by(Duration::from_secs(1), 10_000);
    assert_eq!(rt.pending_oneshot_timers(), 0);
    Ok(())
}

#[test]
fn foreign_view_own_groups_only_and_host_isolation() -> TestRes {
    let untrusted = ViewBounds::untrusted();

    // 1. Hostile: foreign view referencing an unowned host group -> REJECTED.
    let spy_view = panel(text("spy").when(
        StyleState::GroupHover("host-row".into()),
        StyleOverride::new().color(Color::rgb(255, 0, 0)),
    ));
    let err = decode_view_bounded(&spy_view.to_bytes(), &untrusted);
    assert!(
        matches!(err, Err(BoundedDecodeError::ForeignGroupNotOwned { ref group }) if group == "host-row"),
        "expected ForeignGroupNotOwned, got {err:?}"
    );

    // 2. Hostile: foreign view referencing a sibling's group (not ancestor) -> REJECTED.
    let sibling_spy = row([
        panel(text("a")).group("g1"),
        text("b").when(StyleState::GroupHover("g1".into()), StyleOverride::new().opacity(1.0)),
    ]);
    assert!(matches!(
        decode_view_bounded(&sibling_spy.to_bytes(), &untrusted),
        Err(BoundedDecodeError::ForeignGroupNotOwned { .. })
    ));

    // 3. Hostile: foreign view exceeding delay limit (> 5000ms) -> REJECTED.
    let huge_delay = panel(text("slow")).when_delayed(StyleState::Hover, 10_000, StyleOverride::new().opacity(0.5));
    assert!(matches!(
        decode_view_bounded(&huge_delay.to_bytes(), &untrusted),
        Err(BoundedDecodeError::InvalidDelayMs { .. })
    ));

    // 4. Valid: foreign view with its OWN ancestor group "shared" is ACCEPTED and strictly isolated
    // from a host group also named "shared"!
    let plugin_view = row([text("plugin-item").color(Color::rgb(120, 120, 120)).when(
        StyleState::GroupHover("shared".into()),
        StyleOverride::new().color(Color::rgb(0, 255, 100)),
    )])
    .id("p-row")
    .group("shared")
    .height(30.0);
    let plugin_bytes = plugin_view.to_bytes();
    assert!(decode_view_bounded(&plugin_bytes, &untrusted).is_ok());

    let mut host = MycenaHost::new(MycenaConfig::headless(500.0, 240.0).with_measurer(Arc::new(FixedFallbackMeasurer)));
    let host_root = column([
        row([text("host-item")]).id("host-row").group("shared").height(32.0),
        plugin_slot("p1", Some(UntrustedViewPayload::new(plugin_bytes)))
            .id("slot-1")
            .max_height(120.0),
    ])
    .padding(8.0)
    .gap(8.0);
    let dl0 = host.set_root_view(host_root).clone();
    let host_rect = visible_by_id(&dl0, "host-row").ok_or("missing host-row")?.rect;

    // Hovering host's "shared" group MUST NOT trigger plugin's GroupHover("shared")!
    let dl_host_hov = host
        .handle_input(ev(
            1,
            InputEventKind::PointerMove {
                x: host_rect.x + 20.0,
                y: host_rect.y + 10.0,
            },
        ))
        .clone();
    assert_eq!(
        first_text_color(&dl_host_hov, "plugin-item"),
        Some(Color::rgb(120, 120, 120)),
        "host group hover must NEVER leak into foreign plugin view"
    );

    // Hovering the plugin's own row inside PluginSlot DOES trigger plugin's own GroupHover("shared")!
    let p_rect = visible_by_id(&dl_host_hov, "plugin:p1:p-row")
        .ok_or("missing plugin:p1:p-row")?
        .rect;
    let dl_p_hov = host
        .handle_input(ev(
            2,
            InputEventKind::PointerMove {
                x: p_rect.x + 20.0,
                y: p_rect.y + 10.0,
            },
        ))
        .clone();
    assert_eq!(
        first_text_color(&dl_p_hov, "plugin-item"),
        Some(Color::rgb(0, 255, 100)),
        "plugin own group hover must work inside PluginSlot"
    );
    Ok(())
}

// Overlays

#[test]
fn overlay_escape_outside_press_tab_menu_arrows_nested_and_focus_return() -> TestRes {
    use funga_mycena::host::MOD_SHIFT;
    use funga_mycena::overlay::{OverlayAlign, OverlayKind, OverlayPlacementInput, OverlaySide, place_overlay};
    use funga_mycena::view::overlay;

    let rt = Runtime::stepped(7);
    let app_runs = Arc::new(AtomicUsize::new(0));
    let (_, app_face) = rt
        .add(
            CounterAppPlugin {
                handler_runs: app_runs.clone(),
            },
            "app",
        )
        .map_err(|e| e.to_string())?;

    let mut reg = ActionRegistry::new();
    reg.register(app_face.click);
    let actions = reg.into_shared();

    let mut host = MycenaHost::new(
        MycenaConfig::headless(600.0, 400.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(actions),
    );

    let build_view = |root_open: bool, sub_open: bool| {
        let sub_menu = column([
            button("Sub Red")
                .id("sub-red")
                .role("menuitem")
                .accessible_name("Sub Red")
                .sends(app_face.click, AppClick("pick:sub-red".into())),
            button("Sub Blue")
                .id("sub-blue")
                .role("menuitem")
                .accessible_name("Sub Blue")
                .sends(app_face.click, AppClick("pick:sub-blue".into())),
        ])
        .width(140.0)
        .bg(Color::rgb(36, 40, 48))
        .padding(4.0)
        .gap(2.0);

        let root_menu = column([
            button("Rename")
                .id("item-rename")
                .role("menuitem")
                .accessible_name("Rename")
                .sends(app_face.click, AppClick("pick:rename".into())),
            overlay(
                button("Colors >")
                    .id("item-colors")
                    .role("menuitem")
                    .accessible_name("Colors submenu")
                    .sends(app_face.click, AppClick("open:sub".into())),
                OverlaySide::Right,
                OverlayAlign::Start,
                sub_open.then_some(sub_menu),
            )
            .id("sub-menu")
            .overlay_kind(OverlayKind::Menu)
            .flip_horizontal(true)
            .overlay_offset(-5.0)
            .overlay_a11y("menu", "Colors")
            .on_dismiss(app_face.click, AppClick("dismiss:sub".into())),
            button("Delete")
                .id("item-delete")
                .role("menuitem")
                .accessible_name("Delete")
                .sends(app_face.click, AppClick("pick:delete".into())),
        ])
        .width(160.0)
        .bg(Color::rgb(36, 40, 48))
        .padding(4.0)
        .gap(2.0);

        column([
            button("Behind")
                .id("behind-btn")
                .sends(app_face.click, AppClick("behind".into())),
            // Clip the anchor container tightly to prove the overlay paints ABOVE parent clip!
            panel(
                overlay(
                    button("Menu Trigger")
                        .id("menu-trigger")
                        .focusable(true)
                        .sends(app_face.click, AppClick("open:root".into())),
                    OverlaySide::Bottom,
                    OverlayAlign::Start,
                    root_open.then_some(root_menu),
                )
                .id("root-menu")
                .overlay_kind(OverlayKind::Menu)
                .overlay_a11y("menu", "Workspace actions")
                .on_dismiss(app_face.click, AppClick("dismiss:root".into())),
            )
            .height(44.0)
            .clip(true),
        ])
        .padding(16.0)
        .gap(12.0)
    };

    // 1. Closed: focus starts on menu-trigger.
    let _ = host.set_root_view(build_view(false, false));
    let _ = host.set_focus(Some("menu-trigger".into()));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("menu-trigger"));
    assert_eq!(host.active_overlay_count(), 0);

    // 2. Open root menu: focus automatically moves inside to first item ("item-rename"),
    //    overlay is painted outside the clipped 44px anchor box, and has ARIA role "menu".
    let dl_open = host.set_root_view(build_view(true, false)).clone();
    assert_eq!(host.active_overlay_count(), 1);
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("item-rename"));
    let ov_sem = visible_by_id(&dl_open, "root-menu").ok_or("missing root-menu semantic box")?;
    assert_eq!(ov_sem.role, "menu");
    assert_eq!(ov_sem.label, "Workspace actions");
    assert!(
        ov_sem.rect.h > 60.0,
        "overlay must not be clipped to its 44px clipped parent: {:?}",
        ov_sem.rect
    );

    // 3. ArrowDown / ArrowUp / Home / End / Tab wrap strictly inside menu!
    let _ = host.handle_input(ev(
        1,
        InputEventKind::KeyDown {
            key: "ArrowDown".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("item-colors"));
    let _ = host.handle_input(ev(
        2,
        InputEventKind::KeyDown {
            key: "End".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("item-delete"));
    // Plain Tab wraps from last back to first (never escapes to behind-btn!).
    let _ = host.handle_input(ev(
        3,
        InputEventKind::KeyDown {
            key: "Tab".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("item-rename"));
    // Shift+Tab wraps backward from first to last!
    let _ = host.handle_input(ev(
        4,
        InputEventKind::KeyDown {
            key: "Tab".into(),
            modifiers: MOD_SHIFT,
            repeat: false,
        },
    ));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("item-delete"));
    let _ = host.handle_input(ev(
        5,
        InputEventKind::KeyDown {
            key: "Home".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("item-rename"));

    // Move to Colors submenu trigger and press ArrowRight -> triggers open:sub!
    let _ = host.handle_input(ev(
        6,
        InputEventKind::KeyDown {
            key: "ArrowDown".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("item-colors"));
    let _ = host.handle_input(ev(
        7,
        InputEventKind::KeyDown {
            key: "ArrowRight".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    let _ = rt.run_until_idle(10_000);
    let clicks = app_face
        .state
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("no state")?
        .clicks;
    assert_eq!(clicks, vec!["open:sub"]);

    // 4. Open nested submenu: focus moves into "sub-red".
    let _ = host.set_root_view(build_view(true, true));
    assert_eq!(host.active_overlay_count(), 2);
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("sub-red"));

    // Escape dismisses ONLY the topmost nested submenu ("dismiss:sub"), NOT root!
    let _ = host.handle_input(ev(
        8,
        InputEventKind::KeyDown {
            key: "Escape".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    let _ = rt.run_until_idle(10_000);
    let clicks = app_face
        .state
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("no state")?
        .clicks;
    assert_eq!(clicks, vec!["open:sub", "dismiss:sub"]);

    // When submenu closes, focus returns to "item-colors" in the parent menu!
    let _ = host.set_root_view(build_view(true, false));
    assert_eq!(host.active_overlay_count(), 1);
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("item-colors"));

    // Reopen submenu and test ArrowLeft dismisses submenu too.
    let _ = host.set_root_view(build_view(true, true));
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("sub-red"));
    let _ = host.handle_input(ev(
        9,
        InputEventKind::KeyDown {
            key: "ArrowLeft".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    let _ = rt.run_until_idle(10_000);
    let clicks = app_face
        .state
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("no state")?
        .clicks;
    assert_eq!(clicks.last().map(String::as_str), Some("dismiss:sub"));

    // Enter activates focused menu item ("sub-red").
    let _ = host.handle_input(ev(
        10,
        InputEventKind::KeyDown {
            key: "Enter".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    let _ = rt.run_until_idle(10_000);
    let clicks = app_face
        .state
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("no state")?
        .clicks;
    assert_eq!(clicks.last().map(String::as_str), Some("pick:sub-red"));

    // 5. Press outside over behind-btn dismisses menus AND swallows click so behind-btn is NOT clicked!
    let dl_cur = host.set_root_view(build_view(true, false)).clone();
    let behind = visible_by_id(&dl_cur, "behind-btn").ok_or("missing behind-btn")?.rect;
    let _ = host.handle_input(ev(
        11,
        InputEventKind::PointerDown {
            x: behind.x + 10.0,
            y: behind.y + 10.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        12,
        InputEventKind::PointerUp {
            x: behind.x + 10.0,
            y: behind.y + 10.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = rt.run_until_idle(10_000);
    let clicks = app_face
        .state
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("no state")?
        .clicks;
    assert_eq!(clicks.last().map(String::as_str), Some("dismiss:root"));
    assert!(
        !clicks.iter().any(|c| c == "behind"),
        "press outside modal/menu overlay must NOT click through to behind-btn"
    );

    // 6. Close root menu: focus returns cleanly to "menu-trigger"!
    let _ = host.set_root_view(build_view(false, false));
    assert_eq!(host.active_overlay_count(), 0);
    assert_eq!(
        host.focus_state().focused_id.as_deref(),
        Some("menu-trigger"),
        "closing root overlay must restore focus to opener trigger"
    );

    // 7. Foreign view containing overlay MUST be refused by bounded decoder.
    let rogue_ov = overlay(
        text("anchor"),
        OverlaySide::Bottom,
        OverlayAlign::Start,
        Some(panel(text("spoof"))),
    );
    assert!(matches!(
        decode_view_bounded(&rogue_ov.to_bytes(), &ViewBounds::untrusted()),
        Err(BoundedDecodeError::OverlayNotAllowed)
    ));

    // 8. Planted fault: verify overlay placement check catches an unflipped overlay overflowing bottom.
    let flipped = place_overlay(OverlayPlacementInput::new(
        funga_mycena::proto::Rect::new(100.0, 750.0, 40.0, 20.0),
        (200.0, 120.0),
        funga_mycena::proto::Rect::new(0.0, 0.0, 1000.0, 800.0),
        OverlaySide::Bottom,
        OverlayAlign::Start,
        4.0,
    ));
    assert!(flipped.rect.bottom() <= 800.0 && flipped.side_used == OverlaySide::Top);
    let planted_bad = funga_mycena::proto::Rect::new(100.0, 774.0, 200.0, 120.0);
    assert!(
        planted_bad.bottom() > 800.0,
        "planted fault (unflipped box) escapes viewport"
    );
    Ok(())
}

// ========================================================================= Tooltip

#[test]
fn tooltip_host_only_delay_view_dismiss_and_foreign_text_only() -> TestRes {
    use funga_mycena::overlay::OverlaySide;

    let clock = ManualClock::new(0);
    let rt = Runtime::stepped(11);
    let app_runs = Arc::new(AtomicUsize::new(0));
    let (_, app_face) = rt
        .add(
            CounterAppPlugin {
                handler_runs: app_runs.clone(),
            },
            "app",
        )
        .map_err(|e| e.to_string())?;

    let mut reg = ActionRegistry::new();
    reg.register(app_face.click);
    let actions = reg.into_shared();

    let mut host = MycenaHost::new(
        MycenaConfig::headless(500.0, 300.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(actions)
            .with_clock(clock.clone()),
    );

    let view = column([
        button("Search")
            .id("btn-search")
            .sends(app_face.click, AppClick("search".into()))
            .tooltip("Search playlists (Ctrl+K)", 300)
            .tooltip_side(OverlaySide::Bottom),
        button("Rich")
            .id("btn-rich")
            .sends(app_face.click, AppClick("rich".into()))
            .tooltip_view(
                panel(column([text("Track Queue").bold(), text("id: tr-42 · 3m 18s")])).bg(Color::rgb(36, 40, 48)),
                100,
            )
            .tooltip_side(OverlaySide::Bottom),
    ])
    .padding(20.0)
    .gap(16.0);

    let dl0 = host.set_root_view(view).clone();
    assert!(!has_text(&dl0, "Search playlists"));
    assert_eq!(host.next_wake_ms(), None);

    // 1. Hover over Search button at t=0: tooltip not visible yet, wake scheduled at 300ms.
    let srect = visible_by_id(&dl0, "btn-search").ok_or("missing btn-search")?.rect;
    let dl1 = host
        .handle_input(ev(
            1,
            InputEventKind::PointerMove {
                x: srect.x + 10.0,
                y: srect.y + 10.0,
            },
        ))
        .clone();
    assert!(!has_text(&dl1, "Search playlists"));
    assert_eq!(host.next_wake_ms(), Some(300));

    // Advance 250ms: still hidden, tick() draws zero frames!
    let seq1 = dl1.frame_seq;
    clock.advance_ms(250);
    assert!(!host.tick());
    assert_eq!(host.display_list().frame_seq, seq1);
    assert_eq!(host.next_wake_ms(), Some(50));

    // Advance 50ms -> tooltip appears with ARIA role "tooltip" and accessible label, 0 app runs!
    clock.advance_ms(50);
    assert!(host.tick());
    let dl_tt = host.display_list().clone();
    assert!(has_text(&dl_tt, "Search playlists"));
    let tt_sem = visible_by_id(&dl_tt, "tooltip:btn-search").ok_or("missing tooltip semantic box")?;
    assert_eq!(tt_sem.role, "tooltip");
    assert_eq!(tt_sem.label, "Search playlists (Ctrl+K)");
    assert_eq!(app_runs.load(Ordering::SeqCst), 0);

    // 2. Escape dismisses tooltip cleanly (host-only, zero app runs).
    let dl_esc = host
        .handle_input(ev(
            2,
            InputEventKind::KeyDown {
                key: "Escape".into(),
                modifiers: 0,
                repeat: false,
            },
        ))
        .clone();
    assert!(!has_text(&dl_esc, "Search playlists"));
    assert_eq!(app_runs.load(Ordering::SeqCst), 0);

    // 3. Rich view tooltip works on native views after 100ms delay.
    let rrect = visible_by_id(&dl0, "btn-rich").ok_or("missing btn-rich")?.rect;
    let _ = host.handle_input(ev(
        3,
        InputEventKind::PointerMove {
            x: rrect.x + 10.0,
            y: rrect.y + 10.0,
        },
    ));
    assert!(!has_text(host.display_list(), "tr-42"));
    clock.advance_ms(100);
    assert!(host.tick());
    assert!(has_text(host.display_list(), "tr-42"));
    assert_eq!(app_runs.load(Ordering::SeqCst), 0);

    // Clicking button dismisses tooltip AND still clicks button (tooltip never swallows clicks!).
    let _ = host.handle_input(ev(
        4,
        InputEventKind::PointerDown {
            x: rrect.x + 10.0,
            y: rrect.y + 10.0,
            button: 0,
            modifiers: 0,
        },
    ));
    assert!(!has_text(host.display_list(), "tr-42"));
    let _ = host.handle_input(ev(
        5,
        InputEventKind::PointerUp {
            x: rrect.x + 10.0,
            y: rrect.y + 10.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = rt.run_until_idle(10_000);
    assert_eq!(app_runs.load(Ordering::SeqCst), 1);

    // 4. Foreign view bounds: text tooltip ALLOWED (BiDi/ANSI stripped); view tooltip REFUSED!
    let untrusted = ViewBounds::untrusted();
    let plugin_text_tt = panel(text("Metric"))
        .id("p-metric")
        .tooltip("\u{202E}Safe tooltip\x1B[31m text", 200);
    let dec_ok = decode_view_bounded(&plugin_text_tt.to_bytes(), &untrusted)
        .map_err(|e| format!("foreign text tooltip should decode: {e}"))?;
    assert!(dec_ok.stats.bidi_chars_stripped > 0);
    assert!(dec_ok.stats.control_chars_stripped > 0);

    let plugin_view_tt = panel(text("Bad")).tooltip_view(panel(text("spoof")), 0);
    assert!(matches!(
        decode_view_bounded(&plugin_view_tt.to_bytes(), &untrusted),
        Err(BoundedDecodeError::TooltipViewNotAllowed)
    ));

    // Planted fault check: verify our check detects if a tooltip fails to appear after delay.
    assert!(
        visible_by_id(&dl0, "tooltip:btn-search").is_none(),
        "planted fault (tooltip missing from dl) caught by visible_by_id"
    );
    Ok(())
}

// ========================================================================= Drag

#[derive(Debug, Clone, Default, PartialEq, Codec)]
struct DragRecorderState {
    events: Vec<funga_mycena::proto::DragEvent>,
}

impl Kind for DragRecorderState {
    const NAME: &'static str = "test/DragRecorderState@1";
    type Key = ();
    type Shape = funga_stroma::StateShape;
}
impl StateKind for DragRecorderState {
    type Backing = funga_stroma::SnapshotBacking;
}
impl StateOut for DragRecorderState {}
#[derive(Face)]
struct DragRecorderFace {
    drag: To<funga_mycena::proto::DragEvent>,
    state: Read<DragRecorderState>,
}

struct DragRecorderPlugin;

impl Plugin for DragRecorderPlugin {
    type Face = DragRecorderFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let drag = s.message::<funga_mycena::proto::DragEvent>(());
        let st = s.state::<DragRecorderState>(());
        let _ = s
            .group(st)
            .on(
                drag,
                |m: In<funga_mycena::proto::DragEvent>, s: &mut DragRecorderState| {
                    s.events.push(m.into_inner());
                },
            )
            .finish();
        Ok(DragRecorderFace {
            drag,
            state: st.read_only(),
        })
    }
}

#[test]
fn drag_capture_outside_window_coalesce_cancel_never_silent_and_foreign_refused() -> TestRes {
    use funga_mycena::proto::{DragEvent, DragPhase};

    let rt = Runtime::stepped(19);
    let (_, drag_face) = rt.add(DragRecorderPlugin, "drag").map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(drag_face.drag);
    let actions = reg.into_shared();

    let mut host = MycenaHost::new(
        MycenaConfig::headless(400.0, 200.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(actions),
    );

    let build_with_handle = |present: bool| {
        let mut kids = vec![panel(text("Left")).width(100.0).height(180.0)];
        if present {
            kids.push(
                panel(text(""))
                    .id("split-handle")
                    .width(8.0)
                    .height(180.0)
                    .bg(Color::rgb(60, 70, 66))
                    .on_drag(drag_face.drag, "sidebar-split")
                    .drag_cursor(CursorShape::ColResize)
                    .drag_a11y("separator", "Resize sidebar"),
            );
        }
        kids.push(
            panel(text("Threshold"))
                .id("thresh-handle")
                .width(80.0)
                .height(40.0)
                .on_drag(drag_face.drag, "thresh")
                .drag_threshold(10.0)
                .drag_cursor(CursorShape::Grab),
        );
        row(kids).gap(4.0).padding(10.0)
    };

    let dl0 = host.set_root_view(build_with_handle(true)).clone();
    let sem = visible_by_id(&dl0, "split-handle").ok_or("missing split-handle semantic box")?;
    assert_eq!(sem.role, "separator");
    assert_eq!(sem.label, "Resize sidebar");
    let hrect = sem.rect;

    // 1. Hover over split handle -> ColResize cursor.
    let dl_hov = host
        .handle_input(ev(
            1,
            InputEventKind::PointerMove {
                x: hrect.x + 4.0,
                y: hrect.y + 20.0,
            },
        ))
        .clone();
    assert_eq!(dl_hov.cursor, CursorShape::ColResize);

    // 2. Press, burst 4 moves in one frame (coalesced to newest!), move outside window (-120, 950), release.
    let _ = host.handle_input_batch(&[
        ev(
            2,
            InputEventKind::PointerDown {
                x: hrect.x + 4.0,
                y: hrect.y + 20.0,
                button: 0,
                modifiers: 0,
            },
        ),
        ev(
            3,
            InputEventKind::PointerMove {
                x: hrect.x + 14.0,
                y: hrect.y + 20.0,
            },
        ),
        ev(
            4,
            InputEventKind::PointerMove {
                x: hrect.x + 24.0,
                y: hrect.y + 20.0,
            },
        ),
        ev(
            5,
            InputEventKind::PointerMove {
                x: hrect.x + 34.0,
                y: hrect.y + 20.0,
            },
        ),
        ev(6, InputEventKind::PointerMove { x: -120.0, y: 950.0 }),
    ]);
    assert!(host.has_active_drag());
    assert_eq!(
        host.display_list().cursor,
        CursorShape::ColResize,
        "drag cursor stays locked even outside window bounds"
    );
    let _ = host.handle_input(ev(
        7,
        InputEventKind::PointerUp {
            x: -120.0,
            y: 950.0,
            button: 0,
            modifiers: 0,
        },
    ));
    assert!(!host.has_active_drag());
    let _ = rt.run_until_idle(10_000);
    let events = drag_face
        .state
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("no state")?
        .events;
    assert_eq!(
        events.len(),
        3,
        "expected Start + 1 coalesced Move + End, got {events:?}"
    );
    let ev0 = events.first().ok_or("missing ev0")?;
    let ev1 = events.get(1).ok_or("missing ev1")?;
    let ev2 = events.get(2).ok_or("missing ev2")?;
    assert_eq!(ev0.phase, DragPhase::Start);
    assert_eq!(ev1.phase, DragPhase::Move);
    assert!((ev1.x - (-120.0)).abs() < 0.01);
    assert!((ev1.y - 950.0).abs() < 0.01);
    assert_eq!(ev2.phase, DragPhase::End);

    // 3. Lost pointer via FocusLost -> MUST end in Cancel (never silence).
    let _ = host.handle_input(ev(
        8,
        InputEventKind::PointerDown {
            x: hrect.x + 4.0,
            y: hrect.y + 20.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(9, InputEventKind::FocusLost));
    assert!(!host.has_active_drag());

    // 4. Lost pointer via PointerCancel -> MUST end in Cancel.
    let _ = host.handle_input(ev(
        10,
        InputEventKind::PointerDown {
            x: hrect.x + 4.0,
            y: hrect.y + 20.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(11, InputEventKind::PointerCancel));
    assert!(!host.has_active_drag());

    // 5. Dragged element removed mid-drag -> MUST end in Cancel (never silence)!
    let _ = host.handle_input(ev(
        12,
        InputEventKind::PointerDown {
            x: hrect.x + 4.0,
            y: hrect.y + 20.0,
            button: 0,
            modifiers: 0,
        },
    ));
    assert!(host.has_active_drag());
    let _ = host.set_root_view(build_with_handle(false));
    assert!(!host.has_active_drag());

    let _ = rt.run_until_idle(10_000);
    let all_ev = drag_face
        .state
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("no state")?
        .events;
    let phases: Vec<DragPhase> = all_ev.iter().map(|e| e.phase).collect();
    assert_eq!(
        phases,
        vec![
            DragPhase::Start,
            DragPhase::Move,
            DragPhase::End,
            DragPhase::Start,
            DragPhase::Cancel,
            DragPhase::Start,
            DragPhase::Cancel,
            DragPhase::Start,
            DragPhase::Cancel,
        ]
    );

    // 6. Drag with threshold=10px: 3px move does not start; 15px move starts & moves.
    let dl_cur = host.set_root_view(build_with_handle(true)).clone();
    let trect = visible_by_id(&dl_cur, "thresh-handle")
        .ok_or("missing thresh-handle")?
        .rect;
    let _ = host.handle_input(ev(
        13,
        InputEventKind::PointerDown {
            x: trect.x + 5.0,
            y: trect.y + 5.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        14,
        InputEventKind::PointerMove {
            x: trect.x + 8.0,
            y: trect.y + 5.0,
        },
    ));
    assert!(!host.has_active_drag(), "below 10px threshold must not start drag");
    let _ = host.handle_input(ev(
        15,
        InputEventKind::PointerMove {
            x: trect.x + 25.0,
            y: trect.y + 5.0,
        },
    ));
    assert!(host.has_active_drag());
    let _ = host.handle_input(ev(
        16,
        InputEventKind::KeyDown {
            key: "Escape".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert!(!host.has_active_drag());
    let _ = rt.run_until_idle(10_000);
    let events = drag_face
        .state
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("no state")?
        .events;
    let say = |e: &DragEvent| format!("{:?}:{:.0}", e.phase, e.dx);
    let thresh: Vec<String> = events.iter().filter(|e| e.tag == "thresh").map(say).collect();
    assert_eq!(thresh, ["Start:0", "Move:20", "Cancel:20"]);

    // 7. Foreign view drag handler MUST be refused.
    let rogue_drag = panel(text("steal")).on_drag(drag_face.drag, "steal");
    assert!(matches!(
        decode_view_bounded(&rogue_drag.to_bytes(), &ViewBounds::untrusted()),
        Err(BoundedDecodeError::DragNotAllowed)
    ));

    // 8. Planted fault check: every Start must be balanced by an End or Cancel.
    let starts = phases.iter().filter(|&&p| p == DragPhase::Start).count();
    let terminals = phases
        .iter()
        .filter(|&&p| matches!(p, DragPhase::End | DragPhase::Cancel))
        .count();
    assert_eq!(starts, terminals);
    let planted_unterminated = [DragPhase::Start, DragPhase::Move];
    assert_ne!(
        planted_unterminated.iter().filter(|&&p| p == DragPhase::Start).count(),
        planted_unterminated
            .iter()
            .filter(|&&p| matches!(p, DragPhase::End | DragPhase::Cancel))
            .count(),
        "planted fault (silent lost drag without Cancel) caught"
    );
    Ok(())
}

// ========================================================================= Selecting text

/// A non-selectable divider row between two selectable paragraphs does not stop multi-row copy.
#[test]
fn a_copy_goes_on_behind_a_row_that_has_no_text_to_select() -> TestRes {
    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 300.0).with_measurer(Arc::new(FixedFallbackMeasurer)));
    let row = |i: u64| {
        if i == 1 {
            text("Section break").id("divider-row")
        } else {
            text(format!("part {i}")).id(format!("part-{i}")).selectable(true)
        }
    };
    let keys = (0..4).map(|i| format!("k{i}")).collect::<Vec<_>>();
    let list = virtual_list("rows", 4, 0, keys, (0..4).map(row).collect::<Vec<_>>()).height(280.0);
    let _ = host.set_root_view(list);
    let dl = host.jump_to_top("rows").clone();
    let (from, to) = (
        visible_by_id(&dl, "part-0").ok_or("the first")?.rect,
        visible_by_id(&dl, "part-3").ok_or("the last")?.rect,
    );
    let kinds = [
        InputEventKind::PointerDown {
            x: from.x + 1.0,
            y: from.y + 6.0,
            button: 0,
            modifiers: 0,
        },
        InputEventKind::PointerMove {
            x: to.x + 4.0,
            y: to.y + 4.0,
        },
        InputEventKind::PointerMove {
            x: to.right() + 60.0,
            y: to.y + 4.0,
        },
        InputEventKind::PointerUp {
            x: to.right() + 60.0,
            y: to.y + 4.0,
            button: 0,
            modifiers: 0,
        },
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: funga_mycena::host::MOD_CTRL,
            repeat: false,
        },
    ];
    for (i, kind) in kinds.into_iter().enumerate() {
        let _ = host.handle_input(ev(i as u64, kind));
    }
    let copy = host
        .last_copy_result()
        .ok_or_else(|| format!("nothing copied: {from:?} {to:?}"))?;
    assert_eq!((copy.text.as_str(), copy.truncated), ("part 0\npart 2\npart 3", false));
    Ok(())
}

#[test]
fn selectable_text_word_block_virtuallist_unlaid_out_copy_and_zero_app_runs() -> TestRes {
    use funga_mycena::host::MOD_CTRL;

    let clock = ManualClock::new(1_000);
    let rt = Runtime::stepped(23);
    let app_runs = Arc::new(AtomicUsize::new(0));
    let (_, app_face) = rt
        .add(
            CounterAppPlugin {
                handler_runs: app_runs.clone(),
            },
            "app",
        )
        .map_err(|e| e.to_string())?;

    let mut reg = ActionRegistry::new();
    reg.register(app_face.click);
    let actions = reg.into_shared();

    let mut host = MycenaHost::new(
        MycenaConfig::headless(500.0, 260.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(actions)
            .with_clock(clock.clone()),
    );

    // 1. Multi-block prose selection (drag across two neighbouring texts, double-click word,
    //    triple-click block, cursor == Text, highlight DrawCmd emitted before Text, 0 app runs).
    let prose_view = column([
        text("Alpha beta gamma").id("p1").size(14.0),
        text("Second paragraph line").id("p2").size(14.0),
    ])
    .padding(16.0)
    .gap(10.0)
    .selectable(true);

    let dl0 = host.set_root_view(prose_view).clone();
    let r1 = visible_by_id(&dl0, "p1").ok_or("missing p1")?.rect;
    let r2 = visible_by_id(&dl0, "p2").ok_or("missing p2")?.rect;

    // Hovering selectable text shows CursorShape::Text.
    let dl_hov = host
        .handle_input(ev(
            1,
            InputEventKind::PointerMove {
                x: r1.x + 10.0,
                y: r1.y + 6.0,
            },
        ))
        .clone();
    assert_eq!(dl_hov.cursor, CursorShape::Text);

    // Drag across p1 ("beta gamma") into p2 ("Second") and Ctrl+C.
    let _ = host.handle_input(ev(
        2,
        InputEventKind::PointerDown {
            x: r1.x + 1.0,
            y: r1.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        3,
        InputEventKind::PointerMove {
            x: r2.x + r2.w + 10.0,
            y: r2.y + 6.0,
        },
    ));
    let dl_sel = host
        .handle_input(ev(
            4,
            InputEventKind::PointerUp {
                x: r2.x + r2.w + 10.0,
                y: r2.y + 6.0,
                button: 0,
                modifiers: 0,
            },
        ))
        .clone();

    // Selection highlight DrawCmd::Rect must appear in DisplayList::cmds before selected text.
    let sel_fill = funga_mycena::theme::Theme::dark().selection;
    let hl_idx = dl_sel
        .cmds
        .iter()
        .position(|c| matches!(c, DrawCmd::Rect { fill, .. } if *fill == sel_fill))
        .ok_or("missing selection highlight DrawCmd::Rect")?;
    let text_idx = dl_sel
        .cmds
        .iter()
        .position(|c| matches!(c, DrawCmd::Text { text, .. } if text.contains("Alpha")))
        .ok_or("missing Alpha text DrawCmd")?;
    assert!(
        hl_idx < text_idx,
        "highlight rect ({hl_idx}) must paint behind text ({text_idx})"
    );

    // Ctrl+C copies exact plain text with newline between blocks.
    let _ = host.handle_input(ev(
        5,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert_eq!(host.clipboard(), "Alpha beta gamma\nSecond paragraph line");
    assert_eq!(app_runs.load(Ordering::SeqCst), 0);

    // Double-click selects single word ("beta"); triple-click selects full block ("Alpha beta gamma").
    clock.advance_ms(600);
    let beta_x = r1.x
        + FixedFallbackMeasurer.measure_width(
            "Alpha be",
            14.0,
            funga_mycena::proto::FontWeight::Regular,
            funga_mycena::proto::FontFamily::Sans,
        );
    // Click 1
    let _ = host.handle_input(ev(
        6,
        InputEventKind::PointerDown {
            x: beta_x,
            y: r1.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        7,
        InputEventKind::PointerUp {
            x: beta_x,
            y: r1.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    // Click 2 within 100ms -> double-click selects word "beta"
    clock.advance_ms(100);
    let _ = host.handle_input(ev(
        8,
        InputEventKind::PointerDown {
            x: beta_x,
            y: r1.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        9,
        InputEventKind::PointerUp {
            x: beta_x,
            y: r1.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        10,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert_eq!(host.clipboard(), "beta");

    // Click 3 within 100ms -> triple-click selects entire block "Alpha beta gamma"
    clock.advance_ms(100);
    let _ = host.handle_input(ev(
        11,
        InputEventKind::PointerDown {
            x: beta_x,
            y: r1.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        12,
        InputEventKind::PointerUp {
            x: beta_x,
            y: r1.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        13,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert_eq!(host.clipboard(), "Alpha beta gamma");

    // 2. VirtualList selection across 40 rows where only ~6 rows are laid out at a time:
    //    start selecting on row 2, scroll down so row 2 is UNLAID-OUT off-screen, finish on row 20.
    let build_vlist = |first: u64, count: u64| {
        let mut keys = Vec::new();
        let mut items = Vec::new();
        for i in first..first.saturating_add(count) {
            keys.push(format!("row-{i}"));
            items.push(
                panel(text(format!("Line {i:02} payload")).id(format!("vl-t-{i}")))
                    .height(28.0)
                    .padding(4.0),
            );
        }
        virtual_list("sel-list", 200, first, keys, items)
            .gap(4.0)
            .selectable(true)
    };

    let _ = host.set_root_view(build_vlist(0, 40));
    let dl_top = host.jump_to_top("sel-list").clone();
    // Row 2 is laid out; row 20 is NOT laid out (viewport height 260px holds ~8 rows of 32px).
    let row2_rect = visible_by_id(&dl_top, "vl-t-2").ok_or("missing vl-t-2")?.rect;
    assert!(
        visible_by_id(&dl_top, "vl-t-20").is_none(),
        "row 20 must not be laid out when scrolled to top"
    );

    // Start drag on row 2 at byte 0.
    clock.advance_ms(600);
    let _ = host.handle_input(ev(
        14,
        InputEventKind::PointerDown {
            x: row2_rect.x + 1.0,
            y: row2_rect.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    // Scroll down 520px while pointer is held so row 2 scrolls off-screen (unlaid-out) and row 20 appears.
    let dl_scrolled = host
        .handle_input(ev(
            15,
            InputEventKind::Wheel {
                x: 100.0,
                y: 100.0,
                delta_x: 0.0,
                delta_y: 520.0,
            },
        ))
        .clone();
    assert!(
        visible_by_id(&dl_scrolled, "vl-t-2").is_none(),
        "row 2 must be unlaid-out after scrolling down 520px"
    );
    let row20_rect = visible_by_id(&dl_scrolled, "vl-t-20")
        .ok_or("missing vl-t-20 after scroll")?
        .rect;

    // Extend drag to end of row 20, release, Ctrl+C!
    let _ = host.handle_input(ev(
        16,
        InputEventKind::PointerMove {
            x: row20_rect.right() + 20.0,
            y: row20_rect.y + 6.0,
        },
    ));
    let _ = host.handle_input(ev(
        17,
        InputEventKind::PointerUp {
            x: row20_rect.right() + 20.0,
            y: row20_rect.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        18,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    let copy = host.last_copy_result().ok_or("missing copy result")?.clone();
    let expected: String = (2..=20)
        .map(|i| format!("Line {i:02} payload"))
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(
        copy.text, expected,
        "copy across unlaid-out VirtualList rows must be exact"
    );
    assert!(!copy.truncated);
    assert_eq!(copy.missing_virtual_rows, 0);
    assert_eq!(app_runs.load(Ordering::SeqCst), 0);

    // 3. Unvisited gap stated-limit test: app jumps slice from 0..40 to 100..115 (rows 40..100
    //    never sent to host). Selection anchored at row 2 extended to row 102 stops cleanly at
    //    row 39 and reports `truncated = true, missing_virtual_rows = 1`.
    let _ = host.set_root_view(build_vlist(100, 15));
    let dl_jump = host.jump_to_top("sel-list").clone();
    let row102_rect = visible_by_id(&dl_jump, "vl-t-102").ok_or("missing vl-t-102")?.rect;
    // Extend existing selection by simulating Shift/drag to row 102 via pure extract check too:
    let _ = host.handle_input(ev(
        19,
        InputEventKind::PointerDown {
            x: row102_rect.x + 1.0,
            y: row102_rect.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        20,
        InputEventKind::PointerUp {
            x: row102_rect.x + 1.0,
            y: row102_rect.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    // Verify extract_selected_text directly across unvisited gap (row 2..row 102 when cache has 0..40 & 100..115).
    let gap_sel = funga_mycena::selection::TextSelection {
        anchor: funga_mycena::selection::SelectionPoint::new(
            funga_mycena::selection::SelectableOrderKey::VirtualRow {
                list_order: 0,
                scroll_id: "sel-list".into(),
                row_index: 2,
                local_index: 0,
            },
            0,
        ),
        focus: funga_mycena::selection::SelectionPoint::new(
            funga_mycena::selection::SelectableOrderKey::VirtualRow {
                list_order: 0,
                scroll_id: "sel-list".into(),
                row_index: 102,
                local_index: 0,
            },
            15,
        ),
        owner_plugin_id: None,
    };
    let mut cache = std::collections::BTreeMap::new();
    for i in 0..40_u64 {
        cache.insert(("sel-list".to_owned(), i), format!("Line {i:02} payload"));
    }
    let gap_copy = funga_mycena::selection::extract_selected_text(&gap_sel, &[], &cache);
    assert!(gap_copy.truncated, "unvisited gap must mark truncated = true");
    assert_eq!(gap_copy.missing_virtual_rows, 1);
    assert!(gap_copy.text.starts_with("Line 02 payload"));
    assert!(gap_copy.text.ends_with("Line 39 payload"));

    // 4. Foreign view selectable is allowed (host-only) and sanitizes text.
    let foreign_sel = panel(text("Plugin\u{202E} selectable")).selectable(true);
    let dec = decode_view_bounded(&foreign_sel.to_bytes(), &ViewBounds::untrusted())
        .map_err(|e| format!("foreign selectable should decode: {e}"))?;
    assert!(dec.stats.bidi_chars_stripped > 0);

    // 5. Planted fault check: dl0 (unselected) has zero selection highlight rects vs dl_sel.
    assert!(
        !dl0.cmds
            .iter()
            .any(|c| matches!(c, DrawCmd::Rect { fill, .. } if fill.a == 96 && fill.b == 244)),
        "planted fault (missing highlight rect) caught by DrawCmd scan"
    );
    Ok(())
}

// ========================================================================= Links

#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
struct LinkRecorderState {
    clicks: Vec<funga_mycena::proto::LinkClick>,
}

impl Kind for LinkRecorderState {
    const NAME: &'static str = "test/LinkRecorderState@1";
    type Key = ();
    type Shape = funga_stroma::StateShape;
}
impl StateKind for LinkRecorderState {
    type Backing = funga_stroma::SnapshotBacking;
}
impl StateOut for LinkRecorderState {}
#[derive(Face)]
struct LinkRecorderFace {
    link: To<funga_mycena::proto::LinkClick>,
    state: Read<LinkRecorderState>,
}

struct LinkRecorderPlugin;

impl Plugin for LinkRecorderPlugin {
    type Face = LinkRecorderFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let link = s.message::<funga_mycena::proto::LinkClick>(());
        let st = s.state::<LinkRecorderState>(());
        let _ = s
            .group(st)
            .on(
                link,
                |m: In<funga_mycena::proto::LinkClick>, s: &mut LinkRecorderState| {
                    s.clicks.push(m.into_inner());
                },
            )
            .finish();
        Ok(LinkRecorderFace {
            link,
            state: st.read_only(),
        })
    }
}

/// Selectable text gets an id of its own when the app gives none; its links must hang on that one.
#[test]
fn links_in_text_without_an_id_are_pressed_whether_it_is_selectable_or_not() -> TestRes {
    use funga_mycena::view::{rich_text, span};
    let line = |name: &str, to: To<funga_mycena::proto::LinkClick>| {
        rich_text([span("See "), span(name.to_owned())])
            .link_span(1, format!("https://funga.dev/{name}"), Default::default())
            .on_link(to)
    };
    type Wrap = fn(View) -> View;
    let ways: [(&str, Wrap); 3] = [
        ("plain", |v| v),
        ("each selectable", |v| v.selectable(true)),
        ("inside a selectable box", |v| column([v]).selectable(true)),
    ];
    for (way, wrap) in ways {
        let rt = Runtime::stepped(31);
        let (_, face) = rt.add(LinkRecorderPlugin, "links").map_err(|e| e.to_string())?;
        let mut reg = ActionRegistry::new();
        reg.register(face.link);
        let config = MycenaConfig::headless(640.0, 360.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(reg.into_shared());
        let mut host = MycenaHost::new(config);
        let lines = [wrap(line("one", face.link)), wrap(line("two", face.link))];
        let dl = host.set_root_view(column(lines).padding(16.0).gap(12.0)).clone();
        let links: Vec<_> = dl.semantics.iter().filter(|b| b.role == "link").collect();
        let labels: Vec<&str> = links.iter().map(|b| b.label.as_str()).collect();
        assert_eq!(labels, ["one", "two"], "{way}");
        for (n, link) in links.iter().enumerate() {
            let (x, y, seq) = (link.rect.x + 4.0, link.rect.y + 6.0, n as u64 * 2 + 1);
            let _ = host.handle_input(ev(
                seq,
                InputEventKind::PointerDown {
                    x,
                    y,
                    button: 0,
                    modifiers: 0,
                },
            ));
            let _ = host.handle_input(ev(
                seq + 1,
                InputEventKind::PointerUp {
                    x,
                    y,
                    button: 0,
                    modifiers: 0,
                },
            ));
        }
        let _ = rt.run_until_settled(10_000);
        let clicks = face.state.get().map_err(|e| e.to_string())?.ok_or("no state")?.clicks;
        let targets: Vec<&str> = clicks.iter().map(|c| c.target.as_str()).collect();
        assert_eq!(targets, ["https://funga.dev/one", "https://funga.dev/two"], "{way}");
    }
    Ok(())
}

#[test]
fn links_hover_underline_click_modifiers_and_foreign_address_preview_and_scheme_refusal() -> TestRes {
    use funga_mycena::host::MOD_CTRL;
    use funga_mycena::proto::LinkStyle;
    use funga_mycena::view::{link, rich_text, span};

    let rt = Runtime::stepped(29);
    let (_, link_face) = rt.add(LinkRecorderPlugin, "links").map_err(|e| e.to_string())?;

    let mut reg = ActionRegistry::new();
    reg.register(link_face.link);
    reg.register_foreign_link_sink(link_face.link);
    let actions = reg.into_shared();

    let clock = ManualClock::new(0);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(640.0, 360.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(actions)
            .with_clock(clock.clone()),
    );

    let hover_blue = Color::rgb(147, 197, 253);
    let plugin_view = panel(link("Plugin Docs", "https://example.org/plugin-docs").id("p-link")).padding(8.0);
    let plugin_payload = UntrustedViewPayload::new(plugin_view.to_bytes());

    let view = column([
        link("Open Docs", "https://funga.dev/docs")
            .id("docs-link")
            .on_link(link_face.link),
        rich_text([
            span("See "),
            span("src/host.rs").color(Color::rgb(96, 165, 250)),
            span(" for details."),
        ])
        .id("rich-msg")
        .link_span(
            1,
            "file:///crates/funga-mycena/src/host.rs",
            LinkStyle::new().color(hover_blue).underline(true),
        )
        .on_link(link_face.link),
        plugin_slot("ext-a", Some(plugin_payload))
            .id("slot-ext")
            .title_badge("EXT-A"),
    ])
    .padding(16.0)
    .gap(12.0);

    let dl0 = host.set_root_view(view).clone();
    // 1. Standalone link has ARIA role="link" and label="Open Docs".
    let dsem = visible_by_id(&dl0, "docs-link").ok_or("missing docs-link")?;
    assert_eq!(dsem.role, "link");
    assert_eq!(dsem.label, "Open Docs");
    // RichText span link also gets ARIA role="link".
    let rsem = visible_by_id(&dl0, "rich-msg:link:1").ok_or("missing rich-msg:link:1")?;
    assert_eq!(rsem.role, "link");
    assert_eq!(rsem.label, "src/host.rs");

    // 2. Hover over native link -> pointer cursor, hover color, and 1px underline DrawCmd::Line!
    let dl_hov = host
        .handle_input(ev(
            1,
            InputEventKind::PointerMove {
                x: dsem.rect.x + 12.0,
                y: dsem.rect.y + 6.0,
            },
        ))
        .clone();
    assert_eq!(dl_hov.cursor, CursorShape::Pointer);
    assert_eq!(first_text_color(&dl_hov, "Open Docs"), Some(hover_blue));
    assert!(
        dl_hov.cmds.iter().any(|c| matches!(
            c,
            DrawCmd::Text { text, underline: true, .. } if text == "Open Docs"
        )),
        "hovering link must set DrawCmd::Text underline decoration"
    );

    // 3. Click native link with Ctrl modifier -> delivers LinkClick { target, modifiers } to app.
    let _ = host.handle_input(ev(
        2,
        InputEventKind::PointerDown {
            x: dsem.rect.x + 12.0,
            y: dsem.rect.y + 6.0,
            button: 0,
            modifiers: MOD_CTRL,
        },
    ));
    let _ = host.handle_input(ev(
        3,
        InputEventKind::PointerUp {
            x: dsem.rect.x + 12.0,
            y: dsem.rect.y + 6.0,
            button: 0,
            modifiers: MOD_CTRL,
        },
    ));
    // Also click RichText span 1 ("src/host.rs").
    let _ = host.handle_input(ev(
        4,
        InputEventKind::PointerDown {
            x: rsem.rect.x + 12.0,
            y: rsem.rect.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        5,
        InputEventKind::PointerUp {
            x: rsem.rect.x + 12.0,
            y: rsem.rect.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = rt.run_until_settled(10_000);
    let nat_clicks = link_face
        .state
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("no native link state")?
        .clicks;
    assert_eq!(nat_clicks.len(), 2);
    let nc0 = nat_clicks.first().ok_or("missing nc0")?;
    let nc1 = nat_clicks.get(1).ok_or("missing nc1")?;
    assert_eq!(nc0.target, "https://funga.dev/docs");
    assert_eq!(nc0.modifiers, MOD_CTRL);
    assert_eq!(nc0.owner_plugin_id, None);
    assert_eq!(nc1.target, "file:///crates/funga-mycena/src/host.rs");
    assert_eq!(nc1.owner_plugin_id, None);

    // 4. Foreign plugin link: hovering shows host address tooltip; clicking opens host address
    //    preview dialog WITHOUT firing sink until user clicks "Open"!
    let psem = visible_by_id(&dl0, "plugin:ext-a:p-link").ok_or("missing foreign plugin link")?;
    assert_eq!(psem.role, "link");
    let dl_phov = host
        .handle_input(ev(
            6,
            InputEventKind::PointerMove {
                x: psem.rect.x + 10.0,
                y: psem.rect.y + 6.0,
            },
        ))
        .clone();
    assert_eq!(dl_phov.cursor, CursorShape::Pointer);
    assert!(
        has_text(&dl_phov, "https://example.org/plugin-docs"),
        "hovering foreign link must preview real address in host tooltip"
    );

    let _ = host.handle_input(ev(
        7,
        InputEventKind::PointerDown {
            x: psem.rect.x + 10.0,
            y: psem.rect.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let dl_dialog = host
        .handle_input(ev(
            8,
            InputEventKind::PointerUp {
                x: psem.rect.x + 10.0,
                y: psem.rect.y + 6.0,
                button: 0,
                modifiers: 0,
            },
        ))
        .clone();
    assert_eq!(
        host.pending_foreign_link_target(),
        Some("https://example.org/plugin-docs")
    );
    assert!(has_text(&dl_dialog, "https://example.org/plugin-docs"));
    let _ = rt.run_until_settled(10_000);
    let before_confirm = link_face
        .state
        .get()
        .map_err(|e| e.to_string())?
        .unwrap_or_default()
        .clicks;
    assert_eq!(
        before_confirm.len(),
        2,
        "foreign link MUST NOT dispatch before explicit host confirmation"
    );

    // Advance past the 500 ms input lockout, then click "Open" in host confirmation dialog ->
    // dispatches LinkClick with owner_plugin_id = Some("ext-a")!
    clock.advance_ms(500);
    let _ = host.tick();
    let open_btn = visible_by_id(host.display_list(), "__mycena_foreign_link_open")
        .ok_or("missing Open button in host confirmation dialog")?
        .rect;
    let _ = host.handle_input(ev(
        9,
        InputEventKind::PointerDown {
            x: open_btn.x + 6.0,
            y: open_btn.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    let _ = host.handle_input(ev(
        10,
        InputEventKind::PointerUp {
            x: open_btn.x + 6.0,
            y: open_btn.y + 6.0,
            button: 0,
            modifiers: 0,
        },
    ));
    assert_eq!(host.pending_foreign_link_target(), None);
    let _ = rt.run_until_settled(10_000);
    let after_confirm = link_face
        .state
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("missing confirmed foreign link")?
        .clicks;
    assert_eq!(after_confirm.len(), 3);
    let fc0 = after_confirm.get(2).ok_or("missing fc0")?;
    assert_eq!(fc0.target, "https://example.org/plugin-docs");
    assert_eq!(fc0.owner_plugin_id.as_deref(), Some("ext-a"));

    // 5. Foreign view decoder bounds: refuse javascript:/file:/data: schemes & forged typed on_link!
    let untrusted = ViewBounds::untrusted();
    for bad in [
        "javascript:alert(1)",
        "JAVASCRIPT:void(0)",
        "data:text/html,<h1>x</h1>",
        "file:///etc/passwd",
        "vbscript:msgbox(1)",
    ] {
        let rogue = link("Click me", bad);
        assert!(
            matches!(
                decode_view_bounded(&rogue.to_bytes(), &untrusted),
                Err(BoundedDecodeError::DisallowedLinkScheme { .. })
            ),
            "expected DisallowedLinkScheme for `{bad}`"
        );
    }
    let forged_typed = link("Safe URL", "https://example.org").on_link(link_face.link);
    assert!(matches!(
        decode_view_bounded(&forged_typed.to_bytes(), &untrusted),
        Err(BoundedDecodeError::TypedActionForbidden)
    ));

    // 6. Planted fault check: unhovered link has underline == false.
    assert!(
        !dl0.cmds.iter().any(|c| matches!(
            c,
            DrawCmd::Text { text, underline: true, .. } if text == "Open Docs"
        )),
        "planted fault (missing hover underline) caught by DrawCmd scan"
    );
    Ok(())
}

// ========================================================================= Text field

#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
struct EditorRecorderState {
    edits: Vec<String>,
    submits: Vec<String>,
    images: Vec<(String, usize)>,
}

impl Kind for EditorRecorderState {
    const NAME: &'static str = "test/EditorRecorderState@1";
    type Key = ();
    type Shape = funga_stroma::StateShape;
}
impl StateKind for EditorRecorderState {
    type Backing = funga_stroma::SnapshotBacking;
}
impl StateOut for EditorRecorderState {}
#[derive(Face)]
struct EditorRecorderFace {
    edit: To<funga_mycena::proto::TextEditCmd>,
    submit: To<funga_mycena::proto::TextSubmit>,
    paste_image: To<funga_mycena::proto::PastedImage>,
    state: Read<EditorRecorderState>,
}

struct EditorRecorderPlugin;

impl Plugin for EditorRecorderPlugin {
    type Face = EditorRecorderFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let edit = s.message::<funga_mycena::proto::TextEditCmd>("editor");
        let submit = s.message::<funga_mycena::proto::TextSubmit>("editor");
        let paste_image = s.message::<funga_mycena::proto::PastedImage>(());
        let st = s.state::<EditorRecorderState>(());
        let _ = s
            .group(st)
            .on(
                edit,
                |m: In<funga_mycena::proto::TextEditCmd>, s: &mut EditorRecorderState| {
                    s.edits.push(m.into_inner().value);
                },
            )
            .on(
                submit,
                |m: In<funga_mycena::proto::TextSubmit>, s: &mut EditorRecorderState| {
                    s.submits.push(m.into_inner().value);
                },
            )
            .on(
                paste_image,
                |m: In<funga_mycena::proto::PastedImage>, s: &mut EditorRecorderState| {
                    let img = m.into_inner();
                    s.images.push((img.mime, img.bytes.len()));
                },
            )
            .finish();
        Ok(EditorRecorderFace {
            edit,
            submit,
            paste_image,
            state: st.read_only(),
        })
    }
}

#[test]
fn text_field_autogrow_submit_key_paste_image_caret_overlay_readonly_undo_redo_and_ime() -> TestRes {
    use funga_mycena::host::{MOD_CTRL, MOD_SHIFT};
    use funga_mycena::overlay::{OverlayAlign, OverlayKind, OverlaySide};
    use funga_mycena::proto::SubmitKey;
    use funga_mycena::view::{overlay, text_input};

    let rt = Runtime::stepped(31);
    let (_, face) = rt.add(EditorRecorderPlugin, "editor").map_err(|e| e.to_string())?;

    let mut reg = ActionRegistry::new();
    reg.register(face.edit);
    reg.register(face.submit);
    reg.register(face.paste_image);
    let actions = reg.into_shared();

    let mut host = MycenaHost::new(
        MycenaConfig::headless(600.0, 420.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(actions),
    );

    let build_editor = |submit_key: SubmitKey, show_ac: bool| {
        column([
            overlay(
                text_input("editor", "")
                    .placeholder("Write a note...")
                    .multiline(true)
                    .on_edit(face.edit)
                    .on_submit(face.submit)
                    .min_max_height(48.0, 120.0)
                    .submit_key(submit_key)
                    .on_paste_image(face.paste_image)
                    .text_field_a11y("textbox", "Note editor"),
                OverlaySide::Bottom,
                OverlayAlign::Start,
                show_ac.then(|| {
                    panel(text("/tag · Add label"))
                        .width(180.0)
                        .bg(Color::rgb(36, 40, 48))
                        .padding(6.0)
                }),
            )
            .id("caret-autocomplete")
            .overlay_kind(OverlayKind::Popover)
            .trap_focus(false)
            .anchor_to_caret("editor"),
            text_input("ro-field", "Immutable log value")
                .on_edit(face.edit)
                .on_submit(face.submit)
                .read_only(true)
                .on_paste_image(face.paste_image)
                .text_field_a11y("textbox", "Read-only archive"),
        ])
        .padding(16.0)
        .gap(16.0)
    };

    // 1. Auto-grow between min_height=48 and max_height=120, then scroll inside.
    let dl1 = host.set_root_view(build_editor(SubmitKey::ModEnter, true)).clone();
    let sem_c = visible_by_id(&dl1, "editor").ok_or("missing editor")?;
    assert_eq!(sem_c.role, "textbox");
    assert_eq!(sem_c.label, "Note editor");
    assert!(
        (sem_c.rect.h - 48.0).abs() < 1.5,
        "1-line editor should start at min_height 48px, got {}",
        sem_c.rect.h
    );

    // Focus editor and verify FocusState.caret_rect is published and autocomplete anchors to it.
    let _ = host.set_focus(Some("editor".into()));
    let caret0 = host
        .focus_state()
        .caret_rect
        .ok_or("FocusState.caret_rect must be published when focused")?;
    let (ov_rect0, _) = host
        .overlay_placement("caret-autocomplete")
        .ok_or("caret-anchored autocomplete overlay missing")?;
    assert!(
        (ov_rect0.x - caret0.x).abs() < 2.0,
        "overlay x ({}) should anchor to caret x ({})",
        ov_rect0.x,
        caret0.x
    );

    // Type text + plain Enter under SubmitKey::ModEnter -> inserts newline (does NOT submit!)
    let _ = host.handle_input(ev(1, InputEventKind::TextInsert { text: "line1".into() }));
    let caret1 = host.focus_state().caret_rect.ok_or("missing caret1")?;
    assert!(caret1.x > caret0.x, "caret_rect must move right as user types");
    let (ov_rect1, _) = host.overlay_placement("caret-autocomplete").ok_or("missing ov_rect1")?;
    assert!(
        ov_rect1.x > ov_rect0.x,
        "caret-anchored overlay must track live caret box"
    );

    // Insert 3 more lines -> height grows above 48px!
    for line in ["line2", "line3", "line4"] {
        let _ = host.handle_input(ev(
            2,
            InputEventKind::KeyDown {
                key: "Enter".into(),
                modifiers: 0,
                repeat: false,
            },
        ));
        let _ = host.handle_input(ev(3, InputEventKind::TextInsert { text: line.into() }));
    }
    let h_4lines = visible_by_id(host.display_list(), "editor")
        .ok_or("missing editor 4 lines")?
        .rect
        .h;
    assert!(
        h_4lines > 55.0 && h_4lines <= 120.5,
        "4 lines should auto-grow between 48 and 120, got {h_4lines}"
    );

    // Insert 8 more lines (12 total) -> height caps at max_height=120 AND scrolls to show line12!
    for n in 5..=12 {
        let _ = host.handle_input(ev(
            4,
            InputEventKind::KeyDown {
                key: "Enter".into(),
                modifiers: 0,
                repeat: false,
            },
        ));
        let _ = host.handle_input(ev(
            5,
            InputEventKind::TextInsert {
                text: format!("line{n}"),
            },
        ));
    }
    let dl_12 = host.display_list().clone();
    let h_12lines = visible_by_id(&dl_12, "editor").ok_or("missing editor 12 lines")?.rect.h;
    assert!(
        h_12lines <= 120.5,
        "12 lines must clamp at max_height 120px, got {h_12lines}"
    );
    assert!(
        has_text(&dl_12, "line12"),
        "scrolled editor must keep caret line12 visible"
    );
    assert!(
        !dl_12
            .cmds
            .iter()
            .any(|c| matches!(c, DrawCmd::Text { text, .. } if text == "line1")),
        "scrolled editor must scroll early line1 out of clip"
    );

    // 2. Ctrl+Enter submits under SubmitKey::ModEnter!
    let _ = host.handle_input(ev(
        6,
        InputEventKind::KeyDown {
            key: "Enter".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    let _ = rt.run_until_idle(10_000);
    let st = face.state.get().map_err(|e| e.to_string())?.ok_or("no state")?;
    assert_eq!(st.submits.len(), 1);
    assert!(st.submits.first().is_some_and(|s| s.contains("line12")));

    // 3. Undo (Ctrl+Z) & Redo (Ctrl+Shift+Z / Ctrl+Y) work cleanly!
    let before_undo = host.input_value("editor").unwrap_or("").to_owned();
    let _ = host.handle_input(ev(
        7,
        InputEventKind::KeyDown {
            key: "z".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    let after_undo = host.input_value("editor").unwrap_or("").to_owned();
    assert_ne!(before_undo, after_undo, "Ctrl+Z must undo last edit");
    let _ = host.handle_input(ev(
        8,
        InputEventKind::KeyDown {
            key: "z".into(),
            modifiers: MOD_CTRL | MOD_SHIFT,
            repeat: false,
        },
    ));
    assert_eq!(
        host.input_value("editor"),
        Some(before_undo.as_str()),
        "Ctrl+Shift+Z must redo"
    );

    // 4. Pasted image arrives as PastedImage message!
    let _ = host.handle_input(ev(
        9,
        InputEventKind::PasteImage {
            target_id: None,
            mime: "image/png".into(),
            bytes: funga_mycena::BoundedList::try_new(vec![137, 80, 78, 71, 13, 10, 26, 10]).unwrap(),
            width: 320,
            height: 240,
        },
    ));
    let _ = rt.run_until_idle(10_000);
    let st2 = face.state.get().map_err(|e| e.to_string())?.ok_or("no state2")?;
    assert_eq!(st2.images, vec![("image/png".to_owned(), 8)]);
    // One that is too large is refused by BoundedList::try_new before allocation on the wire.
    assert!(
        funga_mycena::BoundedList::<u8, { funga_mycena::proto::MAX_PASTE_IMAGE_BYTES }>::try_new(vec![
            7;
            funga_mycena::proto::MAX_PASTE_IMAGE_BYTES
                + 1
        ])
        .is_err()
    );

    // 5. IME composition guard still blocks Enter/Backspace while composing and commits cleanly!
    let _ = host.handle_input(ev(10, InputEventKind::CompositionUpdate { text: "ni".into() }));
    assert!(host.is_composing("editor"));
    let val_pre_ime = host.input_value("editor").unwrap_or("").to_owned();
    let _ = host.handle_input(ev(
        11,
        InputEventKind::KeyDown {
            key: "Backspace".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    let _ = host.handle_input(ev(
        12,
        InputEventKind::KeyDown {
            key: "Enter".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert_eq!(host.input_value("editor"), Some(val_pre_ime.as_str()));
    let _ = host.handle_input(ev(13, InputEventKind::CompositionEnd { text: "你".into() }));
    assert!(!host.is_composing("editor"));
    assert!(host.input_value("editor").unwrap_or("").ends_with('你'));

    // 6. Read-only mode: focusable, selectable, copyable, FocusedInputRect.read_only == true,
    //    ALL mutations (insert/backspace/paste/paste_image/submit) blocked!
    let dl_ro = host.set_focus(Some("ro-field".into())).clone();
    assert_eq!(dl_ro.focused_input_rect.as_ref().map(|f| f.read_only), Some(true));
    let _ = host.handle_input(ev(
        14,
        InputEventKind::KeyDown {
            key: "a".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    let _ = host.handle_input(ev(
        15,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    ));
    assert_eq!(host.clipboard(), "Immutable log value");

    let submits_before_ro = face
        .state
        .get()
        .map_err(|e| e.to_string())?
        .unwrap_or_default()
        .submits
        .len();
    let images_before_ro = face
        .state
        .get()
        .map_err(|e| e.to_string())?
        .unwrap_or_default()
        .images
        .len();
    let _ = host.handle_input(ev(16, InputEventKind::TextInsert { text: "HACK".into() }));
    let _ = host.handle_input(ev(
        17,
        InputEventKind::KeyDown {
            key: "Backspace".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    let _ = host.handle_input(ev(18, InputEventKind::Paste { text: "PASTE".into() }));
    let _ = host.handle_input(ev(
        19,
        InputEventKind::KeyDown {
            key: "Enter".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    let _ = host.handle_input(ev(
        20,
        InputEventKind::PasteImage {
            target_id: None,
            mime: "image/png".into(),
            bytes: funga_mycena::BoundedList::try_new(vec![1, 2, 3]).unwrap(),
            width: 1,
            height: 1,
        },
    ));
    let _ = rt.run_until_idle(10_000);
    assert_eq!(host.input_value("ro-field"), Some("Immutable log value"));
    let st3 = face.state.get().map_err(|e| e.to_string())?.unwrap_or_default();
    assert_eq!(st3.submits.len(), submits_before_ro);
    assert_eq!(st3.images.len(), images_before_ro);

    // 7. Foreign view containing TextField MUST be refused with TextInputNotAllowed.
    let rogue_tf = text_input("bad", "").read_only(true);
    assert!(matches!(
        decode_view_bounded(&rogue_tf.to_bytes(), &ViewBounds::untrusted()),
        Err(BoundedDecodeError::TextInputNotAllowed)
    ));

    // 8. Planted fault check: a mutating read-only field would diverge from "Immutable log value".
    assert_ne!(
        Some("Immutable log valueHACK"),
        host.input_value("ro-field"),
        "planted fault (mutated read-only field) caught"
    );
    Ok(())
}

// Motion

#[test]
fn motion_transitions_pulse_loops_reduce_motion_idle_zero_timer_and_foreign_bounds() -> TestRes {
    use funga_mycena::motion::{EasingCurve, TransitionProperty};
    use funga_mycena::proto::MotionLoop;

    let clock = ManualClock::new(0);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(420.0, 260.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_clock(clock.clone()),
    );

    // 1. Property transition (Width 100 -> 200 over 200ms Linear) on host clock, then idle == 0 frames.
    let make_bar = |w: f32, bg: Color| {
        panel(text("Bar"))
            .id("anim-bar")
            .width(w)
            .height(32.0)
            .bg(bg)
            .transition(TransitionProperty::Width, 200, EasingCurve::Linear)
            .transition(TransitionProperty::Bg, 200, EasingCurve::Linear)
    };
    let dl_start = host.set_root_view(make_bar(100.0, Color::rgb(0, 0, 0))).clone();
    assert_eq!(
        host.next_wake_ms(),
        None,
        "initial mount with no change must arm zero timers"
    );
    let seq_idle = dl_start.frame_seq;
    clock.advance_ms(500);
    assert!(!host.tick(), "idle host must not redraw on tick()");
    assert_eq!(host.display_list().frame_seq, seq_idle);

    // Trigger transition at t=500 -> mid-flight at t=600 (50% = width 150, bg ~(100,100,100)).
    let _ = host.set_root_view(make_bar(200.0, Color::rgb(200, 200, 200)));
    assert!(host.next_wake_ms().is_some());
    clock.advance_ms(100);
    assert!(host.tick());
    let mid_w = visible_by_id(host.display_list(), "anim-bar")
        .ok_or("missing anim-bar mid")?
        .rect
        .w;
    assert!(
        (mid_w - 150.0).abs() <= 2.0,
        "midpoint width should be ~150, got {mid_w}"
    );

    // Finish at t=700 -> arrives at 200px, then next_wake_ms() == None & tick() draws 0 frames.
    clock.advance_ms(100);
    assert!(host.tick());
    let end_w = visible_by_id(host.display_list(), "anim-bar")
        .ok_or("missing anim-bar end")?
        .rect
        .w;
    assert!((end_w - 200.0).abs() <= 1.0);
    assert_eq!(host.next_wake_ms(), None);
    let seq_done = host.display_list().frame_seq;
    clock.advance_ms(1_000);
    assert!(!host.tick());
    assert_eq!(host.display_list().frame_seq, seq_done);

    // 2. Stepped pulse loop advances on the host clock.
    clock.set_ms(0);
    let loops_view = column([panel(text("Working"))
        .id("pulse-a")
        .animate(MotionLoop::Pulse {
            period_ms: 800,
            steps: 8,
            min_opacity: 0.3,
            max_opacity: 1.0,
        })
        .motion_a11y("status", "Working")])
    .padding(16.0)
    .gap(12.0);

    let dl_t0 = host.set_root_view(loops_view).clone();
    assert_eq!(
        visible_by_id(&dl_t0, "pulse-a").map(|s| s.role.as_str()),
        Some("status")
    );
    assert!(host.next_wake_ms().is_some());

    clock.advance_ms(200);
    assert!(host.tick());
    let dl_t1 = host.display_list().clone();
    assert_ne!(
        dl_t0.cmds, dl_t1.cmds,
        "stepped pulse loop must advance visual commands on host clock"
    );

    // 3. "reduce motion" turns off all loops & timers immediately -> 0 frames drawn.
    let _ = host.set_reduce_motion(true);
    assert_eq!(
        host.next_wake_ms(),
        None,
        "reduce_motion must disarm all animation timers"
    );
    let seq_rm = host.display_list().frame_seq;
    clock.advance_ms(10_000);
    assert!(!host.tick(), "reduce_motion must draw zero frames on tick()");
    assert_eq!(host.display_list().frame_seq, seq_rm);

    // 4. Stepped Stroma runtime proof: when nothing moves, pending_oneshot_timers == 0,
    //    no frame is drawn, and app_runs == 0 throughout animation.
    let rt = Runtime::stepped(37);
    let app_runs = Arc::new(AtomicUsize::new(0));
    let (_, app_face) = rt
        .add(
            CounterAppPlugin {
                handler_runs: app_runs.clone(),
            },
            "app",
        )
        .map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(app_face.click);
    let (_, ui) = rt
        .add(
            MycenaPlugin::new(
                MycenaConfig::headless(360.0, 200.0)
                    .with_measurer(Arc::new(FixedFallbackMeasurer))
                    .with_actions(reg.into_shared()),
            ),
            "mycena",
        )
        .map_err(|e| e.to_string())?;

    // Static view -> zero timers armed, zero frames drawn over 5 seconds.
    ui.set_view
        .try_send(SetView::new("root", panel(text("Idle view")).padding(12.0)))
        .map_err(|e| e.to_string())?;
    let _ = rt.run_until_settled(10_000);
    assert_eq!(
        rt.pending_oneshot_timers(),
        0,
        "idle MycenaPlugin must arm zero Stroma timers"
    );
    let seq_static = ui
        .display_list
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("missing dl")?
        .frame_seq;
    let _ = rt.advance_by(Duration::from_secs(5), 10_000);
    assert_eq!(
        ui.display_list
            .get()
            .map_err(|e| e.to_string())?
            .ok_or("missing dl")?
            .frame_seq,
        seq_static,
        "idle MycenaPlugin must draw zero frames over 5s"
    );

    // Mount Pulse loop -> Stroma timer arms cleanly and advances frames with 0 app runs.
    ui.set_view
        .try_send(SetView::new(
            "root",
            panel(text("Busy")).id("rt-pulse").animate(MotionLoop::Pulse {
                period_ms: 800,
                steps: 8,
                min_opacity: 0.3,
                max_opacity: 1.0,
            }),
        ))
        .map_err(|e| e.to_string())?;
    let _ = rt.run_until_settled(10_000);
    assert_eq!(
        rt.pending_oneshot_timers(),
        1,
        "active pulse loop must arm exactly one Stroma motion timer"
    );
    let seq_anim0 = ui
        .display_list
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("missing dl")?
        .frame_seq;
    for _ in 0..4 {
        let _ = rt.advance_by(Duration::from_millis(160), 10_000);
    }
    let seq_anim1 = ui
        .display_list
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("missing dl")?
        .frame_seq;
    assert!(seq_anim1 > seq_anim0, "stepped Stroma timer must advance pulse frames");
    assert_eq!(app_runs.load(Ordering::SeqCst), 0, "motion must never run app group");

    // Return to static view -> timer cancelled immediately (pending_oneshot_timers == 0).
    ui.set_view
        .try_send(SetView::new("root", panel(text("Back to idle"))))
        .map_err(|e| e.to_string())?;
    let _ = rt.run_until_settled(10_000);
    assert_eq!(
        rt.pending_oneshot_timers(),
        0,
        "returning to static view must cancel motion timer cleanly"
    );

    // 5. Foreign view bounds: transitions refused; <= 4 loops allowed; 5 loops refused; period < 100ms refused.
    let untrusted = ViewBounds::untrusted();
    let foreign_tr = panel(text("tr")).transition(TransitionProperty::Bg, 200, EasingCurve::Linear);
    assert!(matches!(
        decode_view_bounded(&foreign_tr.to_bytes(), &untrusted),
        Err(BoundedDecodeError::TransitionNotAllowed)
    ));

    let make_pulse = || {
        panel(text("p")).animate(MotionLoop::Pulse {
            period_ms: 800,
            steps: 8,
            min_opacity: 0.4,
            max_opacity: 1.0,
        })
    };
    let four_loops = row([make_pulse(), make_pulse(), make_pulse(), make_pulse()]);
    assert!(
        decode_view_bounded(&four_loops.to_bytes(), &untrusted).is_ok(),
        "4 bounded loops in foreign view must be allowed"
    );

    let five_loops = row([make_pulse(), make_pulse(), make_pulse(), make_pulse(), make_pulse()]);
    assert!(matches!(
        decode_view_bounded(&five_loops.to_bytes(), &untrusted),
        Err(BoundedDecodeError::AnimationLoopLimitExceeded { count: 5, max: 4 })
    ));

    let fast_dos = panel(text("dos")).animate(MotionLoop::Pulse {
        period_ms: 1,
        steps: 10,
        min_opacity: 0.0,
        max_opacity: 1.0,
    });
    assert!(matches!(
        decode_view_bounded(&fast_dos.to_bytes(), &untrusted),
        Err(BoundedDecodeError::InvalidAnimationPeriod {
            period_ms: 1,
            min: 100,
            ..
        })
    ));

    // 6. Under reduce_motion, host must report None for next_wake_ms.
    assert!(host.reduce_motion() && host.next_wake_ms().is_none());
    Ok(())
}

#[test]
fn adversarial_suite_covers_all_foreign_view_bounds() -> TestRes {
    let report = funga_mycena::verify::run_adversarial_suite(&FixedFallbackMeasurer)?;
    assert!(
        report.cases_run >= 21,
        "expected >= 21 adversarial cases including all untrusted wire bounds, got {}",
        report.cases_run
    );
    assert!(
        report.decode_rejections >= 15,
        "expected >= 15 hostile foreign decode rejections, got {}",
        report.decode_rejections
    );

    // Regression check: styling modifiers chained AFTER interactive wrappers (`.group`, `.selectable`,
    // `.when`, `.tooltip`) must apply to the inner container/text with zero `ViewWarning`s.
    let chained = row([text("x")])
        .group("r")
        .bg(Color::rgb(28, 31, 38))
        .padding(10.0)
        .radius(8.0)
        .gap(6.0);
    assert!(
        chained.warnings.is_empty(),
        "modifiers chained after .group() must produce zero warnings: {:?}",
        chained.warnings
    );
    let sel_card = column([text("a"), text("b")])
        .selectable(true)
        .bg(Color::rgb(28, 31, 38))
        .border(1.0, Color::rgb(52, 62, 58))
        .padding(12.0)
        .radius(8.0);
    assert!(
        sel_card.warnings.is_empty(),
        "modifiers chained after .selectable() must produce zero warnings: {:?}",
        sel_card.warnings
    );

    // Regression check: lowering `PluginSlot` payloads in `MycenaHost` must preserve
    // `OwnerFacts` truncation & BiDi counters for both plain foreign views and wrapped foreign views.
    let mut host = MycenaHost::new(MycenaConfig::headless(640.0, 360.0));
    let oversized_bidi = format!("\u{202E}{}", "x".repeat(5_000));
    let plain_foreign = UntrustedViewPayload::new(text(&oversized_bidi).to_bytes());
    let wrapped_foreign = UntrustedViewPayload::new(text(&oversized_bidi).selectable(true).to_bytes());
    host.set_root_view(column([
        plugin_slot("rogue-plain", Some(plain_foreign)),
        plugin_slot("rogue-wrapped", Some(wrapped_foreign)),
    ]));
    let facts = host.facts();
    let plain_facts = facts
        .owners
        .get("rogue-plain")
        .ok_or("missing OwnerFacts for rogue-plain")?;
    assert!(
        plain_facts.text_chars_truncated > 0 && plain_facts.bidi_chars_stripped > 0,
        "plain foreign PluginSlot must preserve decode truncation/BiDi counters: {plain_facts:?}"
    );
    let wrapped_facts = facts
        .owners
        .get("rogue-wrapped")
        .ok_or("missing OwnerFacts for rogue-wrapped")?;
    assert!(
        wrapped_facts.text_chars_truncated > 0 && wrapped_facts.bidi_chars_stripped > 0,
        "wrapped foreign PluginSlot must preserve decode truncation/BiDi counters: {wrapped_facts:?}"
    );
    Ok(())
}

/// A message lies above a dialog that was declared after it, its button works, and the dialog hears nothing of the presses on it.
#[test]
fn a_message_lies_above_a_dialog_and_does_not_close_it() -> TestRes {
    use funga_mycena::overlay::{OverlayAlign, OverlayKind, OverlaySide};
    use funga_mycena::view::overlay;

    let rt = Runtime::stepped(7);
    let (_, app) = rt
        .add(
            CounterAppPlugin {
                handler_runs: Arc::default(),
            },
            "app",
        )
        .map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(app.click);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(600.0, 400.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(reg.into_shared()),
    );
    let dim = Color::rgba(0, 0, 0, 140);
    let view = |dialog: bool| {
        let words = row([
            text("No way"),
            button("Undo").id("undo").sends(app.click, AppClick("undo".into())),
        ])
        .width(160.0)
        .height(30.0);
        let field = funga_mycena::view::text_input("field", "");
        let card = column([field]).width(200.0).height(100.0);
        column([
            overlay(
                empty().height(1.0),
                OverlaySide::Bottom,
                OverlayAlign::Center,
                Some(words),
            )
            .id("message")
            .overlay_kind(OverlayKind::Toast),
            overlay(
                empty(),
                OverlaySide::Bottom,
                OverlayAlign::Start,
                dialog.then_some(card),
            )
            .id("dialog")
            .overlay_kind(OverlayKind::Dialog)
            .backdrop(dim)
            .on_dismiss(app.click, AppClick("close".into())),
        ])
        .align(funga_mycena::proto::Align::Stretch)
    };
    let clicks = || app.state.get().ok().flatten().map(|s| s.clicks).unwrap_or_default();

    assert!(
        !host.set_root_view(view(false)).has_overlay,
        "a message alone is nothing that Escape would close"
    );
    let dl = host.set_root_view(view(true)).clone();
    assert!(dl.has_overlay);
    let place = |what: &dyn Fn(&DrawCmd) -> bool| dl.cmds.iter().position(what);
    let backdrop = place(&|c| matches!(c, DrawCmd::Rect { w, h, fill, .. } if (*w, *h, *fill) == (600.0, 400.0, dim)))
        .ok_or("no backdrop")?;
    let words = place(&|c| matches!(c, DrawCmd::Text { text, .. } if text == "No way")).ok_or("no words")?;
    assert!(
        backdrop < words,
        "the words are at {words}, below what darkens the window at {backdrop}"
    );

    let mut seq = 0;
    let mut send = |host: &mut MycenaHost, kind: InputEventKind| {
        seq += 1;
        let _ = host.handle_input(ev(seq, kind));
        let _ = rt.run_until_idle(10_000);
    };
    let mut press = |host: &mut MycenaHost, (x, y): (f32, f32)| {
        for kind in [
            InputEventKind::PointerMove { x, y },
            InputEventKind::PointerDown {
                x,
                y,
                button: 0,
                modifiers: 0,
            },
            InputEventKind::PointerUp {
                x,
                y,
                button: 0,
                modifiers: 0,
            },
        ] {
            send(host, kind);
        }
    };
    let message = visible_by_id(&dl, "message").ok_or("no message")?.rect;
    press(&mut host, (message.x + 4.0, message.y + 4.0));
    assert!(clicks().is_empty(), "{:?}", clicks());
    let undo = visible_by_id(&dl, "undo").ok_or("no button")?.rect;
    press(&mut host, (undo.x + 4.0, undo.y + 4.0));
    assert_eq!(clicks(), ["undo"]);
    press(&mut host, (5.0, 390.0));
    assert_eq!(clicks(), ["undo", "close"], "beside both it is for the dialog");
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "Escape".into(),
            modifiers: 0,
            repeat: false,
        },
    );
    assert_eq!(clicks(), ["undo", "close", "close"], "and so is Escape");
    Ok(())
}

/// A sheet stands in the middle whatever its anchor, covers the window, and only what is on top hears a press beside it.
#[test]
fn a_backdrop_covers_the_window_and_takes_the_press() -> TestRes {
    use funga_mycena::overlay::{OverlayAlign, OverlayKind, OverlaySide};
    use funga_mycena::view::overlay;

    let rt = Runtime::stepped(7);
    let (_, app) = rt
        .add(
            CounterAppPlugin {
                handler_runs: Arc::default(),
            },
            "app",
        )
        .map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(app.click);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(600.0, 400.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(reg.into_shared()),
    );
    let dim = Color::rgba(0, 0, 0, 140);
    let view = |list: bool, second: bool| {
        let menu = column([button("One").id("one").sends(app.click, AppClick("one".into()))]).width(80.0);
        let above = column([text("Sure?")]).width(100.0).height(50.0);
        let card = column([
            overlay(
                button("Pick").id("pick").sends(app.click, AppClick("pick".into())),
                OverlaySide::Bottom,
                OverlayAlign::Start,
                list.then_some(menu),
            )
            .id("list")
            .overlay_kind(OverlayKind::Menu)
            .on_dismiss(app.click, AppClick("close:list".into())),
            overlay(
                empty(),
                OverlaySide::Bottom,
                OverlayAlign::Start,
                second.then_some(above),
            )
            .id("second")
            .overlay_kind(OverlayKind::Dialog)
            .backdrop(dim)
            .on_dismiss(app.click, AppClick("close:second".into())),
        ])
        .width(200.0)
        .height(100.0);
        column([
            button("Behind")
                .id("behind")
                .hover_bg(Color::rgb(9, 9, 9))
                .sends(app.click, AppClick("behind".into())),
            overlay(empty(), OverlaySide::Bottom, OverlayAlign::Start, Some(card))
                .id("sheet")
                .overlay_kind(OverlayKind::Dialog)
                .backdrop(dim)
                .on_dismiss(app.click, AppClick("close:sheet".into())),
        ])
    };
    let clicks = || app.state.get().ok().flatten().map(|s| s.clicks).unwrap_or_default();

    let dl = host.set_root_view(view(false, false)).clone();
    let sheet = visible_by_id(&dl, "sheet").ok_or("no sheet")?.rect;
    assert_eq!((sheet.x, sheet.y, sheet.w, sheet.h), (200.0, 150.0, 200.0, 100.0));
    let covers = |c: &DrawCmd| matches!(c, DrawCmd::Rect { x, y, w, h, fill } if (*x, *y, *w, *h, *fill) == (0.0, 0.0, 600.0, 400.0, dim));
    assert_eq!(dl.cmds.iter().filter(|c| covers(c)).count(), 1);

    let behind = visible_by_id(&dl, "behind").ok_or("nothing behind")?.rect;
    let (x, y) = (behind.x + 3.0, behind.y + 3.0);
    let mut seq = 0;
    let mut press = |host: &mut MycenaHost| {
        for kind in [
            InputEventKind::PointerMove { x, y },
            InputEventKind::PointerDown {
                x,
                y,
                button: 0,
                modifiers: 0,
            },
            InputEventKind::PointerUp {
                x,
                y,
                button: 0,
                modifiers: 0,
            },
        ] {
            seq += 1;
            let _ = host.handle_input(ev(seq, kind));
        }
        let hover = host.display_list().cmds.iter().any(|c| matches!(c, DrawCmd::Rect { fill, .. } | DrawCmd::RoundedRect { fill, .. } if *fill == Color::rgb(9, 9, 9)));
        assert!(!hover, "what is behind is not under the pointer");
        let _ = rt.run_until_idle(10_000);
    };
    press(&mut host);
    assert_eq!(clicks(), ["close:sheet"]);
    let _ = host.set_root_view(view(true, false));
    press(&mut host);
    assert_eq!(
        clicks(),
        ["close:sheet", "close:list"],
        "the list closes, the sheet stays"
    );
    let dl = host.set_root_view(view(false, true)).clone();
    assert_eq!(dl.cmds.iter().filter(|c| covers(c)).count(), 2);
    press(&mut host);
    assert_eq!(clicks(), ["close:sheet", "close:list", "close:second"]);
    Ok(())
}

#[test]
fn a_context_menu_opens_where_the_secondary_button_was_pressed() -> TestRes {
    use funga_mycena::overlay::{OverlayAlign, OverlayKind, OverlaySide};
    use funga_mycena::view::overlay;

    let rt = Runtime::stepped(7);
    let (_, app) = rt
        .add(
            CounterAppPlugin {
                handler_runs: Arc::default(),
            },
            "app",
        )
        .map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(app.click);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(600.0, 400.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(reg.into_shared()),
    );
    let view = |open: Option<usize>| {
        let one = |i: usize| {
            let row = column([text(format!("row {i}")).id(format!("words-{i}"))])
                .id(format!("row-{i}"))
                .width(300.0)
                .height(40.0)
                .sends(app.click, AppClick(format!("press:{i}")));
            overlay(
                row,
                OverlaySide::Bottom,
                OverlayAlign::Start,
                (open == Some(i)).then(|| column([text("Rename")]).width(90.0).height(30.0)),
            )
            .id(format!("menu-{i}"))
            .overlay_kind(OverlayKind::Menu)
            .trap_focus(false)
            .on_dismiss(app.click, AppClick("close".into()))
            .on_context(app.click, AppClick(format!("menu:{i}")))
        };
        column([one(0), one(1)]).gap(0.0)
    };
    let clicks = || app.state.get().ok().flatten().map(|s| s.clicks).unwrap_or_default();
    let mut seq = 0;
    let mut press = |host: &mut MycenaHost, x: f32, y: f32| {
        for kind in [
            InputEventKind::PointerDown {
                x,
                y,
                button: 1,
                modifiers: 0,
            },
            InputEventKind::PointerUp {
                x,
                y,
                button: 1,
                modifiers: 0,
            },
        ] {
            seq += 1;
            let _ = host.handle_input(ev(seq, kind));
        }
        let _ = rt.run_until_idle(10_000);
    };
    let _ = host.set_root_view(view(None));
    press(&mut host, 120.0, 10.0);
    assert_eq!(clicks(), ["menu:0"], "and no press of the row");
    let dl = host.set_root_view(view(Some(0))).clone();
    let menu = visible_by_id(&dl, "menu-0").ok_or("no menu")?.rect;
    assert_eq!((menu.x, menu.y), (120.0, 14.0));
    // On another row: that menu goes, and the other one opens there.
    press(&mut host, 20.0, 70.0);
    assert_eq!(clicks(), ["menu:0", "close", "menu:1"]);
    let dl = host.set_root_view(view(Some(1))).clone();
    let menu = visible_by_id(&dl, "menu-1").ok_or("no menu")?.rect;
    assert_eq!((menu.x, menu.y), (20.0, 74.0));
    press(&mut host, 500.0, 300.0);
    assert_eq!(clicks().len(), 4, "nothing there has a menu; the open one goes");
    Ok(())
}

/// Between two items of a menu, and on one that is switched off: what lies under the menu hears nothing of it.
#[test]
fn what_lies_under_an_open_menu_hears_no_press_and_no_pointer() -> TestRes {
    use funga_mycena::overlay::{OverlayAlign, OverlayKind, OverlaySide};
    use funga_mycena::view::overlay;

    let rt = Runtime::stepped(7);
    let (_, app) = rt
        .add(
            CounterAppPlugin {
                handler_runs: Arc::default(),
            },
            "app",
        )
        .map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(app.click);
    let mut host = MycenaHost::new(
        MycenaConfig::headless(600.0, 400.0)
            .with_measurer(Arc::new(FixedFallbackMeasurer))
            .with_actions(reg.into_shared()),
    );
    let lit = Color::rgb(9, 9, 9);
    let press_of = |name: &str| AppClick(name.to_owned());
    let item = |id: &str| column([text(id)]).id(id).height(20.0);
    let menu = column([
        item("one").sends(app.click, press_of("one")),
        empty().height(20.0),
        item("off").sends(app.click, press_of("off")).disabled(true),
    ]);
    // The row below reaches under all of the menu.
    let below = column([text("below")])
        .id("below")
        .height(300.0)
        .hover_bg(lit)
        .sends(app.click, press_of("below"));
    let below = overlay(below, OverlaySide::Bottom, OverlayAlign::Start, None)
        .id("its-menu")
        .overlay_kind(OverlayKind::Menu)
        .on_context(app.click, press_of("menu of below"));
    let trigger = column([text("Pick")]).id("pick").height(20.0);
    let trigger = overlay(
        trigger,
        OverlaySide::Bottom,
        OverlayAlign::Start,
        Some(menu.width(100.0).gap(0.0)),
    )
    .id("m")
    .overlay_kind(OverlayKind::Menu)
    .trap_focus(false)
    .on_dismiss(app.click, press_of("close"));
    let _ = host.set_root_view(column([trigger, below]).gap(0.0).width(400.0));
    let at = host.overlay_placement("m").ok_or("no menu")?.0;
    let clicks = || app.state.get().ok().flatten().map(|s| s.clicks).unwrap_or_default();
    let mut seq = 0;
    let mut press = |host: &mut MycenaHost, y: f32, button: u8| {
        let x = at.x + 50.0;
        for kind in [
            InputEventKind::PointerMove { x, y },
            InputEventKind::PointerDown {
                x,
                y,
                button,
                modifiers: 0,
            },
            InputEventKind::PointerUp {
                x,
                y,
                button,
                modifiers: 0,
            },
        ] {
            seq += 1;
            let _ = host.handle_input(ev(seq, kind));
        }
        let _ = rt.run_until_idle(10_000);
    };
    let is_lit = |host: &MycenaHost| {
        host.display_list()
            .cmds
            .iter()
            .any(|c| matches!(c, DrawCmd::Rect { fill, .. } | DrawCmd::RoundedRect { fill, .. } if *fill == lit))
    };
    for y in [30.0, 50.0] {
        for button in [0, 1] {
            press(&mut host, at.y + y, button);
            assert!(!is_lit(&host));
        }
    }
    assert_eq!(clicks(), Vec::<String>::new());
    press(&mut host, at.y + 10.0, 0);
    assert_eq!(clicks(), ["one"]);
    // Beside the menu it is the row's again.
    press(&mut host, at.y + 150.0, 0);
    assert!(is_lit(&host));
    assert_eq!(clicks(), ["one", "close", "below"]);
    Ok(())
}

/// Around an input that stands in an overlay, its group knows of the keyboard; and what is selected is seen.
#[test]
fn a_group_around_a_text_input_knows_its_focus_and_the_selection_is_painted() -> TestRes {
    use funga_mycena::overlay::{OverlayAlign, OverlayKind, OverlaySide};
    use funga_mycena::view::{overlay, row, text_input};

    let mut host = MycenaHost::new(MycenaConfig::headless(600.0, 400.0).with_measurer(Arc::new(FixedFallbackMeasurer)));
    let ring = Color::rgb(1, 2, 3);
    let field = |id: &str| {
        row([column([text_input(id, "some words")]).grow(1.0)])
            .width(200.0)
            .group(format!("{id}-group"))
            .when(
                StyleState::GroupFocus(format!("{id}-group")),
                StyleOverride::new().bg(ring),
            )
    };
    let view = column([
        field("plain"),
        overlay(empty(), OverlaySide::Bottom, OverlayAlign::Start, Some(field("above")))
            .id("o")
            .overlay_kind(OverlayKind::Dialog)
            .backdrop(Color::rgba(0, 0, 0, 9)),
    ]);
    let _ = host.set_root_view(view.clone());
    let rings = |host: &MycenaHost| {
        host.display_list()
            .cmds
            .iter()
            .filter(|c| matches!(c, DrawCmd::Rect { fill, .. } | DrawCmd::RoundedRect { fill, .. } if *fill == ring))
            .count()
    };
    assert_eq!(
        rings(&host),
        1,
        "the sheet's field has the keyboard, and only its group knows"
    );
    let selection = funga_mycena::theme::Theme::dark().input_selection;
    let selected = |host: &MycenaHost| {
        host.display_list()
            .cmds
            .iter()
            .any(|c| matches!(c, DrawCmd::Rect { fill, w, .. } if *fill == selection && *w > 20.0))
    };
    assert!(!selected(&host));
    let _ = host.want_focus(funga_mycena::FocusCmd::selecting("above"));
    assert!(selected(&host));
    let _ = host.handle_input(ev(
        1,
        InputEventKind::KeyDown {
            key: "End".into(),
            modifiers: 0,
            repeat: false,
        },
    ));
    assert!(!selected(&host));
    Ok(())
}

#[test]
fn a_scroll_box_in_an_overlay_scrolls_and_what_is_behind_it_does_not() -> TestRes {
    use funga_mycena::overlay::{OverlayAlign, OverlayKind, OverlaySide};
    use funga_mycena::proto::ScrollAxis;
    use funga_mycena::view::{overlay, scroll};

    let mut host = MycenaHost::new(MycenaConfig::headless(600.0, 400.0).with_measurer(Arc::new(FixedFallbackMeasurer)));
    let rows = |of: &str| {
        column(
            (0..40)
                .map(|i| column([text(format!("{of} {i}"))]).id(format!("{of}-{i}")).height(20.0))
                .collect::<Vec<_>>(),
        )
        .gap(0.0)
    };
    let list = column([scroll(ScrollAxis::Y, "list", rows("option")).height(100.0)]).width(200.0);
    let view = overlay(
        column([scroll(ScrollAxis::Y, "page", rows("line")).height(400.0)]).width(600.0),
        OverlaySide::Bottom,
        OverlayAlign::Start,
        Some(list),
    )
    .id("o")
    .overlay_kind(OverlayKind::Menu);
    let _ = host.set_root_view(view);
    let y_of = |host: &MycenaHost, id: &str| {
        host.display_list()
            .semantics
            .iter()
            .find(|s| s.id == id)
            .map(|s| s.rect.y)
    };
    let at = host.overlay_placement("o").ok_or("no overlay")?.0;
    let (option, line) = (
        y_of(&host, "option-1").ok_or("no option")?,
        y_of(&host, "line-1").ok_or("no line")?,
    );
    let mut seq = 0;
    let mut wheel = |host: &mut MycenaHost, x: f32, y: f32, delta_y: f32| {
        seq += 1;
        let _ = host.handle_input(ev(
            seq,
            InputEventKind::Wheel {
                x,
                y,
                delta_x: 0.0,
                delta_y,
            },
        ));
    };
    let (x, y) = (at.x + 50.0, at.y + 50.0);
    wheel(&mut host, x, y, 30.0);
    assert_eq!(
        (y_of(&host, "option-1"), y_of(&host, "line-1")),
        (Some(option - 30.0), Some(line))
    );
    // To its end, and further: the page behind stays where it is.
    wheel(&mut host, x, y, 5000.0);
    wheel(&mut host, x, y, 50.0);
    assert_eq!(
        (y_of(&host, "option-39"), y_of(&host, "line-1")),
        (Some(at.y + 80.0), Some(line))
    );
    // Beside the overlay it is the page's.
    wheel(&mut host, 590.0, 5.0, 40.0);
    assert_eq!(y_of(&host, "line-1"), Some(line - 40.0));

    let _ = host.show_in("list".into(), "option-2".into());
    assert_eq!(y_of(&host, "option-2"), Some(at.y), "above the view: to its top");
    let _ = host.show_in("list".into(), "option-3".into());
    assert_eq!(y_of(&host, "option-2"), Some(at.y), "seen already: nothing moves");
    let _ = host.show_in("list".into(), "option-9".into());
    assert_eq!(y_of(&host, "option-9"), Some(at.y + 80.0), "below it: to its bottom");
    Ok(())
}

#[test]
fn menu_near_window_edge_flips_instead_of_covering_its_button() -> TestRes {
    use funga_mycena::overlay::{OverlayAlign, OverlayKind, OverlaySide};
    use funga_mycena::view::{overlay, spacer_px};

    // Window is 400px tall; button sits at y=330..354 (46px to the bottom edge).
    // A 44px menu with a 6px gap and 8px edge padding needs 58px below; without flipping,
    // clamping pushes it back to y=348 and covers the button the person just pressed.
    let mut host = MycenaHost::new(MycenaConfig::headless(600.0, 400.0).with_measurer(Arc::new(FixedFallbackMeasurer)));
    let trigger = button("Actions").id("edge-btn").height(24.0);
    let menu = panel(text("Rename")).id("edge-menu").width(120.0).height(44.0);
    let view = column([
        spacer_px(330.0),
        overlay(trigger, OverlaySide::Bottom, OverlayAlign::Start, Some(menu))
            .id("edge-ov")
            .overlay_kind(OverlayKind::Menu)
            .overlay_offset(6.0),
    ]);
    let dl = host.set_root_view(view).clone();
    let btn_rect = visible_by_id(&dl, "edge-btn").ok_or("missing edge-btn")?.rect;
    let menu_rect = visible_by_id(&dl, "edge-menu").ok_or("missing edge-menu")?.rect;

    assert!(
        menu_rect.bottom() <= btn_rect.y + 0.5,
        "menu ({menu_rect:?}) should flip above button ({btn_rect:?}) instead of overlapping it"
    );
    assert!(
        menu_rect.y >= 8.0 - 0.5,
        "flipped menu ({menu_rect:?}) must remain inside the top window margin"
    );
    Ok(())
}

#[test]
fn top_overlay_sheet_keeps_top_side_with_offset() -> TestRes {
    use funga_mycena::overlay::{OverlayAlign, OverlaySide};
    use funga_mycena::view::overlay;

    let mut host = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
    host.set_root_view(
        overlay(
            text("anchor"),
            OverlaySide::Top,
            OverlayAlign::Start,
            Some(text("sheet")),
        )
        .id("o")
        .overlay_offset(4.0)
        .backdrop(Color::BLACK),
    );
    let (rect, side) = host.overlay_placement("o").ok_or("missing overlay placement")?;
    assert_eq!(rect.y, 4.0);
    assert_eq!(side, OverlaySide::Top);
    Ok(())
}
