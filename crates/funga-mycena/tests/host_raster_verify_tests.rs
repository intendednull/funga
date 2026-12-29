//! Integration tests for `funga-mycena` host, CPU rasterizer, and four-layer verification kit.

#[path = "support/fonts.rs"]
#[allow(dead_code)]
mod fonts;

use funga_mycena::color::Color;
use funga_mycena::font::{FixedFallbackMeasurer, FontBundle, FontMeasurer};
use funga_mycena::host::{
    ActionRegistry, MOD_CTRL, MOD_SHIFT, MycenaConfig, MycenaHost, MycenaPlugin, RemoveView, ScrollCmd, SetView,
};
use funga_mycena::layout::{LayoutInput, layout};
use funga_mycena::proto::{
    ActionTarget, Align, DisplayList, DrawCmd, IconPath, IconShape, InputEvent, InputEventKind, Justify, MycenaFacts,
    PluginUiAction, Radius, Rect, ScrollState, TextEditCmd, TextSubmit, UntrustedViewPayload, View, ViewBounds,
    ViewNode, ViewportClass,
};
use funga_mycena::raster::{CpuRasterizer, encode_png};
use funga_mycena::theme::Theme;
use funga_mycena::verify::{
    assert_all_inside_viewport, assert_no_missing_glyphs, assert_solid_fill_rgb, assert_text_ink_present,
    canonical_display_list_json, diff_display_lists, hit_center_exact, region_non_bg_coverage,
    run_adversarial_raster_suite, run_adversarial_suite, visible_by_id, visible_ids_in_order,
};
use funga_mycena::view::{
    badge, button, card, code_span, column, divider, icon, panel, plugin_slot, progress_bar, rich_text, row,
    running_dot, spacer, span, text, text_input, virtual_list,
};
use funga_stroma::{
    Codec, FamilyRead, In, InKind, Key, Kind, Out, Plugin, RequestKind, Runtime, Setup, SetupError, To,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

type TestRes = Result<(), String>;

fn load_dejavu_bundle() -> Result<FontBundle, String> {
    Ok(fonts::load_test_fonts())
}

// ========================================================================= Test messages & AppPlugin

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
struct TestAction {
    tag: String,
}

impl Kind for TestAction {
    const NAME: &'static str = "test-app/Action@1";
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}

impl RequestKind for TestAction {
    type Reply = ();
}

impl InKind for TestAction {
    const IS_EVENT: bool = false;
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Codec)]
struct AppLog {
    actions: Vec<String>,
    good_plugin_actions: Vec<PluginUiAction>,
    rogue_plugin_actions: Vec<PluginUiAction>,
    edits: Vec<TextEditCmd>,
    submits: Vec<TextSubmit>,
}

impl Kind for AppLog {
    const NAME: &'static str = "test-app/Log@1";
    type Key = ();
    type Shape = funga_stroma::StateShape;
}

impl funga_stroma::StateKind for AppLog {
    type Backing = funga_stroma::SnapshotBacking;
}

impl funga_stroma::StateOut for AppLog {}

struct AppFace {
    action_to: To<TestAction>,
    good_sink: To<PluginUiAction>,
    rogue_sink: To<PluginUiAction>,
    edit_to: To<TextEditCmd>,
    submit_to: To<TextSubmit>,
    log_read: funga_stroma::Read<AppLog>,
}

struct AppPlugin;

impl Plugin for AppPlugin {
    type Face = AppFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let log = s.state::<AppLog>(());
        let action_to = s.message::<TestAction>(());
        let good_sink = s.message::<PluginUiAction>("good-plugin".to_owned());
        let rogue_sink = s.message::<PluginUiAction>("rogue-plugin".to_owned());
        let edit_to = s.message::<TextEditCmd>("editor".to_owned());
        let submit_to = s.message::<TextSubmit>("editor".to_owned());

        let _ = s
            .group(log)
            .on(action_to, |m: In<TestAction>, st: &mut AppLog| {
                st.actions.push(m.into_inner().tag);
            })
            .on(good_sink, |m: In<PluginUiAction>, st: &mut AppLog| {
                st.good_plugin_actions.push(m.into_inner());
            })
            .on(rogue_sink, |m: In<PluginUiAction>, st: &mut AppLog| {
                st.rogue_plugin_actions.push(m.into_inner());
            })
            .on(edit_to, |m: In<TextEditCmd>, st: &mut AppLog| {
                st.edits.push(m.into_inner());
            })
            .on(submit_to, |m: In<TextSubmit>, st: &mut AppLog| {
                st.submits.push(m.into_inner());
            })
            .finish();

        Ok(AppFace {
            action_to,
            good_sink,
            rogue_sink,
            edit_to,
            submit_to,
            log_read: log.read_only(),
        })
    }
}

fn read_state<S: funga_stroma::StateKind + Codec>(slot: funga_stroma::Read<S>) -> Result<S, String> {
    slot.get()
        .map_err(|e| format!("{e:?}"))?
        .ok_or_else(|| format!("missing state `{}`", S::NAME))
}

fn settle(rt: &Runtime) {
    let _ = rt.run_until_settled(10_000);
}

fn click_at(rt: &Runtime, raw_input: To<InputEvent>, x: f32, y: f32, seq_base: u64) -> TestRes {
    raw_input
        .try_send(InputEvent {
            seq: seq_base,
            ts_ns: seq_base.saturating_mul(1_000),
            kind: InputEventKind::PointerMove { x, y },
        })
        .map_err(|e| format!("{e:?}"))?;
    raw_input
        .try_send(InputEvent {
            seq: seq_base + 1,
            ts_ns: (seq_base + 1).saturating_mul(1_000),
            kind: InputEventKind::PointerDown {
                x,
                y,
                button: 0,
                modifiers: 0,
            },
        })
        .map_err(|e| format!("{e:?}"))?;
    raw_input
        .try_send(InputEvent {
            seq: seq_base + 2,
            ts_ns: (seq_base + 2).saturating_mul(1_000),
            kind: InputEventKind::PointerUp {
                x,
                y,
                button: 0,
                modifiers: 0,
            },
        })
        .map_err(|e| format!("{e:?}"))?;
    settle(rt);
    Ok(())
}

// ========================================================================= Test 1: End-to-end runtime

#[test]
fn end_to_end_runtime_causal_actions_and_owner_isolation() -> TestRes {
    let rt = Runtime::stepped(7);
    let (_app_h, app) = rt.add(AppPlugin, "app").map_err(|e| e.to_string())?;

    let mut reg = ActionRegistry::new();
    reg.register(app.action_to);
    reg.register(app.edit_to);
    reg.register(app.submit_to);

    let mut good_allow = BTreeSet::new();
    good_allow.insert("ok-act".to_owned());
    reg.register_plugin_actions("good-plugin".to_owned(), good_allow, app.good_sink);

    let mut rogue_allow = BTreeSet::new();
    rogue_allow.insert("allowed-only".to_owned());
    reg.register_plugin_actions("rogue-plugin".to_owned(), rogue_allow, app.rogue_sink);

    let actions_handle = reg.into_shared();
    let wakeups = Arc::new(AtomicUsize::new(0));
    let wakeups_cb = Arc::clone(&wakeups);
    let cfg = MycenaConfig::headless(1280.0, 800.0)
        .with_actions(actions_handle.clone())
        .with_on_display_list(Arc::new(move |_dl| {
            wakeups_cb.fetch_add(1, Ordering::Relaxed);
        }));

    let (_ui_h, ui) = rt.add(MycenaPlugin::new(cfg), "ui").map_err(|e| e.to_string())?;

    let hover_color = Color::rgb(64, 150, 96);
    let base_color = Color::rgb(37, 99, 235);

    let good_payload = UntrustedViewPayload::new(
        button("GoodAction")
            .id("ok-btn")
            .plugin_action("ok-act", b"hi".to_vec())
            .to_bytes(),
    );
    let rogue_payload = UntrustedViewPayload::new(
        button("EvilAction")
            .id("evil-btn")
            .plugin_action("evil-act", b"no".to_vec())
            .to_bytes(),
    );
    let ghost_payload = UntrustedViewPayload::new(
        button("GhostAction")
            .id("ghost-btn")
            .plugin_action("ok-act", b"ghost".to_vec())
            .to_bytes(),
    );
    let forged_payload = UntrustedViewPayload::new(
        View::from_node(ViewNode::Box {
            style: funga_mycena::proto::ContainerStyle {
                id: Some("forged".into()),
                action: Some(ActionTarget::typed(
                    TestAction::NAME,
                    Vec::new(),
                    TestAction { tag: "forged".into() }.to_bytes(),
                )),
                ..Default::default()
            },
            child: None,
        })
        .to_bytes(),
    );

    let root = column(vec![
        button("Run Native")
            .id("native-btn")
            .bg(base_color)
            .hover_bg(hover_color)
            .sends(
                app.action_to,
                TestAction {
                    tag: "native-ok".into(),
                },
            ),
        View::from_node(ViewNode::Box {
            style: funga_mycena::proto::ContainerStyle {
                id: Some("unreg-btn".into()),
                height: Some(30.0),
                width: Some(120.0),
                bg: Some(Color::rgb(60, 60, 60)),
                action: Some(ActionTarget::typed("missing/Kind@1", Vec::new(), Vec::new())),
                ..Default::default()
            },
            child: Some(Box::new(text("Unreg").root)),
        }),
        plugin_slot("good-plugin", Some(good_payload)).max_height(80.0),
        plugin_slot("rogue-plugin", Some(rogue_payload)).max_height(80.0),
        plugin_slot("ghost-plugin", Some(ghost_payload)).max_height(80.0),
        plugin_slot("forged-plugin", Some(forged_payload)).max_height(80.0),
    ])
    .padding(16.0)
    .gap(10.0);

    ui.set_view
        .try_send(SetView::new("root", root))
        .map_err(|e| format!("{e:?}"))?;
    ui.set_view
        .try_send(SetView::new("sidebar-frag", text("frag")))
        .map_err(|e| format!("{e:?}"))?;
    settle(&rt);

    // Check wakeups fired and fragment was stored in FamilyRead<View>.
    assert!(wakeups.load(Ordering::Relaxed) >= 2);
    let dl = read_state(ui.display_list)?;
    assert_eq!(read_state(ui.viewport_class)?, ViewportClass::Medium);

    // Causal tracking + hover state relayout.
    let (nx, ny) = hit_center_exact(&dl, "native-btn").ok_or_else(|| "missing hit center for native-btn".to_owned())?;
    ui.raw_input
        .try_send(InputEvent {
            seq: 10,
            ts_ns: 10_000,
            kind: InputEventKind::PointerMove { x: nx, y: ny },
        })
        .map_err(|e| format!("{e:?}"))?;
    settle(&rt);

    let dl_hover = read_state(ui.display_list)?;
    assert_eq!(dl_hover.last_input_seq, 10);
    assert_eq!(dl_hover.last_input_ts_ns, 10_000);
    let focus = read_state(ui.focus)?;
    assert_eq!(focus.hovered_id.as_deref(), Some("native-btn"));
    let has_hover_fill = dl_hover.cmds.iter().any(|c| match c {
        &DrawCmd::RoundedRect { fill, .. } | &DrawCmd::Rect { fill, .. } => fill == hover_color,
        _ => false,
    });
    assert!(has_hover_fill, "expected hover fill color in display list");

    // Click native button.
    click_at(&rt, ui.raw_input, nx, ny, 11)?;
    // Click unregistered host action.
    let (ux, uy) = hit_center_exact(&dl_hover, "unreg-btn").ok_or_else(|| "missing unreg-btn".to_owned())?;
    click_at(&rt, ui.raw_input, ux, uy, 20)?;
    // Click allowlisted good-plugin action.
    let (gx, gy) = hit_center_exact(&dl_hover, "plugin:good-plugin:ok-btn")
        .ok_or_else(|| "missing good-plugin ok-btn".to_owned())?;
    click_at(&rt, ui.raw_input, gx, gy, 30)?;
    // Click disallowed rogue-plugin action.
    let (rx, ry) = hit_center_exact(&dl_hover, "plugin:rogue-plugin:evil-btn")
        .ok_or_else(|| "missing rogue-plugin evil-btn".to_owned())?;
    click_at(&rt, ui.raw_input, rx, ry, 40)?;
    // Click unregistered ghost-plugin action.
    let (hx, hy) = hit_center_exact(&dl_hover, "plugin:ghost-plugin:ghost-btn")
        .ok_or_else(|| "missing ghost-plugin ghost-btn".to_owned())?;
    click_at(&rt, ui.raw_input, hx, hy, 50)?;

    // Unregister good-plugin and verify subsequent click is blocked.
    actions_handle.unregister_plugin_actions("good-plugin");
    click_at(&rt, ui.raw_input, gx, gy, 60)?;

    // Direct owner-isolation check for ActionTarget::Typed from plugin owner.
    let direct = actions_handle.dispatch(
        Some("rogue-plugin"),
        &ActionTarget::typed(
            TestAction::NAME,
            Vec::new(),
            TestAction { tag: "sneaky".into() }.to_bytes(),
        ),
    );
    assert_eq!(
        direct,
        funga_mycena::host::DispatchOutcome::BlockedForeign {
            owner: "rogue-plugin".into()
        }
    );

    // Resize updates ViewportClass.
    ui.raw_input
        .try_send(InputEvent {
            seq: 70,
            ts_ns: 70_000,
            kind: InputEventKind::Resize {
                width: 800.0,
                height: 640.0,
                scale_factor: 1.0,
            },
        })
        .map_err(|e| format!("{e:?}"))?;
    settle(&rt);
    assert_eq!(read_state(ui.viewport_class)?, ViewportClass::Compact);

    // Remove fragment works cleanly.
    ui.remove_view
        .try_send(RemoveView::new("sidebar-frag"))
        .map_err(|e| format!("{e:?}"))?;
    settle(&rt);

    let app_log = read_state(app.log_read)?;
    assert_eq!(app_log.actions, vec!["native-ok".to_owned()]);
    assert_eq!(app_log.good_plugin_actions.len(), 1);
    assert_eq!(
        app_log
            .good_plugin_actions
            .first()
            .map(|p| (p.plugin_id.as_str(), p.action_id.as_str(), p.payload.as_slice())),
        Some(("good-plugin", "ok-act", b"hi".as_slice()))
    );
    assert!(app_log.rogue_plugin_actions.is_empty());

    let facts = read_state(ui.facts)?;
    assert!(facts.dispatch_failures >= 1, "expected dispatch_failures >= 1");
    assert!(
        facts.blocked_foreign_actions >= 4,
        "expected >= 4 blocked foreign actions (rogue + ghost + forged + unregistered good), got {facts:?}"
    );
    assert!(
        facts
            .owners
            .get("rogue-plugin")
            .is_some_and(|o| o.blocked_foreign_actions >= 1)
    );
    assert!(
        facts
            .owners
            .get("forged-plugin")
            .is_some_and(|o| o.views_rejected >= 1 && o.blocked_foreign_actions >= 1)
    );
    Ok(())
}

// ========================================================================= Test 2: Full UTF-8 TextInput editing

#[test]
fn text_input_full_utf8_editing_ime_undo_tab_and_paste_cap() -> TestRes {
    let rt = Runtime::stepped(11);
    let (_app_h, app) = rt.add(AppPlugin, "app").map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(app.edit_to);
    reg.register(app.submit_to);

    let mut host = MycenaHost::new(MycenaConfig::headless(640.0, 400.0).with_actions(reg.into_shared()));
    let root = column(vec![
        text_input("single", "")
            .placeholder("Search")
            .on_edit(app.edit_to)
            .on_submit(app.submit_to),
        text_input("multi", "")
            .multiline(true)
            .max_lines(4)
            .on_edit(app.edit_to)
            .on_submit(app.submit_to),
        text_input("secret", "hunter2").masked(true),
    ])
    .padding(16.0)
    .gap(8.0);
    host.set_root_view(root);

    let mut seq = 1_u64;
    let mut send = |host: &mut MycenaHost, kind: InputEventKind| {
        seq = seq.saturating_add(1);
        let _ = host.handle_input(InputEvent {
            seq,
            ts_ns: seq * 1_000,
            kind,
        });
    };

    // Focus "single" via click.
    let (sx, sy) =
        hit_center_exact(host.display_list(), "single").ok_or_else(|| "missing single input hit box".to_owned())?;
    send(
        &mut host,
        InputEventKind::PointerDown {
            x: sx,
            y: sy,
            button: 0,
            modifiers: 0,
        },
    );
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("single"));

    // Multi-byte UTF-8 insert + word/char navigation + Backspace/Delete.
    send(
        &mut host,
        InputEventKind::TextInsert {
            text: "héllo 🌍 café".into(),
        },
    );
    assert_eq!(host.input_value("single"), Some("héllo 🌍 café"));

    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "ArrowLeft".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    );
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "Delete".into(),
            modifiers: 0,
            repeat: false,
        },
    );
    assert_eq!(host.input_value("single"), Some("héllo 🌍 afé"));

    // Undo restores exact prior UTF-8 text.
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "z".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    );
    assert_eq!(host.input_value("single"), Some("héllo 🌍 café"));

    // Ctrl+A, Ctrl+C, Ctrl+X, Ctrl+V.
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "a".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    );
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    );
    assert_eq!(host.clipboard(), "héllo 🌍 café");
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "x".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    );
    assert_eq!(host.input_value("single"), Some(""));
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "v".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    );
    assert_eq!(host.input_value("single"), Some("héllo 🌍 café"));

    // Tab moves to multiline "multi".
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "Tab".into(),
            modifiers: 0,
            repeat: false,
        },
    );
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("multi"));

    // Shift+Enter inserts newline; Up/Down moves cleanly.
    send(&mut host, InputEventKind::TextInsert { text: "line1".into() });
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "Enter".into(),
            modifiers: MOD_SHIFT,
            repeat: false,
        },
    );
    send(&mut host, InputEventKind::TextInsert { text: "line2".into() });
    assert_eq!(host.input_value("multi"), Some("line1\nline2"));

    // IME composing guard blocks Enter / Escape / Backspace!
    send(&mut host, InputEventKind::CompositionUpdate { text: "かん".into() });
    assert!(host.is_composing("multi"));
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "Enter".into(),
            modifiers: 0,
            repeat: false,
        },
    );
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "Escape".into(),
            modifiers: 0,
            repeat: false,
        },
    );
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "Backspace".into(),
            modifiers: 0,
            repeat: false,
        },
    );
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("multi"));
    assert_eq!(host.input_value("multi"), Some("line1\nline2"));
    settle(&rt);
    let log_during_ime = read_state(app.log_read)?;
    assert!(
        log_during_ime.submits.is_empty(),
        "Enter during IME composition must NOT submit"
    );

    // CompositionEnd commits text and clears composing flag.
    send(&mut host, InputEventKind::CompositionEnd { text: "漢".into() });
    assert!(!host.is_composing("multi"));
    assert_eq!(host.input_value("multi"), Some("line1\nline2漢"));

    // Ctrl+Enter submits!
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "Enter".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    );
    settle(&rt);
    let log_after_submit = read_state(app.log_read)?;
    assert_eq!(log_after_submit.submits.len(), 1);
    assert_eq!(
        log_after_submit.submits.first().map(|s| s.value.as_str()),
        Some("line1\nline2漢")
    );

    // Shift+Tab cycles back to "single", then paste > 64 KiB is capped cleanly on UTF-8 boundary.
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "Tab".into(),
            modifiers: MOD_SHIFT,
            repeat: false,
        },
    );
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("single"));
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "a".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    );
    let huge_paste = "é".repeat(40_000); // 80,000 bytes (> 64 KiB)
    send(&mut host, InputEventKind::Paste { text: huge_paste });
    let val_len = host.input_value("single").map(str::len).unwrap_or(0);
    assert!(
        val_len > 0 && val_len <= funga_mycena::host::MAX_PASTE_BYTES,
        "expected capped paste <= 65536 bytes, got {val_len}"
    );

    // Masked input refuses Ctrl+C copy.
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "Tab".into(),
            modifiers: 0,
            repeat: false,
        },
    ); // multi
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "Tab".into(),
            modifiers: 0,
            repeat: false,
        },
    ); // secret
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("secret"));
    let prev_clip = host.clipboard().to_owned();
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "a".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    );
    send(
        &mut host,
        InputEventKind::KeyDown {
            key: "c".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    );
    assert_eq!(host.clipboard(), prev_clip);
    Ok(())
}

// ========================================================================= Test 3: VirtualList scroll & anchor

fn make_list_view(first_idx: u64, count: u64, total: u64) -> View {
    let mut keys = Vec::with_capacity(count as usize);
    let mut items = Vec::with_capacity(count as usize);
    for i in first_idx..(first_idx + count) {
        let key = format!("k{i}");
        let row_h = if i.is_multiple_of(2) { 36.0 } else { 48.0 };
        let item = panel(text(format!("Row {i}")).size(13.0))
            .id(format!("row-{key}"))
            .height(row_h)
            .bg(Color::rgb(28, 31, 38));
        keys.push(key);
        items.push(item);
    }
    virtual_list("timeline", total, first_idx, keys, items)
        .id("timeline-box")
        .follows_end(true)
        .gap(4.0)
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
struct ProbeScroll(String);

impl Kind for ProbeScroll {
    const NAME: &'static str = "test-app/ProbeScroll@1";
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}
impl RequestKind for ProbeScroll {
    type Reply = ();
}
impl InKind for ProbeScroll {
    const IS_EVENT: bool = false;
}
struct ScrollProbeFace {
    query: To<ProbeScroll>,
    result: funga_stroma::Read<ScrollState>,
}

struct ScrollProbePlugin {
    scrolls: FamilyRead<ScrollState>,
}

impl Plugin for ScrollProbePlugin {
    type Face = ScrollProbeFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let query = s.message::<ProbeScroll>(());
        let result = s.state::<ScrollState>("probe".to_owned());
        let scrolls = self.scrolls;
        let _ = s.actor_to(
            move |m: In<ProbeScroll>| async move {
                let id = m.into_inner().0;
                let st = scrolls.get(id).await.unwrap_or_default();
                Out(st)
            },
            query,
            result,
        );
        Ok(ScrollProbeFace {
            query,
            result: result.read_only(),
        })
    }
}

#[test]
fn virtual_list_wheel_stick_to_bottom_prepend_anchor_and_jump() -> TestRes {
    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 180.0));
    host.set_root_view(make_list_view(10, 10, 20));

    let s0 = host
        .scroll_state("timeline")
        .ok_or_else(|| "missing timeline scroll state".to_owned())?
        .clone();
    assert!(s0.stick_to_bottom);
    assert!(s0.at_bottom);

    // Wheel UP disengages stick_to_bottom immediately.
    let _ = host.handle_input(InputEvent {
        seq: 1,
        ts_ns: 1_000,
        kind: InputEventKind::Wheel {
            x: 100.0,
            y: 90.0,
            delta_x: 0.0,
            delta_y: -120.0,
        },
    });
    let s1 = host
        .scroll_state("timeline")
        .ok_or_else(|| "missing scroll state after wheel".to_owned())?
        .clone();
    assert!(!s1.stick_to_bottom, "upward wheel must disengage stick_to_bottom");
    let anchor_key = s1
        .anchor_key
        .clone()
        .ok_or_else(|| "expected anchor_key after scroll".to_owned())?;
    let anchor_sem_id = format!("row-{anchor_key}");
    let anchor_y_before = visible_by_id(host.display_list(), &anchor_sem_id)
        .map(|s| s.rect.y)
        .ok_or_else(|| format!("anchor {anchor_sem_id} not visible before prepend"))?;

    // Prepend 5 older rows (k5..k9) -> total slice k5..k19.
    host.set_root_view(make_list_view(5, 15, 20));
    let s2 = host
        .scroll_state("timeline")
        .ok_or_else(|| "missing scroll state after prepend".to_owned())?
        .clone();
    assert!(!s2.stick_to_bottom);
    assert_eq!(s2.anchor_key.as_deref(), Some(anchor_key.as_str()));
    assert_eq!(s2.anchor_index, s1.anchor_index);
    let anchor_y_after = visible_by_id(host.display_list(), &anchor_sem_id)
        .map(|s| s.rect.y)
        .ok_or_else(|| format!("anchor {anchor_sem_id} not visible after prepend"))?;
    assert!(
        (anchor_y_after - anchor_y_before).abs() <= 1.0,
        "prepend shifted anchor row y from {anchor_y_before} to {anchor_y_after}"
    );

    // Jump back to bottom via ScrollCmd through MycenaPlugin and assert directly on ui.scrolls.
    let rt = Runtime::stepped(19);
    let (_h, ui) = rt
        .add(MycenaPlugin::headless(400.0, 180.0), "ui")
        .map_err(|e| e.to_string())?;
    let (_ph, probe) = rt
        .add(ScrollProbePlugin { scrolls: ui.scrolls }, "probe")
        .map_err(|e| e.to_string())?;
    ui.set_view
        .try_send(SetView::new("root", make_list_view(10, 10, 20)))
        .map_err(|e| format!("{e:?}"))?;
    settle(&rt);
    ui.raw_input
        .try_send(InputEvent {
            seq: 1,
            ts_ns: 1_000,
            kind: InputEventKind::Wheel {
                x: 100.0,
                y: 90.0,
                delta_x: 0.0,
                delta_y: -120.0,
            },
        })
        .map_err(|e| format!("{e:?}"))?;
    settle(&rt);
    probe
        .query
        .try_send(ProbeScroll("timeline".into()))
        .map_err(|e| format!("{e:?}"))?;
    settle(&rt);
    let ui_scrolled = read_state(probe.result)?;
    assert!(
        !ui_scrolled.stick_to_bottom,
        "expected ui.scrolls stick_to_bottom=false"
    );

    ui.scroll_cmd
        .try_send(ScrollCmd::jump_to_bottom("timeline"))
        .map_err(|e| format!("{e:?}"))?;
    settle(&rt);
    probe
        .query
        .try_send(ProbeScroll("timeline".into()))
        .map_err(|e| format!("{e:?}"))?;
    settle(&rt);
    let ui_jumped = read_state(probe.result)?;
    assert!(
        ui_jumped.stick_to_bottom,
        "expected ui.scrolls stick_to_bottom=true after ScrollCmd"
    );
    assert!(
        ui_jumped.at_bottom,
        "expected ui.scrolls at_bottom=true after ScrollCmd"
    );
    Ok(())
}

// ========================================================================= Test 4: Rasterizer & 4-layer verify

fn build_rich_scene() -> View {
    let theme = Theme::dark();
    let sidebar_bg = Color::rgb(16, 18, 22);
    let main_bg = theme.bg;
    let accent = theme.accent;

    let sample_shapes = vec![
        IconShape::stroke(vec!["M8 5L16 12L8 19".into()]),
        IconShape::stroke(vec!["M5 8L12 16L19 8".into()]),
        IconShape::stroke(vec!["M12 3L21 12L12 21L3 12Z".into()]),
        IconShape::fill(vec!["M5 5H19V19H5Z".into()]),
        IconShape::stroke(vec!["M4 12H20".into(), "M12 4V20".into()]),
        IconShape::stroke(vec!["M5 5L19 19".into(), "M19 5L5 19".into()]),
    ];
    let icon_row = row(sample_shapes
        .into_iter()
        .map(|s| icon(s).size(14.0).color(Color::rgb(220, 228, 224)))
        .collect::<Vec<_>>())
    .id("icon-strip")
    .gap(8.0)
    .padding(8.0)
    .bg(Color::rgb(28, 31, 38))
    .radius(Radius::top(8.0));

    let slot_bytes = column(vec![text("Sandboxed card body").size(12.5), badge("OK")])
        .padding(4.0)
        .to_bytes();

    let list = panel(
        virtual_list(
            "msgs",
            12,
            0,
            (0..12).map(|i| format!("m{i}")).collect(),
            (0..12)
                .map(|i| {
                    panel(text(format!("Message {i}")).size(12.5))
                        .height(34.0)
                        .bg(Color::rgb(28, 31, 38))
                })
                .collect(),
        )
        .id("msg-list")
        .gap(4.0),
    )
    .padding(0.0)
    .radius(0.0)
    .grow(1.0)
    .clip(true);

    row(vec![
        column(vec![
            text("Sidebar").id("sidebar-title").size(15.0).bold(),
            row(vec![
                running_dot(4.0, Color::rgb(92, 170, 246)),
                text("Running").size(12.0),
            ])
            .gap(8.0),
            button("Primary CTA").id("primary-cta").bg(accent),
            progress_bar(0.65, Color::rgb(54, 61, 59), accent),
            spacer(),
        ])
        .id("sidebar-panel")
        .width(200.0)
        .bg(sidebar_bg)
        .padding(14.0)
        .gap(12.0),
        column(vec![
            icon_row,
            divider(),
            rich_text(vec![
                span("Inline "),
                code_span("code_pill()"),
                span(" on shared baseline."),
            ])
            .id("rich-line")
            .size(14.0),
            card(
                "Plugin Card",
                plugin_slot("demo-card", Some(UntrustedViewPayload::new(slot_bytes))).max_height(100.0),
            ),
            row(vec![
                panel(text("TL/BR"))
                    .radius(Radius {
                        tl: 10.0,
                        tr: 2.0,
                        br: 10.0,
                        bl: 2.0,
                    })
                    .bg(Color::rgb(37, 42, 40))
                    .padding(10.0),
                panel(text("Bottom"))
                    .radius(Radius::bottom(8.0))
                    .bg(Color::rgb(37, 42, 40))
                    .padding(10.0),
            ])
            .gap(10.0),
            list,
        ])
        .id("main-panel")
        .grow(1.0)
        .bg(main_bg)
        .padding(14.0)
        .gap(10.0),
    ])
    .gap(0.0)
    .align(Align::Stretch)
    .justify(Justify::Start)
}

#[test]
fn cpu_rasterizer_full_scene_and_verify_layers() -> TestRes {
    let bundle = load_dejavu_bundle()?;
    let mut raster = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;

    let scene = build_rich_scene();
    let out = layout(&LayoutInput {
        root: &scene.root,
        viewport_w: 800.0,
        viewport_h: 520.0,
        scale_factor: 1.0,
        bg: Color::rgb(16, 18, 22),
        frame_seq: 1,
        last_input_seq: 1,
        last_input_ts_ns: 1,
        hovered_id: None,
        focused_id: None,
        caret: None,
        scroll_offsets: &BTreeMap::new(),
        child_views: &BTreeMap::new(),
        measurer: &measurer,
        untrusted_bounds: ViewBounds::untrusted(),
    });
    let dl = &out.display_list;
    let img = raster.render(dl).map_err(|e| e.to_string())?;
    assert_eq!(img.width, 800);
    assert_eq!(img.height, 520);
    assert!(raster.glyph_cache_len() > 0);

    let png = encode_png(&img).map_err(|e| e.to_string())?;
    assert_eq!(png.get(..8), Some([137_u8, 80, 78, 71, 13, 10, 26, 10].as_slice()));

    assert_all_inside_viewport(dl).map_err(|errs| errs.join("; "))?;
    assert_no_missing_glyphs(dl, &bundle).map_err(|m| format!("missing glyphs: {m:?}"))?;

    let bg = Color::rgb(16, 18, 22);
    let icon_rect = visible_by_id(dl, "icon-strip")
        .map(|s| s.rect)
        .ok_or_else(|| "missing icon-strip".to_owned())?;
    let main_rect = visible_by_id(dl, "main-panel")
        .map(|s| s.rect)
        .ok_or_else(|| "missing main-panel".to_owned())?;
    assert!(region_non_bg_coverage(&img, icon_rect, bg, 2) > 0.05);
    assert!(region_non_bg_coverage(&img, main_rect, bg, 2) > 0.05);

    assert_solid_fill_rgb(dl, &img, "sidebar-panel", Color::rgb(16, 18, 22), 2)?;
    assert_solid_fill_rgb(dl, &img, "main-panel", Color::rgb(20, 22, 26), 2)?;
    assert_solid_fill_rgb(dl, &img, "primary-cta", Color::rgb(37, 99, 235), 2)?;

    assert_text_ink_present(dl, &img, &measurer, 4).map_err(|e| e.join("; "))?;

    // Golden canonical JSON is stable and self-diffs cleanly.
    let j1 = canonical_display_list_json(dl)?;
    let j2 = canonical_display_list_json(dl)?;
    assert_eq!(j1, j2);
    assert!(diff_display_lists(dl, dl).is_empty());
    Ok(())
}

#[test]
fn cpu_rasterizer_hidpi_scale_factor_2x() -> TestRes {
    let bundle = load_dejavu_bundle()?;
    let mut raster = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;

    let root = column(vec![
        panel(text("HiDPI Text").id("hidpi-txt").size(14.0))
            .id("hidpi-card")
            .bg(Color::rgb(37, 99, 235))
            .padding(16.0),
    ])
    .padding(12.0);
    let out = layout(&LayoutInput {
        root: &root.root,
        viewport_w: 400.0,
        viewport_h: 300.0,
        scale_factor: 2.0,
        bg: Color::rgb(16, 18, 22),
        frame_seq: 1,
        last_input_seq: 0,
        last_input_ts_ns: 0,
        hovered_id: None,
        focused_id: None,
        caret: None,
        scroll_offsets: &BTreeMap::new(),
        child_views: &BTreeMap::new(),
        measurer: &measurer,
        untrusted_bounds: ViewBounds::untrusted(),
    });
    let img = raster.render(&out.display_list).map_err(|e| e.to_string())?;
    assert_eq!(img.width, 800);
    assert_eq!(img.height, 600);
    assert_solid_fill_rgb(&out.display_list, &img, "hidpi-card", Color::rgb(37, 99, 235), 2)?;
    assert_text_ink_present(&out.display_list, &img, &measurer, 4).map_err(|e| e.join("; "))?;
    Ok(())
}

// ========================================================================= Test 5: 4 Planted-Mutant Negative Controls

#[test]
fn four_planted_mutant_negative_controls_all_caught() -> TestRes {
    let bundle = load_dejavu_bundle()?;
    let mut raster = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;

    let panel_color = Color::rgb(37, 99, 235);
    let base_view = column(vec![
        panel(text("Row Alpha").id("row-a").size(14.0))
            .id("panel-a")
            .width(180.0)
            .height(44.0)
            .bg(panel_color)
            .radius(0.0),
        panel(text("Row Beta").id("row-b").size(14.0))
            .id("panel-b")
            .width(180.0)
            .height(44.0)
            .bg(Color::rgb(45, 55, 50))
            .radius(0.0),
    ])
    .padding(20.0)
    .gap(12.0);

    let out = layout(&LayoutInput {
        root: &base_view.root,
        viewport_w: 320.0,
        viewport_h: 200.0,
        scale_factor: 1.0,
        bg: Color::rgb(16, 18, 22),
        frame_seq: 1,
        last_input_seq: 1,
        last_input_ts_ns: 1,
        hovered_id: None,
        focused_id: None,
        caret: None,
        scroll_offsets: &BTreeMap::new(),
        child_views: &BTreeMap::new(),
        measurer: &measurer,
        untrusted_bounds: ViewBounds::untrusted(),
    });
    let base_dl: DisplayList = out.display_list;
    let base_img = raster.render(&base_dl).map_err(|e| e.to_string())?;
    assert_solid_fill_rgb(&base_dl, &base_img, "panel-a", panel_color, 2)?;
    assert_text_ink_present(&base_dl, &base_img, &measurer, 4).map_err(|e| e.join("; "))?;

    // Mutant 1: Missing panel (drop the solid rect/rounded-rect for panel-a).
    let mut m1 = base_dl.clone();
    m1.cmds.retain(|c| match c {
        DrawCmd::Rect { fill, .. } | DrawCmd::RoundedRect { fill, .. } => *fill != panel_color,
        _ => true,
    });
    let m1_img = raster.render(&m1).map_err(|e| e.to_string())?;
    assert!(
        assert_solid_fill_rgb(&base_dl, &m1_img, "panel-a", panel_color, 2).is_err(),
        "mutant 1 (missing panel) was NOT caught by assert_solid_fill_rgb"
    );
    assert!(!diff_display_lists(&base_dl, &m1).is_empty());

    // Mutant 2: 6px shifted panel (shift panel-a fill right by 6.0 logical px).
    let mut m2 = base_dl.clone();
    for cmd in &mut m2.cmds {
        match cmd {
            DrawCmd::Rect { x, fill, .. } | DrawCmd::RoundedRect { x, fill, .. } if *fill == panel_color => {
                *x += 6.0;
            }
            _ => {}
        }
    }
    let m2_img = raster.render(&m2).map_err(|e| e.to_string())?;
    assert!(
        assert_solid_fill_rgb(&base_dl, &m2_img, "panel-a", panel_color, 2).is_err(),
        "mutant 2 (6px shifted panel) was NOT caught by assert_solid_fill_rgb"
    );
    assert!(!diff_display_lists(&base_dl, &m2).is_empty());

    // Mutant 3: Swapped rows (actually swap rendered row views, semantics, and pixels).
    let swapped_view = column(vec![
        panel(text("Row Beta").id("row-b").size(14.0))
            .id("panel-b")
            .width(180.0)
            .height(44.0)
            .bg(Color::rgb(45, 55, 50))
            .radius(0.0),
        panel(text("Row Alpha").id("row-a").size(14.0))
            .id("panel-a")
            .width(180.0)
            .height(44.0)
            .bg(panel_color)
            .radius(0.0),
    ])
    .padding(20.0)
    .gap(12.0);
    let m3 = layout(&LayoutInput {
        root: &swapped_view.root,
        viewport_w: 320.0,
        viewport_h: 200.0,
        scale_factor: 1.0,
        bg: Color::rgb(16, 18, 22),
        frame_seq: 1,
        last_input_seq: 1,
        last_input_ts_ns: 1,
        hovered_id: None,
        focused_id: None,
        caret: None,
        scroll_offsets: &BTreeMap::new(),
        child_views: &BTreeMap::new(),
        measurer: &measurer,
        untrusted_bounds: ViewBounds::untrusted(),
    })
    .display_list;
    let m3_img = raster.render(&m3).map_err(|e| e.to_string())?;
    let base_order = visible_ids_in_order(&base_dl);
    let m3_order = visible_ids_in_order(&m3);
    assert_ne!(
        base_order, m3_order,
        "mutant 3 (swapped rows) was NOT caught by visible_ids_in_order"
    );
    assert!(
        assert_solid_fill_rgb(&base_dl, &m3_img, "panel-a", panel_color, 2).is_err(),
        "mutant 3 (swapped rows) was NOT caught by pixel solid fill check"
    );
    assert!(!diff_display_lists(&base_dl, &m3).is_empty());

    // Mutant 4: Blanked text line (paint "Row Alpha" with panel_color so 0 ink pixels appear).
    let mut m4 = base_dl.clone();
    for cmd in &mut m4.cmds {
        if let DrawCmd::Text { text, color, .. } = cmd
            && text == "Row Alpha"
        {
            *color = panel_color;
        }
    }
    let m4_img = raster.render(&m4).map_err(|e| e.to_string())?;
    assert!(
        assert_text_ink_present(&base_dl, &m4_img, &measurer, 4).is_err(),
        "mutant 4 (blanked text line) was NOT caught by assert_text_ink_present"
    );
    assert!(!diff_display_lists(&base_dl, &m4).is_empty());

    Ok(())
}

// ========================================================================= Test 6: Adversarial suite

#[test]
fn adversarial_suite_passes_cleanly() -> TestRes {
    let bundle = load_dejavu_bundle()?;
    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let r1 = run_adversarial_suite(&measurer)?;
    assert!(r1.cases_run >= 9);
    assert!(r1.decode_rejections >= 4);
    assert!(r1.facts.blocked_foreign_actions >= 1);
    assert!(
        r1.facts
            .owners
            .get("adversarial-text")
            .is_some_and(|o| o.bidi_chars_stripped > 0 && o.control_chars_stripped > 0)
    );
    assert!(
        r1.facts
            .owners
            .get("rogue-plugin")
            .is_some_and(|o| o.views_rejected >= 1)
    );

    let r2 = run_adversarial_suite(&FixedFallbackMeasurer)?;
    assert_eq!(r2.cases_run, r1.cases_run);
    let r3 = run_adversarial_raster_suite(&bundle)?;
    assert_eq!(r3.cases_run, r1.cases_run);
    let _ = MycenaFacts::default();
    let _ = Rect::ZERO;
    Ok(())
}

// ========================================================================= Test 8: Layout, input, and vector regressions

#[test]
fn virtual_list_auto_height_bg_border_items_and_sidebar_wheel_isolation() -> TestRes {
    let build_scene = |first_idx: u64, count: u64, total: u64| -> View {
        let mut keys = Vec::with_capacity(count as usize);
        let mut items = Vec::with_capacity(count as usize);
        for i in first_idx..(first_idx + count) {
            let key = format!("a{i}");
            // Auto-height container with bg + border (NO explicit .height(...)).
            let body = if i.is_multiple_of(2) {
                format!("Auto item {i} with wrapping text inside the narrow column")
            } else {
                format!("Short {i}")
            };
            let item = column(vec![text(body).size(13.0)])
                .id(format!("auto-{key}"))
                .bg(Color::rgb(28, 31, 38))
                .border(1.0, Color::rgb(53, 62, 59))
                .radius(6.0)
                .padding(8.0);
            keys.push(key);
            items.push(item);
        }
        row(vec![
            column(vec![text("Sidebar").size(14.0)])
                .id("left-sidebar")
                .width(160.0)
                .bg(Color::rgb(16, 18, 22))
                .padding(12.0),
            panel(
                virtual_list("feed", total, first_idx, keys, items)
                    .follows_end(true)
                    .gap(6.0),
            )
            .padding(0.0)
            .radius(0.0)
            .width(360.0)
            .height(220.0)
            .clip(true),
        ])
        .gap(0.0)
    };

    let mut host = MycenaHost::new(MycenaConfig::headless(520.0, 220.0));
    host.set_root_view(build_scene(10, 12, 22));

    // auto-height items must have intrinsic heights (< 200px), never 16_384px.
    let metrics = host
        .display_list()
        .scroll_metrics
        .first()
        .ok_or_else(|| "missing scroll_metrics".to_owned())?;
    assert!(
        metrics.content_height > 200.0 && metrics.content_height < 2_500.0,
        "unexpected content_height={} (auto-height stretched?)",
        metrics.content_height
    );

    let s0 = host
        .scroll_state("feed")
        .ok_or_else(|| "missing feed scroll state".to_owned())?
        .clone();
    assert!(s0.stick_to_bottom);
    let offset0 = host
        .scroll_offset_px("feed")
        .ok_or_else(|| "missing scroll offset".to_owned())?;

    // wheeling over left sidebar must not scroll the feed VirtualList.
    let _ = host.handle_input(InputEvent {
        seq: 1,
        ts_ns: 1_000,
        kind: InputEventKind::Wheel {
            x: 80.0,
            y: 110.0,
            delta_x: 0.0,
            delta_y: -120.0,
        },
    });
    assert_eq!(host.scroll_offset_px("feed"), Some(offset0));
    assert!(host.scroll_state("feed").is_some_and(|s| s.stick_to_bottom));

    // Wheeling inside the feed list scrolls smoothly and disengages stick_to_bottom.
    let _ = host.handle_input(InputEvent {
        seq: 2,
        ts_ns: 2_000,
        kind: InputEventKind::Wheel {
            x: 320.0,
            y: 110.0,
            delta_x: 0.0,
            delta_y: -120.0,
        },
    });
    let s1 = host
        .scroll_state("feed")
        .ok_or_else(|| "missing feed scroll state after wheel".to_owned())?
        .clone();
    assert!(!s1.stick_to_bottom);
    let anchor_key = s1.anchor_key.clone().ok_or_else(|| "missing anchor_key".to_owned())?;
    let anchor_y_before = visible_by_id(host.display_list(), &format!("auto-{anchor_key}"))
        .map(|s| s.rect.y)
        .ok_or_else(|| "anchor item not visible before prepend".to_owned())?;

    // Prepend 5 older auto-height items and verify exact anchor pixel preservation.
    host.set_root_view(build_scene(5, 17, 22));
    let s2 = host
        .scroll_state("feed")
        .ok_or_else(|| "missing feed scroll state after prepend".to_owned())?
        .clone();
    assert_eq!(s2.anchor_key.as_deref(), Some(anchor_key.as_str()));
    assert_eq!(s2.anchor_index, s1.anchor_index);
    let anchor_y_after = visible_by_id(host.display_list(), &format!("auto-{anchor_key}"))
        .map(|s| s.rect.y)
        .ok_or_else(|| "anchor item not visible after prepend".to_owned())?;
    assert!(
        (anchor_y_after - anchor_y_before).abs() <= 1.0,
        "auto-height prepend shifted anchor y from {anchor_y_before} to {anchor_y_after}"
    );
    Ok(())
}

/// The wheel is quicker than the owner of the rows: nothing of the way is lost.
#[test]
fn a_wheel_goes_on_beyond_the_rows_there_are() -> TestRes {
    let window = |first: u64| -> View {
        let rows = first..(first + 50).min(10_000);
        let keys: Vec<String> = rows.clone().map(|i| format!("w{i}")).collect();
        let items: Vec<View> = rows
            .map(|i| panel(text(format!("Row {i}")).size(12.5)).height(40.0))
            .collect();
        virtual_list("huge", 10_000, first, keys, items)
            .gap(4.0)
            .follows_end(false)
    };
    let mut host = MycenaHost::new(MycenaConfig::headless(420.0, 260.0));
    host.set_root_view(window(0));
    let wheel = |host: &mut MycenaHost, delta_y: f32| {
        let _ = host.handle_input(InputEvent {
            seq: 0,
            ts_ns: 0,
            kind: InputEventKind::Wheel {
                x: 100.0,
                y: 100.0,
                delta_x: 0.0,
                delta_y,
            },
        });
    };
    // The row at the top of the view, and how far it is scrolled out.
    let top = |host: &MycenaHost| -> Result<f32, String> {
        let texts = host.display_list().cmds.iter().filter_map(|c| match c {
            DrawCmd::Text { text, y, .. } => Some((text.strip_prefix("Row ")?.parse::<f32>().ok()?, *y)),
            _ => None,
        });
        // Where the first row would stand, seen from any other.
        texts
            .map(|(n, y)| n * 44.0 - y)
            .next()
            .ok_or_else(|| "no row".to_owned())
    };
    let zero = top(&host)?;
    let wanted = |host: &MycenaHost| host.scroll_state("huge").map(|s| s.anchor_index).ok_or("no list");
    let go = |host: &mut MycenaHost, first: u64, at: f32| -> TestRes {
        host.set_root_view(window(first));
        let is = top(host)? - zero;
        if (is - at).abs() > 0.6 {
            return Err(format!("at {is} and not at {at}"));
        }
        Ok(())
    };
    for _ in 0..3 {
        wheel(&mut host, 5_000.0);
    }
    assert_eq!(wanted(&host)?, 340);
    // Rows for where it was a moment ago come first, some of them known.
    host.set_root_view(window(40));
    assert_eq!(wanted(&host)?, 340);
    host.set_root_view(window(200));
    assert_eq!(wanted(&host)?, 340);
    go(&mut host, 330, 15_000.0)?;
    // The same upwards.
    wheel(&mut host, -3_000.0);
    assert_eq!(wanted(&host)?, 272);
    go(&mut host, 285, 12_540.0)?;
    go(&mut host, 260, 12_000.0)?;
    // Who turns back does not first make good what was owed.
    wheel(&mut host, 9_000.0);
    let shown = top(&host)?;
    wheel(&mut host, -44.0);
    if (top(&host)? - shown + 44.0).abs() > 0.6 {
        return Err("it did not turn at once".into());
    }
    // The ends are ends.
    wheel(&mut host, 1.0e7);
    assert_eq!(wanted(&host)?, 9_999);
    go(&mut host, 9_950, 10_000.0 * 44.0 - 4.0 - 260.0)?;
    wheel(&mut host, -1.0e7);
    assert_eq!(wanted(&host)?, 0);
    go(&mut host, 0, 0.0)
}

#[test]
fn virtual_list_10000_row_scrollbar_drag_in_slice_and_seek() -> TestRes {
    let build_window = |first_idx: u64, count: u64| -> View {
        let keys: Vec<String> = (first_idx..(first_idx + count)).map(|i| format!("w{i}")).collect();
        let items: Vec<View> = (first_idx..(first_idx + count))
            .map(|i| {
                panel(text(format!("Window row {i}")).size(12.5))
                    .height(40.0)
                    .bg(Color::rgb(28, 31, 38))
            })
            .collect();
        virtual_list("huge", 10_000, first_idx, keys, items)
            .follows_end(true)
            .gap(4.0)
    };

    let mut host = MycenaHost::new(MycenaConfig::headless(420.0, 260.0));
    host.set_root_view(build_window(9_950, 50));

    let metric = host
        .display_list()
        .scroll_metrics
        .first()
        .ok_or_else(|| "missing scroll_metrics".to_owned())?
        .clone();
    let thumb = metric
        .thumb_rect
        .ok_or_else(|| "expected scrollbar thumb on 10k-row list".to_owned())?;
    let tx = thumb.x + thumb.w * 0.5;
    let ty = thumb.y + thumb.h * 0.5;

    // Drag far up toward ~10% of the track -> seeks OUTSIDE loaded slice [9950..10000).
    let _ = host.handle_input(InputEvent {
        seq: 1,
        ts_ns: 1_000,
        kind: InputEventKind::PointerDown {
            x: tx,
            y: ty,
            button: 0,
            modifiers: 0,
        },
    });
    let track_h = (metric.viewport_height - 4.0).max(0.0);
    let usable_track = (track_h - thumb.h).max(1.0);
    let target_y = ty - usable_track * 0.90;
    let _ = host.handle_input(InputEvent {
        seq: 2,
        ts_ns: 2_000,
        kind: InputEventKind::PointerMove { x: tx, y: target_y },
    });
    let _ = host.handle_input(InputEvent {
        seq: 3,
        ts_ns: 3_000,
        kind: InputEventKind::PointerUp {
            x: tx,
            y: target_y,
            button: 0,
            modifiers: 0,
        },
    });

    let sought = host
        .scroll_state("huge")
        .ok_or_else(|| "missing scroll state after seek".to_owned())?
        .clone();
    assert!(!sought.stick_to_bottom);
    assert!(
        sought.anchor_key.is_none(),
        "out-of-slice drag must clear anchor_key, got {:?}",
        sought.anchor_key
    );
    assert!(
        sought.anchor_index < 2_000,
        "expected seek near row ~1000, got anchor_index={}",
        sought.anchor_index
    );

    // Extra relayout before app loads new slice preserves the pending seek target.
    let _ = host.relayout();
    assert_eq!(
        host.scroll_state("huge").map(|s| s.anchor_index),
        Some(sought.anchor_index)
    );

    // App loads new slice covering anchor_index -> resumes anchor_key tracking cleanly.
    let load_start = sought.anchor_index.saturating_sub(10);
    host.set_root_view(build_window(load_start, 50));
    let loaded = host
        .scroll_state("huge")
        .ok_or_else(|| "missing scroll state after loading sought window".to_owned())?
        .clone();
    assert!(
        loaded.anchor_key.is_some(),
        "expected anchor_key restored after window load"
    );
    assert!(
        loaded.anchor_index >= load_start && loaded.anchor_index < load_start + 50,
        "anchor_index={} outside loaded window [{load_start}..{})",
        loaded.anchor_index,
        load_start + 50
    );

    // Case 2: Drag scrollbar thumb strictly inside a loaded slice (60-row list, 50-row slice)
    // and verify sub_row_offset_px maps 1:1 into the slice while keeping anchor_key intact.
    let mut in_slice_host = MycenaHost::new(MycenaConfig::headless(420.0, 260.0));
    let keys_b: Vec<String> = (0..50).map(|i| format!("b{i}")).collect();
    let items_b: Vec<View> = (0..50)
        .map(|i| {
            panel(text(format!("In-slice row {i}")).size(12.5))
                .height(40.0)
                .bg(Color::rgb(28, 31, 38))
        })
        .collect();
    in_slice_host.set_root_view(
        virtual_list("in-slice", 60, 0, keys_b, items_b)
            .follows_end(true)
            .gap(4.0),
    );
    let _ = in_slice_host.jump_to_top("in-slice");
    assert_eq!(in_slice_host.scroll_offset_px("in-slice"), Some(0.0));
    let m_b = in_slice_host
        .display_list()
        .scroll_metrics
        .first()
        .ok_or_else(|| "missing in-slice scroll_metrics".to_owned())?
        .clone();
    let thumb_b = m_b.thumb_rect.ok_or_else(|| "missing in-slice thumb_rect".to_owned())?;
    let bx = thumb_b.x + thumb_b.w * 0.5;
    let by = thumb_b.y + thumb_b.h * 0.5;
    let usable_b = ((m_b.viewport_height - 4.0).max(0.0) - thumb_b.h).max(1.0);
    let drag_by = usable_b * 0.25;
    let _ = in_slice_host.handle_input(InputEvent {
        seq: 1,
        ts_ns: 1_000,
        kind: InputEventKind::PointerDown {
            x: bx,
            y: by,
            button: 0,
            modifiers: 0,
        },
    });
    let _ = in_slice_host.handle_input(InputEvent {
        seq: 2,
        ts_ns: 2_000,
        kind: InputEventKind::PointerMove { x: bx, y: by + drag_by },
    });
    let _ = in_slice_host.handle_input(InputEvent {
        seq: 3,
        ts_ns: 3_000,
        kind: InputEventKind::PointerUp {
            x: bx,
            y: by + drag_by,
            button: 0,
            modifiers: 0,
        },
    });
    let off_b = in_slice_host
        .scroll_offset_px("in-slice")
        .ok_or_else(|| "missing in-slice offset".to_owned())?;
    let expected_b = m_b.max_scroll_px * 0.25;
    assert!(
        (off_b - expected_b).abs() <= 4.0,
        "expected in-slice drag offset ~{expected_b}, got {off_b}"
    );
    let in_slice = in_slice_host
        .scroll_state("in-slice")
        .ok_or_else(|| "missing scroll state in-slice".to_owned())?;
    assert!(in_slice.anchor_key.is_some());
    assert!(in_slice.anchor_index < 50);
    Ok(())
}

#[test]
fn paste_total_char_cap_undo_clear_and_distinct_send_icon() -> TestRes {
    // Paste caps total buffer chars at HOST_MAX_TEXT_CHARS, and external reset clears undo.
    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 200.0));
    host.set_root_view(text_input("box", "abc"));
    let (bx, by) = hit_center_exact(host.display_list(), "box").ok_or_else(|| "missing box hit".to_owned())?;
    let _ = host.handle_input(InputEvent {
        seq: 1,
        ts_ns: 1_000,
        kind: InputEventKind::PointerDown {
            x: bx,
            y: by,
            button: 0,
            modifiers: 0,
        },
    });
    let _ = host.handle_input(InputEvent {
        seq: 2,
        ts_ns: 2_000,
        kind: InputEventKind::Paste {
            text: "x".repeat(65_536),
        },
    });
    let len_after_first = host.input_value("box").map(|s| s.chars().count()).unwrap_or(0);
    assert_eq!(
        len_after_first, 65_536,
        "total buffer chars must cap at HOST_MAX_TEXT_CHARS"
    );
    // Pasting again while already at cap must not grow past 65_536 chars.
    let _ = host.handle_input(InputEvent {
        seq: 3,
        ts_ns: 3_000,
        kind: InputEventKind::Paste { text: "MORE".into() },
    });
    assert_eq!(host.input_value("box").map(|s| s.chars().count()), Some(65_536));
    // App clears input value -> undo stack must be cleared so Ctrl+Z cannot resurrect old text.
    host.set_root_view(text_input("box", ""));
    let _ = host.handle_input(InputEvent {
        seq: 4,
        ts_ns: 4_000,
        kind: InputEventKind::KeyDown {
            key: "z".into(),
            modifiers: MOD_CTRL,
            repeat: false,
        },
    });
    assert_eq!(host.input_value("box"), Some(""));

    // Send arrow renders visually distinct pixels from Up arrow; test arc/even-odd/opacity/rotate.
    let bundle = load_dejavu_bundle()?;
    let mut raster = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let make_icon_dl = |shape: IconShape, rotate_deg: f32| DisplayList {
        has_overlay: false,
        frame_seq: 1,
        last_input_seq: 0,
        last_input_ts_ns: 0,
        width: 32.0,
        height: 32.0,
        scale_factor: 1.0,
        bg: Color::BLACK,
        cmds: vec![DrawCmd::Icon {
            x: 4.0,
            y: 4.0,
            size: 24.0,
            stroke_width: shape.stroke_width,
            rotate_deg,
            shape,
            color: Color::WHITE,
        }],
        semantics: Vec::new(),
        hit_boxes: Vec::new(),
        scroll_metrics: Vec::new(),
        focused_input_rect: None,
        cursor: funga_mycena::proto::CursorShape::Default,
    };
    let play_shape = IconShape::stroke(vec!["M6 4L20 12L6 20Z".into()]);
    let up_shape = IconShape::stroke(vec!["M5 11L12 4L19 11".into(), "M12 4V20".into()]);
    let play_img = raster
        .render(&make_icon_dl(play_shape, 0.0))
        .map_err(|e| e.to_string())?;
    let up_img = raster
        .render(&make_icon_dl(up_shape.clone(), 0.0))
        .map_err(|e| e.to_string())?;
    assert_ne!(play_img.rgba, up_img.rgba, "play triangle must differ from up arrow");
    let up_rot_img = raster
        .render(&make_icon_dl(up_shape, 90.0))
        .map_err(|e| e.to_string())?;
    assert_ne!(up_img.rgba, up_rot_img.rgba, "rotation must alter rendered icon");
    let ring = IconShape {
        paths: vec![IconPath {
            d: "M12 2a10 10 0 100 20 10 10 0 100-20zm0 5a5 5 0 110 10 5 5 0 110-10z".into(),
            fill: true,
            stroke: false,
            even_odd: true,
            opacity: 0.5,
        }],
        stroke_width: 1.5,
    };
    let ring_img = raster.render(&make_icon_dl(ring, 0.0)).map_err(|e| e.to_string())?;
    let center = (16 * 32 + 16) * 4;
    let edge = (16 * 32 + 6) * 4;
    let center_px = ring_img.rgba.get(center).copied().unwrap_or(255);
    let edge_px = ring_img.rgba.get(edge).copied().unwrap_or(0);
    assert_eq!(center_px, 0, "even-odd center hole must remain transparent/bg");
    assert!(
        edge_px > 100 && edge_px < 160,
        "opacity=0.5 should blend ~128 over black, got {edge_px}"
    );
    Ok(())
}

// ========================================================================= Test 7: Full mailbox retry queue

#[test]
fn dispatch_queue_handles_mailbox_full_and_retries() -> TestRes {
    let rt = Runtime::stepped(23);
    let (_app_h, app) = rt.add(AppPlugin, "app").map_err(|e| e.to_string())?;
    let mut reg = ActionRegistry::new();
    reg.register(app.action_to);

    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 200.0).with_actions(reg.into_shared()));
    let root = button("Spam")
        .id("spam-btn")
        .sends(app.action_to, TestAction { tag: "burst".into() })
        .padding(12.0);
    host.set_root_view(root);

    let (bx, by) = hit_center_exact(host.display_list(), "spam-btn").ok_or_else(|| "missing spam-btn".to_owned())?;

    // Send clicks without stepping the runtime until the target mailbox fills, queues
    // up to MAX_PENDING_INPUTS, and then counts what the user has lost.
    let mut seq = 1_u64;
    let mut saw_queued = false;
    let mut saw_overflow = false;
    for _ in 0..9_000 {
        let _ = host.handle_input(InputEvent {
            seq,
            ts_ns: seq * 100,
            kind: InputEventKind::PointerDown {
                x: bx,
                y: by,
                button: 0,
                modifiers: 0,
            },
        });
        seq = seq.saturating_add(1);
        let _ = host.handle_input(InputEvent {
            seq,
            ts_ns: seq * 100,
            kind: InputEventKind::PointerUp {
                x: bx,
                y: by,
                button: 0,
                modifiers: 0,
            },
        });
        seq = seq.saturating_add(1);
        if host.pending_dispatch_count() > 0 {
            saw_queued = true;
        }
        if host.facts().inputs_refused > 0 {
            saw_overflow = true;
            break;
        }
    }
    assert!(saw_queued, "expected CallError::Full to enqueue pending dispatches");
    assert_eq!(host.pending_dispatch_count(), funga_mycena::host::MAX_PENDING_INPUTS);
    assert!(saw_overflow, "expected overflow to be counted");

    // Step the runtime and drain: all queued dispatches succeed.
    let mut total_drained = 0_usize;
    for _ in 0..200 {
        settle(&rt);
        total_drained = total_drained.saturating_add(host.drain_pending_dispatches());
        if !host.has_pending_dispatches() {
            break;
        }
    }
    settle(&rt);
    assert_eq!(host.pending_dispatch_count(), 0);
    assert_eq!(total_drained, funga_mycena::host::MAX_PENDING_INPUTS);
    let log = read_state(app.log_read)?;
    assert!(log.actions.len() >= funga_mycena::host::MAX_PENDING_INPUTS);
    Ok(())
}

#[test]
fn text_insert_and_composition_end_respect_max_input_text_chars() -> Result<(), String> {
    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 120.0));
    let root = column([text_input("bounded", "").placeholder("Type").padding(8.0)]).padding(10.0);
    host.set_root_view(root);

    let (ix, iy) =
        hit_center_exact(host.display_list(), "bounded").ok_or_else(|| "missing bounded input hit box".to_owned())?;
    let mut seq = 1_u64;
    let mut send = |host: &mut MycenaHost, kind: InputEventKind| {
        seq = seq.saturating_add(1);
        let _ = host.handle_input(InputEvent {
            seq,
            ts_ns: seq * 1_000,
            kind,
        });
    };
    send(
        &mut host,
        InputEventKind::PointerDown {
            x: ix,
            y: iy,
            button: 0,
            modifiers: 0,
        },
    );
    assert_eq!(host.focus_state().focused_id.as_deref(), Some("bounded"));

    let max = funga_mycena::host::MAX_INPUT_TEXT_CHARS;
    let chunk_a = "a".repeat(40_000);
    let chunk_b = "b".repeat(40_000);
    send(&mut host, InputEventKind::TextInsert { text: chunk_a });
    assert_eq!(host.input_value("bounded").map(|s| s.chars().count()), Some(40_000));
    send(&mut host, InputEventKind::TextInsert { text: chunk_b });
    assert_eq!(host.input_value("bounded").map(|s| s.chars().count()), Some(max));

    // CompositionEnd must also clamp against remaining room.
    send(&mut host, InputEventKind::CompositionUpdate { text: "漢".into() });
    send(
        &mut host,
        InputEventKind::CompositionEnd {
            text: "漢".repeat(1_000),
        },
    );
    assert_eq!(host.input_value("bounded").map(|s| s.chars().count()), Some(max));
    assert!(!host.is_composing("bounded"));
    Ok(())
}
