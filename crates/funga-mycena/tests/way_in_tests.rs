//! Stepped and runtime tests for Mycena's high-level `Component`, `Ui`, `testing::App`,
//! system theme following, and clean shutdown via `end_watch`.

#[path = "../examples/counter.rs"]
mod counter_example;

#[path = "../examples/todo.rs"]
mod todo_example;

use funga_mycena::{ChildSlot, ColorScheme, Component, Theme, Ui, View, button, column, row, testing::App, text};
use funga_stroma::{Config, In, Key, Message, Out, Runtime, Setup, SetupError, State, To, Watch};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

type TestRes = Result<(), String>;

#[test]
fn counter_example_steps_cleanly_without_a_window() -> TestRes {
    let mut app = App::builder()
        .size(320, 220)
        .mount(counter_example::Counter)
        .map_err(|e| e.to_string())?;

    assert!(app.has_text("0"), "initial text: {:?}", app.texts());
    app.press("+").map_err(|e| e.to_string())?;
    assert!(app.has_text("1"), "after first +: {:?}", app.texts());
    app.press("+").map_err(|e| e.to_string())?;
    assert!(app.has_text("2"), "after second +: {:?}", app.texts());
    app.press("-").map_err(|e| e.to_string())?;
    assert!(app.has_text("1"), "after -: {:?}", app.texts());
    app.press("-").map_err(|e| e.to_string())?;
    app.press("-").map_err(|e| e.to_string())?;
    assert!(app.has_text("-1"), "after two more -: {:?}", app.texts());
    Ok(())
}

#[test]
fn todo_example_adds_toggles_and_clears_across_child_components() -> TestRes {
    let mut app = App::builder()
        .size(480, 560)
        .mount(todo_example::TodoApp)
        .map_err(|e| e.to_string())?;

    assert!(app.has_text("No tasks yet."), "initial: {:?}", app.texts());
    assert!(app.has_text("Open: 0"));
    assert!(app.has_text("Done: 0"));
    assert!(!app.has_text("Clear done"));

    // Add first task using the Add button inside the TaskEntry child component.
    app.focus("entry/todo-input").map_err(|e| e.to_string())?;
    app.type_text("Buy milk").map_err(|e| e.to_string())?;
    app.press("Add").map_err(|e| e.to_string())?;
    assert!(app.has_text("[ ] Buy milk"), "texts: {:?}", app.texts());
    assert!(app.has_text("Open: 1"));
    assert!(app.has_text("Done: 0"));

    // Add second task by pressing Enter in the text input.
    app.focus("entry/todo-input").map_err(|e| e.to_string())?;
    app.type_text("Write tests").map_err(|e| e.to_string())?;
    app.key("Enter").map_err(|e| e.to_string())?;
    assert!(app.has_text("[ ] Write tests"), "texts: {:?}", app.texts());
    assert!(app.has_text("Open: 2"));

    // Toggle the first task by its id; the "done" SummaryBadge child component updates and
    // reveals its Clear done button.
    app.press("task-0").map_err(|e| e.to_string())?;
    assert!(app.has_text("[x] Buy milk"), "texts: {:?}", app.texts());
    assert!(app.has_text("Open: 1"));
    assert!(app.has_text("Done: 1"));
    assert!(app.has_text("Clear done"));

    // Press Clear done in the child component to notify the parent via typed message.
    app.press("Clear done").map_err(|e| e.to_string())?;
    assert!(!app.contains_text("Buy milk"), "texts: {:?}", app.texts());
    assert!(app.has_text("[ ] Write tests"));
    assert!(app.has_text("Open: 1"));
    assert!(app.has_text("Done: 0"));
    Ok(())
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "todo_refusal/Hold@1")]
struct HoldAdds(bool);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "todo_refusal/SetHold@1", reply = ())]
struct SetHold(bool);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "todo_refusal/Recorded@1")]
struct RecordedTasks(Vec<String>);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "todo_refusal/Record@1", reply = ())]
struct RecordTask(String);

fn on_set_hold(m: In<SetHold>, hold: &mut HoldAdds) {
    hold.0 = m.0;
}

fn on_record_task(m: In<RecordTask>, recorded: &mut RecordedTasks) {
    recorded.0.push(m.into_inner().0);
}

async fn slow_add_task(m: In<todo_example::AddTask>, hold: funga_stroma::Read<HoldAdds>, record: To<RecordTask>) {
    if hold.get().ok().flatten().is_some_and(|h| h.0) {
        let _ = funga_stroma::sleep(Duration::from_secs(10)).await;
    }
    let _ = record.try_send(RecordTask(m.into_inner().0));
}

#[derive(Clone, funga_stroma::Face)]
struct RefusalHarnessFace {
    add: To<todo_example::AddTask>,
    set_hold: To<SetHold>,
    recorded: funga_stroma::Read<RecordedTasks>,
}

struct RefusalHarness;

impl Component for RefusalHarness {
    type Face = RefusalHarnessFace;

    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<RefusalHarnessFace, SetupError> {
        let hold = ui.state_with(HoldAdds(true), s);
        let set_hold = ui.message::<SetHold>(s);
        s.group(hold).on(set_hold, on_set_hold);

        let recorded = ui.state::<RecordedTasks>(s);
        let record = ui.message::<RecordTask>(s);
        s.group(recorded).on(record, on_record_task);

        let add = s.message_with::<todo_example::AddTask>(
            (),
            funga_stroma::Queue {
                places: 1,
                bytes: 4_096,
            },
        );
        s.actor(slow_add_task, (add, hold.read_only(), record));

        let entry = ui.mount(todo_example::TaskEntry { on_add: add }, "entry", s)?;
        ui.static_view(column([entry.slot.view()]).padding(12.0));
        Ok(RefusalHarnessFace {
            add,
            set_hold,
            recorded: recorded.read_only(),
        })
    }
}

#[test]
fn todo_entry_keeps_draft_on_refusal_and_retries() -> TestRes {
    let mut app = App::builder()
        .size(480, 200)
        .mount(RefusalHarness)
        .map_err(|e| e.to_string())?;

    // First message occupies the sleeping actor; second fills the 1-place queue.
    app.face()
        .add
        .try_send(todo_example::AddTask("in-flight".into()))
        .map_err(|e| e.to_string())?;
    app.settle();
    app.face()
        .add
        .try_send(todo_example::AddTask("queued".into()))
        .map_err(|e| e.to_string())?;

    app.focus("entry/todo-input").map_err(|e| e.to_string())?;
    app.type_text("Buy milk").map_err(|e| e.to_string())?;

    // Add button while queue is full: draft stays and a retryable error appears.
    app.press("Add").map_err(|e| e.to_string())?;
    assert!(app.has_text("Buy milk"), "draft lost on Add refusal: {:?}", app.texts());
    assert!(
        app.contains_text("try again"),
        "expected refusal error after Add: {:?}",
        app.texts()
    );

    // Enter while queue is full: draft still stays and error remains visible.
    app.focus("entry/todo-input").map_err(|e| e.to_string())?;
    app.key("Enter").map_err(|e| e.to_string())?;
    assert!(
        app.has_text("Buy milk"),
        "draft lost on Enter refusal: {:?}",
        app.texts()
    );
    assert!(
        app.contains_text("try again"),
        "expected refusal error after Enter: {:?}",
        app.texts()
    );

    // Editing clears the error and preserves the updated draft.
    app.key("End").map_err(|e| e.to_string())?;
    app.type_text(" now").map_err(|e| e.to_string())?;
    assert!(app.has_text("Buy milk now"), "expected edited draft: {:?}", app.texts());
    assert!(
        !app.contains_text("try again"),
        "expected error cleared on edit: {:?}",
        app.texts()
    );

    // Release the hold and advance past the sleep so the queue drains, then retry.
    app.face()
        .set_hold
        .try_send(SetHold(false))
        .map_err(|e| e.to_string())?;
    app.advance(Duration::from_secs(10));
    app.press("Add").map_err(|e| e.to_string())?;
    assert!(
        !app.has_text("Buy milk now"),
        "expected draft cleared after retry: {:?}",
        app.texts()
    );
    assert!(
        !app.contains_text("try again"),
        "unexpected error after retry: {:?}",
        app.texts()
    );
    let recorded = app
        .face()
        .recorded
        .get()
        .map_err(|e| e.to_string())?
        .unwrap_or_default();
    assert_eq!(
        recorded.0,
        vec!["in-flight".to_owned(), "queued".to_owned(), "Buy milk now".to_owned()]
    );
    Ok(())
}

// ---- Component mounted twice inside a parent, passing config down and typed messages up

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "dual/ChildCount@1", key = Key)]
struct ChildCount(i32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "dual/ChildBump@1", key = Key, reply = ())]
struct ChildBump(i32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "dual/ParentHeard@1", reply = ())]
struct ParentHeard {
    delta: i32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "dual/ParentSummary@1")]
struct ParentSummary {
    total: i32,
    events: u32,
}

#[derive(Clone)]
struct ChildMeta {
    name: String,
}

struct ReusableCounter {
    name: String,
    initial: i32,
    on_change: To<ParentHeard>,
}

fn on_child_bump(m: In<ChildBump>, count: &mut ChildCount, notify: To<ParentHeard>) {
    count.0 += m.0;
    let _ = notify.try_send(ParentHeard { delta: m.0 });
}

fn child_counter_view(count: Watch<ChildCount>, bump: To<ChildBump>, meta: Config<ChildMeta>) -> Out<View> {
    Out(row([
        text(format!("{}: {}", meta.name, count.0)),
        button("-")
            .id(format!("{}-minus", meta.name))
            .sends(bump, ChildBump(-1)),
        button("+").id(format!("{}-plus", meta.name)).sends(bump, ChildBump(1)),
    ])
    .gap(8))
}

impl Component for ReusableCounter {
    type Face = ();

    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let count = ui.state_with(ChildCount(self.initial), s);
        let bump = ui.message::<ChildBump>(s);
        s.group(count).on_with(bump, on_child_bump, (self.on_change,));
        ui.view(
            child_counter_view,
            (count.read_only(), bump, ChildMeta { name: self.name }),
            s,
        );
        Ok(())
    }
}

struct DualCounters;

fn on_parent_heard(m: In<ParentHeard>, summary: &mut ParentSummary) {
    summary.total += m.delta;
    summary.events += 1;
}

#[derive(Clone)]
struct DualSlots {
    left: ChildSlot,
    right: ChildSlot,
}

fn dual_view(summary: Watch<ParentSummary>, slots: Config<DualSlots>) -> Out<View> {
    Out(column([
        text(format!("Total: {} ({} updates)", summary.total, summary.events)),
        slots.left.view(),
        slots.right.view(),
    ])
    .gap(10)
    .padding(12.0))
}

impl Component for DualCounters {
    type Face = ();

    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let summary = ui.state_with(ParentSummary { total: 30, events: 0 }, s);
        let heard = ui.message::<ParentHeard>(s);
        s.group(summary).on(heard, on_parent_heard);

        // Same component type mounted twice with distinct names: slots and messages never collide.
        let left = ui.mount(
            ReusableCounter {
                name: "left".to_owned(),
                initial: 10,
                on_change: heard,
            },
            "left",
            s,
        )?;
        let right = ui.mount(
            ReusableCounter {
                name: "right".to_owned(),
                initial: 20,
                on_change: heard,
            },
            "right",
            s,
        )?;

        let slots = DualSlots {
            left: left.slot,
            right: right.slot,
        };
        ui.view(dual_view, (summary.read_only(), slots), s);
        Ok(())
    }
}

#[test]
fn same_component_mounted_twice_does_not_collide_and_reports_to_parent() -> TestRes {
    let mut app = App::new(DualCounters).map_err(|e| e.to_string())?;
    assert!(app.has_text("Total: 30 (0 updates)"), "{:?}", app.texts());
    assert!(app.has_text("left: 10"));
    assert!(app.has_text("right: 20"));

    app.press("left/left-plus").map_err(|e| e.to_string())?;
    assert!(app.has_text("left: 11"), "{:?}", app.texts());
    assert!(app.has_text("right: 20"));
    assert!(app.has_text("Total: 31 (1 updates)"));

    app.press("right/right-plus").map_err(|e| e.to_string())?;
    app.press("right/right-plus").map_err(|e| e.to_string())?;
    assert!(app.has_text("left: 11"));
    assert!(app.has_text("right: 22"));
    assert!(app.has_text("Total: 33 (3 updates)"));

    app.press("left/left-minus").map_err(|e| e.to_string())?;
    assert!(app.has_text("left: 10"));
    assert!(app.has_text("right: 22"));
    assert!(app.has_text("Total: 32 (4 updates)"));
    Ok(())
}

// ---- Stepping time with timers in testing::App

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "timer-test/Status@1")]
struct TimerStatus(bool);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "timer-test/Done@1", reply = ())]
struct TimerDone;

struct DelayedBanner;

fn on_timer_done(_: In<TimerDone>, status: &mut TimerStatus) {
    status.0 = true;
}

fn banner_view(status: Watch<TimerStatus>) -> Out<View> {
    Out(text(if status.0 { "Finished" } else { "Working..." }))
}

impl Component for DelayedBanner {
    type Face = ();

    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let status = ui.state::<TimerStatus>(s);
        let done = ui.message::<TimerDone>(s);
        s.group(status).on(done, on_timer_done);
        let _ = s.after(Duration::from_millis(250), done, TimerDone);
        ui.view(banner_view, (status.read_only(),), s);
        Ok(())
    }
}

#[test]
fn stepped_app_advances_time_for_component_timers() -> TestRes {
    let mut app = App::new(DelayedBanner).map_err(|e| e.to_string())?;
    assert!(app.has_text("Working..."), "{:?}", app.texts());

    app.advance(Duration::from_millis(100));
    assert!(app.has_text("Working..."), "should not fire early: {:?}", app.texts());

    app.advance(Duration::from_millis(200));
    assert!(app.has_text("Finished"), "should fire after 250ms: {:?}", app.texts());
    Ok(())
}

// ---- Theme follows system colour scheme unless overridden

#[test]
fn theme_follows_system_color_scheme_unless_pinned() -> TestRes {
    let mut following = App::builder()
        .size(320, 220)
        .mount(counter_example::Counter)
        .map_err(|e| e.to_string())?;
    assert_eq!(following.display_list().bg, Theme::dark().bg);

    following
        .set_color_scheme(ColorScheme::Light)
        .map_err(|e| e.to_string())?;
    assert_eq!(following.display_list().bg, Theme::light().bg);

    following
        .set_color_scheme(ColorScheme::Dark)
        .map_err(|e| e.to_string())?;
    assert_eq!(following.display_list().bg, Theme::dark().bg);

    // Explicit `.theme(...)` override ignores system colour scheme changes.
    let mut pinned = App::builder()
        .size(320, 220)
        .theme(Theme::light())
        .mount(counter_example::Counter)
        .map_err(|e| e.to_string())?;
    assert_eq!(pinned.display_list().bg, Theme::light().bg);

    pinned.set_color_scheme(ColorScheme::Dark).map_err(|e| e.to_string())?;
    assert_eq!(pinned.display_list().bg, Theme::light().bg);
    Ok(())
}

// ---- Closing ends the runtime via end_watch so plugins finish cleanup

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "shutdown-test/Alive@1")]
struct Alive(bool);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "shutdown-test/Ping@1", reply = ())]
struct Ping;

#[derive(Clone)]
struct CleanupLocal(#[allow(dead_code)] Arc<CleanupFlag>);

struct CleanupFlag(Arc<AtomicBool>);

impl Drop for CleanupFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct CleanupComponent {
    cleaned: Arc<AtomicBool>,
}

fn on_ping(_: In<Ping>, alive: &mut Alive, _loc: funga_stroma::Local<CleanupLocal>) {
    alive.0 = true;
}

impl Component for CleanupComponent {
    type Face = ();

    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let alive = ui.state::<Alive>(s);
        let ping = ui.message::<Ping>(s);
        let guard = CleanupLocal(Arc::new(CleanupFlag(self.cleaned)));
        s.group(alive).local(guard).on(ping, on_ping);
        ui.static_view(text("Ready"));
        Ok(())
    }
}

#[test]
fn runtime_shutdown_via_end_watch_waits_for_plugin_cleanup() -> TestRes {
    let cleaned = Arc::new(AtomicBool::new(false));
    let rt = Runtime::builder().build();
    let actions = funga_mycena::ActionRegistry::new().into_shared();
    let (_ui_h, face) = rt
        .add(
            funga_mycena::MycenaPlugin::new(
                funga_mycena::MycenaConfig::headless(320.0, 200.0).with_actions(actions.clone()),
            ),
            "mycena",
        )
        .map_err(|e| e.to_string())?;

    struct MountRoot {
        cleaned: Arc<AtomicBool>,
        face: funga_mycena::MycenaFace,
        actions: funga_mycena::ActionRegistryHandle,
    }
    impl funga_stroma::Plugin for MountRoot {
        type Face = ();
        fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
            let theme = s.state_with::<Theme>((), Theme::dark()).read_only();
            Ui::mount_root(
                CleanupComponent { cleaned: self.cleaned },
                &self.face,
                self.actions,
                theme,
                s,
            )
        }
    }

    let (_root_h, ()) = rt
        .add(
            MountRoot {
                cleaned: Arc::clone(&cleaned),
                face,
                actions,
            },
            "root",
        )
        .map_err(|e| e.to_string())?;

    assert!(!cleaned.load(Ordering::SeqCst));
    let end = rt.end_watch();
    drop(rt);
    assert!(end.wait(Duration::from_secs(5)), "runtime did not finish within 5s");
    assert!(
        cleaned.load(Ordering::SeqCst),
        "plugin cleanup guard must run before end_watch returns"
    );
    Ok(())
}

#[test]
fn errors_format_readable_debug_messages() {
    let font_err = funga_mycena::FontError::NoSystemFonts {
        missing: "sans-serif or monospace",
        searched: vec!["/empty".to_owned()],
    };
    let font_dbg = format!("{font_err:?}");
    assert!(font_dbg.contains("no system sans-serif or monospace font found"));
    assert!(font_dbg.contains(".fonts(...)"));

    let test_err = funga_mycena::testing::TestError::Font(font_err.clone());
    assert!(format!("{test_err:?}").contains("no system sans-serif or monospace font found"));

    let raster_err = funga_mycena::RasterError::Font(font_err.clone());
    assert!(format!("{raster_err:?}").contains("no system sans-serif or monospace font found"));

    #[cfg(feature = "window")]
    {
        let win_err = funga_mycena::WindowError::Font(font_err);
        let win_dbg = format!("{win_err:?}");
        assert!(win_dbg.contains("no system sans-serif or monospace font found"));
        assert!(win_dbg.contains(".fonts(...)"));
    }
}

#[test]
fn payloads_over_64kib_reach_typed_and_other_plugin_targets_and_untrusted_forbids_text_input() -> TestRes {
    use funga_mycena::{
        ActionRegistry, ActionTarget, BoundedList, InputEvent, InputEventKind, MycenaConfig, MycenaHost, PastedImage,
        SubmitKey, TextEditCmd, TextSubmit, UntrustedViewPayload, View, plugin_slot, text_input,
    };
    use funga_stroma::{Codec, Plugin, Read};

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "test/LargePayloadLog@1")]
    struct LargePayloadLog {
        edits: Vec<usize>,
        submits: Vec<usize>,
        images: Vec<usize>,
    }

    struct ReceiverFace {
        edit: To<TextEditCmd>,
        submit: To<TextSubmit>,
        paste_image: To<PastedImage>,
        log: Read<LargePayloadLog>,
    }

    struct OtherPlugin;

    impl Plugin for OtherPlugin {
        type Face = ReceiverFace;
        fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let log = s.state::<LargePayloadLog>(());
            let edit = s.message::<TextEditCmd>("large-field".to_owned());
            let submit = s.message::<TextSubmit>("large-field".to_owned());
            let paste_image = s.message::<PastedImage>(());
            s.group(log)
                .on(edit, |m: In<TextEditCmd>, st: &mut LargePayloadLog| {
                    st.edits.push(m.value.len());
                })
                .on(submit, |m: In<TextSubmit>, st: &mut LargePayloadLog| {
                    st.submits.push(m.value.len());
                })
                .on(paste_image, |m: In<PastedImage>, st: &mut LargePayloadLog| {
                    st.images.push(m.bytes.len());
                });
            Ok(ReceiverFace {
                edit,
                submit,
                paste_image,
                log: log.read_only(),
            })
        }
    }

    let rt = Runtime::stepped(1);
    let (_h, recv) = rt.add(OtherPlugin, "other").map_err(|e| e.to_string())?;

    let mut reg = ActionRegistry::new();
    reg.register(recv.edit);
    reg.register(recv.submit);
    reg.register(recv.paste_image);
    let actions = reg.into_shared();

    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 300.0).with_actions(actions));

    // Native typed target in another plugin: 65,536 two-byte UTF-8 chars (131,072 bytes > 64 KiB)
    // and a 128 KiB pasted image go through `ActionTarget::with_payload` without hitting the
    // 64 KiB `ActionTarget` wire-decode cap.
    let initial = "é".repeat(65_535);
    let big_image = vec![0xAB_u8; 128 * 1024];

    // Untrusted `PluginSlot` views cannot host `TextInput` at all (`TextInputNotAllowed`).
    let foreign_field = View::from_node(funga_mycena::ViewNode::TextField {
        child: Box::new(text_input("foreign-input", "").root),
        config: funga_mycena::TextFieldConfig {
            on_paste_image: Some(ActionTarget::plugin_action("foreign-paste", Vec::new())),
            ..Default::default()
        },
    });
    let root = funga_mycena::column([
        text_input("large-field", &initial)
            .on_edit(recv.edit)
            .on_submit(recv.submit)
            .on_paste_image(recv.paste_image)
            .submit_key(SubmitKey::Enter),
        plugin_slot(
            "foreign-plug",
            Some(UntrustedViewPayload::new(foreign_field.to_bytes())),
        ),
    ]);
    host.set_root_view(root);

    let _ = host.set_focus(Some("large-field".to_owned()));
    let _ = host.handle_input(InputEvent {
        seq: 1,
        ts_ns: 1_000_000,
        kind: InputEventKind::TextInsert { text: "é".to_owned() },
    });
    let _ = host.handle_input(InputEvent {
        seq: 2,
        ts_ns: 2_000_000,
        kind: InputEventKind::KeyDown {
            key: "Enter".to_owned(),
            modifiers: 0,
            repeat: false,
        },
    });
    let _ = host.handle_input(InputEvent {
        seq: 3,
        ts_ns: 3_000_000,
        kind: InputEventKind::PasteImage {
            target_id: Some("large-field".to_owned()),
            mime: "image/png".to_owned(),
            bytes: BoundedList::try_new(big_image).map_err(|e| e.to_string())?,
            width: 64,
            height: 64,
        },
    });

    let _ = rt.run_until_settled(10_000);
    let got = recv.log.get().map_err(|e| e.to_string())?.unwrap_or_default();
    assert_eq!(
        got.edits,
        vec![131_072],
        "65,536-char UTF-8 edit must reach typed target in another plugin"
    );
    assert_eq!(
        got.submits,
        vec![131_072],
        "65,536-char UTF-8 submit must reach typed target in another plugin"
    );
    assert_eq!(
        got.images,
        vec![128 * 1024],
        "128 KiB PastedImage must reach typed target in another plugin"
    );
    assert_eq!(host.facts().dispatch_failures, 0);
    assert!(
        host.facts()
            .owners
            .get("foreign-plug")
            .is_some_and(|o| o.views_rejected > 0),
        "untrusted PluginSlot TextInput must be rejected: {:?}",
        host.facts().owners
    );
    Ok(())
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "largest-payload/Log@1")]
struct MaxPayloadLog {
    edit_bytes: Vec<usize>,
    submit_bytes: Vec<usize>,
    image_bytes: Vec<usize>,
}

struct MaxPayloadComponent;

impl Component for MaxPayloadComponent {
    type Face = funga_stroma::Read<MaxPayloadLog>;

    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<Self::Face, SetupError> {
        use funga_mycena::host::MAX_INPUT_TEXT_CHARS;
        use funga_mycena::{PastedImage, SubmitKey, TextEditCmd, TextSubmit, text_input};
        let log = ui.state::<MaxPayloadLog>(s);
        let edit = ui.message::<TextEditCmd>(s);
        let submit = ui.message::<TextSubmit>(s);
        let paste_img = ui.message::<PastedImage>(s);
        s.group(log)
            .on(edit, |m: In<TextEditCmd>, st: &mut MaxPayloadLog| {
                st.edit_bytes.push(m.value.len());
            })
            .on(submit, |m: In<TextSubmit>, st: &mut MaxPayloadLog| {
                st.submit_bytes.push(m.value.len());
            })
            .on(paste_img, |m: In<PastedImage>, st: &mut MaxPayloadLog| {
                st.image_bytes.push(m.bytes.len());
            });
        let initial = "😀".repeat(MAX_INPUT_TEXT_CHARS - 1);
        ui.static_view(column([text_input("editor", initial)
            .on_edit(edit)
            .on_submit(submit)
            .on_paste_image(paste_img)
            .submit_key(SubmitKey::Enter)]));
        Ok(log.read_only())
    }
}

#[test]
fn largest_legal_payloads_reach_component_handlers_through_window_input() -> TestRes {
    use funga_mycena::host::MAX_INPUT_TEXT_CHARS;
    use funga_mycena::pictures::{MAX_FILE, PictureCmd, own_pictures};
    use funga_mycena::{
        ActionRegistry, BoundedList, FocusCmd, InputEvent, InputEventKind, MAX_PASTE_IMAGE_BYTES, MycenaConfig,
        MycenaFace, MycenaPlugin,
    };
    use funga_stroma::Plugin;

    struct PicOwner;
    impl Plugin for PicOwner {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            let _ = own_pictures(s, "max-pic");
            Ok(())
        }
    }

    struct RootHost {
        face: MycenaFace,
        actions: funga_mycena::ActionRegistryHandle,
    }
    impl Plugin for RootHost {
        type Face = funga_stroma::Read<MaxPayloadLog>;
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let theme = s.state_with((), Theme::dark()).read_only();
            Ui::mount_root(MaxPayloadComponent, &self.face, self.actions, theme, s)
        }
    }

    let rt = Runtime::stepped(1);
    let actions = ActionRegistry::new().into_shared();
    let (_, face) = rt
        .add(
            MycenaPlugin::new(MycenaConfig::headless(400.0, 300.0).with_actions(actions.clone())),
            "mycena",
        )
        .map_err(|e| e.to_string())?;
    let (_, log) = rt
        .add(RootHost { face, actions }, "root-host")
        .map_err(|e| e.to_string())?;
    let _ = rt.add(PicOwner, "pic-owner").map_err(|e| e.to_string())?;
    let _ = rt.run_until_settled(10_000);

    // Focus the field as a window would, then deliver:
    // 1. Largest legal 4-byte UTF-8 text (65,536 chars = 262,144 bytes) + Enter submit.
    face.focus_cmd
        .try_send(FocusCmd::new("editor"))
        .map_err(|e| e.to_string())?;
    face.raw_input
        .try_send(InputEvent {
            seq: 1,
            ts_ns: 1_000_000,
            kind: InputEventKind::TextInsert {
                text: "😀".to_owned()
            },
        })
        .map_err(|e| e.to_string())?;
    face.raw_input
        .try_send(InputEvent {
            seq: 2,
            ts_ns: 2_000_000,
            kind: InputEventKind::KeyDown {
                key: "Enter".to_owned(),
                modifiers: 0,
                repeat: false,
            },
        })
        .map_err(|e| e.to_string())?;

    // 2. Largest legal pasted image (50 MiB = MAX_PASTE_IMAGE_BYTES) from window InputEvent all the
    //    way through MycenaPlugin into the component's In<PastedImage> handler.
    let max_img = vec![0xA5_u8; MAX_PASTE_IMAGE_BYTES];
    face.raw_input
        .try_send(InputEvent {
            seq: 3,
            ts_ns: 3_000_000,
            kind: InputEventKind::PasteImage {
                target_id: None,
                mime: "image/png".to_owned(),
                bytes: BoundedList::try_new(max_img).map_err(|e| e.to_string())?,
                width: 4096,
                height: 4096,
            },
        })
        .map_err(|e| e.to_string())?;

    // 3. Largest legal PictureCmd::Put (16 MiB = MAX_FILE) admitted by PictureCmd's Queue.
    face.picture_cmd
        .try_send(PictureCmd::Put {
            owner: "max-pic".to_owned(),
            key: "max-pic:big".to_owned(),
            bytes: vec![0_u8; MAX_FILE],
        })
        .map_err(|e| e.to_string())?;

    let _ = rt.run_until_settled(20_000);

    let got = log.get().map_err(|e| e.to_string())?.unwrap_or_default();
    let want_text_bytes = MAX_INPUT_TEXT_CHARS * 4;
    assert_eq!(got.edit_bytes, vec![want_text_bytes], "65,536-char UTF-8 edit");
    assert_eq!(got.submit_bytes, vec![want_text_bytes], "65,536-char UTF-8 submit");
    assert_eq!(
        got.image_bytes,
        vec![MAX_PASTE_IMAGE_BYTES],
        "50 MiB pasted image must reach component handler from raw_input"
    );
    let facts = face.facts.get().map_err(|e| e.to_string())?.unwrap_or_default();
    assert_eq!(facts.dispatch_failures, 0, "unexpected dispatch failures: {facts:?}");
    Ok(())
}

#[test]
fn large_set_views_batch_over_8mib_and_view_encoded_len_match() -> TestRes {
    use funga_mycena::{
        Color, GradientStop, LinearGradient, MycenaConfig, MycenaPlugin, SetView, SetViews, StyleOverride, StyleState,
        TextSpan, rich_text,
    };
    use funga_stroma::Codec;

    // 1. Verify View::encoded_len matches View::to_bytes().len() exactly on a complex view.
    let complex = column([
        rich_text([TextSpan::plain("hello ").bold(), TextSpan::plain("world").italic(true)])
            .id("rt")
            .when(StyleState::Hover, StyleOverride::new().bg(Color::rgb(10, 20, 30))),
        button("Press").id("btn").copies("copied").gradient(LinearGradient::new(
            90.0,
            vec![
                GradientStop::new(0.0, Color::BLACK),
                GradientStop::new(1.0, Color::WHITE),
            ],
        )),
    ])
    .padding(8.0);
    assert_eq!(complex.encoded_len(), Some(complex.to_bytes().len()));

    // 2. Send a > 8 MiB SetViews batch through MycenaPlugin (exceeds Stroma's default 8 MiB queue).
    let rt = Runtime::stepped(1);
    let (_, face) = rt
        .add(MycenaPlugin::new(MycenaConfig::headless(400.0, 300.0)), "mycena")
        .map_err(|e| e.to_string())?;
    let payload = "x".repeat(4_800);
    let mut batch = Vec::with_capacity(2_000);
    for i in 0..2_000 {
        batch.push(SetView::new(format!("frag-{i}"), text(&payload)));
    }
    let msg = SetViews::try_new(batch).map_err(|e| e.to_string())?;
    let wire_len = msg.encoded_len().ok_or("SetViews must report encoded_len")?;
    assert!(
        wire_len > 8 * 1024 * 1024,
        "batch must exceed 8 MiB default limit (got {wire_len} bytes)"
    );
    face.set_views.try_send(msg).map_err(|e| e.to_string())?;
    let _ = rt.run_until_settled(10_000);
    Ok(())
}

// ---- Scoped child ids, removed child cleanup, honest testing::App, and Ui window/copy/focus/scroll commands

struct DynamicParent<F>(F);
impl<F: FnOnce(&mut Ui, &mut Setup) -> Result<Vec<ChildSlot>, SetupError> + 'static> Component for DynamicParent<F> {
    type Face = ();
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let slots = (self.0)(ui, s)?;
        ui.static_view(column(slots.iter().map(ChildSlot::view).collect::<Vec<_>>()));
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "scoped/Draft@1", key = Key)]
struct ScopedDraft(String);

struct ScopedEntry(&'static str);

impl Component for ScopedEntry {
    type Face = ();
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        use funga_mycena::{TextEditCmd, text_input};
        let d = ui.state::<ScopedDraft>(s);
        let edit = ui.message::<TextEditCmd>(s);
        s.group(d).on(edit, |m: In<TextEditCmd>, st: &mut ScopedDraft| {
            st.0 = m.value.clone();
        });
        ui.view(
            |d: Watch<ScopedDraft>, name: Config<String>, edit: To<TextEditCmd>| {
                Out(row([
                    text(format!("{}={}", *name, d.0)),
                    text_input("entry", &d.0).on_edit(edit).width(100.0),
                ]))
            },
            (d.read_only(), self.0.to_owned(), edit),
            s,
        );
        Ok(())
    }
}

#[test]
fn mounted_duplicate_counters_are_isolated_and_duplicate_labels_are_ambiguous() -> TestRes {
    for shown_last in ["second", "first"] {
        let mut app = App::new(DynamicParent(move |ui: &mut Ui, s: &mut Setup| {
            let first = ui.mount(counter_example::Counter, "first", s)?.slot;
            let second = ui.mount(counter_example::Counter, "second", s)?.slot;
            Ok(if shown_last == "second" {
                vec![first, second]
            } else {
                vec![second, first]
            })
        }))
        .map_err(|e| e.to_string())?;
        assert_eq!(app.texts(), ["0", "-", "+", "0", "-", "+"]);
        assert!(app.press("+").is_err(), "duplicate `+` labels must report Ambiguous");
        let plus_rects: Vec<_> = app
            .display_list()
            .hit_boxes
            .iter()
            .filter(|h| {
                app.display_list().cmds.iter().any(|c| match c {
                    funga_mycena::DrawCmd::Text { text, x, y, .. } => {
                        text == "+"
                            && *x >= h.rect.x - 1.0
                            && *x <= h.rect.x + h.rect.w + 1.0
                            && *y >= h.rect.y - 1.0
                            && *y <= h.rect.y + h.rect.h + 1.0
                    }
                    _ => false,
                })
            })
            .map(|h| h.rect)
            .collect();
        assert_eq!(plus_rects.len(), 2);
        let second_plus = plus_rects[1];
        app.press_at(second_plus.x + second_plus.w * 0.5, second_plus.y + second_plus.h * 0.5)
            .map_err(|e| e.to_string())?;
        assert_eq!(app.texts(), ["0", "-", "+", "1", "-", "+"]);
    }
    Ok(())
}

#[test]
fn same_field_id_in_two_children_is_scoped_by_host() -> TestRes {
    let mut app = App::new(DynamicParent(|ui: &mut Ui, s: &mut Setup| {
        Ok(vec![
            ui.mount(ScopedEntry("one"), "one", s)?.slot,
            ui.mount(ScopedEntry("two"), "two", s)?.slot,
        ])
    }))
    .map_err(|e| e.to_string())?;
    app.focus("one/entry").map_err(|e| e.to_string())?;
    app.type_text("x").map_err(|e| e.to_string())?;
    assert!(app.contains_text("one=x") && !app.contains_text("two=x"));
    app.type_text("y").map_err(|e| e.to_string())?;
    assert!(app.contains_text("one=xy"));
    app.focus("two/entry").map_err(|e| e.to_string())?;
    app.type_text("z").map_err(|e| e.to_string())?;
    assert!(app.contains_text("one=xy"));
    assert!(app.contains_text("two=z"));
    Ok(())
}

#[test]
fn child_mount_name_rejects_slashes() {
    let app = App::new(DynamicParent(|ui: &mut Ui, s: &mut Setup| {
        let a = ui.mount(
            DynamicParent(|ui: &mut Ui, s: &mut Setup| Ok(vec![ui.mount(ScopedEntry("inner"), "b", s)?.slot])),
            "a",
            s,
        )?;
        Ok(vec![a.slot, ui.mount(ScopedEntry("forged"), "a/b", s)?.slot])
    }));
    assert!(app.is_err(), "slash in child mount name must be rejected");
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "scoped/DropChild@1", reply = ())]
struct DropChildMsg;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "scoped/DropTick@1")]
struct DropTick(u32);

#[derive(Clone)]
struct HeldChild(Arc<std::sync::Mutex<Option<funga_mycena::ChildHandle>>>, bool);

struct RemovableParent(bool);

impl Component for RemovableParent {
    type Face = ();
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let (h, mounted) = ui.mount_removable(ScopedEntry("child"), "child", s)?;
        let tick = ui.state::<DropTick>(s);
        let go = ui.message::<DropChildMsg>(s);
        s.group(tick)
            .local(HeldChild(Arc::new(std::sync::Mutex::new(Some(h))), self.0))
            .on(
                go,
                |_: In<DropChildMsg>, u: &mut DropTick, held: funga_stroma::Local<HeldChild>| {
                    u.0 += 1;
                    if let Some(h) = held.0.lock().ok().and_then(|mut g| g.take()) {
                        if held.1 { h.remove() } else { drop(h) }
                    }
                },
            );
        ui.view(
            |_: Watch<DropTick>, slot: Config<ChildSlot>, go: To<DropChildMsg>| {
                Out(column([button("drop").sends(go, DropChildMsg), slot.view()]))
            },
            (tick.read_only(), mounted.slot, go),
            s,
        );
        Ok(())
    }
}

#[test]
fn removed_child_is_cleared_on_drop_and_remove() -> TestRes {
    for by_remove in [false, true] {
        let mut app = App::new(RemovableParent(by_remove)).map_err(|e| e.to_string())?;
        assert!(app.contains_text("child="));
        app.focus("child/entry").map_err(|e| e.to_string())?;
        app.type_text("hi").map_err(|e| e.to_string())?;
        assert!(app.contains_text("child=hi"));
        app.press("drop").map_err(|e| e.to_string())?;
        assert!(
            !app.contains_text("child="),
            "child still shown (by_remove={by_remove})"
        );
        assert!(app.focus("child/entry").is_err(), "removed child field still focusable");
        assert!(app.type_text("x").is_err(), "typing after removed child must fail");
    }
    Ok(())
}

struct FixedView(View);
impl Component for FixedView {
    type Face = ();
    fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
        ui.static_view(self.0);
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "testing-honesty/HitPing@1", reply = ())]
struct HitPing;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "testing-honesty/Hits@1")]
struct Hits(u32);

struct PressFixture(fn(To<HitPing>) -> View);
impl Component for PressFixture {
    type Face = funga_stroma::Read<Hits>;
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let hits = ui.state::<Hits>(s);
        let ping = ui.message::<HitPing>(s);
        s.group(hits).on(ping, |_: In<HitPing>, h: &mut Hits| {
            h.0 += 1;
        });
        ui.static_view((self.0)(ping));
        Ok(hits.read_only())
    }
}

#[test]
fn testing_app_reports_non_interactive_disabled_covered_offscreen_and_unfocused_errors() -> TestRes {
    use funga_mycena::{empty, stack};

    let mut plain = App::new(FixedView(column([text("Just words")]))).map_err(|e| e.to_string())?;
    assert!(plain.press("Just words").is_err());
    assert!(plain.type_text("lost").is_err());
    assert!(plain.paste("lost").is_err());

    let mut disabled =
        App::new(FixedView(column([button("Off").copies("no").disabled(true)]))).map_err(|e| e.to_string())?;
    assert!(disabled.press("Off").is_err());

    let mut covered_id = App::new(FixedView(column([stack([
        button("Under").id("under").copies("no"),
        button("In front").copies("yes").width(300.0).height(200.0),
    ])])))
    .map_err(|e| e.to_string())?;
    assert!(covered_id.contains_text("In front"));
    assert!(covered_id.press("Under").is_err());

    let mut covered_anon = App::new(PressFixture(|to| {
        stack([
            button("Under").copies("x").width(300.0).height(200.0),
            button("In front").sends(to, HitPing).width(300.0).height(200.0),
        ])
    }))
    .map_err(|e| e.to_string())?;
    assert!(covered_anon.press("Under").is_err());
    assert_eq!(
        covered_anon
            .face()
            .get()
            .map_err(|e| e.to_string())?
            .unwrap_or_default()
            .0,
        0
    );

    let rows: Vec<View> = (0..60)
        .map(|i| button(format!("b{i}")).copies("x").height(30.0))
        .collect();
    let mut tall = App::builder()
        .size(200, 100)
        .mount(FixedView(column(rows)))
        .map_err(|e| e.to_string())?;
    assert!(!tall.has_text("b59"));
    assert!(tall.has_text_anywhere("b59"));
    assert!(tall.press("b59").is_err());

    let mut offscreen = App::builder()
        .size(200, 100)
        .mount(PressFixture(|to| {
            column([empty().height(900.0), button("Save").sends(to, HitPing)])
        }))
        .map_err(|e| e.to_string())?;
    assert!(offscreen.press("Save").is_err());
    assert_eq!(
        offscreen.face().get().map_err(|e| e.to_string())?.unwrap_or_default().0,
        0
    );
    Ok(())
}

#[test]
fn testing_app_detects_panicking_handlers_and_unregistered_messages() -> TestRes {
    struct Panics;
    impl Component for Panics {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let hits = ui.state::<Hits>(s);
            let ping = ui.message::<HitPing>(s);
            s.group(hits).on(ping, |_: In<HitPing>, h: &mut Hits| {
                h.0 += 1;
                if h.0 > 0 {
                    panic!("the handler failed");
                }
            });
            ui.static_view(column([button("go").sends(ping, HitPing)]));
            Ok(())
        }
    }

    struct ForgotRegister;
    impl Component for ForgotRegister {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let hits = ui.state::<Hits>(s);
            let ping = s.message::<HitPing>(());
            s.group(hits).on(ping, |_: In<HitPing>, h: &mut Hits| {
                h.0 += 1;
            });
            ui.static_view(column([button("go").sends(ping, HitPing)]));
            Ok(())
        }
    }

    let mut p = App::new(Panics).map_err(|e| e.to_string())?;
    assert!(p.press("go").is_err(), "panicking handler must fail press");

    let mut f = App::new(ForgotRegister).map_err(|e| e.to_string())?;
    assert!(f.press("go").is_err(), "unregistered message must fail press");
    Ok(())
}

#[test]
fn ui_window_cmd_copy_text_scoped_focus_scroll_and_testing_input_helpers() -> TestRes {
    use funga_mycena::{
        Color, CopyText, FocusCmd, ScrollAxis, ScrollCmd, StyleOverride, StyleState, TextEditCmd, WindowCmd, scroll,
        text_input,
    };

    struct ChildWithCommands;
    impl Component for ChildWithCommands {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let draft = ui.state::<ScopedDraft>(s);
            let edit = ui.message::<TextEditCmd>(s);
            s.group(draft).on(edit, |m: In<TextEditCmd>, st: &mut ScopedDraft| {
                st.0 = m.value.clone();
            });
            let focus_cmd = ui.focus_cmd();
            let scroll_cmd = ui.scroll_cmd();
            let copy_text = ui.copy_text();
            let win_cmd = ui.window_cmd();
            let items: Vec<View> = (0..25).map(|i| text(format!("row-{i}")).height(24.0)).collect();
            ui.view(
                move |d: Watch<ScopedDraft>| {
                    Out(column([
                        row([
                            button("Focus me").sends(focus_cmd, FocusCmd::new("box-in")),
                            button("Copy hi").sends(copy_text, CopyText("hello-clip".to_owned())),
                            button("Title").sends(win_cmd, WindowCmd::SetTitle("Renamed".to_owned())),
                            button("Min").sends(win_cmd, WindowCmd::Minimize),
                            button("Bottom").sends(scroll_cmd, ScrollCmd::jump_to_bottom("sc")),
                        ])
                        .gap(4),
                        text_input("box-in", &d.0)
                            .on_edit(edit)
                            .width(120.0)
                            .when(StyleState::Hover, StyleOverride::new().bg(Color::rgb(30, 40, 50))),
                        scroll(ScrollAxis::Y, "sc", column(items.clone())).height(72.0),
                    ])
                    .gap(4))
                },
                (draft.read_only(),),
                s,
            );
            Ok(())
        }
    }

    let mut app = App::builder()
        .size(500, 300)
        .mount(DynamicParent(|ui: &mut Ui, s: &mut Setup| {
            Ok(vec![ui.mount(ChildWithCommands, "pane", s)?.slot])
        }))
        .map_err(|e| e.to_string())?;

    // Scoped FocusCmd from inside child focuses `pane/box-in`.
    app.press("Focus me").map_err(|e| e.to_string())?;
    app.paste("pasted-ok").map_err(|e| e.to_string())?;
    assert!(app.has_text("pasted-ok"), "texts: {:?}", app.texts());

    // Ui::copy_text and Ui::window_cmd are observable through testing::App.
    app.press("Copy hi").map_err(|e| e.to_string())?;
    assert_eq!(app.copied_text().as_deref(), Some("hello-clip"));

    app.press("Title").map_err(|e| e.to_string())?;
    app.press("Min").map_err(|e| e.to_string())?;
    assert_eq!(
        app.window_commands(),
        vec![WindowCmd::SetTitle("Renamed".to_owned()), WindowCmd::Minimize]
    );

    // Hover, scroll, and resize through testing::App.
    app.hover("pane/box-in").map_err(|e| e.to_string())?;
    app.scroll(50.0, 120.0, 0.0, 200.0).map_err(|e| e.to_string())?;
    app.press("Bottom").map_err(|e| e.to_string())?;
    app.resize(640, 400).map_err(|e| e.to_string())?;
    assert_eq!(app.display_list().width, 640.0);
    assert_eq!(app.display_list().height, 400.0);
    Ok(())
}

// ---- Host-probed presses under overlays/dialogs, links/buttons in testing::App,
//      local ids on drags & links, ancestor hover groups, lossless bulk child removal,
//      and stuck image receiver backpressure.

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "probe/Seen@1")]
struct ProbeSeen(Vec<String>);

struct ProbeComp<F>(F);
impl<F: Fn(To<HitPing>, To<funga_mycena::DragEvent>, To<funga_mycena::LinkClick>) -> View + Send + Sync + 'static>
    Component for ProbeComp<F>
{
    type Face = funga_stroma::Read<ProbeSeen>;
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let seen = ui.state::<ProbeSeen>(s);
        let ping = ui.message::<HitPing>(s);
        let drag = ui.message::<funga_mycena::DragEvent>(s);
        let click = ui.message::<funga_mycena::LinkClick>(s);
        s.group(seen)
            .on(ping, |_: In<HitPing>, seen: &mut ProbeSeen| {
                seen.0.push("ping".into());
            })
            .on(drag, |m: In<funga_mycena::DragEvent>, seen: &mut ProbeSeen| {
                seen.0.push(format!("drag {}", m.id));
            })
            .on(click, |m: In<funga_mycena::LinkClick>, seen: &mut ProbeSeen| {
                seen.0.push(format!("link {}", m.id));
            });
        ui.static_view((self.0)(ping, drag, click));
        Ok(seen.read_only())
    }
}

struct ProbeInPane<F>(F);
impl<F: Fn(To<HitPing>, To<funga_mycena::DragEvent>, To<funga_mycena::LinkClick>) -> View + Send + Sync + 'static>
    Component for ProbeInPane<F>
{
    type Face = funga_stroma::Read<ProbeSeen>;
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let child = ui.mount(ProbeComp(self.0), "pane", s)?;
        ui.static_view(column([child.view()]));
        Ok(child.face)
    }
}

#[test]
fn press_under_open_overlay_panel_or_modal_dialog_fails_without_activating() -> TestRes {
    use funga_mycena::{Color, OverlayAlign, OverlaySide, overlay, panel};

    for backdrop in [false, true] {
        let mut app = App::new(ProbeComp(move |to, _, _| {
            let mut over = overlay(
                text("anchor").height(20.0),
                OverlaySide::Bottom,
                OverlayAlign::Start,
                Some(panel(text("only words")).width(300.0).height(200.0)),
            );
            if backdrop {
                over = over.backdrop(Color::rgb(0, 0, 0));
            }
            column([
                over,
                button("Save").id("save").sends(to, HitPing).width(100.0).height(40.0),
            ])
        }))
        .map_err(|e| e.to_string())?;
        assert!(app.contains_text("only words"));
        let err = app
            .press("save")
            .expect_err("press under open overlay/dialog must return Err");
        let msg = err.to_string();
        assert!(
            msg.contains("overlay") || msg.contains("dialog") || msg.contains("covered"),
            "backdrop={backdrop}: unexpected error message: {msg}"
        );
        let got = app.face().get().map_err(|e| e.to_string())?.unwrap_or_default().0;
        assert!(
            got.is_empty(),
            "backdrop={backdrop}: action fired despite error: {got:?}"
        );
    }
    Ok(())
}

#[test]
fn testing_app_presses_links_and_focuses_buttons() -> TestRes {
    use funga_mycena::link;

    let mut link_app = App::new(ProbeComp(|_, _, click| {
        column([link("Read more", "app:more").on_link(click)])
    }))
    .map_err(|e| e.to_string())?;
    link_app.press("Read more").map_err(|e| e.to_string())?;
    let got = link_app.face().get().map_err(|e| e.to_string())?.unwrap_or_default().0;
    assert_eq!(got.len(), 1, "link press must dispatch LinkClick: {got:?}");

    let mut btn_app = App::new(ProbeComp(|to, _, _| column([button("Go").id("go").sends(to, HitPing)])))
        .map_err(|e| e.to_string())?;
    btn_app.focus("go").map_err(|e| e.to_string())?;
    let fired = btn_app.face().get().map_err(|e| e.to_string())?.unwrap_or_default().0;
    assert!(fired.is_empty(), "focusing a button must not trigger its click action");
    Ok(())
}

#[test]
fn drags_and_links_report_component_local_ids() -> TestRes {
    use funga_mycena::{DragEvent, LinkClick, link, panel};

    fn drive<C: Component<Face = funga_stroma::Read<ProbeSeen>>>(c: C, prefix: &str) -> Result<Vec<String>, String> {
        let mut app = App::new(c).map_err(|e| e.to_string())?;
        let grip_rect = app
            .display_list()
            .semantics
            .iter()
            .find(|s| s.id == format!("{prefix}grip"))
            .ok_or("missing grip semantic")?
            .rect;
        app.press_at(grip_rect.x + 5.0, grip_rect.y + 5.0)
            .map_err(|e| e.to_string())?;
        let (lx, ly) = app
            .display_list()
            .cmds
            .iter()
            .find_map(|cmd| match cmd {
                funga_mycena::DrawCmd::Text { x, y, text, .. } if text == "Read more" => Some((*x + 3.0, *y + 3.0)),
                _ => None,
            })
            .ok_or("missing Read more text")?;
        app.press_at(lx, ly).map_err(|e| e.to_string())?;
        let mut got = app.face().get().map_err(|e| e.to_string())?.unwrap_or_default().0;
        got.dedup();
        Ok(got)
    }

    let make_view = |_: To<HitPing>, drag: To<DragEvent>, click: To<LinkClick>| {
        column([
            panel(text("grip"))
                .id("grip")
                .width(80.0)
                .height(30.0)
                .on_drag(drag, "t"),
            link("Read more", "app:more").id("more").on_link(click),
        ])
    };
    let alone = drive(ProbeComp(make_view), "")?;
    let inside = drive(ProbeInPane(make_view), "pane/")?;
    assert_eq!(alone, vec!["drag grip", "link more"]);
    assert_eq!(alone, inside);
    Ok(())
}

#[test]
fn child_component_reacts_to_parent_hover_group() -> TestRes {
    use funga_mycena::{StyleOverride, StyleState};

    struct RowTools;
    impl Component for RowTools {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            ui.static_view(
                text("delete")
                    .visible(false)
                    .when(StyleState::GroupHover("row".into()), StyleOverride::new().visible(true)),
            );
            Ok(())
        }
    }

    struct HoverRows;
    impl Component for HoverRows {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let tools = ui.mount(RowTools, "tools", s)?;
            ui.static_view(
                row([text("name"), tools.view()])
                    .id("r")
                    .group("row")
                    .width(300.0)
                    .height(40.0),
            );
            Ok(())
        }
    }

    let mut app = App::new(HoverRows).map_err(|e| e.to_string())?;
    assert!(!app.has_text("delete"));
    app.hover_at(100.0, 20.0).map_err(|e| e.to_string())?;
    assert!(app.has_text("delete"), "texts: {:?}", app.texts());
    Ok(())
}

struct OwnMount<C>(C, funga_mycena::MycenaFace, funga_mycena::ActionRegistryHandle);
impl<C: Component> funga_stroma::Plugin for OwnMount<C> {
    type Face = C::Face;
    fn build(self, _: Key, s: &mut Setup) -> Result<C::Face, SetupError> {
        let theme = s.state_with::<Theme>((), Theme::dark()).read_only();
        Ui::mount_root(self.0, &self.1, self.2, theme, s)
    }
}

struct OwnHostRig {
    rt: Runtime,
    face: funga_mycena::MycenaFace,
    actions: funga_mycena::ActionRegistryHandle,
    seq: u64,
}

impl OwnHostRig {
    fn new() -> Result<Self, String> {
        use funga_mycena::{ActionRegistry, MycenaConfig, MycenaPlugin};
        let rt = Runtime::stepped(1);
        let actions = ActionRegistry::new().into_shared();
        let cfg = MycenaConfig::headless(400.0, 300.0).with_actions(actions.clone());
        let (_, face) = rt.add(MycenaPlugin::new(cfg), "ui").map_err(|e| e.to_string())?;
        Ok(Self {
            rt,
            face,
            actions,
            seq: 0,
        })
    }

    fn settle_budget(&self, steps: u64) {
        let _ = self.rt.advance_by(Duration::from_millis(200), steps);
    }

    fn settle(&self) {
        self.settle_budget(1_000_000);
    }

    fn texts(&self) -> Result<Vec<String>, String> {
        self.settle();
        let dl = self
            .face
            .display_list
            .get()
            .map_err(|e| e.to_string())?
            .ok_or("missing display list")?;
        Ok(dl
            .cmds
            .iter()
            .filter_map(|c| match c {
                funga_mycena::DrawCmd::Text { text, .. } => Some(text.clone()),
                _ => None,
            })
            .collect())
    }

    fn input(&mut self, kind: funga_mycena::InputEventKind) -> Result<(), funga_stroma::CallError> {
        self.seq += 1;
        self.face.raw_input.try_send(funga_mycena::InputEvent {
            seq: self.seq,
            ts_ns: self.seq * 1_000_000,
            kind,
        })
    }

    fn click(&mut self, id: &str) -> Result<(), String> {
        use funga_mycena::InputEventKind;
        let dl = self
            .face
            .display_list
            .get()
            .map_err(|e| e.to_string())?
            .ok_or("missing display list")?;
        let r = dl
            .hit_boxes
            .iter()
            .find(|h| h.id == id)
            .ok_or_else(|| format!("missing hitbox {id}"))?
            .rect;
        let (x, y) = (r.x + 4.0, r.y + 4.0);
        self.input(InputEventKind::PointerMove { x, y })
            .map_err(|e| e.to_string())?;
        self.input(InputEventKind::PointerDown {
            x,
            y,
            button: 0,
            modifiers: 0,
        })
        .map_err(|e| e.to_string())?;
        self.input(InputEventKind::PointerUp {
            x,
            y,
            button: 0,
            modifiers: 0,
        })
        .map_err(|e| e.to_string())?;
        self.settle();
        Ok(())
    }
}

#[test]
fn group_hover_and_press_scope_to_single_element_in_siblings_and_same_view() -> TestRes {
    use funga_mycena::{InputEventKind, StyleOverride, StyleState};

    fn hover_and_press_labels(tag: &'static str) -> View {
        row([
            text(format!("item-{tag}")),
            text(format!("hover-{tag}"))
                .visible(false)
                .when(StyleState::GroupHover("row".into()), StyleOverride::new().visible(true)),
            text(format!("press-{tag}")).visible(false).when(
                StyleState::GroupPressed("row".into()),
                StyleOverride::new().visible(true),
            ),
        ])
    }

    // 1. Two sibling components that each declare `.group("row")`.
    struct RowComp(&'static str);
    impl Component for RowComp {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            ui.static_view(hover_and_press_labels(self.0).group("row").width(300.0).height(40.0));
            Ok(())
        }
    }
    struct SiblingRows;
    impl Component for SiblingRows {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let first = ui.mount(RowComp("first"), "first", s)?;
            let second = ui.mount(RowComp("second"), "second", s)?;
            ui.static_view(column([first.view(), second.view()]));
            Ok(())
        }
    }

    let mut own = OwnHostRig::new()?;
    let (_h, ()) = own
        .rt
        .add(OwnMount(SiblingRows, own.face, own.actions.clone()), "app")
        .map_err(|e| e.to_string())?;
    own.input(InputEventKind::PointerMove { x: 50.0, y: 20.0 })
        .map_err(|e| e.to_string())?;
    let texts = own.texts()?;
    assert!(texts.contains(&"hover-first".to_owned()), "texts: {texts:?}");
    assert!(
        !texts.contains(&"hover-second".to_owned()),
        "sibling hovered: {texts:?}"
    );
    own.input(InputEventKind::PointerDown {
        x: 50.0,
        y: 20.0,
        button: 0,
        modifiers: 0,
    })
    .map_err(|e| e.to_string())?;
    let texts = own.texts()?;
    assert!(texts.contains(&"press-first".to_owned()), "texts: {texts:?}");
    assert!(
        !texts.contains(&"press-second".to_owned()),
        "sibling pressed: {texts:?}"
    );
    own.input(InputEventKind::PointerUp {
        x: 50.0,
        y: 20.0,
        button: 0,
        modifiers: 0,
    })
    .map_err(|e| e.to_string())?;
    own.input(InputEventKind::PointerMove { x: 50.0, y: 60.0 })
        .map_err(|e| e.to_string())?;
    let texts = own.texts()?;
    assert!(texts.contains(&"hover-second".to_owned()), "texts: {texts:?}");
    assert!(
        !texts.contains(&"hover-first".to_owned()),
        "other sibling hovered: {texts:?}"
    );

    // 2. Two rows inside one view, both using `.group("row")` without explicit ids.
    struct TwoRowsOneView;
    impl Component for TwoRowsOneView {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            ui.static_view(column([
                hover_and_press_labels("a").group("row").width(300.0).height(40.0),
                hover_and_press_labels("b").group("row").width(300.0).height(40.0),
            ]));
            Ok(())
        }
    }

    let mut own = OwnHostRig::new()?;
    let (_h, ()) = own
        .rt
        .add(OwnMount(TwoRowsOneView, own.face, own.actions.clone()), "app")
        .map_err(|e| e.to_string())?;
    own.input(InputEventKind::PointerMove { x: 50.0, y: 20.0 })
        .map_err(|e| e.to_string())?;
    let texts = own.texts()?;
    assert!(texts.contains(&"hover-a".to_owned()), "texts: {texts:?}");
    assert!(!texts.contains(&"hover-b".to_owned()), "second row hovered: {texts:?}");
    own.input(InputEventKind::PointerDown {
        x: 50.0,
        y: 20.0,
        button: 0,
        modifiers: 0,
    })
    .map_err(|e| e.to_string())?;
    let texts = own.texts()?;
    assert!(texts.contains(&"press-a".to_owned()), "texts: {texts:?}");
    assert!(!texts.contains(&"press-b".to_owned()), "second row pressed: {texts:?}");

    // 3. Two parent rows each mounting a child component reacting to its parent's `.group("row")`.
    struct ChildBadge(&'static str);
    impl Component for ChildBadge {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            ui.static_view(hover_and_press_labels(self.0));
            Ok(())
        }
    }
    struct ParentWithTwoGroupedChildren;
    impl Component for ParentWithTwoGroupedChildren {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let c0 = ui.mount(ChildBadge("c0"), "c0", s)?;
            let c1 = ui.mount(ChildBadge("c1"), "c1", s)?;
            ui.static_view(column([
                row([c0.view()]).group("row").width(300.0).height(40.0),
                row([c1.view()]).group("row").width(300.0).height(40.0),
            ]));
            Ok(())
        }
    }

    let mut own = OwnHostRig::new()?;
    let (_h, ()) = own
        .rt
        .add(
            OwnMount(ParentWithTwoGroupedChildren, own.face, own.actions.clone()),
            "app",
        )
        .map_err(|e| e.to_string())?;
    own.input(InputEventKind::PointerMove { x: 50.0, y: 20.0 })
        .map_err(|e| e.to_string())?;
    let texts = own.texts()?;
    assert!(
        texts.contains(&"hover-c0".to_owned()),
        "child must react to parent group: {texts:?}"
    );
    assert!(
        !texts.contains(&"hover-c1".to_owned()),
        "sibling child hovered: {texts:?}"
    );
    own.input(InputEventKind::PointerDown {
        x: 50.0,
        y: 20.0,
        button: 0,
        modifiers: 0,
    })
    .map_err(|e| e.to_string())?;
    let texts = own.texts()?;
    assert!(
        texts.contains(&"press-c0".to_owned()),
        "child must react to parent press: {texts:?}"
    );
    assert!(
        !texts.contains(&"press-c1".to_owned()),
        "sibling child pressed: {texts:?}"
    );
    Ok(())
}

#[test]
fn refused_second_mount_leaves_running_root_updates_and_actions_intact() -> TestRes {
    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "way_in/RootVer@1", key = Key)]
    struct RootVer(u32);

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "way_in/BumpVer@1", key = Key)]
    struct BumpVer;

    struct LiveRoot;
    impl Component for LiveRoot {
        type Face = (To<BumpVer>, funga_stroma::Read<ProbeSeen>);
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let ver = ui.state::<RootVer>(s);
            let seen = ui.state::<ProbeSeen>(s);
            let bump = ui.message::<BumpVer>(s);
            let ping = ui.message::<HitPing>(s);
            s.group(ver).on(bump, |_: In<BumpVer>, v: &mut RootVer| {
                v.0 += 1;
            });
            s.group(seen).on(ping, |_: In<HitPing>, seen: &mut ProbeSeen| {
                seen.0.push("ping".into());
            });
            ui.view(
                move |v: Watch<RootVer>| {
                    Out(column([
                        text(format!("ver {}", v.value().0)),
                        button("go").id("go").sends(ping, HitPing),
                    ]))
                },
                (ver.read_only(),),
                s,
            );
            Ok((bump, seen.read_only()))
        }
    }

    struct FailingRoot;
    impl Component for FailingRoot {
        type Face = ();
        fn build(self, _ui: &mut Ui, _s: &mut Setup) -> Result<(), SetupError> {
            Err(SetupError::new("failing", "intentional build failure", "none"))
        }
    }

    let mut own = OwnHostRig::new()?;
    let (_first, (bump, seen)) = own
        .rt
        .add(OwnMount(LiveRoot, own.face, own.actions.clone()), "app1")
        .map_err(|e| e.to_string())?;
    assert!(own.texts()?.contains(&"ver 0".to_owned()));

    // Refused second mount (colliding root with same action type) and a mount whose build fails.
    assert!(
        own.rt
            .add(OwnMount(LiveRoot, own.face, own.actions.clone()), "app2")
            .is_err(),
        "second mount_root must be refused"
    );
    assert!(
        own.rt
            .add(OwnMount(FailingRoot, own.face, own.actions.clone()), "app3")
            .is_err(),
        "failing second mount_root must be refused"
    );

    // First root must still accept updates and dispatch actions cleanly.
    bump.try_send(BumpVer).map_err(|e| e.to_string())?;
    let texts = own.texts()?;
    assert!(
        texts.contains(&"ver 1".to_owned()),
        "first root update lost after refused second mount: {texts:?}"
    );
    own.click("go")?;
    assert_eq!(
        seen.get().map_err(|e| e.to_string())?.unwrap_or_default().0,
        ["ping"],
        "first root action lost after refused second mount"
    );
    Ok(())
}

#[test]
fn replacing_root_component_immediately_keeps_new_root_and_actions() -> TestRes {
    use funga_mycena::InputEventKind;

    struct ReplaceableRoot {
        name: &'static str,
        use_static: bool,
    }
    impl Component for ReplaceableRoot {
        type Face = funga_stroma::Read<ProbeSeen>;
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let seen = ui.state::<ProbeSeen>(s);
            let ping = ui.message::<HitPing>(s);
            s.group(seen).on(ping, |_: In<HitPing>, seen: &mut ProbeSeen| {
                seen.0.push("ping".into());
            });
            let name = self.name;
            let make_view = move || {
                column([
                    text(name),
                    funga_mycena::text_input("box", "").width(200.0).height(30.0),
                    button("b").id("b").sends(ping, HitPing),
                ])
            };
            if self.use_static {
                ui.static_view(make_view());
            } else {
                ui.view(move |_: Watch<ProbeSeen>| Out(make_view()), (seen.read_only(),), s);
            }
            Ok(seen.read_only())
        }
    }

    for (old_static, new_static) in [(false, false), (false, true), (true, false), (true, true)] {
        for wait in [true, false] {
            let mut own = OwnHostRig::new()?;
            let (old, _) = own
                .rt
                .add(
                    OwnMount(
                        ReplaceableRoot {
                            name: "old",
                            use_static: old_static,
                        },
                        own.face,
                        own.actions.clone(),
                    ),
                    "app",
                )
                .map_err(|e| e.to_string())?;
            assert!(own.texts()?.contains(&"old".to_owned()));
            own.face
                .focus_cmd
                .try_send(funga_mycena::FocusCmd::new("box"))
                .map_err(|e| e.to_string())?;
            own.settle();
            own.input(InputEventKind::TextInsert { text: "stale".into() })
                .map_err(|e| e.to_string())?;
            let before = own.texts()?;
            assert!(before.contains(&"stale".to_owned()), "before={before:?}");
            assert_eq!(
                own.face
                    .focus
                    .get()
                    .map_err(|e| e.to_string())?
                    .and_then(|f| f.focused_id),
                Some("box".to_owned())
            );

            old.remove();
            if wait {
                own.settle();
                let (_h, face) = own
                    .rt
                    .add(
                        OwnMount(
                            ReplaceableRoot {
                                name: "new",
                                use_static: new_static,
                            },
                            own.face,
                            own.actions.clone(),
                        ),
                        "app",
                    )
                    .map_err(|e| format!("wait=true old_static={old_static} new_static={new_static}: {e}"))?;
                let after = own.texts()?;
                assert!(after.contains(&"new".to_owned()), "after={after:?}");
                assert!(!after.contains(&"old".to_owned()), "old stayed: {after:?}");
                assert!(!after.contains(&"stale".to_owned()), "stale text stayed: {after:?}");
                assert_eq!(
                    own.face
                        .focus
                        .get()
                        .map_err(|e| e.to_string())?
                        .and_then(|f| f.focused_id),
                    None,
                    "old focus stayed"
                );
                own.click("b")?;
                assert_eq!(
                    face.get().map_err(|e| e.to_string())?.unwrap_or_default().0,
                    ["ping"],
                    "old_static={old_static} new_static={new_static}"
                );
            } else {
                // Without waiting on a stepped runtime, old teardown has not run yet, so an
                // immediate remount under the same key must fail rather than leaving old state.
                let err = match own.rt.add(
                    OwnMount(
                        ReplaceableRoot {
                            name: "new",
                            use_static: new_static,
                        },
                        own.face,
                        own.actions.clone(),
                    ),
                    "app",
                ) {
                    Ok(_) => panic!(
                        "immediate remount before teardown must fail (old_static={old_static}, new_static={new_static})"
                    ),
                    Err(err) => err,
                };
                assert!(!err.to_string().is_empty());

                // Once removal settles, remounting succeeds with a fresh view and no stale text/focus.
                own.settle();
                let (_h, face) = own
                    .rt
                    .add(
                        OwnMount(
                            ReplaceableRoot {
                                name: "new",
                                use_static: new_static,
                            },
                            own.face,
                            own.actions.clone(),
                        ),
                        "app",
                    )
                    .map_err(|e| format!("after settle old_static={old_static} new_static={new_static}: {e}"))?;
                let after = own.texts()?;
                assert!(after.contains(&"new".to_owned()), "after={after:?}");
                assert!(!after.contains(&"old".to_owned()), "old stayed: {after:?}");
                assert!(!after.contains(&"stale".to_owned()), "stale text stayed: {after:?}");
                assert_eq!(
                    own.face
                        .focus
                        .get()
                        .map_err(|e| e.to_string())?
                        .and_then(|f| f.focused_id),
                    None,
                    "old focus stayed"
                );
                own.click("b")?;
                assert_eq!(face.get().map_err(|e| e.to_string())?.unwrap_or_default().0, ["ping"]);
            }
        }
    }

    // Pure static_view component (no state/actors of its own) removed and remounted without waiting.
    struct PureStatic(&'static str);
    impl Component for PureStatic {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            ui.static_view(column([
                text(self.0),
                funga_mycena::text_input("box", "").width(200.0).height(30.0),
            ]));
            Ok(())
        }
    }
    let mut own = OwnHostRig::new()?;
    let (old, ()) = own
        .rt
        .add(OwnMount(PureStatic("old"), own.face, own.actions.clone()), "app")
        .map_err(|e| e.to_string())?;
    own.face
        .focus_cmd
        .try_send(funga_mycena::FocusCmd::new("box"))
        .map_err(|e| e.to_string())?;
    own.settle();
    own.input(InputEventKind::TextInsert { text: "stale".into() })
        .map_err(|e| e.to_string())?;
    assert!(own.texts()?.contains(&"stale".to_owned()));
    old.remove();
    assert!(
        own.rt
            .add(OwnMount(PureStatic("new"), own.face, own.actions.clone()), "app")
            .is_err(),
        "immediate pure static_view remount before teardown must fail"
    );
    own.settle();
    let (_h, ()) = own
        .rt
        .add(OwnMount(PureStatic("new"), own.face, own.actions.clone()), "app")
        .map_err(|e| e.to_string())?;
    let after = own.texts()?;
    assert!(after.contains(&"new".to_owned()), "after={after:?}");
    assert!(!after.contains(&"old".to_owned()), "old stayed: {after:?}");
    assert!(!after.contains(&"stale".to_owned()), "stale text stayed: {after:?}");
    assert_eq!(
        own.face
            .focus
            .get()
            .map_err(|e| e.to_string())?
            .and_then(|f| f.focused_id),
        None,
        "old focus stayed"
    );

    // Function-view root removed without waiting, then pure static_view remounted: must fail.
    let own = OwnHostRig::new()?;
    let (old, _) = own
        .rt
        .add(
            OwnMount(
                ReplaceableRoot {
                    name: "old",
                    use_static: false,
                },
                own.face,
                own.actions.clone(),
            ),
            "app",
        )
        .map_err(|e| e.to_string())?;
    assert!(own.texts()?.contains(&"old".to_owned()));
    old.remove();
    assert!(
        own.rt
            .add(OwnMount(PureStatic("new"), own.face, own.actions.clone()), "app")
            .is_err(),
        "immediate static_view remount over function-view before teardown must fail"
    );

    // static_view must also fail the mount when view_slot.publish is refused (live producer).
    struct BothViews;
    impl Component for BothViews {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let st = ui.state::<ProbeSeen>(s);
            ui.view(|_: Watch<ProbeSeen>| Out(text("fn")), (st.read_only(),), s);
            ui.static_view(text("static"));
            Ok(())
        }
    }
    let own = OwnHostRig::new()?;
    assert!(
        own.rt
            .add(OwnMount(BothViews, own.face, own.actions.clone()), "app")
            .is_err(),
        "static_view publish refusal must fail the mount"
    );
    Ok(())
}

struct BulkLeaf(u32);
impl Component for BulkLeaf {
    type Face = ();
    fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
        ui.static_view(text(format!("leaf {}", self.0)));
        Ok(())
    }
}

#[derive(Clone)]
struct BulkHeld(Arc<std::sync::Mutex<Vec<funga_mycena::ChildHandle>>>);

struct BulkParent(u32);
impl Component for BulkParent {
    type Face = To<HitPing>;
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let mut held = Vec::with_capacity(self.0 as usize);
        let mut slots = Vec::with_capacity(self.0 as usize);
        for i in 0..self.0 {
            let (h, m) = ui.mount_removable(BulkLeaf(i), &format!("l{i}"), s)?;
            held.push(h);
            slots.push(m.slot);
        }
        let seen = ui.state::<ProbeSeen>(s);
        let ping = ui.message::<HitPing>(s);
        s.group(seen).local(BulkHeld(Arc::new(std::sync::Mutex::new(held)))).on(
            ping,
            |_: In<HitPing>, seen: &mut ProbeSeen, held: funga_stroma::Local<BulkHeld>| {
                if let Ok(mut guard) = held.0.lock() {
                    guard.clear();
                }
                seen.0.push("cleared".into());
            },
        );
        ui.static_view(funga_mycena::stack(
            slots.iter().map(ChildSlot::view).collect::<Vec<_>>(),
        ));
        Ok(ping)
    }
}

#[test]
fn removing_1_200_and_5000_children_parent_and_busy_host_loses_zero_removals() -> TestRes {
    use funga_mycena::{RemoveView, SetView};

    // 1. Direct bulk removal of 1, 200, and 5,000 children.
    for count in [1_u32, 200, 5_000] {
        let own = OwnHostRig::new()?;
        let (_h, clear) = own
            .rt
            .add(OwnMount(BulkParent(count), own.face, own.actions.clone()), "app")
            .map_err(|e| e.to_string())?;
        own.settle_budget(2_000_000);
        let before = own.texts()?.iter().filter(|t| t.starts_with("leaf ")).count();
        assert_eq!(before, count as usize, "before clear for {count}");
        clear.try_send(HitPing).map_err(|e| e.to_string())?;
        own.settle_budget(2_000_000);
        let left = own.texts()?.iter().filter(|t| t.starts_with("leaf ")).count();
        assert_eq!(left, 0, "{left} children still shown after clearing {count}");
    }

    // 2. Removing a parent that owns 200 children clears all descendants too.
    struct GrandParent(Arc<std::sync::Mutex<Option<funga_mycena::ChildHandle>>>);
    impl Component for GrandParent {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let (h, m) = ui.mount_removable(BulkParent(200), "c", s)?;
            if let Ok(mut g) = self.0.lock() {
                *g = Some(h);
            }
            ui.static_view(column([m.view()]));
            Ok(())
        }
    }
    let own = OwnHostRig::new()?;
    let held = Arc::new(std::sync::Mutex::new(None));
    let (_h, ()) = own
        .rt
        .add(
            OwnMount(GrandParent(Arc::clone(&held)), own.face, own.actions.clone()),
            "app",
        )
        .map_err(|e| e.to_string())?;
    assert_eq!(own.texts()?.len(), 200);
    drop(held.lock().ok().and_then(|mut g| g.take()));
    assert_eq!(own.texts()?.len(), 0, "descendants stayed after parent removal");

    // 3. Removal while the host's remove_view and set_view mailboxes are completely full (64/64).
    let own = OwnHostRig::new()?;
    let (_h, clear) = own
        .rt
        .add(OwnMount(BulkParent(200), own.face, own.actions.clone()), "app")
        .map_err(|e| e.to_string())?;
    assert_eq!(own.texts()?.iter().filter(|t| t.starts_with("leaf ")).count(), 200);
    for i in 0..64 {
        let _ = own.face.remove_view.try_send(RemoveView::new(format!("busy-{i}")));
        let _ = own
            .face
            .set_view
            .try_send(SetView::new(format!("noise-{i}"), text("n")));
    }
    clear.try_send(HitPing).map_err(|e| e.to_string())?;
    let left = own.texts()?.iter().filter(|t| t.starts_with("leaf ")).count();
    assert_eq!(left, 0, "{left} children stayed after removal on full host mailbox");
    Ok(())
}

#[test]
fn child_updating_view_concurrently_with_removal_leaves_no_ghost() -> TestRes {
    struct Talks;
    impl Component for Talks {
        type Face = To<HitPing>;
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let seen = ui.state::<ProbeSeen>(s);
            let ping = ui.message::<HitPing>(s);
            s.group(seen).on(ping, |_: In<HitPing>, seen: &mut ProbeSeen| {
                seen.0.push("x".into());
            });
            ui.view(
                |seen: Watch<ProbeSeen>| Out(text(format!("child {}", seen.0.len()))),
                (seen.read_only(),),
                s,
            );
            Ok(ping)
        }
    }
    struct Holder(Arc<std::sync::Mutex<Option<funga_mycena::ChildHandle>>>);
    impl Component for Holder {
        type Face = To<HitPing>;
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let (h, m) = ui.mount_removable(Talks, "c", s)?;
            if let Ok(mut g) = self.0.lock() {
                *g = Some(h);
            }
            ui.static_view(column([m.view()]));
            Ok(m.face)
        }
    }
    for steps in 0..60 {
        let own = OwnHostRig::new()?;
        let held = Arc::new(std::sync::Mutex::new(None));
        let (_h, talk) = own
            .rt
            .add(
                OwnMount(Holder(Arc::clone(&held)), own.face, own.actions.clone()),
                "app",
            )
            .map_err(|e| e.to_string())?;
        assert!(own.texts()?.contains(&"child 0".to_owned()));
        talk.try_send(HitPing).map_err(|e| e.to_string())?;
        let _ = own.rt.run_until_settled(steps);
        drop(held.lock().ok().and_then(|mut g| g.take()));
        assert!(own.texts()?.is_empty(), "ghost left after {steps} steps");
    }
    Ok(())
}

#[test]
fn fragment_keys_outside_root_keep_ids_and_under_root_are_scoped() -> TestRes {
    use funga_mycena::{FocusCmd, SetView, child, text_input};

    for (key, expected_focus) in [("side", "name"), ("root/side", "side/name")] {
        let own = OwnHostRig::new()?;
        own.face
            .set_view
            .try_send(SetView::new("root", column([child(key)])))
            .map_err(|e| e.to_string())?;
        own.face
            .set_view
            .try_send(SetView::new(key, column([text_input("name", "")])))
            .map_err(|e| e.to_string())?;
        own.settle();
        own.face
            .focus_cmd
            .try_send(FocusCmd::new(expected_focus))
            .map_err(|e| e.to_string())?;
        own.settle();
        let focus = own
            .face
            .focus
            .get()
            .map_err(|e| e.to_string())?
            .ok_or("missing focus")?
            .focused_id;
        assert_eq!(focus.as_deref(), Some(expected_focus), "under fragment key `{key}`");
    }
    Ok(())
}

#[test]
fn stuck_image_receiver_bounds_backlog_and_leaves_host_responsive() -> TestRes {
    use funga_mycena::{Align, BoundedList, FocusCmd, InputEventKind, PastedImage, SetView, text_input};
    use funga_stroma::Plugin;

    struct Stuck(Arc<std::sync::Mutex<usize>>);
    impl Plugin for Stuck {
        type Face = To<PastedImage>;
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let to = s.message::<PastedImage>(());
            let n = self.0;
            s.actor(
                move |_: In<PastedImage>| {
                    if let Ok(mut g) = n.lock() {
                        *g += 1;
                    }
                    std::future::pending::<()>()
                },
                to,
            );
            Ok(to)
        }
    }

    let mut own = OwnHostRig::new()?;
    let taken = Arc::new(std::sync::Mutex::new(0));
    let (h, to) = own
        .rt
        .add(Stuck(Arc::clone(&taken)), "stuck")
        .map_err(|e| e.to_string())?;
    own.actions.register(to);
    own.face
        .set_view
        .try_send(SetView::new(
            "root",
            column([text_input("f", "").on_paste_image(to)]).align(Align::Stretch),
        ))
        .map_err(|e| e.to_string())?;
    own.face
        .focus_cmd
        .try_send(FocusCmd::new("f"))
        .map_err(|e| e.to_string())?;
    own.settle();

    let size = 3 << 20;
    for i in 0..40 {
        let kind = InputEventKind::PasteImage {
            target_id: None,
            mime: "image/png".into(),
            bytes: BoundedList::try_new(vec![i; size]).map_err(|e| e.to_string())?,
            width: 1,
            height: 1,
        };
        own.input(kind).map_err(|e| e.to_string())?;
        own.settle();
    }
    let facts = own
        .face
        .facts
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("missing facts")?;
    assert!(facts.inputs_refused > 0, "expected refused inputs under stuck receiver");
    own.input(InputEventKind::TextInsert {
        text: "still here".into(),
    })
    .map_err(|e| e.to_string())?;
    assert!(own.texts()?.contains(&"still here".to_owned()));

    let before = own
        .face
        .facts
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("missing facts")?
        .dispatch_failures;
    h.remove();
    own.settle();
    let after = own
        .face
        .facts
        .get()
        .map_err(|e| e.to_string())?
        .ok_or("missing facts")?
        .dispatch_failures;
    assert!(after > before, "queued pastes for removed receiver must be counted");
    Ok(())
}
