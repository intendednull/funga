//! Mounting under a key that was used before, who answers for an address, and the groups around the focused,
//! pressed and copied element when the layout changes.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use funga_mycena::{
    ActionRegistry, ActionRegistryHandle, BoundedList, ChildHandle, Component, DragEvent, DrawCmd, FocusCmd,
    InputEvent, InputEventKind, LinkClick, MycenaConfig, MycenaFace, MycenaPlugin, PastedImage, ScrollAxis, ScrollCmd,
    ScrollCmdKind, SetView, StyleOverride, StyleState, Theme, Ui, button, column, link, panel, row, scroll, text,
    text_input,
};
use funga_stroma::{
    Ctx, HandlerErr, In, Key, Local, Message, Out, Plugin, PluginHandle, Runtime, Setup, SetupError, State, To, Watch,
};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Message)]
#[message(name = "mounts/Add@1", reply = ())]
struct Add(u32);

#[derive(Debug, Clone, PartialEq, Message)]
#[message(name = "mounts/Note@1", reply = ())]
struct Note(String);

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "mounts/Sum@1")]
struct Sum(u32);

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "mounts/Notes@1")]
struct Notes(Vec<String>);

/// Mounts a root component on a host that the program assembled itself.
struct Root<C>(C, MycenaFace, ActionRegistryHandle);

impl<C: Component> Plugin for Root<C> {
    type Face = C::Face;
    fn build(self, _: Key, s: &mut Setup) -> Result<C::Face, SetupError> {
        let theme = s.state_with::<Theme>((), Theme::dark()).read_only();
        Ui::mount_root(self.0, &self.1, self.2, theme, s)
    }
}

struct Rig {
    rt: Runtime,
    face: MycenaFace,
    actions: ActionRegistryHandle,
    seq: u64,
}

impl Rig {
    fn on(rt: Runtime) -> Self {
        let actions = ActionRegistry::new().into_shared();
        let config = MycenaConfig::headless(400.0, 300.0).with_actions(actions.clone());
        let (_, face) = rt.add(MycenaPlugin::new(config), "ui").unwrap();
        Self {
            rt,
            face,
            actions,
            seq: 0,
        }
    }

    fn stepped() -> Self {
        Self::on(Runtime::stepped(1))
    }

    fn threads() -> Self {
        Self::on(Runtime::builder().native_workers(3).build())
    }

    fn mount<C: Component>(&self, component: C) -> Result<(PluginHandle, C::Face), SetupError> {
        self.rt.add(Root(component, self.face, self.actions.clone()), "app")
    }

    fn settle(&self) {
        let _ = self.rt.advance_by(Duration::from_millis(50), 1_000_000);
    }

    fn shown(&self) -> Vec<String> {
        let Some(list) = self.face.display_list.get().unwrap() else {
            return Vec::new();
        };
        let text_of = |cmd: &DrawCmd| match cmd {
            DrawCmd::Text { text, .. } => Some(text.clone()),
            _ => None,
        };
        list.cmds.iter().filter_map(text_of).collect()
    }

    fn texts(&self) -> Vec<String> {
        self.settle();
        self.shown()
    }

    fn send(&self, to: To<Add>, n: u32) {
        to.try_send(Add(n)).unwrap();
        self.settle();
    }

    fn focus(&self, id: &str) {
        self.face.focus_cmd.try_send(FocusCmd::new(id)).unwrap();
        self.settle();
    }

    fn input(&mut self, kind: InputEventKind) {
        self.seq += 1;
        let event = InputEvent {
            seq: self.seq,
            ts_ns: self.seq * 1_000_000,
            kind,
        };
        self.face.raw_input.try_send(event).unwrap();
        self.settle();
    }

    fn press(&mut self, label: &str) -> (f32, f32) {
        self.settle();
        let list = self.face.display_list.get().unwrap().unwrap();
        let place_of = |cmd: &DrawCmd| match cmd {
            DrawCmd::Text { x, y, text, .. } if text == label => Some((*x + 3.0, *y + 3.0)),
            _ => None,
        };
        let (x, y) = list.cmds.iter().find_map(place_of).expect(label);
        self.input(InputEventKind::PointerMove { x, y });
        self.input(InputEventKind::PointerDown {
            x,
            y,
            button: 0,
            modifiers: 0,
        });
        (x, y)
    }

    fn release(&mut self, (x, y): (f32, f32)) {
        self.input(InputEventKind::PointerUp {
            x,
            y,
            button: 0,
            modifiers: 0,
        });
    }

    fn click(&mut self, label: &str) {
        let at = self.press(label);
        self.release(at);
    }
}

// ---- Groups

/// Two rows of a group each, without an id of their own, under as many lines as the state says.
struct Form;

impl Component for Form {
    type Face = To<Add>;
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Add>, SetupError> {
        let lines = ui.state::<Sum>(s);
        let add = ui.message::<Add>(s);
        s.group(lines).on(add, |m: In<Add>, n: &mut Sum| n.0 += m.0);
        let form_row = |name: &str| {
            let mark = |what: &str, state: StyleState| {
                text(format!("{what} {name}"))
                    .visible(false)
                    .when(state, StyleOverride::new().visible(true))
            };
            column([
                text_input(format!("field-{name}"), "").height(20.0),
                button(format!("copy {name}"))
                    .id(format!("copy-{name}"))
                    .copies(name)
                    .height(20.0),
                mark("focus", StyleState::GroupFocus("row".into())),
                mark("pressed", StyleState::GroupPressed("row".into())),
                mark("copied", StyleState::GroupCopied("row".into())),
            ])
            .width(300.0)
            .group("row")
        };
        ui.view(
            move |lines: Watch<Sum>| {
                let above = (0..lines.0).map(|i| text(format!("line {i}")).height(20.0));
                Out(column(above.chain([form_row("A"), form_row("B")]).collect::<Vec<_>>()))
            },
            (lines.read_only(),),
            s,
        );
        Ok(add)
    }
}

fn marks(rig: &Rig) -> Vec<String> {
    let mut texts = rig.texts();
    texts.retain(|t| ["focus ", "pressed ", "copied "].iter().any(|m| t.starts_with(m)));
    texts
}

#[test]
fn focus_group_without_an_id_stays_with_its_field_when_a_line_appears_above() {
    for name in ["A", "B"] {
        let rig = Rig::stepped();
        let (_app, add) = rig.mount(Form).unwrap();
        rig.settle();
        rig.focus(&format!("field-{name}"));
        assert_eq!(marks(&rig), [format!("focus {name}")]);
        for lines in 1..4 {
            rig.send(add, 1);
            assert_eq!(marks(&rig), [format!("focus {name}")], "under {lines} lines");
        }
    }
}

#[test]
fn pressed_and_copied_groups_stay_with_an_element_that_has_an_id() {
    for name in ["A", "B"] {
        let mut rig = Rig::stepped();
        let (_app, add) = rig.mount(Form).unwrap();
        let at = rig.press(&format!("copy {name}"));
        assert!(marks(&rig).contains(&format!("pressed {name}")));
        rig.send(add, 1);
        let pressed: Vec<_> = marks(&rig).into_iter().filter(|m| m.starts_with("pressed")).collect();
        assert_eq!(pressed, [format!("pressed {name}")]);
        rig.input(InputEventKind::PointerLeave);
        rig.release(at);
        assert!(!marks(&rig).iter().any(|m| m.starts_with("pressed")));

        rig.click(&format!("copy {name}"));
        let copied = |rig: &Rig| -> Vec<_> { marks(rig).into_iter().filter(|m| m.starts_with("copied")).collect() };
        assert_eq!(copied(&rig), [format!("copied {name}")]);
        rig.send(add, 1);
        assert_eq!(copied(&rig), [format!("copied {name}")]);
        let _ = rig.rt.advance_by(Duration::from_secs(10), 1_000_000);
        assert!(copied(&rig).is_empty());
    }
}

/// A group whose field can be scrolled out of sight while its heading stays.
struct TallGroup;

impl Component for TallGroup {
    type Face = ();
    fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
        let filler = (0..40).map(|i| text(format!("filler {i}")).height(20.0));
        let content = [text_input("field", "").height(20.0)].into_iter().chain(filler);
        ui.static_view(
            column([
                text("in focus").visible(false).when(
                    StyleState::GroupFocus("form".into()),
                    StyleOverride::new().visible(true),
                ),
                scroll(ScrollAxis::Y, "list", column(content.collect::<Vec<_>>())).height(100.0),
            ])
            .group("form"),
        );
        Ok(())
    }
}

#[test]
fn focus_group_stays_when_the_field_is_scrolled_out_of_sight() {
    let rig = Rig::stepped();
    let _app = rig.mount(TallGroup).unwrap();
    rig.settle();
    rig.focus("field");
    assert!(rig.texts().contains(&"in focus".to_owned()));
    rig.face
        .scroll_cmd
        .try_send(ScrollCmd {
            scroll_id: "list".into(),
            kind: ScrollCmdKind::JumpToBottom,
        })
        .unwrap();
    let texts = rig.texts();
    assert!(texts.contains(&"filler 39".to_owned()), "{texts:?}");
    assert!(texts.contains(&"in focus".to_owned()), "{texts:?}");
}

// ---- Who answers for an address

#[derive(Debug, Clone, Copy, PartialEq)]
enum Mappings {
    /// Before `Ui` hears of the message itself.
    First,
    Last,
    Missing,
}

/// Maps drags, links and pasted pictures onto one message of its own, which a button sends too.
struct Mapped(Mappings);

impl Component for Mapped {
    type Face = ();
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let notes = ui.state::<Notes>(s);
        let to = s.message::<Note>(());
        if self.0 == Mappings::Last {
            ui.action(to);
        }
        if self.0 != Mappings::Missing {
            ui.on_drag(to, |e| Note(format!("drag {}", e.id)));
            ui.on_link(to, |e| Note(format!("link {}", e.id)));
            ui.on_paste_image(to, |e| Note(format!("paste {}", e.width)));
        }
        ui.action(to);
        s.group(notes).on(to, |m: In<Note>, notes: &mut Notes| {
            if !notes.0.contains(&m.0) {
                notes.0.push(m.0.clone());
            }
        });
        ui.view(
            move |notes: Watch<Notes>| {
                Out(column([
                    panel(text("grip")).id("grip").width(80.0).on_drag_mapped(to, "t"),
                    link("more", "app:more").id("more").on_link_mapped(to),
                    text_input("field", "").on_paste_image_mapped(to),
                    button("plain").sends(to, Note("message".into())),
                    text(notes.0.join(", ")),
                ]))
            },
            (notes.read_only(),),
            s,
        );
        Ok(())
    }
}

fn use_all_of(rig: &mut Rig) {
    rig.click("plain");
    rig.click("grip");
    rig.click("more");
    rig.focus("field");
    rig.input(InputEventKind::PasteImage {
        target_id: None,
        mime: "image/png".into(),
        bytes: BoundedList::try_new(vec![1; 8]).unwrap(),
        width: 7,
        height: 1,
    });
}

#[test]
fn one_target_takes_messages_and_mapped_events_whatever_the_order_in_build() {
    for mappings in [Mappings::First, Mappings::Last] {
        let mut rig = Rig::stepped();
        let _app = rig.mount(Mapped(mappings)).unwrap();
        use_all_of(&mut rig);
        let texts = rig.texts();
        assert!(
            texts.contains(&"message, drag grip, link more, paste 7".to_owned()),
            "{mappings:?}: {texts:?}"
        );
        assert_eq!(rig.face.facts.get().unwrap().unwrap().dispatch_failures, 0);
    }
}

#[test]
fn a_mapping_goes_with_its_component() {
    let mut rig = Rig::stepped();
    let (app, ()) = rig.mount(Mapped(Mappings::First)).unwrap();
    rig.settle();
    app.remove();
    rig.settle();
    let _app = rig.mount(Mapped(Mappings::Missing)).unwrap();
    use_all_of(&mut rig);
    assert!(rig.texts().contains(&"message".to_owned()), "{:?}", rig.texts());
}

#[test]
fn a_missing_mapping_is_reported() {
    let mut rig = Rig::stepped();
    let _app = rig.mount(Mapped(Mappings::Missing)).unwrap();
    use_all_of(&mut rig);
    let nobody_takes = rig.face.facts.get().unwrap().unwrap().without_address;
    let expected = ["a drag", "a link", "a pasted image"].map(|e| format!("mounts/Note@1 (mapped from {e})"));
    assert_eq!(nobody_takes.into_iter().collect::<Vec<_>>(), expected);
}

/// A button that adds one to `to`, or to its own sum.
struct Adder(&'static str, Option<To<Add>>);

impl Component for Adder {
    type Face = To<Add>;
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Add>, SetupError> {
        let Self(name, shared) = self;
        let sum = ui.state::<Sum>(s);
        let own = ui.message::<Add>(s);
        s.group(sum).on(own, |m: In<Add>, n: &mut Sum| n.0 += m.0);
        let to = shared.map_or(own, |to| ui.action(to));
        ui.view(
            move |sum: Watch<Sum>| Out(row([button(name).sends(to, Add(1)), text(format!("{name}={}", sum.0))])),
            (sum.read_only(),),
            s,
        );
        Ok(own)
    }
}

type Held = Arc<Mutex<Vec<Option<ChildHandle>>>>;

/// Two children that send to one address of their parent.
struct SharedAddress(Held);

impl Component for SharedAddress {
    type Face = ();
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let sum = ui.state::<Sum>(s);
        let add = s.message::<Add>(());
        s.group(sum).on(add, |m: In<Add>, n: &mut Sum| n.0 += m.0);
        let (first, a) = ui.mount_removable(Adder("a", Some(add)), "a", s)?;
        let (second, b) = ui.mount_removable(Adder("b", Some(add)), "b", s)?;
        *self.0.lock().unwrap() = vec![Some(first), Some(second)];
        let (a, b) = (a.slot, b.slot);
        ui.view(
            move |sum: Watch<Sum>| Out(column([text(format!("sum={}", sum.0)), a.view(), b.view()])),
            (sum.read_only(),),
            s,
        );
        Ok(())
    }
}

#[test]
fn an_address_that_two_components_share_answers_until_the_last_one_goes() {
    for (goes, stays) in [(0, "b"), (1, "a")] {
        let mut rig = Rig::stepped();
        let held = Held::default();
        let _app = rig.mount(SharedAddress(Arc::clone(&held))).unwrap();
        rig.click("a");
        rig.click("b");
        drop(held.lock().unwrap()[goes].take());
        rig.click(stays);
        assert!(rig.texts().contains(&"sum=3".to_owned()), "{:?}", rig.texts());
    }
}

// ---- Mounting

#[derive(Debug, Clone, Copy, PartialEq)]
enum Ends {
    Well,
    Refused,
    InPanic,
}

/// Has one child, and ends its build in one of three ways after the child is mounted.
struct Parent(Ends);

impl Component for Parent {
    type Face = To<Add>;
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Add>, SetupError> {
        let child = ui.mount(Adder("c", None), "c", s)?;
        match self.0 {
            Ends::Well => {}
            Ends::Refused => return Err(SetupError::new("parent", "refused", "none, this is a test")),
            Ends::InPanic => panic!("a build that ends in panic"),
        }
        ui.static_view(column([child.view(), text_input("name", "")]));
        Ok(child.face)
    }
}

/// Shows nothing.
struct NoView;

impl Component for NoView {
    type Face = ();
    fn build(self, _: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
        Ok(())
    }
}

#[test]
fn after_a_build_that_failed_the_key_and_its_addresses_are_free() {
    for ends in [Ends::Refused, Ends::InPanic] {
        let mut rig = Rig::stepped();
        assert!(rig.mount(Parent(ends)).is_err());
        let _app = rig.mount(Parent(Ends::Well)).unwrap();
        rig.click("c");
        assert!(rig.texts().contains(&"c=1".to_owned()), "{ends:?}: {:?}", rig.texts());
    }
}

#[test]
fn a_component_that_runs_keeps_its_key_against_every_other() {
    let mut rig = Rig::stepped();
    let (_app, add) = rig.mount(Parent(Ends::Well)).unwrap();
    rig.settle();
    for ends in [Ends::Well, Ends::Refused, Ends::InPanic] {
        assert!(rig.mount(Parent(ends)).is_err());
    }
    assert!(rig.mount(NoView).is_err());
    rig.click("c");
    rig.send(add, 5);
    assert!(rig.texts().contains(&"c=6".to_owned()), "{:?}", rig.texts());

    let rig = Rig::stepped();
    let _app = rig.mount(NoView).unwrap();
    rig.settle();
    assert!(rig.mount(NoView).is_err());
    assert!(rig.mount(Parent(Ends::Well)).is_err());
}

/// Shows its number and has a child with a field.
struct Numbered(u32);

impl Component for Numbered {
    type Face = ();
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        struct Field;
        impl Component for Field {
            type Face = ();
            fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
                ui.static_view(text_input("name", ""));
                Ok(())
            }
        }
        let field = ui.mount(Field, "c", s)?;
        ui.static_view(column([text(self.0.to_string()), field.view()]));
        Ok(())
    }
}

#[test]
fn on_threads_a_key_is_free_as_soon_as_remove_has_returned() {
    let mut rig = Rig::threads();
    let wait_for = |rig: &Rig, wanted: &[&str]| {
        let start = Instant::now();
        while rig.shown() != wanted {
            let waited = start.elapsed();
            assert!(waited < Duration::from_secs(10), "{:?}, not {wanted:?}", rig.shown());
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    for round in 0..3000 {
        let mounted = rig.mount(Numbered(round));
        let (app, ()) = mounted.unwrap_or_else(|e| panic!("round {round}: {e}"));
        // Most rounds go on at once; some look whether the new one is shown, and without what was typed before.
        if round % 20 == 0 {
            let number = round.to_string();
            wait_for(&rig, &[&number, ""]);
            rig.face.focus_cmd.try_send(FocusCmd::new("c/name")).unwrap();
            rig.seq += 1;
            let event = InputEvent {
                seq: rig.seq,
                ts_ns: rig.seq * 1_000_000,
                kind: InputEventKind::TextInsert { text: "typed".into() },
            };
            rig.face.raw_input.try_send(event).unwrap();
            wait_for(&rig, &[&number, "typed"]);
        }
        app.remove();
        if round % 50 == 20 {
            let (app, ()) = rig.mount(NoView).unwrap_or_else(|e| panic!("round {round}: {e}"));
            wait_for(&rig, &[]);
            app.remove();
        }
    }
}

/// Two children that change at the same time.
struct Pair;

impl Component for Pair {
    type Face = [To<Add>; 2];
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let a = ui.mount(Adder("a", None), "a", s)?;
        let b = ui.mount(Adder("b", None), "b", s)?;
        ui.static_view(column([a.view(), b.view()]));
        Ok([a.face, b.face])
    }
}

#[test]
fn on_threads_the_last_change_of_every_child_is_shown() {
    let rig = Rig::threads();
    let (_app, children) = rig.mount(Pair).unwrap();
    for round in 1..=3000 {
        for to in children {
            to.try_send(Add(1)).unwrap();
        }
        let wanted = [
            "a".to_owned(),
            format!("a={round}"),
            "b".to_owned(),
            format!("b={round}"),
        ];
        let start = Instant::now();
        while rig.shown() != wanted {
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "round {round}: {:?}",
                rig.shown()
            );
            std::thread::yield_now();
        }
    }
}

// ---- One element is not taken for another

#[derive(Debug, Clone, PartialEq, Message)]
#[message(name = "mounts/Tick@1", reply = ())]
struct Tick(u32);

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "mounts/Count@1")]
struct Count(u32);

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "mounts/Items@1")]
struct Items(Vec<String>);

#[derive(Debug, Clone, PartialEq, Message)]
#[message(name = "mounts/SetItems@1", reply = ())]
struct SetItems(Vec<String>);

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "mounts/Log@1")]
struct Log(Vec<String>);

struct ChildWithTick;
impl Component for ChildWithTick {
    type Face = To<Tick>;
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Tick>, SetupError> {
        let c = ui.state::<Count>(s);
        let t = ui.message::<Tick>(s);
        s.group(c).on(t, |m: In<Tick>, c: &mut Count| c.0 += m.0);
        ui.static_view(text("child"));
        Ok(t)
    }
}

struct RootWithChildThenFail;
impl Component for RootWithChildThenFail {
    type Face = ();
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let _ = ui.mount(ChildWithTick, "c", s)?;
        Err(SetupError::new("parent", "fail after child", "none"))
    }
}

struct RootThatSendsUnregisteredTickToChildC;
impl Component for RootThatSendsUnregisteredTickToChildC {
    type Face = ();
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        // Deliberately do NOT register `t` with `ui.action(t)`!
        let t = s.message::<Tick>(Key::from("root/c"));
        ui.static_view(button("fire").sends(t, Tick(1)));
        Ok(())
    }
}

#[test]
fn a_child_whose_parent_was_refused_never_counts_as_having_been_there() {
    let mut rig = Rig::stepped();
    // 1. Mount a parent that mounts child "c" then fails its own build.
    assert!(rig.mount(RootWithChildThenFail).is_err());
    rig.settle();
    // 2. Mount a component whose view sends to unregistered Tick("root/c").
    // Since the first mount failed and never ran, a missing address should still be reported!
    let _app = rig.mount(RootThatSendsUnregisteredTickToChildC).unwrap();
    rig.click("fire");
    let facts = rig.face.facts.get().unwrap().unwrap();
    assert!(
        facts.without_address.contains("mounts/Tick@1"),
        "expected missing address to be reported, got without_address={:?}, dispatch_failures={}",
        facts.without_address,
        facts.dispatch_failures
    );
}

#[test]
fn on_threads_120_children_at_once_are_all_shown_through_a_full_queue() {
    struct Leaf(usize);
    impl Component for Leaf {
        type Face = To<Tick>;
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Tick>, SetupError> {
            let c = ui.state::<Count>(s);
            let t = ui.message::<Tick>(s);
            s.group(c).on(t, |m: In<Tick>, c: &mut Count| c.0 = m.0);
            let i = self.0;
            ui.view(
                move |c: Watch<Count>| Out(text(format!("k{i}={}", c.0))),
                (c.read_only(),),
                s,
            );
            Ok(t)
        }
    }
    struct Many(usize);
    impl Component for Many {
        type Face = Vec<To<Tick>>;
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<Vec<To<Tick>>, SetupError> {
            let mut tos = Vec::with_capacity(self.0);
            let mut slots = Vec::with_capacity(self.0);
            for i in 0..self.0 {
                let m = ui.mount(Leaf(i), &format!("n{i}"), s)?;
                tos.push(m.face);
                slots.push(m.slot);
            }
            ui.static_view(funga_mycena::stack(
                slots.iter().map(|sl| sl.view()).collect::<Vec<_>>(),
            ));
            Ok(tos)
        }
    }

    let rig = Rig::threads();
    let (_app, tos) = rig.mount(Many(120)).unwrap();
    for round in 1_u32..=50 {
        for to in &tos {
            to.try_send(Tick(round)).unwrap();
        }
        let start = Instant::now();
        loop {
            let shown = rig.shown();
            if shown.len() == 120 && shown.iter().all(|t| t.ends_with(&format!("={round}"))) {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "round {round}: host stayed asleep with {} texts (sample: {:?})",
                shown.len(),
                &shown[..shown.len().min(6)]
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

#[test]
fn a_parent_goes_before_the_handle_of_its_child() {
    struct Holder(Arc<Mutex<Option<ChildHandle>>>);
    impl Component for Holder {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let (h, m) = ui.mount_removable(ChildWithTick, "c", s)?;
            *self.0.lock().unwrap() = Some(h);
            ui.static_view(column([text("parent"), m.view()]));
            Ok(())
        }
    }

    for threaded in [false, true] {
        let rig = if threaded { Rig::threads() } else { Rig::stepped() };
        let held = Arc::new(Mutex::new(None));
        let (parent, ()) = rig.mount(Holder(Arc::clone(&held))).unwrap();
        if threaded {
            let start = Instant::now();
            while rig.shown() != ["parent", "child"] {
                assert!(start.elapsed() < Duration::from_secs(5), "{:?}", rig.shown());
                std::thread::sleep(Duration::from_millis(1));
            }
        } else {
            assert_eq!(rig.texts(), ["parent", "child"]);
        }
        // Remove parent BEFORE dropping ChildHandle!
        parent.remove();
        if threaded {
            let start = Instant::now();
            while !rig.shown().is_empty() {
                assert!(start.elapsed() < Duration::from_secs(5), "{:?}", rig.shown());
                std::thread::sleep(Duration::from_millis(1));
            }
        } else {
            assert!(rig.texts().is_empty(), "{:?}", rig.texts());
        }
        // Now drop ChildHandle later.
        drop(held.lock().unwrap().take());
        // Remount under same name immediately.
        let held2 = Arc::new(Mutex::new(None));
        let (_parent2, ()) = rig.mount(Holder(Arc::clone(&held2))).unwrap();
        if threaded {
            let start = Instant::now();
            while rig.shown() != ["parent", "child"] {
                assert!(start.elapsed() < Duration::from_secs(5), "{:?}", rig.shown());
                std::thread::sleep(Duration::from_millis(1));
            }
        } else {
            assert_eq!(rig.texts(), ["parent", "child"]);
        }
    }
}

#[test]
fn on_threads_a_child_may_show_its_view_long_before_its_parent() {
    struct FastChild(u32);
    impl Component for FastChild {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            ui.static_view(text(format!("child-{}", self.0)));
            Ok(())
        }
    }
    struct SlowParent(u32);
    impl Component for SlowParent {
        type Face = To<Tick>;
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Tick>, SetupError> {
            let c = ui.mount(FastChild(self.0), "c", s)?;
            let st = ui.state::<Count>(s);
            let tick = ui.message::<Tick>(s);
            s.group(st).on(tick, |m: In<Tick>, st: &mut Count| st.0 = m.0);
            let round = self.0;
            let slot = c.slot;
            ui.view(
                move |st: Watch<Count>| {
                    if st.0 == 0 {
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    Out(column([text(format!("parent-{round}-{}", st.0)), slot.view()]))
                },
                (st.read_only(),),
                s,
            );
            Ok(tick)
        }
    }

    let rig = Rig::threads();
    for round in 0..80_u32 {
        let (app, _tick) = rig.mount(SlowParent(round)).unwrap();
        let wanted = [format!("parent-{round}-0"), format!("child-{round}")];
        let start = Instant::now();
        while rig.shown() != wanted {
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "round {round}: got {:?}, wanted {wanted:?}",
                rig.shown()
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        app.remove();
    }
}

struct RemovableList;
impl Component for RemovableList {
    type Face = To<SetItems>;
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<SetItems>, SetupError> {
        let items = ui.state_with(Items(vec!["A".into(), "B".into()]), s);
        let set = ui.message::<SetItems>(s);
        s.group(items)
            .on(set, |m: In<SetItems>, st: &mut Items| st.0 = m.0.clone());
        ui.view(
            |items: Watch<Items>| {
                let rows: Vec<_> = items
                    .0
                    .iter()
                    .map(|name| {
                        column([
                            text_input(format!("field-{name}"), "").height(20.0),
                            button(format!("copy {name}"))
                                .id(format!("copy-{name}"))
                                .copies(name.clone())
                                .height(20.0),
                            text(format!("focus {name}"))
                                .visible(false)
                                .when(StyleState::GroupFocus("row".into()), StyleOverride::new().visible(true)),
                            text(format!("copied {name}")).visible(false).when(
                                StyleState::GroupCopied("row".into()),
                                StyleOverride::new().visible(true),
                            ),
                        ])
                        .width(300.0)
                        .group("row")
                    })
                    .collect();
                Out(column(rows))
            },
            (items.read_only(),),
            s,
        );
        Ok(set)
    }
}

#[test]
fn the_row_that_follows_a_removed_focused_one_is_not_marked() {
    let rig = Rig::stepped();
    let (_app, set) = rig.mount(RemovableList).unwrap();
    rig.settle();
    rig.focus("field-A");
    assert!(rig.texts().contains(&"focus A".to_owned()));
    // Remove row A; row B shifts into index 0 (old synthetic track id of row A!).
    set.try_send(SetItems(vec!["B".into()])).unwrap();
    let texts = rig.texts();
    assert!(
        !texts.contains(&"focus B".to_owned()),
        "row B wrongly lit up with GroupFocus after focused row A was removed: {texts:?}"
    );
}

#[test]
fn the_row_that_follows_a_removed_copied_one_is_not_marked() {
    let mut rig = Rig::stepped();
    let (_app, set) = rig.mount(RemovableList).unwrap();
    rig.click("copy A");
    assert!(rig.texts().contains(&"copied A".to_owned()));
    // Remove row A within 1.5s; row B shifts into index 0 (old synthetic track id of row A!).
    set.try_send(SetItems(vec!["B".into()])).unwrap();
    let texts = rig.texts();
    assert!(
        !texts.contains(&"copied B".to_owned()),
        "row B wrongly lit up with GroupCopied after copied row A was removed: {texts:?}"
    );
}

#[test]
fn a_group_without_an_id_in_a_card_with_one_is_not_marked_in_another_card() {
    struct NestedPress;
    impl Component for NestedPress {
        type Face = To<Tick>;
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Tick>, SetupError> {
            let lines = ui.state::<Count>(s);
            let tick = ui.message::<Tick>(s);
            s.group(lines).on(tick, |m: In<Tick>, c: &mut Count| c.0 += m.0);
            let card = |name: &str| {
                row([row([
                    button(format!("btn {name}")).height(20.0),
                    text(format!("inner-press {name}")).visible(false).when(
                        StyleState::GroupPressed("inner".into()),
                        StyleOverride::new().visible(true),
                    ),
                ])
                .group("inner")])
                .id(format!("card-{name}"))
                .group("outer")
                .width(300.0)
                .height(30.0)
            };
            ui.view(
                move |c: Watch<Count>| {
                    let mut items = Vec::new();
                    if c.0 > 0 {
                        items.push(card("NEW"));
                    }
                    items.push(card("A"));
                    Out(column(items))
                },
                (lines.read_only(),),
                s,
            );
            Ok(tick)
        }
    }

    let mut rig = Rig::stepped();
    let (_app, tick) = rig.mount(NestedPress).unwrap();
    let _at = rig.press("btn A");
    assert!(rig.texts().contains(&"inner-press A".to_owned()));
    tick.try_send(Tick(1)).unwrap();
    let texts = rig.texts();
    assert!(texts.contains(&"inner-press A".to_owned()), "{texts:?}");
    assert!(
        !texts.contains(&"inner-press NEW".to_owned()),
        "newly inserted card NEW wrongly got GroupPressed(inner): {texts:?}"
    );
}

#[test]
fn groups_of_the_same_name_within_each_other_are_told_apart() {
    struct NestedSame;
    impl Component for NestedSame {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            ui.static_view(
                column([
                    text("outer-only").height(20.0),
                    text("outer-hover").visible(false).when(
                        StyleState::GroupHover("card".into()),
                        StyleOverride::new().visible(true),
                    ),
                    column([
                        text("inner-only").height(20.0),
                        text("inner-hover").visible(false).when(
                            StyleState::GroupHover("card".into()),
                            StyleOverride::new().visible(true),
                        ),
                    ])
                    .group("card")
                    .width(200.0)
                    .height(40.0),
                ])
                .group("card")
                .width(300.0)
                .height(100.0),
            );
            Ok(())
        }
    }
    let mut rig = Rig::stepped();
    let _app = rig.mount(NestedSame).unwrap();
    rig.settle();
    // Hover outer-only (y=5): ONLY outer-hover, NOT inner-hover!
    rig.input(InputEventKind::PointerMove { x: 10.0, y: 5.0 });
    let t = rig.texts();
    assert!(t.contains(&"outer-hover".to_owned()), "{t:?}");
    assert!(!t.contains(&"inner-hover".to_owned()), "inner hovered on outer: {t:?}");
    // Hover inner-only (y=30): BOTH inner-hover and outer-hover!
    let list = rig.face.display_list.get().unwrap().unwrap();
    let (ix, iy) = list
        .cmds
        .iter()
        .find_map(|c| match c {
            DrawCmd::Text { x, y, text, .. } if text == "inner-only" => Some((*x + 3.0, *y + 3.0)),
            _ => None,
        })
        .unwrap();
    rig.input(InputEventKind::PointerMove { x: ix, y: iy });
    let t = rig.texts();
    assert!(t.contains(&"inner-hover".to_owned()), "{t:?}");
    assert!(t.contains(&"outer-hover".to_owned()), "{t:?}");
}

#[test]
fn pressed_and_copied_groups_stay_when_the_element_is_scrolled_out_of_sight() {
    struct TallPressCopy;
    impl Component for TallPressCopy {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            let filler = (0..40).map(|i| text(format!("filler {i}")).height(20.0));
            let content = [button("act").id("act").copies("hi").height(20.0)]
                .into_iter()
                .chain(filler);
            ui.static_view(
                column([
                    scroll(ScrollAxis::Y, "list", column(content.collect::<Vec<_>>())).height(100.0),
                    text("is-pressed").visible(false).when(
                        StyleState::GroupPressed("form".into()),
                        StyleOverride::new().visible(true),
                    ),
                    text("is-copied").visible(false).when(
                        StyleState::GroupCopied("form".into()),
                        StyleOverride::new().visible(true),
                    ),
                ])
                .group("form"),
            );
            Ok(())
        }
    }
    let mut rig = Rig::stepped();
    let _app = rig.mount(TallPressCopy).unwrap();
    let at = rig.press("act");
    assert!(rig.texts().contains(&"is-pressed".to_owned()));
    rig.face
        .scroll_cmd
        .try_send(ScrollCmd {
            scroll_id: "list".into(),
            kind: ScrollCmdKind::JumpToBottom,
        })
        .unwrap();
    let texts = rig.texts();
    assert!(texts.contains(&"filler 39".to_owned()), "{texts:?}");
    assert!(
        texts.contains(&"is-pressed".to_owned()),
        "GroupPressed lost when scrolled out of sight: {texts:?}"
    );
    rig.input(InputEventKind::PointerUp {
        x: at.0,
        y: at.1,
        button: 0,
        modifiers: 0,
    });
    // Fresh rig for GroupCopied scrolled out of sight.
    let mut rig = Rig::stepped();
    let _app = rig.mount(TallPressCopy).unwrap();
    rig.click("act");
    assert!(rig.texts().contains(&"is-copied".to_owned()), "{:?}", rig.texts());
    rig.face
        .scroll_cmd
        .try_send(ScrollCmd {
            scroll_id: "list".into(),
            kind: ScrollCmdKind::JumpToBottom,
        })
        .unwrap();
    let texts = rig.texts();
    assert!(texts.contains(&"filler 39".to_owned()), "{texts:?}");
    assert!(
        texts.contains(&"is-copied".to_owned()),
        "GroupCopied lost when scrolled out of sight: {texts:?}"
    );
}

#[test]
fn an_event_can_be_mapped_onto_an_event_of_the_same_kind() {
    struct SameTypeMap;
    impl Component for SameTypeMap {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let log = ui.state::<Log>(s);
            let drag = s.message::<DragEvent>(());
            let lnk = s.message::<LinkClick>(());
            let paste = s.message::<PastedImage>(());
            ui.on_drag(drag, |mut e| {
                e.tag = "mapped-drag".into();
                e
            });
            ui.on_link(lnk, |mut e| {
                e.target = "mapped-link".into();
                e
            });
            ui.on_paste_image(paste, |mut e| {
                e.width = 99;
                e
            });
            s.group(log)
                .on(drag, |m: In<DragEvent>, log: &mut Log| {
                    if !log.0.contains(&m.tag) {
                        log.0.push(m.tag.clone());
                    }
                })
                .on(lnk, |m: In<LinkClick>, log: &mut Log| {
                    log.0.push(m.target.clone());
                })
                .on(paste, |m: In<PastedImage>, log: &mut Log| {
                    log.0.push(format!("paste-{}", m.width));
                });
            ui.view(
                move |log: Watch<Log>| {
                    Out(column([
                        panel(text("grip")).id("grip").width(80.0).on_drag_mapped(drag, "raw"),
                        link("more", "app:raw").id("more").on_link_mapped(lnk),
                        text_input("field", "").on_paste_image_mapped(paste),
                        text(log.0.join(", ")),
                    ]))
                },
                (log.read_only(),),
                s,
            );
            Ok(())
        }
    }

    let mut rig = Rig::stepped();
    let _app = rig.mount(SameTypeMap).unwrap();
    rig.click("grip");
    rig.click("more");
    rig.focus("field");
    rig.input(InputEventKind::PasteImage {
        target_id: None,
        mime: "image/png".into(),
        bytes: BoundedList::try_new(vec![1; 8]).unwrap(),
        width: 7,
        height: 1,
    });
    let texts = rig.texts();
    let facts = rig.face.facts.get().unwrap().unwrap();
    assert!(
        texts.contains(&"mapped-drag, mapped-link, paste-99".to_owned()),
        "ui.on_drag/on_link/on_paste_image failed when M is the event type itself: texts={texts:?}, without_address={:?}",
        facts.without_address
    );
}

#[test]
fn a_refused_root_with_a_child_leaves_the_fragments_of_the_running_one() {
    struct ManualRoot;
    impl Component for ManualRoot {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            ui.static_view(column([text("first"), funga_mycena::child("root/c")]));
            Ok(())
        }
    }
    struct SecondRootWithChild;
    impl Component for SecondRootWithChild {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let c = ui.mount(ChildWithTick, "c", s)?;
            ui.static_view(column([text("second"), c.view()]));
            Ok(())
        }
    }

    let rig = Rig::stepped();
    let _first = rig.mount(ManualRoot).unwrap();
    rig.face
        .set_view
        .try_send(SetView::new("root/c", text("manual-child")))
        .unwrap();
    assert_eq!(rig.texts(), ["first", "manual-child"]);
    // Attempt a second root that mounts child "c" before bind_mount refuses "root".
    assert!(rig.mount(SecondRootWithChild).is_err());
    let texts = rig.texts();
    assert_eq!(
        texts,
        ["first", "manual-child"],
        "refused second root wiped first root's fragment: {texts:?}"
    );
}

#[test]
fn on_threads_a_refused_root_with_a_child_leaves_the_fragments_of_the_running_one() {
    struct ManualRoot;
    impl Component for ManualRoot {
        type Face = To<Tick>;
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Tick>, SetupError> {
            let cnt = ui.state::<Count>(s);
            let tick = ui.message::<Tick>(s);
            s.group(cnt).on(tick, |m: In<Tick>, c: &mut Count| c.0 += m.0);
            ui.view(
                |c: Watch<Count>| Out(column([text(format!("first-{}", c.0)), funga_mycena::child("root/c")])),
                (cnt.read_only(),),
                s,
            );
            Ok(tick)
        }
    }
    struct SlowSecondRootWithChild(Arc<std::sync::atomic::AtomicBool>);
    impl Component for SlowSecondRootWithChild {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let c = ui.mount(ChildWithTick, "c", s)?;
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(80));
            ui.static_view(column([text("second"), c.view()]));
            Ok(())
        }
    }

    let rig = Rig::threads();
    let (_first, tick) = rig.mount(ManualRoot).unwrap();
    rig.face
        .set_view
        .try_send(SetView::new("root/c", text("manual-child")))
        .unwrap();
    let start = Instant::now();
    while rig.shown() != ["first-0", "manual-child"] {
        assert!(start.elapsed() < Duration::from_secs(5), "{:?}", rig.shown());
        std::thread::sleep(Duration::from_millis(1));
    }

    let child_mounted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = Arc::clone(&child_mounted);
    let waker = std::thread::spawn(move || {
        while !flag.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::yield_now();
        }
        // FirstRoot updates its own view (setting Inbox::waiting = true!) while SecondRoot is still mid-build!
        let _ = tick.try_send(Tick(1));
    });

    assert!(rig.mount(SlowSecondRootWithChild(child_mounted)).is_err());
    waker.join().unwrap();
    std::thread::sleep(Duration::from_millis(80));
    let shown = rig.shown();
    assert_eq!(
        shown,
        ["first-1", "manual-child"],
        "refused second root on real threads wiped first root's fragment: {shown:?}"
    );
}

#[test]
fn a_handler_mounts_a_component_and_its_child_and_is_rolled_back() {
    #[derive(Debug, Clone, PartialEq, Message)]
    #[message(name = "mounts/DoMount@1", reply = ())]
    struct DoMount {
        fail_after: bool,
        round: u32,
    }

    #[derive(Debug, Clone, Default, PartialEq, State)]
    #[state(name = "mounts/MounterState@1")]
    struct MounterState;

    #[derive(Clone)]
    struct MounterLoc {
        face: MycenaFace,
        actions: ActionRegistryHandle,
        held: Arc<Mutex<Option<PluginHandle>>>,
    }

    struct DynamicChild(u32);
    impl Component for DynamicChild {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            ui.static_view(text(format!("dyn-child-{}", self.0)));
            Ok(())
        }
    }

    struct DynamicRoot(u32);
    impl Component for DynamicRoot {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let c = ui.mount(DynamicChild(self.0), "c", s)?;
            ui.static_view(column([text(format!("dyn-root-{}", self.0)), c.view()]));
            Ok(())
        }
    }

    struct MounterPlugin(MycenaFace, ActionRegistryHandle);
    impl Plugin for MounterPlugin {
        type Face = To<DoMount>;
        fn build(self, _: Key, s: &mut Setup) -> Result<To<DoMount>, SetupError> {
            let st = s.private_state_with((), MounterState);
            let cmd = s.message::<DoMount>(());
            let loc = MounterLoc {
                face: self.0,
                actions: self.1,
                held: Arc::new(Mutex::new(None)),
            };
            let _ = s
                .group(st)
                .local(loc)
                .on(
                    cmd,
                    |m: In<DoMount>, _: &MounterState, loc: Local<MounterLoc>, scope: Ctx| -> Result<(), HandlerErr> {
                        if let Some(old) = loc.held.lock().unwrap().take() {
                            old.remove();
                        }
                        let (h, ()) = scope
                            .mount(Root(DynamicRoot(m.round), loc.face, loc.actions.clone()), "dyn")
                            .map_err(|e| HandlerErr::Text(e.to_string()))?;
                        if m.fail_after {
                            // Dropping the handle would leave the component mounted.
                            h.remove();
                            return Err(HandlerErr::Text("rollback".into()));
                        }
                        *loc.held.lock().unwrap() = Some(h);
                        Ok(())
                    },
                )
                .finish();
            Ok(cmd)
        }
    }

    let rig = Rig::threads();
    let (_mh, cmd) = rig
        .rt
        .add(MounterPlugin(rig.face, rig.actions.clone()), "mounter")
        .unwrap();
    let wait_for = |wanted: &[String]| {
        let start = Instant::now();
        while rig.shown() != wanted {
            let waited = start.elapsed();
            assert!(waited < Duration::from_secs(5), "{:?}, not {wanted:?}", rig.shown());
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    for round in 1_u32..=40 {
        let fail_after = false;
        cmd.try_send(DoMount { fail_after, round }).unwrap();
        wait_for(&[format!("dyn-root-{round}"), format!("dyn-child-{round}")]);
    }
    // Takes down the one before, mounts and removes another one, and is rolled back. That one was mounted for
    // a moment and may be seen, but in the end the screen is empty and stays so.
    for round in 41..=60_u32 {
        let mount = |fail_after| cmd.try_send(DoMount { fail_after, round }).unwrap();
        mount(true);
        let (start, mut last_seen) = (Instant::now(), Instant::now());
        while last_seen.elapsed() < Duration::from_millis(40) {
            if !rig.shown().is_empty() {
                last_seen = Instant::now();
            }
            let waited = start.elapsed();
            assert!(
                waited < Duration::from_secs(5),
                "round {round}: {:?} stays",
                rig.shown()
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        mount(false);
        wait_for(&[format!("dyn-root-{round}"), format!("dyn-child-{round}")]);
    }
}

#[test]
fn a_focused_row_that_leaves_a_virtual_list_marks_no_other() {
    use funga_mycena::virtual_list;

    struct VListFocus;
    impl Component for VListFocus {
        type Face = To<Tick>;
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Tick>, SetupError> {
            let offset = ui.state::<Count>(s);
            let tick = ui.message::<Tick>(s);
            s.group(offset).on(tick, |m: In<Tick>, c: &mut Count| c.0 = m.0);
            ui.view(
                |off: Watch<Count>| {
                    let first = off.0 as u64;
                    let keys: Vec<String> = (first..first + 2).map(|i| format!("row-{i}")).collect();
                    let items: Vec<_> = (first..first + 2)
                        .map(|i| {
                            row([
                                text_input(format!("field-{i}"), "").width(80.0).height(20.0),
                                text(format!("foc-{i}"))
                                    .visible(false)
                                    .when(StyleState::GroupFocus("row".into()), StyleOverride::new().visible(true)),
                            ])
                            .group("row")
                            .width(250.0)
                            .height(30.0)
                        })
                        .collect();
                    Out(virtual_list("vl", 10, first, keys, items).height(100.0))
                },
                (offset.read_only(),),
                s,
            );
            Ok(tick)
        }
    }

    let rig = Rig::stepped();
    let (_app, tick) = rig.mount(VListFocus).unwrap();
    rig.settle();
    rig.focus("field-0");
    assert!(rig.texts().contains(&"foc-0".to_owned()), "{:?}", rig.texts());
    // Slice shifts from [0, 1] to [2, 3]: field-0 is no longer in the slice, while row-2 sits at vl item index 0!
    tick.try_send(Tick(2)).unwrap();
    let texts = rig.texts();
    assert!(
        !texts.contains(&"foc-2".to_owned()),
        "row-2 wrongly got GroupFocus when focused row-0 scrolled out of VirtualList slice: {texts:?}"
    );
}

/// Accepts the component, and is then refused itself.
struct RefusedAround(MycenaFace, ActionRegistryHandle);

impl Plugin for RefusedAround {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        let theme = s.state_with::<Theme>((), Theme::dark()).read_only();
        Ui::mount_root(ParentOfChild, &self.0, self.1, theme, s)?;
        Err(SetupError::new("around", "refused", "none, this is a test"))
    }
}

struct ParentOfChild;

impl Component for ParentOfChild {
    type Face = ();
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let child = ui.mount(ChildWithTick, "c", s)?;
        ui.static_view(column([child.view()]));
        Ok(())
    }
}

#[test]
fn a_component_never_runs_if_the_plugin_around_it_is_refused() {
    let mut rig = Rig::stepped();
    let around = RefusedAround(rig.face, rig.actions.clone());
    assert!(rig.rt.add(around, "app").is_err());
    assert!(rig.texts().is_empty(), "{:?}", rig.texts());
    let _app = rig.mount(RootThatSendsUnregisteredTickToChildC).unwrap();
    rig.click("fire");
    let nobody_takes = rig.face.facts.get().unwrap().unwrap().without_address;
    assert!(nobody_takes.contains("mounts/Tick@1"), "{nobody_takes:?}");
}

/// Rows without an id, each with a grip that has one, under as many lines as the state says.
struct Grips;

impl Component for Grips {
    type Face = To<Add>;
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Add>, SetupError> {
        let lines = ui.state::<Sum>(s);
        let add = ui.message::<Add>(s);
        s.group(lines).on(add, |m: In<Add>, n: &mut Sum| n.0 += m.0);
        let drag = ui.message::<DragEvent>(s);
        let events = ui.state::<Count>(s);
        s.group(events).on(drag, |_: In<DragEvent>, n: &mut Count| n.0 += 1);
        ui.view(
            move |lines: Watch<Sum>| {
                let above = (0..lines.0).map(|i| text(format!("line {i}")).height(20.0));
                let rows = ["A", "B", "C"].map(|name| {
                    row([
                        panel(text(format!("grip {name}")))
                            .id(format!("grip-{name}"))
                            .width(80.0)
                            .on_drag(drag, "row"),
                        text(format!("hover {name}"))
                            .visible(false)
                            .when(StyleState::GroupHover("row".into()), StyleOverride::new().visible(true)),
                    ])
                    .height(20.0)
                    .group("row")
                });
                Out(column(above.chain(rows).collect::<Vec<_>>()))
            },
            (lines.read_only(),),
            s,
        );
        Ok(add)
    }
}

#[test]
fn what_is_dragged_stays_hovered_when_the_rows_move() {
    let mut rig = Rig::stepped();
    let (_app, add) = rig.mount(Grips).unwrap();
    let (x, y) = rig.press("grip B");
    rig.input(InputEventKind::PointerMove { x: x + 30.0, y });
    let hovered = |rig: &Rig| -> Vec<_> { rig.texts().into_iter().filter(|t| t.starts_with("hover")).collect() };
    assert_eq!(hovered(&rig), ["hover B"]);
    for lines in 1..3 {
        rig.send(add, 1);
        assert_eq!(hovered(&rig), ["hover B"], "under {lines} lines");
    }
}

#[derive(Debug, Clone, PartialEq, Message)]
#[message(name = "mounts/Ping@1", reply = ())]
struct Ping(u32);

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "mounts/Cnt@1")]
struct Cnt(u32);

#[derive(Debug, Clone, PartialEq, Message)]
#[message(name = "mounts/SetRows@1", reply = ())]
struct SetRows(Vec<(String, String)>);

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "mounts/Rows@1")]
struct Rows(Vec<(String, String)>);

#[test]
fn a_child_whose_first_view_waits_for_a_message_gets_it_from_its_parent() {
    struct LazyChild;
    impl Component for LazyChild {
        type Face = To<Ping>;
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Ping>, SetupError> {
            let open = ui.message::<Ping>(s);
            // First view is only produced when `open` arrives!
            ui.view(|m: In<Ping>| Out(text(format!("opened-{}", m.0))), (open,), s);
            Ok(open)
        }
    }

    struct ParentOfLazy;
    impl Component for ParentOfLazy {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let child = ui.mount(LazyChild, "lazy", s)?;
            ui.static_view(column([button("open").sends(child.face, Ping(42)), child.view()]));
            Ok(())
        }
    }

    let mut rig = Rig::stepped();
    let _app = rig.mount(ParentOfLazy).unwrap();
    assert_eq!(rig.texts(), ["open"]);
    rig.click("open");
    let texts = rig.texts();
    let facts = rig.face.facts.get().unwrap().unwrap();
    assert!(
        texts.contains(&"opened-42".to_owned()),
        "child whose first view waited for message never received it: texts={texts:?}, without_address={:?}",
        facts.without_address
    );
}

#[test]
fn on_threads_a_child_is_reached_while_it_works_on_its_first_view() {
    struct SlowFirstViewChild;
    impl Component for SlowFirstViewChild {
        type Face = To<Ping>;
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Ping>, SetupError> {
            let cnt = ui.state::<Cnt>(s);
            let ping = ui.message::<Ping>(s);
            s.group(cnt).on(ping, |m: In<Ping>, c: &mut Cnt| c.0 += m.0);
            ui.view(
                |c: Watch<Cnt>| {
                    if c.0 == 0 {
                        std::thread::sleep(Duration::from_millis(80));
                    }
                    Out(text(format!("slow={}", c.0)))
                },
                (cnt.read_only(),),
                s,
            );
            Ok(ping)
        }
    }

    struct FastParent;
    impl Component for FastParent {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let child = ui.mount(SlowFirstViewChild, "slow", s)?;
            ui.static_view(column([button("go").id("go").sends(child.face, Ping(1)), child.view()]));
            Ok(())
        }
    }

    let mut rig = Rig::threads();
    let _app = rig.mount(FastParent).unwrap();
    // Wait until FastParent's button is visible (while SlowFirstViewChild is still sleeping 80ms!).
    let start = Instant::now();
    let (x, y) = loop {
        if let Some(dl) = rig.face.display_list.get().unwrap()
            && let Some(hb) = dl.hit_boxes.iter().find(|h| h.id == "go")
        {
            break (hb.rect.x + 3.0, hb.rect.y + 3.0);
        }
        assert!(start.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(1));
    };
    // Click "go" immediately while child is still computing its first view!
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
        rig.seq += 1;
        rig.face
            .raw_input
            .try_send(InputEvent {
                seq: rig.seq,
                ts_ns: rig.seq * 1_000_000,
                kind,
            })
            .unwrap();
    }
    let start = Instant::now();
    while !rig.shown().contains(&"slow=1".to_owned()) {
        if start.elapsed() > Duration::from_secs(2) {
            let facts = rig.face.facts.get().unwrap().unwrap();
            panic!(
                "click during slow child first view was lost! shown={:?}, without_address={:?}, failures={}",
                rig.shown(),
                facts.without_address,
                facts.dispatch_failures
            );
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn on_threads_nothing_is_left_of_a_mount_made_while_its_maker_goes() {
    #[derive(Debug, Clone, Default, PartialEq, State)]
    #[state(name = "mounts/MntSt@1")]
    struct MntSt;

    #[derive(Clone)]
    struct MntLoc {
        face: MycenaFace,
        actions: ActionRegistryHandle,
        held: Arc<Mutex<Vec<PluginHandle>>>,
    }

    struct DynLeaf(u32);
    impl Component for DynLeaf {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            ui.static_view(text(format!("dyn-{}", self.0)));
            Ok(())
        }
    }

    struct Mounter(MycenaFace, ActionRegistryHandle, Arc<Mutex<Vec<PluginHandle>>>);
    impl Plugin for Mounter {
        type Face = To<Ping>;
        fn build(self, _: Key, s: &mut Setup) -> Result<To<Ping>, SetupError> {
            let st = s.private_state_with((), MntSt);
            let cmd = s.message::<Ping>(());
            let loc = MntLoc {
                face: self.0,
                actions: self.1,
                held: self.2,
            };
            let _ = s
                .group(st)
                .local(loc)
                .on(
                    cmd,
                    |m: In<Ping>, _: &MntSt, loc: Local<MntLoc>, ctx: Ctx| -> Result<(), HandlerErr> {
                        if let Ok((h, ())) = ctx.mount(Root(DynLeaf(m.0), loc.face, loc.actions.clone()), "dyn") {
                            loc.held.lock().unwrap().push(h);
                        }
                        Ok(())
                    },
                )
                .finish();
            Ok(cmd)
        }
    }

    let rig = Rig::threads();
    for round in 0..40_u32 {
        let held = Arc::new(Mutex::new(Vec::new()));
        let (mh, cmd) = rig
            .rt
            .add(Mounter(rig.face, rig.actions.clone(), Arc::clone(&held)), "m")
            .unwrap();
        let _ = cmd.try_send(Ping(round));
        // Remove parent concurrently while handler may be mounting!
        mh.remove();
        for h in held.lock().unwrap().drain(..) {
            h.remove();
        }
    }
    let start = Instant::now();
    while !rig.shown().is_empty() {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "leftover view after concurrent mount+remove: {:?}",
            rig.shown()
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

#[test]
fn all_marks_follow_a_row_that_moves_and_end_when_it_goes_or_is_renamed() {
    struct DynamicRows;
    impl Component for DynamicRows {
        type Face = To<SetRows>;
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<SetRows>, SetupError> {
            let rows = ui.state_with(Rows(vec![("a".into(), "A".into()), ("b".into(), "B".into())]), s);
            let set = ui.message::<SetRows>(s);
            let drag = ui.message::<DragEvent>(s);
            s.group(rows).on(set, |m: In<SetRows>, r: &mut Rows| r.0 = m.0.clone());
            ui.view(
                move |rows: Watch<Rows>| {
                    let list: Vec<_> = rows
                        .0
                        .iter()
                        .map(|(id, label)| {
                            row([
                                panel(text_input(format!("f-{id}"), "")).width(40.0).height(20.0),
                                button(format!("cp-{label}"))
                                    .id(format!("cp-{id}"))
                                    .copies(label.clone())
                                    .height(20.0),
                                panel(text(format!("dg-{label}")))
                                    .id(format!("dg-{id}"))
                                    .width(50.0)
                                    .height(20.0)
                                    .on_drag(drag, id.clone()),
                                text(format!("H-{label}"))
                                    .visible(false)
                                    .when(StyleState::GroupHover("row".into()), StyleOverride::new().visible(true)),
                                text(format!("P-{label}")).visible(false).when(
                                    StyleState::GroupPressed("row".into()),
                                    StyleOverride::new().visible(true),
                                ),
                                text(format!("F-{label}"))
                                    .visible(false)
                                    .when(StyleState::GroupFocus("row".into()), StyleOverride::new().visible(true)),
                                text(format!("C-{label}")).visible(false).when(
                                    StyleState::GroupCopied("row".into()),
                                    StyleOverride::new().visible(true),
                                ),
                            ])
                            .group("row")
                            .width(380.0)
                            .height(25.0)
                        })
                        .collect();
                    Out(column(list))
                },
                (rows.read_only(),),
                s,
            );
            Ok(set)
        }
    }

    let mut rig = Rig::stepped();
    let (_app, set) = rig.mount(DynamicRows).unwrap();

    // 1. Focus f-a, copy cp-a, start dragging dg-a (hover_follows becomes false, press & hover stay with dg-a!).
    rig.click("cp-A");
    let t_cp = rig.texts();
    assert!(t_cp.contains(&"C-A".into()), "after click cp-A: {t_cp:?}");
    let (dx, dy) = rig.press("dg-A");
    // Move 15px to start active drag!
    rig.input(InputEventKind::PointerMove { x: dx + 15.0, y: dy });
    // Also re-focus f-a via focus_cmd while dragging so all 4 marks are active simultaneously!
    rig.focus("f-a");
    let t = rig.texts();
    assert!(
        t.contains(&"F-A".into())
            && t.contains(&"C-A".into())
            && t.contains(&"P-A".into())
            && t.contains(&"H-A".into()),
        "before swap: {t:?}"
    );
    assert!(
        !t.contains(&"F-B".into())
            && !t.contains(&"C-B".into())
            && !t.contains(&"P-B".into())
            && !t.contains(&"H-B".into()),
        "{t:?}"
    );

    // 2. Swap A and B while dragging dg-a, focused f-a, copied cp-a!
    set.try_send(SetRows(vec![("b".into(), "B".into()), ("a".into(), "A".into())]))
        .unwrap();
    let t = rig.texts();
    assert!(t.contains(&"F-A".into()), "focus lost on swap: {t:?}");
    assert!(t.contains(&"C-A".into()), "copied lost on swap: {t:?}");
    assert!(t.contains(&"P-A".into()), "pressed lost on swap: {t:?}");
    assert!(t.contains(&"H-A".into()), "hover during drag lost on swap: {t:?}");
    assert!(
        !t.contains(&"F-B".into())
            && !t.contains(&"C-B".into())
            && !t.contains(&"P-B".into())
            && !t.contains(&"H-B".into()),
        "B wrongly marked on swap: {t:?}"
    );

    // 3. Rename A's id from "a" to "a2" (same position!): old marks on A must clear, and B must NOT get F/C/P
    //    (note: renaming "dg-a" cancels active_drag so hover_follows becomes true and the stationary pointer at
    //    row 0 legitimately hovers B; moving pointer away clears H-B as well).
    set.try_send(SetRows(vec![("b".into(), "B".into()), ("a2".into(), "A".into())]))
        .unwrap();
    let t = rig.texts();
    assert!(
        !t.contains(&"F-A".into())
            && !t.contains(&"C-A".into())
            && !t.contains(&"P-A".into())
            && !t.contains(&"H-A".into()),
        "marks stayed on A after id rename: {t:?}"
    );
    assert!(
        !t.contains(&"F-B".into()) && !t.contains(&"C-B".into()) && !t.contains(&"P-B".into()),
        "B wrongly stole F/C/P after A id rename: {t:?}"
    );
    rig.input(InputEventKind::PointerLeave);
    let t = rig.texts();
    assert!(!t.contains(&"H-B".into()), "H-B did not clear on PointerLeave: {t:?}");

    // 4. Re-arm all 4 marks on A2, then REMOVE A2 completely (disappear while focused/copied/pressed/dragged)!
    rig.click("cp-A");
    let (dx2, dy2) = rig.press("dg-A");
    rig.input(InputEventKind::PointerMove { x: dx2 + 15.0, y: dy2 });
    rig.focus("f-a2");
    let t = rig.texts();
    assert!(
        t.contains(&"F-A".into())
            && t.contains(&"C-A".into())
            && t.contains(&"P-A".into())
            && t.contains(&"H-A".into()),
        "re-arm on A2 failed: {t:?}"
    );
    set.try_send(SetRows(vec![("b".into(), "B".into())])).unwrap();
    let t = rig.texts();
    assert!(
        !t.contains(&"F-B".into())
            && !t.contains(&"C-B".into())
            && !t.contains(&"P-B".into())
            && !t.contains(&"H-B".into()),
        "B wrongly got marks when A2 disappeared: {t:?}"
    );
}

#[test]
fn what_has_no_id_in_a_row_with_one_goes_where_the_row_goes() {
    struct UnnamedFocusRows;
    impl Component for UnnamedFocusRows {
        type Face = To<SetRows>;
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<SetRows>, SetupError> {
            let rows = ui.state_with(
                Rows(vec![("row-a".into(), "A".into()), ("row-b".into(), "B".into())]),
                s,
            );
            let set = ui.message::<SetRows>(s);
            s.group(rows).on(set, |m: In<SetRows>, r: &mut Rows| r.0 = m.0.clone());
            ui.view(
                move |rows: Watch<Rows>| {
                    let list: Vec<_> = rows
                        .0
                        .iter()
                        .map(|(row_id, label)| {
                            row([
                                // Unnamed focusable button inside a named row!
                                button(format!("btn-{label}")).focusable(true).height(20.0),
                                text(format!("F-{label}"))
                                    .visible(false)
                                    .when(StyleState::GroupFocus("row".into()), StyleOverride::new().visible(true)),
                                text(format!("P-{label}")).visible(false).when(
                                    StyleState::GroupPressed("row".into()),
                                    StyleOverride::new().visible(true),
                                ),
                            ])
                            .id(row_id.clone())
                            .group("row")
                            .width(300.0)
                            .height(25.0)
                        })
                        .collect();
                    Out(column(list))
                },
                (rows.read_only(),),
                s,
            );
            Ok(set)
        }
    }

    let mut rig = Rig::stepped();
    let (_app, set) = rig.mount(UnnamedFocusRows).unwrap();

    // Press (and thus focus) unnamed button inside row-a!
    let _at = rig.press("btn-A");
    let t = rig.texts();
    assert!(t.contains(&"F-A".into()) && t.contains(&"P-A".into()), "initial: {t:?}");
    assert!(
        !t.contains(&"F-B".into()) && !t.contains(&"P-B".into()),
        "initial: {t:?}"
    );

    // Swap row-a and row-b!
    set.try_send(SetRows(vec![
        ("row-b".into(), "B".into()),
        ("row-a".into(), "A".into()),
    ]))
    .unwrap();
    let t = rig.texts();
    // P-A should follow row-a (find_again finds row-a) and NOT jump to B.
    assert!(
        t.contains(&"P-A".into()) && !t.contains(&"P-B".into()),
        "press jumped on swap: {t:?}"
    );
    // Does F-B wrongly steal GroupFocus from row-a?!
    assert!(
        !t.contains(&"F-B".into()),
        "Row B stole GroupFocus from unnamed button in Row A on swap: {t:?}"
    );
}

#[test]
fn nothing_of_a_removed_child_marks_the_group_around_it() {
    struct OldChild;
    impl Component for OldChild {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            // Unnamed copy button! Its track_id is synthetic (__mycena_n:...), NOT prefixed with "c/".
            ui.static_view(button("copy-old").copies("secret").height(20.0));
            Ok(())
        }
    }
    struct ChildHolder(Arc<Mutex<Option<ChildHandle>>>);
    impl Component for ChildHolder {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let (handle, child) = ui.mount_removable(OldChild, "c", s)?;
            *self.0.lock().unwrap() = Some(handle);
            let copied = text("PARENT-COPIED").visible(false).when(
                StyleState::GroupCopied("card".into()),
                StyleOverride::new().visible(true),
            );
            ui.static_view(column([child.view(), copied]).id("card").group("card"));
            Ok(())
        }
    }

    let mut rig = Rig::stepped();
    let held = Arc::new(Mutex::new(None));
    let _app = rig.mount(ChildHolder(Arc::clone(&held))).unwrap();

    // Click unnamed copy button in OldChild!
    rig.click("copy-old");
    let t = rig.texts();
    assert!(
        t.contains(&"PARENT-COPIED".into()),
        "initial parent group copied: {t:?}"
    );

    // Remove OldChild! Does PARENT-COPIED stay lit because purge_scoped_state missed synthetic id?!
    drop(held.lock().unwrap().take());
    let t_after_remove = rig.texts();
    assert!(
        !t_after_remove.contains(&"PARENT-COPIED".into()),
        "removed child's unnamed copied button kept parent's GroupCopied lit: {t_after_remove:?}"
    );
}

#[test]
fn a_mapping_of_the_parent_comes_before_the_plain_target_of_the_child() {
    struct ChildPlain(To<LinkClick>);
    impl Component for ChildPlain {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            // Child registers plain action, NOT a mapping!
            ui.action(self.0);
            ui.static_view(link("child-lnk", "app:from-child").id("child-lnk").on_link(self.0));
            Ok(())
        }
    }
    struct ParentMapped(To<LinkClick>);
    impl Component for ParentMapped {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            ui.on_link(self.0, |mut e| {
                e.target = format!("parent-mapped:{}", e.target);
                e
            });
            let c = ui.mount(ChildPlain(self.0), "c", s)?;
            ui.static_view(column([c.view()]));
            Ok(())
        }
    }

    struct Sink;
    impl Plugin for Sink {
        type Face = (To<LinkClick>, funga_stroma::Read<Log>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let log = s.state::<Log>(());
            let l = s.message::<LinkClick>(());
            s.group(log)
                .on(l, |m: In<LinkClick>, log: &mut Log| log.0.push(m.target.clone()));
            Ok((l, log.read_only()))
        }
    }

    let mut rig = Rig::stepped();
    let (_s, (l, log)) = rig.rt.add(Sink, "sink").unwrap();
    let _app = rig.mount(ParentMapped(l)).unwrap();
    rig.click("child-lnk");
    let got = log.get().unwrap().unwrap().0;
    assert_eq!(
        got,
        ["parent-mapped:app:from-child"],
        "parent mapping should win once: {got:?}"
    );
}

#[test]
fn on_threads_the_children_of_a_refused_root_are_never_shown() {
    struct NoisyChild;
    impl Component for NoisyChild {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            ui.static_view(text("SECRET-CHILD"));
            Ok(())
        }
    }
    struct FailingRoot;
    impl Component for FailingRoot {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            for i in 0..10 {
                let _ = ui.mount(NoisyChild, &format!("c{i}"), s)?;
            }
            Err(SetupError::new("root", "refused", "nope"))
        }
    }
    let rig = Rig::threads();
    for _ in 0..30 {
        assert!(rig.mount(FailingRoot).is_err());
        assert!(
            !rig.shown().iter().any(|s| s == "SECRET-CHILD"),
            "child of refused root appeared!"
        );
    }
}

#[test]
fn on_threads_a_child_is_reached_through_its_parent_from_the_start() {
    struct SilentChild;
    impl Component for SilentChild {
        type Face = To<Ping>;
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<Ping>, SetupError> {
            let cnt = ui.state::<Cnt>(s);
            let ping = ui.message::<Ping>(s);
            s.group(cnt).on(ping, |m: In<Ping>, c: &mut Cnt| c.0 += m.0);
            ui.view(|c: Watch<Cnt>| Out(text(format!("got={}", c.0))), (cnt.read_only(),), s);
            Ok(ping)
        }
    }
    struct ManyChildrenParent;
    impl Component for ManyChildrenParent {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let mut last = None;
            let mut slots = Vec::new();
            for i in 0..80 {
                let c = ui.mount(SilentChild, &format!("c{i}"), s)?;
                last = Some(c.face);
                slots.push(c.slot);
            }
            let target = last.unwrap();
            ui.static_view(column([
                button("hit-last").id("hit-last").sends(target, Ping(7)),
                slots.last().unwrap().view(),
            ]));
            Ok(())
        }
    }

    for round in 0..30 {
        let mut rig = Rig::threads();
        let _app = rig.mount(ManyChildrenParent).unwrap();
        let start = Instant::now();
        let (x, y) = loop {
            if let Some(dl) = rig.face.display_list.get().unwrap()
                && let Some(hb) = dl.hit_boxes.iter().find(|h| h.id == "hit-last")
            {
                break (hb.rect.x + 3.0, hb.rect.y + 3.0);
            }
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "round {round}: hit-last never appeared"
            );
            std::thread::yield_now();
        };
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
            rig.seq += 1;
            rig.face
                .raw_input
                .try_send(InputEvent {
                    seq: rig.seq,
                    ts_ns: rig.seq * 1_000_000,
                    kind,
                })
                .unwrap();
        }
        let start = Instant::now();
        while !rig.shown().contains(&"got=7".to_owned()) {
            if start.elapsed() > Duration::from_secs(2) {
                let facts = rig.face.facts.get().unwrap().unwrap();
                panic!(
                    "round {round}: early click on parent button targeting child failed before child's first view: shown={:?}, without_address={:?}, failures={}",
                    rig.shown(),
                    facts.without_address,
                    facts.dispatch_failures
                );
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

#[test]
fn with_a_mapping_and_the_plain_target_each_event_arrives_once() {
    struct BothOnSameTarget(To<DragEvent>, To<LinkClick>, To<PastedImage>);
    impl Component for BothOnSameTarget {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            // Register BOTH plain and mapped on the same targets!
            ui.action(self.0);
            ui.on_drag(self.0, |mut e| {
                e.tag = format!("mapped:{}", e.tag);
                e
            });
            ui.action(self.1);
            ui.on_link(self.1, |mut e| {
                e.target = format!("mapped:{}", e.target);
                e
            });
            ui.action(self.2);
            ui.on_paste_image(self.2, |mut e| {
                e.width += 100;
                e
            });
            ui.static_view(column([
                panel(text("grip")).id("grip").width(80.0).on_drag(self.0, "d"),
                link("more", "app:raw").id("more").on_link(self.1),
                text_input("field", "").on_paste_image(self.2),
                button("direct").sends(
                    self.1,
                    LinkClick {
                        id: "direct".into(),
                        target: "app:plain".into(),
                        modifiers: 0,
                        owner_plugin_id: None,
                    },
                ),
            ]));
            Ok(())
        }
    }

    struct Sink;
    impl Plugin for Sink {
        type Face = (To<DragEvent>, To<LinkClick>, To<PastedImage>, funga_stroma::Read<Log>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let log = s.state::<Log>(());
            let d = s.message::<DragEvent>(());
            let l = s.message::<LinkClick>(());
            let p = s.message::<PastedImage>(());
            s.group(log)
                .on(d, |m: In<DragEvent>, log: &mut Log| {
                    log.0.push(format!("drag:{}", m.tag))
                })
                .on(l, |m: In<LinkClick>, log: &mut Log| {
                    log.0.push(format!("link:{}", m.target))
                })
                .on(p, |m: In<PastedImage>, log: &mut Log| {
                    log.0.push(format!("paste:{}", m.width))
                });
            Ok((d, l, p, log.read_only()))
        }
    }

    let mut rig = Rig::stepped();
    let (_s, (d, l, p, log)) = rig.rt.add(Sink, "sink").unwrap();
    // Also register manually in ActionRegistry!
    rig.actions.register(d);
    rig.actions.register(l);
    rig.actions.register(p);

    let (app, ()) = rig.mount(BothOnSameTarget(d, l, p)).unwrap();
    rig.click("more");
    rig.click("direct");
    rig.focus("field");
    rig.input(InputEventKind::PasteImage {
        target_id: None,
        mime: "image/png".into(),
        bytes: BoundedList::try_new(vec![1; 4]).unwrap(),
        width: 7,
        height: 1,
    });
    rig.settle();
    let got = log.get().unwrap().unwrap().0;
    assert_eq!(
        got,
        ["link:mapped:app:raw", "link:app:plain", "paste:107"],
        "expected each event exactly once with mapping first and direct send unmapped: {got:?}"
    );

    // After removing the component with mappings, ActionRegistry fallback answers plain once!
    app.remove();
    rig.settle();
    struct PlainOnly(To<LinkClick>);
    impl Component for PlainOnly {
        type Face = ();
        fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
            ui.static_view(link("more2", "app:raw2").id("more2").on_link(self.0));
            Ok(())
        }
    }
    let _app2 = rig.mount(PlainOnly(l)).unwrap();
    rig.click("more2");
    let got2 = log.get().unwrap().unwrap().0;
    assert_eq!(
        got2.last().map(String::as_str),
        Some("link:app:raw2"),
        "ActionRegistry fallback after mapping removed failed: {got2:?}"
    );
}

#[test]
fn a_fragment_that_comes_again_inherits_nothing_from_the_one_before() {
    let rig = &mut Rig::stepped();
    let show = |rig: &Rig, key: &str, view| rig.face.set_view.try_send(SetView::new(key, view)).unwrap();
    let marked = |name: &str| {
        let mark = |what: &str, state: StyleState| {
            text(format!("{what} {name}"))
                .visible(false)
                .when(state, StyleOverride::new().visible(true))
        };
        column([
            button(format!("copy {name}")).copies(name).focusable(true),
            mark("focus", StyleState::GroupFocus("card".into())),
            mark("copied", StyleState::GroupCopied("card".into())),
        ])
        .group("card")
    };
    for key in ["root/a", "beside"] {
        show(rig, "root", column([funga_mycena::child(key)]));
        show(rig, key, marked("old"));
        rig.click("copy old");
        assert_eq!(rig.texts(), ["copy old", "focus old", "copied old"], "{key}");
        rig.face
            .remove_view
            .try_send(funga_mycena::RemoveView::new(key))
            .unwrap();
        rig.settle();
        show(rig, key, marked("new"));
        assert_eq!(rig.texts(), ["copy new"], "{key}");
        rig.face
            .remove_view
            .try_send(funga_mycena::RemoveView::new(key))
            .unwrap();
    }
}

#[test]
fn what_is_deep_in_a_view_is_told_apart_without_ids() {
    let rig = &mut Rig::stepped();
    let cell = |name: &str| {
        let mark = text(format!("hover {name}")).visible(false).when(
            StyleState::GroupHover("cell".into()),
            StyleOverride::new().visible(true),
        );
        row([text(format!("cell {name}")), mark]).height(20.0).group("cell")
    };
    let mut view = column([cell("A"), cell("B")]);
    for _ in 0..55 {
        view = column([view]).padding(0.0).gap(0.0);
    }
    let key = format!("root/{}", "long-name-".repeat(17));
    let set_view = |key: &str, view| rig.face.set_view.try_send(SetView::new(key, view)).unwrap();
    set_view("root", column([funga_mycena::child(&key)]));
    set_view(&key, view);
    rig.press("cell B");
    assert_eq!(rig.texts(), ["cell A", "cell B", "hover B"]);
}

/// Has an overlay on something without an id, with a grip in it.
struct GripInOverlay;

impl Component for GripInOverlay {
    type Face = funga_stroma::Read<Notes>;
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let (notes, drag) = (ui.state::<Notes>(s), ui.message::<DragEvent>(s));
        s.group(notes)
            .on(drag, |m: In<DragEvent>, notes: &mut Notes| notes.0.push(m.id.clone()));
        let grip = panel(text("grip"))
            .id("grip")
            .width(80.0)
            .height(20.0)
            .on_drag(drag, "t");
        let (below, start) = (funga_mycena::OverlaySide::Bottom, funga_mycena::OverlayAlign::Start);
        ui.static_view(funga_mycena::overlay(text("anchor"), below, start, Some(grip)));
        Ok(notes.read_only())
    }
}

struct AroundGrip;

impl Component for AroundGrip {
    type Face = funga_stroma::Read<Notes>;
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let child = ui.mount(GripInOverlay, "pane", s)?;
        ui.static_view(column([child.view()]));
        Ok(child.face)
    }
}

#[test]
fn a_component_gets_its_own_ids_from_an_overlay_on_something_without_one() {
    let mut rig = Rig::stepped();
    let (_app, notes) = rig.mount(AroundGrip).unwrap();
    rig.click("grip");
    let ids = notes.get().unwrap().unwrap().0;
    assert!(!ids.is_empty() && ids.iter().all(|id| id == "grip"), "{ids:?}");
}
