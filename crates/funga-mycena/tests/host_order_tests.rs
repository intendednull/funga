//! Pictures and keys reach the host in the order they were sent, and a key whose target is gone is not lost in silence.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

use funga_mycena::host::MOD_CTRL;
use funga_mycena::proto::{InputEvent, InputEventKind};
use funga_mycena::view::{child, column, text, text_input};
use funga_mycena::{
    ActionRegistry, FocusCmd, MycenaConfig, MycenaFace, MycenaFacts, MycenaHost, MycenaPlugin, RemoveView, SetView,
    SetViews, TextSubmit, View,
};
use funga_stroma::{In, Key, Plugin, Runtime, Setup, SetupError, To};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Counts what was submitted.
struct Sink(Arc<AtomicU64>);

impl Plugin for Sink {
    type Face = To<TextSubmit>;
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let to = s.message::<TextSubmit>("t".to_owned());
        let n = self.0;
        s.actor(
            move |_: In<TextSubmit>| {
                n.fetch_add(1, Ordering::SeqCst);
                async {}
            },
            to,
        );
        Ok(to)
    }
}

/// Writes down the keys that a field gives away.
struct Keys(Arc<std::sync::Mutex<Vec<String>>>);

impl Plugin for Keys {
    type Face = To<funga_mycena::KeyPress>;
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let to = s.message::<funga_mycena::KeyPress>("list".to_owned());
        s.actor(
            move |m: In<funga_mycena::KeyPress>| {
                self.0.lock().unwrap().push(m.into_inner().key);
                async {}
            },
            to,
        );
        Ok(to)
    }
}

struct Rig {
    rt: Runtime,
    face: MycenaFace,
    submitted: Arc<AtomicU64>,
    to: To<TextSubmit>,
    actions: funga_mycena::ActionRegistryHandle,
    keys: To<funga_mycena::KeyPress>,
    heard: Arc<std::sync::Mutex<Vec<String>>>,
}

impl Rig {
    /// Field `a` is there and has the keyboard.
    fn new() -> Self {
        let rt = Runtime::stepped(1);
        let submitted = Arc::new(AtomicU64::new(0));
        let (_, to) = rt.add(Sink(Arc::clone(&submitted)), "sink").unwrap();
        let heard = Arc::default();
        let (_, keys) = rt.add(Keys(Arc::clone(&heard)), "keys").unwrap();
        let actions = ActionRegistry::new().into_shared();
        actions.register(to);
        actions.register(keys);
        let (_, face) = rt
            .add(
                MycenaPlugin::new(MycenaConfig::headless(400.0, 300.0).with_actions(actions.clone())),
                "m",
            )
            .unwrap();
        let rig = Self {
            rt,
            face,
            submitted,
            to,
            actions,
            keys,
            heard,
        };
        rig.show("a");
        rig.face.focus_cmd.try_send(FocusCmd::new("a")).unwrap();
        rig.settle();
        assert_eq!(rig.face.focus.get().unwrap().unwrap().focused_id.as_deref(), Some("a"));
        rig
    }

    fn view(&self, id: &str) -> View {
        column([text_input(id, "t".to_owned()).on_submit(self.to)])
    }

    fn show(&self, id: &str) {
        self.face
            .set_view
            .try_send(SetView::new("root", self.view(id)))
            .unwrap();
    }

    fn press(&self, key: &str) {
        let kind = InputEventKind::KeyDown {
            key: key.into(),
            modifiers: 0,
            repeat: false,
        };
        self.face
            .raw_input
            .try_send(InputEvent { seq: 9, ts_ns: 9, kind })
            .unwrap();
    }

    fn settle(&self) {
        self.rt.advance_by(Duration::from_millis(100), 100_000);
    }

    fn facts(&self) -> MycenaFacts {
        self.face.facts.get().unwrap().unwrap()
    }
}

#[test]
fn a_key_goes_to_the_picture_it_was_pressed_on() {
    type Send = fn(&Rig);
    let newer: [(&str, Send); 2] = [
        ("one view", |r| r.show("b")),
        ("several views", |r| {
            r.face
                .set_views
                .try_send(SetViews::try_new(vec![SetView::new("root", r.view("b"))]).unwrap())
                .unwrap()
        }),
    ];
    for (name, newer) in newer {
        for before in [0, 1, 5] {
            let rig = Rig::new();
            for _ in 0..before {
                rig.show("a");
                rig.face
                    .set_views
                    .try_send(SetViews::try_new(vec![SetView::new("root", rig.view("a"))]).unwrap())
                    .unwrap();
            }
            rig.press("Enter");
            newer(&rig);
            rig.settle();
            assert_eq!(
                rig.submitted.load(Ordering::SeqCst),
                1,
                "{name}, {before} pictures before the key"
            );
            assert_eq!(rig.facts().keys_without_target, 0);
            // The newer picture is there all the same: the next key finds nobody.
            rig.press("Enter");
            rig.settle();
            assert_eq!(
                (rig.submitted.load(Ordering::SeqCst), rig.facts().keys_without_target),
                (1, 1),
                "{name}"
            );
        }
    }
}

#[test]
fn a_view_that_goes_and_comes_back_is_there() {
    let rig = Rig::new();
    rig.face.set_view.try_send(SetView::new("root", child("part"))).unwrap();
    rig.settle();
    // The last word counts, whatever kind of message it came by.
    rig.face.remove_view.try_send(RemoveView::new("part")).unwrap();
    rig.face.set_view.try_send(SetView::new("part", text("new"))).unwrap();
    // This one is of a kind that was sent before.
    rig.face.remove_view.try_send(RemoveView::new("other")).unwrap();
    rig.settle();
    let drawn = |rig: &Rig| format!("{:?}", rig.face.display_list.get().unwrap().unwrap().cmds);
    assert!(drawn(&rig).contains("\"new\""));
}

#[test]
fn many_pictures_without_a_key_between_them_are_laid_out_once() {
    let rig = Rig::new();
    let before = rig.facts().frames_laid_out;
    for i in 0..40 {
        rig.show(if i % 2 == 0 { "b" } else { "a" });
    }
    rig.settle();
    assert_eq!(rig.facts().frames_laid_out - before, 1);
}

#[test]
fn a_key_that_finds_its_target_gone_is_counted_and_others_are_not() {
    let field = |id: &str| -> View { column([text_input(id, "t".to_owned())]) };
    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 300.0));
    host.set_root_view(field("a"));
    let mut seq = 0;
    let mut give = |host: &mut MycenaHost, kind: InputEventKind| {
        seq += 1;
        host.handle_input(InputEvent { seq, ts_ns: seq, kind });
        host.facts().keys_without_target
    };
    let key = |key: &str, modifiers| InputEventKind::KeyDown {
        key: key.into(),
        modifiers,
        repeat: false,
    };
    let typed = || InputEventKind::TextInsert { text: "x".into() };
    assert_eq!(give(&mut host, typed()), 0, "nothing had the keyboard");
    host.set_focus(Some("a".into()));
    assert_eq!(give(&mut host, typed()), 0, "the field is there");
    host.set_root_view(field("b"));
    assert_eq!(give(&mut host, key("x", 0)), 0, "its text comes for itself");
    assert_eq!(give(&mut host, typed()), 1);
    assert_eq!(give(&mut host, key("Enter", 0)), 2);
    assert_eq!(give(&mut host, key("Backspace", 0)), 3);
    assert_eq!(give(&mut host, InputEventKind::Paste { text: "y".into() }), 4);
    for (name, modifiers) in [("w", MOD_CTRL), ("Enter", MOD_CTRL), ("Escape", 0), ("Tab", 0)] {
        assert_eq!(
            give(&mut host, key(name, modifiers)),
            4,
            "{name}: not for the field alone"
        );
    }
    host.set_focus(None);
    assert_eq!(give(&mut host, typed()), 4);
}

/// A button for an address that nobody registered: it is said, and a test sees it. What the surface offers itself is there.
#[test]
fn a_press_that_finds_nobody_is_a_fault() {
    let rig = Rig::new();
    let press = |view: View| {
        rig.face.set_view.try_send(SetView::new("root", view)).unwrap();
        rig.settle();
        for kind in [
            InputEventKind::PointerMove { x: 5.0, y: 5.0 },
            InputEventKind::PointerDown {
                x: 5.0,
                y: 5.0,
                button: 0,
                modifiers: 0,
            },
            InputEventKind::PointerUp {
                x: 5.0,
                y: 5.0,
                button: 0,
                modifiers: 0,
            },
        ] {
            rig.face
                .raw_input
                .try_send(InputEvent { seq: 9, ts_ns: 9, kind })
                .unwrap();
        }
        rig.settle();
        rig.facts().without_address
    };
    let button = |v: View| v.id("b").width(40.0).height(40.0);
    let known = button(column([text("x")])).sends(rig.face.focus_cmd, funga_mycena::FocusCmd::new("b"));
    assert!(press(known).is_empty());
    // A panel that was just closed takes its address back, and a press may still be on its way.
    let closed = button(column([text("x")])).sends(
        rig.to,
        TextSubmit {
            id: "b".into(),
            ..TextSubmit::default()
        },
    );
    rig.actions.unregister(rig.to);
    assert!(press(closed).is_empty());
    let unknown = button(column([text("x")])).sends(
        rig.face.raw_input,
        InputEvent {
            seq: 1,
            ts_ns: 1,
            kind: InputEventKind::FocusLost,
        },
    );
    let name = <InputEvent as funga_stroma::Kind>::NAME.to_owned();
    assert_eq!(press(unknown.clone()), [name.clone()].into());
    assert_eq!(press(unknown), [name].into());
}

/// A list that does not follow its end stays where it is read, and an item far away comes into its middle when its
/// owner hands over the slice around it.
#[test]
fn a_long_list_goes_to_an_item_and_stays_there() {
    use funga_mycena::view::{empty, virtual_list};
    let rig = Rig::new();
    let show = |first: u64, last: u64, total: u64| {
        let keys: Vec<String> = (first..last).map(|i| format!("k{i}")).collect();
        let rows = keys.iter().map(|k| empty().id(k.clone()).height(20.0)).collect();
        let list = virtual_list("long", total, first, keys, rows)
            .gap(0.0)
            .padding(0.0)
            .follows_end(false)
            .grow(1.0);
        rig.face
            .set_view
            .try_send(SetView::new(
                "root",
                column([list])
                    .align(funga_mycena::proto::Align::Stretch)
                    .grow(1.0)
                    .height(300.0),
            ))
            .unwrap();
        rig.settle();
    };
    let top = |id: &str| {
        let dl = rig.face.display_list.get().unwrap().unwrap();
        dl.semantics.iter().find(|s| s.id == id).map(|s| s.rect.y)
    };
    show(0, 100, 50_000);
    assert_eq!(top("k0"), Some(0.0));
    rig.face
        .scroll_cmd
        .try_send(funga_mycena::ScrollCmd::middle("long", "k40000"))
        .unwrap();
    rig.settle();
    assert_eq!(top("k0"), Some(0.0), "it is not there yet");
    show(39_900, 40_100, 50_000);
    assert_eq!(top("k40000"), Some(140.0));
    show(39_950, 40_100, 50_000);
    assert_eq!(top("k40000"), Some(140.0), "another slice, the same place");
    show(0, 30, 30);
    rig.face
        .scroll_cmd
        .try_send(funga_mycena::ScrollCmd::jump_to_bottom("long"))
        .unwrap();
    rig.settle();
    let before = top("k20");
    show(0, 60, 60);
    assert_eq!(top("k20"), before);
}

/// As a search field: what was typed before it goes, also when all of it comes at once, and the keyboard stays.
#[test]
fn escape_empties_a_field_that_wants_it() {
    let rig = Rig::new();
    rig.face
        .set_view
        .try_send(SetView::new(
            "root",
            column([text_input("a", String::new()).escape_clears()]),
        ))
        .unwrap();
    let kinds = [
        InputEventKind::TextInsert { text: "words".into() },
        InputEventKind::KeyDown {
            key: "Escape".into(),
            modifiers: 0,
            repeat: false,
        },
        InputEventKind::TextInsert { text: "x".into() },
    ];
    for kind in kinds {
        rig.face
            .raw_input
            .try_send(InputEvent { seq: 9, ts_ns: 9, kind })
            .unwrap();
    }
    rig.settle();
    let dl = rig.face.display_list.get().unwrap().unwrap();
    let words: Vec<_> = dl
        .cmds
        .iter()
        .filter_map(|c| {
            if let funga_mycena::DrawCmd::Text { text, .. } = c {
                Some(text.as_str())
            } else {
                None
            }
        })
        .collect();
    assert_eq!(words, ["x"]);
    assert_eq!(rig.face.focus.get().unwrap().unwrap().focused_id.as_deref(), Some("a"));
}

/// What comes before the first row is seen by who stands at the beginning, and moves nothing for who reads further down.
#[test]
fn a_list_that_stands_at_its_beginning_stays_there() {
    use funga_mycena::view::{empty, virtual_list};
    let rig = Rig::new();
    let show = |keys: &[String], follows: bool| {
        let rows = keys.iter().map(|k| empty().id(k.clone()).height(20.0)).collect();
        let list = virtual_list("news", keys.len() as u64, 0, keys.to_vec(), rows)
            .gap(0.0)
            .padding(0.0)
            .follows_end(follows)
            .grow(1.0);
        rig.face
            .set_view
            .try_send(SetView::new(
                "root",
                column([list])
                    .align(funga_mycena::proto::Align::Stretch)
                    .grow(1.0)
                    .height(300.0),
            ))
            .unwrap();
        rig.settle();
    };
    let top = |id: &str| {
        let dl = rig.face.display_list.get().unwrap().unwrap();
        dl.semantics.iter().find(|s| s.id == id).map(|s| s.rect.y)
    };
    let mut keys: Vec<String> = (0..100).map(|i| format!("k{i}")).collect();
    show(&keys, false);
    keys.insert(0, "new".into());
    show(&keys, false);
    assert_eq!((top("new"), top("k0")), (Some(0.0), Some(20.0)));
    let wheel = InputEventKind::Wheel {
        x: 50.0,
        y: 100.0,
        delta_x: 0.0,
        delta_y: 200.0,
    };
    rig.face
        .raw_input
        .try_send(InputEvent {
            seq: 1,
            ts_ns: 1,
            kind: wheel,
        })
        .unwrap();
    rig.settle();
    let was = top("k20");
    assert_eq!(was, Some(220.0));
    keys.insert(0, "newer".into());
    show(&keys, false);
    assert_eq!(top("k20"), was);
    rig.face
        .scroll_cmd
        .try_send(funga_mycena::ScrollCmd::jump_to_top("news"))
        .unwrap();
    rig.settle();
    assert_eq!(top("newer"), Some(0.0));
    keys.insert(0, "newest".into());
    show(&keys, false);
    assert_eq!(top("newest"), Some(0.0));
}

/// Rows of several heights, as a list of results has them: it moves only for a row that is not seen whole.
#[test]
fn a_list_moves_no_further_than_it_takes_to_show_an_item() {
    use funga_mycena::view::{empty, virtual_list};
    let rig = Rig::new();
    let show = |first: u64, last: u64| {
        let keys: Vec<String> = (first..last).map(|i| format!("k{i}")).collect();
        let rows = (first..last)
            .map(|i| empty().id(format!("k{i}")).height(if i % 2 == 0 { 20.0 } else { 40.0 }))
            .collect();
        let list = virtual_list("long", 1000, first, keys, rows)
            .gap(0.0)
            .padding(0.0)
            .follows_end(false)
            .grow(1.0);
        rig.face
            .set_view
            .try_send(SetView::new(
                "root",
                column([list])
                    .align(funga_mycena::proto::Align::Stretch)
                    .grow(1.0)
                    .height(300.0),
            ))
            .unwrap();
        rig.settle();
    };
    let nearest = |key: &str| {
        rig.face
            .scroll_cmd
            .try_send(funga_mycena::ScrollCmd::nearest("long", key))
            .unwrap();
        rig.settle();
    };
    let top = |id: &str| {
        let dl = rig.face.display_list.get().unwrap().unwrap();
        dl.semantics.iter().find(|s| s.id == id).map(|s| s.rect.y)
    };
    show(0, 100);
    nearest("k3");
    assert_eq!(top("k0"), Some(0.0), "it is seen already");
    // Ten rows are 300 high; the eleventh is 20, the twelfth 40.
    nearest("k11");
    assert_eq!(top("k11"), Some(260.0));
    nearest("k10");
    assert_eq!(top("k11"), Some(260.0));
    nearest("k1");
    assert_eq!(top("k1"), Some(0.0));
    // From the first to the last: it comes with the slice in which it is.
    nearest("k999");
    show(900, 1000);
    assert_eq!(top("k999"), Some(260.0));
    nearest("k0");
    show(0, 100);
    assert_eq!(top("k0"), Some(0.0));
}

/// A field over a list with tabs.
#[test]
fn a_field_over_a_list_gives_away_its_arrows_and_tab() {
    let rig = Rig::new();
    let plain = text_input("a", String::new()).on_list_key(rig.keys);
    let show = |field: View| {
        rig.face
            .set_view
            .try_send(SetView::new("root", column([field, text_input("b", String::new())])))
            .unwrap();
        rig.face.focus_cmd.try_send(FocusCmd::new("a")).unwrap();
        rig.settle();
    };
    let press = |key: &str, modifiers: u8| {
        rig.face
            .raw_input
            .try_send(InputEvent {
                seq: 9,
                ts_ns: 9,
                kind: InputEventKind::KeyDown {
                    key: key.into(),
                    modifiers,
                    repeat: false,
                },
            })
            .unwrap();
        rig.settle();
    };
    let focused = || rig.face.focus.get().unwrap().unwrap().focused_id;
    let heard = || std::mem::take(&mut *rig.heard.lock().unwrap());
    show(plain.clone().list_has_tabs());
    press("ArrowDown", 0);
    press("Tab", 0);
    press("Tab", funga_mycena::MOD_SHIFT);
    press("Backspace", 0);
    assert_eq!(heard(), ["ArrowDown", "Tab", "Tab", "Backspace"]);
    assert_eq!(focused().as_deref(), Some("a"));
    rig.face
        .raw_input
        .try_send(InputEvent {
            seq: 9,
            ts_ns: 9,
            kind: InputEventKind::TextInsert { text: "x".into() },
        })
        .unwrap();
    press("Backspace", 0);
    assert!(heard().is_empty(), "there was something to delete");
    show(plain);
    press("Tab", 0);
    assert_eq!((heard().len(), focused().as_deref()), (0, Some("b")));
}

/// A dialog with a long list, over a page with one.
#[test]
fn a_long_list_in_a_dialog_scrolls_as_one_on_the_page() {
    use funga_mycena::view::{empty, overlay, virtual_list};
    use funga_mycena::{Color, OverlayAlign, OverlayKind, OverlaySide};
    let rig = Rig::new();
    let list = |name: &str| {
        let keys: Vec<String> = (0..100).map(|i| format!("{name}{i}")).collect();
        let rows = keys.iter().map(|k| empty().id(k.clone()).height(20.0)).collect();
        virtual_list(name, 100, 0, keys, rows)
            .gap(0.0)
            .padding(0.0)
            .follows_end(false)
            .grow(1.0)
    };
    let page = |side| {
        let inside = column([list("in")])
            .align(funga_mycena::proto::Align::Stretch)
            .width(200.0)
            .height(200.0);
        let dialog = overlay(empty(), side, OverlayAlign::Start, Some(inside))
            .id("d")
            .overlay_kind(OverlayKind::Dialog)
            .overlay_offset(30.0);
        column([list("page"), dialog.backdrop(Color::rgba(0, 0, 0, 9))])
            .align(funga_mycena::proto::Align::Stretch)
            .grow(1.0)
            .height(300.0)
    };
    rig.face
        .set_view
        .try_send(SetView::new("root", page(OverlaySide::Bottom)))
        .unwrap();
    rig.settle();
    let top = |id: &str| {
        let dl = rig.face.display_list.get().unwrap().unwrap();
        dl.semantics.iter().find(|s| s.id == id).map(|s| s.rect.y)
    };
    // In a window of 400 by 300 it stands 50 from the top.
    assert_eq!((top("page0"), top("in0")), (Some(0.0), Some(50.0)));
    rig.face
        .scroll_cmd
        .try_send(funga_mycena::ScrollCmd::nearest("in", "in99"))
        .unwrap();
    rig.settle();
    assert_eq!((top("in99"), top("page0")), (Some(230.0), Some(0.0)));
    rig.face
        .scroll_cmd
        .try_send(funga_mycena::ScrollCmd {
            scroll_id: "in".into(),
            kind: funga_mycena::ScrollCmdKind::JumpToTop,
        })
        .unwrap();
    rig.settle();
    assert_eq!(top("in0"), Some(50.0));
    // The wheel moves what is under the pointer, and nothing behind the dialog.
    let wheel = |y: f32| {
        rig.face
            .raw_input
            .try_send(InputEvent {
                seq: 9,
                ts_ns: 9,
                kind: InputEventKind::Wheel {
                    x: 200.0,
                    y,
                    delta_x: 0.0,
                    delta_y: 40.0,
                },
            })
            .unwrap();
        rig.settle();
    };
    wheel(150.0);
    assert_eq!((top("in3"), top("page0")), (Some(70.0), Some(0.0)));
    wheel(10.0);
    assert_eq!((top("in3"), top("page0")), (Some(70.0), Some(0.0)));
    // And one that asks for it hangs from the upper edge.
    rig.face
        .set_view
        .try_send(SetView::new("root", page(OverlaySide::Top)))
        .unwrap();
    rig.settle();
    assert_eq!(top("in3"), Some(50.0));
}

fn plain_list(start: usize, end: usize) -> View {
    use funga_mycena::proto::Align;
    use funga_mycena::view::{empty, virtual_list};
    let keys: Vec<_> = (start..end).map(|i| format!("k{i}")).collect();
    let items = keys.iter().map(|s| empty().id(s.clone()).height(20.0)).collect();
    column([virtual_list("v", keys.len() as u64, 0, keys, items)
        .follows_end(false)
        .gap(0.0)
        .padding(0.0)
        .grow(1.0)])
    .align(Align::Stretch)
    .height(100.0)
}

#[test]
fn virtual_list_keeps_centered_row_after_prepend() {
    let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
    h.set_root_view(plain_list(10, 50));
    h.middle_of("v".into(), "k30".into());
    let top = |h: &MycenaHost| {
        h.display_list()
            .semantics
            .iter()
            .find(|s| s.id == "k30")
            .map(|s| s.rect.y)
    };
    assert_eq!(top(&h), Some(40.0));
    h.set_root_view(plain_list(0, 50));
    assert_eq!(top(&h), Some(40.0));
}

#[test]
fn input_queue_does_not_cancel_wheel_reversal_at_top_edge() {
    let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
    h.set_root_view(plain_list(0, 50));
    let mut q = funga_mycena::input_queue::InputQueue::default();
    for delta_y in [-40.0, 40.0] {
        q.push(InputEvent {
            seq: 0,
            ts_ns: 0,
            kind: InputEventKind::Wheel {
                x: 10.0,
                y: 10.0,
                delta_x: 0.0,
                delta_y,
            },
        });
    }
    q.give(
        || true,
        |e| {
            h.handle_input(e);
        },
    );
    assert_eq!(h.scroll_offset_px("v"), Some(40.0));
}

#[test]
fn jump_to_bottom_moves_non_following_list_to_end() {
    let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
    h.set_root_view(plain_list(0, 50));
    assert!(h.scroll_state("v").unwrap().at_top);
    h.jump_to_bottom("v");
    assert!(h.scroll_state("v").unwrap().at_bottom);
}

#[test]
fn virtual_list_defaults_to_follows_end_false() {
    use funga_mycena::proto::ViewNode;
    use funga_mycena::view::virtual_list;
    let v = virtual_list("v", 0, 0, vec![], vec![]);
    assert!(matches!(v.root, ViewNode::VirtualList { follows_end: false, .. }));
}

#[test]
fn virtual_list_keeps_reading_position_when_anchor_removed_with_prepend() {
    use funga_mycena::proto::Align;
    use funga_mycena::view::{empty, virtual_list};
    let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
    h.set_root_view(plain_list(10, 50));
    h.middle_of("v".into(), "k30".into());
    let anchor = h.scroll_state("v").unwrap().anchor_key.clone().unwrap();
    let keys: Vec<_> = (0..50).map(|i| format!("k{i}")).filter(|k| k != &anchor).collect();
    let items = keys.iter().map(|s| empty().id(s.clone()).height(20.0)).collect();
    let list = virtual_list("v", keys.len() as u64, 0, keys, items)
        .follows_end(false)
        .gap(0.0)
        .padding(0.0)
        .grow(1.0);
    let dl = h.set_root_view(column([list]).align(Align::Stretch).height(100.0));
    assert!(
        dl.semantics
            .iter()
            .any(|s| s.id == "k30" && (0.0..100.0).contains(&s.rect.y))
    );
}

#[test]
fn input_batch_refreshes_hit_boxes_after_wheel_before_click() {
    use funga_mycena::proto::Align;
    use funga_mycena::verify::hit_center_exact;
    use funga_mycena::view::{panel, text_input, virtual_list};
    fn setup() -> MycenaHost {
        let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
        let keys: Vec<_> = (0..10).map(|i| format!("k{i}")).collect();
        let items = keys.iter().map(|s| panel(text_input(s, "")).height(50.0)).collect();
        h.set_root_view(
            column([virtual_list("v", 10, 0, keys, items)
                .gap(0.0)
                .padding(0.0)
                .follows_end(false)
                .grow(1.0)])
            .align(Align::Stretch)
            .height(100.0),
        );
        h
    }
    let ev = |kind| InputEvent { seq: 0, ts_ns: 0, kind };
    let mut serial = setup();
    let wheel = ev(InputEventKind::Wheel {
        x: 200.0,
        y: 40.0,
        delta_x: 0.0,
        delta_y: 50.0,
    });
    serial.handle_input(wheel.clone());
    assert_eq!(serial.scroll_offset_px("v"), Some(50.0));
    let (x, y) = hit_center_exact(serial.display_list(), "k1").unwrap();
    let mut batch = setup();
    assert_eq!(hit_center_exact(batch.display_list(), "k0"), Some((x, y)));
    let input = [
        wheel,
        ev(InputEventKind::PointerDown {
            x,
            y,
            button: 0,
            modifiers: 0,
        }),
        ev(InputEventKind::PointerUp {
            x,
            y,
            button: 0,
            modifiers: 0,
        }),
        ev(InputEventKind::TextInsert { text: "x".into() }),
    ];
    for e in input.iter().skip(1) {
        serial.handle_input(e.clone());
    }
    assert_eq!(serial.input_value("k1"), Some("x"));
    batch.handle_input_batch(&input);
    assert_eq!(
        batch.input_value("k1"),
        Some("x"),
        "focused {:?}",
        batch.focus_state().focused_id
    );
}

#[test]
fn scrolled_from_end_style_applies_on_mount_for_non_following_list() {
    use funga_mycena::proto::{StyleOverride, StyleState};
    use funga_mycena::verify::visible_by_id;
    use funga_mycena::view::{button, stack};
    let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
    let marker = button("Jump").id("jump").visible(false).when(
        StyleState::scrolled_from_end_px("v", 50),
        StyleOverride::new().visible(true),
    );
    let dl = h.set_root_view(stack([plain_list(0, 50), marker]));
    assert!(visible_by_id(dl, "jump").is_some());
}

fn ev_zero(kind: InputEventKind) -> InputEvent {
    InputEvent { kind, seq: 0, ts_ns: 0 }
}

fn vlist_rows(keys: Vec<String>, total: u64, first: u64, follow: bool) -> View {
    use funga_mycena::{Align, empty};
    let items = keys.iter().map(|s| empty().id(s.clone()).height(20.0)).collect();
    column([funga_mycena::virtual_list("v", total, first, keys, items)
        .follows_end(follow)
        .gap(0.0)
        .padding(0.0)
        .grow(1.0)])
    .align(Align::Stretch)
    .height(100.0)
}

fn vlist_full(n: u64, follow: bool) -> View {
    vlist_rows((0..n).map(|i| format!("k{i}")).collect(), n, 0, follow)
}

#[test]
fn virtual_list_grow_scroll_and_jump_respects_follows_end() {
    for follow in [true, false] {
        let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
        h.set_root_view(vlist_full(20, follow));
        h.jump_to_bottom("v");
        assert_eq!(h.scroll_offset_px("v"), Some(300.0));
        h.set_root_view(vlist_full(21, follow));
        let pos = if follow { 320.0 } else { 300.0 };
        assert_eq!(h.scroll_offset_px("v"), Some(pos));
        h.handle_input(ev_zero(InputEventKind::Wheel {
            x: 10.0,
            y: 10.0,
            delta_x: 0.0,
            delta_y: -23.0,
        }));
        h.set_root_view(vlist_full(23, follow));
        assert_eq!(h.scroll_offset_px("v"), Some(pos - 23.0));
    }
}

#[test]
fn virtual_list_anchor_survives_two_removed_rows_with_prepend() {
    use funga_mycena::verify::visible_by_id;
    let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
    h.set_root_view(vlist_full(50, false));
    h.handle_input(ev_zero(InputEventKind::Wheel {
        x: 10.0,
        y: 10.0,
        delta_x: 0.0,
        delta_y: 203.0,
    }));
    let before = visible_by_id(h.display_list(), "k12").unwrap().rect.y;
    let keys = (-6..50)
        .filter(|k| ![10, 11].contains(k))
        .map(|i| format!("k{i}"))
        .collect();
    let dl = h.set_root_view(vlist_rows(keys, 54, 0, false));
    assert_eq!(visible_by_id(dl, "k12").unwrap().rect.y, before);
}

#[test]
fn jump_to_bottom_on_partial_slice_requests_tail() {
    let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
    h.set_root_view(vlist_rows((0..20).map(|i| format!("k{i}")).collect(), 100, 0, false));
    h.jump_to_bottom("v");
    let s = h.scroll_state("v").unwrap();
    assert!(s.at_bottom || s.anchor_index >= 95, "no request for the tail: {s:?}");
    // Once the owner supplies the tail slice, the jump settles at the bottom without enabling following.
    h.set_root_view(vlist_rows((80..100).map(|i| format!("k{i}")).collect(), 100, 80, false));
    let settled = h.scroll_state("v").unwrap();
    assert!(settled.at_bottom);
    assert!(!settled.stick_to_bottom);
    assert_eq!(h.scroll_offset_px("v"), Some(300.0));
}

#[test]
fn scrollbar_thumb_drag_does_not_enable_follows_end() {
    let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
    h.set_root_view(vlist_full(50, false));
    let t = h.display_list().scroll_metrics[0].thumb_rect.unwrap();
    let x = t.x + t.w / 2.0;
    let y = t.y + t.h / 2.0;
    h.handle_input(ev_zero(InputEventKind::PointerDown {
        x,
        y,
        button: 0,
        modifiers: 0,
    }));
    h.handle_input(ev_zero(InputEventKind::PointerMove { x, y: 200.0 }));
    h.handle_input(ev_zero(InputEventKind::PointerUp {
        x,
        y: 200.0,
        button: 0,
        modifiers: 0,
    }));
    let s = h.scroll_state("v").unwrap();
    assert!(s.at_bottom);
    assert!(!s.stick_to_bottom);
}

#[test]
fn input_batch_publishes_single_frame_for_repeated_events() {
    use std::sync::atomic::AtomicUsize;
    let n = Arc::new(AtomicUsize::new(0));
    let seen = n.clone();
    let mut h = MycenaHost::new(
        MycenaConfig::headless(300.0, 100.0).with_on_display_list(Arc::new(move |_| {
            seen.fetch_add(1, Ordering::Relaxed);
        })),
    );
    h.set_root_view(vlist_full(150, false));
    for e in [
        ev_zero(InputEventKind::PointerMove { x: 10.0, y: 10.0 }),
        ev_zero(InputEventKind::KeyDown {
            key: "a".into(),
            modifiers: 0,
            repeat: false,
        }),
        ev_zero(InputEventKind::Wheel {
            x: 10.0,
            y: 10.0,
            delta_x: 0.0,
            delta_y: 1.0,
        }),
    ] {
        n.store(0, Ordering::Relaxed);
        h.handle_input_batch(&vec![e.clone(); 100]);
        assert!(
            n.load(Ordering::Relaxed) <= 1,
            "{:?} x100 published {} frames, expected at most 1",
            e.kind,
            n.load(Ordering::Relaxed)
        );
    }
    assert_eq!(h.scroll_offset_px("v"), Some(100.0));
}

#[test]
fn input_batch_refreshes_hover_revealed_button_before_press() {
    use funga_mycena::{Align, Color, StyleOverride, StyleState, button};
    fn run(batch: bool) -> String {
        let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
        h.set_root_view(
            column([button("Copy")
                .id("b")
                .copies("picked")
                .visible(false)
                .when(StyleState::GroupHover("row".into()), StyleOverride::new().visible(true))])
            .id("row")
            .group("row")
            .width(300.0)
            .height(100.0)
            .align(Align::Stretch)
            .bg(Color::WHITE),
        );
        let events = [
            ev_zero(InputEventKind::PointerMove { x: 10.0, y: 10.0 }),
            ev_zero(InputEventKind::PointerDown {
                x: 10.0,
                y: 10.0,
                button: 0,
                modifiers: 0,
            }),
            ev_zero(InputEventKind::PointerUp {
                x: 10.0,
                y: 10.0,
                button: 0,
                modifiers: 0,
            }),
        ];
        if batch {
            h.handle_input_batch(&events);
        } else {
            for e in events {
                h.handle_input(e);
            }
        }
        h.clipboard().to_owned()
    }
    assert_eq!(run(false), "picked");
    assert_eq!(run(true), "picked");
}

#[test]
fn random_input_batch_matches_single_event_execution() {
    use funga_mycena::{Align, Color, StyleOverride, StyleState, button, empty, row, virtual_list};
    use std::sync::atomic::AtomicUsize;

    fn scene() -> View {
        let items: Vec<View> = (0..40).map(|i| empty().id(format!("item-{i}")).height(20.0)).collect();
        let keys: Vec<String> = (0..40).map(|i| format!("item-{i}")).collect();
        column([
            row([
                button("Copy")
                    .id("hover-copy")
                    .copies("from-hover")
                    .visible(false)
                    .when(
                        StyleState::GroupHover("toolbar".into()),
                        StyleOverride::new().visible(true),
                    ),
                text_input("a", "hi"),
                text_input("b", ""),
            ])
            .id("toolbar")
            .group("toolbar")
            .height(36.0)
            .bg(Color::WHITE),
            virtual_list("v", 40, 0, keys, items)
                .follows_end(false)
                .gap(0.0)
                .padding(0.0)
                .grow(1.0),
        ])
        .align(Align::Stretch)
        .width(300.0)
        .height(200.0)
    }

    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next_u64 = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };

    let coords = [
        (15.0_f32, 15.0_f32),
        (110.0, 15.0),
        (220.0, 15.0),
        (50.0, 100.0),
        (295.0, 100.0),
    ];
    let keys = [
        "Tab",
        "ArrowLeft",
        "ArrowRight",
        "Backspace",
        "Delete",
        "Home",
        "End",
        "Escape",
    ];
    let texts = ["x", "y", "é", "🇺", "🇸"];

    for seed in 0..32 {
        let callbacks = Arc::new(AtomicUsize::new(0));
        let cb_count = callbacks.clone();
        let mut serial = MycenaHost::new(MycenaConfig::headless(300.0, 200.0));
        let mut batched = MycenaHost::new(MycenaConfig::headless(300.0, 200.0).with_on_display_list(Arc::new(
            move |_| {
                cb_count.fetch_add(1, Ordering::Relaxed);
            },
        )));
        serial.set_root_view(scene());
        batched.set_root_view(scene());
        callbacks.store(0, Ordering::Relaxed);

        let len = 8 + (next_u64() as usize % 20);
        let mut events = Vec::with_capacity(len);
        let mut last_was_move = false;
        for step in 0..len {
            let mut pick = (next_u64() % 9) as u8;
            // Avoid back-to-back PointerMove coalescing so serial and batch see identical event streams.
            if pick == 0 && last_was_move {
                pick = 1;
            }
            last_was_move = pick == 0;
            let (x, y) = coords[next_u64() as usize % coords.len()];
            let kind = match pick {
                0 => InputEventKind::PointerMove { x, y },
                1 => InputEventKind::PointerDown {
                    x,
                    y,
                    button: 0,
                    modifiers: 0,
                },
                2 => InputEventKind::PointerUp {
                    x,
                    y,
                    button: 0,
                    modifiers: 0,
                },
                3 => InputEventKind::Wheel {
                    x: 50.0,
                    y: 100.0,
                    delta_x: 0.0,
                    delta_y: ((next_u64() % 80) as f32) - 35.0,
                },
                4 => InputEventKind::KeyDown {
                    key: keys[next_u64() as usize % keys.len()].into(),
                    modifiers: if next_u64() % 4 == 0 { MOD_CTRL } else { 0 },
                    repeat: false,
                },
                5 => InputEventKind::TextInsert {
                    text: texts[next_u64() as usize % texts.len()].into(),
                },
                6 => InputEventKind::Paste {
                    text: texts[next_u64() as usize % texts.len()].into(),
                },
                7 => InputEventKind::Clipboard {
                    text: format!("clip-{seed}-{step}"),
                },
                _ => InputEventKind::PointerLeave,
            };
            events.push(InputEvent {
                seq: (step + 1) as u64,
                ts_ns: ((step + 1) * 1_000_000) as u64,
                kind,
            });
        }

        for ev in &events {
            serial.handle_input(ev.clone());
        }
        batched.handle_input_batch(&events);

        assert!(
            callbacks.load(Ordering::Relaxed) <= 1,
            "seed {seed}: batch published {} frames",
            callbacks.load(Ordering::Relaxed)
        );
        assert_eq!(batched.input_value("a"), serial.input_value("a"), "seed {seed} field a");
        assert_eq!(batched.input_value("b"), serial.input_value("b"), "seed {seed} field b");
        assert_eq!(batched.clipboard(), serial.clipboard(), "seed {seed} clipboard");
        assert_eq!(
            batched.focus_state().focused_id,
            serial.focus_state().focused_id,
            "seed {seed} focus"
        );
        assert_eq!(
            batched.focus_state().caret_byte,
            serial.focus_state().caret_byte,
            "seed {seed} caret"
        );
        assert_eq!(
            batched.focus_state().selection_anchor_byte,
            serial.focus_state().selection_anchor_byte,
            "seed {seed} selection"
        );
        assert_eq!(
            batched.scroll_offset_px("v"),
            serial.scroll_offset_px("v"),
            "seed {seed} scroll_offset"
        );
        let (bs, ss) = (batched.scroll_state("v").unwrap(), serial.scroll_state("v").unwrap());
        assert_eq!(
            (
                bs.anchor_index,
                &bs.anchor_key,
                bs.at_top,
                bs.at_bottom,
                bs.stick_to_bottom
            ),
            (
                ss.anchor_index,
                &ss.anchor_key,
                ss.at_top,
                ss.at_bottom,
                ss.stick_to_bottom
            ),
            "seed {seed} scroll_state"
        );
        assert_eq!(
            batched.display_list().cmds,
            serial.display_list().cmds,
            "seed {seed} cmds"
        );
        assert_eq!(
            batched.display_list().semantics,
            serial.display_list().semantics,
            "seed {seed} semantics"
        );
        assert_eq!(
            batched.display_list().hit_boxes,
            serial.display_list().hit_boxes,
            "seed {seed} hit_boxes"
        );
        assert_eq!(
            batched.display_list().cursor,
            serial.display_list().cursor,
            "seed {seed} cursor"
        );
    }
}

fn simple_virtual_list(first: u64, n: u64, total: u64, follow: bool) -> View {
    let keys: Vec<String> = (first..first + n).map(|i| format!("k{i}")).collect();
    let items = keys
        .iter()
        .map(|k| funga_mycena::empty().id(k.clone()).height(20.0))
        .collect();
    column([funga_mycena::virtual_list("v", total, first, keys, items)
        .follows_end(follow)
        .gap(0.0)
        .padding(0.0)
        .grow(1.0)])
    .align(funga_mycena::Align::Stretch)
    .height(100.0)
}

#[test]
fn jump_to_bottom_cancelled_by_show_item_nearest() {
    let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
    h.set_root_view(simple_virtual_list(0, 20, 100, false));
    h.jump_to_bottom("v");
    h.show_item("v".into(), "k2".into());
    let at = h.scroll_offset_px("v");
    h.relayout();
    assert_eq!(h.scroll_offset_px("v"), at, "the list left the row again");
    assert!(at.unwrap() <= 40.0, "{at:?}");
}

#[test]
fn jump_to_bottom_cancelled_by_jump_to_top() {
    let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
    h.set_root_view(simple_virtual_list(0, 20, 100, false));
    h.jump_to_bottom("v");
    h.jump_to_top("v");
    h.relayout();
    assert_eq!(h.scroll_offset_px("v"), Some(0.0));
}

#[test]
fn jump_to_bottom_tracks_growing_total_and_stops_on_wheel_up() {
    for follow in [false, true] {
        let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
        h.set_root_view(simple_virtual_list(0, 20, 100, follow));
        h.jump_to_bottom("v");
        assert_eq!(h.scroll_state("v").unwrap().anchor_index, 99);
        h.set_root_view(simple_virtual_list(40, 20, 100, follow));
        assert_eq!(h.scroll_state("v").unwrap().anchor_index, 99);
        h.set_root_view(simple_virtual_list(80, 20, 105, follow));
        assert_eq!(h.scroll_state("v").unwrap().anchor_index, 104);
        h.set_root_view(simple_virtual_list(85, 20, 105, follow));
        let s = h.scroll_state("v").unwrap().clone();
        assert!(s.at_bottom && s.stick_to_bottom == follow, "{s:?}");
        h.handle_input(InputEvent {
            seq: 0,
            ts_ns: 0,
            kind: InputEventKind::Wheel {
                x: 9.0,
                y: 9.0,
                delta_x: 0.0,
                delta_y: -60.0,
            },
        });
        let at = h.scroll_offset_px("v");
        h.set_root_view(simple_virtual_list(85, 21, 106, follow));
        assert_eq!(h.scroll_offset_px("v"), at);
        h.set_root_view(simple_virtual_list(0, 0, 0, follow));
        h.jump_to_bottom("v");
        h.set_root_view(simple_virtual_list(0, 3, 3, follow));
        h.relayout();
    }
}

#[test]
fn random_mixed_input_batches_match_single_events() {
    use funga_mycena::{Align, MOD_CTRL, MOD_SHIFT, ScrollAxis, StyleOverride, StyleState, button, row, scroll};

    struct Rng(u64);
    impl Rng {
        fn n(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n as u64) as usize
        }
    }

    let scene = || {
        let rows: Vec<View> = (0..12)
            .map(|i| text(format!("line {i} of the words")).height(20.0))
            .collect();
        let keys: Vec<String> = (0..20).map(|i| format!("k{i}")).collect();
        let items = keys
            .iter()
            .map(|k| button(k.clone()).id(k.clone()).copies(k.clone()).height(20.0))
            .collect();
        column([
            row([
                text_input("a", "one two"),
                text_input("m", "l1\nl2\nl3").multiline(true).height(40.0),
                text_input("ro", "fixed").read_only(true),
                button("copy")
                    .id("c")
                    .copies("copied")
                    .when(StyleState::Hover, StyleOverride::new().visible(false)),
            ])
            .height(50.0),
            scroll(ScrollAxis::Y, "box", column(rows)).height(60.0),
            funga_mycena::virtual_list("v", 60, 0, keys, items)
                .follows_end(true)
                .gap(0.0)
                .padding(0.0)
                .grow(1.0),
        ])
        .align(Align::Stretch)
        .width(300.0)
        .height(200.0)
    };

    let mut r = Rng(0xb0b0_1111_2222_3333);
    let names = [
        "Tab",
        "Enter",
        "Escape",
        "ArrowUp",
        "ArrowDown",
        "ArrowLeft",
        "PageDown",
        "PageUp",
        "Home",
        "End",
        "Backspace",
        "a",
        "c",
        "x",
        "v",
        "z",
    ];
    let mut bad = Vec::new();
    for seed in 0..400 {
        let mk = || {
            let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 200.0));
            h.set_root_view(scene());
            h
        };
        let (mut one, mut all) = (mk(), mk());
        let mut events = Vec::new();
        let mut moved = false;
        for _ in 0..4 + r.n(12) {
            let (x, y) = (r.n(300) as f32, r.n(200) as f32);
            let mut pick = r.n(16);
            if moved && pick == 0 {
                pick = 1;
            }
            moved = pick == 0;
            let mods = [0, 0, MOD_CTRL, MOD_SHIFT][r.n(4)];
            events.push(InputEvent {
                seq: 0,
                ts_ns: 0,
                kind: match pick {
                    0 => InputEventKind::PointerMove { x, y },
                    1 | 2 => InputEventKind::PointerDown {
                        x,
                        y,
                        button: 0,
                        modifiers: mods,
                    },
                    3 | 4 => InputEventKind::PointerUp {
                        x,
                        y,
                        button: 0,
                        modifiers: 0,
                    },
                    5 | 6 => InputEventKind::Wheel {
                        x,
                        y,
                        delta_x: 0.0,
                        delta_y: r.n(200) as f32 - 100.0,
                    },
                    7..=9 => InputEventKind::KeyDown {
                        key: names[r.n(names.len())].into(),
                        modifiers: mods,
                        repeat: false,
                    },
                    10 => InputEventKind::TextInsert { text: "w".into() },
                    11 => InputEventKind::PasteAt { x, y, text: "P".into() },
                    12 => InputEventKind::CompositionUpdate { text: "co".into() },
                    13 => InputEventKind::CompositionEnd {
                        text: ["", "comp"][r.n(2)].into(),
                    },
                    14 => [
                        InputEventKind::FocusLost,
                        InputEventKind::PointerCancel,
                        InputEventKind::PointerLeave,
                    ][r.n(3)]
                    .clone(),
                    _ => InputEventKind::Resize {
                        width: 200.0 + r.n(200) as f32,
                        height: 150.0 + r.n(100) as f32,
                        scale_factor: 1.0,
                    },
                },
            });
        }
        for e in &events {
            one.handle_input(e.clone());
        }
        all.handle_input_batch(&events);
        let sum = |h: &MycenaHost| {
            format!(
                "{:?}|{:?}|{:?}|{:?}|{:?}|{:?}|{:?}|{:?}|{:?}",
                h.input_value("a"),
                h.input_value("m"),
                h.input_value("ro"),
                h.clipboard(),
                h.focus_state().focused_id,
                (h.focus_state().caret_byte, h.focus_state().selection_anchor_byte),
                (h.scroll_offset_px("v"), h.scroll_box_offset("box")),
                h.scroll_state("v")
                    .map(|s| (s.anchor_index, s.at_top, s.at_bottom, s.stick_to_bottom)),
                h.text_selection(),
            )
        };
        if sum(&one) != sum(&all) || one.display_list().cmds != all.display_list().cmds {
            bad.push((seed, events, sum(&one), sum(&all)));
        }
    }
    if let Some((seed, events, a, b)) = bad.iter().min_by_key(|b| b.1.len()) {
        let kinds: Vec<_> = events.iter().map(|e| &e.kind).collect();
        panic!(
            "{} of 400 differ; shortest, seed {seed}:\n{kinds:#?}\none by one {a}\nbatch      {b}",
            bad.len()
        );
    }
}
