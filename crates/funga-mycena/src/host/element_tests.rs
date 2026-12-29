//! State kept across layouts belongs to the element that first acquired it.
use super::*;
use crate::{
    Align, EasingCurve, OverlayAlign, StyleOverride, StyleState, button, child, column, empty, overlay, panel, text,
    text_input, virtual_list,
};

fn host() -> MycenaHost {
    MycenaHost::new(MycenaConfig::headless(320., 200.))
}

fn child_host(view: View) -> MycenaHost {
    let mut h = host();
    h.set_root_view(column([child("root/a")]));
    h.set_view("root/a", view);
    h
}

#[test]
fn remount_during_a_press() {
    let view = || {
        button("Copy")
            .id("b")
            .copies("hello")
            .when(StyleState::Pressed, StyleOverride::new().bg(Color::WHITE))
    };
    let mut h = child_host(view());
    let r = h.display_list().hit_boxes.iter().find(|b| b.id == "a/b").unwrap().rect;
    let (x, y) = (r.x + 1., r.y + 1.);
    h.handle_input(InputEvent {
        seq: 1,
        ts_ns: 1,
        kind: InputEventKind::PointerDown {
            x,
            y,
            button: 0,
            modifiers: 0,
        },
    });
    assert!(h.press.since.contains_key("a/b"));
    h.remove_view("root/a");
    h.set_view("root/a", view());
    assert!(h.press.since.is_empty(), "{:?}", h.press.since);
    h.handle_input(InputEvent {
        seq: 2,
        ts_ns: 2,
        kind: InputEventKind::PointerUp {
            x,
            y,
            button: 0,
            modifiers: 0,
        },
    });
    assert_eq!(h.clipboard(), "");
}

#[test]
fn a_frozen_hover_does_not_come_back() {
    let view = || button("Copy").id("b").copies("hello");
    let mut h = child_host(view());
    let r = h.display_list().hit_boxes.iter().find(|b| b.id == "a/b").unwrap().rect;
    h.sync_hover(Some((r.x + 1., r.y + 1.)));
    assert!(h.hover.since.contains_key("a/b"));
    h.stage_remove_view("root/a");
    h.set_view("root/a", view());
    assert!(h.hover.since.is_empty());
}

#[test]
fn field_scroll_is_removed_with_its_field() {
    let mut h = child_host(
        text_input("notes", "one\ntwo\nthree")
            .multiline(true)
            .min_max_height(10., 20.),
    );
    let id = "__tf_scroll:a/notes";
    assert!(h.last_scroll_boxes.contains_key(id));
    h.scroll_xy.insert(id.into(), (0., 12.));
    h.scroll_xy.insert("__tf_scroll:another/notes".into(), (0., 9.));
    h.stage_remove_views(&["root/a".into(), "root/b".into()]);
    assert!(!h.scroll_xy.contains_key(id));
    assert_eq!(h.scroll_box_offset("__tf_scroll:another/notes"), (0., 9.));
}

#[test]
fn a_scrollbar_drag_ends_with_the_list() {
    let keys: Vec<_> = (0..50).map(|i| i.to_string()).collect();
    let list = virtual_list("rows", 50, 0, keys, vec![empty().height(32.); 50]);
    let mut h = child_host(list);
    let thumb = h.display_list().scroll_metrics[0].thumb_rect.unwrap();
    h.handle_input(InputEvent {
        seq: 1,
        ts_ns: 1,
        kind: InputEventKind::PointerDown {
            x: thumb.x + 1.,
            y: thumb.y + 1.,
            button: 0,
            modifiers: 0,
        },
    });
    assert!(h.scrollbar_drag.is_some());
    h.remove_view("root/a");
    assert!(h.scrollbar_drag.is_none());
}

#[test]
fn transitions_end_on_removal_even_when_the_next_view_is_ready() {
    let view = |w| {
        panel(text("moving"))
            .width(w)
            .id("p")
            .transition(TransitionProperty::Width, 500, EasingCurve::Linear)
    };
    for key in ["root/a", "root"] {
        let mut h = child_host(view(50.));
        h.set_view("root/a", view(100.));
        assert!(!h.active_transitions.is_empty());
        h.stage_remove_view(key);
        assert!(h.active_transitions.is_empty());
        assert!(h.transition_targets.is_empty());
    }
}

#[test]
fn unnamed_buttons_in_a_list_with_repeated_keys() {
    let buttons = vec![button("A").copies("a"), button("B").copies("b")];
    let mut h = host();
    h.set_root_view(virtual_list("rows", 2, 0, vec!["key".into(); 2], buttons));
    assert_eq!(h.last_copy_targets.len(), 2);
}

#[test]
fn unnamed_buttons_under_matching_ids_in_an_overlay_and_the_page() {
    let group = |name: &str| column([button(name).copies(name)]).id("same");
    let mut h = host();
    h.set_root_view(
        column([
            group("A"),
            overlay(text("open"), OverlaySide::Bottom, OverlayAlign::Start, Some(group("B"))),
        ])
        .align(Align::Start),
    );
    assert_eq!(h.active_overlay_count(), 1);
    assert_eq!(h.last_copy_targets.len(), 2);
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn ignored_modifiers_are_reported_once() {
    use crate::{Component, Ui, testing::App};
    use funga_stroma::{Setup, SetupError};
    const CHILD: &str = "MYCENA_CHECK_DIAGNOSTICS";
    if std::env::var_os(CHILD).is_some() {
        struct Form;
        impl Component for Form {
            type Face = ();
            fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
                ui.static_view(column([text("name").grow(1.), text_input("name", "").width(80.)]));
                Ok(())
            }
        }
        let _app = App::builder().mount(Form).unwrap();
        let mut h = host();
        for _ in 0..3 {
            h.set_root_view(text("demo").grow(1.));
        }
        return;
    }
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "host::element_tests::ignored_modifiers_are_reported_once",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert_eq!(stderr.matches(".width(..)").count(), 1, "{stderr}");
    assert_eq!(
        stderr.matches(".grow(..)").count(),
        1 + usize::from(cfg!(debug_assertions)),
        "{stderr}"
    );
}

#[test]
fn copied_marks_leave_a_group_that_is_no_longer_there() {
    let mut h = host();
    let copy = || button("Copy").id("b").copies("hello");
    h.set_root_view(column([copy()]).group("card"));
    h.note_copied("b", 1000);
    assert!(!h.copied["b"].groups.is_empty());
    h.set_root_view(column([copy()]));
    assert!(h.copied["b"].groups.is_empty());
}

#[test]
fn removing_a_named_fragment_outside_the_root_leaves_its_neighbor_alone() {
    let mut h = host();
    h.set_root_view(column([child("first"), child("second")]));
    h.set_views_batch([
        ("first".into(), text_input("city", "")),
        ("second".into(), text_input("country", "")),
    ]);
    h.set_focus(Some("country".into()));
    h.stage_remove_view("first");
    assert!(!h.input_buffers.contains_key("city"));
    assert!(h.input_buffers.contains_key("country"));
    assert_eq!(h.focus.focused_id.as_deref(), Some("country"));
}

#[test]
fn opening_an_overlay_does_not_renumber_buttons_on_the_page() {
    let page = |open: bool| {
        let content = open.then(|| button("Close").copies("close"));
        column([
            overlay(text("Open"), OverlaySide::Bottom, OverlayAlign::Start, content).id("menu"),
            column([button("Copy").copies("page")]).id("menu"),
        ])
        .align(Align::Start)
    };
    let mut h = host();
    let ids = |h: &MycenaHost| {
        h.last_copy_targets
            .iter()
            .map(|(id, value)| (value.clone(), id.clone()))
            .collect::<BTreeMap<_, _>>()
    };
    h.set_root_view(page(false));
    let closed = ids(&h);
    h.set_root_view(page(true));
    let open = ids(&h);
    assert_eq!(open["page"], closed["page"]);
    assert_ne!(open["page"], open["close"]);
    h.set_root_view(page(false));
    assert_eq!(ids(&h), closed);
    h.set_root_view(page(true));
    assert_eq!(ids(&h), open);
}
