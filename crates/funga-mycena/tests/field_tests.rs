//! A text field under the pointer and the keyboard, as a browser's text area does it.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

use funga_mycena::font::{FixedFallbackMeasurer, TextMeasurer};
use funga_mycena::{
    DrawCmd, FontFamily, FontWeight, InputEvent, InputEventKind, MOD_CTRL, MOD_SHIFT, ManualClock, MycenaConfig,
    MycenaHost, Rect, StyleOverride, StyleState, Theme, text, text_input,
};
use std::sync::Arc;

struct Bench {
    host: MycenaHost,
    clock: Arc<ManualClock>,
    /// Of one letter, and of one line.
    size: (f32, f32),
}

impl Bench {
    /// A field for ten letters in a line, that shows three lines.
    fn new(value: &str) -> Self {
        let m = FixedFallbackMeasurer;
        let size = (
            m.advance_char('a', 16.0, FontWeight::Regular, FontFamily::Mono),
            m.metrics(16.0, FontWeight::Regular, FontFamily::Mono).line_height,
        );
        let clock = ManualClock::new(1_000);
        let mut host = MycenaHost::new(
            MycenaConfig::headless(size.0 * 10.0 + 1.0, 400.0).with_clock(Arc::clone(&clock) as Arc<_>),
        );
        let field = text_input("f", value)
            .multiline(true)
            .max_lines(3)
            .size(16.0)
            .family(FontFamily::Mono)
            .padding(0.0)
            .border(0.0, funga_mycena::Color::TRANSPARENT);
        host.set_root_view(funga_mycena::column([field]));
        host.set_focus(Some("f".into()));
        Self { host, clock, size }
    }

    fn send(&mut self, kind: InputEventKind) {
        let _ = self.host.handle_input(InputEvent { seq: 0, ts_ns: 0, kind });
    }

    fn key(&mut self, key: &str, modifiers: u8) {
        self.send(InputEventKind::KeyDown {
            key: key.into(),
            modifiers,
            repeat: false,
        });
    }

    /// In the middle of a line, `x` letters from its start.
    fn at(&self, x: f32, line: f32) -> (f32, f32) {
        let field = self
            .host
            .display_list()
            .hit_boxes
            .iter()
            .find(|h| h.id == "f")
            .expect("the field")
            .rect;
        (field.x + x * self.size.0, field.y + (line + 0.5) * self.size.1)
    }

    fn down(&mut self, x: f32, line: f32, modifiers: u8) {
        let (x, y) = self.at(x, line);
        self.send(InputEventKind::PointerDown {
            x,
            y,
            button: 0,
            modifiers,
        });
    }

    fn drag(&mut self, x: f32, line: f32) {
        let (x, y) = self.at(x, line);
        self.send(InputEventKind::PointerMove { x, y });
    }

    fn up(&mut self) {
        self.send(InputEventKind::PointerUp {
            x: 0.0,
            y: 0.0,
            button: 0,
            modifiers: 0,
        });
    }

    /// Long enough after what was before to be a press of its own.
    fn press(&mut self, x: f32, line: f32, modifiers: u8) {
        self.clock.advance_ms(2_000);
        self.down(x, line, modifiers);
        self.up();
    }

    /// The text with `|` for the caret and `[` `]` around what is selected.
    fn now(&self) -> String {
        let (f, mut text) = (self.host.focus_state(), self.host.input_value("f").unwrap().to_owned());
        match f.selection_anchor_byte.filter(|a| *a != f.caret_byte) {
            Some(a) => {
                text.insert(a.max(f.caret_byte), ']');
                text.insert(a.min(f.caret_byte), '[');
            }
            None => text.insert(f.caret_byte, '|'),
        }
        text
    }

    fn drawn(&self) -> Vec<(String, f32)> {
        let texts = self.host.display_list().cmds.iter().filter_map(|c| match c {
            DrawCmd::Text { text, y, .. } => Some((text.clone(), *y)),
            _ => None,
        });
        texts.collect()
    }

    /// The fills behind what is selected.
    fn fills(&self) -> Vec<Rect> {
        let blue = |c: &DrawCmd| match c {
            DrawCmd::Rect { x, y, w, h, fill }
                if *fill == Theme::dark().input_selection || *fill == Theme::light().input_selection =>
            {
                Some(Rect::new(*x, *y, *w, *h))
            }
            _ => None,
        };
        self.host.display_list().cmds.iter().filter_map(blue).collect()
    }
}

#[test]
fn a_press_puts_the_caret_where_it_is_and_shift_selects_to_there() {
    let mut b = Bench::new("one two three four\nfive");
    assert_eq!(
        b.drawn().iter().map(|d| d.0.as_str()).collect::<Vec<_>>(),
        ["one two", "three four", "five"]
    );
    b.press(2.1, 0.0, 0);
    assert_eq!(b.now(), "on|e two three four\nfive");
    b.press(3.1, 1.0, 0);
    assert_eq!(b.now(), "one two thr|ee four\nfive");
    b.press(1.0, 2.0, MOD_SHIFT);
    assert_eq!(b.now(), "one two thr[ee four\nf]ive");
    b.press(1.0, 0.0, MOD_SHIFT);
    assert_eq!(b.now(), "o[ne two thr]ee four\nfive", "from where it began");
    b.send(InputEventKind::TextInsert { text: "X".into() });
    assert_eq!(b.now(), "oX|ee four\nfive");
    b.press(9.0, 1.0, 0);
    assert_eq!(b.now(), "oXee four\nfive|", "behind a line");
}

#[test]
fn a_drag_selects_and_all_of_it_is_seen() {
    let mut b = Bench::new("one two three four\nfive");
    b.down(1.0, 0.0, 0);
    b.drag(2.0, 2.0);
    assert_eq!(b.now(), "o[ne two three four\nfi]ve");
    let wide = |s: &str| FixedFallbackMeasurer.measure_width(s, 16.0, FontWeight::Regular, FontFamily::Mono);
    let (fills, left) = (b.fills(), b.at(0.0, 0.0).0);
    assert_eq!(fills.len(), 3, "{fills:?}");
    // From the first letter on, a line break is a space wide.
    for (r, text) in fills.iter().zip(["ne two ", "three four ", "fi"]) {
        assert!((r.w - wide(text)).abs() < 0.1, "{text}: {fills:?}");
    }
    assert!(
        (fills[0].x - fills[1].x - wide("o")).abs() < 0.1 && (fills[1].x - left).abs() < 3.0,
        "{fills:?}"
    );
    assert!((fills[2].y - fills[0].y - 2.0 * b.size.1).abs() < 0.1, "{fills:?}");
    // Back over where it began.
    b.drag(0.0, 0.0);
    assert_eq!(b.now(), "[o]ne two three four\nfive");
    b.up();
    b.drag(3.0, 1.0);
    assert_eq!(b.now(), "[o]ne two three four\nfive", "the button is up");
    b.key("a", MOD_CTRL);
    assert_eq!(b.fills().len(), 3, "also when the keyboard selects");
}

#[test]
fn two_presses_select_a_word_and_three_a_paragraph() {
    let mut b = Bench::new("one two three four\nfive");
    b.press(5.8, 0.0, 0);
    b.down(5.8, 0.0, 0);
    assert_eq!(b.now(), "one [two] three four\nfive");
    b.drag(1.0, 1.0);
    assert_eq!(b.now(), "one [two three] four\nfive", "whole words");
    b.drag(1.0, 0.0);
    assert_eq!(b.now(), "[one two] three four\nfive");
    b.drag(5.8, 0.0);
    b.up();
    b.down(5.8, 0.0, 0);
    assert_eq!(b.now(), "[one two three four\n]five");
    b.up();
}

#[test]
fn up_and_down_go_by_the_lines_that_are_seen() {
    let mut b = Bench::new("one two three four\nab\n0123456");
    b.key("Home", MOD_CTRL);
    b.press(5.0, 0.0, 0);
    let mut seen = Vec::new();
    for key in ["ArrowDown", "ArrowDown", "ArrowDown", "ArrowDown"] {
        b.key(key, 0);
        seen.push(b.now());
    }
    let want = [
        "one two three| four\nab\n0123456",
        "one two three four\nab|\n0123456",
        "one two three four\nab\n01234|56",
        "one two three four\nab\n0123456|",
    ];
    assert_eq!(seen, want, "it comes back to its column behind a short line");
    b.key("Home", MOD_CTRL);
    b.key("ArrowDown", 0);
    b.key("Home", 0);
    assert_eq!(b.now(), "one two |three four\nab\n0123456");
    b.key("End", MOD_SHIFT);
    assert_eq!(b.now(), "one two [three four]\nab\n0123456");
    b.key("Home", MOD_CTRL);
    assert_eq!(b.now(), "|one two three four\nab\n0123456");
}

#[test]
fn a_long_text_scrolls_with_the_wheel_and_with_a_drag_beyond_the_edge() {
    let mut b = Bench::new("1\n2\n3\n4\n5\n6\n7\n8");
    b.key("Home", MOD_CTRL);
    assert_eq!(b.drawn()[0].0, "1");
    let (x, y) = b.at(1.0, 1.0);
    let wheel = |delta_y| InputEventKind::Wheel {
        x,
        y,
        delta_x: 0.0,
        delta_y,
    };
    b.send(wheel(2.0 * b.size.1));
    assert_eq!(b.drawn()[0].0, "3");
    b.press(0.0, 0.0, 0);
    assert_eq!(b.now(), "1\n2\n|3\n4\n5\n6\n7\n8", "the press means what is seen");
    b.send(wheel(500.0));
    assert_eq!(b.drawn().last().unwrap().0, "8");
    b.send(wheel(-500.0));
    assert_eq!(b.drawn()[0].0, "1");

    b.clock.advance_ms(2_000);
    b.down(0.0, 1.0, 0);
    b.drag(0.0, 3.2);
    let first = b.now();
    let mut steps = 0;
    while let Some(ms) = b.host.next_wake_ms().filter(|_| steps < 50) {
        b.clock.advance_ms(ms);
        b.host.tick();
        steps += 1;
    }
    assert_ne!(b.now(), first, "it goes on while the pointer is held still");
    assert_eq!(b.now(), "1\n[2\n3\n4\n5\n6\n7\n]8");
    b.up();
    assert_eq!(b.host.next_wake_ms(), None, "nothing goes on at rest");
}

#[test]
fn a_line_can_be_higher_than_its_letters_need() {
    let mut host = MycenaHost::new(MycenaConfig::headless(200.0, 400.0));
    let field = |f: funga_mycena::View| funga_mycena::column([f.multiline(true).max_lines(5).size(16.0).padding(0.0)]);
    host.set_root_view(field(text_input("f", "a\nb\nc")));
    let plain = host.display_list().hit_boxes[0].rect.h;
    // Also behind what makes it grow.
    host.set_root_view(field(
        text_input("f", "a\nb\nc").min_max_height(10.0, 150.0).line_height(30.0),
    ));
    host.set_focus(Some("f".into()));
    let dl = host.display_list();
    let rows: Vec<(f32, f32)> = dl
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { y, baseline_y, .. } => Some((*y, *baseline_y)),
            _ => None,
        })
        .collect();
    assert_eq!((rows[1].0 - rows[0].0, rows[2].0 - rows[1].0), (30.0, 30.0));
    let height = FixedFallbackMeasurer.metrics(16.0, FontWeight::Regular, FontFamily::Sans);
    assert!(
        (rows[0].1 - rows[0].0 - (30.0 - height.line_height) / 2.0 - height.ascent).abs() < 0.01,
        "in the middle of it"
    );
    assert!((dl.hit_boxes[0].rect.h - plain - 3.0 * (30.0 - height.line_height)).abs() < 3.0);
    // The caret is as high as the letters, not as the line.
    let caret = dl.focused_input_rect.as_ref().unwrap().caret_rect;
    assert!(caret.h < 26.0 && caret.y > rows[2].0, "{caret:?}");
}

#[test]
fn a_press_on_a_fields_frame_is_one_into_the_field() {
    let mut host = MycenaHost::new(MycenaConfig::headless(300.0, 200.0));
    let rt = funga_stroma::Runtime::stepped(3);
    let (_, to) = rt.add(Somebody, ()).unwrap();
    let framed = |id: &str, off: bool| {
        let input = text_input(id, "abc")
            .size(12.0)
            .padding(0.0)
            .frame(format!("{id}-frame"))
            .disabled(off);
        let clear = funga_mycena::proto::TextSubmit {
            id: "clear".into(),
            value: String::new(),
            modifiers: 0,
        };
        let button = funga_mycena::row(vec![text("x")])
            .id(format!("{id}-button"))
            .role("button")
            .width(20.0)
            .height(20.0)
            .sends(to, clear);
        let parts = vec![text("find"), funga_mycena::column(vec![input]).width(100.0), button];
        let ring = funga_mycena::empty()
            .when(StyleState::GroupFocus("ring".into()), StyleOverride::new().opacity(0.5))
            .at(Some(0.0), Some(0.0), Some(0.0), Some(0.0));
        funga_mycena::stack(vec![funga_mycena::row(parts).height(40.0).padding(10.0), ring]).id(format!("{id}-frame"))
    };
    // As in a pane that can be pressed everywhere.
    let whole = funga_mycena::proto::TextSubmit {
        id: "pane".into(),
        value: String::new(),
        modifiers: 0,
    };
    host.set_root_view(
        funga_mycena::column(vec![framed("f", false), framed("off", true), text("beside")])
            .id("pane")
            .height(200.0)
            .sends(to, whole),
    );
    let press = |host: &mut MycenaHost, x: f32, y: f32| {
        let _ = host.handle_input(InputEvent {
            seq: 0,
            ts_ns: 0,
            kind: InputEventKind::PointerDown {
                x,
                y,
                button: 0,
                modifiers: 0,
            },
        });
        let _ = host.handle_input(InputEvent {
            seq: 0,
            ts_ns: 0,
            kind: InputEventKind::PointerUp {
                x,
                y,
                button: 0,
                modifiers: 0,
            },
        });
        host.focus_state().focused_id.clone()
    };
    // Its edge, and the word in it.
    for (x, y) in [(3.0, 3.0), (3.0, 37.0), (14.0, 20.0)] {
        assert_eq!(press(&mut host, 200.0, 150.0).as_deref(), Some("pane"));
        assert_eq!(press(&mut host, x, y).as_deref(), Some("f"), "{x} {y}");
        assert_eq!(press(&mut host, x, y).as_deref(), Some("f"), "it stays there");
    }
    // What is to be pressed itself, and a field that is switched off.
    let button = host
        .display_list()
        .semantics
        .iter()
        .find(|s| s.id == "f-button")
        .expect("the button")
        .rect;
    assert_eq!(
        press(&mut host, button.x + 5.0, button.y + 5.0).as_deref(),
        Some("f-button")
    );
    assert_eq!(press(&mut host, 3.0, 43.0).as_deref(), Some("pane"));
}

struct Somebody;

impl funga_stroma::Plugin for Somebody {
    type Face = funga_stroma::To<funga_mycena::proto::TextSubmit>;
    fn build(self, _: funga_stroma::Key, s: &mut funga_stroma::Setup) -> Result<Self::Face, funga_stroma::SetupError> {
        let to = s.message::<funga_mycena::proto::TextSubmit>("t".to_owned());
        s.actor(|_: funga_stroma::In<funga_mycena::proto::TextSubmit>| {}, to);
        Ok(to)
    }
}

/// The app's pictures come later than the next key.
#[test]
fn what_is_typed_right_after_enter_stands_alone() {
    let clock = ManualClock::new(1_000);
    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 400.0).with_clock(Arc::clone(&clock) as Arc<_>));
    // Without somebody to tell there is no submit.
    let rt = funga_stroma::Runtime::stepped(3);
    let (_, to) = rt.add(Somebody, ()).unwrap();
    let shown = |host: &mut MycenaHost, value: &str, taken: u64| {
        host.set_root_view(funga_mycena::column([text_input("f", value)
            .multiline(true)
            .submit_key(funga_mycena::SubmitKey::Enter)
            .on_submit(to)
            .clears_on_submit(taken)]));
    };
    let send = |host: &mut MycenaHost, kind| drop(host.handle_input(InputEvent { seq: 0, ts_ns: 0, kind }).clone());
    let typed = |host: &mut MycenaHost, t: &str| send(host, InputEventKind::TextInsert { text: t.into() });
    let enter = |host: &mut MycenaHost| {
        send(
            host,
            InputEventKind::KeyDown {
                key: "Enter".into(),
                modifiers: 0,
                repeat: false,
            },
        )
    };
    shown(&mut host, "", 0);
    host.set_focus(Some("f".into()));
    typed(&mut host, "first");
    shown(&mut host, "first", 0);
    enter(&mut host);
    assert_eq!(host.input_value("f"), Some(""));
    typed(&mut host, "n");
    // From before Enter; then the empty field, and then what was typed since.
    for (value, taken, is) in [("first", 0, "n"), ("", 1, "n"), ("n", 1, "n")] {
        shown(&mut host, value, taken);
        assert_eq!(host.input_value("f"), Some(is), "after {value:?} {taken}");
    }
    // The app does not take the next one.
    enter(&mut host);
    assert_eq!(host.input_value("f"), Some(""));
    shown(&mut host, "n", 2);
    assert_eq!(host.input_value("f"), Some("n"));
    // It never says so: it is believed after a while.
    enter(&mut host);
    shown(&mut host, "n", 2);
    assert_eq!(host.input_value("f"), Some(""));
    clock.advance_ms(3_000);
    shown(&mut host, "n", 2);
    assert_eq!(host.input_value("f"), Some("n"));
}

fn focused_field(v: funga_mycena::View) -> MycenaHost {
    let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
    h.set_root_view(funga_mycena::column([v]));
    h.set_focus(Some("f".into()));
    h
}

fn raw_ev(kind: InputEventKind) -> InputEvent {
    InputEvent { kind, seq: 0, ts_ns: 0 }
}

fn key_ev(key: &str, modifiers: u8) -> InputEvent {
    raw_ev(InputEventKind::KeyDown {
        key: key.into(),
        modifiers,
        repeat: false,
    })
}

fn insert_ev(text: &str) -> InputEvent {
    raw_ev(InputEventKind::TextInsert { text: text.into() })
}

#[test]
fn escape_clears_does_not_erase_read_only_field() {
    let mut h = focused_field(text_input("f", "keep").read_only(true).escape_clears());
    h.handle_input(key_ev("Escape", 0));
    assert_eq!(h.input_value("f"), Some("keep"));
}

#[test]
fn backspace_after_zwj_join_deletes_joined_emoji() {
    let mut h = focused_field(text_input("f", "a👩💻"));
    h.handle_input(key_ev("ArrowLeft", 0));
    h.handle_input(insert_ev("\u{200d}"));
    assert_eq!(h.input_value("f"), Some("a👩‍💻"));
    h.handle_input(key_ev("Backspace", 0));
    assert_eq!(h.input_value("f"), Some("a"));
}

#[test]
fn inserting_base_before_combining_mark_advances_past_cluster() {
    let mut h = focused_field(text_input("f", "\u{301}"));
    h.handle_input(key_ev("Home", 0));
    h.handle_input(insert_ev("e"));
    h.handle_input(insert_ev("x"));
    assert_eq!(h.input_value("f"), Some("e\u{301}x"));
}

#[test]
fn left_arrow_collapses_selection_to_start() {
    let mut h = focused_field(text_input("f", "abc"));
    h.handle_input(key_ev("a", MOD_CTRL));
    h.handle_input(key_ev("ArrowLeft", 0));
    h.handle_input(insert_ev("x"));
    assert_eq!(h.input_value("f"), Some("xabc"));
}

#[test]
#[ignore = "right-to-left text in fields is not supported yet"]
fn rtl_field_caret_starts_on_right() {
    let mut h = focused_field(text_input("f", "אב"));
    let end = h.focus_state().caret_rect.unwrap().x;
    h.handle_input(key_ev("Home", 0));
    let start = h.focus_state().caret_rect.unwrap().x;
    assert!(start > end, "start {start}, end {end}");
}

#[test]
fn removing_focused_field_resets_caret_byte_to_zero() {
    let mut h = focused_field(text_input("f", "one"));
    h.set_root_view(text_input("g", "two"));
    h.handle_input(insert_ev("x"));
    assert_eq!(h.focus_state().focused_id, None);
    assert_eq!(h.facts().keys_without_target, 1);
    assert_eq!(h.focus_state().caret_byte, 0);
}

#[test]
fn shortcut_paste_followed_by_paste_event_inserts_both() {
    let mut h = focused_field(text_input("f", ""));
    h.copy("old".into());
    h.handle_input(key_ev("v", MOD_CTRL));
    h.handle_input(raw_ev(InputEventKind::Paste { text: "new".into() }));
    assert_eq!(h.input_value("f"), Some("oldnew"));
}

#[test]
fn batched_keys_across_tab_route_to_new_focused_field() {
    let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
    h.set_root_view(funga_mycena::column([text_input("f", ""), text_input("g", "")]));
    h.set_focus(Some("f".into()));
    h.handle_input_batch(&[insert_ev("a"), insert_ev("a"), key_ev("Tab", 0), insert_ev("b")]);
    assert_eq!(h.input_value("f"), Some("aa"));
    assert_eq!(h.input_value("g"), Some("b"));
}

#[test]
fn replacing_selection_between_regional_indicators_is_atomic() {
    // The two regional indicators form a flag only if the middle is removed.
    for backwards in [true, false] {
        let mut h = focused_field(text_input("f", "🇺x🇸"));
        h.handle_input(key_ev("ArrowLeft", 0));
        if !backwards {
            h.handle_input(key_ev("ArrowLeft", 0));
        }
        h.handle_input(key_ev(if backwards { "ArrowLeft" } else { "ArrowRight" }, MOD_SHIFT));
        h.handle_input(insert_ev("y"));
        let after = h.input_value("f").unwrap().to_owned();
        h.handle_input(key_ev("z", MOD_CTRL));
        assert_eq!(h.input_value("f"), Some("🇺x🇸"));
        assert_eq!(after, "🇺y🇸");
    }
}

#[test]
fn deleting_between_regional_indicators_joins_and_undoes() {
    use unicode_segmentation::UnicodeSegmentation;
    for (k, n) in [("Delete", 2), ("Backspace", 1)] {
        let mut h = focused_field(text_input("f", "a🇺x🇸b"));
        for _ in 0..=n {
            h.handle_input(key_ev("ArrowLeft", 0));
        }
        let before = h.focus_state().caret_byte;
        h.handle_input(key_ev(k, 0));
        assert_eq!(h.input_value("f"), Some("a🇺🇸b"));
        let at = h.focus_state().caret_byte;
        assert!("a🇺🇸b".grapheme_indices(true).any(|(i, _)| i == at));
        h.handle_input(key_ev("z", MOD_CTRL));
        assert_eq!(h.input_value("f"), Some("a🇺x🇸b"));
        assert_eq!(h.focus_state().caret_byte, before);
    }
}

#[test]
fn inserting_joining_codepoints_advances_caret_and_undoes() {
    for (v, i, result, caret) in [
        ("a👩💻", "\u{200d}", "a👩‍💻", "a👩‍💻".len()),
        ("\u{301}", "e", "e\u{301}", 3),
        ("aZ", "\u{301}", "a\u{301}Z", 3),
    ] {
        let mut h = focused_field(text_input("f", v));
        h.handle_input(key_ev("ArrowLeft", 0));
        let before = h.focus_state().caret_byte;
        h.handle_input(insert_ev(i));
        assert_eq!(h.input_value("f"), Some(result));
        assert_eq!(h.focus_state().caret_byte, caret);
        h.handle_input(key_ev("z", MOD_CTRL));
        assert_eq!(h.input_value("f"), Some(v));
        assert_eq!(h.focus_state().caret_byte, before);
        h.handle_input(key_ev("y", MOD_CTRL));
        assert_eq!(h.input_value("f"), Some(result));
    }
}

#[test]
fn ctrl_alt_v_does_not_paste_clipboard() {
    let mut h = focused_field(text_input("f", ""));
    h.copy("stale".into());
    h.handle_input(key_ev("v", MOD_CTRL | funga_mycena::MOD_ALT));
    assert_eq!(h.input_value("f"), Some(""));
}

#[test]
fn native_image_paste_sequence_keeps_selection_intact() {
    let mut h = focused_field(text_input("f", "abc"));
    h.copy("stale".into());
    h.handle_input(key_ev("a", MOD_CTRL));
    h.handle_input_batch(&[
        raw_ev(InputEventKind::Clipboard { text: String::new() }),
        key_ev("v", MOD_CTRL),
        raw_ev(InputEventKind::PasteImage {
            target_id: None,
            mime: "image/png".into(),
            bytes: funga_mycena::BoundedList::try_new(vec![1]).unwrap(),
            width: 1,
            height: 1,
        }),
    ]);
    assert_eq!(h.input_value("f"), Some("abc"));
    assert_eq!(h.focus_state().selection_anchor_byte, Some(0));
}

#[test]
fn shortcut_capture_also_swallows_pasted_image() {
    use funga_mycena::{ActionRegistry, KeyPress, PastedImage, TakeKeys, WindowSize, column};
    use funga_stroma::{Face, In, Key, Plugin, Runtime, Setup, SetupError, To};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Face)]
    struct Targets {
        keys: To<KeyPress>,
        pictures: To<PastedImage>,
    }
    struct Listen(Arc<AtomicUsize>);
    impl Plugin for Listen {
        type Face = Targets;
        fn build(self, _: Key, s: &mut Setup) -> Result<Targets, SetupError> {
            let keys = s.message::<KeyPress>("shortcut");
            let pictures = s.message::<PastedImage>(());
            let st = s.state_with((), WindowSize::default());
            let seen = self.0;
            let _ = s
                .group(st)
                .on(keys, |_: In<KeyPress>, _: &WindowSize| {})
                .on(pictures, move |_: In<PastedImage>, _: &WindowSize| {
                    seen.fetch_add(1, Ordering::Relaxed);
                })
                .finish();
            Ok(Targets { keys, pictures })
        }
    }
    let rt = Runtime::stepped(1);
    let seen = Arc::new(AtomicUsize::new(0));
    let (_, to) = rt.add(Listen(seen.clone()), ()).unwrap();
    let actions = ActionRegistry::new().into_shared();
    actions.register(to.keys);
    actions.register(to.pictures);
    let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0).with_actions(actions));
    let view = column([
        text_input("f", "").on_paste_image(to.pictures),
        text("Record shortcut").id("capture"),
    ]);
    h.set_root_view(view);
    h.set_focus(Some("f".into()));
    let events = [
        raw_ev(InputEventKind::Clipboard { text: String::new() }),
        key_ev("v", MOD_CTRL),
        raw_ev(InputEventKind::PasteImage {
            target_id: None,
            mime: "image/png".into(),
            bytes: funga_mycena::BoundedList::try_new(vec![1]).unwrap(),
            width: 1,
            height: 1,
        }),
    ];
    h.handle_input_batch(&events);
    rt.run_until_idle(10_000);
    assert_eq!(seen.swap(0, Ordering::Relaxed), 1);
    h.take_keys(TakeKeys::new("capture", to.keys));
    h.relayout();
    h.handle_input_batch(&events);
    rt.run_until_idle(10_000);
    assert_eq!(seen.load(Ordering::Relaxed), 0);
}

#[test]
fn targeted_image_paste_delivers_to_original_field_and_drops_if_gone() {
    use funga_mycena::{ActionRegistry, PastedImage, WindowSize, column};
    use funga_stroma::{In, Key, Plugin, Runtime, Setup, SetupError, To};
    use std::sync::Mutex;

    struct Listen(Arc<Mutex<Vec<String>>>);
    impl Plugin for Listen {
        type Face = To<PastedImage>;
        fn build(self, _: Key, s: &mut Setup) -> Result<To<PastedImage>, SetupError> {
            let pictures = s.message::<PastedImage>(());
            let st = s.state_with((), WindowSize::default());
            let log = self.0;
            let _ = s
                .group(st)
                .on(pictures, move |m: In<PastedImage>, _: &WindowSize| {
                    log.lock().unwrap().push(m.into_inner().id);
                })
                .finish();
            Ok(pictures)
        }
    }
    let rt = Runtime::stepped(2);
    let log = Arc::new(Mutex::new(Vec::new()));
    let (_, pictures) = rt.add(Listen(log.clone()), ()).unwrap();
    let actions = ActionRegistry::new().into_shared();
    actions.register(pictures);
    let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0).with_actions(actions));
    h.set_root_view(column([
        text_input("first", "").on_paste_image(pictures),
        text_input("second", "").on_paste_image(pictures),
    ]));
    // Focus moved to "second" before async browser image read finished, but target_id is "first".
    h.set_focus(Some("second".into()));
    h.handle_input(raw_ev(InputEventKind::PasteImage {
        target_id: Some("first".into()),
        mime: "image/png".into(),
        bytes: funga_mycena::BoundedList::try_new(vec![9, 8]).unwrap(),
        width: 2,
        height: 2,
    }));
    rt.run_until_idle(10_000);
    assert_eq!(*log.lock().unwrap(), vec!["first".to_owned()]);
    log.lock().unwrap().clear();

    // If "first" is removed before the image arrives, nothing is pasted into "second".
    h.set_root_view(column([text_input("second", "").on_paste_image(pictures)]));
    h.set_focus(Some("second".into()));
    h.handle_input(raw_ev(InputEventKind::PasteImage {
        target_id: Some("first".into()),
        mime: "image/png".into(),
        bytes: funga_mycena::BoundedList::try_new(vec![9, 8]).unwrap(),
        width: 2,
        height: 2,
    }));
    rt.run_until_idle(10_000);
    assert!(log.lock().unwrap().is_empty());
}

#[test]
fn random_grapheme_edits_match_model_and_undo_redo() {
    use funga_mycena::{MOD_CTRL, MOD_SHIFT, column};
    use unicode_segmentation::UnicodeSegmentation;

    let is_boundary = |s: &str, at: usize| at == s.len() || s.grapheme_indices(true).any(|(i, _)| i == at);
    struct Rng(u64);
    impl Rng {
        fn n(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n as u64) as usize
        }
    }
    const PIECES: [&str; 14] = [
        "a",
        " ",
        "é",
        "e",
        "\u{301}",
        "🇺",
        "🇸",
        "👩",
        "\u{200d}",
        "💻",
        "\u{fe0f}",
        "한",
        "\u{1f3fd}",
        "\r\n",
    ];

    let mut r = Rng(0x5eed_1234_9876_0001);
    for round in 0..400 {
        let start: String = (0..r.n(8)).map(|_| PIECES[r.n(13)]).collect();
        let mut h = MycenaHost::new(MycenaConfig::headless(300.0, 100.0));
        h.set_root_view(column([text_input("f", &start).multiline(true)]));
        h.set_focus(Some("f".into()));
        for step in 0..12 {
            for _ in 0..r.n(4) {
                let k = ["ArrowLeft", "ArrowRight", "Home", "End"][r.n(4)];
                h.handle_input(key_ev(k, if r.n(2) == 0 { MOD_SHIFT } else { 0 }));
            }
            let f = h.focus_state();
            let (caret, anchor) = (f.caret_byte, f.selection_anchor_byte.unwrap_or(f.caret_byte));
            let old = h.input_value("f").unwrap().to_owned();
            assert!(
                is_boundary(&old, caret) && is_boundary(&old, anchor),
                "{round}/{step} {old:?} {caret} {anchor}"
            );
            let (lo, hi) = (caret.min(anchor), caret.max(anchor));
            let new: String = (0..1 + r.n(3)).map(|_| PIECES[r.n(14)]).collect();
            let how = r.n(4);
            let kind = match how {
                0 => InputEventKind::TextInsert { text: new.clone() },
                1 => InputEventKind::Paste { text: new.clone() },
                2 => InputEventKind::CompositionEnd { text: new.clone() },
                _ => {
                    if lo == hi {
                        continue;
                    }
                    InputEventKind::KeyDown {
                        key: ["Backspace", "Delete"][r.n(2)].into(),
                        modifiers: 0,
                        repeat: false,
                    }
                }
            };
            let put = if how == 3 {
                String::new()
            } else {
                new.replace("\r\n", "\n")
            };
            let want = format!("{}{put}{}", &old[..lo], &old[hi..]);
            h.handle_input(raw_ev(kind));
            let got = h.input_value("f").unwrap().to_owned();
            assert_eq!(got, want, "{round}/{step} how {how} {old:?} [{lo}..{hi}] <- {new:?}");
            let caret = h.focus_state().caret_byte;
            assert!(is_boundary(&got, caret), "{round}/{step} caret {caret} in {got:?}");
            assert!(
                caret >= if how == 3 { 0 } else { lo + put.len() },
                "caret {caret} before the end of what was put in"
            );
            h.handle_input(key_ev("z", MOD_CTRL));
            assert_eq!(h.input_value("f").unwrap(), old, "{round}/{step} undo");
            h.handle_input(key_ev("z", MOD_CTRL | MOD_SHIFT));
            assert_eq!(h.input_value("f").unwrap(), got, "{round}/{step} redo");
        }
    }
}
