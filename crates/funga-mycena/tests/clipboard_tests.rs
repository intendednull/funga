//! What is copied and selected in a host reaches the system's clipboard, and what is there is pasted.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

use funga_mycena::host::CopySink;
use funga_mycena::verify::hit_center_exact;
use funga_mycena::{
    InputEvent, InputEventKind, MOD_CTRL, MOD_SHIFT, MycenaConfig, MycenaHost, column, text, text_input,
};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Heard(Mutex<Vec<String>>);

impl CopySink for Heard {
    fn copied(&self, text: &str) {
        self.0.lock().unwrap().push(format!("copied {text}"));
    }
    fn selected(&self, text: &str) {
        self.0.lock().unwrap().push(format!("selected {text}"));
    }
}

struct Bench {
    host: MycenaHost,
    heard: Arc<Heard>,
}

impl Bench {
    fn new() -> Self {
        let heard = Arc::new(Heard::default());
        let config = MycenaConfig::headless(400.0, 300.0).with_copies(Arc::clone(&heard) as Arc<_>);
        let mut host = MycenaHost::new(config);
        host.set_root_view(column([
            text("some words").selectable(true).id("words"),
            text_input("field", "alpha beta"),
            text_input("hidden", "secret").masked(true),
        ]));
        Self { host, heard }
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

    /// From one side of it to the other.
    fn drag_over(&mut self, id: &str) {
        let at = self
            .host
            .display_list()
            .semantics
            .iter()
            .find(|h| h.id == id)
            .expect("it is there")
            .rect;
        let y = at.y + at.h / 2.0;
        self.send(InputEventKind::PointerDown {
            x: at.x + 1.0,
            y,
            button: 0,
            modifiers: 0,
        });
        self.send(InputEventKind::PointerMove { x: at.right() - 1.0, y });
        self.send(InputEventKind::PointerUp {
            x: at.right() - 1.0,
            y,
            button: 0,
            modifiers: 0,
        });
    }

    fn heard(&self) -> Vec<String> {
        std::mem::take(&mut *self.heard.0.lock().unwrap())
    }
}

#[test]
fn what_is_copied_or_cut_is_told() {
    let mut b = Bench::new();
    b.host.set_focus(Some("field".into()));
    b.key("a", MOD_CTRL);
    b.key("c", MOD_CTRL);
    b.key("x", MOD_CTRL);
    assert_eq!(b.heard(), ["copied alpha beta", "copied alpha beta"]);
    assert_eq!(b.host.input_value("field"), Some(""));
}

#[test]
fn a_field_that_hides_its_text_tells_nothing() {
    let mut b = Bench::new();
    b.host.set_focus(Some("hidden".into()));
    b.key("a", MOD_CTRL);
    b.key("c", MOD_CTRL);
    b.drag_over("hidden");
    assert_eq!(b.heard(), [""; 0]);
}

#[test]
fn what_is_selected_with_the_pointer_is_told_once() {
    let mut b = Bench::new();
    b.drag_over("words");
    let first = b.heard();
    assert!(
        matches!(first.as_slice(), [one] if one.starts_with("selected some")),
        "{first:?}"
    );
    // That nothing is selected any more is no news.
    let (x, y) = hit_center_exact(b.host.display_list(), "field").expect("the field");
    b.send(InputEventKind::PointerDown {
        x,
        y,
        button: 0,
        modifiers: 0,
    });
    b.send(InputEventKind::PointerUp {
        x,
        y,
        button: 0,
        modifiers: 0,
    });
    assert_eq!(b.heard(), [""; 0]);
}

#[test]
fn another_programs_text_is_pasted_and_not_what_was_copied_here() {
    let mut b = Bench::new();
    b.host.set_focus(Some("field".into()));
    b.key("a", MOD_CTRL);
    b.key("c", MOD_CTRL);
    b.send(InputEventKind::Clipboard { text: "theirs".into() });
    b.key("v", MOD_CTRL);
    assert_eq!(b.host.input_value("field"), Some("theirs"));
    b.key("Insert", MOD_SHIFT);
    assert_eq!(b.host.input_value("field"), Some("theirstheirs"));
    // It holds a picture now, or nothing.
    b.send(InputEventKind::Clipboard { text: String::new() });
    b.key("v", MOD_CTRL);
    assert_eq!(b.host.input_value("field"), Some("theirstheirs"));
}

#[test]
fn the_middle_button_pastes_where_it_is_pressed() {
    let mut b = Bench::new();
    let (x, y) = hit_center_exact(b.host.display_list(), "field").expect("the field");
    b.send(InputEventKind::PasteAt {
        x: x.max(200.0),
        y,
        text: "!".into(),
    });
    let now = b.host.input_value("field").unwrap().to_owned();
    assert_eq!(now.replace('!', ""), "alpha beta");
    assert_eq!(now.len(), 11, "{now}");
    b.send(InputEventKind::PasteAt {
        x: 20.0,
        y: 290.0,
        text: "?".into(),
    });
    assert_eq!(
        b.host.input_value("field"),
        Some(now.as_str()),
        "there is no field there"
    );
}

#[cfg(feature = "window")]
#[test]
fn stalled_system_clipboard_bounds_copies_and_reads_and_closes_promptly() {
    use funga_mycena::clipboard::{Held, Said, Which};
    use funga_mycena::verify::test_clipboard;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};
    let (entered, blocked) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let cb = test_clipboard(1, 4, move || {
        entered.send(()).unwrap();
        wait.recv_timeout(Duration::from_secs(5)).unwrap();
    })
    .unwrap();
    cb.get(Which::Copied, |_| {});
    blocked.recv_timeout(Duration::from_secs(2)).unwrap();
    let read = || {
        let (tx, rx) = mpsc::channel();
        cb.get(Which::Copied, move |v| {
            let _ = tx.send(v);
        });
        rx
    };
    cb.copied("one");
    let first = read();
    assert_eq!(read().try_recv().unwrap(), Said::Holds(None));
    cb.copied("ééé");
    cb.copied("two");
    assert_eq!(
        first.recv_timeout(Duration::from_secs(1)).unwrap(),
        Said::Holds(Some(Held {
            text: Some("one".into()),
            picture: None
        }))
    );
    let next = read();
    let start = Instant::now();
    cb.close();
    assert!(start.elapsed() < Duration::from_secs(2));
    assert_eq!(next.try_recv().unwrap(), Said::Holds(None));
    release.send(()).unwrap();
}
