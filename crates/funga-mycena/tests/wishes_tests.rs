//! Fonts and sizes that a person chose, and who gets every key for a while.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use funga_mycena::{
    ActionRegistry, ChosenText, Color, DrawCmd, InputEvent, InputEventKind, KeyPress, MOD_CTRL, MycenaConfig,
    MycenaHost, SizeStep, TakeKeys, TextStyles, View, WindowSize, column, text, text_input,
};
use std::sync::{Arc, Mutex};

type Seen = Arc<Mutex<Vec<KeyPress>>>;

struct Listener(Seen);

impl funga_stroma::Plugin for Listener {
    type Face = funga_stroma::To<KeyPress>;

    fn build(self, _: funga_stroma::Key, s: &mut funga_stroma::Setup) -> Result<Self::Face, funga_stroma::SetupError> {
        let to = s.message::<KeyPress>("t".to_owned());
        let state = s.state_with((), WindowSize::default());
        let seen = self.0;
        let _ = s
            .group(state)
            .on(to, move |m: funga_stroma::In<KeyPress>, _: &WindowSize| {
                seen.lock().unwrap().push(m.into_inner())
            })
            .finish();
        Ok(to)
    }
}

fn styles() -> TextStyles {
    let step = |size, becomes, line_height| SizeStep {
        size,
        becomes,
        line_height,
    };
    TextStyles {
        sans: ChosenText {
            families: vec!["Inter".to_owned()],
            sizes: vec![step(14.0, 21.0, None)],
        },
        mono: ChosenText {
            families: Vec::new(),
            sizes: vec![step(14.0, 10.0, Some(15.0))],
        },
    }
}

#[test]
fn chosen_sizes_hold_for_every_view_and_can_be_taken_back() {
    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 200.0));
    let stack = |last: &str| vec![last.to_owned()];
    host.set_view(
        "part",
        column([text("in a part").size(14).font_stack(stack("sans-serif"))]),
    );
    host.set_root_view(column([
        text("words").size(14).font_stack(stack("sans-serif")),
        text("code").size(14).font_stack(stack("monospace")),
        text("other size").size(30).font_stack(stack("sans-serif")),
        funga_mycena::view::child("part"),
    ]));
    let sizes = |host: &MycenaHost| -> Vec<(String, f32, String)> {
        let of = |c: &DrawCmd| match c {
            DrawCmd::Text {
                text, size, font_stack, ..
            } => Some((text.clone(), *size, font_stack.first().cloned().unwrap_or_default())),
            _ => None,
        };
        host.display_list().cmds.iter().filter_map(of).collect()
    };
    let before = sizes(&host);
    assert!(host.set_text_styles(styles()));
    host.relayout();
    let after = sizes(&host);
    let get = |what: &str| {
        after
            .iter()
            .find(|(t, ..)| t == what)
            .map(|(_, size, first)| (*size, first.as_str()))
            .unwrap()
    };
    assert_eq!(get("words"), (21.0, "local:Inter"));
    assert_eq!(get("in a part"), (21.0, "local:Inter"));
    assert_eq!(get("code"), (10.0, "monospace"));
    assert_eq!(get("other size"), (30.0, "local:Inter"));
    assert!(!host.set_text_styles(styles()), "the same again is nothing new");
    host.set_text_styles(TextStyles::default());
    host.relayout();
    assert_eq!(sizes(&host), before);
}

#[test]
fn every_key_goes_to_the_element_that_took_them_while_it_is_there() {
    let seen = Seen::default();
    let rt = funga_stroma::Runtime::stepped(7);
    let (_, to) = rt.add(Listener(Arc::clone(&seen)), ()).unwrap();
    let actions = ActionRegistry::new().into_shared();
    actions.register::<KeyPress>(to);
    let mut host = MycenaHost::new(MycenaConfig::headless(400.0, 200.0).with_actions(actions));
    let with = |row: bool| -> View {
        let row = row.then(|| {
            column([text("Press shortcut...")])
                .id("row")
                .role("group")
                .accessible_name("row")
                .bg(Color::BLACK)
        });
        column(
            [Some(text_input("field", "")), row]
                .into_iter()
                .flatten()
                .collect::<Vec<_>>(),
        )
    };
    host.set_root_view(with(false));
    host.set_focus(Some("field".to_owned()));
    let typed = |host: &MycenaHost| {
        host.display_list()
            .cmds
            .iter()
            .any(|c| matches!(c, DrawCmd::Text { text, .. } if text.contains('x')))
    };
    let heard = || {
        rt.run_until_idle(10_000);
        std::mem::take(&mut *seen.lock().unwrap())
    };
    let send = |host: &mut MycenaHost, kind| {
        let _ = host.handle_input(InputEvent { seq: 0, ts_ns: 0, kind });
    };
    let down = |key: &str, modifiers| InputEventKind::KeyDown {
        key: key.to_owned(),
        modifiers,
        repeat: false,
    };

    // Asked for before the element is there: nobody loses a key.
    host.take_keys(TakeKeys::new("row", to));
    send(&mut host, down("Control", 0));
    assert!(heard().is_empty());

    host.set_root_view(with(true));
    send(&mut host, down("Control", 0));
    send(&mut host, down("k", MOD_CTRL));
    send(
        &mut host,
        InputEventKind::KeyUp {
            key: "Control".to_owned(),
            modifiers: MOD_CTRL,
        },
    );
    send(&mut host, down("x", 0));
    send(&mut host, InputEventKind::TextInsert { text: "x".to_owned() });
    let got: Vec<(String, u8, bool)> = heard().into_iter().map(|k| (k.key, k.modifiers, k.down)).collect();
    let key = |k: &str, m, d| (k.to_owned(), m, d);
    assert_eq!(
        got,
        [
            key("Control", MOD_CTRL, true),
            key("k", MOD_CTRL, true),
            key("Control", 0, false),
            key("x", 0, true)
        ]
    );
    assert!(!typed(&host), "the field got nothing");
    let before = host.clipboard().to_owned();
    send(
        &mut host,
        InputEventKind::PasteKey {
            key: "v".into(),
            modifiers: MOD_CTRL,
            repeat: true,
            text: "captured".into(),
        },
    );
    let captured = heard();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].key, "v");
    assert!(captured[0].down && captured[0].repeat);
    assert_eq!(captured[0].modifiers, MOD_CTRL);
    assert_eq!(host.clipboard(), before);
    assert_eq!(host.input_value("field"), Some(""));

    // It has gone, and with it the wish, also when such an element comes again.
    host.set_root_view(with(false));
    send(&mut host, InputEventKind::TextInsert { text: "x".to_owned() });
    assert!(typed(&host));
    host.set_root_view(with(true));
    send(&mut host, down("k", MOD_CTRL));
    assert!(heard().is_empty());
}
