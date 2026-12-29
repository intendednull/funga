A UI library where every screen is a plain [Stroma](funga_stroma) plugin, and the whole interface can be
clicked, typed into and checked in tests without opening a window.

# Where to begin

- [`window(..)`](window()) opens a window and runs a component in it.
- [`Component`] is what you write: a type whose `build` declares its state, its messages and its view.
- [`Ui`] is handed to `build`. With it a component names what its views may send to, mounts children, and
  gets at the theme, the focus and the window.
- The functions that make views, such as [`column`](column()), [`row`](row()), [`text`](text()), [`button`](button()) and
  [`text_input`](text_input()), return
  a [`View`]; its methods say how it looks and what it sends.
- [`testing::App`] runs the same component without a window: press, type, scroll, and look at what is shown.

```no_run
use funga_mycena::{Component, Theme, Ui, View, button, column, text};
use funga_stroma::{In, Message, Out, Setup, SetupError, State, To, Watch};

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "counter/Count@1")]
struct Count(i32);

#[derive(Debug, Clone, PartialEq, Message)]
#[message(name = "counter/Add@1", reply = ())]
struct Add(i32);

fn on_add(m: In<Add>, count: &mut Count) {
    count.0 += m.0;
}

fn view(count: Watch<Count>, theme: Watch<Theme>, add: To<Add>) -> Out<View> {
    let shown = text(count.0.to_string()).size(48).color(theme.fg);
    Out(column([shown, button("+").sends(add, Add(1))]))
}

struct Counter;

impl Component for Counter {
    type Face = ();
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let count = ui.state::<Count>(s);
        let add = ui.message::<Add>(s);
        s.group(count).on(add, on_add);
        ui.view(view, (count.read_only(), ui.theme(), add), s);
        Ok(())
    }
}

fn main() -> Result<(), funga_mycena::WindowError> {
    funga_mycena::window("Counter").run(Counter)
}

#[test]
fn it_counts() -> Result<(), funga_mycena::testing::TestError> {
    let mut app = funga_mycena::testing::App::new(Counter)?;
    app.press("+")?;
    assert!(app.has_text("1"));
    Ok(())
}
```

`examples/todo.rs` goes on from there with a text field and children.

# If you embed it

A program that already has a Stroma runtime adds a [`MycenaPlugin`] and mounts its first component with
[`Ui::mount_root`]. The modules below `window` and `Component` are for that, and for other hosts: [`proto`] is
what a view and a drawn frame consist of, [`layout`](mod@layout) and [`motion`] work out places and
transitions, and [`host`] keeps hover, focus, fields and overlays. Views alone, without a host, compile for
`wasm32` with `--no-default-features`.
