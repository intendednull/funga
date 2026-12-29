use funga_mycena::{Align, Component, Justify, Theme, Ui, View, button, column, row, text};
use funga_stroma::{In, Message, Out, Setup, SetupError, State, To, Watch};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "counter/Count@1")]
struct Count(i32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "counter/Step@1", reply = ())]
struct Step(i32);

pub struct Counter;

fn on_step(m: In<Step>, count: &mut Count) {
    count.0 += m.0;
}

fn view(count: Watch<Count>, theme: Watch<Theme>, step: To<Step>) -> Out<View> {
    let t = *theme.value();
    let btns = row([button("-").sends(step, Step(-1)), button("+").sends(step, Step(1))]).gap(12);
    let body = column([text(count.0.to_string()).size(48).bold().color(t.fg), btns]).gap(16);
    Out(body
        .padding(32.0)
        .align(Align::Center)
        .justify(Justify::Center)
        .grow(1.0)
        .bg(t.bg))
}

impl Component for Counter {
    type Face = ();
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let count = ui.state::<Count>(s);
        let step = ui.message::<Step>(s);
        s.group(count).on(step, on_step);
        ui.view(view, (count.read_only(), ui.theme(), step), s);
        Ok(())
    }
}

#[cfg(feature = "window")]
#[allow(dead_code)]
fn main() -> Result<(), funga_mycena::WindowError> {
    let win = funga_mycena::window("Counter").size(320, 220);
    match std::env::args().nth(1) {
        Some(path) => win.paint_png(Counter, path),
        None => win.run(Counter),
    }
}
