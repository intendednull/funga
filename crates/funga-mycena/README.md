# funga-mycena

A UI library for Rust applications built on [funga-stroma](https://crates.io/crates/funga-stroma) where every
screen is a plain Stroma plugin and the whole interface can be clicked, typed into, scrolled, timed, and checked
in tests without ever opening a window. It is for developers who want a small, deterministic desktop UI
that speaks typed messages, follows the system's light and dark theme on macOS and Windows (Linux defaults to dark
unless pinned with `.theme(...)`), and bounds and checks plugin views before laying them out.

![Counter example](counter.png)

## A counter in one file

Add both crates to `Cargo.toml` with Mycena's `window` feature:

```toml
[dependencies]
funga-mycena = { version = "0.2", features = ["window"] }
funga-stroma = "0.2"
```

On Linux with X11, opening a window requires `libxkbcommon-x11`, which most desktop systems already provide.

```rust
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

fn main() -> Result<(), funga_mycena::WindowError> {
    funga_mycena::window("Counter").size(320, 220).run(Counter)
}
```

In a checkout of this repository, run `cargo run -p funga-mycena --example counter --features window` (or pass a
PNG path to paint the image above headlessly). See [`examples/todo.rs`](examples/todo.rs) for a task list with a
text field and nested child components mounted with `ui.mount`.

## Testing the same component without a window

```rust
let mut app = funga_mycena::testing::App::new(Counter)?;
assert!(app.has_text("0"));
app.press("+")?;
assert!(app.has_text("1"));
```

`funga_mycena::testing::App` runs the same component on a stepped Stroma runtime: press controls by id or unique
visible label, click/hover/scroll at points, resize the window, focus/type/paste into text fields, switch
light/dark `ColorScheme`, check copied text and window commands, and advance component timers with `app.advance`.

In tests and debug builds, Mycena prints a warning to standard error the first time a modifier
doesn't apply to an element kind. For example, to set the width of a text field, put it inside
`panel(text_input("city", "")).width(240)`. Use `view.validate()` to see every warning on a view.

## Two fields in one component

Use `ui.message_at` to give each field its own address for the same message type. The first argument
names the address within the component. The id passed to `text_input` names the field on screen.

Group the addresses in a struct. Pass that struct to `ui.view` and receive it as a read-only
`Config<Edits>`. Both fields can then update the same state through separate handlers.

```rust
use funga_mycena::{Component, TextEditCmd, Ui, View, column, text, text_input};
use funga_stroma::{Config, In, Key, Out, Setup, SetupError, State, To, Watch};

#[derive(Clone, Default, PartialEq, Eq, State)]
#[state(name = "address/Place@1", key = Key)]
struct Place {
    city: String,
    country: String,
}

struct Edits {
    city: To<TextEditCmd>,
    country: To<TextEditCmd>,
}

fn form(place: Watch<Place>, edits: Config<Edits>) -> Out<View> {
    Out(column([
        text_input("city", &place.city).placeholder("City").on_edit(edits.city),
        text_input("country", &place.country).placeholder("Country").on_edit(edits.country),
        text(format!("{}, {}", place.city, place.country)),
    ]))
}

struct Address;

impl Component for Address {
    type Face = ();

    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
        let place = ui.state::<Place>(s);
        let edits = Edits {
            city: ui.message_at("city", s),
            country: ui.message_at("country", s),
        };
        s.group(place)
            .on(edits.city, |m: In<TextEditCmd>, p: &mut Place| p.city = m.value.clone())
            .on(edits.country, |m: In<TextEditCmd>, p: &mut Place| p.country = m.value.clone());
        ui.view(form, (place.read_only(), edits), s);
        Ok(())
    }
}

fn main() -> Result<(), funga_mycena::testing::TestError> {
    let mut app = funga_mycena::testing::App::new(Address)?;
    app.focus("city")?;
    app.type_text("Kyoto")?;
    app.focus("country")?;
    app.type_text("Japan")?;
    assert!(app.has_text("Kyoto, Japan"));
    Ok(())
}
```

## Features and embedding

- **Core (default-free, `wasm32-unknown-unknown` ready)**: `View`, `ViewNode`, builders (`column`, `row`, `stack`,
  `text`, `rich_text`, `button`, `text_input`, `scroll`, `virtual_list`, `overlay`, `plugin_slot`, `image`, `icon`),
  built-in WCAG AA `Theme::dark()` / `Theme::light()`, `decode_view_bounded`, and pure two-pass `layout`.
- **`host`**: `Component`, `Ui`, `testing::App`, `MycenaHost`, `MycenaPlugin`, `MycenaFace`, `ActionRegistry`,
  `FragmentOutbox`, and host-side input, focus, selection, link confirmation, and transitions.
- **`fonts`**: `FontBundle` and `FontMeasurer` (`skrifa`) for glyph metrics, kerning, wrapping, emoji, and fallback
  font lists.
- **`painter`** (default; enables `host` and `fonts`): `CpuRasterizer` (`tiny-skia`), PNG export, dirty-region
  repaints, and `pictures` decoding (`funga-mycena-pictures`).
- **`window`** (enables `painter`): `funga_mycena::window("Title").run(Root)` with automatic system sans-serif,
  monospace, script-fallback, and colour-emoji font discovery (`.fonts(...)` overrides), system light/dark theme
  tracking on macOS and Windows (Linux defaults to dark unless `.theme(...)` is set), clean runtime shutdown via
  `end_watch`, and the lower-level `run_window_loop`, `InputInbox`, `FrameBridge`, and `SystemClipboard`.
- **`internals`**: exposes lower-level `verify`, `field`, `raster_effects`, and selection helpers for integration
  tests and parity harnesses.
- **`browser/`**: HTML5 `<canvas>` renderer (`mycena-canvas.js`), overlaid DOM input (`dom-input.js`), and host page
  (`index.html`).

A component names what its views may send to with `ui.message` and `ui.action`, and with `ui.on_drag`, `ui.on_link` and
`ui.on_paste_image` it says how such an event becomes a message of its own. All of it goes with the component.
`ActionRegistry` is for programs that give the host their views themselves, without components.

Everything under `window(...)` (`MycenaPlugin`, `MycenaHost`, `ActionRegistry`, `bind_fragment_view`,
`run_window_loop`) remains public for programs that embed Mycena inside a larger Stroma runtime.

## Window setup and closing work

Use `window("Title").run(root)` for a self-contained component. When the
application needs a module host, storage or child processes, use
`run_with`. The setup closure gets the live runtime before Mycena mounts
the root. Give the root the handles it needs and return a future that
owns what it will need on close.

```rust
use funga_mycena::{Component, Ui, WindowError, text, window};
use funga_stroma::{Setup, SetupError};
use funga_stroma_host::Host;

struct Editor;

impl Component for Editor {
    type Face = ();

    fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
        ui.static_view(text("Ready"));
        Ok(())
    }
}

fn main() -> Result<(), WindowError> {
    window("Editor").run_with(|rt| {
        let host = Host::attach(rt).map_err(|e| WindowError::Window(e.to_string()))?;
        Ok((Editor, async move {
            // Await StopAll or a storage flush here while the runtime is live.
            drop(host);
            Ok(())
        }))
    })
}
```

A clone of the supplied runtime does not keep it alive. The future runs
when the loop returns or the root fails to mount. If setup itself returns
an error, the application must first clean up any work it started.

`shutdown_timeout` covers the wait for closing work and worker shutdown
together (five seconds by default). Clipboard shutdown can add up to
half a second. Return promptly from each future poll. On timeout Mycena
stops waiting. Check the returned error before assuming a child stopped
or a write reached disk. An earlier setup or event-loop error takes
precedence and a secondary failure is logged.

For a complete Linux example see
[the window check](../../checks/window-app/src/app.rs). It stops a
supervised child, saves a committed revision and flushes the store.

## Window input in 0.2

`window(...).run(...)` sets up the inbox. Embedders using `run_window_loop` pass
`InputInbox::connect(face.raw_input, &s.native_tasks())` from plugin setup
(handle the returned `CallError`), or `InputInbox::on_runtime(face.raw_input, &rt)`
for a standalone runtime. Match `MycenaWindowEvent` with a fallback arm.

The old `InputWay` room check could race another sender. The inbox now waits
on the mailbox and for each handler's reply on a native task. For custom key
filtering, put a handler group in front of `raw_input`. Use `hand_on` with
`.declines_on(&target)` on that handler so it parks if another sender takes
the last place. Without this declaration a refusal returns `Full` and the
event fails. Alternatively, wait for downstream handling before replying.
This orders a clipboard read after a host copy shortcut. It cannot wait for later actions in
other components. Rebuild both ends for `mycena/InputEvent@2`. A window sends
`InputEventKind::PasteKey` with the original key, modifiers, repeat flag and
text. Captured shortcuts go to `TakeKeys` without updating the clipboard.
Other front ends can still send `Paste` directly. If the inbox refuses a copy
or cut, keyboard paste skips the old text until another copy or cut is
delivered successfully. Middle-click still reads the independent X11 primary
selection.

`InputInbox::push` returns false on refusal or closure. Check `is_closed()`
and `refused()` to distinguish them. The inbox and the separate queue holding
input behind a paste each allow 65,536 events, 64 MiB of estimated payload and
one picture. Input in flight counts against the limit. A receiver can have a
smaller message budget. Permanent delivery failures are logged.

If you use `InputQueue` directly, its `push` method now returns `bool`
instead of `()`. Handle `false` when an event exceeds the queue bounds.
Replace `give` with `drain_offer`. Return the original
event in `Err(event)` on refusal so it remains first.

The system clipboard keeps up to 32 waiting reads and one waiting copy for
each selection. If a newer copy replaces an unstarted copy, intervening reads
receive the earlier text. Each selection has a 64 MiB limit on a copy and
another 64 MiB for shared answer snapshots. An oversized copy is logged and
the previous request is retained. Oversized reads, full answer queues and
expired or failed window requests yield no paste. Only a missing system
clipboard falls back to the host's clipboard. Shutdown waits at most half
a second for the workers before abandoning remaining work.

## What it does not include

- **A ready way into the browser**: the core and the host compile for `wasm32`, and `browser/` has a renderer for a `<canvas>`. A
  program that wants to run there has to connect the two itself.
- **Windows tried out on every system**: real windows are opened in tests on Linux, with X11 and Wayland. On macOS and Windows the
  tests run without a window.
- **Application-specific surfaces**: terminal grids, code editors, diff views, and pan/zoom viewers live outside this
  crate.
- **Bundled fonts or missing system scripts**: `window` discovers installed system fonts and fallback chains at
  startup; scripts or emoji without an installed font on the machine cannot be drawn unless supplied via
  `.fonts(...)` (headless callers supply a `FontBundle` or use `FixedFallbackMeasurer`).
- **Linux system light/dark theme detection**: `winit 0.30` does not read desktop theme portals on Linux X11 or
  Wayland, so Linux windows default to `Theme::dark()` unless `.theme(...)` is given.
- **Untrusted module sandboxing**: `PluginSlot` views are bounded and checked before layout, while the Stroma module
  host still requires trusted modules for now (see the workspace README).
- **Dynamic child mounting per row and low-level `MycenaFace` channels in `Ui`**: child components are mounted in
  `Component::build` (render list rows as `View` items rather than one child component per row), and decoded picture
  commands, captured global key bindings (`TakeKeys`), and window-wide `TextStyles` overrides live on `MycenaFace`
  rather than `Ui`.
- **Right-to-left text in fields**: text inputs currently lay out, draw, and move the caret in logical left-to-right
  order; visual-order RTL and bidirectional editing are not supported yet.

Early development: much will still change. Changes that break your code come with a new minor version (0.2, 0.3).

Licensed under either of Apache-2.0 or MIT, at your option. Third-party notices are in [THIRD-PARTY.md](THIRD-PARTY.md).
