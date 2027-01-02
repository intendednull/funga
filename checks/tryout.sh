#!/usr/bin/env bash
# An empty project that uses every published crate as a stranger would, with the examples of the readmes
# and the guide word for word.
# Usage: checks/tryout.sh <version> [folder with unpacked packages]
# Without the folder, every funga-* crate is fetched from crates.io.
set -euo pipefail

repo="$(cd "$(dirname "$0")/.." && pwd)"
source "$repo/checks/crates.sh"

v="${1:?usage: checks/tryout.sh <version> [unpacked-packages-dir]}"
from="${2:-}"
if [ -n "$from" ]; then from="$(realpath "$from")"; fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/src/bin"

readme_example() {
    awk '/^```rust/{on=1;next} /^```/{if(on)exit} on' "$repo/crates/$1/README.md"
}

readme_example funga-stroma > "$work/src/bin/first.rs"
readme_example funga-trametes > "$work/src/bin/storage.rs"
readme_example funga-mycena > "$work/src/bin/window.rs" # only built: there may be no screen
sed '1,2d' "$repo/modules/counter/src/lib.rs" > "$work/src/lib.rs"
{
    awk '/guide:host:end/{on=0} on{sub(/^ *\/\/! ?/,"");print} /guide:host:start/{on=1}' \
        "$repo/crates/funga-stroma/src/guide.rs"
    echo 'fn main() -> Result<(), Box<dyn std::error::Error>> { assert_eq!(run_counter(Path::new(&std::env::args().nth(1).unwrap()))?, 15); Ok(()) }'
} | sed 's/example_counter::/tryout::/' > "$work/src/bin/module.rs"

cat > "$work/src/bin/rest.rs" <<'R'
//! A child process that says something, and a WebSocket server and client that talk to each other.
use funga_armillaria::{Frame, Inbound, Listen, Outbound, Transport, TransportConfig, TransportFace, Who};
use funga_stroma::{CallError, Config, In, Key, Plugin, Runtime, Setup, SetupError, ToFamily};
use funga_xylaria::{ProcessEvent, Processes, ProcessesFace, Spawn, Spec};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Log = Arc<Mutex<Vec<ProcessEvent>>>;
struct Owner(Log);
impl Plugin for Owner {
    type Face = ProcessesFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<ProcessesFace, SetupError> {
        let deliver = s.private_message::<ProcessEvent>(());
        let face = s.add(Processes { deliver, companion: None, inherits: |key| key == "PATH" }, "processes")?;
        s.actor(keep, (deliver, self.0));
        Ok(face)
    }
}
fn keep(m: In<ProcessEvent>, log: Config<Log>) {
    log.lock().unwrap().push(m.into_inner());
}

struct Echo;
impl Plugin for Echo {
    type Face = TransportFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<TransportFace, SetupError> {
        let scope = key.child("inbound");
        let deliver = s.to_family_in::<Inbound>(scope.clone());
        let config = TransportConfig::new(Listen::Tcp("127.0.0.1:0".parse().unwrap()), Who::Everybody);
        let transport = s.add(Transport { config, deliver }, "ws")?;
        let send = transport.send;
        s.for_each_serving(transport.connections, &[&deliver], move |conn, _, sub| {
            let frames = sub.message_in::<Inbound>(scope.clone(), conn);
            sub.actor(echo, (frames, send));
            Ok(())
        });
        Ok(transport)
    }
}
async fn echo(m: In<Inbound>, send: ToFamily<Outbound>) -> Result<(), CallError> {
    let m = m.into_inner();
    send.try_send(m.conn, Outbound::Frame(m.frame))
}

fn main() {
    let rt = Runtime::builder().build();
    let log = Log::default();
    let (_owner, processes) = rt.add(Owner(log.clone()), "owner").unwrap();
    let spec = Spec { argv: vec!["echo".into(), "hello from a child".into()], ..Spec::default() };
    rt.block_on(processes.spawn.ask(Spawn { name: "child".into(), spec })).unwrap().unwrap().unwrap();
    let (_echo, server) = rt.add(Echo, "echo").unwrap();
    let mut listening = String::new();
    for _ in 0..500 {
        std::thread::sleep(Duration::from_millis(10));
        listening = server.facts.get().unwrap().unwrap_or_default().listening;
        if !listening.is_empty() && format!("{:?}", log.lock().unwrap()).contains("Exit") {
            break;
        }
    }
    println!("{:?}", log.lock().unwrap());
    assert!(format!("{:?}", log.lock().unwrap()).contains("hello from a child"));
    use std::io::{Read, Write};
    let mut c = std::net::TcpStream::connect(&listening).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write!(
        c,
        "GET / HTTP/1.1\r\nHost: {listening}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\n\r\n"
    )
    .unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut b = [0];
        c.read_exact(&mut b).unwrap();
        head.push(b[0]);
    }
    c.write_all(&[0x81, 0x82, 0, 0, 0, 0, b'h', b'i']).unwrap();
    let mut answer = [0; 4];
    c.read_exact(&mut answer).unwrap();
    assert_eq!(answer, [0x81, 2, b'h', b'i']);
    println!("echo from {listening}");
    let _ = Frame::Text("hi".into());
}
R

cat > "$work/Cargo.toml" <<T
[package]
name = "tryout"
version = "0.0.0"
edition = "2024"

[lib]
crate-type = ["cdylib", "rlib"]

[dependencies]
funga-stroma = "=$v"

[target.'cfg(not(target_arch = "wasm32"))'.dependencies]
funga-stroma-host = "=$v"
funga-trametes = "=$v"
funga-armillaria = "=$v"
funga-xylaria = "=$v"
funga-mycena = { version = "=$v", features = ["window"] }

[workspace]
T

if [ -n "$from" ]; then
    {
        echo ""
        echo "[patch.crates-io]"
        for c in "${crates[@]}"; do
            echo "$c = { path = \"$from/$c-$v\" }"
        done
    } >> "$work/Cargo.toml"
fi

cp "$repo/rust-toolchain.toml" "$work/"
cd "$work"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$work/target}"
mkdir -p "$CARGO_TARGET_DIR"
CARGO_TARGET_DIR="$(realpath "$CARGO_TARGET_DIR")"
export CARGO_PROFILE_DEV_DEBUG=0

for attempt in 1 2 3 4; do
    if cargo generate-lockfile; then
        break
    fi
    if [ "$attempt" -eq 4 ]; then
        echo "error: cargo generate-lockfile failed after 4 attempts" >&2
        exit 1
    fi
    sleep 10
done

# Reject ambiguous resolution and registry fallback when exercising local packages.
python3 - "$v" "$from" "${crates[@]}" <<'PYTHON'
from pathlib import Path
import sys, tomllib

version, folder, *names = sys.argv[1:]
lock = tomllib.loads(Path("Cargo.lock").read_text())
for name in names:
    matches = [p for p in lock["package"] if p["name"] == name]
    source = None if folder else "registry+https://github.com/rust-lang/crates.io-index"
    if len(matches) != 1 or matches[0]["version"] != version or matches[0].get("source") != source:
        sys.exit(f"unexpected version or source for {name}")
PYTHON

cargo build --locked --lib --release --target wasm32-unknown-unknown
cargo build --locked --bins
for b in first storage rest; do
    timeout 30 "$CARGO_TARGET_DIR/debug/$b"
    echo "== $b ok"
done
timeout 60 "$CARGO_TARGET_DIR/debug/module" "$CARGO_TARGET_DIR/wasm32-unknown-unknown/release/tryout.wasm"
echo "== module ok"
echo "TRYOUT OK"
