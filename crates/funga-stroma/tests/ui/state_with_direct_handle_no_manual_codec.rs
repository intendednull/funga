use funga_stroma::{Message, State, To};

#[derive(Message, Clone)]
struct Ping;

// Plain `#[derive(State)]` (no `manual_codec`) holding a handle directly must emit only the
// `StateData` error (no `Codec` noise).
#[derive(State, Clone)]
struct BadDirectHandleState {
    target: To<Ping>,
}

fn main() {}
