use funga_stroma::{Message, State, To};
use std::collections::BTreeMap;

#[derive(Message, Clone)]
struct Ping;

// A handle inside `BTreeMap` without `manual_codec` must fail with `StateData` alone (no `Codec` noise).
#[derive(State, Clone)]
struct BadMapHandleState {
    targets: BTreeMap<String, To<Ping>>,
}

fn main() {}
