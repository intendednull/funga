use funga_stroma::{Emit, Event, State, StateSlot};

#[derive(State, Default, Clone)]
struct Inner(i32);

#[derive(Event, Clone)]
struct Changed(u32);

// Handles inside a tuple and `Option` without `manual_codec` must fail with `StateData` alone
// (no `Codec` noise).
#[derive(State, Clone)]
struct BadTupleOptionHandleState {
    pair: (u32, StateSlot<Inner>),
    maybe: Option<Emit<Changed>>,
}

fn main() {}
