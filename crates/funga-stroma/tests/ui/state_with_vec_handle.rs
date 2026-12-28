use funga_stroma::{Read, State};

#[derive(State, Default, Clone)]
struct Inner(i32);

// A handle inside `Vec` without `manual_codec` must fail with `StateData` alone (no `Codec` noise).
#[derive(State, Clone)]
struct BadVecHandleState {
    readers: Vec<Read<Inner>>,
}

fn main() {}
