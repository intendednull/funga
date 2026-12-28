use funga_stroma::{State, StateSlot};

#[derive(State, Default, Clone)]
struct Leaf(u32);

#[derive(Clone)]
struct WrapperHoldingSlot {
    slot: StateSlot<Leaf>,
}

// Even nested inside a helper struct with `manual_codec`, a handle cannot live in State.
#[derive(State, Clone)]
#[state(manual_codec)]
struct BadNestedState {
    hidden: WrapperHoldingSlot,
}

impl funga_stroma::Codec for BadNestedState {
    fn encode(&self, _out: &mut Vec<u8>) {}
    fn decode(_r: &mut funga_stroma::Reader<'_>) -> Result<Self, funga_stroma::DecodeError> {
        Err(funga_stroma::DecodeError("dummy".into()))
    }
}

fn main() {}
