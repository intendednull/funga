use funga_stroma::{Codec, DecodeError, Message, Reader, State, To};

#[derive(Message, Clone)]
struct Kick;

// Manual Codec wrapper holding a handle `To<Kick>` (does not implement `StateData`).
#[derive(Clone)]
struct WTo(To<Kick>);

impl Codec for WTo {
    fn encode(&self, _out: &mut Vec<u8>) {}
    fn decode(_r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Err(DecodeError("dummy".into()))
    }
}

// `#[derive(Message)]` must check per-field `StateData` bounds before conferring `StateData`,
// so a `Message`-derived carrier cannot smuggle a handle into a `#[derive(State)]` struct.
#[derive(Message, Clone)]
struct Carrier {
    w: WTo,
}

#[derive(State, Clone)]
struct BadState {
    c: Carrier,
}

fn main() {}
