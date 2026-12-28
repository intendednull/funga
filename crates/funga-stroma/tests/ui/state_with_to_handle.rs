use funga_stroma::{Message, State, To};

#[derive(Message, Clone)]
struct Ping;

// A state holds data, never a handle (`To<M>`).
#[derive(State, Clone)]
#[state(manual_codec)]
struct BadStateWithTo {
    target: To<Ping>,
}

impl funga_stroma::Codec for BadStateWithTo {
    fn encode(&self, _out: &mut Vec<u8>) {}
    fn decode(_r: &mut funga_stroma::Reader<'_>) -> Result<Self, funga_stroma::DecodeError> {
        Err(funga_stroma::DecodeError("dummy".into()))
    }
}

fn main() {}
