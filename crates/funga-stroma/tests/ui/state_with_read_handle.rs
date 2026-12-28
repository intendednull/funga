use funga_stroma::{Read, State};

#[derive(State, Default, Clone)]
struct Inner(i32);

// A state holds data, never a handle (`Read<S>`).
#[derive(State, Clone)]
#[state(manual_codec)]
struct BadStateWithRead {
    reader: Read<Inner>,
}

impl funga_stroma::Codec for BadStateWithRead {
    fn encode(&self, _out: &mut Vec<u8>) {}
    fn decode(_r: &mut funga_stroma::Reader<'_>) -> Result<Self, funga_stroma::DecodeError> {
        Err(funga_stroma::DecodeError("dummy".into()))
    }
}

fn main() {}
