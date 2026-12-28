use funga_stroma::{Codec, DecodeError, Key, Message, Reader, State, To};

#[derive(Message, Clone)]
struct Kick;

// `#[derive(Key)]` with `#[key(manual_codec)]` must check per-field `StateData` bounds so a
// key wrapper holding `To<Kick>` cannot smuggle a handle into a `#[derive(State)]` struct.
#[derive(Key, Clone)]
#[key(manual_codec)]
struct SmuggleKey(To<Kick>);

impl std::fmt::Debug for SmuggleKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SmuggleKey")
    }
}
impl PartialEq for SmuggleKey {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}
impl Eq for SmuggleKey {}
impl std::hash::Hash for SmuggleKey {
    fn hash<H: std::hash::Hasher>(&self, _state: &mut H) {}
}

impl Codec for SmuggleKey {
    fn encode(&self, _out: &mut Vec<u8>) {}
    fn decode(_r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Err(DecodeError("dummy".into()))
    }
}

#[derive(State, Clone)]
struct BadKeyState {
    k: SmuggleKey,
}

fn main() {}
