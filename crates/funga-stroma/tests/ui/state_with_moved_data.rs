use funga_stroma::{Codec, DecodeError, Message, MovedData, Reader, State};
use std::sync::{Arc, Mutex};

// Good as long as it is moved: its copies share a cell, which its codec cannot write.
#[derive(Clone, Default)]
struct Debt(Arc<Mutex<bool>>);
impl Codec for Debt {
    fn encode(&self, _out: &mut Vec<u8>) {}
    fn decode(_r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Debt::default())
    }
}
impl MovedData for Debt {}

// In a message that says so it is right.
#[derive(Message, Clone)]
struct Ask {
    what: String,
    #[moved]
    debt: Debt,
}

#[derive(State, Clone)]
struct Book {
    debt: Debt,
}

// Nor by way of the message.
#[derive(State, Clone)]
struct Kept {
    ask: Ask,
}

fn main() {}
