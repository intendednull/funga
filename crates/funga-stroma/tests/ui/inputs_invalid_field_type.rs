use funga_stroma::{In, Inputs, Message, State, Watch};

#[derive(State, Default, Clone)]
struct Count(i32);

#[derive(Message, Clone)]
struct Ping;

// Must fail to compile: `In<M>` is not a valid field of an `#[derive(Inputs)]` bundle.
#[derive(Inputs)]
struct BadBundle {
    count: Watch<Count>,
    ping: In<Ping>,
}

fn main() {}
