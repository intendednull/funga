use funga_stroma::{In, State};

#[derive(State, Default, Clone)]
struct Count(i32);

fn bad_handler(_c: In<Count>) {}

fn main() {}
