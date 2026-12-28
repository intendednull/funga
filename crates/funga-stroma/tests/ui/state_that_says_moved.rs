use funga_stroma::State;

#[derive(State, Clone)]
struct Book {
    pages: u64,
    #[moved]
    debt: u64,
}

fn main() {}
