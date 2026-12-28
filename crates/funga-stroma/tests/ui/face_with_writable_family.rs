use funga_stroma::{Face, FamilySlot, State};

#[derive(State, Default, Clone)]
struct Card(String);

// A `Face` may carry a family read-only (`FamilyRead<S>`), never writable `FamilySlot<S>`.
#[derive(Clone, Face)]
struct BadWritableFamilyFace {
    cards: FamilySlot<Card>,
}

fn main() {}
