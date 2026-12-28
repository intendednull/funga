use funga_stroma::{Dep, Key, Plugin, Setup, State};

#[derive(State, Default, Clone)]
struct Count(i32);

fn bad_handler(_d: Dep<Count>) {}

struct Bad;
impl Plugin for Bad {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), funga_stroma::SetupError> {
        let c = s.state::<Count>(&key);
        s.actor(bad_handler, (c,));
        Ok(())
    }
}

fn main() {}
