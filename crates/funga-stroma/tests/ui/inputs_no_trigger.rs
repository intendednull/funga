use funga_stroma::{Dep, Inputs, Key, Plugin, Setup, State};

#[derive(State, Default, Clone)]
struct Count(i32);

#[derive(State, Default, Clone)]
struct Scale(i32);

#[derive(Inputs)]
struct PassiveBundle {
    count: Dep<Count>,
    scale: Dep<Scale>,
}

fn bad_handler(_b: PassiveBundle) {}

struct Bad;
impl Plugin for Bad {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), funga_stroma::SetupError> {
        let count = s.state::<Count>(&key);
        let scale = s.state::<Scale>(&key);
        // Must fail to compile: bundle contains only `Dep`s and no `Watch`, so handler has no trigger.
        s.actor(
            bad_handler,
            PassiveBundleWiring {
                count: count.read_only(),
                scale: scale.read_only(),
            },
        );
        Ok(())
    }
}

fn main() {}
