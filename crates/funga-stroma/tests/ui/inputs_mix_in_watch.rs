use funga_stroma::{Dep, In, Inputs, Key, Message, Plugin, Setup, State, Watch};

#[derive(State, Default, Clone)]
struct Count(i32);

#[derive(State, Default, Clone)]
struct Scale(i32);

#[derive(Message, Clone)]
struct Ping;

#[derive(Inputs)]
struct WatchingBundle {
    count: Watch<Count>,
    scale: Dep<Scale>,
}

fn bad_handler(_m: In<Ping>, _b: WatchingBundle) {}

struct Bad;
impl Plugin for Bad {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), funga_stroma::SetupError> {
        let count = s.state::<Count>(&key);
        let scale = s.state::<Scale>(&key);
        let ping = s.message::<Ping>(&key);
        // Must fail to compile: cannot mix `In<Ping>` with a bundle that contains `Watch<Count>`.
        s.actor(
            bad_handler,
            (
                ping,
                WatchingBundleWiring {
                    count: count.read_only(),
                    scale: scale.read_only(),
                },
            ),
        );
        Ok(())
    }
}

fn main() {}
