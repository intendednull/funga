use funga_stroma::{In, Key, Message, Plugin, Setup, State, Watch};

#[derive(State, Default, Clone)]
struct Count(i32);
#[derive(Message, Clone)]
struct Inc;

fn bad_handler(_w: Watch<Count>, _m: In<Inc>) {}

struct Bad;
impl Plugin for Bad {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), funga_stroma::SetupError> {
        let c = s.state::<Count>(&key);
        let inc = s.message::<Inc>(&key);
        s.actor(bad_handler, (c, inc));
        Ok(())
    }
}

fn main() {}
