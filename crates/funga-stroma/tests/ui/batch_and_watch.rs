use funga_stroma::{Batch, Key, Message, Plugin, Setup, State, Watch};

#[derive(State, Default, Clone)]
struct Count(i32);
#[derive(Message, Clone)]
struct Inc;

fn bad_handler(_ms: Batch<Inc>, _w: Watch<Count>) {}

struct Bad;
impl Plugin for Bad {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), funga_stroma::SetupError> {
        let c = s.state::<Count>(&key);
        let inc = s.message::<Inc>(&key);
        s.actor(bad_handler, (inc, c));
        Ok(())
    }
}

fn main() {}
