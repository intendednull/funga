use funga_stroma::{In, Key, Message, Plugin, Setup, State, Watch};

#[derive(State, Default, Clone)]
struct Count(i32);

#[derive(Message, Clone)]
struct Inc;

async fn bad_async_handler(_m: In<Inc>, _w: Watch<Count>) {}

struct Bad;
impl Plugin for Bad {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), funga_stroma::SetupError> {
        let c = s.state::<Count>(&key);
        let inc = s.message::<Inc>(&key);
        // Async handler mixing In<Inc> and Watch<Count> must give a compile error.
        s.actor(bad_async_handler, (inc, c));
        Ok(())
    }
}

fn main() {}
