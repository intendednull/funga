use funga_stroma::{In, Key, Message, Plugin, Reply, Setup, SetupError};

#[derive(Clone, Message)]
#[message(name = "ui/Op@1", key = (), reply = Result<u32, String>)]
struct Op(u32);

fn bad_handler(m: In<Op>) -> Result<Reply<u32>, String> {
    if m.0 == 0 {
        Err("zero not allowed".into())
    } else {
        Ok(Reply(m.0))
    }
}

struct BadPlugin;
impl Plugin for BadPlugin {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let op = s.message::<Op>(());
        s.actor(bad_handler, op);
        Ok(())
    }
}

fn main() {}
