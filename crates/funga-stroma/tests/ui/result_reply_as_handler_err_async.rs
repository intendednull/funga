use funga_stroma::{CallError, In, Key, Message, Plugin, Reply, Setup, SetupError};

#[derive(Clone, Message)]
#[message(name = "ui/AsyncOp@1", key = (), reply = Result<u32, String>)]
struct AsyncOp(u32);

async fn bad_async_handler(m: In<AsyncOp>) -> Result<Reply<u32>, CallError> {
    Ok(Reply(m.0))
}

struct BadAsyncPlugin;
impl Plugin for BadAsyncPlugin {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let op = s.message::<AsyncOp>(());
        s.actor(bad_async_handler, op);
        Ok(())
    }
}

fn main() {}
