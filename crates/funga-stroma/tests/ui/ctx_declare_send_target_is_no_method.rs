use funga_stroma::{Ctx, In, Message, Reply, To};

#[derive(Clone, Copy, Message)]
#[message(name = "ui/DynTarget@1", reply = ())]
struct DynTarget;

// `declare_send_target` exists only on `Setup` at setup, never on `Ctx`.
fn bad_ctx_declare(_: In<DynTarget>, ctx: Ctx, to: To<DynTarget>) -> Reply<()> {
    ctx.declare_send_target(&to);
    Reply(())
}

fn main() {
    let _ = bad_ctx_declare;
}
