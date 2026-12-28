//! A WASM module handler cannot decline yet, so `declines_on` in a module must fail setup with the
//! limit named rather than being ignored.
use funga_stroma::{HandlerErr, In, Message, Setup, SetupError, State, To};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Count@1", key = ())]
pub struct Count(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/Item@1", key = (), reply = ())]
pub struct Item(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/Relayed@1", key = (), reply = ())]
pub struct Relayed(pub u64);

fn on_item(m: In<Item>, st: &mut Count, out: To<Relayed>) -> Result<(), HandlerErr> {
    out.send_or_decline(Relayed(m.into_inner().0))?;
    st.0 += 1;
    Ok(())
}

#[funga_stroma::module(
    name = "decline-test",
    memory_soft = 16_777_216,
    memory_strict = false,
    exports = [Count, Item],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let st = s.state::<Count>(());
    let item = s.message::<Item>(());
    let out = s.private_message::<Relayed>(());
    s.group(st).on_with(item, on_item, out).declines_on(&out);
    Ok(())
}
