//! Passing the same state slot twice to `s.group((a, a))` must fail guest setup with a clear message.
use funga_stroma::{In, Message, Reply, Setup, SetupError, State};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Alpha@1", key = ())]
pub struct Alpha(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Bump@1", key = (), reply = u64)]
pub struct Bump(pub u64);

fn bump(m: In<Bump>, a: &mut Alpha, b: &mut Alpha) -> Reply<u64> {
    a.0 = a.0.saturating_add(m.0);
    b.0 = b.0.saturating_add(1);
    Reply(a.0)
}

#[funga_stroma::module(
    name = "group-pair-dup",
    memory_soft = 16_777_216,
    memory_strict = false,
    export_open = [Alpha, Bump]
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let a = s.state_with((), Alpha(0));
    let m = s.message::<Bump>(());
    s.group((a, a)).on(m, bump);
    Ok(())
}
