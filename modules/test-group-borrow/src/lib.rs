//! Group handlers that borrow the group's state as `&S` (sync and async) alongside one that takes
//! `&mut S` without changing it.
use funga_stroma::{In, Message, Reply, Setup, State};

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Look@1", key = (), reply = u64)]
pub struct Look;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/LookLong@1", key = (), reply = u64)]
pub struct LookLong;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Leave@1", key = (), reply = u64)]
pub struct Leave;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Add@1", key = (), reply = u64)]
pub struct Add(pub u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Sum@1", key = ())]
pub struct Sum(pub u64);

fn look(_: In<Look>, st: &Sum) -> Reply<u64> {
    Reply(st.0)
}

async fn look_long(_: In<LookLong>, st: &Sum) -> Reply<u64> {
    let before = st.0;
    let _ = funga_stroma::sleep(core::time::Duration::from_millis(5)).await;
    Reply(if st.0 == before { before } else { u64::MAX })
}

fn leave(_: In<Leave>, st: &mut Sum) -> Reply<u64> {
    Reply(st.0)
}

fn add(m: In<Add>, st: &mut Sum) -> Reply<u64> {
    st.0 += m.0;
    Reply(st.0)
}

#[funga_stroma::module(name = "group-borrow", memory_soft = 16_777_216, memory_strict = false, export_open = [Look, LookLong, Leave, Add, Sum])]
fn entry(s: &mut Setup) {
    let sum = s.state_with((), Sum::default());
    let (a, b, c, d) = (
        s.message::<Look>(()),
        s.message::<LookLong>(()),
        s.message::<Leave>(()),
        s.message::<Add>(()),
    );
    s.group(sum).on(a, look).on(b, look_long).on(c, leave).on(d, add);
}
