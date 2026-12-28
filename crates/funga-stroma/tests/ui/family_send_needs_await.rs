use funga_stroma::{In, Message, Reply, ToFamily};

#[derive(Clone, Copy, Message)]
#[message(name = "ui/ChildMsg@1", key = u64, reply = ())]
struct ChildMsg(u64);

#[derive(Clone, Copy, Message)]
#[message(name = "ui/Trigger@1", reply = ())]
struct Trigger(u64);

// A waiting send is a future. Immediate admission uses try_send.
fn bad_sync_to_family_send(m: In<Trigger>, children: ToFamily<ChildMsg>) -> Reply<()> {
    let _: Result<(), _> = children.send(m.0, ChildMsg(1));
    Reply(())
}

fn main() {
    let _ = bad_sync_to_family_send;
}
