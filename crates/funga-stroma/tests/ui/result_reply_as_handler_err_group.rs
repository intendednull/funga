use funga_stroma::{In, Key, Message, Plugin, Reply, Setup, SetupError, State};

#[derive(Clone, Default, State)]
#[state(name = "ui/St@1", key = ())]
struct St(u32);

#[derive(Clone, Message)]
#[message(name = "ui/GroupOp@1", key = (), reply = Result<u32, String>)]
struct GroupOp(u32);

fn bad_group_handler(m: In<GroupOp>, st: &mut St) -> Result<Reply<u32>, String> {
    if m.0 == 0 {
        Err("zero not allowed".into())
    } else {
        st.0 += m.0;
        Ok(Reply(st.0))
    }
}

struct BadGroupPlugin;
impl Plugin for BadGroupPlugin {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let st = s.state::<St>(());
        let op = s.message::<GroupOp>(());
        s.group(st).on(op, bad_group_handler);
        Ok(())
    }
}

fn main() {}
