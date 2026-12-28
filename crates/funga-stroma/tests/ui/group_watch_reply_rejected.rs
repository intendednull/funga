use funga_stroma::{Key, Plugin, Reply, Setup, SetupError, State, Watch};

#[derive(Clone, Default, State)]
#[state(name = "ui/Src@1", key = ())]
struct Src(u32);

#[derive(Clone, Default, State)]
#[state(name = "ui/Dst@1", key = ())]
struct Dst(u32);

fn bad_watch_reply(w: Watch<Src>, st: &mut Dst) -> Reply<u32> {
    st.0 = w.0;
    Reply(st.0)
}

struct BadWatchGroupPlugin;
impl Plugin for BadWatchGroupPlugin {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let src = s.state::<Src>(());
        let dst = s.state::<Dst>(());
        // Must fail to compile: a group `Watch<S>` handler has no reply channel and cannot return `Reply<R>`.
        s.group(dst).on(src.read_only(), bad_watch_reply);
        Ok(())
    }
}

fn main() {}
