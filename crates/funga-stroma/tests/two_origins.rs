//! Two states of one module change at the same moment on two workers; whoever watches both sees
//! both in the end.
//!
//! Without synchronization, each commit would run the watcher with its own new value and the
//! other's old value, leaving the watcher stale with no further run scheduled.
use funga_stroma::{
    Config, Face, In, Key, Message, Out, Plugin, Read, Reply, Runtime, Setup, SetupError, State, To, Watch,
};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "two_origins/Origin@1", key = u64)]
struct Origin(u64);
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "two_origins/Both@1", key = ())]
struct Both(u64, u64);
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "two_origins/SetA@1", key = (), reply = ())]
struct SetA(u64);
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "two_origins/SetB@1", key = (), reply = ())]
struct SetB(u64);

type Seen = Arc<Mutex<(u64, u64)>>;

fn on_set_a(m: In<SetA>, origin: &mut Origin) -> Reply<()> {
    origin.0 = m.into_inner().0;
    Reply(())
}

fn on_set_b(m: In<SetB>, origin: &mut Origin) -> Reply<()> {
    origin.0 = m.into_inner().0;
    Reply(())
}

fn on_both(a: Watch<Origin>, b: Watch<Origin>, seen: Config<Seen>) {
    *seen.lock() = (a.0, b.0);
}

/// The same with a value of its own, which must not stay behind either.
fn both(a: Watch<Origin>, b: Watch<Origin>) -> Out<Both> {
    Out(Both(a.0, b.0))
}

struct Two(Seen);
#[derive(Clone, Copy, Face)]
struct TwoFace {
    set_a: To<SetA>,
    set_b: To<SetB>,
    both: Read<Both>,
}

impl Plugin for Two {
    type Face = TwoFace;
    fn build(self, _: Key, s: &mut Setup) -> Result<TwoFace, SetupError> {
        let (a, b) = (s.state_with(0u64, Origin(0)), s.state_with(1u64, Origin(0)));
        let (set_a, set_b) = (s.message::<SetA>(()), s.message::<SetB>(()));
        s.group(a).on(set_a, on_set_a);
        s.group(b).on(set_b, on_set_b);
        let derived = s.state::<Both>(());
        s.actor(on_both, (a.read_only(), b.read_only(), self.0));
        s.actor_to(both, (a.read_only(), b.read_only()), derived);
        Ok(TwoFace {
            set_a,
            set_b,
            both: derived.read_only(),
        })
    }
}

#[test]
fn who_watches_two_states_sees_both_when_they_change_at_once() {
    let rt = Runtime::builder().native_workers(4).build();
    let seen = Seen::default();
    let (_, face) = rt.add(Two(seen.clone()), "two").unwrap();
    for n in 1..=30_000u64 {
        face.set_a.try_send(SetA(n)).unwrap();
        face.set_b.try_send(SetB(n)).unwrap();
        let start = Instant::now();
        while *seen.lock() != (n, n) || face.both.get().unwrap() != Some(Both(n, n)) {
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "round {n}: it saw {:?}, and made {:?}",
                *seen.lock(),
                face.both.get()
            );
            std::thread::yield_now();
        }
    }
}
