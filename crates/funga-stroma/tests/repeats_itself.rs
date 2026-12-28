//! The stepped runtime takes the same steps for the same seed, also when plugins come and go.

#![allow(clippy::unwrap_used)]

use funga_stroma::{
    Dep, In, Key, Message, Out, Plugin, PluginHandle, Read, Runtime, Setup, SetupError, State, To, Watch,
};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, PartialEq, Message)]
#[message(name = "repeats/Put@1", reply = (), key = Key)]
struct Put(u32);

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "repeats/Source@1", key = Key)]
struct Source(u32);

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "repeats/Sum@1", key = Key)]
struct Sum(u32);

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "repeats/Twice@1", key = Key)]
struct Twice(u32);

type Ran = Arc<Mutex<Vec<String>>>;

struct Provider;
impl Plugin for Provider {
    type Face = (To<Put>, Read<Source>);
    fn build(self, key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let (state, put) = (s.state::<Source>(&key), s.message::<Put>(&key));
        s.group(state).on(put, |m: In<Put>, state: &mut Source| state.0 = m.0);
        Ok((put, state.read_only()))
    }
}

/// Two handlers, one behind the other, over a state from outside and one of its own.
struct Reader(Read<Source>, Ran, usize);
impl Plugin for Reader {
    type Face = To<Put>;
    fn build(self, key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let Self(outside, ran, n) = self;
        let (own, put) = (s.state::<Source>(&key), s.message::<Put>(&key));
        let (sum, twice) = (s.state::<Sum>(&key), s.state::<Twice>(&key));
        let log = Arc::clone(&ran);
        s.actor_to(
            move |sum: Watch<Sum>, own: Dep<Source>| {
                log.lock().unwrap().push(format!("{n}: twice {}", sum.0));
                Out(Twice(2 * sum.0 + own.0))
            },
            (sum.read_only(), own.read_only()),
            twice,
        );
        s.actor_to(
            move |outside: Watch<Source>, own: Watch<Source>| {
                ran.lock().unwrap().push(format!("{n}: {} + {}", outside.0, own.0));
                Out(Sum(outside.0 + own.0))
            },
            (outside, own.read_only()),
            sum,
        );
        s.group(own).on(put, |m: In<Put>, own: &mut Source| own.0 = m.0);
        Ok(put)
    }
}

struct Readers(Vec<Read<Source>>, Ran, Arc<Mutex<Vec<PluginHandle>>>);
impl Plugin for Readers {
    type Face = Vec<To<Put>>;
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let mut puts = Vec::new();
        for n in 0..8 {
            let reader = Reader(self.0[n % self.0.len()], Arc::clone(&self.1), n);
            let (handle, put) = s.mount(reader, Key::from(format!("reader{n}")))?;
            self.2.lock().unwrap().push(handle);
            puts.push(put);
        }
        Ok(puts)
    }
}

fn run(seed: u64) -> (Vec<usize>, Vec<String>) {
    let rt = Runtime::stepped(seed);
    rt.enable_trace(true);
    let (ran, held) = (Ran::default(), Arc::default());
    let mut providers = Vec::new();
    let (mut sources, mut puts) = (Vec::new(), Vec::new());
    for n in 0..2 {
        let (handle, (put, source)) = rt.add(Provider, format!("provider{n}")).unwrap();
        providers.push(handle);
        puts.push(put);
        sources.push(source);
    }
    let readers = Readers(sources, Arc::clone(&ran), Arc::clone(&held));
    let (all, more) = rt.add(readers, "readers").unwrap();
    puts.extend(more);
    for round in 0..6_u32 {
        for (n, put) in (0_u32..).zip(&puts) {
            let _ = put.try_send(Put(round * n));
        }
        // In the middle of what the messages bring about.
        let _ = rt.run_until_settled(u64::from(round) * 7);
        let mut held = held.lock().unwrap();
        let of_them = (seed as usize + 3 * round as usize) % held.len();
        held.remove(of_them).remove();
        if round == 3 {
            providers.remove(0).remove();
        }
        if round == 4 {
            let (handle, (put, _)) = rt.add(Provider, "provider0").unwrap();
            providers.push(handle);
            puts.push(put);
        }
    }
    all.remove();
    let _ = rt.run_until_settled(1_000_000);
    let ran = ran.lock().unwrap().clone();
    (rt.trace(), ran)
}

#[test]
fn the_same_seed_takes_the_same_steps_when_plugins_come_and_go() {
    for seed in 1..=20 {
        let (first, second) = (run(seed), run(seed));
        let (steps, runs) = (first.0.len(), first.1.len());
        assert!(
            steps > 50 && runs > 20,
            "seed {seed}: only {steps} steps, {runs} runs of handlers"
        );
        assert!(first == second, "seed {seed} did not repeat itself");
    }
}
