//! Compare the same workload on a fresh runtime for each sample. Setup and teardown are untimed.
use funga_stroma::{CallError, Config, In, Key, Message, Plugin, Queue, Reply, Runtime, Setup, SetupError, To};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

const MEMBERS: usize = 200;
const ROUNDS: usize = 60;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Message)]
#[message(name="cost/Item@1", key=u64, reply=())]
struct Item(u64);
#[derive(Clone, Copy, Debug, PartialEq, Eq, Message)]
#[message(name="cost/Scatter@1", key=(), reply=u64)]
struct Scatter(u64);

type Targets = Vec<To<Item>>;
type Counter = Arc<AtomicUsize>;
struct Members {
    slow: usize,
    taken: Counter,
    targets: Arc<Mutex<Targets>>,
}
fn take(_: In<Item>, counter: Config<Counter>) {
    counter.fetch_add(1, Ordering::Relaxed);
}

fn offer(to: To<Item>, n: u64) -> Result<(), CallError> {
    to.try_send(Item(n))
}
fn scatter(m: In<Scatter>, targets: Config<Targets>) -> Reply<u64> {
    let mut full = 0;
    for &to in targets.iter() {
        match offer(to, m.0) {
            Ok(()) => (),
            Err(CallError::Full) => full += 1,
            Err(e) => panic!("{e}"),
        }
    }
    Reply(full)
}

impl Plugin for Members {
    type Face = To<Scatter>;
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let mut targets = self.targets.lock().unwrap();
        for key in 0..MEMBERS as u64 {
            let to = s.message_with::<Item>(key, Queue { places: 64, bytes: 512 });
            targets.push(to);
            if key >= self.slow as u64 {
                s.actor(take, (to, self.taken.clone()));
            }
        }
        let input = s.message::<Scatter>(());
        s.actor(scatter, (input, targets.clone()));
        Ok(input)
    }
}

fn sample(slow: usize, readers: bool) -> u128 {
    let rt = Runtime::builder().native_workers(3).module_workers(1).build();
    let taken = Counter::default();
    let targets = Arc::default();
    let (_, input) = rt
        .add(
            Members {
                slow: if readers { slow } else { MEMBERS },
                taken: taken.clone(),
                targets: Arc::clone(&targets),
            },
            "members",
        )
        .unwrap();
    let targets = targets.lock().unwrap().clone();
    if slow == MEMBERS {
        // Measure admission alone, with no consumer racing us.
        let start = Instant::now();
        for n in 0..ROUNDS {
            for &to in &targets {
                offer(to, n as u64).unwrap();
            }
        }
        return start.elapsed().as_nanos() / (ROUNDS * MEMBERS) as u128;
    }
    if slow == 1 {
        for n in 0..64 {
            offer(targets[0], n).unwrap();
        }
    }
    let start = Instant::now();
    for n in 0..ROUNDS {
        assert_eq!(rt.block_on(input.ask(Scatter(n as u64))).unwrap().unwrap(), slow as u64);
    }
    let elapsed = start.elapsed();
    while readers && taken.load(Ordering::Relaxed) != (MEMBERS - slow) * ROUNDS {
        assert!(start.elapsed().as_secs() < 10);
        std::thread::yield_now();
    }
    elapsed.as_nanos() / ROUNDS as u128
}

fn main() {
    // The same sender with no readers isolates reservation and commit costs from
    // contention with the workers. Each unserved queue can hold all 60 rounds.
    let cases = [
        (MEMBERS, false, "send"),
        (0, true, "fan-out"),
        (1, true, "one full"),
        (0, false, "idle fan-out"),
        (1, false, "idle one full"),
    ];
    let mut times = cases.map(|_| Vec::with_capacity(31));
    for (slow, readers, _) in cases {
        sample(slow, readers);
    }
    for i in 0..31 {
        // Reverse the order on alternate passes to share changes in machine load.
        for j in 0..cases.len() {
            let k = if i % 2 == 0 { j } else { cases.len() - 1 - j };
            let (slow, readers, _) = cases[k];
            times[k].push(sample(slow, readers));
        }
    }
    for ((_, _, name), mut measurements) in cases.into_iter().zip(times) {
        measurements.sort_unstable();
        println!("{name} median {} ns, samples {measurements:?}", measurements[15]);
    }
}
