//! A group's handler works on a clone of the last committed value, or, if it takes `&S`, looks at
//! that value itself. A state goes through its codec only for callers that need the bytes.
use funga_stroma::{
    CallError, Codec, DecodeError, In, Key, Local, Message, Plugin, Read, Reader, Reply, Runtime, Setup, SetupError,
    State, StateSlot, To,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_core::state_check::FIRST_COMMITS;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Counters are process-wide, so tests that inspect them run one at a time, and wait for any
/// previous real runtime to finish dropping its `Big` instances before starting.
fn alone() -> parking_lot::MutexGuard<'static, ()> {
    static ONE: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
    let guard = ONE.lock();
    rests(0);
    guard
}

static WRITTEN: AtomicU64 = AtomicU64::new(0);
static READ: AtomicU64 = AtomicU64::new(0);
static CLONED: AtomicU64 = AtomicU64::new(0);
static COMPARED: AtomicU64 = AtomicU64::new(0);
static ALIVE: AtomicI64 = AtomicI64::new(0);

/// Counts encodings, decodings, clones, comparisons, and live instances. All words match so a torn value shows up.
#[derive(Debug, State)]
#[state(name = "group_copy/Big@1", key = (), manual_codec)]
struct Big(Vec<u64>);
impl Big {
    fn of(n: u64) -> Self {
        ALIVE.fetch_add(1, Ordering::SeqCst);
        Big(vec![n; 64])
    }
    fn n(&self) -> u64 {
        let n = self.0[0];
        assert!(self.0.iter().all(|x| *x == n), "half of one value and half of another");
        n
    }
    fn set(&mut self, n: u64) {
        self.0.iter_mut().for_each(|x| *x = n)
    }
}
impl Clone for Big {
    fn clone(&self) -> Self {
        CLONED.fetch_add(1, Ordering::SeqCst);
        ALIVE.fetch_add(1, Ordering::SeqCst);
        Big(self.0.clone())
    }
}
impl Drop for Big {
    fn drop(&mut self) {
        ALIVE.fetch_sub(1, Ordering::SeqCst);
    }
}
impl PartialEq for Big {
    fn eq(&self, other: &Self) -> bool {
        COMPARED.fetch_add(1, Ordering::SeqCst);
        self.0 == other.0
    }
}
impl Codec for Big {
    fn encode(&self, out: &mut Vec<u8>) {
        WRITTEN.fetch_add(1, Ordering::SeqCst);
        self.0.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        READ.fetch_add(1, Ordering::SeqCst);
        ALIVE.fetch_add(1, Ordering::SeqCst);
        Ok(Big(Vec::decode(r)?))
    }
}

/// Encodings, decodings, clones, and comparisons since `then`.
fn counts() -> [u64; 4] {
    [&WRITTEN, &READ, &CLONED, &COMPARED].map(|c| c.load(Ordering::SeqCst))
}
fn since(then: [u64; 4]) -> [u64; 4] {
    let now = counts();
    [0, 1, 2, 3].map(|i| now[i] - then[i])
}

macro_rules! asks {
    ($($t:ident $name:literal),*) => {$(
        #[derive(Debug, Clone, PartialEq, Eq, Message)]
        #[message(name = $name, key = (), reply = u64)]
        struct $t(u64);
    )*};
}
asks!(
    SetTo "group_copy/SetTo@1",
    Leave "group_copy/Leave@1",
    Look "group_copy/Look@1",
    LookLong "group_copy/LookLong@1",
    Tell "group_copy/Tell@1",
    LookAndTell "group_copy/LookAndTell@1",
    Fail "group_copy/Fail@1"
);

fn set_to(m: In<SetTo>, st: &mut Big) -> Reply<u64> {
    st.set(m.0);
    Reply(st.n())
}
fn leave(_: In<Leave>, st: &mut Big) -> Reply<u64> {
    Reply(st.n())
}
fn look(_: In<Look>, st: &Big) -> Reply<u64> {
    Reply(st.n())
}
async fn look_long(m: In<LookLong>, st: &Big) -> Reply<u64> {
    let before = st.n();
    let _ = funga_stroma::sleep(Duration::from_millis(m.0)).await;
    Reply(if st.n() == before { before } else { u64::MAX })
}
/// Only its writes to others are committed.
fn look_and_tell(m: In<LookAndTell>, st: &Big, to: To<Tell>) -> Result<Reply<u64>, CallError> {
    to.try_send(Tell(m.0))?;
    Ok(Reply(st.n()))
}
fn fail(m: In<Fail>, st: &mut Big) -> Result<Reply<u64>, String> {
    st.set(m.0);
    Err("it failed after it had written".into())
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "group_copy/Told@1", key = ())]
struct Told(Vec<u64>);

fn tell(m: In<Tell>, st: &mut Told) -> Reply<u64> {
    st.0.push(m.0);
    Reply(0)
}

struct Holder;
#[derive(Clone, Copy)]
struct Face {
    big: Read<Big>,
    slot: StateSlot<Big>,
    told: Read<Told>,
    set: To<SetTo>,
    leave: To<Leave>,
    look: To<Look>,
    long: To<LookLong>,
    and_tell: To<LookAndTell>,
    fail: To<Fail>,
}
impl Plugin for Holder {
    type Face = Face;
    fn build(self, _: Key, s: &mut Setup) -> Result<Face, SetupError> {
        let (big, told) = (s.state_with((), Big::of(1)), s.state_with((), Told::default()));
        let tells = s.message::<Tell>(());
        let f = Face {
            big: big.read_only(),
            slot: big,
            told: told.read_only(),
            set: s.message(()),
            leave: s.message(()),
            look: s.message(()),
            long: s.message(()),
            and_tell: s.message(()),
            fail: s.message(()),
        };
        s.group(told).on(tells, tell);
        s.group(big)
            .on(f.set, set_to)
            .on(f.leave, leave)
            .on(f.look, look)
            .on(f.long, look_long)
            .on_with(f.and_tell, look_and_tell, tells)
            .on(f.fail, fail);
        Ok(f)
    }
}

macro_rules! ask {
    ($rt:expr, $to:expr, $m:expr) => {{
        let (to, m) = ($to, $m);
        $rt.block_on(async move { to.ask(m).await }).unwrap()
    }};
}

/// A runtime that has already completed the initial round-trip checks for this kind.
fn real() -> (Runtime, Face) {
    let rt = Runtime::builder().native_workers(2).module_workers(1).build();
    let (_, f) = rt.add(Holder, ()).unwrap();
    for n in 0..u64::from(FIRST_COMMITS) {
        ask!(rt, f.set, SetTo(n)).unwrap();
    }
    assert_eq!(rt.state_faults(), Vec::<String>::new());
    (rt, f)
}

#[test]
fn a_state_is_encoded_for_whoever_needs_the_bytes_and_for_nobody_else() {
    let _one = alone();
    let (rt, f) = real();
    let core = rt.host_system().lookup("group_copy/Big@1", &[]).unwrap();
    let funga_stroma_core::erased::Erased::State(bytes) = rt.host_system().erased(&core).unwrap() else {
        panic!("Big slot is not a state slot");
    };
    // [encodings, decodings, clones, comparisons] over 10 messages.
    let one = |run: &dyn Fn()| {
        let (then, v) = (counts(), f.big.meta().unwrap().version);
        for _ in 0..10 {
            run();
        }
        (since(then), f.big.meta().unwrap().version - v)
    };
    let next = AtomicU64::new(1_000);
    let changed = one(&|| {
        ask!(rt, f.set, SetTo(next.fetch_add(1, Ordering::SeqCst))).unwrap();
    });
    let left = one(&|| {
        ask!(rt, f.leave, Leave(0)).unwrap();
    });
    let looked = one(&|| {
        ask!(rt, f.look, Look(0)).unwrap();
    });
    let looked_long = one(&|| {
        ask!(rt, f.long, LookLong(1)).unwrap();
    });
    // A changed value is compared with itself too, so NaN does not pass for a change.
    assert_eq!(changed, ([0, 0, 10, 20], 10));
    assert_eq!(left, ([0, 0, 10, 10], 0));
    assert_eq!((looked, looked_long), (([0, 0, 0, 0], 0), ([0, 0, 0, 0], 0)));

    // Somebody needs the bytes: encoded once per version, however many readers ask.
    let then = counts();
    for _ in 0..3 {
        let (_, b) = bytes.latest().unwrap();
        assert_eq!(Big::from_bytes(&b).unwrap().n(), next.load(Ordering::SeqCst) - 1);
    }
    assert_eq!(since(then)[0], 1);
    ask!(rt, f.set, SetTo(7)).unwrap();
    assert_eq!(since(then)[0], 1);
    assert_eq!(Big::from_bytes(&bytes.latest().unwrap().1).unwrap().n(), 7);
    assert_eq!(since(then)[0], 2);
}

/// What a handler does to its copy is seen by nobody if it fails, and what a `&S` handler sends goes out.
#[test]
fn a_failed_handler_leaves_the_committed_value_as_it_was() {
    let _one = alone();
    for rt in [Runtime::stepped(9), Runtime::builder().native_workers(2).build()] {
        let (_, f) = rt.add(Holder, ()).unwrap();
        ask!(rt, f.set, SetTo(5)).unwrap();
        assert!(ask!(rt, f.fail, Fail(6)).is_err());
        assert_eq!(
            (ask!(rt, f.look, Look(0)).unwrap(), f.big.read(Big::n).unwrap()),
            (5, Some(5))
        );
        assert_eq!(ask!(rt, f.and_tell, LookAndTell(3)).unwrap(), 5);
        let start = Instant::now();
        while f.told.get().unwrap() != Some(Told(vec![3])) {
            assert!(start.elapsed() < Duration::from_secs(10), "timed out waiting for Tell");
            if rt.is_stepped() {
                rt.run_until_settled(10_000);
            } else {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        // A message counts as done a moment after what its handler wrote can be seen.
        while !rt.check_invariants().is_empty() && start.elapsed() < Duration::from_secs(10) {
            std::thread::yield_now();
        }
        assert_eq!(rt.check_invariants(), Vec::<String>::new());
    }
}

/// Holding a committed value keeps that snapshot unchanged across later commits, and drops it once unreferenced.
#[test]
fn a_reader_that_holds_on_never_sees_its_value_change() {
    let _one = alone();
    let rt = Runtime::builder().native_workers(4).build();
    let at_first = ALIVE.load(Ordering::SeqCst);
    let (h, f) = rt.add(Holder, ()).unwrap();
    let core = rt.host_system().slot_by_id(f.slot.slot_id()).unwrap();
    let slot = funga_stroma_core::slot::StateRef::<Big>::from_core(core).unwrap();
    let (to, rt2) = (f.look, &rt);
    let done = AtomicU64::new(0);
    std::thread::scope(|sc| {
        for r in 0..3u64 {
            let (slot, done) = (&slot, &done);
            sc.spawn(move || {
                while done.load(Ordering::SeqCst) == 0 {
                    let (held, got) = (slot.held().unwrap(), f.big.get().unwrap().unwrap());
                    let (a, b) = (held.n(), got.n());
                    for _ in 0..50 {
                        std::thread::sleep(Duration::from_micros(20 + r * 7));
                        assert_eq!((held.n(), got.n()), (a, b), "it changed under its reader");
                    }
                }
            });
        }
        for n in 1..=2_000 {
            ask!(rt2, f.set, SetTo(n)).unwrap();
            if n % 100 == 0 {
                assert_eq!(ask!(rt2, to, Look(0)).unwrap(), n);
            }
        }
        done.store(1, Ordering::SeqCst);
    });

    // Three held from different times, plus two thousand commits: only those three and the current value remain alive.
    let mut held = Vec::new();
    for n in 1..=3 {
        ask!(rt, f.set, SetTo(10_000 + n)).unwrap();
        held.push(slot.held().unwrap());
    }
    for n in 0..2_000 {
        ask!(rt, f.set, SetTo(n)).unwrap();
        // Three held old values, the current committed one, and at most one handler working copy.
        assert!(
            ALIVE.load(Ordering::SeqCst) - at_first <= 3 + 1 + 1,
            "old values stay alive after {n} commits"
        );
    }
    rests(at_first + 4);
    assert_eq!(held.iter().map(|b| b.n()).collect::<Vec<_>>(), [10_001, 10_002, 10_003]);
    held.clear();
    rests(at_first + 1);
    drop(slot);
    rt.remove(h);
    rests(at_first);
}

fn rests(alive: i64) {
    let start = Instant::now();
    while ALIVE.load(Ordering::SeqCst) != alive {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "{} alive, not {alive}",
            ALIVE.load(Ordering::SeqCst)
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// An async handler with `&S` holds the value it began with while no other handler of its group runs.
#[test]
fn an_async_handler_that_looks_has_the_value_it_began_with() {
    let _one = alone();
    let rt = Runtime::stepped(9);
    let (_, f) = rt.add(Holder, ()).unwrap();
    let both = rt.block_on(async move {
        let long = f.long.ask(LookLong(50));
        let set = f.set.ask(SetTo(9));
        (long.await, set.await)
    });
    assert_eq!(both, Ok((Ok(1), Ok(9))));
    assert_eq!(f.big.read(Big::n).unwrap(), Some(9));
}

/// Every shape of a `&S` group handler: with and without extra parameters, sync and async, and with `Local`.
#[test]
fn every_shape_of_handler_can_take_the_state_to_look_at() {
    #[derive(Default)]
    struct Mine(u64);
    fn a(_: In<Look>, st: &Big) -> Reply<u64> {
        Reply(st.n())
    }
    async fn b(_: In<LookLong>, st: &Big) -> Reply<u64> {
        Reply(st.n())
    }
    fn c(_: In<Leave>, st: &Big, mut mine: Local<Mine>) -> Reply<u64> {
        mine.0 += 1;
        Reply(st.n() + mine.0)
    }
    async fn d(_: In<Fail>, st: &Big, mut mine: Local<Mine>, told: Read<Told>) -> Reply<u64> {
        mine.0 += 1;
        Reply(st.n() + mine.0 + told.get().unwrap().map_or(100, |t| t.0.len() as u64))
    }
    fn e(m: In<SetTo>, st: &mut Big, _: Local<Mine>) -> Reply<u64> {
        st.set(m.0);
        Reply(0)
    }
    struct Shapes;
    impl Plugin for Shapes {
        type Face = (To<Look>, To<LookLong>, To<Leave>, To<Fail>, To<SetTo>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let (big, told) = (s.state_with((), Big::of(10)), s.state_with((), Told::default()));
            let f: Self::Face = (
                s.message(()),
                s.message(()),
                s.message(()),
                s.message(()),
                s.message(()),
            );
            s.group(big)
                .local_default::<Mine>()
                .on(f.0, a)
                .on(f.1, b)
                .on(f.2, c)
                .on_with(f.3, d, told.read_only())
                .on(f.4, e);
            Ok(f)
        }
    }
    let _one = alone();
    for rt in [Runtime::stepped(9), Runtime::builder().native_workers(2).build()] {
        let (_, f) = rt.add(Shapes, ()).unwrap();
        let v = [
            ask!(rt, f.0, Look(0)),
            ask!(rt, f.1, LookLong(0)),
            ask!(rt, f.2, Leave(0)),
            ask!(rt, f.3, Fail(0)),
        ]
        .map(Result::unwrap);
        assert_eq!(v, [10, 10, 11, 12]);
        ask!(rt, f.4, SetTo(20)).unwrap();
        assert_eq!(ask!(rt, f.2, Leave(0)).unwrap(), 23);
    }
}

/// A `PartialEq` that overlooks an encoded field is caught as a state fault.
#[test]
fn an_equality_that_overlooks_a_difference_is_a_fault() {
    #[derive(Debug, Clone, Default, State)]
    #[state(name = "group_copy/Loose@1", key = ())]
    struct Loose {
        seen: u64,
        note: u64,
    }
    impl PartialEq for Loose {
        fn eq(&self, other: &Self) -> bool {
            self.seen == other.seen
        }
    }
    fn set(m: In<SetTo>, st: &mut Loose) -> Reply<u64> {
        (st.seen, st.note) = (m.0 / 10, m.0 % 10);
        Reply(st.note)
    }
    struct P;
    impl Plugin for P {
        type Face = (To<SetTo>, Read<Loose>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let (st, to) = (s.state::<Loose>(()), s.message(()));
            s.group(st).on(to, set);
            Ok((to, st.read_only()))
        }
    }
    let rt = Runtime::stepped(9);
    let (_, f) = rt.add(P, ()).unwrap();
    ask!(rt, f.0, SetTo(31)).unwrap();
    let to = f.0;
    let Err(CallError::Failed(why)) = rt.block_on(async move { to.ask(SetTo(32)).await }) else {
        panic!("it went through")
    };
    for part in [
        "group_copy/Loose@1",
        "is equal",
        "from byte 8 on",
        "0100000000000000 of 16 bytes",
        "0200000000000000 of 16",
    ] {
        assert!(why.contains(part), "{part} in: {why}");
    }
    assert_eq!(f.1.get().unwrap().map(|l| l.note), Some(1), "it was not written");
    // On a real runtime it is counted in debug builds.
    let rt = Runtime::builder().native_workers(2).build();
    let (_, f) = rt.add(P, ()).unwrap();
    ask!(rt, f.0, SetTo(31)).unwrap();
    ask!(rt, f.0, SetTo(32)).unwrap();
    assert_eq!(rt.state_faults().len(), usize::from(cfg!(debug_assertions)));
}

/// Values that are not equal to themselves (NaN) or types without `PartialEq` fall back to comparing encoded bytes.
#[test]
fn where_equality_says_nothing_the_bytes_decide() {
    #[derive(Debug, Clone, PartialEq, State)]
    #[state(name = "group_copy/Measured@1", key = ())]
    struct Measured(f64, u64);
    #[derive(Debug, State)]
    #[state(name = "group_copy/Dumb@1", key = ())]
    struct Dumb(u64);
    fn measured(m: In<SetTo>, st: &mut Measured) -> Reply<u64> {
        st.1 = m.0;
        Reply(0)
    }
    fn dumb(m: In<Leave>, st: &mut Dumb) -> Reply<u64> {
        st.0 = m.0;
        Reply(0)
    }
    struct P;
    impl Plugin for P {
        type Face = (To<SetTo>, To<Leave>, Read<Measured>, Read<Dumb>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let (a, b) = (s.state_with((), Measured(f64::NAN, 0)), s.state_with((), Dumb(0)));
            let f = (s.message(()), s.message(()));
            s.group(a).on(f.0, measured);
            s.group(b).on(f.1, dumb);
            Ok((f.0, f.1, a.read_only(), b.read_only()))
        }
    }
    for rt in [Runtime::stepped(9), Runtime::builder().native_workers(2).build()] {
        let (_, f) = rt.add(P, ()).unwrap();
        let versions = || (f.2.meta().unwrap().version, f.3.meta().unwrap().version);
        let v = versions();
        for n in [0, 0, 1, 1, 0] {
            ask!(rt, f.0, SetTo(n)).unwrap();
            ask!(rt, f.1, Leave(n)).unwrap();
        }
        assert_eq!(versions(), (v.0 + 2, v.1 + 2));
        assert_eq!(rt.state_faults(), Vec::<String>::new());
    }
}
