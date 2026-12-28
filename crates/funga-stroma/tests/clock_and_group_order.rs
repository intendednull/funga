//! Native plain clock fallback outside a runtime, and handler-group arrival ordering when a watched
//! state write lands between the group's peek and its state read.
use funga_stroma::{CallError, Codec, In, Key, Message, Plugin, Reply, Runtime, Setup, SetupError, State, To, Watch};
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

// Plain clock without a bound runtime

/// On a thread with no runtime bound, plain clock readings use the process clock that native
/// runtimes read (never `0`), and a reading taken between two readings of a runtime lies between
/// them.
#[test]
fn plain_clock_without_runtime_matches_runtime_clock() {
    const GAP: Duration = Duration::from_millis(20);
    let early = funga_stroma::now_ns();
    std::thread::sleep(GAP);
    let rt = Runtime::builder().native_workers(1).module_workers(1).build();
    // Let the runtime's clock move past any origin it might share with a fresh value.
    std::thread::sleep(Duration::from_millis(5));

    let mono_before = rt.monotonic_now_ns();
    let wall_before = rt.wall_now_ns();
    let mono = funga_stroma::now_ns();
    let mono_explicit = funga_stroma::monotonic_now_ns();
    let wall = funga_stroma::wall_now_ns();
    let mono_after = rt.monotonic_now_ns();
    let wall_after = rt.wall_now_ns();

    assert_ne!(mono, 0, "plain now_ns() with no runtime bound returned 0");
    assert_ne!(wall, 0, "plain wall_now_ns() with no runtime bound returned 0");
    assert!(
        mono_before <= mono && mono <= mono_explicit && mono_explicit <= mono_after,
        "plain reading is not on the runtime's clock: {mono_before} <= {mono} <= {mono_explicit} <= {mono_after}"
    );
    // The runtime's clock counts from the same origin as the early plain reading, not its own start.
    let gap_ns = u64::try_from(GAP.as_nanos()).unwrap_or(u64::MAX);
    assert!(
        mono_before >= early.saturating_add(gap_ns),
        "runtime clock does not count from the process origin: early plain reading {early}, \
         runtime's first reading {mono_before}, at least {gap_ns} ns apart in time"
    );
    assert!(
        wall_before <= wall && wall <= wall_after,
        "plain wall reading is not the runtime's wall clock: {wall_before} <= {wall} <= {wall_after}"
    );
    // The fallible form still reports that no runtime is bound.
    assert!(matches!(funga_stroma::try_now_ns(), Err(CallError::Gone(_))));
    drop(rt);
}

// Group arrival order across peek and state read

/// Interleaving hook: the observer group's own state decode runs between the group's peek and its
/// read of the watched state. When armed, the first decode on a runtime thread waits until the test
/// sends a message and then writes the state.
static HOOK: AtomicU8 = AtomicU8::new(HOOK_OFF);
const HOOK_OFF: u8 = 0;
const HOOK_ARMED: u8 = 1;
const HOOK_IN_WINDOW: u8 = 2;
const HOOK_RELEASED: u8 = 3;

std::thread_local! {
    static IS_TEST_THREAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "group_order/Cfg@1", key = ())]
struct Cfg(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "group_order/SetCfg@1", key = (), reply = ())]
struct SetCfg(u64);

/// Sent before the state is set to the same number: `Mark(k)` always precedes `Cfg(k)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "group_order/Mark@1", key = (), reply = ())]
struct Mark(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "group_order/GetObs@1", key = (), reply = (u64, u64, u64))]
struct GetObs;

/// The observer's state, with a manual codec so decode can hold the peek-to-read window open.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Obs {
    max_mark: u64,
    last_cfg: u64,
    overtakes: u64,
}

impl Codec for Obs {
    fn encode(&self, out: &mut Vec<u8>) {
        self.max_mark.encode(out);
        self.last_cfg.encode(out);
        self.overtakes.encode(out);
    }
    fn decode(r: &mut funga_stroma::Reader<'_>) -> Result<Self, funga_stroma::DecodeError> {
        let v = Self {
            max_mark: u64::decode(r)?,
            last_cfg: u64::decode(r)?,
            overtakes: u64::decode(r)?,
        };
        if !IS_TEST_THREAD.with(std::cell::Cell::get)
            && HOOK
                .compare_exchange(HOOK_ARMED, HOOK_IN_WINDOW, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            let deadline = Instant::now() + Duration::from_secs(10);
            while HOOK.load(Ordering::SeqCst) != HOOK_RELEASED && Instant::now() < deadline {
                std::thread::yield_now();
            }
        }
        Ok(v)
    }
}

impl funga_stroma::Kind for Obs {
    const NAME: &'static str = "group_order/Obs@1";
    type Key = ();
    type Shape = funga_stroma::StateShape;
}
impl funga_stroma::StateKind for Obs {
    type Backing = funga_stroma::SnapshotBacking;
}
impl funga_stroma::StateData for Obs {}
impl funga_stroma::StateOut for Obs {}

#[derive(Clone, Copy)]
struct Face {
    set_cfg: To<SetCfg>,
    mark: To<Mark>,
    get: To<GetObs>,
}

struct OrderPlugin;
impl Plugin for OrderPlugin {
    type Face = Face;
    fn build(self, _k: Key, s: &mut Setup) -> Result<Face, SetupError> {
        let cfg = s.state_with::<Cfg>((), Cfg(0));
        let set_cfg = s.message::<SetCfg>(());
        s.group(cfg).on(set_cfg, |m: In<SetCfg>, st: &mut Cfg| -> Reply<()> {
            st.0 = m.0;
            Reply(())
        });

        let mark = s.message::<Mark>(());
        let get = s.message::<GetObs>(());
        let obs = s.state_with::<Obs>((), Obs::default());
        s.group(obs)
            .on(mark, |m: In<Mark>, st: &mut Obs| -> Reply<()> {
                st.max_mark = st.max_mark.max(m.0);
                Reply(())
            })
            .on(cfg, |w: Watch<Cfg>, st: &mut Obs| {
                st.last_cfg = w.0;
                // Mark(k) was sent before the state became k: seeing k first is an overtake.
                if w.0 > st.max_mark {
                    st.overtakes = st.overtakes.saturating_add(1);
                }
            })
            .on(get, |_m: In<GetObs>, st: &mut Obs| -> Reply<(u64, u64, u64)> {
                Reply((st.max_mark, st.last_cfg, st.overtakes))
            });
        Ok(Face { set_cfg, mark, get })
    }
}

fn wait_for(rt: &Runtime, f: &Face, want: (u64, u64)) -> (u64, u64, u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let got = rt
            .block_on(f.get.ask(GetObs))
            .ok()
            .and_then(|r| r.ok())
            .unwrap_or_default();
        if (got.0, got.1) == want || Instant::now() >= deadline {
            return got;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A message sent before a state write is handled before the group sees that write, even when the
/// write lands between the group's peek and its read of the state.
#[test]
fn group_state_write_between_peek_and_read_does_not_overtake_earlier_message() {
    IS_TEST_THREAD.with(|c| c.set(true));
    let rt = Runtime::builder().native_workers(4).module_workers(1).build();
    let (h, f) = rt.add(OrderPlugin, ()).expect("add OrderPlugin");

    // Mark(1) then Cfg(1); the group settles with max_mark = 1, last_cfg = 1.
    f.mark.try_send(Mark(1)).expect("tell Mark(1)");
    rt.block_on(f.set_cfg.ask(SetCfg(1))).expect("ask").expect("SetCfg(1)");
    assert_eq!(wait_for(&rt, &f, (1, 1)), (1, 1, 0));

    // Mark(2) and wait for it to be handled, so only the state is pending next.
    f.mark.try_send(Mark(2)).expect("tell Mark(2)");
    assert_eq!(wait_for(&rt, &f, (2, 1)), (2, 1, 0));

    // Arm the window, then make the state the only pending input of the group.
    HOOK.store(HOOK_ARMED, Ordering::SeqCst);
    rt.block_on(f.set_cfg.ask(SetCfg(2))).expect("ask").expect("SetCfg(2)");
    let deadline = Instant::now() + Duration::from_secs(10);
    while HOOK.load(Ordering::SeqCst) != HOOK_IN_WINDOW && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert_eq!(
        HOOK.load(Ordering::SeqCst),
        HOOK_IN_WINDOW,
        "the observer group never entered the window between peek and read"
    );
    // Inside the window: Mark(3) is sent, then the state becomes 3.
    f.mark.try_send(Mark(3)).expect("tell Mark(3)");
    rt.block_on(f.set_cfg.ask(SetCfg(3))).expect("ask").expect("SetCfg(3)");
    HOOK.store(HOOK_RELEASED, Ordering::SeqCst);

    let (max_mark, last_cfg, overtakes) = wait_for(&rt, &f, (3, 3));
    assert_eq!((max_mark, last_cfg), (3, 3));
    assert_eq!(
        overtakes, 0,
        "the state write Cfg(3) was delivered before Mark(3), which was sent before it"
    );
    HOOK.store(HOOK_OFF, Ordering::SeqCst);
    rt.remove(h);
}
