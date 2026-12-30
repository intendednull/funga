//! A state that comes back different from what was written is found at once. Every handler gets
//! its state written out and read back, so anything a codec leaves out is lost.
use funga_stroma::{
    CallError, Codec, DecodeError, FamilySlot, In, Key, LogSlot, Message, MovedData, Out, Plugin, Read, Reader, Reply,
    Runtime, Setup, SetupError, State, To,
};
use funga_stroma_core::state_check::FIRST_COMMITS;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Its codec forgets `left_out`. As long as that is 0 nobody can tell.
macro_rules! forgetful {
    ($t:ident, $name:literal, $key:ty) => {
        #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
        #[state(name = $name, key = $key, manual_codec)]
        struct $t {
            n: u64,
            left_out: u64,
        }
        impl Codec for $t {
            fn encode(&self, out: &mut Vec<u8>) {
                self.n.encode(out)
            }
            fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
                Ok(Self {
                    n: u64::decode(r)?,
                    left_out: 0,
                })
            }
        }
    };
}
forgetful!(Held, "state_check/Held@1", ());
forgetful!(Made, "state_check/Made@1", ());
forgetful!(Row, "state_check/Row@1", u64);
forgetful!(Line, "state_check/Line@1", u64);

/// Write it, with this left out: into the group's state, as what a handler returns, as a member, into the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "state_check/Hold@1", key = (), reply = u64)]
struct Hold(u64, u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "state_check/Make@1", key = (), reply = u64)]
struct Make(u64, u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "state_check/Put@1", key = (), reply = Result<(), CallError>)]
struct Put(u64, u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "state_check/Append@1", key = (), reply = Result<(), CallError>)]
struct Append(u64, u64);

fn hold(m: In<Hold>, st: &mut Held) -> Reply<u64> {
    (st.n, st.left_out) = (m.0, m.1);
    Reply(m.0)
}
fn make(m: In<Make>) -> (Out<Made>, Reply<u64>) {
    (Out(Made { n: m.0, left_out: m.1 }), Reply(m.0))
}
fn put(m: In<Put>, rows: FamilySlot<Row>) -> Reply<Result<(), CallError>> {
    Reply(rows.put(1, Row { n: m.0, left_out: m.1 }))
}
fn append(m: In<Append>, log: LogSlot<Line>) -> Reply<Result<(), CallError>> {
    Reply(log.append(Line { n: m.0, left_out: m.1 }).map(|_| ()))
}

struct Writes;
#[derive(Clone, Copy)]
struct Face {
    hold: To<Hold>,
    held: Read<Held>,
    make: To<Make>,
    put: To<Put>,
    append: To<Append>,
}
impl Plugin for Writes {
    type Face = Face;
    fn build(self, _: Key, s: &mut Setup) -> Result<Face, SetupError> {
        let (held, made) = (s.state_with((), Held::default()), s.state_with((), Made::default()));
        let (rows, log) = (s.family_slot::<Row>("rows"), s.log::<Line>());
        let face = Face {
            hold: s.message::<Hold>(()),
            held: held.read_only(),
            make: s.message::<Make>(()),
            put: s.message::<Put>(()),
            append: s.message::<Append>(()),
        };
        s.group(held).on(face.hold, hold);
        s.actor_to(make, (face.make,), made);
        s.actor(put, (face.put, rows));
        s.actor(append, (face.append, log));
        Ok(face)
    }
}
/// Writes it in the given way; what `block_on` says.
fn write(rt: &Runtime, f: Face, way: &str, n: u64, left_out: u64) -> Result<(), CallError> {
    match way {
        "state_check/Held@1" => rt
            .block_on(async move { f.hold.ask(Hold(n, left_out)).await })
            .map(|_| ()),
        "state_check/Made@1" => rt
            .block_on(async move { f.make.ask(Make(n, left_out)).await })
            .map(|_| ()),
        "state_check/Row@1" => rt
            .block_on(async move { f.put.ask(Put(n, left_out)).await })
            .map(|_| ()),
        _ => rt
            .block_on(async move { f.append.ask(Append(n, left_out)).await })
            .map(|_| ()),
    }
}
const WAYS: [&str; 4] = [
    "state_check/Held@1",
    "state_check/Made@1",
    "state_check/Row@1",
    "state_check/Line@1",
];

/// On a stepped runtime each write is looked at, and the test cannot go on as if nothing were.
#[test]
fn on_a_stepped_runtime_the_test_fails() {
    for way in WAYS {
        let rt = Runtime::stepped(8);
        let (_h, f) = rt.add(Writes, ()).unwrap();
        // Long after the first ones, too.
        for n in 0..u64::from(FIRST_COMMITS) + 5 {
            write(&rt, f, way, n, 0).unwrap();
        }
        assert_eq!((rt.state_faults(), rt.check_invariants()), (vec![], vec![]), "{way}");
        let Err(CallError::Failed(why)) = write(&rt, f, way, 7, 1) else {
            panic!("{way}: it went through")
        };
        assert!(
            why.contains(way) && why.contains("comes back different") && why.contains("encode every field"),
            "{why}"
        );
        assert_eq!(rt.state_faults(), std::slice::from_ref(&why));
        assert!(rt.check_invariants().contains(&why), "{way}");
        assert!(rt.total_decode_failures() >= 1);
        // It stays so.
        assert_eq!(rt.block_on(async {}), Err(CallError::Failed(why)));
        if way == "state_check/Held@1" {
            assert_eq!(
                f.held.get().unwrap(),
                Some(Held {
                    n: u64::from(FIRST_COMMITS) + 4,
                    left_out: 0
                }),
                "it was not written"
            );
        }
    }
}

/// The first value of a state is one that is written, too.
#[test]
fn the_first_value_is_looked_at() {
    struct Starts;
    impl Plugin for Starts {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            s.state_with((), Held { n: 1, left_out: 1 });
            Ok(())
        }
    }
    let Err(e) = Runtime::stepped(8).add(Starts, ()) else {
        panic!("it was mounted")
    };
    assert!(
        e.to_string().contains("state_check/Held@1") && e.to_string().contains("comes back different"),
        "{e}"
    );
}

/// In a real runtime of a debug build it is counted, said once for a kind, and written all the same: the first writes of each.
#[cfg(debug_assertions)]
#[test]
fn on_a_real_runtime_it_is_said_once_and_only_the_first_are_looked_at() {
    let rt = Runtime::builder().native_workers(2).build();
    let (_h, f) = rt.add(Writes, ()).unwrap();
    // The first value was the first write.
    for n in 1..u64::from(FIRST_COMMITS) - 2 {
        write(&rt, f, "state_check/Held@1", n, 0).unwrap();
    }
    assert_eq!((rt.state_faults().len(), rt.total_decode_failures()), (0, 0));
    for n in 0..5 {
        write(&rt, f, "state_check/Held@1", 1_000 + n, 1 + n).unwrap();
        assert_eq!(f.held.read(|h| h.n).unwrap(), Some(1_000 + n));
    }
    // Two of them were among the first.
    assert_eq!((rt.state_faults().len(), rt.total_decode_failures()), (1, 2));
    let said: Vec<String> = rt
        .decode_failure_logs()
        .into_iter()
        .filter(|l| l.contains("state_check/Held@1"))
        .collect();
    assert_eq!(said.len(), 1, "{said:?}");
    // Each kind has its own.
    write(&rt, f, "state_check/Row@1", 1, 1).unwrap();
    assert_eq!(rt.state_faults().len(), 2);
    assert_eq!(rt.check_invariants().len(), 2);
}

/// What is not wrong is not said to be: a number that is not even equal to itself, and a type that cannot be compared.
#[test]
fn what_cannot_be_compared_is_no_fault_and_is_named() {
    #[derive(Debug, Clone, PartialEq, State)]
    #[state(name = "state_check/Measured@1", key = ())]
    struct Measured(f64);
    #[derive(Clone, State)]
    #[state(name = "state_check/Dumb@1", key = ())]
    struct Dumb(u64);
    /// Reads back something that is written differently: found without a comparison, too.
    #[derive(Clone, State)]
    #[state(name = "state_check/Drifts@1", key = u64, manual_codec)]
    struct Drifts(u64);
    impl Codec for Drifts {
        fn encode(&self, out: &mut Vec<u8>) {
            self.0.encode(out)
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            Ok(Self(u64::decode(r)? + 1))
        }
    }
    struct Odd(bool);
    impl Plugin for Odd {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            s.state_with((), Measured(f64::NAN));
            s.state_with((), Dumb(1));
            if self.0 {
                s.state_with(1, Drifts(1));
            }
            Ok(())
        }
    }
    let rt = Runtime::stepped(8);
    rt.add(Odd(false), ()).unwrap();
    assert_eq!(rt.state_faults(), Vec::<String>::new());
    assert_eq!(rt.states_without_comparison(), ["state_check/Dumb@1"]);
    let Err(e) = Runtime::stepped(8).add(Odd(true), ()) else {
        panic!("it was mounted")
    };
    assert!(
        e.to_string().contains("state_check/Drifts@1") && e.to_string().contains("written out differently"),
        "{e}"
    );
}

/// What only means something while it is moved, in a message that says so: the handler has the very same one.
#[derive(Debug, Clone, Default)]
struct Debt(Arc<AtomicU64>);
impl MovedData for Debt {}
#[derive(Debug, Clone, Message)]
#[message(name = "state_check/Pay@1", key = (), reply = ())]
enum Pay {
    In(#[moved] Debt),
    Later {
        days: u64,
        #[moved]
        debt: Option<Debt>,
    },
}
fn pay(m: In<Pay>) -> Reply<()> {
    match m.into_inner() {
        Pay::In(d) => d.0.fetch_add(1, Ordering::SeqCst),
        Pay::Later { days, debt } => debt.map_or(0, |d| d.0.fetch_add(days, Ordering::SeqCst)),
    };
    Reply(())
}
#[test]
fn a_message_can_carry_what_can_only_be_moved() {
    struct Pays;
    impl Plugin for Pays {
        type Face = To<Pay>;
        fn build(self, _: Key, s: &mut Setup) -> Result<To<Pay>, SetupError> {
            let m = s.message::<Pay>(());
            s.actor(pay, (m,));
            Ok(m)
        }
    }
    let rt = Runtime::stepped(8);
    let (_h, to) = rt.add(Pays, ()).unwrap();
    let debt = Debt::default();
    let (a, b) = (
        Pay::In(debt.clone()),
        Pay::Later {
            days: 10,
            debt: Some(debt.clone()),
        },
    );
    rt.block_on(async move { to.ask(a).await.and(to.ask(b).await) })
        .unwrap()
        .unwrap();
    assert_eq!(debt.0.load(Ordering::SeqCst), 11);
}

#[test]
fn a_rejected_pair_write_rolls_back_the_other_state_and_commit_effects() {
    struct Pair {
        pass: bool,
        commits: Arc<AtomicU64>,
    }
    impl Plugin for Pair {
        type Face = (To<Hold>, Read<Made>, Read<Held>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            if !self.pass {
                s.without_pass();
            }
            let a = s.state_with((), Made::default());
            let b = s.state_with((), Held::default());
            let set = s.message::<Hold>(());
            s.group((a, b)).on(set, move |m: In<Hold>, a: &mut Made, b: &mut Held| {
                a.n = m.0;
                b.left_out = m.1;
                let commits = self.commits.clone();
                funga_stroma::at_commit(move || {
                    commits.fetch_add(1, Ordering::SeqCst);
                })?;
                Ok::<_, CallError>(Reply(a.n))
            });
            Ok((set, a.read_only(), b.read_only()))
        }
    }
    for pass in [false, true] {
        let rt = Runtime::stepped(8);
        let commits = Arc::new(AtomicU64::new(0));
        let (_, (set, a, b)) = rt
            .add(
                Pair {
                    pass,
                    commits: commits.clone(),
                },
                (),
            )
            .unwrap();
        assert_eq!(rt.block_on(set.ask(Hold(5, 0))).unwrap(), Ok(5));
        assert!(matches!(rt.block_on(set.ask(Hold(9, 1))), Err(CallError::Failed(_))));
        assert_eq!(a.get().unwrap().unwrap().n, 5, "pass={pass}");
        assert_eq!(b.get().unwrap(), Some(Held::default()));
        assert_eq!(commits.load(Ordering::SeqCst), 1);
    }
}
