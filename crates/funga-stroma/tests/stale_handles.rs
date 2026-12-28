//! What is left of a family that was removed and of a runtime that never ran.
use funga_stroma::{
    CallError, CrashAction, FamilyRead, FamilySlot, In, Key, Local, Message, Plugin, Reply, Runtime, Setup, SetupError,
    State, To, local_with,
};
use funga_stroma_core::FamilyHandleId;
use funga_stroma_core::seam::{RuntimeHostAccess, enter_sys};
use funga_stroma_core::system::resolve_family_handle;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

struct Dropped(Arc<AtomicBool>);
impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}

#[test]
fn a_stepped_runtime_that_never_ran_drops_what_was_captured() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "stale/Ping@1", key = (), reply = ())]
    struct Ping;
    struct Captures(Arc<AtomicBool>);
    impl Plugin for Captures {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            let ping = s.message::<Ping>(());
            let captured = move || Dropped(self.0.clone());
            s.actor(
                |_: In<Ping>, _keep: Local<Dropped>| Reply(()),
                (ping, local_with(captured)),
            );
            Ok(())
        }
    }
    let (by_actor, by_hook) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    {
        let rt = Runtime::stepped(42);
        let captured = Dropped(by_hook.clone());
        rt.set_await_hook(move |_| {
            let _ = &captured;
            CrashAction::Continue
        });
        rt.add(Captures(by_actor.clone()), "captures").unwrap();
    }
    assert!(by_actor.load(SeqCst), "what an actor would have been given");
    assert!(by_hook.load(SeqCst), "the hook");
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "stale/Row@1", key = u64)]
struct Row(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "stale/PutRow@1", reply = Result<(), CallError>)]
struct PutRow(u64, u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "stale/Count@1", reply = Result<usize, CallError>)]
struct Count;

struct Owner;
impl Plugin for Owner {
    type Face = (FamilyRead<Row>, To<PutRow>);
    fn build(self, key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let rows = s.family_slot::<Row>(&key);
        let put = s.message::<PutRow>(&key);
        s.actor(
            |m: In<PutRow>, rows: FamilySlot<Row>| Reply(rows.put(m.value().0, Row(m.value().1))),
            (put, rows),
        );
        Ok((rows.read_only(), put))
    }
}

struct Reader(FamilyRead<Row>);
impl Plugin for Reader {
    type Face = To<Count>;
    fn build(self, key: Key, s: &mut Setup) -> Result<To<Count>, SetupError> {
        async fn on_count(_: In<Count>, rows: FamilyRead<Row>) -> Reply<Result<usize, CallError>> {
            Reply(rows.try_len().await)
        }
        let count = s.message::<Count>(&key);
        s.actor(on_count, (count, self.0));
        Ok(count)
    }
}

#[test]
fn a_removed_family_is_gone_and_one_of_another_runtime_is_no_handle_at_all() {
    let (here, elsewhere) = (Runtime::stepped(101), Runtime::stepped(202));
    let (empty_owner, (empty, _)) = here.add(Owner, "empty").unwrap();
    let (full_owner, (full, put)) = here.add(Owner, "full").unwrap();
    here.block_on(put.ask(PutRow(1, 10))).unwrap().unwrap().unwrap();
    let (_, count_empty) = here.add(Reader(empty), "reads-empty").unwrap();
    let (_, count_full) = here.add(Reader(full), "reads-full").unwrap();
    let refused = elsewhere.add(Reader(full), "reads-elsewhere").err().unwrap();
    assert!(
        refused.reason.contains(&CallError::InvalidHandle.to_string()),
        "{refused:?}"
    );
    assert_eq!(here.block_on(count_full.ask(Count)).unwrap(), Ok(Ok(1)));
    here.remove(empty_owner);
    here.remove(full_owner);
    here.run_until_settled(2_000);
    for (what, count) in [("empty", count_empty), ("with a member", count_full)] {
        let counted = here.block_on(count.ask(Count)).unwrap().unwrap();
        assert!(matches!(counted, Err(CallError::Gone(_))), "{what}: {counted:?}");
    }
    let sys = here.host_system().sys_key();
    {
        let _in_the_other = enter_sys(elsewhere.host_system().sys_key());
        let other = resolve_family_handle(FamilyHandleId { sys, fam: 1 }).err();
        assert!(matches!(other, Some(CallError::InvalidHandle)), "{other:?}");
    }
    let made_up = resolve_family_handle(FamilyHandleId { sys, fam: 999_999_999 }).err();
    assert!(matches!(made_up, Some(CallError::InvalidHandle)), "{made_up:?}");
}
