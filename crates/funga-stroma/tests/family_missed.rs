//! A watch that fell too far behind says so, even when everything it missed came and went again.
use funga_stroma::{
    CallError, FamilyRead, FamilySlot, In, Key, Message, Plugin, RangeWatch, Reply, Runtime, Setup, SetupError, State,
    To,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "family_missed/Row@1", key = String)]
struct Row(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "family_missed/Edit@1", key = (), reply = Result<(), CallError>)]
struct Edit(String, Option<u64>);

fn edit(m: In<Edit>, rows: FamilySlot<Row>) -> Reply<Result<(), CallError>> {
    let Edit(k, to) = m.into_inner();
    Reply(match to {
        Some(n) => rows.put(k, Row(n)),
        None => rows.remove(k),
    })
}

struct Owner;
impl Plugin for Owner {
    type Face = (To<Edit>, FamilyRead<Row>);
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let rows = s.family_slot::<Row>("rows");
        let ask = s.message::<Edit>(());
        s.actor(edit, (ask, rows));
        Ok((ask, rows.read_only()))
    }
}

struct Rig {
    rt: Runtime,
    edit: To<Edit>,
    rows: FamilyRead<Row>,
}
impl Rig {
    fn new() -> Rig {
        let rt = Runtime::stepped(31);
        let (_, (edit, rows)) = rt.add(Owner, ()).unwrap();
        let rig = Rig { rt, edit, rows };
        rig.put("stays", 1);
        rig
    }
    fn put(&self, k: &str, n: u64) {
        let (edit, m) = (self.edit, Edit(k.into(), Some(n)));
        self.rt
            .block_on(async move { edit.ask(m).await })
            .unwrap()
            .unwrap()
            .unwrap();
    }
    /// `n` members come and go, two changes each.
    fn come_and_go(&self, n: u64) {
        let edit = self.edit;
        let all = async move {
            for i in 0..n {
                edit.ask(Edit("guest".into(), Some(i))).await.unwrap().unwrap();
                edit.ask(Edit("guest".into(), None)).await.unwrap().unwrap();
            }
        };
        self.rt.block_on(all).unwrap();
    }
    fn watch(&self) -> RangeWatch<Row> {
        self.rows.watch_range(..).unwrap()
    }
}

#[test]
fn a_watch_that_missed_changes_is_not_empty() {
    let rig = Rig::new();
    let mut watch = rig.watch();
    rig.come_and_go(10);
    let few = watch.try_recv();
    assert!(!few.missed() && few.len() == 20, "{few:?}");
    assert!(watch.try_recv().is_empty());

    rig.come_and_go(2_100);
    let many = watch.try_recv();
    assert!(many.missed() && !many.is_empty(), "{many:?}");
    assert_eq!(
        many.iter().map(|c| c.key.as_str()).collect::<Vec<_>>(),
        ["stays"],
        "who is there now"
    );
    let after = watch.try_recv();
    assert!(after.is_empty() && !after.missed(), "said once: {after:?}");
}

/// The family is as it was, there is no key to name, and still something happened in the watched range.
#[test]
fn a_watcher_is_woken_when_all_it_missed_is_gone_again() {
    let rig = Rig::new();
    let mut watch = rig.rows.watch_range("guest".to_string()..="guest".to_string()).unwrap();
    rig.come_and_go(2_100);
    let woken = Arc::new(AtomicBool::new(false));
    let w = woken.clone();
    rig.rt.spawn_background("watcher", async move {
        let got = watch.next().await;
        assert!(got.missed(), "{got:?}");
        assert_eq!(got.len(), 0, "{got:?}");
        w.store(true, Ordering::SeqCst);
        // And only once: then it waits again.
        watch.next().await;
        w.store(false, Ordering::SeqCst);
    });
    rig.rt.advance_by(Duration::from_millis(5), 100_000);
    assert!(woken.load(Ordering::SeqCst), "not woken");
    rig.put("other", 1);
    rig.rt.advance_by(Duration::from_millis(5), 100_000);
    assert!(woken.load(Ordering::SeqCst), "woken for nothing");
}
