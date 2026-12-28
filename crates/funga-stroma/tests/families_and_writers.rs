//! Family slots as handler inputs, scoped isolation, single-writer enforcement,
//! 0xFF-leading keys, and `for_each_in` teardown without orphans.

use funga_stroma::{
    CallError, Config, FamilyChangeKind, FamilyRead, FamilySlot, In, Key, Local, LogRead, LogSlot, Message, Out,
    Plugin, Read, RefusalReason, Reply, Runtime, Setup, SetupError, State, StateSlot, To, ToFamily, Watch, WatchFamily,
    Window, local_with,
};
use std::collections::BTreeSet;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

// Family as handler input, concurrent writes, RangeWatch, ToFamily, and sibling scope isolation

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "board/Card@1", key = String)]
struct BoardCard {
    title: String,
    score: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "board/Cmd@1", reply = Result<(), CallError>)]
enum BoardCmd {
    Put(String, String, u32),
    Remove(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "board/Query@1", reply = Vec<(String, BoardCard)>)]
enum BoardQuery {
    Range(String, String),
    Before(String, usize),
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "board/CardPing@1", key = String, reply = String)]
struct CardPing(u32);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "board/KeyIndex@1")]
struct KeyIndex {
    keys: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "board/PingKey@1", reply = Result<String, CallError>)]
struct PingKey {
    key: String,
    n: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "board/RowSummary@1", key = String)]
struct RowSummary(String);

#[derive(Clone)]
struct BoardFace {
    cards: FamilyRead<BoardCard>,
    cmd: To<BoardCmd>,
    query: To<BoardQuery>,
    ping_key: To<PingKey>,
    index: Read<KeyIndex>,
}

fn board_on_cmd(m: In<BoardCmd>, fam: FamilySlot<BoardCard>) -> Reply<Result<(), CallError>> {
    let r = match m.into_inner() {
        BoardCmd::Put(k, title, score) => fam.put(k, BoardCard { title, score }),
        BoardCmd::Remove(k) => fam.remove(k).map(|_| ()),
    };
    Reply(r)
}

async fn board_on_query(m: In<BoardQuery>, fam: FamilyRead<BoardCard>) -> Reply<Vec<(String, BoardCard)>> {
    let res = match m.into_inner() {
        BoardQuery::Range(lo, hi) => fam.range_values_limited(lo..=hi, 1024).await,
        BoardQuery::Before(k, lim) => fam.range_values_before(&k, lim).await,
    };
    Reply(res)
}

fn board_parent_index(_w: WatchFamily<BoardCard>, win: Window<BoardCard>) -> Out<KeyIndex> {
    let keys: Vec<String> = win.rows().iter().map(|(k, _)| k.clone()).collect();
    Out(KeyIndex { keys })
}

fn card_row_summary(card: Watch<BoardCard>, board_label: Config<String>) -> Out<RowSummary> {
    Out(RowSummary(format!("{}:{}:{}", *board_label, card.title, card.score)))
}

fn card_on_ping(m: In<CardPing>, card: funga_stroma::Dep<BoardCard>) -> Reply<String> {
    Reply(format!("{}#{}", card.title, m.0))
}

async fn board_ping_by_key(m: In<PingKey>, to_fam: ToFamily<CardPing>) -> Reply<Result<String, CallError>> {
    Reply(to_fam.ask(&m.key, CardPing(m.n)).await)
}

struct BoardPlugin {
    label: String,
    mounted_children: Arc<parking_lot::Mutex<Vec<String>>>,
}

impl Plugin for BoardPlugin {
    type Face = BoardFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<BoardFace, SetupError> {
        let fam = s.family_slot::<BoardCard>(&key);
        let fam_rd = fam.read_only();
        let cmd = s.message::<BoardCmd>(&key);
        let query = s.message::<BoardQuery>(&key);
        let ping_fam = s.to_family_in::<CardPing>(&key);
        let ping_key = s.message::<PingKey>(&key);
        let idx = s.state::<KeyIndex>(&key);

        let win_h = s.window_head(fam_rd, 256);
        s.actor(board_on_cmd, (cmd, fam));
        s.actor(board_on_query, (query, fam_rd));
        s.actor_to(board_parent_index, (fam_rd, win_h), idx);
        s.actor(board_ping_by_key, (ping_key, ping_fam));

        let label = self.label.clone();
        let mounted = self.mounted_children.clone();
        let board_scope = key.clone();
        s.for_each_in(fam_rd, move |k: String, card_rd: Read<BoardCard>, sub: &mut Setup| {
            mounted.lock().push(k.clone());
            let row_summary = sub.private_state::<RowSummary>(&k);
            sub.actor_to(card_row_summary, (card_rd, label.clone()), row_summary);
            let card_ping = sub.message_in::<CardPing>(&board_scope, k);
            sub.actor(card_on_ping, (card_ping, card_rd));
            Ok(())
        });

        Ok(BoardFace {
            cards: fam_rd,
            cmd,
            query,
            ping_key,
            index: idx.read_only(),
        })
    }
}

struct RogueFamilyClaimPlugin;
impl Plugin for RogueFamilyClaimPlugin {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let _stolen = s.family_slot::<BoardCard>(&key);
        Ok(())
    }
}

struct RogueSmuggledFamilyWriter(FamilySlot<BoardCard>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "board/RogueWrite@1", key = (), reply = Result<(), CallError>)]
struct RogueFamWrite;

fn rogue_fam_write(_: In<RogueFamWrite>, stolen: Local<FamilySlot<BoardCard>>) -> Reply<Result<(), CallError>> {
    Reply(stolen.put(
        "hacked",
        BoardCard {
            title: "bad".into(),
            score: 999,
        },
    ))
}

impl Plugin for RogueSmuggledFamilyWriter {
    type Face = To<RogueFamWrite>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<To<RogueFamWrite>, SetupError> {
        let m = s.message::<RogueFamWrite>(());
        let slot = self.0;
        s.actor(rogue_fam_write, (m, local_with(move || slot)));
        Ok(m)
    }
}

#[test]
fn family_handler_writes_range_queries_and_sibling_scope_isolation() {
    let rt = Runtime::builder().native_workers(4).module_workers(0).build();
    let mounted_a = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let mounted_b = Arc::new(parking_lot::Mutex::new(Vec::new()));

    let (ha, ba) = rt
        .add(
            BoardPlugin {
                label: "A".into(),
                mounted_children: mounted_a.clone(),
            },
            "board-a",
        )
        .expect("mount board-a");
    let (hb, bb) = rt
        .add(
            BoardPlugin {
                label: "B".into(),
                mounted_children: mounted_b.clone(),
            },
            "board-b",
        )
        .expect("mount board-b");

    // Non-declaring plugin cannot declare a second writer on board-a's family.
    let rogue_err = rt.add(RogueFamilyClaimPlugin, "board-a");
    assert!(
        rogue_err.is_err(),
        "duplicate writer plugin on scoped family must fail setup"
    );

    // Concurrent multi-writer burst on board-a with RangeWatch observes every insert.
    let mut rw_a = ba.cards.watch_range("".to_string()..).expect("watch_range board-a");
    let mut rw_b = bb.cards.watch_range("".to_string()..).expect("watch_range board-b");

    const THREADS: usize = 4;
    const PER_THREAD: usize = 25;
    let bar = Arc::new(Barrier::new(THREADS));
    let mut jhs = Vec::new();
    for t in 0..THREADS {
        let cmd = ba.cmd;
        let bar_c = bar.clone();
        let rt_c = rt.clone();
        jhs.push(std::thread::spawn(move || {
            bar_c.wait();
            for i in 0..PER_THREAD {
                let k = format!("k{t:02}-{i:02}");
                let res = rt_c
                    .block_on(cmd.ask(BoardCmd::Put(k, format!("card-{t}-{i}"), (t * 100 + i) as u32)))
                    .unwrap()
                    .unwrap();
                assert!(res.is_ok());
            }
        }));
    }
    for jh in jhs {
        jh.join().expect("writer joined");
    }

    let total = THREADS * PER_THREAD;
    assert_eq!(
        rt.family_keys(ba.cards).len(),
        total,
        "no lost updates across concurrent FamilySlot puts"
    );
    let mut seen_ins = BTreeSet::new();
    for ev in rw_a.try_recv() {
        if ev.kind == FamilyChangeKind::Inserted {
            seen_ins.insert(ev.key);
        }
    }
    assert_eq!(
        seen_ins.len(),
        total,
        "RangeWatch observed all {total} inserts with no drops"
    );

    // Sibling board-b stayed completely isolated.
    assert!(
        rt.family_keys(bb.cards).is_empty(),
        "board-b must remain isolated from board-a puts"
    );
    assert!(
        rw_b.try_recv().is_empty(),
        "board-b RangeWatch must see zero board-a events"
    );
    assert!(
        mounted_b.lock().is_empty(),
        "board-b for_each_in must mount zero board-a children"
    );

    // Isolation holds in reverse too.
    rt.block_on(bb.cmd.ask(BoardCmd::Put("b-only".into(), "Beta".into(), 7)))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(rt.family_keys(bb.cards), vec!["b-only".to_string()]);
    assert!(!rt.family_keys(ba.cards).contains(&"b-only".to_string()));

    // Handler reading range_values and range_values_before via FamilyRead input.
    let rng = rt
        .block_on(ba.query.ask(BoardQuery::Range("k01-00".into(), "k01-04".into())))
        .unwrap()
        .unwrap();
    assert_eq!(rng.len(), 5);
    let before = rt
        .block_on(ba.query.ask(BoardQuery::Before("k00-05".into(), 3)))
        .unwrap()
        .unwrap();
    assert_eq!(before.len(), 3);
    assert_eq!(before[0].0, "k00-02");
    assert_eq!(before[2].0, "k00-04");

    // Wait for for_each_in child actor to mount, then route by key via ToFamily.
    let dl = Instant::now() + Duration::from_secs(10);
    while rt
        .block_on(bb.ping_key.ask(PingKey {
            key: "b-only".into(),
            n: 42,
        }))
        .unwrap()
        .unwrap()
        .is_err()
    {
        assert!(Instant::now() < dl, "for_each_in child for b-only never registered");
        std::thread::sleep(Duration::from_millis(5));
    }
    let ping_b = rt
        .block_on(bb.ping_key.ask(PingKey {
            key: "b-only".into(),
            n: 99,
        }))
        .unwrap()
        .unwrap()
        .expect("ToFamily ping on board-b");
    assert_eq!(ping_b, "Beta#99");

    // WatchFamily + Window parent index on board-b observes plain key "b-only".
    let dl_v = Instant::now() + Duration::from_secs(10);
    loop {
        let keys = bb.index.get().unwrap().map(|i| i.keys).unwrap_or_default();
        if keys == vec!["b-only".to_string()] {
            break;
        }
        assert!(
            Instant::now() < dl_v,
            "board-b WatchFamily index did not observe b-only: {keys:?}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }

    // Remove key from board-a via FamilySlot param.
    rt.block_on(ba.cmd.ask(BoardCmd::Remove("k00-00".into())))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(rt.family_keys(ba.cards).len(), total - 1);
    assert!(
        rw_a.try_recv()
            .iter()
            .any(|e| e.key == "k00-00" && e.kind == FamilyChangeKind::Removed),
        "RangeWatch must report Removed"
    );

    // Smuggled FamilySlot from another plugin scope is refused at write time.
    struct ExportRawFam;
    impl Plugin for ExportRawFam {
        type Face = FamilySlot<BoardCard>;
        fn build(self, key: Key, s: &mut Setup) -> Result<FamilySlot<BoardCard>, SetupError> {
            Ok(s.family_slot::<BoardCard>(&key))
        }
    }
    let (h_own, owned_fam) = rt.add(ExportRawFam, "board-c").expect("board-c");
    let (h_rogue, rogue_to) = rt.add(RogueSmuggledFamilyWriter(owned_fam), ()).expect("rogue");
    let smuggle_res = rt.block_on(rogue_to.ask(RogueFamWrite)).unwrap().unwrap();
    assert!(
        matches!(smuggle_res, Err(CallError::Refused(ref r)) if r.reason == RefusalReason::NotOwner),
        "non-declaring plugin writing smuggled FamilySlot must be refused with NotOwner, got {smuggle_res:?}"
    );
    assert!(rt.family_keys(owned_fam.read_only()).is_empty());

    rt.remove(h_rogue);
    rt.remove(h_own);
    rt.remove(hb);
    rt.remove(ha);
    assert_eq!(rt.check_invariants(), Vec::<String>::new());
    rt.shutdown();
}

// Host-enforced single-writer closing Local<StateSlot> smuggling

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "sw/Counter@1", key = ())]
struct SwCounter(u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "sw/SmuggleSave@1", reply = Result<(), CallError>)]
struct SmuggleSave(u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "sw/LegitInc@1", key = (), reply = u32)]
struct LegitInc(u32);

fn sw_smuggled_actor(m: In<SmuggleSave>, slot: Local<StateSlot<SwCounter>>) -> Reply<Result<(), CallError>> {
    Reply(slot.publish(SwCounter(m.0)))
}

fn sw_legit_inc(m: In<LegitInc>, st: &mut SwCounter) -> Reply<u32> {
    st.0 += m.0;
    Reply(st.0)
}

#[test]
fn single_writer_refuses_smuggled_and_external_state_publishes() {
    struct SmugglePlugin;
    struct SmuggleFace {
        slot: StateSlot<SwCounter>,
        writer_a: To<SmuggleSave>,
        writer_b: To<SmuggleSave>,
    }
    impl Plugin for SmugglePlugin {
        type Face = SmuggleFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<SmuggleFace, SetupError> {
            let slot = s.state_with((), SwCounter(0));
            let writer_a = s.message::<SmuggleSave>("a");
            let writer_b = s.message::<SmuggleSave>("b");
            s.actor(sw_smuggled_actor, (writer_a, local_with(move || slot)));
            s.actor(sw_smuggled_actor, (writer_b, local_with(move || slot)));
            Ok(SmuggleFace {
                slot,
                writer_a,
                writer_b,
            })
        }
    }

    let rt = Runtime::builder().native_workers(4).module_workers(0).build();
    let (h, f) = rt.add(SmugglePlugin, ()).expect("mount SmugglePlugin");

    // 21 concurrent saves across two actors are all refused with NotOwner.
    let bar = Arc::new(Barrier::new(21));
    let mut jhs = Vec::new();
    for i in 0..21u32 {
        let target = if i % 2 == 0 { f.writer_a } else { f.writer_b };
        let bar_c = bar.clone();
        let rt_c = rt.clone();
        jhs.push(std::thread::spawn(move || {
            bar_c.wait();
            rt_c.block_on(target.ask(SmuggleSave(i + 1))).unwrap().unwrap()
        }));
    }
    for (i, jh) in jhs.into_iter().enumerate() {
        let r = jh.join().unwrap();
        assert!(
            matches!(r, Err(CallError::Refused(ref rf)) if rf.reason == RefusalReason::NotOwner),
            "smuggled write #{i} must be refused with NotOwner, got {r:?}"
        );
    }
    assert_eq!(f.slot.get().unwrap(), Some(SwCounter(0)), "no unauthorized mutations");

    // External publish outside Plugin::build to a producerless slot is also refused.
    let ext_unclaimed = f.slot.publish(SwCounter(123));
    assert!(
        matches!(ext_unclaimed, Err(CallError::Refused(ref rf)) if rf.reason == RefusalReason::NotOwner),
        "external publish to producerless slot outside Plugin::build must get NotOwner, got {ext_unclaimed:?}"
    );
    assert_eq!(f.slot.get().unwrap(), Some(SwCounter(0)));
    rt.remove(h);

    // A slot with a group producer refuses both a rogue actor and an external publish.
    struct OwnedSmugglePlugin;
    struct OwnedFace {
        slot: StateSlot<SwCounter>,
        legit: To<LegitInc>,
        rogue: To<SmuggleSave>,
    }
    impl Plugin for OwnedSmugglePlugin {
        type Face = OwnedFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<OwnedFace, SetupError> {
            let slot = s.state_with((), SwCounter(10));
            let legit = s.message::<LegitInc>(());
            let rogue = s.message::<SmuggleSave>("rogue");
            s.group(slot).on(legit, sw_legit_inc);
            s.actor(sw_smuggled_actor, (rogue, local_with(move || slot)));
            Ok(OwnedFace { slot, legit, rogue })
        }
    }
    let (h2, f2) = rt.add(OwnedSmugglePlugin, ()).expect("mount OwnedSmugglePlugin");
    assert_eq!(rt.block_on(f2.legit.ask(LegitInc(5))).unwrap().unwrap(), 15);
    let rogue_res = rt.block_on(f2.rogue.ask(SmuggleSave(999))).unwrap().unwrap();
    assert!(
        matches!(rogue_res, Err(CallError::Refused(ref rf)) if rf.reason == RefusalReason::NotOwner),
        "rogue actor stealing group-owned StateSlot must get NotOwner, got {rogue_res:?}"
    );
    let ext_res = f2.slot.publish(SwCounter(888));
    assert!(
        matches!(ext_res, Err(CallError::Refused(ref rf)) if rf.reason == RefusalReason::NotOwner),
        "external publish to slot with live producer must get NotOwner, got {ext_res:?}"
    );
    assert_eq!(f2.slot.get().unwrap(), Some(SwCounter(15)));

    rt.remove(h2);
    assert!(rt.check_invariants().is_empty());
    rt.shutdown();
}

// Family non-aliasing against ordinary state and single-writer actor enforcement

#[test]
fn family_slot_does_not_alias_ordinary_state_and_enforces_single_writer_actor() {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
    #[state(name = "alias/Target@1", key = ())]
    struct TargetState(u32);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "alias/SetTarget@1", key = (), reply = u32)]
    struct SetTarget(u32);

    fn on_set_target(m: In<SetTarget>, st: &mut TargetState) -> Reply<u32> {
        st.0 = m.0;
        Reply(st.0)
    }

    struct TargetPlugin;
    struct TargetFace {
        rd: Read<TargetState>,
        set: To<SetTarget>,
    }
    impl Plugin for TargetPlugin {
        type Face = TargetFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<TargetFace, SetupError> {
            let st = s.state_with((), TargetState(42));
            let set = s.message::<SetTarget>(());
            s.group(st).on(set, on_set_target);
            Ok(TargetFace {
                rd: st.read_only(),
                set,
            })
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "alias/Cmd@1", key = (), reply = Result<bool, CallError>)]
    enum AliasCmd {
        Put(u32),
        Remove,
    }
    fn on_alias(m: In<AliasCmd>, fam: FamilySlot<TargetState>) -> Reply<Result<bool, CallError>> {
        let r = match m.into_inner() {
            AliasCmd::Put(v) => fam.put((), TargetState(v)).map(|()| true),
            AliasCmd::Remove => fam.remove(()).map(|()| true),
        };
        Reply(r)
    }
    struct AliasPlugin;
    impl Plugin for AliasPlugin {
        type Face = To<AliasCmd>;
        fn build(self, _k: Key, s: &mut Setup) -> Result<To<AliasCmd>, SetupError> {
            let fam = s.family_slot::<TargetState>(());
            let cmd = s.message::<AliasCmd>(());
            s.actor(on_alias, (cmd, fam));
            Ok(cmd)
        }
    }

    {
        let rt = Runtime::stepped(9001);
        let (h_tgt, tgt) = rt.add(TargetPlugin, ()).expect("TargetPlugin");
        let (h_alias, alias_cmd) = rt.add(AliasPlugin, ()).expect("AliasPlugin");

        let _ = rt.block_on(alias_cmd.ask(AliasCmd::Put(999))).unwrap().unwrap();
        assert_eq!(
            tgt.rd.get().unwrap(),
            Some(TargetState(42)),
            "FamilySlot::put must not overwrite another plugin's ordinary state"
        );
        let _ = rt.block_on(alias_cmd.ask(AliasCmd::Remove)).unwrap().unwrap();
        assert_eq!(
            tgt.rd.get().unwrap(),
            Some(TargetState(42)),
            "FamilySlot::remove must not delete another plugin's ordinary state"
        );
        assert_eq!(rt.block_on(tgt.set.ask(SetTarget(43))).unwrap().unwrap(), 43);
        assert_eq!(tgt.rd.get().unwrap(), Some(TargetState(43)));

        rt.remove(h_alias);
        rt.remove(h_tgt);
        assert!(rt.run_until_settled(500).is_settled());
        assert!(rt.check_invariants().is_empty());
    }

    // Single-writer actor enforcement: two actors in one plugin sharing FamilySlot
    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "fam-sw/Card@1", key = String)]
    struct SwCard(u32);

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "fam-sw/IncA@1", key = (), reply = Result<u32, CallError>)]
    struct SwIncA(String);

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "fam-sw/IncB@1", key = (), reply = Result<u32, CallError>)]
    struct SwIncB(String);

    async fn writer_a(m: In<SwIncA>, fam: FamilySlot<SwCard>) -> Reply<Result<u32, CallError>> {
        let cur = fam
            .read_only()
            .try_get(m.0.as_str())
            .await
            .ok()
            .flatten()
            .map(|c| c.0)
            .unwrap_or(0);
        let next = cur + 1;
        Reply(fam.put(m.0.clone(), SwCard(next)).map(|()| next))
    }
    async fn writer_b(m: In<SwIncB>, fam: FamilySlot<SwCard>) -> Reply<Result<u32, CallError>> {
        let cur = fam
            .read_only()
            .try_get(m.0.as_str())
            .await
            .ok()
            .flatten()
            .map(|c| c.0)
            .unwrap_or(0);
        let next = cur + 1;
        Reply(fam.put(m.0.clone(), SwCard(next)).map(|()| next))
    }
    fn smuggled_b(m: In<SwIncB>, fam: Local<FamilySlot<SwCard>>) -> Reply<Result<u32, CallError>> {
        Reply(fam.put(m.0.clone(), SwCard(777)).map(|()| 777))
    }

    struct TwoActorsOneFamilyPlugin;
    impl Plugin for TwoActorsOneFamilyPlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let fam = s.family_slot::<SwCard>("shared");
            let a = s.message::<SwIncA>(());
            let b = s.message::<SwIncB>(());
            s.actor(writer_a, (a, fam));
            s.actor(writer_b, (b, fam));
            Ok(())
        }
    }

    struct SmuggledPeerActorInSamePlugin;
    struct SmuggledPeerFace {
        a: To<SwIncA>,
        b: To<SwIncB>,
        rd: FamilyRead<SwCard>,
    }
    impl Plugin for SmuggledPeerActorInSamePlugin {
        type Face = SmuggledPeerFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<SmuggledPeerFace, SetupError> {
            let fam = s.family_slot::<SwCard>("smuggle");
            let a = s.message::<SwIncA>(());
            let b = s.message::<SwIncB>(());
            s.actor(writer_a, (a, fam));
            s.actor(smuggled_b, (b, local_with(move || fam)));
            Ok(SmuggledPeerFace {
                a,
                b,
                rd: fam.read_only(),
            })
        }
    }

    {
        let rt = Runtime::builder().native_workers(4).module_workers(0).build();
        let dual_res = rt.add(TwoActorsOneFamilyPlugin, ());
        assert!(
            dual_res.is_err(),
            "two actors in one plugin taking the same FamilySlot must fail setup"
        );

        let (h_sm, sm) = rt
            .add(SmuggledPeerActorInSamePlugin, ())
            .expect("SmuggledPeerActorInSamePlugin");
        assert_eq!(rt.block_on(sm.a.ask(SwIncA("k".into()))).unwrap().unwrap(), Ok(1));
        let bad = rt.block_on(sm.b.ask(SwIncB("k".into()))).unwrap().unwrap();
        assert!(
            matches!(bad, Err(CallError::Refused(ref r)) if r.reason == RefusalReason::NotOwner),
            "peer actor smuggling FamilySlot must be refused NotOwner, got {bad:?}"
        );
        assert_eq!(rt.try_family_get(sm.rd, "k"), Ok(Some(SwCard(1))));

        let bar = Arc::new(Barrier::new(4));
        let mut jhs = Vec::new();
        for _ in 0..4 {
            let rt_c = rt.clone();
            let a_c = sm.a;
            let bar_c = bar.clone();
            jhs.push(std::thread::spawn(move || {
                bar_c.wait();
                for _ in 0..10 {
                    assert!(rt_c.block_on(a_c.ask(SwIncA("k".into()))).unwrap().unwrap().is_ok());
                }
            }));
        }
        for jh in jhs {
            jh.join().unwrap();
        }
        assert_eq!(rt.try_family_get(sm.rd, "k"), Ok(Some(SwCard(41))));

        rt.remove(h_sm);
        assert!(rt.check_invariants().is_empty());
        rt.shutdown();
    }
}

// External and handler-spawned-thread FamilySlot and LogSlot writes are refused

#[test]
fn external_and_spawned_thread_family_and_log_writes_are_refused() {
    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "ext-w/Item@1", key = String)]
    struct ExtItem(String);

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "ext-w/Log@1", key = u64)]
    struct ExtLog(String);

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "ext-w/FamWrite@1", key = (), reply = Result<(), CallError>)]
    struct ExtFamWrite(String, String);

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "ext-w/LogWrite@1", key = (), reply = Result<u64, CallError>)]
    struct ExtLogWrite(String);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "ext-w/SpawnEscape@1", key = (), reply = Vec<bool>)]
    struct SpawnEscape;

    fn on_fam(m: In<ExtFamWrite>, fam: FamilySlot<ExtItem>) -> Reply<Result<(), CallError>> {
        let m = m.into_inner();
        Reply(fam.put(m.0, ExtItem(m.1)))
    }
    fn on_log(m: In<ExtLogWrite>, log: LogSlot<ExtLog>) -> Reply<Result<u64, CallError>> {
        Reply(log.append(ExtLog(m.into_inner().0)))
    }
    fn on_spawn_escape(
        _: In<SpawnEscape>,
        handles: Local<(FamilySlot<ExtItem>, LogSlot<ExtLog>)>,
        rt: Config<Runtime>,
    ) -> Reply<Vec<bool>> {
        let (fam, log) = *handles;
        let rt_c = (*rt).clone();
        // Raw OS thread spawned inside a handler runs with caller 0: all 5 write ops are refused.
        let jh = std::thread::spawn(move || {
            let r_put = matches!(
                fam.put("from-thread", ExtItem("bad".into())),
                Err(CallError::Refused(ref r)) if r.reason == RefusalReason::NotOwner
            );
            let r_rm = matches!(
                fam.remove("legit"),
                Err(CallError::Refused(ref r)) if r.reason == RefusalReason::NotOwner
            );
            let r_app = matches!(
                log.append(ExtLog("bad".into())),
                Err(CallError::Refused(ref r)) if r.reason == RefusalReason::NotOwner
            );
            let r_trim = matches!(
                rt_c.block_on(log.trim_before(99)).unwrap(),
                Err(CallError::Refused(ref r)) if r.reason == RefusalReason::NotOwner
            );
            let r_ret = matches!(
                rt_c.block_on(log.retain_last(0)).unwrap(),
                Err(CallError::Refused(ref r)) if r.reason == RefusalReason::NotOwner
            );
            vec![r_put, r_rm, r_app, r_trim, r_ret]
        });
        Reply(jh.join().expect("escaped thread joined"))
    }

    struct ExtWritePlugin(Runtime);
    struct ExtWriteFace {
        fam_cmd: To<ExtFamWrite>,
        log_cmd: To<ExtLogWrite>,
        escape: To<SpawnEscape>,
        fam: FamilySlot<ExtItem>,
        log: LogSlot<ExtLog>,
    }
    impl Plugin for ExtWritePlugin {
        type Face = ExtWriteFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<ExtWriteFace, SetupError> {
            let fam = s.family_slot::<ExtItem>("owned");
            let log = s.log_in::<ExtLog>("owned");
            let fam_cmd = s.message::<ExtFamWrite>(());
            let log_cmd = s.message::<ExtLogWrite>(());
            let escape = s.message::<SpawnEscape>(());
            s.actor(on_fam, (fam_cmd, fam));
            s.actor(on_log, (log_cmd, log));
            s.actor(on_spawn_escape, (escape, local_with(move || (fam, log)), self.0));
            Ok(ExtWriteFace {
                fam_cmd,
                log_cmd,
                escape,
                fam,
                log,
            })
        }
    }

    struct NoWriterPlugin;
    impl Plugin for NoWriterPlugin {
        type Face = (FamilySlot<ExtItem>, LogSlot<ExtLog>);
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            Ok((s.family_slot::<ExtItem>("nowriter"), s.log_in::<ExtLog>("nowriter")))
        }
    }

    let rt = Runtime::builder().native_workers(2).module_workers(0).build();
    let (h, f) = rt.add(ExtWritePlugin(rt.clone()), ()).expect("ExtWritePlugin");
    let (h_nw, (nw_fam, nw_log)) = rt.add(NoWriterPlugin, ()).expect("NoWriterPlugin");

    rt.block_on(f.fam_cmd.ask(ExtFamWrite("legit".into(), "ok".into())))
        .unwrap()
        .unwrap()
        .expect("legitimate family write");
    assert_eq!(
        rt.block_on(f.log_cmd.ask(ExtLogWrite("entry-1".into())))
            .unwrap()
            .unwrap()
            .expect("legitimate log append"),
        1
    );

    let assert_not_owner = |res: Result<(), CallError>, label: &str| {
        assert!(
            matches!(res, Err(CallError::Refused(ref r)) if r.reason == RefusalReason::NotOwner),
            "{label} must fail Refused(NotOwner), got {res:?}"
        );
    };
    assert_not_owner(f.fam.put("ext", ExtItem("bad".into())), "external FamilySlot::put");
    assert_not_owner(f.fam.remove("legit"), "external FamilySlot::remove");
    assert_not_owner(
        f.log.append(ExtLog("bad".into())).map(|_| ()),
        "external LogSlot::append",
    );
    assert_not_owner(
        rt.block_on(f.log.trim_before(99)).unwrap().map(|_| ()),
        "external LogSlot::trim_before",
    );
    assert_not_owner(
        rt.block_on(f.log.retain_last(0)).unwrap().map(|_| ()),
        "external LogSlot::retain_last",
    );

    assert_not_owner(nw_fam.put("ext", ExtItem("bad".into())), "producerless FamilySlot::put");
    assert_not_owner(nw_fam.remove("x"), "producerless FamilySlot::remove");
    assert_not_owner(
        nw_log.append(ExtLog("bad".into())).map(|_| ()),
        "producerless LogSlot::append",
    );
    assert_not_owner(
        rt.block_on(nw_log.trim_before(1)).unwrap().map(|_| ()),
        "producerless LogSlot::trim_before",
    );
    assert_not_owner(
        rt.block_on(nw_log.retain_last(0)).unwrap().map(|_| ()),
        "producerless LogSlot::retain_last",
    );

    let escaped = rt.block_on(f.escape.ask(SpawnEscape)).unwrap().unwrap();
    assert_eq!(escaped, vec![true, true, true, true, true]);

    assert_eq!(rt.family_keys(f.fam.read_only()), vec!["legit".to_string()]);
    assert_eq!(
        rt.try_family_get(f.fam.read_only(), "legit"),
        Ok(Some(ExtItem("ok".into())))
    );
    assert_eq!(rt.log_entries(f.log.read_only()), vec![(1, ExtLog("entry-1".into()))]);
    assert!(rt.family_keys(nw_fam.read_only()).is_empty());
    assert!(rt.log_entries(nw_log.read_only()).is_empty());

    rt.remove(h_nw);
    rt.remove(h);
    assert!(rt.check_invariants().is_empty());
    rt.shutdown();
}

// 0xFF-leading keys and 600 consecutive log appends

#[test]
fn leading_0xff_keys_and_six_hundred_log_appends_succeed() {
    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "keys/Log@1", key = u64)]
    struct SeqLog(u64);

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "keys/U64Fam@1", key = u64)]
    struct U64Val(u64);

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "keys/StrFam@1", key = String)]
    struct StrVal(String);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "keys/AppendLog@1", key = (), reply = Result<u64, CallError>)]
    struct AppendLog(u64);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "keys/PutU64@1", key = (), reply = Result<(), CallError>)]
    struct PutU64(u64, u64);

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "keys/StrCmd@1", key = (), reply = Result<bool, CallError>)]
    enum StrCmd {
        Put(String, String),
        Remove(String),
    }

    fn on_log(m: In<AppendLog>, log: LogSlot<SeqLog>) -> Reply<Result<u64, CallError>> {
        Reply(log.append(SeqLog(m.0)))
    }
    fn on_u64(m: In<PutU64>, fam: FamilySlot<U64Val>) -> Reply<Result<(), CallError>> {
        Reply(fam.put(m.0, U64Val(m.1)))
    }
    fn on_str(m: In<StrCmd>, fam: FamilySlot<StrVal>) -> Reply<Result<bool, CallError>> {
        let r = match m.into_inner() {
            StrCmd::Put(k, v) => fam.put(k, StrVal(v)).map(|()| true),
            StrCmd::Remove(k) => fam.remove(k).map(|()| true),
        };
        Reply(r)
    }

    struct KeyEdgePlugin;
    struct KeyEdgeFace {
        append: To<AppendLog>,
        log_rd: LogRead<SeqLog>,
        put_u64: To<PutU64>,
        u64_rd: FamilyRead<U64Val>,
        str_cmd: To<StrCmd>,
        str_rd: FamilyRead<StrVal>,
    }
    impl Plugin for KeyEdgePlugin {
        type Face = KeyEdgeFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<KeyEdgeFace, SetupError> {
            let log = s.log::<SeqLog>();
            let append = s.message::<AppendLog>(());
            s.actor(on_log, (append, log));

            let u64_fam = s.family_slot::<U64Val>(());
            let put_u64 = s.message::<PutU64>(());
            s.actor(on_u64, (put_u64, u64_fam));

            let str_fam = s.family_slot::<StrVal>(());
            let str_cmd = s.message::<StrCmd>(());
            s.actor(on_str, (str_cmd, str_fam));

            Ok(KeyEdgeFace {
                append,
                log_rd: log.read_only(),
                put_u64,
                u64_rd: u64_fam.read_only(),
                str_cmd,
                str_rd: str_fam.read_only(),
            })
        }
    }

    let rt = Runtime::stepped(9101);
    let (h, f) = rt.add(KeyEdgePlugin, ()).expect("KeyEdgePlugin");

    for expected in 1..=600u64 {
        let seq = rt
            .block_on(f.append.ask(AppendLog(expected * 10)))
            .unwrap()
            .unwrap()
            .unwrap_or_else(|e| panic!("LogSlot::append #{expected} failed: {e:?}"));
        assert_eq!(seq, expected);
    }
    assert_eq!(rt.log_entries(f.log_rd).len(), 600);
    assert_eq!(rt.block_on(f.log_rd.get(255)).unwrap(), Some(SeqLog(2550)));
    assert_eq!(rt.block_on(f.log_rd.get(511)).unwrap(), Some(SeqLog(5110)));

    for k in [255u64, 511u64, u64::MAX] {
        let v = k.wrapping_add(1);
        rt.block_on(f.put_u64.ask(PutU64(k, v)))
            .unwrap()
            .unwrap()
            .unwrap_or_else(|e| panic!("u64 key {k} failed: {e:?}"));
        assert_eq!(rt.family_get(f.u64_rd, k), Some(U64Val(v)));
    }

    let k255 = "k".repeat(255);
    let k511 = "m".repeat(511);
    rt.block_on(f.str_cmd.ask(StrCmd::Put(k255.clone(), "v255".into())))
        .unwrap()
        .unwrap()
        .expect("255-byte String key put must succeed");
    rt.block_on(f.str_cmd.ask(StrCmd::Put(k511.clone(), "v511".into())))
        .unwrap()
        .unwrap()
        .expect("511-byte String key put must succeed");
    assert_eq!(rt.family_get(f.str_rd, k255.as_str()), Some(StrVal("v255".into())));
    assert_eq!(rt.family_get(f.str_rd, k511.as_str()), Some(StrVal("v511".into())));
    assert_eq!(
        rt.block_on(f.str_cmd.ask(StrCmd::Remove(k255.clone())))
            .unwrap()
            .unwrap(),
        Ok(true)
    );
    assert_eq!(rt.family_get(f.str_rd, k255.as_str()), None);

    rt.remove(h);
    assert!(rt.run_until_settled(500).is_settled());
    assert!(rt.check_invariants().is_empty());
}

// for_each_in teardown under concurrent mount jitter leaves no orphans

#[test]
fn for_each_in_teardown_leaves_no_orphans() {
    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "teardown/Card@1", key = String)]
    struct TdCard(u32);

    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "teardown/View@1", key = String)]
    struct TdView(u32);

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "teardown/PutMany@1", key = (), reply = ())]
    struct PutMany(u32);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "teardown/Ping@1", key = String, reply = u32)]
    struct TdPing;

    fn on_put(m: In<PutMany>, fam: FamilySlot<TdCard>) -> Reply<()> {
        for i in 0..m.0 {
            let _ = fam.put(format!("k{i:03}"), TdCard(i));
        }
        Reply(())
    }
    fn on_ping(_: In<TdPing>, c: funga_stroma::Dep<TdCard>) -> Reply<u32> {
        Reply(c.0)
    }
    fn on_view(c: Watch<TdCard>) -> Out<TdView> {
        Out(TdView(c.0.wrapping_mul(2)))
    }

    struct TdBoard;
    impl Plugin for TdBoard {
        type Face = To<PutMany>;
        fn build(self, k: Key, s: &mut Setup) -> Result<To<PutMany>, SetupError> {
            let fam = s.family_slot::<TdCard>(&k);
            let put = s.message::<PutMany>(());
            s.actor(on_put, (put, fam));
            let scope = k.clone();
            s.for_each_in(
                fam.read_only(),
                move |key: String, rd: Read<TdCard>, sub: &mut Setup| {
                    let p = sub.message_in::<TdPing>(&scope, key.clone());
                    sub.actor(on_ping, (p, rd));
                    let v = sub.private_state::<TdView>(key);
                    sub.actor_to(on_view, rd, v);
                    Ok(())
                },
            );
            Ok(put)
        }
    }

    let rt = Runtime::builder().native_workers(4).module_workers(0).build();
    let base_scopes = rt.live_scope_count();
    assert_eq!(rt.live_actor_count(), 0);
    assert_eq!(rt.live_slot_count(), 0);

    for round in 0..200u32 {
        let (h, put) = rt.add(TdBoard, format!("b{round}")).expect("add TdBoard");
        rt.block_on(put.ask(PutMany(40))).unwrap().unwrap();
        let delay_us = u64::from(round % 6) * 400;
        if delay_us > 0 {
            std::thread::sleep(Duration::from_micros(delay_us));
        }
        rt.remove(h);

        let inv = rt.check_invariants();
        assert!(
            inv.is_empty(),
            "round {round} (delay={delay_us}us): invariant violation: {inv:?}"
        );
        assert_eq!(rt.live_actor_count(), 0, "round {round}: leaked live actors");
        assert_eq!(rt.live_scope_count(), base_scopes, "round {round}: leaked live scopes");
        assert_eq!(rt.live_slot_count(), 0, "round {round}: leaked live slots");
    }

    assert!(rt.check_invariants().is_empty());
    assert_eq!(rt.live_actor_count(), 0);
    assert_eq!(rt.live_scope_count(), base_scopes);
    assert_eq!(rt.live_slot_count(), 0);
    rt.shutdown();
}
