//! A module on every side of a handed-on request: it serves members (`hand_on/KeeperRead@1`, one
//! child for each row of its family), asks the native desk that hands on to them, and checks that
//! `hand_on` and `at_commit` are refused in a module with the reason.
use funga_stroma::{CallError, Ctx, FamilySlot, HandedOn, HandlerErr, In, Message, Reply, Setup, State, To, ToFamily};
use std::time::Duration;

/// `n` is given back; `crash`: trap instead of answering.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on/KeeperRead@1", key = String, reply = Seen)]
pub struct KeeperRead {
    pub n: u64,
    pub crash: bool,
}

/// What the member saw: who sent it.
#[derive(Debug, Clone, PartialEq, Eq, funga_stroma::Codec)]
pub struct Seen {
    pub n: u64,
    pub sender: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Row@1", key = String)]
pub struct Row(pub u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Served@1", key = ())]
pub struct Served(pub u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Child@1", key = String)]
pub struct Child(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/FamilyOp@1", key = (), reply = Result<Option<u64>, CallError>)]
pub enum FamilyOp {
    Ask {
        id: String,
        n: u64,
    },
    AskTimeout {
        id: String,
        n: u64,
        ms: u64,
        still_do: bool,
    },
    TrySendDynamic {
        id: String,
        n: u64,
    },
    TrySend {
        id: String,
        n: u64,
    },
    TargetAsk {
        id: String,
        n: u64,
    },
    PutAndSend {
        id: String,
        n: u64,
    },
    PutRemoveAsk {
        id: String,
        n: u64,
    },
    PutAndAsk {
        id: String,
        n: u64,
    },
    PutSendAwaitDesk {
        id: String,
        n: u64,
        rollback: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/PeerFamilyOp@1", key = (), reply = Result<Option<u64>, CallError>)]
pub enum PeerFamilyOp {
    Ask {
        id: String,
        n: u64,
    },
    AskTimeout {
        id: String,
        n: u64,
        ms: u64,
        still_do: bool,
    },
    TrySendDynamic {
        id: String,
        n: u64,
    },
    TrySend {
        id: String,
        n: u64,
    },
    TargetAsk {
        id: String,
        n: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Edit@1", key = (), reply = ())]
pub struct Edit {
    pub id: String,
    pub there: bool,
}

/// The desk, a native plugin of the test.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hand_on/Read@1", key = (), reply = Seen)]
pub struct DeskRead {
    pub id: String,
    pub n: u64,
    pub crash: bool,
}

/// Ask the desk from inside this module, for `limit_ms`; `still_do`: past it the request is still done.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/AskDesk@1", key = (), reply = Result<Seen, CallError>)]
pub struct AskDesk {
    pub read: String,
    pub n: u64,
    pub limit_ms: u64,
    pub still_do: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/HandOn@1", key = (), reply = Seen)]
pub struct HandOn(pub String);

/// Calls `funga_stroma::at_commit` in a module, and reports whether its callback ran.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/AtCommit@1", key = (), reply = (Result<(), CallError>, bool))]
pub struct AtCommit;

fn on_edit(m: In<Edit>, _: &mut Served, rows: FamilySlot<Row>) -> Result<(), CallError> {
    let e = m.into_inner();
    if e.there {
        rows.put(e.id, Row(0))
    } else {
        rows.remove(e.id)
    }
}

fn keep(m: In<KeeperRead>, st: &mut Child, ctx: Ctx) -> Reply<Seen> {
    st.0 += 1;
    if m.crash {
        #[cfg(target_arch = "wasm32")]
        core::arch::wasm32::unreachable();
    }
    Reply(Seen {
        n: m.n,
        sender: ctx.sender_module_name(),
    })
}

async fn on_family_op(
    m: In<FamilyOp>,
    st: &mut Served,
    rows: FamilySlot<Row>,
    keepers: ToFamily<KeeperRead>,
    desk: To<DeskRead>,
) -> Result<Reply<Result<Option<u64>, CallError>>, HandlerErr> {
    st.0 += 1;
    let res = match m.into_inner() {
        FamilyOp::Ask { id, n } => keepers.ask(id, KeeperRead { n, crash: false }).await.map(|s| Some(s.n)),
        FamilyOp::AskTimeout { id, n, ms, still_do } => {
            let d = Duration::from_millis(ms);
            let r = if still_do {
                keepers
                    .ask_timeout_still_do(id, KeeperRead { n, crash: false }, d)
                    .await
            } else {
                keepers.ask_timeout(id, KeeperRead { n, crash: false }, d).await
            };
            r.map(|s| Some(s.n))
        }
        FamilyOp::TrySendDynamic { id, n } => keepers
            .try_send_dynamic(id, KeeperRead { n, crash: false })
            .await
            .map(|()| None),
        FamilyOp::TrySend { id, n } => keepers.try_send(id, KeeperRead { n, crash: false }).map(|()| None),
        FamilyOp::TargetAsk { id, n } => match keepers.target(id) {
            Ok(to) => to.ask(KeeperRead { n, crash: false }).await.map(|s| Some(s.n)),
            Err(e) => Err(e),
        },
        FamilyOp::PutAndSend { id, n } => {
            rows.put(id.clone(), Row(n))?;
            keepers
                .try_send_dynamic(id, KeeperRead { n, crash: false })
                .await
                .map(|()| None)
        }
        FamilyOp::PutRemoveAsk { id, n } => {
            rows.put(id.clone(), Row(n))?;
            rows.remove(id.clone())?;
            keepers.ask(id, KeeperRead { n, crash: false }).await.map(|s| Some(s.n))
        }
        FamilyOp::PutAndAsk { id, n } => {
            rows.put(id.clone(), Row(n))?;
            keepers.ask(id, KeeperRead { n, crash: false }).await.map(|s| Some(s.n))
        }
        FamilyOp::PutSendAwaitDesk { id, n, rollback } => {
            rows.put(id.clone(), Row(n))?;
            let r = keepers
                .try_send_dynamic(id.clone(), KeeperRead { n, crash: false })
                .await
                .map(|()| None);
            let _ = desk.ask(DeskRead { id, n, crash: false }).await;
            if rollback {
                return Err(HandlerErr::Text("guest rollback".into()));
            }
            r
        }
    };
    Ok(Reply(res))
}

async fn on_peer_family_op(
    m: In<PeerFamilyOp>,
    keepers: ToFamily<KeeperRead>,
) -> Reply<Result<Option<u64>, CallError>> {
    let res = match m.into_inner() {
        PeerFamilyOp::Ask { id, n } => keepers.ask(id, KeeperRead { n, crash: false }).await.map(|s| Some(s.n)),
        PeerFamilyOp::AskTimeout { id, n, ms, still_do } => {
            let d = Duration::from_millis(ms);
            let r = if still_do {
                keepers
                    .ask_timeout_still_do(id, KeeperRead { n, crash: false }, d)
                    .await
            } else {
                keepers.ask_timeout(id, KeeperRead { n, crash: false }, d).await
            };
            r.map(|s| Some(s.n))
        }
        PeerFamilyOp::TrySendDynamic { id, n } => keepers
            .try_send_dynamic(id, KeeperRead { n, crash: false })
            .await
            .map(|()| None),
        PeerFamilyOp::TrySend { id, n } => keepers.try_send(id, KeeperRead { n, crash: false }).map(|()| None),
        PeerFamilyOp::TargetAsk { id, n } => match keepers.target(id) {
            Ok(to) => to.ask(KeeperRead { n, crash: false }).await.map(|s| Some(s.n)),
            Err(e) => Err(e),
        },
    };
    Reply(res)
}

async fn ask_desk(m: In<AskDesk>, desk: To<DeskRead>) -> Reply<Result<Seen, CallError>> {
    let a = m.into_inner();
    let read = DeskRead {
        id: a.read,
        n: a.n,
        crash: false,
    };
    let limit = Duration::from_millis(a.limit_ms);
    Reply(if a.still_do {
        desk.ask_timeout_still_do(read, limit).await
    } else {
        desk.ask_timeout(read, limit).await
    })
}

fn hand_on(m: In<HandOn>, keepers: ToFamily<KeeperRead>) -> Result<HandedOn<Seen>, HandlerErr> {
    let (to, asker) = m.into_parts();
    keepers.hand_on(to.0, KeeperRead { n: 0, crash: false }, asker)
}

fn at_commit(_: In<AtCommit>) -> Reply<(Result<(), CallError>, bool)> {
    let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let inside = ran.clone();
    let said = funga_stroma::at_commit(move || inside.store(true, std::sync::atomic::Ordering::SeqCst));
    Reply((said, ran.load(std::sync::atomic::Ordering::SeqCst)))
}

#[funga_stroma::module(
    name = "hand_on",
    memory_soft = 16_777_216,
    memory_strict = false,
    exports = [Served],
    export_dynamic = [Row, Child],
    export_open = [Edit, AskDesk, HandOn, AtCommit, KeeperRead, FamilyOp, PeerFamilyOp],
    needs = [opt_call(DeskRead)],
)]
fn entry(s: &mut Setup) {
    let served = s.state_with((), Served(0));
    let rows = s.family_slot::<Row>(());
    let edit = s.message::<Edit>(());
    let fam_op = s.message::<FamilyOp>(());
    let peer_op = s.message::<PeerFamilyOp>(());
    let (ask, hand) = (s.message::<AskDesk>(()), s.message::<HandOn>(()));
    let desk = s.import_message::<DeskRead>(());
    let keepers = s.to_family::<KeeperRead>();
    s.group(served)
        .on_with(edit, on_edit, rows)
        .on_with(fam_op, on_family_op, (rows, keepers, desk));
    s.actor(on_peer_family_op, (peer_op, keepers));
    s.actor(ask_desk, (ask, desk));
    s.actor(hand_on, (hand, keepers));
    let at = s.message::<AtCommit>(());
    s.actor(at_commit, at);
    s.for_each_serving(rows, &[&keepers], |id, _row, s| {
        let (st, read) = (s.state_with(id.clone(), Child(0)), s.message::<KeeperRead>(id));
        s.group(st).on(read, keep);
        Ok(())
    });
}
