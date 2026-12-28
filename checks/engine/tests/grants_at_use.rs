//! What a module may do to a slot of another, for every direction and kind of slot, while its permissions come and go.
use engine_tests::{MockBehavior, MockFactory};
use funga_stroma::decl::{FAMILY_BOUND_UNBOUNDED, FamilyRangeQuery, SPAWN_MODE_FAMILY, SPAWN_MODE_MULTI_WATCH};
use funga_stroma::v2_wire::{
    AsyncReply, CallLimit, Entry, EntryBody, FAM_FLAG_OPTIONAL, FAM_FLAG_WRITABLE, FamilyReadReplyBody,
    OPEN_FLAG_DECLARE, OPEN_FLAG_OPTIONAL, OpenSlotOp, OutSpecV2, OutboxWriter, REPLY_STATUS_CALL_ERR, RUN_TAG_FAMILY,
    RegisterWindowOp, SHAPE_EVENT, SHAPE_REQUEST, SHAPE_STATE, SlotUpdate, SpawnSpecV2, TriggerSpecV2,
    WINDOW_MODE_TAIL,
};
use funga_stroma::{
    CallError, Codec, Emit, FamilySlot, In, Key, Message, Plugin, RefusalReason, Reply, Runtime, Setup, SetupError,
    State, To,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_core::system::MANAGED_FAMILY_NS_TAG;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::engine::{EngineMod, STATUS_OK, load_with_factory};
use funga_stroma_host::module::{Host, LoadOpts, ModStatus};
use funga_stroma_host::native;
use funga_stroma_host::perm::{Dir, RateLimit, UserOnlyPolicy};
use module_tests::synthetic::build_minimal_v2_wasm_with_decl;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// The other: a plugin of the program with a slot of each kind.

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "other/State@1", key = ())]
struct Value(u64);
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "other/Rows@1", key = String)]
struct Row(u64);
/// The name is the module's, and the plugin has a slot under it too.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "m/Shared@1", key = String)]
struct Shared(u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq, funga_stroma::Event)]
#[event(name = "other/Event@1", key = ())]
struct Happened(u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "other/Ask@1", key = (), reply = u64)]
struct Ask(u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "other/Slow@1", key = (), reply = u64)]
struct Slow(u64);
/// Changes the state and the event, both to one number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "driver/Change@1", key = ())]
struct Change(u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "driver/ChangeRow@1", key = ())]
struct ChangeRow {
    to: u64,
    /// Only the row that is called "hidden".
    hidden_only: bool,
}

async fn on_slow(m: In<Slow>) -> Reply<u64> {
    let _ = funga_stroma::sleep(Duration::from_secs(1)).await;
    Reply(m.0)
}

struct Other {
    asked: Arc<Mutex<Vec<u64>>>,
}
impl Plugin for Other {
    type Face = (To<Change>, To<ChangeRow>);
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        s.state_with("theirs".to_string(), Shared(1));
        let value = s.state_with((), Value(0));
        let event = s.event::<Happened>(());
        let change = s.message::<Change>(());
        s.group(value).on_with(
            change,
            |m: In<Change>, v: &mut Value, event: Emit<Happened>| {
                v.0 = m.0;
                let _ = event.emit(Happened(m.0));
            },
            event,
        );
        let rows = s.family_slot::<Row>(());
        let change_row = s.message::<ChangeRow>(());
        s.actor(
            |m: In<ChangeRow>, rows: FamilySlot<Row>| {
                if !m.hidden_only {
                    let _ = rows.put("open".to_string(), Row(m.to));
                }
                let _ = rows.put("hidden".to_string(), Row(m.to + 1_000));
            },
            (change_row, rows),
        );
        let (ask, slow) = (s.message::<Ask>(()), s.message::<Slow>(()));
        let asked = self.asked;
        s.actor(
            move |m: In<Ask>| -> Reply<u64> {
                asked.lock().unwrap().push(m.0);
                Reply(m.0)
            },
            ask,
        );
        s.actor(on_slow, slow);
        Ok((change, change_row))
    }
}

// The module. `Go(n)` makes it do the n-th thing of `DOES`.

const GO: u32 = 1;
const STATE: u32 = 10;
const EVENT: u32 = 11;
const ASK: u32 = 12;
const SLOW: u32 = 13;
const OUT_STATE: u32 = 20;
const OUT_EVENT: u32 = 21;
const OUT_ASK: u32 = 22;
const MINE: u32 = 23;
const ROWS: u32 = 1;
const SHARED: u32 = 2;
const OUT_ROWS: u32 = 3;
const DOER: u32 = 1;
const WATCHER: u32 = 2;
const HEARER: u32 = 3;
const ROW_WATCHER: u32 = 4;
const BY_ROW: u32 = 5;
const SERVER: u32 = 6;

const FAMILY: &[u8] = &[MANAGED_FAMILY_NS_TAG];

fn name<K: funga_stroma_core::Key>(key: K) -> Vec<u8> {
    key.encode_key()
}

fn whole_range() -> FamilyRangeQuery {
    FamilyRangeQuery {
        start_kind: FAMILY_BOUND_UNBOUNDED,
        start_sk: Vec::new(),
        end_kind: FAMILY_BOUND_UNBOUNDED,
        end_sk: Vec::new(),
        limit: 100,
        flags: 0,
    }
}

fn spec(name: &str, mode: u8, triggers: Vec<TriggerSpecV2>) -> SpawnSpecV2 {
    SpawnSpecV2 {
        name: name.into(),
        is_async: name == "doer",
        mode,
        triggers,
        deps: Vec::new(),
        outs: Vec::new(),
        windows: Vec::new(),
        patterns: Vec::new(),
        declared_send_targets: Vec::new(),
        family_kind: String::new(),
        family_handle: 0,
    }
}

fn trigger(kind: &str, shape: &str, handle: u32, optional: bool) -> TriggerSpecV2 {
    TriggerSpecV2 {
        kind: kind.into(),
        shape: shape.into(),
        handle,
        is_batch: false,
        member_idx: 0,
        optional,
        key_bytes: Vec::new(),
        fp: 0,
    }
}

fn open(ow: &mut OutboxWriter, handle: u32, kind: &str, shape: u8, flags: u32) {
    ow.write_open_slot(&OpenSlotOp {
        handle,
        kind,
        shape,
        ns: &[],
        key: &[],
        flags,
        shape_fp: 0,
    });
}

/// How the thing ends: with the batch, or with an answer to call 7.
#[derive(Clone, Copy, PartialEq)]
enum Ends {
    Now,
    Answered,
}
use Ends::{Answered, Now};

struct Does {
    what: &'static str,
    /// The permission that it takes.
    kind: &'static str,
    dir: Dir,
    ends: Ends,
    run: fn(&mut OutboxWriter),
}

const fn does(what: &'static str, kind: &'static str, dir: Dir, ends: Ends, run: fn(&mut OutboxWriter)) -> Does {
    Does {
        what,
        kind,
        dir,
        ends,
        run,
    }
}

const DOES: &[Does] = &[
    does("send", "other/Ask@1", Dir::Call, Now, |ow| {
        ow.write_send(DOER, ASK, &1u64)
    }),
    does("call", "other/Ask@1", Dir::Call, Answered, |ow| {
        ow.write_call(DOER, 7, ASK, None, &2u64.to_bytes())
    }),
    does("send_async, by handle", "other/Ask@1", Dir::Call, Answered, |ow| {
        ow.write_send_async_handle(DOER, 7, ASK, &3u64.to_bytes())
    }),
    does("send_async, by key", "other/Ask@1", Dir::Call, Answered, |ow| {
        ow.write_send_async_family_key(DOER, 7, 99, "other/Ask@1", &[], &4u64.to_bytes())
    }),
    does("send_async, by name", "other/Ask@1", Dir::Call, Answered, |ow| {
        ow.write_send_async_dynamic_slot(DOER, 7, "other/Ask@1", &[], &5u64.to_bytes())
    }),
    does("a timer", "other/Ask@1", Dir::Call, Now, |ow| {
        // Each is an actor, with a number that no other has.
        static NEXT: AtomicU32 = AtomicU32::new(50);
        ow.write_spawn_timer(NEXT.fetch_add(1, Ordering::SeqCst), false, 1, ASK, &6u64);
    }),
    does("a named timer", "other/Ask@1", Dir::Call, Now, |ow| {
        ow.write_named_timer_arm(DOER, true, "t", 1, ASK, &7u64);
    }),
    does("how many rows", "other/Rows@1", Dir::Read, Answered, |ow| {
        ow.write_family_read_len(DOER, 7, ROWS)
    }),
    does("a row", "other/Rows@1", Dir::Read, Answered, |ow| {
        ow.write_family_read_get(DOER, 7, ROWS, &name("open".to_string()))
    }),
    does("a range of rows", "other/Rows@1", Dir::Read, Answered, |ow| {
        ow.write_family_read_range(DOER, 7, ROWS, &whole_range())
    }),
    does("changes of rows", "other/Rows@1", Dir::Read, Answered, |ow| {
        ow.write_family_read_changes(DOER, 7, ROWS, 0, 100)
    }),
    does("a handler per row", "other/Rows@1", Dir::Read, Now, |ow| {
        let mut s = spec("by-row", SPAWN_MODE_FAMILY, Vec::new());
        s.family_kind = "other/Rows@1".into();
        s.family_handle = ROWS;
        ow.write_spawn_actor(BY_ROW, &s);
        ow.write_stop_actor(BY_ROW);
    }),
    does("publish", "shared/Out@1", Dir::Publish, Now, |ow| {
        ow.write_publish(DOER, OUT_STATE, false, &8u64);
    }),
    does("emit", "shared/OutEvent@1", Dir::Emit, Now, |ow| {
        ow.write_emit(DOER, OUT_EVENT, &9u64)
    }),
    // Under its own name, where the plugin has a slot too.
    does("publish its own", "m/Shared@1", Dir::Publish, Now, |ow| {
        ow.write_publish(DOER, MINE, false, &10u64);
    }),
    does("how many of its own", "m/Shared@1", Dir::Read, Answered, |ow| {
        ow.write_family_read_len(DOER, 7, SHARED)
    }),
    does("a range of its own", "m/Shared@1", Dir::Read, Answered, |ow| {
        ow.write_family_read_range(DOER, 7, SHARED, &whole_range())
    }),
    does("one of its own", "m/Shared@1", Dir::Read, Answered, |ow| {
        ow.write_family_read_get(DOER, 7, SHARED, &name("mine".to_string()))
    }),
    does("the plugin's", "m/Shared@1", Dir::Read, Answered, |ow| {
        ow.write_family_read_get(DOER, 7, SHARED, &name("theirs".to_string()))
    }),
];

#[derive(Default)]
struct Script {
    /// The token of the request that is being answered, and what waits for its end.
    token: u64,
    /// Ends a handler that waits on the slow one: what it does before.
    before: Option<fn(&mut OutboxWriter)>,
    /// What the module got to see of the other's slots.
    seen: Vec<String>,
    /// The keys that the last range had.
    keys: Vec<Vec<u8>>,
    /// The number that came with the last changes.
    changes_upto: u64,
    served: u64,
    /// The server asks the slow one before it answers.
    ask_first: bool,
    server_token: u64,
}

fn enter(script: &Mutex<Script>, entry: &Entry, ow: &mut OutboxWriter) {
    let mut s = script.lock().unwrap();
    for u in &entry.header.slot_updates {
        if let SlotUpdate::Value { handle, .. } = u
            && [STATE, EVENT, ASK, SLOW].contains(handle)
        {
            s.seen.push("state".into());
        }
    }
    for w in &entry.header.window_updates {
        if !w.rows.is_empty() {
            s.seen.push(format!("window of {}", w.rows.len()));
        }
    }
    let end = |ow: &mut OutboxWriter, s: &Script, result: Result<(), CallError>| {
        match result {
            Ok(()) => ow.write_reply(s.token, 0, &()),
            Err(e) => ow.write_reply(s.token, REPLY_STATUS_CALL_ERR, &e),
        }
        ow.write_actor_turn_done(DOER, true);
    };
    match &entry.body {
        EntryBody::Init(_) => setup(ow),
        EntryBody::RunActor(run) if run.actor_id == DOER => {
            s.token = run.token;
            let n = u64::from_bytes(&run.payload).unwrap() as usize;
            if let Some(before) = s.before {
                before(ow);
                ow.write_call(DOER, 7, SLOW, None, &100u64.to_bytes());
                return;
            }
            let d = &DOES[n];
            (d.run)(ow);
            if d.ends == Now {
                end(ow, &s, Ok(()));
            }
        }
        EntryBody::RunActor(run) if run.actor_id == SERVER && s.ask_first => {
            s.server_token = run.token;
            ow.write_call(SERVER, 9, SLOW, None, &100u64.to_bytes());
        }
        EntryBody::RunActor(run) if run.actor_id == SERVER => {
            s.served += 1;
            ow.write_reply(run.token, 0, &11u64);
            ow.write_actor_turn_done(SERVER, true);
        }
        EntryBody::RunActor(run) => {
            match run.actor_id {
                HEARER => s.seen.push("event".into()),
                BY_ROW => {}
                _ => {}
            }
            if run.tag == RUN_TAG_FAMILY {
                let rows: Vec<(Vec<u8>, Option<Vec<u8>>)> = Codec::from_bytes(&run.payload).unwrap();
                s.seen.push(format!("{} rows", rows.len()));
            }
            ow.write_actor_turn_done(run.actor_id, true);
        }
        EntryBody::DeliverReplies(d) => {
            for r in &d.replies {
                // Call 8 is on the way beside the one that is waited for.
                if let AsyncReply::Call { call_id: 8, status, .. } = r {
                    if *status == STATUS_OK {
                        s.seen.push("slept".into());
                    }
                    continue;
                }
                if matches!(r, AsyncReply::Call { call_id: 9, .. }) {
                    ow.write_reply(s.server_token, 0, &11u64);
                    ow.write_actor_turn_done(SERVER, true);
                    continue;
                }
                let result = match r {
                    AsyncReply::Call { status, payload, .. } if *status == REPLY_STATUS_CALL_ERR => {
                        Err(CallError::from_bytes(payload).unwrap())
                    }
                    AsyncReply::Call { .. } => Ok(()),
                    AsyncReply::FamilyRead { body, .. } => match body.clone() {
                        FamilyReadReplyBody::Len(r) => r.map(|n| s.seen.push(format!("{n} counted"))),
                        FamilyReadReplyBody::Get(r) => r.map(|v| s.seen.push(format!("row {}", v.is_some()))),
                        FamilyReadReplyBody::Range(r) => r.map(|v| {
                            s.seen.push(format!("range of {}", v.len()));
                            s.keys = v.into_iter().map(|(k, _)| k).collect();
                        }),
                        FamilyReadReplyBody::ChangesSince(r) => r.map(|(upto, _, v)| {
                            s.changes_upto = upto;
                            s.seen.push(format!("{} changes", v.len()));
                        }),
                    },
                };
                end(ow, &s, result);
            }
        }
        _ => {}
    }
}

fn setup(ow: &mut OutboxWriter) {
    open(ow, GO, "m/Go@1", SHAPE_REQUEST, OPEN_FLAG_DECLARE);
    open(ow, STATE, "other/State@1", SHAPE_STATE, OPEN_FLAG_OPTIONAL);
    open(ow, EVENT, "other/Event@1", SHAPE_EVENT, OPEN_FLAG_OPTIONAL);
    open(ow, ASK, "other/Ask@1", SHAPE_REQUEST, OPEN_FLAG_OPTIONAL);
    open(ow, SLOW, "other/Slow@1", SHAPE_REQUEST, OPEN_FLAG_OPTIONAL);
    ow.write_open_family(ROWS, "other/Rows@1", FAMILY, FAM_FLAG_OPTIONAL, 0);
    let mine = name("mine".to_string());
    ow.write_open_slot(&OpenSlotOp {
        handle: MINE,
        kind: "m/Shared@1",
        shape: SHAPE_STATE,
        ns: &[],
        key: &mine,
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    ow.write_open_family(SHARED, "m/Shared@1", &[], FAM_FLAG_OPTIONAL, 0);
    ow.write_register_window(&RegisterWindowOp {
        window_id: 1,
        fh: ROWS,
        kind: "other/Rows@1",
        mode: WINDOW_MODE_TAIL,
        limit: 10,
        spec_slot_handle: 0,
        optional: true,
        range: Default::default(),
    });
    // Under a name that is not its own, so that it takes a permission to write there.
    ow.write_open_family(OUT_ROWS, "shared/OutRows@1", FAMILY, FAM_FLAG_WRITABLE, 0);
    open(ow, OUT_STATE, "shared/Out@1", SHAPE_STATE, OPEN_FLAG_DECLARE);
    open(ow, OUT_EVENT, "shared/OutEvent@1", SHAPE_EVENT, OPEN_FLAG_DECLARE);
    open(ow, OUT_ASK, "shared/OutAsk@1", SHAPE_REQUEST, OPEN_FLAG_DECLARE);

    let out = |kind: &str, shape: &str, handle| OutSpecV2 {
        kind: kind.into(),
        shape: shape.into(),
        handle,
        produces: true,
    };
    let mut doer = spec("doer", 0, vec![trigger("m/Go@1", "request", GO, false)]);
    doer.outs = vec![
        out("shared/Out@1", "state", OUT_STATE),
        out("shared/OutEvent@1", "event", OUT_EVENT),
        out("m/Shared@1", "state", MINE),
        out("shared/OutRows@1", "family", OUT_ROWS),
    ];
    doer.declared_send_targets = vec![ASK];
    ow.write_spawn_actor(DOER, &doer);
    let watched = vec![trigger("other/State@1", "state", STATE, true)];
    ow.write_spawn_actor(WATCHER, &spec("watcher", SPAWN_MODE_MULTI_WATCH, watched));
    ow.write_spawn_actor(
        HEARER,
        &spec("hearer", 0, vec![trigger("other/Event@1", "event", EVENT, false)]),
    );
    let mut rows = spec("row-watcher", SPAWN_MODE_MULTI_WATCH, Vec::new());
    rows.windows = vec![(1, true)];
    ow.write_spawn_actor(ROW_WATCHER, &rows);
    let mut server = spec("server", 0, vec![trigger("shared/OutAsk@1", "request", OUT_ASK, false)]);
    server.is_async = true;
    ow.write_spawn_actor(SERVER, &server);
}

const DECL: &str = r#"{"module":"m"}
{"export":"m/Go@1","shape":"request"}
{"export":"m/Shared@1","shape":"state","dynamic":true}
{"export":"shared/Out@1","shape":"state"}
{"export":"shared/OutEvent@1","shape":"event"}
{"export":"shared/OutAsk@1","shape":"request"}
{"export":"shared/OutRows@1","shape":"family","key":"*"}
{"need":"core/Now@1","shape":"service","dir":"service"}
{"need":"other/State@1","shape":"state","dir":"read","required":false}
{"need":"other/Event@1","shape":"event","dir":"subscribe","required":false}
{"need":"other/Ask@1","shape":"request","dir":"call","required":false}
{"need":"other/Slow@1","shape":"request","dir":"call","required":false}
{"need":"other/Rows@1","shape":"family","dir":"read","required":false}
"#;

/// Written by the module, and granted from the start: it cannot load without.
const WRITES: [(&str, Dir); 4] = [
    ("shared/Out@1", Dir::Publish),
    ("shared/OutEvent@1", Dir::Emit),
    ("shared/OutAsk@1", Dir::Serve),
    ("shared/OutRows@1", Dir::Publish),
];
const READS: [(&str, Dir); 5] = [
    ("other/State@1", Dir::Read),
    ("other/Event@1", Dir::Subscribe),
    ("other/Ask@1", Dir::Call),
    ("other/Slow@1", Dir::Call),
    ("other/Rows@1", Dir::Read),
];

struct Rig {
    rt: Runtime,
    host: Host,
    m: EngineMod,
    script: Arc<Mutex<Script>>,
    asked: Arc<Mutex<Vec<u64>>>,
    change: To<Change>,
    change_row: To<ChangeRow>,
    n: u64,
}

type Answer = Arc<Mutex<Option<Result<(), CallError>>>>;

impl Rig {
    fn new() -> Self {
        let (rt, cap) = Runtime::stepped_with_engine(77);
        let cap = Arc::new(cap);
        let (_, core) = rt.add(CorePlugins::default().without_supervision(), ()).unwrap();
        let host = core.loader.unwrap().host;
        host.grants().set_policy(Arc::new(UserOnlyPolicy));
        let asked = Arc::new(Mutex::new(Vec::new()));
        let (_, (change, change_row)) = rt.add(Other { asked: asked.clone() }, "other").unwrap();
        let script = Arc::new(Mutex::new(Script::default()));
        let m = Self::load(&rt, &host, &cap, &script);
        let mut rig = Self {
            rt,
            host,
            m,
            script,
            asked,
            change,
            change_row,
            n: 0,
        };
        rig.settle();
        assert_eq!(rig.m.status(), ModStatus::Running);
        rig.change_all();
        rig
    }

    fn load(rt: &Runtime, host: &Host, cap: &Arc<funga_stroma::EngineCap>, script: &Arc<Mutex<Script>>) -> EngineMod {
        host.grants().grant("m", "core/Now@1", Dir::Service, None, "test");
        for (kind, dir) in WRITES {
            host.grants().grant("m", kind, dir, None, "test");
        }
        let s = script.clone();
        let behavior = Arc::new(MockBehavior {
            cap: cap.clone(),
            fail_instantiate_after_bytes: None,
            on_enter: Box::new(move |_, _, entry, ow| {
                enter(&s, entry, ow);
                Ok(())
            }),
        });
        let opts = LoadOpts {
            name: Some("m".into()),
            ..Default::default()
        };
        let bytes = build_minimal_v2_wasm_with_decl(DECL);
        load_with_factory(rt, host, cap, &bytes, Arc::new(MockFactory { behavior }), opts).unwrap()
    }

    fn settle(&self) {
        self.rt.run_until_settled(20_000);
    }

    fn change_all(&mut self) {
        self.n += 1;
        self.change.try_send(Change(self.n)).unwrap();
        self.change_rows(false);
    }

    fn change_rows(&mut self, hidden_only: bool) {
        self.n += 1;
        self.change_row
            .try_send(ChangeRow {
                to: self.n,
                hidden_only,
            })
            .unwrap();
        self.settle();
    }

    /// How often the module was entered.
    fn turns(&self) -> u64 {
        self.host.module_facts(&self.m).calls_in
    }

    fn seen(&self) -> Vec<String> {
        std::mem::take(&mut self.script.lock().unwrap().seen)
    }

    fn start(&self, kind: &'static str, n: u64) -> Answer {
        let answer = Answer::default();
        let (to, sys) = (answer.clone(), self.rt.host_system().clone());
        let req = native::req(&sys, kind, &[]).unwrap();
        self.rt.host_system().clone().spawn("asks", async move {
            let r = native::ask(&req, &sys, &n.to_bytes()).await;
            *to.lock().unwrap() = Some(r.map(|_| ()));
        });
        self.settle();
        answer
    }

    fn go(&self, n: usize) -> Result<(), CallError> {
        let answer = self.start("m/Go@1", n as u64);
        self.pass(Duration::from_millis(5));
        let r = answer.lock().unwrap().take();
        r.unwrap_or_else(|| panic!("no answer: {}", DOES[n].what))
    }

    fn pass(&self, time: Duration) {
        self.rt.advance_by(time, 20_000);
    }

    fn grant(&self, all: &[(&str, Dir)]) {
        for (kind, dir) in all {
            self.host.grants().grant("m", kind, *dir, None, "test");
        }
        self.settle();
    }

    fn revoke(&self, all: &[(&str, Dir)]) {
        for (kind, dir) in all {
            assert!(self.host.grants().revoke("m", kind, *dir), "{kind}");
        }
        self.settle();
    }

    fn asked(&self) -> Vec<u64> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }

    fn out(&self) -> Option<Vec<u8>> {
        let state = native::state(self.rt.host_system(), "shared/Out@1", &[]).unwrap();
        state.latest().map(|(_, b)| b.to_vec())
    }
}

#[track_caller]
fn reason(r: &Result<(), CallError>) -> Option<RefusalReason> {
    match r {
        Ok(()) => None,
        Err(CallError::Refused(r)) => Some(r.reason),
        Err(e) => panic!("neither done nor refused: {e:?}"),
    }
}

/// All that `m` does itself.
fn walk(rig: &Rig, expect: Option<RefusalReason>, only: fn(Dir) -> bool) {
    for (i, d) in DOES
        .iter()
        .enumerate()
        .filter(|(_, d)| only(d.dir) && !d.kind.starts_with("m/"))
    {
        let before = rig.host.module_facts(&rig.m);
        let got = rig.go(i);
        assert!(
            matches!(got, Ok(()) | Err(CallError::Refused(_))),
            "{}: {got:?}",
            d.what
        );
        let got = reason(&got);
        assert_eq!(got, expect, "{} ({} {})", d.what, d.dir.name(), d.kind);
        let after = rig.host.module_facts(&rig.m);
        let counted = after.perm_no_grant + after.perm_revoked > before.perm_no_grant + before.perm_revoked;
        // That a module may not write under a name is told to it and its error; the counts are of asking others.
        if !matches!(d.dir, Dir::Publish | Dir::Emit) || expect.is_none() {
            assert_eq!(counted, expect.is_some(), "{}: recorded", d.what);
        }
    }
}

const fn reads(d: Dir) -> bool {
    matches!(d, Dir::Read | Dir::Subscribe | Dir::Call)
}
const fn writes(d: Dir) -> bool {
    matches!(d, Dir::Publish | Dir::Emit | Dir::Serve)
}

#[test]
fn what_a_module_does_and_gets_follows_its_grants() {
    let mut rig = Rig::new();

    // Nothing granted. It does nothing to others, and hears nothing.
    walk(&rig, Some(RefusalReason::NoGrant), reads);
    rig.change_all();
    assert_eq!(rig.seen(), [""; 0]);
    assert_eq!(rig.asked(), [0; 0]);

    // Granted, though it opened everything before.
    rig.grant(&READS);
    rig.change_all();
    let seen = rig.seen();
    for what in ["state", "event", "window of 2"] {
        assert!(seen.iter().any(|s| s == what), "{what}: {seen:?}");
    }
    walk(&rig, None, |_| true);
    assert_eq!(rig.asked(), [1, 2, 3, 4, 5, 6, 7], "each way to send arrives once");
    assert_eq!(rig.out(), Some(8u64.to_bytes()));
    let seen = rig.seen();
    for what in ["2 counted", "row true", "range of 2"] {
        assert!(seen.iter().any(|s| s == what), "{what}: {seen:?}");
    }
    let served = rig.start("shared/OutAsk@1", 0);
    assert_eq!(*served.lock().unwrap(), Some(Ok(())));
    assert_eq!(rig.script.lock().unwrap().served, 1);

    // Revoked while it runs.
    rig.revoke(&READS);
    rig.seen();
    walk(&rig, Some(RefusalReason::Revoked), reads);
    rig.change_all();
    assert_eq!(rig.seen(), [""; 0]);
    assert_eq!(rig.asked(), [0; 0]);

    // The same for what it writes and serves under a name that is not its own.
    let out = rig.out();
    rig.revoke(&WRITES);
    walk(&rig, Some(RefusalReason::Revoked), writes);
    assert_eq!(rig.out(), out);
    let served = rig.start("shared/OutAsk@1", 0);
    assert!(matches!(*served.lock().unwrap(), Some(Err(CallError::Refused(_)))));
    assert_eq!(rig.script.lock().unwrap().served, 1);

    // One row granted: that one, and nothing of the other.
    let key = name("open".to_string());
    rig.host
        .grants()
        .grant_key("m", "other/Rows@1", &key, Dir::Read, None, "test");
    rig.settle();
    rig.change_all();
    let rows = |d: Dir| d == Dir::Read;
    walk(&rig, None, rows);
    let seen = rig.seen();
    for what in ["window of 1", "1 counted", "row true", "range of 1"] {
        assert!(seen.iter().any(|s| s == what), "{what}: {seen:?}");
    }
    assert!(!seen.iter().any(|s| s.contains('2')), "{seen:?}");
    rig.host.grants().revoke_key("m", "other/Rows@1", &key, Dir::Read);
    rig.settle();
    rig.seen();
    rig.change_all();
    assert_eq!(rig.seen(), [""; 0]);

    // Unloaded: whatever comes now, it hears nothing.
    rig.grant(&READS);
    rig.host.unload_nowait(&rig.m);
    rig.pass(Duration::from_secs(1));
    assert_eq!(rig.m.status(), ModStatus::Unloaded);
    rig.seen();
    rig.change_all();
    assert_eq!(rig.seen(), [""; 0]);
    assert!(rig.host.grants().list().iter().all(|g| g.0 != "m"));
}

#[test]
fn under_its_own_name_a_module_has_its_own_rows_and_not_those_of_others() {
    let rig = Rig::new();
    let shared = |rig: &Rig| -> Vec<Option<RefusalReason>> {
        rig.seen();
        let all = DOES.iter().enumerate().filter(|(_, d)| d.kind == "m/Shared@1");
        all.map(|(i, _)| reason(&rig.go(i))).collect()
    };
    let has = |rig: &Rig, key: &str| rig.script.lock().unwrap().keys.contains(&name(key.to_string()));
    let no = Some(RefusalReason::NoGrant);
    assert_eq!(shared(&rig), [None, None, None, None, no]);
    let n = rig.script.lock().unwrap().keys.len();
    assert!(has(&rig, "mine") && !has(&rig, "theirs"));
    assert_eq!(
        rig.seen(),
        [
            format!("{n} counted").as_str(),
            format!("range of {n}").as_str(),
            "row true"
        ]
    );

    rig.grant(&[("m/Shared@1", Dir::Read)]);
    assert_eq!(shared(&rig), [None; 5]);
    assert!(has(&rig, "mine") && has(&rig, "theirs"));
    let n = n + 1;
    assert_eq!(
        rig.seen(),
        [
            format!("{n} counted").as_str(),
            format!("range of {n}").as_str(),
            "row true",
            "row true"
        ]
    );
}

/// What a handler does and what becomes real only later, at its end or after a time, with what it takes then.
struct Later {
    what: &'static str,
    /// The handle is let go of meanwhile, where there is one.
    run: fn(&mut OutboxWriter),
    takes: &'static [(&'static str, Dir)],
    came: fn(&mut Heard) -> bool,
}

const fn later(
    what: &'static str,
    takes: &'static [(&'static str, Dir)],
    run: fn(&mut OutboxWriter),
    came: fn(&mut Heard) -> bool,
) -> Later {
    Later { what, run, takes, came }
}

/// What has come out of the module.
struct Heard {
    asked: Vec<u64>,
    out: Option<Vec<u8>>,
    event: bool,
    rows: usize,
    seen: Vec<String>,
}

const CLOCK: (&str, Dir) = ("core/Now@1", Dir::Service);
const TO_ASK: (&str, Dir) = ("other/Ask@1", Dir::Call);

const LATER: &[Later] = &[
    later(
        "a state",
        &[("shared/Out@1", Dir::Publish)],
        |ow| {
            ow.write_publish(DOER, OUT_STATE, false, &8u64);
            ow.write_drop_handle(OUT_STATE);
        },
        |h| h.out.is_some(),
    ),
    later(
        "a row",
        &[("shared/OutRows@1", Dir::Publish)],
        |ow| ow.write_family_put_raw(DOER, OUT_ROWS, &name("row".to_string()), &8u64.to_bytes()),
        |h| h.rows == 1,
    ),
    later(
        "an event",
        &[("shared/OutEvent@1", Dir::Emit)],
        |ow| {
            ow.write_emit(DOER, OUT_EVENT, &9u64);
            ow.write_drop_handle(OUT_EVENT);
        },
        |h| h.event,
    ),
    later(
        "a message",
        &[TO_ASK],
        |ow| {
            ow.write_send_async_handle(DOER, 8, ASK, &3u64.to_bytes());
            ow.write_drop_handle(ASK);
        },
        |h| h.asked == [3],
    ),
    later(
        "a message by name",
        &[TO_ASK],
        |ow| ow.write_send_async_dynamic_slot(DOER, 8, "other/Ask@1", &[], &5u64.to_bytes()),
        |h| h.asked == [5],
    ),
    later(
        "a named timer",
        &[TO_ASK, CLOCK],
        |ow| {
            ow.write_named_timer_arm(DOER, true, "t", 1, ASK, &7u64);
            ow.write_drop_handle(ASK);
        },
        |h| h.asked == [7],
    ),
    later(
        "a timer",
        &[TO_ASK, CLOCK],
        |ow| {
            ow.write_spawn_timer(60, false, 500, ASK, &6u64);
            ow.write_drop_handle(ASK);
        },
        |h| h.asked == [6],
    ),
    later(
        "a periodic timer",
        &[TO_ASK, CLOCK],
        |ow| ow.write_spawn_timer(61, true, 900, ASK, &6u64),
        |h| h.asked.len() >= 2,
    ),
    later(
        "a sleep",
        &[CLOCK],
        |ow| ow.write_sleep(DOER, 8, 500, 0),
        |h| h.seen.iter().any(|s| s == "slept"),
    ),
];

/// The handler does `run`, then waits a second for an answer; in that second its permissions end.
fn revoked_while_waiting(run: fn(&mut OutboxWriter), kinds: &[(&str, Dir)]) -> (Rig, Result<(), CallError>, Heard) {
    let rig = Rig::new();
    rig.grant(&READS);
    rig.seen();
    let sys = rig.rt.host_system().clone();
    let drop_oldest = funga_stroma_core::chan::event::EventOverload::DropOldest;
    let event = native::event(&sys, "shared/OutEvent@1", &[]).unwrap();
    let mut events = event.subscribe(4, drop_oldest, None, 0);
    rig.script.lock().unwrap().before = Some(run);
    let answer = rig.start("m/Go@1", 0);
    assert_eq!(*answer.lock().unwrap(), None);
    rig.revoke(kinds);
    rig.pass(Duration::from_secs(3));
    let r = answer.lock().unwrap().take().expect("an answer");
    let heard = Heard {
        asked: rig.asked(),
        out: rig.out(),
        event: events.try_recv().is_some(),
        rows: sys.family_scoped("shared/OutRows@1", FAMILY).keys.lock().len(),
        seen: rig.seen(),
    };
    (rig, r, heard)
}

#[test]
fn what_becomes_real_later_takes_its_permission_then() {
    for l in LATER {
        let (_, _, mut heard) = revoked_while_waiting(l.run, &[]);
        assert!((l.came)(&mut heard), "{}: it comes while it is permitted", l.what);
        for takes in l.takes {
            let (_, _, mut heard) = revoked_while_waiting(l.run, &[*takes]);
            assert!(!(l.came)(&mut heard), "{} without {}", l.what, takes.0);
            assert_eq!(
                (heard.asked.len(), heard.rows),
                (0, 0),
                "{} without {}",
                l.what,
                takes.0
            );
        }
    }
}

#[test]
fn what_is_under_way_ends_with_the_permission() {
    let nothing: fn(&mut OutboxWriter) = |_| {};
    // The answer to a question that it may not ask any more.
    let (_, r, _) = revoked_while_waiting(nothing, &[("other/Slow@1", Dir::Call)]);
    assert_eq!(reason(&r), Some(RefusalReason::Revoked));

    // A handler whose message may not leave ends well all the same; one that may not write its state fails, for then it has no
    // effect at all.
    let send: fn(&mut OutboxWriter) = |ow| ow.write_send_async_handle(DOER, 8, ASK, &3u64.to_bytes());
    let (rig, r, _) = revoked_while_waiting(send, &[TO_ASK]);
    assert_eq!(r, Ok(()));
    assert!(rig.host.commit_send_failures() >= 1);
    let publish: fn(&mut OutboxWriter) = |ow| {
        ow.write_publish(DOER, OUT_STATE, false, &8u64);
    };
    let (_, r, _) = revoked_while_waiting(publish, &[("shared/Out@1", Dir::Publish)]);
    assert_eq!(reason(&r), Some(RefusalReason::Revoked));

    // Its own answer, to one who asked while it might serve.
    for revoked in [false, true] {
        let rig = Rig::new();
        rig.grant(&READS);
        rig.script.lock().unwrap().ask_first = true;
        let answer = rig.start("shared/OutAsk@1", 0);
        assert_eq!(*answer.lock().unwrap(), None);
        if revoked {
            rig.revoke(&[("shared/OutAsk@1", Dir::Serve)]);
        }
        rig.pass(Duration::from_secs(2));
        let answer = answer.lock().unwrap().take().expect("an answer");
        assert_eq!(answer.is_err(), revoked, "{answer:?}");
    }
}

#[test]
fn nothing_wakes_a_module_for_what_it_may_not_see() {
    let mut rig = Rig::new();
    rig.grant(&READS);
    rig.change_all();
    assert!(!rig.seen().is_empty());

    // All of it, whatever was watched before.
    rig.revoke(&READS);
    let before = rig.turns();
    for _ in 0..3 {
        rig.change_all();
    }
    assert_eq!(rig.turns(), before);

    // The other rows of a family of which it may see one.
    let key = name("open".to_string());
    rig.host
        .grants()
        .grant_key("m", "other/Rows@1", &key, Dir::Read, None, "test");
    rig.settle();
    let before = rig.turns();
    for _ in 0..3 {
        rig.change_rows(true);
    }
    assert_eq!(rig.turns(), before);
    rig.seen();
    rig.change_rows(false);
    assert!(rig.turns() > before);
    assert_eq!(rig.seen(), ["window of 1"]);

    // Nor does it learn from the count of changes that there were others.
    let i = DOES.iter().position(|d| d.what == "changes of rows").unwrap();
    let count = |rig: &Rig| {
        rig.seen();
        rig.go(i).unwrap();
        let seen = rig.seen();
        (seen, rig.script.lock().unwrap().changes_upto)
    };
    let first = count(&rig);
    for _ in 0..3 {
        rig.change_rows(true);
    }
    assert_eq!(count(&rig), first);
    rig.change_rows(false);
    assert_eq!(count(&rig).1, first.1 + 1);
}

#[test]
fn what_the_host_keeps_at_work_for_a_module_ends_with_it() {
    const HOUR: u64 = 3_600_000;
    type Begins = fn(&mut OutboxWriter);
    let all: &[(&str, Begins)] = &[
        ("nothing", |_| {}),
        ("a named timer", |ow| {
            ow.write_named_timer_arm(DOER, false, "t", HOUR, ASK, &7u64)
        }),
        ("a timer", |ow| ow.write_spawn_timer(60, false, HOUR, ASK, &6u64)),
        ("a periodic timer", |ow| {
            ow.write_spawn_timer(61, true, HOUR, ASK, &6u64)
        }),
        ("a sleep", |ow| ow.write_sleep(DOER, 8, HOUR, 0)),
        ("a call with a limit", |ow| {
            let limit = CallLimit {
                ms: HOUR,
                still_do: false,
            };
            ow.write_call(DOER, 8, SLOW, Some(limit), &1u64.to_bytes());
        }),
        ("rows read too often", |ow| ow.write_drop_handle(EVENT)),
    ];
    let timers = |rig: &Rig| {
        let out = rig.rt.run_until_settled(20_000);
        out.pending_oneshot_timers() + out.pending_periodic_timers()
    };
    let mut without = None;
    for (what, run) in all {
        let mut rig = Rig::new();
        rig.grant(&READS);
        if *what == "rows read too often" {
            let limit = RateLimit::new(1, Duration::from_secs(3_600)).unwrap();
            rig.host
                .grants()
                .grant("m", "other/Rows@1", Dir::Read, Some(limit), "test");
            rig.change_all();
            rig.change_all();
        }
        rig.script.lock().unwrap().before = Some(*run);
        let answer = rig.start("m/Go@1", 0);
        let waits = timers(&rig);
        let without = *without.get_or_insert(waits);
        assert!(
            waits > without || *what == "nothing",
            "{what}: {waits}, and {without} without"
        );
        rig.pass(Duration::from_secs(2));
        assert_eq!(*answer.lock().unwrap(), Some(Ok(())), "{what}");
        rig.host.unload_nowait(&rig.m);
        let account = rig.m.account();
        assert_eq!(account.total(), 0, "{what}: {account:?}");
        let none = {
            let rig = Rig::new();
            rig.host.unload_nowait(&rig.m);
            timers(&rig)
        };
        assert_eq!(timers(&rig), none, "{what}");
    }
}
