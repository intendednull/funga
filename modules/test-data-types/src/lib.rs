//! Shared wire types and reusable plugins for data-path, optional-export, shape-fingerprint,
//! and group-local test modules.
use funga_stroma::{
    CallError, Codec, Event, EventRead, In, Key, Local, Message, Plugin, Read, Reply, Setup, SetupError, State, To,
};

// Bounded family reads

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "data/Row@1", key = u64)]
pub struct DataRow {
    pub seq: u64,
    pub body: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum FamReply {
    Len(u64),
    One(Option<DataRow>),
    Rows(Vec<(u64, DataRow)>),
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/FamCmd@1", key = (), reply = Result<FamReply, CallError>)]
pub enum FamCmd {
    Len,
    Get(u64),
    RangeAfter { after: u64, limit: u32 },
    RangeBefore { before: u64, limit: u32 },
    RangeRev { start: u64, end: u64, limit: u32 },
    RangeAsc { start: u64, end: u64, limit: u32 },
}

// Monotonic vs wall time

#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub struct TimeReply {
    pub mono_ns: u64,
    pub wall_ns: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/TimeCmd@1", key = (), reply = Result<TimeReply, CallError>)]
pub enum TimeCmd {
    ReadBoth,
    SleepMs(u64),
}

// Handler group taking events and messages in single arrival order

#[derive(Debug, Clone, Copy, PartialEq, Eq, Event)]
#[event(name = "grp-mix/Ev@1", key = ())]
pub struct GroupMixEv {
    pub seq: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/GroupMixMsg@1", key = (), reply = u32)]
pub struct GroupMixMsg {
    pub seq: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/GroupMixLog@1", key = ())]
pub struct GroupMixLog {
    pub entries: Vec<String>,
}

pub struct MixedGroupPlugin {
    pub ev: EventRead<GroupMixEv>,
}

#[derive(Clone)]
pub struct MixedGroupFace {
    pub log: Read<GroupMixLog>,
    pub msg: To<GroupMixMsg>,
}

fn on_group_msg(m: In<GroupMixMsg>, st: &mut GroupMixLog) -> Reply<u32> {
    st.entries.push(format!("msg:{}", m.seq));
    Reply(st.entries.len() as u32)
}

fn on_group_ev(ev: In<GroupMixEv>, st: &mut GroupMixLog) {
    st.entries.push(format!("ev:{}", ev.seq));
}

impl Plugin for MixedGroupPlugin {
    type Face = MixedGroupFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<MixedGroupFace, SetupError> {
        let log = s.state::<GroupMixLog>(());
        let msg = s.message::<GroupMixMsg>(());
        s.group(log).on(msg, on_group_msg).on(self.ev, on_group_ev);
        Ok(MixedGroupFace {
            log: log.read_only(),
            msg,
        })
    }
}

// Optional exports

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "opt-exp/ExtraState@1", key = ())]
pub struct OptExtraState {
    pub tag: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "opt-exp/ExtraCmd@1", key = (), reply = String)]
pub struct OptExtraCmd(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct OptStatusReply {
    pub extra_state_granted: bool,
    pub extra_cmd_granted: bool,
    pub forced_err: Option<CallError>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/OptStatusCmd@1", key = (), reply = OptStatusReply)]
pub struct OptStatusCmd {
    pub force_open_ungranted: bool,
}

// Controllable linear memory allocation

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/MemCmd@1", key = (), reply = u64)]
pub enum MemCmd {
    AllocBytes(u32),
    HoldCount,
}

// Kind shape fingerprints (matching vs mismatched shapes under identical kind names)

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "shape-fp/SharedMsg@1", key = (), reply = u64)]
pub struct ShapeGoodMsg {
    pub a: u64,
    pub b: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "shape-fp/SharedMsg@1", key = (), reply = u64)]
pub struct ShapeBadMsg {
    pub a: u32,
    pub c: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "shape-fp/SharedState@1", key = ())]
pub struct ShapeGoodState {
    pub x: u64,
    pub y: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "shape-fp/SharedState@1", key = ())]
pub struct ShapeBadState {
    pub x: u32,
}

// Worker saturation spin & ping

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/SpinCmd@1", key = (), reply = ())]
pub struct SpinCmd;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/PingCmd@1", key = (), reply = u64)]
pub struct PingCmd(pub u64);

// Restart info and two-restart crash sweep

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/BootInfo@1", key = ())]
pub struct BootInfo {
    pub setup_was_restarted: bool,
    pub boot_count: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/RestartQuery@1", key = (), reply = (bool, bool, u32))]
pub struct RestartQuery;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "sweep-ext/RecordPut@1", key = (), reply = ())]
pub struct SweepRecordPut {
    pub key: String,
    pub val: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Event)]
#[event(name = "$module/SweepEv@1", key = ())]
pub struct SweepEv(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/SweepCmd@1", key = (), reply = Result<u64, CallError>)]
pub enum SweepCmd {
    SafeWriteThenEmit { id: u64 },
    BuggyEmitThenWrite { id: u64 },
}

// Group-scoped Local hydration

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/HydrateState@1", key = ())]
pub struct HydrateState {
    pub persisted_writes: u32,
    pub last_val: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/HydrateCmd@1", key = (), reply = (bool, String))]
pub struct HydrateCmd(pub String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/ReadHydratedCmd@1", key = (), reply = (bool, String, u32))]
pub struct ReadHydratedCmd;

#[derive(Debug, Clone, PartialEq, Eq, Event)]
#[event(name = "hyd/Ev@1", key = ())]
pub struct HydrateEv(pub String);

#[derive(Default)]
pub struct HydrateLocalCache {
    pub hydrated: bool,
    pub cached_tag: String,
    pub local_hits: u32,
}

pub struct HydrationPlugin {
    pub hydrate_ev: EventRead<HydrateEv>,
}

#[derive(Clone)]
pub struct HydrationFace {
    pub state: Read<HydrateState>,
    pub hydrate: To<HydrateCmd>,
    pub read: To<ReadHydratedCmd>,
}

fn on_hydrate(m: In<HydrateCmd>, st: &mut HydrateState, mut cache: Local<HydrateLocalCache>) -> Reply<(bool, String)> {
    let val = m.into_inner().0;
    let was = cache.hydrated;
    cache.hydrated = true;
    cache.cached_tag = val.clone();
    cache.local_hits = cache.local_hits.saturating_add(1);
    st.persisted_writes = st.persisted_writes.saturating_add(1);
    st.last_val = val;
    Reply((was, cache.cached_tag.clone()))
}

fn on_read_hydrated(
    _m: In<ReadHydratedCmd>,
    _st: &mut HydrateState,
    mut cache: Local<HydrateLocalCache>,
) -> Reply<(bool, String, u32)> {
    cache.local_hits = cache.local_hits.saturating_add(1);
    Reply((cache.hydrated, cache.cached_tag.clone(), cache.local_hits))
}

fn on_hydrate_ev(ev: In<HydrateEv>, st: &mut HydrateState, mut cache: Local<HydrateLocalCache>) {
    let val = ev.into_inner().0;
    cache.hydrated = true;
    cache.cached_tag = val.clone();
    cache.local_hits = cache.local_hits.saturating_add(1);
    st.last_val = val;
}

impl Plugin for HydrationPlugin {
    type Face = HydrationFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<HydrationFace, SetupError> {
        let state = s.state::<HydrateState>(());
        let hydrate = s.message::<HydrateCmd>(());
        let read = s.message::<ReadHydratedCmd>(());
        s.group(state)
            .local_default::<HydrateLocalCache>()
            .on(hydrate, on_hydrate)
            .on(read, on_read_hydrated)
            .on(self.hydrate_ev, on_hydrate_ev);
        Ok(HydrationFace {
            state: state.read_only(),
            hydrate,
            read,
        })
    }
}
