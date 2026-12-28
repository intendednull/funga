//! Shared wire types and exporter setup helpers for the runtime-ops, rebind, and hostile test modules.
use funga_stroma::{CallError, Codec, Emit, Event, In, Message, Read, Reply, Setup, State};

/// Wire-compatible mirror of the test network hub frame types for WASM modules without pulling in
/// another `#[funga_stroma::module]` crate.
pub mod net {
    use funga_stroma::{Codec, DecodeError, Event, Message, Reader, StateData};

    #[non_exhaustive]
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
    pub enum FrameClass {
        #[default]
        Durable,
        Disposable,
        Bulk,
    }

    impl StateData for FrameClass {}

    impl Codec for FrameClass {
        const SHAPE_FP: u64 = funga_stroma::fp_tag("stroma_test_net:FrameClass:v1");
        fn encode(&self, out: &mut Vec<u8>) {
            let tag: u8 = match self {
                Self::Durable => 0,
                Self::Disposable => 1,
                Self::Bulk => 2,
            };
            tag.encode(out);
        }

        fn encoded_len(&self) -> Option<usize> {
            Some(1)
        }

        fn encode_bounded(&self, out: &mut funga_stroma::BoundedEncoder) -> Result<bool, funga_stroma::CallError> {
            let tag: u8 = match self {
                Self::Durable => 0,
                Self::Disposable => 1,
                Self::Bulk => 2,
            };
            out.write_u8(tag)?;
            Ok(true)
        }

        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            match u8::decode(r)? {
                0 => Ok(Self::Durable),
                1 => Ok(Self::Disposable),
                2 => Ok(Self::Bulk),
                other => Err(DecodeError(format!("unknown FrameClass tag {other}"))),
            }
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "net/Send@1", key = (), reply = ())]
    pub struct NetSend {
        pub to: String,
        pub class: FrameClass,
        pub payload: Vec<u8>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Event)]
    #[event(name = "net/Recv@1", key = ())]
    pub struct NetRecv {
        pub from: String,
        pub class: FrameClass,
        pub payload: Vec<u8>,
    }
}

pub fn frame_class_to_tag(c: net::FrameClass) -> u8 {
    match c {
        net::FrameClass::Durable => 0,
        net::FrameClass::Disposable => 1,
        net::FrameClass::Bulk => 2,
    }
}

pub fn tag_to_frame_class(t: u8) -> net::FrameClass {
    match t {
        0 => net::FrameClass::Durable,
        1 => net::FrameClass::Disposable,
        _ => net::FrameClass::Bulk,
    }
}

// Atomic handler writes

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/AtomicState@1", key = ())]
pub struct AtomicState {
    pub n: u64,
    pub tag: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/AtomicItem@1", key = String)]
pub struct AtomicItem {
    pub n: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Event)]
#[event(name = "$module/AtomicNotify@1", key = ())]
pub struct AtomicNotify {
    pub n: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Message)]
#[message(name = "atomic-ext/Ping@1", key = (), reply = ())]
pub struct AtomicPing {
    pub n: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Message)]
#[message(name = "atomic-ext/Slow@1", key = (), reply = u64)]
pub struct AtomicSlow {
    pub v: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/AtomicCmd@1", key = (), reply = Result<u64, CallError>)]
pub enum AtomicCmd {
    SyncCommit { n: u64, remove_key: Option<String> },
    SyncFail { n: u64 },
    SyncTrap { n: u64 },
    AsyncCommit { n: u64 },
    AsyncFailAfterAwait { n: u64 },
    AsyncTrapAfterAwait { n: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/AtomicSyncCmd@1", key = (), reply = Result<u64, CallError>)]
pub enum AtomicSyncCmd {
    Commit { n: u64, remove_key: Option<String> },
    Fail { n: u64 },
    Trap { n: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/AtomicReadPair@1", key = (), reply = (u64, Option<u64>))]
pub struct AtomicReadPair;

// Await-point crash injection and timer classes

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "crash-ext/Out@1", key = (), reply = ())]
pub struct CrashOut {
    pub id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "crash-ext/RecordPut@1", key = (), reply = ())]
pub struct CrashRecordPut {
    pub key: String,
    pub val: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/CrashCmd@1", key = (), reply = Result<u64, CallError>)]
pub enum CrashCmd {
    BuggyEmitThenPersist { id: u64 },
    SafePersistThenEmit { id: u64 },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/TimerTicks@1", key = ())]
pub struct TimerTicks {
    pub periodic: u64,
    pub oneshot: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/TimerCmd@1", key = (), reply = ())]
pub enum TimerCmd {
    StartPeriodic { period_ms: u64 },
    StartOneShot { delay_ms: u64 },
}

// Family read stability and FamilySlot/LogSlot in #[derive(Inputs)]

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/FamEntry@1", key = String)]
pub struct FamEntry {
    pub v: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/FamLogEntry@1", key = u64)]
pub struct FamLogEntry {
    pub msg: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/FamTestCmd@1", key = (), reply = Result<u64, CallError>)]
pub enum FamTestCmd {
    SeedAndReadLoop { keys: u32, loops: u32 },
    ReadLoopOnly { key: String, loops: u32 },
    FailAfterBundleWrite { key: String, msg: String },
    ReadBundleCounts,
}

// Network frame class round-trip

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/NetTestCmd@1", key = (), reply = ())]
pub struct NetTestCmd {
    pub to: String,
    pub class_tag: u8,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/NetRecvLog@1", key = ())]
pub struct NetRecvLog {
    pub frames: Vec<(String, u8, Vec<u8>)>,
}

// Relative own-kinds

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "RelCount@1", key = ())]
pub struct RelCount(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "RelInc@1", key = (), reply = u32)]
pub struct RelInc(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Event)]
#[event(name = "RelTick@1", key = ())]
pub struct RelTick(pub u32);

// Exporter & importer types

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "rebind-exp/Val@1", key = ())]
pub struct ExpState {
    pub ver: u32,
    pub n: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "rebind-exp/Call@1", key = (), reply = String)]
pub struct ExpCall(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "rebind-exp/Bump@1", key = (), reply = u64)]
pub struct ExpBump(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Event)]
#[event(name = "rebind-exp/Ev@1", key = ())]
pub struct ExpEv(pub String);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "rebind-exp/OpenVal@1", key = ())]
pub struct ExpOpenState {
    pub ver: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rebind-exp/OpenCmd@1", key = (), reply = u32)]
pub struct ExpOpenCmd(pub u32);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "rebind-exp/DynItem@1", key = String)]
pub struct ExpDynItem {
    pub label: String,
}

fn on_exp_call(msg: In<ExpCall>, st: Read<ExpState>) -> Reply<String> {
    let ver = st.get().ok().flatten().map(|s| s.ver).unwrap_or(0);
    Reply(format!("v{ver}:{}", msg.0))
}

fn on_exp_bump(msg: In<ExpBump>, state: &mut ExpState, ev: Emit<ExpEv>) -> Reply<u64> {
    state.n = state.n.saturating_add(msg.0);
    let _ = ev.emit(ExpEv(format!("v{}:{}", state.ver, state.n)));
    Reply(state.n)
}

fn on_exp_open_cmd(msg: In<ExpOpenCmd>) -> Reply<u32> {
    Reply(msg.0.saturating_add(1))
}

pub fn build_exporter(ver: u32, s: &mut Setup) {
    let val = s.state_with((), ExpState { ver, n: 0 });
    let _open_val = s.state_with((), ExpOpenState { ver });
    let dyn_fam = s.family_slot::<ExpDynItem>(());
    for i in 1..=3u32 {
        let _ = dyn_fam.put(
            format!("row/{i}"),
            ExpDynItem {
                label: format!("item-{i}"),
            },
        );
    }
    let call = s.message::<ExpCall>(());
    let bump = s.message::<ExpBump>(());
    let ev = s.event::<ExpEv>(());
    let open_cmd = s.message::<ExpOpenCmd>(());
    s.actor(on_exp_call, (call, val.read_only()));
    s.actor(on_exp_open_cmd, open_cmd);
    s.group(val).on_with(bump, on_exp_bump, (ev,)).finish();
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "rebind-imp/Obs@1", key = ())]
pub struct ImpObserved {
    pub watched: Vec<(u32, u64)>,
    pub events: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "rebind-imp/Cmd@1", key = (), reply = Result<String, CallError>)]
pub enum ImpCmd {
    CallExp(String),
    ReadExp,
    Summary,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "rebind-imp/RelClientCmd@1", key = (), reply = Result<(u32, u32), CallError>)]
pub enum RelClientCmd {
    BumpBoth(u32),
    ReadBoth,
}

// Hostile module probe, memory bomb, decode-failure, and attack command types

#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct OpenProbeReport {
    pub allowed: Vec<String>,
    pub refused: Vec<String>,
    pub dyn_keys: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Probe@1", key = (), reply = OpenProbeReport)]
pub struct OpenProbeCmd;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/MemSpam@1", key = u32)]
pub struct MemSpam(pub Vec<u8>);

#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct MemBombReport {
    pub ok: u32,
    pub err: u32,
    pub oom: u32,
    pub last_err: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/MemBomb@1", key = (), reply = Result<MemBombReport, CallError>)]
pub enum MemBombCmd {
    FillInOneTxn { start: u32, count: u32, size: u32 },
    PutOne { key: u32, size: u32 },
    RemoveRange { start: u32, count: u32 },
    AbortAfterFill { start: u32, count: u32, size: u32 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecMsgShort(pub i32);

impl Codec for DecMsgShort {
    fn encoded_len(&self) -> Option<usize> {
        self.0.encoded_len()
    }
    const SHAPE_FP: u64 = <DecMsgFull as Codec>::SHAPE_FP;
    fn encode(&self, w: &mut Vec<u8>) {
        self.0.encode(w);
    }
    fn decode(r: &mut funga_stroma::Reader<'_>) -> Result<Self, funga_stroma::DecodeError> {
        Ok(Self(i32::decode(r)?))
    }
}

impl funga_stroma::Kind for DecMsgShort {
    const NAME: &'static str = "dec/Cmd@1";
    const KIND_FP: u64 = <DecMsgFull as funga_stroma::Kind>::KIND_FP;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}

impl funga_stroma::RequestKind for DecMsgShort {
    type Reply = ();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "dec/Cmd@1", key = (), reply = ())]
pub struct DecMsgFull {
    pub rows: i32,
    pub mark: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DecStateShort(pub u8);

impl Codec for DecStateShort {
    const SHAPE_FP: u64 = <DecStateFull as Codec>::SHAPE_FP;
    fn encode(&self, w: &mut Vec<u8>) {
        self.0.encode(w);
    }
    fn decode(r: &mut funga_stroma::Reader<'_>) -> Result<Self, funga_stroma::DecodeError> {
        Ok(Self(u8::decode(r)?))
    }
}

impl funga_stroma::Kind for DecStateShort {
    const NAME: &'static str = "$module/BadState@1";
    const KIND_FP: u64 = <DecStateFull as funga_stroma::Kind>::KIND_FP;
    type Key = ();
    type Shape = funga_stroma::StateShape;
}

impl funga_stroma::StateKind for DecStateShort {
    type Backing = funga_stroma::SnapshotBacking;
}
impl funga_stroma::StateData for DecStateShort {}
impl funga_stroma::StateOut for DecStateShort {}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "hostile-dec/BadState@1", key = ())]
pub struct DecStateFull {
    pub a: u64,
    pub b: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecEvShort(pub u8);

impl Codec for DecEvShort {
    const SHAPE_FP: u64 = <DecEvFull as Codec>::SHAPE_FP;
    fn encode(&self, w: &mut Vec<u8>) {
        self.0.encode(w);
    }
    fn decode(r: &mut funga_stroma::Reader<'_>) -> Result<Self, funga_stroma::DecodeError> {
        Ok(Self(u8::decode(r)?))
    }
}

impl funga_stroma::Kind for DecEvShort {
    const NAME: &'static str = "$module/BadEv@1";
    const KIND_FP: u64 = <DecEvFull as funga_stroma::Kind>::KIND_FP;
    type Key = ();
    type Shape = funga_stroma::EventShape;
}

impl funga_stroma::EventKind for DecEvShort {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Event)]
#[event(name = "hostile-dec/BadEv@1", key = ())]
pub struct DecEvFull {
    pub code: u32,
    pub extra: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/WasmCmd@1", key = (), reply = String)]
pub struct WasmRecvCmd {
    pub a: u64,
    pub b: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "dec/HostState@1", key = ())]
pub struct DecHostStateFull {
    pub x: u64,
    pub y: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/DecDrive@1", key = (), reply = Result<String, CallError>)]
pub enum DecDriveCmd {
    TellOldShape(i32),
    AskOldShape(i32),
    TellNewShape(i32, u64),
    PublishShortState(u8),
    EmitShortEv(u8),
    ReadHostState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "hostile-sink/Sink@1", key = (), reply = ())]
pub struct HostileSinkMsg(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "hostile-sink/Hold@1", key = (), reply = u64)]
pub struct HostileHoldReq(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Event)]
#[event(name = "$module/BigEv@1", key = ())]
pub struct HostileBigEv(pub Vec<u8>);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/CalState@1", key = ())]
pub struct HostileCalState(pub Vec<u8>);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/AttackCmd@1", key = (), reply = Result<String, CallError>)]
pub enum HostileAttackCmd {
    FamilyKeysFlood { start: u32, count: u32 },
    FamilyOpenFlood { start: u32, count: u32 },
    TellBurst { count: u32, tag_base: u64 },
    TellReserveAndHold { count: u32, tag_base: u64 },
    TellReserveThenFail { count: u32, tag_base: u64 },
    SpawnTaskThenFail { tag: u64, trap: bool },
    SpawnTaskThenOk { tag: u64 },
    AfterTest { delay_ms: u64, tag: u64, fail: bool },
    SendThenAsks { asks: u32, tag: u64 },
    OneShotSleepWithStagedTell { ms: u64, tag: u64 },
    OneShotSleepClean { ms: u64 },
    SpawnBigNames { count: u32, name_len: u32 },
    EmitFloodNonTxn { count: u32, payload_len: u32 },
    PlaceholderOpenAndDrop { start: u32, count: u32 },
    AllocHandles { start: u32, count: u32 },
    PublishCalState { size: u32, fill: u8 },
    StartTimers { count: u32, ms: u64 },
    BogusDecodeFail { raw: u64, count: u32 },
    WritableFamilyOpenFlood { start: u32, count: u32, pad_len: u32 },
    MountTimerLogFlood { count: u32 },
}
