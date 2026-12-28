//! Shared wire types for WebAssembly module ABI, memory, window, binding, and replay tests.

use funga_stroma::{CallError, Codec, Event, Message, State, WindowSpec};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Codec)]
pub enum FrameClass {
    #[default]
    Durable,
    Disposable,
    Bulk,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Message)]
#[message(name = "net/Send@1", key = (), reply = ())]
pub struct NetSend {
    pub to: String,
    pub class: FrameClass,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Event)]
#[event(name = "net/Recv@1", key = ())]
pub struct NetRecv {
    pub from: String,
    pub class: FrameClass,
    pub payload: Vec<u8>,
}

// Room family, network endpoint, and import-binding recorder

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Delivered@1", key = [u8; 32])]
pub struct DeliveredRow {
    pub sender: String,
    pub seq: u64,
    pub lamport: u64,
    pub text: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Shown@1", key = (u64, [u8; 32]))]
pub struct ShownRow {
    pub sender: String,
    pub text: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Viewport@1", key = ())]
pub struct ViewportView {
    pub rows: Vec<String>,
    pub total_family_len: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum RoomReply {
    Delivered {
        total_ids: u32,
    },
    Found(Option<DeliveredRow>),
    ReadYourOwnWrites {
        before_commit: Option<DeliveredRow>,
    },
    Stats {
        dedup_len: u32,
        fam_len: u32,
        viewport_tail_len: u32,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/RoomCmd@1", key = (), reply = Result<RoomReply, CallError>)]
pub enum RoomCmd {
    DeliverBatch {
        start_seq: u64,
        count: u32,
        pad_len: u32,
        broadcast_net: bool,
    },
    SendChat {
        peer: String,
        seq: u64,
        text: String,
    },
    PutAndReadOwn {
        id: [u8; 32],
        seq: u64,
        text: String,
    },
    GetDelivered([u8; 32]),
    Stats,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/NetStats@1", key = ())]
pub struct NetStats {
    pub received_frames: u32,
    pub frames: Vec<(String, Vec<u8>)>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Transcript@1", key = ())]
pub struct RecorderTranscript {
    pub recorded_frames: Vec<(String, FrameClass, Vec<u8>)>,
}

/// Exported by the recorder module as `$module/Send@1` -> `"recorder/Send@1"`.
/// Field names, types, key `()`, and reply `()` match `test_peer::net::NetSend` (`"net/Send@1"`)
/// so `KIND_FP` is identical for `LoadOpts::bind_import("net/Send@1", "recorder/Send@1")`.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Send@1", key = (), reply = ())]
pub struct RecorderSend {
    pub to: String,
    pub class: FrameClass,
    pub payload: Vec<u8>,
}

/// Mismatched wire shape (`reply = u32`, different fields) to test `ShapeFingerprintMismatch`
/// rejection on `LoadOpts::bind_import`.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/WrongSend@1", key = (), reply = u32)]
pub struct WrongShapeSend {
    pub target_code: u64,
}

// Single-encode allocation audit

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/AllocState@1", key = ())]
pub struct AllocState {
    pub seq: u64,
    pub tag: [u8; 32],
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/AllocRow@1", key = u64)]
pub struct AllocRow {
    pub seq: u64,
    pub data: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Event)]
#[event(name = "$module/AllocEv@1", key = ())]
pub struct AllocEv {
    pub seq: u64,
    pub data: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "alloc_test/Sink@1", key = (), reply = ())]
pub struct AllocPing {
    pub seq: u64,
    pub data: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub struct AllocReport {
    pub cold_allocs: u64,
    pub cold_bytes: u64,
    pub warm_allocs: u64,
    pub warm_bytes: u64,
    pub iters: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/AllocCmd@1", key = (), reply = Result<AllocReport, CallError>)]
pub enum AllocCmd {
    SanityVecAlloc,
    AuditStatePublish { warm_iters: u32 },
    AuditFamilyPut { warm_iters: u32 },
    AuditEmit { warm_iters: u32 },
    AuditSend { warm_iters: u32 },
    BatchPut16 { base_key: u64 },
}

// Windows, send places, atomic batches, replay, pattern grants, and ingress checks

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "abi_suite/WinRow@1", key = i64)]
pub struct WinRow {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "$module/WinCursor@1", key = ())]
pub struct WinCursor(pub WindowSpec<i64>);

impl Default for WinCursor {
    fn default() -> Self {
        Self(WindowSpec::tail(3))
    }
}

impl AsRef<WindowSpec<i64>> for WinCursor {
    fn as_ref(&self) -> &WindowSpec<i64> {
        &self.0
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/WinObserved@1", key = ())]
pub struct WinObserved {
    pub tail_keys: Vec<i64>,
    pub head_keys: Vec<i64>,
    pub around_keys: Vec<i64>,
    pub total_len: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/BigRow@1", key = u64)]
pub struct BigRow {
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "abi_suite/SinkMsg@1", key = (), reply = ())]
pub struct SinkMsg(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "abi_suite/SetupDeclSink@1", key = (), reply = ())]
pub struct SetupDeclSink(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "abi_suite/UndeclSink@1", key = (), reply = ())]
pub struct UndeclSink(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "abi_suite/KeyedChild@1", key = u32, reply = ())]
pub struct KeyedChildMsg(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "abi_suite/IdleTarget@1", key = u32, reply = ())]
pub struct IdleTargetMsg(pub u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/BatchState@1", key = ())]
pub struct BatchState {
    pub val: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/BatchRow@1", key = u64)]
pub struct BatchRow {
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Event)]
#[event(name = "$module/BatchEv@1", key = ())]
pub struct BatchEv(pub u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/ReplayState@1", key = ())]
pub struct ReplayState {
    pub acc: u64,
    pub steps: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "RoomTopic@1", key = ())]
pub struct RoomTopic {
    pub title: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "RoomTopicPush@1", key = (), reply = ())]
pub struct RoomTopicPush(pub String);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/ObservedRooms@1", key = ())]
pub struct ObservedRooms {
    pub instances: Vec<String>,
    pub updates: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum SuiteReply {
    SinglePollWasPending {
        first_poll_pending: bool,
        awaited_val: Option<WinRow>,
    },
    OkCount(u32),
    StateAndLocal {
        state_val: Option<u64>,
        local_runs: u64,
    },
    ReplayAcc(u64),
    GuestMemBytes(u64),
    /// FNV-1a checksum and length of a `HoldLargeIngress` payload, computed by the guest.
    EchoChecksum {
        checksum: u64,
        len: u32,
    },
    /// Integrity of every live guest-heap `Vec`/`String` held across ingress turns.
    HeldIntegrity {
        ok: u32,
        bad: u32,
        total: u32,
    },
    /// Result of `SimulateDecodeErrIngressState`: the oversized buffer, the repaired small
    /// buffer, and whether `stroma2_alloc(8192)` replaced it.
    IngressRepair {
        big_ptr: u32,
        small_ptr: u32,
        in_ptr: u32,
        replaced: bool,
        payload_len: u32,
    },
    /// Counters from the synchronous `Watch<ExtWatchState>` pass-node actor.
    ExtWatchOutcome {
        delivered: u32,
        refused: u32,
        last_epoch: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/SuiteCmd@1", key = (), reply = Result<SuiteReply, CallError>)]
pub enum SuiteCmd {
    SinglePollFamilyGet(i64),
    SetWindowCursor(WindowSpec<i64>),
    FloodBigRows {
        start: u64,
        count: u32,
        row_bytes: u32,
    },
    BurstDeclaredSend(u32),
    BurstSetupDeclaredSend(u32),
    TrySyncUndeclaredSend(u64),
    TryAsyncUndeclaredSend {
        count: u32,
        fail_after: bool,
    },
    KeyedSendAsync {
        keys: Vec<u32>,
        fail_after: bool,
    },
    DynamicInstanceSend {
        instance: String,
        text: String,
    },
    StageMultiBatch {
        state_val: u64,
        emit_val: u64,
        send_val: u64,
        fam_key: u64,
        fam_bytes: u32,
    },
    ReadBatchStateAndLocal,
    ReplayStep(u64),
    SpawnQuietDeclaredSenders {
        start: u32,
        count: u32,
    },
    /// Hold a large ingress payload plus optional fresh guest-heap `Vec`/`String`
    /// allocations across turns to test ingress buffer pointer safety.
    HoldLargeIngress {
        seq: u32,
        payload: Vec<u8>,
        hold_bytes: u32,
    },
    /// Re-checksum every payload/`Vec`/`String` held by `HoldLargeIngress` across turns.
    VerifyHeldIngress,
    /// Synthesize the oversized retained `INGRESS_BUF` state left by an `ENTER_ERR_DECODE`
    /// early return (the `payload` keeps this entry above 64 KiB so the host drops its cached
    /// pointer for this turn), then verify a small alloc repairs it.
    SimulateDecodeErrIngressState {
        payload: Vec<u8>,
        big_bytes: u32,
    },
    /// Read the synchronous external-`Watch` bridge counters.
    ReadExtWatchOutcome,
}

// External watch bridge

/// Externally owned state watched by a synchronous pass-node actor inside `test-abi-suite`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "abi_suite/ExtWatchState@1", key = ())]
pub struct ExtWatchState {
    pub epoch: u64,
}

/// Declared `To<M>` target the synchronous external-`Watch` actor sends on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "abi_suite/ExtWatchSink@1", key = (), reply = ())]
pub struct ExtWatchSink(pub u64);

/// Guest-owned outcome state published by the synchronous external-`Watch` pass node.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/ExtWatchOutcome@1", key = ())]
pub struct ExtWatchOutcome {
    pub delivered: u32,
    pub refused: u32,
    pub last_epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/AsyncSendRollback@1", key = (), reply = u32)]
pub struct AsyncSendRollbackMsg {
    pub count: u32,
    pub keyed: bool,
    pub fail_after: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/StageBatchMsg@1", key = (), reply = u32)]
pub struct StageBatchMsg {
    pub state_val: u64,
    pub emit_val: u64,
    pub send_val: u64,
    pub fam_key: u64,
    pub fam_bytes: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/Idle16Ping@1", key = (), reply = u64)]
pub struct Idle16Ping(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/Idle64Ping@1", key = (), reply = u64)]
pub struct Idle64Ping(pub u64);

// Strict 2 MiB linear memory module

#[derive(Debug, Clone, Copy, PartialEq, Eq, Codec)]
pub enum StrictMemReply {
    CurrentPages(u32),
    GrowPrevPages(i64),
    AllocatedBytes(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/StrictMemCmd@1", key = (), reply = StrictMemReply)]
pub enum StrictMemCmd {
    CurrentPages,
    TryGrowPages(u32),
    AllocWithin(u32),
    CrashNow,
}
