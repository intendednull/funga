//! Shared message, state, and event types for handler-group watch and caller-identity module tests.
use funga_stroma::{Codec, Event, Message, State};

/// External host-owned config state watched by the group service module.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "ext/Cfg@1", key = ())]
pub struct ExtCfg(pub u64);

/// External host-owned event handled in the same group as `ExtCfg` and `SvcGroupCall`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Event)]
#[event(name = "ext/Ev@1", key = ())]
pub struct ExtEv(pub u64);

/// Recorded observation of one `Batch<M>` invocation.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct BatchObs {
    pub labels: Vec<String>,
    pub sender: Option<String>,
    pub try_sender: Result<Option<String>, String>,
}

/// Handler-group state owned and exported by `test-group-service`.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "SvcState@1", key = ())]
pub struct SvcState {
    pub last_cfg: u64,
    pub cfg_runs: u64,
    pub log: Vec<String>,
    pub local_hits: u64,
    pub batch_obs: Vec<BatchObs>,
}

/// Batch request on `test-group-service` recording sender attribution.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "SvcBatchItem@1", key = (), reply = ())]
pub struct SvcBatchItem {
    pub label: String,
    pub fail_on_err: bool,
}

/// Fixed-prefix batch request served by a native host plugin for native-vs-module parity tests.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "nat/BatchItem@1", key = (), reply = ())]
pub struct NatBatchItem {
    pub label: String,
    pub fail_on_err: bool,
}

/// Reply returned by `SvcGroupCall`.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct SvcGroupReply {
    pub sender_before: Option<String>,
    pub sender_after: Option<String>,
    pub try_sender_after: Result<Option<String>, String>,
    pub last_cfg: u64,
    pub cfg_runs: u64,
    pub local_hits: u64,
}

/// Async group request on `test-group-service`.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "SvcGroupCall@1", key = (), reply = SvcGroupReply)]
pub struct SvcGroupCall {
    pub label: String,
    pub sleep_ms: u64,
}

/// Reply returned by `SvcWhoSync` and `SvcWhoAsync`.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct WhoReply {
    pub before_await: Option<String>,
    pub after_await: Option<String>,
    pub try_after: Result<Option<String>, String>,
    pub self_name: String,
}

/// Sync request returning the host-authenticated caller module name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "SvcWhoSync@1", key = (), reply = WhoReply)]
pub struct SvcWhoSync;

/// Async request returning the host-authenticated caller module name before and after `.await`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "SvcWhoAsync@1", key = (), reply = WhoReply)]
pub struct SvcWhoAsync {
    pub sleep_ms: u64,
}

/// Keyed request using the `$module/` prefix to test keyed module grants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/KeyedWho@1", key = String, reply = Option<String>)]
pub struct KeyedWho;

/// Command dispatched to `test-group-caller` instances.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "CallerCmd@1", key = (), reply = CallerReply)]
pub enum CallerCmd {
    CallSync,
    CallAsync(u64),
    CallGroup(String, u64),
    CallKeyed,
    SendSvcBatch(Vec<String>),
    AskSvcBatch { label: String, fail_on_err: bool },
    SendNatBatch(Vec<String>),
    AskNatBatch { label: String, fail_on_err: bool },
}

/// Reply returned by `test-group-caller`.
#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub enum CallerReply {
    Who(WhoReply),
    Group(SvcGroupReply),
    Keyed(Option<String>),
    Ack,
    Err(String),
}
