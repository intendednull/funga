//! Outdated-version diagnostic module: declares imports of `core/ModuleFacts@1` and
//! `core/ModuleFactsReq@1` using the older v1 shape. Must fail cleanly with a missing-kind
//! diagnostic naming `@1` and hinting `@2` rather than decoding `@2` bytes.

use funga_stroma::{CallError, Codec, In, Message, Read, Reply, Setup, State, To};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct OldModuleFactsV1 {
    pub id: u32,
    pub name: String,
    pub status: String,
    pub instance_gen: u64,
    pub runs: u64,
    pub traps: u64,
    pub errors: u64,
    pub restarts: u64,
    pub kills: u64,
    pub cpu_ns: u64,
    pub live_handles: u64,
    pub guest_bytes: u64,
    pub host_bytes: i64,
    pub memory_bytes: u64,
    pub host_peak_bytes: i64,
    pub objects: u64,
    pub refused: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "core/ModuleFacts@1", key = ())]
pub struct OldModuleFactsStateV1 {
    pub modules: BTreeMap<String, OldModuleFactsV1>,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "core/ModuleFactsReq@1", key = (), reply = Option<OldModuleFactsV1>)]
pub struct OldModuleFactsReqV1(pub String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/OldFactsCheck@1", key = (), reply = Result<usize, CallError>)]
pub struct OldFactsCheckReq;

async fn on_old_facts_check(
    _m: In<OldFactsCheckReq>,
    st: Read<OldModuleFactsStateV1>,
    req: To<OldModuleFactsReqV1>,
) -> Reply<Result<usize, CallError>> {
    let s = match st.get() {
        Ok(v) => v.map(|x| x.modules.len()).unwrap_or(0),
        Err(e) => return Reply(Err(e)),
    };
    let r = match req.ask(OldModuleFactsReqV1("perm-guest".into())).await {
        Ok(v) => usize::from(v.is_some()),
        Err(e) => return Reply(Err(e)),
    };
    Reply(Ok(s.saturating_add(r)))
}

#[funga_stroma::module(
    name = "old-facts",
    exports = [OldFactsCheckReq],
    needs = [
        read(OldModuleFactsStateV1),
        call(OldModuleFactsReqV1),
    ],
)]
fn entry(s: &mut Setup) {
    let check = s.message::<OldFactsCheckReq>(());
    let st = s.import_state::<OldModuleFactsStateV1>(());
    let req = s.import_message::<OldModuleFactsReqV1>(());
    s.actor(on_old_facts_check, (check, st, req));
}
