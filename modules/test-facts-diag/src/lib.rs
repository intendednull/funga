//! Diagnostic WebAssembly module that inspects the running host strictly through published
//! `funga_stroma::facts` states.

use funga_stroma::facts::{
    ActorFactsState, ClockFacts, HealthState, LogHistory, ModuleFactsState, SlotFactsState, SupervisionState,
};
use funga_stroma::{CallError, In, Inputs, Read, Reply, Setup};
use funga_trametes::StoreStats;
use test_perm_types::{DiagInspectReq, DiagSnapshot};

#[derive(Inputs)]
struct DiagReads {
    module_facts: Read<ModuleFactsState>,
    slot_facts: Read<SlotFactsState>,
    actor_facts: Read<ActorFactsState>,
    clock_facts: Read<ClockFacts>,
    log_history: Read<LogHistory>,
    health: Read<HealthState>,
    supervision: Read<SupervisionState>,
    store_stats: Read<StoreStats>,
}

fn on_inspect(_req: In<DiagInspectReq>, r: DiagReads) -> Reply<Result<DiagSnapshot, CallError>> {
    let module_facts = match r.module_facts.get() {
        Ok(opt) => opt.unwrap_or_default(),
        Err(e) => return Reply(Err(e)),
    };
    let slot_facts = match r.slot_facts.get() {
        Ok(opt) => opt.unwrap_or_default(),
        Err(e) => return Reply(Err(e)),
    };
    let actor_facts = match r.actor_facts.get() {
        Ok(opt) => opt.unwrap_or_default(),
        Err(e) => return Reply(Err(e)),
    };
    let clock_facts = match r.clock_facts.get() {
        Ok(opt) => opt.unwrap_or_default(),
        Err(e) => return Reply(Err(e)),
    };
    let log_history = match r.log_history.get() {
        Ok(opt) => opt.unwrap_or_default(),
        Err(e) => return Reply(Err(e)),
    };
    let health = match r.health.get() {
        Ok(opt) => opt.unwrap_or_default(),
        Err(e) => return Reply(Err(e)),
    };
    let supervision = match r.supervision.get() {
        Ok(opt) => opt.unwrap_or_default(),
        Err(e) => return Reply(Err(e)),
    };
    let store_stats = r.store_stats.get().ok().flatten();
    Reply(Ok(DiagSnapshot {
        module_facts,
        slot_facts,
        actor_facts,
        clock_facts,
        log_history,
        health,
        supervision,
        store_stats,
    }))
}

#[funga_stroma::module(
    name = "facts-diag",
    version = "1.0.0",
    memory_soft = 8_388_608,
    exports = [DiagInspectReq],
    needs = [
        read(ModuleFactsState),
        read(SlotFactsState),
        read(ActorFactsState),
        read(ClockFacts),
        read(LogHistory),
        read(HealthState),
        read(SupervisionState),
        opt_read(StoreStats),
    ],
)]
fn entry(s: &mut Setup) {
    let inspect = s.message::<DiagInspectReq>(());
    let module_facts = s.import_state::<ModuleFactsState>(());
    let slot_facts = s.import_state::<SlotFactsState>(());
    let actor_facts = s.import_state::<ActorFactsState>(());
    let clock_facts = s.import_state::<ClockFacts>(());
    let log_history = s.import_state::<LogHistory>(());
    let health = s.import_state::<HealthState>(());
    let supervision = s.import_state::<SupervisionState>(());
    let store_stats = s.import_optional_state::<StoreStats>("main");
    s.actor(
        on_inspect,
        (
            inspect,
            DiagReadsWiring {
                module_facts,
                slot_facts,
                actor_facts,
                clock_facts,
                log_history,
                health,
                supervision,
                store_stats,
            },
        ),
    );
}
