//! Reads host runtime facts states through its imports so supervision gathers them on demand.
use funga_stroma::facts::{ActorFactsState, HealthState, ModuleFactsState, SlotFactsState};
use funga_stroma::{CallError, Codec, In, Inputs, Message, Read, Reply, Setup};

#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct FactsSnapshot {
    pub module_facts: ModuleFactsState,
    pub slot_facts: SlotFactsState,
    pub actor_facts: ActorFactsState,
    pub health: HealthState,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/InspectFacts@1", key = (), reply = Result<FactsSnapshot, CallError>)]
pub struct InspectFacts;

#[derive(Inputs)]
struct FactReads {
    module_facts: Read<ModuleFactsState>,
    slot_facts: Read<SlotFactsState>,
    actor_facts: Read<ActorFactsState>,
    health: Read<HealthState>,
}

fn on_inspect(_req: In<InspectFacts>, r: FactReads) -> Reply<Result<FactsSnapshot, CallError>> {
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
    let health = match r.health.get() {
        Ok(opt) => opt.unwrap_or_default(),
        Err(e) => return Reply(Err(e)),
    };
    Reply(Ok(FactsSnapshot {
        module_facts,
        slot_facts,
        actor_facts,
        health,
    }))
}

#[funga_stroma::module(
    name = "facts-reader",
    version = "1.0.0",
    memory_soft = 8_388_608,
    exports = [InspectFacts],
    needs = [
        read(ModuleFactsState),
        read(SlotFactsState),
        read(ActorFactsState),
        read(HealthState),
    ],
)]
fn entry(s: &mut Setup) {
    let inspect = s.message::<InspectFacts>(());
    let module_facts = s.import_state::<ModuleFactsState>(());
    let slot_facts = s.import_state::<SlotFactsState>(());
    let actor_facts = s.import_state::<ActorFactsState>(());
    let health = s.import_state::<HealthState>(());
    s.actor(
        on_inspect,
        (
            inspect,
            FactReadsWiring {
                module_facts,
                slot_facts,
                actor_facts,
                health,
            },
        ),
    );
}
