//! Application and plugin code depending on `funga-stroma` and `funga-stroma-host` cannot reach
//! into `funga_stroma_core` or private runtime, handle, and host internals, while public
//! diagnostics (`Runtime::live_*_count`, `Host::slots_of_module`, `Arrangement::for_runtime`)
//! compile cleanly.

use funga_stroma::{Event, Key, Message, Plugin, Read, Runtime, Setup, SetupError, State, To};
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{Host, ModShared};
use funga_stroma_host::wt::WtEngine;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "reachin/Counter@1", key = ())]
struct Counter(u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "reachin/Ping@1", key = ())]
struct Ping;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Event)]
#[event(name = "reachin/Tick@1", key = ())]
struct Tick;

// Documented usage (including clean `Runtime` and `Host` diagnostics) compiles cleanly:
struct GoodPlugin;
impl Plugin for GoodPlugin {
    type Face = (Read<Counter>, To<Ping>);
    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let st = s.state::<Counter>(());
        let msg = s.message::<Ping>(());
        Ok((st.read_only(), msg))
    }
}

fn good_diagnostics(rt: &Runtime, host: &Host, m: &ModShared) -> (usize, usize, usize, usize) {
    (
        rt.live_slot_count(),
        rt.live_actor_count(),
        rt.live_scope_count(),
        host.slots_of_module(m).len(),
    )
}

// Reach-in attempts must fail to compile:
struct BadReachInPlugin;
impl Plugin for BadReachInPlugin {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let _sys = s.native_system();
        let _scope = s.native_scope();
        let _reexport: Option<funga_stroma::funga_stroma_core::System> = None;
        let _priv_mod: Option<funga_stroma::native_rt::Runtime> = None;

        let st = s.state::<Counter>(());
        let rd = st.read_only();
        let msg = s.message::<Ping>(());
        let ev = s.event::<Tick>(()).read_only();
        let fam = s.family::<Counter>();

        let _ = st.core;
        let _ = st.cell;
        let _ = rd.core;
        let _ = rd.id;
        let _ = msg.core;
        let _ = msg.id;
        let _ = ev.subscribe(8, funga_stroma::EventOverload::DropOldest);
        let _ = fam.id;
        Ok(())
    }
}

fn bad_runtime_and_host_reachin(rt: &Runtime, host: &Host, m: &std::sync::Arc<ModShared>, eng: &WtEngine) {
    let _ = &rt.sys;
    let _ = &rt.rt;
    let _ = rt.sys();
    let _ = rt.rt();
    let _ = rt.sched();
    let _ = Runtime::from_real((), ());
    let b = Runtime::builder();
    let _ = &b.sched_cfg;
    let _ = b.policy(());
    let _ = &host.sys;
    let _ = &host.broker;
    let _ = &host.grants;
    let _ = &host.budget;
    let _ = &host.registry;
    let _ = &host.grants().notify;
    let _ = &host.grants().policy;
    let _ = &host.grants().user;
    let _ = &host.grants().prompts;
    let _ = &host.grants().version;
    let _ = &host.grants().checks;
    let _ = &host.grants().denials;
    let _ = &host.grants().enforce;
    let _ = &host.grants().honour_open;
    let _ = &m.sys;
    let _ = &m.exports;
    let _ = &m.scope;
    let _ = &m.sched_group;
    let _ = &m.decl;
    let _ = &m.account;
    let _ = funga_stroma_host::guest::HostState::new(m.clone(), 0);
    let _g: Option<funga_stroma_host::guest::GActor> = None;
    let _c: Option<funga_stroma_host::proxy::Conn> = None;
    let _d: Option<funga_stroma_host::module::Driver> = None;
    let _f: Option<funga_stroma_host::wt::WtFactory> = None;
    let _ = &eng.engine;
    let _ = &eng.linker;
    let arr = Arrangement::for_runtime(rt);
    let _ = arr.0;
}

fn main() {
    let _ = GoodPlugin;
    let _ = good_diagnostics;
    let _ = BadReachInPlugin;
    let _ = bad_runtime_and_host_reachin;
}
