//! What it costs the host to answer whether a module may do something, by what the module does. No WebAssembly runs here, so
//! that nothing else is measured. By hand:
//! `cargo test --release -p engine-tests --test gate_cost -- --ignored --nocapture --test-threads=1`
use engine_tests::{MockBehavior, MockFactory, make_req_spawn_spec_v2};
use funga_stroma::v2_wire::{
    EntryBody, OPEN_FLAG_DECLARE, OpenSlotOp, OutSpecV2, OutboxWriter, SHAPE_REQUEST, SHAPE_STATE,
};
use funga_stroma::{Codec, In, Key, Message, Plugin, Runtime, Setup, SetupError, State};
use funga_stroma_core::Key as _;
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_core::system::MANAGED_FAMILY_NS_TAG;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::engine::load_with_factory;
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::native;
use funga_stroma_host::perm::{Dir, UserOnlyPolicy};
use module_tests::synthetic::build_minimal_v2_wasm_with_decl;
use std::sync::Arc;
use std::time::Instant;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "other/Ask@1", key = ())]
struct Ask(u64);
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "other/Rows@1", key = String)]
struct Row(u64);

struct Other;
impl Plugin for Other {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        let ask = s.message::<Ask>(());
        s.actor(|_: In<Ask>| {}, ask);
        let rows = s.family_slot::<Row>(());
        for i in 0..100 {
            let _ = rows.put(format!("r{i}"), Row(i));
        }
        Ok(())
    }
}

/// How often one run of the handler does it.
const EACH: u32 = 8;
const RUNS: u32 = 400;
const ROUNDS: u32 = 15;

type Does = fn(&mut OutboxWriter, u64);

fn nothing(_: &mut OutboxWriter, _: u64) {}
fn publish(ow: &mut OutboxWriter, n: u64) {
    for i in 0..u64::from(EACH) {
        ow.write_publish(1, 2, false, &(n * 8 + i));
    }
}
fn timer(ow: &mut OutboxWriter, n: u64) {
    for _ in 0..EACH {
        ow.write_named_timer_arm(1, true, "t", 1_000_000, 3, &n);
    }
}
fn send(ow: &mut OutboxWriter, n: u64) {
    for i in 0..u64::from(EACH) {
        ow.write_send_async_handle(1, i + 1, 3, &n.to_bytes());
    }
}
fn row(ow: &mut OutboxWriter, _: u64) {
    for i in 0..u64::from(EACH) {
        ow.write_family_read_get(1, i + 1, 1, &"r7".to_string().encode_key());
    }
}

fn nanos_each(what: Does, by_key: bool) -> f64 {
    let (rt, cap) = Runtime::stepped_with_engine(5);
    let cap = Arc::new(cap);
    let (_, core) = rt.add(CorePlugins::default().without_supervision(), ()).unwrap();
    let host = core.loader.unwrap().host;
    host.grants().set_policy(Arc::new(UserOnlyPolicy));
    rt.add(Other, "other").unwrap();
    host.grants().grant("m", "core/Now@1", Dir::Service, None, "test");
    host.grants().grant("m", "other/Ask@1", Dir::Call, None, "test");
    if by_key {
        let key = "r7".to_string().encode_key();
        host.grants()
            .grant_key("m", "other/Rows@1", &key, Dir::Read, None, "test");
    } else {
        host.grants().grant("m", "other/Rows@1", Dir::Read, None, "test");
    }
    let behavior = Arc::new(MockBehavior {
        cap: cap.clone(),
        fail_instantiate_after_bytes: None,
        on_enter: Box::new(move |_, _, entry, ow| {
            let mut open = |handle, kind, shape, flags| {
                ow.write_open_slot(&OpenSlotOp {
                    handle,
                    kind,
                    shape,
                    ns: &[],
                    key: &[],
                    flags,
                    shape_fp: 0,
                });
            };
            match &entry.body {
                EntryBody::Init(_) => {
                    open(1, "m/Go@1", SHAPE_REQUEST, OPEN_FLAG_DECLARE);
                    open(2, "m/Out@1", SHAPE_STATE, OPEN_FLAG_DECLARE);
                    open(3, "other/Ask@1", SHAPE_REQUEST, 0);
                    ow.write_open_family(1, "other/Rows@1", &[MANAGED_FAMILY_NS_TAG], 0, 0);
                    let mut spec = make_req_spawn_spec_v2("doer", "m/Go@1", 1, true);
                    spec.outs.push(OutSpecV2 {
                        kind: "m/Out@1".into(),
                        shape: "state".into(),
                        handle: 2,
                        produces: true,
                    });
                    ow.write_spawn_actor(1, &spec);
                }
                EntryBody::RunActor(run) => {
                    what(ow, u64::from_bytes(&run.payload).unwrap());
                    ow.write_reply(run.token, 0, &());
                    ow.write_actor_turn_done(1, true);
                }
                _ => {}
            }
            Ok(())
        }),
    });
    let decl = r#"{"module":"m"}
{"export":"m/Go@1","shape":"request"}
{"export":"m/Out@1","shape":"state"}
{"need":"core/Now@1","shape":"service","dir":"service"}
{"need":"other/Ask@1","shape":"request","dir":"call"}
{"need":"other/Rows@1","shape":"family","dir":"read"}
"#;
    let opts = LoadOpts {
        name: Some("m".into()),
        ..Default::default()
    };
    let bytes = build_minimal_v2_wasm_with_decl(decl);
    let m = load_with_factory(&rt, &host, &cap, &bytes, Arc::new(MockFactory { behavior }), opts).unwrap();
    rt.run_until_settled(10_000);
    assert_eq!(m.status(), ModStatus::Running);
    let sys = rt.host_system().clone();
    let go = native::req(&sys, "m/Go@1", &[]).unwrap();
    let mut best = f64::MAX;
    for round in 0..ROUNDS {
        let mut spent = 0.0;
        for i in 0..RUNS {
            let n = u64::from(round * RUNS + i);
            go.send(&n.to_bytes(), 0, false, None, None, sys.rt.now(), 0).unwrap();
            let t = Instant::now();
            rt.run_until_settled(10_000);
            spent += t.elapsed().as_nanos() as f64;
        }
        best = best.min(spent / f64::from(RUNS));
    }
    assert_eq!(m.health().errors, 0);
    best
}

#[test]
#[ignore = "measures time"]
fn what_asking_costs() {
    let run = nanos_each(nothing, false);
    println!("a run that does nothing: {run:.0} ns");
    let all: [(&str, Does, bool); 5] = [
        ("publish", publish, false),
        ("send", send, false),
        ("named timer", timer, false),
        ("read a row, all granted", row, false),
        ("read a row, one granted", row, true),
    ];
    for (what, does, by_key) in all {
        let each = (nanos_each(does, by_key) - run) / f64::from(EACH);
        println!("{what}: {each:.0} ns");
    }
}
