//! In a WASM module, a group handler that takes `&S` writes nothing back, while `&mut S` leaving
//! the state unchanged still records a no-op publish.
use funga_stroma::{Key, Message, Plugin, Runtime, Setup, SetupError, To};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Look@1", key = (), reply = u64)]
struct GuestLook;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/LookLong@1", key = (), reply = u64)]
struct GuestLookLong;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Leave@1", key = (), reply = u64)]
struct GuestLeave;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Add@1", key = (), reply = u64)]
struct GuestAdd(u64);

struct Asks;
impl Plugin for Asks {
    type Face = (To<GuestLook>, To<GuestLookLong>, To<GuestLeave>, To<GuestAdd>);
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        Ok((
            s.import_message_from("group-borrow", ()),
            s.import_message_from("group-borrow", ()),
            s.import_message_from("group-borrow", ()),
            s.import_message_from("group-borrow", ()),
        ))
    }
}

macro_rules! ask {
    ($rt:expr, $to:expr, $m:expr) => {{
        let (to, m) = ($to, $m);
        $rt.block_on(async move { to.ask(m).await }).unwrap()
    }};
}

#[test]
fn in_a_module_a_handler_that_looks_writes_nothing_back() {
    let rt = Runtime::builder().native_workers(2).module_workers(1).build();
    let (_, core) = rt.add(CorePlugins::default().without_supervision(), ()).unwrap();
    let host = core.loader.unwrap().host;
    let eng = wt_engine(WtConfig::default()).unwrap();
    let m = host
        .load(
            &module_tests::wasm("test-group-borrow"),
            &eng,
            &Arrangement::for_runtime(&rt),
            LoadOpts {
                name: Some("group-borrow".into()),
                ..Default::default()
            },
        )
        .unwrap();
    host.wait_status(&m.m, |s| matches!(s, ModStatus::Running), Duration::from_secs(20))
        .unwrap();
    let (_, f) = rt.add(Asks, ()).unwrap();
    assert_eq!(ask!(rt, f.3, GuestAdd(4)).unwrap(), 4);
    // What is written back unchanged counts as a no-op publish.
    let written = || rt.noop_publishes();
    let n = written();
    assert_eq!(
        (ask!(rt, f.0, GuestLook).unwrap(), ask!(rt, f.1, GuestLookLong).unwrap()),
        (4, 4)
    );
    assert_eq!(written(), n);
    assert_eq!(ask!(rt, f.2, GuestLeave).unwrap(), 4);
    assert_eq!(written(), n + 1);
    assert_eq!(ask!(rt, f.3, GuestAdd(1)).unwrap(), 5);
    host.unload(&m.m, Duration::from_secs(10)).unwrap();
}
