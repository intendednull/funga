//! A native task spawned by a plugin bound to a module's grants is still subject to those grants.
use funga_stroma::{CallError, Ctx, In, Key, Local, Message, Plugin, Reply, Runtime, Setup, SetupError, To, local};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::perm::Dir;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "bound_name/Who@1", key = (), reply = ())]
struct Who(String);

type CallLog = Arc<Mutex<Vec<(String, Result<Option<String>, String>)>>>;
type Log = Local<CallLog>;

struct Service(CallLog);

async fn who(m: In<Who>, ctx: Ctx, log: Log) -> Reply<()> {
    let what = m.into_inner().0;
    log.lock().unwrap().push((what, ctx.try_sender_module_name()));
    Reply(())
}

impl Plugin for Service {
    type Face = To<Who>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Who>, SetupError> {
        let ask = s.message::<Who>(());
        s.actor(who, (ask, (), local(self.0)));
        Ok(ask)
    }
}

#[test]
fn a_native_task_of_a_bound_plugin_needs_the_grants_too() {
    type SendResults = Arc<Mutex<Vec<Result<(), CallError>>>>;
    struct Pump(To<Who>, SendResults);
    impl Plugin for Pump {
        type Face = ();
        fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
            s.bind_grants_module("mod-b");
            let Pump(who, got) = self;
            let task = async move {
                funga_stroma::sleep(Duration::from_millis(1)).await.unwrap();
                got.lock().unwrap().push(who.try_send(Who("task".into())));
            };
            s.native_tasks()
                .spawn("pump", task)
                .map_err(|e| SetupError::new("pump", format!("{e:?}"), ""))
        }
    }
    let rt = Runtime::stepped(26);
    let (_c, core) = rt.add(CorePlugins::default(), ()).unwrap();
    let host = core.loader.as_ref().unwrap().host.clone();
    let log = Arc::new(Mutex::new(vec![]));
    let (_, who) = rt.add(Service(log.clone()), ()).unwrap();
    let got = Arc::new(Mutex::new(vec![]));
    // The clock is granted for sleep, but not the service it sends to.
    host.grants().grant("mod-b", "core/Now@1", Dir::Service, None, "test");
    rt.add(Pump(who, got.clone()), "pump").unwrap();
    rt.advance_by(Duration::from_millis(5), 100_000);
    let got = got.lock().unwrap().clone();
    assert!(matches!(got[..], [Err(CallError::Refused(_))]), "{got:?}");
    assert_eq!(log.lock().unwrap().len(), 0);
}
