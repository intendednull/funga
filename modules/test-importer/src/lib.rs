//! Test importer module exercising exporter-rebirth auto-rebinding and instance-named imports
//! of relative own-kinds (`rel-a`, `rel-b`).
use funga_stroma::{CallError, In, Message, OptWatch, Read, Reply, Setup, To};
use test_ops_types::{ExpCall, ExpEv, ExpState, ImpCmd, ImpObserved, RelClientCmd, RelCount, RelInc};

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/RecordObs@1", key = (), reply = ())]
enum RecordObs {
    Watch(u32, u64),
    Event(String),
}

fn on_record_obs(msg: In<RecordObs>, obs: &mut ImpObserved) -> Reply<()> {
    match msg.into_inner() {
        RecordObs::Watch(v, n) => obs.watched.push((v, n)),
        RecordObs::Event(tag) => obs.events.push(tag),
    }
    Reply(())
}

fn on_imp_watch(val: OptWatch<ExpState>, rec: To<RecordObs>) {
    if let Some(val) = val.value() {
        let _ = rec.try_send(RecordObs::Watch(val.ver, val.n));
    }
}

fn on_imp_ev(ev: In<ExpEv>, rec: To<RecordObs>) {
    let _ = rec.try_send(RecordObs::Event(ev.into_inner().0));
}

async fn on_imp_cmd(
    msg: In<ImpCmd>,
    exp_call: To<ExpCall>,
    exp_read: Read<ExpState>,
    obs: Read<ImpObserved>,
) -> Reply<Result<String, CallError>> {
    match msg.into_inner() {
        ImpCmd::CallExp(arg) => Reply(exp_call.ask(ExpCall(arg)).await),
        ImpCmd::ReadExp => match exp_read.get() {
            Ok(Some(v)) => Reply(Ok(format!("v{}:{}", v.ver, v.n))),
            Ok(None) => Reply(Ok("empty".into())),
            Err(e) => Reply(Err(e)),
        },
        ImpCmd::Summary => {
            let o = obs.get().ok().flatten().unwrap_or_default();
            let w: Vec<String> = o.watched.iter().map(|(v, n)| format!("v{v}:{n}")).collect();
            Reply(Ok(format!("w=[{}];e=[{}]", w.join(","), o.events.join(","))))
        }
    }
}

async fn on_rel_client_cmd(
    msg: In<RelClientCmd>,
    a_inc: To<RelInc>,
    b_inc: To<RelInc>,
    a_read: Read<RelCount>,
    b_read: Read<RelCount>,
) -> Reply<Result<(u32, u32), CallError>> {
    match msg.into_inner() {
        RelClientCmd::BumpBoth(d) => {
            let a = match a_inc.ask(RelInc(d)).await {
                Ok(v) => v,
                Err(e) => return Reply(Err(e)),
            };
            let b = match b_inc.ask(RelInc(d.saturating_mul(10))).await {
                Ok(v) => v,
                Err(e) => return Reply(Err(e)),
            };
            Reply(Ok((a, b)))
        }
        RelClientCmd::ReadBoth => {
            let a = a_read.get().ok().flatten().map(|v| v.0).unwrap_or(0);
            let b = b_read.get().ok().flatten().map(|v| v.0).unwrap_or(0);
            Reply(Ok((a, b)))
        }
    }
}

#[funga_stroma::module(
    "rebind-imp",
    memory_soft = 4194304,
    export_open = [ImpObserved, ImpCmd, RelClientCmd],
    needs = [
        opt_read(ExpState),
        opt_call(ExpCall),
        opt_sub(ExpEv),
        opt_read("rel-a", RelCount),
        opt_read("rel-b", RelCount),
        opt_call("rel-a", RelInc),
        opt_call("rel-b", RelInc),
    ],
)]
fn entry(s: &mut Setup) {
    let exp_val = s.import_state::<ExpState>(());
    let exp_call = s.import_message::<ExpCall>(());
    let exp_ev = s.import_event::<ExpEv>(());
    let obs = s.state_with((), ImpObserved::default());
    let rec = s.private_message::<RecordObs>(());
    let cmd = s.message::<ImpCmd>(());
    s.group(obs).on(rec, on_record_obs).finish();
    s.actor(on_imp_watch, (exp_val, rec));
    s.actor(on_imp_ev, (exp_ev, rec));
    s.actor(on_imp_cmd, (cmd, exp_call, exp_val, obs.read_only()));

    let a_read = s.import_state_from::<RelCount>("rel-a", ());
    let b_read = s.import_state_from::<RelCount>("rel-b", ());
    let a_inc = s.import_message_from::<RelInc>("rel-a", ());
    let b_inc = s.import_message_from::<RelInc>("rel-b", ());
    let rel_cmd = s.message::<RelClientCmd>(());
    s.actor(on_rel_client_cmd, (rel_cmd, a_inc, b_inc, a_read, b_read));
}
