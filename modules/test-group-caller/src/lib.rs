//! WebAssembly caller module loaded under multiple instance names to verify host-authenticated
//! caller identity on `test-group-service` and native batch parity.
use funga_stroma::{In, Inputs, Reply, Setup, SetupError, To};
use test_group_types::{
    CallerCmd, CallerReply, KeyedWho, NatBatchItem, SvcBatchItem, SvcGroupCall, SvcWhoAsync, SvcWhoSync,
};

#[derive(Inputs)]
struct CallerDeps {
    svc_sync: To<SvcWhoSync>,
    svc_async: To<SvcWhoAsync>,
    svc_group: To<SvcGroupCall>,
    svc_keyed: To<KeyedWho>,
    svc_batch: To<SvcBatchItem>,
    nat_batch: To<NatBatchItem>,
}

async fn on_cmd(cmd: In<CallerCmd>, d: CallerDeps) -> Reply<CallerReply> {
    match cmd.into_inner() {
        CallerCmd::CallSync => match d.svc_sync.ask(SvcWhoSync).await {
            Ok(w) => Reply(CallerReply::Who(w)),
            Err(e) => Reply(CallerReply::Err(e.to_string())),
        },
        CallerCmd::CallAsync(sleep_ms) => match d.svc_async.ask(SvcWhoAsync { sleep_ms }).await {
            Ok(w) => Reply(CallerReply::Who(w)),
            Err(e) => Reply(CallerReply::Err(e.to_string())),
        },
        CallerCmd::CallGroup(label, sleep_ms) => match d.svc_group.ask(SvcGroupCall { label, sleep_ms }).await {
            Ok(g) => Reply(CallerReply::Group(g)),
            Err(e) => Reply(CallerReply::Err(e.to_string())),
        },
        CallerCmd::CallKeyed => match d.svc_keyed.ask(KeyedWho).await {
            Ok(opt) => Reply(CallerReply::Keyed(opt)),
            Err(e) => Reply(CallerReply::Err(e.to_string())),
        },
        CallerCmd::SendSvcBatch(labels) => {
            for label in labels {
                if let Err(e) = d.svc_batch.try_send(SvcBatchItem {
                    label,
                    fail_on_err: false,
                }) {
                    return Reply(CallerReply::Err(e.to_string()));
                }
            }
            Reply(CallerReply::Ack)
        }
        CallerCmd::AskSvcBatch { label, fail_on_err } => {
            match d.svc_batch.ask(SvcBatchItem { label, fail_on_err }).await {
                Ok(()) => Reply(CallerReply::Ack),
                Err(e) => Reply(CallerReply::Err(e.to_string())),
            }
        }
        CallerCmd::SendNatBatch(labels) => {
            for label in labels {
                if let Err(e) = d.nat_batch.try_send(NatBatchItem {
                    label,
                    fail_on_err: false,
                }) {
                    return Reply(CallerReply::Err(e.to_string()));
                }
            }
            Reply(CallerReply::Ack)
        }
        CallerCmd::AskNatBatch { label, fail_on_err } => {
            match d.nat_batch.ask(NatBatchItem { label, fail_on_err }).await {
                Ok(()) => Reply(CallerReply::Ack),
                Err(e) => Reply(CallerReply::Err(e.to_string())),
            }
        }
    }
}

#[funga_stroma::module(
    name = "group-caller",
    memory_soft = 16_777_216,
    memory_strict = false,
    exports = [CallerCmd],
    needs = [
        opt_call("service", SvcWhoSync),
        opt_call("service", SvcWhoAsync),
        opt_call("service", SvcGroupCall),
        opt_call("service", KeyedWho),
        opt_call("service", SvcBatchItem),
        opt_call(NatBatchItem),
    ],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let cmd = s.message::<CallerCmd>(());
    let svc_sync = s.import_message_from::<SvcWhoSync>("service", ());
    let svc_async = s.import_message_from::<SvcWhoAsync>("service", ());
    let svc_group = s.import_message_from::<SvcGroupCall>("service", ());
    let svc_keyed = s.import_message_from::<KeyedWho>("service", "room-1");
    let svc_batch = s.import_message_from::<SvcBatchItem>("service", ());
    let nat_batch = s.import_message::<NatBatchItem>(());
    s.actor(
        on_cmd,
        (
            cmd,
            CallerDepsWiring {
                svc_sync,
                svc_async,
                svc_group,
                svc_keyed,
                svc_batch,
                nat_batch,
            },
        ),
    );
    Ok(())
}
