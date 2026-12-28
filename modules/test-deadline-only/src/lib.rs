//! Test module that uses `To::ask_timeout` without clock imports or grants.
use funga_stroma::{CallError, In, Message, Reply, Setup, To};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ext/Slow@1", key = (), reply = u64)]
pub struct ExtSlow(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "deadline-only/CallWithTimeout@1", key = (), reply = Result<u64, CallError>)]
pub struct CallWithTimeout {
    pub payload: u64,
    pub timeout_ms: u64,
}

async fn on_call_timeout(req: In<CallWithTimeout>, slow: To<ExtSlow>) -> Reply<Result<u64, CallError>> {
    let res = slow
        .ask_timeout(ExtSlow(req.payload), Duration::from_millis(req.timeout_ms))
        .await;
    Reply(res)
}

#[funga_stroma::module(
    "deadline-only",
    export_open = [CallWithTimeout],
    needs = [opt_call(ExtSlow)],
)]
fn entry(s: &mut Setup) {
    let slow = s.import_message::<ExtSlow>(());
    let cmd = s.message::<CallWithTimeout>(());
    s.actor(on_call_timeout, (cmd, slow));
}
