//! Test module with required permissions (`clock`, `random`, `call(ReqBackendPing)`), optional
//! `MixBatchMsg` sending, and strict 2 MiB memory cap.

use funga_stroma::{CallError, In, Message, Reply, Setup, To};
use test_perm_types::{MixBatchMsg, PermReqCmd, PermReqState, ReqBackendPing};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/RecordRun@1", key = (), reply = ())]
struct RecordRun {
    reply: u64,
    now_ns: u64,
    rand_len: u32,
}

fn on_record_run(m: In<RecordRun>, st: &mut PermReqState) {
    let r = m.value();
    st.runs = st.runs.saturating_add(1);
    st.last_reply = r.reply;
    st.last_now_ns = r.now_ns;
    st.last_rand_len = r.rand_len;
}

async fn on_req_cmd(
    cmd: In<PermReqCmd>,
    backend: To<ReqBackendPing>,
    mix: To<MixBatchMsg>,
    rec: To<RecordRun>,
) -> Reply<Result<u64, CallError>> {
    let res: Result<u64, CallError> = async {
        match cmd.into_inner() {
            PermReqCmd::PingBackend(v) => {
                let now = funga_stroma::try_now_ns()?;
                let rand_bytes = funga_stroma::random_bytes_async(8).await?;
                let reply = backend.ask(ReqBackendPing(v)).await?;
                let _ = rec.try_send(RecordRun {
                    reply,
                    now_ns: now,
                    rand_len: rand_bytes.len() as u32,
                });
                Ok(reply)
            }
            PermReqCmd::SendMixBatch(tags) => {
                let n = tags.len() as u64;
                for tag in tags {
                    mix.try_send(MixBatchMsg { tag })?;
                }
                Ok(n)
            }
            PermReqCmd::GrowPages(delta) => {
                #[cfg(target_arch = "wasm32")]
                {
                    let prev = core::arch::wasm32::memory_grow(0, delta as usize);
                    if prev == usize::MAX {
                        Err(CallError::OutOfMemory)
                    } else {
                        Ok(core::arch::wasm32::memory_size(0) as u64)
                    }
                }
                #[cfg(not(target_arch = "wasm32"))]
                {
                    let _ = delta;
                    Err(CallError::OutOfMemory)
                }
            }
            PermReqCmd::CallBackendThenPlainClock { ping_val, wall } => {
                let _ = backend.ask(ReqBackendPing(ping_val)).await?;
                if wall {
                    Ok(funga_stroma::wall_now_ns().cast_unsigned())
                } else {
                    Ok(funga_stroma::now_ns())
                }
            }
        }
    }
    .await;
    Reply(res)
}

#[funga_stroma::module(
    name = "perm-req",
    version = "2.4.6",
    memory_soft = 2_097_152,
    memory_strict = true,
    exports = [PermReqState, PermReqCmd],
    needs = [
        clock,
        random,
        call(ReqBackendPing),
        opt_call(MixBatchMsg),
    ],
)]
fn entry(s: &mut Setup) {
    let st = s.state::<PermReqState>(());
    let rec = s.private_message::<RecordRun>(());
    s.group(st).on(rec, on_record_run);

    let cmd = s.message::<PermReqCmd>(());
    let backend = s.import_message::<ReqBackendPing>(());
    let mix = s.import_message::<MixBatchMsg>(());
    s.actor(on_req_cmd, (cmd, backend, mix, rec));
}
