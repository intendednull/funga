//! Transparent frame recorder interposed between a room module and a network module at load
//! via `LoadOpts::bind_import("net/Send@1", "recorder/Send@1")`.

use funga_stroma::{In, Reply, Setup, SetupError, To};
use test_abi_types::{NetSend, RecorderSend, RecorderTranscript, WrongShapeSend};

fn on_recorder_send(msg: In<RecorderSend>, st: &mut RecorderTranscript, downstream: To<NetSend>) -> Reply<()> {
    let f = msg.into_inner();
    st.recorded_frames.push((f.to.clone(), f.class, f.payload.clone()));
    let _ = downstream.try_send(NetSend {
        to: f.to,
        class: f.class,
        payload: f.payload,
    });
    Reply(())
}

fn on_wrong_send(msg: In<WrongShapeSend>) -> Reply<u32> {
    Reply((msg.target_code & 0xffff_ffff) as u32)
}

#[funga_stroma::module(
    name = "recorder",
    description = "Transparent frame recorder interposed between room and network at load",
    memory_soft = 16_777_216,
    exports = [RecorderSend, WrongShapeSend, RecorderTranscript],
    needs = [call(NetSend)],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let transcript = s.state::<RecorderTranscript>(());
    let rec_send = s.message::<RecorderSend>(());
    let wrong_send = s.message::<WrongShapeSend>(());
    let net_send = s.import_message::<NetSend>(());
    s.group(transcript).on_with(rec_send, on_recorder_send, net_send);
    s.actor(on_wrong_send, wrong_send);
    Ok(())
}
