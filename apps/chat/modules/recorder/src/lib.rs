//! `chat-recorder` — zero-rebuild interposition module (`wasm32-unknown-unknown`).
//!
//! Interposed via `LoadOpts::bind_import("crypto/RoomSend@1", "recorder/RoomSend@1")` and
//! `LoadOpts::bind_import("crypto/RoomBridge@1", "recorder/RoomBridge@1")` between an unmodified
//! `chat_room.wasm` (`room-main`) and an unmodified `chat_crypto.wasm` (`crypto`).
//! Records every room-to-crypto call in `recorder/Transcript@1` and forwards transparently.
//! Also exports `recorder/WrongRoomSend@1` (mismatched shape) to test `ShapeFingerprintMismatch`
//! rejection on `LoadOpts::bind_import`.

use chat_proto::{CryptoBridgeResp, CryptoRoomBridge, CryptoRoomSend, NetSendOutcome, PeerId};
use funga_stroma::{CallError, Codec, In, Inputs, Message, Reply, Setup, SetupError, State, To};

/// Recorded room->crypto call transcript exported at `recorder/Transcript@1`.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "Transcript@1", key = ())]
pub struct RecorderTranscript {
    pub send_calls: u64,
    pub bridge_calls: u64,
    pub sends: Vec<RecordedSendEntry>,
    pub bridges: Vec<RecordedBridgeEntry>,
}

/// One intercepted `CryptoRoomSend` summary (`dst`, frame variant tag, encoded payload bytes, `stamp_advert_ctr`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct RecordedSendEntry {
    pub dst: PeerId,
    pub body_tag: String,
    pub payload_bytes: u64,
    pub stamp_advert_ctr: bool,
}

/// One intercepted `CryptoRoomBridge` summary (operation tag and encoded payload bytes).
#[derive(Debug, Clone, Default, PartialEq, Eq, Codec)]
pub struct RecordedBridgeEntry {
    pub op_tag: String,
    pub payload_bytes: u64,
}

/// Deliberately mismatched request shape exported at `recorder/WrongRoomSend@1` for the
/// `ShapeFingerprintMismatch` negative control on `LoadOpts::bind_import`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Message)]
#[message(name = "WrongRoomSend@1", key = String, reply = u32)]
pub struct RecorderWrongSend {
    pub tag_code: u64,
}

#[derive(Inputs)]
struct RecorderDeps {
    downstream_send: To<CryptoRoomSend>,
    downstream_bridge: To<CryptoRoomBridge>,
}

fn bridge_op_tag(msg: &CryptoRoomBridge) -> &'static str {
    match msg {
        CryptoRoomBridge::SyncRoomMeta { .. } => "SyncRoomMeta",
        CryptoRoomBridge::SignOwnEvent { .. } => "SignOwnEvent",
        CryptoRoomBridge::ComputeBodyHash { .. } => "ComputeBodyHash",
        CryptoRoomBridge::DrawAttKey { .. } => "DrawAttKey",
        CryptoRoomBridge::SealAttChunk { .. } => "SealAttChunk",
        CryptoRoomBridge::OpenAttChunk { .. } => "OpenAttChunk",
        CryptoRoomBridge::LearnPeerKey { .. } => "LearnPeerKey",
        CryptoRoomBridge::RecordCounter { .. } => "RecordCounter",
        CryptoRoomBridge::EmitLifecycleAnnounce { .. } => "EmitLifecycleAnnounce",
    }
}

async fn on_room_send(
    msg: In<CryptoRoomSend>,
    st: &mut RecorderTranscript,
    deps: RecorderDeps,
) -> Result<Reply<NetSendOutcome>, CallError> {
    let req = msg.into_inner();
    let payload_bytes = req.body.to_bytes().len() as u64;
    st.send_calls = st.send_calls.saturating_add(1);
    st.sends.push(RecordedSendEntry {
        dst: req.dst.clone(),
        body_tag: req.body.kind_name().to_string(),
        payload_bytes,
        stamp_advert_ctr: req.stamp_advert_ctr,
    });
    let out = deps.downstream_send.ask(req).await?;
    Ok(Reply(out))
}

async fn on_room_bridge(
    msg: In<CryptoRoomBridge>,
    st: &mut RecorderTranscript,
    deps: RecorderDeps,
) -> Result<Reply<CryptoBridgeResp>, CallError> {
    let req = msg.into_inner();
    let payload_bytes = req.to_bytes().len() as u64;
    st.bridge_calls = st.bridge_calls.saturating_add(1);
    st.bridges.push(RecordedBridgeEntry {
        op_tag: bridge_op_tag(&req).to_string(),
        payload_bytes,
    });
    let out = deps.downstream_bridge.ask(req).await?;
    Ok(Reply(out))
}

fn on_wrong_send(msg: In<RecorderWrongSend>) -> Reply<u32> {
    Reply((msg.tag_code & 0xffff_ffff) as u32)
}

#[funga_stroma::module(
    "recorder",
    description = "Transparent room-to-crypto call recorder for import interposition",
    memory_soft = 8388608,
    exports = [RecorderTranscript],
    export_dynamic = [CryptoRoomSend, CryptoRoomBridge, RecorderWrongSend],
    needs = [
        call("crypto", CryptoRoomSend),
        call("crypto", CryptoRoomBridge),
    ],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let transcript = s.state::<RecorderTranscript>(());
    let room_send_in = s.message::<CryptoRoomSend>("room-main");
    let room_bridge_in = s.message::<CryptoRoomBridge>("room-main");
    let wrong_send_in = s.message::<RecorderWrongSend>("room-main");

    let downstream_send = s.import_message_from::<CryptoRoomSend>("crypto", "room-main");
    let downstream_bridge = s.import_message_from::<CryptoRoomBridge>("crypto", "room-main");

    let deps = RecorderDepsWiring {
        downstream_send,
        downstream_bridge,
    };

    s.group(transcript)
        .on_with(room_send_in, on_room_send, deps)
        .on_with(room_bridge_in, on_room_bridge, deps);

    s.actor(on_wrong_send, wrong_send_in);
    Ok(())
}
