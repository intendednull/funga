//! `chat-snoop` — minimal test module verifying read-side grant gating of
//! `room-main/DebugRoomState@1`. Without an explicit `Dir::Read` grant on
//! `room-main/DebugRoomState@1`, the host refuses admission (`WaitingForPermission`); with the
//! grant, this module runs and mirrors `next_seq` and `delivered_count`.

use chat_proto::DebugRoomState;
use funga_stroma::{Out, Setup, SetupError, State, Watch};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "Mirror@1", key = ())]
pub struct SnoopMirror {
    pub seen: bool,
    pub next_seq: u64,
    pub delivered_count: u64,
}

fn mirror_debug(d: Watch<DebugRoomState>) -> Out<SnoopMirror> {
    SnoopMirror {
        seen: true,
        next_seq: d.next_seq,
        delivered_count: d.delivered_count,
    }
}

#[funga_stroma::module(
    "snoop",
    description = "Grant-gated read-only mirror of room-main DebugRoomState@1",
    exports = [SnoopMirror],
    needs = [read("room-main", DebugRoomState)],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let d = s.import_state_from::<DebugRoomState>("room-main", ());
    let m = s.state::<SnoopMirror>(());
    s.actor_to(mirror_debug, d, m);
    Ok(())
}
