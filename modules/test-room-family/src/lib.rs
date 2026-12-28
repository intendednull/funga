//! Room-scale WebAssembly module testing:
//! - Keeping linear memory small at 10,000 delivered messages with a live 20-row tail window and
//!   read-your-own-writes before commit (no copy of own family payloads in guest RAM).
//! - Importing `"net/Send@1"` and `"net/Recv@1"` so a recorder module can be interposed at load
//!   via `LoadOpts::bind_import` without rebuilding either module.

use funga_stroma::{
    CallError, FamilySlot, In, Inputs, Local, Out, Reply, Setup, SetupError, State, To, Window, WindowDep,
};
use std::collections::BTreeSet;
use test_abi_types::{DeliveredRow, FrameClass, NetRecv, NetSend, RoomCmd, RoomReply, ShownRow, ViewportView};

#[derive(Default)]
struct RoomDedupCache {
    delivered_ids: BTreeSet<[u8; 32]>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/RoomInternal@1", key = ())]
struct RoomInternal(u64);

#[derive(Inputs)]
struct RoomCmdInputs {
    delivered: FamilySlot<DeliveredRow>,
    shown: FamilySlot<ShownRow>,
    tail_win: WindowDep<ShownRow>,
    net_send: To<NetSend>,
}

#[derive(Inputs)]
struct RoomRecvInputs {
    delivered: FamilySlot<DeliveredRow>,
    shown: FamilySlot<ShownRow>,
}

fn event_id_for_seq(seq: u64) -> [u8; 32] {
    let mut id = [0u8; 32];
    let b = seq.to_be_bytes();
    for (dst, src) in id.iter_mut().take(8).zip(b.iter()) {
        *dst = *src;
    }
    for (idx, dst) in id.iter_mut().skip(8).enumerate() {
        *dst = (seq.wrapping_mul(31).wrapping_add(idx as u64) & 0xff) as u8;
    }
    id
}

fn on_shown_window(win: Window<ShownRow>) -> Out<ViewportView> {
    let rows = win
        .rows()
        .iter()
        .map(|((seq, _), e)| format!("{seq}:{}:{}", e.sender, e.text.len()))
        .collect();
    Out(ViewportView {
        rows,
        total_family_len: win.total_family_len() as u32,
    })
}

async fn on_room_cmd(
    cmd: In<RoomCmd>,
    mut cache: Local<RoomDedupCache>,
    delivered: FamilySlot<DeliveredRow>,
    shown: FamilySlot<ShownRow>,
    tail_win: WindowDep<ShownRow>,
    net_send: To<NetSend>,
) -> Reply<Result<RoomReply, CallError>> {
    match cmd.into_inner() {
        RoomCmd::DeliverBatch {
            start_seq,
            count,
            pad_len,
            broadcast_net,
        } => {
            let pad = "m".repeat(pad_len as usize);
            for off in 0..u64::from(count) {
                let seq = start_seq.saturating_add(off);
                let id = event_id_for_seq(seq);
                if !cache.delivered_ids.insert(id) {
                    continue;
                }
                let text = format!("msg-{seq:06}:{pad}");
                let ev = DeliveredRow {
                    sender: "alice".into(),
                    seq,
                    lamport: seq,
                    text: text.clone(),
                };
                if let Err(e) = delivered.put(id, ev) {
                    return Reply(Err(e));
                }
                if let Err(e) = shown.put(
                    (seq, id),
                    ShownRow {
                        sender: "alice".into(),
                        text: text.clone(),
                    },
                ) {
                    return Reply(Err(e));
                }
                if broadcast_net
                    && let Err(e) = net_send.try_send(NetSend {
                        to: "room-broadcast".into(),
                        class: FrameClass::Durable,
                        payload: text.into_bytes(),
                    })
                {
                    return Reply(Err(e));
                }
            }
            Reply(Ok(RoomReply::Delivered {
                total_ids: cache.delivered_ids.len() as u32,
            }))
        }
        RoomCmd::SendChat { peer, seq, text } => {
            let id = event_id_for_seq(seq);
            cache.delivered_ids.insert(id);
            let ev = DeliveredRow {
                sender: "self".into(),
                seq,
                lamport: seq,
                text: text.clone(),
            };
            if let Err(e) = delivered.put(id, ev) {
                return Reply(Err(e));
            }
            if let Err(e) = shown.put(
                (seq, id),
                ShownRow {
                    sender: "self".into(),
                    text: text.clone(),
                },
            ) {
                return Reply(Err(e));
            }
            if let Err(e) = net_send.try_send(NetSend {
                to: peer,
                class: FrameClass::Durable,
                payload: text.into_bytes(),
            }) {
                return Reply(Err(e));
            }
            Reply(Ok(RoomReply::Delivered {
                total_ids: cache.delivered_ids.len() as u32,
            }))
        }
        RoomCmd::PutAndReadOwn { id, seq, text } => {
            cache.delivered_ids.insert(id);
            let ev = DeliveredRow {
                sender: "self".into(),
                seq,
                lamport: seq,
                text: text.clone(),
            };
            if let Err(e) = delivered.put(id, ev) {
                return Reply(Err(e));
            }
            if let Err(e) = shown.put(
                (seq, id),
                ShownRow {
                    sender: "self".into(),
                    text,
                },
            ) {
                return Reply(Err(e));
            }
            // Read-your-own-writes before commit: host overlays active-turn family ops.
            let before_commit = match delivered.try_get(id).await {
                Ok(v) => v,
                Err(e) => return Reply(Err(e)),
            };
            Reply(Ok(RoomReply::ReadYourOwnWrites { before_commit }))
        }
        RoomCmd::GetDelivered(id) => Reply(delivered.try_get(id).await.map(RoomReply::Found)),
        RoomCmd::Stats => {
            let fam_len = match delivered.try_len().await {
                Ok(n) => n as u32,
                Err(e) => return Reply(Err(e)),
            };
            Reply(Ok(RoomReply::Stats {
                dedup_len: cache.delivered_ids.len() as u32,
                fam_len,
                viewport_tail_len: tail_win.len() as u32,
            }))
        }
    }
}

fn on_net_recv(
    frame: In<NetRecv>,
    mut cache: Local<RoomDedupCache>,
    delivered: FamilySlot<DeliveredRow>,
    shown: FamilySlot<ShownRow>,
) {
    let f = frame.into_inner();
    let seq = 900_000u64.saturating_add(cache.delivered_ids.len() as u64);
    let id = event_id_for_seq(seq);
    if cache.delivered_ids.insert(id) {
        let text = String::from_utf8_lossy(&f.payload).into_owned();
        let _ = delivered.put(
            id,
            DeliveredRow {
                sender: f.from.clone(),
                seq,
                lamport: seq,
                text: text.clone(),
            },
        );
        let _ = shown.put((seq, id), ShownRow { sender: f.from, text });
    }
}

#[derive(Clone, Copy)]
struct RoomFamilies {
    delivered: FamilySlot<DeliveredRow>,
    shown: FamilySlot<ShownRow>,
}

#[funga_stroma::module(
    name = "room-family",
    description = "Room-scale 10k-message family module with no own-family copy",
    memory_soft = 67_108_864,
    exports = [RoomCmd, ViewportView],
    export_dynamic = [DeliveredRow, ShownRow],
    needs = [opt_call(NetSend), opt_sub(NetRecv)],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let delivered = s.family_slot::<DeliveredRow>(());
    let shown = s.family_slot::<ShownRow>(());
    let fams = RoomFamilies { delivered, shown };

    // Live 20-row tail viewport (`Window<ShownRow>`).
    let win_view = s.window_tail(fams.shown, 20);
    let viewport = s.state::<ViewportView>(());
    s.actor_to(on_shown_window, win_view, viewport);

    // Serialized room actor handling both `RoomCmd` and `NetRecv`.
    let cmd = s.message::<RoomCmd>(());
    let net_send = s.import_message::<NetSend>(());
    let net_recv = s.import_event::<NetRecv>(());
    let dummy_state = s.private_state::<RoomInternal>(());
    s.group(dummy_state)
        .local_default::<RoomDedupCache>()
        .on_with(
            cmd,
            |c: In<RoomCmd>, _st: &mut RoomInternal, cache: Local<RoomDedupCache>, inp: RoomCmdInputs| async move {
                on_room_cmd(c, cache, inp.delivered, inp.shown, inp.tail_win, inp.net_send).await
            },
            RoomCmdInputsWiring {
                delivered: fams.delivered,
                shown: fams.shown,
                tail_win: win_view,
                net_send,
            },
        )
        .on_with(
            net_recv,
            |ev: In<NetRecv>, _st: &mut RoomInternal, cache: Local<RoomDedupCache>, inp: RoomRecvInputs| {
                on_net_recv(ev, cache, inp.delivered, inp.shown);
            },
            RoomRecvInputsWiring {
                delivered: fams.delivered,
                shown: fams.shown,
            },
        );
    Ok(())
}
