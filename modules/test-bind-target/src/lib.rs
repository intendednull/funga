//! Network endpoint module for import-binding interposition tests.
//! Exports `"net/Send@1"` (requiring an explicit host `Dir::Serve` grant on the shared `net/`
//! prefix), `"net/Recv@1"`, and `$module/NetStats@1`.

use funga_stroma::{Emit, In, Reply, Setup, SetupError};
use test_abi_types::{NetRecv, NetSend, NetStats};

fn on_net_send(msg: In<NetSend>, st: &mut NetStats, recv_ev: Emit<NetRecv>) -> Reply<()> {
    let f = msg.into_inner();
    st.received_frames = st.received_frames.saturating_add(1);
    st.frames.push((f.to.clone(), f.payload.clone()));
    if f.to == "loopback" {
        let _ = recv_ev.emit(NetRecv {
            from: "net-loopback".into(),
            class: f.class,
            payload: f.payload,
        });
    }
    Reply(())
}

#[funga_stroma::module(
    name = "bind-target",
    description = "Network endpoint module serving net/Send@1 and emitting net/Recv@1",
    memory_soft = 16_777_216,
    exports = [NetSend, NetRecv, NetStats],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let stats = s.state::<NetStats>(());
    let send = s.message::<NetSend>(());
    let recv = s.event::<NetRecv>(());
    s.group(stats).on_with(send, on_net_send, recv);
    Ok(())
}
