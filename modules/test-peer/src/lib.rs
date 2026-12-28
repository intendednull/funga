//! WebAssembly test module exercising:
//! - Loader-assigned module names (`$module/State@1`, `$module/Cmd@1`, `$module/BundleSum@1`).
//! - Provider-served random bytes and log output on stepped runtimes.
//! - Virtual clock and sleep on stepped runtimes.
//! - Multi-runtime lockstep networking over `net/Send@1` and `net/Recv@1`.
//! - A 14-input `#[derive(Inputs)]` bundle handler inside WebAssembly.
use funga_stroma::{Dep, In, Inputs, Local, Message, Out, Reply, Setup, State, To, Watch, local_with};
use std::time::Duration;

/// Shared network frame types used by both the peer module and the test network hub.
pub mod net {
    use funga_stroma::{Codec, DecodeError, Event, EventRead, Face, Message, Reader, State, StateData, To};

    /// Delivery class carried on each network frame.
    #[non_exhaustive]
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
    pub enum FrameClass {
        /// Preserved across transient queueing.
        #[default]
        Durable,
        /// Ephemeral frame safe to drop under congestion or disconnect.
        Disposable,
        /// Lower-priority bulk transfer.
        Bulk,
    }

    impl FrameClass {
        pub fn is_durable(self) -> bool {
            matches!(self, Self::Durable)
        }

        pub fn is_disposable(self) -> bool {
            matches!(self, Self::Disposable)
        }

        pub fn is_bulk(self) -> bool {
            matches!(self, Self::Bulk)
        }
    }

    impl StateData for FrameClass {}

    impl Codec for FrameClass {
        const SHAPE_FP: u64 = funga_stroma::fp_tag("stroma_test_net:FrameClass:v1");
        fn encode(&self, out: &mut Vec<u8>) {
            let tag: u8 = match self {
                Self::Durable => 0,
                Self::Disposable => 1,
                Self::Bulk => 2,
            };
            tag.encode(out);
        }

        fn encoded_len(&self) -> Option<usize> {
            Some(1)
        }

        fn encode_bounded(&self, out: &mut funga_stroma::BoundedEncoder) -> Result<bool, funga_stroma::CallError> {
            let tag: u8 = match self {
                Self::Durable => 0,
                Self::Disposable => 1,
                Self::Bulk => 2,
            };
            out.write_u8(tag)?;
            Ok(true)
        }

        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            match u8::decode(r)? {
                0 => Ok(Self::Durable),
                1 => Ok(Self::Disposable),
                2 => Ok(Self::Bulk),
                other => Err(DecodeError(format!("unknown FrameClass tag {other}"))),
            }
        }
    }

    /// Outbound frame sent by any native actor or module (`net/Send@1`).
    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "net/Send@1", key = (), reply = ())]
    pub struct NetSend {
        pub to: String,
        pub class: FrameClass,
        pub payload: Vec<u8>,
    }

    impl NetSend {
        pub fn new(to: impl Into<String>, class: FrameClass, payload: Vec<u8>) -> Self {
            Self {
                to: to.into(),
                class,
                payload,
            }
        }

        pub fn durable(to: impl Into<String>, payload: Vec<u8>) -> Self {
            Self::new(to, FrameClass::Durable, payload)
        }

        pub fn disposable(to: impl Into<String>, payload: Vec<u8>) -> Self {
            Self::new(to, FrameClass::Disposable, payload)
        }

        pub fn bulk(to: impl Into<String>, payload: Vec<u8>) -> Self {
            Self::new(to, FrameClass::Bulk, payload)
        }
    }

    /// Inbound frame delivered to an endpoint (`net/Recv@1`).
    #[derive(Debug, Clone, PartialEq, Eq, Event)]
    #[event(name = "net/Recv@1", key = ())]
    pub struct NetRecv {
        pub from: String,
        pub class: FrameClass,
        pub payload: Vec<u8>,
    }

    /// Link-connectivity state exported by the test network provider (`net/Link@1`).
    #[derive(Debug, Clone, PartialEq, Eq, Default, State)]
    #[state(name = "net/Link@1", key = ())]
    pub struct LinkState {
        pub connected: bool,
        pub epoch: u64,
    }

    /// Typed network face.
    #[derive(Clone, Face)]
    pub struct NetFace {
        pub send: To<NetSend>,
        pub recv: EventRead<NetRecv>,
    }
}

use net::{NetRecv, NetSend};

fn current_module_name() -> String {
    #[cfg(target_arch = "wasm32")]
    {
        funga_stroma::module_name()
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        String::new()
    }
}

async fn wasm_random_bytes(n: usize) -> Result<Vec<u8>, String> {
    funga_stroma::random_bytes_async(n).await.map_err(|e| e.to_string())
}

fn wasm_stdout(msg: &str) -> Result<u32, String> {
    funga_stroma::log(msg.trim_end_matches(['\r', '\n']));
    Ok(msg.len() as u32)
}

fn to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/State@1", key = ())]
pub struct PeerState {
    pub loaded_name: String,
    pub last_random_hex: String,
    pub received: Vec<String>,
    pub forwarded: u32,
    pub last_now_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Cmd@1", key = (), reply = String)]
pub enum PeerCmd {
    WhoAmI,
    DrawRandom(u32),
    WriteLog(String),
    WriteStdout(String),
    SleepAndStamp(u64),
    SendFrame { to: String, body: String },
    SetBundleInput(u32, i32),
    SpinForever,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/RecordRecv@1", key = ())]
struct RecordRecv {
    from: String,
    body: String,
    forwarded: bool,
    now_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/RecordRand@1", key = ())]
struct RecordRand {
    hex: String,
    now_ns: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/BundleIn@1")]
pub struct BundleVal(pub i32);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/BundleSum@1", key = ())]
pub struct BundleSum {
    pub total: i32,
    pub runs: u32,
}

#[derive(Inputs)]
struct FourteenInputs {
    w0: Watch<BundleVal>,
    w1: Watch<BundleVal>,
    w2: Watch<BundleVal>,
    w3: Watch<BundleVal>,
    w4: Watch<BundleVal>,
    w5: Watch<BundleVal>,
    w6: Watch<BundleVal>,
    w7: Watch<BundleVal>,
    w8: Watch<BundleVal>,
    w9: Watch<BundleVal>,
    d10: Dep<BundleVal>,
    d11: Dep<BundleVal>,
    d12: Dep<BundleVal>,
    d13: Dep<BundleVal>,
}

fn sum_fourteen(inp: FourteenInputs, mut runs: Local<u32>) -> Out<BundleSum> {
    *runs += 1;
    let total = inp.w0.0
        + inp.w1.0
        + inp.w2.0
        + inp.w3.0
        + inp.w4.0
        + inp.w5.0
        + inp.w6.0
        + inp.w7.0
        + inp.w8.0
        + inp.w9.0
        + inp.d10.0
        + inp.d11.0
        + inp.d12.0
        + inp.d13.0;
    BundleSum { total, runs: *runs }
}

fn on_record_recv(m: In<RecordRecv>, st: &mut PeerState) {
    let m = m.into_inner();
    st.received.push(format!("{}:{}", m.from, m.body));
    if m.forwarded {
        st.forwarded = st.forwarded.saturating_add(1);
    }
    st.last_now_ns = m.now_ns;
}

fn on_record_rand(m: In<RecordRand>, st: &mut PeerState) {
    let m = m.into_inner();
    st.last_random_hex = m.hex;
    st.last_now_ns = m.now_ns;
}

fn on_net_recv(ev: In<NetRecv>, net_send: To<NetSend>, rec: To<RecordRecv>) {
    let ev = ev.into_inner();
    let body = String::from_utf8_lossy(&ev.payload).into_owned();
    let now = funga_stroma::now_ns();
    funga_stroma::log(&format!("recv:{}:{body}", ev.from));
    let mut forwarded = false;
    if let Some(rest) = body.strip_prefix("FWD:")
        && let Some((target, inner)) = rest.split_once(':')
    {
        let fwd_payload = format!("FROM:{}:{inner}@{now}", ev.from);
        let _ = net_send.try_send(NetSend::new(target, ev.class, fwd_payload.into_bytes()));
        forwarded = true;
    }
    let _ = rec.try_send(RecordRecv {
        from: ev.from,
        body,
        forwarded,
        now_ns: now,
    });
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/SetBundleVal@1", reply = ())]
struct SetBundleVal(i32);

fn on_set_bundle_val(m: In<SetBundleVal>, st: &mut BundleVal) {
    st.0 = m.0;
}

#[derive(Clone)]
struct BundleSetters {
    setters: Vec<To<SetBundleVal>>,
}

async fn on_cmd(
    cmd: In<PeerCmd>,
    net_send: To<NetSend>,
    rec_rand: To<RecordRand>,
    bundle_setters: Local<BundleSetters>,
) -> Result<Reply<String>, String> {
    match cmd.into_inner() {
        PeerCmd::WhoAmI => Ok(Reply(current_module_name())),
        PeerCmd::DrawRandom(n) => {
            let bytes = wasm_random_bytes(n as usize).await?;
            let hex = to_hex(&bytes);
            let _ = rec_rand.try_send(RecordRand {
                hex: hex.clone(),
                now_ns: funga_stroma::now_ns(),
            });
            Ok(Reply(hex))
        }
        PeerCmd::WriteLog(msg) => {
            funga_stroma::log(&msg);
            Ok(Reply(format!("logged:{msg}")))
        }
        PeerCmd::WriteStdout(msg) => {
            let n = wasm_stdout(&msg)?;
            Ok(Reply(format!("stdout:{n}")))
        }
        PeerCmd::SleepAndStamp(ms) => {
            let before = funga_stroma::now_ns();
            funga_stroma::sleep(Duration::from_millis(ms))
                .await
                .map_err(|e| e.to_string())?;
            let after = funga_stroma::now_ns();
            Ok(Reply(format!("{before}->{after}")))
        }
        PeerCmd::SendFrame { to, body } => {
            let nonce_bytes = wasm_random_bytes(4).await?;
            let nonce = to_hex(&nonce_bytes);
            let payload = format!("{body}#{nonce}");
            funga_stroma::log(&format!("send:{to}:{payload}"));
            net_send
                .try_send(NetSend::durable(to, payload.into_bytes()))
                .map_err(|e| e.to_string())?;
            Ok(Reply(nonce))
        }
        PeerCmd::SetBundleInput(idx, val) => {
            let Some(&setter) = bundle_setters.setters.get(idx as usize) else {
                return Err(format!("bundle input index {idx} out of range"));
            };
            setter.ask(SetBundleVal(val)).await.map_err(|e| e.to_string())?;
            Ok(Reply(format!("set:{idx}={val}")))
        }
        PeerCmd::SpinForever => {
            let mut x: u64 = 0;
            loop {
                x = x.wrapping_add(1);
                std::hint::black_box(x);
            }
        }
    }
}

#[funga_stroma::module(
    "peer",
    clock,
    opt_random,
    export_open = [PeerState, PeerCmd, BundleSum],
    needs = [opt_call(NetSend), opt_sub(NetRecv)],
)]
fn entry(s: &mut Setup) {
    let loaded_name = current_module_name();
    let state = s.state_with::<PeerState>(
        (),
        PeerState {
            loaded_name,
            last_random_hex: String::new(),
            received: Vec::new(),
            forwarded: 0,
            last_now_ns: funga_stroma::now_ns(),
        },
    );
    let cmd = s.message::<PeerCmd>(());
    let rec_recv = s.private_message::<RecordRecv>(());
    let rec_rand = s.private_message::<RecordRand>(());

    s.group(state).on(rec_recv, on_record_recv).on(rec_rand, on_record_rand);

    let net_send = s.import_message::<NetSend>(());
    let net_recv = s.import_event::<NetRecv>(());
    s.actor(on_net_recv, (net_recv, net_send, rec_recv));

    // Fourteen private input slots wired by field name via `#[derive(Inputs)]`.
    let s0 = s.private_state_with::<BundleVal>("i0", BundleVal(1));
    let s1 = s.private_state_with::<BundleVal>("i1", BundleVal(1));
    let s2 = s.private_state_with::<BundleVal>("i2", BundleVal(1));
    let s3 = s.private_state_with::<BundleVal>("i3", BundleVal(1));
    let s4 = s.private_state_with::<BundleVal>("i4", BundleVal(1));
    let s5 = s.private_state_with::<BundleVal>("i5", BundleVal(1));
    let s6 = s.private_state_with::<BundleVal>("i6", BundleVal(1));
    let s7 = s.private_state_with::<BundleVal>("i7", BundleVal(1));
    let s8 = s.private_state_with::<BundleVal>("i8", BundleVal(1));
    let s9 = s.private_state_with::<BundleVal>("i9", BundleVal(1));
    let s10 = s.private_state_with::<BundleVal>("i10", BundleVal(1));
    let s11 = s.private_state_with::<BundleVal>("i11", BundleVal(1));
    let s12 = s.private_state_with::<BundleVal>("i12", BundleVal(1));
    let s13 = s.private_state_with::<BundleVal>("i13", BundleVal(1));
    let all_slots = [s0, s1, s2, s3, s4, s5, s6, s7, s8, s9, s10, s11, s12, s13];
    let mut setters = Vec::with_capacity(14);
    for (idx, slot) in all_slots.into_iter().enumerate() {
        let msg = s.private_message::<SetBundleVal>(format!("i{idx}"));
        s.group(slot).on(msg, on_set_bundle_val);
        setters.push(msg);
    }
    let bundle_sum = s.state::<BundleSum>(());

    s.actor_to(
        sum_fourteen,
        (
            FourteenInputsWiring {
                w0: s0.read_only(),
                w1: s1.read_only(),
                w2: s2.read_only(),
                w3: s3.read_only(),
                w4: s4.read_only(),
                w5: s5.read_only(),
                w6: s6.read_only(),
                w7: s7.read_only(),
                w8: s8.read_only(),
                w9: s9.read_only(),
                d10: s10.read_only(),
                d11: s11.read_only(),
                d12: s12.read_only(),
                d13: s13.read_only(),
            },
            funga_stroma::local_default::<u32>(),
        ),
        bundle_sum,
    );

    let bsetters = BundleSetters { setters };
    s.actor(on_cmd, (cmd, net_send, rec_rand, local_with(move || bsetters.clone())));
}
