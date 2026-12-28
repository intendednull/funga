//! Modules written by hand: each call into them returns the next outbox of a list.
#![allow(dead_code, reason = "each test program uses some of it")]
use funga_stroma::decl::SPAWN_MODE_SINGLE;
use funga_stroma::v2_wire::{
    AsyncReply, Entry, EntryBody, OP_ACTOR_TURN_DONE, OP_PUBLISH, OPEN_FLAG_DECLARE, OpenSlotOp, OutSpecV2,
    OutboxWriter, RegisterWindowOp, SpawnSpecV2, TriggerSpecV2, WINDOW_MODE_TAIL,
};
use funga_stroma::{
    Codec, DecodeError, In, InKind, Key, Kind, Local, Plugin, Queue, Reader, RequestKind, RequestShape, Runtime, Setup,
    SetupError, State,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_core::system::MANAGED_FAMILY_NS_TAG;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::decl::append_custom_section;
use funga_stroma_host::manager::{Arrangement, Loaded};
use funga_stroma_host::module::{Host, LoadOpts};
use funga_stroma_host::native;
use funga_stroma_host::perm::{Dir, RateLimit};
use funga_stroma_host::wt::{WtConfig, WtEngine, engine as wt_engine};
use std::sync::Arc;
use std::time::Duration;

pub const ROWS_NS: &[u8] = &[MANAGED_FAMILY_NS_TAG];

pub struct Rig {
    pub rt: Runtime,
    pub host: Host,
    pub sys: funga_stroma_core::System,
    pub engine: Arc<WtEngine>,
}

impl Rig {
    pub fn new(seed: u64) -> Self {
        let rt = Runtime::stepped(seed);
        let (_, core) = rt.add(CorePlugins::default(), ()).expect("core");
        Self {
            host: core.loader.expect("loader").host,
            sys: rt.host_system().clone(),
            engine: wt_engine(WtConfig::deterministic()).expect("engine"),
            rt,
        }
    }
    pub fn load(&self, wasm: &[u8], opts: LoadOpts) -> Loaded {
        let arr = Arrangement::for_runtime(&self.rt);
        let m = self.host.load(wasm, &self.engine, &arr, opts).expect("load");
        self.settle();
        m
    }
    pub fn settle(&self) {
        let _ = self.rt.run_until_settled(4_000);
    }
    pub fn emit(&self, kind: &str) {
        let ev = native::event(&self.sys, kind, &[]).expect("event slot");
        let _ = ev.emit(&[], None);
        self.settle();
    }
    pub fn state(&self, kind: &str) -> Option<Vec<u8>> {
        native::state(&self.sys, kind, &[])
            .ok()?
            .latest()
            .map(|(_, b)| b.to_vec())
    }
    /// A server for `srv/Small@1`; what it was sent.
    pub fn small_server(&self) -> Received {
        let received = Received::default();
        let server = SmallServer(received.clone());
        self.rt.add(server, ()).expect("server");
        received
    }
    pub fn limit(&self, module: &str, kind: &str, dir: Dir, calls: u32) {
        let limit = RateLimit::new(calls, Duration::from_secs(60)).expect("limit");
        self.host.grants().grant(module, kind, dir, Some(limit), "test");
    }
}

pub fn named(name: &str) -> LoadOpts {
    LoadOpts {
        name: Some(name.into()),
        ..Default::default()
    }
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("\\{b:02x}")).collect()
}

/// Returns `steps[n]` from its call `n`, and nothing after the last.
pub fn scripted(decl: &str, steps: &[Vec<u8>]) -> Vec<u8> {
    module(decl, steps, "(return (i32.const 0))")
}

/// The same, but after the last step it publishes what it is given to `handle`, as its actor 1.
pub fn scripted_then_echo(decl: &str, steps: &[Vec<u8>], handle: u32) -> Vec<u8> {
    let echo = format!(
        r#"(global.set $out (i32.const 262144))
        (i32.store (i32.const 262144) (i32.const 0x324F5453))
        (i32.store (i32.const 262148) (i32.const 2))
        (i32.store8 (i32.const 262152) (i32.const {OP_PUBLISH}))
        (i32.store (i32.const 262153) (i32.const 1))
        (i32.store (i32.const 262157) (i32.const {handle}))
        (i32.store8 (i32.const 262161) (i32.const 0))
        (i32.store (i32.const 262162) (local.get $len))
        (memory.copy (i32.const 262166) (local.get $in) (local.get $len))
        (i32.store8 (i32.add (i32.const 262166) (local.get $len)) (i32.const {OP_ACTOR_TURN_DONE}))
        (i32.store (i32.add (i32.const 262167) (local.get $len)) (i32.const 1))
        (i32.store8 (i32.add (i32.const 262171) (local.get $len)) (i32.const 1))
        (return (i32.add (i32.const 28) (local.get $len)))"#
    );
    module(decl, steps, &echo)
}

pub fn module(decl: &str, steps: &[Vec<u8>], last: &str) -> Vec<u8> {
    let (mut data, mut branches, mut at) = (String::new(), String::new(), 1024);
    for (n, step) in steps.iter().enumerate() {
        let len = step.len();
        data.push_str(&format!("(data (i32.const {at}) \"{}\")\n", hex(step)));
        branches.push_str(&format!(
            "(if (i32.eq (local.get $n) (i32.const {n}))
                (then (global.set $out (i32.const {at})) (return (i32.const {len}))))\n"
        ));
        at = (at + len + 15) & !15;
    }
    assert!(at < 393_216, "the steps are too long for this module");
    let wat = format!(
        r#"(module
            (memory (export "memory") 10)
            {data}
            (global $calls (mut i32) (i32.const 0))
            (global $out (mut i32) (i32.const 0))
            (func (export "stroma2_alloc") (param i32) (result i32) (i32.const 393216))
            (func (export "stroma2_in_ptr") (result i32) (i32.const 393216))
            (func (export "stroma2_out_ptr") (result i32) (global.get $out))
            (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
            (func (export "stroma2_panic_len") (result i32) (i32.const 0))
            (func (export "stroma2_enter") (param $in i32) (param $len i32) (result i32)
                (local $n i32)
                (local.set $n (global.get $calls))
                (global.set $calls (i32.add (local.get $n) (i32.const 1)))
                {branches}
                {last}))"#
    );
    let wasm = wat::parse_str(&wat).expect("wat");
    append_custom_section(&wasm, "stroma-decl", decl.as_bytes())
}

pub fn decl(module: &str, lines: &[&str]) -> String {
    let head = format!(r#"{{"module":"{module}","format":2,"entry":"stroma2_enter"}}"#);
    [&[head.as_str()], lines].concat().join("\n") + "\n"
}

pub fn outbox(write: impl FnOnce(&mut OutboxWriter)) -> Vec<u8> {
    let mut w = OutboxWriter::new();
    write(&mut w);
    w.finish().to_vec()
}

pub fn slot<'a>(handle: u32, kind: &'a str, shape: u8, key: &'a [u8], flags: u32) -> OpenSlotOp<'a> {
    OpenSlotOp {
        handle,
        kind,
        shape,
        ns: &[],
        key,
        flags,
        shape_fp: 0,
    }
}

pub fn own(handle: u32, kind: &str, shape: u8) -> OpenSlotOp<'_> {
    slot(handle, kind, shape, &[], OPEN_FLAG_DECLARE)
}

pub fn import(handle: u32, kind: &str, shape: u8) -> OpenSlotOp<'_> {
    slot(handle, kind, shape, &[], 0)
}

/// An actor that runs when `trigger` (a handle, and its shape) says so, or never.
pub fn actor(trigger: Option<(u32, &str)>, is_async: bool, outs: &[(u32, &str)], sends_to: &[u32]) -> SpawnSpecV2 {
    let triggers = trigger.into_iter().map(|(handle, shape)| TriggerSpecV2 {
        kind: String::new(),
        shape: shape.into(),
        handle,
        is_batch: false,
        member_idx: 0,
        optional: false,
        key_bytes: Vec::new(),
        fp: 0,
    });
    let outs = outs.iter().map(|&(handle, shape)| OutSpecV2 {
        kind: String::new(),
        shape: shape.into(),
        handle,
        produces: true,
    });
    SpawnSpecV2 {
        name: "actor".into(),
        is_async,
        mode: SPAWN_MODE_SINGLE,
        triggers: triggers.collect(),
        deps: Vec::new(),
        outs: outs.collect(),
        windows: Vec::new(),
        patterns: Vec::new(),
        declared_send_targets: sends_to.to_vec(),
        family_kind: String::new(),
        family_handle: 0,
    }
}

pub fn window(window_id: u32, fh: u32, kind: &str, limit: u32) -> RegisterWindowOp<'_> {
    RegisterWindowOp {
        window_id,
        fh,
        kind,
        mode: WINDOW_MODE_TAIL,
        limit,
        spec_slot_handle: 0,
        optional: false,
        range: Default::default(),
    }
}

/// Up to 32 bytes a message, and four places.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Small(pub Vec<u8>);

impl Codec for Small {
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Vec::<u8>::decode(r).map(Self)
    }
    fn encoded_len(&self) -> Option<usize> {
        self.0.encoded_len()
    }
}
impl Kind for Small {
    const NAME: &'static str = "srv/Small@1";
    type Key = ();
    type Shape = RequestShape;
}
impl InKind for Small {
    const IS_EVENT: bool = false;
}
impl RequestKind for Small {
    type Reply = ();
    const QUEUE: Queue = Queue { places: 4, bytes: 128 };
}

pub type Received = Arc<parking_lot::Mutex<Vec<Vec<u8>>>>;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "srv/Count@1", key = ())]
pub struct Count(pub u64);

pub struct SmallServer(pub Received);

impl Plugin for SmallServer {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        let small = s.message::<Small>(());
        s.export("srv/Small@1", small);
        let count = s.state_with((), Count(0));
        s.group(count).local_with(move || self.0.clone()).on(
            small,
            |m: In<Small>, count: &mut Count, seen: Local<Received>| {
                count.0 += 1;
                seen.lock().push(m.0.clone());
            },
        );
        Ok(())
    }
}

pub fn small(text: &str) -> Small {
    Small(text.as_bytes().to_vec())
}

/// The answer to the call `id` in an entry that a module published.
pub fn answer(entry: &[u8], id: u64) -> (u8, Vec<u8>) {
    let entry = Entry::decode_from(entry).expect("entry");
    let EntryBody::DeliverReplies(replies) = entry.body else {
        panic!("no answers, but {:?}", entry.body);
    };
    let found = replies.replies.into_iter().find_map(|r| match r {
        AsyncReply::Call {
            call_id,
            status,
            payload,
        } if call_id == id => Some((status, payload)),
        _ => None,
    });
    found.expect("the answer")
}
