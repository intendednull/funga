//! Shared client runtime assembly on Stroma, used by:
//! - the deterministic multi-room stepped harness (`SteppedCluster` / `chat-driver`),
//! - the real multi-threaded runtime smoke cluster (`RealCluster`), and
//! - the fault-injection and await-point crash-sweep test suites.
//!
//! Features:
//! - Multi-room simultaneous loader-named instances (`room-main`, `room-r2`, ...) with
//!   host-enforced key-scoped grants (`host.grants().grant_key_typed(...)`) and
//!   `host.refuse_open_exports()`.
//! - Per-instance in-memory store supporting `funga_trametes` operations, per-entry write
//!   accounting (`log_writes`, `chunk_writes`, `max_write_bytes`), and an optional byte cap
//!   for storage-full tests.
//! - `StagedModule` compiled-module reuse across peers, rooms, restarts, and swaps.
//! - Runtime charged memory reporting via `host.account(&loaded.m).total()`.

use chat_proto::{
    AttachmentView, CryptoCmd, CryptoConfig, CryptoDebugState, CryptoPublicInfo, DebugRoomState, DeliveredEvent,
    Envelope, FileChooseReq, FileCloseReq, FileReadSliceReq, FileSaveAbortReq, FileSaveFinishReq, FileSaveOpenReq,
    FileSaveWriteReq, InvitationsForMe, NetCheckBulkCap, NetCheckRelCap, NetLinkState, NetRecvFrame, NetSendFrame,
    NetSendOutcome, PeerId, PickedFileMeta, PresenceView, RoomCmd, RoomConfig, RoomDebugCmd, RoomId, RoomRoster,
    SaveReceipt, ShownEntry, UnreadCount, WireCheckBulkCap, WireCheckRelCap, WireRecvRaw, WireSendRaw,
    is_chunk_entry_key, is_log_entry_key,
};
use funga_stroma::{
    Emit, FamilyRead, In, Key, Kind, Local, Message, Plugin, PluginHandle, Read, Reply, Runtime, Setup, SetupError, To,
    local_with,
};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::{Arrangement, Loaded, StagedModule};
use funga_stroma_host::module::{Host, LoadOpts, ModRestart};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, WtEngine, engine as wt_engine};
use funga_trametes::{Delete, Get, KeyQuery, List, Put, PutOutcome, Scan, StorePlugin, SyncStoreBacking, instance_key};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

// Instance naming

/// Convert any room id into a valid collision-free module instance name (`room-<slug>`).
pub fn room_instance_name(room_id: &str) -> String {
    let mut out = String::from("room-");
    for b in room_id.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("_{b:02x}"));
        }
    }
    if out == "room-" {
        out.push_str("default");
    }
    out
}

// Storage provider (write accounting, prefix list/scan, and optional byte cap)

/// Per-instance storage write and read counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageAccounting {
    pub log_writes: u64,
    pub chunk_writes: u64,
    pub max_write_bytes: u64,
    pub total_stored_bytes: u64,
    pub gets: u64,
    pub chunk_gets: u64,
}

#[derive(Default)]
struct MemStoreInner {
    kv: BTreeMap<String, Vec<u8>>,
    acct: StorageAccounting,
    cap_bytes: Option<u64>,
}

/// Outside resource (simulated disk KV store) for one `(peer, room)` instance; survives
/// `crash_restart` across runtime rebuilds.
#[derive(Clone, Default)]
pub struct RoomMemStore {
    // outside the runtime: fake in-memory KV disk owned by the test harness to survive crash restarts
    inner: Arc<Mutex<MemStoreInner>>,
}

impl RoomMemStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_cap(cap_bytes: u64) -> Self {
        Self {
            // outside the runtime: fake in-memory KV disk owned by the test harness to survive crash restarts
            inner: Arc::new(Mutex::new(MemStoreInner {
                kv: BTreeMap::new(),
                acct: StorageAccounting::default(),
                cap_bytes: Some(cap_bytes),
            })),
        }
    }

    pub fn set_cap(&self, cap_bytes: Option<u64>) {
        self.inner.lock().cap_bytes = cap_bytes;
    }

    pub fn get(&self, key: &str) -> Option<Vec<u8>> {
        let mut g = self.inner.lock();
        g.acct.gets = g.acct.gets.saturating_add(1);
        if is_chunk_entry_key(key) {
            g.acct.chunk_gets = g.acct.chunk_gets.saturating_add(1);
        }
        g.kv.get(key).cloned()
    }

    /// Read raw bytes without bumping guest `gets`/`chunk_gets` counters (test inspection helper).
    pub fn peek(&self, key: &str) -> Option<Vec<u8>> {
        self.inner.lock().kv.get(key).cloned()
    }

    /// Put raw bytes without counting as a guest log/chunk write (used by tests injecting corrupt store entries).
    pub fn put_raw_untracked(&self, key: &str, val: Vec<u8>) {
        let mut g = self.inner.lock();
        let old_len = g.kv.get(key).map_or(0, |v| v.len() as u64);
        let new_len = val.len() as u64;
        g.acct.total_stored_bytes = g
            .acct
            .total_stored_bytes
            .saturating_sub(old_len)
            .saturating_add(new_len);
        g.kv.insert(key.to_string(), val);
    }

    pub fn put(&self, key: &str, val: Vec<u8>) -> bool {
        let mut g = self.inner.lock();
        let old_len = g.kv.get(key).map_or(0, |v| v.len() as u64);
        let new_len = val.len() as u64;
        let next_total = g
            .acct
            .total_stored_bytes
            .saturating_sub(old_len)
            .saturating_add(new_len);
        if let Some(cap) = g.cap_bytes
            && next_total > cap
        {
            return false;
        }
        g.acct.total_stored_bytes = next_total;
        if is_log_entry_key(key) {
            g.acct.log_writes = g.acct.log_writes.saturating_add(1);
            g.acct.max_write_bytes = g.acct.max_write_bytes.max(new_len);
        } else if is_chunk_entry_key(key) {
            g.acct.chunk_writes = g.acct.chunk_writes.saturating_add(1);
        }
        g.kv.insert(key.to_string(), val);
        true
    }

    pub fn delete(&self, key: &str) -> bool {
        let mut g = self.inner.lock();
        if let Some(old) = g.kv.remove(key) {
            g.acct.total_stored_bytes = g.acct.total_stored_bytes.saturating_sub(old.len() as u64);
            true
        } else {
            false
        }
    }

    pub fn list_prefix(&self, prefix: &str) -> Vec<String> {
        let g = self.inner.lock();
        g.kv.keys().filter(|k| k.starts_with(prefix)).cloned().collect()
    }

    pub fn scan_prefix(&self, prefix: &str) -> Vec<(String, Vec<u8>)> {
        let g = self.inner.lock();
        g.kv.iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    pub fn accounting(&self) -> StorageAccounting {
        self.inner.lock().acct
    }
}

/// Outside resource (host storage router) plugged into `StorePlugin::with_sync_backing("main", ...)`.
/// `StorePlugin` enforces `{instance}\0{key}` namespaces on the host; this backing routes each
/// instance's keys to its `RoomMemStore` so write accounting and storage caps stay per-room.
#[derive(Clone, Default)]
struct PeerStoresBacking {
    // outside the runtime: test harness routes sync StorePlugin backing calls to per-room fake disks
    rooms: Arc<Mutex<BTreeMap<String, RoomMemStore>>>,
}

impl PeerStoresBacking {
    fn register(&self, inst: String, store: RoomMemStore) {
        self.rooms.lock().insert(inst, store);
    }

    fn single(inst: String, store: RoomMemStore) -> Self {
        let b = Self::default();
        b.register(inst, store);
        b
    }

    fn target_inst_of(query: &KeyQuery) -> Option<&str> {
        match query {
            KeyQuery::Prefix(p) => p.split_once('\0').map(|(i, _)| i),
            KeyQuery::Range { start: Some(s), .. } => s.split_once('\0').map(|(i, _)| i),
            _ => None,
        }
    }

    fn bounds_empty(lo: &Bound<String>, hi: &Bound<String>) -> bool {
        match (lo, hi) {
            (Bound::Included(a), Bound::Excluded(b)) => a >= b,
            (Bound::Included(a), Bound::Included(b)) => a > b,
            (Bound::Excluded(a), Bound::Excluded(b)) => a >= b,
            (Bound::Excluded(a), Bound::Included(b)) => a >= b,
            _ => false,
        }
    }

    fn logical_bounds_for(inst: &str, query: &KeyQuery) -> (Bound<String>, Bound<String>) {
        let pfx = format!("{inst}\0");
        match query {
            KeyQuery::Prefix(p) => {
                let logical_p = p.strip_prefix(&pfx).unwrap_or("");
                if logical_p.is_empty() {
                    (Bound::Unbounded, Bound::Unbounded)
                } else {
                    KeyQuery::prefix(logical_p)
                        .bounds()
                        .unwrap_or((Bound::Unbounded, Bound::Unbounded))
                }
            }
            KeyQuery::Range { start, end } => {
                let lo = match start.as_deref().and_then(|s| s.strip_prefix(&pfx)) {
                    Some(s) if !s.is_empty() => Bound::Included(s.to_string()),
                    _ => Bound::Unbounded,
                };
                let hi = match end.as_deref().and_then(|e| e.strip_prefix(&pfx)) {
                    Some(e) => Bound::Excluded(e.to_string()),
                    None => Bound::Unbounded,
                };
                (lo, hi)
            }
        }
    }
}

impl SyncStoreBacking for PeerStoresBacking {
    fn put(&self, key: &str, val: Vec<u8>) -> PutOutcome {
        let Some((inst, logical)) = key.split_once('\0') else {
            return PutOutcome::Error(format!("unscoped store key `{key}`"));
        };
        let store = self.rooms.lock().get(inst).cloned();
        match store {
            Some(s) => {
                if s.put(logical, val) {
                    PutOutcome::Stored
                } else {
                    PutOutcome::Full
                }
            }
            None => PutOutcome::Error(format!("unknown store instance `{inst}`")),
        }
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        let Some((inst, logical)) = key.split_once('\0') else {
            return Ok(None);
        };
        let store = self.rooms.lock().get(inst).cloned();
        Ok(store.and_then(|s| s.get(logical)))
    }

    fn delete(&self, key: &str) -> Result<bool, String> {
        let Some((inst, logical)) = key.split_once('\0') else {
            return Ok(false);
        };
        let store = self.rooms.lock().get(inst).cloned();
        Ok(store.is_some_and(|s| s.delete(logical)))
    }

    fn list(&self, query: &KeyQuery, limit: u32) -> Result<Vec<String>, String> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let lim = limit as usize;
        let mut out = Vec::new();
        if let Some(inst) = Self::target_inst_of(query) {
            let store = self.rooms.lock().get(inst).cloned();
            if let Some(s) = store {
                let (lo, hi) = Self::logical_bounds_for(inst, query);
                if Self::bounds_empty(&lo, &hi) {
                    return Ok(out);
                }
                let g = s.inner.lock();
                for (lk, _) in g.kv.range((lo, hi)) {
                    let full = instance_key(inst, lk);
                    if query.matches(&full) {
                        out.push(full);
                        if out.len() >= lim {
                            break;
                        }
                    }
                }
            }
            return Ok(out);
        }
        let snapshot: Vec<(String, RoomMemStore)> =
            self.rooms.lock().iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        for (inst, s) in snapshot {
            let g = s.inner.lock();
            for lk in g.kv.keys() {
                let full = instance_key(&inst, lk);
                if query.matches(&full) {
                    out.push(full);
                    if out.len() >= lim {
                        return Ok(out);
                    }
                }
            }
        }
        Ok(out)
    }

    fn scan(&self, query: &KeyQuery, limit: u32) -> Result<Vec<(String, Vec<u8>)>, String> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let lim = limit as usize;
        let mut out = Vec::new();
        if let Some(inst) = Self::target_inst_of(query) {
            let store = self.rooms.lock().get(inst).cloned();
            if let Some(s) = store {
                let (lo, hi) = Self::logical_bounds_for(inst, query);
                if Self::bounds_empty(&lo, &hi) {
                    return Ok(out);
                }
                let g = s.inner.lock();
                for (lk, v) in g.kv.range((lo, hi)) {
                    let full = instance_key(inst, lk);
                    if query.matches(&full) {
                        out.push((full, v.clone()));
                        if out.len() >= lim {
                            break;
                        }
                    }
                }
            }
            return Ok(out);
        }
        let snapshot: Vec<(String, RoomMemStore)> =
            self.rooms.lock().iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        for (inst, s) in snapshot {
            let g = s.inner.lock();
            for (lk, v) in &g.kv {
                let full = instance_key(&inst, lk);
                if query.matches(&full) {
                    out.push((full, v.clone()));
                    if out.len() >= lim {
                        return Ok(out);
                    }
                }
            }
        }
        Ok(out)
    }
}

// Granted per-instance network and config provider

/// Callback invoked whenever a room sends an outbound frame through `net/SendFrame@1`.
pub type FrameSink = Arc<dyn Fn(Envelope) -> NetSendOutcome + Send + Sync>;

/// Callback invoked whenever a room pre-checks `rel` queue capacity before recording a user request.
pub type RelCapCheck = Arc<dyn Fn(&[PeerId]) -> bool + Send + Sync>;

/// Callback invoked whenever a holder pre-checks `bulk` queue capacity before reading a chunk from storage.
pub type BulkCapCheck = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Control message to update `net/LinkState@1` for one room instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "net/SetLink@1", key = String, reply = ())]
pub struct NetSetLink(pub NetLinkState);

/// Control message to update `hostcfg/RoomConfig@1` for one room instance.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hostcfg/SetRoomConfig@1", key = String, reply = ())]
pub struct SetRoomConfig(pub RoomConfig);

#[derive(Clone)]
pub struct RoomNetFace {
    pub recv_emit: Emit<NetRecvFrame>,
    pub set_link: To<NetSetLink>,
    pub set_config: To<SetRoomConfig>,
    pub link: Read<NetLinkState>,
    pub config: Read<RoomConfig>,
}

#[derive(Clone)]
struct NetSinkCtx {
    sink: FrameSink,
}

#[derive(Clone)]
struct RelCapCtx {
    check: RelCapCheck,
}

#[derive(Clone)]
struct BulkCapCtx {
    check: BulkCapCheck,
}

fn on_net_send(msg: In<NetSendFrame>, ctx: Local<NetSinkCtx>) -> Reply<NetSendOutcome> {
    let env = msg.into_inner().into_envelope();
    Reply((ctx.sink)(env))
}

fn on_check_rel_cap(msg: In<NetCheckRelCap>, ctx: Local<RelCapCtx>) -> Reply<bool> {
    let targets = msg.into_inner().targets;
    Reply((ctx.check)(&targets))
}

fn on_check_bulk_cap(msg: In<NetCheckBulkCap>, ctx: Local<BulkCapCtx>) -> Reply<bool> {
    let target = msg.into_inner().target;
    Reply((ctx.check)(&target))
}

fn on_set_link(msg: In<NetSetLink>, st: &mut NetLinkState) -> Reply<()> {
    *st = msg.into_inner().0;
    Reply(())
}

fn on_set_cfg(msg: In<SetRoomConfig>, st: &mut RoomConfig) -> Reply<()> {
    *st = msg.into_inner().0;
    Reply(())
}

struct RoomNetPlugin {
    inst: String,
    config: RoomConfig,
    initial_link: NetLinkState,
    sink: FrameSink,
    rel_cap: RelCapCheck,
    bulk_cap: BulkCapCheck,
}

impl Plugin for RoomNetPlugin {
    type Face = RoomNetFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<RoomNetFace, SetupError> {
        let send = s.message::<NetSendFrame>(self.inst.as_str());
        let cap = s.message::<NetCheckRelCap>(self.inst.as_str());
        let bulk_cap = s.message::<NetCheckBulkCap>(self.inst.as_str());
        let recv = s.event::<NetRecvFrame>(self.inst.as_str());
        let link = s.state_with::<NetLinkState>(self.inst.as_str(), self.initial_link);
        let set_link = s.private_message::<NetSetLink>(self.inst.as_str());
        let cfg = s.state_with::<RoomConfig>(self.inst.as_str(), self.config);
        let set_cfg = s.private_message::<SetRoomConfig>(self.inst.as_str());

        let sink_ctx = NetSinkCtx { sink: self.sink };
        let cap_ctx = RelCapCtx { check: self.rel_cap };
        let bulk_ctx = BulkCapCtx { check: self.bulk_cap };
        s.actor(on_net_send, (send, local_with(move || sink_ctx.clone())));
        s.actor(on_check_rel_cap, (cap, local_with(move || cap_ctx.clone())));
        s.actor(on_check_bulk_cap, (bulk_cap, local_with(move || bulk_ctx.clone())));
        s.group(link).on(set_link, on_set_link);
        s.group(cfg).on(set_cfg, on_set_cfg);

        s.export(NetSendFrame::NAME, send);
        s.export(NetCheckRelCap::NAME, cap);
        s.export(NetCheckBulkCap::NAME, bulk_cap);
        s.export(NetRecvFrame::NAME, recv);
        s.export(NetLinkState::NAME, link);
        s.export(RoomConfig::NAME, cfg);

        Ok(RoomNetFace {
            recv_emit: recv,
            set_link,
            set_config: set_cfg,
            link: link.read_only(),
            config: cfg.read_only(),
        })
    }
}

// Granted raw wire transport and crypto reader

/// Room-aware `rel` queue capacity pre-check invoked by `"crypto"` via `wire/CheckRelCap@1`.
pub type WireRelCapCheck = Arc<dyn Fn(&str, &[PeerId]) -> bool + Send + Sync>;

/// Room-aware `bulk` queue capacity pre-check invoked by `"crypto"` via `wire/CheckBulkCap@1`.
pub type WireBulkCapCheck = Arc<dyn Fn(&str, &str) -> bool + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "hostcfg/SetCryptoConfig@1", key = (), reply = ())]
pub struct SetCryptoConfig(pub CryptoConfig);

#[derive(Clone)]
pub struct WireTransportFace {
    pub recv_emit: Emit<WireRecvRaw>,
    pub set_config: To<SetCryptoConfig>,
    pub config: Read<CryptoConfig>,
}

#[derive(Clone)]
struct WireRelCapCtx {
    check: WireRelCapCheck,
}

#[derive(Clone)]
struct WireBulkCapCtx {
    check: WireBulkCapCheck,
}

fn on_wire_send_raw(msg: In<WireSendRaw>, ctx: Local<NetSinkCtx>) -> Reply<NetSendOutcome> {
    Reply((ctx.sink)(msg.into_inner().env))
}

fn on_wire_check_rel_cap(msg: In<WireCheckRelCap>, ctx: Local<WireRelCapCtx>) -> Reply<bool> {
    let m = msg.into_inner();
    Reply((ctx.check)(&m.room, &m.targets))
}

fn on_wire_check_bulk_cap(msg: In<WireCheckBulkCap>, ctx: Local<WireBulkCapCtx>) -> Reply<bool> {
    let m = msg.into_inner();
    Reply((ctx.check)(&m.room, &m.target))
}

fn on_set_crypto_cfg(msg: In<SetCryptoConfig>, st: &mut CryptoConfig) -> Reply<()> {
    *st = msg.into_inner().0;
    Reply(())
}

struct WireTransportPlugin {
    config: CryptoConfig,
    sink: FrameSink,
    rel_cap: WireRelCapCheck,
    bulk_cap: WireBulkCapCheck,
}

impl Plugin for WireTransportPlugin {
    type Face = WireTransportFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<WireTransportFace, SetupError> {
        let send = s.message::<WireSendRaw>(());
        let rel_cap = s.message::<WireCheckRelCap>(());
        let bulk_cap = s.message::<WireCheckBulkCap>(());
        let recv = s.event::<WireRecvRaw>(());
        let cfg = s.state_with::<CryptoConfig>((), self.config);
        let set_cfg = s.private_message::<SetCryptoConfig>(());

        let sink_ctx = NetSinkCtx { sink: self.sink };
        let rcap_ctx = WireRelCapCtx { check: self.rel_cap };
        let bcap_ctx = WireBulkCapCtx { check: self.bulk_cap };
        s.actor(on_wire_send_raw, (send, local_with(move || sink_ctx.clone())));
        s.actor(on_wire_check_rel_cap, (rel_cap, local_with(move || rcap_ctx.clone())));
        s.actor(on_wire_check_bulk_cap, (bulk_cap, local_with(move || bcap_ctx.clone())));
        s.group(cfg).on(set_cfg, on_set_crypto_cfg);

        s.export(WireSendRaw::NAME, send);
        s.export(WireCheckRelCap::NAME, rel_cap);
        s.export(WireCheckBulkCap::NAME, bulk_cap);
        s.export(WireRecvRaw::NAME, recv);
        s.export(CryptoConfig::NAME, cfg);

        Ok(WireTransportFace {
            recv_emit: recv,
            set_config: set_cfg,
            config: cfg.read_only(),
        })
    }
}

#[derive(Clone)]
pub struct CryptoReaderFace {
    pub cmd: To<CryptoCmd>,
    pub public_info: Read<CryptoPublicInfo>,
    pub debug: Read<CryptoDebugState>,
}

struct CryptoReaderPlugin;

impl Plugin for CryptoReaderPlugin {
    type Face = CryptoReaderFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<CryptoReaderFace, SetupError> {
        let cmd = s.import_message_from::<CryptoCmd>("crypto", ());
        let public_info = s.import_state_from::<CryptoPublicInfo>("crypto", ());
        let debug = s.import_state_from::<CryptoDebugState>("crypto", ());
        Ok(CryptoReaderFace {
            cmd,
            public_info,
            debug,
        })
    }
}

/// Options to mount the per-peer sibling `"crypto"` WASM module onto a [`PeerHost`].
pub struct CryptoMountOpts {
    pub staged_crypto: StagedModule,
    pub config: CryptoConfig,
    pub store: RoomMemStore,
    pub sink: FrameSink,
    pub rel_cap: WireRelCapCheck,
    pub bulk_cap: WireBulkCapCheck,
}

/// Live handles for a peer's mounted `"crypto"` WASM module.
pub struct MountedCrypto {
    pub loaded: Loaded,
    pub wire: WireTransportFace,
    pub reader: CryptoReaderFace,
    pub store: RoomMemStore,
    pub wire_handle: PluginHandle,
    pub reader_handle: PluginHandle,
}

// Typed native reader for loader-named room instances

#[derive(Clone)]
pub struct RoomReaderFace {
    pub cmd: To<RoomCmd>,
    pub debug_cmd: To<RoomDebugCmd>,
    pub roster: Read<RoomRoster>,
    pub invitations_for_me: Read<InvitationsForMe>,
    pub unread: Read<UnreadCount>,
    pub presence: Read<PresenceView>,
    pub att: Read<AttachmentView>,
    pub debug: Read<DebugRoomState>,
    pub delivered: FamilyRead<DeliveredEvent>,
    pub shown: FamilyRead<ShownEntry>,
}

struct RoomReaderPlugin {
    inst: String,
}

impl Plugin for RoomReaderPlugin {
    type Face = RoomReaderFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<RoomReaderFace, SetupError> {
        let cmd = s.import_message_from::<RoomCmd>(&self.inst, ());
        let debug_cmd = s.import_message_from::<RoomDebugCmd>(&self.inst, ());
        let roster = s.import_state_from::<RoomRoster>(&self.inst, ());
        let invitations_for_me = s.import_state_from::<InvitationsForMe>(&self.inst, ());
        let unread = s.import_state_from::<UnreadCount>(&self.inst, ());
        let presence = s.import_state_from::<PresenceView>(&self.inst, ());
        let att = s.import_state_from::<AttachmentView>(&self.inst, ());
        let debug = s.import_state_from::<DebugRoomState>(&self.inst, ());
        let delivered = s.import_family_from::<DeliveredEvent>(&self.inst);
        let shown = s.import_family_from::<ShownEntry>(&self.inst);
        Ok(RoomReaderFace {
            cmd,
            debug_cmd,
            roster,
            invitations_for_me,
            unread,
            presence,
            att,
            debug,
            delivered,
            shown,
        })
    }
}

// Deterministic in-memory FileIo@2 plugin for streaming file crash sweeps

#[derive(Default)]
struct MemFileIoInner {
    next_id: u64,
    pending_picks: BTreeMap<String, (String, String, Vec<u8>)>,
    open_reads: BTreeMap<String, Vec<u8>>,
    pending_saves: BTreeMap<String, ()>,
    open_saves: BTreeMap<String, (String, Vec<u8>)>,
    committed_saves: Vec<(String, Vec<u8>)>,
}

/// Outside resource (simulated host filesystem) for `FileIo@2` during stepped crash sweeps;
/// survives runtime crashes and restarts.
#[derive(Clone, Default)]
pub struct MemFileIo {
    // outside the runtime: fake in-memory file I/O backing owned by the test harness across crash restarts
    inner: Arc<Mutex<MemFileIoInner>>,
}

impl MemFileIo {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn queue_pick(
        &self,
        token: impl Into<String>,
        name: impl Into<String>,
        mime: impl Into<String>,
        bytes: Vec<u8>,
    ) {
        self.inner
            .lock()
            .pending_picks
            .insert(token.into(), (name.into(), mime.into(), bytes));
    }

    pub fn queue_save(&self, token: impl Into<String>) {
        self.inner.lock().pending_saves.insert(token.into(), ());
    }

    pub fn committed_saves(&self) -> Vec<(String, Vec<u8>)> {
        self.inner.lock().committed_saves.clone()
    }

    pub fn open_save_count(&self) -> usize {
        self.inner.lock().open_saves.len()
    }

    fn choose(&self, token: &str) -> Result<Option<PickedFileMeta>, String> {
        let mut g = self.inner.lock();
        let Some((name, mime, bytes)) = g.pending_picks.remove(token) else {
            return Err(format!("unknown or already-used pick token `{token}`"));
        };
        g.next_id = g.next_id.saturating_add(1);
        let handle = format!("mem-read-{}", g.next_id);
        let size = bytes.len() as u64;
        g.open_reads.insert(handle.clone(), bytes);
        Ok(Some(PickedFileMeta {
            handle,
            name,
            mime,
            size,
        }))
    }

    fn read_slice(&self, handle: &str, offset: u64, len: u32) -> Result<Vec<u8>, String> {
        let g = self.inner.lock();
        let Some(bytes) = g.open_reads.get(handle) else {
            return Err(format!("unknown read handle `{handle}`"));
        };
        let Ok(start) = usize::try_from(offset) else {
            return Err("offset overflows usize".to_string());
        };
        let end = start.saturating_add(len as usize);
        let Some(slice) = bytes.get(start..end) else {
            return Err(format!("slice {start}..{end} out of bounds for len {}", bytes.len()));
        };
        Ok(slice.to_vec())
    }

    fn close(&self, handle: &str) {
        self.inner.lock().open_reads.remove(handle);
    }

    fn save_open(&self, token: &str, name: String) -> Result<String, String> {
        let mut g = self.inner.lock();
        if g.pending_saves.remove(token).is_none() {
            return Err(format!("unknown or already-used save token `{token}`"));
        }
        g.next_id = g.next_id.saturating_add(1);
        let handle = format!("mem-save-{}", g.next_id);
        g.open_saves.insert(handle.clone(), (name, Vec::new()));
        Ok(handle)
    }

    fn save_write(&self, handle: &str, offset: u64, data: &[u8]) -> Result<(), String> {
        let mut g = self.inner.lock();
        let Some((_, buf)) = g.open_saves.get_mut(handle) else {
            return Err(format!("unknown save handle `{handle}`"));
        };
        let Ok(start) = usize::try_from(offset) else {
            return Err("save offset overflows usize".to_string());
        };
        let end = start.saturating_add(data.len());
        if buf.len() < end {
            buf.resize(end, 0);
        }
        if let Some(dst) = buf.get_mut(start..end) {
            dst.copy_from_slice(data);
        }
        Ok(())
    }

    fn save_finish(&self, handle: &str) -> Result<SaveReceipt, String> {
        let mut g = self.inner.lock();
        let Some((name, bytes)) = g.open_saves.remove(handle) else {
            return Err(format!("unknown save handle `{handle}`"));
        };
        let bytes_written = bytes.len() as u64;
        let digest = chat_proto::blake3::hex_encode(&chat_crypto_core::primitives::blake3_hash(&bytes));
        g.committed_saves.push((name, bytes));
        Ok(SaveReceipt {
            bytes_written,
            sha256_hex: digest,
        })
    }

    fn save_abort(&self, handle: &str) -> Result<(), String> {
        self.inner.lock().open_saves.remove(handle);
        Ok(())
    }
}

fn on_mem_choose(msg: In<FileChooseReq>, io: Local<MemFileIo>) -> Reply<Result<Option<PickedFileMeta>, String>> {
    Reply(io.choose(&msg.token))
}

fn on_mem_read_slice(msg: In<FileReadSliceReq>, io: Local<MemFileIo>) -> Reply<Result<Vec<u8>, String>> {
    Reply(io.read_slice(&msg.handle, msg.offset, msg.len))
}

fn on_mem_close(msg: In<FileCloseReq>, io: Local<MemFileIo>) -> Reply<()> {
    io.close(&msg.handle);
    Reply(())
}

fn on_mem_save_open(msg: In<FileSaveOpenReq>, io: Local<MemFileIo>) -> Reply<Result<String, String>> {
    let req = msg.into_inner();
    Reply(io.save_open(&req.token, req.name))
}

fn on_mem_save_write(msg: In<FileSaveWriteReq>, io: Local<MemFileIo>) -> Reply<Result<(), String>> {
    let req = msg.into_inner();
    Reply(io.save_write(&req.handle, req.offset, &req.data))
}

fn on_mem_save_finish(msg: In<FileSaveFinishReq>, io: Local<MemFileIo>) -> Reply<Result<SaveReceipt, String>> {
    Reply(io.save_finish(&msg.handle))
}

fn on_mem_save_abort(msg: In<FileSaveAbortReq>, io: Local<MemFileIo>) -> Reply<Result<(), String>> {
    Reply(io.save_abort(&msg.handle))
}

struct MemFileIoPlugin {
    inst: String,
    io: MemFileIo,
}

impl Plugin for MemFileIoPlugin {
    type Face = ();

    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let choose = s.message::<FileChooseReq>(self.inst.as_str());
        let read_slice = s.message::<FileReadSliceReq>(self.inst.as_str());
        let close = s.message::<FileCloseReq>(self.inst.as_str());
        let save_open = s.message::<FileSaveOpenReq>(self.inst.as_str());
        let save_write = s.message::<FileSaveWriteReq>(self.inst.as_str());
        let save_finish = s.message::<FileSaveFinishReq>(self.inst.as_str());
        let save_abort = s.message::<FileSaveAbortReq>(self.inst.as_str());

        let io = self.io;
        s.actor(
            on_mem_choose,
            (
                choose,
                local_with({
                    let c = io.clone();
                    move || c.clone()
                }),
            ),
        );
        s.actor(
            on_mem_read_slice,
            (
                read_slice,
                local_with({
                    let c = io.clone();
                    move || c.clone()
                }),
            ),
        );
        s.actor(
            on_mem_close,
            (
                close,
                local_with({
                    let c = io.clone();
                    move || c.clone()
                }),
            ),
        );
        s.actor(
            on_mem_save_open,
            (
                save_open,
                local_with({
                    let c = io.clone();
                    move || c.clone()
                }),
            ),
        );
        s.actor(
            on_mem_save_write,
            (
                save_write,
                local_with({
                    let c = io.clone();
                    move || c.clone()
                }),
            ),
        );
        s.actor(
            on_mem_save_finish,
            (
                save_finish,
                local_with({
                    let c = io.clone();
                    move || c.clone()
                }),
            ),
        );
        s.actor(on_mem_save_abort, (save_abort, local_with(move || io.clone())));

        s.export(FileChooseReq::NAME, choose);
        s.export(FileReadSliceReq::NAME, read_slice);
        s.export(FileCloseReq::NAME, close);
        s.export(FileSaveOpenReq::NAME, save_open);
        s.export(FileSaveWriteReq::NAME, save_write);
        s.export(FileSaveFinishReq::NAME, save_finish);
        s.export(FileSaveAbortReq::NAME, save_abort);
        Ok(())
    }
}

// Multi-room PeerHost

/// Options to mount one room instance onto a [`PeerHost`].
pub struct RoomMountOpts {
    pub config: RoomConfig,
    pub initial_link: NetLinkState,
    pub store: RoomMemStore,
    pub sink: FrameSink,
    pub rel_cap: RelCapCheck,
    pub bulk_cap: BulkCapCheck,
    /// When false, deliberately omits required host grants to test admission refusal.
    pub grant_required_caps: bool,
    /// Optional deterministic in-memory `FileIo@2` plugin backing for streaming file crash sweeps.
    pub file_io: Option<MemFileIo>,
}

/// Live handles for one mounted room instance inside a [`PeerHost`].
pub struct MountedRoom {
    pub room_id: RoomId,
    pub inst_name: String,
    pub loaded: Loaded,
    pub net: RoomNetFace,
    pub reader: RoomReaderFace,
    pub store: RoomMemStore,
    pub net_handle: PluginHandle,
    pub reader_handle: PluginHandle,
    pub file_io_handle: Option<PluginHandle>,
}

/// A single peer's Stroma `Runtime` and `Host` running multiple rooms simultaneously as
/// isolated loader-named instances, sharing one host-namespaced `funga_trametes::StorePlugin`.
pub struct PeerHost {
    pub rt: Runtime,
    pub host: Host,
    pub engine: Arc<WtEngine>,
    pub staged: StagedModule,
    pub core_handle: PluginHandle,
    pub store_handle: PluginHandle,
    stores_backing: PeerStoresBacking,
    pub crypto: Option<MountedCrypto>,
    pub rooms: BTreeMap<RoomId, MountedRoom>,
}

impl PeerHost {
    pub fn new(
        rt: Runtime,
        engine: Arc<WtEngine>,
        staged: StagedModule,
        random_seed: Option<u64>,
    ) -> Result<Self, String> {
        let mut core_plugins = CorePlugins::default().memory_budget(128 << 20);
        if let Some(seed) = random_seed {
            core_plugins = core_plugins.with_seeded_random(seed);
        }
        let (core_handle, core) = rt
            .add(core_plugins, ())
            .map_err(|e| format!("failed to add CorePlugins: {e}"))?;
        let host = core
            .loader
            .as_ref()
            .ok_or_else(|| "CorePlugins missing ModuleLoaderPlugin".to_string())?
            .host
            .clone();
        // Refuse open exports so every inter-module and host capability is granted explicitly.
        host.refuse_open_exports();

        let stores_backing = PeerStoresBacking::default();
        let (store_handle, _) = rt
            .add(StorePlugin::with_sync_backing(stores_backing.clone()), "main")
            .map_err(|e| format!("failed to add StorePlugin(main): {e}"))?;

        Ok(Self {
            rt,
            host,
            engine,
            staged,
            core_handle,
            store_handle,
            stores_backing,
            crypto: None,
            rooms: BTreeMap::new(),
        })
    }

    /// Register an in-memory store for a manually loaded module instance on this peer.
    pub fn register_room_store(&self, inst: &str, store: RoomMemStore) {
        self.stores_backing.register(inst.to_string(), store);
    }

    /// Mount and load the sibling `"crypto"` WebAssembly module for end-to-end encryption.
    /// Grants `wire/*@1`, `core/RandomBytes@1`, and `"crypto\0*"` store isolation only to `"crypto"`.
    pub fn mount_crypto(&mut self, opts: CryptoMountOpts) -> Result<&MountedCrypto, String> {
        let inst = "crypto";
        let main_key = Key::from("main");
        self.stores_backing.register(inst.to_string(), opts.store.clone());

        let (wire_handle, wire) = self
            .rt
            .add(
                WireTransportPlugin {
                    config: opts.config,
                    sink: opts.sink,
                    rel_cap: opts.rel_cap,
                    bulk_cap: opts.bulk_cap,
                },
                "wire:crypto",
            )
            .map_err(|e| format!("failed to add WireTransportPlugin: {e}"))?;

        let (reader_handle, reader) = self
            .rt
            .add(CryptoReaderPlugin, "reader:crypto")
            .map_err(|e| format!("failed to add CryptoReaderPlugin: {e}"))?;

        let g = self.host.grants();
        g.grant_key_typed(inst, Put::NAME, &main_key, Dir::Call, None, "chat-host");
        g.grant_key_typed(inst, Get::NAME, &main_key, Dir::Call, None, "chat-host");
        g.grant_key_typed(inst, Delete::NAME, &main_key, Dir::Call, None, "chat-host");
        g.grant_key_typed(inst, List::NAME, &main_key, Dir::Call, None, "chat-host");
        g.grant_key_typed(inst, Scan::NAME, &main_key, Dir::Call, None, "chat-host");
        g.grant_key_typed(inst, WireSendRaw::NAME, &(), Dir::Call, None, "chat-host");
        g.grant_key_typed(inst, WireCheckRelCap::NAME, &(), Dir::Call, None, "chat-host");
        g.grant_key_typed(inst, WireCheckBulkCap::NAME, &(), Dir::Call, None, "chat-host");
        g.grant_key_typed(inst, WireRecvRaw::NAME, &(), Dir::Subscribe, None, "chat-host");
        g.grant_key_typed(inst, CryptoConfig::NAME, &(), Dir::Read, None, "chat-host");
        g.grant(inst, "core/Now@1", Dir::Service, None, "chat-host");
        g.grant(inst, "core/Log@1", Dir::Service, None, "chat-host");
        g.grant(inst, "core/RandomBytes@1", Dir::Service, None, "chat-host");

        let arr = Arrangement::for_runtime(&self.rt);
        let loaded = self.host.load_staged(
            &opts.staged_crypto,
            &arr,
            LoadOpts {
                name: Some(inst.to_string()),
                restart: ModRestart {
                    max: 3,
                    base: Duration::from_millis(10),
                    max_delay: Duration::from_millis(100),
                    ..Default::default()
                },
                ..Default::default()
            },
        )?;

        self.crypto = Some(MountedCrypto {
            loaded,
            wire,
            reader,
            store: opts.store,
            wire_handle,
            reader_handle,
        });
        self.crypto
            .as_ref()
            .ok_or_else(|| "missing mounted crypto module".to_string())
    }

    /// Mount and load a new room instance (`room-<id>`) onto this peer's runtime.
    pub fn mount_room(&mut self, opts: RoomMountOpts) -> Result<&MountedRoom, String> {
        let room_id = opts.config.room_id.clone();
        let encrypted_mode = opts.config.encrypted_mode;
        let inst = room_instance_name(&room_id);
        let main_key = Key::from("main");

        self.stores_backing.register(inst.clone(), opts.store.clone());

        let (net_handle, net) = self
            .rt
            .add(
                RoomNetPlugin {
                    inst: inst.clone(),
                    config: opts.config,
                    initial_link: opts.initial_link,
                    sink: opts.sink,
                    rel_cap: opts.rel_cap,
                    bulk_cap: opts.bulk_cap,
                },
                format!("net:{inst}"),
            )
            .map_err(|e| format!("failed to add RoomNetPlugin({inst}): {e}"))?;

        let (reader_handle, reader) = self
            .rt
            .add(RoomReaderPlugin { inst: inst.clone() }, format!("reader:{inst}"))
            .map_err(|e| format!("failed to add RoomReaderPlugin({inst}): {e}"))?;

        let file_io_handle = if let Some(io) = opts.file_io {
            let (fh, ()) = self
                .rt
                .add(MemFileIoPlugin { inst: inst.clone(), io }, format!("fileio:{inst}"))
                .map_err(|e| format!("failed to add MemFileIoPlugin({inst}): {e}"))?;
            Some(fh)
        } else {
            None
        };

        if opts.grant_required_caps {
            let g = self.host.grants();
            // Shared host store ("main"): host enforces `{inst}\0` namespace isolation.
            g.grant_key_typed(&inst, Put::NAME, &main_key, Dir::Call, None, "chat-host");
            g.grant_key_typed(&inst, Get::NAME, &main_key, Dir::Call, None, "chat-host");
            g.grant_key_typed(&inst, List::NAME, &main_key, Dir::Call, None, "chat-host");
            g.grant_key_typed(&inst, Scan::NAME, &main_key, Dir::Call, None, "chat-host");
            if encrypted_mode {
                // Encrypted composition: room receives no `net/SendFrame`, `net/RecvFrame`, or `wire/*`
                // grants and reaches the wire only through sibling `"crypto"`'s exported keyed faces.
                g.grant_key_typed(&inst, Delete::NAME, &main_key, Dir::Call, None, "chat-host");
                g.grant_key_typed(&inst, "crypto/RoomSend@1", &inst, Dir::Call, None, "chat-host");
                g.grant_key_typed(&inst, "crypto/RoomCheckRelCap@1", &inst, Dir::Call, None, "chat-host");
                g.grant_key_typed(&inst, "crypto/RoomCheckBulkCap@1", &inst, Dir::Call, None, "chat-host");
                g.grant_key_typed(&inst, "crypto/RoomBridge@1", &inst, Dir::Call, None, "chat-host");
                g.grant_key_typed(&inst, "crypto/PlainIn@1", &inst, Dir::Subscribe, None, "chat-host");
            } else {
                // Plaintext mode: direct per-instance `net/*` grants.
                g.grant_key_typed(&inst, NetSendFrame::NAME, &inst, Dir::Call, None, "chat-host");
                g.grant_key_typed(&inst, NetCheckRelCap::NAME, &inst, Dir::Call, None, "chat-host");
                g.grant_key_typed(&inst, NetCheckBulkCap::NAME, &inst, Dir::Call, None, "chat-host");
                g.grant_key_typed(&inst, NetRecvFrame::NAME, &inst, Dir::Subscribe, None, "chat-host");
            }
            g.grant_key_typed(&inst, NetLinkState::NAME, &inst, Dir::Read, None, "chat-host");
            g.grant_key_typed(&inst, RoomConfig::NAME, &inst, Dir::Read, None, "chat-host");
            g.grant(&inst, "core/Now@1", Dir::Service, None, "chat-host");
            g.grant(&inst, "core/Log@1", Dir::Service, None, "chat-host");
            if file_io_handle.is_some() {
                g.grant_key_typed(&inst, FileChooseReq::NAME, &inst, Dir::Call, None, "chat-host");
                g.grant_key_typed(&inst, FileReadSliceReq::NAME, &inst, Dir::Call, None, "chat-host");
                g.grant_key_typed(&inst, FileCloseReq::NAME, &inst, Dir::Call, None, "chat-host");
                g.grant_key_typed(&inst, FileSaveOpenReq::NAME, &inst, Dir::Call, None, "chat-host");
                g.grant_key_typed(&inst, FileSaveWriteReq::NAME, &inst, Dir::Call, None, "chat-host");
                g.grant_key_typed(&inst, FileSaveFinishReq::NAME, &inst, Dir::Call, None, "chat-host");
                g.grant_key_typed(&inst, FileSaveAbortReq::NAME, &inst, Dir::Call, None, "chat-host");
            }
        }

        let arr = Arrangement::for_runtime(&self.rt);
        let loaded = self.host.load_staged(
            &self.staged,
            &arr,
            LoadOpts {
                name: Some(inst.clone()),
                restart: ModRestart {
                    max: 3,
                    base: Duration::from_millis(10),
                    max_delay: Duration::from_millis(100),
                    ..Default::default()
                },
                ..Default::default()
            },
        )?;

        self.rooms.insert(
            room_id.clone(),
            MountedRoom {
                room_id: room_id.clone(),
                inst_name: inst,
                loaded,
                net,
                reader,
                store: opts.store,
                net_handle,
                reader_handle,
                file_io_handle,
            },
        );
        self.rooms
            .get(&room_id)
            .ok_or_else(|| format!("missing mounted room `{room_id}`"))
    }

    /// Runtime charged memory for room instance `room_id` (`host.account(&m).total()`).
    pub fn charged_bytes(&self, room_id: &str) -> u64 {
        let Some(r) = self.rooms.get(room_id) else {
            return 0;
        };
        let total = self.host.account(&r.loaded.m).total();
        u64::try_from(total.max(0)).unwrap_or(0)
    }

    /// Real `(guest_bytes, host_bytes)` charged memory breakdown for room instance `room_id`.
    pub fn charged_breakdown(&self, room_id: &str) -> (u64, u64) {
        let Some(r) = self.rooms.get(room_id) else {
            return (0, 0);
        };
        let acc = self.host.account(&r.loaded.m);
        let guest = u64::try_from(acc.guest().max(0)).unwrap_or(0);
        let host = u64::try_from(acc.host().max(0)).unwrap_or(0);
        (guest, host)
    }

    pub fn shutdown(self) {
        self.rt.shutdown();
    }
}

// Single-room compatibility assembly

/// Configuration for assembling one single-room client runtime via [`assemble_client`].
pub struct ClientOptions {
    pub config: RoomConfig,
    pub initial_link: NetLinkState,
    pub store: RoomMemStore,
    pub sink: FrameSink,
    pub rel_cap: RelCapCheck,
    pub bulk_cap: BulkCapCheck,
    pub random_seed: Option<u64>,
    pub grant_required_caps: bool,
    pub engine: Option<Arc<WtEngine>>,
    pub staged: Option<StagedModule>,
}

/// Live handles for a single-room assembled client runtime.
pub struct ClientAssembly {
    pub host: Host,
    pub engine: Arc<WtEngine>,
    pub staged: StagedModule,
    pub store: RoomMemStore,
    pub inst_name: String,
    pub loaded: Loaded,
    pub net: RoomNetFace,
    pub reader: RoomReaderFace,
    pub core_handle: PluginHandle,
    pub store_handle: PluginHandle,
    pub net_handle: PluginHandle,
    pub reader_handle: PluginHandle,
}

impl ClientAssembly {
    pub fn charged_bytes(&self) -> u64 {
        let total = self.host.account(&self.loaded.m).total();
        u64::try_from(total.max(0)).unwrap_or(0)
    }
}

/// Assemble a single-room client runtime onto any `funga_stroma::Runtime` (stepped or real multi-threaded).
pub fn assemble_client(rt: &Runtime, wasm_bytes: &[u8], opts: ClientOptions) -> Result<ClientAssembly, String> {
    let mut core_plugins = CorePlugins::default().memory_budget(128 << 20);
    if let Some(seed) = opts.random_seed {
        core_plugins = core_plugins.with_seeded_random(seed);
    }
    let (core_handle, core) = rt
        .add(core_plugins, ())
        .map_err(|e| format!("failed to add CorePlugins: {e}"))?;
    let host = core
        .loader
        .as_ref()
        .ok_or_else(|| "CorePlugins missing ModuleLoaderPlugin".to_string())?
        .host
        .clone();
    host.refuse_open_exports();

    let engine = match opts.engine {
        Some(eng) => eng,
        None => shared_engine_for(rt)?,
    };
    let staged = match opts.staged {
        Some(s) => s,
        None => stage_cached(&engine, wasm_bytes)?,
    };

    let inst = room_instance_name(&opts.config.room_id);
    let main_key = Key::from("main");

    let (store_handle, _) = rt
        .add(
            StorePlugin::with_sync_backing(PeerStoresBacking::single(inst.clone(), opts.store.clone())),
            "main",
        )
        .map_err(|e| format!("failed to add StorePlugin(main): {e}"))?;

    let (net_handle, net) = rt
        .add(
            RoomNetPlugin {
                inst: inst.clone(),
                config: opts.config,
                initial_link: opts.initial_link,
                sink: opts.sink,
                rel_cap: opts.rel_cap,
                bulk_cap: opts.bulk_cap,
            },
            format!("net:{inst}"),
        )
        .map_err(|e| format!("failed to add RoomNetPlugin: {e}"))?;

    let (reader_handle, reader) = rt
        .add(RoomReaderPlugin { inst: inst.clone() }, format!("reader:{inst}"))
        .map_err(|e| format!("failed to add RoomReaderPlugin: {e}"))?;

    if opts.grant_required_caps {
        let g = host.grants();
        g.grant_key_typed(&inst, Put::NAME, &main_key, Dir::Call, None, "chat-host");
        g.grant_key_typed(&inst, Get::NAME, &main_key, Dir::Call, None, "chat-host");
        g.grant_key_typed(&inst, List::NAME, &main_key, Dir::Call, None, "chat-host");
        g.grant_key_typed(&inst, Scan::NAME, &main_key, Dir::Call, None, "chat-host");
        g.grant_key_typed(&inst, NetSendFrame::NAME, &inst, Dir::Call, None, "chat-host");
        g.grant_key_typed(&inst, NetCheckRelCap::NAME, &inst, Dir::Call, None, "chat-host");
        g.grant_key_typed(&inst, NetCheckBulkCap::NAME, &inst, Dir::Call, None, "chat-host");
        g.grant_key_typed(&inst, NetRecvFrame::NAME, &inst, Dir::Subscribe, None, "chat-host");
        g.grant_key_typed(&inst, NetLinkState::NAME, &inst, Dir::Read, None, "chat-host");
        g.grant_key_typed(&inst, RoomConfig::NAME, &inst, Dir::Read, None, "chat-host");
        g.grant(&inst, "core/Now@1", Dir::Service, None, "chat-host");
        g.grant(&inst, "core/Log@1", Dir::Service, None, "chat-host");
    }

    let arr = Arrangement::for_runtime(rt);
    let loaded = host.load_staged(
        &staged,
        &arr,
        LoadOpts {
            name: Some(inst.clone()),
            restart: ModRestart {
                max: 3,
                base: Duration::from_millis(10),
                max_delay: Duration::from_millis(100),
                ..Default::default()
            },
            ..Default::default()
        },
    )?;

    Ok(ClientAssembly {
        host,
        engine,
        staged,
        store: opts.store,
        inst_name: inst,
        loaded,
        net,
        reader,
        core_handle,
        store_handle,
        net_handle,
        reader_handle,
    })
}

// Shared Wasmtime engines and per-process StagedModule cache

/// Shared deterministic Wasmtime engine for stepped runtimes, created once per process.
pub fn shared_stepped_engine() -> Result<Arc<WtEngine>, String> {
    static ENGINE: OnceLock<Result<Arc<WtEngine>, String>> = OnceLock::new();
    ENGINE.get_or_init(|| wt_engine(WtConfig::deterministic())).clone()
}

/// Shared Wasmtime engine for real runtimes, created once per process.
pub fn shared_real_engine() -> Result<Arc<WtEngine>, String> {
    static ENGINE: OnceLock<Result<Arc<WtEngine>, String>> = OnceLock::new();
    ENGINE
        .get_or_init(|| {
            wt_engine(WtConfig {
                async_yield: true,
                ..WtConfig::default()
            })
        })
        .clone()
}

/// Shared Wasmtime engine matching `rt` (stepped or real).
pub fn shared_engine_for(rt: &Runtime) -> Result<Arc<WtEngine>, String> {
    if rt.is_stepped() {
        shared_stepped_engine()
    } else {
        shared_real_engine()
    }
}

/// Compile `bytes` once per `(engine, bytes)` in this process and reuse the `StagedModule`.
pub fn stage_cached(engine: &Arc<WtEngine>, bytes: &[u8]) -> Result<StagedModule, String> {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::Hasher;

    type CacheKey = (usize, usize, u64);
    type CacheEntry = (Arc<Vec<u8>>, StagedModule);
    type StageCacheMap = BTreeMap<CacheKey, Vec<CacheEntry>>;
    // outside the runtime: process-wide compiled Wasm module cache shared across test runtimes
    static CACHE: OnceLock<Mutex<StageCacheMap>> = OnceLock::new();

    let mut hasher = DefaultHasher::new();
    hasher.write(bytes);
    let key = (Arc::as_ptr(engine) as usize, bytes.len(), hasher.finish());
    // outside the runtime: process-wide compiled Wasm module cache shared across test runtimes
    let cache = CACHE.get_or_init(|| Mutex::new(BTreeMap::new()));
    if let Some(entries) = cache.lock().get(&key)
        && let Some((_, staged)) = entries.iter().find(|(b, _)| b.as_slice() == bytes)
    {
        return Ok(staged.clone());
    }
    let staged = StagedModule::compile(bytes, engine)?;
    let mut guard = cache.lock();
    let entries = guard.entry(key).or_default();
    if let Some((_, existing)) = entries.iter().find(|(b, _)| b.as_slice() == bytes) {
        return Ok(existing.clone());
    }
    entries.push((Arc::new(bytes.to_vec()), staged.clone()));
    Ok(staged)
}

// WebAssembly binary discovery and SHA-256

/// Number of deterministic seeds each crash sweep runs (`CHAT_SWEEP_SEEDS`, default `1`).
pub fn sweep_seeds() -> usize {
    std::env::var("CHAT_SWEEP_SEEDS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n >= 1)
        .unwrap_or(1)
}

/// The directory where built chat `.wasm` modules live (`CHAT_MODULES`, or `target/chat-modules/.../release`).
pub fn wasm_dir() -> PathBuf {
    std::env::var_os("CHAT_MODULES").map_or_else(
        || {
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../../target/chat-modules/wasm32-unknown-unknown/release")
        },
        PathBuf::from,
    )
}

/// Locate `chat_room.wasm` from `CHAT_ROOM_WASM_PATH` or [`wasm_dir`].
pub fn resolve_room_wasm_path() -> Result<PathBuf, String> {
    if let Ok(explicit) = std::env::var("CHAT_ROOM_WASM_PATH")
        && !explicit.is_empty()
    {
        let path = PathBuf::from(explicit);
        if path.is_file() {
            return Ok(path);
        }
        return Err(format!(
            "CHAT_ROOM_WASM_PATH points to `{}`, which does not exist",
            path.display()
        ));
    }
    let path = wasm_dir().join("chat_room.wasm");
    if path.is_file() {
        return Ok(path);
    }
    Err(format!(
        "could not locate `{}`; build `apps/chat/modules` (`checks/chat.sh`) or set CHAT_MODULES",
        path.display()
    ))
}

pub fn load_room_wasm() -> Result<(PathBuf, Vec<u8>), String> {
    let path = resolve_room_wasm_path()?;
    let bytes = std::fs::read(&path).map_err(|e| format!("failed to read `{}`: {e}", path.display()))?;
    Ok((path, bytes))
}

pub fn load_room_wasm_bytes() -> Result<Vec<u8>, String> {
    load_room_wasm().map(|(_, bytes)| bytes)
}

/// Locate real-crypto `chat_crypto.wasm` (`CHAT_CRYPTO_WASM_PATH` or beside `chat_room.wasm`).
pub fn resolve_crypto_wasm_path() -> Result<PathBuf, String> {
    if let Ok(explicit) = std::env::var("CHAT_CRYPTO_WASM_PATH")
        && !explicit.is_empty()
    {
        let path = PathBuf::from(explicit);
        if path.is_file() {
            return Ok(path);
        }
        return Err(format!(
            "CHAT_CRYPTO_WASM_PATH points to `{}`, which does not exist",
            path.display()
        ));
    }
    let room_path = resolve_room_wasm_path()?;
    let sibling = room_path
        .parent()
        .ok_or_else(|| format!("invalid room wasm path `{}`", room_path.display()))?
        .join("chat_crypto.wasm");
    if sibling.is_file() {
        return Ok(sibling);
    }
    Err(format!(
        "could not locate `chat_crypto.wasm` beside `{}` (or set CHAT_CRYPTO_WASM_PATH)",
        room_path.display()
    ))
}

pub fn load_crypto_wasm() -> Result<(PathBuf, Vec<u8>), String> {
    let path = resolve_crypto_wasm_path()?;
    let bytes = std::fs::read(&path).map_err(|e| format!("failed to read `{}`: {e}", path.display()))?;
    Ok((path, bytes))
}

pub fn load_crypto_wasm_bytes() -> Result<Vec<u8>, String> {
    load_crypto_wasm().map(|(_, bytes)| bytes)
}

/// Locate symbolic-wire `chat_crypto_sym.wasm` (for test-only readable wire inspection).
pub fn resolve_crypto_sym_wasm_path() -> Result<PathBuf, String> {
    if let Ok(explicit) = std::env::var("CHAT_CRYPTO_SYM_WASM_PATH")
        && !explicit.is_empty()
    {
        let path = PathBuf::from(explicit);
        if path.is_file() {
            return Ok(path);
        }
        return Err(format!(
            "CHAT_CRYPTO_SYM_WASM_PATH points to `{}`, which does not exist",
            path.display()
        ));
    }
    let room_path = resolve_room_wasm_path()?;
    if let Some(dir) = room_path.parent() {
        let sibling = dir.join("chat_crypto_sym.wasm");
        if sibling.is_file() {
            return Ok(sibling);
        }
    }
    if let Ok(target) = std::env::var("CARGO_TARGET_DIR")
        && !target.is_empty()
    {
        let cand = PathBuf::from(&target)
            .join("guest-sym")
            .join("wasm32-unknown-unknown")
            .join("release")
            .join("chat_crypto.wasm");
        if cand.is_file() {
            return Ok(cand);
        }
    }
    Err("could not locate symbolic-wire `chat_crypto_sym.wasm` (set CHAT_CRYPTO_SYM_WASM_PATH)".to_string())
}

pub fn load_crypto_sym_wasm() -> Result<(PathBuf, Vec<u8>), String> {
    let path = resolve_crypto_sym_wasm_path()?;
    let bytes = std::fs::read(&path).map_err(|e| format!("failed to read `{}`: {e}", path.display()))?;
    Ok((path, bytes))
}

pub fn load_crypto_sym_wasm_bytes() -> Result<Vec<u8>, String> {
    load_crypto_sym_wasm().map(|(_, bytes)| bytes)
}

pub fn load_snoop_wasm_bytes() -> Result<Vec<u8>, String> {
    if let Ok(explicit) = std::env::var("CHAT_SNOOP_WASM_PATH")
        && !explicit.is_empty()
    {
        let path = PathBuf::from(explicit);
        if path.is_file() {
            return std::fs::read(&path).map_err(|e| format!("failed to read `{}`: {e}", path.display()));
        }
        return Err(format!(
            "CHAT_SNOOP_WASM_PATH points to `{}`, which does not exist",
            path.display()
        ));
    }
    let room_path = resolve_room_wasm_path()?;
    let sibling = room_path
        .parent()
        .ok_or_else(|| format!("invalid room wasm path `{}`", room_path.display()))?
        .join("chat_snoop.wasm");
    if sibling.is_file() {
        return std::fs::read(&sibling).map_err(|e| format!("failed to read `{}`: {e}", sibling.display()));
    }
    Err(format!(
        "could not locate `chat_snoop.wasm` beside `{}` (or set CHAT_SNOOP_WASM_PATH)",
        room_path.display()
    ))
}

pub fn load_recorder_wasm_bytes() -> Result<Vec<u8>, String> {
    if let Ok(explicit) = std::env::var("CHAT_RECORDER_WASM_PATH")
        && !explicit.is_empty()
    {
        let path = PathBuf::from(explicit);
        if path.is_file() {
            return std::fs::read(&path).map_err(|e| format!("failed to read `{}`: {e}", path.display()));
        }
        return Err(format!(
            "CHAT_RECORDER_WASM_PATH points to `{}`, which does not exist",
            path.display()
        ));
    }
    let room_path = resolve_room_wasm_path()?;
    let sibling = room_path
        .parent()
        .ok_or_else(|| format!("invalid room wasm path `{}`", room_path.display()))?
        .join("chat_recorder.wasm");
    if sibling.is_file() {
        return std::fs::read(&sibling).map_err(|e| format!("failed to read `{}`: {e}", sibling.display()));
    }
    Err(format!(
        "could not locate `chat_recorder.wasm` beside `{}` (or set CHAT_RECORDER_WASM_PATH)",
        room_path.display()
    ))
}

const SHA256_H0: [u32; 8] = [
    0x6a09_e667,
    0xbb67_ae85,
    0x3c6e_f372,
    0xa54f_f53a,
    0x510e_527f,
    0x9b05_688c,
    0x1f83_d9ab,
    0x5be0_cd19,
];

const SHA256_K: [u32; 64] = [
    0x428a_2f98,
    0x7137_4491,
    0xb5c0_fbcf,
    0xe9b5_dba5,
    0x3956_c25b,
    0x59f1_11f1,
    0x923f_82a4,
    0xab1c_5ed5,
    0xd807_aa98,
    0x1283_5b01,
    0x2431_85be,
    0x550c_7dc3,
    0x72be_5d74,
    0x80de_b1fe,
    0x9bdc_06a7,
    0xc19b_f174,
    0xe49b_69c1,
    0xefbe_4786,
    0x0fc1_9dc6,
    0x240c_a1cc,
    0x2de9_2c6f,
    0x4a74_84aa,
    0x5cb0_a9dc,
    0x76f9_88da,
    0x983e_5152,
    0xa831_c66d,
    0xb003_27c8,
    0xbf59_7fc7,
    0xc6e0_0bf3,
    0xd5a7_9147,
    0x06ca_6351,
    0x1429_2967,
    0x27b7_0a85,
    0x2e1b_2138,
    0x4d2c_6dfc,
    0x5338_0d13,
    0x650a_7354,
    0x766a_0abb,
    0x81c2_c92e,
    0x9272_2c85,
    0xa2bf_e8a1,
    0xa81a_664b,
    0xc24b_8b70,
    0xc76c_51a3,
    0xd192_e819,
    0xd699_0624,
    0xf40e_3585,
    0x106a_a070,
    0x19a4_c116,
    0x1e37_6c08,
    0x2748_774c,
    0x34b0_bcb5,
    0x391c_0cb3,
    0x4ed8_aa4a,
    0x5b9c_ca4f,
    0x682e_6ff3,
    0x748f_82ee,
    0x78a5_636f,
    0x84c8_7814,
    0x8cc7_0208,
    0x90be_fffa,
    0xa450_6ceb,
    0xbef9_a3f7,
    0xc671_78f2,
];

/// Pure-Rust SHA-256 hex digest (zero external crypto crate).
pub fn sha256_hex(data: &[u8]) -> String {
    let mut h = SHA256_H0;
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len().saturating_add(72));
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    let (blocks, _) = padded.as_chunks::<64>();
    for block in blocks {
        let mut w = [0u32; 64];
        let (words, _) = block.as_chunks::<4>();
        for (dst, src) in w.iter_mut().zip(words) {
            *dst = u32::from_be_bytes(*src);
        }
        for i in 16usize..64 {
            let w15 = w.get(i.saturating_sub(15)).copied().unwrap_or(0);
            let w2 = w.get(i.saturating_sub(2)).copied().unwrap_or(0);
            let w16 = w.get(i.saturating_sub(16)).copied().unwrap_or(0);
            let w7 = w.get(i.saturating_sub(7)).copied().unwrap_or(0);
            let s0 = w15.rotate_right(7) ^ w15.rotate_right(18) ^ (w15 >> 3);
            let s1 = w2.rotate_right(17) ^ w2.rotate_right(19) ^ (w2 >> 10);
            if let Some(slot) = w.get_mut(i) {
                *slot = w16.wrapping_add(s0).wrapping_add(w7).wrapping_add(s1);
            }
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let ki = SHA256_K.get(i).copied().unwrap_or(0);
            let wi = w.get(i).copied().unwrap_or(0);
            let t1 = hh.wrapping_add(s1).wrapping_add(ch).wrapping_add(ki).wrapping_add(wi);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        let delta = [a, b, c, d, e, f, g, hh];
        for (dst, add) in h.iter_mut().zip(delta) {
            *dst = dst.wrapping_add(add);
        }
    }

    let mut out = String::with_capacity(64);
    for word in h {
        out.push_str(&format!("{word:08x}"));
    }
    out
}
