//! Zero-import / zero-`i64` linear-memory wire protocol for this interface:
//! - [`Entry`] (host -> guest): incremental slot/window/pattern deltas, active-turn send places,
//!   storage budget, and clock omission (`ENTRY_FLAG_HAS_CLOCK == 0` writes no clock bytes when
//!   `core/Now@1` is ungranted or revoked).
//! - [`OutboxWriter`] (guest -> host): single-encode streaming writer into reusable guest linear
//!   memory (`0` guest heap allocations per warm write).
//! - [`OutboxIter`] / [`OpRef`] (host parser): zero-copy borrow parser over `&[u8]` linear-memory
//!   slices (`<= 1` host heap allocation per retained write).
//! - [`ModuleRecording`] (`.strec` binary replay): version- and SHA-256-checked deterministic
//!   entry/outbox trace across Wasmtime, Chrome, and Firefox.

use crate::codec::{CallError, Codec, DecodeError, KeyType, Reader, RefusalReason, SortEncode};
use crate::decl::FamilyRangeQuery;
use std::ops::{Bound, RangeBounds};

pub const ENTRY_MAGIC: [u8; 4] = *b"STE2";
pub const OUTBOX_MAGIC: [u8; 4] = *b"STO2";
pub const REC_MAGIC: [u8; 4] = *b"STRC";

pub const INTERFACE_VERSION: u32 = 2;
pub const REC_FORMAT_VERSION: u32 = 1;
pub const LIBRARY_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Maximum reusable buffer capacity retained across turns (`64 KiB`); transient larger slabs shrink
/// back after the turn so a single large message never permanently inflates guest linear memory.
pub const MAX_RETAINED_WIRE_CAP: usize = 64 * 1024;

// ---- Entry header flags
pub const ENTRY_FLAG_HAS_CLOCK: u32 = 1 << 0;
pub const ENTRY_FLAG_WAS_RESTARTED: u32 = 1 << 1;
pub const ENTRY_FLAG_HAS_TIMER_SYNC: u32 = 1 << 2;

// ---- Entry body tags
pub const ENTRY_TAG_INIT: u8 = 1;
pub const ENTRY_TAG_RUN_ACTOR: u8 = 2;
pub const ENTRY_TAG_DELIVER_REPLIES: u8 = 3;
pub const ENTRY_TAG_POLL: u8 = 4;
pub const ENTRY_TAG_STOP: u8 = 5;

// ---- stroma2_enter negative error return codes
pub const ENTER_ERR_DECODE: i32 = -1;
pub const ENTER_ERR_SETUP: i32 = -2;
pub const ENTER_ERR_RUNTIME: i32 = -3;

// ---- RunActor tags
pub const RUN_TAG_MSG: u8 = 1;
pub const RUN_TAG_EVENT: u8 = 2;
pub const RUN_TAG_ONEWAY: u8 = 3;
pub const RUN_TAG_WATCH: u8 = 4;
pub const RUN_TAG_BATCH_MSG: u8 = 5;
pub const RUN_TAG_BATCH_EVENT: u8 = 6;
pub const RUN_TAG_FAMILY: u8 = 7;
pub const RUN_TAG_WATCH_REVOKED: u8 = 8;

// ---- Reply status tags
pub const REPLY_STATUS_OK: u8 = 0;
pub const REPLY_STATUS_ONEWAY_OK: u8 = 1;
pub const REPLY_STATUS_CALL_ERR: u8 = 2;
pub const REPLY_STATUS_TEXT_ERR: u8 = 3;
/// A message was too large for its target. The payload is `(size, limit)` in the codec's form;
/// the other side decodes those two numbers back into [`CallError::TooLarge`].
pub const REPLY_STATUS_TOO_LARGE: u8 = 4;

/// Encode the payload of [`REPLY_STATUS_TOO_LARGE`]: `(size, limit)` in the codec's form.
fn encode_too_large(size: usize, limit: usize) -> Vec<u8> {
    (size, limit).to_bytes()
}

/// Decode the payload of [`REPLY_STATUS_TOO_LARGE`] into [`CallError::TooLarge`].
fn decode_too_large(bytes: &[u8]) -> Result<CallError, DecodeError> {
    let mut r = Reader::new(bytes);
    let (size, limit) = <(usize, usize)>::decode(&mut r)?;
    if r.at != r.b.len() {
        return Err(DecodeError(format!(
            "trailing {} byte(s) in TooLarge payload",
            r.b.len().saturating_sub(r.at)
        )));
    }
    Ok(CallError::TooLarge { size, limit })
}

// ---- OpenSlot / OpenFamily flags & shape tags
pub const SHAPE_STATE: u8 = 0;
pub const SHAPE_EVENT: u8 = 1;
pub const SHAPE_REQUEST: u8 = 2;
pub const SHAPE_FAMILY: u8 = 3;

pub const OPEN_FLAG_DECLARE: u32 = 1 << 0;
pub const OPEN_FLAG_PRIVATE: u32 = 1 << 1;
pub const OPEN_FLAG_OPTIONAL: u32 = 1 << 2;
pub const OPEN_FLAG_DYNAMIC_INSTANCE: u32 = 1 << 3;
/// Open only if a live (non-placeholder) slot already exists; do not create a placeholder.
pub const OPEN_FLAG_EXISTING_ONLY: u32 = 1 << 4;

pub const FAM_FLAG_WRITABLE: u32 = 1 << 0;
pub const FAM_FLAG_OPTIONAL: u32 = 1 << 1;
pub const FAM_FLAG_MSG: u32 = 1 << 2;
pub const FAM_FLAG_DYNAMIC_INSTANCE: u32 = 1 << 3;

// ---- Window modes
pub const WINDOW_MODE_TAIL: u8 = 0;
pub const WINDOW_MODE_HEAD: u8 = 1;
pub const WINDOW_MODE_AROUND: u8 = 2;
/// Set in a window's mode byte when a range of keys follows at the end ([`RawKeyRange`]); clear when no range follows.
pub const WINDOW_RANGED: u8 = 0x80;

/// The part of a family a window looks at, in encoded keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawKeyRange(pub Bound<Vec<u8>>, pub Bound<Vec<u8>>);

impl RawKeyRange {
    pub const ALL: Self = Self(Bound::Unbounded, Bound::Unbounded);

    pub fn of<K: KeyType>(range: &impl RangeBounds<K>) -> Self {
        Self(
            range.start_bound().map(K::encode_key),
            range.end_bound().map(K::encode_key),
        )
    }

    pub fn typed<K: KeyType>(&self) -> Result<(Bound<K>, Bound<K>), DecodeError> {
        let one = |b: &Bound<Vec<u8>>| {
            Ok(match b {
                Bound::Included(k) => Bound::Included(K::decode_key(k)?),
                Bound::Excluded(k) => Bound::Excluded(K::decode_key(k)?),
                Bound::Unbounded => Bound::Unbounded,
            })
        };
        Ok((one(&self.0)?, one(&self.1)?))
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        (self.0.as_ref().map(Vec::as_slice), self.1.as_ref().map(Vec::as_slice)).contains(key)
    }

    /// The bytes its keys take.
    pub fn size(&self) -> usize {
        [&self.0, &self.1]
            .into_iter()
            .map(|b| {
                if let Bound::Included(k) | Bound::Excluded(k) = b {
                    k.len()
                } else {
                    0
                }
            })
            .sum()
    }

    /// The mode byte that says whether [`Self::put`] writes anything.
    fn mark(&self, mode: u8) -> u8 {
        if *self == Self::ALL { mode } else { mode | WINDOW_RANGED }
    }

    fn put(&self, out: &mut Vec<u8>) {
        if *self == Self::ALL {
            return;
        }
        for b in [&self.0, &self.1] {
            match b {
                Bound::Unbounded => 0u8.encode(out),
                Bound::Included(k) => (1u8, k.clone()).encode(out),
                Bound::Excluded(k) => (2u8, k.clone()).encode(out),
            }
        }
    }

    fn take(mode: u8, r: &mut Reader<'_>) -> Result<(u8, Self), DecodeError> {
        if mode & WINDOW_RANGED == 0 {
            return Ok((mode, Self::ALL));
        }
        let mut one = || {
            Ok(match u8::decode(r)? {
                0 => Bound::Unbounded,
                1 => Bound::Included(Vec::<u8>::decode(r)?),
                2 => Bound::Excluded(Vec::<u8>::decode(r)?),
                _ => return Err(DecodeError("a range of keys begins or ends in an unknown way".into())),
            })
        };
        Ok((mode & !WINDOW_RANGED, Self(one()?, one()?)))
    }
}

impl Default for RawKeyRange {
    fn default() -> Self {
        Self::ALL
    }
}

// ---- SendAsync target kinds
pub const SEND_ASYNC_HANDLE: u8 = 0;
pub const SEND_ASYNC_FAMILY_KEY: u8 = 1;
pub const SEND_ASYNC_DYNAMIC_SLOT: u8 = 2;

// ---- FamilyRead async query kinds
pub const FAM_QUERY_LEN: u8 = 0;
pub const FAM_QUERY_GET: u8 = 1;
pub const FAM_QUERY_RANGE: u8 = 2;
pub const FAM_QUERY_CHANGES_SINCE: u8 = 3;

// ---- Outbox op tags
pub const OP_OPEN_SLOT: u8 = 1;
pub const OP_OPEN_FAMILY: u8 = 2;
pub const OP_OPEN_FAMILY_MEMBER: u8 = 3;
pub const OP_REGISTER_PATTERN: u8 = 4;
pub const OP_REGISTER_WINDOW: u8 = 5;
pub const OP_SPAWN_ACTOR: u8 = 6;
pub const OP_RECORD_EXPORT: u8 = 7;
pub const OP_STOP_ACTOR: u8 = 8;
pub const OP_REMOVE_SLOT: u8 = 9;
pub const OP_DROP_HANDLE: u8 = 10;
pub const OP_DECLARE_SEND_TARGET: u8 = 11;
pub const OP_SPAWN_TIMER: u8 = 12;

pub const OP_PUBLISH: u8 = 20;
pub const OP_FAMILY_PUT: u8 = 21;
pub const OP_FAMILY_REMOVE: u8 = 22;
pub const OP_EMIT: u8 = 23;
pub const OP_SEND: u8 = 24;
pub const OP_REPLY: u8 = 25;
pub const OP_ACTOR_TURN_DONE: u8 = 26;

pub const OP_CALL: u8 = 30;
pub const OP_CANCEL_CALL: u8 = 31;
pub const OP_SEND_ASYNC: u8 = 32;
pub const OP_FAMILY_READ: u8 = 33;
pub const OP_SLEEP: u8 = 34;
pub const OP_RANDOM_BYTES: u8 = 35;
pub const OP_NAMED_TIMER_ARM: u8 = 36;
pub const OP_NAMED_TIMER_CANCEL: u8 = 37;
pub const OP_RAW_PROBE: u8 = 38;
pub const OP_CALL_FAMILY: u8 = 39;

pub const OP_LOG: u8 = 40;
pub const OP_DECODE_FAIL: u8 = 41;
pub const OP_HALT_FAILED: u8 = 42;
pub const OP_PASS_WATCHERS: u8 = 43;
pub const OP_NOTE_SEND_FULL: u8 = 44;
pub const OP_NOTE_BUDGET_REFUSAL: u8 = 45;
pub const OP_NOTE_PERM_REFUSAL: u8 = 46;
pub const OP_NOTE_LOG_DROPPED: u8 = 47;
pub const OP_NOTE_CLOCK_USED: u8 = 48;

pub const SLEEP_FLAG_PERIODIC: u8 = 1 << 0;
pub const SLEEP_FLAG_HAS_STAGED: u8 = 1 << 1;

/// Type-erased `WindowSpec` decoded on the host directly against `FamilyIdx` `SortEncode` keys.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RawWindowSpec {
    pub mode: u8,
    pub anchor_key_bytes: Vec<u8>,
    pub before: u32,
    pub after: u32,
    pub limit: u32,
    pub range: RawKeyRange,
}

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
impl RawWindowSpec {
    /// What the window holds, with at most `limit` rows.
    pub fn into_cut(self, limit: usize) -> funga_stroma_core::window::WindowCut {
        use funga_stroma_core::window::{WindowAt, WindowCut};
        let at = match self.mode {
            WINDOW_MODE_HEAD => WindowAt::Head,
            WINDOW_MODE_AROUND => WindowAt::Around {
                anchor: self.anchor_key_bytes,
                before: self.before as usize,
                after: self.after as usize,
            },
            _ => WindowAt::Tail,
        };
        WindowCut {
            at,
            limit,
            range: (self.range.0, self.range.1),
        }
    }
}

impl Codec for RawWindowSpec {
    fn encoded_len(&self) -> Option<usize> {
        // Mode, length-prefixed anchor and three u32 fields.
        let mut size = 13usize.checked_add(self.anchor_key_bytes.encoded_len()?)?;
        if self.range != RawKeyRange::ALL {
            for bound in [&self.range.0, &self.range.1] {
                size = size.checked_add(1)?;
                if let Bound::Included(key) | Bound::Excluded(key) = bound {
                    size = size.checked_add(key.encoded_len()?)?;
                }
            }
        }
        Some(size)
    }

    fn encode(&self, out: &mut Vec<u8>) {
        self.range.mark(self.mode).encode(out);
        self.anchor_key_bytes.encode(out);
        self.before.encode(out);
        self.after.encode(out);
        self.limit.encode(out);
        self.range.put(out);
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let mut spec = Self {
            mode: u8::decode(r)?,
            anchor_key_bytes: Vec::<u8>::decode(r)?,
            before: u32::decode(r)?,
            after: u32::decode(r)?,
            limit: u32::decode(r)?,
            range: RawKeyRange::ALL,
        };
        (spec.mode, spec.range) = RawKeyRange::take(spec.mode, r)?;
        Ok(spec)
    }
}

// Entry (Host -> Guest)

/// Storage and log-rate accounting parameters delivered to the guest on entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireBudget {
    pub remaining_bytes: u64,
    pub state_slot_overhead: u32,
    pub family_row_overhead: u32,
    pub log_lines_remaining: u32,
    pub log_bytes_remaining: u64,
}

impl Default for WireBudget {
    fn default() -> Self {
        Self {
            remaining_bytes: u64::MAX,
            state_slot_overhead: 64,
            family_row_overhead: 96,
            log_lines_remaining: u32::MAX,
            log_bytes_remaining: u64::MAX,
        }
    }
}

impl Codec for WireBudget {
    fn encode(&self, out: &mut Vec<u8>) {
        self.remaining_bytes.encode(out);
        self.state_slot_overhead.encode(out);
        self.family_row_overhead.encode(out);
        self.log_lines_remaining.encode(out);
        self.log_bytes_remaining.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            remaining_bytes: u64::decode(r)?,
            state_slot_overhead: u32::decode(r)?,
            family_row_overhead: u32::decode(r)?,
            log_lines_remaining: u32::decode(r)?,
            log_bytes_remaining: u64::decode(r)?,
        })
    }
}

/// Incremental state/status delta for a guest handle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotUpdate {
    /// Live state value update (with current `Status`).
    Value {
        handle: u32,
        version: u64,
        status: crate::codec::Status,
        bytes: Vec<u8>,
    },
    /// Empty, revoked (`version == u64::MAX`), failed, or gone slot status without value bytes.
    StatusOnly {
        handle: u32,
        revoked: bool,
        status: crate::codec::Status,
    },
}

impl Codec for SlotUpdate {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            SlotUpdate::Value {
                handle,
                version,
                status,
                bytes,
            } => {
                0u8.encode(out);
                handle.encode(out);
                version.encode(out);
                status.encode(out);
                bytes.encode(out);
            }
            SlotUpdate::StatusOnly {
                handle,
                revoked,
                status,
            } => {
                1u8.encode(out);
                handle.encode(out);
                revoked.encode(out);
                status.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match u8::decode(r)? {
            0 => Ok(SlotUpdate::Value {
                handle: u32::decode(r)?,
                version: u64::decode(r)?,
                status: crate::codec::Status::decode(r)?,
                bytes: Vec::<u8>::decode(r)?,
            }),
            1 => Ok(SlotUpdate::StatusOnly {
                handle: u32::decode(r)?,
                revoked: bool::decode(r)?,
                status: crate::codec::Status::decode(r)?,
            }),
            t => Err(DecodeError(format!("unknown SlotUpdate tag {t}"))),
        }
    }
}

/// Incremental bounded family window snapshot pushed on entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowUpdate {
    pub window_id: u32,
    pub granted: bool,
    pub total_len: u32,
    pub change_seq: u64,
    /// `(sort_encoded_key, encoded_value)` in ascending `S::Key: Ord` order.
    pub rows: Vec<(Vec<u8>, Vec<u8>)>,
}

impl Codec for WindowUpdate {
    fn encode(&self, out: &mut Vec<u8>) {
        self.window_id.encode(out);
        self.granted.encode(out);
        self.total_len.encode(out);
        self.change_seq.encode(out);
        self.rows.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            window_id: u32::decode(r)?,
            granted: bool::decode(r)?,
            total_len: u32::decode(r)?,
            change_seq: u64::decode(r)?,
            rows: Vec::<(Vec<u8>, Vec<u8>)>::decode(r)?,
        })
    }
}

/// Incremental live `<prefix>*` granted-instance set update.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PatternUpdate {
    pub pattern_id: u32,
    pub instances: Vec<String>,
}

impl Codec for PatternUpdate {
    fn encode(&self, out: &mut Vec<u8>) {
        self.pattern_id.encode(out);
        self.instances.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            pattern_id: u32::decode(r)?,
            instances: Vec::<String>::decode(r)?,
        })
    }
}

/// Pre-existing state value seeded into `InitEntry` so `state.init_once` preserves state across
/// swap/restart and `Read<S>::get()` works synchronously during `setup` with zero host imports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeededSlot {
    pub kind: String,
    pub private: bool,
    pub key: Vec<u8>,
    pub version: u64,
    pub status: crate::codec::Status,
    pub bytes: Vec<u8>,
    /// True if owned by this module's scope (persisted across swap/restart).
    pub owned_by_module: bool,
}

impl Codec for SeededSlot {
    fn encode(&self, out: &mut Vec<u8>) {
        self.kind.encode(out);
        self.private.encode(out);
        self.key.encode(out);
        self.version.encode(out);
        self.status.encode(out);
        self.bytes.encode(out);
        self.owned_by_module.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            kind: String::decode(r)?,
            private: bool::decode(r)?,
            key: Vec::<u8>::decode(r)?,
            version: u64::decode(r)?,
            status: crate::codec::Status::decode(r)?,
            bytes: Vec::<u8>::decode(r)?,
            owned_by_module: bool::decode(r)?,
        })
    }
}

pub type SeededFamilyEntry = (String, Vec<u8>, u32, u64, Vec<(Vec<u8>, Vec<u8>)>);
pub type SeededPatternEntry = (String, String, String, Vec<String>);
pub type RawDeltaRow = (Vec<u8>, Option<Vec<u8>>);
pub type RawChangesSincePayload = (u64, bool, Vec<RawDeltaRow>);

/// `Init` entry payload delivered once when instantiating a WASM module.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InitEntry {
    pub module_name: String,
    /// Optional exports `(kind, any_key, key_bytes)` granted to this module (`s.optional_state` / `optional_message` / `optional_event` / `optional_family_slot`).
    pub granted_optional_exports: Vec<(String, bool, Vec<u8>)>,
    /// Optional needs `(kind, any_key, key_bytes)` that are currently ungranted.
    pub ungranted_optional_needs: Vec<(String, bool, Vec<u8>)>,
    /// Live state values visible to this module at setup time (own persisted slots + granted imported states).
    pub seeded_states: Vec<SeededSlot>,
    /// Persisted `(kind, ns, max_seq)` for `LogSlot`s owned by this module across restart/swap.
    pub seeded_log_max_seq: Vec<(String, Vec<u8>, u64)>,
    /// Initial `<prefix>*` pattern instance lists `(pattern, suffix_kind, dir, instances)`.
    pub initial_patterns: Vec<SeededPatternEntry>,
    /// Non-empty initial family windows `(kind, ns, total_len, change_seq, rows)` for setup-time `Window<S>` seeding.
    pub seeded_families: Vec<SeededFamilyEntry>,
}

impl Codec for InitEntry {
    fn encode(&self, out: &mut Vec<u8>) {
        self.module_name.encode(out);
        self.granted_optional_exports.encode(out);
        self.ungranted_optional_needs.encode(out);
        self.seeded_states.encode(out);
        self.seeded_log_max_seq.encode(out);
        self.initial_patterns.encode(out);
        (self.seeded_families.len() as u32).encode(out);
        for (kind, ns, total_len, change_seq, rows) in &self.seeded_families {
            kind.encode(out);
            ns.encode(out);
            total_len.encode(out);
            change_seq.encode(out);
            rows.encode(out);
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let module_name = String::decode(r)?;
        let granted_optional_exports = Vec::<(String, bool, Vec<u8>)>::decode(r)?;
        let ungranted_optional_needs = Vec::<(String, bool, Vec<u8>)>::decode(r)?;
        let seeded_states = Vec::<SeededSlot>::decode(r)?;
        let seeded_log_max_seq = Vec::<(String, Vec<u8>, u64)>::decode(r)?;
        let initial_patterns = Vec::<(String, String, String, Vec<String>)>::decode(r)?;
        let fam_cnt = u32::decode(r)? as usize;
        if fam_cnt > r.b.len().saturating_sub(r.at) / 16 {
            return Err(DecodeError(
                "InitEntry seeded_families length exceeds remaining input".into(),
            ));
        }
        let mut seeded_families = Vec::with_capacity(fam_cnt.min(1024));
        for _ in 0..fam_cnt {
            seeded_families.push((
                String::decode(r)?,
                Vec::<u8>::decode(r)?,
                u32::decode(r)?,
                u64::decode(r)?,
                Vec::<(Vec<u8>, Vec<u8>)>::decode(r)?,
            ));
        }
        Ok(Self {
            module_name,
            granted_optional_exports,
            ungranted_optional_needs,
            seeded_states,
            seeded_log_max_seq,
            initial_patterns,
            seeded_families,
        })
    }
}

/// Batch envelope delivered inside `RunActorEntry` for `Batch<M>` triggers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireBatchItem {
    pub payload: Vec<u8>,
    pub sender_mod_name: Option<String>,
    pub sender_actor: u64,
    pub token: u64,
}

impl Codec for WireBatchItem {
    fn encode(&self, out: &mut Vec<u8>) {
        self.payload.encode(out);
        self.sender_mod_name.encode(out);
        self.sender_actor.encode(out);
        self.token.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            payload: Vec::<u8>::decode(r)?,
            sender_mod_name: Option::<String>::decode(r)?,
            sender_actor: u64::decode(r)?,
            token: u64::decode(r)?,
        })
    }
}

/// `RunActor` entry payload invoking one actor handler (`Msg`, `Event`, `Watch`, `Batch`, or `Family`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunActorEntry {
    pub actor_id: u32,
    pub tag: u8,
    pub member_idx: u32,
    pub token: u64,
    pub missed: u64,
    pub sender_actor: u64,
    pub sender_mod_name: Option<String>,
    pub sender_mod_err: Option<String>,
    /// Single message/event payload (for `RUN_TAG_MSG`, `RUN_TAG_ONEWAY`, `RUN_TAG_EVENT`),
    /// or encoded `Vec<(Vec<u8>, Option<Vec<u8>>)>` for `RUN_TAG_FAMILY`.
    pub payload: Vec<u8>,
    /// Populated when `tag == RUN_TAG_BATCH_MSG || tag == RUN_TAG_BATCH_EVENT`.
    pub batch_items: Vec<WireBatchItem>,
}

impl Codec for RunActorEntry {
    fn encode(&self, out: &mut Vec<u8>) {
        self.actor_id.encode(out);
        self.tag.encode(out);
        self.member_idx.encode(out);
        self.token.encode(out);
        self.missed.encode(out);
        self.sender_actor.encode(out);
        self.sender_mod_name.encode(out);
        self.sender_mod_err.encode(out);
        self.payload.encode(out);
        self.batch_items.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            actor_id: u32::decode(r)?,
            tag: u8::decode(r)?,
            member_idx: u32::decode(r)?,
            token: u64::decode(r)?,
            missed: u64::decode(r)?,
            sender_actor: u64::decode(r)?,
            sender_mod_name: Option::<String>::decode(r)?,
            sender_mod_err: Option::<String>::decode(r)?,
            payload: Vec::<u8>::decode(r)?,
            batch_items: Vec::<WireBatchItem>::decode(r)?,
        })
    }
}

/// Result body for an awaited `Op::FamilyRead`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FamilyReadReplyBody {
    Len(Result<u32, CallError>),
    Get(Result<Option<Vec<u8>>, CallError>),
    Range(Result<Vec<RawDeltaRow>, CallError>),
    ChangesSince(Result<RawChangesSincePayload, CallError>),
}

impl Codec for FamilyReadReplyBody {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            FamilyReadReplyBody::Len(res) => {
                0u8.encode(out);
                res.encode(out);
            }
            FamilyReadReplyBody::Get(res) => {
                1u8.encode(out);
                res.encode(out);
            }
            FamilyReadReplyBody::Range(res) => {
                2u8.encode(out);
                res.encode(out);
            }
            FamilyReadReplyBody::ChangesSince(res) => {
                3u8.encode(out);
                res.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match u8::decode(r)? {
            0 => Ok(FamilyReadReplyBody::Len(Result::<u32, CallError>::decode(r)?)),
            1 => Ok(FamilyReadReplyBody::Get(Result::<Option<Vec<u8>>, CallError>::decode(
                r,
            )?)),
            2 => Ok(FamilyReadReplyBody::Range(Result::<
                Vec<(Vec<u8>, Option<Vec<u8>>)>,
                CallError,
            >::decode(r)?)),
            3 => Ok(FamilyReadReplyBody::ChangesSince(Result::<
                (u64, bool, Vec<(Vec<u8>, Option<Vec<u8>>)>),
                CallError,
            >::decode(r)?)),
            t => Err(DecodeError(format!("unknown FamilyReadReplyBody tag {t}"))),
        }
    }
}

/// Completed outbound operation delivered back to a suspended `async fn` task in `DeliverReplies`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AsyncReply {
    /// Reply to `OP_CALL`, `OP_SEND_ASYNC`, `OP_SLEEP`, or `OP_RANDOM_BYTES`.
    Call { call_id: u64, status: u8, payload: Vec<u8> },
    /// Reply to `OP_FAMILY_READ`.
    FamilyRead { call_id: u64, body: FamilyReadReplyBody },
}

impl Codec for AsyncReply {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            AsyncReply::Call {
                call_id,
                status,
                payload,
            } => {
                0u8.encode(out);
                call_id.encode(out);
                if *status == REPLY_STATUS_CALL_ERR
                    && let Ok(CallError::TooLarge { size, limit }) = CallError::from_bytes(payload)
                {
                    REPLY_STATUS_TOO_LARGE.encode(out);
                    encode_too_large(size, limit).encode(out);
                } else {
                    status.encode(out);
                    payload.encode(out);
                }
            }
            AsyncReply::FamilyRead { call_id, body } => {
                1u8.encode(out);
                call_id.encode(out);
                body.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match u8::decode(r)? {
            0 => {
                let (call_id, status, payload) = (u64::decode(r)?, u8::decode(r)?, Vec::<u8>::decode(r)?);
                let (status, payload) = if status == REPLY_STATUS_TOO_LARGE {
                    (REPLY_STATUS_CALL_ERR, decode_too_large(&payload)?.to_bytes())
                } else {
                    (status, payload)
                };
                Ok(AsyncReply::Call {
                    call_id,
                    status,
                    payload,
                })
            }
            1 => Ok(AsyncReply::FamilyRead {
                call_id: u64::decode(r)?,
                body: FamilyReadReplyBody::decode(r)?,
            }),
            t => Err(DecodeError(format!("unknown AsyncReply tag {t}"))),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeliverRepliesEntry {
    pub replies: Vec<AsyncReply>,
    pub cancelled_actors: Vec<u32>,
}

impl Codec for DeliverRepliesEntry {
    fn encode(&self, out: &mut Vec<u8>) {
        self.replies.encode(out);
        self.cancelled_actors.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            replies: Vec::<AsyncReply>::decode(r)?,
            cancelled_actors: Vec::<u32>::decode(r)?,
        })
    }
}

/// Shared header on every `Entry` into a WASM module.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryHeader {
    pub was_restarted: bool,
    /// Present if and only if the module currently holds an active, un-throttled `core/Now@1`
    /// grant (`ENTRY_FLAG_HAS_CLOCK`). When `None`, no clock bytes are written on the wire.
    pub clock: Option<(u64, i64)>,
    /// Refusal reason (`NoGrant`, `Revoked`, or `RateLimited`) consulted by `try_now_ns()` when `clock.is_none()`.
    pub clock_refusal: RefusalReason,
    pub budget: WireBudget,
    pub slot_updates: Vec<SlotUpdate>,
    pub window_updates: Vec<WindowUpdate>,
    pub pattern_updates: Vec<PatternUpdate>,
    pub send_places: Vec<(u32, u32)>,
    /// Optional `(seeded_keys, fired_keys)` delta synchronizing host-owned `funga_stroma::after` keys (`0` wire bytes when empty).
    pub timer_sync: Option<(Vec<String>, Vec<String>)>,
}

impl Default for EntryHeader {
    fn default() -> Self {
        Self {
            was_restarted: false,
            clock: None,
            clock_refusal: RefusalReason::NoGrant,
            budget: WireBudget::default(),
            slot_updates: Vec::new(),
            window_updates: Vec::new(),
            pattern_updates: Vec::new(),
            send_places: Vec::new(),
            timer_sync: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntryBody {
    Init(Box<InitEntry>),
    RunActor(RunActorEntry),
    DeliverReplies(DeliverRepliesEntry),
    Poll,
    Stop,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub header: EntryHeader,
    pub body: EntryBody,
}

/// Stack-only descriptor for `Entry::encode_fast_run_actor` (`0` heap allocations on clean message-to-message turns).
pub struct FastRunActor<'a> {
    pub was_restarted: bool,
    pub clock: Option<(u64, i64)>,
    pub clock_refusal: RefusalReason,
    pub budget: WireBudget,
    pub send_places: &'a [(u32, u32)],
    pub actor_id: u32,
    pub tag: u8,
    pub member_idx: u32,
    pub token: u64,
    pub missed: u64,
    pub sender_actor: u64,
    pub sender_mod_name: Option<&'a str>,
    pub payload: &'a [u8],
}

/// Stack-only descriptor for `OutboxWriter::write_open_slot`.
pub struct OpenSlotOp<'a> {
    pub handle: u32,
    pub kind: &'a str,
    pub shape: u8,
    pub ns: &'a [u8],
    pub key: &'a [u8],
    pub flags: u32,
    pub shape_fp: u64,
}

impl Entry {
    pub fn encode_into(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&ENTRY_MAGIC);
        let mut flags = 0u32;
        if self.header.clock.is_some() {
            flags |= ENTRY_FLAG_HAS_CLOCK;
        }
        if self.header.was_restarted {
            flags |= ENTRY_FLAG_WAS_RESTARTED;
        }
        let has_timer_sync = self
            .header
            .timer_sync
            .as_ref()
            .is_some_and(|(a, b)| !a.is_empty() || !b.is_empty());
        if has_timer_sync {
            flags |= ENTRY_FLAG_HAS_TIMER_SYNC;
        }
        flags.encode(out);
        if let Some((mono_ns, wall_ns)) = self.header.clock {
            mono_ns.encode(out);
            wall_ns.encode(out);
        } else {
            self.header.clock_refusal.encode(out);
        }
        self.header.budget.encode(out);
        self.header.slot_updates.encode(out);
        self.header.window_updates.encode(out);
        self.header.pattern_updates.encode(out);
        self.header.send_places.encode(out);
        if let Some((seeded, fired)) = &self.header.timer_sync
            && (!seeded.is_empty() || !fired.is_empty())
        {
            seeded.encode(out);
            fired.encode(out);
        }
        match &self.body {
            EntryBody::Init(init) => {
                ENTRY_TAG_INIT.encode(out);
                init.encode(out);
            }
            EntryBody::RunActor(run) => {
                ENTRY_TAG_RUN_ACTOR.encode(out);
                run.encode(out);
            }
            EntryBody::DeliverReplies(rep) => {
                ENTRY_TAG_DELIVER_REPLIES.encode(out);
                rep.encode(out);
            }
            EntryBody::Poll => {
                ENTRY_TAG_POLL.encode(out);
            }
            EntryBody::Stop => {
                ENTRY_TAG_STOP.encode(out);
            }
        }
    }

    pub fn to_vec(&self) -> Vec<u8> {
        let mut v = Vec::with_capacity(128);
        self.encode_into(&mut v);
        v
    }

    /// Zero-allocation hot-path encoder for clean `RunActor` entries.
    pub fn encode_fast_run_actor(out: &mut Vec<u8>, args: &FastRunActor<'_>) {
        out.clear();
        out.extend_from_slice(&ENTRY_MAGIC);
        let mut flags = 0u32;
        if args.clock.is_some() {
            flags |= ENTRY_FLAG_HAS_CLOCK;
        }
        if args.was_restarted {
            flags |= ENTRY_FLAG_WAS_RESTARTED;
        }
        flags.encode(out);
        if let Some((mono_ns, wall_ns)) = args.clock {
            mono_ns.encode(out);
            wall_ns.encode(out);
        } else {
            args.clock_refusal.encode(out);
        }
        args.budget.encode(out);
        0u32.encode(out); // slot_updates = 0
        0u32.encode(out); // window_updates = 0
        0u32.encode(out); // pattern_updates = 0
        (args.send_places.len() as u32).encode(out);
        for &(h, p) in args.send_places {
            h.encode(out);
            p.encode(out);
        }
        ENTRY_TAG_RUN_ACTOR.encode(out);
        args.actor_id.encode(out);
        args.tag.encode(out);
        args.member_idx.encode(out);
        args.token.encode(out);
        args.missed.encode(out);
        args.sender_actor.encode(out);
        match args.sender_mod_name {
            None => 0u8.encode(out),
            Some(s) => {
                1u8.encode(out);
                (s.len() as u32).encode(out);
                out.extend_from_slice(s.as_bytes());
            }
        }
        0u8.encode(out); // sender_mod_err = None
        (args.payload.len() as u32).encode(out);
        out.extend_from_slice(args.payload);
        0u32.encode(out); // batch_items = 0
    }

    pub fn decode_from(bytes: &[u8]) -> Result<Self, DecodeError> {
        let mut r = Reader::new(bytes);
        let magic = r.take(4)?;
        if magic != ENTRY_MAGIC {
            return Err(DecodeError("invalid Entry magic".into()));
        }
        let flags = u32::decode(&mut r)?;
        let was_restarted = (flags & ENTRY_FLAG_WAS_RESTARTED) != 0;
        let (clock, clock_refusal) = if (flags & ENTRY_FLAG_HAS_CLOCK) != 0 {
            let mono = u64::decode(&mut r)?;
            let wall = i64::decode(&mut r)?;
            (Some((mono, wall)), RefusalReason::NoGrant)
        } else {
            let reason = RefusalReason::decode(&mut r)?;
            (None, reason)
        };
        let budget = WireBudget::decode(&mut r)?;
        let slot_updates = Vec::<SlotUpdate>::decode(&mut r)?;
        let window_updates = Vec::<WindowUpdate>::decode(&mut r)?;
        let pattern_updates = Vec::<PatternUpdate>::decode(&mut r)?;
        let send_places = Vec::<(u32, u32)>::decode(&mut r)?;
        let timer_sync = if (flags & ENTRY_FLAG_HAS_TIMER_SYNC) != 0 {
            let seeded = Vec::<String>::decode(&mut r)?;
            let fired = Vec::<String>::decode(&mut r)?;
            Some((seeded, fired))
        } else {
            None
        };
        let body = match u8::decode(&mut r)? {
            ENTRY_TAG_INIT => EntryBody::Init(Box::new(InitEntry::decode(&mut r)?)),
            ENTRY_TAG_RUN_ACTOR => EntryBody::RunActor(RunActorEntry::decode(&mut r)?),
            ENTRY_TAG_DELIVER_REPLIES => EntryBody::DeliverReplies(DeliverRepliesEntry::decode(&mut r)?),
            ENTRY_TAG_POLL => EntryBody::Poll,
            ENTRY_TAG_STOP => EntryBody::Stop,
            other => return Err(DecodeError(format!("unknown Entry body tag {other}"))),
        };
        if r.at != r.b.len() {
            return Err(DecodeError(format!(
                "trailing {} byte(s) in Entry",
                r.b.len().saturating_sub(r.at)
            )));
        }
        Ok(Self {
            header: EntryHeader {
                was_restarted,
                clock,
                clock_refusal,
                budget,
                slot_updates,
                window_updates,
                pattern_updates,
                send_places,
                timer_sync,
            },
            body,
        })
    }
}

// SpawnSpecV2

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerSpecV2 {
    pub kind: String,
    pub shape: String,
    pub handle: u32,
    pub is_batch: bool,
    pub member_idx: u32,
    pub optional: bool,
    pub key_bytes: Vec<u8>,
    pub fp: u64,
}

impl Codec for TriggerSpecV2 {
    fn encode(&self, out: &mut Vec<u8>) {
        self.kind.encode(out);
        self.shape.encode(out);
        self.handle.encode(out);
        self.is_batch.encode(out);
        self.member_idx.encode(out);
        self.optional.encode(out);
        self.key_bytes.encode(out);
        self.fp.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            kind: String::decode(r)?,
            shape: String::decode(r)?,
            handle: u32::decode(r)?,
            is_batch: bool::decode(r)?,
            member_idx: u32::decode(r)?,
            optional: bool::decode(r)?,
            key_bytes: Vec::<u8>::decode(r)?,
            fp: u64::decode(r)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DepSpecV2 {
    pub kind: String,
    pub optional: bool,
    pub handle: u32,
    pub dep_idx: u32,
    pub key_bytes: Vec<u8>,
    pub fp: u64,
}

impl Codec for DepSpecV2 {
    fn encode(&self, out: &mut Vec<u8>) {
        self.kind.encode(out);
        self.optional.encode(out);
        self.handle.encode(out);
        self.dep_idx.encode(out);
        self.key_bytes.encode(out);
        self.fp.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            kind: String::decode(r)?,
            optional: bool::decode(r)?,
            handle: u32::decode(r)?,
            dep_idx: u32::decode(r)?,
            key_bytes: Vec::<u8>::decode(r)?,
            fp: u64::decode(r)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutSpecV2 {
    pub kind: String,
    pub shape: String,
    pub handle: u32,
    pub produces: bool,
}

impl Codec for OutSpecV2 {
    fn encode(&self, out: &mut Vec<u8>) {
        self.kind.encode(out);
        self.shape.encode(out);
        self.handle.encode(out);
        self.produces.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            kind: String::decode(r)?,
            shape: String::decode(r)?,
            handle: u32::decode(r)?,
            produces: bool::decode(r)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpawnSpecV2 {
    pub name: String,
    pub is_async: bool,
    pub mode: u8,
    pub triggers: Vec<TriggerSpecV2>,
    pub deps: Vec<DepSpecV2>,
    pub outs: Vec<OutSpecV2>,
    /// Window IDs (`OP_REGISTER_WINDOW`) read by this actor (`Window<S>` / `OptWindow<S>`; reactive when `is_watch == true`).
    pub windows: Vec<(u32, bool /* is_watch */)>,
    /// Pattern IDs (`OP_REGISTER_PATTERN`) watched/read by this actor (`GrantedInstances<S>`; reactive when `is_watch == true`).
    pub patterns: Vec<(u32, bool /* is_watch */)>,
    /// Declared `To<M>` target handles (`ParamMeta::To` + `s.declare_send_target`) eligible for active-turn place reservation.
    pub declared_send_targets: Vec<u32>,
    pub family_kind: String,
    pub family_handle: u32,
}

impl Codec for SpawnSpecV2 {
    fn encode(&self, out: &mut Vec<u8>) {
        self.name.encode(out);
        self.is_async.encode(out);
        self.mode.encode(out);
        self.triggers.encode(out);
        self.deps.encode(out);
        self.outs.encode(out);
        self.windows.encode(out);
        self.patterns.encode(out);
        self.declared_send_targets.encode(out);
        self.family_kind.encode(out);
        self.family_handle.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            name: String::decode(r)?,
            is_async: bool::decode(r)?,
            mode: u8::decode(r)?,
            triggers: Vec::<TriggerSpecV2>::decode(r)?,
            deps: Vec::<DepSpecV2>::decode(r)?,
            outs: Vec::<OutSpecV2>::decode(r)?,
            windows: Vec::<(u32, bool)>::decode(r)?,
            patterns: Vec::<(u32, bool)>::decode(r)?,
            declared_send_targets: Vec::<u32>::decode(r)?,
            family_kind: String::decode(r)?,
            family_handle: u32::decode(r)?,
        })
    }
}

// Streaming OutboxWriter (Guest -> Host)

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisterWindowOp<'a> {
    pub window_id: u32,
    pub fh: u32,
    pub kind: &'a str,
    pub mode: u8,
    pub limit: u32,
    pub spec_slot_handle: u32,
    pub optional: bool,
    pub range: RawKeyRange,
}

/// How long a call waits for its answer. `still_do`: past the limit only the waiting ends, the request is
/// done when its turn comes (`To::ask_timeout_still_do`); otherwise it is too late for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallLimit {
    pub ms: u64,
    pub still_do: bool,
}

/// Reusable single-encode `Outbox` writer (`0` guest heap allocations per warm write).
pub struct OutboxWriter {
    buf: Vec<u8>,
    op_count: u32,
}

impl Default for OutboxWriter {
    fn default() -> Self {
        Self::new()
    }
}

impl OutboxWriter {
    pub const fn new() -> Self {
        Self {
            buf: Vec::new(),
            op_count: 0,
        }
    }

    pub fn reset(&mut self) {
        if self.buf.capacity() > MAX_RETAINED_WIRE_CAP {
            self.buf = Vec::with_capacity(8192);
        } else {
            self.buf.clear();
            if self.buf.capacity() == 0 {
                self.buf.reserve(8192);
            }
        }
        self.buf.extend_from_slice(&OUTBOX_MAGIC);
        self.buf.extend_from_slice(&0u32.to_le_bytes());
        self.op_count = 0;
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.buf.capacity()
    }

    #[inline]
    pub fn checkpoint(&self) -> (usize, u32) {
        (self.buf.len(), self.op_count)
    }

    #[inline]
    pub fn rollback(&mut self, cp: (usize, u32)) {
        self.buf.truncate(cp.0);
        self.op_count = cp.1;
    }

    #[inline]
    pub fn ptr(&self) -> *const u8 {
        self.buf.as_ptr()
    }

    #[inline]
    pub fn op_count(&self) -> u32 {
        self.op_count
    }

    pub fn finish(&mut self) -> &[u8] {
        if self.buf.is_empty() {
            self.reset();
        }
        let count_bytes = self.op_count.to_le_bytes();
        if let Some(hdr) = self.buf.get_mut(4..8) {
            hdr.copy_from_slice(&count_bytes);
        }
        &self.buf
    }

    #[inline]
    fn begin_op(&mut self, op: u8) {
        if self.buf.is_empty() {
            self.reset();
        }
        self.buf.push(op);
    }

    #[inline]
    fn put_bytes(&mut self, s: &[u8]) {
        (s.len() as u32).encode(&mut self.buf);
        self.buf.extend_from_slice(s);
    }

    #[inline]
    fn put_str(&mut self, s: &str) {
        self.put_bytes(s.as_bytes());
    }

    /// Encode `f` after a 4-byte length placeholder and backpatch the exact written byte length
    /// with no intermediate `Vec<u8>` allocation.
    #[inline]
    fn put_len_prefixed(&mut self, f: impl FnOnce(&mut Vec<u8>)) -> usize {
        let len_pos = self.buf.len();
        self.buf.extend_from_slice(&0u32.to_le_bytes());
        let start = self.buf.len();
        f(&mut self.buf);
        let written = self.buf.len().saturating_sub(start);
        let len_le = (written as u32).to_le_bytes();
        if let Some(slot) = self.buf.get_mut(len_pos..len_pos + 4) {
            slot.copy_from_slice(&len_le);
        }
        written
    }

    pub fn write_open_slot(&mut self, op: &OpenSlotOp<'_>) {
        self.begin_op(OP_OPEN_SLOT);
        op.handle.encode(&mut self.buf);
        self.put_str(op.kind);
        self.buf.push(op.shape);
        self.put_bytes(op.ns);
        self.put_bytes(op.key);
        op.flags.encode(&mut self.buf);
        op.shape_fp.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_open_family(&mut self, fh: u32, kind: &str, ns: &[u8], flags: u32, shape_fp: u64) {
        self.begin_op(OP_OPEN_FAMILY);
        fh.encode(&mut self.buf);
        self.put_str(kind);
        self.put_bytes(ns);
        flags.encode(&mut self.buf);
        shape_fp.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_open_family_member(&mut self, handle: u32, fh: u32, kind: &str, shape: u8, key: &[u8]) {
        self.begin_op(OP_OPEN_FAMILY_MEMBER);
        handle.encode(&mut self.buf);
        fh.encode(&mut self.buf);
        self.put_str(kind);
        self.buf.push(shape);
        self.put_bytes(key);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_register_pattern(&mut self, pattern_id: u32, pattern: &str, suffix_kind: &str, shape: u8, dir: &str) {
        self.begin_op(OP_REGISTER_PATTERN);
        pattern_id.encode(&mut self.buf);
        self.put_str(pattern);
        self.put_str(suffix_kind);
        self.buf.push(shape);
        self.put_str(dir);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_register_window(&mut self, op: &RegisterWindowOp<'_>) {
        self.begin_op(OP_REGISTER_WINDOW);
        op.window_id.encode(&mut self.buf);
        op.fh.encode(&mut self.buf);
        self.put_str(op.kind);
        self.buf.push(op.range.mark(op.mode));
        op.limit.encode(&mut self.buf);
        op.spec_slot_handle.encode(&mut self.buf);
        op.optional.encode(&mut self.buf);
        op.range.put(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_spawn_actor(&mut self, actor_id: u32, spec: &SpawnSpecV2) {
        self.begin_op(OP_SPAWN_ACTOR);
        actor_id.encode(&mut self.buf);
        let _ = self.put_len_prefixed(|b| spec.encode(b));
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_record_export(&mut self, name: &str, kind: &str, shape: &str, handle_or_fh: u32) {
        self.begin_op(OP_RECORD_EXPORT);
        self.put_str(name);
        self.put_str(kind);
        self.put_str(shape);
        handle_or_fh.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_stop_actor(&mut self, actor_id: u32) {
        self.begin_op(OP_STOP_ACTOR);
        actor_id.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_remove_slot(&mut self, handle: u32) {
        self.begin_op(OP_REMOVE_SLOT);
        handle.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_drop_handle(&mut self, handle: u32) {
        self.begin_op(OP_DROP_HANDLE);
        handle.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_declare_send_target(&mut self, actor_id: u32, handle: u32) {
        self.begin_op(OP_DECLARE_SEND_TARGET);
        actor_id.encode(&mut self.buf);
        handle.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_spawn_timer<M: Codec>(&mut self, actor_id: u32, periodic: bool, delay_ms: u64, handle: u32, msg: &M) {
        self.begin_op(OP_SPAWN_TIMER);
        actor_id.encode(&mut self.buf);
        periodic.encode(&mut self.buf);
        delay_ms.encode(&mut self.buf);
        handle.encode(&mut self.buf);
        let _ = self.put_len_prefixed(|b| msg.encode(b));
        self.op_count = self.op_count.saturating_add(1);
    }

    #[inline]
    pub fn write_publish<V: Codec>(&mut self, actor_id: u32, handle: u32, init_only: bool, val: &V) -> (usize, usize) {
        self.begin_op(OP_PUBLISH);
        actor_id.encode(&mut self.buf);
        handle.encode(&mut self.buf);
        init_only.encode(&mut self.buf);
        let len_pos = self.buf.len();
        self.buf.extend_from_slice(&0u32.to_le_bytes());
        let val_start = self.buf.len();
        val.encode(&mut self.buf);
        let val_len = self.buf.len().saturating_sub(val_start);
        let len_le = (val_len as u32).to_le_bytes();
        if let Some(slot) = self.buf.get_mut(len_pos..len_pos + 4) {
            slot.copy_from_slice(&len_le);
        }
        self.op_count = self.op_count.saturating_add(1);
        (val_start, val_len)
    }

    #[inline]
    pub fn encoded_slice(&self, start: usize, len: usize) -> &[u8] {
        self.buf.get(start..start.saturating_add(len)).unwrap_or(&[])
    }

    #[inline]
    pub fn write_publish_raw(&mut self, actor_id: u32, handle: u32, init_only: bool, val: &[u8]) {
        self.begin_op(OP_PUBLISH);
        actor_id.encode(&mut self.buf);
        handle.encode(&mut self.buf);
        init_only.encode(&mut self.buf);
        self.put_bytes(val);
        self.op_count = self.op_count.saturating_add(1);
    }

    #[inline]
    pub fn write_family_put<K: SortEncode, V: Codec>(
        &mut self,
        actor_id: u32,
        fh: u32,
        key: &K,
        val: &V,
    ) -> (usize, usize) {
        self.begin_op(OP_FAMILY_PUT);
        actor_id.encode(&mut self.buf);
        fh.encode(&mut self.buf);
        let key_len = self.put_len_prefixed(|b| key.encode_sort(b));
        let val_len = self.put_len_prefixed(|b| val.encode(b));
        self.op_count = self.op_count.saturating_add(1);
        (key_len, val_len)
    }

    #[inline]
    pub fn write_family_put_raw(&mut self, actor_id: u32, fh: u32, key: &[u8], val: &[u8]) {
        self.begin_op(OP_FAMILY_PUT);
        actor_id.encode(&mut self.buf);
        fh.encode(&mut self.buf);
        self.put_bytes(key);
        self.put_bytes(val);
        self.op_count = self.op_count.saturating_add(1);
    }

    #[inline]
    pub fn write_family_remove<K: SortEncode>(&mut self, actor_id: u32, fh: u32, key: &K) {
        self.begin_op(OP_FAMILY_REMOVE);
        actor_id.encode(&mut self.buf);
        fh.encode(&mut self.buf);
        let _ = self.put_len_prefixed(|b| key.encode_sort(b));
        self.op_count = self.op_count.saturating_add(1);
    }

    #[inline]
    pub fn write_family_remove_raw(&mut self, actor_id: u32, fh: u32, key: &[u8]) {
        self.begin_op(OP_FAMILY_REMOVE);
        actor_id.encode(&mut self.buf);
        fh.encode(&mut self.buf);
        self.put_bytes(key);
        self.op_count = self.op_count.saturating_add(1);
    }

    #[inline]
    pub fn write_emit<E: Codec>(&mut self, actor_id: u32, handle: u32, ev: &E) {
        self.begin_op(OP_EMIT);
        actor_id.encode(&mut self.buf);
        handle.encode(&mut self.buf);
        let _ = self.put_len_prefixed(|b| ev.encode(b));
        self.op_count = self.op_count.saturating_add(1);
    }

    #[inline]
    pub fn write_emit_raw(&mut self, actor_id: u32, handle: u32, val: &[u8]) {
        self.begin_op(OP_EMIT);
        actor_id.encode(&mut self.buf);
        handle.encode(&mut self.buf);
        self.put_bytes(val);
        self.op_count = self.op_count.saturating_add(1);
    }

    #[inline]
    pub fn write_send<M: Codec>(&mut self, actor_id: u32, handle: u32, msg: &M) {
        self.begin_op(OP_SEND);
        actor_id.encode(&mut self.buf);
        handle.encode(&mut self.buf);
        let _ = self.put_len_prefixed(|b| msg.encode(b));
        self.op_count = self.op_count.saturating_add(1);
    }

    #[inline]
    pub fn write_send_raw(&mut self, actor_id: u32, handle: u32, val: &[u8]) {
        self.begin_op(OP_SEND);
        actor_id.encode(&mut self.buf);
        handle.encode(&mut self.buf);
        self.put_bytes(val);
        self.op_count = self.op_count.saturating_add(1);
    }

    #[inline]
    pub fn write_reply<R: Codec>(&mut self, token: u64, status: u8, reply: &R) {
        self.begin_op(OP_REPLY);
        token.encode(&mut self.buf);
        self.buf.push(status);
        let _ = self.put_len_prefixed(|b| reply.encode(b));
        self.op_count = self.op_count.saturating_add(1);
    }

    #[inline]
    pub fn write_reply_raw(&mut self, token: u64, status: u8, payload: &[u8]) {
        self.begin_op(OP_REPLY);
        token.encode(&mut self.buf);
        self.buf.push(status);
        self.put_bytes(payload);
        self.op_count = self.op_count.saturating_add(1);
    }

    #[inline]
    pub fn write_actor_turn_done(&mut self, actor_id: u32, committed: bool) {
        self.begin_op(OP_ACTOR_TURN_DONE);
        actor_id.encode(&mut self.buf);
        committed.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    fn put_call_limit(&mut self, limit: Option<CallLimit>) {
        match limit {
            None => {
                0u8.encode(&mut self.buf);
                0u64.encode(&mut self.buf);
            }
            Some(l) => {
                (if l.still_do { 2u8 } else { 1u8 }).encode(&mut self.buf);
                l.ms.encode(&mut self.buf);
            }
        }
    }

    pub fn write_call(&mut self, actor_id: u32, call_id: u64, handle: u32, limit: Option<CallLimit>, req: &[u8]) {
        self.begin_op(OP_CALL);
        actor_id.encode(&mut self.buf);
        call_id.encode(&mut self.buf);
        handle.encode(&mut self.buf);
        self.put_call_limit(limit);
        self.put_bytes(req);
        self.op_count = self.op_count.saturating_add(1);
    }

    #[allow(clippy::too_many_arguments)]
    pub fn write_call_family(
        &mut self,
        actor_id: u32,
        call_id: u64,
        fh: u32,
        kind: &str,
        key: &[u8],
        limit: Option<CallLimit>,
        req: &[u8],
    ) {
        self.begin_op(OP_CALL_FAMILY);
        actor_id.encode(&mut self.buf);
        call_id.encode(&mut self.buf);
        fh.encode(&mut self.buf);
        self.put_str(kind);
        self.put_bytes(key);
        self.put_call_limit(limit);
        self.put_bytes(req);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_cancel_call(&mut self, call_id: u64) {
        self.begin_op(OP_CANCEL_CALL);
        call_id.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_send_async_handle(&mut self, actor_id: u32, call_id: u64, handle: u32, msg: &[u8]) {
        self.begin_op(OP_SEND_ASYNC);
        actor_id.encode(&mut self.buf);
        call_id.encode(&mut self.buf);
        SEND_ASYNC_HANDLE.encode(&mut self.buf);
        handle.encode(&mut self.buf);
        self.put_bytes(msg);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_send_async_family_key(
        &mut self,
        actor_id: u32,
        call_id: u64,
        fh: u32,
        kind: &str,
        key: &[u8],
        msg: &[u8],
    ) {
        self.begin_op(OP_SEND_ASYNC);
        actor_id.encode(&mut self.buf);
        call_id.encode(&mut self.buf);
        SEND_ASYNC_FAMILY_KEY.encode(&mut self.buf);
        fh.encode(&mut self.buf);
        self.put_str(kind);
        self.put_bytes(key);
        self.put_bytes(msg);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_send_async_dynamic_slot(&mut self, actor_id: u32, call_id: u64, kind: &str, key: &[u8], msg: &[u8]) {
        self.begin_op(OP_SEND_ASYNC);
        actor_id.encode(&mut self.buf);
        call_id.encode(&mut self.buf);
        SEND_ASYNC_DYNAMIC_SLOT.encode(&mut self.buf);
        self.put_str(kind);
        self.put_bytes(key);
        self.put_bytes(msg);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_family_read_len(&mut self, actor_id: u32, call_id: u64, fh: u32) {
        self.begin_op(OP_FAMILY_READ);
        actor_id.encode(&mut self.buf);
        call_id.encode(&mut self.buf);
        fh.encode(&mut self.buf);
        FAM_QUERY_LEN.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_family_read_get(&mut self, actor_id: u32, call_id: u64, fh: u32, key: &[u8]) {
        self.begin_op(OP_FAMILY_READ);
        actor_id.encode(&mut self.buf);
        call_id.encode(&mut self.buf);
        fh.encode(&mut self.buf);
        FAM_QUERY_GET.encode(&mut self.buf);
        self.put_bytes(key);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_family_read_range(&mut self, actor_id: u32, call_id: u64, fh: u32, query: &FamilyRangeQuery) {
        self.begin_op(OP_FAMILY_READ);
        actor_id.encode(&mut self.buf);
        call_id.encode(&mut self.buf);
        fh.encode(&mut self.buf);
        FAM_QUERY_RANGE.encode(&mut self.buf);
        let _ = self.put_len_prefixed(|b| query.encode(b));
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_family_read_changes(&mut self, actor_id: u32, call_id: u64, fh: u32, since_seq: u64, limit: u32) {
        self.begin_op(OP_FAMILY_READ);
        actor_id.encode(&mut self.buf);
        call_id.encode(&mut self.buf);
        fh.encode(&mut self.buf);
        FAM_QUERY_CHANGES_SINCE.encode(&mut self.buf);
        since_seq.encode(&mut self.buf);
        limit.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_sleep(&mut self, actor_id: u32, call_id: u64, ms: u64, flags: u8) {
        self.begin_op(OP_SLEEP);
        actor_id.encode(&mut self.buf);
        call_id.encode(&mut self.buf);
        ms.encode(&mut self.buf);
        flags.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_random_bytes(&mut self, actor_id: u32, call_id: u64, len: u32) {
        self.begin_op(OP_RANDOM_BYTES);
        actor_id.encode(&mut self.buf);
        call_id.encode(&mut self.buf);
        len.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_named_timer_arm<M: Codec>(
        &mut self,
        actor_id: u32,
        staged: bool,
        timer_key: &str,
        delay_ms: u64,
        handle: u32,
        msg: &M,
    ) {
        self.begin_op(OP_NAMED_TIMER_ARM);
        actor_id.encode(&mut self.buf);
        staged.encode(&mut self.buf);
        self.put_str(timer_key);
        delay_ms.encode(&mut self.buf);
        handle.encode(&mut self.buf);
        let _ = self.put_len_prefixed(|b| msg.encode(b));
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_named_timer_cancel(&mut self, actor_id: u32, staged: bool, timer_key: &str) {
        self.begin_op(OP_NAMED_TIMER_CANCEL);
        actor_id.encode(&mut self.buf);
        staged.encode(&mut self.buf);
        self.put_str(timer_key);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_raw_probe(&mut self, actor_id: u32, call_id: u64, req: &RawProbeReq) {
        self.begin_op(OP_RAW_PROBE);
        actor_id.encode(&mut self.buf);
        call_id.encode(&mut self.buf);
        let _ = self.put_len_prefixed(|b| req.encode(b));
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_log(&mut self, msg: &str) {
        self.begin_op(OP_LOG);
        self.put_str(msg);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_decode_fail(&mut self, handle_or_fh: u32, is_family: bool, detail: &str) {
        self.begin_op(OP_DECODE_FAIL);
        handle_or_fh.encode(&mut self.buf);
        is_family.encode(&mut self.buf);
        self.put_str(detail);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_halt_failed(&mut self, reason: &str) {
        self.begin_op(OP_HALT_FAILED);
        self.put_str(reason);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_pass_watchers(&mut self, handles: &[u32]) {
        self.begin_op(OP_PASS_WATCHERS);
        (handles.len() as u32).encode(&mut self.buf);
        for &h in handles {
            h.encode(&mut self.buf);
        }
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_note_send_full(&mut self, handle: u32, count: u32) {
        if count == 0 {
            return;
        }
        self.begin_op(OP_NOTE_SEND_FULL);
        handle.encode(&mut self.buf);
        count.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_note_budget_refusal(&mut self, count: u32) {
        if count == 0 {
            return;
        }
        self.begin_op(OP_NOTE_BUDGET_REFUSAL);
        count.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_note_perm_refusal(&mut self, kind: &str, dir: &str, reason: RefusalReason) {
        self.begin_op(OP_NOTE_PERM_REFUSAL);
        self.put_str(kind);
        self.put_str(dir);
        reason.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_note_log_dropped(&mut self, lines: u64, bytes: u64) {
        if lines == 0 {
            return;
        }
        self.begin_op(OP_NOTE_LOG_DROPPED);
        lines.encode(&mut self.buf);
        bytes.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }

    pub fn write_note_clock_used(&mut self, count: u32) {
        if count == 0 {
            return;
        }
        self.begin_op(OP_NOTE_CLOCK_USED);
        count.encode(&mut self.buf);
        self.op_count = self.op_count.saturating_add(1);
    }
}

// Zero-copy OutboxIter<'a> (Host Parser)

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallTargetRef<'a> {
    Handle(u32),
    FamilyKey { fh: u32, kind: &'a str, key: &'a [u8] },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendAsyncTargetRef<'a> {
    Handle(u32),
    FamilyKey { fh: u32, kind: &'a str, key: &'a [u8] },
    DynamicSlot { kind: &'a str, key: &'a [u8] },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FamilyReadQueryRef<'a> {
    Len,
    Get { key: &'a [u8] },
    Range { query_bytes: &'a [u8] },
    ChangesSince { since_seq: u64, limit: u32 },
}

/// Zero-copy borrowed `Outbox` operation parsed straight from WASM linear memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpRef<'a> {
    OpenSlot {
        handle: u32,
        kind: &'a str,
        shape: u8,
        ns: &'a [u8],
        key: &'a [u8],
        flags: u32,
        shape_fp: u64,
    },
    OpenFamily {
        fh: u32,
        kind: &'a str,
        ns: &'a [u8],
        flags: u32,
        shape_fp: u64,
    },
    OpenFamilyMember {
        handle: u32,
        fh: u32,
        kind: &'a str,
        shape: u8,
        key: &'a [u8],
    },
    RegisterPattern {
        pattern_id: u32,
        pattern: &'a str,
        suffix_kind: &'a str,
        shape: u8,
        dir: &'a str,
    },
    RegisterWindow {
        window_id: u32,
        fh: u32,
        kind: &'a str,
        mode: u8,
        limit: u32,
        spec_slot_handle: u32,
        optional: bool,
        range: RawKeyRange,
    },
    SpawnActor {
        actor_id: u32,
        spec_bytes: &'a [u8],
    },
    RecordExport {
        name: &'a str,
        kind: &'a str,
        shape: &'a str,
        handle_or_fh: u32,
    },
    StopActor {
        actor_id: u32,
    },
    RemoveSlot {
        handle: u32,
    },
    DropHandle {
        handle: u32,
    },
    DeclareSendTarget {
        actor_id: u32,
        handle: u32,
    },
    SpawnTimer {
        actor_id: u32,
        periodic: bool,
        delay_ms: u64,
        handle: u32,
        msg: &'a [u8],
    },
    Publish {
        actor_id: u32,
        handle: u32,
        init_only: bool,
        val: &'a [u8],
    },
    FamilyPut {
        actor_id: u32,
        fh: u32,
        key: &'a [u8],
        val: &'a [u8],
    },
    FamilyRemove {
        actor_id: u32,
        fh: u32,
        key: &'a [u8],
    },
    Emit {
        actor_id: u32,
        handle: u32,
        val: &'a [u8],
    },
    Send {
        actor_id: u32,
        handle: u32,
        val: &'a [u8],
    },
    Reply {
        token: u64,
        status: u8,
        payload: &'a [u8],
    },
    ActorTurnDone {
        actor_id: u32,
        committed: bool,
    },
    Call {
        actor_id: u32,
        call_id: u64,
        target: CallTargetRef<'a>,
        limit: Option<CallLimit>,
        req: &'a [u8],
    },
    CancelCall {
        call_id: u64,
    },
    SendAsync {
        actor_id: u32,
        call_id: u64,
        target: SendAsyncTargetRef<'a>,
        msg: &'a [u8],
    },
    FamilyRead {
        actor_id: u32,
        call_id: u64,
        fh: u32,
        query: FamilyReadQueryRef<'a>,
    },
    Sleep {
        actor_id: u32,
        call_id: u64,
        ms: u64,
        flags: u8,
    },
    RandomBytes {
        actor_id: u32,
        call_id: u64,
        len: u32,
    },
    NamedTimerArm {
        actor_id: u32,
        staged: bool,
        timer_key: &'a str,
        delay_ms: u64,
        handle: u32,
        msg: &'a [u8],
    },
    NamedTimerCancel {
        actor_id: u32,
        staged: bool,
        timer_key: &'a str,
    },
    RawProbe {
        actor_id: u32,
        call_id: u64,
        req_bytes: &'a [u8],
    },
    Log {
        msg: &'a str,
    },
    DecodeFail {
        handle_or_fh: u32,
        is_family: bool,
        detail: &'a str,
    },
    HaltFailed {
        reason: &'a str,
    },
    PassWatchers {
        raw_u32_le: &'a [u8],
    },
    NoteSendFull {
        handle: u32,
        count: u32,
    },
    NoteBudgetRefusal {
        count: u32,
    },
    NotePermRefusal {
        kind: &'a str,
        dir: &'a str,
        reason: RefusalReason,
    },
    NoteLogDropped {
        lines: u64,
        bytes: u64,
    },
    NoteClockUsed {
        count: u32,
    },
}

#[inline]
fn take_bool(r: &mut Reader<'_>) -> Result<bool, DecodeError> {
    match u8::decode(r)? {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(DecodeError(format!("invalid Outbox bool byte 0x{other:02x}"))),
    }
}

#[inline]
fn take_slice<'a>(r: &mut Reader<'a>) -> Result<&'a [u8], DecodeError> {
    let n = u32::decode(r)? as usize;
    r.take(n)
}

#[inline]
fn take_str<'a>(r: &mut Reader<'a>) -> Result<&'a str, DecodeError> {
    let b = take_slice(r)?;
    core::str::from_utf8(b).map_err(|e| DecodeError(e.to_string()))
}

pub struct OutboxIter<'a> {
    r: Reader<'a>,
    remaining: u32,
}

impl<'a> OutboxIter<'a> {
    pub fn new(bytes: &'a [u8]) -> Result<Self, DecodeError> {
        if bytes.is_empty() {
            return Ok(Self {
                r: Reader::new(&[]),
                remaining: 0,
            });
        }
        let mut r = Reader::new(bytes);
        let magic = r.take(4)?;
        if magic != OUTBOX_MAGIC {
            return Err(DecodeError("invalid Outbox magic".into()));
        }
        let remaining = u32::decode(&mut r)?;
        Ok(Self { r, remaining })
    }

    pub fn len_hint(&self) -> u32 {
        self.remaining
    }

    pub fn next_op(&mut self) -> Result<Option<OpRef<'a>>, DecodeError> {
        if self.remaining == 0 {
            if self.r.at != self.r.b.len() {
                return Err(DecodeError(format!(
                    "trailing {} byte(s) after Outbox ops",
                    self.r.b.len().saturating_sub(self.r.at)
                )));
            }
            return Ok(None);
        }
        self.remaining -= 1;
        let op = match u8::decode(&mut self.r)? {
            OP_OPEN_SLOT => OpRef::OpenSlot {
                handle: u32::decode(&mut self.r)?,
                kind: take_str(&mut self.r)?,
                shape: u8::decode(&mut self.r)?,
                ns: take_slice(&mut self.r)?,
                key: take_slice(&mut self.r)?,
                flags: u32::decode(&mut self.r)?,
                shape_fp: u64::decode(&mut self.r)?,
            },
            OP_OPEN_FAMILY => OpRef::OpenFamily {
                fh: u32::decode(&mut self.r)?,
                kind: take_str(&mut self.r)?,
                ns: take_slice(&mut self.r)?,
                flags: u32::decode(&mut self.r)?,
                shape_fp: u64::decode(&mut self.r)?,
            },
            OP_OPEN_FAMILY_MEMBER => OpRef::OpenFamilyMember {
                handle: u32::decode(&mut self.r)?,
                fh: u32::decode(&mut self.r)?,
                kind: take_str(&mut self.r)?,
                shape: u8::decode(&mut self.r)?,
                key: take_slice(&mut self.r)?,
            },
            OP_REGISTER_PATTERN => OpRef::RegisterPattern {
                pattern_id: u32::decode(&mut self.r)?,
                pattern: take_str(&mut self.r)?,
                suffix_kind: take_str(&mut self.r)?,
                shape: u8::decode(&mut self.r)?,
                dir: take_str(&mut self.r)?,
            },
            OP_REGISTER_WINDOW => {
                let window_id = u32::decode(&mut self.r)?;
                let fh = u32::decode(&mut self.r)?;
                let kind = take_str(&mut self.r)?;
                let mode = u8::decode(&mut self.r)?;
                let limit = u32::decode(&mut self.r)?;
                let spec_slot_handle = u32::decode(&mut self.r)?;
                let optional = take_bool(&mut self.r)?;
                let (mode, range) = RawKeyRange::take(mode, &mut self.r)?;
                OpRef::RegisterWindow {
                    window_id,
                    fh,
                    kind,
                    mode,
                    limit,
                    spec_slot_handle,
                    optional,
                    range,
                }
            }
            OP_SPAWN_ACTOR => OpRef::SpawnActor {
                actor_id: u32::decode(&mut self.r)?,
                spec_bytes: take_slice(&mut self.r)?,
            },
            OP_RECORD_EXPORT => OpRef::RecordExport {
                name: take_str(&mut self.r)?,
                kind: take_str(&mut self.r)?,
                shape: take_str(&mut self.r)?,
                handle_or_fh: u32::decode(&mut self.r)?,
            },
            OP_STOP_ACTOR => OpRef::StopActor {
                actor_id: u32::decode(&mut self.r)?,
            },
            OP_REMOVE_SLOT => OpRef::RemoveSlot {
                handle: u32::decode(&mut self.r)?,
            },
            OP_DROP_HANDLE => OpRef::DropHandle {
                handle: u32::decode(&mut self.r)?,
            },
            OP_DECLARE_SEND_TARGET => OpRef::DeclareSendTarget {
                actor_id: u32::decode(&mut self.r)?,
                handle: u32::decode(&mut self.r)?,
            },
            OP_SPAWN_TIMER => OpRef::SpawnTimer {
                actor_id: u32::decode(&mut self.r)?,
                periodic: take_bool(&mut self.r)?,
                delay_ms: u64::decode(&mut self.r)?,
                handle: u32::decode(&mut self.r)?,
                msg: take_slice(&mut self.r)?,
            },
            OP_PUBLISH => OpRef::Publish {
                actor_id: u32::decode(&mut self.r)?,
                handle: u32::decode(&mut self.r)?,
                init_only: take_bool(&mut self.r)?,
                val: take_slice(&mut self.r)?,
            },
            OP_FAMILY_PUT => OpRef::FamilyPut {
                actor_id: u32::decode(&mut self.r)?,
                fh: u32::decode(&mut self.r)?,
                key: take_slice(&mut self.r)?,
                val: take_slice(&mut self.r)?,
            },
            OP_FAMILY_REMOVE => OpRef::FamilyRemove {
                actor_id: u32::decode(&mut self.r)?,
                fh: u32::decode(&mut self.r)?,
                key: take_slice(&mut self.r)?,
            },
            OP_EMIT => OpRef::Emit {
                actor_id: u32::decode(&mut self.r)?,
                handle: u32::decode(&mut self.r)?,
                val: take_slice(&mut self.r)?,
            },
            OP_SEND => OpRef::Send {
                actor_id: u32::decode(&mut self.r)?,
                handle: u32::decode(&mut self.r)?,
                val: take_slice(&mut self.r)?,
            },
            OP_REPLY => OpRef::Reply {
                token: u64::decode(&mut self.r)?,
                status: u8::decode(&mut self.r)?,
                payload: take_slice(&mut self.r)?,
            },
            OP_ACTOR_TURN_DONE => OpRef::ActorTurnDone {
                actor_id: u32::decode(&mut self.r)?,
                committed: take_bool(&mut self.r)?,
            },
            tag @ (OP_CALL | OP_CALL_FAMILY) => {
                let actor_id = u32::decode(&mut self.r)?;
                let call_id = u64::decode(&mut self.r)?;
                let target = if tag == OP_CALL {
                    CallTargetRef::Handle(u32::decode(&mut self.r)?)
                } else {
                    CallTargetRef::FamilyKey {
                        fh: u32::decode(&mut self.r)?,
                        kind: take_str(&mut self.r)?,
                        key: take_slice(&mut self.r)?,
                    }
                };
                let limited = u8::decode(&mut self.r)?;
                let ms = u64::decode(&mut self.r)?;
                let limit = match limited {
                    0 => None,
                    1 => Some(CallLimit { ms, still_do: false }),
                    2 => Some(CallLimit { ms, still_do: true }),
                    t => return Err(DecodeError(format!("unknown call limit tag {t}"))),
                };
                let req = take_slice(&mut self.r)?;
                OpRef::Call {
                    actor_id,
                    call_id,
                    target,
                    limit,
                    req,
                }
            }
            OP_CANCEL_CALL => OpRef::CancelCall {
                call_id: u64::decode(&mut self.r)?,
            },
            OP_SEND_ASYNC => {
                let actor_id = u32::decode(&mut self.r)?;
                let call_id = u64::decode(&mut self.r)?;
                let target = match u8::decode(&mut self.r)? {
                    SEND_ASYNC_HANDLE => SendAsyncTargetRef::Handle(u32::decode(&mut self.r)?),
                    SEND_ASYNC_FAMILY_KEY => SendAsyncTargetRef::FamilyKey {
                        fh: u32::decode(&mut self.r)?,
                        kind: take_str(&mut self.r)?,
                        key: take_slice(&mut self.r)?,
                    },
                    SEND_ASYNC_DYNAMIC_SLOT => SendAsyncTargetRef::DynamicSlot {
                        kind: take_str(&mut self.r)?,
                        key: take_slice(&mut self.r)?,
                    },
                    other => {
                        return Err(DecodeError(format!("unknown SendAsync target kind {other}")));
                    }
                };
                let msg = take_slice(&mut self.r)?;
                OpRef::SendAsync {
                    actor_id,
                    call_id,
                    target,
                    msg,
                }
            }
            OP_FAMILY_READ => {
                let actor_id = u32::decode(&mut self.r)?;
                let call_id = u64::decode(&mut self.r)?;
                let fh = u32::decode(&mut self.r)?;
                let query = match u8::decode(&mut self.r)? {
                    FAM_QUERY_LEN => FamilyReadQueryRef::Len,
                    FAM_QUERY_GET => FamilyReadQueryRef::Get {
                        key: take_slice(&mut self.r)?,
                    },
                    FAM_QUERY_RANGE => FamilyReadQueryRef::Range {
                        query_bytes: take_slice(&mut self.r)?,
                    },
                    FAM_QUERY_CHANGES_SINCE => FamilyReadQueryRef::ChangesSince {
                        since_seq: u64::decode(&mut self.r)?,
                        limit: u32::decode(&mut self.r)?,
                    },
                    other => {
                        return Err(DecodeError(format!("unknown FamilyRead query tag {other}")));
                    }
                };
                OpRef::FamilyRead {
                    actor_id,
                    call_id,
                    fh,
                    query,
                }
            }
            OP_SLEEP => OpRef::Sleep {
                actor_id: u32::decode(&mut self.r)?,
                call_id: u64::decode(&mut self.r)?,
                ms: u64::decode(&mut self.r)?,
                flags: u8::decode(&mut self.r)?,
            },
            OP_RANDOM_BYTES => OpRef::RandomBytes {
                actor_id: u32::decode(&mut self.r)?,
                call_id: u64::decode(&mut self.r)?,
                len: u32::decode(&mut self.r)?,
            },
            OP_NAMED_TIMER_ARM => OpRef::NamedTimerArm {
                actor_id: u32::decode(&mut self.r)?,
                staged: take_bool(&mut self.r)?,
                timer_key: take_str(&mut self.r)?,
                delay_ms: u64::decode(&mut self.r)?,
                handle: u32::decode(&mut self.r)?,
                msg: take_slice(&mut self.r)?,
            },
            OP_NAMED_TIMER_CANCEL => OpRef::NamedTimerCancel {
                actor_id: u32::decode(&mut self.r)?,
                staged: take_bool(&mut self.r)?,
                timer_key: take_str(&mut self.r)?,
            },
            OP_RAW_PROBE => OpRef::RawProbe {
                actor_id: u32::decode(&mut self.r)?,
                call_id: u64::decode(&mut self.r)?,
                req_bytes: take_slice(&mut self.r)?,
            },
            OP_LOG => OpRef::Log {
                msg: take_str(&mut self.r)?,
            },
            OP_DECODE_FAIL => OpRef::DecodeFail {
                handle_or_fh: u32::decode(&mut self.r)?,
                is_family: take_bool(&mut self.r)?,
                detail: take_str(&mut self.r)?,
            },
            OP_HALT_FAILED => OpRef::HaltFailed {
                reason: take_str(&mut self.r)?,
            },
            OP_PASS_WATCHERS => {
                let count = u32::decode(&mut self.r)? as usize;
                let byte_len = count
                    .checked_mul(4)
                    .ok_or_else(|| DecodeError("PassWatchers length overflow".into()))?;
                OpRef::PassWatchers {
                    raw_u32_le: self.r.take(byte_len)?,
                }
            }
            OP_NOTE_SEND_FULL => OpRef::NoteSendFull {
                handle: u32::decode(&mut self.r)?,
                count: u32::decode(&mut self.r)?,
            },
            OP_NOTE_BUDGET_REFUSAL => OpRef::NoteBudgetRefusal {
                count: u32::decode(&mut self.r)?,
            },
            OP_NOTE_PERM_REFUSAL => OpRef::NotePermRefusal {
                kind: take_str(&mut self.r)?,
                dir: take_str(&mut self.r)?,
                reason: RefusalReason::decode(&mut self.r)?,
            },
            OP_NOTE_LOG_DROPPED => OpRef::NoteLogDropped {
                lines: u64::decode(&mut self.r)?,
                bytes: u64::decode(&mut self.r)?,
            },
            OP_NOTE_CLOCK_USED => OpRef::NoteClockUsed {
                count: u32::decode(&mut self.r)?,
            },
            other => return Err(DecodeError(format!("unknown Outbox op tag {other}"))),
        };
        Ok(Some(op))
    }
}

// Pure-Rust SHA-256 and `.strec` binary replay

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5, 0xd807aa98,
    0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
    0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8,
    0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
    0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819,
    0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
    0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
    0xc67178f2,
];

/// Zero-dependency FIPS 180-4 SHA-256 digest used for `.strec` binary verification across
/// native, Wasmtime, Chrome, and Firefox.
pub fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    let mut state: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];
    let (blocks, rem) = data.as_chunks::<64>();
    for block in blocks {
        sha256_compress(&mut state, block);
    }
    let mut tail = [0u8; 128];
    if let Some(dst) = tail.get_mut(..rem.len()) {
        dst.copy_from_slice(rem);
    }
    if let Some(p) = tail.get_mut(rem.len()) {
        *p = 0x80;
    }
    let bit_len = (data.len() as u64).wrapping_mul(8);
    if rem.len() < 56 {
        if let Some(len_slot) = tail.get_mut(56..64) {
            len_slot.copy_from_slice(&bit_len.to_be_bytes());
        }
        if let Some(b0) = tail.get(..64) {
            sha256_compress(&mut state, b0);
        }
    } else {
        if let Some(len_slot) = tail.get_mut(120..128) {
            len_slot.copy_from_slice(&bit_len.to_be_bytes());
        }
        if let Some(b0) = tail.get(..64) {
            sha256_compress(&mut state, b0);
        }
        if let Some(b1) = tail.get(64..128) {
            sha256_compress(&mut state, b1);
        }
    }
    let mut out = [0u8; 32];
    for (i, &word) in state.iter().enumerate() {
        let wb = word.to_be_bytes();
        if let Some(dst) = out.get_mut(i * 4..i * 4 + 4) {
            dst.copy_from_slice(&wb);
        }
    }
    out
}

fn sha256_compress(state: &mut [u32; 8], block: &[u8]) {
    let mut w = [0u32; 64];
    for i in 0..16 {
        if let Some(b) = block.get(i * 4..i * 4 + 4)
            && let Ok(arr) = <[u8; 4]>::try_from(b)
            && let Some(slot) = w.get_mut(i)
        {
            *slot = u32::from_be_bytes(arr);
        }
    }
    for i in 16..64 {
        let w15 = w.get(i - 15).copied().unwrap_or(0);
        let w2 = w.get(i - 2).copied().unwrap_or(0);
        let w16 = w.get(i - 16).copied().unwrap_or(0);
        let w7 = w.get(i - 7).copied().unwrap_or(0);
        let s0 = w15.rotate_right(7) ^ w15.rotate_right(18) ^ (w15 >> 3);
        let s1 = w2.rotate_right(17) ^ w2.rotate_right(19) ^ (w2 >> 10);
        if let Some(slot) = w.get_mut(i) {
            *slot = w16.wrapping_add(s0).wrapping_add(w7).wrapping_add(s1);
        }
    }
    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
    for i in 0..64 {
        let ki = SHA256_K.get(i).copied().unwrap_or(0);
        let wi = w.get(i).copied().unwrap_or(0);
        let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
        let ch = (e & f) ^ ((!e) & g);
        let temp1 = h.wrapping_add(s1).wrapping_add(ch).wrapping_add(ki).wrapping_add(wi);
        let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
        let maj = (a & b) ^ (a & c) ^ (b & c);
        let temp2 = s0.wrapping_add(maj);
        h = g;
        g = f;
        f = e;
        e = d.wrapping_add(temp1);
        d = c;
        c = b;
        b = a;
        a = temp1.wrapping_add(temp2);
    }
    let [s0, s1, s2, s3, s4, s5, s6, s7] = *state;
    *state = [
        s0.wrapping_add(a),
        s1.wrapping_add(b),
        s2.wrapping_add(c),
        s3.wrapping_add(d),
        s4.wrapping_add(e),
        s5.wrapping_add(f),
        s6.wrapping_add(g),
        s7.wrapping_add(h),
    ];
}

pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        let hi = HEX.get((b >> 4) as usize).copied().unwrap_or(b'0') as char;
        let lo = HEX.get((b & 0x0f) as usize).copied().unwrap_or(b'0') as char;
        out.push(hi);
        out.push(lo);
    }
    out
}

/// One recorded `stroma2_enter` step and its deterministic `Outbox` output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedStep {
    pub seq: u64,
    pub entry_bytes: Vec<u8>,
    pub expected_rc: i32,
    pub expected_outbox: Vec<u8>,
}

impl Codec for RecordedStep {
    fn encode(&self, out: &mut Vec<u8>) {
        self.seq.encode(out);
        self.entry_bytes.encode(out);
        self.expected_rc.encode(out);
        self.expected_outbox.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            seq: u64::decode(r)?,
            entry_bytes: Vec::<u8>::decode(r)?,
            expected_rc: i32::decode(r)?,
            expected_outbox: Vec::<u8>::decode(r)?,
        })
    }
}

/// Deterministic `.strec` binary recording of a module's `Entry -> Outbox` trajectory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModuleRecording {
    pub rec_format_version: u32,
    pub interface_version: u32,
    pub library_version: String,
    pub wasm_sha256: [u8; 32],
    pub steps: Vec<RecordedStep>,
}

impl ModuleRecording {
    pub fn new(wasm_bytes: &[u8]) -> Self {
        Self::from_sha256(sha256_bytes(wasm_bytes))
    }

    pub fn from_sha256(wasm_sha256: [u8; 32]) -> Self {
        Self {
            rec_format_version: REC_FORMAT_VERSION,
            interface_version: INTERFACE_VERSION,
            library_version: LIBRARY_VERSION.to_string(),
            wasm_sha256,
            steps: Vec::new(),
        }
    }

    pub fn push_step(&mut self, entry_bytes: Vec<u8>, expected_rc: i32, expected_outbox: Vec<u8>) {
        let seq = self.steps.len() as u64;
        self.steps.push(RecordedStep {
            seq,
            entry_bytes,
            expected_rc,
            expected_outbox,
        });
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&REC_MAGIC);
        self.rec_format_version.encode(&mut out);
        self.interface_version.encode(&mut out);
        self.library_version.encode(&mut out);
        self.wasm_sha256.encode(&mut out);
        self.steps.encode(&mut out);
        out
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, String> {
        let mut r = Reader::new(bytes);
        let magic = r.take(4).map_err(|e| format!("invalid .strec header: {}", e.0))?;
        if magic != REC_MAGIC {
            return Err("invalid .strec magic (expected `STRC`)".into());
        }
        let rec_format_version = u32::decode(&mut r).map_err(|e| format!("invalid .strec format version: {}", e.0))?;
        if rec_format_version != REC_FORMAT_VERSION {
            return Err(format!(
                ".strec format version mismatch: expected {REC_FORMAT_VERSION}, found {rec_format_version}"
            ));
        }
        let interface_version =
            u32::decode(&mut r).map_err(|e| format!("invalid .strec interface version: {}", e.0))?;
        let library_version = String::decode(&mut r).map_err(|e| format!("invalid .strec library version: {}", e.0))?;
        let wasm_sha256 = <[u8; 32]>::decode(&mut r).map_err(|e| format!("invalid .strec wasm hash: {}", e.0))?;
        let steps = Vec::<RecordedStep>::decode(&mut r).map_err(|e| format!("invalid .strec steps: {}", e.0))?;
        if r.at != r.b.len() {
            return Err(format!(
                "trailing {} byte(s) in .strec recording",
                r.b.len().saturating_sub(r.at)
            ));
        }
        Ok(Self {
            rec_format_version,
            interface_version,
            library_version,
            wasm_sha256,
            steps,
        })
    }

    /// Enforce interface version, library version, and module binary SHA-256 match.
    pub fn verify_against_wasm(&self, wasm_bytes: &[u8]) -> Result<(), String> {
        if self.interface_version != INTERFACE_VERSION {
            return Err(format!(
                "replay refused: recording uses interface {}, host supports interface {INTERFACE_VERSION}",
                self.interface_version
            ));
        }
        if self.library_version != LIBRARY_VERSION {
            return Err(format!(
                "replay refused: recording library version `{}` does not match `{LIBRARY_VERSION}`",
                self.library_version
            ));
        }
        let actual_sha = sha256_bytes(wasm_bytes);
        if self.wasm_sha256 != actual_sha {
            return Err(format!(
                "replay refused: module binary SHA-256 mismatch (recorded `{}`, actual `{}`)",
                hex_encode(&self.wasm_sha256),
                hex_encode(&actual_sha)
            ));
        }
        Ok(())
    }
}

// Raw host probe wire types (for test guests over the wire)

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawProbeFamQuery {
    Len,
    Get(Vec<u8>),
    Range(Vec<u8>),
    ChangesSince { since_seq: u64, limit: u32 },
}

impl Codec for RawProbeFamQuery {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Len => 0u8.encode(out),
            Self::Get(k) => {
                1u8.encode(out);
                k.encode(out);
            }
            Self::Range(qb) => {
                2u8.encode(out);
                qb.encode(out);
            }
            Self::ChangesSince { since_seq, limit } => {
                3u8.encode(out);
                since_seq.encode(out);
                limit.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match u8::decode(r)? {
            0 => Ok(Self::Len),
            1 => Ok(Self::Get(Vec::<u8>::decode(r)?)),
            2 => Ok(Self::Range(Vec::<u8>::decode(r)?)),
            3 => Ok(Self::ChangesSince {
                since_seq: u64::decode(r)?,
                limit: u32::decode(r)?,
            }),
            other => Err(DecodeError(format!("unknown RawProbeFamQuery tag {other}"))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawProbeReq {
    OpenSlot {
        kind: String,
        shape: u8,
        ns: Vec<u8>,
        key: Vec<u8>,
        flags: u32,
        shape_fp: u64,
    },
    RemoveSlot {
        raw: u64,
    },
    DropHandle {
        raw: u64,
    },
    InitState {
        raw: u64,
        val: Vec<u8>,
        claimed_len: u32,
    },
    Publish {
        raw: u64,
        val: Vec<u8>,
        claimed_len: u32,
    },
    ReadSlot {
        raw: u64,
    },
    TellRaw {
        raw: u64,
        val: Vec<u8>,
        claimed_len: u32,
    },
    CallCheckSize {
        raw: u64,
        claimed_len: u32,
    },
    OpenFamily {
        kind: String,
        ns: Vec<u8>,
        flags: u32,
        shape_fp: u64,
    },
    OpenFamilySlot {
        fh_raw: u64,
        kind: String,
        shape: u8,
        key: Vec<u8>,
    },
    FamilyPut {
        fh_raw: u64,
        key: Vec<u8>,
        val: Vec<u8>,
    },
    FamilyRemove {
        fh_raw: u64,
        key: Vec<u8>,
    },
    FamilyKeysUnscoped {
        kind: String,
    },
    FamilyList {
        fh_raw: u64,
    },
    FamilyQuery {
        fh_raw: u64,
        query: RawProbeFamQuery,
    },
    SpawnRaw {
        spec_bytes: Vec<u8>,
    },
    StopActorRaw {
        actor_raw: u64,
    },
    DecodeFailRaw {
        raw: u64,
        detail: String,
    },
    Batch(Vec<RawProbeReq>),
}

pub const MAX_RAW_PROBE_DEPTH: usize = 2;
pub const MAX_RAW_PROBE_BATCH: usize = 64;

impl RawProbeReq {
    fn decode_with_depth(r: &mut Reader<'_>, depth: usize) -> Result<Self, DecodeError> {
        match u8::decode(r)? {
            1 => Ok(Self::OpenSlot {
                kind: String::decode(r)?,
                shape: u8::decode(r)?,
                ns: Vec::<u8>::decode(r)?,
                key: Vec::<u8>::decode(r)?,
                flags: u32::decode(r)?,
                shape_fp: u64::decode(r)?,
            }),
            2 => Ok(Self::RemoveSlot { raw: u64::decode(r)? }),
            3 => Ok(Self::DropHandle { raw: u64::decode(r)? }),
            4 => Ok(Self::InitState {
                raw: u64::decode(r)?,
                val: Vec::<u8>::decode(r)?,
                claimed_len: u32::decode(r)?,
            }),
            5 => Ok(Self::Publish {
                raw: u64::decode(r)?,
                val: Vec::<u8>::decode(r)?,
                claimed_len: u32::decode(r)?,
            }),
            6 => Ok(Self::ReadSlot { raw: u64::decode(r)? }),
            7 => Ok(Self::TellRaw {
                raw: u64::decode(r)?,
                val: Vec::<u8>::decode(r)?,
                claimed_len: u32::decode(r)?,
            }),
            8 => Ok(Self::CallCheckSize {
                raw: u64::decode(r)?,
                claimed_len: u32::decode(r)?,
            }),
            9 => Ok(Self::OpenFamily {
                kind: String::decode(r)?,
                ns: Vec::<u8>::decode(r)?,
                flags: u32::decode(r)?,
                shape_fp: u64::decode(r)?,
            }),
            10 => Ok(Self::OpenFamilySlot {
                fh_raw: u64::decode(r)?,
                kind: String::decode(r)?,
                shape: u8::decode(r)?,
                key: Vec::<u8>::decode(r)?,
            }),
            11 => Ok(Self::FamilyPut {
                fh_raw: u64::decode(r)?,
                key: Vec::<u8>::decode(r)?,
                val: Vec::<u8>::decode(r)?,
            }),
            12 => Ok(Self::FamilyRemove {
                fh_raw: u64::decode(r)?,
                key: Vec::<u8>::decode(r)?,
            }),
            13 => Ok(Self::FamilyKeysUnscoped {
                kind: String::decode(r)?,
            }),
            14 => Ok(Self::FamilyList {
                fh_raw: u64::decode(r)?,
            }),
            15 => Ok(Self::FamilyQuery {
                fh_raw: u64::decode(r)?,
                query: RawProbeFamQuery::decode(r)?,
            }),
            16 => Ok(Self::SpawnRaw {
                spec_bytes: Vec::<u8>::decode(r)?,
            }),
            17 => Ok(Self::StopActorRaw {
                actor_raw: u64::decode(r)?,
            }),
            18 => Ok(Self::DecodeFailRaw {
                raw: u64::decode(r)?,
                detail: String::decode(r)?,
            }),
            19 => {
                if depth >= MAX_RAW_PROBE_DEPTH {
                    return Err(DecodeError(format!(
                        "RawProbeReq::Batch nesting depth exceeds cap {MAX_RAW_PROBE_DEPTH}"
                    )));
                }
                let len = u32::decode(r)? as usize;
                if len > MAX_RAW_PROBE_BATCH {
                    return Err(DecodeError(format!(
                        "RawProbeReq::Batch item count {len} exceeds cap {MAX_RAW_PROBE_BATCH}"
                    )));
                }
                let mut items = Vec::with_capacity(len);
                for _ in 0..len {
                    items.push(Self::decode_with_depth(r, depth.saturating_add(1))?);
                }
                Ok(Self::Batch(items))
            }
            other => Err(DecodeError(format!("unknown RawProbeReq tag {other}"))),
        }
    }
}

impl Codec for RawProbeReq {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::OpenSlot {
                kind,
                shape,
                ns,
                key,
                flags,
                shape_fp,
            } => {
                1u8.encode(out);
                kind.encode(out);
                shape.encode(out);
                ns.encode(out);
                key.encode(out);
                flags.encode(out);
                shape_fp.encode(out);
            }
            Self::RemoveSlot { raw } => {
                2u8.encode(out);
                raw.encode(out);
            }
            Self::DropHandle { raw } => {
                3u8.encode(out);
                raw.encode(out);
            }
            Self::InitState { raw, val, claimed_len } => {
                4u8.encode(out);
                raw.encode(out);
                val.encode(out);
                claimed_len.encode(out);
            }
            Self::Publish { raw, val, claimed_len } => {
                5u8.encode(out);
                raw.encode(out);
                val.encode(out);
                claimed_len.encode(out);
            }
            Self::ReadSlot { raw } => {
                6u8.encode(out);
                raw.encode(out);
            }
            Self::TellRaw { raw, val, claimed_len } => {
                7u8.encode(out);
                raw.encode(out);
                val.encode(out);
                claimed_len.encode(out);
            }
            Self::CallCheckSize { raw, claimed_len } => {
                8u8.encode(out);
                raw.encode(out);
                claimed_len.encode(out);
            }
            Self::OpenFamily {
                kind,
                ns,
                flags,
                shape_fp,
            } => {
                9u8.encode(out);
                kind.encode(out);
                ns.encode(out);
                flags.encode(out);
                shape_fp.encode(out);
            }
            Self::OpenFamilySlot {
                fh_raw,
                kind,
                shape,
                key,
            } => {
                10u8.encode(out);
                fh_raw.encode(out);
                kind.encode(out);
                shape.encode(out);
                key.encode(out);
            }
            Self::FamilyPut { fh_raw, key, val } => {
                11u8.encode(out);
                fh_raw.encode(out);
                key.encode(out);
                val.encode(out);
            }
            Self::FamilyRemove { fh_raw, key } => {
                12u8.encode(out);
                fh_raw.encode(out);
                key.encode(out);
            }
            Self::FamilyKeysUnscoped { kind } => {
                13u8.encode(out);
                kind.encode(out);
            }
            Self::FamilyList { fh_raw } => {
                14u8.encode(out);
                fh_raw.encode(out);
            }
            Self::FamilyQuery { fh_raw, query } => {
                15u8.encode(out);
                fh_raw.encode(out);
                query.encode(out);
            }
            Self::SpawnRaw { spec_bytes } => {
                16u8.encode(out);
                spec_bytes.encode(out);
            }
            Self::StopActorRaw { actor_raw } => {
                17u8.encode(out);
                actor_raw.encode(out);
            }
            Self::DecodeFailRaw { raw, detail } => {
                18u8.encode(out);
                raw.encode(out);
                detail.encode(out);
            }
            Self::Batch(items) => {
                19u8.encode(out);
                items.encode(out);
            }
        }
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Self::decode_with_depth(r, 0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawProbeResp {
    Unit,
    Bool(bool),
    Handle(u64),
    OptBytes(Option<Vec<u8>>),
    Keys(Vec<Vec<u8>>),
    FamilyReply(FamilyReadReplyBody),
    Batch(Vec<Result<RawProbeResp, CallError>>),
}

impl Codec for RawProbeResp {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Unit => 0u8.encode(out),
            Self::Bool(v) => {
                1u8.encode(out);
                v.encode(out);
            }
            Self::Handle(h) => {
                2u8.encode(out);
                h.encode(out);
            }
            Self::OptBytes(opt) => {
                3u8.encode(out);
                opt.encode(out);
            }
            Self::Keys(ks) => {
                4u8.encode(out);
                ks.encode(out);
            }
            Self::FamilyReply(fr) => {
                5u8.encode(out);
                fr.encode(out);
            }
            Self::Batch(items) => {
                6u8.encode(out);
                items.encode(out);
            }
        }
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Self::decode_with_depth(r, 0)
    }
}

impl RawProbeResp {
    fn decode_with_depth(r: &mut Reader<'_>, depth: usize) -> Result<Self, DecodeError> {
        match u8::decode(r)? {
            0 => Ok(Self::Unit),
            1 => Ok(Self::Bool(bool::decode(r)?)),
            2 => Ok(Self::Handle(u64::decode(r)?)),
            3 => Ok(Self::OptBytes(Option::<Vec<u8>>::decode(r)?)),
            4 => Ok(Self::Keys(Vec::<Vec<u8>>::decode(r)?)),
            5 => Ok(Self::FamilyReply(FamilyReadReplyBody::decode(r)?)),
            6 => {
                if depth >= MAX_RAW_PROBE_DEPTH {
                    return Err(DecodeError(format!(
                        "RawProbeResp::Batch nesting depth exceeds cap {MAX_RAW_PROBE_DEPTH}"
                    )));
                }
                let len = u32::decode(r)? as usize;
                if len > MAX_RAW_PROBE_BATCH {
                    return Err(DecodeError(format!(
                        "RawProbeResp::Batch item count {len} exceeds cap {MAX_RAW_PROBE_BATCH}"
                    )));
                }
                let mut items = Vec::with_capacity(len);
                for _ in 0..len {
                    let tag = u8::decode(r)?;
                    let entry = match tag {
                        0 => Ok(Self::decode_with_depth(r, depth.saturating_add(1))?),
                        1 => Err(CallError::decode(r)?),
                        other => {
                            return Err(DecodeError(format!("invalid Result tag {other}")));
                        }
                    };
                    items.push(entry);
                }
                Ok(Self::Batch(items))
            }
            other => Err(DecodeError(format!("unknown RawProbeResp tag {other}"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn too_large_codec_round_trips_and_rejects_short_or_trailing_payloads() {
        for (size, limit) in [
            (0, 0),
            (0, usize::MAX),
            (usize::MAX, 0),
            (usize::MAX, usize::MAX),
            (1234, 567),
        ] {
            let encoded = encode_too_large(size, limit);
            assert_eq!(encoded.len(), 16);
            assert_eq!(decode_too_large(&encoded), Ok(CallError::TooLarge { size, limit }));
        }
        for short_len in [0usize, 1, 7, 8, 15] {
            let short = vec![0u8; short_len];
            assert!(
                decode_too_large(&short).is_err(),
                "short payload of {short_len} bytes must fail"
            );
        }
        let trailing = vec![0u8; 17];
        assert!(decode_too_large(&trailing).is_err(), "trailing bytes must fail");
    }
}
