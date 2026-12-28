//! Runtime-agnostic actor core. Knows nothing about WebAssembly.
pub mod account;
pub mod chan;
pub mod coming;
pub mod erased;
#[cfg(feature = "faults")]
pub mod faults;
pub mod func;
pub mod kind;
mod names;
pub mod notify;
#[cfg(not(target_arch = "wasm32"))]
pub mod plugin;
pub mod post;
#[cfg(any(target_arch = "wasm32", feature = "browser-rt"))]
pub mod rt_browser;
pub mod rt_pinned;
pub mod rt_test;
#[cfg(not(target_arch = "wasm32"))]
pub mod sched;
pub mod seam;
pub mod slot;
pub mod state_check;
pub mod system;
pub mod turn;
pub mod window;

pub use chan::event::{EventOverload, EventPayloadCharge, EventRecv};
pub use chan::request::{
    CallError, DEFAULT_STAGED_TELL_SENDER_SHARE_PCT, DEFAULT_STAGED_TELL_TOTAL_SHARE_PCT, Overload, Refusal,
    RefusalReason,
};
pub use chan::state::{Cause, CommitReadGuard, Meta, SharedB, Snapshot, SnapshotB};
pub use kind::{
    BoundedEncoder, Bytes, Codec, DecodeError, Key, Kind, Reader, SortDecode, SortEncode, decode_sort_bytes_escaped,
    encode_sort_bytes_escaped, fp_combine_1, fp_combine_2, fp_finish, fp_kind, fp_mix_bytes, fp_mix_str, fp_mix_u8,
    fp_mix_u64, fp_tag,
};
pub use notify::CommitNotify;
pub use seam::{AwaitPoint, AwaitPointKind, CrashAction, Instant, Rt, TimerClass, WallClockHandle};
pub use slot::{
    EventOut, EventRef, FamilyHandleId, FamilyId, HandleId, ReqRef, SlotCallGuard, SlotQueueSnapshot, StateOut,
    StateRef, Status, Visibility,
};
pub use system::{
    ActorEnding, ActorFacts, FAMILY_RANGE_OUTER_OVERHEAD, FAMILY_RANGE_ROW_OVERHEAD, FamilyChange, FamilyChangeKind,
    FamilyChanges, FamilyRangeOpts, FamilyRangeRawBound, FamilyRangeRawItem, FamilyRangeSub, KeyRangeInterest, Readers,
    SlotFacts, System, WriteTxn, resolve_follow_handle,
};

/// Fast multiply-xor hasher for small integer keys (actor ids, call ids, tokens) with zero
/// process-global mutable state.
#[derive(Clone, Copy, Default)]
pub struct SwHash;
pub struct SwHasher(u64);
impl std::hash::BuildHasher for SwHash {
    type Hasher = SwHasher;
    fn build_hasher(&self) -> SwHasher {
        SwHasher(0)
    }
}
impl std::hash::Hasher for SwHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, b: &[u8]) {
        for c in b {
            self.0 = (self.0 ^ *c as u64).wrapping_mul(0x100000001b3);
        }
    }
    fn write_u32(&mut self, i: u32) {
        self.0 = (self.0 ^ i as u64).wrapping_mul(0x9E3779B97F4A7C15).rotate_left(29);
    }
    fn write_u64(&mut self, i: u64) {
        self.0 = (self.0 ^ i).wrapping_mul(0x9E3779B97F4A7C15).rotate_left(29);
    }
    fn write_i32(&mut self, i: i32) {
        self.write_u32(i as u32)
    }
}
pub type SwMap<K, V> = std::collections::HashMap<K, V, SwHash>;
pub type SwSet<K> = std::collections::HashSet<K, SwHash>;
