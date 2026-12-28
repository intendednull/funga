//! Wire types are shared by hosts and modules. State backing depends on the runtime.
pub use funga_stroma_wire::{
    BoundedEncoder, Bytes, CallError, Codec, DecodeError, EventShape, FP_OFFSET, FP_PRIME, IntoKey, Key, KeyType,
    Reader, Refusal, RefusalReason, RequestShape, ShapeTag, SortDecode, SortEncode, StateShape, Status, TimeReading,
    decode_sort_bytes_escaped, encode_sort_bytes_escaped, fp_combine_1, fp_combine_2, fp_finish, fp_kind, fp_mix_bytes,
    fp_mix_str, fp_mix_u8, fp_mix_u64, fp_tag, shape_id,
};

#[cfg(any(not(target_arch = "wasm32"), feature = "host"))]
mod inner {
    pub use funga_stroma_core::chan::request::Overload;
    pub use funga_stroma_core::chan::state::{Cause, Meta, SharedB as SharedBacking, SnapshotB as SnapshotBacking};
    pub use funga_stroma_core::kind::{EventKind, Kind, RequestKind, StateKind};
    pub use funga_stroma_core::system::{FamilyChange, FamilyChangeKind};
    pub use funga_stroma_core::{EventOverload, EventRecv};
}

#[cfg(all(target_arch = "wasm32", not(feature = "host")))]
mod inner {
    funga_stroma_wire::define_kinds!('static);

    pub struct SnapshotBacking;
    pub struct SharedBacking;

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
    pub struct Cause {
        pub origin: u64,
        pub version: u64,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
    pub struct Instant(pub u64);

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct Meta {
        pub version: u64,
        pub at: Instant,
        pub cause: Option<Cause>,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum FamilyChangeKind {
        Inserted,
        Updated,
        Removed,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct FamilyChange<K> {
        pub seq: u64,
        pub key: K,
        pub kind: FamilyChangeKind,
    }
}

pub use inner::*;

/// Compile-time marker proving a type holds plain data and never contains actor/slot handles
/// (`Read<S>`, `To<M>`, `Emit<E>`, `EventRead<E>`, `StateSlot<S>`, `ActorRef`, `PluginHandle`,
/// `FamilyHandle<S>`, `LogSlot<S>`, `LogRead<S>`). Enforced at compile time by `#[derive(State)]`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be stored inside a State: states hold plain data, never handles",
    label = "cannot live inside a State (handles like `To<M>`, `Read<S>`, `Emit<E>`, `StateSlot<S>`, or `ActorRef` are forbidden in State)",
    note = "store plain data or keys in State and wire handles directly through handler parameters or setup; a state is written out and read back for every handler, so what can only be moved in a message (`funga_stroma::MovedData`) has no place in it either"
)]
pub trait StateData {}

/// Marks a type that is good in a message as long as it is *moved*, and only then: a lock, a cell in an `Arc`, whatever two
/// copies must share. It needs no [`Codec`]. It goes into a field of a `#[derive(Message)]` that says so,
///
/// ```ignore
/// #[derive(Message, Clone)]
/// struct Ask { what: String, #[moved] debt: Debt }
/// ```
///
/// and such a message is itself no [`StateData`], so that neither can be put into a state, where it would be another one after
/// each handler. The whole message must stay on typed native slots without decline. Its queue charge
/// includes its inline size and the encoded sizes of ordinary fields. Allocations behind moved fields are the caller's responsibility.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not known to be good for being moved in a message",
    label = "`#[moved]` is for a type that implements `funga_stroma::MovedData`",
    note = "leave `#[moved]` out for plain data; for a type of your own whose copies must share something, `impl funga_stroma::MovedData`"
)]
pub trait MovedData {}
impl<T: MovedData> MovedData for Option<T> {}
impl<T: MovedData> MovedData for Vec<T> {}
impl<T: MovedData> MovedData for Box<T> {}

macro_rules! impl_state_data_primitives {
    ($($t:ty),* $(,)?) => {$(
        impl StateData for $t {}
    )*};
}

impl_state_data_primitives!(
    (),
    bool,
    char,
    u8,
    u16,
    u32,
    u64,
    u128,
    usize,
    i8,
    i16,
    i32,
    i64,
    i128,
    isize,
    f32,
    f64,
    String,
    Bytes,
    Key,
    CallError,
    Refusal,
    RefusalReason,
    Meta,
    Cause,
    Status,
    DecodeError,
    FamilyChangeKind,
);

impl<T: StateData> StateData for Option<T> {}
impl<T: StateData> StateData for Vec<T> {}
impl<T: StateData> StateData for Box<T> {}
impl<T: StateData, E: StateData> StateData for Result<T, E> {}
impl<K: StateData, V: StateData> StateData for std::collections::BTreeMap<K, V> {}
impl<T: StateData> StateData for std::collections::BTreeSet<T> {}
impl<K: StateData, V: StateData> StateData for std::collections::HashMap<K, V> {}
impl<T: StateData> StateData for std::collections::HashSet<T> {}
impl<T: StateData, const N: usize> StateData for [T; N] {}
impl<A: StateData> StateData for (A,) {}
impl<A: StateData, B: StateData> StateData for (A, B) {}
impl<A: StateData, B: StateData, C: StateData> StateData for (A, B, C) {}
impl<A: StateData, B: StateData, C: StateData, D: StateData> StateData for (A, B, C, D) {}
impl<K: StateData> StateData for FamilyChange<K> {}

impl StateData for TimeReading {}

/// Marker trait for `#[derive(State)]` outputs (local to `funga-stroma` so `Ret` can be implemented
/// cleanly for both `()` and every state type without coherence conflicts).
pub trait StateOut: StateKind + Codec + StateData {}

/// Unified marker trait for message (`#[derive(Message)]`) and event (`#[derive(Event)]`)
/// types that may arrive in `In<T>` or `Batch<T>`.
pub trait InKind: Kind + Codec {
    const IS_EVENT: bool;
}
