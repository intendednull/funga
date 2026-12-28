//! State backing and comparison belong to the engine. A module needs only the wire types.
pub use funga_stroma_wire::{
    BoundedEncoder, Bytes, Codec, DecodeError, EventShape, FP_OFFSET, FP_PRIME, KeyType as Key, Reader, RequestShape,
    ShapeTag, SortDecode, SortEncode, StateShape, decode_sort_bytes_escaped, encode_sort_bytes_escaped, fp_combine_1,
    fp_combine_2, fp_finish, fp_kind, fp_mix_bytes, fp_mix_str, fp_mix_u8, fp_mix_u64, fp_tag,
};

funga_stroma_wire::define_kinds!(crate::chan::state::Backing);

/// The value once more: a clone, or, of a type that has none, what is read back from its bytes.
pub fn copy_of<T: StateKind + Codec>(value: &T) -> Result<T, DecodeError> {
    value.copied().map_or_else(|| T::from_bytes(&value.to_bytes()), Ok)
}

/// Whether to write `new` over `old` would change nothing: they are equal (`==`), or written out the same if nobody can say so.
/// A value that is not even equal to itself (a NaN in it) counts by its bytes too, or it would change with every input.
pub fn unchanged<T: StateKind + Codec>(old: &T, new: &T) -> bool {
    match old.same_as(new) {
        Some(true) => true,
        Some(false) if new.same_as(new) == Some(true) => false,
        _ => old.to_bytes() == new.to_bytes(),
    }
}

/// Declare a kind. Examples:
/// `kind!(state Temp, "thermo/Temp@1", key = RoomId);`
/// `kind!(state Big, "x/Big@1", key = (), backing = Shared);`
/// `kind!(event Click, "ui/Click@1", key = ());`
/// `kind!(request AddNote, "notes/Add@1", key = (), reply = u64);`
#[macro_export]
macro_rules! kind {
    (state $t:ty, $name:expr, key = $k:ty) => { $crate::kind!(state $t, $name, key = $k, backing = Snapshot); };
    (state $t:ty, $name:expr, key = $k:ty, backing = Snapshot) => {
        impl $crate::kind::Kind for $t { const NAME: &'static str = $name; type Key = $k; type Shape = $crate::kind::StateShape; }
        impl $crate::kind::StateKind for $t { type Backing = $crate::chan::state::SnapshotB; }
    };
    (state $t:ty, $name:expr, key = $k:ty, backing = Shared) => {
        impl $crate::kind::Kind for $t { const NAME: &'static str = $name; type Key = $k; type Shape = $crate::kind::StateShape; }
        impl $crate::kind::StateKind for $t { type Backing = $crate::chan::state::SharedB; }
    };
    (event $t:ty, $name:expr, key = $k:ty) => {
        impl $crate::kind::Kind for $t { const NAME: &'static str = $name; type Key = $k; type Shape = $crate::kind::EventShape; }
        impl $crate::kind::EventKind for $t {}
    };
    (request $t:ty, $name:expr, key = $k:ty, reply = $r:ty) => {
        impl $crate::kind::Kind for $t { const NAME: &'static str = $name; type Key = $k; type Shape = $crate::kind::RequestShape; }
        impl $crate::kind::RequestKind for $t { type Reply = $r; }
    };
}
