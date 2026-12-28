//! Compile-time declaration serializers (`stroma-decl` custom section) and wire `SpawnSpec` for
//! self-registering WASM actors.
use crate::codec::{Codec, DecodeError, KeyType, Kind, Reader, ShapeTag};

pub use funga_stroma_wire::{
    DECL_SECTION_V2, DeclCeiling, ExportDecl, INTERFACE_V2_FORMAT, LIBRARY_VERSION, NeedDecl, export_json,
    export_json_len, exports_json, exports_json_len, fp_hex_bytes, header_json, header_json_len,
    is_valid_instance_pattern, kind_tail_bytes, matches_instance_pattern, need_from_json, need_from_json_len,
    need_json, need_json_len, needs_json, needs_json_len,
};

pub const fn export_decl_of<T: Kind>(open: bool, named_by_module: bool) -> ExportDecl {
    ExportDecl {
        kind: T::NAME,
        shape: T::Shape::TAG,
        key_is_unit: T::Key::IS_UNIT,
        open,
        named_by_module,
        dynamic: false,
        optional: false,
        fp: T::KIND_FP,
        payload_type: T::PAYLOAD_TYPE,
        key_type: T::KEY_TYPE,
        reply_type: T::REPLY_TYPE,
    }
}

pub const fn export_optional_decl_of<T: Kind>(open: bool, named_by_module: bool, dynamic: bool) -> ExportDecl {
    ExportDecl {
        kind: T::NAME,
        shape: T::Shape::TAG,
        key_is_unit: T::Key::IS_UNIT,
        open,
        named_by_module,
        dynamic,
        optional: true,
        fp: T::KIND_FP,
        payload_type: T::PAYLOAD_TYPE,
        key_type: T::KEY_TYPE,
        reply_type: T::REPLY_TYPE,
    }
}

pub const fn export_dynamic_decl_of<T: Kind>() -> ExportDecl {
    ExportDecl {
        kind: T::NAME,
        shape: T::Shape::TAG,
        key_is_unit: T::Key::IS_UNIT,
        open: false,
        named_by_module: false,
        dynamic: true,
        optional: false,
        fp: T::KIND_FP,
        payload_type: T::PAYLOAD_TYPE,
        key_type: T::KEY_TYPE,
        reply_type: T::REPLY_TYPE,
    }
}

pub const fn export_dynamic_open_decl_of<T: Kind>() -> ExportDecl {
    ExportDecl {
        kind: T::NAME,
        shape: T::Shape::TAG,
        key_is_unit: T::Key::IS_UNIT,
        open: true,
        named_by_module: false,
        dynamic: true,
        optional: false,
        fp: T::KIND_FP,
        payload_type: T::PAYLOAD_TYPE,
        key_type: T::KEY_TYPE,
        reply_type: T::REPLY_TYPE,
    }
}

pub const fn need_decl_of<T: Kind>(dir: &'static str, required: bool) -> NeedDecl {
    NeedDecl {
        kind: T::NAME,
        shape: T::Shape::TAG,
        dir,
        required,
        fp: T::KIND_FP,
        payload_type: T::PAYLOAD_TYPE,
        key_type: T::KEY_TYPE,
        reply_type: T::REPLY_TYPE,
        pattern: "",
        ceiling: None,
    }
}

pub const fn service_need_decl(kind: &'static str, required: bool) -> NeedDecl {
    let payload_type = if kind.len() == 10 && matches!(kind.as_bytes().first(), Some(b'c')) {
        "NowReq"
    } else {
        "RandomBytesReq"
    };
    NeedDecl {
        kind,
        shape: "service",
        dir: "service",
        required,
        fp: 0,
        payload_type,
        key_type: "()",
        reply_type: "",
        pattern: "",
        ceiling: None,
    }
}

pub const fn service_need_decl_of<T: Kind>(required: bool) -> NeedDecl {
    NeedDecl {
        kind: T::NAME,
        shape: "service",
        dir: "service",
        required,
        fp: 0,
        payload_type: T::PAYLOAD_TYPE,
        key_type: T::KEY_TYPE,
        reply_type: T::REPLY_TYPE,
        pattern: "",
        ceiling: None,
    }
}

// FamilyRangeQuery wire format

pub const FAMILY_BOUND_UNBOUNDED: u8 = 0;
pub const FAMILY_BOUND_INCLUDED: u8 = 1;
pub const FAMILY_BOUND_EXCLUDED: u8 = 2;

pub const FAMILY_RANGE_FROM_END: u32 = 1 << 0;
pub const FAMILY_RANGE_DESCENDING: u32 = 1 << 1;
pub const FAMILY_RANGE_KEYS_ONLY: u32 = 1 << 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FamilyRangeQuery {
    pub start_kind: u8,
    pub start_sk: Vec<u8>,
    pub end_kind: u8,
    pub end_sk: Vec<u8>,
    pub limit: u32,
    pub flags: u32,
}

impl Codec for FamilyRangeQuery {
    fn encode(&self, out: &mut Vec<u8>) {
        self.start_kind.encode(out);
        self.start_sk.encode(out);
        self.end_kind.encode(out);
        self.end_sk.encode(out);
        self.limit.encode(out);
        self.flags.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            start_kind: u8::decode(r)?,
            start_sk: Vec::<u8>::decode(r)?,
            end_kind: u8::decode(r)?,
            end_sk: Vec::<u8>::decode(r)?,
            limit: u32::decode(r)?,
            flags: u32::decode(r)?,
        })
    }
}

// Self-registering SpawnSpec wire format

/// Actor execution mode in a spawn spec when a plugin registers an actor at runtime.
pub const SPAWN_MODE_SINGLE: u8 = 0;
pub const SPAWN_MODE_MULTI_WATCH: u8 = 1;
pub const SPAWN_MODE_GROUP: u8 = 2;
pub const SPAWN_MODE_FAMILY: u8 = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireBatchItem {
    pub sender_module: Option<String>,
    pub sender_actor: u64,
    pub payload: Vec<u8>,
}

impl Codec for WireBatchItem {
    fn encode(&self, out: &mut Vec<u8>) {
        self.sender_module.encode(out);
        self.sender_actor.encode(out);
        self.payload.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            sender_module: Option::<String>::decode(r)?,
            sender_actor: u64::decode(r)?,
            payload: Vec::<u8>::decode(r)?,
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TriggerSpec {
    pub kind: String,
    pub shape: String,
    pub handle: u64,
    pub is_batch: bool,
    pub member_idx: u32,
    pub optional: bool,
    pub key_bytes: Vec<u8>,
    pub fp: u64,
}

impl Codec for TriggerSpec {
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
            handle: u64::decode(r)?,
            is_batch: bool::decode(r)?,
            member_idx: u32::decode(r)?,
            optional: bool::decode(r)?,
            key_bytes: Vec::<u8>::decode(r)?,
            fp: u64::decode(r)?,
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DepSpec {
    pub kind: String,
    pub optional: bool,
    pub handle: u64,
    pub dep_idx: u32,
    pub key_bytes: Vec<u8>,
    pub fp: u64,
}

impl Codec for DepSpec {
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
            handle: u64::decode(r)?,
            dep_idx: u32::decode(r)?,
            key_bytes: Vec::<u8>::decode(r)?,
            fp: u64::decode(r)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutSpec {
    pub kind: String,
    pub shape: String,
    pub handle: u64,
    /// True if this actor is the exclusive producer of this state slot (claims producer slot).
    pub produces: bool,
}

impl Codec for OutSpec {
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
            handle: u64::decode(r)?,
            produces: bool::decode(r)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpawnSpec {
    pub name: String,
    pub is_async: bool,
    pub mode: u8,
    pub triggers: Vec<TriggerSpec>,
    pub deps: Vec<DepSpec>,
    pub outs: Vec<OutSpec>,
    /// For `SPAWN_MODE_FAMILY`: the kind name whose keys are watched.
    pub family_kind: String,
    /// For `SPAWN_MODE_FAMILY` on a scoped family (`for_each_in`): host family handle (`0` = global `family_kind`).
    pub family_handle: u64,
}

impl Codec for SpawnSpec {
    fn encode(&self, out: &mut Vec<u8>) {
        self.name.encode(out);
        self.is_async.encode(out);
        self.mode.encode(out);
        self.triggers.encode(out);
        self.deps.encode(out);
        self.outs.encode(out);
        self.family_kind.encode(out);
        self.family_handle.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            name: String::decode(r)?,
            is_async: bool::decode(r)?,
            mode: u8::decode(r)?,
            triggers: Vec::<TriggerSpec>::decode(r)?,
            deps: Vec::<DepSpec>::decode(r)?,
            outs: Vec::<OutSpec>::decode(r)?,
            family_kind: String::decode(r)?,
            family_handle: u64::decode(r)?,
        })
    }
}
