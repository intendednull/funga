//! Shared data types, codecs, module declaration (`"stroma-decl"`), WASM binary validator, permission-prompt
//! builder, and linear-memory capper for this interface.
//!
//! - Default features (`[]`): no external dependencies (`wasm32` guest-clean).
//! - Feature `reader`: enables JSON declaration parsing (`ModuleDecl`, `read_v2_module`,
//!   `build_permission_prompt`) shared by native Wasmtime hosts and `wasm32` browser hosts.

mod codec;
mod errors;
mod key;
mod kind;
mod sort;

pub use codec::*;
pub use errors::*;
pub use key::*;
pub use kind::*;
pub use sort::*;

/// Custom section name for module declarations.
pub const DECL_SECTION_V2: &str = "stroma-decl";
/// Interface format version embedded in every `"stroma-decl"` header record and `.strec` trace.
pub const INTERFACE_V2_FORMAT: u32 = 2;
/// Library version string embedded in `.strec` replay headers.
pub const LIBRARY_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Default soft memory budget (`8 MiB`) when a module omits `memory_soft`.
pub const DEFAULT_MEMORY_SOFT: u64 = 8 << 20;
/// Default soft memory cap (`16 MiB`) enforced by host policy on untrusted modules.
pub const DEFAULT_UNTRUSTED_MEMORY_SOFT: u64 = 16 << 20;
/// Maximum byte length of `"stroma-decl"` custom section text accepted in untrusted mode (`64 KiB`).
pub const MAX_UNTRUSTED_DECL_BYTES: usize = 64 * 1024;
/// Maximum number of JSON-line records accepted in `"stroma-decl"` in untrusted mode.
pub const MAX_UNTRUSTED_DECL_RECORDS: usize = 512;

/// Longest name of a module in a declaration.
pub const MAX_DECL_NAME_LEN: usize = 128;
/// Longest name of a kind in a declaration, with its prefix and version.
pub const MAX_DECL_KIND_LEN: usize = 256;
/// Longest other text in a declaration: the description, a type, an actor.
pub const MAX_DECL_TEXT_LEN: usize = 1024;
/// Longest key in a declaration, in hexadecimal.
pub const MAX_DECL_KEY_LEN: usize = 8192;
/// What the declaration of a module may take for which the program itself vouches.
#[cfg(feature = "reader")]
const MAX_DECL_BYTES: usize = 4 << 20;
#[cfg(feature = "reader")]
const MAX_DECL_RECORDS: usize = 32_768;

/// Structural pre-compile limits enforced by [`validate_wasm_gate`] before handing bytes to Wasmtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WasmGateLimits {
    pub max_module_bytes: usize,
    pub max_functions: u32,
    pub max_locals_per_function: u32,
    pub max_function_body_bytes: usize,
    pub max_br_table_targets: u32,
    pub max_tables: u32,
    pub max_table_elements: u64,
    pub max_memories: u32,
    pub max_data_segments: u32,
    pub max_element_segments: u32,
    pub max_expanded_data_bytes: usize,
    pub max_custom_section_bytes: usize,
    pub max_decl_bytes: usize,
    pub max_decl_records: usize,
}

impl WasmGateLimits {
    /// Conservative structural gate preset for untrusted modules (`16 MiB` binary, `64 KiB` decl).
    pub const fn untrusted() -> Self {
        Self {
            max_module_bytes: 16 << 20,
            max_functions: 4_096,
            max_locals_per_function: 1_024,
            max_function_body_bytes: 256 * 1024,
            max_br_table_targets: 1_024,
            max_tables: 2,
            max_table_elements: 65_536,
            max_memories: 1,
            max_data_segments: 512,
            max_element_segments: 512,
            max_expanded_data_bytes: 8 << 20,
            // Rust `cdylib` modules emit a `name` custom section (~130–250 KiB even for small
            // modules with `strip = "debuginfo"`, since `strip = true` would drop `stroma-decl`).
            // `scan_core_wasm` copies only `stroma-decl` (separately capped at `max_decl_bytes` =
            // 64 KiB) and skips all other custom sections without retaining them; `Host::load`
            // drops the input bytes after Wasmtime compiles them (only `StagedModule` keeps raw
            // bytes while held, and Wasmtime may keep the `name` section in compiled metadata for
            // backtraces). This limit is per-module during validation (within `max_module_bytes` =
            // 16 MiB); custom sections are not charged to the module memory budget or capped in
            // total across multiple modules.
            max_custom_section_bytes: 2 << 20,
            max_decl_bytes: MAX_UNTRUSTED_DECL_BYTES,
            max_decl_records: MAX_UNTRUSTED_DECL_RECORDS,
        }
    }
}

impl Default for WasmGateLimits {
    fn default() -> Self {
        Self::untrusted()
    }
}

const MAX_WASM_NESTING: usize = 16;
/// Hard cap on the number of imports parsed in a single core WASM module.
pub const MAX_WASM_IMPORTS: usize = 4096;
/// Hard cap on the number of types/functions/exports parsed in a single core WASM module.
pub const MAX_WASM_ITEMS: usize = 65_536;
/// Hard cap on a single WASM import/export module or field name in bytes.
pub const MAX_WASM_NAME_LEN: usize = 1024;

/// Core WASM `ValType` byte for `i32`.
pub const WASM_VALTYPE_I32: u8 = 0x7f;
/// Core WASM `ValType` byte for `i64` (forbidden on exported functions).
pub const WASM_VALTYPE_I64: u8 = 0x7e;

// Compile-time `"stroma-decl"` emitters (zero deps)

/// Author-declared sliding-window rate-limit ceiling on a module need.
///
/// Hosts may tighten a ceiling (`<= ceiling` on every rolling window) and may never loosen it
/// (neither to `Unlimited` nor to a higher call count or burst rate).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DeclCeiling {
    pub max_calls: u32,
    pub period_ns: u64,
}

impl DeclCeiling {
    pub const fn new(max_calls: u32, period_ns: u64) -> Self {
        Self { max_calls, period_ns }
    }

    pub const fn per_sec(max_calls: u32) -> Self {
        Self {
            max_calls,
            period_ns: 1_000_000_000,
        }
    }

    pub const fn per_min(max_calls: u32) -> Self {
        Self {
            max_calls,
            period_ns: 60_000_000_000,
        }
    }

    pub const fn per_hour(max_calls: u32) -> Self {
        Self {
            max_calls,
            period_ns: 3_600_000_000_000,
        }
    }

    /// Returns `true` iff `proposed` is valid and allows no more calls than `self` over every
    /// rolling interval `[t, t + self.period_ns)`.
    pub const fn allows_proposed(self, proposed_max_calls: u32, proposed_period_ns: u64) -> bool {
        if self.period_ns == 0 || proposed_period_ns == 0 {
            return false;
        }
        if proposed_max_calls > self.max_calls {
            return false;
        }
        if proposed_max_calls == 0 {
            return true;
        }
        if proposed_period_ns >= self.period_ns {
            true
        } else {
            // Maximum number of `proposed_period_ns` windows overlapping an interval of `self.period_ns`:
            // `ceil(self.period_ns / proposed_period_ns) * proposed_max_calls <= self.max_calls`.
            let windows = self.period_ns.div_ceil(proposed_period_ns) as u128;
            let max_in_ceiling_window = windows.saturating_mul(proposed_max_calls as u128);
            max_in_ceiling_window <= (self.max_calls as u128)
        }
    }

    pub fn summary(self) -> String {
        if self.period_ns == 1_000_000_000 {
            format!("{}/s", self.max_calls)
        } else if self.period_ns == 60_000_000_000 {
            format!("{}/min", self.max_calls)
        } else if self.period_ns == 3_600_000_000_000 {
            format!("{}/hr", self.max_calls)
        } else {
            format!("{} per {}ns", self.max_calls, self.period_ns)
        }
    }
}

/// Compile-time export descriptor emitted into `"stroma-decl"`.
#[derive(Debug, Clone, Copy)]
pub struct ExportDecl {
    pub kind: &'static str,
    pub shape: &'static str,
    pub key_is_unit: bool,
    pub open: bool,
    pub named_by_module: bool,
    pub dynamic: bool,
    pub optional: bool,
    pub fp: u64,
    pub payload_type: &'static str,
    pub key_type: &'static str,
    pub reply_type: &'static str,
}

/// Compile-time need descriptor emitted into `"stroma-decl"`.
#[derive(Debug, Clone, Copy)]
pub struct NeedDecl {
    pub kind: &'static str,
    pub shape: &'static str,
    pub dir: &'static str,
    pub required: bool,
    pub fp: u64,
    pub payload_type: &'static str,
    pub key_type: &'static str,
    pub reply_type: &'static str,
    pub pattern: &'static str,
    pub ceiling: Option<DeclCeiling>,
}

impl NeedDecl {
    pub const fn with_ceiling(mut self, ceiling: DeclCeiling) -> Self {
        self.ceiling = Some(ceiling);
        self
    }

    pub const fn with_pattern(mut self, pattern: &'static str) -> Self {
        self.pattern = pattern;
        self
    }
}

const fn hex_nibble(n: u8) -> u8 {
    match n & 0xF {
        0 => b'0',
        1 => b'1',
        2 => b'2',
        3 => b'3',
        4 => b'4',
        5 => b'5',
        6 => b'6',
        7 => b'7',
        8 => b'8',
        9 => b'9',
        10 => b'a',
        11 => b'b',
        12 => b'c',
        13 => b'd',
        14 => b'e',
        _ => b'f',
    }
}

pub const fn fp_hex_bytes(fp: u64) -> [u8; 16] {
    [
        hex_nibble((fp >> 60) as u8),
        hex_nibble((fp >> 56) as u8),
        hex_nibble((fp >> 52) as u8),
        hex_nibble((fp >> 48) as u8),
        hex_nibble((fp >> 44) as u8),
        hex_nibble((fp >> 40) as u8),
        hex_nibble((fp >> 36) as u8),
        hex_nibble((fp >> 32) as u8),
        hex_nibble((fp >> 28) as u8),
        hex_nibble((fp >> 24) as u8),
        hex_nibble((fp >> 20) as u8),
        hex_nibble((fp >> 16) as u8),
        hex_nibble((fp >> 12) as u8),
        hex_nibble((fp >> 8) as u8),
        hex_nibble((fp >> 4) as u8),
        hex_nibble(fp as u8),
    ]
}

const fn u64_dec_len(mut v: u64) -> usize {
    if v == 0 {
        return 1;
    }
    let mut n = 0usize;
    while v > 0 {
        n += 1;
        v /= 10;
    }
    n
}

const fn u64_dec_bytes(mut v: u64) -> ([u8; 20], usize) {
    let mut buf = [b'0'; 20];
    if v == 0 {
        return (buf, 19);
    }
    let mut idx = 20usize;
    while v > 0 && idx > 0 {
        idx -= 1;
        let digit = (v % 10) as u8;
        if let Some((head, _)) = buf.split_at_mut_checked(idx + 1)
            && let Some(slot) = head.last_mut()
        {
            *slot = b'0' + digit;
        }
        v /= 10;
    }
    (buf, idx)
}

const fn json_escaped_len(s: &[u8]) -> usize {
    let mut rem = s;
    let mut len = 0usize;
    while let Some((&ch, rest)) = rem.split_first() {
        len += match ch {
            b'"' | b'\\' => 2,
            b'\t' => 2,
            0x00..=0x1f => 6,
            _ => 1,
        };
        rem = rest;
    }
    len
}

/// Return the slice after the first `'/'` in `b`, or `b` itself if there is no `'/'`.
pub const fn kind_tail_bytes(b: &[u8]) -> &[u8] {
    let mut rem = b;
    while let Some((&ch, rest)) = rem.split_first() {
        if ch == b'/' {
            return rest;
        }
        rem = rest;
    }
    b
}

/// Returns `true` if `pattern` is a valid multi-instance prefix pattern `<non-empty-prefix>*`:
/// must end with `'*'`, have at least 1 prefix byte before `'*'`, and contain no other `'*'` or `'/'`.
pub const fn is_valid_instance_pattern(pattern: &str) -> bool {
    let bytes = pattern.as_bytes();
    let Some((&last, prefix)) = bytes.split_last() else {
        return false;
    };
    if last != b'*' || prefix.is_empty() {
        return false;
    }
    let mut rem = prefix;
    while let Some((&ch, rest)) = rem.split_first() {
        if ch == b'*' || ch == b'/' || ch == b'\n' || ch == b'\r' {
            return false;
        }
        rem = rest;
    }
    true
}

/// Match `instance_name` against a `<prefix>*` pattern.
pub fn matches_instance_pattern(pattern: &str, instance_name: &str) -> bool {
    if !is_valid_instance_pattern(pattern) || instance_name.is_empty() || instance_name.contains('/') {
        return false;
    }
    let Some(prefix) = pattern.strip_suffix('*') else {
        return false;
    };
    instance_name.starts_with(prefix)
}

pub const fn header_json_len(
    prefix: &'static str,
    version: &'static str,
    description: &'static str,
    suffix: &'static str,
) -> usize {
    let desc_extra = if description.is_empty() {
        0
    } else {
        16 + json_escaped_len(description.as_bytes()) + 1 // ,"description":"..."
    };
    prefix.len() + 12 + json_escaped_len(version.as_bytes()) + 1 + desc_extra + suffix.len()
}

pub const fn header_json<const N: usize>(
    prefix: &'static str,
    version: &'static str,
    description: &'static str,
    suffix: &'static str,
) -> [u8; N] {
    let mut out = [b' '; N];
    let mut dst: &mut [u8] = &mut out;
    macro_rules! put_raw {
        ($bytes:expr) => {{
            let mut b: &[u8] = $bytes;
            while let Some((&ch, rest)) = b.split_first() {
                let cur = dst;
                if let Some((slot, tail)) = cur.split_first_mut() {
                    *slot = ch;
                    dst = tail;
                } else {
                    dst = &mut [];
                }
                b = rest;
            }
        }};
    }
    macro_rules! put_escaped {
        ($bytes:expr) => {{
            let mut b: &[u8] = $bytes;
            while let Some((&ch, rest)) = b.split_first() {
                match ch {
                    b'"' => put_raw!(b"\\\""),
                    b'\\' => put_raw!(b"\\\\"),
                    b'\t' => put_raw!(b"\\t"),
                    0x00..=0x1f => {
                        let esc = [b'\\', b'u', b'0', b'0', hex_nibble(ch >> 4), hex_nibble(ch)];
                        put_raw!(&esc);
                    }
                    _ => put_raw!(core::slice::from_ref(&ch)),
                }
                b = rest;
            }
        }};
    }
    put_raw!(prefix.as_bytes());
    put_raw!(b",\"version\":\"");
    put_escaped!(version.as_bytes());
    put_raw!(b"\"");
    if !description.is_empty() {
        put_raw!(b",\"description\":\"");
        put_escaped!(description.as_bytes());
        put_raw!(b"\"");
    }
    put_raw!(suffix.as_bytes());
    out
}

const fn key_str(d: &ExportDecl) -> &'static str {
    if d.named_by_module {
        "$name"
    } else if d.key_is_unit {
        ""
    } else {
        "*"
    }
}

const fn opt_str_field_len(field_name: &'static str, val: &'static str) -> usize {
    if val.is_empty() {
        0
    } else {
        // ,"<field_name>":"<escaped_val>"
        2 + field_name.len() + 3 + json_escaped_len(val.as_bytes()) + 1
    }
}

const fn ceiling_field_len(c: Option<DeclCeiling>) -> usize {
    match c {
        None => 0,
        Some(dc) => {
            // ,"ceiling_calls":<u32>,"ceiling_period_ns":<u64>
            17 + u64_dec_len(dc.max_calls as u64) + 21 + u64_dec_len(dc.period_ns)
        }
    }
}

pub const fn export_json_len(d: &ExportDecl) -> usize {
    let k = key_str(d);
    let open = if d.open { "true" } else { "false" };
    let dyn_extra = if d.dynamic { 15 } else { 0 };
    let opt_extra = if d.optional { 16 } else { 0 };
    let fp_extra = if d.fp != 0 { 24 } else { 0 };
    let pt_extra = opt_str_field_len("payload_type", d.payload_type);
    let kt_extra = opt_str_field_len("key_type", d.key_type);
    let rt_extra = opt_str_field_len("reply_type", d.reply_type);
    11 + json_escaped_len(d.kind.as_bytes())
        + 11
        + d.shape.len()
        + 9
        + k.len()
        + 9
        + open.len()
        + dyn_extra
        + opt_extra
        + fp_extra
        + pt_extra
        + kt_extra
        + rt_extra
        + 2
}

pub const fn exports_json_len(mut ds: &[ExportDecl]) -> usize {
    let mut total = 0;
    while let Some((d, rest)) = ds.split_first() {
        total += export_json_len(d);
        ds = rest;
    }
    total
}

pub const fn export_json<const N: usize>(d: &ExportDecl) -> [u8; N] {
    exports_json::<N>(core::slice::from_ref(d))
}

pub const fn exports_json<const N: usize>(mut ds: &[ExportDecl]) -> [u8; N] {
    let mut out = [b' '; N];
    let mut dst: &mut [u8] = &mut out;
    macro_rules! put_raw {
        ($bytes:expr) => {{
            let mut b: &[u8] = $bytes;
            while let Some((&ch, rest)) = b.split_first() {
                let cur = dst;
                if let Some((slot, tail)) = cur.split_first_mut() {
                    *slot = ch;
                    dst = tail;
                } else {
                    dst = &mut [];
                }
                b = rest;
            }
        }};
    }
    macro_rules! put_escaped {
        ($bytes:expr) => {{
            let mut b: &[u8] = $bytes;
            while let Some((&ch, rest)) = b.split_first() {
                match ch {
                    b'"' => put_raw!(b"\\\""),
                    b'\\' => put_raw!(b"\\\\"),
                    b'\t' => put_raw!(b"\\t"),
                    0x00..=0x1f => {
                        let esc = [b'\\', b'u', b'0', b'0', hex_nibble(ch >> 4), hex_nibble(ch)];
                        put_raw!(&esc);
                    }
                    _ => put_raw!(core::slice::from_ref(&ch)),
                }
                b = rest;
            }
        }};
    }
    macro_rules! put_opt_field {
        ($fname:expr, $val:expr) => {{
            if !$val.is_empty() {
                put_raw!(b",\"");
                put_raw!($fname.as_bytes());
                put_raw!(b"\":\"");
                put_escaped!($val.as_bytes());
                put_raw!(b"\"");
            }
        }};
    }
    while let Some((d, rest)) = ds.split_first() {
        put_raw!(b"{\"export\":\"");
        put_escaped!(d.kind.as_bytes());
        put_raw!(b"\",\"shape\":\"");
        put_raw!(d.shape.as_bytes());
        put_raw!(b"\",\"key\":\"");
        put_raw!(key_str(d).as_bytes());
        put_raw!(b"\",\"open\":");
        put_raw!(if d.open { b"true" } else { b"false" });
        if d.dynamic {
            put_raw!(b",\"dynamic\":true");
        }
        if d.optional {
            put_raw!(b",\"optional\":true");
        }
        if d.fp != 0 {
            let hex = fp_hex_bytes(d.fp);
            put_raw!(b",\"fp\":\"");
            put_raw!(&hex);
            put_raw!(b"\"");
        }
        put_opt_field!("payload_type", d.payload_type);
        put_opt_field!("key_type", d.key_type);
        put_opt_field!("reply_type", d.reply_type);
        put_raw!(b"}\n");
        ds = rest;
    }
    out
}

pub const fn need_json_len(n: &NeedDecl) -> usize {
    let req = if n.required { "true" } else { "false" };
    let fp_extra = if n.fp != 0 { 24 } else { 0 };
    let pt_extra = opt_str_field_len("payload_type", n.payload_type);
    let kt_extra = opt_str_field_len("key_type", n.key_type);
    let rt_extra = opt_str_field_len("reply_type", n.reply_type);
    let pat_extra = opt_str_field_len("pattern", n.pattern);
    let ceil_extra = ceiling_field_len(n.ceiling);
    9 + json_escaped_len(n.kind.as_bytes())
        + 11
        + n.shape.len()
        + 9
        + n.dir.len()
        + 13
        + req.len()
        + fp_extra
        + pt_extra
        + kt_extra
        + rt_extra
        + pat_extra
        + ceil_extra
        + 2
}

pub const fn needs_json_len(mut ns: &[NeedDecl]) -> usize {
    let mut total = 0;
    while let Some((n, rest)) = ns.split_first() {
        total += need_json_len(n);
        ns = rest;
    }
    total
}

pub const fn need_from_json_len(instance: &'static str, n: &NeedDecl) -> usize {
    let req = if n.required { "true" } else { "false" };
    let tail = kind_tail_bytes(n.kind.as_bytes());
    let fp_extra = if n.fp != 0 { 24 } else { 0 };
    let pt_extra = opt_str_field_len("payload_type", n.payload_type);
    let kt_extra = opt_str_field_len("key_type", n.key_type);
    let rt_extra = opt_str_field_len("reply_type", n.reply_type);
    let pat_str = if is_valid_instance_pattern(instance) {
        instance
    } else {
        n.pattern
    };
    let pat_extra = opt_str_field_len("pattern", pat_str);
    let ceil_extra = ceiling_field_len(n.ceiling);
    9 + json_escaped_len(instance.as_bytes())
        + 1
        + json_escaped_len(tail)
        + 11
        + n.shape.len()
        + 9
        + n.dir.len()
        + 13
        + req.len()
        + fp_extra
        + pt_extra
        + kt_extra
        + rt_extra
        + pat_extra
        + ceil_extra
        + 2
}

pub const fn need_json<const N: usize>(n: &NeedDecl) -> [u8; N] {
    needs_json::<N>(core::slice::from_ref(n))
}

pub const fn needs_json<const N: usize>(mut ns: &[NeedDecl]) -> [u8; N] {
    let mut out = [b' '; N];
    let mut dst: &mut [u8] = &mut out;
    macro_rules! put_raw {
        ($bytes:expr) => {{
            let mut b: &[u8] = $bytes;
            while let Some((&ch, rest)) = b.split_first() {
                let cur = dst;
                if let Some((slot, tail)) = cur.split_first_mut() {
                    *slot = ch;
                    dst = tail;
                } else {
                    dst = &mut [];
                }
                b = rest;
            }
        }};
    }
    macro_rules! put_escaped {
        ($bytes:expr) => {{
            let mut b: &[u8] = $bytes;
            while let Some((&ch, rest)) = b.split_first() {
                match ch {
                    b'"' => put_raw!(b"\\\""),
                    b'\\' => put_raw!(b"\\\\"),
                    b'\t' => put_raw!(b"\\t"),
                    0x00..=0x1f => {
                        let esc = [b'\\', b'u', b'0', b'0', hex_nibble(ch >> 4), hex_nibble(ch)];
                        put_raw!(&esc);
                    }
                    _ => put_raw!(core::slice::from_ref(&ch)),
                }
                b = rest;
            }
        }};
    }
    macro_rules! put_opt_field {
        ($fname:expr, $val:expr) => {{
            if !$val.is_empty() {
                put_raw!(b",\"");
                put_raw!($fname.as_bytes());
                put_raw!(b"\":\"");
                put_escaped!($val.as_bytes());
                put_raw!(b"\"");
            }
        }};
    }
    macro_rules! put_u64_dec {
        ($val:expr) => {{
            let (digits, start) = u64_dec_bytes($val);
            if let Some((_, tail)) = digits.split_at_checked(start) {
                put_raw!(tail);
            }
        }};
    }
    while let Some((n, rest)) = ns.split_first() {
        put_raw!(b"{\"need\":\"");
        put_escaped!(n.kind.as_bytes());
        put_raw!(b"\",\"shape\":\"");
        put_raw!(n.shape.as_bytes());
        put_raw!(b"\",\"dir\":\"");
        put_raw!(n.dir.as_bytes());
        put_raw!(b"\",\"required\":");
        put_raw!(if n.required { b"true" } else { b"false" });
        if n.fp != 0 {
            let hex = fp_hex_bytes(n.fp);
            put_raw!(b",\"fp\":\"");
            put_raw!(&hex);
            put_raw!(b"\"");
        }
        put_opt_field!("payload_type", n.payload_type);
        put_opt_field!("key_type", n.key_type);
        put_opt_field!("reply_type", n.reply_type);
        put_opt_field!("pattern", n.pattern);
        if let Some(dc) = n.ceiling {
            put_raw!(b",\"ceiling_calls\":");
            put_u64_dec!(dc.max_calls as u64);
            put_raw!(b",\"ceiling_period_ns\":");
            put_u64_dec!(dc.period_ns);
        }
        put_raw!(b"}\n");
        ns = rest;
    }
    out
}

pub const fn need_from_json<const N: usize>(instance: &'static str, n: &NeedDecl) -> [u8; N] {
    let mut out = [b' '; N];
    let mut dst: &mut [u8] = &mut out;
    macro_rules! put_raw {
        ($bytes:expr) => {{
            let mut b: &[u8] = $bytes;
            while let Some((&ch, rest)) = b.split_first() {
                let cur = dst;
                if let Some((slot, tail)) = cur.split_first_mut() {
                    *slot = ch;
                    dst = tail;
                } else {
                    dst = &mut [];
                }
                b = rest;
            }
        }};
    }
    macro_rules! put_escaped {
        ($bytes:expr) => {{
            let mut b: &[u8] = $bytes;
            while let Some((&ch, rest)) = b.split_first() {
                match ch {
                    b'"' => put_raw!(b"\\\""),
                    b'\\' => put_raw!(b"\\\\"),
                    b'\t' => put_raw!(b"\\t"),
                    0x00..=0x1f => {
                        let esc = [b'\\', b'u', b'0', b'0', hex_nibble(ch >> 4), hex_nibble(ch)];
                        put_raw!(&esc);
                    }
                    _ => put_raw!(core::slice::from_ref(&ch)),
                }
                b = rest;
            }
        }};
    }
    macro_rules! put_opt_field {
        ($fname:expr, $val:expr) => {{
            if !$val.is_empty() {
                put_raw!(b",\"");
                put_raw!($fname.as_bytes());
                put_raw!(b"\":\"");
                put_escaped!($val.as_bytes());
                put_raw!(b"\"");
            }
        }};
    }
    macro_rules! put_u64_dec {
        ($val:expr) => {{
            let (digits, start) = u64_dec_bytes($val);
            if let Some((_, tail)) = digits.split_at_checked(start) {
                put_raw!(tail);
            }
        }};
    }
    put_raw!(b"{\"need\":\"");
    put_escaped!(instance.as_bytes());
    put_raw!(b"/");
    put_escaped!(kind_tail_bytes(n.kind.as_bytes()));
    put_raw!(b"\",\"shape\":\"");
    put_raw!(n.shape.as_bytes());
    put_raw!(b"\",\"dir\":\"");
    put_raw!(n.dir.as_bytes());
    put_raw!(b"\",\"required\":");
    put_raw!(if n.required { b"true" } else { b"false" });
    if n.fp != 0 {
        let hex = fp_hex_bytes(n.fp);
        put_raw!(b",\"fp\":\"");
        put_raw!(&hex);
        put_raw!(b"\"");
    }
    put_opt_field!("payload_type", n.payload_type);
    put_opt_field!("key_type", n.key_type);
    put_opt_field!("reply_type", n.reply_type);
    let pat_str = if is_valid_instance_pattern(instance) {
        instance
    } else {
        n.pattern
    };
    put_opt_field!("pattern", pat_str);
    if let Some(dc) = n.ceiling {
        put_raw!(b",\"ceiling_calls\":");
        put_u64_dec!(dc.max_calls as u64);
        put_raw!(b",\"ceiling_period_ns\":");
        put_u64_dec!(dc.period_ns);
    }
    put_raw!(b"}\n");
    out
}

// WASM binary inspector, validator, SHA-256, and memory cap

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypeEntry {
    Func { params: Vec<u8>, results: Vec<u8> },
    NonFunc,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WasmExportEntry {
    pub name: String,
    pub kind: u8,
    pub index: u32,
}

/// Structural inspection of a core WASM binary before compilation.
///
/// Only `"stroma-decl"` custom sections are retained in `custom_sections` to prevent 2× RAM
/// amplification on untrusted binaries; `total_custom_section_bytes` tracks the cumulative
/// payload byte count across all custom sections.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WasmBinaryScan {
    pub custom_sections: Vec<(String, Vec<u8>)>,
    pub total_custom_section_bytes: usize,
    pub decl_section_count: usize,
    pub types: Vec<TypeEntry>,
    pub imports: Vec<String>,
    pub imported_funcs: u32,
    pub defined_func_types: Vec<u32>,
    pub memory_max_pages: Vec<Option<u64>>,
    pub exports: Vec<WasmExportEntry>,
}

/// Validated binary metadata (zero imports, zero `i64` exports, verified `stroma2_*` exports).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedV2Binary {
    pub declaration: String,
    pub uses_plain_clock: bool,
    pub memory_max_pages: Vec<Option<u64>>,
    pub exports: Vec<WasmExportEntry>,
}

fn core_section_rank(id: u8) -> Option<u8> {
    match id {
        1 => Some(1),   // Type
        2 => Some(2),   // Import
        3 => Some(3),   // Function
        4 => Some(4),   // Table
        5 => Some(5),   // Memory
        13 => Some(6),  // Tag
        6 => Some(7),   // Global
        7 => Some(8),   // Export
        8 => Some(9),   // Start
        9 => Some(10),  // Element
        12 => Some(11), // DataCount
        10 => Some(12), // Code
        11 => Some(13), // Data
        _ => None,
    }
}

/// Inspect a core WASM module (`\0asm\x01\x00\x00\x00`), strictly parsing Custom, Type, Import,
/// Function, Memory, and Export sections without instantiating or running any code.
pub fn scan_core_wasm(b: &[u8]) -> Result<WasmBinaryScan, String> {
    if b.len() < 8 || b.get(0..4) != Some(b"\0asm".as_slice()) {
        return Err("not a wasm binary".into());
    }
    if b.get(4..8) != Some([1u8, 0, 0, 0].as_slice()) {
        return Err("not a core wasm module (expected version 1)".into());
    }
    let mut scan = WasmBinaryScan::default();
    let mut at = 8usize;
    let mut last_rank = 0u8;
    let mut saw_import = false;
    let mut data_count: Option<u32> = None;
    let mut saw_data = false;

    while at < b.len() {
        let &id = b.get(at).ok_or_else(|| "truncated section id".to_string())?;
        at = at.checked_add(1).ok_or_else(|| "section offset overflow".to_string())?;
        let len = read_u32_leb(b, &mut at)? as usize;
        let end = at.checked_add(len).ok_or_else(|| "section end overflow".to_string())?;
        let body = b.get(at..end).ok_or_else(|| "truncated section".to_string())?;

        if id == 0 {
            let mut pos = 0usize;
            let nl = read_u32_leb(body, &mut pos)? as usize;
            let name_end = pos
                .checked_add(nl)
                .ok_or_else(|| "custom section name end overflow".to_string())?;
            let name_bytes = body
                .get(pos..name_end)
                .ok_or_else(|| "truncated custom section name".to_string())?;
            let name =
                std::str::from_utf8(name_bytes).map_err(|e| format!("invalid custom section name utf-8: {e}"))?;
            let payload = body
                .get(name_end..)
                .ok_or_else(|| "truncated custom section payload".to_string())?;
            scan.total_custom_section_bytes = scan
                .total_custom_section_bytes
                .saturating_add(name.len())
                .saturating_add(payload.len());
            if name == DECL_SECTION_V2 {
                scan.decl_section_count = scan.decl_section_count.saturating_add(1);
                scan.custom_sections.push((name.to_string(), payload.to_vec()));
            }
        } else {
            let rank = core_section_rank(id).ok_or_else(|| format!("unknown wasm section id {id}"))?;
            if rank <= last_rank {
                if id == 2 && saw_import {
                    return Err("duplicate wasm import section".into());
                }
                return Err(format!("out-of-order or duplicate wasm section id {id}"));
            }
            last_rank = rank;
            match id {
                1 => parse_type_section(body, &mut scan.types)?,
                2 => {
                    saw_import = true;
                    parse_import_section(
                        body,
                        &mut scan.imports,
                        &mut scan.imported_funcs,
                        &mut scan.memory_max_pages,
                    )?;
                }
                3 => parse_function_section(body, &mut scan.defined_func_types)?,
                5 => parse_memory_section(body, &mut scan.memory_max_pages)?,
                7 => parse_export_section(body, &mut scan.exports)?,
                8 | 12 => {
                    let mut pos = 0usize;
                    let idx = read_u32_leb(body, &mut pos)?;
                    if pos != body.len() {
                        return Err(format!("trailing bytes in wasm section id {id}"));
                    }
                    if id == 12 {
                        data_count = Some(idx);
                    }
                }
                10 => {
                    let mut pos = 0usize;
                    let count = read_u32_leb(body, &mut pos)? as usize;
                    for _ in 0..count {
                        let sz = read_u32_leb(body, &mut pos)? as usize;
                        pos = pos.checked_add(sz).ok_or_else(|| "code entry overflow".to_string())?;
                        if pos > body.len() {
                            return Err("truncated wasm code entry".into());
                        }
                    }
                    if pos != body.len() {
                        return Err("trailing bytes in wasm code section".into());
                    }
                }
                11 => {
                    saw_data = true;
                    let mut pos = 0usize;
                    let count = read_u32_leb(body, &mut pos)?;
                    if let Some(dc) = data_count
                        && count != dc
                    {
                        return Err("data section count does not match data count section".into());
                    }
                }
                _ => {
                    let mut pos = 0usize;
                    let _count = read_u32_leb(body, &mut pos)?;
                }
            }
        }
        at = end;
    }
    if data_count.unwrap_or(0) > 0 && !saw_data {
        return Err("data count is non-zero but data section is absent".into());
    }
    Ok(scan)
}

/// Validate that `wasm_bytes` is a valid module binary for this interface:
/// 1. Refuses any binary with WASM imports, naming `<module>.<field>`.
/// 2. Refuses any binary where an exported function takes or returns `i64` (`0x7e`), and verifies
///    all required `stroma2_*` exports have exact `i32` signatures.
/// 3. Extracts the `"stroma-decl"` custom section and checks whether `stroma2_uses_plain_clock` is exported.
pub fn validate_v2_wasm(wasm_bytes: &[u8]) -> Result<ValidatedV2Binary, String> {
    let scan = scan_core_wasm(wasm_bytes)?;

    // 1. No WASM imports allowed.
    if !scan.imports.is_empty() {
        return Err(format!(
            "modules on this interface must have zero WASM imports (found {} import(s): {})",
            scan.imports.len(),
            scan.imports.join(", ")
        ));
    }

    // 2. Resolve every exported function's signature; forbid `i64` on the export surface and
    //    verify required `stroma2_*` exports.
    let mut saw_memory = false;
    let mut saw_alloc = false;
    let mut saw_in_ptr = false;
    let mut saw_enter = false;
    let mut saw_out_ptr = false;
    let mut saw_panic_ptr = false;
    let mut saw_panic_len = false;
    let mut uses_plain_clock = false;

    for exp in &scan.exports {
        if exp.kind == 0x02 && exp.name == "memory" {
            saw_memory = true;
            continue;
        }
        if exp.kind != 0x00 {
            continue;
        }
        let def_idx = exp
            .index
            .checked_sub(scan.imported_funcs)
            .ok_or_else(|| format!("exported function `{}` index underflows imported count", exp.name))?
            as usize;
        let &type_idx = scan.defined_func_types.get(def_idx).ok_or_else(|| {
            format!(
                "exported function `{}` references out-of-bounds function index {}",
                exp.name, exp.index
            )
        })?;
        let type_entry = scan.types.get(type_idx as usize).ok_or_else(|| {
            format!(
                "exported function `{}` references out-of-bounds type index {type_idx}",
                exp.name
            )
        })?;
        let TypeEntry::Func { params, results } = type_entry else {
            return Err(format!(
                "exported function `{}` references non-function type index {type_idx}",
                exp.name
            ));
        };
        if params.contains(&WASM_VALTYPE_I64) || results.contains(&WASM_VALTYPE_I64) {
            return Err(format!(
                "exported function `{}` takes or returns 64-bit integer `i64` (params={params:02x?}, results={results:02x?}); `i64` is forbidden on all host-callable exports",
                exp.name
            ));
        }
        match exp.name.as_str() {
            "stroma2_alloc" => {
                check_sig(&exp.name, params, results, &[WASM_VALTYPE_I32], &[WASM_VALTYPE_I32])?;
                saw_alloc = true;
            }
            "stroma2_in_ptr" => {
                check_sig(&exp.name, params, results, &[], &[WASM_VALTYPE_I32])?;
                saw_in_ptr = true;
            }
            "stroma2_enter" => {
                check_sig(
                    &exp.name,
                    params,
                    results,
                    &[WASM_VALTYPE_I32, WASM_VALTYPE_I32],
                    &[WASM_VALTYPE_I32],
                )?;
                saw_enter = true;
            }
            "stroma2_out_ptr" => {
                check_sig(&exp.name, params, results, &[], &[WASM_VALTYPE_I32])?;
                saw_out_ptr = true;
            }
            "stroma2_panic_ptr" => {
                check_sig(&exp.name, params, results, &[], &[WASM_VALTYPE_I32])?;
                saw_panic_ptr = true;
            }
            "stroma2_panic_len" => {
                check_sig(&exp.name, params, results, &[], &[WASM_VALTYPE_I32])?;
                saw_panic_len = true;
            }
            "stroma2_uses_plain_clock" => {
                check_sig(&exp.name, params, results, &[], &[WASM_VALTYPE_I32])?;
                uses_plain_clock = true;
            }
            _ => {}
        }
    }

    for (present, name) in [
        (saw_memory, "memory"),
        (saw_alloc, "stroma2_alloc"),
        (saw_in_ptr, "stroma2_in_ptr"),
        (saw_enter, "stroma2_enter"),
        (saw_out_ptr, "stroma2_out_ptr"),
        (saw_panic_ptr, "stroma2_panic_ptr"),
        (saw_panic_len, "stroma2_panic_len"),
    ] {
        if !present {
            return Err(format!("missing required export `{name}` in module binary"));
        }
    }

    // 3. Extract `"stroma-decl"` custom section(s).
    let mut declaration = String::new();
    let mut found_decl = false;
    for (name, data) in &scan.custom_sections {
        if name == DECL_SECTION_V2 {
            found_decl = true;
            let text = std::str::from_utf8(data)
                .map_err(|e| format!("invalid UTF-8 in `{DECL_SECTION_V2}` custom section: {e}"))?;
            declaration.push_str(text);
            declaration.push('\n');
        }
    }
    if !found_decl {
        return Err(format!(
            "missing `{DECL_SECTION_V2}` custom section (expected module declaration)"
        ));
    }

    Ok(ValidatedV2Binary {
        declaration,
        uses_plain_clock,
        memory_max_pages: scan.memory_max_pages,
        exports: scan.exports,
    })
}

fn check_sig(name: &str, params: &[u8], results: &[u8], exp_params: &[u8], exp_results: &[u8]) -> Result<(), String> {
    if params != exp_params || results != exp_results {
        return Err(format!(
            "export `{name}` has invalid signature (params={params:02x?}, results={results:02x?}; expected params={exp_params:02x?}, results={exp_results:02x?})"
        ));
    }
    Ok(())
}

/// Extract raw WASM import list (`"<module>.<name>"`) from a core WASM module binary.
pub fn extract_imports(bytes: &[u8]) -> Result<Vec<String>, String> {
    Ok(scan_core_wasm(bytes)?.imports)
}

/// Extract `"stroma-decl"` custom section text from a core WASM module or component.
pub fn extract(bytes: &[u8]) -> Result<String, String> {
    let mut out = String::new();
    let mut found = false;
    walk_any(bytes, 0, &mut |name, data| {
        if name == DECL_SECTION_V2 {
            found = true;
            out.push_str(&String::from_utf8_lossy(data));
            out.push('\n');
        }
    })?;
    if !found {
        return Err(format!("no {DECL_SECTION_V2} custom section"));
    }
    Ok(out)
}

fn walk_any(b: &[u8], depth: usize, on_custom: &mut dyn FnMut(&str, &[u8])) -> Result<(), String> {
    if depth >= MAX_WASM_NESTING {
        return Err("wasm component nesting too deep".into());
    }
    if b.len() < 8 || b.get(0..4) != Some(b"\0asm".as_slice()) {
        return Err("not a wasm binary".into());
    }
    if b.get(4..8) == Some([1u8, 0, 0, 0].as_slice()) {
        let scan = scan_core_wasm(b)?;
        for (name, payload) in &scan.custom_sections {
            on_custom(name, payload);
        }
        return Ok(());
    }
    let is_component = b.get(4..8) == Some([0x0d, 0, 1, 0].as_slice());
    if !is_component {
        return Err("unsupported wasm binary version/layer".into());
    }
    let mut at = 8usize;
    while at < b.len() {
        let &id = b.get(at).ok_or_else(|| "truncated section id".to_string())?;
        at = at.checked_add(1).ok_or_else(|| "section offset overflow".to_string())?;
        let len = read_u32_leb(b, &mut at)? as usize;
        let end = at.checked_add(len).ok_or_else(|| "section end overflow".to_string())?;
        let body = b.get(at..end).ok_or_else(|| "truncated section".to_string())?;
        if id == 0 {
            let mut pos = 0usize;
            let nl = read_u32_leb(body, &mut pos)? as usize;
            let name_end = pos
                .checked_add(nl)
                .ok_or_else(|| "custom section name end overflow".to_string())?;
            let name_bytes = body
                .get(pos..name_end)
                .ok_or_else(|| "truncated custom section name".to_string())?;
            let name =
                std::str::from_utf8(name_bytes).map_err(|e| format!("invalid custom section name utf-8: {e}"))?;
            let payload = body
                .get(name_end..)
                .ok_or_else(|| "truncated custom section payload".to_string())?;
            on_custom(name, payload);
        } else if id == 1 {
            walk_any(body, depth.saturating_add(1), on_custom)?;
        }
        at = end;
    }
    Ok(())
}

fn parse_type_section(body: &[u8], out: &mut Vec<TypeEntry>) -> Result<(), String> {
    let mut pos = 0usize;
    let count = read_u32_leb(body, &mut pos)? as usize;
    if count > MAX_WASM_ITEMS {
        return Err(format!("wasm type count {count} exceeds cap {MAX_WASM_ITEMS}"));
    }
    out.reserve(count.min(256));
    for _ in 0..count {
        let tag = read_byte(body, &mut pos)?;
        if tag == 0x4e {
            // WASM GC recursive group: `0x4e` + vec(subtype)
            let sub_count = read_u32_leb(body, &mut pos)? as usize;
            if out.len().saturating_add(sub_count) > MAX_WASM_ITEMS {
                return Err("wasm recursive type count exceeds cap".into());
            }
            for _ in 0..sub_count {
                let st = read_byte(body, &mut pos)?;
                out.push(parse_subtype_after_tag(body, &mut pos, st)?);
            }
        } else {
            out.push(parse_subtype_after_tag(body, &mut pos, tag)?);
        }
    }
    if pos != body.len() {
        return Err("trailing bytes in wasm type section".into());
    }
    Ok(())
}

fn parse_subtype_after_tag(b: &[u8], pos: &mut usize, tag: u8) -> Result<TypeEntry, String> {
    let comp_tag = if tag == 0x50 || tag == 0x4f {
        // `sub` / `sub final`: vec(typeidx) + comptype
        let sup_count = read_u32_leb(b, pos)? as usize;
        if sup_count > 64 {
            return Err("wasm supertype list too large".into());
        }
        for _ in 0..sup_count {
            let _ = read_u32_leb(b, pos)?;
        }
        read_byte(b, pos)?
    } else {
        tag
    };
    parse_comptype(b, pos, comp_tag)
}

fn parse_comptype(b: &[u8], pos: &mut usize, tag: u8) -> Result<TypeEntry, String> {
    match tag {
        0x60 => {
            let params = read_result_type(b, pos)?;
            let results = read_result_type(b, pos)?;
            Ok(TypeEntry::Func { params, results })
        }
        0x5f => {
            // GC struct: vec(fieldtype)
            let n = read_u32_leb(b, pos)? as usize;
            if n > MAX_WASM_ITEMS {
                return Err("wasm struct field count exceeds cap".into());
            }
            for _ in 0..n {
                skip_fieldtype(b, pos)?;
            }
            Ok(TypeEntry::NonFunc)
        }
        0x5e => {
            // GC array: fieldtype
            skip_fieldtype(b, pos)?;
            Ok(TypeEntry::NonFunc)
        }
        other => Err(format!("unknown wasm composite type byte 0x{other:02x}")),
    }
}

fn skip_fieldtype(b: &[u8], pos: &mut usize) -> Result<(), String> {
    let st = read_byte(b, pos)?;
    match st {
        0x77 | 0x78 => {} // packed i16 (0x77) / i8 (0x78)
        0x7b..=0x7f => {}
        other => skip_reftype_first(b, pos, other)?,
    }
    let mutability = read_byte(b, pos)?;
    if mutability > 1 {
        return Err(format!("invalid field mutability byte 0x{mutability:02x}"));
    }
    Ok(())
}

fn read_result_type(b: &[u8], pos: &mut usize) -> Result<Vec<u8>, String> {
    let n = read_u32_leb(b, pos)? as usize;
    if n > 1024 {
        return Err(format!("wasm function signature arity {n} exceeds cap 1024"));
    }
    let mut out = Vec::with_capacity(n.min(16));
    for _ in 0..n {
        let vt = read_valtype_head(b, pos)?;
        out.push(vt);
    }
    Ok(out)
}

fn parse_function_section(body: &[u8], out: &mut Vec<u32>) -> Result<(), String> {
    let mut pos = 0usize;
    let count = read_u32_leb(body, &mut pos)? as usize;
    if count > MAX_WASM_ITEMS {
        return Err(format!("wasm function count {count} exceeds cap {MAX_WASM_ITEMS}"));
    }
    out.reserve(count.min(256));
    for _ in 0..count {
        out.push(read_u32_leb(body, &mut pos)?);
    }
    if pos != body.len() {
        return Err("trailing bytes in wasm function section".into());
    }
    Ok(())
}

fn parse_memory_section(body: &[u8], out: &mut Vec<Option<u64>>) -> Result<(), String> {
    let mut pos = 0usize;
    let count = read_u32_leb(body, &mut pos)? as usize;
    if count > 64 {
        return Err(format!("wasm memory count {count} exceeds cap 64"));
    }
    for _ in 0..count {
        out.push(read_mem_max_pages(body, &mut pos)?);
    }
    if pos != body.len() {
        return Err("trailing bytes in wasm memory section".into());
    }
    Ok(())
}

fn parse_export_section(body: &[u8], out: &mut Vec<WasmExportEntry>) -> Result<(), String> {
    let mut pos = 0usize;
    let count = read_u32_leb(body, &mut pos)? as usize;
    if count > MAX_WASM_ITEMS {
        return Err(format!("wasm export count {count} exceeds cap {MAX_WASM_ITEMS}"));
    }
    out.reserve(count.min(128));
    for _ in 0..count {
        let name = read_wasm_name(body, &mut pos)?;
        let kind = read_byte(body, &mut pos)?;
        if kind > 0x04 {
            return Err(format!("unknown wasm export descriptor 0x{kind:02x}"));
        }
        let index = read_u32_leb(body, &mut pos)?;
        out.push(WasmExportEntry {
            name: name.to_string(),
            kind,
            index,
        });
    }
    if pos != body.len() {
        return Err("trailing bytes in wasm export section".into());
    }
    Ok(())
}

fn parse_import_section(
    body: &[u8],
    out: &mut Vec<String>,
    imported_funcs: &mut u32,
    mem_max_pages: &mut Vec<Option<u64>>,
) -> Result<(), String> {
    let mut pos = 0usize;
    let count = read_u32_leb(body, &mut pos)? as usize;
    if count > MAX_WASM_IMPORTS {
        return Err(format!("wasm import count {count} exceeds cap {MAX_WASM_IMPORTS}"));
    }
    out.reserve(count.min(256));
    for _ in 0..count {
        let mod_name = read_wasm_name(body, &mut pos)?;
        let field_name = read_wasm_name(body, &mut pos)?;
        let desc = read_byte(body, &mut pos)?;
        match desc {
            0x00 => {
                let _type_idx = read_u32_leb(body, &mut pos)?;
                *imported_funcs = imported_funcs.saturating_add(1);
            }
            0x01 => {
                skip_reftype(body, &mut pos)?;
                skip_table_limits(body, &mut pos)?;
            }
            0x02 => {
                mem_max_pages.push(read_mem_max_pages(body, &mut pos)?);
            }
            0x03 => {
                let _ = read_valtype_head(body, &mut pos)?;
                let mutability = read_byte(body, &mut pos)?;
                if mutability > 1 {
                    return Err(format!("invalid global mutability byte 0x{mutability:02x}"));
                }
            }
            0x04 => {
                let attr = read_byte(body, &mut pos)?;
                if attr != 0 {
                    return Err(format!("invalid tag attribute byte 0x{attr:02x}"));
                }
                let _type_idx = read_u32_leb(body, &mut pos)?;
            }
            other => {
                return Err(format!("unknown wasm import descriptor 0x{other:02x}"));
            }
        }
        out.push(format!("{mod_name}.{field_name}"));
    }
    if pos != body.len() {
        return Err(format!(
            "trailing bytes in wasm import section ({} unread bytes)",
            body.len().saturating_sub(pos)
        ));
    }
    Ok(())
}

fn read_byte(b: &[u8], pos: &mut usize) -> Result<u8, String> {
    let &x = b
        .get(*pos)
        .ok_or_else(|| "unexpected EOF in wasm section".to_string())?;
    *pos = pos.checked_add(1).ok_or_else(|| "wasm offset overflow".to_string())?;
    Ok(x)
}

fn read_u32_leb(b: &[u8], pos: &mut usize) -> Result<u32, String> {
    let mut val = 0u32;
    let mut shift = 0u32;
    loop {
        let byte = read_byte(b, pos)?;
        if shift == 28 && (byte & 0xf0) != 0 {
            return Err("malformed u32 LEB128 (overflow)".into());
        }
        val |= ((byte & 0x7f) as u32) << shift;
        if (byte & 0x80) == 0 {
            return Ok(val);
        }
        shift = shift.saturating_add(7);
        if shift > 28 {
            return Err("malformed u32 LEB128 (too many bytes)".into());
        }
    }
}

fn read_u64_leb(b: &[u8], pos: &mut usize) -> Result<u64, String> {
    let mut val = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = read_byte(b, pos)?;
        if shift == 63 && byte > 1 {
            return Err("malformed u64 LEB128 (overflow)".into());
        }
        val |= ((byte & 0x7f) as u64) << shift;
        if (byte & 0x80) == 0 {
            return Ok(val);
        }
        shift = shift.saturating_add(7);
        if shift > 63 {
            return Err("malformed u64 LEB128 (too many bytes)".into());
        }
    }
}

fn read_s33_leb(b: &[u8], pos: &mut usize) -> Result<i64, String> {
    let mut val = 0i64;
    let mut shift = 0u32;
    loop {
        let byte = read_byte(b, pos)?;
        if shift == 28 {
            let hi = byte & 0xf0;
            if hi != 0x00 && hi != 0x70 {
                return Err("malformed s33 LEB128 (overflow)".into());
            }
            val |= ((byte & 0x1f) as i64) << 28;
            if (byte & 0x10) != 0 {
                val |= !0i64 << 33;
            }
            return Ok(val);
        }
        val |= ((byte & 0x7f) as i64) << shift;
        shift = shift.saturating_add(7);
        if (byte & 0x80) == 0 {
            if (byte & 0x40) != 0 {
                val |= !0i64 << shift;
            }
            return Ok(val);
        }
    }
}

fn read_wasm_name<'a>(b: &'a [u8], pos: &mut usize) -> Result<&'a str, String> {
    let len = read_u32_leb(b, pos)? as usize;
    if len > MAX_WASM_NAME_LEN {
        return Err(format!("wasm name length {len} exceeds cap {MAX_WASM_NAME_LEN}"));
    }
    let end = pos
        .checked_add(len)
        .ok_or_else(|| "wasm name offset overflow".to_string())?;
    let bytes = b.get(*pos..end).ok_or_else(|| "truncated wasm name".to_string())?;
    *pos = end;
    std::str::from_utf8(bytes).map_err(|e| format!("invalid utf-8 in wasm name: {e}"))
}

fn read_valtype_head(b: &[u8], pos: &mut usize) -> Result<u8, String> {
    let tag = read_byte(b, pos)?;
    match tag {
        0x7b..=0x7f => Ok(tag),
        other => {
            skip_reftype_first(b, pos, other)?;
            Ok(other)
        }
    }
}

fn skip_reftype(b: &[u8], pos: &mut usize) -> Result<(), String> {
    let tag = read_byte(b, pos)?;
    skip_reftype_first(b, pos, tag)
}

fn skip_reftype_first(b: &[u8], pos: &mut usize, tag: u8) -> Result<(), String> {
    match tag {
        0x69..=0x74 => Ok(()),
        0x63 | 0x64 => {
            let ht = read_s33_leb(b, pos)?;
            if ht >= 0 || (-23..=-12).contains(&ht) {
                Ok(())
            } else {
                Err(format!("unsupported wasm heaptype s33 value {ht}"))
            }
        }
        other => Err(format!("invalid wasm reference/value type 0x{other:02x}")),
    }
}

fn skip_table_limits(b: &[u8], pos: &mut usize) -> Result<(), String> {
    let flags = read_byte(b, pos)?;
    match flags {
        0x00 => {
            let _min = read_u32_leb(b, pos)?;
            Ok(())
        }
        0x01 => {
            let _min = read_u32_leb(b, pos)?;
            let _max = read_u32_leb(b, pos)?;
            Ok(())
        }
        0x04 => {
            let _min = read_u64_leb(b, pos)?;
            Ok(())
        }
        0x05 => {
            let _min = read_u64_leb(b, pos)?;
            let _max = read_u64_leb(b, pos)?;
            Ok(())
        }
        other => Err(format!("invalid wasm table limits flags 0x{other:02x}")),
    }
}

fn read_mem_max_pages(b: &[u8], pos: &mut usize) -> Result<Option<u64>, String> {
    let flags = read_byte(b, pos)?;
    match flags {
        0x00 => {
            let _min = read_u32_leb(b, pos)?;
            Ok(None)
        }
        0x01 | 0x03 => {
            let _min = read_u32_leb(b, pos)?;
            let max = read_u32_leb(b, pos)?;
            Ok(Some(u64::from(max)))
        }
        0x04 => {
            let _min = read_u64_leb(b, pos)?;
            Ok(None)
        }
        0x05 | 0x07 => {
            let _min = read_u64_leb(b, pos)?;
            let max = read_u64_leb(b, pos)?;
            Ok(Some(max))
        }
        other => Err(format!("invalid wasm memory limits flags 0x{other:02x}")),
    }
}

/// Extract declared maximum linear-memory pages across all memories in `wasm_bytes`.
pub fn wasm_memory_max_pages(wasm_bytes: &[u8]) -> Result<Vec<Option<u64>>, String> {
    Ok(scan_core_wasm(wasm_bytes)?.memory_max_pages)
}

fn rewrite_capped_mem_limits(
    b: &[u8],
    pos: &mut usize,
    cap_pages: u64,
    max_bytes: u64,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    let flags = read_byte(b, pos)?;
    match flags {
        0x00 => {
            let min = read_u32_leb(b, pos)?;
            if u64::from(min) > cap_pages {
                return Err(format!(
                    "wasm memory initial size ({min} pages = {} bytes) exceeds strict memory limit ({max_bytes} bytes = {cap_pages} pages)",
                    u64::from(min).saturating_mul(65536)
                ));
            }
            let max_p = cap_pages.min(65536) as u32;
            out.push(0x01);
            put_leb(out, u64::from(min));
            put_leb(out, u64::from(max_p));
            Ok(())
        }
        0x01 | 0x03 => {
            let min = read_u32_leb(b, pos)?;
            let existing_max = read_u32_leb(b, pos)?;
            if u64::from(min) > cap_pages {
                return Err(format!(
                    "wasm memory initial size ({min} pages = {} bytes) exceeds strict memory limit ({max_bytes} bytes = {cap_pages} pages)",
                    u64::from(min).saturating_mul(65536)
                ));
            }
            let new_max = u64::from(existing_max).min(cap_pages).min(65536) as u32;
            if min > new_max {
                return Err(format!(
                    "wasm memory min pages ({min}) exceeds clamped max pages ({new_max})"
                ));
            }
            out.push(flags);
            put_leb(out, u64::from(min));
            put_leb(out, u64::from(new_max));
            Ok(())
        }
        0x04 => {
            let min = read_u64_leb(b, pos)?;
            if min > cap_pages {
                return Err(format!(
                    "wasm memory64 initial size ({min} pages = {} bytes) exceeds strict memory limit ({max_bytes} bytes = {cap_pages} pages)",
                    min.saturating_mul(65536)
                ));
            }
            out.push(0x05);
            put_leb(out, min);
            put_leb(out, cap_pages);
            Ok(())
        }
        0x05 | 0x07 => {
            let min = read_u64_leb(b, pos)?;
            let existing_max = read_u64_leb(b, pos)?;
            if min > cap_pages {
                return Err(format!(
                    "wasm memory64 initial size ({min} pages = {} bytes) exceeds strict memory limit ({max_bytes} bytes = {cap_pages} pages)",
                    min.saturating_mul(65536)
                ));
            }
            let new_max = existing_max.min(cap_pages);
            if min > new_max {
                return Err(format!(
                    "wasm memory64 min pages ({min}) exceeds clamped max pages ({new_max})"
                ));
            }
            out.push(flags);
            put_leb(out, min);
            put_leb(out, new_max);
            Ok(())
        }
        other => Err(format!("invalid wasm memory limits flags 0x{other:02x}")),
    }
}

/// Rewrite WASM Memory section (`id == 5`) so every linear memory carries an explicit maximum
/// (`flags |= 0x01`) of at most `max_bytes / 65536` pages.
pub fn cap_wasm_memory_max_bytes(wasm_bytes: &[u8], max_bytes: u64) -> Result<Vec<u8>, String> {
    if wasm_bytes.len() < 8 || wasm_bytes.get(0..4) != Some(b"\0asm".as_slice()) {
        return Err("not a wasm binary".into());
    }
    if wasm_bytes.get(4..8) != Some([1u8, 0, 0, 0].as_slice()) {
        return Err("not a core wasm module (expected version 1)".into());
    }
    let cap_pages = max_bytes / 65536;
    let mut out = Vec::with_capacity(wasm_bytes.len().saturating_add(16));
    out.extend_from_slice(b"\0asm\x01\x00\x00\x00");
    let mut at = 8usize;
    while at < wasm_bytes.len() {
        let sec_start = at;
        let &id = wasm_bytes.get(at).ok_or_else(|| "truncated section id".to_string())?;
        at = at.checked_add(1).ok_or_else(|| "section offset overflow".to_string())?;
        let len = read_u32_leb(wasm_bytes, &mut at)? as usize;
        let end = at.checked_add(len).ok_or_else(|| "section end overflow".to_string())?;
        let body = wasm_bytes.get(at..end).ok_or_else(|| "truncated section".to_string())?;
        if id == 5 {
            let mut pos = 0usize;
            let count = read_u32_leb(body, &mut pos)?;
            let mut new_body = Vec::with_capacity(body.len().saturating_add(8));
            put_leb(&mut new_body, u64::from(count));
            for _ in 0..count {
                rewrite_capped_mem_limits(body, &mut pos, cap_pages, max_bytes, &mut new_body)?;
            }
            if pos != body.len() {
                return Err("trailing bytes in wasm memory section".into());
            }
            out.push(5);
            put_leb(&mut out, new_body.len() as u64);
            out.extend_from_slice(&new_body);
        } else if let Some(raw_sec) = wasm_bytes.get(sec_start..end) {
            out.extend_from_slice(raw_sec);
        }
        at = end;
    }
    Ok(out)
}

/// Compute lowercase 64-character hex SHA-256 of `bytes` (pure Rust, `wasm32`-clean, zero deps).
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = sha256_bytes(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push(char::from(hex_nibble(b >> 4)));
        out.push(char::from(hex_nibble(b)));
    }
    out
}

/// Compute raw 32-byte SHA-256 digest of `bytes` (used by `.strec` header verification).
pub fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5, 0xd807aa98,
        0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
        0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8,
        0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
        0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819,
        0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
        0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h0: u32 = 0x6a09e667;
    let mut h1: u32 = 0xbb67ae85;
    let mut h2: u32 = 0x3c6ef372;
    let mut h3: u32 = 0xa54ff53a;
    let mut h4: u32 = 0x510e527f;
    let mut h5: u32 = 0x9b05688c;
    let mut h6: u32 = 0x1f83d9ab;
    let mut h7: u32 = 0x5be0cd19;

    let bit_len = (bytes.len() as u64).wrapping_mul(8);
    let rem = (bytes.len().saturating_add(9)) % 64;
    let zero_pad = if rem == 0 { 0 } else { 64 - rem };
    let mut padded = Vec::with_capacity(bytes.len().saturating_add(9).saturating_add(zero_pad));
    padded.extend_from_slice(bytes);
    padded.push(0x80);
    padded.resize(padded.len().saturating_add(zero_pad), 0);
    padded.extend_from_slice(&bit_len.to_be_bytes());

    let mut w = [0u32; 64];
    for chunk in padded.as_chunks::<64>().0 {
        for (i, word_bytes) in chunk.as_chunks::<4>().0.iter().enumerate() {
            let val = u32::from_be_bytes(*word_bytes);
            if let Some(slot) = w.get_mut(i) {
                *slot = val;
            }
        }
        for i in 16..64 {
            let w15 = w.get(i - 15).copied().unwrap_or(0);
            let w2 = w.get(i - 2).copied().unwrap_or(0);
            let w16 = w.get(i - 16).copied().unwrap_or(0);
            let w7 = w.get(i - 7).copied().unwrap_or(0);
            let s0 = w15.rotate_right(7) ^ w15.rotate_right(18) ^ (w15 >> 3);
            let s1 = w2.rotate_right(17) ^ w2.rotate_right(19) ^ (w2 >> 10);
            let next = w16.wrapping_add(s0).wrapping_add(w7).wrapping_add(s1);
            if let Some(slot) = w.get_mut(i) {
                *slot = next;
            }
        }
        let mut a = h0;
        let mut b = h1;
        let mut c = h2;
        let mut d = h3;
        let mut e = h4;
        let mut f = h5;
        let mut g = h6;
        let mut h = h7;
        for (&ki, &wi) in K.iter().zip(w.iter()) {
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
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
        h5 = h5.wrapping_add(f);
        h6 = h6.wrapping_add(g);
        h7 = h7.wrapping_add(h);
    }

    let mut out = [0u8; 32];
    for (idx, word) in [h0, h1, h2, h3, h4, h5, h6, h7].into_iter().enumerate() {
        let base = idx * 4;
        if let Some(dst) = out.get_mut(base..base + 4) {
            dst.copy_from_slice(&word.to_be_bytes());
        }
    }
    out
}

/// Append a custom section to a core WASM binary (used by synthetic builders & build scripts).
pub fn append_custom_section(module: &[u8], name: &str, data: &[u8]) -> Vec<u8> {
    let mut sec = Vec::new();
    put_leb(&mut sec, name.len() as u64);
    sec.extend_from_slice(name.as_bytes());
    sec.extend_from_slice(data);
    let mut out = module.to_vec();
    out.push(0);
    put_leb(&mut out, sec.len() as u64);
    out.extend(sec);
    out
}

pub fn put_leb(o: &mut Vec<u8>, mut v: u64) {
    loop {
        let mut b = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            b |= 0x80;
        }
        o.push(b);
        if v == 0 {
            break;
        }
    }
}

// `"stroma-decl"` reader and permission prompt builder (`reader` feature)

#[cfg(feature = "reader")]
mod reader_impl {
    use super::*;
    use serde::Deserialize;

    /// Parsed module declaration (read-only getters only).
    #[derive(Debug, Clone, Default)]
    pub struct ModuleDecl {
        pub(crate) format: u32,
        pub(crate) module: String,
        pub(crate) version: String,
        pub(crate) description: String,
        pub(crate) entry: String,
        pub(crate) memory_soft: u64,
        pub(crate) memory_strict: bool,
        pub(crate) cpu_share: u32,
        pub(crate) exports: Vec<Export>,
        pub(crate) needs: Vec<Need>,
        pub(crate) actors: Vec<ActorDecl>,
        pub(crate) raw: String,
    }

    /// Difference detected between a module's declaration and its actual setup or clock usage.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum DeclDiff {
        UndeclaredExport { kind: String, shape: String },
        DeclaredExportNeverOpened { kind: String, shape: String, key: String },
        UndeclaredNeed { kind: String, shape: String, dir: String },
        DeclaredNeedNeverOpened { kind: String, shape: String, dir: String },
        PlainClockOnOptionalNeed { import: String, kind: String },
    }

    impl std::fmt::Display for DeclDiff {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                DeclDiff::UndeclaredExport { kind, shape } => {
                    write!(f, "undeclared export `{kind}` ({shape})")
                }
                DeclDiff::DeclaredExportNeverOpened { kind, shape, key } => {
                    if key.is_empty() {
                        write!(f, "declared export `{kind}` ({shape}) was never opened during setup")
                    } else {
                        write!(
                            f,
                            "declared export `{kind}` ({shape}, key `{key}`) was never opened during setup"
                        )
                    }
                }
                DeclDiff::UndeclaredNeed { kind, shape, dir } => {
                    write!(f, "undeclared need `{kind}` ({shape}, dir `{dir}`)")
                }
                DeclDiff::DeclaredNeedNeverOpened { kind, shape, dir } => {
                    write!(
                        f,
                        "declared required need `{kind}` ({shape}, dir `{dir}`) was never opened during setup"
                    )
                }
                DeclDiff::PlainClockOnOptionalNeed { import, kind } => {
                    write!(
                        f,
                        "plain clock symbol `{import}` (`now_ns()`/`wall_now_ns()`) requires `{kind}` to be declared `required` (`clock`); modules without a required `clock` declaration must call `try_now_ns()`/`try_wall_now_ns()`"
                    )
                }
            }
        }
    }

    #[derive(Debug, Clone, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Export {
        pub(crate) export: String,
        pub(crate) shape: String,
        #[serde(default)]
        pub(crate) key: String,
        #[serde(default)]
        pub(crate) open: bool,
        #[serde(default)]
        pub(crate) table: bool,
        #[serde(default)]
        pub(crate) dynamic: bool,
        #[serde(default)]
        pub(crate) optional: bool,
        #[serde(default)]
        pub(crate) fp: Option<String>,
        #[serde(default)]
        pub(crate) payload_type: String,
        #[serde(default)]
        pub(crate) key_type: String,
        #[serde(default)]
        pub(crate) reply_type: String,
    }

    impl Export {
        pub fn export(&self) -> &str {
            &self.export
        }
        pub fn shape(&self) -> &str {
            &self.shape
        }
        pub fn key(&self) -> &str {
            &self.key
        }
        pub fn open(&self) -> bool {
            self.open
        }
        pub fn table(&self) -> bool {
            self.table
        }
        pub fn dynamic(&self) -> bool {
            self.dynamic
        }
        pub fn optional(&self) -> bool {
            self.optional
        }
        pub fn fp(&self) -> Option<&str> {
            self.fp.as_deref()
        }
        pub fn fp_u64(&self) -> u64 {
            parse_fp_hex(self.fp.as_deref())
        }
        pub fn payload_type(&self) -> &str {
            &self.payload_type
        }
        pub fn key_type(&self) -> &str {
            &self.key_type
        }
        pub fn reply_type(&self) -> &str {
            &self.reply_type
        }
    }

    #[derive(Debug, Clone, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Need {
        pub(crate) need: String,
        pub(crate) shape: String,
        pub(crate) dir: String,
        #[serde(default = "yes")]
        pub(crate) required: bool,
        #[serde(default)]
        pub(crate) fp: Option<String>,
        #[serde(default)]
        pub(crate) payload_type: String,
        #[serde(default)]
        pub(crate) key_type: String,
        #[serde(default)]
        pub(crate) reply_type: String,
        #[serde(default)]
        pub(crate) pattern: Option<String>,
        #[serde(default)]
        pub(crate) ceiling_calls: Option<u32>,
        #[serde(default)]
        pub(crate) ceiling_period_ns: Option<u64>,
    }

    impl Need {
        pub fn need(&self) -> &str {
            &self.need
        }
        pub fn shape(&self) -> &str {
            &self.shape
        }
        pub fn dir(&self) -> &str {
            &self.dir
        }
        pub fn required(&self) -> bool {
            self.required
        }
        pub fn fp(&self) -> Option<&str> {
            self.fp.as_deref()
        }
        pub fn fp_u64(&self) -> u64 {
            parse_fp_hex(self.fp.as_deref())
        }
        pub fn payload_type(&self) -> &str {
            &self.payload_type
        }
        pub fn key_type(&self) -> &str {
            &self.key_type
        }
        pub fn reply_type(&self) -> &str {
            &self.reply_type
        }
        pub fn pattern(&self) -> Option<&str> {
            self.pattern.as_deref()
        }

        pub fn ceiling(&self) -> Option<DeclCeiling> {
            match (self.ceiling_calls, self.ceiling_period_ns) {
                (Some(max_calls), Some(period_ns)) => Some(DeclCeiling { max_calls, period_ns }),
                _ => None,
            }
        }

        /// Tail kind name after `'/'` (e.g. `"RoomState@1"` from `"room-*/RoomState@1"`).
        pub fn kind_tail(&self) -> &str {
            match self.need.split_once('/') {
                Some((_, tail)) => tail,
                None => &self.need,
            }
        }

        /// If this need carries a multi-instance `<prefix>*` pattern and `qualified_kind`
        /// (`"<instance>/<Kind@ver>"`) matches both the instance pattern and kind tail,
        /// returns `Some(instance_name)`.
        pub fn match_pattern_instance<'a>(&self, qualified_kind: &'a str) -> Option<&'a str> {
            let pat = self.pattern.as_deref()?;
            let (inst, tail) = qualified_kind.split_once('/')?;
            if tail == self.kind_tail() && matches_instance_pattern(pat, inst) {
                Some(inst)
            } else {
                None
            }
        }

        /// True if `qualified_kind` is covered either by exact `need` match or by `pattern` match.
        pub fn covers_kind(&self, qualified_kind: &str) -> bool {
            if self.need == qualified_kind {
                return true;
            }
            self.match_pattern_instance(qualified_kind).is_some()
        }
    }

    fn yes() -> bool {
        true
    }

    pub fn parse_fp_hex(s: Option<&str>) -> u64 {
        let Some(raw) = s else { return 0 };
        let trimmed = raw.trim().strip_prefix("0x").unwrap_or(raw.trim());
        u64::from_str_radix(trimmed, 16).unwrap_or(0)
    }

    #[derive(Debug, Clone, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ParamDecl {
        pub(crate) role: String,
        #[serde(default)]
        pub(crate) kind: String,
        #[serde(default)]
        pub(crate) shape: String,
    }
    impl ParamDecl {
        pub fn role(&self) -> &str {
            &self.role
        }
        pub fn kind(&self) -> &str {
            &self.kind
        }
        pub fn shape(&self) -> &str {
            &self.shape
        }
    }

    #[derive(Debug, Clone, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct OutDecl {
        pub(crate) kind: String,
        pub(crate) shape: String,
    }
    impl OutDecl {
        pub fn kind(&self) -> &str {
            &self.kind
        }
        pub fn shape(&self) -> &str {
            &self.shape
        }
    }

    #[derive(Debug, Clone, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ActorDecl {
        pub(crate) actor: String,
        #[serde(default, rename = "async")]
        pub(crate) is_async: bool,
        pub(crate) params: Vec<ParamDecl>,
        #[serde(default)]
        pub(crate) output: Option<OutDecl>,
    }
    impl ActorDecl {
        pub fn actor(&self) -> &str {
            &self.actor
        }
        pub fn is_async(&self) -> bool {
            self.is_async
        }
        pub fn params(&self) -> &[ParamDecl] {
            &self.params
        }
        pub fn output(&self) -> Option<&OutDecl> {
            self.output.as_ref()
        }
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Head {
        #[serde(default)]
        format: Option<u32>,
        module: String,
        #[serde(default)]
        version: Option<String>,
        #[serde(default)]
        description: Option<String>,
        #[serde(default)]
        entry: String,
        #[serde(default)]
        memory_soft: Option<u64>,
        #[serde(default)]
        memory_strict: bool,
        #[serde(default)]
        cpu_share: Option<u32>,
    }

    /// Recursively deserialize JSON rejecting any duplicate object key at any nesting depth.
    struct UniqueJsonValue(serde_json::Value);

    impl<'de> serde::Deserialize<'de> for UniqueJsonValue {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            struct ValVisitor;
            impl<'de> serde::de::Visitor<'de> for ValVisitor {
                type Value = UniqueJsonValue;

                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("any valid JSON value with unique object keys")
                }

                fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
                    Ok(UniqueJsonValue(serde_json::Value::Bool(v)))
                }

                fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
                    Ok(UniqueJsonValue(serde_json::Value::Number(v.into())))
                }

                fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
                    Ok(UniqueJsonValue(serde_json::Value::Number(v.into())))
                }

                fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E>
                where
                    E: serde::de::Error,
                {
                    let n = serde_json::Number::from_f64(v).ok_or_else(|| E::custom("non-finite JSON number"))?;
                    Ok(UniqueJsonValue(serde_json::Value::Number(n)))
                }

                fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                    Ok(UniqueJsonValue(serde_json::Value::String(v.to_string())))
                }

                fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
                    Ok(UniqueJsonValue(serde_json::Value::String(v)))
                }

                fn visit_none<E>(self) -> Result<Self::Value, E> {
                    Ok(UniqueJsonValue(serde_json::Value::Null))
                }

                fn visit_unit<E>(self) -> Result<Self::Value, E> {
                    Ok(UniqueJsonValue(serde_json::Value::Null))
                }

                fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
                where
                    A: serde::de::SeqAccess<'de>,
                {
                    let mut out = Vec::new();
                    while let Some(item) = seq.next_element::<UniqueJsonValue>()? {
                        out.push(item.0);
                    }
                    Ok(UniqueJsonValue(serde_json::Value::Array(out)))
                }

                fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
                where
                    A: serde::de::MapAccess<'de>,
                {
                    let mut out = serde_json::Map::new();
                    while let Some((k, v)) = map.next_entry::<String, UniqueJsonValue>()? {
                        if out.contains_key(&k) {
                            return Err(serde::de::Error::custom(format!("duplicate JSON key `{k}`")));
                        }
                        out.insert(k, v.0);
                    }
                    Ok(UniqueJsonValue(serde_json::Value::Object(out)))
                }
            }
            deserializer.deserialize_any(ValVisitor)
        }
    }

    /// A declared text is shown to a person who decides by it. So it is one line, says what it is in the order in which it is
    /// read, and has nothing in it that cannot be seen.
    fn check_text(what: &str, text: &str, max: usize) -> Result<(), String> {
        if text.len() > max {
            return Err(format!(
                "{what} in `stroma-decl` is {} bytes long, more than {max}",
                text.len()
            ));
        }
        // Joiners and the choice between text and picture (U+200C, U+200D, U+FE0E, U+FE0F) belong to writing; in a name they are
        // refused too ([`check_kind`]).
        let unseen = |c: char| {
            c.is_control()
                || matches!(
                    c as u32,
                    0xAD | 0x34F | 0x61C | 0x115F | 0x1160 | 0x17B4 | 0x17B5 | 0x180B..=0x180F | 0x200B | 0x200E | 0x200F
                        | 0x2028..=0x202E | 0x2060..=0x206F | 0x2800 | 0x3164 | 0xFE00..=0xFE0D | 0xFEFF | 0xFFA0
                        | 0xFFF0..=0xFFFB | 0xE0000..=0xE0FFF
                )
        };
        match text.chars().find(|&c| unseen(c)) {
            Some(c) => Err(format!(
                "{what} in `stroma-decl` must be a single line without control or direction characters (found U+{:04X})",
                c as u32
            )),
            None => Ok(()),
        }
    }

    fn check_kind(what: &str, kind: &str) -> Result<(), String> {
        check_text(what, kind, MAX_DECL_KIND_LEN)?;
        let joins = |c: char| matches!(c, '\u{200C}' | '\u{200D}' | '\u{FE0E}' | '\u{FE0F}');
        if kind.chars().any(|c| c.is_whitespace() || joins(c)) {
            return Err(format!(
                "{what} `{kind}` in `stroma-decl` must not contain spaces or joiners"
            ));
        }
        Ok(())
    }

    fn one_of(what: &str, word: &str, known: &[&str]) -> Result<(), String> {
        if known.contains(&word) {
            return Ok(());
        }
        let shown: String = word.chars().take(32).flat_map(char::escape_default).collect();
        Err(format!("{what} `{shown}` in `stroma-decl` is none of {known:?}"))
    }

    fn check_declared_texts(d: &ModuleDecl) -> Result<(), String> {
        const SHAPES: &[&str] = &["state", "event", "request", "family", "service"];
        const DIRS: &[&str] = &["read", "subscribe", "call", "serve", "publish", "emit", "service"];
        check_text("the module name", &d.module, MAX_DECL_NAME_LEN)?;
        check_text("the version", &d.version, MAX_DECL_NAME_LEN)?;
        check_text("the description", &d.description, MAX_DECL_TEXT_LEN)?;
        check_text("the entry", &d.entry, MAX_DECL_NAME_LEN)?;
        for e in &d.exports {
            check_kind("an export", &e.export)?;
            one_of("the shape", &e.shape, SHAPES)?;
            check_text("a key", &e.key, MAX_DECL_KEY_LEN)?;
            check_text("a fingerprint", e.fp.as_deref().unwrap_or_default(), MAX_DECL_NAME_LEN)?;
            for ty in [&e.payload_type, &e.key_type, &e.reply_type] {
                check_text("a type", ty, MAX_DECL_TEXT_LEN)?;
            }
        }
        for n in &d.needs {
            check_kind("a need", &n.need)?;
            check_kind("a pattern", n.pattern.as_deref().unwrap_or_default())?;
            one_of("the shape", &n.shape, SHAPES)?;
            one_of("the direction", &n.dir, DIRS)?;
            check_text("a fingerprint", n.fp.as_deref().unwrap_or_default(), MAX_DECL_NAME_LEN)?;
            for ty in [&n.payload_type, &n.key_type, &n.reply_type] {
                check_text("a type", ty, MAX_DECL_TEXT_LEN)?;
            }
        }
        for a in &d.actors {
            check_text("an actor", &a.actor, MAX_DECL_TEXT_LEN)?;
            let output = a.output.iter().map(|o| (&o.kind, &o.shape));
            for (kind, shape) in a.params.iter().map(|p| (&p.kind, &p.shape)).chain(output) {
                check_kind("an input or output", kind)?;
                check_text("the shape", shape, MAX_DECL_NAME_LEN)?;
            }
            for p in &a.params {
                check_text("a role", &p.role, MAX_DECL_NAME_LEN)?;
            }
        }
        Ok(())
    }

    fn validate_need_record(need: &mut Need) -> Result<(), String> {
        // Logging is never a permission or declared service need.
        if need.shape == "service" && (need.need == "core/Log@1" || need.need.starts_with("core/Log@")) {
            return Err("logging (`core/Log`) is never a permission or declared service need".into());
        }
        // Auto-infer pattern if `need` starts with `<prefix>*/`
        if need.pattern.is_none()
            && let Some((inst, _)) = need.need.split_once('/')
            && inst.contains('*')
        {
            need.pattern = Some(inst.to_string());
        }
        if let Some(ref pat) = need.pattern {
            if !is_valid_instance_pattern(pat) {
                return Err(format!(
                    "invalid multi-instance need pattern `{pat}`: expected `<non-empty-prefix>*` with no `/` or extra `*`"
                ));
            }
            let expected_prefix = format!("{pat}/");
            if !need.need.starts_with(&expected_prefix) {
                return Err(format!(
                    "pattern need `{}` must match declared pattern `{pat}` (`{pat}/<Kind@ver>`)",
                    need.need
                ));
            }
        }
        match (need.ceiling_calls, need.ceiling_period_ns) {
            (Some(c), Some(p)) => {
                if c == 0 || c > 1024 || p == 0 {
                    return Err(format!(
                        "invalid declared ceiling on `{}`: max_calls ({c}) must be in 1..=1024 and period_ns ({p}) > 0",
                        need.need
                    ));
                }
            }
            (None, None) => {}
            _ => {
                return Err(format!(
                    "incomplete declared ceiling on `{}`: both ceiling_calls and ceiling_period_ns are required",
                    need.need
                ));
            }
        }
        Ok(())
    }

    fn bad_line(n: usize, line: &str, why: &str) -> String {
        let shown: String = line.chars().take(200).collect();
        format!(
            "declaration line {}: {why}: {}",
            n.saturating_add(1),
            shown.escape_debug()
        )
    }

    /// Structured failure returned when validating or parsing a WebAssembly module binary.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum ModuleBinaryError {
        /// Bytes are not a valid Stroma core WebAssembly module (bad magic, component model,
        /// missing `stroma-decl` or required exports, forbidden imports, malformed declaration,
        /// or exceeds the untrusted structural gate).
        NotAModule(String),
        /// Declaration targets an incompatible Stroma interface format version.
        WrongVersion { found: u32, supported: u32, detail: String },
    }

    impl std::fmt::Display for ModuleBinaryError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                ModuleBinaryError::NotAModule(detail) => f.write_str(detail),
                ModuleBinaryError::WrongVersion { detail, .. } => f.write_str(detail),
            }
        }
    }

    impl std::error::Error for ModuleBinaryError {}

    fn parse_impl(
        text: &str,
        strict: bool,
        max_bytes: usize,
        max_records: usize,
    ) -> Result<ModuleDecl, ModuleBinaryError> {
        let not_mod = ModuleBinaryError::NotAModule;
        if strict {
            if text.len() > max_bytes {
                return Err(not_mod(format!(
                    "stroma-decl length {} bytes exceeds strict cap {max_bytes}",
                    text.len()
                )));
            }
            if text.as_bytes().contains(&0) {
                return Err(not_mod("stroma-decl contains forbidden embedded NUL byte".into()));
            }
        }
        let mut d = ModuleDecl {
            format: INTERFACE_V2_FORMAT,
            memory_soft: DEFAULT_MEMORY_SOFT,
            cpu_share: 1,
            raw: text.to_string(),
            ..Default::default()
        };
        let mut saw_head = false;
        let mut record_count = 0usize;
        for (n, raw_line) in text.lines().enumerate() {
            let line = if strict {
                raw_line.trim()
            } else {
                raw_line.trim().trim_matches(char::from(0))
            };
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if strict {
                record_count = record_count.saturating_add(1);
                if record_count > max_records {
                    return Err(not_mod(format!(
                        "stroma-decl record count exceeds strict cap {max_records}"
                    )));
                }
            }
            let v: serde_json::Value = if strict {
                serde_json::from_str::<UniqueJsonValue>(line)
                    .map(|u| u.0)
                    .map_err(|e| not_mod(bad_line(n, line, &e.to_string())))?
            } else {
                serde_json::from_str(line).map_err(|e| not_mod(bad_line(n, line, &e.to_string())))?
            };
            if v.get("module").is_some() {
                if strict && saw_head {
                    return Err(not_mod("duplicate module header record in strict stroma-decl".into()));
                }
                let h: Head = serde_json::from_value(v).map_err(|e| not_mod(e.to_string()))?;
                if let Some(fmt) = h.format
                    && fmt != INTERFACE_V2_FORMAT
                {
                    let detail = format!(
                        "stroma-decl format {fmt} is incompatible; this host supports interface {INTERFACE_V2_FORMAT} (`format = {INTERFACE_V2_FORMAT}`) only"
                    );
                    return Err(ModuleBinaryError::WrongVersion {
                        found: fmt,
                        supported: INTERFACE_V2_FORMAT,
                        detail,
                    });
                }
                if let Some(desc) = h.description {
                    d.description = desc;
                }
                saw_head = true;
                d.module = h.module;
                d.entry = h.entry;
                d.memory_strict = h.memory_strict;
                if let Some(ver) = h.version {
                    d.version = ver;
                }
                if let Some(m) = h.memory_soft {
                    d.memory_soft = m;
                }
                if let Some(c) = h.cpu_share {
                    d.cpu_share = c;
                }
            } else if v.get("export").is_some() {
                let exp: Export = serde_json::from_value(v).map_err(|e| not_mod(e.to_string()))?;
                if let Some(prev) = d
                    .exports
                    .iter_mut()
                    .find(|e| e.export == exp.export && e.shape == exp.shape && e.key == exp.key)
                {
                    if strict {
                        return Err(not_mod(format!(
                            "duplicate export record `{}` (shape `{}`, key `{}`) in strict stroma-decl",
                            exp.export, exp.shape, exp.key
                        )));
                    }
                    prev.open |= exp.open;
                    prev.table |= exp.table;
                    prev.dynamic |= exp.dynamic;
                    prev.optional &= exp.optional;
                    if prev.fp.is_none() && exp.fp.is_some() {
                        prev.fp = exp.fp;
                    }
                    if prev.payload_type.is_empty() && !exp.payload_type.is_empty() {
                        prev.payload_type = exp.payload_type;
                    }
                    if prev.key_type.is_empty() && !exp.key_type.is_empty() {
                        prev.key_type = exp.key_type;
                    }
                    if prev.reply_type.is_empty() && !exp.reply_type.is_empty() {
                        prev.reply_type = exp.reply_type;
                    }
                } else {
                    d.exports.push(exp);
                }
            } else if v.get("need").is_some() {
                let mut need: Need = serde_json::from_value(v).map_err(|e| not_mod(e.to_string()))?;
                validate_need_record(&mut need).map_err(not_mod)?;
                if let Some(prev) = d
                    .needs
                    .iter_mut()
                    .find(|existing| existing.need == need.need && existing.dir == need.dir)
                {
                    if strict {
                        return Err(not_mod(format!(
                            "duplicate need record `{}` (dir `{}`) in strict stroma-decl",
                            need.need, need.dir
                        )));
                    }
                    let need_has_ceiling = need.ceiling().is_some();
                    prev.required &= need.required;
                    if prev.fp.is_none() && need.fp.is_some() {
                        prev.fp = need.fp;
                    }
                    if prev.payload_type.is_empty() && !need.payload_type.is_empty() {
                        prev.payload_type = need.payload_type;
                    }
                    if prev.key_type.is_empty() && !need.key_type.is_empty() {
                        prev.key_type = need.key_type;
                    }
                    if prev.reply_type.is_empty() && !need.reply_type.is_empty() {
                        prev.reply_type = need.reply_type;
                    }
                    if prev.ceiling().is_none() && need_has_ceiling {
                        prev.ceiling_calls = need.ceiling_calls;
                        prev.ceiling_period_ns = need.ceiling_period_ns;
                    }
                    if prev.pattern.is_none() && need.pattern.is_some() {
                        prev.pattern = need.pattern;
                    }
                } else {
                    d.needs.push(need);
                }
            } else if v.get("actor").is_some() {
                d.actors
                    .push(serde_json::from_value(v).map_err(|e| not_mod(e.to_string()))?);
            } else {
                return Err(not_mod(bad_line(n, line, "unknown record")));
            }
        }
        if !saw_head || d.module.is_empty() {
            return Err(not_mod("declaration has no module record".into()));
        }
        check_declared_texts(&d).map_err(not_mod)?;
        Ok(d)
    }

    /// Parse `"stroma-decl"` JSON-lines text into [`ModuleDecl`], enforcing interface 2 format, single-line
    /// description, no `core/Log` service need, `<prefix>*` patterns, and valid rate ceilings.
    pub fn parse(text: &str) -> Result<ModuleDecl, String> {
        parse_impl(text, false, usize::MAX, usize::MAX).map_err(|e| e.to_string())
    }

    /// Strictly parse `"stroma-decl"` JSON-lines text for untrusted modules:
    /// - caps total byte size (`<= max_bytes`) and record count (`<= max_records`),
    /// - rejects embedded `\0` bytes,
    /// - rejects duplicate JSON keys recursively at any nesting depth,
    /// - rejects duplicate `module`, `export`, and `need` records (no `open |=`, `required &=`,
    ///   or silent dropping of a second tighter `ceiling`).
    pub fn parse_strict(text: &str, max_bytes: usize, max_records: usize) -> Result<ModuleDecl, String> {
        parse_impl(text, true, max_bytes, max_records).map_err(|e| e.to_string())
    }

    impl ModuleDecl {
        pub fn format(&self) -> u32 {
            self.format
        }
        pub fn module(&self) -> &str {
            &self.module
        }
        pub fn version(&self) -> &str {
            &self.version
        }
        pub fn description(&self) -> &str {
            &self.description
        }
        pub fn entry(&self) -> &str {
            &self.entry
        }
        pub fn memory_soft(&self) -> u64 {
            self.memory_soft
        }
        pub fn memory_strict(&self) -> bool {
            self.memory_strict
        }
        pub fn cpu_share(&self) -> u32 {
            self.cpu_share
        }
        pub fn exports(&self) -> &[Export] {
            &self.exports
        }
        pub fn needs(&self) -> &[Need] {
            &self.needs
        }
        pub fn actors(&self) -> &[ActorDecl] {
            &self.actors
        }
        pub fn raw(&self) -> &str {
            &self.raw
        }

        pub fn is_optional_need(&self, kind: &str) -> bool {
            self.derived_needs().iter().any(|n| n.covers_kind(kind) && !n.required)
        }

        /// Find the declared ceiling, if any, covering `(kind, dir)`.
        pub fn ceiling_for(&self, kind: &str, dir: &str) -> Option<DeclCeiling> {
            self.derived_needs()
                .into_iter()
                .find(|n| n.dir == dir && n.covers_kind(kind))
                .and_then(|n| n.ceiling())
        }

        pub fn derived_needs(&self) -> Vec<Need> {
            let mut out: Vec<Need> = self.needs.clone();
            let own = |k: &str| self.exports.iter().any(|e| e.export == k);
            for a in &self.actors {
                for p in &a.params {
                    if p.kind.is_empty() || own(&p.kind) {
                        continue;
                    }
                    let dir = match (p.role.as_str(), p.shape.as_str()) {
                        ("in", "state") | ("dep", _) | ("pull", _) | ("table", _) | ("opt", _) => "read",
                        ("in", "event") => "subscribe",
                        ("in", "request") => "serve",
                        ("out", "state") => "publish",
                        ("out", "event") => "emit",
                        ("out", "request") | ("call", _) => "call",
                        _ => continue,
                    };
                    if !out.iter().any(|n| n.covers_kind(&p.kind) && n.dir == dir) {
                        out.push(Need {
                            need: p.kind.clone(),
                            shape: p.shape.clone(),
                            dir: dir.into(),
                            required: true,
                            fp: None,
                            payload_type: String::new(),
                            key_type: String::new(),
                            reply_type: String::new(),
                            pattern: None,
                            ceiling_calls: None,
                            ceiling_period_ns: None,
                        });
                    }
                }
            }
            out
        }

        pub fn actor(&self, name: &str) -> Option<&ActorDecl> {
            self.actors.iter().find(|a| a.actor == name)
        }
    }

    /// Resolve `$module/<Rest>` and unprefixed relative kinds against loader-assigned `mod_name`.
    pub fn resolve_kind_for_module(kind: &str, mod_name: &str) -> String {
        if let Some(rest) = kind.strip_prefix("$module/") {
            format!("{mod_name}/{rest}")
        } else if !kind.is_empty() && !kind.contains('/') {
            format!("{mod_name}/{kind}")
        } else {
            kind.to_string()
        }
    }

    /// Qualify relative `$module/` and bare kind names in `d` against `mod_name`.
    pub fn resolve_decl_for_module(d: &mut ModuleDecl, mod_name: &str) {
        for e in &mut d.exports {
            e.export = resolve_kind_for_module(&e.export, mod_name);
        }
        for n in &mut d.needs {
            n.need = resolve_kind_for_module(&n.need, mod_name);
        }
        for a in &mut d.actors {
            for p in &mut a.params {
                if !p.kind.is_empty() {
                    p.kind = resolve_kind_for_module(&p.kind, mod_name);
                }
            }
            if let Some(o) = &mut a.output {
                o.kind = resolve_kind_for_module(&o.kind, mod_name);
            }
        }
    }

    #[doc(hidden)]
    pub fn __apply_load_overrides(d: &mut ModuleDecl, strict: Option<bool>, soft: Option<u64>) {
        if let Some(s) = strict {
            d.memory_strict = s;
        }
        if let Some(s) = soft {
            d.memory_soft = s;
        }
    }

    /// The one way from a module's file to its declaration, for loading it as for showing what it asks for: so what is shown is
    /// what is loaded. A record that comes twice is refused, never merged, since the two may say different things.
    fn read_declaration(
        binary: &ValidatedV2Binary,
        max_bytes: usize,
        max_records: usize,
    ) -> Result<ModuleDecl, ModuleBinaryError> {
        let text = binary.declaration.strip_suffix('\n').unwrap_or(&binary.declaration);
        parse_impl(text, true, max_bytes, max_records)
    }

    /// Validated module binary and parsed [`ModuleDecl`].
    #[derive(Debug, Clone)]
    pub struct ParsedV2Module {
        pub decl: ModuleDecl,
        pub binary: ValidatedV2Binary,
    }

    /// Typed counterpart to [`read_v2_module_for_host`].
    pub fn read_v2_module_for_host_typed(wasm_bytes: &[u8]) -> Result<ParsedV2Module, ModuleBinaryError> {
        let binary = validate_v2_wasm(wasm_bytes).map_err(ModuleBinaryError::NotAModule)?;
        let decl = read_declaration(&binary, MAX_DECL_BYTES, MAX_DECL_RECORDS)?;
        Ok(ParsedV2Module { decl, binary })
    }

    /// Binary reader for host loading and staging: validates zero imports, no `i64` exports,
    /// and `"stroma-decl"` records before compilation or running the guest, returning
    /// `binary.uses_plain_clock` so the host can check plain-clock usage (`NeverStarted` on load,
    /// `Err` on swap).
    pub fn read_v2_module_for_host(wasm_bytes: &[u8]) -> Result<ParsedV2Module, String> {
        read_v2_module_for_host_typed(wasm_bytes).map_err(|e| e.to_string())
    }

    /// Pre-compile structural gate powered by `wasmparser` for untrusted core WASM v1 modules.
    ///
    /// Rejects component-model binaries, oversized modules, excessive functions/locals/body sizes/
    /// `br_table` targets/tables/memories/data or element segments/expanded data bytes/custom
    /// sections, and multiple or oversized `"stroma-decl"` custom sections before Cranelift runs.
    pub fn validate_wasm_gate(wasm_bytes: &[u8], limits: &WasmGateLimits) -> Result<(), String> {
        if wasm_bytes.len() > limits.max_module_bytes {
            return Err(format!(
                "wasm binary size {} exceeds untrusted cap {}",
                wasm_bytes.len(),
                limits.max_module_bytes
            ));
        }
        if wasm_bytes.len() < 8
            || wasm_bytes.get(0..4) != Some(b"\0asm".as_slice())
            || wasm_bytes.get(4..8) != Some([1u8, 0, 0, 0].as_slice())
        {
            return Err("untrusted module must be core WASM v1 (\\0asm\\x01\\0\\0\\0); components rejected".into());
        }

        let mut functions = 0u32;
        let mut code_bodies = 0u32;
        let mut tables = 0u32;
        let mut memories = 0u32;
        let mut data_segments = 0u32;
        let mut element_segments = 0u32;
        let mut element_items_total = 0u64;
        let mut expanded_data_bytes = 0usize;
        let mut custom_bytes = 0usize;
        let mut decl_sections = 0usize;

        for payload in wasmparser::Parser::new(0).parse_all(wasm_bytes) {
            let payload = payload.map_err(|e| format!("wasmparser gate error: {e}"))?;
            match payload {
                wasmparser::Payload::Version { encoding, num, .. } => {
                    if encoding != wasmparser::Encoding::Module || num != 1 {
                        return Err("untrusted module must be core WASM v1 module encoding".into());
                    }
                }
                wasmparser::Payload::ImportSection(reader) => {
                    for item in reader.into_imports() {
                        let imp = item.map_err(|e| format!("wasmparser import error: {e}"))?;
                        match imp.ty {
                            wasmparser::TypeRef::Func(_) | wasmparser::TypeRef::FuncExact(_) => {
                                functions = functions.saturating_add(1);
                            }
                            wasmparser::TypeRef::Table(_) => {
                                tables = tables.saturating_add(1);
                            }
                            wasmparser::TypeRef::Memory(_) => {
                                memories = memories.saturating_add(1);
                            }
                            _ => {}
                        }
                    }
                }
                wasmparser::Payload::FunctionSection(reader) => {
                    let count = reader.count();
                    functions = functions
                        .checked_add(count)
                        .ok_or_else(|| "wasm function count overflow".to_string())?;
                    if functions > limits.max_functions {
                        return Err(format!(
                            "wasm function count {functions} exceeds cap {}",
                            limits.max_functions
                        ));
                    }
                }
                wasmparser::Payload::TableSection(reader) => {
                    for tbl in reader {
                        let t = tbl.map_err(|e| format!("wasmparser table error: {e}"))?;
                        tables = tables.saturating_add(1);
                        if tables > limits.max_tables {
                            return Err(format!("wasm table count {tables} exceeds cap {}", limits.max_tables));
                        }
                        if t.ty.initial > limits.max_table_elements {
                            return Err(format!(
                                "wasm table initial size {} exceeds cap {}",
                                t.ty.initial, limits.max_table_elements
                            ));
                        }
                        if let Some(max_elems) = t.ty.maximum
                            && max_elems > limits.max_table_elements
                        {
                            return Err(format!(
                                "wasm table maximum size {max_elems} exceeds cap {}",
                                limits.max_table_elements
                            ));
                        }
                    }
                }
                wasmparser::Payload::MemorySection(reader) => {
                    let count = reader.count();
                    memories = memories
                        .checked_add(count)
                        .ok_or_else(|| "wasm memory count overflow".to_string())?;
                    if memories > limits.max_memories {
                        return Err(format!(
                            "wasm memory count {memories} exceeds cap {}",
                            limits.max_memories
                        ));
                    }
                }
                wasmparser::Payload::StartSection { .. } => {
                    return Err("WASM start section is forbidden in untrusted modules".into());
                }
                wasmparser::Payload::ElementSection(reader) => {
                    for el in reader {
                        let e = el.map_err(|e| format!("wasmparser element error: {e}"))?;
                        element_segments = element_segments.saturating_add(1);
                        if element_segments > limits.max_element_segments {
                            return Err(format!(
                                "wasm element segment count {element_segments} exceeds cap {}",
                                limits.max_element_segments
                            ));
                        }
                        let item_count = match e.items {
                            wasmparser::ElementItems::Functions(r) => u64::from(r.count()),
                            wasmparser::ElementItems::Expressions(_, r) => u64::from(r.count()),
                        };
                        element_items_total = element_items_total
                            .checked_add(item_count)
                            .ok_or_else(|| "wasm element item count overflow".to_string())?;
                        if element_items_total > limits.max_table_elements {
                            return Err(format!(
                                "wasm total element items {element_items_total} exceeds cap {}",
                                limits.max_table_elements
                            ));
                        }
                    }
                }
                wasmparser::Payload::DataSection(reader) => {
                    for seg in reader {
                        let d = seg.map_err(|e| format!("wasmparser data error: {e}"))?;
                        data_segments = data_segments.saturating_add(1);
                        if data_segments > limits.max_data_segments {
                            return Err(format!(
                                "wasm data segment count {data_segments} exceeds cap {}",
                                limits.max_data_segments
                            ));
                        }
                        expanded_data_bytes = expanded_data_bytes
                            .checked_add(d.data.len())
                            .ok_or_else(|| "wasm expanded data bytes overflow".to_string())?;
                        if expanded_data_bytes > limits.max_expanded_data_bytes {
                            return Err(format!(
                                "wasm expanded data bytes {expanded_data_bytes} exceeds cap {}",
                                limits.max_expanded_data_bytes
                            ));
                        }
                    }
                }
                wasmparser::Payload::CodeSectionEntry(body) => {
                    code_bodies = code_bodies
                        .checked_add(1)
                        .ok_or_else(|| "wasm code body count overflow".to_string())?;
                    if code_bodies > limits.max_functions {
                        return Err(format!(
                            "wasm code body count {code_bodies} exceeds cap {}",
                            limits.max_functions
                        ));
                    }
                    let range = body.range();
                    let body_len = range.end.saturating_sub(range.start);
                    if body_len > u64::try_from(limits.max_function_body_bytes).unwrap_or(u64::MAX) {
                        return Err(format!(
                            "wasm function body size {body_len} exceeds cap {}",
                            limits.max_function_body_bytes
                        ));
                    }
                    let mut locals_total = 0u32;
                    let locals_reader = body
                        .get_locals_reader()
                        .map_err(|e| format!("wasmparser locals error: {e}"))?;
                    for loc in locals_reader {
                        let (count, _) = loc.map_err(|e| format!("wasmparser local entry error: {e}"))?;
                        locals_total = locals_total
                            .checked_add(count)
                            .ok_or_else(|| "wasm function locals overflow".to_string())?;
                        if locals_total > limits.max_locals_per_function {
                            return Err(format!(
                                "wasm function locals {locals_total} exceeds cap {}",
                                limits.max_locals_per_function
                            ));
                        }
                    }
                    let mut ops = body
                        .get_operators_reader()
                        .map_err(|e| format!("wasmparser operators error: {e}"))?;
                    while !ops.eof() {
                        let op = ops
                            .read()
                            .map_err(|e| format!("wasmparser operator decode error: {e}"))?;
                        if let wasmparser::Operator::BrTable { targets } = op
                            && targets.len() > limits.max_br_table_targets
                        {
                            return Err(format!(
                                "wasm br_table target count {} exceeds cap {}",
                                targets.len(),
                                limits.max_br_table_targets
                            ));
                        }
                    }
                }
                wasmparser::Payload::CustomSection(sec) => {
                    custom_bytes = custom_bytes
                        .checked_add(sec.name().len())
                        .and_then(|n| n.checked_add(sec.data().len()))
                        .ok_or_else(|| "wasm custom section bytes overflow".to_string())?;
                    if custom_bytes > limits.max_custom_section_bytes {
                        return Err(format!(
                            "wasm total custom section bytes {custom_bytes} exceeds cap {}",
                            limits.max_custom_section_bytes
                        ));
                    }
                    if sec.name() == DECL_SECTION_V2 {
                        decl_sections = decl_sections.saturating_add(1);
                        if decl_sections > 1 {
                            return Err("multiple `stroma-decl` custom sections are forbidden in untrusted mode".into());
                        }
                        if sec.data().len() > limits.max_decl_bytes {
                            return Err(format!(
                                "`stroma-decl` section size {} exceeds cap {}",
                                sec.data().len(),
                                limits.max_decl_bytes
                            ));
                        }
                    }
                }
                _ => {}
            }
        }
        if functions > limits.max_functions {
            return Err(format!(
                "wasm function count {functions} exceeds cap {}",
                limits.max_functions
            ));
        }
        if tables > limits.max_tables {
            return Err(format!("wasm table count {tables} exceeds cap {}", limits.max_tables));
        }
        if memories > limits.max_memories {
            return Err(format!(
                "wasm memory count {memories} exceeds cap {}",
                limits.max_memories
            ));
        }
        Ok(())
    }

    /// Strict validation for untrusted modules: runs [`validate_wasm_gate`], enforces
    /// core WASM v1, rejects multiple `"stroma-decl"` custom sections, and validates the module interface.
    pub fn validate_v2_wasm_untrusted(wasm_bytes: &[u8], limits: &WasmGateLimits) -> Result<ValidatedV2Binary, String> {
        validate_wasm_gate(wasm_bytes, limits)?;
        let scan = scan_core_wasm(wasm_bytes)?;
        if scan.decl_section_count > 1 {
            return Err("multiple `stroma-decl` custom sections are forbidden in untrusted mode".into());
        }
        if scan.total_custom_section_bytes > limits.max_custom_section_bytes {
            return Err(format!(
                "wasm total custom section bytes {} exceeds cap {}",
                scan.total_custom_section_bytes, limits.max_custom_section_bytes
            ));
        }
        validate_v2_wasm(wasm_bytes)
    }

    /// Typed counterpart to [`read_v2_module_untrusted`].
    pub fn read_v2_module_untrusted_typed(
        wasm_bytes: &[u8],
        limits: &WasmGateLimits,
    ) -> Result<ParsedV2Module, ModuleBinaryError> {
        let binary = validate_v2_wasm_untrusted(wasm_bytes, limits).map_err(ModuleBinaryError::NotAModule)?;
        let decl = read_declaration(&binary, limits.max_decl_bytes, limits.max_decl_records)?;
        if binary.uses_plain_clock {
            let has_required_clock = decl
                .derived_needs()
                .iter()
                .any(|n| n.need == "core/Now@1" && n.required);
            if !has_required_clock {
                return Err(ModuleBinaryError::NotAModule(
                    DeclDiff::PlainClockOnOptionalNeed {
                        import: "stroma2_uses_plain_clock".into(),
                        kind: "core/Now@1".into(),
                    }
                    .to_string(),
                ));
            }
        }
        Ok(ParsedV2Module { decl, binary })
    }

    /// Strict reader for untrusted modules: enforces [`validate_v2_wasm_untrusted`],
    /// [`parse_strict`] (no dup JSON keys, no dup export/need records, no embedded NULs, size/record
    /// caps), and the plain-clock sentinel check.
    pub fn read_v2_module_untrusted(wasm_bytes: &[u8], limits: &WasmGateLimits) -> Result<ParsedV2Module, String> {
        read_v2_module_untrusted_typed(wasm_bytes, limits).map_err(|e| e.to_string())
    }

    /// Binary reader shared by all hosts: validates zero imports, no `i64` exports,
    /// `"stroma-decl"` records, and `stroma2_uses_plain_clock` against required `core/Now@1`
    /// before compilation or running the guest.
    pub fn read_v2_module(wasm_bytes: &[u8]) -> Result<ParsedV2Module, String> {
        let parsed = read_v2_module_for_host(wasm_bytes)?;
        if parsed.binary.uses_plain_clock {
            let has_required_clock = parsed
                .decl
                .derived_needs()
                .iter()
                .any(|n| n.need == "core/Now@1" && n.required);
            if !has_required_clock {
                return Err(DeclDiff::PlainClockOnOptionalNeed {
                    import: "stroma2_uses_plain_clock".into(),
                    kind: "core/Now@1".into(),
                }
                .to_string());
            }
        }
        Ok(parsed)
    }

    /// Parsed declaration and empty import list from a validated module binary.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct ModuleBinaryInfo {
        pub declaration: String,
        pub imports: Vec<String>,
        pub uses_plain_clock: bool,
    }

    pub fn read_module(bytes: &[u8]) -> Result<ModuleBinaryInfo, String> {
        let v = validate_v2_wasm(bytes)?;
        Ok(ModuleBinaryInfo {
            declaration: v.declaration,
            imports: Vec::new(),
            uses_plain_clock: v.uses_plain_clock,
        })
    }

    // Permission prompt builder (built from `"stroma-decl"` alone)

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct PromptServiceItem {
        pub kind: String,
        pub required: bool,
        pub type_name: String,
        pub ceiling: Option<DeclCeiling>,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct PromptNeedItem {
        pub kind: String,
        pub shape: String,
        pub dir: String,
        pub required: bool,
        pub pattern: Option<String>,
        pub payload_type: String,
        pub key_type: String,
        pub reply_type: String,
        pub ceiling: Option<DeclCeiling>,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct PromptExportItem {
        pub kind: String,
        pub shape: String,
        pub key: String,
        pub open: bool,
        pub optional: bool,
        pub dynamic: bool,
        pub payload_type: String,
        pub key_type: String,
        pub reply_type: String,
    }

    /// Permission prompt built from `"stroma-decl"` alone without compiling or running the module.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct PermissionPrompt {
        pub module: String,
        pub version: String,
        pub description: String,
        pub memory_soft: u64,
        pub memory_strict: bool,
        pub services: Vec<PromptServiceItem>,
        pub needs: Vec<PromptNeedItem>,
        pub exports: Vec<PromptExportItem>,
    }

    impl PermissionPrompt {
        pub fn from_decl(decl: &ModuleDecl) -> Self {
            let mut services = Vec::new();
            let mut needs = Vec::new();
            for n in decl.derived_needs() {
                if n.shape == "service" || n.dir == "service" {
                    services.push(PromptServiceItem {
                        kind: n.need.clone(),
                        required: n.required,
                        type_name: n.payload_type.clone(),
                        ceiling: n.ceiling(),
                    });
                } else {
                    needs.push(PromptNeedItem {
                        kind: n.need.clone(),
                        shape: n.shape.clone(),
                        dir: n.dir.clone(),
                        required: n.required,
                        pattern: n.pattern.clone(),
                        payload_type: n.payload_type.clone(),
                        key_type: n.key_type.clone(),
                        reply_type: n.reply_type.clone(),
                        ceiling: n.ceiling(),
                    });
                }
            }
            let exports = decl
                .exports
                .iter()
                .map(|e| PromptExportItem {
                    kind: e.export.clone(),
                    shape: e.shape.clone(),
                    key: e.key.clone(),
                    open: e.open,
                    optional: e.optional,
                    dynamic: e.dynamic,
                    payload_type: e.payload_type.clone(),
                    key_type: e.key_type.clone(),
                    reply_type: e.reply_type.clone(),
                })
                .collect();
            Self {
                module: decl.module.clone(),
                version: decl.version.clone(),
                description: decl.description.clone(),
                memory_soft: decl.memory_soft,
                memory_strict: decl.memory_strict,
                services,
                needs,
                exports,
            }
        }

        pub fn render_text(&self) -> String {
            use std::fmt::Write as _;
            let mut out = String::new();
            let _ = writeln!(&mut out, "Module: {} v{}", self.module, self.version);
            if !self.description.is_empty() {
                let _ = writeln!(&mut out, "Description: {}", self.description);
            }
            let _ = writeln!(
                &mut out,
                "Memory: {} bytes ({})",
                self.memory_soft,
                if self.memory_strict { "strict" } else { "soft" }
            );
            for svc in &self.services {
                let req = if svc.required { "required" } else { "optional" };
                let ceil = svc
                    .ceiling
                    .map(|c| format!(", ceiling <= {}", c.summary()))
                    .unwrap_or_default();
                let ty = if svc.type_name.is_empty() {
                    String::new()
                } else {
                    format!(" [{}]", svc.type_name)
                };
                let _ = writeln!(&mut out, "Service: {}{} ({req}{ceil})", svc.kind, ty);
            }
            for need in &self.needs {
                let req = if need.required { "required" } else { "optional" };
                let pat = need
                    .pattern
                    .as_deref()
                    .map(|p| format!(", pattern `{p}`"))
                    .unwrap_or_default();
                let ceil = need
                    .ceiling
                    .map(|c| format!(", ceiling <= {}", c.summary()))
                    .unwrap_or_default();
                let _ = writeln!(
                    &mut out,
                    "Need: {} {} ({}, type `{}`{}{})",
                    need.dir, need.kind, req, need.payload_type, pat, ceil
                );
            }
            for exp in &self.exports {
                let vis = if exp.open { "open" } else { "gated" };
                let _ = writeln!(
                    &mut out,
                    "Export: {} ({}, {vis}{}, type `{}`)",
                    exp.kind,
                    exp.shape,
                    if exp.optional { ", optional" } else { "" },
                    exp.payload_type
                );
            }
            out
        }
    }

    /// Build a [`PermissionPrompt`] from uninstantiated `.wasm` bytes using `"stroma-decl"` alone.
    pub fn build_permission_prompt(wasm_bytes: &[u8]) -> Result<PermissionPrompt, String> {
        let parsed = read_v2_module(wasm_bytes)?;
        Ok(PermissionPrompt::from_decl(&parsed.decl))
    }
}

#[cfg(feature = "reader")]
pub use reader_impl::*;
