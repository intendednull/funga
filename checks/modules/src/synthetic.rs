//! WebAssembly modules put together byte by byte: for what no module written against the library would do.

use funga_stroma::v2_wire::{
    OPEN_FLAG_DECLARE, OPEN_FLAG_DYNAMIC_INSTANCE, OPEN_FLAG_PRIVATE, OpenSlotOp, OutboxWriter, RawProbeReq,
    SHAPE_REQUEST, SHAPE_STATE,
};
use funga_stroma_host::decl::{DECL_SECTION_V2, append_custom_section};

// Core WebAssembly module builders

fn put_uleb(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let mut b = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            b |= 0x80;
        }
        out.push(b);
        if v == 0 {
            break;
        }
    }
}

fn put_sleb(out: &mut Vec<u8>, mut v: i64) {
    loop {
        let mut b = (v & 0x7f) as u8;
        v >>= 7;
        let done = (v == 0 && (b & 0x40) == 0) || (v == -1 && (b & 0x40) != 0);
        if !done {
            b |= 0x80;
        }
        out.push(b);
        if done {
            break;
        }
    }
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    put_uleb(out, s.len() as u64);
    out.extend_from_slice(s.as_bytes());
}

fn put_section(out: &mut Vec<u8>, id: u8, body: &[u8]) {
    out.push(id);
    put_uleb(out, body.len() as u64);
    out.extend_from_slice(body);
}

fn put_vec_body(out: &mut Vec<u8>, body: &[u8]) {
    put_uleb(out, body.len() as u64);
    out.extend_from_slice(body);
}

enum SynthEnter {
    /// Infinite CPU spin loop `(loop (br 0))`.
    Spin,
    /// The same loop in the module's start function, which runs when it is instantiated.
    SpinAtStart,
    /// On call 1 (`global 0 == 0 -> 1`) return `outbox.len()`; on later calls return `0`.
    OutboxOnce(Vec<u8>),
    /// On call 1 (`global 0 == 0 -> 1`) return `outbox.len()`; on call 2 execute `unreachable`.
    OutboxOnceThenTrap(Vec<u8>),
    /// Plain-clock user: traps (`unreachable`) if `EntryHeader.flags` bit 0 (`ENTRY_FLAG_HAS_CLOCK`)
    /// at `in_ptr + 4` is `0`, otherwise returns an outbox that notes the use of the clock.
    RequireClockInEntry,
    /// Random-bytes user: on call 1 returns `outbox` requesting `RandomBytes(16)`; on call 2
    /// checks the `AsyncReply::Call` status byte inside `Entry` and traps (`unreachable`) if the
    /// reply status is `REPLY_STATUS_CALL_ERR` (`2`).
    RequireRandomBytesReply(Vec<u8>),
}

/// Emit a valid, zero-import, `i32`-only WebAssembly binary with a custom `"stroma-decl"` section.
///
/// Linear memory layout (min 1 page = 65,536 B):
/// - `0..outbox.len()` — static `Outbox` bytes (`stroma2_out_ptr() -> 0`)
/// - `16384..65536`    — `Entry` input buffer (`stroma2_alloc(_) -> 16384`, `stroma2_in_ptr() -> 16384`)
fn emit_v2_synth_wasm(decl_ndjson: &str, uses_plain_clock: bool, enter: SynthEnter) -> Vec<u8> {
    let mut m = b"\0asm\x01\x00\x00\x00".to_vec();

    // Type section:
    //   type 0 = (i32) -> (i32)       [stroma2_alloc]
    //   type 1 = () -> (i32)          [stroma2_in_ptr, stroma2_out_ptr, stroma2_panic_ptr, stroma2_panic_len, opt stroma2_uses_plain_clock]
    //   type 2 = (i32, i32) -> (i32)  [stroma2_enter]
    //   type 3 = () -> ()             [opt start function]
    let at_start = matches!(enter, SynthEnter::SpinAtStart);
    let mut ty = vec![
        if at_start { 0x04 } else { 0x03 },
        0x60,
        0x01,
        0x7f,
        0x01,
        0x7f,
        0x60,
        0x00,
        0x01,
        0x7f,
        0x60,
        0x02,
        0x7f,
        0x7f,
        0x01,
        0x7f,
    ];
    if at_start {
        ty.extend_from_slice(&[0x60, 0x00, 0x00]);
    }
    put_section(&mut m, 1, &ty);

    // Function section:
    //   0: stroma2_alloc (type 0)
    //   1: stroma2_in_ptr (type 1)
    //   2: stroma2_out_ptr (type 1)
    //   3: stroma2_panic_ptr (type 1)
    //   4: stroma2_panic_len (type 1)
    //   5: stroma2_enter (type 2)
    //   6 (opt): stroma2_uses_plain_clock (type 1)
    let mut funcs = vec![0x00, 0x01, 0x01, 0x01, 0x01, 0x02];
    if uses_plain_clock {
        funcs.push(0x01);
    }
    // The last function, if there is one.
    let start_index = funcs.len() as u64;
    if at_start {
        funcs.push(0x03);
    }
    let mut fsec = Vec::with_capacity(1 + funcs.len());
    put_uleb(&mut fsec, funcs.len() as u64);
    fsec.extend_from_slice(&funcs);
    put_section(&mut m, 3, &fsec);

    // Memory section: 1 memory, min 1 page
    put_section(&mut m, 5, &[0x01, 0x00, 0x01]);

    // Global section: global 0 = (mut i32) 0 (`enter_count`)
    put_section(&mut m, 6, &[0x01, 0x7f, 0x01, 0x41, 0x00, 0x0b]);

    // Export section:
    let exp_count = if uses_plain_clock { 8u64 } else { 7u64 };
    let mut exp = Vec::new();
    put_uleb(&mut exp, exp_count);
    put_str(&mut exp, "memory");
    exp.extend_from_slice(&[0x02, 0x00]);
    for (idx, fname) in [
        (0u8, "stroma2_alloc"),
        (1u8, "stroma2_in_ptr"),
        (2u8, "stroma2_out_ptr"),
        (3u8, "stroma2_panic_ptr"),
        (4u8, "stroma2_panic_len"),
        (5u8, "stroma2_enter"),
    ] {
        put_str(&mut exp, fname);
        exp.extend_from_slice(&[0x00, idx]);
    }
    if uses_plain_clock {
        put_str(&mut exp, "stroma2_uses_plain_clock");
        exp.extend_from_slice(&[0x00, 6]);
    }
    put_section(&mut m, 7, &exp);

    if at_start {
        let mut start = Vec::new();
        put_uleb(&mut start, start_index);
        put_section(&mut m, 8, &start);
    }

    let (enter_body, data_blob): (Vec<u8>, Vec<u8>) = match enter {
        SynthEnter::Spin => (
            // 0 locals; (loop (br 0)); i32.const 0; end
            vec![0x00, 0x03, 0x40, 0x0c, 0x00, 0x0b, 0x41, 0x00, 0x0b],
            Vec::new(),
        ),
        SynthEnter::SpinAtStart => (vec![0x00, 0x41, 0x00, 0x0b], Vec::new()), // i32.const 0
        SynthEnter::OutboxOnce(outbox) => {
            let mut b = vec![0x00]; // 0 locals
            b.extend_from_slice(&[0x23, 0x00]); // global.get 0
            b.push(0x45); // i32.eqz
            b.extend_from_slice(&[0x04, 0x7f]); // if (result i32)
            b.extend_from_slice(&[0x41, 0x01, 0x24, 0x00]); // global.set 0 = 1
            b.push(0x41);
            put_sleb(&mut b, outbox.len() as i64);
            b.push(0x05); // else
            b.extend_from_slice(&[0x41, 0x00]);
            b.push(0x0b); // end if
            b.push(0x0b); // end func
            (b, outbox)
        }
        SynthEnter::OutboxOnceThenTrap(outbox) => {
            let mut b = vec![0x00];
            b.extend_from_slice(&[0x23, 0x00]); // global.get 0
            b.push(0x45); // i32.eqz
            b.extend_from_slice(&[0x04, 0x7f]); // if (result i32)
            b.extend_from_slice(&[0x41, 0x01, 0x24, 0x00]); // global.set 0 = 1
            b.push(0x41);
            put_sleb(&mut b, outbox.len() as i64);
            b.push(0x05); // else
            b.push(0x00); // unreachable (trap)
            b.push(0x0b); // end if
            b.push(0x0b); // end func
            (b, outbox)
        }
        SynthEnter::RequireClockInEntry => {
            // Entry starts with 4-byte ENTRY_MAGIC, followed by `flags: u32` at `in_ptr + 4`
            // where bit 0 (`0x01` = ENTRY_FLAG_HAS_CLOCK) is set iff `EntryHeader.clock.is_some()`.
            // Check `(i32.load8_u offset=4 (local.get 0)) & 0x01 == 0 -> unreachable`, else emit
            // `OP_NOTE_CLOCK_USED(1)` so rate-limited `core/Now@1` grants record the clock use.
            let mut ob = funga_stroma::v2_wire::OutboxWriter::new();
            ob.write_note_clock_used(1);
            let outbox = ob.finish().to_vec();
            let mut b = vec![
                0x00, // 0 locals
                0x20, 0x00, // local.get 0 (in_ptr)
                0x2d, 0x00, 0x04, // i32.load8_u align=0 offset=4
                0x41, 0x01, // i32.const 1 (ENTRY_FLAG_HAS_CLOCK)
                0x71, // i32.and
                0x45, // i32.eqz
                0x04, 0x40, // if void (no clock in Entry)
                0x00, //   unreachable
                0x0b, // end if
                0x41, // i32.const outbox.len()
            ];
            put_sleb(&mut b, outbox.len() as i64);
            b.push(0x0b); // end func
            (b, outbox)
        }
        SynthEnter::RequireRandomBytesReply(outbox) => {
            // Call 1 (`global 0 == 0`): set `global 0 = 1` and emit `outbox` (`OP_RANDOM_BYTES(len=16)`).
            // Call 2 (`DeliverRepliesEntry`): scan backward from `end_ptr = in_ptr + in_len` so the
            // check does not depend on header length (clock or updates present). With empty
            // `cancelled_actors` (4 zero bytes at `end_ptr - 4`) and a 16-byte `Ok` reply:
            // `end_ptr - 20..end_ptr - 4` holds the 16 random bytes, `end_ptr - 24` holds `16u32`,
            // and `end_ptr - 25` holds `status` (`0` = `REPLY_STATUS_OK`, `2` = `REPLY_STATUS_CALL_ERR`).
            // Trap if `in_len < 25` or `status != 0`.
            let mut b = vec![0x01, 0x01, 0x7f]; // 1 i32 local (local 2 = end_ptr)
            b.extend_from_slice(&[0x23, 0x00]); // global.get 0
            b.push(0x45); // i32.eqz
            b.extend_from_slice(&[0x04, 0x7f]); // if (result i32)
            b.extend_from_slice(&[0x41, 0x01, 0x24, 0x00]); // global.set 0 = 1
            b.push(0x41);
            put_sleb(&mut b, outbox.len() as i64);
            b.push(0x05); // else (call 2: DeliverReplies)
            // local 2 = in_ptr + in_len
            b.extend_from_slice(&[0x20, 0x00, 0x20, 0x01, 0x6a, 0x21, 0x02]);
            // if in_len < 25 -> unreachable
            b.extend_from_slice(&[0x20, 0x01, 0x41, 0x19, 0x49, 0x04, 0x40, 0x00, 0x0b]);
            // if load8_u(end_ptr - 25) != 0 -> unreachable
            b.extend_from_slice(&[
                0x20, 0x02, 0x41, 0x19, 0x6b, // end_ptr - 25
                0x2d, 0x00, 0x00, // i32.load8_u
                0x04, 0x40, 0x00, 0x0b, // if != 0 { unreachable }
            ]);
            b.extend_from_slice(&[0x41, 0x00]);
            b.push(0x0b); // end if
            b.push(0x0b); // end func
            (b, outbox)
        }
    };

    // Code section:
    //   0: stroma2_alloc     -> i32.const 16384 (0x80 0x80 0x01)
    //   1: stroma2_in_ptr    -> i32.const 16384
    //   2: stroma2_out_ptr   -> i32.const 0
    //   3: stroma2_panic_ptr -> i32.const 0
    //   4: stroma2_panic_len -> i32.const 0
    //   5: stroma2_enter     -> enter_body
    //   6 (opt): stroma2_uses_plain_clock -> i32.const 1
    let mut code = Vec::new();
    put_uleb(&mut code, funcs.len() as u64);
    put_vec_body(&mut code, &[0x00, 0x41, 0x80, 0x80, 0x01, 0x0b]); // 16384
    put_vec_body(&mut code, &[0x00, 0x41, 0x80, 0x80, 0x01, 0x0b]); // 16384
    put_vec_body(&mut code, &[0x00, 0x41, 0x00, 0x0b]); // 0
    put_vec_body(&mut code, &[0x00, 0x41, 0x00, 0x0b]); // 0
    put_vec_body(&mut code, &[0x00, 0x41, 0x00, 0x0b]); // 0
    put_vec_body(&mut code, &enter_body);
    if uses_plain_clock {
        put_vec_body(&mut code, &[0x00, 0x41, 0x01, 0x0b]); // 1
    }
    if at_start {
        put_vec_body(&mut code, &[0x00, 0x03, 0x40, 0x0c, 0x00, 0x0b, 0x0b]); // (loop (br 0))
    }
    put_section(&mut m, 10, &code);

    if !data_blob.is_empty() {
        let mut data = vec![0x01, 0x00, 0x41, 0x00, 0x0b];
        put_uleb(&mut data, data_blob.len() as u64);
        data.extend_from_slice(&data_blob);
        put_section(&mut m, 11, &data);
    }

    append_custom_section(&m, DECL_SECTION_V2, decl_ndjson.as_bytes())
}

fn map_legacy_open_flags(legacy_flags: u8, is_dynamic_export: bool) -> u32 {
    let mut f = match legacy_flags {
        1 => OPEN_FLAG_DECLARE | OPEN_FLAG_PRIVATE,
        4 | 8 => OPEN_FLAG_DECLARE,
        _ => 0,
    };
    if is_dynamic_export && (f & OPEN_FLAG_DECLARE) != 0 {
        f |= OPEN_FLAG_DYNAMIC_INSTANCE;
    }
    f
}

/// Build a minimal WebAssembly module whose `stroma2_enter` executes an infinite CPU spin
/// loop `(loop (br 0))`. No host imports and no slots.
pub fn build_spinner_wasm(name: &str) -> Vec<u8> {
    let decl = format!("{{\"module\":\"{name}\"}}\n");
    emit_v2_synth_wasm(&decl, false, SynthEnter::Spin)
}

/// The same with the loop in its start function: it never gets as far as being instantiated.
pub fn build_start_spinner_wasm(name: &str) -> Vec<u8> {
    let decl = format!("{{\"module\":\"{name}\"}}\n");
    emit_v2_synth_wasm(&decl, false, SynthEnter::SpinAtStart)
}

/// Build a module declaring `export_kind` (`key = export_key`) and attempting to open it
/// with `OPEN_FLAG_DECLARE` during `Init`, to test native-slot hijack refusal.
pub fn build_hijack_wasm(name: &str, export_kind: &str, export_key: &str) -> Vec<u8> {
    let mut ow = OutboxWriter::new();
    ow.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind: export_kind,
        shape: SHAPE_REQUEST,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    let outbox = ow.finish().to_vec();
    let decl = format!(
        "{{\"module\":\"{name}\"}}\n{{\"export\":\"{export_kind}\",\"shape\":\"request\",\"key\":\"{export_key}\",\"open\":false}}\n"
    );
    emit_v2_synth_wasm(&decl, false, SynthEnter::OutboxOnce(outbox))
}

/// Build a module declaring required `core/RandomBytes@1` and requesting 16 random bytes
/// via `OP_RANDOM_BYTES` during `Init`, trapping if the reply is refused.
pub fn build_random_user_wasm(name: &str) -> Vec<u8> {
    let mut ow = OutboxWriter::new();
    ow.write_random_bytes(0, 1, 16);
    let outbox = ow.finish().to_vec();
    let decl = format!(
        "{{\"module\":\"{name}\"}}\n{{\"need\":\"core/RandomBytes@1\",\"shape\":\"service\",\"dir\":\"service\",\"required\":true}}\n"
    );
    emit_v2_synth_wasm(&decl, false, SynthEnter::RequireRandomBytesReply(outbox))
}

/// Build a module that omits `core/RandomBytes@1` from `"stroma-decl"` and requests 16
/// random bytes via `OP_RANDOM_BYTES` during `Init`, to test undeclared service refusal.
pub fn build_undeclared_random_user_wasm(name: &str) -> Vec<u8> {
    let mut ow = OutboxWriter::new();
    ow.write_random_bytes(0, 1, 16);
    let outbox = ow.finish().to_vec();
    let decl = format!("{{\"module\":\"{name}\"}}\n");
    emit_v2_synth_wasm(&decl, false, SynthEnter::OutboxOnce(outbox))
}

/// Build a module exporting `stroma2_uses_plain_clock` and declaring required `core/Now@1`.
pub fn build_time_user_wasm(name: &str) -> Vec<u8> {
    build_clock_user_wasm_inner(name, Some(true))
}

/// Build a module exporting `stroma2_uses_plain_clock` without declaring `core/Now@1`.
pub fn build_undeclared_time_user_wasm(name: &str) -> Vec<u8> {
    build_clock_user_wasm_inner(name, None)
}

/// Build a module exporting `stroma2_uses_plain_clock` and declaring `core/Now@1` with `required`.
pub fn build_single_clock_import_wasm(name: &str, _imp_name: &str, required: bool) -> Vec<u8> {
    build_clock_user_wasm_inner(name, Some(required))
}

fn build_clock_user_wasm_inner(name: &str, required: Option<bool>) -> Vec<u8> {
    let decl = match required {
        Some(req) => format!(
            "{{\"module\":\"{name}\"}}\n{{\"need\":\"core/Now@1\",\"shape\":\"service\",\"dir\":\"service\",\"required\":{req}}}\n"
        ),
        None => format!("{{\"module\":\"{name}\"}}\n"),
    };
    emit_v2_synth_wasm(&decl, true, SynthEnter::RequireClockInEntry)
}

/// Build a module without `stroma2_uses_plain_clock` and without declaring `core/Now@1`
/// that traps if `EntryHeader.clock` is absent, to check that an ungranted module without
/// the sentinel receives no clock in its entry header.
pub fn build_no_sentinel_clock_probe_wasm(name: &str) -> Vec<u8> {
    let decl = format!("{{\"module\":\"{name}\"}}\n");
    emit_v2_synth_wasm(&decl, false, SynthEnter::RequireClockInEntry)
}

/// Build a module declaring no exports in `stroma-decl` (so `Host::load` succeeds) and
/// attempting during `Init` via `RawProbeReq::Batch` to open every kind in `target_kinds`
/// with `OPEN_FLAG_DECLARE` as both state (`0`) and request (`2`).
pub fn build_runtime_hijack_wasm(name: &str, target_kinds: &[&str]) -> Vec<u8> {
    let mut reqs = Vec::with_capacity(target_kinds.len() * 2);
    for &k in target_kinds {
        for shape in [SHAPE_STATE, SHAPE_REQUEST] {
            reqs.push(RawProbeReq::OpenSlot {
                kind: k.to_string(),
                shape,
                ns: Vec::new(),
                key: Vec::new(),
                flags: OPEN_FLAG_DECLARE,
                shape_fp: 0,
            });
        }
    }
    let mut ow = OutboxWriter::new();
    ow.write_raw_probe(0, 1, &RawProbeReq::Batch(reqs));
    let outbox = ow.finish().to_vec();
    let decl = format!("{{\"module\":\"{name}\"}}\n");
    emit_v2_synth_wasm(&decl, false, SynthEnter::OutboxOnce(outbox))
}

/// Build a deeply nested WebAssembly component (`depth` nested section-1 headers) so
/// `decl::extract` returns `Err` without overflowing the stack.
pub fn build_deeply_nested_component(depth: usize) -> Vec<u8> {
    let inner = b"\0asm\x01\x00\x00\x00";
    let mut lens = Vec::with_capacity(depth);
    let mut cur = inner.len() as u64;
    let mut leb_tmp = Vec::with_capacity(10);
    for _ in 0..depth {
        lens.push(cur);
        leb_tmp.clear();
        put_uleb(&mut leb_tmp, cur);
        cur += 8 + 1 + leb_tmp.len() as u64;
    }
    let mut out = Vec::with_capacity(cur as usize);
    for &len in lens.iter().rev() {
        out.extend_from_slice(b"\0asm\x0d\x00\x01\x00");
        out.push(1);
        put_uleb(&mut out, len);
    }
    out.extend_from_slice(inner);
    out
}

/// Build a minimal WebAssembly module with custom `stroma-decl` NDJSON and an explicit list
/// of `(kind, shape, key_bytes, flags)` slot opens inside `Init` (via `RawProbeReq::Batch`
/// so individual open refusals do not abort the batch before the declared-vs-actual check runs).
pub fn build_opening_wasm(decl_ndjson: &str, opens: &[(&str, u8, &[u8], u8)]) -> Vec<u8> {
    if opens.is_empty() {
        return emit_v2_synth_wasm(decl_ndjson, false, SynthEnter::OutboxOnce(Vec::new()));
    }
    let parsed_decl = funga_stroma_host::decl::parse(decl_ndjson).ok();
    let mut reqs = Vec::with_capacity(opens.len());
    for &(kind, shape, key, legacy_flags) in opens {
        let is_dyn = parsed_decl
            .as_ref()
            .is_some_and(|d| d.exports().iter().any(|e| e.export() == kind && e.dynamic()));
        let flags = map_legacy_open_flags(legacy_flags, is_dyn);
        reqs.push(RawProbeReq::OpenSlot {
            kind: kind.to_string(),
            shape,
            ns: Vec::new(),
            key: key.to_vec(),
            flags,
            shape_fp: 0,
        });
    }
    let mut ow = OutboxWriter::new();
    ow.write_raw_probe(0, 1, &RawProbeReq::Batch(reqs));
    let outbox = ow.finish().to_vec();
    emit_v2_synth_wasm(decl_ndjson, false, SynthEnter::OutboxOnce(outbox))
}

/// Like [`build_opening_wasm`], except slot opens are emitted directly via `OP_OPEN_SLOT` so
/// `Init` fails immediately if any slot open is refused.
pub fn build_strictly_opening_wasm(decl_ndjson: &str, opens: &[(&str, u8, &[u8], u8)]) -> Vec<u8> {
    let parsed_decl = funga_stroma_host::decl::parse(decl_ndjson).ok();
    let mut ow = OutboxWriter::new();
    for (idx, &(kind, shape, key, legacy_flags)) in opens.iter().enumerate() {
        let is_dyn = parsed_decl
            .as_ref()
            .is_some_and(|d| d.exports().iter().any(|e| e.export() == kind && e.dynamic()));
        let flags = map_legacy_open_flags(legacy_flags, is_dyn);
        let handle = (idx as u32).saturating_add(1);
        ow.write_open_slot(&OpenSlotOp {
            handle,
            kind,
            shape,
            ns: &[],
            key,
            flags,
            shape_fp: 0,
        });
    }
    let outbox = ow.finish().to_vec();
    emit_v2_synth_wasm(decl_ndjson, false, SynthEnter::OutboxOnce(outbox))
}

/// Failure mode for [`build_failed_init_publish_wasm`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailedInitMode {
    /// Open exported state slot and stage an initial publish, then trap via `unreachable`.
    InitStateThenTrap,
    /// Open exported state slot and stage both `init_only` and regular `publish`, then trap.
    NestedTxnCommitThenTrap,
    /// Open exported state slot and stage an initial publish, then halt failed cleanly.
    InitStateThenSetupError,
    /// Healthy control: open exported state slot, publish `payload`, and finish `Init`.
    InitStateThenReady,
}

/// Build a WebAssembly module whose `Init` opens an exported state slot, attempts to
/// publish `payload`, and then fails per `mode` (trap, double-publish then trap, or setup error).
pub fn build_failed_init_publish_wasm(decl_ndjson: &str, kind: &str, payload: &[u8], mode: FailedInitMode) -> Vec<u8> {
    let mut ow = OutboxWriter::new();
    ow.write_open_slot(&OpenSlotOp {
        handle: 1,
        kind,
        shape: SHAPE_STATE,
        ns: &[],
        key: &[],
        flags: OPEN_FLAG_DECLARE,
        shape_fp: 0,
    });
    ow.write_publish_raw(0, 1, true, payload);
    if mode == FailedInitMode::NestedTxnCommitThenTrap {
        ow.write_publish_raw(0, 1, false, payload);
    }
    match mode {
        FailedInitMode::InitStateThenTrap | FailedInitMode::NestedTxnCommitThenTrap => {
            // Trigger a round-trip into `DeliverReplies` while still in `Init` so `PendingTurn(0)`
            // holds the staged publishes when call 2 executes `unreachable`.
            ow.write_raw_probe(0, 1, &RawProbeReq::ReadSlot { raw: 1 });
            let outbox = ow.finish().to_vec();
            emit_v2_synth_wasm(decl_ndjson, false, SynthEnter::OutboxOnceThenTrap(outbox))
        }
        FailedInitMode::InitStateThenSetupError => {
            ow.write_halt_failed("failed after init_state");
            let outbox = ow.finish().to_vec();
            emit_v2_synth_wasm(decl_ndjson, false, SynthEnter::OutboxOnce(outbox))
        }
        FailedInitMode::InitStateThenReady => {
            ow.write_record_export(kind, kind, "state", 1);
            let outbox = ow.finish().to_vec();
            emit_v2_synth_wasm(decl_ndjson, false, SynthEnter::OutboxOnce(outbox))
        }
    }
}

/// Build a WebAssembly binary with an import (`imp_mod.imp_field`), valid `stroma2_*`
/// exports, and `"stroma-decl"`, to test import refusal.
pub fn build_v2_with_illegal_import_wasm(name: &str, imp_mod: &str, imp_field: &str) -> Vec<u8> {
    let mut m = b"\0asm\x01\x00\x00\x00".to_vec();
    let ty = [
        0x03, 0x60, 0x01, 0x7f, 0x01, 0x7f, 0x60, 0x00, 0x01, 0x7f, 0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7f,
    ];
    put_section(&mut m, 1, &ty);

    let mut imp = vec![0x01];
    put_str(&mut imp, imp_mod);
    put_str(&mut imp, imp_field);
    imp.extend_from_slice(&[0x00, 0x01]);
    put_section(&mut m, 2, &imp);

    put_section(&mut m, 3, &[0x06, 0x00, 0x01, 0x01, 0x01, 0x01, 0x02]);
    put_section(&mut m, 5, &[0x01, 0x00, 0x01]);

    let mut exp = vec![0x07];
    put_str(&mut exp, "memory");
    exp.extend_from_slice(&[0x02, 0x00]);
    for (idx, fname) in [
        (1u8, "stroma2_alloc"),
        (2u8, "stroma2_in_ptr"),
        (3u8, "stroma2_out_ptr"),
        (4u8, "stroma2_panic_ptr"),
        (5u8, "stroma2_panic_len"),
        (6u8, "stroma2_enter"),
    ] {
        put_str(&mut exp, fname);
        exp.extend_from_slice(&[0x00, idx]);
    }
    put_section(&mut m, 7, &exp);

    let mut code = vec![0x06];
    for _ in 0..6 {
        put_vec_body(&mut code, &[0x00, 0x41, 0x00, 0x0b]);
    }
    put_section(&mut m, 10, &code);

    let decl = format!("{{\"module\":\"{name}\"}}\n");
    append_custom_section(&m, DECL_SECTION_V2, decl.as_bytes())
}

/// Build a WebAssembly binary that exports an extra function taking and returning `i64`,
/// to test export type refusal.
pub fn build_v2_with_i64_export_wasm(name: &str, bad_export_name: &str) -> Vec<u8> {
    let mut m = b"\0asm\x01\x00\x00\x00".to_vec();
    // Types: 0=(i32)->(i32), 1=()->(i32), 2=(i32,i32)->(i32), 3=(i64)->(i64)
    let ty = [
        0x04, 0x60, 0x01, 0x7f, 0x01, 0x7f, 0x60, 0x00, 0x01, 0x7f, 0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7f, 0x60, 0x01,
        0x7e, 0x01, 0x7e,
    ];
    put_section(&mut m, 1, &ty);
    put_section(&mut m, 3, &[0x07, 0x00, 0x01, 0x01, 0x01, 0x01, 0x02, 0x03]);
    put_section(&mut m, 5, &[0x01, 0x00, 0x01]);
    let mut exp = vec![0x08];
    put_str(&mut exp, "memory");
    exp.extend_from_slice(&[0x02, 0x00]);
    for (idx, fname) in [
        (0u8, "stroma2_alloc"),
        (1u8, "stroma2_in_ptr"),
        (2u8, "stroma2_out_ptr"),
        (3u8, "stroma2_panic_ptr"),
        (4u8, "stroma2_panic_len"),
        (5u8, "stroma2_enter"),
        (6u8, bad_export_name),
    ] {
        put_str(&mut exp, fname);
        exp.extend_from_slice(&[0x00, idx]);
    }
    put_section(&mut m, 7, &exp);
    let mut code = vec![0x07];
    for _ in 0..6 {
        put_vec_body(&mut code, &[0x00, 0x41, 0x00, 0x0b]);
    }
    put_vec_body(&mut code, &[0x00, 0x20, 0x00, 0x0b]); // return i64 param 0
    put_section(&mut m, 10, &code);
    let decl = format!("{{\"module\":\"{name}\"}}\n");
    append_custom_section(&m, DECL_SECTION_V2, decl.as_bytes())
}

/// Build a valid zero-import, `i32`-only WebAssembly binary carrying `decl_ndjson` in `"stroma-decl"`.
pub fn build_minimal_v2_wasm_with_decl(decl_ndjson: &str) -> Vec<u8> {
    emit_v2_synth_wasm(decl_ndjson, false, SynthEnter::OutboxOnce(Vec::new()))
}
