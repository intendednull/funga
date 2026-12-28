//! Strict `stroma-decl` and `wasmparser` pre-compile structural gate tests.
#![allow(clippy::disallowed_macros, clippy::expect_used)]
use funga_stroma_wire::{
    DEFAULT_UNTRUSTED_MEMORY_SOFT, MAX_UNTRUSTED_DECL_BYTES, MAX_UNTRUSTED_DECL_RECORDS, WasmGateLimits,
    append_custom_section, parse_strict, read_v2_module_untrusted, scan_core_wasm, validate_v2_wasm_untrusted,
    validate_wasm_gate,
};

fn minimal_v2_wasm(decl_jsonl: &str) -> Vec<u8> {
    let wat = r#"(module
        (memory (export "memory") 1)
        (global $bump (mut i32) (i32.const 1024))
        (func (export "stroma2_alloc") (param i32) (result i32)
            (local $p i32)
            (local.set $p (global.get $bump))
            (global.set $bump (i32.add (local.get $p) (local.get 0)))
            (local.get $p)
        )
        (func (export "stroma2_in_ptr") (result i32) (i32.const 1024))
        (func (export "stroma2_enter") (param i32 i32) (result i32) (i32.const 0))
        (func (export "stroma2_out_ptr") (result i32) (i32.const 0))
        (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
        (func (export "stroma2_panic_len") (result i32) (i32.const 0))
    )"#;
    let raw = wat::parse_str(wat).expect("valid wat");
    append_custom_section(&raw, "stroma-decl", decl_jsonl.as_bytes())
}

#[test]
fn rejects_component_model_binary() {
    let component = b"\0asm\x0d\x00\x01\x00";
    let limits = WasmGateLimits::untrusted();
    assert!(validate_wasm_gate(component, &limits).is_err());
    assert!(validate_v2_wasm_untrusted(component, &limits).is_err());
}

#[test]
fn rejects_multiple_stroma_decl_sections() {
    let decl = r#"{"module":"m","format":2,"entry":"stroma2_enter"}"#;
    let single = minimal_v2_wasm(decl);
    let doubled = append_custom_section(&single, "stroma-decl", decl.as_bytes());
    let limits = WasmGateLimits::untrusted();
    assert!(validate_wasm_gate(&doubled, &limits).is_err());
    assert!(validate_v2_wasm_untrusted(&doubled, &limits).is_err());
}

#[test]
fn rejects_oversized_decl_and_too_many_records() {
    let huge = format!(
        r#"{{"module":"m","format":2,"entry":"stroma2_enter","description":"{}"}}"#,
        "a".repeat(MAX_UNTRUSTED_DECL_BYTES)
    );
    assert!(parse_strict(&huge, MAX_UNTRUSTED_DECL_BYTES, MAX_UNTRUSTED_DECL_RECORDS).is_err());

    let mut many = String::from("{\"module\":\"m\",\"format\":2,\"entry\":\"stroma2_enter\"}\n");
    for i in 0..MAX_UNTRUSTED_DECL_RECORDS {
        many.push_str(&format!("{{\"export\":\"m/S{i}@1\",\"shape\":\"state\"}}\n"));
    }
    assert!(parse_strict(&many, MAX_UNTRUSTED_DECL_BYTES, MAX_UNTRUSTED_DECL_RECORDS).is_err());
}

#[test]
fn rejects_embedded_nul_in_stroma_decl() {
    let with_nul = "{\"module\":\"m\",\"format\":2,\"entry\":\"stroma2_enter\"}\0";
    assert!(parse_strict(with_nul, MAX_UNTRUSTED_DECL_BYTES, MAX_UNTRUSTED_DECL_RECORDS).is_err());
}

#[test]
fn rejects_duplicate_json_keys_recursively() {
    let dup_top = r#"{"module":"m","module":"evil","format":2,"entry":"stroma2_enter"}"#;
    assert!(parse_strict(dup_top, MAX_UNTRUSTED_DECL_BYTES, MAX_UNTRUSTED_DECL_RECORDS).is_err());

    let dup_nested = concat!(
        "{\"module\":\"m\",\"format\":2,\"entry\":\"stroma2_enter\"}\n",
        "{\"actor\":\"a\",\"params\":[{\"role\":\"in\",\"kind\":\"m/A@1\",\"shape\":\"state\",\"shape\":\"request\"}]}\n"
    );
    assert!(parse_strict(dup_nested, MAX_UNTRUSTED_DECL_BYTES, MAX_UNTRUSTED_DECL_RECORDS).is_err());
}

#[test]
fn rejects_duplicate_export_and_need_records() {
    // Rejects `open: false -> true` escalation via duplicate export row.
    let dup_export = concat!(
        "{\"module\":\"m\",\"format\":2,\"entry\":\"stroma2_enter\"}\n",
        "{\"export\":\"m/S@1\",\"shape\":\"state\",\"open\":false}\n",
        "{\"export\":\"m/S@1\",\"shape\":\"state\",\"open\":true}\n"
    );
    assert!(parse_strict(dup_export, MAX_UNTRUSTED_DECL_BYTES, MAX_UNTRUSTED_DECL_RECORDS).is_err());

    // Rejects `required: true -> false` downgrade and dropped second tighter ceiling.
    let dup_need = concat!(
        "{\"module\":\"m\",\"format\":2,\"entry\":\"stroma2_enter\"}\n",
        "{\"need\":\"other/S@1\",\"shape\":\"state\",\"dir\":\"read\",\"required\":true,\"ceiling_calls\":100,\"ceiling_period_ns\":1000}\n",
        "{\"need\":\"other/S@1\",\"shape\":\"state\",\"dir\":\"read\",\"required\":false,\"ceiling_calls\":1,\"ceiling_period_ns\":1000}\n"
    );
    assert!(parse_strict(dup_need, MAX_UNTRUSTED_DECL_BYTES, MAX_UNTRUSTED_DECL_RECORDS).is_err());

    // Exact 64 KiB `stroma-decl` passes (no off-by-one from trailing newline).
    let prefix = "{\"module\":\"m\",\"format\":2,\"entry\":\"stroma2_enter\",\"description\":\"";
    let suffix = "\"}";
    let pad_len = MAX_UNTRUSTED_DECL_BYTES - prefix.len() - suffix.len();
    let exact = format!("{prefix}{}{suffix}", "x".repeat(pad_len));
    assert_eq!(exact.len(), MAX_UNTRUSTED_DECL_BYTES);
    let wasm = minimal_v2_wasm(&exact);
    let parsed = read_v2_module_untrusted(&wasm, &WasmGateLimits::untrusted()).expect("exact 64 KiB decl must succeed");
    assert_eq!(parsed.decl.module(), "m");
    assert_eq!(DEFAULT_UNTRUSTED_MEMORY_SOFT, 16 << 20);
}

#[test]
fn rejects_structural_compile_bombs() {
    let mut tight = WasmGateLimits::untrusted();
    tight.max_functions = 6;
    tight.max_locals_per_function = 4;
    tight.max_function_body_bytes = 64;
    tight.max_br_table_targets = 3;
    tight.max_tables = 1;
    tight.max_memories = 1;
    tight.max_data_segments = 1;
    tight.max_element_segments = 1;
    tight.max_expanded_data_bytes = 16;
    tight.max_custom_section_bytes = 128;

    let decl = r#"{"module":"m","format":2,"entry":"stroma2_enter"}"#;
    let ok = minimal_v2_wasm(decl);
    assert!(validate_wasm_gate(&ok, &tight).is_ok());

    // Too many locals
    let many_locals = wat::parse_str(r#"(module (func (local i32 i32 i32 i32 i32)))"#).expect("wat");
    assert!(validate_wasm_gate(&many_locals, &tight).is_err());

    // Too many br_table targets
    let br_bomb = wat::parse_str(
        r#"(module (func (block (block (block (block (block
            (br_table 0 1 2 3 4 (i32.const 0)))))))))"#,
    )
    .expect("wat");
    assert!(validate_wasm_gate(&br_bomb, &tight).is_err());

    // Too many expanded data bytes
    let data_bomb = wat::parse_str(r#"(module (memory 1) (data (i32.const 0) "0123456789abcdefX"))"#).expect("wat");
    assert!(validate_wasm_gate(&data_bomb, &tight).is_err());

    // Too many custom section bytes + scan_core_wasm doesn't clone non-decl custom section
    let base_custom = scan_core_wasm(&ok).expect("base scan").total_custom_section_bytes;
    let with_junk = append_custom_section(&ok, "arbitrary", &vec![0u8; 256]);
    assert!(validate_wasm_gate(&with_junk, &tight).is_err());
    let scan = scan_core_wasm(&with_junk).expect("scan succeeds");
    assert!(!scan.custom_sections.iter().any(|(n, _)| n == "arbitrary"));
    assert_eq!(scan.total_custom_section_bytes, base_custom + "arbitrary".len() + 256);

    // Too many tables
    let multi_table = wat::parse_str(r#"(module (table 1 funcref) (table 1 funcref))"#).expect("wat");
    assert!(validate_wasm_gate(&multi_table, &tight).is_err());

    // Too many memories
    let multi_mem = wat::parse_str(r#"(module (memory 1) (memory 1))"#).expect("wat");
    assert!(validate_wasm_gate(&multi_mem, &tight).is_err());

    // Oversized table initial size
    let mut big_tbl_lim = WasmGateLimits::untrusted();
    big_tbl_lim.max_table_elements = 16;
    let big_tbl = wat::parse_str(r#"(module (table 32 funcref))"#).expect("wat");
    assert!(validate_wasm_gate(&big_tbl, &big_tbl_lim).is_err());

    // Oversized table declared maximum
    let big_tbl_max = wat::parse_str(r#"(module (table 1 32 funcref))"#).expect("wat");
    assert!(validate_wasm_gate(&big_tbl_max, &big_tbl_lim).is_err());

    // Start section forbidden
    let with_start = wat::parse_str(r#"(module (func $s) (start $s))"#).expect("wat");
    assert!(
        validate_wasm_gate(&with_start, &WasmGateLimits::untrusted()).is_err(),
        "WASM start section must be rejected by validate_wasm_gate"
    );

    // Element total item count capped
    let mut elem_lim = WasmGateLimits::untrusted();
    elem_lim.max_table_elements = 4;
    let elem_bomb =
        wat::parse_str(r#"(module (table 4 funcref) (func $f) (elem (i32.const 0) $f $f $f $f $f))"#).expect("wat");
    assert!(
        validate_wasm_gate(&elem_bomb, &elem_lim).is_err(),
        "total element items > max_table_elements must be rejected"
    );

    // Custom section name bytes included in cap
    let mut name_lim = WasmGateLimits::untrusted();
    name_lim.max_custom_section_bytes = 64;
    let long_name = "n".repeat(70);
    let long_name_wasm = append_custom_section(&ok, &long_name, b"");
    assert!(
        validate_wasm_gate(&long_name_wasm, &name_lim).is_err(),
        "custom section name bytes must count toward max_custom_section_bytes"
    );
}

#[test]
fn rejects_unknown_and_conflicting_keys_in_strict_decl() {
    let unknown_head = r#"{"module":"m","format":2,"entry":"stroma2_enter","bogus":123}"#;
    assert!(
        parse_strict(unknown_head, MAX_UNTRUSTED_DECL_BYTES, MAX_UNTRUSTED_DECL_RECORDS).is_err(),
        "unknown field on module header must be rejected"
    );
    let conflicting = r#"{"module":"m","format":2,"entry":"stroma2_enter","export":"m/X@1"}"#;
    assert!(
        parse_strict(conflicting, MAX_UNTRUSTED_DECL_BYTES, MAX_UNTRUSTED_DECL_RECORDS).is_err(),
        "conflicting export field on module header must be rejected"
    );
    let unknown_export = concat!(
        "{\"module\":\"m\",\"format\":2,\"entry\":\"stroma2_enter\"}\n",
        "{\"export\":\"m/S@1\",\"shape\":\"state\",\"extra\":true}\n"
    );
    assert!(
        parse_strict(unknown_export, MAX_UNTRUSTED_DECL_BYTES, MAX_UNTRUSTED_DECL_RECORDS).is_err(),
        "unknown field on export record must be rejected"
    );
}

#[test]
fn read_v2_module_untrusted_checks_plain_clock_sentinel() {
    let wat = r#"(module
        (memory (export "memory") 1)
        (func (export "stroma2_alloc") (param i32) (result i32) (i32.const 0))
        (func (export "stroma2_in_ptr") (result i32) (i32.const 0))
        (func (export "stroma2_enter") (param i32 i32) (result i32) (i32.const 0))
        (func (export "stroma2_out_ptr") (result i32) (i32.const 0))
        (func (export "stroma2_panic_ptr") (result i32) (i32.const 0))
        (func (export "stroma2_panic_len") (result i32) (i32.const 0))
        (func (export "stroma2_uses_plain_clock") (result i32) (i32.const 1))
    )"#;
    let raw = wat::parse_str(wat).expect("valid wat");
    let decl = r#"{"module":"clk","format":2,"entry":"stroma2_enter"}"#;
    let wasm = append_custom_section(&raw, "stroma-decl", decl.as_bytes());
    assert!(
        read_v2_module_untrusted(&wasm, &WasmGateLimits::untrusted()).is_err(),
        "read_v2_module_untrusted must reject stroma2_uses_plain_clock without required core/Now@1"
    );
}
