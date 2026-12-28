//! Module binary surface validation: zero WebAssembly imports, v1/hybrid refusal, zero-`i64`
//! exports, permission prompts, pattern needs, rate ceilings, differential scanner fuzzing
//! against `wasmparser`, memory-cap rewriting, and entry-header clock omission.

use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::decl::{DeclCeiling, build_permission_prompt, parse, read_v2_module};
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{Host, LoadOpts, ModStatus};
use funga_stroma_host::perm::{Ask, Decision, Dir, Grants, Policy, RateLimit};
use funga_stroma_host::wt::{WtConfig, try_engine};
use module_tests::wasm_dir;
use proptest::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;
use wasmparser::{ExternalKind, Payload, ValType};

const W_I32: u8 = 0x7f;
const W_I64: u8 = 0x7e;

#[derive(Clone)]
enum RawWasmImport {
    Func {
        module: &'static str,
        field: &'static str,
        params: Vec<u8>,
        results: Vec<u8>,
    },
    Memory {
        module: &'static str,
        field: &'static str,
        min: u32,
        max: Option<u32>,
    },
    Global {
        module: &'static str,
        field: &'static str,
        valtype: u8,
        mutable: bool,
    },
    Table {
        module: &'static str,
        field: &'static str,
        min: u32,
    },
}

#[derive(Clone)]
struct RawExportedFunc {
    name: &'static str,
    params: Vec<u8>,
    results: Vec<u8>,
}

#[derive(Clone)]
struct SyntheticWasmSpec {
    imports: Vec<RawWasmImport>,
    memory: Option<(u32, Option<u32>)>,
    export_memory: bool,
    funcs: Vec<RawExportedFunc>,
    custom_sections: Vec<(&'static str, Vec<u8>)>,
}

fn push_leb_u32(out: &mut Vec<u8>, mut v: u32) {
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

fn push_wasm_name(out: &mut Vec<u8>, s: &str) {
    push_leb_u32(out, s.len() as u32);
    out.extend_from_slice(s.as_bytes());
}

fn push_wasm_section(wasm: &mut Vec<u8>, id: u8, body: &[u8]) {
    wasm.push(id);
    push_leb_u32(wasm, body.len() as u32);
    wasm.extend_from_slice(body);
}

fn build_synthetic_wasm(spec: &SyntheticWasmSpec) -> Vec<u8> {
    let mut types: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut intern_sig = |params: &[u8], results: &[u8]| -> u32 {
        if let Some(pos) = types
            .iter()
            .position(|(p, r)| p.as_slice() == params && r.as_slice() == results)
        {
            return pos as u32;
        }
        let idx = types.len() as u32;
        types.push((params.to_vec(), results.to_vec()));
        idx
    };

    let mut import_func_type_idxs = Vec::new();
    for imp in &spec.imports {
        if let RawWasmImport::Func { params, results, .. } = imp {
            import_func_type_idxs.push(intern_sig(params, results));
        }
    }
    let mut def_func_type_idxs = Vec::new();
    for f in &spec.funcs {
        def_func_type_idxs.push(intern_sig(&f.params, &f.results));
    }

    let mut wasm = b"\0asm\x01\x00\x00\x00".to_vec();

    // Section 1: Type
    if !types.is_empty() {
        let mut body = Vec::new();
        push_leb_u32(&mut body, types.len() as u32);
        for (params, results) in &types {
            body.push(0x60);
            push_leb_u32(&mut body, params.len() as u32);
            body.extend_from_slice(params);
            push_leb_u32(&mut body, results.len() as u32);
            body.extend_from_slice(results);
        }
        push_wasm_section(&mut wasm, 1, &body);
    }

    // Section 2: Import
    let mut imported_funcs = 0u32;
    if !spec.imports.is_empty() {
        let mut body = Vec::new();
        push_leb_u32(&mut body, spec.imports.len() as u32);
        let mut f_iter = import_func_type_idxs.iter();
        for imp in &spec.imports {
            match imp {
                RawWasmImport::Func { module, field, .. } => {
                    push_wasm_name(&mut body, module);
                    push_wasm_name(&mut body, field);
                    body.push(0x00);
                    push_leb_u32(&mut body, *f_iter.next().expect("type idx"));
                    imported_funcs += 1;
                }
                RawWasmImport::Memory {
                    module,
                    field,
                    min,
                    max,
                } => {
                    push_wasm_name(&mut body, module);
                    push_wasm_name(&mut body, field);
                    body.push(0x02);
                    match max {
                        None => {
                            body.push(0x00);
                            push_leb_u32(&mut body, *min);
                        }
                        Some(m) => {
                            body.push(0x01);
                            push_leb_u32(&mut body, *min);
                            push_leb_u32(&mut body, *m);
                        }
                    }
                }
                RawWasmImport::Global {
                    module,
                    field,
                    valtype,
                    mutable,
                } => {
                    push_wasm_name(&mut body, module);
                    push_wasm_name(&mut body, field);
                    body.push(0x03);
                    body.push(*valtype);
                    body.push(u8::from(*mutable));
                }
                RawWasmImport::Table { module, field, min } => {
                    push_wasm_name(&mut body, module);
                    push_wasm_name(&mut body, field);
                    body.push(0x01);
                    body.push(0x70); // funcref
                    body.push(0x00);
                    push_leb_u32(&mut body, *min);
                }
            }
        }
        push_wasm_section(&mut wasm, 2, &body);
    }

    // Section 3: Function
    if !def_func_type_idxs.is_empty() {
        let mut body = Vec::new();
        push_leb_u32(&mut body, def_func_type_idxs.len() as u32);
        for &tidx in &def_func_type_idxs {
            push_leb_u32(&mut body, tidx);
        }
        push_wasm_section(&mut wasm, 3, &body);
    }

    // Section 5: Memory
    if let Some((min, max)) = spec.memory {
        let mut body = Vec::new();
        push_leb_u32(&mut body, 1);
        match max {
            None => {
                body.push(0x00);
                push_leb_u32(&mut body, min);
            }
            Some(m) => {
                body.push(0x01);
                push_leb_u32(&mut body, min);
                push_leb_u32(&mut body, m);
            }
        }
        push_wasm_section(&mut wasm, 5, &body);
    }

    // Section 7: Export
    let export_count = usize::from(spec.export_memory) + spec.funcs.len();
    if export_count > 0 {
        let mut body = Vec::new();
        push_leb_u32(&mut body, export_count as u32);
        if spec.export_memory {
            push_wasm_name(&mut body, "memory");
            body.push(0x02);
            push_leb_u32(&mut body, 0);
        }
        for (i, f) in spec.funcs.iter().enumerate() {
            push_wasm_name(&mut body, f.name);
            body.push(0x00);
            push_leb_u32(&mut body, imported_funcs + (i as u32));
        }
        push_wasm_section(&mut wasm, 7, &body);
    }

    // Section 10: Code
    if !spec.funcs.is_empty() {
        let mut body = Vec::new();
        push_leb_u32(&mut body, spec.funcs.len() as u32);
        for f in &spec.funcs {
            let mut fn_body = vec![0x00]; // 0 locals
            for &ret_ty in &f.results {
                match ret_ty {
                    W_I32 => {
                        fn_body.push(0x41); // i32.const 0
                        fn_body.push(0x00);
                    }
                    W_I64 => {
                        fn_body.push(0x42); // i64.const 0
                        fn_body.push(0x00);
                    }
                    _ => unreachable!("test helper supports i32/i64 results"),
                }
            }
            fn_body.push(0x0b); // end
            push_leb_u32(&mut body, fn_body.len() as u32);
            body.extend_from_slice(&fn_body);
        }
        push_wasm_section(&mut wasm, 10, &body);
    }

    for (name, payload) in &spec.custom_sections {
        wasm = funga_stroma_host::decl::append_custom_section(&wasm, name, payload);
    }

    wasmparser::Validator::new()
        .validate_all(&wasm)
        .expect("synthetic test wasm must be spec-valid WebAssembly");
    wasm
}

fn standard_v2_funcs(uses_plain_clock: bool) -> Vec<RawExportedFunc> {
    let mut v = vec![
        RawExportedFunc {
            name: "stroma2_alloc",
            params: vec![W_I32],
            results: vec![W_I32],
        },
        RawExportedFunc {
            name: "stroma2_in_ptr",
            params: vec![],
            results: vec![W_I32],
        },
        RawExportedFunc {
            name: "stroma2_enter",
            params: vec![W_I32, W_I32],
            results: vec![W_I32],
        },
        RawExportedFunc {
            name: "stroma2_out_ptr",
            params: vec![],
            results: vec![W_I32],
        },
        RawExportedFunc {
            name: "stroma2_panic_ptr",
            params: vec![],
            results: vec![W_I32],
        },
        RawExportedFunc {
            name: "stroma2_panic_len",
            params: vec![],
            results: vec![W_I32],
        },
    ];
    if uses_plain_clock {
        v.push(RawExportedFunc {
            name: "stroma2_uses_plain_clock",
            params: vec![],
            results: vec![W_I32],
        });
    }
    v
}

fn valid_v2_wasm_with_decl(decl_jsonl: &str, uses_plain_clock: bool) -> Vec<u8> {
    build_synthetic_wasm(&SyntheticWasmSpec {
        imports: Vec::new(),
        memory: Some((1, None)),
        export_memory: true,
        funcs: standard_v2_funcs(uses_plain_clock),
        custom_sections: vec![("stroma-decl", decl_jsonl.as_bytes().to_vec())],
    })
}

/// Build a hand-crafted v2 `.wasm` module (with no `stroma2_uses_plain_clock` export) whose
/// `stroma2_enter(ptr, len)` inspects `EntryHeader.flags` at `ptr + 4` and returns `-3` if
/// `(flags & ENTRY_FLAG_HAS_CLOCK)` disagrees with `expect_no_clock`.
fn build_raw_clock_inspector_wasm(decl_jsonl: &str, expect_no_clock: bool) -> Vec<u8> {
    let mut wasm = b"\0asm\x01\x00\x00\x00".to_vec();

    let mut ty = Vec::new();
    push_leb_u32(&mut ty, 3);
    ty.extend_from_slice(&[0x60, 1, W_I32, 1, W_I32]);
    ty.extend_from_slice(&[0x60, 0, 1, W_I32]);
    ty.extend_from_slice(&[0x60, 2, W_I32, W_I32, 1, W_I32]);
    push_wasm_section(&mut wasm, 1, &ty);

    push_wasm_section(&mut wasm, 3, &[6u8, 0, 1, 2, 1, 1, 1]);
    push_wasm_section(&mut wasm, 5, &[1, 0x00, 1]);

    let mut exp = Vec::new();
    push_leb_u32(&mut exp, 7);
    for (name, kind, idx) in [
        ("memory", 0x02u8, 0u32),
        ("stroma2_alloc", 0x00, 0),
        ("stroma2_in_ptr", 0x00, 1),
        ("stroma2_enter", 0x00, 2),
        ("stroma2_out_ptr", 0x00, 3),
        ("stroma2_panic_ptr", 0x00, 4),
        ("stroma2_panic_len", 0x00, 5),
    ] {
        push_wasm_name(&mut exp, name);
        exp.push(kind);
        push_leb_u32(&mut exp, idx);
    }
    push_wasm_section(&mut wasm, 7, &exp);

    let mut code = Vec::new();
    push_leb_u32(&mut code, 6);
    let f_alloc = [0x00u8, 0x41, 0x80, 0x04, 0x0b];
    let f_in_ptr = [0x00u8, 0x41, 0x80, 0x04, 0x0b];
    let mut f_enter = Vec::new();
    f_enter.push(0x00);
    f_enter.extend_from_slice(&[
        0x20, 0x00, // local.get 0 (ptr)
        0x28, 0x02, 0x04, // i32.load align=4 offset=4 (flags)
        0x41, 0x01, // i32.const 1 (ENTRY_FLAG_HAS_CLOCK)
        0x71, // i32.and
    ]);
    if expect_no_clock {
        f_enter.push(0x45); // i32.eqz
    }
    f_enter.extend_from_slice(&[
        0x04, W_I32, // if (result i32)
        0x41, 0x08, //   i32.const 8 (empty Outbox)
        0x05, // else
        0x41, 0x7d, //   i32.const -3
        0x0b, // end if
        0x0b, // end fn
    ]);
    let f_out_ptr = [0x00u8, 0x41, 0x80, 0x02, 0x0b];
    let f_zero = [0x00u8, 0x41, 0x00, 0x0b];

    for fb in [
        &f_alloc[..],
        &f_in_ptr[..],
        &f_enter[..],
        &f_out_ptr[..],
        &f_zero[..],
        &f_zero[..],
    ] {
        push_leb_u32(&mut code, fb.len() as u32);
        code.extend_from_slice(fb);
    }
    push_wasm_section(&mut wasm, 10, &code);

    let mut data = Vec::new();
    push_leb_u32(&mut data, 1);
    data.push(0x00);
    data.extend_from_slice(&[0x41, 0x80, 0x02, 0x0b]);
    push_leb_u32(&mut data, 8);
    data.extend_from_slice(b"STO2\x00\x00\x00\x00");
    push_wasm_section(&mut wasm, 11, &data);

    wasm = funga_stroma_host::decl::append_custom_section(&wasm, "stroma-decl", decl_jsonl.as_bytes());
    wasmparser::Validator::new()
        .validate_all(&wasm)
        .expect("raw clock inspector wasm must be valid");
    wasm
}

#[test]
fn zero_imports_refuses_all_five_import_kinds() {
    let rt = funga_stroma::Runtime::stepped(2301);
    let host = Host::new(rt.host_system().clone(), 16 << 20);
    let eng = try_engine(WtConfig::deterministic()).expect("wt");
    let arr = Arrangement::for_runtime(&rt);
    let decl_str = r#"{"format":2,"module":"imp-victim","version":"0.1.0","entry":"setup"}"#;

    let cases: [(&str, RawWasmImport, bool); 5] = [
        (
            "wasi_snapshot_preview1.random_get",
            RawWasmImport::Func {
                module: "wasi_snapshot_preview1",
                field: "random_get",
                params: vec![W_I32, W_I32],
                results: vec![W_I32],
            },
            false,
        ),
        (
            "env.sneaky",
            RawWasmImport::Func {
                module: "env",
                field: "sneaky",
                params: vec![],
                results: vec![W_I32],
            },
            false,
        ),
        (
            "env.mem",
            RawWasmImport::Memory {
                module: "env",
                field: "mem",
                min: 1,
                max: Some(4),
            },
            true,
        ),
        (
            "env.glob",
            RawWasmImport::Global {
                module: "env",
                field: "glob",
                valtype: W_I32,
                mutable: false,
            },
            false,
        ),
        (
            "env.tbl",
            RawWasmImport::Table {
                module: "env",
                field: "tbl",
                min: 1,
            },
            false,
        ),
    ];

    for (expected_name, raw_imp, imports_memory) in cases {
        let wasm = build_synthetic_wasm(&SyntheticWasmSpec {
            imports: vec![raw_imp],
            memory: if imports_memory { None } else { Some((1, None)) },
            export_memory: true,
            funcs: standard_v2_funcs(false),
            custom_sections: vec![("stroma-decl", decl_str.as_bytes().to_vec())],
        });

        let err_reader = read_v2_module(&wasm).expect_err("reader must refuse module with any WASM import");
        assert!(
            err_reader.contains("zero WASM imports") && err_reader.contains(expected_name),
            "expected zero-import error naming `{expected_name}`, got: {err_reader}"
        );

        let err_load = host
            .load(
                &wasm,
                &eng,
                &arr,
                LoadOpts {
                    name: Some("imp-victim".into()),
                    ..Default::default()
                },
            )
            .err()
            .expect("Host::load must refuse module with any WASM import");
        assert!(
            err_load.contains("zero WASM imports") && err_load.contains(expected_name),
            "Host::load must refuse `{expected_name}` with reason: {err_load}"
        );
        assert!(
            host.registry().by_name("imp-victim").is_none(),
            "failed load must leave zero modules registered"
        );
    }
}

#[test]
fn incompatible_binary_formats_refused_at_load() {
    let rt = funga_stroma::Runtime::stepped(2302);
    let host = Host::new(rt.host_system().clone(), 16 << 20);
    let eng = try_engine(WtConfig::deterministic()).expect("wt");
    let arr = Arrangement::for_runtime(&rt);

    // 1. Module binary with host function imports and old-style exports.
    let imported_wasm = build_synthetic_wasm(&SyntheticWasmSpec {
        imports: vec![
            RawWasmImport::Func {
                module: "env",
                field: "slot",
                params: vec![W_I32, W_I32, W_I32, W_I32, W_I32, W_I32],
                results: vec![W_I64],
            },
            RawWasmImport::Func {
                module: "env",
                field: "ready",
                params: vec![],
                results: vec![],
            },
        ],
        memory: Some((1, None)),
        export_memory: true,
        funcs: vec![
            RawExportedFunc {
                name: "stroma_init",
                params: vec![],
                results: vec![],
            },
            RawExportedFunc {
                name: "stroma_run",
                params: vec![W_I32],
                results: vec![W_I32],
            },
        ],
        custom_sections: vec![(
            "unknown-decl",
            br#"{"module":"old-v1","version":"0.1.0","entry":"setup"}"#.to_vec(),
        )],
    });

    // 2. Zero-import binary exporting only `stroma_init` (missing required `stroma2_*` exports).
    let missing_v2_exports = build_synthetic_wasm(&SyntheticWasmSpec {
        imports: Vec::new(),
        memory: Some((1, None)),
        export_memory: true,
        funcs: vec![RawExportedFunc {
            name: "stroma_init",
            params: vec![],
            results: vec![],
        }],
        custom_sections: vec![(
            "stroma-decl",
            br#"{"format":2,"module":"v1-exp","version":"0.1.0"}"#.to_vec(),
        )],
    });

    // 3. Zero-import binary with v2 exports but missing `"stroma-decl"` custom section.
    let missing_decl = build_synthetic_wasm(&SyntheticWasmSpec {
        imports: Vec::new(),
        memory: Some((1, None)),
        export_memory: true,
        funcs: standard_v2_funcs(false),
        custom_sections: vec![("other-section", br#"{"module":"no-decl"}"#.to_vec())],
    });

    // 4. Valid v2 binary surface declaring incompatible `"format": 1` in `"stroma-decl"`.
    let format_v1 = valid_v2_wasm_with_decl(r#"{"format":1,"module":"fmt1","version":"0.1.0"}"#, false);

    let err_imp = host
        .load(&imported_wasm, &eng, &arr, LoadOpts::default())
        .err()
        .expect("module with imports must be refused");
    assert!(err_imp.contains("zero WASM imports"), "got: {err_imp}");

    let err_exp = host
        .load(&missing_v2_exports, &eng, &arr, LoadOpts::default())
        .err()
        .expect("module missing stroma2_* exports must be refused");
    assert!(err_exp.contains("missing required export"), "got: {err_exp}");

    let err_decl = host
        .load(&missing_decl, &eng, &arr, LoadOpts::default())
        .err()
        .expect("module missing stroma-decl must be refused");
    assert!(err_decl.contains("stroma-decl"), "got: {err_decl}");

    let err_fmt = host
        .load(&format_v1, &eng, &arr, LoadOpts::default())
        .err()
        .expect("format 1 declaration must be refused");
    assert!(
        err_fmt.contains("format 1") && err_fmt.contains("interface 2"),
        "refusal must name format 1 and interface 2, got: {err_fmt}"
    );
}

#[test]
fn exported_functions_with_i64_or_missing_v2_exports_refused() {
    let rt = funga_stroma::Runtime::stepped(2303);
    let host = Host::new(rt.host_system().clone(), 16 << 20);
    let eng = try_engine(WtConfig::deterministic()).expect("wt");
    let arr = Arrangement::for_runtime(&rt);
    let decl_bytes = br#"{"format":2,"module":"i64-check","version":"0.1.0"}"#.to_vec();

    // (a) `stroma2_enter(i32, i32) -> i64`
    let mut funcs_a = standard_v2_funcs(false);
    funcs_a
        .iter_mut()
        .find(|f| f.name == "stroma2_enter")
        .expect("enter")
        .results = vec![W_I64];

    // (b) `stroma2_alloc(i64) -> i32`
    let mut funcs_b = standard_v2_funcs(false);
    funcs_b
        .iter_mut()
        .find(|f| f.name == "stroma2_alloc")
        .expect("alloc")
        .params = vec![W_I64];

    // (c) `stroma2_panic_ptr() -> i64`
    let mut funcs_c = standard_v2_funcs(false);
    funcs_c
        .iter_mut()
        .find(|f| f.name == "stroma2_panic_ptr")
        .expect("panic_ptr")
        .results = vec![W_I64];

    // (d) extra export `sneaky_u64(i64) -> i32`
    let mut funcs_d = standard_v2_funcs(false);
    funcs_d.push(RawExportedFunc {
        name: "sneaky_u64",
        params: vec![W_I64],
        results: vec![W_I32],
    });

    for (offending_name, funcs) in [
        ("stroma2_enter", funcs_a),
        ("stroma2_alloc", funcs_b),
        ("stroma2_panic_ptr", funcs_c),
        ("sneaky_u64", funcs_d),
    ] {
        let wasm = build_synthetic_wasm(&SyntheticWasmSpec {
            imports: Vec::new(),
            memory: Some((1, None)),
            export_memory: true,
            funcs,
            custom_sections: vec![("stroma-decl", decl_bytes.clone())],
        });
        let err = host
            .load(&wasm, &eng, &arr, LoadOpts::default())
            .err()
            .expect("i64 export must be refused");
        assert!(
            err.contains(offending_name) && err.contains("i64"),
            "expected refusal naming `{offending_name}` and `i64`, got: {err}"
        );
    }

    // (e) missing required `stroma2_out_ptr`
    let mut funcs_missing = standard_v2_funcs(false);
    funcs_missing.retain(|f| f.name != "stroma2_out_ptr");
    let wasm_missing = build_synthetic_wasm(&SyntheticWasmSpec {
        imports: Vec::new(),
        memory: Some((1, None)),
        export_memory: true,
        funcs: funcs_missing,
        custom_sections: vec![("stroma-decl", decl_bytes)],
    });
    let err_missing = host
        .load(&wasm_missing, &eng, &arr, LoadOpts::default())
        .err()
        .expect("missing stroma2_out_ptr must be refused");
    assert!(
        err_missing.contains("stroma2_out_ptr"),
        "expected missing `stroma2_out_ptr` error, got: {err_missing}"
    );
}

#[test]
fn permission_prompt_plain_clock_patterns_and_ceilings() {
    struct AllowAllPolicy;
    impl Policy for AllowAllPolicy {
        fn name(&self) -> &'static str {
            "allow-all"
        }
        fn decide(&self, _a: &Ask, _user: &HashMap<(String, String, Dir), bool>) -> Decision {
            Decision::Grant
        }
    }

    // 1. Permission prompt built from uninstantiated `.wasm` bytes alone.
    let rich_decl = concat!(
        r#"{"format":2,"module":"room-observer","version":"1.2.0","description":"Summarizes active chat rooms","entry":"setup","memory_soft":4194304,"memory_strict":true}"#,
        "\n",
        r#"{"need":"core/Now@1","shape":"service","dir":"service","required":true,"payload_type":"NowReq","ceiling_calls":60,"ceiling_period_ns":60000000000}"#,
        "\n",
        r#"{"need":"core/RandomBytes@1","shape":"service","dir":"service","required":false,"payload_type":"RandomBytesReq"}"#,
        "\n",
        r#"{"need":"room-*/RoomState@1","shape":"state","dir":"read","required":false,"pattern":"room-*","payload_type":"RoomState","key_type":"()"}"#,
        "\n",
        r#"{"need":"net/SendFrame@1","shape":"request","dir":"call","required":true,"payload_type":"SendFrame","key_type":"()","reply_type":"Result<(), NetErr>","ceiling_calls":10,"ceiling_period_ns":60000000000}"#,
        "\n",
        r#"{"export":"$module/Summary@1","shape":"state","key":"","open":true,"payload_type":"RoomSummary","key_type":"()"}"#
    );
    let wasm = valid_v2_wasm_with_decl(rich_decl, true);
    let prompt = build_permission_prompt(&wasm).expect("prompt from .wasm bytes alone");
    assert_eq!(prompt.module, "room-observer");
    assert_eq!(prompt.version, "1.2.0");
    assert_eq!(prompt.description, "Summarizes active chat rooms");
    assert_eq!(prompt.memory_soft, 4_194_304);
    assert!(prompt.memory_strict);
    assert_eq!(prompt.services.len(), 2);
    assert_eq!(prompt.services[0].kind, "core/Now@1");
    assert_eq!(prompt.services[0].ceiling, Some(DeclCeiling::per_min(60)));
    assert_eq!(prompt.services[1].kind, "core/RandomBytes@1");
    assert!(!prompt.services[1].required);
    assert_eq!(prompt.needs.len(), 2);
    assert_eq!(prompt.needs[0].pattern.as_deref(), Some("room-*"));
    assert_eq!(prompt.needs[0].payload_type, "RoomState");
    assert_eq!(prompt.needs[1].kind, "net/SendFrame@1");
    assert_eq!(prompt.needs[1].reply_type, "Result<(), NetErr>");
    assert_eq!(prompt.needs[1].ceiling, Some(DeclCeiling::per_min(10)));
    let rendered = prompt.render_text();
    assert!(rendered.contains("Description: Summarizes active chat rooms"));
    assert!(rendered.contains("pattern `room-*`"));
    assert!(rendered.contains("ceiling <= 10/min"));
    assert!(!rendered.contains("core/Log"));

    // 2. `core/Log` declared as a service need is refused.
    let log_need = concat!(
        r#"{"format":2,"module":"bad-log","version":"0.1.0"}"#,
        "\n",
        r#"{"need":"core/Log@1","shape":"service","dir":"service","required":true}"#
    );
    assert!(
        parse(log_need)
            .expect_err("core/Log service need must be refused")
            .contains("never a permission")
    );

    // 3. Multi-line description is refused.
    let multiline_desc = r#"{"format":2,"module":"bad-desc","version":"0.1.0","description":"line1\nline2"}"#;
    assert!(
        parse(multiline_desc)
            .expect_err("multiline description must be refused")
            .contains("single line")
    );

    // 4. Malformed `<prefix>*` patterns refused; valid `"room-*"` tracked in `Grants`.
    for bad_pat in ["*", "*-room*", "room/sub*", ""] {
        let bad_json = format!(
            "{{\"format\":2,\"module\":\"m\",\"version\":\"0.1.0\"}}\n{{\"need\":\"{bad_pat}/RoomState@1\",\"shape\":\"state\",\"dir\":\"read\",\"pattern\":\"{bad_pat}\"}}"
        );
        assert!(
            parse(&bad_json).is_err(),
            "malformed pattern `{bad_pat}` must be refused"
        );
    }
    let grants = Grants::new(Arc::new(AllowAllPolicy));
    grants
        .try_grant("obs", "room-beta/RoomState@1", Dir::Read, None, "test")
        .expect("grant room-beta");
    grants
        .try_grant("obs", "room-alpha/RoomState@1", Dir::Read, None, "test")
        .expect("grant room-alpha");
    grants
        .try_grant("obs", "lobby-1/RoomState@1", Dir::Read, None, "test")
        .expect("grant lobby-1");
    assert_eq!(
        grants.granted_pattern_instances("obs", "room-*", "RoomState@1", Dir::Read),
        vec!["room-alpha".to_string(), "room-beta".to_string()]
    );
    grants.revoke("obs", "room-alpha/RoomState@1", Dir::Read);
    assert_eq!(
        grants.granted_pattern_instances("obs", "room-*", "RoomState@1", Dir::Read),
        vec!["room-beta".to_string()]
    );

    // 5. `stroma2_uses_plain_clock` without required `core/Now@1` is refused before instantiation.
    let opt_clock_decl = concat!(
        r#"{"format":2,"module":"opt-clk","version":"0.1.0"}"#,
        "\n",
        r#"{"need":"core/Now@1","shape":"service","dir":"service","required":false}"#
    );
    let wasm_bad_clk = valid_v2_wasm_with_decl(opt_clock_decl, true);
    let clk_err =
        read_v2_module(&wasm_bad_clk).expect_err("stroma2_uses_plain_clock on optional clock must be refused");
    assert!(clk_err.contains("stroma2_uses_plain_clock") && clk_err.contains("core/Now@1"));

    // 6. Rate ceiling tightening vs loosening (pre-load, post-load, rolling window, auto-grant).
    let rt = funga_stroma::Runtime::stepped(2312);
    let host = Host::new(rt.host_system().clone(), 16 << 20);
    let eng = try_engine(WtConfig::deterministic()).expect("wt");
    let arr = Arrangement::for_runtime(&rt);

    let ceil_decl = concat!(
        r#"{"format":2,"module":"ceil-mod","version":"0.1.0"}"#,
        "\n",
        r#"{"need":"net/SendFrame@1","shape":"request","dir":"call","required":false,"ceiling_calls":10,"ceiling_period_ns":60000000000}"#
    );
    let ceil_wasm = valid_v2_wasm_with_decl(ceil_decl, false);

    host.grants()
        .try_grant("ceil-mod", "net/SendFrame@1", Dir::Call, None, "test")
        .expect("pre-load unlimited grant before ceiling is known");
    let pre_err = host
        .load(&ceil_wasm, &eng, &arr, LoadOpts::default())
        .err()
        .expect("load must refuse pre-load Unlimited grant that loosens 10/min ceiling");
    assert!(
        pre_err.contains("ceiling") && pre_err.contains("10/min"),
        "got: {pre_err}"
    );
    assert!(host.registry().by_name("ceil-mod").is_none());
    assert_eq!(
        host.grants().declared_ceiling("ceil-mod", "net/SendFrame@1", Dir::Call),
        None,
        "failed load must roll back ceiling registration cleanly"
    );

    host.grants()
        .try_grant(
            "ceil-mod",
            "net/SendFrame@1",
            Dir::Call,
            Some(RateLimit::per_min(5)),
            "test",
        )
        .expect("tightened 5/min grant");
    let parsed_ceil = read_v2_module(&ceil_wasm).expect("valid v2");
    host.grants()
        .register_and_verify_ceilings("ceil-mod", &parsed_ceil.decl)
        .expect("5/min satisfies 10/min ceiling");

    assert!(
        host.grants()
            .try_grant("ceil-mod", "net/SendFrame@1", Dir::Call, None, "test")
            .expect_err("post-load Unlimited must be refused")
            .contains("Unlimited")
    );
    assert!(
        host.grants()
            .try_grant(
                "ceil-mod",
                "net/SendFrame@1",
                Dir::Call,
                Some(RateLimit::per_min(20)),
                "test",
            )
            .expect_err("20/min > 10/min must be refused")
            .contains("10/min")
    );
    assert!(
        host.grants()
            .try_grant(
                "ceil-mod",
                "net/SendFrame@1",
                Dir::Call,
                Some(RateLimit::per_sec(1)),
                "test",
            )
            .expect_err("1/sec allows 60/min > 10/min and must be refused")
            .contains("10/min")
    );

    for i in 0..5u64 {
        host.grants()
            .allowed_ns("ceil-mod", "net/SendFrame@1", Dir::Call, 1_000_000_000 + i)
            .expect("within tightened 5/min");
    }
    let sixth = host
        .grants()
        .allowed_ns("ceil-mod", "net/SendFrame@1", Dir::Call, 2_000_000_000)
        .expect_err("6th call within 1 min must hit tightened 5/min limit");
    assert_eq!(sixth.reason, funga_stroma_core::RefusalReason::RateLimited);

    let perm_grants = Grants::new(Arc::new(AllowAllPolicy));
    perm_grants
        .register_and_verify_ceilings("auto-mod", &parsed_ceil.decl)
        .expect("register ceiling");
    let missing = perm_grants.resolve(&[Ask {
        module: "auto-mod".into(),
        kind: "net/SendFrame@1".into(),
        dir: Dir::Call,
        required: true,
        open: false,
        owner: None,
    }]);
    assert!(missing.is_empty());
    for i in 0..10u64 {
        perm_grants
            .allowed_ns("auto-mod", "net/SendFrame@1", Dir::Call, 10_000 + i)
            .expect("within auto-applied 10/min ceiling");
    }
    assert_eq!(
        perm_grants
            .allowed_ns("auto-mod", "net/SendFrame@1", Dir::Call, 20_000)
            .expect_err("11th call must hit auto-applied 10/min ceiling")
            .reason,
        funga_stroma_core::RefusalReason::RateLimited
    );
}

#[test]
fn decl_wasm_scanner_differential_fuzz_vs_wasmparser() {
    let seed_valid = valid_v2_wasm_with_decl(r#"{"format":2,"module":"fuzz-seed","version":"0.1.0"}"#, false);
    let cfg = ProptestConfig::with_cases(10_000);
    proptest!(
        cfg,
        |(
            mode in 0u8..5,
            raw in prop::collection::vec(any::<u8>(), 0..96),
            cut in 0usize..160,
            flip_idx in 0usize..160,
            flip_mask in 1u8..=255u8,
        )| {
            let candidate: Vec<u8> = match mode {
                0 => {
                    let mut b = b"\0asm\x01\x00\x00\x00".to_vec();
                    b.extend_from_slice(&raw);
                    b
                }
                1 => {
                    let n = cut.min(seed_valid.len());
                    seed_valid[..n].to_vec()
                }
                2 => {
                    let mut b = seed_valid.clone();
                    if !b.is_empty() {
                        let idx = flip_idx % b.len();
                        b[idx] ^= flip_mask;
                    }
                    b
                }
                3 => {
                    let use_i64 = (flip_mask & 1) != 0;
                    let has_imp = (flip_mask & 2) != 0;
                    let mut funcs = standard_v2_funcs((flip_mask & 4) != 0);
                    if use_i64 {
                        funcs.push(RawExportedFunc {
                            name: "extra",
                            params: vec![W_I64],
                            results: vec![W_I32],
                        });
                    }
                    build_synthetic_wasm(&SyntheticWasmSpec {
                        imports: if has_imp {
                            vec![RawWasmImport::Func {
                                module: "env",
                                field: "f",
                                params: vec![],
                                results: vec![],
                            }]
                        } else {
                            Vec::new()
                        },
                        memory: Some((1, Some(8))),
                        export_memory: true,
                        funcs,
                        custom_sections: vec![(
                            "stroma-decl",
                            br#"{"format":2,"module":"m","version":"0.1.0"}"#.to_vec(),
                        )],
                    })
                }
                _ => raw,
            };

            let scan_res = funga_stroma_host::decl::scan_core_wasm(&candidate);
            let v2_res = funga_stroma_host::decl::validate_v2_wasm(&candidate);

            let wp_valid = wasmparser::Validator::new().validate_all(&candidate).is_ok();
            if wp_valid {
                let scan = scan_res.expect("scan_core_wasm must accept spec-valid core wasm");
                let mut wp_imports = Vec::new();
                let mut wp_func_types: Vec<(Vec<ValType>, Vec<ValType>)> = Vec::new();
                let mut wp_imported_funcs = 0u32;
                let mut wp_def_funcs = Vec::new();
                let mut wp_exports = Vec::new();
                for payload in wasmparser::Parser::new(0).parse_all(&candidate) {
                    match payload.expect("validated payload") {
                        Payload::TypeSection(r) => {
                            for rec_group in r.into_iter() {
                                for sub in rec_group.expect("rec").into_types() {
                                    if let wasmparser::CompositeInnerType::Func(ft) = sub.composite_type.inner {
                                        wp_func_types.push((ft.params().to_vec(), ft.results().to_vec()));
                                    }
                                }
                            }
                        }
                        Payload::ImportSection(r) => {
                            for imp in r.into_imports() {
                                let imp = imp.expect("imp");
                                if matches!(imp.ty, wasmparser::TypeRef::Func(_)) {
                                    wp_imported_funcs += 1;
                                }
                                wp_imports.push(format!("{}.{}", imp.module, imp.name));
                            }
                        }
                        Payload::FunctionSection(r) => {
                            for f in r {
                                wp_def_funcs.push(f.expect("fn idx"));
                            }
                        }
                        Payload::ExportSection(r) => {
                            for e in r {
                                let e = e.expect("exp");
                                wp_exports.push((e.name.to_string(), e.kind, e.index));
                            }
                        }
                        _ => {}
                    }
                }
                prop_assert_eq!(&scan.imports, &wp_imports);
                prop_assert_eq!(scan.exports.len(), wp_exports.len());

                if v2_res.is_ok() {
                    prop_assert!(wp_imports.is_empty(), "validate_v2_wasm accepted module with imports");
                    for (ename, ekind, eidx) in wp_exports {
                        if ekind == ExternalKind::Func {
                            let def_i = (eidx - wp_imported_funcs) as usize;
                            let tidx = wp_def_funcs[def_i] as usize;
                            let (ref ps, ref rs) = wp_func_types[tidx];
                            prop_assert!(
                                !ps.contains(&ValType::I64) && !rs.contains(&ValType::I64),
                                "validate_v2_wasm accepted i64 export `{ename}`"
                            );
                        }
                    }
                }
            }
        }
    );
}

#[test]
fn cap_wasm_memory_max_bytes_rewrites_and_refuses_oversized_min() {
    let decl_str = r#"{"format":2,"module":"mem-mod","version":"0.1.0","memory_soft":1048576,"memory_strict":true}"#;

    // 1. Unbounded (`max = None`, `min = 2`) -> capped to 16 pages (1 MiB).
    let unbounded = build_synthetic_wasm(&SyntheticWasmSpec {
        imports: Vec::new(),
        memory: Some((2, None)),
        export_memory: true,
        funcs: standard_v2_funcs(false),
        custom_sections: vec![("stroma-decl", decl_str.as_bytes().to_vec())],
    });
    assert_eq!(
        funga_stroma_host::decl::wasm_memory_max_pages(&unbounded).expect("pages"),
        vec![None]
    );
    let capped = funga_stroma_host::cap_wasm_memory_max_bytes(&unbounded, 1 << 20).expect("cap 1 MiB");
    wasmparser::Validator::new()
        .validate_all(&capped)
        .expect("rewritten wasm must be valid");
    assert_eq!(
        funga_stroma_host::decl::wasm_memory_max_pages(&capped).expect("pages"),
        vec![Some(16)]
    );

    // 2. Higher bounded (`min = 2, max = 500`) -> clamped down to 16 pages.
    let higher = build_synthetic_wasm(&SyntheticWasmSpec {
        imports: Vec::new(),
        memory: Some((2, Some(500))),
        export_memory: true,
        funcs: standard_v2_funcs(false),
        custom_sections: vec![("stroma-decl", decl_str.as_bytes().to_vec())],
    });
    let clamped = funga_stroma_host::cap_wasm_memory_max_bytes(&higher, 1 << 20).expect("clamp 1 MiB");
    wasmparser::Validator::new()
        .validate_all(&clamped)
        .expect("clamped wasm must be valid");
    assert_eq!(
        funga_stroma_host::decl::wasm_memory_max_pages(&clamped).expect("pages"),
        vec![Some(16)]
    );

    // 3. Oversized initial pages (`min = 32` = 2 MiB > 1 MiB strict limit) -> refused.
    let oversized_min = build_synthetic_wasm(&SyntheticWasmSpec {
        imports: Vec::new(),
        memory: Some((32, None)),
        export_memory: true,
        funcs: standard_v2_funcs(false),
        custom_sections: vec![("stroma-decl", decl_str.as_bytes().to_vec())],
    });
    let err = funga_stroma_host::cap_wasm_memory_max_bytes(&oversized_min, 1 << 20)
        .expect_err("initial pages exceeding strict cap must be refused");
    assert!(
        err.contains("32 pages") && err.contains("16 pages"),
        "expected clear page-limit refusal, got: {err}"
    );
}

#[test]
fn handbuilt_wasm_without_plain_clock_receives_no_clock_field() {
    let rt = funga_stroma::Runtime::stepped(2320);
    let (_, core) = rt
        .add(
            CorePlugins::default().memory_budget(16 << 20).with_seeded_random(2320),
            "core",
        )
        .expect("core");
    let host: Host = core.loader.expect("loader").host;
    let eng = try_engine(WtConfig::deterministic()).expect("wt");
    let arr = Arrangement::for_runtime(&rt);

    // 1. Hand-built `.wasm` without `stroma2_uses_plain_clock` and without `core/Now@1` grant
    //    must observe `ENTRY_FLAG_HAS_CLOCK == 0`.
    let ungranted_decl = r#"{"format":2,"module":"raw-noclk","version":"0.1.0"}"#;
    let wasm_noclk = build_raw_clock_inspector_wasm(ungranted_decl, true);
    let m_no = host
        .load(&wasm_noclk, &eng, &arr, LoadOpts::default())
        .expect("load raw-noclk");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(
        host.status(&m_no.m),
        ModStatus::Running,
        "hand-built wasm without clock grant must observe ENTRY_FLAG_HAS_CLOCK == 0 on Init"
    );

    // 2. Inverse inspector expecting clock must fail when clock is ungranted.
    let neg_decl = r#"{"format":2,"module":"raw-neg","version":"0.1.0"}"#;
    let wasm_neg = build_raw_clock_inspector_wasm(neg_decl, false);
    let m_neg = host
        .load(&wasm_neg, &eng, &arr, LoadOpts::default())
        .expect("load raw-neg");
    let _ = rt.run_until_settled(2_000);
    assert!(
        matches!(host.status(&m_neg.m), ModStatus::Failed(_)),
        "inspector expecting clock must fail when clock is ungranted, got {:?}",
        host.status(&m_neg.m)
    );

    // 3. When optional `core/Now@1` is declared and granted, `ENTRY_FLAG_HAS_CLOCK != 0`.
    let granted_decl = concat!(
        r#"{"format":2,"module":"raw-hasclk","version":"0.1.0"}"#,
        "\n",
        r#"{"need":"core/Now@1","shape":"service","dir":"service","required":false}"#
    );
    host.grants()
        .grant("raw-hasclk", "core/Now@1", Dir::Service, None, "test");
    let wasm_has = build_raw_clock_inspector_wasm(granted_decl, false);
    let m_has = host
        .load(&wasm_has, &eng, &arr, LoadOpts::default())
        .expect("load raw-hasclk");
    let _ = rt.run_until_settled(2_000);
    assert_eq!(
        host.status(&m_has.m),
        ModStatus::Running,
        "granted module must receive ENTRY_FLAG_HAS_CLOCK != 0"
    );
}

#[test]
fn all_built_modules_have_zero_imports_and_zero_i64_exports() {
    let dir = wasm_dir();
    let mut count = 0usize;
    let mut entries: Vec<_> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("cannot read {}: {e}", dir.display()))
        .filter_map(Result::ok)
        .filter(|e| e.path().extension().is_some_and(|ext| ext == "wasm"))
        .collect();
    entries.sort_by_key(|e| e.file_name());

    for entry in entries {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        let bytes = std::fs::read(&path).expect("read wasm");
        count += 1;

        funga_stroma_host::decl::validate_v2_wasm(&bytes)
            .unwrap_or_else(|e| panic!("{name} failed validate_v2_wasm: {e}"));

        let mut func_types: Vec<(Vec<ValType>, Vec<ValType>)> = Vec::new();
        let mut def_funcs: Vec<u32> = Vec::new();
        let mut saw_decl = false;
        for payload in wasmparser::Parser::new(0).parse_all(&bytes) {
            match payload.expect("valid wasm") {
                Payload::TypeSection(r) => {
                    for rg in r.into_iter() {
                        for sub in rg.expect("rg").into_types() {
                            if let wasmparser::CompositeInnerType::Func(ft) = sub.composite_type.inner {
                                func_types.push((ft.params().to_vec(), ft.results().to_vec()));
                            }
                        }
                    }
                }
                Payload::ImportSection(r) => {
                    let imps: Vec<_> = r.into_imports().collect();
                    assert!(imps.is_empty(), "{name} must have zero WASM imports, found {imps:?}");
                }
                Payload::FunctionSection(r) => {
                    for f in r {
                        def_funcs.push(f.expect("fn"));
                    }
                }
                Payload::ExportSection(r) => {
                    for e in r {
                        let e = e.expect("exp");
                        if e.kind == ExternalKind::Func {
                            let tidx = def_funcs[e.index as usize] as usize;
                            let (ref ps, ref rs) = func_types[tidx];
                            assert!(
                                !ps.contains(&ValType::I64) && !rs.contains(&ValType::I64),
                                "{name} export `{}` uses i64 ({ps:?} -> {rs:?})",
                                e.name
                            );
                        }
                    }
                }
                Payload::CustomSection(c) if c.name() == funga_stroma_host::decl::DECL_SECTION_V2 => {
                    saw_decl = true;
                }
                _ => {}
            }
        }
        assert!(saw_decl, "{name} must carry a `stroma-decl` custom section");
    }
    assert!(
        count >= 25,
        "expected >= 25 built .wasm artifacts in {}, found {count}",
        dir.display()
    );
}
