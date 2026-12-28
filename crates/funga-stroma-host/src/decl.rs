//! Module declarations (`"stroma-decl"`), re-exported from `funga_stroma_wire` so native
//! Wasmtime hosts, `wasm32` browser hosts, and permission prompt builders share one implementation.

pub use funga_stroma_wire::{
    ActorDecl, DECL_SECTION_V2, DEFAULT_MEMORY_SOFT, DEFAULT_UNTRUSTED_MEMORY_SOFT, DeclCeiling, DeclDiff, Export,
    ExportDecl, INTERFACE_V2_FORMAT, LIBRARY_VERSION, MAX_DECL_KEY_LEN, MAX_DECL_KIND_LEN, MAX_DECL_NAME_LEN,
    MAX_DECL_TEXT_LEN, MAX_UNTRUSTED_DECL_BYTES, MAX_UNTRUSTED_DECL_RECORDS, MAX_WASM_IMPORTS, MAX_WASM_ITEMS,
    MAX_WASM_NAME_LEN, ModuleBinaryError, ModuleBinaryInfo, ModuleDecl, Need, NeedDecl, OutDecl, ParamDecl,
    ParsedV2Module, PermissionPrompt, PromptExportItem, PromptNeedItem, PromptServiceItem, TypeEntry,
    ValidatedV2Binary, WASM_VALTYPE_I32, WASM_VALTYPE_I64, WasmBinaryScan, WasmExportEntry, WasmGateLimits,
    append_custom_section, build_permission_prompt, cap_wasm_memory_max_bytes, extract, extract_imports,
    is_valid_instance_pattern, matches_instance_pattern, parse, parse_fp_hex, parse_strict, put_leb, read_module,
    read_v2_module, read_v2_module_for_host, read_v2_module_for_host_typed, read_v2_module_untrusted,
    read_v2_module_untrusted_typed, resolve_decl_for_module, resolve_kind_for_module, scan_core_wasm, sha256_bytes,
    sha256_hex, validate_v2_wasm, validate_v2_wasm_untrusted, validate_wasm_gate, wasm_memory_max_pages,
};

/// Alias of [`MAX_WASM_NAME_LEN`].
pub const MAX_WASM_IMPORT_NAME_LEN: usize = MAX_WASM_NAME_LEN;
