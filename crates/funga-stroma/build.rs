//! Builds a static archive `libstroma_plain_clock_flag.a` when targeting `wasm32`, containing a
//! single relocatable WASM object that defines `stroma2_uses_plain_clock() -> i32` with
//! `WASM_SYM_EXPORTED` (`0x20`).
//!
//! Because `libstroma_plain_clock_flag.a` is a static archive linked after Rust/LLVM dead-code
//! elimination, `wasm-ld` extracts `stroma2_uses_plain_clock` if and only if a live path in the
//! guest binary calls `funga_stroma::now_ns()`, `funga_stroma::monotonic_now_ns()`,
//! `funga_stroma::wall_now_ns()`, `funga_stroma::wall_now_ms()`, or `funga_stroma::time_now()`.

use std::path::PathBuf;

fn push_section(wasm: &mut Vec<u8>, id: u8, payload: &[u8]) {
    wasm.push(id);
    let mut n = payload.len();
    loop {
        let mut byte = (n & 0x7f) as u8;
        n >>= 7;
        if n != 0 {
            byte |= 0x80;
        }
        wasm.push(byte);
        if n == 0 {
            break;
        }
    }
    wasm.extend_from_slice(payload);
}

fn build_relocatable_flag_wasm_obj() -> Vec<u8> {
    let mut wasm = Vec::with_capacity(96);
    wasm.extend_from_slice(b"\0asm\x01\x00\x00\x00");
    // Type section (id = 1): 1 func type `() -> (i32)`
    push_section(&mut wasm, 0x01, &[0x01, 0x60, 0x00, 0x01, 0x7f]);
    // Import section (id = 2): `"env"."__linear_memory"` (memory limits initial=0)
    push_section(&mut wasm, 0x02, b"\x01\x03env\x0f__linear_memory\x02\x00\x00");
    // Function section (id = 3): 1 function of type 0
    push_section(&mut wasm, 0x03, &[0x01, 0x00]);
    // Code section (id = 10): 1 body `() -> i32 { 1 }`
    push_section(&mut wasm, 0x0a, &[0x01, 0x04, 0x00, 0x41, 0x01, 0x0b]);
    // Custom `"linking"` section (version 2): symbol table with `WASM_SYM_EXPORTED` (`0x20`)
    let sym_name = b"stroma2_uses_plain_clock";
    let mut symtab = Vec::with_capacity(5 + sym_name.len());
    symtab.extend_from_slice(&[0x01, 0x00, 0x20, 0x00, sym_name.len() as u8]);
    symtab.extend_from_slice(sym_name);

    let mut linking = Vec::with_capacity(11 + symtab.len());
    linking.extend_from_slice(b"\x07linking");
    linking.extend_from_slice(&[0x02, 0x08, symtab.len() as u8]);
    linking.extend_from_slice(&symtab);
    push_section(&mut wasm, 0x00, &linking);
    wasm
}

fn push_ar_header(ar: &mut Vec<u8>, name: &str, mode: &str, size: usize) {
    let header = format!(
        "{name:<16}{date:<12}{uid:<6}{gid:<6}{mode:<8}{size:<10}`\n",
        name = name,
        date = "0",
        uid = "0",
        gid = "0",
        mode = mode,
        size = size,
    );
    ar.extend_from_slice(header.as_bytes());
}

fn build_deterministic_gnu_ar(sym: &[u8], obj_bytes: &[u8]) -> Vec<u8> {
    let symtab_len = 4 + 4 + sym.len() + 1;
    let symtab_padded = symtab_len + (symtab_len % 2);
    let member_offset = 8 + 60 + symtab_padded;

    let mut ar = Vec::with_capacity(member_offset + 60 + obj_bytes.len() + 2);
    ar.extend_from_slice(b"!<arch>\n");
    push_ar_header(&mut ar, "/", "0", symtab_len);
    ar.extend_from_slice(&1u32.to_be_bytes());
    ar.extend_from_slice(&(member_offset as u32).to_be_bytes());
    ar.extend_from_slice(sym);
    ar.push(0);
    if symtab_len % 2 == 1 {
        ar.push(0);
    }

    push_ar_header(&mut ar, "flag.o/", "100644", obj_bytes.len());
    ar.extend_from_slice(obj_bytes);
    if obj_bytes.len() % 2 == 1 {
        ar.push(b'\n');
    }
    ar
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    if std::env::var("CARGO_CFG_TARGET_ARCH").as_deref() != Ok("wasm32") {
        return;
    }
    let Ok(out_dir_str) = std::env::var("OUT_DIR") else {
        return;
    };
    let out_dir = PathBuf::from(out_dir_str);
    let obj = build_relocatable_flag_wasm_obj();
    let ar = build_deterministic_gnu_ar(b"stroma2_uses_plain_clock", &obj);
    let lib_path = out_dir.join("libstroma_plain_clock_flag.a");
    if std::fs::write(&lib_path, ar).is_ok() {
        println!("cargo:rustc-link-search=native={}", out_dir.display());
        println!("cargo:rustc-link-lib=static=stroma_plain_clock_flag");
    }
}
