//! Separate-archive plain-clock link sentinel.
//!
//! On `wasm32`, `build.rs` emits static archive `libstroma_plain_clock_flag.a` containing a single
//! relocatable WASM object that defines `stroma2_uses_plain_clock() -> i32` with
//! `WASM_SYM_EXPORTED`. Because archive extraction runs after Rust/LLVM dead-code elimination,
//! `wasm-ld` links and exports `stroma2_uses_plain_clock` if and only if a live function in the
//! guest binary calls `funga_stroma::now_ns()`, `funga_stroma::monotonic_now_ns()`,
//! `funga_stroma::wall_now_ns()`, `funga_stroma::wall_now_ms()`, or `funga_stroma::time_now()`.
//! Modules calling only `try_*` clock APIs (or no clock) do not extract the archive member, so
//! `stroma2_uses_plain_clock` does not appear in their Export section.

#[cfg(target_arch = "wasm32")]
unsafe extern "C" {
    fn stroma2_uses_plain_clock() -> i32;
}

// Never left in an object file of this library: one that is needed for something else would bring the mark along.
#[inline(always)]
pub fn touch_plain_clock_sentinel() {
    #[cfg(target_arch = "wasm32")]
    {
        core::hint::black_box(unsafe { stroma2_uses_plain_clock() });
    }
}
