//! Compile-fail tests checking host encapsulation and typed grant key mismatches.

#[test]
fn host_compile_fail_invariants() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/grant_module_key_wrong_type.rs");
    t.compile_fail("tests/ui/no_engine_reachin.rs");
    t.compile_fail("tests/ui/no_internal_reachin.rs");
}
