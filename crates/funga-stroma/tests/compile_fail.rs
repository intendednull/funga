//! Compile-fail (`trybuild`) tests verifying compile-time safety invariants of `funga-stroma`.

#[test]
fn compile_fail_invariants() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/in_and_watch.rs");
    t.compile_fail("tests/ui/watch_and_in.rs");
    t.compile_fail("tests/ui/batch_and_watch.rs");
    t.compile_fail("tests/ui/two_in.rs");
    t.compile_fail("tests/ui/no_trigger.rs");
    t.compile_fail("tests/ui/in_on_state.rs");
    t.compile_fail("tests/ui/wrong_key.rs");
    t.compile_fail("tests/ui/read_as_out.rs");
    // Async handler trigger exclusivity
    t.compile_fail("tests/ui/async_in_and_watch.rs");
    // Input bundle (`#[derive(Inputs)]`) compile-fail
    t.compile_fail("tests/ui/inputs_missing_field.rs");
    t.compile_fail("tests/ui/inputs_mistyped_field.rs");
    t.compile_fail("tests/ui/inputs_invalid_field_type.rs");
    t.compile_fail("tests/ui/inputs_mix_in_watch.rs");
    t.compile_fail("tests/ui/inputs_no_trigger.rs");
    // Refuse handles inside State (including Message/Key smuggling)
    t.compile_fail("tests/ui/state_with_to_handle.rs");
    t.compile_fail("tests/ui/state_with_read_handle.rs");
    t.compile_fail("tests/ui/state_with_nested_handle.rs");
    t.compile_fail("tests/ui/state_with_message_smuggled_handle.rs");
    t.compile_fail("tests/ui/state_with_key_smuggled_handle.rs");
    // Moved-only message data cannot live in State either
    t.compile_fail("tests/ui/state_with_moved_data.rs");
    t.compile_fail("tests/ui/state_that_says_moved.rs");
    // Handle-in-container `StateData` error alone (no `Codec` noise) and read-only Face families
    t.compile_fail("tests/ui/state_with_direct_handle_no_manual_codec.rs");
    t.compile_fail("tests/ui/state_with_btreemap_handle.rs");
    t.compile_fail("tests/ui/state_with_vec_handle.rs");
    t.compile_fail("tests/ui/state_with_tuple_option_handle.rs");
    t.compile_fail("tests/ui/face_with_writable_family.rs");
    t.compile_fail("tests/ui/local_cell_not_sync.rs");
    // Reply-of-Result<T, E> handler error mismatch
    t.compile_fail("tests/ui/result_reply_as_handler_err_actor.rs");
    t.compile_fail("tests/ui/result_reply_as_handler_err_group.rs");
    t.compile_fail("tests/ui/result_reply_as_handler_err_async.rs");
    // Group Watch reply rejection
    t.compile_fail("tests/ui/group_watch_reply_rejected.rs");
    // No sync mid-handler family reads, no sync ToFamily::send, no Ctx::declare_send_target
    t.compile_fail("tests/ui/sync_family_range_values_is_no_method.rs");
    t.compile_fail("tests/ui/sync_family_get_not_sync.rs");
    t.compile_fail("tests/ui/sync_to_family_send_is_no_method.rs");
    t.compile_fail("tests/ui/ctx_declare_send_target_is_no_method.rs");
}
