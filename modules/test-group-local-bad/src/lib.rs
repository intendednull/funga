//! Test module that registers a per-handler `Local<u32>` on a handler group, which must fail
//! setup with a `SetupError` instructing the author to declare it once on the group.
use funga_stroma::{In, Local, Reply, Setup, SetupError, local_default};
use test_data_types::{HydrateCmd, HydrateState};

fn bad_per_handler_local(m: In<HydrateCmd>, st: &mut HydrateState, mut n: Local<u32>) -> Reply<(bool, String)> {
    *n = n.saturating_add(1);
    st.last_val = m.into_inner().0;
    Reply((true, st.last_val.clone()))
}

#[funga_stroma::module(
    name = "group-local-bad",
    memory_soft = 16_777_216,
    memory_strict = false,
    exports = [HydrateState, HydrateCmd],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let st = s.state::<HydrateState>(());
    let cmd = s.message::<HydrateCmd>(());
    s.group(st)
        .on_with(cmd, bad_per_handler_local, (local_default::<u32>(),));
    Ok(())
}
