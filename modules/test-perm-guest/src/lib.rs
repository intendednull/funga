//! Primary permissions, timers, mixed-batch, and diagnostics test module (`perm-guest`).

use funga_stroma::Setup;
use test_perm_types::{
    CorruptTargetState, GroupOptObs, GuestOwnBanner, GuestOwnRow, GuestTimerState, MixBatchHold, MixBatchMsg,
    MixBatchState, OptBackendCall, OptFamRow, OptFeedState, PartialRevokeObs, PermGuestCmd, ReqFeedState,
    ShapeMismatchGuestView, SiblingEv, SiblingPing, StoreGet, StorePut, wire_perm_guest,
};

#[funga_stroma::module(
    name = "perm-guest",
    version = "7.1.0",
    memory_soft = 8_388_608,
    opt_clock,
    opt_random,
    exports = [
        PartialRevokeObs,
        GroupOptObs,
        SiblingPing,
        MixBatchHold,
        MixBatchMsg,
        MixBatchState,
        GuestTimerState,
        GuestOwnBanner,
        PermGuestCmd,
    ],
    export_dynamic = [GuestOwnRow],
    needs = [
        read(ReqFeedState),
        opt_read(OptFeedState),
        opt_read(OptFamRow),
        opt_sub(SiblingEv),
        opt_call(OptBackendCall),
        opt_call(StorePut),
        opt_call(StoreGet),
        opt_read(CorruptTargetState),
        opt_read(ShapeMismatchGuestView),
    ],
)]
fn entry(s: &mut Setup) {
    wire_perm_guest(s);
}
