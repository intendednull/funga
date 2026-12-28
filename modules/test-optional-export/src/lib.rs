//! Test module declaring optional exports (`opt-exp/ExtraState@1` and `opt-exp/ExtraCmd@1`).
//! Starts cleanly when ungranted, refuses forced non-optional open, and serves them when granted.
use funga_stroma::{Config, In, Reply, Setup, SetupError};
use test_data_types::{OptExtraCmd, OptExtraState, OptStatusCmd, OptStatusReply};

#[derive(Clone, Copy)]
struct OptFlags {
    extra_state_granted: bool,
    extra_cmd_granted: bool,
}

fn on_extra_cmd(m: In<OptExtraCmd>) -> Reply<String> {
    Reply(format!("opt-ok:{}", m.0))
}

async fn on_status(cmd: In<OptStatusCmd>, flags: Config<OptFlags>) -> Reply<OptStatusReply> {
    let forced_err = if cmd.force_open_ungranted {
        #[cfg(target_arch = "wasm32")]
        {
            // Try to force-open the ungranted optional export via raw non-optional declare;
            // the host must refuse with Refused(NotOwner).
            funga_stroma::guest_rt::open_slot_raw_async(
                "opt-exp/ExtraCmd@1",
                2,
                &[],
                funga_stroma::v2_wire::OPEN_FLAG_DECLARE,
            )
            .await
            .err()
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            None
        }
    } else {
        None
    };
    Reply(OptStatusReply {
        extra_state_granted: flags.extra_state_granted,
        extra_cmd_granted: flags.extra_cmd_granted,
        forced_err,
    })
}

#[funga_stroma::module(
    name = "opt-export",
    memory_soft = 16_777_216,
    memory_strict = false,
    exports = [OptStatusCmd],
    export_optional = [OptExtraState, OptExtraCmd],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let extra_state = s.optional_state_with(
        (),
        OptExtraState {
            tag: "optional-live".into(),
        },
    );
    let extra_cmd = s.optional_message::<OptExtraCmd>(());
    if let Some(cmd) = extra_cmd {
        s.actor(on_extra_cmd, cmd);
    }
    let flags = OptFlags {
        extra_state_granted: extra_state.is_some(),
        extra_cmd_granted: extra_cmd.is_some(),
    };
    let status_cmd = s.message::<OptStatusCmd>(());
    s.actor(on_status, (status_cmd, flags));
    Ok(())
}
