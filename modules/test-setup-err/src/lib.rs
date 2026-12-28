//! Test module whose `entry` returns `Err(SetupError)` so the module ends as `NeverStarted`.
use funga_stroma::{Setup, SetupError};

#[funga_stroma::module("setup-err")]
fn entry(_s: &mut Setup) -> Result<(), SetupError> {
    Err(SetupError::new(
        "setup-err/config",
        "invalid startup configuration",
        "provide a valid positive threshold",
    ))
}
