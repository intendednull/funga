//! Function-style actors. A function declares what it needs through its
//! parameters; registering it does the plumbing. The first parameter is the trigger (`In`);
//! after it any number (up to 12) of `Dep`, `Opt`, `Hold`, `Local`, `Out`, `Lookup`, `MyKey`,
//! `Ctx`. The output is the return value (wired at spawn) or `Out` parameters.
//!
//! Wiring is explicit: the function knows nothing about keys; setup code passes one
//! wiring value per parameter, in order, as a tuple. Wrong kind, wrong key type or a missing
//! parameter fail to compile.
pub mod build;
pub mod decl;
pub mod fns;
pub mod lockstep;
pub mod params;
pub mod runner;

pub use build::*;
pub use decl::*;
pub use params::*;
pub use runner::{MissingDep, Overlap, Restart};

use crate::chan::state::Cause;
use crate::seam::Instant;
use crate::system::{ActorRec, System};

/// What a function call can see besides its parameters.
pub struct CallCx<'s> {
    pub sys: &'s System,
    pub actor: &'s ActorRec,
    /// The cause of the trigger being handled; outputs inherit it.
    pub cause: Option<Cause>,
    pub now: Instant,
}

/// Passed to parameter initialisation at spawn.
pub struct InitCx<'s> {
    pub sys: &'s System,
    pub actor: &'s std::sync::Arc<ActorRec>,
    /// Slots this actor produces (status follows the actor).
    pub produces: Vec<std::sync::Arc<crate::slot::SlotCore>>,
}

/// Result of one run, for health accounting.
#[derive(Debug, Default)]
pub struct Outcome {
    pub error: Option<String>,
}
impl Outcome {
    pub fn ok() -> Self {
        Outcome { error: None }
    }
    pub fn err(e: String) -> Self {
        Outcome { error: Some(e) }
    }
}
