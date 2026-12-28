//! What the runtime knows of a post (`funga_stroma::Post`), whatever it carries.

use std::time::Duration;

/// How a post stands (`Runtime::posts`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostFacts {
    /// The plugin that made it.
    pub from: String,
    /// The slot it goes to.
    pub to: String,
    pub max: usize,
    /// Sent and not yet in the target's queue, with those of handlers that still run.
    pub waiting: usize,
    /// How long the oldest of them has waited since its commit; `None`: none does.
    pub oldest: Option<Duration>,
    /// Put into the target's queue, all in all.
    pub delivered: u64,
    /// Lost: their target was gone, or the plugin that made the post was removed.
    pub dropped: u64,
}

pub trait PostWatch: Send + Sync {
    fn facts(&self) -> PostFacts;
}
