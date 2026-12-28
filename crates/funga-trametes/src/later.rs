//! A look that is taken only while something is left to do.
//!
//! `Setup::every` looks for as long as the program lives, whether anything is left or not, and each look wakes a thread. Here
//! whoever leaves something over says so, and it is looked at once, a moment later. At rest nothing runs.

use async_channel::{Sender, bounded};
use funga_stroma::{CallError, Setup, SetupError};
use std::time::Duration;

/// Clones are the same one.
#[derive(Clone)]
pub(crate) struct Later(Sender<()>);

impl Later {
    /// `look` is asked `delay` after the first [`Later::soon`] since it was asked last. If it fails it is asked again after a
    /// while, since what it was to do is still to be done.
    pub fn new<F, W>(s: &Setup, name: &str, delay: Duration, look: F) -> Result<Self, SetupError>
    where
        F: Fn() -> W + Send + 'static,
        W: Future<Output = Result<(), CallError>> + Send,
    {
        let (soon, wanted) = bounded(1);
        let work = async move {
            while wanted.recv().await.is_ok() {
                let mut wait = delay;
                loop {
                    if !wait.is_zero() && funga_stroma::sleep(wait).await.is_err() {
                        return;
                    }
                    // What was left over until now is seen by this look, and what is from here on by the next one.
                    let _ = wanted.try_recv();
                    match look().await {
                        Ok(()) => break,
                        Err(CallError::Gone(_) | CallError::Stopped) => return,
                        // Without a delay it would ask without end.
                        Err(_) => wait = delay.max(Duration::from_millis(10)),
                    }
                }
            }
        };
        s.native_tasks()
            .spawn(name, work)
            .map_err(|e| SetupError::new(name, format!("{e:?}"), "give the runtime native workers"))?;
        Ok(Self(soon))
    }

    /// Something is left. It can be said anywhere and as often as one likes, and does not wait for a handler's commit, so it
    /// also holds if the handler fails.
    pub fn soon(&self) {
        // If the channel is full it has been said already.
        let _ = self.0.try_send(());
    }
}
