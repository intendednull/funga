//! [`Post`]: a queue between a handler that can neither wait nor decline and a target that may be full. Native plugins only.

use crate::codec::{Codec, RequestKind};
use crate::handles::{To, imp};
use crate::native_rt::{NativeTasks, at_commit_native};
use funga_stroma_core::CallError;
use funga_stroma_core::notify::Notify;
use funga_stroma_core::post::PostWatch;
use funga_stroma_core::system::System;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

/// The post from one plugin to one target, made with [`crate::Setup::post`]. Copies are the same
/// post. Give it to handlers in a `Config` or a `Local`.
///
/// Use this when a handler cannot drop messages (`let _ = to.try_send(msg)`) and cannot wait or
/// decline. `send` needs no place at the target: a task of the plugin delivers the messages one
/// after another, waiting for room each time.
///
/// - Delivered with the commit of the handler, like every send; not at all if the handler fails.
/// - Ordered for everything sent through this post. A direct `try_send` to the same target takes its
///   place at once and bypasses messages waiting here, so use one way per target.
/// - Bounded: below the limit, `send` never returns `Full`. At the limit it returns an error
///   naming the post, and the handler should fail with it (`?`): the target is not keeping up.
/// - Ends with its plugin; any waiting messages are dropped. A message whose target is gone is
///   dropped too, and the next one is tried. Both are counted in [`PostFacts::dropped`] and
///   `Runtime::commit_send_failures`, and the first in a row is logged.
///
/// The post limits its count separately from the target queue. Budget both when sending large frames. Where the sender can
/// be slowed down, [`crate::Setup::forward`] or declining is better: they buffer nothing.
pub struct Post<M: Send + 'static>(Arc<Inner<M>>);

impl<M: Send + 'static> Clone for Post<M> {
    fn clone(&self) -> Self {
        Post(self.0.clone())
    }
}

impl<M: Send + 'static> std::fmt::Debug for Post<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.facts().fmt(f)
    }
}

pub use funga_stroma_core::post::PostFacts;

struct Inner<M> {
    /// Not its owner: the runtime ends although somebody still holds a post.
    sys: std::sync::Weak<funga_stroma_core::system::Sys>,
    from: String,
    to: String,
    target: funga_stroma_core::slot::HandleId,
    max: usize,
    queue: Mutex<Queue<M>>,
    /// Taken in the queue, by a handler that still runs, or in the task's hand.
    taken: AtomicUsize,
    came: Arc<Notify>,
    delivered: AtomicU64,
    dropped: AtomicU64,
}

struct Queue<M> {
    /// With the time of the commit, on the runtime's clock.
    waiting: VecDeque<(u64, M)>,
    /// Of the one in the task's hand.
    leaving: Option<u64>,
    ended: bool,
}

impl<M: Send + 'static> Inner<M> {
    fn now(&self) -> u64 {
        self.sys.upgrade().map_or(0, |sys| sys.rt.now().0)
    }

    fn drop_some(&self, n: usize, why: &CallError, log: bool) {
        let n64 = n as u64;
        self.dropped.fetch_add(n64, Ordering::Relaxed);
        self.taken.fetch_sub(n, Ordering::SeqCst);
        let Some(sys) = self.sys.upgrade().map(System) else {
            return;
        };
        let mut unsaid = n64;
        if log && n > 0 {
            sys.record_commit_send_failure(
                0,
                0,
                &format!("{} (the post of {}, {n} waiting)", self.to, self.from),
                why,
            );
            unsaid -= 1;
        }
        #[cfg(feature = "faults")]
        if unsaid > 0
            && let Some(c) = sys.ledger.faults.get()
        {
            c.record_many(crate::faults::Issue::CommitLost, &self.to, why.to_string(), unsaid);
        }
        sys.commit_send_failures.fetch_add(unsaid, Ordering::Relaxed);
    }
}

impl<M: Send + 'static> PostWatch for Inner<M> {
    fn facts(&self) -> PostFacts {
        let oldest = {
            let queue = self.queue.lock();
            queue.leaving.or_else(|| queue.waiting.front().map(|(at, _)| *at))
        };
        PostFacts {
            from: self.from.clone(),
            to: self.to.clone(),
            max: self.max,
            waiting: self.taken.load(Ordering::SeqCst),
            oldest: oldest.map(|at| Duration::from_nanos(self.now().saturating_sub(at))),
            delivered: self.delivered.load(Ordering::Relaxed),
            dropped: self.dropped.load(Ordering::Relaxed),
        }
    }
}

/// A place in the post, given back if the handler fails.
struct Place<M: Send + 'static>(Option<Arc<Inner<M>>>);

impl<M: Send + 'static> Place<M> {
    fn fill(mut self, msg: M) {
        let Some(post) = self.0.take() else { return };
        let now = post.now();
        let mut queue = post.queue.lock();
        if queue.ended {
            drop(queue);
            post.drop_some(
                1,
                &CallError::Gone("the plugin that made the post was removed".into()),
                true,
            );
            return;
        }
        queue.waiting.push_back((now, msg));
        drop(queue);
        post.came.notify();
    }
}

impl<M: Send + 'static> Drop for Place<M> {
    fn drop(&mut self) {
        if let Some(post) = self.0.take() {
            post.taken.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl<M: RequestKind + Codec + Send + 'static> Post<M> {
    /// Send `msg` with the commit of the handler that runs (where there is none, at once). Never `Full`. `Failed` at the post's limit,
    /// `Gone` when the plugin that made it has been removed. A message larger than the
    /// current target's per-place limit gives `TooLarge` before taking a place in the post.
    /// Removal or replacement before delivery may still cause a counted drop.
    pub fn send(&self, msg: M) -> Result<(), CallError> {
        let post = &self.0;
        if post.queue.lock().ended {
            return Err(CallError::Gone(format!(
                "the post to `{}` ended with the plugin that made it, {}",
                post.to, post.from
            )));
        }
        if let Ok((_, core)) = funga_stroma_core::system::resolve_follow_handle(post.target)
            && let Some(limits) = core.queue_limits()
        {
            let limit = limits.queue.per_message();
            let size = msg
                .message_size()
                .ok_or_else(|| CallError::Failed("cannot measure posted message".into()))?;
            if size > limit {
                return Err(CallError::TooLarge { size, limit });
            }
        }
        if post.taken.fetch_add(1, Ordering::SeqCst) >= post.max {
            post.taken.fetch_sub(1, Ordering::SeqCst);
            let oldest = post.facts().oldest.unwrap_or_default();
            return Err(CallError::Failed(format!(
                "the post of {} to `{}` is at its limit: {} messages wait in it, the oldest for {} ms. Its target does not keep up, or nobody serves it",
                post.from,
                post.to,
                post.max,
                oldest.as_millis(),
            )));
        }
        let place = Place(Some(post.clone()));
        at_commit_native(move || place.fill(msg));
        Ok(())
    }

    /// How it stands now.
    pub fn facts(&self) -> PostFacts {
        PostWatch::facts(&*self.0)
    }

    pub(crate) fn open(
        sys: &System,
        tasks: &NativeTasks,
        from: String,
        to: To<M>,
        max: usize,
    ) -> Result<Self, CallError> {
        let (_, core) = funga_stroma_core::system::resolve_follow_handle(to.id)?;
        let inner = Arc::new(Inner {
            sys: Arc::downgrade(&sys.0),
            from,
            to: core.label(),
            target: to.id,
            max,
            queue: Mutex::new(Queue {
                waiting: VecDeque::new(),
                leaving: None,
                ended: false,
            }),
            taken: AtomicUsize::new(0),
            came: Notify::new(),
            delivered: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
        });
        let watched: Arc<dyn PostWatch> = inner.clone();
        let end = End(inner.clone());
        tasks.spawn(&format!("post to {}", M::NAME), async move { end.run(to).await })?;
        sys.watch_post(Arc::downgrade(&watched));
        Ok(Post(inner))
    }
}

/// The task's end: with it the post ends.
struct End<M: Send + 'static>(Arc<Inner<M>>);

impl<M: Send + 'static> Drop for End<M> {
    fn drop(&mut self) {
        let left = {
            let mut queue = self.0.queue.lock();
            queue.ended = true;
            let leaving = usize::from(queue.leaving.take().is_some());
            let waiting = std::mem::take(&mut queue.waiting);
            (waiting.len() + leaving, waiting)
        };
        self.0.drop_some(
            left.0,
            &CallError::Gone("the plugin that made the post was removed".into()),
            true,
        );
    }
}

impl<M: RequestKind + Codec + Send + 'static> End<M> {
    async fn run(self, to: To<M>) {
        let post = &*self.0;
        let mut came = post.came.listener_from(0);
        // One line for a target that is gone, not one for each message.
        let mut told = false;
        loop {
            let next = {
                let mut queue = post.queue.lock();
                let next = queue.waiting.pop_front();
                queue.leaving = next.as_ref().map(|(at, _)| *at);
                next
            };
            let Some((_, msg)) = next else {
                came.changed().await;
                continue;
            };
            let sent = imp::send_wait(imp::Destination::Named(to.id), msg).await;
            post.queue.lock().leaving = None;
            match sent {
                Ok(()) => {
                    post.delivered.fetch_add(1, Ordering::Relaxed);
                    post.taken.fetch_sub(1, Ordering::SeqCst);
                    told = false;
                }
                Err(why) => {
                    post.drop_some(1, &why, !told);
                    told = true;
                }
            }
        }
    }
}
