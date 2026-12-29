//! Decisions for one stepped system. Fault selection never draws from the executor's random stream.
use crate::system::Sys;
use parking_lot::Mutex;
use std::{
    sync::{Arc, Weak},
    time::Duration,
};

/// Which operation to perturb. Delays are on the stepped clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// Refuse immediate admission, including a guest's window of reserved places.
    /// A waiting sender instead waits one virtual millisecond.
    Full,
    /// Hold a waiting sender, including a post's delivery task.
    Wait(Duration),
    /// Deliver an answer later, leaving the original deadline in place.
    Answer(Duration),
    /// Hold a newly nonempty mailbox, including its capacity charge.
    /// Later messages for that slot wait behind the first.
    Queued(Duration),
    /// Suspend a native handler after it has run, before publishing writes or sends.
    Commit(Duration),
    /// Fail a native handler at return and roll back its transaction.
    Fail,
    /// Crash a native handler at return: roll back its transaction, reset its `Local`s, and answer `Crashed`.
    Panic,
    /// Keep new family children on their way to being mounted.
    Mount(Duration),
    StoreDelay(Duration),
    StoreFull,
    StoreFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Issue {
    /// A handler finished successfully after receiving Full, or lost its one-way input to Full.
    PassedFull,
    /// A reserved message failed at commit, or a post dropped it.
    CommitLost,
    /// A committed one-way message was discarded when its mailbox closed.
    Discarded,
    /// A one-way message reached a handler that failed.
    Unanswered,
    /// A dynamic child could not be built.
    Child,
}

#[derive(Debug, Clone)]
struct Rule {
    target: String,
    fault: Fault,
    skip: u64,
    rate: u64,
    times: u64,
}

/// Match exact kind names or `*`. The first matching rule that fires wins.
/// At most eight faults fire per run, so even exhaustive shrinking takes at most 256 trials.
#[derive(Debug, Default, Clone)]
pub struct Plan {
    rules: Vec<Rule>,
    except: Vec<String>,
    expected: Vec<(Issue, String, u64)>,
}

impl Plan {
    pub fn once(self, target: impl Into<String>, fault: Fault) -> Self {
        self.one_in(target, fault, 1, 1)
    }
    /// Fail or delay only the given opportunity (one-based).
    pub fn nth(mut self, target: impl Into<String>, fault: Fault, n: u64) -> Self {
        self.rules.push(Rule {
            target: target.into(),
            fault,
            rate: 1,
            times: u64::from(n > 0),
            skip: n.saturating_sub(1),
        });
        self
    }
    /// One chance in `rate` per opportunity, at most `times` times. Zero disables the rule.
    pub fn one_in(mut self, target: impl Into<String>, fault: Fault, rate: u64, times: u64) -> Self {
        self.rules.push(Rule {
            target: target.into(),
            fault,
            rate,
            times,
            skip: 0,
        });
        self
    }
    pub fn except(mut self, target: impl Into<String>) -> Self {
        self.except.push(target.into());
        self
    }
    /// Require exactly this many reports. Use `*` for any target.
    pub fn expect(mut self, issue: Issue, target: impl Into<String>, count: u64) -> Self {
        self.expected.push((issue, target.into(), count));
        self
    }
}

/// The rule and its opportunity number, both starting at one.
pub type Choice = (usize, u64);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hit {
    pub choice: Choice,
    pub target: String,
    pub fault: Fault,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Incident {
    pub issue: Issue,
    pub target: String,
    pub detail: String,
    pub count: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    pub hits: Vec<Hit>,
    pub incidents: Vec<Incident>,
    /// Failed one-way deliveries with no later successful one-way run at the same slot.
    /// A later run does not prove that it repaired the previous input.
    pub not_resumed: std::collections::BTreeMap<u64, String>,
}

impl Report {
    pub fn count(&self, issue: Issue, target: &str) -> u64 {
        self.incidents
            .iter()
            .filter(|i| i.issue == issue && (target == "*" || target == i.target))
            .map(|i| i.count)
            .sum()
    }
}

#[derive(Debug)]
struct State {
    report: Report,
    attempts: Vec<u64>,
    replay: Option<Vec<Choice>>,
}

#[derive(Debug)]
pub struct Injector {
    pub system: Weak<Sys>,
    seed: u64,
    plan: Plan,
    state: Mutex<State>,
}

impl Injector {
    pub fn new(sys: &Arc<Sys>, seed: u64, plan: Plan, replay: Option<Vec<Choice>>) -> Self {
        let attempts = vec![0; plan.rules.len()];
        Self {
            system: Arc::downgrade(sys),
            seed,
            plan,
            state: Mutex::new(State {
                report: Report::default(),
                attempts,
                replay,
            }),
        }
    }

    pub fn hit(&self, kind: &str, accepts: impl Fn(Fault) -> bool) -> Option<Fault> {
        if self.plan.except.iter().any(|s| s == kind) {
            return None;
        }
        let mut st = self.state.lock();
        if st.report.hits.len() >= 8 {
            return None;
        }
        // Number even the opportunities shadowed by a preceding rule. Removing
        // that rule during shrinking must not shift the next rule to an earlier send.
        let mut selected = None;
        for (i, r) in self.plan.rules.iter().enumerate() {
            if (r.target != "*" && r.target != kind) || !accepts(r.fault) || r.rate == 0 {
                continue;
            }
            let attempt = st.attempts.get_mut(i)?;
            *attempt += 1;
            let choice = (i + 1, *attempt);
            if selected.is_some() || choice.1 <= r.skip {
                continue;
            }
            if let Some(mask) = &st.replay {
                if !mask.contains(&choice) {
                    continue;
                }
            } else {
                if st.report.hits.iter().filter(|h| h.choice.0 == choice.0).count() as u64 >= r.times {
                    continue;
                }
                let mut x = self.seed ^ (i as u64).rotate_left(32) ^ choice.1.wrapping_mul(0x9e3779b97f4a7c15);
                x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
                x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
                if !(x ^ (x >> 31)).is_multiple_of(r.rate) {
                    continue;
                }
            }
            selected = Some((choice, r.fault));
        }
        let (choice, fault) = selected?;
        st.report.hits.push(Hit {
            choice,
            target: kind.to_owned(),
            fault,
        });
        Some(fault)
    }

    pub fn failed(&self, slot: &crate::slot::SlotCore, why: &crate::CallError) {
        let name = slot.label();
        self.record(Issue::Unanswered, &slot.kind, format!("{name} {why}"));
        self.state.lock().report.not_resumed.insert(slot.id, name);
    }
    pub fn recovered(&self, slot: &crate::slot::SlotCore) {
        self.state.lock().report.not_resumed.remove(&slot.id);
    }
    pub fn record(&self, issue: Issue, target: &str, detail: impl Into<String>) {
        self.record_many(issue, target, detail, 1);
    }
    pub fn record_many(&self, issue: Issue, target: &str, detail: impl Into<String>, count: u64) {
        let detail = detail.into();
        let mut st = self.state.lock();
        if let Some(i) = st
            .report
            .incidents
            .iter_mut()
            .find(|i| i.issue == issue && i.target == target && i.detail == detail)
        {
            i.count += count;
        } else {
            st.report.incidents.push(Incident {
                issue,
                target: target.to_owned(),
                detail,
                count,
            });
        }
    }
    pub fn report(&self) -> Report {
        self.state.lock().report.clone()
    }

    pub fn check(&self) -> Result<(), String> {
        let report = self.report();
        for i in &report.incidents {
            if !self
                .plan
                .expected
                .iter()
                .any(|(what, to, _)| *what == i.issue && (to == "*" || *to == i.target))
            {
                return Err(format!("unexpected {:?} at {} ({})", i.issue, i.target, i.detail));
            }
        }
        for (issue, target, n) in &self.plan.expected {
            let got = report.count(*issue, target);
            if got != *n {
                return Err(format!("expected {n} {issue:?} at {target}, got {got}"));
            }
        }
        Ok(())
    }
}
