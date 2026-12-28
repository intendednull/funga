//! Repeatable tests of refusals, delays and handler failures. Enable the `faults` feature in tests.
//! The default build omits the probes. No plan is installed on worker runtimes.
//!
//! ```
//! use funga_stroma::faults::{Fault, Plan, sweep};
//! sweep(0..32, [Plan::default().once("example/Line@1", Fault::Full)], |rt| {
//!     // Build a fresh assembly here. Drive the clock through the last expected effect.
//!     rt.run_until_settled(1000);
//!     Ok(())
//! }).unwrap();
//! ```
//!
//! A sweep checks unobserved failures after each trial. Declare deliberate recoveries
//! with `Plan::expect`. A Full followed by success cannot tell us whether a handler kept
//! the message. Assert that it did before accepting such a report.
use crate::{CallError, Runtime};
use funga_stroma_core::faults::Injector;
pub use funga_stroma_core::faults::{Choice, Fault, Hit, Incident, Issue, Plan, Report};
use funga_stroma_core::seam::RuntimeHostAccess;
use std::fmt;

impl Runtime {
    fn install(&self, plan: Plan, choices: Option<Vec<Choice>>) -> Result<&Injector, String> {
        let seed = self.fault_seed().ok_or("fault plans require a stepped runtime")?;
        let sys = self.host_system();
        let cell = &sys.ledger.faults;
        cell.set(Injector::new(&sys.0, seed, plan, choices))
            .map_err(|_| "this runtime already has a plan")?;
        cell.get().ok_or_else(|| "missing fault plan".to_string())
    }

    /// Test a runtime already assembled by a harness. Only subsequent operations are observed.
    pub fn fault_case(&self, plan: Plan, case: impl FnOnce() -> Result<(), String>) -> Result<Report, String> {
        let injector = self.install(plan, None)?;
        case()?;
        injector.check()?;
        Ok(injector.report())
    }

    pub fn fault_report(&self) -> Report {
        self.host_system()
            .ledger
            .faults
            .get()
            .map(Injector::report)
            .unwrap_or_default()
    }

    /// A store calls this before doing I/O, using a stable name per operation.
    pub async fn store_fault(&self, operation: &str) -> Result<(), CallError> {
        let sys = self.host_system();
        let fault = sys.ledger.faults.get().and_then(|c| {
            c.hit(operation, |f| {
                matches!(f, Fault::StoreDelay(_) | Fault::StoreFull | Fault::StoreFailed)
            })
        });
        match fault {
            Some(Fault::StoreFull) => Err(CallError::Full),
            Some(Fault::StoreFailed) => Err(CallError::Failed(format!("{operation} failed by request"))),
            Some(Fault::StoreDelay(d)) => {
                sys.rt.sleep(d).await;
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

/// A failing case and the smallest subset of the original injections that reproduces its error.
#[derive(Clone)]
pub struct Failure {
    pub seed: u64,
    pub plan: usize,
    pub reason: String,
    pub report: Report,
}

impl Failure {
    pub fn replay(&self) -> String {
        let ids = self
            .report
            .hits
            .iter()
            .map(|h| format!("{}.{}", h.choice.0, h.choice.1))
            .collect::<Vec<_>>()
            .join(",");
        format!("{}:{}:{ids}", self.seed, self.plan)
    }
}
impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "env STROMA_REPLAY={} cargo test --features faults -- {} --include-ignored  # {}",
            self.replay(),
            std::thread::current().name().unwrap_or(""),
            self.reason.replace(['\r', '\n'], " ")
        )
    }
}
impl fmt::Debug for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for Failure {}

fn parse(s: &str) -> Option<(u64, usize, Vec<Choice>)> {
    let (seed, tail) = s.split_once(':')?;
    let (index, ids) = tail.split_once(':')?;
    let choices = ids
        .split(',')
        .filter(|s| !s.is_empty())
        .map(|item| {
            let (rule, visit) = item.split_once('.')?;
            Some((rule.parse().ok()?, visit.parse().ok()?))
        })
        .collect::<Option<Vec<_>>>()?;
    Some((seed.parse().ok()?, index.parse().ok()?, choices))
}

/// Each run gets a fresh runtime. Return a stable error per broken invariant so
/// shrinking cannot confuse two failures. Keep external state out of the closure.
/// Set STROMA_REPLAY to the printed token to run just that subset.
pub fn sweep(
    seeds: impl IntoIterator<Item = u64>,
    plans: impl AsRef<[Plan]>,
    case: impl Fn(&Runtime) -> Result<(), String>,
) -> Result<(), Failure> {
    let plans = plans.as_ref();
    let trial = |seed: u64, index: usize, mask: Option<Vec<Choice>>| {
        let rt = Runtime::stepped(seed);
        let run = || {
            let plan = plans.get(index).ok_or("unknown plan")?;
            let control = rt.install(plan.clone(), mask)?;
            case(&rt)?;
            control.check()
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run))
            .unwrap_or_else(|e| Err(funga_stroma_core::func::runner::panic_msg(&e)));
        result.map_err(|reason| Failure {
            seed,
            plan: index,
            reason,
            report: rt.fault_report(),
        })
    };
    if let Ok(token) = std::env::var("STROMA_REPLAY") {
        let Some((seed, index, choices)) = parse(&token) else {
            return Err(Failure {
                seed: 0,
                plan: 0,
                reason: "invalid STROMA_REPLAY".into(),
                report: Report::default(),
            });
        };
        return trial(seed, index, Some(choices));
    }
    for seed in seeds {
        for index in 0..plans.len() {
            let Err(failure) = trial(seed, index, None) else {
                continue;
            };
            let hits = &failure.report.hits;
            for size in 0..hits.len() {
                for subset in 0u16..(1u16 << hits.len()) {
                    if subset.count_ones() as usize != size {
                        continue;
                    }
                    let choices = hits
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| subset & (1 << i) != 0)
                        .map(|(_, h)| h.choice)
                        .collect();
                    if let Err(smaller) = trial(seed, index, Some(choices))
                        && smaller.reason == failure.reason
                    {
                        return Err(smaller);
                    }
                }
            }
            return Err(failure);
        }
    }
    Ok(())
}
