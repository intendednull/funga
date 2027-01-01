use funga_stroma::{CallError, Runtime};
use job_runner::{Latest, Runner, Submit};
use std::time::Duration;

fn exercise(rt: Runtime) {
    let (_handle, jobs) = rt.add(Runner, ()).unwrap();
    let submit = |id, text: &str| {
        let job = Submit { id, text: text.into() };
        rt.block_on(jobs.submit.ask_timeout(job, Duration::from_secs(3)))
            .unwrap()
    };

    assert_eq!(submit(7, "one\t two\nthree"), Ok(3));
    let completed = Some(Latest { result: Some((7, 3)) });
    assert_eq!(jobs.latest.get().unwrap(), completed);

    assert!(matches!(submit(8, &"x".repeat(2048)), Err(CallError::TooLarge { .. })));
    assert_eq!(jobs.latest.get().unwrap(), completed);

    assert_eq!(submit(9, ""), Ok(0));
    assert_eq!(jobs.latest.get().unwrap(), Some(Latest { result: Some((9, 0)) }));
}

#[test]
fn stepped() {
    exercise(Runtime::stepped(42));
}

#[test]
fn workers() {
    exercise(Runtime::builder().native_workers(2).build());
}
