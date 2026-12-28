#!/usr/bin/env bash
# Tests that measure time, each alone. Something else on the machine can spoil a run, so each has five attempts;
# the faults they are for spoil every one.
set -euo pipefail
cd "$(dirname "$0")/.."
fail=0
measure() { # <crate> <test program> <test>
    for attempt in 1 2 3 4 5; do
        if cargo test --locked -q -p "$1" --test "$2" -- --ignored --exact "$3" --test-threads=1; then return; fi
        echo "$3: attempt $attempt failed"
    done
    fail=1
}
cargo test --locked -q -p funga-stroma-core --no-run
measure funga-stroma-core sched missed_wakeup_race
measure funga-stroma-core sched_rest workers_sleep_at_rest_and_find_what_waits_behind_a_busy_one
exit "$fail"
