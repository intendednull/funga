//! Session-wide process termination and OS process identity helpers.
//!
//! Exported both for [`crate::ptys::Ptys`] and as plain functions for out-of-process workers
//! that must clean up PTY sessions they no longer own.
//!
//! This module contains no `unsafe` code.

#![deny(unsafe_code)]

use std::time::Duration;

/// Default grace period between `SIGHUP`+`SIGCONT` and `SIGKILL` when ending a session.
pub const DEFAULT_KILL_GRACE: Duration = Duration::from_secs(1);

/// Default grace period between `SIGTERM`+`SIGCONT` and `SIGKILL` in [`end_tree`].
pub const DEFAULT_TREE_GRACE: Duration = Duration::from_secs(2);

/// OS identity of a process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessIdentity {
    pub pid: u32,
    /// POSIX session ID (`sid`). Equals `pid` for a session leader.
    pub sid: u32,
    /// Process start time in kernel clock ticks since boot (field 22 of `/proc/<pid>/stat`
    /// on Linux). `None` on platforms without `/proc` (such as macOS).
    pub start_time_ticks: Option<u64>,
}

/// Outcome of [`end_session`] / [`end_session_async`] / [`end_tree`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EndSessionReport {
    /// How many distinct processes were sent the first signal (`SIGHUP`, or `SIGTERM` for
    /// [`end_tree`]) + `SIGCONT`.
    pub hup_sent: usize,
    /// How many distinct session processes were escalated to `SIGKILL` after the grace window.
    pub kill_sent: usize,
    /// PIDs still observed alive (non-zombie) in the session after escalation.
    pub still_alive: Vec<u32>,
    /// `true` when signalling was refused because the session leader PID was reused by a
    /// different process (or is not the leader of `sid`), or because `sid` names PID 0/1 or
    /// the caller's own PID/session.
    pub refused: bool,
}

/// Read the OS identity (`pid`, `sid`, and on Linux `start_time_ticks`) of a live or zombie
/// process. Returns `None` if the process does not exist or cannot be inspected.
pub fn read_process_identity(pid: u32) -> Option<ProcessIdentity> {
    #[cfg(target_os = "linux")]
    {
        let stat = linux::read_proc_stat(pid)?;
        Some(ProcessIdentity {
            pid: stat.pid,
            sid: stat.sid,
            start_time_ticks: Some(stat.start_time),
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let rpid = rustix::process::Pid::from_raw(i32::try_from(pid).ok()?)?;
        let sid = rustix::process::getsid(Some(rpid)).ok()?;
        let sid_u32 = u32::try_from(sid.as_raw_nonzero().get()).ok()?;
        Some(ProcessIdentity {
            pid,
            sid: sid_u32,
            start_time_ticks: None,
        })
    }
}

/// End every process belonging to PTY session `sid` (blocking; call off any reactor or handler).
///
/// Sends `SIGHUP` and `SIGCONT` to every verified live member of session `sid`, waits up to
/// `grace` (returning early as soon as no live non-zombie members remain), and escalates any
/// survivors (including newly spawned members of `sid`) to `SIGKILL`.
///
/// # Identity verification & PID reuse safety
/// - Refuses to signal PID 0, PID 1, the caller's own PID, or the caller's own session.
/// - On Linux:
///   - If `expected_leader_start_time` is `Some(t)` and `/proc/<sid>/stat` exists with a
///     different start time or `sid != target_sid`, refuses immediately without signalling
///     anything (`report.refused == true`). If the leader already exited and was reaped, only
///     members whose `start_time >= t` are eligible.
///   - Discovers every member of `sid` across `/proc` (so background jobs placed in their own
///     process groups by an interactive shell, or reparented to PID 1, are still found).
///   - Pins each target with `pidfd_open` (atomically close-on-exec; falls back to `kill` if
///     the kernel returns `ENOSYS`/`EPERM`), re-verifies `/proc/<pid>/stat` `(sid, start_time)`
///     immediately after opening the pidfd and immediately before every signal, and delivers
///     signals via `pidfd_send_signal`.
/// - On macOS / other Unix (without `/proc` or `pidfd`):
///   - Snapshots processes via `/bin/ps -A -ww -o pid= -o ppid= -o pgid= -o lstart=`
///     (`LC_ALL=C`) and filters by kernel `getsid(pid) == sid` (falling back to descendant/pgid
///     matching if `getsid` fails).
///   - Re-checks `getsid(pid) == sid` and `ps -p <pid> -o lstart=` immediately before each
///     signal. Because macOS has no `pidfd`, a narrow kernel TOCTOU window remains between
///     verification and `kill()`, and `lstart` has 1-second resolution.
pub fn end_session(sid: u32, expected_leader_start_time: Option<u64>, grace: Duration) -> EndSessionReport {
    #[cfg(target_os = "linux")]
    {
        linux::end_linux(sid, expected_leader_start_time, grace, linux::Reach::Session, || {})
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = expected_leader_start_time;
        unix_other::end_session_unix(sid, grace, rustix::process::Signal::HUP)
    }
}

/// End a child that leads its own session and everything it started (blocking, as
/// [`end_session`]): `SIGTERM` and `SIGCONT`, up to `grace` to end by themselves, then `SIGKILL`.
///
/// Reaches further than [`end_session`]: on Linux also its descendants that made sessions of their
/// own (for example detached subshells), and whatever runs in those sessions. A process that left
/// both the session and the parent chain before the call (`setsid` and its parent gone) is not
/// found. On other Unix systems it reaches as far as [`end_session`], with `SIGTERM` first.
///
/// Nothing foreign is signalled even if pids are used again meanwhile. (One case cannot be told apart from
/// outside, for a caller that does not hold the child: before the call its session had emptied, a stranger
/// got the number, started something and ended. Such a caller needs a proof of its own.) Holding the child unreaped until
/// this returns keeps its own pid from being used again, and so its session from being lost sight of.
pub fn end_tree(pid: u32, expected_start_time: Option<u64>, grace: Duration) -> EndSessionReport {
    end_tree_then(pid, expected_start_time, grace, || {})
}

/// [`end_tree`], calling `after_first` when everything found at the start has its first signal (or
/// dropping it uncalled if there was nothing to signal).
pub(crate) fn end_tree_then(
    pid: u32,
    expected_start_time: Option<u64>,
    grace: Duration,
    after_first: impl FnOnce(),
) -> EndSessionReport {
    #[cfg(target_os = "linux")]
    {
        linux::end_linux(pid, expected_start_time, grace, linux::Reach::Tree, after_first)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (after_first, expected_start_time);
        unix_other::end_session_unix(pid, grace, rustix::process::Signal::TERM)
    }
}

/// Async wrapper over [`end_session`] that runs on the `blocking` thread pool so it never
/// blocks an async reactor or handler.
pub async fn end_session_async(sid: u32, expected_leader_start_time: Option<u64>, grace: Duration) -> EndSessionReport {
    blocking::unblock(move || end_session(sid, expected_leader_start_time, grace)).await
}

// /proc parser (compiled everywhere for unit testing)

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) struct ProcStat {
    pub(crate) pid: u32,
    pub(crate) state: char,
    pub(crate) ppid: u32,
    pub(crate) pgrp: u32,
    pub(crate) sid: u32,
    pub(crate) start_time: u64,
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
impl ProcStat {
    pub(crate) fn is_live(&self) -> bool {
        self.state != 'Z' && self.state != 'X' && self.state != 'x'
    }
}

/// Parse one `/proc/<pid>/stat` line.
///
/// Format: `pid (comm) state ppid pgrp session ... starttime ...` where `comm` may contain
/// spaces and parentheses, so we split at the last `')'`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn parse_proc_stat(pid: u32, raw: &str) -> Option<ProcStat> {
    let rparen = raw.rfind(')')?;
    let after = raw.get(rparen.checked_add(1)?..)?;
    let mut fields = after.split_whitespace();
    // After ')': 0=state, 1=ppid, 2=pgrp, 3=session, ..., 19=starttime (field 22 overall).
    let state = fields.next()?.chars().next()?;
    let ppid_raw = fields.next()?.parse::<i32>().ok()?;
    let ppid = u32::try_from(ppid_raw).unwrap_or(0);
    let pgrp = u32::try_from(fields.next()?.parse::<i32>().ok()?).ok()?;
    let sid = u32::try_from(fields.next()?.parse::<i32>().ok()?).ok()?;
    // Indices 4..=18 are 15 fields; `.nth(15)` skips them and returns index 19 (`starttime`).
    let start_time = fields.nth(15)?.parse::<u64>().ok()?;
    Some(ProcStat {
        pid,
        state,
        ppid,
        pgrp,
        sid,
        start_time,
    })
}

/// One row from `ps -A -ww -o pid= -o ppid= -o pgid= -o lstart=` (used on macOS/BSD,
/// kept platform-independent so unit tests and clippy verify it on Linux too).
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) struct PsRow {
    pub(crate) pid: u32,
    pub(crate) ppid: u32,
    pub(crate) pgid: u32,
    pub(crate) lstart: String,
}

#[allow(dead_code)]
pub(crate) fn parse_ps_row(line: &str) -> Option<PsRow> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return None;
    }
    let (pid_s, rest) = trimmed.split_once(char::is_whitespace)?;
    let (ppid_s, rest) = rest.trim_start().split_once(char::is_whitespace)?;
    let (pgid_s, rest) = rest.trim_start().split_once(char::is_whitespace)?;
    let lstart = rest.trim();
    if lstart.is_empty() {
        return None;
    }
    let pid = pid_s.parse::<u32>().ok()?;
    let ppid = ppid_s.parse::<u32>().ok()?;
    let pgid = pgid_s.parse::<u32>().ok()?;
    Some(PsRow {
        pid,
        ppid,
        pgid,
        lstart: lstart.to_owned(),
    })
}

// Linux implementation

#[cfg(target_os = "linux")]
mod linux {
    use super::{EndSessionReport, ProcStat, parse_proc_stat};
    use rustix::fd::OwnedFd;
    use rustix::io::Errno;
    use rustix::process::{Pid, PidfdFlags, Signal, getsid, kill_process, pidfd_open, pidfd_send_signal};
    use std::collections::{BTreeMap, BTreeSet};
    use std::fs;
    use std::time::{Duration, Instant};

    const POLL_STEP: Duration = Duration::from_millis(15);
    const KILL_CONFIRM_WINDOW: Duration = Duration::from_millis(500);
    const KILL_SWEEP_STEP: Duration = Duration::from_millis(10);

    pub(super) fn read_proc_stat(pid: u32) -> Option<ProcStat> {
        let raw = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        parse_proc_stat(pid, &raw)
    }

    /// How far an ending reaches.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum Reach {
        /// The processes of the session. First signal: `SIGHUP`.
        Session,
        /// Also every descendant, with the sessions they made. First signal: `SIGTERM`.
        Tree,
    }

    /// The process table, so that tests can stage what the real one only does by bad luck.
    trait Table {
        /// Every process, read one after the other: not one instant.
        fn all(&self) -> Vec<ProcStat>;
        fn one(&self, pid: u32) -> Option<ProcStat>;

        /// `p` as it is now, if it is still the same process in the same session.
        fn same(&self, p: &ProcStat) -> Option<ProcStat> {
            self.one(p.pid)
                .filter(|now| now.start_time == p.start_time && now.sid == p.sid)
        }
    }

    struct Proc;

    impl Table for Proc {
        fn all(&self) -> Vec<ProcStat> {
            let Ok(dir) = fs::read_dir("/proc") else {
                return Vec::new();
            };
            let pids = dir
                .flatten()
                .filter_map(|e| e.file_name().into_string().ok()?.parse::<u32>().ok());
            pids.filter_map(read_proc_stat).collect()
        }

        fn one(&self, pid: u32) -> Option<ProcStat> {
            read_proc_stat(pid)
        }
    }

    /// The sessions being ended: the target's, and with [`Reach::Tree`] each one a descendant was
    /// seen in, so that a process whose parent ends first is still found by its session.
    ///
    /// A pid and a session id are free again once nothing carries them, and somebody else may get the
    /// same number at any moment. So neither is ever taken for proof:
    /// - A session stays in scope only by a witness: a process seen in it before that is still
    ///   there (a zombie will do). As long as one process is in a session its id cannot be given away.
    ///   Without a witness the session is out for good, even if its number shows up again.
    /// - A descendant is taken only if it still names its parent when read again, and the parent,
    ///   read after that, is still the one first seen.
    ///
    /// What is missed by this (a session all of whose known processes ended between two looks, having
    /// started new ones) lives on; nothing foreign is ever signalled.
    struct Scope<'a, T> {
        table: &'a T,
        target: u32,
        /// The processes last seen in each session. `None` until the first look, which takes the
        /// target on the caller's word.
        seen: Option<BTreeMap<u32, Vec<ProcStat>>>,
        reach: Reach,
        min_start_time: Option<u64>,
        own_pid: u32,
        own_sid: Option<u32>,
    }

    impl<T: Table> Scope<'_, T> {
        /// Every live process in scope now.
        fn scan(&mut self) -> Vec<ProcStat> {
            let mut all = self.table.all();
            all.retain(|p| p.pid > 1 && p.pid != self.own_pid && self.min_start_time.is_none_or(|t| t <= p.start_time));

            let mut found: BTreeMap<u32, ProcStat> = BTreeMap::new();
            match self.seen.take() {
                None => {
                    // The target's pid in other hands: its session is over.
                    let taken = |p: &ProcStat| {
                        p.pid == self.target
                            && (p.sid != self.target || self.min_start_time.is_some_and(|t| t != p.start_time))
                    };
                    // Asked before and after too: a stranger that got the number while the table was being
                    // read may be missing from it, with its children there.
                    let free = || self.table.one(self.target).is_none_or(|p| !taken(&p));
                    if free() && !all.iter().any(taken) {
                        let members = all.iter().filter(|p| p.sid == self.target);
                        let members: Vec<ProcStat> = members.filter_map(|p| self.table.same(p)).collect();
                        if free() {
                            found.extend(members.into_iter().map(|p| (p.pid, p)));
                        }
                    }
                }
                Some(seen) => {
                    for (sid, witnesses) in seen {
                        found.extend(self.members(sid, &witnesses, &all).into_iter().map(|p| (p.pid, p)));
                    }
                }
            }
            loop {
                let children: Vec<ProcStat> = all
                    .iter()
                    .filter(|p| self.reach == Reach::Tree && !found.contains_key(&p.pid) && Some(p.sid) != self.own_sid)
                    .filter_map(|p| self.child(p, found.get(&p.ppid)?))
                    .collect();
                if children.is_empty() {
                    break;
                }
                let known: BTreeSet<u32> = found.values().map(|m| m.sid).collect();
                found.extend(children.iter().map(|c| (c.pid, *c)));
                for child in children.iter().filter(|c| !known.contains(&c.sid)) {
                    found.extend(self.members(child.sid, &[*child], &all).into_iter().map(|p| (p.pid, p)));
                }
            }

            let mut seen: BTreeMap<u32, Vec<ProcStat>> = BTreeMap::new();
            for p in found.values() {
                seen.entry(p.sid).or_default().push(*p);
            }
            self.seen = Some(seen);
            // A zombie is a witness, but there is nothing left of it to signal.
            found.into_values().filter(ProcStat::is_live).collect()
        }

        /// The processes of session `sid`, each read again while one witness was there before and after.
        fn members(&self, sid: u32, witnesses: &[ProcStat], all: &[ProcStat]) -> Vec<ProcStat> {
            for w in witnesses {
                if self.table.same(w).is_none() {
                    continue;
                }
                let now: Vec<ProcStat> = all
                    .iter()
                    .filter(|p| p.sid == sid)
                    .filter_map(|p| self.table.same(p))
                    .collect();
                if self.table.same(w).is_some() {
                    return now;
                }
            }
            Vec::new()
        }

        /// `p` if it really is a child of `parent`, which was read before.
        fn child(&self, p: &ProcStat, parent: &ProcStat) -> Option<ProcStat> {
            let now = self.table.same(p).filter(|now| now.ppid == parent.pid)?;
            let still = self.table.one(parent.pid)?;
            (still.start_time == parent.start_time && Some(now.sid) != self.own_sid).then_some(now)
        }
    }

    struct PinnedProc {
        pid: u32,
        sid: u32,
        start_time: u64,
        pidfd: Option<OwnedFd>,
    }

    /// Pin `member` with `pidfd_open` (when supported by the kernel) and re-verify
    /// `(sid, start_time)` after opening the pidfd.
    ///
    /// Proof: `member` was observed at `(pid, sid, start_time)` before `pidfd_open`, and
    /// is observed at the same `(pid, sid, start_time)` again after `pidfd_open`. Because
    /// a process occupies one contiguous lifetime, the pidfd opened in between is guaranteed to
    /// refer to that exact process instance.
    fn pin_and_verify(member: ProcStat) -> Option<PinnedProc> {
        let rpid = Pid::from_raw(i32::try_from(member.pid).ok()?)?;
        let pidfd = match pidfd_open(rpid, PidfdFlags::empty()) {
            Ok(fd) => Some(fd),
            Err(Errno::SRCH) => return None,
            // Kernel < 5.3 or seccomp policy without pidfd_open: fall back to verified `kill`.
            Err(_) => None,
        };
        let fresh = read_proc_stat(member.pid)?;
        if fresh.sid != member.sid || fresh.start_time != member.start_time || !fresh.is_live() {
            return None;
        }
        Some(PinnedProc {
            pid: member.pid,
            sid: member.sid,
            start_time: member.start_time,
            pidfd,
        })
    }

    /// Re-verify `(sid, start_time)` immediately before sending `sig`, using `pidfd_send_signal`
    /// whenever a pinned `pidfd` is available.
    fn send_verified_signal(proc: &PinnedProc, sig: Signal) -> bool {
        let Some(fresh) = read_proc_stat(proc.pid) else {
            return false;
        };
        if fresh.sid != proc.sid || fresh.start_time != proc.start_time || !fresh.is_live() {
            return false;
        }
        if let Some(fd) = &proc.pidfd {
            match pidfd_send_signal(fd, sig) {
                Ok(()) => return true,
                Err(Errno::SRCH) => return false,
                Err(Errno::NOSYS) => {}
                Err(_) => return false,
            }
        }
        let Ok(raw) = i32::try_from(proc.pid) else {
            return false;
        };
        let Some(rpid) = Pid::from_raw(raw) else {
            return false;
        };
        kill_process(rpid, sig).is_ok()
    }

    pub(super) fn end_linux(
        target_sid: u32,
        expected_leader_start_time: Option<u64>,
        grace: Duration,
        reach: Reach,
        after_first: impl FnOnce(),
    ) -> EndSessionReport {
        if target_sid <= 1 {
            return EndSessionReport {
                refused: true,
                ..EndSessionReport::default()
            };
        }
        let own_pid = std::process::id();
        let own_sid = getsid(None)
            .ok()
            .and_then(|p| u32::try_from(p.as_raw_nonzero().get()).ok());
        if target_sid == own_pid || own_sid == Some(target_sid) {
            return EndSessionReport {
                refused: true,
                ..EndSessionReport::default()
            };
        }

        // Leader identity guard: if the caller gave the leader's start time and that PID still
        // exists in /proc, prove it is still the same leader of `target_sid` before signalling
        // anything.
        if let Some(expected_t) = expected_leader_start_time
            && let Some(leader) = read_proc_stat(target_sid)
            && (leader.sid != target_sid || leader.start_time != expected_t)
        {
            return EndSessionReport {
                refused: true,
                ..EndSessionReport::default()
            };
        }

        // Phase 1: snapshot every live process in scope, pin with pidfd, send the first signal +
        // SIGCONT.
        let first = match reach {
            Reach::Session => Signal::HUP,
            Reach::Tree => Signal::TERM,
        };
        let mut scope = Scope {
            table: &Proc,
            target: target_sid,
            seen: None,
            reach,
            min_start_time: expected_leader_start_time,
            own_pid,
            own_sid,
        };
        let initial = scope.scan();
        if initial.is_empty() {
            return EndSessionReport::default();
        }
        let mut pinned: BTreeMap<u32, PinnedProc> = BTreeMap::new();
        let mut hup_pids: BTreeSet<u32> = BTreeSet::new();
        for member in initial {
            if let Some(p) = pin_and_verify(member) {
                let hup = send_verified_signal(&p, first);
                let cont = send_verified_signal(&p, Signal::CONT);
                if hup || cont {
                    hup_pids.insert(p.pid);
                }
                pinned.insert(p.pid, p);
            }
        }

        after_first();

        // Grace window: wait up to `grace`, returning early as soon as the session is empty.
        let deadline = Instant::now() + grace;
        loop {
            if scope.scan().is_empty() {
                return EndSessionReport {
                    hup_sent: hup_pids.len(),
                    kill_sent: 0,
                    still_alive: Vec::new(),
                    refused: false,
                };
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            std::thread::sleep(left.min(POLL_STEP));
        }

        // Phase 2: escalate survivors (and any newly forked session members) to SIGKILL.
        let mut kill_pids: BTreeSet<u32> = BTreeSet::new();
        let confirm_deadline = Instant::now() + KILL_CONFIRM_WINDOW;
        loop {
            let alive = scope.scan();
            if alive.is_empty() {
                break;
            }
            for member in alive {
                let reuse_existing = pinned
                    .get(&member.pid)
                    .is_some_and(|p| p.start_time == member.start_time && p.sid == member.sid);
                if !reuse_existing {
                    if let Some(p) = pin_and_verify(member) {
                        pinned.insert(p.pid, p);
                    } else {
                        continue;
                    }
                }
                if let Some(p) = pinned.get(&member.pid)
                    && send_verified_signal(p, Signal::KILL)
                {
                    kill_pids.insert(member.pid);
                }
            }
            let left = confirm_deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            std::thread::sleep(left.min(KILL_SWEEP_STEP));
        }

        let still_alive: Vec<u32> = scope.scan().into_iter().map(|m| m.pid).collect();

        EndSessionReport {
            hup_sent: hup_pids.len(),
            kill_sent: kill_pids.len(),
            still_alive,
            refused: false,
        }
    }

    #[cfg(test)]
    #[allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing)]
    mod tests {
        use super::*;
        use std::cell::RefCell;

        fn p(pid: u32, ppid: u32, sid: u32, start_time: u64) -> ProcStat {
            ProcStat {
                pid,
                state: 'S',
                ppid,
                pgrp: sid,
                sid,
                start_time,
            }
        }

        /// A table that is another one at each look, and can change between the look and a second reading.
        #[derive(Default)]
        struct Staged {
            now: RefCell<Vec<ProcStat>>,
            after_look: RefCell<Option<Vec<ProcStat>>>,
        }

        impl Staged {
            fn set(&self, t: &[ProcStat]) {
                *self.now.borrow_mut() = t.to_vec();
            }
        }

        impl Table for Staged {
            fn all(&self) -> Vec<ProcStat> {
                let seen = self.now.borrow().clone();
                if let Some(next) = self.after_look.borrow_mut().take() {
                    *self.now.borrow_mut() = next;
                }
                seen
            }
            fn one(&self, pid: u32) -> Option<ProcStat> {
                self.now.borrow().iter().find(|p| p.pid == pid).copied()
            }
        }

        fn scope(table: &Staged) -> Scope<'_, Staged> {
            Scope {
                table,
                target: 100,
                seen: None,
                reach: Reach::Tree,
                min_start_time: Some(10),
                own_pid: 50,
                own_sid: Some(50),
            }
        }

        fn pids(v: Vec<ProcStat>) -> Vec<u32> {
            v.into_iter().map(|p| p.pid).collect()
        }

        const DAEMON: ProcStat = ProcStat {
            pid: 50,
            state: 'S',
            ppid: 1,
            pgrp: 50,
            sid: 50,
            start_time: 1,
        };

        #[test]
        fn a_tree_is_followed_into_sessions_of_its_own_and_kept_after_the_parents_end() {
            let t = Staged::default();
            let (root, sub, leaf) = (p(100, 50, 100, 10), p(101, 100, 101, 11), p(102, 101, 101, 12));
            let foreign = p(200, 1, 200, 11);
            t.set(&[DAEMON, root, sub, leaf, foreign, p(51, 50, 50, 11)]);
            let mut s = scope(&t);
            assert_eq!(pids(s.scan()), [100, 101, 102]);
            // The detached shell ends first: its job is init's child now, and found by the session.
            t.set(&[DAEMON, root, ProcStat { ppid: 1, ..leaf }, foreign]);
            assert_eq!(pids(s.scan()), [100, 102]);
        }

        #[test]
        fn a_session_number_used_again_by_a_stranger_is_not_ours() {
            let t = Staged::default();
            let (root, sub) = (p(100, 50, 100, 10), p(101, 100, 101, 11));
            t.set(&[root, sub]);
            let mut s = scope(&t);
            assert_eq!(pids(s.scan()), [100, 101]);
            // 101 ended, and between two looks a stranger got the number, made it a session and a child.
            t.set(&[root, p(101, 1, 101, 20), p(103, 101, 101, 21)]);
            assert_eq!(pids(s.scan()), [100]);
            // Also when the stranger that led it has ended.
            t.set(&[root, p(103, 1, 101, 21)]);
            assert_eq!(pids(s.scan()), [100]);
        }

        #[test]
        fn the_targets_own_number_used_again_is_not_ours() {
            let t = Staged::default();
            t.set(&[p(100, 50, 100, 10), p(101, 100, 101, 11)]);
            let mut s = scope(&t);
            s.scan();
            t.set(&[p(100, 1, 100, 20), p(104, 100, 100, 21), p(101, 1, 101, 11)]);
            assert_eq!(pids(s.scan()), [101]);
            // And from the start.
            let mut late = scope(&t);
            assert!(late.scan().is_empty());
        }

        #[test]
        fn a_stranger_who_gets_the_targets_number_during_the_first_look_is_not_ours() {
            let t = Staged::default();
            // The leader was reaped before; the stranger 100 starts behind the reader's back, its child is seen.
            let (stranger, theirs) = (p(100, 1, 100, 20), p(200, 100, 100, 21));
            t.set(&[theirs]);
            *t.after_look.borrow_mut() = Some(vec![stranger, theirs]);
            let mut s = scope(&t);
            assert!(s.scan().is_empty());
            assert!(s.scan().is_empty(), "and it does not come in later");
            // An orphan of the real session, with nobody at its number, is ours.
            t.set(&[theirs]);
            assert_eq!(pids(scope(&t).scan()), [200]);
        }

        #[test]
        fn an_unreaped_target_keeps_its_session_in_scope() {
            let t = Staged::default();
            let root = p(100, 50, 100, 10);
            t.set(&[root, p(101, 100, 100, 11)]);
            let mut s = scope(&t);
            s.scan();
            // Every live process of the session was replaced between two looks; the zombie vouches.
            t.set(&[ProcStat { state: 'Z', ..root }, p(105, 1, 100, 12)]);
            assert_eq!(pids(s.scan()), [105]);
        }

        #[test]
        fn a_child_counts_only_while_its_parent_is_still_the_same_one() {
            let t = Staged::default();
            let (sub, job) = (p(101, 100, 100, 11), p(102, 101, 102, 12));
            t.set(&[sub, job]);
            assert!(scope(&t).child(&job, &sub).is_some());
            t.set(&[p(101, 1, 300, 20), job]);
            assert!(
                scope(&t).child(&job, &sub).is_none(),
                "the parent's pid is a stranger's now"
            );
            t.set(&[sub, ProcStat { ppid: 1, ..job }]);
            assert!(scope(&t).child(&job, &sub).is_none(), "it has another parent now");
            t.set(&[sub, p(102, 101, 50, 12)]);
            assert!(
                scope(&t).child(&p(102, 101, 50, 12), &sub).is_none(),
                "never the daemon's own session"
            );
        }

        #[test]
        fn a_parent_replaced_during_the_look_brings_in_nobody() {
            let t = Staged::default();
            let (root, sub) = (p(100, 50, 100, 10), p(101, 100, 100, 11));
            // The look sees `sub` and then a child of the stranger who got its pid meanwhile.
            let (stranger, theirs) = (p(101, 1, 300, 20), p(301, 101, 300, 21));
            t.set(&[root, sub, theirs, p(302, 1, 300, 21)]);
            *t.after_look.borrow_mut() = Some(vec![root, stranger, theirs, p(302, 1, 300, 21)]);
            let mut s = scope(&t);
            assert_eq!(pids(s.scan()), [100]);
        }
    }
}

// macOS / other Unix implementation

#[cfg(not(target_os = "linux"))]
mod unix_other {
    use super::{EndSessionReport, PsRow, parse_ps_row};
    use rustix::process::{Pid, Signal, getsid, kill_process, test_kill_process};
    use std::collections::{BTreeMap, BTreeSet};
    use std::process::Command;
    use std::time::{Duration, Instant};

    const POLL_STEP: Duration = Duration::from_millis(20);
    const KILL_CONFIRM_WINDOW: Duration = Duration::from_millis(500);

    fn read_ps_table() -> Vec<PsRow> {
        let Ok(out) = Command::new("/bin/ps")
            .env("LC_ALL", "C")
            .args(["-A", "-ww", "-o", "pid=", "-o", "ppid=", "-o", "pgid=", "-o", "lstart="])
            .output()
        else {
            return Vec::new();
        };
        if !out.status.success() {
            return Vec::new();
        }
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter_map(parse_ps_row)
            .collect()
    }

    fn read_single_lstart(pid: u32) -> Option<String> {
        let out = Command::new("/bin/ps")
            .env("LC_ALL", "C")
            .args(["-p", &pid.to_string(), "-o", "lstart="])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let s = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if s.is_empty() { None } else { Some(s) }
    }

    fn pid_sid(pid: u32) -> Option<u32> {
        let rpid = Pid::from_raw(i32::try_from(pid).ok()?)?;
        let sid = getsid(Some(rpid)).ok()?;
        u32::try_from(sid.as_raw_nonzero().get()).ok()
    }

    fn snapshot_session_members(target_sid: u32, own_pid: u32) -> BTreeMap<u32, String> {
        let rows = read_ps_table();
        let mut by_pid: BTreeMap<u32, &PsRow> = BTreeMap::new();
        let mut children: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
        for row in &rows {
            by_pid.insert(row.pid, row);
            children.entry(row.ppid).or_default().push(row.pid);
        }

        let mut matched: BTreeMap<u32, String> = BTreeMap::new();
        let mut queue: Vec<u32> = Vec::new();

        // Primary match: kernel `getsid(pid) == target_sid` (catches reparented jobs and jobs
        // in their own process groups).
        for row in &rows {
            if row.pid <= 1 || row.pid == own_pid {
                continue;
            }
            if pid_sid(row.pid) == Some(target_sid) {
                matched.insert(row.pid, row.lstart.clone());
                queue.push(row.pid);
            }
        }

        // Also walk descendants in case a process is still in `target_sid`.
        while let Some(parent) = queue.pop() {
            if let Some(kids) = children.get(&parent) {
                for &kid in kids {
                    if kid <= 1 || kid == own_pid || matched.contains_key(&kid) {
                        continue;
                    }
                    if pid_sid(kid) == Some(target_sid)
                        && let Some(row) = by_pid.get(&kid)
                    {
                        matched.insert(kid, row.lstart.clone());
                        queue.push(kid);
                    }
                }
            }
        }
        matched
    }

    fn send_verified_unix(pid: u32, target_sid: u32, expected_lstart: &str, sig: Signal) -> bool {
        if pid_sid(pid) != Some(target_sid) {
            return false;
        }
        let Some(current_lstart) = read_single_lstart(pid) else {
            return false;
        };
        if current_lstart != expected_lstart {
            return false;
        }
        let Ok(raw) = i32::try_from(pid) else {
            return false;
        };
        let Some(rpid) = Pid::from_raw(raw) else {
            return false;
        };
        kill_process(rpid, sig).is_ok()
    }

    fn still_member_alive(pid: u32, target_sid: u32, expected_lstart: &str) -> bool {
        let Ok(raw) = i32::try_from(pid) else {
            return false;
        };
        let Some(rpid) = Pid::from_raw(raw) else {
            return false;
        };
        if test_kill_process(rpid).is_err() {
            return false;
        }
        if pid_sid(pid) != Some(target_sid) {
            return false;
        }
        read_single_lstart(pid).as_deref() == Some(expected_lstart)
    }

    pub(super) fn end_session_unix(target_sid: u32, grace: Duration, first: Signal) -> EndSessionReport {
        if target_sid <= 1 {
            return EndSessionReport {
                refused: true,
                ..EndSessionReport::default()
            };
        }
        let own_pid = std::process::id();
        let own_sid = getsid(None)
            .ok()
            .and_then(|p| u32::try_from(p.as_raw_nonzero().get()).ok());
        if target_sid == own_pid || own_sid == Some(target_sid) {
            return EndSessionReport {
                refused: true,
                ..EndSessionReport::default()
            };
        }

        let mut known = snapshot_session_members(target_sid, own_pid);
        if known.is_empty() {
            return EndSessionReport::default();
        }

        let mut asked_pids: BTreeSet<u32> = BTreeSet::new();
        for (&pid, lstart) in &known {
            let asked = send_verified_unix(pid, target_sid, lstart, first);
            let cont = send_verified_unix(pid, target_sid, lstart, Signal::CONT);
            if asked || cont {
                asked_pids.insert(pid);
            }
        }

        let deadline = Instant::now() + grace;
        loop {
            let any_alive = known
                .iter()
                .any(|(&pid, lstart)| still_member_alive(pid, target_sid, lstart));
            if !any_alive {
                return EndSessionReport {
                    hup_sent: asked_pids.len(),
                    kill_sent: 0,
                    still_alive: Vec::new(),
                    refused: false,
                };
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            std::thread::sleep(left.min(POLL_STEP));
        }

        // Refresh snapshot to catch newly forked members, then SIGKILL survivors.
        for (pid, lstart) in snapshot_session_members(target_sid, own_pid) {
            known.entry(pid).or_insert(lstart);
        }
        let mut kill_pids: BTreeSet<u32> = BTreeSet::new();
        let confirm_deadline = Instant::now() + KILL_CONFIRM_WINDOW;
        loop {
            let mut any_sent = false;
            for (&pid, lstart) in &known {
                if still_member_alive(pid, target_sid, lstart)
                    && send_verified_unix(pid, target_sid, lstart, Signal::KILL)
                {
                    kill_pids.insert(pid);
                    any_sent = true;
                }
            }
            if !any_sent {
                break;
            }
            let left = confirm_deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            std::thread::sleep(left.min(POLL_STEP));
        }

        let still_alive: Vec<u32> = known
            .iter()
            .filter(|&(&pid, lstart)| still_member_alive(pid, target_sid, lstart))
            .map(|(&pid, _)| pid)
            .collect();

        EndSessionReport {
            hup_sent: asked_pids.len(),
            kill_sent: kill_pids.len(),
            still_alive,
            refused: false,
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn parses_proc_stat_with_parens_and_spaces_in_comm() {
        let line = "4242 (my (weird) proc) S 100 200 300 0 -1 4194304 1 2 3 4 5 6 7 8 20 0 1 0 987654321 12345 67";
        let stat = parse_proc_stat(4242, line).expect("parsed");
        assert_eq!(stat.pid, 4242);
        assert_eq!(stat.state, 'S');
        assert_eq!(stat.ppid, 100);
        assert_eq!(stat.pgrp, 200);
        assert_eq!(stat.sid, 300);
        assert_eq!(stat.start_time, 987_654_321);
        assert!(stat.is_live());

        let zombie = "4242 (sh) Z 100 200 300 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 555 0 0";
        let zstat = parse_proc_stat(4242, zombie).expect("zombie parsed");
        assert!(!zstat.is_live());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reads_own_process_identity_on_linux() {
        let me = read_process_identity(std::process::id()).expect("own identity");
        assert_eq!(me.pid, std::process::id());
        assert!(me.sid > 0);
        assert!(me.start_time_ticks.is_some_and(|t| t > 0));
    }

    #[test]
    fn parses_ps_row_with_lstart() {
        let row = parse_ps_row("  1234    100  1234 Tue Dec 22 04:50:11 2026  ").expect("ps row");
        assert_eq!(row.pid, 1234);
        assert_eq!(row.ppid, 100);
        assert_eq!(row.pgid, 1234);
        assert_eq!(row.lstart, "Tue Dec 22 04:50:11 2026");
    }

    #[test]
    fn end_session_refuses_pid_zero_one_and_self() {
        let r0 = end_session(0, None, Duration::from_millis(10));
        assert!(r0.refused);
        let r1 = end_session(1, None, Duration::from_millis(10));
        assert!(r1.refused);
        let r_self = end_session(std::process::id(), None, Duration::from_millis(10));
        assert!(r_self.refused);
    }
}
