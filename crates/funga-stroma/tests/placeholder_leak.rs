//! Smallest stepped reproducer and regression test for `ToFamily` placeholder slot leaks.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use funga_stroma::{
    CallError, Face, FamilySlot, HandedOn, HandlerErr, In, Key, Message, Plugin, Reply, Runtime, Setup, SetupError,
    State, To, ToFamily,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use std::time::Instant;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "ph_leak/Member@1", key = u64)]
struct Member;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "ph_leak/Desk@1", key = ())]
struct Desk;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ph_leak/Ping@1", key = u64, reply = u64)]
struct Ping(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ph_leak/Cmd@1", key = (), reply = Result<u64, CallError>)]
enum Cmd {
    Put(u64),
    Remove(u64),
    /// Stage Put(k) and Remove(k) — or Put(k) followed by try_send/hand_on before mount.
    TrySend(u64),
    PutThenTrySendThenRemove(u64),
    PutAndTrySend(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ph_leak/Route@1", key = (), reply = u64)]
struct Route(u64);

/// Plugin 1: owns the member family and mounts a child scope per member via `for_each_in`.
#[derive(Clone, Default)]
struct Members {
    delivered: std::sync::Arc<std::sync::Mutex<Vec<u64>>>,
}

#[derive(Clone, Copy, Face)]
struct MembersFace {
    pings: ToFamily<Ping>,
    cmd: To<Cmd>,
    route: To<Route>,
}

impl Plugin for Members {
    type Face = MembersFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let desk = s.private_state::<Desk>(());
        let rows = s.family_slot::<Member>(key.child("rows"));
        let cmd = s.message::<Cmd>(());
        let route = s.message::<Route>(());
        let scope = key.child("pings");
        let pings = s.to_family_in::<Ping>(&scope);
        s.group(desk)
            .on_with(cmd, on_cmd, (rows, pings))
            .on_with(route, on_route, pings);

        let child_scope = scope.clone();
        let delivered = self.delivered;
        s.for_each_in(rows.read_only(), move |id, _, sub| {
            let slot = sub.message_in::<Ping>(&child_scope, id);
            let delivered = delivered.clone();
            sub.actor(
                move |m: In<Ping>| {
                    let v = m.into_inner().0;
                    delivered.lock().unwrap().push(v);
                    Reply(v)
                },
                slot,
            );
            Ok(())
        });

        Ok(MembersFace { pings, cmd, route })
    }
}

fn on_cmd(
    m: In<Cmd>,
    _: &mut Desk,
    rows: FamilySlot<Member>,
    pings: ToFamily<Ping>,
) -> Result<Reply<Result<u64, CallError>>, CallError> {
    match m.into_inner() {
        Cmd::Put(k) => {
            rows.put(k, Member)?;
            Ok(Reply(Ok(k)))
        }
        Cmd::Remove(k) => {
            rows.remove(k)?;
            Ok(Reply(Ok(k)))
        }
        Cmd::TrySend(k) => match pings.try_send(k, Ping(k)) {
            Ok(()) => Ok(Reply(Ok(k))),
            Err(e) => Ok(Reply(Err(e))),
        },
        Cmd::PutThenTrySendThenRemove(k) => {
            rows.put(k, Member)?;
            let res = pings.try_send(k, Ping(k));
            rows.remove(k)?;
            match res {
                Ok(()) => Ok(Reply(Ok(k))),
                Err(e) => Ok(Reply(Err(e))),
            }
        }
        Cmd::PutAndTrySend(k) => {
            rows.put(k, Member)?;
            match pings.try_send(k, Ping(k)) {
                Ok(()) => Ok(Reply(Ok(k))),
                Err(e) => Ok(Reply(Err(e))),
            }
        }
    }
}

fn on_route(m: In<Route>, _: &Desk, pings: ToFamily<Ping>) -> Result<HandedOn<u64>, HandlerErr> {
    let (Route(k), asker) = m.into_parts();
    pings.hand_on(k, Ping(k), asker)
}

/// Plugin 2: a small caller holding `ToFamily<Ping>` (e.g. a sibling plugin).
struct Caller {
    pings: ToFamily<Ping>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "ph_leak/SendTo@1", key = (), reply = Result<(), CallError>)]
struct SendTo(u64);

impl Plugin for Caller {
    type Face = To<SendTo>;
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let send_to = s.message::<SendTo>(());
        let pings = self.pings;
        s.actor(
            move |m: In<SendTo>| Reply(pings.try_send(m.into_inner().0, Ping(0))),
            send_to,
        );
        Ok(send_to)
    }
}

fn live_slots(rt: &Runtime) -> usize {
    rt.host_system().live_slot_count()
}

fn rss_bytes() -> Option<usize> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages: usize = statm.split_whitespace().nth(1)?.parse().ok()?;
    Some(pages * 4096)
}

/// 1. Keys whose scope never comes to be (`try_send`, `start_ask`, `hand_on` during mount,
///    and `Put` + `try_send` + `Remove` before mount).
/// 2. Keys whose scope DID exist, was removed (killed), and then received a late send.
///
/// In every case the live slot count must return to baseline.
#[test]
fn to_family_missing_and_removed_keys_do_not_leak_placeholder_slots() {
    let rt = Runtime::stepped(1);
    let members = Members::default();
    let (_hm, m) = rt.add(members.clone(), "m").unwrap();
    let (_hc, send_to) = rt.add(Caller { pings: m.pings }, "c").unwrap();
    rt.run_until_settled(10_000);
    let base_slots = live_slots(&rt);
    let base_host_bytes = rt.host_system().account_totals.host();

    // (a) Keys that never existed: try_send from sibling plugin + start_ask from task.
    let rss0 = rss_bytes();
    let mut try_send_gone = 0usize;
    let mut start_ask_gone = 0usize;
    for k in 1..=500u64 {
        if matches!(
            rt.block_on(send_to.ask(SendTo(k))).unwrap().unwrap(),
            Err(CallError::Gone(_))
        ) {
            try_send_gone += 1;
        }
        if matches!(
            rt.block_on(m.pings.start_ask(1000 + k, Ping(k))).unwrap(),
            Err(CallError::Gone(_))
        ) {
            start_ask_gone += 1;
        }
    }
    rt.run_until_settled(10_000);
    let after_missing = live_slots(&rt);
    let rss1 = rss_bytes();

    // (b) Key whose scope is expected (Put(k) staged / queued before for_each_in mounts it),
    //     then hand_on & try_send arrive, then Remove(k) cancels it before mount!
    let mut hand_on_gone = 0usize;
    for k in 2001..=2050u64 {
        // Put row without stepping for_each_in yet, then send Route (hand_on) + TrySend, then Remove.
        let put = m.cmd.ask(Cmd::Put(k));
        let route = m.route.ask(Route(k));
        let ts = m.cmd.ask(Cmd::TrySend(k));
        let rem = m.cmd.ask(Cmd::Remove(k));
        let _ = rt.block_on(put).unwrap().unwrap();
        let r_res = rt.block_on(route).unwrap();
        let _ = rt.block_on(ts).unwrap().unwrap();
        let _ = rt.block_on(rem).unwrap().unwrap();
        if matches!(r_res, Err(CallError::Gone(_))) {
            hand_on_gone += 1;
        }
        rt.run_until_settled(10_000);
    }
    let after_cancelled_mount = live_slots(&rt);

    // (c) Ordinary use: key DID exist, served a request, was removed (killed), then a late send
    //     (try_send and start_ask) arrives for the removed key.
    for k in 3001..=3050u64 {
        rt.block_on(m.cmd.ask(Cmd::Put(k))).unwrap().unwrap().unwrap();
        rt.run_until_settled(10_000);
        assert_eq!(rt.block_on(m.route.ask(Route(k))).unwrap().unwrap(), k);
        rt.block_on(m.cmd.ask(Cmd::Remove(k))).unwrap().unwrap().unwrap();
        rt.run_until_settled(10_000);
        let _ = rt.block_on(send_to.ask(SendTo(k))).unwrap().unwrap();
        let _ = rt.block_on(m.pings.start_ask(k, Ping(k))).unwrap();
        assert!(matches!(
            rt.block_on(m.pings.send(k, Ping(k))).unwrap(),
            Err(CallError::Gone(_))
        ));
    }
    rt.run_until_settled(10_000);
    let after_late_sends = live_slots(&rt);

    // (d) Same-turn Put + try_send + Remove settles immediately without leaking.
    for k in 4001..=4020u64 {
        let _ = rt
            .block_on(m.cmd.ask(Cmd::PutThenTrySendThenRemove(k)))
            .unwrap()
            .unwrap();
    }
    rt.run_until_settled(10_000);
    let after_same_turn = live_slots(&rt);

    // (e) Early try_send in the same turn as Put IS delivered once the child scope mounts!
    rt.block_on(m.cmd.ask(Cmd::PutAndTrySend(5001)))
        .unwrap()
        .unwrap()
        .unwrap();
    rt.run_until_settled(10_000);
    assert!(
        members.delivered.lock().unwrap().contains(&5001),
        "early try_send while mounting must still be delivered"
    );
    rt.block_on(m.cmd.ask(Cmd::Remove(5001))).unwrap().unwrap().unwrap();
    rt.run_until_settled(10_000);
    let after_early_deliver = live_slots(&rt);

    let end_host_bytes = rt.host_system().account_totals.host();

    eprintln!(
        "base={base_slots} after_missing={after_missing} (try_send_gone={try_send_gone}/500, start_ask_gone={start_ask_gone}/500, rss_delta={:?} B for 1000 keys) \
         after_cancelled_mount={after_cancelled_mount} (hand_on_gone={hand_on_gone}/50) \
         after_late_sends={after_late_sends} after_same_turn={after_same_turn} after_early_deliver={after_early_deliver} host_bytes={base_host_bytes}->{end_host_bytes}",
        rss0.zip(rss1).map(|(a, b)| b.saturating_sub(a))
    );
    assert_eq!(after_missing, base_slots, "missing keys leaked placeholder slots");
    assert_eq!(
        after_cancelled_mount, base_slots,
        "cancelled mounts leaked placeholder slots"
    );
    assert_eq!(
        after_late_sends, base_slots,
        "late sends after removal leaked placeholder slots"
    );
    assert_eq!(after_same_turn, base_slots, "same-turn put+send+remove leaked slots");
    assert_eq!(after_early_deliver, base_slots, "early deliver+remove leaked slots");
    assert_eq!(try_send_gone, 500);
    assert_eq!(start_ask_gone, 500);
}

#[cfg(feature = "faults")]
#[test]
fn rolled_back_put_and_try_send_does_not_leak_placeholder_slot() {
    use funga_stroma::faults::{Fault, Plan};
    let rt = Runtime::stepped(3);
    let (_hm, m) = rt.add(Members::default(), "m").unwrap();
    rt.run_until_settled(10_000);
    let base_slots = live_slots(&rt);
    rt.fault_case(Plan::default().once("ph_leak/Cmd@1", Fault::Fail), || {
        assert!(rt.block_on(m.cmd.ask(Cmd::PutAndTrySend(6001))).unwrap().is_err());
        rt.run_until_settled(10_000);
        assert_eq!(
            live_slots(&rt),
            base_slots,
            "rolled-back Put+try_send leaked placeholder slot"
        );
        Ok(())
    })
    .unwrap();
}

/// Measure hot-path cost of sending to an existing family key (baseline vs after repair).
#[test]
fn to_family_existing_key_fast_path_timing() {
    let rt = Runtime::stepped(2);
    let (_hm, m) = rt.add(Members::default(), "m").unwrap();
    rt.block_on(m.cmd.ask(Cmd::Put(1))).unwrap().unwrap().unwrap();
    rt.run_until_settled(10_000);
    assert_eq!(rt.block_on(m.route.ask(Route(1))).unwrap().unwrap(), 1);

    let iters = 20_000usize;
    let t0 = Instant::now();
    for _ in 0..iters {
        assert_eq!(rt.block_on(m.route.ask(Route(1))).unwrap().unwrap(), 1);
    }
    let dt = t0.elapsed();
    eprintln!(
        "existing-key hand_on: {iters} calls in {:.2} ms ({:.2} us/call)",
        dt.as_secs_f64() * 1000.0,
        dt.as_secs_f64() * 1e6 / iters as f64
    );
}
