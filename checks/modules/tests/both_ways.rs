//! The examples are started twice, as a plugin and as a module, and have to do the same. At the end stands what only a
//! module meets.

use example_clock::{ClockExamplePlugin, ClockFace, Time};
use example_make_call::{AuditPing, CheckoutReq, MakeCallExamplePlugin, MakeCallFace, QuoteReq};
use example_read_state::{BonusOffset, ReadStateExamplePlugin, ReadStateFace, SensorReading};
use example_use_timer::{ArmReminderCmd, UseTimerExamplePlugin, UseTimerFace};
use example_watch_family::{PeerPresence, TagBadge, WatchFamilyExamplePlugin, WatchFamilyFace};
use funga_stroma::{FamilySlot, In, Key, Message, Plugin, Read, Reply, Setup, SetupError, State, To};
use funga_stroma_host::perm::Dir;
use module_tests::{BOTH, Rig, Way};
use std::time::Duration;

const READ: &[Dir] = &[Dir::Read, Dir::Subscribe];

// What the examples read and call. An example names the kind and the instance it belongs to ("Reading@1" of "sensor");
// its owner declares the two together.
#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "sensor/Reading@1", key = ())]
struct Reading {
    celsius_milli: i64,
}
#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "bonus/Offset@1", key = ())]
struct Offset {
    delta_milli: i64,
}
#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "peers/Presence@1", key = String)]
struct Presence {
    online: bool,
}
#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "tags/Badge@1", key = String)]
struct Badge {
    label: String,
}
#[derive(Debug, Clone, Message)]
#[message(name = "pricing/Quote@1", key = (), reply = u64)]
struct Quote {
    units: u32,
}
#[derive(Debug, Clone, Message)]
#[message(name = "audit/Ping@1", key = (), reply = ())]
struct Ping {
    sku: String,
    total_cents: u64,
}
#[derive(Debug, Clone, Message)]
#[message(name = "sensor/Set@1", key = ())]
struct SetReading(i64);
#[derive(Debug, Clone, Message)]
#[message(name = "peers/Put@1", key = ())]
struct PutPeer(String, bool);

struct Sensor;
impl Plugin for Sensor {
    type Face = To<SetReading>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let reading = s.state_with((), Reading { celsius_milli: 21_500 });
        let set = s.message::<SetReading>(());
        s.group(reading)
            .on(set, |m: In<SetReading>, r: &mut Reading| r.celsius_milli = m.value().0);
        Ok(set)
    }
}

struct Bonus;
impl Plugin for Bonus {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.state_with((), Offset { delta_milli: 500 });
        Ok(())
    }
}

struct Peers;
impl Plugin for Peers {
    type Face = To<PutPeer>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let peers = s.family_slot::<Presence>(());
        peers.put("peer-1", Presence { online: true }).ok();
        peers.put("peer-2", Presence { online: false }).ok();
        let put = s.message::<PutPeer>(());
        s.actor(
            |m: In<PutPeer>, peers: FamilySlot<Presence>| {
                let PutPeer(name, online) = m.into_inner();
                peers.put(name, Presence { online })
            },
            (put, peers),
        );
        Ok(put)
    }
}

struct Tags;
impl Plugin for Tags {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.family_slot::<Badge>(())
            .put("peer-1", Badge { label: "vip".into() })
            .ok();
        Ok(())
    }
}

struct Pricing;
impl Plugin for Pricing {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        let quote = s.message::<Quote>(());
        s.actor(|m: In<Quote>| Reply(u64::from(m.value().units) * 250), quote);
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "audit/Heard@1", key = ())]
struct Heard(Vec<(String, u64)>);

struct Audit;
impl Plugin for Audit {
    type Face = Read<Heard>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let heard = s.state::<Heard>(());
        let ping = s.message::<Ping>(());
        s.group(heard).on(ping, |m: In<Ping>, heard: &mut Heard| {
            let Ping { sku, total_cents } = m.into_inner();
            heard.0.push((sku, total_cents));
        });
        Ok(heard.read_only())
    }
}

// The faces of modules, from what they export.
fn checkout(s: &mut Setup, name: &str) -> MakeCallFace {
    MakeCallFace {
        checkout: s.import_message_from(name, ()),
    }
}
fn clock(s: &mut Setup, name: &str) -> ClockFace {
    ClockFace {
        time: s.import_message_from(name, ()),
    }
}
fn timer(s: &mut Setup, name: &str) -> UseTimerFace {
    UseTimerFace {
        heartbeats: s.import_state_from(name, ()),
        arm_reminder: s.import_message_from(name, ()),
    }
}

#[test]
fn a_state_is_read_and_followed() {
    for way in BOTH {
        let rig = Rig::new(1);
        let (_sensor, set) = rig.rt.add(Sensor, "sensor").unwrap();
        rig.rt.add(Bonus, "bonus").unwrap();
        rig.allow::<SensorReading>("read-state", "sensor", READ);
        rig.allow::<BonusOffset>("read-state", "bonus", READ);
        let face = rig.start(way, "read-state", ReadStateExamplePlugin, |s, name| ReadStateFace {
            summary: s.import_state_from(name, ()),
        });

        let first = rig.look(&face.summary);
        assert_eq!((first.effective_milli, first.bonus_active), (22_000, true), "{way:?}");
        set.try_send(SetReading(25_000)).unwrap();
        rig.settle();
        assert_eq!(rig.look(&face.summary).effective_milli, 25_500, "{way:?}");
    }
}

#[test]
fn a_family_is_followed_through_a_window() {
    for way in BOTH {
        let rig = Rig::new(2);
        let (_peers, put) = rig.rt.add(Peers, "peers").unwrap();
        rig.rt.add(Tags, "tags").unwrap();
        rig.allow::<PeerPresence>("watch-family", "peers", READ);
        rig.allow::<TagBadge>("watch-family", "tags", READ);
        let face = rig.start(way, "watch-family", WatchFamilyExamplePlugin, |s, name| {
            WatchFamilyFace {
                roster: s.import_state_from(name, ()),
            }
        });

        put.try_send(PutPeer("peer-3".into(), true)).unwrap();
        rig.settle();
        let roster = rig.look(&face.roster);
        assert_eq!(roster.online_peers, ["peer-1", "peer-3"], "{way:?}");
        assert_eq!(roster.tags, [("peer-1".to_string(), "vip".to_string())], "{way:?}");
    }
}

#[test]
fn a_call_is_answered_and_a_message_arrives() {
    for way in BOTH {
        let rig = Rig::new(3);
        rig.rt.add(Pricing, "pricing").unwrap();
        let (_audit, heard) = rig.rt.add(Audit, "audit").unwrap();
        rig.allow::<QuoteReq>("make-call", "pricing", &[Dir::Call]);
        rig.allow::<AuditPing>("make-call", "audit", &[Dir::Call]);
        let face = rig.start(way, "make-call", MakeCallExamplePlugin, checkout);

        let receipt = rig
            .ask(
                &face.checkout,
                CheckoutReq {
                    sku: "book".into(),
                    units: 3,
                },
            )
            .unwrap();
        assert_eq!(
            (receipt.total_cents, receipt.audit_status.as_str()),
            (750, "logged"),
            "{way:?}"
        );
        assert_eq!(rig.look(&heard).0, [("book".to_string(), 750)], "{way:?}");
    }
}

#[test]
fn a_tick_repeats_and_a_named_timer_fires_once() {
    for way in BOTH {
        let rig = Rig::new(4);
        rig.host
            .grants()
            .grant("use-timer", "core/Now@1", Dir::Service, None, "test");
        let face = rig.start(way, "use-timer", UseTimerExamplePlugin::default(), timer);

        rig.ask(
            &face.arm_reminder,
            ArmReminderCmd {
                delay_ms: 40,
                label: "early".into(),
            },
        )
        .unwrap();
        rig.ask(
            &face.arm_reminder,
            ArmReminderCmd {
                delay_ms: 80,
                label: "late".into(),
            },
        )
        .unwrap();
        rig.pass(Duration::from_millis(210));
        let beats = rig.look(&face.heartbeats);
        assert_eq!(beats.periodic_ticks, 4, "{way:?}");
        assert_eq!(beats.reminders, ["late"], "{way:?}: arming it again replaces it");
        assert_eq!((beats.cold_starts, beats.restarts), (1, 0), "{way:?}");
    }
}

/// What only a module meets: it has no right that nobody gave it, and it can be restarted.
#[test]
fn a_module_without_permission_goes_on_without_what_it_can_do_without() {
    let rig = Rig::new(5);
    rig.rt.add(Pricing, "pricing").unwrap();
    let (_audit, heard) = rig.rt.add(Audit, "audit").unwrap();
    rig.allow::<QuoteReq>("make-call", "pricing", &[Dir::Call]);
    let face = rig.start(Way::Module, "make-call", MakeCallExamplePlugin, checkout);

    let receipt = rig
        .ask(
            &face.checkout,
            CheckoutReq {
                sku: "pen".into(),
                units: 4,
            },
        )
        .unwrap();
    assert_eq!(
        (receipt.total_cents, receipt.audit_status.as_str()),
        (1_000, "skipped:no-grant")
    );
    assert_eq!(rig.look(&heard), Heard::default());
}

#[test]
fn a_restarted_module_keeps_its_state_and_its_timer() {
    let rig = Rig::new(6);
    rig.host
        .grants()
        .grant("use-timer", "core/Now@1", Dir::Service, None, "test");
    let module = rig.load("use-timer");
    let face = rig.import("use-timer", timer);

    rig.ask(
        &face.arm_reminder,
        ArmReminderCmd {
            delay_ms: 80,
            label: "still here".into(),
        },
    )
    .unwrap();
    rig.pass(Duration::from_millis(30));
    rig.restart(&module);
    rig.pass(Duration::from_millis(65));
    let beats = rig.look(&face.heartbeats);
    assert_eq!(beats.reminders, ["still here"]);
    assert_eq!((beats.cold_starts, beats.restarts), (1, 1));
}

/// The library tells a module that calls the plain clock from one that only tries it, by what the linker kept.
#[test]
fn a_module_that_only_tries_the_clock_runs_without_it() {
    let rig = Rig::new(7);
    let face = rig.start(Way::Module, "clock", ClockExamplePlugin, clock);
    assert_eq!(rig.ask(&face.time, Time), None);

    let rig = Rig::new(8);
    rig.host
        .grants()
        .grant("clock", "core/Now@1", Dir::Service, None, "test");
    let face = rig.start(Way::Module, "clock", ClockExamplePlugin, clock);
    rig.pass(Duration::from_millis(20));
    assert!(rig.ask(&face.time, Time) >= Some(20_000_000));
}

#[cfg(feature = "faults")]
mod faults {
    use super::*;
    use funga_stroma::faults::{Fault, Plan, sweep};

    fn seeds() -> std::ops::Range<u64> {
        0..std::env::var("STROMA_MODULE_SEEDS").map_or(1, |n| n.parse().unwrap())
    }

    fn order() -> CheckoutReq {
        CheckoutReq {
            sku: "book".into(),
            units: 3,
        }
    }

    fn shop(rt: &funga_stroma::Runtime) -> (Rig, Read<Heard>) {
        let rig = Rig::with_runtime(rt.clone(), 3);
        rig.rt.add(Pricing, "pricing").unwrap();
        let (_, heard) = rig.rt.add(Audit, "audit").unwrap();
        rig.allow::<QuoteReq>("make-call", "pricing", &[Dir::Call]);
        rig.allow::<AuditPing>("make-call", "audit", &[Dir::Call]);
        (rig, heard)
    }

    #[test]
    fn fault_sweep_guest_ask_and_staged_send_see_full() {
        for target in ["pricing/Quote@1", "audit/Ping@1"] {
            sweep(
                seeds(),
                [Plan::default().one_in(target, Fault::Full, 1, 8).expect(
                    funga_stroma::faults::Issue::PassedFull,
                    target,
                    1,
                )],
                |rt| {
                    let (rig, heard) = shop(rt);
                    let face = rig.start(Way::Module, "make-call", MakeCallExamplePlugin, checkout);
                    let result = rig.ask(&face.checkout, order());
                    if target == "pricing/Quote@1" {
                        assert_eq!(
                            result.unwrap_err(),
                            format!("quote failed: {}", funga_stroma::CallError::Full)
                        );
                    } else {
                        assert_eq!(
                            result.unwrap().audit_status,
                            format!("skipped:{}", funga_stroma::CallError::Full)
                        );
                    }
                    rig.settle();
                    assert!(rig.look(&heard).0.is_empty());
                    assert!(!rt.fault_report().hits.is_empty());
                    Ok(())
                },
            )
            .unwrap();
        }
    }

    #[test]
    fn fault_sweep_module_changes_while_waiting_for_a_quote() {
        for action in ["unload", "restart", "revoke", "swap"] {
            sweep(
                seeds(),
                [Plan::default().once("pricing/Quote@1", Fault::Answer(Duration::from_millis(50)))],
                |rt| {
                    let (rig, heard) = shop(rt);
                    let loaded = rig.load("make-call");
                    let face = rig.import("make-call", checkout);
                    let pending = face.checkout.ask_timeout(order(), Duration::from_secs(2));
                    rig.settle();
                    assert_eq!(rt.fault_report().hits.len(), 1);
                    assert!(rig.look(&heard).0.is_empty());
                    match action {
                        "unload" => {
                            rig.host.unload_nowait(&loaded.m);
                        }
                        "restart" => rig.restart(&loaded),
                        "revoke" => {
                            assert!(
                                rig.host
                                    .grants()
                                    .revoke_module::<AuditPing>("make-call", "audit", Dir::Call)
                                    .unwrap()
                            );
                        }
                        _ => rig.swap(&loaded, "make-call"),
                    }
                    rig.pass(Duration::from_millis(100));
                    let result = rt.block_on(pending).unwrap();
                    assert!(
                        !matches!(result, Err(funga_stroma::CallError::Deadline)),
                        "{action}: {result:?}"
                    );
                    if action == "revoke" {
                        assert!(result.unwrap().unwrap().audit_status.contains("skipped"));
                    } else {
                        assert!(result.is_err(), "{action}: {result:?}");
                    }
                    assert!(rig.look(&heard).0.is_empty(), "{action}");
                    if matches!(action, "restart" | "swap") {
                        assert_eq!(rig.ask(&face.checkout, order()).unwrap().audit_status, "logged");
                    }
                    Ok(())
                },
            )
            .unwrap();
        }
    }
}
