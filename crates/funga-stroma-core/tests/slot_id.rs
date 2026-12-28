//! A slot that can be found by its name must already be resolvable by its id and have its byte
//! view installed.
//!
//! If two parties name a new slot concurrently and the name becomes visible before the id is
//! filed, the second party finds the slot by name and gets `Gone("slot removed")` when it
//! resolves the id.
use funga_stroma_core::kind::{Codec, DecodeError, Key, Reader};
use funga_stroma_core::rt_test::test_rt;
use funga_stroma_core::*;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

#[derive(Debug)]
pub struct Ping(pub i64);
#[derive(Debug, Clone, PartialEq)]
pub struct Seen(pub i64);
kind!(request Ping, "slot/Ping@1", key = u32, reply = i64);
kind!(state Seen, "slot/Seen@1", key = u32);

impl Codec for Ping {
    const SHAPE_FP: u64 = 7;
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        i64::decode(r).map(Ping)
    }
}

/// A slot found by name must already have its byte view installed so a concurrent adopter is never
/// refused while the creator is still finishing setup.
#[test]
fn a_slot_found_by_name_is_whole() {
    const ROUNDS: u32 = 40_000;
    let (rt, _ex) = test_rt(1);
    let sys = System::new(rt);
    let (start, bare) = (Barrier::new(2), AtomicUsize::new(0));
    std::thread::scope(|s| {
        s.spawn(|| {
            for key in 0..ROUNDS {
                if key % 16 == 0 {
                    start.wait();
                }
                sys.import_request_core::<Ping>(&[], key).unwrap();
            }
        });
        for key in 0..ROUNDS {
            if key % 16 == 0 {
                start.wait();
            }
            let core = loop {
                if let Some(c) = sys.lookup("slot/Ping@1", &key.encode_key()) {
                    break c;
                }
                std::hint::spin_loop();
            };
            if sys.erased(&core).is_none() {
                bare.fetch_add(1, Ordering::Relaxed);
            }
        }
    });
    assert_eq!(bare.into_inner(), 0, "slots found without their view in bytes");
}

#[test]
fn a_slot_found_by_name_is_known_by_its_id() {
    const ROUNDS: u32 = 40_000;
    const PARTIES: usize = 3;
    let (rt, _ex) = test_rt(1);
    let sys = System::new(rt);
    let start = Barrier::new(PARTIES);
    let lost = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for _ in 0..PARTIES {
            s.spawn(|| {
                for key in 0..ROUNDS {
                    // Meet every few keys only: a barrier per key would order the threads too well.
                    if key % 16 == 0 {
                        start.wait();
                    }
                    let request = sys.request::<Ping>(key).core.id;
                    let state = sys.state::<Seen>(key).core.id;
                    for id in [request, state] {
                        if sys.slot_by_id(id).is_err() {
                            lost.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            });
        }
    });
    assert_eq!(lost.into_inner(), 0, "slots found by name and unknown by id");
    assert!(sys.check_invariants().is_empty(), "{:?}", sys.check_invariants());
}

/// Whoever looks up a slot while it is being removed must either find it or receive the removal
/// reason, never a generic unknown-slot error (which happens if the id is removed before the
/// reason is recorded).
#[test]
fn a_slot_being_removed_is_gone_for_its_own_reason() {
    // Fewer than the reasons that are kept, so that none is forgotten.
    const ROUNDS: u32 = 3_500;
    let (rt, _ex) = test_rt(1);
    let sys = System::new(rt);
    let (current, done, wrong) = (AtomicU64::new(0), AtomicBool::new(false), AtomicUsize::new(0));
    std::thread::scope(|s| {
        for _ in 0..2 {
            s.spawn(|| {
                while !done.load(Ordering::Acquire) {
                    let id = current.load(Ordering::Acquire);
                    if id == 0 {
                        continue;
                    }
                    if let Err(CallError::Gone(why)) = sys.slot_by_id(id)
                        && why != "over"
                    {
                        wrong.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }
        for key in 0..ROUNDS {
            let core = sys.state::<Seen>(key).core.clone();
            current.store(core.id, Ordering::Release);
            sys.remove_slot(&core, "over");
        }
        done.store(true, Ordering::Release);
    });
    assert_eq!(wrong.into_inner(), 0, "lookups told another reason than the removal's");
}
