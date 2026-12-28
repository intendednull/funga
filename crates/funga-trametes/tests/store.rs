//! `StorePlugin` over different backings: what it takes and refuses, and what its statistics say.

use funga_stroma::{CallError, Config, In, Key, Message, Plugin, Reply, Runtime, Setup, SetupError, To};
use funga_trametes::{
    Delete, Get, KeyQuery, List, MAX_BATCH_BYTES, MAX_BATCH_ENTRIES, MAX_KEY_BYTES, MAX_VALUE_BYTES, MemBacking, Put,
    PutBatch, PutOutcome, Quota, Rows, Scan, StoreFace, StorePlugin, SyncStoreBacking,
};
use std::sync::{Arc, Mutex};

/// Writes down each call, and has no batches unless it is told to.
#[derive(Clone, Default)]
struct Noted {
    held: MemBacking,
    calls: Arc<Mutex<Vec<String>>>,
    batches: bool,
    broken: bool,
}

/// What a backing does that says nothing about batches.
struct Plain(MemBacking);

impl SyncStoreBacking for Plain {
    fn put(&self, key: &str, val: Vec<u8>) -> PutOutcome {
        self.0.put(key, val)
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.0.get(key)
    }
    fn delete(&self, key: &str) -> Result<bool, String> {
        self.0.delete(key)
    }
    fn list(&self, query: &KeyQuery, limit: u32) -> Result<Vec<String>, String> {
        self.0.list(query, limit)
    }
    fn scan(&self, query: &KeyQuery, limit: u32) -> Result<Rows, String> {
        self.0.scan(query, limit)
    }
}

impl SyncStoreBacking for Noted {
    fn put(&self, key: &str, val: Vec<u8>) -> PutOutcome {
        self.calls.lock().unwrap().push(format!("put {key}"));
        self.held.put(key, val)
    }
    fn put_batch(&self, entries: Vec<(String, Vec<u8>)>) -> PutOutcome {
        assert!(self.batches);
        self.calls.lock().unwrap().push(format!("batch of {}", entries.len()));
        self.held.put_batch(entries)
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        if self.broken {
            Err("no disk".into())
        } else {
            self.held.get(key)
        }
    }
    fn delete(&self, key: &str) -> Result<bool, String> {
        self.held.delete(key)
    }
    fn list(&self, query: &KeyQuery, limit: u32) -> Result<Vec<String>, String> {
        if self.broken {
            Err("no disk".into())
        } else {
            self.held.list(query, limit)
        }
    }
    fn scan(&self, query: &KeyQuery, limit: u32) -> Result<Rows, String> {
        self.held.scan(query, limit)
    }
}

fn start(backing: impl SyncStoreBacking) -> (Runtime, StoreFace) {
    let rt = Runtime::stepped(1);
    let (_, face) = rt.add(StorePlugin::with_sync_backing(backing), "main").unwrap();
    rt.run_until_settled(1_000);
    (rt, face)
}

fn put(rt: &Runtime, face: &StoreFace, key: &str, val: &[u8]) -> PutOutcome {
    let put = Put {
        key: key.into(),
        val: val.to_vec(),
    };
    rt.block_on(face.api.put.ask(put)).unwrap().unwrap()
}

fn put_batch(rt: &Runtime, face: &StoreFace, entries: &[(&str, &[u8])]) -> PutOutcome {
    let entries = entries.iter().map(|(k, v)| ((*k).to_owned(), v.to_vec())).collect();
    rt.block_on(face.put_batch.ask(PutBatch { entries })).unwrap().unwrap()
}

#[test]
fn a_batch_past_the_quota_changes_nothing() {
    let held = MemBacking::with_quota(Quota {
        max_bytes: Some(32),
        max_keys: Some(3),
    });
    let (rt, face) = start(held.clone());
    let all = || held.scan(&KeyQuery::all(), 99).unwrap();
    assert_eq!(put(&rt, &face, "keep", b"orig"), PutOutcome::Stored);
    let before = all();
    assert_eq!(
        put_batch(&rt, &face, &[("keep", b"new"), ("b", b"ok"), ("c", &[9; 64])]),
        PutOutcome::Full
    );
    assert_eq!(all(), before, "too many bytes");
    assert_eq!(
        put_batch(&rt, &face, &[("1", b""), ("2", b""), ("3", b"")]),
        PutOutcome::Full
    );
    assert_eq!(all(), before, "too many keys");
    let batch: &[(&str, &[u8])] = &[("keep", b"v1"), ("keep", b"v2"), ("b", b"bb"), ("c", b"cc")];
    assert_eq!(
        put_batch(&rt, &face, batch),
        PutOutcome::Stored,
        "of the two with one key only the later counts"
    );
    assert_eq!(held.get("keep").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(put(&rt, &face, "d", b""), PutOutcome::Full);
    assert!(held.delete("b").unwrap());
    assert_eq!(put(&rt, &face, "d", b""), PutOutcome::Stored, "there is room again");
}

/// The same limits hold for every backing, and they are looked at before it is asked.
#[test]
fn what_is_larger_than_a_store_takes_is_refused_with_the_reason() {
    let noted = Noted {
        batches: true,
        ..Noted::default()
    };
    let (rt, face) = start(noted.clone());
    let refused = |outcome: PutOutcome, why: &str| {
        assert!(
            matches!(&outcome, PutOutcome::Error(e) if e.contains(why)),
            "{why}: {outcome:?}"
        );
    };
    let (key, val) = ("k".repeat(MAX_KEY_BYTES), vec![0; MAX_VALUE_BYTES]);
    refused(put(&rt, &face, &format!("{key}k"), b""), "a shorter one");
    refused(put(&rt, &face, "k", &[val.clone(), vec![0]].concat()), "split it");
    refused(put_batch(&rt, &face, &[("a", &val), ("b", &val)]), "split it");
    let many: Vec<String> = (0..=MAX_BATCH_ENTRIES).map(|n| n.to_string()).collect();
    let many: Vec<(&str, &[u8])> = many.iter().map(|k| (k.as_str(), b"".as_slice())).collect();
    refused(put_batch(&rt, &face, &many), "split it");
    assert_eq!(put_batch(&rt, &face, &[]), PutOutcome::Stored, "nothing to do");
    assert_eq!(*noted.calls.lock().unwrap(), Vec::<String>::new());
    assert_eq!(put(&rt, &face, &key, &val), PutOutcome::Stored);
    assert_eq!(put_batch(&rt, &face, &many[1..]), PutOutcome::Stored);
    let half = &val[..MAX_BATCH_BYTES / 2 - 1];
    assert_eq!(put_batch(&rt, &face, &[("a", half), ("b", half)]), PutOutcome::Stored);
    let longest: Vec<String> = (0..MAX_BATCH_ENTRIES)
        .map(|n| format!("{n:0>MAX_KEY_BYTES$}"))
        .collect();
    let largest = vec![0; MAX_BATCH_BYTES / MAX_BATCH_ENTRIES - MAX_KEY_BYTES];
    let largest: Vec<(&str, &[u8])> = longest.iter().map(|k| (k.as_str(), &largest[..])).collect();
    assert_eq!(
        put_batch(&rt, &face, &largest),
        PutOutcome::Stored,
        "both limits at once"
    );
    assert_eq!(
        noted.calls.lock().unwrap()[1..],
        ["batch of 1024", "batch of 2", "batch of 1024"],
        "a batch comes in one call"
    );
}

#[test]
fn a_backing_without_batches_refuses_them_and_does_not_write_one_by_one() {
    let held = MemBacking::new();
    let (rt, face) = start(Plain(held.clone()));
    let refused = put_batch(&rt, &face, &[("a", b"1"), ("b", b"2")]);
    assert!(
        matches!(&refused, PutOutcome::Error(e) if e.contains("one step")),
        "{refused:?}"
    );
    assert_eq!(held.list(&KeyQuery::all(), 9).unwrap(), Vec::<String>::new());
    assert_eq!(put(&rt, &face, "a", b"1"), PutOutcome::Stored);
}

#[test]
fn an_error_of_the_backing_is_an_error_and_not_an_absent_value() {
    let (rt, face) = start(Noted {
        broken: true,
        ..Noted::default()
    });
    let got = rt.block_on(face.api.get.ask(Get { key: "k".into() })).unwrap();
    assert!(
        matches!(&got, Err(CallError::Failed(e)) if e.contains("no disk")),
        "{got:?}"
    );
    let list = List {
        query: KeyQuery::all(),
        limit: 9,
    };
    assert_eq!(rt.block_on(face.api.list.ask(list)).unwrap(), Ok(Err("no disk".into())));
    rt.run_until_settled(1_000);
    let stats = face.stats.get().unwrap().unwrap();
    assert_eq!(
        (stats.ops, stats.gets, stats.lists, stats.errors, stats.inflight),
        (2, 1, 1, 2, 0)
    );
}

/// A handler that asked the store and then failed did ask it: the statistics are not part of what is taken back.
#[test]
fn the_statistics_count_what_was_tried_also_by_a_handler_that_failed() {
    #[derive(Debug, Clone, Message)]
    #[message(name = "test/PutAndFail@1", key = (), reply = ())]
    struct PutAndFail;
    struct Fails(To<Put>);
    impl Plugin for Fails {
        type Face = To<PutAndFail>;
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            async fn on(_: In<PutAndFail>, put: To<Put>, _keep: Config<()>) -> Result<Reply<()>, CallError> {
                let val = vec![0; 100];
                let _ = put
                    .ask(Put {
                        key: "large".into(),
                        val,
                    })
                    .await?;
                Err(CallError::Failed("on purpose".into()))
            }
            let it = s.message(());
            s.actor(on, (it, self.0, ()));
            Ok(it)
        }
    }
    let held = MemBacking::with_quota(Quota {
        max_bytes: Some(50),
        max_keys: None,
    });
    let (rt, face) = start(held);
    let (_, fails) = rt.add(Fails(face.api.put), "fails").unwrap();
    assert!(rt.block_on(fails.ask(PutAndFail)).unwrap().is_err());
    for n in 0..200 {
        assert_eq!(put(&rt, &face, "k", &[n]), PutOutcome::Stored);
    }
    rt.run_until_settled(10_000);
    let stats = face.stats.get().unwrap().unwrap();
    assert_eq!(
        (stats.ops, stats.puts, stats.fulls, stats.errors, stats.inflight),
        (201, 201, 1, 0, 0)
    );
}

#[test]
fn a_query_gives_the_pages_of_its_keys() {
    let held = MemBacking::new();
    for key in [
        "a",
        "a/",
        "a/1",
        "a/1\0",
        "a/2",
        "a/\u{d7ff}",
        "a/\u{10ffff}z",
        "a0",
        "b",
    ] {
        assert!(held.put(key, vec![]).is_stored());
    }
    for query in [
        KeyQuery::prefix("a/"),
        KeyQuery::range(Some("a/".into()), Some("a0".into())),
    ] {
        for limit in 1..8 {
            let (mut keys, mut next) = (Vec::new(), query.clone());
            loop {
                let page = held.list(&next, limit).unwrap();
                let Some(last) = page.last() else { break };
                next = next.after(last);
                keys.extend(page);
            }
            assert_eq!(
                keys,
                ["a/", "a/1", "a/1\0", "a/2", "a/\u{d7ff}", "a/\u{10ffff}z"],
                "{query:?}, {limit}"
            );
            assert!(keys.iter().all(|k| query.matches(k)));
        }
    }
    // A last character without a next one: the one before it counts.
    let odd = KeyQuery::prefix("a/\u{10ffff}");
    assert_eq!(held.list(&odd, 9).unwrap(), ["a/\u{10ffff}z"]);
    assert_eq!(held.list(&KeyQuery::prefix("a/\u{d7ff}"), 9).unwrap(), ["a/\u{d7ff}"]);
    assert!(KeyQuery::range(Some("b".into()), Some("a".into())).bounds().is_none());
}

#[test]
fn each_kind_of_request_is_counted() {
    let (rt, face) = start(MemBacking::new());
    assert_eq!(put(&rt, &face, "a", b"1"), PutOutcome::Stored);
    assert_eq!(put_batch(&rt, &face, &[("b", b"2")]), PutOutcome::Stored);
    let (query, limit) = (KeyQuery::all(), 9);
    let list = List {
        query: query.clone(),
        limit,
    };
    rt.block_on(face.api.list.ask(list)).unwrap().unwrap().unwrap();
    rt.block_on(face.api.scan.ask(Scan { query, limit }))
        .unwrap()
        .unwrap()
        .unwrap();
    rt.block_on(face.api.get.ask(Get { key: "a".into() })).unwrap().unwrap();
    rt.block_on(face.api.delete.ask(Delete { key: "a".into() }))
        .unwrap()
        .unwrap()
        .unwrap();
    rt.run_until_settled(1_000);
    let s = face.stats.get().unwrap().unwrap();
    assert_eq!(
        (s.ops, s.puts, s.batches, s.lists, s.scans, s.gets, s.deletes),
        (6, 1, 1, 1, 1, 1, 1)
    );
}

#[test]
fn a_sync_is_counted_and_so_is_its_failure() {
    struct NoSync;
    impl funga_trametes::StoreBacking for NoSync {
        fn put(&self, _: String, _: Vec<u8>) -> funga_trametes::StoreFuture<'_, PutOutcome> {
            Box::pin(async { PutOutcome::Stored })
        }
        fn get(&self, _: String) -> funga_trametes::StoreFuture<'_, Result<Option<Vec<u8>>, String>> {
            Box::pin(async { Ok(None) })
        }
        fn delete(&self, _: String) -> funga_trametes::StoreFuture<'_, Result<bool, String>> {
            Box::pin(async { Ok(false) })
        }
        fn list(&self, _: KeyQuery, _: u32) -> funga_trametes::StoreFuture<'_, Result<Vec<String>, String>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn scan(&self, _: KeyQuery, _: u32) -> funga_trametes::StoreFuture<'_, Result<Rows, String>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn sync(&self) -> funga_trametes::StoreFuture<'_, Result<(), String>> {
            Box::pin(async { Err("on purpose".into()) })
        }
    }
    let rt = Runtime::stepped(1);
    let (_, face) = rt.add(StorePlugin::with_backing(NoSync), "main").unwrap();
    assert!(
        rt.block_on(face.sync.ask(funga_trametes::StoreSync))
            .unwrap()
            .unwrap()
            .is_err()
    );
    rt.run_until_settled(1_000);
    let s = face.stats.get().unwrap().unwrap();
    assert_eq!((s.ops, s.syncs, s.errors, s.inflight), (1, 1, 1, 0));
}

/// What a store takes at most gets through, there and back, and what is larger is told what to do, also if it does not reach the store.
#[test]
fn the_largest_value_comes_and_goes_and_a_larger_one_is_refused_with_what_to_do() {
    let (rt, face) = start(MemBacking::new());
    let largest = vec![7; MAX_VALUE_BYTES];
    let key = |n: usize| format!("{n:0>MAX_KEY_BYTES$}");
    for n in 0..5 {
        assert_eq!(put(&rt, &face, &key(n), &largest), PutOutcome::Stored);
    }
    let PutOutcome::Error(why) = put(&rt, &face, "k", &vec![0; MAX_VALUE_BYTES + 1]) else {
        panic!("taken")
    };
    assert!(why.contains("split it"), "{why}");
    let much = Put {
        key: "k".into(),
        val: vec![0; 3 * MAX_VALUE_BYTES],
    };
    let refused = rt.block_on(face.api.put.ask(much)).unwrap().unwrap_err();
    assert!(refused.to_string().contains("split it"), "{refused}");
    let get = Get { key: key(3) };
    assert_eq!(rt.block_on(face.api.get.ask(get)).unwrap().unwrap(), Some(largest));
    // An answer is as large as what was asked for.
    let scan = Scan {
        query: KeyQuery::all(),
        limit: 99,
    };
    let rows = rt.block_on(face.api.scan.ask(scan)).unwrap().unwrap().unwrap();
    assert_eq!(rows.iter().map(|(_, v)| v.len()).sum::<usize>(), 5 * MAX_VALUE_BYTES);
}
