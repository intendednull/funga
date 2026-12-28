//! What is written has the form that is written down here, not only one that this build reads back. If a test here fails, what
//! people have stored can no longer be read: the format needs a new number, and the old one has to be read as well.

mod common;

use common::{SimDisk, hex};
use funga_stroma::State;
use funga_trametes::log::{LogKind, LogOptions};
use funga_trametes::{
    Home, KeyQuery, Quota, Records, StoreError, SyncStoreBacking, decode_versioned, encode_versioned, family_key,
    member_key,
};
use std::path::Path;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "test/Pair@3", key = u32)]
struct Pair {
    a: u16,
    b: String,
}

fn pair() -> Pair {
    Pair {
        a: 0x0102,
        b: "é".into(),
    }
}

#[test]
fn an_envelope() {
    let bytes = encode_versioned(&pair());

    assert_eq!(hex(&bytes), include_str!("fixtures/envelope-1.hex").trim());
    assert_eq!(decode_versioned::<Pair>("k", &bytes), Ok(pair()));
}

#[test]
fn damage_anywhere_in_an_envelope_is_told_and_a_later_format_is_not_called_damage() {
    let whole = encode_versioned(&pair());
    for at in 0..whole.len() {
        for bit in 0..8 {
            let mut bytes = whole.clone();
            bytes[at] ^= 1 << bit;
            let read = decode_versioned::<Pair>("k", &bytes);
            assert!(
                matches!(read, Err(StoreError::Undecodable { .. })),
                "byte {at}, bit {bit}: {read:?}"
            );
        }
        assert!(decode_versioned::<Pair>("k", &whole[..at]).is_err(), "cut at {at}");
    }
    let mut later = whole;
    later[4] = 2;
    let read = decode_versioned::<Pair>("k", &later).unwrap_err();
    assert!(read.to_string().contains("format 2"), "{read}");
}

#[test]
fn the_key_of_a_member() {
    assert_eq!(
        family_key::<Pair>("rows/", &0x0a0b),
        "rows/k1:00000a0b",
        "in the order of the numbers"
    );
    assert_eq!(member_key::<Pair>("rows/", "rows/k1:00000a0b"), Ok(0x0a0b));
    for other in [
        "rows/k2:00000a0b",
        "rows/00000a0b",
        "rows/k1:0a0b",
        "rows/k1:0000zz0b",
        "else",
    ] {
        assert!(member_key::<Pair>("rows/", other).is_err(), "{other}");
    }
}

/// The whole tree of a home with one record in its file, one in the journal, and a log.
#[test]
fn a_home() {
    let disk = SimDisk::new();
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let kind = LogKind {
        name: "test/Note",
        version: 1,
        upgrade: |_, _| Err("no older one".into()),
    };
    let small = LogOptions {
        segment_bytes: 60,
        ..LogOptions::default()
    };
    let mut log = home.log("chat", kind, small).unwrap();
    log.append_batch(&[b"one".to_vec(), b"two".to_vec()]).unwrap();
    log.append_batch(&[b"three".to_vec()]).unwrap();
    log.stamp(1, 1, b"seen").unwrap();
    let records = Records::open(home, Quota::default()).unwrap();
    assert!(records.put("a", b"1".to_vec()).is_stored());
    records.flush().unwrap();
    assert!(records.put("b", b"2".to_vec()).is_stored());
    let found: Vec<String> = [
        "/h/journal",
        "/h/records/k61.rec",
        "/h/logs/k63686174/g0000000001/00000000000000000001.idx",
        "/h/logs/k63686174/g0000000001/00000000000000000001.seg",
        "/h/logs/k63686174/g0000000001/00000000000000000003.seg",
        "/h/logs/k63686174/g0000000001/stamps",
    ]
    .iter()
    .map(|path| {
        format!(
            "{path} {}",
            hex(&disk.file(Path::new(path)).unwrap_or_else(|| panic!("no {path}")))
        )
    })
    .collect();
    assert_eq!(found.join("\n"), include_str!("fixtures/home-1.txt").trim());
    std::mem::forget(records);
    // And read back from those bytes alone.
    let copy = SimDisk::new();
    for line in include_str!("fixtures/home-1.txt").lines() {
        let (path, bytes) = line.split_once(' ').unwrap();
        copy.plant(Path::new(path), &common::unhex(bytes));
    }
    let home = Home::open_on(Arc::new(copy), "/h", "test").unwrap();
    let log = home.log("chat", kind, small).unwrap();
    let entries = log
        .range(1, 1, 9, 9, u64::MAX, funga_trametes::log::Order::Forward)
        .unwrap();
    assert_eq!(
        entries.iter().map(|e| e.bytes.as_slice()).collect::<Vec<_>>(),
        [b"one".as_slice(), b"two", b"three"]
    );
    assert_eq!(entries[0].stamp.as_deref(), Some(b"seen".as_slice()));
    let records = Records::open(home, Quota::default()).unwrap();
    let rows = records.scan(&KeyQuery::all(), 9).unwrap();
    assert_eq!(rows, [("a".to_owned(), b"1".to_vec()), ("b".to_owned(), b"2".to_vec())]);
}
