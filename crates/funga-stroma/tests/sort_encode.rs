//! Canonical `SortEncode` / `SortDecode` ordering, prefix-freeness, and lossless roundtrip tests.

#![cfg(not(target_arch = "wasm32"))]

use funga_stroma::{Bytes, Key, KeyType, SortDecode, SortEncode};
use proptest::prelude::*;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Key)]
struct CompositeKey {
    room: String,
    ts: i64,
    flags: [u8; 2],
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Key)]
enum EventKey {
    System,
    Direct(String, i32),
    Group { channel: String, seq: i64 },
}

fn assert_canonical_key_pair<K>(a: &K, b: &K)
where
    K: KeyType + SortEncode + SortDecode + Ord,
{
    let ea = a.encode_key();
    let eb = b.encode_key();
    assert_eq!(ea, a.encode_sort_key(), "encode_key must equal encode_sort_key");
    assert_eq!(ea, a.to_sort_bytes(), "encode_key must equal SortEncode::to_sort_bytes");
    assert_eq!(eb, b.to_sort_bytes(), "encode_key must equal SortEncode::to_sort_bytes");

    assert_eq!(
        ea.cmp(&eb),
        a.cmp(b),
        "bytewise cmp must match Ord for a={a:?}, b={b:?} (ea={ea:02x?}, eb={eb:02x?})"
    );

    let da = K::decode_key(&ea).expect("canonical key must decode");
    let db = K::decode_key(&eb).expect("canonical key must decode");
    assert_eq!(&da, a);
    assert_eq!(&db, b);

    let mut with_trailing = ea.clone();
    with_trailing.push(0xAA);
    assert!(
        K::decode_key(&with_trailing).is_err(),
        "trailing byte must be rejected by decode_key for {a:?}"
    );
    if !ea.is_empty() {
        let truncated = &ea[..ea.len() - 1];
        assert!(
            K::decode_key(truncated).is_err(),
            "truncated prefix must be rejected by decode_key for {a:?}"
        );
    }
}

fn arb_null_rich_string() -> impl Strategy<Value = String> {
    prop::collection::vec(
        prop_oneof![
            Just('\0'),
            Just('\u{0001}'),
            Just('\u{007f}'),
            Just('/'),
            Just(':'),
            any::<char>(),
        ],
        0..16,
    )
    .prop_map(|chars| chars.into_iter().collect())
}

fn arb_bytes() -> impl Strategy<Value = Bytes> {
    prop::collection::vec(
        prop_oneof![Just(0x00u8), Just(0x01u8), Just(0xFEu8), Just(0xFFu8), any::<u8>()],
        0..16,
    )
    .prop_map(Bytes::new)
}

fn arb_universal_key() -> impl Strategy<Value = Key> {
    prop_oneof![
        Just(Key::unit()),
        arb_null_rich_string().prop_map(Key::from),
        any::<u32>().prop_map(Key::from),
        any::<u64>().prop_map(Key::from),
        any::<i32>().prop_map(Key::from),
        any::<i64>().prop_map(Key::from),
    ]
}

fn arb_composite_key() -> impl Strategy<Value = CompositeKey> {
    (arb_null_rich_string(), any::<i64>(), any::<[u8; 2]>()).prop_map(|(room, ts, flags)| CompositeKey {
        room,
        ts,
        flags,
    })
}

fn arb_event_key() -> impl Strategy<Value = EventKey> {
    prop_oneof![
        Just(EventKey::System),
        (arb_null_rich_string(), any::<i32>()).prop_map(|(u, n)| EventKey::Direct(u, n)),
        (arb_null_rich_string(), any::<i64>()).prop_map(|(channel, seq)| EventKey::Group { channel, seq }),
    ]
}

#[test]
fn sort_encode_order_and_roundtrip_10k_pairs() {
    assert_canonical_key_pair(&(), &());
    assert_canonical_key_pair(&false, &true);
    let signed_boundaries = [
        i64::MIN,
        i64::MIN + 1,
        -65_536,
        -65_535,
        -256,
        -255,
        -1,
        0,
        1,
        255,
        256,
        65_535,
        65_536,
        i64::MAX - 1,
        i64::MAX,
    ];
    for a in &signed_boundaries {
        for b in &signed_boundaries {
            assert_canonical_key_pair(a, b);
            assert_canonical_key_pair(&(*a as i128), &(*b as i128));
            assert_canonical_key_pair(&(*a as isize), &(*b as isize));
        }
    }
    let tricky_strings = [
        "",
        "\0",
        "\0\0",
        "\0\u{0001}",
        "\0\u{00ff}",
        "\u{0001}",
        "a",
        "a\0",
        "a\0\0",
        "a\0b",
        "a\u{0001}",
        "ab",
        "\u{00ff}",
        "\u{10ffff}",
    ];
    for a in &tricky_strings {
        for b in &tricky_strings {
            let sa = (*a).to_string();
            let sb = (*b).to_string();
            assert_canonical_key_pair(&sa, &sb);
            assert_canonical_key_pair(&(sa.clone(), i64::MAX), &(sb.clone(), i64::MIN));
            assert_canonical_key_pair(&(sa, i64::MIN), &(sb, i64::MAX));
        }
    }

    let cfg = ProptestConfig::with_cases(10_000);
    proptest!(cfg.clone(), |(a in any::<i64>(), b in any::<i64>())| {
        assert_canonical_key_pair(&a, &b);
        assert_canonical_key_pair(&(a as i32), &(b as i32));
        assert_canonical_key_pair(&(a as i16), &(b as i16));
        assert_canonical_key_pair(&(a as i8), &(b as i8));
        assert_canonical_key_pair(&(a as u64), &(b as u64));
        assert_canonical_key_pair(&(a as u32), &(b as u32));
        assert_canonical_key_pair(&(a as u16), &(b as u16));
        assert_canonical_key_pair(&(a as u8), &(b as u8));
    });

    proptest!(
        cfg.clone(),
        |(
            a in (arb_null_rich_string(), any::<i64>(), proptest::option::of(arb_bytes()), any::<u16>()),
            b in (arb_null_rich_string(), any::<i64>(), proptest::option::of(arb_bytes()), any::<u16>()),
        )| {
            assert_canonical_key_pair(&a, &b);
        }
    );

    proptest!(
        cfg.clone(),
        |(
            a in (prop::collection::vec(arb_null_rich_string(), 0..5), any::<i32>()),
            b in (prop::collection::vec(arb_null_rich_string(), 0..5), any::<i32>()),
        )| {
            assert_canonical_key_pair(&a, &b);
        }
    );

    proptest!(
        cfg.clone(),
        |(
            a in (
                prop::result::maybe_ok(any::<i32>(), arb_null_rich_string()),
                prop::collection::btree_set(any::<i16>(), 0..5),
                prop::collection::btree_map(arb_null_rich_string(), any::<i16>(), 0..4),
                any::<[i16; 3]>(),
            ),
            b in (
                prop::result::maybe_ok(any::<i32>(), arb_null_rich_string()),
                prop::collection::btree_set(any::<i16>(), 0..5),
                prop::collection::btree_map(arb_null_rich_string(), any::<i16>(), 0..4),
                any::<[i16; 3]>(),
            ),
        )| {
            assert_canonical_key_pair(&a, &b);
        }
    );

    assert_eq!(Key::unit().encode_key(), <() as KeyType>::encode_key(&()));
    proptest!(cfg.clone(), |(sa in arb_null_rich_string(), sb in arb_null_rich_string(), ua in any::<u64>(), ub in any::<u64>())| {
        let ka = Key::from(sa.clone());
        let kb = Key::from(sb.clone());
        assert_eq!(ka.encode_key(), sa.encode_key());
        assert_eq!(ka.encode_key(), ka.encode_sort_key());
        assert_eq!(ka.encode_key().cmp(&kb.encode_key()), ka.cmp(&kb));
        assert_eq!(Key::decode_key(&ka.encode_key()).unwrap(), ka);

        let kua = Key::from(ua);
        let kub = Key::from(ub);
        assert_eq!(kua.encode_key(), ua.encode_key());
        assert_eq!(kua.encode_key().cmp(&kub.encode_key()), kua.cmp(&kub));

        assert_eq!(ka.to_sort_bytes().cmp(&kua.to_sort_bytes()), ka.cmp(&kua));
        assert_eq!(Key::from_sort_bytes(&ka.to_sort_bytes()).unwrap(), ka);
        assert_eq!(Key::from_sort_bytes(&kua.to_sort_bytes()).unwrap(), kua);
    });
    proptest!(cfg.clone(), |(a in arb_universal_key(), b in arb_universal_key())| {
        assert_eq!(a.to_sort_bytes().cmp(&b.to_sort_bytes()), a.cmp(&b));
        assert_eq!(Key::from_sort_bytes(&a.to_sort_bytes()).unwrap(), a);
    });

    proptest!(
        cfg,
        |(
            (ca, ea) in (arb_composite_key(), arb_event_key()),
            (cb, eb) in (arb_composite_key(), arb_event_key()),
        )| {
            assert_canonical_key_pair(&ca, &cb);
            assert_canonical_key_pair(&ea, &eb);
        }
    );
}
