//! Check failures at the point where the reader first needs more bytes.
use funga_stroma_wire::{
    BoundedEncoder, Bytes, CallError, Codec, DecodeError, Key, Reader, RefusalReason, SortDecode, SortEncode, Status,
};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

#[test]
fn reads_are_checked_before_advancing() {
    let mut r = Reader::new(&[0, 1]);
    assert_eq!(r.take(1).unwrap(), [0]);
    assert!(r.take(usize::MAX).is_err());
    assert!(r.take(2).is_err());
    assert_eq!(r.at, 1);
    assert_eq!(r.take(1).unwrap(), [1]);
    assert!(r.take(1).is_err());
}

#[test]
fn short_values_and_impossible_lengths() {
    let n = u32::MAX.to_le_bytes();
    assert!(Vec::<u8>::from_bytes(&n).is_err());
    assert!(Vec::<u64>::from_bytes(&n).is_err());
    assert!(String::from_bytes(&n).is_err());
    assert!(BTreeSet::<u16>::from_bytes(&n).is_err());
    assert!(BTreeMap::<u8, u32>::from_bytes(&n).is_err());
    assert!(Vec::<Vec<u8>>::from_bytes(&[1, 0, 0, 0, 255, 255, 255, 255]).is_err());
    assert!(<[u64; 8]>::from_bytes(&[0; 63]).is_err());
    assert!(<[u64; 8]>::from_sort_bytes(&[0; 63]).is_err());
    assert!(String::from_bytes(&[1, 0, 0, 0, 255]).is_err());
    assert!(char::from_bytes(&0xd800u32.to_le_bytes()).is_err());
    assert!(char::from_sort_bytes(&0x110000u32.to_be_bytes()).is_err());
    assert!(Status::from_bytes(&[8]).is_err());
    assert!(RefusalReason::from_bytes(&[7]).is_err());
    assert!(CallError::from_bytes(&[14]).is_err());
    assert!(Key::from_sort_bytes(&[7]).is_err());
}

#[test]
fn values_that_consume_no_input_have_a_count_limit() {
    let last = 65536u32.to_le_bytes();
    assert_eq!(Vec::<()>::from_bytes(&last).unwrap().len(), 65536);
    let over = 65537u32.to_le_bytes();
    assert!(Vec::<()>::from_bytes(&over).is_err());
    assert!(BTreeSet::<()>::from_bytes(&over).is_err());
    assert!(BTreeMap::<(), ()>::from_bytes(&over).is_err());
    assert!(Vec::<Box<()>>::from_bytes(&over).is_err());
    assert!(Vec::<Bytes>::from_bytes(&over).is_err());
    assert!(BTreeSet::<Box<()>>::from_bytes(&over).is_err());
    assert!(BTreeMap::<(), Box<()>>::from_bytes(&over).is_err());
    let mut padded = over.to_vec();
    padded.resize(70000, 0);
    assert!(Vec::<Box<()>>::from_bytes(&padded).is_err());
    assert!(BTreeSet::<Box<()>>::from_bytes(&padded).is_err());
    assert!(BTreeMap::<Box<()>, ()>::from_bytes(&padded).is_err());
    let values = vec![7u16; 65537];
    assert_eq!(Vec::<u16>::from_bytes(&values.to_bytes()).unwrap(), values);
}

#[test]
fn malformed_sort_keys_are_rejected() {
    for invalid in [&[0][..], &[0, 1], &[0, 255], &[0, 0, 1]] {
        assert!(Bytes::from_sort_bytes(invalid).is_err());
    }
    assert!(String::from_sort_bytes(&[255, 0, 0]).is_err());
    assert!(bool::from_sort_bytes(&[2]).is_err());
    assert!(Vec::<()>::from_sort_bytes(&[2]).is_err());
    assert!(Option::<()>::from_sort_bytes(&[2]).is_err());
    assert!(Result::<(), ()>::from_sort_bytes(&[2]).is_err());
    for invalid in [&[2][..], &[1, 1, 1, 0, 0], &[1, 1, 1, 1, 0]] {
        assert!(BTreeSet::<u8>::from_sort_bytes(invalid).is_err());
        assert!(BTreeMap::<u8, ()>::from_sort_bytes(invalid).is_err());
    }
}

#[test]
fn bounded_writes_refuse_overflow_and_do_not_append() {
    let mut b = BoundedEncoder::with_limit(4);
    assert!(b.reserve_hint(5).is_err());
    b.write_u32(1).unwrap();
    assert!(b.reserve_hint(usize::MAX).is_err());
    assert!(b.write_u8(2).is_err());
    assert!(b.patch_u32(1, 0).is_err());
    assert!(b.patch_u32(usize::MAX, 0).is_err());
    assert_eq!(b.into_vec(), 1u32.to_le_bytes());
    let mut b = BoundedEncoder::with_limit(usize::MAX);
    assert!(b.reserve_hint(usize::MAX).is_err());
}

type Nested = BTreeMap<String, Vec<Option<Result<i64, Vec<u8>>>>>;

proptest! {
    #[test]
    fn arbitrary_input(bytes in prop::collection::vec(any::<u8>(), 0..2048)) {
        fn check<T: Codec>(bytes: &[u8]) {
            let mut r = Reader::new(bytes);
            let _: Result<T, DecodeError> = T::decode(&mut r);
            assert!(r.at <= bytes.len());
        }
        check::<Nested>(&bytes);
        check::<Vec<Bytes>>(&bytes);
        check::<Vec<Box<()>>>(&bytes);
        check::<BTreeSet<Vec<u8>>>(&bytes);
        check::<CallError>(&bytes);
        check::<Status>(&bytes);
        check::<Key>(&bytes);
        if let Ok(v) = Nested::from_sort_bytes(&bytes) {
            prop_assert_eq!(v.to_sort_bytes(), bytes.clone());
        }
        if let Ok(v) = Key::from_sort_bytes(&bytes) {
            prop_assert_eq!(v.to_sort_bytes(), bytes);
        }
    }
}
