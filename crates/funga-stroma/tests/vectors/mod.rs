//! Each line holds the value shape and bytes. Keys add their key shape, sort bytes and slot bytes.
use funga_stroma::{
    BoundedEncoder, Bytes, CallError, Codec, Key, KeyType, Kind, Message, Refusal, RefusalReason, SortDecode,
    SortEncode, Status, TimeReading,
};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

fn hex(bytes: &[u8]) -> String {
    let mut s = String::new();
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    if s.is_empty() {
        s.push('-');
    }
    s
}

fn value<T: Codec>(v: T) -> String {
    let b = v.to_bytes();
    let mut out = BoundedEncoder::with_limit(b.len());
    if T::from_bytes(&b).map(|v| v.to_bytes()).as_ref() != Ok(&b)
        || v.encode_bounded(&mut out) != Ok(true)
        || out.into_vec() != b
    {
        return "bad codec round trip".to_string();
    }
    format!("{:016x} {}", T::SHAPE_FP, hex(&b))
}
fn key<T: KeyType + SortEncode + SortDecode + Codec>(v: T) -> String {
    let b = v.to_sort_bytes();
    if T::from_sort_bytes(&b).as_ref() != Ok(&v) {
        return "bad sort round trip".to_string();
    }
    let slot = v.encode_key();
    format!("{} {:016x} {} {}", value(v), T::KEY_FP, hex(&b), hex(&slot))
}

#[derive(Message, Clone, Debug, PartialEq, Eq)]
#[message(name = "sample/Line@3", key = String, reply = u64)]
struct Line {
    n: u32,
    text: String,
}

#[derive(Codec)]
enum Shape {
    Empty,
    Pair(u64, String),
    Named { mark: bool },
}

pub fn samples() -> String {
    let mut s = String::new();
    #[cfg(target_pointer_width = "32")]
    if usize::from_bytes(&u64::MAX.to_le_bytes()).is_ok()
        || isize::from_bytes(&i64::MIN.to_le_bytes()).is_ok()
        || usize::from_sort_bytes(&u64::MAX.to_sort_bytes()).is_ok()
        || isize::from_sort_bytes(&i64::MAX.to_sort_bytes()).is_ok()
    {
        s.push_str("accepted a pointer-sized overflow\n");
    }
    macro_rules! record {
        ($how:ident, $($v:expr),+ $(,)?) => {$(let _=writeln!(s,"{} {}",stringify!($v),$how($v));)+};
    }
    macro_rules! edges {
        ($($t:ty),+) => {$(record!(key, <$t>::MIN, <$t>::MAX);)+};
    }
    edges!(u8, u16, u32, u64, u128, i8, i16, i32, i64, i128);
    record!(
        key,
        (),
        true,
        false,
        '\0',
        char::MAX,
        u32::MAX as usize,
        i32::MIN as isize,
        i32::MAX as isize,
        0x12345678u32,
        -2i64,
        String::new(),
        "a\0é".to_string(),
        Bytes::default(),
        Bytes::new(vec![0, 255]),
        Vec::<u8>::new(),
        vec![0u8, 1, 255],
        vec![vec![1i32, -5], vec![]],
        None::<u16>,
        Some(0u16),
        Result::<u16, i16>::Ok(2),
        Result::<u16, i16>::Err(-4),
        Box::new(7i8),
        [0u8; 0],
        [1u16, 2],
        (42u8,),
        (true, 1u8),
        (1u8, (), -3i8),
        (false, true, 0u16, 3u32),
        BTreeSet::<i32>::new(),
        BTreeSet::from([4i32, -2]),
        BTreeMap::<u8, u8>::new(),
        BTreeMap::from([(2u8, Some(vec![0u8])), (1, None)]),
        Key::unit(),
        Key::from("x\0y"),
        Key::from(2u32),
        Key::from(3u64),
        Key::from(-4i32),
        Key::from(-5i64),
        Key::from_wire_bytes(&[255, 0, 1])
    );
    record!(
        value,
        -0.0f32,
        f32::MAX,
        f32::from_bits(0x7fc00123),
        f64::MIN,
        f64::INFINITY,
        f64::NAN,
        Shape::Empty,
        Shape::Pair(2, "é".into()),
        Shape::Named { mark: true },
        Line {
            n: 5,
            text: "test".into()
        },
        TimeReading {
            monotonic_ns: u64::MAX,
            wall_ns: i64::MIN
        },
        Status::Empty,
        Status::Starting,
        Status::Ready,
        Status::Stopping,
        Status::Stopped,
        Status::Failed("f".into()),
        Status::Gone("g".into()),
        Status::WaitingForPermission(vec!["s".into()]),
        RefusalReason::NoGrant,
        RefusalReason::Revoked,
        RefusalReason::RateLimited,
        RefusalReason::NotOwner,
        RefusalReason::PrivateSlot,
        RefusalReason::ShapeFingerprintMismatch,
        RefusalReason::UndeclaredSendTarget
    );
    let denied = Refusal::new("a", "b", RefusalReason::PrivateSlot, "c");
    record!(
        value,
        denied.clone(),
        CallError::Refused(denied),
        CallError::Full,
        CallError::DroppedOldest,
        CallError::Superseded,
        CallError::Crashed("x".into()),
        CallError::NoReply,
        CallError::Deadline,
        CallError::Gone("x".into()),
        CallError::DependencyMissing("x".into()),
        CallError::Failed("x".into()),
        CallError::Stopped,
        CallError::Decode("x".into()),
        CallError::InvalidHandle,
        CallError::OutOfMemory
    );
    let _ = writeln!(s, "{} {:016x}", Line::NAME, Line::KIND_FP);

    // Spell out the repeated bytes instead of storing nearly a megabyte of hex.
    let large = vec![0xa5u8; 240 * 1024];
    let mut bytes = vec![0, 192, 3, 0];
    bytes.extend_from_slice(&large);
    let mut sort = [1, 0xa5].repeat(large.len());
    sort.push(0);
    if large.to_bytes() != bytes
        || large.to_sort_bytes() != sort
        || Vec::<u8>::from_bytes(&bytes) != Ok(large.clone())
        || Vec::<u8>::from_sort_bytes(&sort) != Ok(large)
    {
        s.push_str("bad large vector\n");
    }
    s
}
