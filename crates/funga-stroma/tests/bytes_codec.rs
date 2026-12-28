//! The encoded form of bytes, against bytes written down here and not against the codec itself, and
//! what a length that lies may cost (`Vec<u8>` is copied as a whole, not byte by byte).
//!
//! The guests have a codec of their own (`funga-stroma` for wasm32), so this also runs there:
//! `CARGO_TARGET_WASM32_WASIP1_RUNNER="node --no-warnings $PWD/crates/funga-stroma/tests/wasi_run.mjs" \
//!  cargo test -p funga-stroma --target wasm32-wasip1 --test bytes_codec`
//! How long a byte takes: `cargo test [--release] -p funga-stroma --test bytes_codec -- --ignored --nocapture`

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::disallowed_macros
)]

use funga_stroma::{BoundedEncoder, Bytes, CallError, Codec, DecodeError, Reader};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::fmt::Debug;

/// A guest's entry, which `funga-stroma` calls on wasm32 and a test program has no use for.
#[cfg(target_arch = "wasm32")]
#[unsafe(no_mangle)]
fn __stroma_module_entry() {}

/// What this thread has asked of the allocator.
struct Counting;
thread_local! { static ASKED: Cell<usize> = const { Cell::new(0) }; }
fn count(n: usize) {
    let _ = ASKED.try_with(|a| a.set(a.get() + n));
}
// SAFETY: hands everything on to `System` and only counts.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        count(l.size());
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        count(n);
        unsafe { System.realloc(p, l, n) }
    }
}
#[global_allocator]
static ALLOC: Counting = Counting;

#[derive(Debug, Clone, PartialEq, Codec)]
struct Read {
    id: u32,
    data: Vec<u8>,
    more: Option<Vec<u8>>,
    end: u8,
}

/// `Bytes` has no length of its own: it is what is left, so it stands last.
#[derive(Debug, Clone, PartialEq, Codec)]
struct Tail {
    id: u16,
    rest: Bytes,
}

#[derive(Debug, Clone, PartialEq, Codec)]
enum Item {
    Nothing,
    Output(Vec<u8>),
    Named { seq: u64, data: Vec<u8> },
    Rest(Bytes),
}

/// The sizes around every boundary, each with its length as it stands in the encoded form.
const SIZES: [(usize, [u8; 4]); 7] = [
    (0, [0x00, 0x00, 0x00, 0x00]),
    (1, [0x01, 0x00, 0x00, 0x00]),
    (127, [0x7f, 0x00, 0x00, 0x00]),
    (128, [0x80, 0x00, 0x00, 0x00]),
    (16_383, [0xff, 0x3f, 0x00, 0x00]),
    (16_384, [0x00, 0x40, 0x00, 0x00]),
    (1 << 20, [0x00, 0x00, 0x10, 0x00]),
];

/// Every byte value, in an order in which a shift by one or by 256 shows.
fn content(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i ^ (i >> 8).wrapping_mul(31)) as u8).collect()
}

/// `v` has exactly this encoded form in each way there is to make it, and comes back from it.
fn has_form<T: Codec + PartialEq + Debug>(what: &str, v: &T, form: &[u8]) {
    let same = |way: &str, got: &[u8]| {
        assert!(
            got == form,
            "{what}, {way}: {} bytes, not the {} written down",
            got.len(),
            form.len()
        );
    };
    same("to_bytes", &v.to_bytes());
    let mut behind = vec![0xEE];
    v.encode(&mut behind);
    assert_eq!(behind[0], 0xEE, "{what}: encode wrote over what was there");
    same("encode", &behind[1..]);
    assert_eq!(v.encoded_len(), Some(form.len()), "{what}: encoded_len");
    let mut out = BoundedEncoder::with_limit(form.len());
    assert!(
        matches!(v.encode_bounded(&mut out), Ok(true)),
        "{what}: a limit that is just enough"
    );
    same("encode_bounded", &out.into_vec());
    if let Some(less) = form.len().checked_sub(1) {
        let mut out = BoundedEncoder::with_limit(less);
        assert!(
            matches!(v.encode_bounded(&mut out), Err(CallError::OutOfMemory)),
            "{what}: a limit one too small"
        );
    }
    let mut r = Reader::new(form);
    assert!(T::decode(&mut r).as_ref() == Ok(v), "{what}: decode");
    assert_eq!(r.at, form.len(), "{what}: decode read to the end");
}

#[test]
fn bytes_keep_their_encoded_form_at_every_size() {
    for (n, len) in SIZES {
        let d = content(n);
        let form = |parts: &[&[u8]]| parts.concat();
        has_form(&format!("Vec<u8> of {n}"), &d, &form(&[&len, &d]));
        has_form(&format!("Bytes of {n}"), &Bytes::new(d.clone()), &d);
        has_form(
            &format!("Some(Vec<u8> of {n})"),
            &Some(d.clone()),
            &form(&[&[1], &len, &d]),
        );
        has_form(
            &format!("Some(Bytes of {n})"),
            &Some(Bytes::new(d.clone())),
            &form(&[&[1], &d]),
        );
        has_form(
            &format!("a struct with {n}"),
            &Read {
                id: 0x0102_0304,
                data: d.clone(),
                more: Some(d.clone()),
                end: 0x55,
            },
            &form(&[&[4, 3, 2, 1], &len, &d, &[1], &len, &d, &[0x55]]),
        );
        has_form(
            &format!("a struct with {n} at its end"),
            &Tail {
                id: 0x0102,
                rest: Bytes::new(d.clone()),
            },
            &form(&[&[2, 1], &d]),
        );
        has_form(
            &format!("an enum with {n}"),
            &Item::Output(d.clone()),
            &form(&[&[1], &len, &d]),
        );
        has_form(
            &format!("an enum with a name and {n}"),
            &Item::Named {
                seq: 7,
                data: d.clone(),
            },
            &form(&[&[2, 7, 0, 0, 0, 0, 0, 0, 0], &len, &d]),
        );
        has_form(
            &format!("an enum with {n} at its end"),
            &Item::Rest(Bytes::new(d.clone())),
            &form(&[&[3], &d]),
        );
        has_form(
            &format!("a list of three with {n}"),
            &vec![d.clone(), vec![], d.clone()],
            &form(&[&[3, 0, 0, 0], &len, &d, &[0, 0, 0, 0], &len, &d]),
        );
    }
    has_form("None", &None::<Vec<u8>>, &[0]);
    has_form("an enum with nothing", &Item::Nothing, &[0]);
}

#[test]
fn a_list_of_anything_else_keeps_its_form() {
    has_form("Vec<i8>", &vec![-1i8, 0, 1], &[3, 0, 0, 0, 0xff, 0, 1]);
    has_form("Vec<bool>", &vec![true, false], &[2, 0, 0, 0, 1, 0]);
    has_form("Vec<u16>", &vec![0x0102u16, 3], &[2, 0, 0, 0, 2, 1, 3, 0]);
    has_form("Vec<u64>", &vec![1u64], &[1, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0]);
    has_form("Vec<()>", &vec![(), ()], &[2, 0, 0, 0]);
    has_form(
        "Vec<String>",
        &vec!["ab".to_string(), String::new()],
        &[2, 0, 0, 0, 2, 0, 0, 0, b'a', b'b', 0, 0, 0, 0],
    );
    has_form("Vec<Option<u8>>", &vec![Some(9u8), None], &[2, 0, 0, 0, 1, 9, 0]);
}

/// Decodes `form`, which must fail, and says how much that asked of the allocator.
fn cost_of_failing<T: Codec>(what: &str, form: &[u8]) -> usize {
    let before = ASKED.with(Cell::get);
    let got: Result<T, DecodeError> = T::from_bytes(form);
    let asked = ASKED.with(Cell::get) - before;
    assert!(got.is_err(), "{what}: decoded");
    asked
}

#[test]
fn a_length_that_lies_is_refused_and_costs_next_to_nothing() {
    for claimed in [
        [4, 0, 0, 0],
        [0, 0, 0x10, 0],
        [0xff, 0xff, 0xff, 0x7f],
        [0xff, 0xff, 0xff, 0xff],
    ] {
        let form = [&claimed[..], &[1, 2, 3]].concat();
        let some = [&[1][..], &form].concat();
        let read = [&[0, 0, 0, 0][..], &form].concat();
        for (what, asked) in [
            ("Vec<u8>", cost_of_failing::<Vec<u8>>("Vec<u8>", &form)),
            ("Option", cost_of_failing::<Option<Vec<u8>>>("Option", &some)),
            ("struct", cost_of_failing::<Read>("struct", &read)),
            ("enum", cost_of_failing::<Item>("enum", &some)),
        ] {
            // Room for the three bytes that are there and for the text of the error.
            assert!(asked <= 256, "{what} that claims {claimed:?} asked for {asked} bytes");
        }
    }
    // Also with a megabyte behind it.
    let form = [&[0xff, 0xff, 0xff, 0xff][..], &content(1 << 20)].concat();
    let asked = cost_of_failing::<Vec<u8>>("Vec<u8>", &form);
    assert!(asked <= 256, "asked for {asked} bytes");
}

#[test]
#[ignore = "a measurement, not a check"]
fn how_long_a_byte_takes() {
    let read = content(240 * 1024);
    let per = |n: usize, f: &mut dyn FnMut()| {
        let t = std::time::Instant::now();
        for _ in 0..n {
            f();
        }
        t.elapsed().as_secs_f64() / n as f64
    };
    let form = read.to_bytes();
    let enc = per(40, &mut || {
        drop(std::hint::black_box(std::hint::black_box(&read).to_bytes()))
    });
    let dec = per(40, &mut || {
        drop(std::hint::black_box(Vec::<u8>::from_bytes(std::hint::black_box(&form))))
    });
    let ns = |s: f64| s * 1e9 / read.len() as f64;
    println!(
        "a read of 240 KiB: encode {:.3} ms ({:.3} ns a byte), decode {:.3} ms ({:.3} ns a byte)",
        enc * 1e3,
        ns(enc),
        dec * 1e3,
        ns(dec)
    );
}
