//! Median nanoseconds per operation, excluding construction of the input.
use funga_stroma::{Codec, Message};
use std::{collections::BTreeMap, hint::black_box, time::Instant};

#[derive(Clone, Debug, PartialEq, Eq, Message)]
#[message(name = "cost/Line@1", key = (), reply = ())]
struct Line {
    n: u64,
    text: String,
}

fn median<T>(n: u32, f: impl Fn() -> T) -> u128 {
    let mut times = [0; 15];
    for sample in &mut times {
        let start = Instant::now();
        for _ in 0..n {
            black_box(f());
        }
        *sample = start.elapsed().as_nanos() / n as u128;
    }
    times.sort_unstable();
    times[7]
}

fn measure<T: Codec>(name: &str, value: T, n: u32) {
    let bytes = value.to_bytes();
    assert!(T::from_bytes(&bytes).is_ok());
    let enc = median(n, || black_box(&value).to_bytes());
    let dec = median(n, || T::from_bytes(black_box(&bytes)));
    println!("{name} ({} bytes) encode {enc} ns, decode {dec} ns", bytes.len());
}

fn main() {
    measure(
        "small",
        Line {
            n: 42,
            text: "hello".into(),
        },
        200_000,
    );
    measure("blob", vec![42u8; 240 * 1024], 2_000);
    let rows: BTreeMap<_, _> = (0..10_000u32).map(|n| (n, (n as u64, n % 2 == 0))).collect();
    measure("map", rows, 30);
}
