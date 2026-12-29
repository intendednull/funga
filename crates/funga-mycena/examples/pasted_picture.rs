//! What a pasted picture costs beside the window: `cargo run --release -p funga-mycena --example pasted_picture -- <width> <height> <letters|photo>`.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use funga_mycena::pictures::{Small, small};
use std::time::Instant;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let number = |i: usize| args.get(i)?.parse::<u32>().ok().filter(|&n| n > 0);
    let what = args.get(2).map(String::as_str);
    let (Some(width), Some(height), Some(what @ ("letters" | "photo"))) = (number(0), number(1), what) else {
        eprintln!(
            "usage: pasted_picture <width> <height> <letters|photo>, for example: pasted_picture 1920 1080 letters"
        );
        std::process::exit(2);
    };
    let is_photo = what == "photo";
    let mut n = 1_u32;
    let mut rgba = Vec::with_capacity((width * height * 4) as usize);
    for y in 0..height {
        for x in 0..width {
            n ^= n << 13;
            n ^= n >> 17;
            n ^= n << 5;
            // Something soft with a sensor's noise in it, or rows of letters on a dark ground.
            let soft = |a: u32, b: u32| ((x * a / width + y * b / height) % 200 + n % 24) as u8;
            let is_ink = y % 20 > 5 && (x / 9 * 7919 + y / 20 * 104_729) % 5 > 1 && (x % 9 * 31 + y % 20 * 17) % 7 < 3;
            rgba.extend(match (is_photo, is_ink) {
                (true, _) => [soft(180, 90), soft(60, 170), soft(20, 120), 255],
                (_, true) => [220, 220, 210, 255],
                _ => [30, 30, 34, 255],
            });
        }
    }
    for how in [None, Some(1), Some(3)] {
        // `clipboard.rs` does it with the first level.
        let begun = Instant::now();
        let mut png = Vec::new();
        let mut encoder = png::Encoder::new(&mut png, width, height);
        encoder.set_color(png::ColorType::Rgba);
        encoder.set_depth(png::BitDepth::Eight);
        encoder.set_compression(png::Compression::Fast);
        if let Some(level) = how {
            encoder.set_deflate_compression(png::DeflateCompression::Level(level));
        }
        encoder.write_header().unwrap().write_image_data(&rgba).unwrap();
        let (made, bytes, begun) = (begun.elapsed(), png.len(), Instant::now());
        let Ok(Small::Png { png, .. }) = small(png, 96) else {
            return println!("no small square");
        };
        println!(
            "{width}x{height} {} {how:?}: a PNG of {bytes} bytes in {made:?}, its small square of {} bytes in {:?}",
            what,
            png.len(),
            begun.elapsed()
        );
    }
}
