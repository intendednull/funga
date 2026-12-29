//! A small square of a picture, for a list or a line of what is attached. It is made apart from the pictures that are shown, so
//! that one that is kept for its small square does not hold the memory of all its pixels.

use funga_mycena_pictures::{Decoding, Limits, Pixels, is_damage};

/// Larger ones than are shown whole: the pixels are there only while the square is made.
const LIMITS: Limits = Limits {
    side: 16_384,
    pixels: 64_000_000,
};
/// All of it together.
const LONGEST_NS: u64 = 10_000_000_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Small {
    /// A PNG, and how large the picture itself is.
    Png { png: Vec<u8>, width: u32, height: u32 },
    /// Nothing is known to be wrong with it, but it can't be shown here, and why.
    Unseen(String),
}

/// The middle of the picture as a square of `side` pixels, or smaller if the picture is. `Err`: it is damaged. It takes its time, for
/// a large one a good part of a second: never call it where something is drawn.
pub fn small(bytes: Vec<u8>, side: u32) -> Result<Small, String> {
    let until = funga_stroma::now_ns().saturating_add(LONGEST_NS);
    let pixels = match Decoding::begin(bytes, LIMITS, until).and_then(Decoding::whole) {
        Ok(pixels) => pixels,
        Err(why) if is_damage(&why) => return Err(why),
        Err(why) => return Ok(Small::Unseen(why)),
    };
    let (width, height) = (pixels.width, pixels.height);
    let square = middle(&pixels, side.max(1));
    match png_of(&square) {
        Some(png) => Ok(Small::Png { png, width, height }),
        None => Ok(Small::Unseen("The picture cannot be made smaller".to_owned())),
    }
}

/// Each pixel is the mean of those it stands for, weighted by how much of them is seen.
fn middle(p: &Pixels, side: u32) -> Pixels {
    let edge = p.width.min(p.height);
    let side = side.min(edge).max(1);
    let (left, top) = ((p.width - edge) / 2, (p.height - edge) / 2);
    // Of the source, for the place `i` of the square.
    let span = |i: u32| {
        let at = |i: u32| (u64::from(i) * u64::from(edge) / u64::from(side)) as u32;
        (at(i), at(i + 1).max(at(i) + 1))
    };
    let mut rgba = Vec::with_capacity(side as usize * side as usize * 4);
    for y in 0..side {
        let (y0, y1) = span(y);
        for x in 0..side {
            let (x0, x1) = span(x);
            let (mut sum, mut seen, mut count) = ([0u64; 3], 0u64, 0u64);
            for row in y0..y1 {
                let begin = ((top + row) as usize * p.width as usize + (left + x0) as usize) * 4;
                let run = p.rgba.get(begin..begin + (x1 - x0) as usize * 4).unwrap_or_default();
                for &[r, g, b, a] in run.as_chunks::<4>().0 {
                    let a = u64::from(a);
                    for (to, c) in sum.iter_mut().zip([r, g, b]) {
                        *to += u64::from(c) * a;
                    }
                    seen += a;
                    count += 1;
                }
            }
            let mean = |c: u64| (c / seen.max(1)) as u8;
            let [r, g, b] = sum.map(mean);
            rgba.extend([r, g, b, (seen / count.max(1)) as u8]);
        }
    }
    Pixels {
        width: side,
        height: side,
        rgba,
    }
}

fn png_of(p: &Pixels) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut encoder = png::Encoder::new(&mut out, p.width, p.height);
    encoder.set_color(png::ColorType::Rgba);
    encoder.set_depth(png::BitDepth::Eight);
    let mut writer = encoder.write_header().ok()?;
    writer.write_image_data(&p.rgba).ok()?;
    writer.finish().ok()?;
    Some(out)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn picture(width: u32, height: u32, at: impl Fn(u32, u32) -> [u8; 4]) -> Vec<u8> {
        let rgba = (0..height)
            .flat_map(|y| (0..width).map(move |x| (x, y)))
            .flat_map(|(x, y)| at(x, y))
            .collect();
        png_of(&Pixels { width, height, rgba }).unwrap()
    }

    fn seen(png: Vec<u8>) -> Pixels {
        Decoding::begin(png, LIMITS, u64::MAX).unwrap().whole().unwrap()
    }

    #[test]
    fn the_middle_of_a_wide_one() {
        // Red at both ends, green in the middle third.
        let wide = picture(300, 100, |x, _| {
            if (100..200).contains(&x) {
                [0, 200, 0, 255]
            } else {
                [255, 0, 0, 255]
            }
        });
        let Small::Png { png, width, height } = small(wide, 10).unwrap() else {
            panic!()
        };
        assert_eq!((width, height), (300, 100));
        let p = seen(png);
        assert_eq!((p.width, p.height), (10, 10));
        assert!(p.rgba.chunks(4).all(|px| px == [0, 200, 0, 255]), "{:?}", &p.rgba[..8]);
    }

    #[test]
    fn a_smaller_one_stays_and_what_is_not_seen_has_no_colour() {
        let one = picture(2, 2, |x, _| if x == 0 { [9, 9, 9, 255] } else { [255, 0, 0, 0] });
        let Small::Png { png, .. } = small(one.clone(), 96).unwrap() else {
            panic!()
        };
        assert_eq!((seen(png).width), 2);
        let Small::Png { png, .. } = small(one, 1).unwrap() else {
            panic!()
        };
        assert_eq!(seen(png).rgba, [9, 9, 9, 127]);
    }

    #[test]
    fn damage_is_told_from_what_cannot_be_shown() {
        let mut cut = picture(64, 64, |x, y| [(x * 3) as u8, (y * 5) as u8, (x * y) as u8, 255]);
        cut.truncate(cut.len() / 2);
        assert!(small(cut, 48).is_err());
        assert!(matches!(
            small(b"\0\0\0\x20ftypavif".to_vec(), 48),
            Ok(Small::Unseen(_))
        ));
        assert!(small(Vec::new(), 48).is_err());
    }
}
