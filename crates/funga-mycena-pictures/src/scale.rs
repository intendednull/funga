//! Rescales straight-RGBA pixels with a separable 3-lobe Lanczos filter.
//!
//! Processes row by row so only the active filter window is held beside the input and output
//! buffers. Channels are weighted by alpha before filtering so transparent pixels never bleed
//! colour into opaque edges.

use crate::{BROKEN, Pixels, TOO_LONG};
use std::collections::VecDeque;

/// Source span and normalised weights for one output column or row.
struct Part {
    from: usize,
    shares: Vec<f32>,
}

fn lanczos(x: f64) -> f64 {
    let sinc = |x: f64| {
        if x == 0.0 {
            1.0
        } else {
            (x * std::f64::consts::PI).sin() / (x * std::f64::consts::PI)
        }
    };
    if x.abs() < 3.0 { sinc(x) * sinc(x / 3.0) } else { 0.0 }
}

fn parts(from: u32, to: u32) -> Vec<Part> {
    let ratio = f64::from(from) / f64::from(to);
    // Never narrower than one source pixel.
    let wide = ratio.max(1.0);
    let (count, last) = (from as usize, from.saturating_sub(1) as usize);
    (0..to)
        .map(|at| {
            let middle = (f64::from(at) + 0.5) * ratio;
            let first = ((middle - 3.0 * wide).floor().max(0.0) as usize).min(last);
            let end = ((middle + 3.0 * wide).ceil().max(0.0) as usize).clamp(first + 1, count);
            let shares: Vec<f64> = (first..end)
                .map(|n| lanczos((n as f64 + 0.5 - middle) / wide))
                .collect();
            let all: f64 = shares.iter().sum();
            Part {
                from: first,
                shares: shares.into_iter().map(|share| (share / all) as f32).collect(),
            }
        })
        .collect()
}

/// Rescale `seen` to `width` by `height` pixels (each at least `1`).
///
/// The deadline `until_ns` (against [`funga_stroma::now_ns`]) is checked cooperatively before
/// allocating weight tables or output buffers and before each output row.
pub fn scale_to(seen: &Pixels, width: u32, height: u32, until_ns: u64) -> Result<Pixels, String> {
    if seen.width == 0 || seen.height == 0 || width == 0 || height == 0 {
        return Err(BROKEN.to_owned());
    }
    let expected = (seen.width as usize)
        .checked_mul(seen.height as usize)
        .and_then(|n| n.checked_mul(4))
        .ok_or_else(|| BROKEN.to_owned())?;
    if seen.rgba.len() != expected {
        return Err(BROKEN.to_owned());
    }
    let out_bytes = (width as usize)
        .checked_mul(height as usize)
        .and_then(|n| n.checked_mul(4))
        .ok_or_else(|| BROKEN.to_owned())?;
    if funga_stroma::now_ns() > until_ns {
        return Err(TOO_LONG.to_owned());
    }
    let (across, down) = (parts(seen.width, width), parts(seen.height, height));
    let mut sources = seen.rgba.chunks_exact(seen.width as usize * 4);
    let mut rgba = Vec::with_capacity(out_bytes);
    // Source rows already narrowed to `width`; the front row has index `at`.
    let (mut held, mut at): (VecDeque<Vec<[f32; 4]>>, usize) = (VecDeque::new(), 0);
    for part in &down {
        if funga_stroma::now_ns() > until_ns {
            return Err(TOO_LONG.to_owned());
        }
        while at < part.from {
            if held.pop_front().is_none() {
                sources.next();
            }
            at += 1;
        }
        while held.len() < part.shares.len() {
            held.push_back(narrower(sources.next().ok_or(BROKEN)?, &across));
        }
        for x in 0..across.len() {
            let mut sum = [0.0_f32; 4];
            for (row, share) in held.iter().zip(&part.shares) {
                add(&mut sum, row.get(x).ok_or(BROKEN)?, *share);
            }
            let [r, g, b, a] = sum;
            let whole = |c: f32| c.round().clamp(0.0, 255.0) as u8;
            let colour = |c: f32| if a > 0.0 { whole(c * 255.0 / a) } else { 0 };
            rgba.extend([colour(r), colour(g), colour(b), whole(a)]);
        }
    }
    Ok(Pixels { width, height, rgba })
}

fn add(sum: &mut [f32; 4], pixel: &[f32; 4], share: f32) {
    for (sum, value) in sum.iter_mut().zip(pixel) {
        *sum += value * share;
    }
}

fn narrower(row: &[u8], across: &[Part]) -> Vec<[f32; 4]> {
    let weighed: Vec<[f32; 4]> = row
        .as_chunks::<4>()
        .0
        .iter()
        .map(|&[r, g, b, a]| {
            let a = f32::from(a);
            [
                f32::from(r) * a / 255.0,
                f32::from(g) * a / 255.0,
                f32::from(b) * a / 255.0,
                a,
            ]
        })
        .collect();
    across
        .iter()
        .map(|part| {
            let mut sum = [0.0_f32; 4];
            for (pixel, share) in weighed.iter().skip(part.from).zip(&part.shares) {
                add(&mut sum, pixel, *share);
            }
            sum
        })
        .collect()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn transparent_pixels_do_not_bleed_into_opaque_edges() {
        let mut rgba = Vec::with_capacity(120 * 4 * 4);
        for _ in 0..4 {
            for x in 0..120 {
                if x < 60 {
                    rgba.extend_from_slice(&[255, 255, 255, 255]);
                } else {
                    rgba.extend_from_slice(&[0, 0, 0, 0]);
                }
            }
        }
        let src = Pixels {
            width: 120,
            height: 4,
            rgba,
        };
        let scaled = scale_to(&src, 60, 2, u64::MAX).unwrap();
        assert_eq!((scaled.width, scaled.height), (60, 2));
        for px in scaled.rgba.as_chunks::<4>().0 {
            assert!(matches!(px, [_, _, _, 0] | [255, 255, 255, _]), "{px:?}");
        }
    }

    #[test]
    fn expired_deadline_and_zero_dimensions_are_rejected() {
        let src = Pixels {
            width: 8,
            height: 8,
            rgba: vec![255; 8 * 8 * 4],
        };
        assert_eq!(scale_to(&src, 4, 4, 0).err().as_deref(), Some(TOO_LONG));
        assert_eq!(scale_to(&src, 0, 4, u64::MAX).err().as_deref(), Some(BROKEN));
    }
}
