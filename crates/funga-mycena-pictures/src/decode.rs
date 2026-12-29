//! From a file to pixels, in steps where the format allows it.

use crate::{Limits, Pixels};
use std::io::Cursor;
use std::panic::{AssertUnwindSafe, catch_unwind};

mod kinds;

/// Bytes that a decoder may take beside the pixels.
const MAX_SCRATCH: usize = 32 * 1024 * 1024;

const UNKNOWN: &str = "This kind of picture cannot be shown";
const EMPTY: &str = "The picture is empty";
pub(crate) const BROKEN: &str = "The picture is damaged";
pub(crate) const TOO_LONG: &str = "The picture takes too long to read";

type Res<T> = Result<T, String>;

/// Whether this was said of a file that is broken, and not of one that is only too large or of another kind.
pub fn is_damage(why: &str) -> bool {
    why == BROKEN || why == EMPTY
}

/// A picture that is being decoded.
pub struct Decoding {
    way: Way,
    until_ns: u64,
}

enum Way {
    Png(Box<Png>),
    Jpeg(Box<kinds::Jpeg>),
    WebP(Box<kinds::WebP>),
    Gif(Box<kinds::Gif>),
}

struct Png {
    reader: png::Reader<Cursor<Vec<u8>>>,
    /// Channels of a row as it comes.
    channels: usize,
    is_interlaced: bool,
    pixels: Pixels,
    row: usize,
}

/// Whether a picture of this size is taken at all, before there is memory for it. Returns its bytes.
fn allowed(limits: Limits, width: u32, height: u32) -> Res<usize> {
    if width == 0 || height == 0 {
        return Err(BROKEN.to_owned());
    }
    if width > limits.side || height > limits.side || u64::from(width) * u64::from(height) > limits.pixels {
        return Err(format!("The picture is too large to show: {width} × {height}"));
    }
    (width as usize)
        .checked_mul(height as usize)
        .and_then(|n| n.checked_mul(4))
        .ok_or_else(|| BROKEN.to_owned())
}

/// Nothing that a decoder does ends more than its own picture. Checks `until_ns` before running
/// and treats any failure after `until_ns` as a deadline overrun.
fn guarded<T>(until_ns: u64, act: impl FnOnce() -> Res<T>) -> Res<T> {
    if funga_stroma::now_ns() > until_ns {
        return Err(TOO_LONG.to_owned());
    }
    let done = catch_unwind(AssertUnwindSafe(act)).unwrap_or_else(|_| Err(BROKEN.to_owned()));
    if done.is_err() && funga_stroma::now_ns() > until_ns {
        Err(TOO_LONG.to_owned())
    } else {
        done
    }
}

impl Decoding {
    /// Read the header. The kind goes by the first bytes. Deadlines are cooperative: `until_ns`
    /// (against [`funga_stroma::now_ns`]) is checked at entry, between decode steps, and on
    /// underlying stream reads where the format decoder reads incrementally.
    pub fn begin(bytes: Vec<u8>, limits: Limits, until_ns: u64) -> Res<Self> {
        guarded(until_ns, || {
            let way = match bytes.as_slice() {
                [0x89, b'P', b'N', b'G', ..] => Way::Png(Box::new(Png::begin(bytes, limits)?)),
                [0xff, 0xd8, 0xff, ..] => Way::Jpeg(Box::new(kinds::Jpeg::begin(bytes, limits, until_ns)?)),
                [b'R', b'I', b'F', b'F', _, _, _, _, b'W', b'E', b'B', b'P', ..] => {
                    Way::WebP(Box::new(kinds::WebP::begin(bytes, limits, until_ns)?))
                }
                [b'G', b'I', b'F', b'8', ..] => Way::Gif(Box::new(kinds::Gif::begin(bytes, limits, until_ns)?)),
                [] => return Err(EMPTY.to_owned()),
                _ => return Err(UNKNOWN.to_owned()),
            };
            Ok(Self { way, until_ns })
        })
    }

    /// All of it at once, for who has the time.
    pub fn whole(mut self) -> Res<Pixels> {
        loop {
            // Small enough that the time is looked at.
            if let Some(pixels) = self.step(1 << 20)? {
                return Ok(pixels);
            }
            if funga_stroma::now_ns() > self.until_ns {
                return Err(TOO_LONG.to_owned());
            }
        }
    }

    /// About so many pixels more (for PNG, JPEG, and GIF; WebP decodes the whole image in one
    /// step while checking `until_ns` on reader reads). `Some`: that was all.
    pub fn step(&mut self, pixels: usize) -> Res<Option<Pixels>> {
        let until_ns = self.until_ns;
        guarded(until_ns, || match &mut self.way {
            Way::Png(png) => png.step(pixels, until_ns),
            Way::Jpeg(jpeg) => jpeg.step(pixels),
            Way::WebP(webp) => webp.step(),
            Way::Gif(gif) => gif.step(pixels),
        })
    }
}

/// How large the picture is that is in this file, as it is stored; nothing of it is decoded, and nothing refused for its size.
pub fn size_of(bytes: &[u8], until_ns: u64) -> Res<(u32, u32)> {
    guarded(until_ns, || match bytes {
        // The first part of every PNG has them at this place.
        [0x89, b'P', b'N', b'G', rest @ ..] => match rest.get(4..20) {
            Some(&[_, _, _, _, b'I', b'H', b'D', b'R', a, b, c, d, e, f, g, h]) => {
                Ok((u32::from_be_bytes([a, b, c, d]), u32::from_be_bytes([e, f, g, h])))
            }
            _ => Err(BROKEN.to_owned()),
        },
        [0xff, 0xd8, 0xff, ..] => kinds::Jpeg::size_of(bytes, until_ns),
        [b'R', b'I', b'F', b'F', _, _, _, _, b'W', b'E', b'B', b'P', ..] => kinds::WebP::size_of(bytes, until_ns),
        [b'G', b'I', b'F', b'8', _, _, a, b, c, d, ..] => {
            Ok((u16::from_le_bytes([*a, *b]).into(), u16::from_le_bytes([*c, *d]).into()))
        }
        _ => Err(UNKNOWN.to_owned()),
    })
    .and_then(|(width, height)| {
        if width == 0 || height == 0 {
            Err(BROKEN.to_owned())
        } else {
            Ok((width, height))
        }
    })
}

impl Pixels {
    fn take(&mut self) -> Self {
        std::mem::replace(
            self,
            Self {
                width: 0,
                height: 0,
                rgba: Vec::new(),
            },
        )
    }
}

impl Png {
    fn begin(bytes: Vec<u8>, limits: Limits) -> Res<Self> {
        let broken = |_| BROKEN.to_owned();
        let mut decoder = png::Decoder::new_with_limits(Cursor::new(bytes), png::Limits { bytes: MAX_SCRATCH });
        decoder.set_transformations(png::Transformations::EXPAND | png::Transformations::STRIP_16);
        decoder.set_ignore_text_chunk(true);
        decoder.set_ignore_iccp_chunk(true);
        let info = decoder.read_header_info().map_err(broken)?;
        let (width, height) = (info.width, info.height);
        let bytes = allowed(limits, width, height)?;
        let reader = decoder.read_info().map_err(broken)?;
        let (color, _) = reader.output_color_type();
        let is_interlaced = reader.info().interlaced;
        let pixels = Pixels {
            width,
            height,
            rgba: vec![0; bytes],
        };
        Ok(Self {
            channels: color.samples(),
            reader,
            is_interlaced,
            pixels,
            row: 0,
        })
    }

    fn step(&mut self, pixels: usize, until_ns: u64) -> Res<Option<Pixels>> {
        let mut left = pixels.max(1);
        while left > 0 {
            if funga_stroma::now_ns() > until_ns {
                return Err(TOO_LONG.to_owned());
            }
            let row = self.reader.next_interlaced_row().map_err(|_| BROKEN.to_owned())?;
            let Some(row) = row else {
                if !self.is_interlaced && self.row != self.pixels.height as usize {
                    return Err(BROKEN.to_owned());
                }
                return Ok(Some(self.pixels.take()));
            };
            let wide = row_to_rgba(row.data(), self.channels);
            left = left.saturating_sub(wide.len() / 4 + 1);
            let stride = self.pixels.width as usize * 4;
            if let png::InterlaceInfo::Adam7(info) = row.interlace() {
                png::expand_interlaced_row(&mut self.pixels.rgba, stride, &wide, info, 32);
            } else {
                let to = self.pixels.rgba.get_mut(self.row * stride..(self.row + 1) * stride);
                match to.filter(|to| to.len() == wide.len()) {
                    Some(to) => to.copy_from_slice(&wide),
                    None => return Err(BROKEN.to_owned()),
                }
                self.row += 1;
            }
        }
        Ok(None)
    }
}

/// Grey, grey with a share, RGB, or RGBA.
fn row_to_rgba(row: &[u8], channels: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(row.len() / channels.max(1) * 4);
    for pixel in row.chunks_exact(channels.max(1)) {
        out.extend(match *pixel {
            [g] => [g, g, g, 255],
            [g, a] => [g, g, g, a],
            [r, g, b] => [r, g, b, 255],
            [r, g, b, a] => [r, g, b, a],
            _ => [0; 4],
        });
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]
mod tests {
    use super::*;

    /// Those of the program that shows pictures.
    const LIMITS: Limits = Limits {
        side: 8_192,
        pixels: 16_000_000,
    };

    fn png(width: u32, height: u32, color: png::ColorType, data: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut encoder = png::Encoder::new(&mut out, width, height);
        encoder.set_color(color);
        encoder.set_depth(png::BitDepth::Eight);
        let mut writer = encoder.write_header().unwrap();
        writer.write_image_data(data).unwrap();
        writer.finish().unwrap();
        out
    }

    fn all(bytes: Vec<u8>, at_once: usize) -> Res<(Pixels, usize)> {
        let mut decoding = Decoding::begin(bytes, LIMITS, funga_stroma::now_ns() + 60_000_000_000)?;
        for steps in 1.. {
            if let Some(done) = decoding.step(at_once)? {
                return Ok((done, steps));
            }
        }
        panic!("it never ends")
    }

    /// Say another size than there is, with a checksum that is right.
    fn lying(mut file: Vec<u8>, width: u32, height: u32) -> Vec<u8> {
        file[16..20].copy_from_slice(&width.to_be_bytes());
        file[20..24].copy_from_slice(&height.to_be_bytes());
        let mut crc = !0_u32;
        for b in &file[12..29] {
            crc ^= u32::from(*b);
            for _ in 0..8 {
                crc = if crc & 1 == 1 {
                    (crc >> 1) ^ 0xedb8_8320
                } else {
                    crc >> 1
                };
            }
        }
        file[29..33].copy_from_slice(&(!crc).to_be_bytes());
        file
    }

    #[test]
    fn every_kind_of_png_becomes_rgba_in_steps() {
        let (w, h) = (37_u32, 23_u32);
        for (color, channels) in [
            (png::ColorType::Grayscale, 1),
            (png::ColorType::GrayscaleAlpha, 2),
            (png::ColorType::Rgb, 3),
            (png::ColorType::Rgba, 4),
        ] {
            let data: Vec<u8> = (0..(w * h) as usize * channels).map(|i| (i * 7 % 251) as u8).collect();
            let (pixels, steps) = all(png(w, h, color, &data), 100).unwrap();
            assert!(steps > 5, "{steps}");
            assert_eq!((pixels.width, pixels.height), (w, h));
            assert_eq!(pixels.rgba, row_to_rgba(&data, channels), "{color:?}");
        }
    }

    #[test]
    fn hostile_files_are_refused_and_take_no_memory() {
        let good = png(8, 8, png::ColorType::Rgba, &[9; 256]);
        let why = |bytes: Vec<u8>| all(bytes, 1_000).unwrap_err();
        assert_eq!(why(Vec::new()), "The picture is empty");
        assert_eq!(
            why(lying(good.clone(), 60_000, 60_000)),
            "The picture is too large to show: 60000 × 60000"
        );
        assert_eq!(
            why(lying(good.clone(), 8_000, 8_000)),
            "The picture is too large to show: 8000 × 8000"
        );
        assert_eq!(why(lying(good.clone(), 0, 8)), BROKEN);
        assert_eq!(why(lying(good.clone(), 8, 4_000)), BROKEN, "it says more than there is");
        assert_eq!(why(lying(good.clone(), 4_000, 8)), BROKEN);
        for cut in [4, 20, 33, 40, good.len() - 20] {
            assert_eq!(why(good[..cut].to_vec()), BROKEN, "cut at {cut}");
        }
        assert_eq!(why(b"GIF89a, or so it says".to_vec()), BROKEN);
        assert_eq!(why(b"plain words".to_vec()), UNKNOWN);
        // Any one byte another one: a picture or a reason, and never more.
        for at in 0..good.len() {
            let mut bad = good.clone();
            bad[at] ^= 0x55;
            let _ = all(bad, 1_000);
        }
    }

    #[test]
    fn a_decoder_that_panics_is_one_refused_picture() {
        assert_eq!(guarded::<()>(u64::MAX, || panic!("on purpose")), Err(BROKEN.to_owned()));
    }

    fn file(name: &str) -> Vec<u8> {
        std::fs::read(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/pictures")
                .join(name),
        )
        .unwrap()
    }

    const KINDS: [&str; 12] = [
        "baseline.jpg",
        "progressive.jpg",
        "grey.jpg",
        "cmyk.jpg",
        "turned.jpg",
        "lossy.webp",
        "lossless.webp",
        "alpha.webp",
        "moving.webp",
        "still.gif",
        "interlaced.gif",
        "moving.gif",
    ];

    /// Two halves, red and blue, or what the name says of them.
    #[test]
    fn the_other_kinds_become_the_same_pixels() {
        let (red, blue, none) = ([200, 10, 20, 255], [10, 20, 200, 255], [0, 0, 0, 0]);
        let near = |a: &[u8], b: [u8; 4]| (a[3] == 0 && b[3] == 0) || a.iter().zip(b).all(|(a, b)| a.abs_diff(b) <= 12);
        for name in KINDS {
            let (p, _) = all(file(name), 100).unwrap_or_else(|e| panic!("{name}: {e}"));
            let size = if name == "turned.jpg" { (24, 40) } else { (40, 24) };
            assert_eq!((p.width, p.height), size, "{name}");
            assert_eq!(p.rgba.len(), 40 * 24 * 4);
            let at = |x: u32, y: u32| &p.rgba[((y * p.width + x) * 4) as usize..][..4];
            let (first, second) = match name {
                "grey.jpg" => ([51, 51, 51, 255], [31, 31, 31, 255]),
                // Mixed for printing and back, without a profile.
                "cmyk.jpg" => (red, blue),
                "alpha.webp" | "still.gif" => (red, none),
                "moving.webp" | "moving.gif" => (red, red),
                _ => (red, blue),
            };
            for i in 0..size.1 {
                let is_below = matches!(name, "turned.jpg" | "interlaced.gif");
                let (a, b) = if is_below {
                    (at(size.0 / 2, i * 2 / 5), at(size.0 / 2, size.1 - 1 - i * 2 / 5))
                } else {
                    (at(i / 2, i), at(39 - i / 2, i))
                };
                assert!(near(a, first) && near(b, second), "{name} row {i}: {a:?} {b:?}");
            }
        }
    }

    #[test]
    fn the_size_is_known_without_decoding() {
        let until = funga_stroma::now_ns() + 60_000_000_000;
        for name in KINDS {
            // `turned.jpg` lies on its side in the file.
            assert_eq!(size_of(&file(name), until), Ok((40, 24)), "{name}");
            assert!(
                size_of(&file(name)[..12], until).is_err() || name.ends_with(".gif"),
                "{name}"
            );
        }
        let small = png(8, 8, png::ColorType::Rgba, &[9; 256]);
        assert_eq!(size_of(&small, until), Ok((8, 8)));
        assert_eq!(
            size_of(&lying(small.clone(), 60_000, 50_000), until),
            Ok((60_000, 50_000))
        );
        assert_eq!(size_of(&lying(small, 0, 8), until), Err(BROKEN.into()));
        assert_eq!(size_of(b"plain words", until), Err(UNKNOWN.into()));
    }

    #[test]
    fn the_eight_ways_to_hold_a_camera() {
        // 1 2 3 / 4 5 6, as each of them stores it.
        let stored: [(u32, &[u8]); 8] = [
            (3, &[1, 2, 3, 4, 5, 6]),
            (3, &[3, 2, 1, 6, 5, 4]),
            (3, &[6, 5, 4, 3, 2, 1]),
            (3, &[4, 5, 6, 1, 2, 3]),
            (2, &[1, 4, 2, 5, 3, 6]),
            (2, &[3, 6, 2, 5, 1, 4]),
            (2, &[6, 3, 5, 2, 4, 1]),
            (2, &[4, 1, 5, 2, 6, 3]),
        ];
        for (held, (width, stored)) in (1..).zip(stored) {
            let rgba = stored.iter().flat_map(|n| [*n; 4]).collect();
            let seen = kinds::turned(
                Pixels {
                    width,
                    height: 6 / width,
                    rgba,
                },
                held,
            );
            assert_eq!((seen.width, seen.height), (3, 2), "{held}");
            let shown: Vec<u8> = seen.rgba.chunks(4).map(|p| p[0]).collect();
            assert_eq!(shown, [1, 2, 3, 4, 5, 6], "{held}");
        }
    }

    #[test]
    fn hostile_files_of_the_other_kinds() {
        for name in KINDS {
            let good = file(name);
            for cut in [12, good.len() / 3, good.len() / 2, good.len() * 3 / 4] {
                let _ = all(good[..cut].to_vec(), 1_000);
            }
            assert_eq!(
                all(good[..good.len() / 3].to_vec(), 1_000).unwrap_err(),
                BROKEN,
                "{name} broken off"
            );
            for at in 0..good.len() {
                for flip in [0x55, 0xff, 0x01] {
                    let mut bad = good.clone();
                    bad[at] ^= flip;
                    if let Ok((p, _)) = all(bad, 1_000) {
                        assert!(u64::from(p.width) * u64::from(p.height) <= LIMITS.pixels);
                        assert_eq!(p.rgba.len(), (p.width * p.height * 4) as usize);
                    }
                }
            }
        }
        let find = |file: &[u8], what: &[u8]| file.windows(what.len()).position(|w| w == what).unwrap();
        let says = |name: &str, at: usize, bytes: &[u8]| {
            let mut bad = file(name);
            bad[at..at + bytes.len()].copy_from_slice(bytes);
            all(bad, 1_000).unwrap_err()
        };
        let large = "The picture is too large to show: ";
        for (name, frame) in [("baseline.jpg", [0xff, 0xc0]), ("progressive.jpg", [0xff, 0xc2])] {
            let at = find(&file(name), &frame) + 5;
            assert_eq!(
                says(name, at, &[0xea, 0x60, 0xea, 0x60]),
                format!("{large}60000 × 60000")
            );
        }
        assert_eq!(
            says("still.gif", 6, &[0x60, 0xea, 0x60, 0xea]),
            format!("{large}60000 × 60000")
        );
        // A small whole with a part that says it is large.
        for name in ["lossy.webp", "alpha.webp", "moving.webp"] {
            let bytes = file(name);
            let Some(at) = bytes.windows(4).position(|w| w == b"VP8 ") else {
                continue;
            };
            assert_eq!(
                says(name, at + 14, &[0xff, 0x3f, 0xff, 0x3f]),
                format!("{large}16383 × 16383"),
                "{name}"
            );
        }
    }

    #[test]
    fn a_picture_that_takes_too_long_is_refused() {
        for name in KINDS {
            let got = Decoding::begin(file(name), LIMITS, 0).and_then(|mut d| d.step(1_000_000));
            assert_eq!(got.err().as_deref(), Some(TOO_LONG), "{name}");
        }
        let tiny_png = png(1, 1, png::ColorType::Rgba, &[255, 255, 255, 255]);
        let limits = Limits { side: 1, pixels: 1 };
        assert!(
            Decoding::begin(tiny_png.clone(), limits, u64::MAX)
                .and_then(|d| d.whole())
                .is_ok()
        );
        assert_eq!(
            Decoding::begin(tiny_png, limits, 0)
                .and_then(|d| d.whole())
                .err()
                .as_deref(),
            Some(TOO_LONG)
        );
    }
}
