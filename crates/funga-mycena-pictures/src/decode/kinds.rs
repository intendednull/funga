//! JPEG, WebP and GIF. The first and the last come in steps; a WebP comes in one, which only its reader can end.

use super::{BROKEN, MAX_SCRATCH, Res, TOO_LONG, allowed, row_to_rgba};
use crate::{Limits, Pixels};
use std::io::{BufRead, Cursor, Error, Read, Result as Io, Seek, SeekFrom};
use std::num::NonZeroU64;
use zune_jpeg::zune_core::colorspace::ColorSpace;
use zune_jpeg::zune_core::options::DecoderOptions;
use zune_jpeg::{JpegDecoder, ScanlineReadStatus};

/// Passes over a progressive picture; what programs write has about ten.
const MAX_SCANS: usize = 64;
/// Rows of the largest unit that a JPEG is made of.
const STRIPE: usize = 64;

/// A file that can be read until a certain time.
pub(super) struct Timed {
    file: Cursor<Vec<u8>>,
    until_ns: u64,
}

impl Timed {
    fn check(&self) -> Io<()> {
        if funga_stroma::now_ns() > self.until_ns {
            Err(Error::other(TOO_LONG))
        } else {
            Ok(())
        }
    }
}

impl Read for Timed {
    fn read(&mut self, to: &mut [u8]) -> Io<usize> {
        self.check()?;
        self.file.read(to)
    }
}

impl BufRead for Timed {
    /// A little at a time, so that the time is looked at while a large file is read.
    fn fill_buf(&mut self) -> Io<&[u8]> {
        self.check()?;
        let all = self.file.fill_buf()?;
        Ok(all.get(..4_096).unwrap_or(all))
    }

    fn consume(&mut self, n: usize) {
        self.file.consume(n);
    }
}

impl Seek for Timed {
    fn seek(&mut self, to: SeekFrom) -> Io<u64> {
        self.file.seek(to)
    }
}

pub(super) struct Jpeg {
    decoder: JpegDecoder<Cursor<Vec<u8>>>,
    pixels: Pixels,
    row: usize,
    /// How it was held when it was taken (Exif), 1 to 8.
    held: u8,
}

fn broken<E>(_: E) -> String {
    BROKEN.to_owned()
}

impl Jpeg {
    pub fn begin(bytes: Vec<u8>, limits: Limits, until_ns: u64) -> Res<Self> {
        let options = DecoderOptions::default()
            .set_max_width(usize::from(u16::MAX))
            .set_max_height(usize::from(u16::MAX))
            .jpeg_set_max_scans(MAX_SCANS)
            .jpeg_set_out_colorspace(ColorSpace::RGBA);
        let mut decoder = JpegDecoder::new_with_options(Cursor::new(bytes), options);
        decoder.set_cancel(move || funga_stroma::now_ns() > until_ns);
        decoder.decode_headers().map_err(broken)?;
        let (width, height) = stored(&decoder)?;
        let bytes = allowed(limits, width, height)?;
        let held = decoder.exif().and_then(|e| orientation(e)).unwrap_or(1);
        Ok(Self {
            decoder,
            pixels: Pixels {
                width,
                height,
                rgba: vec![0; bytes],
            },
            row: 0,
            held,
        })
    }

    pub fn size_of(bytes: &[u8], until_ns: u64) -> Res<(u32, u32)> {
        let options = DecoderOptions::default()
            .set_max_width(usize::from(u16::MAX))
            .set_max_height(usize::from(u16::MAX));
        let mut decoder = JpegDecoder::new_with_options(Cursor::new(bytes), options);
        decoder.set_cancel(move || funga_stroma::now_ns() > until_ns);
        decoder.decode_headers().map_err(broken)?;
        stored(&decoder)
    }

    pub fn step(&mut self, pixels: usize) -> Res<Option<Pixels>> {
        let stride = self.pixels.width as usize * 4;
        let upto = self
            .row
            .saturating_add((pixels / self.pixels.width.max(1) as usize).max(STRIPE));
        while self.row < upto {
            let to = self.pixels.rgba.get_mut(self.row * stride..).unwrap_or_default();
            let room = to.len().min(stride * STRIPE);
            let to = to.get_mut(..room).unwrap_or_default();
            if to.is_empty() {
                return Ok(Some(turned(self.pixels.take(), self.held)));
            }
            match self
                .decoder
                .scanline_output()
                .read_scanlines(to, stride)
                .map_err(broken)?
            {
                ScanlineReadStatus::RowsProcessed { rows } if rows > 0 => self.row += rows,
                _ => return Err(BROKEN.to_owned()),
            }
        }
        Ok(None)
    }
}

fn stored<T: zune_jpeg::zune_core::bytestream::ZByteReaderTrait>(decoder: &JpegDecoder<T>) -> Res<(u32, u32)> {
    Ok(decoder
        .info()
        .map(|i| (u32::from(i.width), u32::from(i.height)))
        .ok_or(BROKEN)?)
}

/// Tag 0x0112 of the first directory.
fn orientation(exif: &[u8]) -> Option<u8> {
    let exif = exif.strip_prefix(b"Exif\0\0").unwrap_or(exif);
    let is_little = match exif.get(..4)? {
        b"II*\0" => true,
        b"MM\0*" => false,
        _ => return None,
    };
    let number = |at: usize, len: usize| {
        let bytes = exif.get(at..at.checked_add(len)?)?;
        let add = |n: usize, b: &u8| n << 8 | usize::from(*b);
        Some(if is_little {
            bytes.iter().rev().fold(0, add)
        } else {
            bytes.iter().fold(0, add)
        })
    };
    let dir = number(4, 4)?;
    let count = number(dir, 2)?;
    let entry = (0..count)
        .map(|i| dir + 2 + i * 12)
        .take_while(|at| at + 12 <= exif.len())
        .find(|at| number(*at, 2) == Some(0x112))?;
    number(entry + 8, 2)
        .and_then(|n| u8::try_from(n).ok())
        .filter(|n| (1..=8).contains(n))
}

/// As it was seen, from how it was held.
pub(super) fn turned(from: Pixels, held: u8) -> Pixels {
    if held <= 1 {
        return from;
    }
    let (w, h) = (from.width as usize, from.height as usize);
    let lies = held >= 5;
    let (width, height) = if lies { (h, w) } else { (w, h) };
    let mut rgba = Vec::with_capacity(from.rgba.len());
    for y in 0..height {
        for x in 0..width {
            let (u, v) = match held {
                2 => (w - 1 - x, y),
                3 => (w - 1 - x, h - 1 - y),
                4 => (x, h - 1 - y),
                5 => (y, x),
                6 => (y, h - 1 - x),
                7 => (w - 1 - y, h - 1 - x),
                _ => (w - 1 - y, x),
            };
            let at = (v * w + u) * 4;
            rgba.extend_from_slice(from.rgba.get(at..at + 4).unwrap_or(&[0; 4]));
        }
    }
    let (width, height) = if lies {
        (from.height, from.width)
    } else {
        (from.width, from.height)
    };
    Pixels { width, height, rgba }
}

pub(super) struct WebP {
    decoder: image_webp::WebPDecoder<Timed>,
    size: (u32, u32),
    bytes: usize,
}

impl WebP {
    pub fn begin(bytes: Vec<u8>, limits: Limits, until_ns: u64) -> Res<Self> {
        // The decoder takes memory for what a part says of itself, before it compares that with the whole.
        for (w, h) in webp_parts(&bytes) {
            allowed(limits, w, h)?;
        }
        let file = Timed {
            file: Cursor::new(bytes),
            until_ns,
        };
        let mut decoder = image_webp::WebPDecoder::new(file).map_err(broken)?;
        decoder.set_memory_limit(MAX_SCRATCH);
        let size = decoder.dimensions();
        Ok(Self {
            bytes: allowed(limits, size.0, size.1)?,
            decoder,
            size,
        })
    }

    pub fn size_of(bytes: &[u8], until_ns: u64) -> Res<(u32, u32)> {
        // What is before a lossy part is not much, and the reader takes no memory for a picture before it reads one.
        let file = Timed {
            file: Cursor::new(bytes.to_vec()),
            until_ns,
        };
        Ok(image_webp::WebPDecoder::new(file).map_err(broken)?.dimensions())
    }

    /// Decodes the full WebP image in one call; `until_ns` is enforced cooperatively on reader reads.
    pub fn step(&mut self) -> Res<Option<Pixels>> {
        let has_alpha = self.decoder.has_alpha();
        let mut out = vec![0; if has_alpha { self.bytes } else { self.bytes / 4 * 3 }];
        self.decoder.read_image(&mut out).map_err(broken)?;
        let rgba = if has_alpha { out } else { row_to_rgba(&out, 3) };
        Ok(Some(Pixels {
            width: self.size.0,
            height: self.size.1,
            rgba,
        }))
    }
}

/// What each lossy part says of its size: those of the file, and those of its frames.
fn webp_parts(file: &[u8]) -> Vec<(u32, u32)> {
    let mut out = Vec::new();
    let mut at = 12_usize;
    while let Some(head) = file.get(at..at.saturating_add(8)) {
        let (Some(name), Some(&[a, b, c, d])) = (head.get(..4), head.get(4..)) else {
            break;
        };
        let len = u32::from_le_bytes([a, b, c, d]) as usize;
        let data = at + 8;
        if name == b"ANMF" {
            // Its parts begin after what is said of the frame.
            at = data + 16;
            continue;
        }
        if let (b"VP8 ", Some(&[w0, w1, h0, h1])) = (name, file.get(data + 6..data + 10)) {
            let side = |a, b| u32::from(u16::from_le_bytes([a, b]) & 0x3fff);
            out.push((side(w0, w1), side(h0, h1)));
        }
        at = data.saturating_add(len).saturating_add(len & 1);
    }
    out
}

/// The first frame of a GIF.
pub(super) struct Gif {
    decoder: gif::Decoder<Timed>,
    pixels: Pixels,
    /// Where the frame is, and its size.
    at: (usize, usize),
    size: (usize, usize),
    rows: Vec<usize>,
    next: usize,
}

impl Gif {
    pub fn begin(bytes: Vec<u8>, limits: Limits, until_ns: u64) -> Res<Self> {
        let mut options = gif::DecodeOptions::new();
        options.set_color_output(gif::ColorOutput::RGBA);
        options.set_memory_limit(gif::MemoryLimit::Bytes(
            NonZeroU64::new(MAX_SCRATCH as u64).ok_or(BROKEN)?,
        ));
        let mut decoder = options
            .read_info(Timed {
                file: Cursor::new(bytes),
                until_ns,
            })
            .map_err(broken)?;
        let screen = (u32::from(decoder.width()), u32::from(decoder.height()));
        let frame = decoder.next_frame_info().map_err(broken)?.ok_or(BROKEN)?;
        let side = |n: u16| usize::from(n);
        let (at, size) = (
            (side(frame.left), side(frame.top)),
            (side(frame.width), side(frame.height)),
        );
        let far = |from: u16, len: u16| u32::from(from) + u32::from(len);
        // Some files say less of the whole than their frame takes.
        let (width, height) = (
            screen.0.max(far(frame.left, frame.width)),
            screen.1.max(far(frame.top, frame.height)),
        );
        let bytes = allowed(limits, width, height)?;
        allowed(limits, size.0 as u32, size.1 as u32)?;
        let rows = if frame.interlaced {
            [(0, 8), (4, 8), (2, 4), (1, 2)]
                .iter()
                .flat_map(|(from, by)| (*from..size.1).step_by(*by))
                .collect()
        } else {
            (0..size.1).collect()
        };
        Ok(Self {
            decoder,
            pixels: Pixels {
                width,
                height,
                rgba: vec![0; bytes],
            },
            at,
            size,
            rows,
            next: 0,
        })
    }

    pub fn step(&mut self, pixels: usize) -> Res<Option<Pixels>> {
        let stride = self.pixels.width as usize * 4;
        for _ in 0..(pixels / self.size.0.max(1)).max(1) {
            let Some(row) = self.rows.get(self.next) else {
                return Ok(Some(self.pixels.take()));
            };
            let from = (self.at.1 + row) * stride + self.at.0 * 4;
            let to = self.pixels.rgba.get_mut(from..from + self.size.0 * 4).ok_or(BROKEN)?;
            if !matches!(self.decoder.fill_buffer(to), Ok(true)) {
                return Err(BROKEN.to_owned());
            }
            self.next += 1;
        }
        Ok(None)
    }
}
