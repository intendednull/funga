//! The bytes on disk: frames, the header of a segment and its index.
//!
//! A frame is `len u32 | flags u8 | crc32c(len, flags, payload) u32 | payload`, little-endian. One flag says that it is the last of its
//! batch, so that a batch which a crash cut short is dropped whole.
//!
//! The other flag makes it a mark: its payload is its own offset in the file as `u64`, and it says that all before it was synced. It is
//! written after each sync, and not synced itself while the file is written to. A crash of the machine may write the pages of what was not
//! synced in any order, so whole frames after a bad one don't tell whether something durable is damaged. A mark does.
//!
//! A file that is finished, a segment or the stamps of an old generation, ends with a mark that is synced too. So nothing at its end can
//! be the rest of a write that was cut short: if it does not end with its mark, it is damaged.

use crate::checksum::crc32c;

pub(crate) const FRAME_OVERHEAD: u64 = 9;
const LAST_OF_BATCH: u8 = 1;
const MARK: u8 = 2;
pub(crate) const MARK_LEN: u64 = FRAME_OVERHEAD + 8;
/// The largest frame payload read back; anything claiming more is damage.
pub(crate) const MAX_FRAME: u64 = 64 << 20;

const SEGMENT_MAGIC: [u8; 4] = *b"FTLG";
const INDEX_MAGIC: [u8; 4] = *b"FTLI";
pub(crate) const FORMAT_VERSION: u16 = 1;
/// Fixed part of the header before the kind name, and the checksum after it.
const HEADER_FIXED: usize = 26;
pub(crate) const MAX_KIND_NAME: usize = 255;
pub(crate) const MAX_HEADER: u64 = (HEADER_FIXED + MAX_KIND_NAME + 4) as u64;

pub(crate) fn push_frame(out: &mut Vec<u8>, payload: &[u8], last_of_batch: bool) {
    push(out, payload, if last_of_batch { LAST_OF_BATCH } else { 0 });
}

/// The mark for the offset `at`, up to which the file was synced.
pub(crate) fn mark(at: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(MARK_LEN as usize);
    push(&mut out, &at.to_le_bytes(), MARK);
    out
}

/// How many bytes at the start of `rest`, which begins at the offset `at` of the file, can be what a crash left of the mark for that
/// offset: each is the mark's own or zero, for a page that was not written. It is 0 if one is neither.
pub(crate) fn torn_mark(rest: &[u8], at: u64) -> u64 {
    let mark = mark(at);
    let left = mark.iter().zip(rest);
    match left.clone().all(|(own, found)| found == own || *found == 0) {
        true => left.count() as u64,
        false => 0,
    }
}

fn push(out: &mut Vec<u8>, payload: &[u8], flags: u8) {
    let (len, flags) = ((payload.len() as u32).to_le_bytes(), [flags]);
    out.extend_from_slice(&len);
    out.extend_from_slice(&flags);
    out.extend_from_slice(&crc32c(&[&len, &flags, payload]).to_le_bytes());
    out.extend_from_slice(payload);
}

pub(crate) fn u16_at(b: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_le_bytes(b.get(at..at + 2)?.try_into().ok()?))
}
pub(crate) fn u32_at(b: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_le_bytes(b.get(at..at + 4)?.try_into().ok()?))
}
pub(crate) fn u64_at(b: &[u8], at: usize) -> Option<u64> {
    Some(u64::from_le_bytes(b.get(at..at + 8)?.try_into().ok()?))
}

/// What a scan of frames found.
#[derive(Debug, Default)]
pub(crate) struct Scan {
    /// Each frame's start offset and payload, in order, up to the first bad one. Marks are not among them.
    pub frames: Vec<(u64, std::ops::Range<usize>)>,
    /// The offset just past the last whole frame or mark.
    pub end: u64,
    /// The offset just past the last batch and the marks behind it (`start` if there is none).
    pub batch_end: u64,
    /// The offset just past the last mark (0 if there is none).
    pub marked: u64,
    /// How many of `frames` lie before `batch_end`.
    pub batch_frames: usize,
    /// Why the scan stopped before the end of the bytes, if it did, or that the last batch is not finished.
    pub stopped: Option<String>,
    /// A mark lies after the bad frame at which the scan stopped, so what is damaged was synced.
    pub was_synced: bool,
}

/// The frame at `at`: its flags and payload, or why there is none.
fn frame_at(bytes: &[u8], at: usize, origin: u64) -> Result<(u8, std::ops::Range<usize>), String> {
    let offset = origin + at as u64;
    let (Some(len), Some(&flags), Some(stored)) = (u32_at(bytes, at), bytes.get(at + 4), u32_at(bytes, at + 5)) else {
        return Err(format!("a frame header cut short at offset {offset}"));
    };
    let body = at + FRAME_OVERHEAD as usize;
    let end = body.saturating_add(len as usize);
    let payload = (u64::from(len) <= MAX_FRAME).then(|| bytes.get(body..end)).flatten();
    let Some(payload) = payload else {
        return Err(format!("a frame of {len} bytes cut short at offset {offset}"));
    };
    if crc32c(&[&len.to_le_bytes(), &[flags], payload]) != stored {
        return Err(format!("a frame failing its checksum at offset {offset}"));
    }
    if flags > MARK || (flags == MARK && u64_at(payload, 0) != Some(offset)) {
        return Err(format!("a frame that nobody writes at offset {offset}"));
    }
    Ok((flags, body..end))
}

/// Whether there is a mark anywhere after `bad`. What the bad frame says of its own length is not believed, so every offset is tried.
/// A mark names its own offset, so neither chance nor a value that holds a copy of such a file looks like one. Somebody could write a
/// value that does; that only makes damage of what a crash cut short.
fn mark_after(bytes: &[u8], bad: usize, origin: u64) -> bool {
    let mut later = bad + 1..bytes.len();
    later.any(|at| {
        bytes.get(at + 4) == Some(&MARK) && u32_at(bytes, at) == Some(8) && frame_at(bytes, at, origin).is_ok()
    })
}

/// Reads frames from `start` to the end of `bytes`, stopping at the first that is cut short or damaged. Offsets are of `bytes` plus
/// `origin`.
pub(crate) fn scan(bytes: &[u8], start: usize, origin: u64) -> Scan {
    let first = origin + start as u64;
    let mut s = Scan {
        batch_end: first,
        end: first,
        ..Scan::default()
    };
    let mut at = start;
    while at < bytes.len() {
        let (flags, payload) = match frame_at(bytes, at, origin) {
            Ok(frame) => frame,
            Err(why) => {
                s.stopped = Some(why);
                s.was_synced = mark_after(bytes, at, origin);
                return s;
            }
        };
        let next = payload.end;
        if flags != MARK {
            s.frames.push((origin + at as u64, payload));
        }
        at = next;
        s.end = origin + at as u64;
        if flags == MARK {
            s.marked = s.end;
        }
        if flags == LAST_OF_BATCH {
            s.batch_frames = s.frames.len();
        }
        if s.batch_frames == s.frames.len() {
            s.batch_end = s.end;
        }
    }
    if s.batch_frames < s.frames.len() {
        s.stopped = Some(format!("a batch without its last frame after offset {}", s.batch_end));
    }
    s
}

/// Whether the file of `len` bytes that `scan` read whole is finished: whole frames up to the mark at its end. If not, what is wrong.
pub(crate) fn check_finished(scan: &Scan, len: u64) -> Result<(), String> {
    match &scan.stopped {
        Some(reason) => Err(format!("{reason}, in a finished file")),
        None if scan.marked != len => Err(format!("it ends at {len} without the mark of a finished file")),
        None => Ok(()),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Header {
    pub kind: String,
    pub kind_version: u32,
    pub generation: u32,
    pub base: u64,
    pub len: u64,
}

/// The length of the header `encode_header` writes for `kind`.
pub(crate) fn header_len(kind: &str) -> u64 {
    (HEADER_FIXED + kind.len() + 4) as u64
}

pub(crate) fn encode_header(kind: &str, kind_version: u32, generation: u32, base: u64) -> Vec<u8> {
    let name = kind.as_bytes();
    let len = HEADER_FIXED + name.len() + 4;
    let mut out = Vec::with_capacity(len);
    out.extend_from_slice(&SEGMENT_MAGIC);
    out.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
    out.extend_from_slice(&(len as u16).to_le_bytes());
    out.extend_from_slice(&kind_version.to_le_bytes());
    out.extend_from_slice(&generation.to_le_bytes());
    out.extend_from_slice(&base.to_le_bytes());
    out.extend_from_slice(&(name.len() as u16).to_le_bytes());
    out.extend_from_slice(name);
    let crc = crc32c(&[&out]);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HeaderError {
    /// Fewer bytes than a header.
    Short,
    /// Not a segment: the magic is wrong.
    Magic,
    /// A segment of a format this build does not read.
    Format(u16),
    /// The header is damaged.
    Damaged(String),
}

pub(crate) fn decode_header(b: &[u8]) -> Result<Header, HeaderError> {
    let (Some(magic), Some(format), Some(len)) = (b.get(0..4), u16_at(b, 4), u16_at(b, 6)) else {
        return Err(HeaderError::Short);
    };
    if magic != SEGMENT_MAGIC {
        return Err(HeaderError::Magic);
    }
    if format != FORMAT_VERSION {
        return Err(HeaderError::Format(format));
    }
    let len = usize::from(len);
    if !(HEADER_FIXED + 4..=MAX_HEADER as usize).contains(&len) {
        return Err(HeaderError::Damaged(format!("a header length of {len}")));
    }
    let (Some(body), Some(stored)) = (b.get(..len - 4), u32_at(b, len - 4)) else {
        return Err(HeaderError::Short);
    };
    if crc32c(&[body]) != stored {
        return Err(HeaderError::Damaged("the header fails its checksum".into()));
    }
    let fields = (u32_at(b, 8), u32_at(b, 12), u64_at(b, 16), u16_at(b, 24));
    let (Some(kind_version), Some(generation), Some(base), Some(name_len)) = fields else {
        return Err(HeaderError::Short);
    };
    let name = b
        .get(HEADER_FIXED..HEADER_FIXED + usize::from(name_len))
        .filter(|_| HEADER_FIXED + usize::from(name_len) + 4 == len);
    let Some(kind) = name.and_then(|n| String::from_utf8(n.to_vec()).ok()) else {
        return Err(HeaderError::Damaged("the kind name does not fit the header".into()));
    };
    Ok(Header {
        kind,
        kind_version,
        generation,
        base,
        len: len as u64,
    })
}

/// A sealed segment's index: every `stride`-th position's frame offset, the count, and where the
/// frames end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Index {
    pub base: u64,
    pub count: u64,
    pub data_end: u64,
    pub stride: u64,
    pub offsets: Vec<u64>,
}

pub(crate) const INDEX_STRIDE: u64 = 32;

impl Index {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(40 + 8 * self.offsets.len());
        out.extend_from_slice(&INDEX_MAGIC);
        out.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&(self.stride as u16).to_le_bytes());
        for v in [self.base, self.count, self.data_end] {
            out.extend_from_slice(&v.to_le_bytes());
        }
        out.extend_from_slice(&(self.offsets.len() as u32).to_le_bytes());
        for o in &self.offsets {
            out.extend_from_slice(&o.to_le_bytes());
        }
        let crc = crc32c(&[&out]);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    /// `None` for anything but an intact index of this format: it is then rebuilt.
    pub fn decode(b: &[u8]) -> Option<Index> {
        if b.get(0..4)? != INDEX_MAGIC || u16_at(b, 4)? != FORMAT_VERSION {
            return None;
        }
        let body = b.get(..b.len().checked_sub(4)?)?;
        if crc32c(&[body]) != u32_at(b, body.len())? {
            return None;
        }
        let n = u32_at(b, 32)? as usize;
        let offsets = (0..n).map(|i| u64_at(b, 36 + 8 * i)).collect::<Option<Vec<_>>>()?;
        let stride = u64::from(u16_at(b, 6)?);
        (36 + 8 * n == body.len() && stride > 0).then_some(())?;
        Some(Index {
            base: u64_at(b, 8)?,
            count: u64_at(b, 16)?,
            data_end: u64_at(b, 24)?,
            stride,
            offsets,
        })
    }
}
