//! Safe, bounded decoding and resizing of PNG, JPEG, WebP, and GIF picture files.
//!
//! Files may come from untrusted sources: format detection uses magic bytes, headers are checked
//! against caller [`Limits`] before pixel buffers are allocated, decoders run without `unsafe`
//! code, and panics or cooperative deadline overruns turn into errors rather than taking down the
//! caller. Deadlines are checked at entry, between decode steps or output rows, and on reader
//! reads (WebP decodes in a single `step` call, and individual row/setup steps are not preempted).

#![forbid(unsafe_code)]

mod decode;
mod scale;

pub(crate) use decode::{BROKEN, TOO_LONG};
pub use decode::{Decoding, is_damage, size_of};
pub use scale::scale_to;

/// Straight RGBA, 8 bits per channel.
#[derive(Debug, PartialEq, Eq)]
pub struct Pixels {
    pub width: u32,
    pub height: u32,
    pub rgba: Vec<u8>,
}

/// Bounds on what picture dimensions are accepted before pixel memory is allocated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Maximum width or height, in pixels.
    pub side: u32,
    /// Maximum total pixel count (`width * height`; 4 bytes per pixel).
    pub pixels: u64,
}
