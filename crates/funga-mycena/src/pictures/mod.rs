//! Pictures that come while a program runs: whoever has the bytes of one hands them over once, under a key, and
//! `image(key)` in any view shows it.
//!
//! ```text
//! owner ── Put { owner, key, bytes } ──> Pictures: decoded in steps ──> PictureStore ──> whoever paints
//!       ── Drop { key } ───────────────>          │ (the pixels are there first)
//!       <── FamilyRead<Picture> ──────────────────┘  Decoding, Ready { width, height }, Refused { why }
//! ```
//!
//! **What is not trusted.** A file comes from anywhere. Its kind goes by its first bytes; its header is read before
//! memory is taken for it, and it is refused with a reason beyond [`MAX_FILE`], [`MAX_SIDE`], [`MAX_PIXELS`] and
//! [`MAX_HELD`]. A decoder that fails, panics or takes too long is one refused picture, and the next is decoded as if
//! nothing had been.
//!
//! **Who frees them.** A picture goes with `Drop`, or with its owner: the owner declares itself ([`own_pictures`]),
//! and when it is taken out, everything it put goes too. A `Put` of the same key takes the place of the picture before,
//! which is shown until the new one is ready.

mod plugin;
#[cfg(feature = "painter")]
mod small;

#[cfg(feature = "painter")]
pub use small::{Small, small};

pub(crate) use plugin::{PictureChanged, Pictures};

use funga_stroma::{Codec, Message, Queue, Setup, State, StateSlot};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Bytes of one file.
pub const MAX_FILE: usize = 16 * 1024 * 1024;
/// Bytes of the files that wait to be decoded.
pub const MAX_WAITING: usize = 4 * MAX_FILE;
pub const MAX_SIDE: u32 = 8_192;
pub const MAX_PIXELS: u64 = 16_000_000;
#[cfg(feature = "painter")]
pub(crate) const LIMITS: funga_mycena_pictures::Limits = funga_mycena_pictures::Limits {
    side: MAX_SIDE,
    pixels: MAX_PIXELS,
};
/// Bytes of all decoded pictures.
pub const MAX_HELD: usize = 256 * 1024 * 1024;
/// Mailbox limits for [`PictureCmd`], sized to admit up to [`MAX_FILE`] plus framing and
/// slightly oversized payloads that the picture decoder refuses with [`Outcome::Refused`].
pub const PICTURE_CMD_QUEUE: Queue = Queue {
    places: 32,
    bytes: 32 * (MAX_FILE + 64 * 1024),
};

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "mycena/PictureCmd@1", reply = (), queue = PICTURE_CMD_QUEUE)]
pub enum PictureCmd {
    /// `owner` is a name that was declared with [`own_pictures`]; without it nothing is taken. Keys of different owners
    /// must be different, so begin them with the owner's name.
    Put { owner: String, key: String, bytes: Vec<u8> },
    /// Whatever is known of this key: decoded, being decoded, or waiting.
    Drop { key: String },
}

/// What became of a picture. There is none for a key that nobody has put, or that was dropped.
#[derive(Debug, Clone, PartialEq, Eq, Codec, Default)]
pub enum Outcome {
    #[default]
    Decoding,
    /// Its pixels are there.
    Ready { width: u32, height: u32 },
    /// It is not shown, and why, for people to read.
    Refused { why: String },
}

#[derive(Debug, Clone, PartialEq, Eq, State, Default)]
#[state(name = "mycena/Picture@1", key = String)]
pub struct Picture(pub Outcome);

/// Somebody who puts pictures, for as long as they are there.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "mycena/PictureOwner@1", key = String)]
pub struct PictureOwner {}

/// Declare an owner of pictures. When the plugin that did is taken out, its pictures go.
pub fn own_pictures(s: &mut Setup, owner: impl Into<String>) -> StateSlot<PictureOwner> {
    s.state_with(owner.into(), PictureOwner {})
}

#[cfg(feature = "painter")]
pub use funga_mycena_pictures::Pixels;

/// Straight RGBA, 8 bits each.
#[cfg(not(feature = "painter"))]
#[derive(Debug, PartialEq, Eq)]
pub struct Pixels {
    pub width: u32,
    pub height: u32,
    pub rgba: Vec<u8>,
}

#[derive(Default)]
struct Shared {
    held: Mutex<BTreeMap<String, Arc<Pixels>>>,
    /// Goes up with each change.
    version: AtomicU64,
}

/// The decoded pictures, for those who paint. Clones are the same one.
// outside the runtime: Pictures stores decoded RGBA buffers here so painters read them without copying through State
#[derive(Clone, Default)]
pub struct PictureStore(Arc<Shared>);

impl PictureStore {
    pub fn get(&self, key: &str) -> Option<Arc<Pixels>> {
        self.0.held.lock().get(key).cloned()
    }

    pub fn version(&self) -> u64 {
        self.0.version.load(Ordering::Acquire)
    }

    /// How many there are, and their bytes.
    pub fn held(&self) -> (usize, usize) {
        let held = self.0.held.lock();
        (held.len(), held.values().map(|p| p.rgba.len()).sum())
    }

    /// Insert `pixels` if within [`MAX_HELD`], returning `Some(previous)` so a rolled-back commit
    /// can restore the prior entry, or `None` if the limit would be exceeded.
    fn put_staged(&self, key: &str, pixels: Pixels) -> Option<Option<Arc<Pixels>>> {
        let mut held = self.0.held.lock();
        let others: usize = held.iter().filter(|(k, _)| *k != key).map(|(_, p)| p.rgba.len()).sum();
        if others.saturating_add(pixels.rgba.len()) > MAX_HELD {
            return None;
        }
        let prev = held.insert(key.to_owned(), Arc::new(pixels));
        self.0.version.fetch_add(1, Ordering::Release);
        Some(prev)
    }

    fn restore(&self, key: &str, prev: Option<Arc<Pixels>>) {
        let mut held = self.0.held.lock();
        match prev {
            Some(old) => {
                held.insert(key.to_owned(), old);
            }
            None => {
                held.remove(key);
            }
        }
        self.0.version.fetch_add(1, Ordering::Release);
    }

    fn take(&self, key: &str) {
        if self.0.held.lock().remove(key).is_some() {
            self.0.version.fetch_add(1, Ordering::Release);
        }
    }
}
