//! The system's clipboard. Whoever holds it is another program, which may be slow or hang, so a thread of its own talks to it
//! and nobody waits: what is copied is handed over, and what is asked for comes with a callback.
//!
//! On X11 there are two: the one of Ctrl+C, and the one ("primary") that holds what is selected and is pasted with the
//! middle button.

use crate::host::CopySink;
use crate::proto::MAX_PASTE_IMAGE_BYTES;
use arboard::{Clipboard, ImageData};
use parking_lot::Mutex;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::JoinHandle;

/// What somebody put there.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Held {
    pub text: Option<String>,
    /// Only if there is no text.
    pub picture: Option<Picture>,
}

/// Without its `png` it could not be taken, as [`crate::proto::PastedImage`] says.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Picture {
    pub png: Vec<u8>,
    pub width: u32,
    pub height: u32,
}

impl std::fmt::Debug for Picture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Picture({}x{}, {} bytes)", self.width, self.height, self.png.len())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Which {
    Copied,
    Selected,
}

/// What is said to whoever asks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Said {
    /// There is no text; perhaps there is a picture, which takes longer. The answer still comes.
    Later,
    /// The answer. `None`: it could not be asked.
    Holds(Option<Held>),
}

type Answer = Box<dyn FnMut(Said) + Send>;

enum Ask {
    Put(Which, String),
    Get(Which, Answer),
}

pub struct SystemClipboard {
    asks: Mutex<Option<Sender<Ask>>>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl SystemClipboard {
    /// Nothing is opened before somebody copies or pastes.
    pub fn new() -> std::io::Result<Self> {
        let (to, asks) = channel();
        let thread = std::thread::Builder::new()
            .name("clipboard".to_owned())
            .spawn(move || serve(&asks))?;
        Ok(Self {
            asks: Mutex::new(Some(to)),
            thread: Mutex::new(Some(thread)),
        })
    }

    /// `answer` is called from another thread, soon or late, or never if whoever holds the clipboard hangs.
    pub fn get(&self, which: Which, answer: impl FnMut(Said) + Send + 'static) {
        self.ask(Ask::Get(which, Box::new(answer)));
    }

    fn ask(&self, ask: Ask) {
        if let Some(to) = self.asks.lock().as_ref() {
            let _ = to.send(ask);
        }
    }

    /// What was copied is offered to a clipboard manager, if one runs, so that it is there when we are gone. That waits half a
    /// second at most; if another program holds us up, it is left.
    pub fn close(&self) {
        drop(self.asks.lock().take());
        let Some(thread) = self.thread.lock().take() else {
            return;
        };
        for _ in 0..50 {
            if thread.is_finished() {
                let _ = thread.join();
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }
}

impl Drop for SystemClipboard {
    fn drop(&mut self) {
        self.close();
    }
}

impl CopySink for SystemClipboard {
    fn copied(&self, text: &str) {
        self.ask(Ask::Put(Which::Copied, text.to_owned()));
    }

    fn selected(&self, text: &str) {
        if cfg!(all(unix, not(target_os = "macos"))) {
            self.ask(Ask::Put(Which::Selected, text.to_owned()));
        }
    }
}

fn serve(asks: &Receiver<Ask>) {
    let mut open: Option<Clipboard> = None;
    while let Ok(ask) = asks.recv() {
        if open.is_none() {
            open = Clipboard::new()
                .map_err(|e| funga_stroma::log(&format!("mycena: the clipboard can't be opened: {e}")))
                .ok();
        }
        match (ask, open.as_mut()) {
            (Ask::Put(which, text), Some(clipboard)) => {
                match put(clipboard, which, text) {
                    // Some desktops have none for what is selected.
                    Ok(()) | Err(arboard::Error::ClipboardNotSupported) => {}
                    Err(e) => {
                        funga_stroma::log(&format!("mycena: what was copied did not reach the clipboard: {e}"));
                        // Perhaps the connection is gone; the next one opens another.
                        open = None;
                    }
                }
            }
            (Ask::Put(..), None) => {}
            (Ask::Get(which, mut answer), clipboard) => {
                let held = clipboard.map(|c| get(c, which, || answer(Said::Later)));
                answer(Said::Holds(held));
            }
        }
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
fn put(c: &mut Clipboard, which: Which, text: String) -> Result<(), arboard::Error> {
    use arboard::{LinuxClipboardKind, SetExtLinux};
    let kind = if which == Which::Copied {
        LinuxClipboardKind::Clipboard
    } else {
        LinuxClipboardKind::Primary
    };
    c.set().clipboard(kind).text(text)
}

#[cfg(not(all(unix, not(target_os = "macos"))))]
fn put(c: &mut Clipboard, _: Which, text: String) -> Result<(), arboard::Error> {
    c.set_text(text)
}

fn get(c: &mut Clipboard, which: Which, later: impl FnOnce()) -> Held {
    #[cfg(all(unix, not(target_os = "macos")))]
    if which == Which::Selected {
        use arboard::{GetExtLinux, LinuxClipboardKind};
        return Held {
            text: c.get().clipboard(LinuxClipboardKind::Primary).text().ok(),
            picture: None,
        };
    }
    let _ = which;
    match c.get_text() {
        Ok(text) if !text.is_empty() => Held {
            text: Some(text),
            picture: None,
        },
        _ => {
            later();
            let picture = match c.get_image() {
                Ok(image) => Some(png_of(&image).unwrap_or_default()),
                Err(arboard::Error::ConversionFailure) => Some(Picture::default()),
                Err(_) => None,
            };
            Held { text: None, picture }
        }
    }
}

/// `None`: it is no picture. One that is larger than the host takes has its size only.
fn png_of(image: &ImageData<'_>) -> Option<Picture> {
    let (width, height) = (u32::try_from(image.width).ok()?, u32::try_from(image.height).ok()?);
    let mut png = Vec::new();
    let mut encoder = png::Encoder::new(&mut png, width, height);
    encoder.set_color(png::ColorType::Rgba);
    encoder.set_depth(png::BitDepth::Eight);
    // Somebody waits for it, and it may have a slow way before it. Measured (`examples/pasted_picture.rs`): faster ones make it up to
    // twelve times as large, and slower ones take seconds for a photo.
    encoder.set_compression(png::Compression::Fast);
    encoder.set_deflate_compression(png::DeflateCompression::Level(1));
    let mut writer = encoder.write_header().ok()?;
    writer.write_image_data(&image.bytes).ok()?;
    writer.finish().ok()?;
    if png.len() > MAX_PASTE_IMAGE_BYTES {
        funga_stroma::log(&format!(
            "mycena: a picture of {width}x{height} on the clipboard is too large to be pasted ({} bytes)",
            png.len()
        ));
        png.clear();
    }
    Some(Picture { png, width, height })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_picture_becomes_a_png() {
        let image = ImageData {
            width: 2,
            height: 1,
            bytes: vec![255, 0, 0, 255, 0, 0, 255, 128].into(),
        };
        let p = png_of(&image).unwrap();
        assert_eq!((p.width, p.height), (2, 1));
        let mut reader = png::Decoder::new(std::io::Cursor::new(&p.png)).read_info().unwrap();
        let mut pixels = vec![0; reader.output_buffer_size().unwrap()];
        reader.next_frame(&mut pixels).unwrap();
        assert_eq!(pixels, [255, 0, 0, 255, 0, 0, 255, 128]);
        assert_eq!(
            png_of(&ImageData {
                width: 2,
                height: 2,
                bytes: vec![0; 4].into()
            }),
            None,
            "too few pixels"
        );
    }
}
