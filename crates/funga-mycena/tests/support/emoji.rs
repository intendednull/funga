//! A font with eight emoji, as the system's for emoji.

use funga_mycena::{FontBytes, FontList};

pub struct Emoji {
    pub non_emoji_font: Vec<u8>,
}

impl FontList for Emoji {
    fn font(&self, _: usize) -> Option<(FontBytes, u32)> {
        None
    }

    fn emoji(&self, n: usize) -> Option<(FontBytes, u32)> {
        // One that cannot be read and one without pictures come first: they are passed over.
        match n {
            0 => Some((FontBytes::from(b"no font".to_vec()), 0)),
            1 => Some((FontBytes::from(self.non_emoji_font.clone()), 0)),
            2 => Some((
                FontBytes::from(include_bytes!("../fixtures/emoji/emoji.ttf").to_vec()),
                0,
            )),
            _ => panic!("it had been found"),
        }
    }
}
