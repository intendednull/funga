//! What a person chose for the whole window, and who gets the keys for a while.

use super::{MOD_ALT, MOD_CTRL, MOD_META, MOD_SHIFT, MycenaHost};
use crate::font::LOCAL;
use crate::proto::{ActionTarget, FontFamily, InputEventKind, ViewNode};
use funga_stroma::{Codec, Kind, Message, To};

/// Fonts and sizes a person chose. Views go on naming those they were written with, and this says what stands for
/// them on the screen: in every view at once, without one of them being drawn again by its owner.
///
/// A text belongs to `mono` if its families end in `monospace`, or if it names none and its kind is
/// [`FontFamily::Mono`]; else to `sans`.
#[derive(Debug, Clone, Default, PartialEq, Message)]
#[message(name = "mycena/TextStyles@1", reply = ())]
pub struct TextStyles {
    pub sans: ChosenText,
    pub mono: ChosenText,
}

#[derive(Debug, Clone, Default, PartialEq, Codec)]
pub struct ChosenText {
    /// Families of the system, taken before those that a view names. Text fields keep the usual one.
    pub families: Vec<String>,
    /// A size that is not listed stays.
    pub sizes: Vec<SizeStep>,
}

#[derive(Debug, Clone, Copy, PartialEq, Codec)]
pub struct SizeStep {
    pub size: f32,
    pub becomes: f32,
    /// For texts that say how high a line is; `None`: that grows and shrinks with the size.
    pub line_height: Option<f32>,
}

/// Put this into the clipboard, as a press on something that `.copies(..)` does.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "mycena/CopyText@1", reply = ())]
pub struct CopyText(pub String);

/// Request sent by a component through [`crate::Ui::window_cmd`] to control its host window.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "mycena/WindowCmd@1", reply = ())]
pub enum WindowCmd {
    Close,
    Minimize,
    Maximize,
    Drag,
    SetTitle(String),
}

/// Every key goes to `to` as a [`KeyPress`], and nowhere else, while the element `id` is on screen: for recording
/// a shortcut. Before the element comes and after it has gone, keys go where they always do, so nobody can be left
/// without a keyboard. A newer wish takes the place of the older.
#[derive(Debug, Clone, PartialEq, Message)]
#[message(name = "mycena/TakeKeys@1", reply = ())]
pub struct TakeKeys {
    pub id: String,
    /// The key of its [`KeyPress`] message; the kind is always that one.
    to: Vec<u8>,
}

impl TakeKeys {
    pub fn new(id: impl Into<String>, to: To<KeyPress>) -> Self {
        Self {
            id: id.into(),
            to: to.key_bytes(),
        }
    }
}

pub use crate::proto::KeyPress;

impl TextStyles {
    pub fn is_plain(&self) -> bool {
        *self == Self::default()
    }

    fn of(&self, family: FontFamily, stack: &[String]) -> &ChosenText {
        let is_mono = match stack.last() {
            Some(last) => last == "monospace",
            None => family == FontFamily::Mono,
        };
        if is_mono { &self.mono } else { &self.sans }
    }

    /// On one node, not on what is in it.
    pub(super) fn apply(&self, node: &mut ViewNode) {
        match node {
            ViewNode::Text {
                size,
                family,
                font_stack,
                line_height,
                ..
            } => {
                let of = self.of(*family, font_stack);
                of.size(size, line_height.as_mut());
                of.put_before(font_stack);
            }
            ViewNode::RichText {
                spans,
                default_size,
                default_family,
                default_font_stack,
                line_height,
                ..
            } => {
                for span in spans {
                    let of = self.of(
                        span.family.unwrap_or(*default_family),
                        span.font_stack.as_ref().unwrap_or(default_font_stack),
                    );
                    let mut size = span.size.unwrap_or(*default_size);
                    of.size(&mut size, None);
                    span.size = Some(size);
                    if let Some(stack) = &mut span.font_stack {
                        of.put_before(stack);
                    }
                }
                let of = self.of(*default_family, default_font_stack);
                of.size(default_size, line_height.as_mut());
                of.put_before(default_font_stack);
            }
            ViewNode::TextInput {
                size,
                family,
                line_height,
                ..
            } => self.of(*family, &[]).size(size, line_height.as_mut()),
            _ => {}
        }
    }
}

impl ChosenText {
    fn size(&self, size: &mut f32, line_height: Option<&mut f32>) {
        let Some(step) = self.sizes.iter().find(|s| (s.size - *size).abs() < 0.01) else {
            return;
        };
        if let Some(line) = line_height {
            *line = step
                .line_height
                .unwrap_or_else(|| (*line * step.becomes / step.size.max(1.0)).round());
        }
        *size = step.becomes;
    }

    /// A text without families has the usual one of its kind behind these.
    fn put_before(&self, stack: &mut Vec<String>) {
        stack.splice(0..0, self.families.iter().map(|f| format!("{LOCAL}{f}")));
    }
}

impl MycenaHost {
    /// Whether anything is to be laid out again.
    pub fn set_text_styles(&mut self, styles: TextStyles) -> bool {
        if self.text_styles == styles {
            return false;
        }
        self.text_styles = styles;
        // Fragments that were lowered before have the old letters.
        self.interactive_epoch = self.interactive_epoch.wrapping_add(1);
        true
    }

    pub fn take_keys(&mut self, wish: TakeKeys) {
        self.keys_taken = Some((wish, false));
    }

    /// After each layout: the one who took the keys is there, or has gone and gives them back.
    pub(super) fn settle_taken_keys(&mut self) {
        let Some((wish, was_there)) = &mut self.keys_taken else {
            return;
        };
        let is_there = self.last_display_list.semantics.iter().any(|s| s.id == wish.id);
        if *was_there && !is_there {
            self.keys_taken = None;
        } else {
            *was_there = is_there;
        }
    }

    /// `true`: the event was for the one who took the keys.
    pub(super) fn taken_key(&mut self, event: &InputEventKind) -> bool {
        let Some((TakeKeys { to, .. }, true)) = &self.keys_taken else {
            return false;
        };
        let press = match event {
            InputEventKind::KeyDown { key, modifiers, repeat }
            | InputEventKind::PasteKey {
                key, modifiers, repeat, ..
            } => KeyPress {
                key: key.clone(),
                modifiers: modifiers | modifier(key),
                repeat: *repeat,
                down: true,
            },
            InputEventKind::KeyUp { key, modifiers } => KeyPress {
                key: key.clone(),
                modifiers: modifiers & !modifier(key),
                repeat: false,
                down: false,
            },
            // The character that the key makes, or paste data accompanying a captured paste chord.
            InputEventKind::TextInsert { .. }
            | InputEventKind::CompositionUpdate { .. }
            | InputEventKind::CompositionEnd { .. }
            | InputEventKind::Clipboard { .. }
            | InputEventKind::Paste { .. }
            | InputEventKind::PasteImage { .. } => return true,
            _ => return false,
        };
        let target = ActionTarget::typed(KeyPress::NAME, to.clone(), press.to_bytes());
        self.dispatch_or_enqueue(None, target);
        true
    }
}

/// The bit of a key that is itself a modifier, else 0.
pub(super) fn modifier(key: &str) -> u8 {
    match key {
        "Control" => MOD_CTRL,
        "Shift" => MOD_SHIFT,
        "Alt" => MOD_ALT,
        "Meta" => MOD_META,
        _ => 0,
    }
}

#[cfg(test)]
#[allow(clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn lines_grow_with_the_letters() {
        let step = |size, becomes, line_height| SizeStep {
            size,
            becomes,
            line_height,
        };
        let styles = TextStyles {
            sans: ChosenText {
                families: Vec::new(),
                sizes: vec![step(14.0, 21.0, None)],
            },
            mono: ChosenText {
                families: Vec::new(),
                sizes: vec![step(12.0, 20.0, Some(30.0))],
            },
        };
        let mut words = crate::view::text("a").size(14.0).line_height(16.0).root;
        styles.apply(&mut words);
        let ViewNode::Text { size, line_height, .. } = words else {
            panic!("a text")
        };
        assert_eq!((size, line_height), (21.0, Some(24.0)));
    }
}
