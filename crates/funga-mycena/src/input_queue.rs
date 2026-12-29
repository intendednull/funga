//! Input that waits outside for the host. An event loop of the system cannot wait and gives each event
//! once, so what the host has no room for is kept here, in order. Only what the next event of its kind
//! makes needless is folded: moves, wheel steps, sizes.

use crate::proto::{InputEvent, InputEventKind};
use std::collections::VecDeque;

/// Far more than anyone types while the host is held up; beyond it the host is not coming back.
pub(crate) const MAX_WAITING_INPUTS: usize = 65_536;
/// Byte budget for buffered input waiting in front of a stalled host (holds one max-size pasted
/// picture plus ordinary keyboard/pointer events without growing without bound).
pub(crate) const MAX_WAITING_INPUT_BYTES: usize = 64 * 1024 * 1024;

/// Where a window's input goes: to the host, or first to an app that looks at the keys.
pub trait InputWay: Send + Sync {
    fn has_room(&self) -> bool;
    /// Never waits: the window draws meanwhile.
    fn give(&self, event: InputEvent);
}

impl InputWay for funga_stroma::To<InputEvent> {
    fn has_room(&self) -> bool {
        funga_stroma::To::has_room(*self)
    }

    fn give(&self, event: InputEvent) {
        if let Err(e) = self.try_send(event) {
            funga_stroma::log(&format!("mycena: an input event was lost: {e}"));
        }
    }
}

#[derive(Default)]
pub struct InputQueue {
    waiting: VecDeque<InputEvent>,
    waiting_bytes: usize,
    waiting_pictures: usize,
    /// Events that found even this queue full.
    pub refused: u64,
}

impl InputQueue {
    pub fn push(&mut self, event: InputEvent) {
        if let Some(last) = self.waiting.back_mut()
            && fold(last, &event)
        {
            return;
        }
        let is_picture = matches!(event.kind, InputEventKind::PasteImage { .. });
        let size = event_bytes(&event);
        let over_count = self.waiting.len() >= MAX_WAITING_INPUTS;
        let over_bytes = !self.waiting.is_empty() && self.waiting_bytes.saturating_add(size) > MAX_WAITING_INPUT_BYTES;
        let over_pictures = is_picture && self.waiting_pictures >= 1;
        if over_count || over_bytes || over_pictures {
            self.refused = self.refused.saturating_add(1);
            if self.refused.is_power_of_two() {
                funga_stroma::log(&format!(
                    "mycena: the host takes no input; {} events were refused",
                    self.refused
                ));
            }
            return;
        }
        self.waiting_bytes = self.waiting_bytes.saturating_add(size);
        if is_picture {
            self.waiting_pictures = self.waiting_pictures.saturating_add(1);
        }
        self.waiting.push_back(event);
    }

    /// Hand on as much as there is `room` for. Returns whether something is left.
    pub fn give(&mut self, room: impl Fn() -> bool, mut take: impl FnMut(InputEvent)) -> bool {
        while room() {
            let Some(event) = self.waiting.pop_front() else {
                return false;
            };
            self.waiting_bytes = self.waiting_bytes.saturating_sub(event_bytes(&event));
            if matches!(event.kind, InputEventKind::PasteImage { .. }) {
                self.waiting_pictures = self.waiting_pictures.saturating_sub(1);
            }
            take(event);
        }
        !self.waiting.is_empty()
    }
}

fn event_bytes(event: &InputEvent) -> usize {
    match &event.kind {
        InputEventKind::KeyDown { key, .. } | InputEventKind::KeyUp { key, .. } => 32 + key.len(),
        InputEventKind::TextInsert { text }
        | InputEventKind::CompositionUpdate { text }
        | InputEventKind::CompositionEnd { text }
        | InputEventKind::Paste { text }
        | InputEventKind::Clipboard { text }
        | InputEventKind::PasteAt { text, .. } => 32 + text.len(),
        InputEventKind::PasteImage {
            target_id, mime, bytes, ..
        } => 64 + target_id.as_ref().map_or(0, String::len) + mime.len() + bytes.len(),
        _ => 32,
    }
}

fn fold(last: &mut InputEvent, next: &InputEvent) -> bool {
    match (&mut last.kind, &next.kind) {
        (InputEventKind::PointerMove { x, y }, InputEventKind::PointerMove { x: nx, y: ny }) => (*x, *y) = (*nx, *ny),
        (
            InputEventKind::Wheel { x, y, delta_x, delta_y },
            InputEventKind::Wheel {
                x: nx,
                y: ny,
                delta_x: dx,
                delta_y: dy,
            },
        ) if (*x, *y) == (*nx, *ny) && (*delta_x * *dx) >= 0.0 && (*delta_y * *dy) >= 0.0 => {
            *delta_x += dx;
            *delta_y += dy;
        }
        (InputEventKind::Resize { .. }, InputEventKind::Resize { .. }) => last.kind = next.kind.clone(),
        _ => return false,
    }
    last.seq = next.seq;
    last.ts_ns = next.ts_ns;
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn move_to(x: f32) -> InputEventKind {
        InputEventKind::PointerMove { x, y: 0.0 }
    }
    fn wheel(delta_y: f32) -> InputEventKind {
        InputEventKind::Wheel {
            x: 1.0,
            y: 1.0,
            delta_x: 0.0,
            delta_y,
        }
    }
    fn text(t: &str) -> InputEventKind {
        InputEventKind::TextInsert { text: t.to_owned() }
    }

    #[test]
    fn keys_stay_in_order_and_only_moves_and_wheel_steps_are_folded() {
        let mut q = InputQueue::default();
        let all = [
            text("a"),
            move_to(1.0),
            move_to(2.0),
            text("b"),
            text("b"),
            wheel(3.0),
            wheel(4.0),
            move_to(3.0),
        ];
        for (seq, kind) in (0..).zip(all) {
            q.push(InputEvent { seq, ts_ns: 0, kind });
        }
        let mut got = Vec::new();
        assert!(q.give(|| false, |e| got.push(e.kind)));
        let left = std::cell::Cell::new(3);
        assert!(q.give(|| left.replace(left.get() - 1) > 0, |e| got.push(e.kind)));
        assert!(!q.give(|| true, |e| got.push(e.kind)));
        assert_eq!(
            got,
            [text("a"), move_to(2.0), text("b"), text("b"), wheel(7.0), move_to(3.0)]
        );
    }

    #[test]
    fn byte_limit_and_single_waiting_picture_bound_stalled_queue() {
        let mut q = InputQueue::default();
        let make_pic = |seq: u64, len: usize| InputEvent {
            seq,
            ts_ns: 0,
            kind: InputEventKind::PasteImage {
                target_id: None,
                mime: "image/png".to_owned(),
                bytes: crate::proto::BoundedList::try_new(vec![1; len]).unwrap(),
                width: 1,
                height: 1,
            },
        };
        // First picture is queued; second waiting picture is refused while the first is still queued.
        q.push(make_pic(1, 1024));
        q.push(make_pic(2, 1024));
        assert_eq!(q.refused, 1);

        // Drain the first picture; a new picture is accepted again.
        let mut drained = 0usize;
        assert!(!q.give(|| true, |_| drained += 1));
        assert_eq!(drained, 1);

        // Fill near the 64 MiB byte cap with text pastes; once past MAX_WAITING_INPUT_BYTES, events are refused.
        let chunk = "x".repeat(1024 * 1024);
        for seq in 0..80 {
            q.push(InputEvent {
                seq,
                ts_ns: 0,
                kind: InputEventKind::Paste { text: chunk.clone() },
            });
        }
        assert!(q.refused > 1, "events past 64 MiB byte budget must be refused");
        assert!(q.waiting_bytes <= MAX_WAITING_INPUT_BYTES);
    }
}
