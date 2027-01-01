//! Pure `wasm32`-clean wire types, binary `Codec` implementations, and streaming bounded decoding.

use crate::color::Color;
use crate::motion::{EasingCurve, TransitionProperty};
use crate::overlay::{OverlayAlign, OverlayKind, OverlaySide};
use crate::theme::ViewportBreakpoints;
use funga_stroma::{
    BoundedEncoder, CallError, Codec, DecodeError, InKind, Key, Kind, Queue, Reader, RequestKind, StateData, StateKind,
    StateOut, fp_mix_u64,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::ops::{Deref, DerefMut};

pub(crate) const KIND_VIEW: &str = "mycena/View@1";
pub(crate) const KIND_DISPLAY_LIST: &str = "mycena/DisplayList@1";
pub(crate) const KIND_VIEWPORT_CLASS: &str = "mycena/ViewportClass@1";
pub(crate) const KIND_SCROLL_STATE: &str = "mycena/Scroll@1";
pub(crate) const KIND_FOCUS_STATE: &str = "mycena/Focus@1";
pub(crate) const KIND_INPUT_EVENT: &str = "mycena/InputEvent@2";
pub(crate) const KIND_TEXT_EDIT: &str = "mycena/TextEditCmd@1";
pub(crate) const KIND_TEXT_SUBMIT: &str = "mycena/TextSubmit@1";
pub(crate) const KIND_PLUGIN_ACTION: &str = "mycena/PluginUiAction@1";
pub(crate) const KIND_FACTS: &str = "mycena/Facts@2";
// ---- Sizes
pub(crate) const KIND_WINDOW_SIZE: &str = "mycena/WindowSize@1";
pub(crate) const KIND_COLOR_SCHEME: &str = "mycena/ColorScheme@1";
// ---- Drag
pub(crate) const KIND_DRAG_EVENT: &str = "mycena/DragEvent@1";
// ---- Links
pub(crate) const KIND_LINK_CLICK: &str = "mycena/LinkClick@1";
pub const UNTRUSTED_MAX_LINKS: usize = 16;
pub const UNTRUSTED_MAX_LINK_TARGET_CHARS: usize = 512;
const MIN_SPAN_LINK_BYTES: usize = 16;
// ---- Text field
pub(crate) const KIND_PASTED_IMAGE: &str = "mycena/PastedImage@1";
/// Of one picture that is pasted, as a file. A screenshot of a large screen has some megabytes, one full of noise thirty.
pub const MAX_PASTE_IMAGE_BYTES: usize = 50 * 1024 * 1024;
// ---- Motion bounds
pub const HOST_MAX_TRANSITIONS: usize = 8;
pub const UNTRUSTED_MAX_ANIMATION_LOOPS: usize = 4;
pub const UNTRUSTED_MIN_ANIMATION_PERIOD_MS: u32 = 100;
pub const UNTRUSTED_MAX_ANIMATION_PERIOD_MS: u32 = 30_000;
const MIN_TRANSITION_SPEC_BYTES: usize = 6;

pub(crate) const VIEW_WIRE_VERSION: u8 = 1;
pub const MAX_COORD_PX: f32 = 32_768.0;

pub const HOST_MAX_DEPTH: usize = 64;
pub const HOST_MAX_NODES: usize = 8_192;
pub const HOST_MAX_TEXT_CHARS: usize = 65_536;
pub const HOST_MAX_SPANS: usize = 512;
/// Warnings of one view. The builder leaves the rest out, and says so in the last.
pub const HOST_MAX_WARNINGS: usize = 256;
pub const HOST_MAX_WIRE_BYTES: usize = 2 * 1024 * 1024;
pub const HOST_MAX_ACTION_PAYLOAD_BYTES: usize = 64 * 1024;
pub const HOST_MAX_ACTION_ID_BYTES: usize = 128;
pub const HOST_MAX_ACTION_KIND_BYTES: usize = 256;

pub const UNTRUSTED_MAX_DEPTH: usize = 16;
pub const UNTRUSTED_MAX_NODES: usize = 128;
pub const UNTRUSTED_MAX_TEXT_CHARS: usize = 256;
pub const UNTRUSTED_MAX_SPANS: usize = 32;
pub const UNTRUSTED_MAX_WIRE_BYTES: usize = 64 * 1024;
pub const UNTRUSTED_MAX_ACTION_PAYLOAD_BYTES: usize = 4 * 1024;
pub const UNTRUSTED_MAX_ACTION_ID_BYTES: usize = 64;
pub const UNTRUSTED_MAX_COPY_CHARS: usize = 1_024;

// ---- States of a style bounds
pub const HOST_MAX_STATE_RULES: usize = 32;
pub const UNTRUSTED_MAX_STATE_RULES: usize = 8;
pub const UNTRUSTED_MAX_GROUP_NAME_CHARS: usize = 64;
pub const UNTRUSTED_MAX_DELAY_MS: u32 = 5_000;
const MIN_STATE_RULE_BYTES: usize = 11;

const MIN_VIEW_NODE_BYTES: usize = 5;
const MIN_STRING_BYTES: usize = 4;
const MIN_SPAN_BYTES: usize = 18;
const MIN_WARNING_BYTES: usize = 16;
const MAX_HARD_DEPTH: usize = 256;

// ========================================================================= Bounded wire containers

/// A `Vec<T>` whose length is capped at `MAX`, checked on construction and before wire allocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BoundedList<T, const MAX: usize>(pub(crate) Vec<T>);

impl<T, const MAX: usize> Default for BoundedList<T, MAX> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<T, const MAX: usize> BoundedList<T, MAX> {
    pub const MAX_LEN: usize = MAX;

    pub fn try_new(items: Vec<T>) -> Result<Self, BoundedDecodeError> {
        if items.len() > MAX {
            return Err(BoundedDecodeError::LimitExceeded {
                what: "BoundedList",
                len: items.len(),
                max: MAX,
            });
        }
        Ok(Self(items))
    }

    pub fn into_vec(self) -> Vec<T> {
        self.0
    }
}

impl<T, const MAX: usize> Deref for BoundedList<T, MAX> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        &self.0
    }
}

impl<T, const MAX: usize> DerefMut for BoundedList<T, MAX> {
    fn deref_mut(&mut self) -> &mut [T] {
        &mut self.0
    }
}

impl<T, const MAX: usize> AsRef<[T]> for BoundedList<T, MAX> {
    fn as_ref(&self) -> &[T] {
        &self.0
    }
}

impl<T, const MAX: usize> TryFrom<Vec<T>> for BoundedList<T, MAX> {
    type Error = BoundedDecodeError;
    fn try_from(v: Vec<T>) -> Result<Self, Self::Error> {
        Self::try_new(v)
    }
}

impl<T, const MAX: usize> From<BoundedList<T, MAX>> for Vec<T> {
    fn from(b: BoundedList<T, MAX>) -> Self {
        b.0
    }
}

impl<T, const MAX: usize> IntoIterator for BoundedList<T, MAX> {
    type Item = T;
    type IntoIter = std::vec::IntoIter<T>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a, T, const MAX: usize> IntoIterator for &'a BoundedList<T, MAX> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl<'a, T, const MAX: usize> IntoIterator for &'a mut BoundedList<T, MAX> {
    type Item = &'a mut T;
    type IntoIter = std::slice::IterMut<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter_mut()
    }
}

impl<T: StateData, const MAX: usize> StateData for BoundedList<T, MAX> {}

impl<T: PartialEq, const MAX: usize> PartialEq<Vec<T>> for BoundedList<T, MAX> {
    fn eq(&self, other: &Vec<T>) -> bool {
        &self.0 == other
    }
}

impl<T: PartialEq, const MAX: usize> PartialEq<[T]> for BoundedList<T, MAX> {
    fn eq(&self, other: &[T]) -> bool {
        self.0.as_slice() == other
    }
}

impl<T: PartialEq, const MAX: usize> PartialEq<&[T]> for BoundedList<T, MAX> {
    fn eq(&self, other: &&[T]) -> bool {
        self.0.as_slice() == *other
    }
}

impl<T: Codec, const MAX: usize> Codec for BoundedList<T, MAX> {
    const SHAPE_FP: u64 = fp_mix_u64(<Vec<T> as Codec>::SHAPE_FP, MAX as u64);
    const MIN_BYTES: usize = 4;

    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
    }

    fn encoded_len(&self) -> Option<usize> {
        self.0.encoded_len()
    }

    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        self.0.encode_bounded(out)
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let saved = r.at;
        let len = u32::decode(r)? as usize;
        if len > MAX {
            return Err(DecodeError(format!("list length {len} exceeds limit {MAX}")));
        }
        r.at = saved;
        Ok(Self(Vec::<T>::decode(r)?))
    }
}

/// A UTF-8 string whose byte length is capped at `MAX_BYTES`, checked on construction and before wire allocation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BoundedText<const MAX_BYTES: usize>(pub(crate) String);

impl<const MAX_BYTES: usize> BoundedText<MAX_BYTES> {
    pub const MAX_LEN: usize = MAX_BYTES;

    pub fn try_new(s: impl Into<String>) -> Result<Self, BoundedDecodeError> {
        let s = s.into();
        if s.len() > MAX_BYTES {
            return Err(BoundedDecodeError::LimitExceeded {
                what: "BoundedText",
                len: s.len(),
                max: MAX_BYTES,
            });
        }
        Ok(Self(s))
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl<const MAX_BYTES: usize> Deref for BoundedText<MAX_BYTES> {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

impl<const MAX_BYTES: usize> AsRef<str> for BoundedText<MAX_BYTES> {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl<const MAX_BYTES: usize> TryFrom<String> for BoundedText<MAX_BYTES> {
    type Error = BoundedDecodeError;
    fn try_from(s: String) -> Result<Self, Self::Error> {
        Self::try_new(s)
    }
}

impl<const MAX_BYTES: usize> TryFrom<&str> for BoundedText<MAX_BYTES> {
    type Error = BoundedDecodeError;
    fn try_from(s: &str) -> Result<Self, Self::Error> {
        Self::try_new(s)
    }
}

impl<const MAX_BYTES: usize> From<BoundedText<MAX_BYTES>> for String {
    fn from(b: BoundedText<MAX_BYTES>) -> Self {
        b.0
    }
}

impl<const MAX_BYTES: usize> PartialEq<str> for BoundedText<MAX_BYTES> {
    fn eq(&self, other: &str) -> bool {
        self.0 == other
    }
}

impl<const MAX_BYTES: usize> PartialEq<&str> for BoundedText<MAX_BYTES> {
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}

impl<const MAX_BYTES: usize> PartialEq<String> for BoundedText<MAX_BYTES> {
    fn eq(&self, other: &String) -> bool {
        &self.0 == other
    }
}

impl<const MAX_BYTES: usize> StateData for BoundedText<MAX_BYTES> {}

impl<const MAX_BYTES: usize> Codec for BoundedText<MAX_BYTES> {
    const SHAPE_FP: u64 = fp_mix_u64(<String as Codec>::SHAPE_FP, MAX_BYTES as u64);
    const MIN_BYTES: usize = 4;

    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
    }

    fn encoded_len(&self) -> Option<usize> {
        self.0.encoded_len()
    }

    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        self.0.encode_bounded(out)
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let saved = r.at;
        let len = u32::decode(r)? as usize;
        if len > MAX_BYTES {
            return Err(DecodeError(format!("text length {len} exceeds limit {MAX_BYTES}")));
        }
        r.at = saved;
        Ok(Self(String::decode(r)?))
    }
}

/// Plugin action identifier validated on construction and decode: non-empty, at most
/// [`HOST_MAX_ACTION_ID_BYTES`] bytes, and free of control or BiDi override characters.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ActionId(pub(crate) String);

impl ActionId {
    pub fn try_new(s: impl Into<String>) -> Result<Self, BoundedDecodeError> {
        let s = s.into();
        if s.is_empty() {
            return Err(BoundedDecodeError::InvalidActionId {
                reason: "action_id must not be empty",
            });
        }
        if s.len() > HOST_MAX_ACTION_ID_BYTES {
            return Err(BoundedDecodeError::ActionIdTooLarge {
                len: s.len(),
                max: HOST_MAX_ACTION_ID_BYTES,
            });
        }
        if s.chars().any(is_disallowed_action_id_char) {
            return Err(BoundedDecodeError::InvalidActionId {
                reason: "action_id contains disallowed control or BiDi character",
            });
        }
        Ok(Self(s))
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl Deref for ActionId {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for ActionId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for ActionId {
    type Error = BoundedDecodeError;
    fn try_from(s: String) -> Result<Self, Self::Error> {
        Self::try_new(s)
    }
}

impl TryFrom<&str> for ActionId {
    type Error = BoundedDecodeError;
    fn try_from(s: &str) -> Result<Self, Self::Error> {
        Self::try_new(s)
    }
}

impl From<ActionId> for String {
    fn from(id: ActionId) -> Self {
        id.0
    }
}

impl PartialEq<str> for ActionId {
    fn eq(&self, other: &str) -> bool {
        self.0 == other
    }
}

impl PartialEq<&str> for ActionId {
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}

impl PartialEq<String> for ActionId {
    fn eq(&self, other: &String) -> bool {
        &self.0 == other
    }
}

impl StateData for ActionId {}

impl Codec for ActionId {
    const SHAPE_FP: u64 = fp_mix_u64(<String as Codec>::SHAPE_FP, HOST_MAX_ACTION_ID_BYTES as u64 ^ 0xA1D);
    const MIN_BYTES: usize = 5;

    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
    }

    fn encoded_len(&self) -> Option<usize> {
        self.0.encoded_len()
    }

    fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
        self.0.encode_bounded(out)
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let saved = r.at;
        let len = u32::decode(r)? as usize;
        if len == 0 {
            return Err(DecodeError("action_id must not be empty".into()));
        }
        if len > HOST_MAX_ACTION_ID_BYTES {
            return Err(DecodeError(format!(
                "action_id length {len} exceeds limit {HOST_MAX_ACTION_ID_BYTES}"
            )));
        }
        r.at = saved;
        let s = String::decode(r)?;
        if s.chars().any(is_disallowed_action_id_char) {
            return Err(DecodeError(
                "action_id contains disallowed control or BiDi character".into(),
            ));
        }
        Ok(Self(s))
    }
}

// ========================================================================= Low-level wire helpers

pub(crate) trait WireSink {
    fn push_u8(&mut self, v: u8);
    fn write_bytes(&mut self, b: &[u8]);
    fn write_codec<T: Codec>(&mut self, v: &T);
}

impl WireSink for Vec<u8> {
    #[inline]
    fn push_u8(&mut self, v: u8) {
        self.push(v);
    }
    #[inline]
    fn write_bytes(&mut self, b: &[u8]) {
        self.extend_from_slice(b);
    }
    #[inline]
    fn write_codec<T: Codec>(&mut self, v: &T) {
        v.encode(self);
    }
}

struct LenSink(Option<usize>);

impl WireSink for LenSink {
    #[inline]
    fn push_u8(&mut self, _v: u8) {
        self.0 = self.0.and_then(|n| n.checked_add(1));
    }
    #[inline]
    fn write_bytes(&mut self, b: &[u8]) {
        self.0 = self.0.and_then(|n| n.checked_add(b.len()));
    }
    #[inline]
    fn write_codec<T: Codec>(&mut self, v: &T) {
        self.0 = self.0.and_then(|n| n.checked_add(v.encoded_len()?));
    }
}

#[inline]
fn put_u8(o: &mut impl WireSink, v: u8) {
    o.push_u8(v);
}
#[inline]
fn put_bool(o: &mut impl WireSink, v: bool) {
    o.push_u8(u8::from(v));
}
#[inline]
fn put_u32(o: &mut impl WireSink, v: u32) {
    o.write_bytes(&v.to_le_bytes());
}
#[inline]
fn put_u64(o: &mut impl WireSink, v: u64) {
    o.write_bytes(&v.to_le_bytes());
}
#[inline]
fn put_f32(o: &mut impl WireSink, v: f32) {
    o.write_bytes(&v.to_le_bytes());
}
#[inline]
fn put_bytes(o: &mut impl WireSink, b: &[u8]) {
    put_u32(o, b.len() as u32);
    o.write_bytes(b);
}
#[inline]
fn put_str(o: &mut impl WireSink, s: &str) {
    put_bytes(o, s.as_bytes());
}
fn put_opt<T, S: WireSink>(o: &mut S, v: &Option<T>, f: impl FnOnce(&mut S, &T)) {
    match v {
        None => put_u8(o, 0),
        Some(inner) => {
            put_u8(o, 1);
            f(o, inner);
        }
    }
}
fn put_opt_f32(o: &mut impl WireSink, v: Option<f32>) {
    put_opt(o, &v, |out, x| put_f32(out, *x));
}
fn put_opt_u32(o: &mut impl WireSink, v: Option<u32>) {
    put_opt(o, &v, |out, x| put_u32(out, *x));
}
fn put_opt_str(o: &mut impl WireSink, v: &Option<String>) {
    put_opt(o, v, |out, s| put_str(out, s));
}
fn put_opt_color(o: &mut impl WireSink, v: &Option<Color>) {
    put_opt(o, v, |out, c| out.write_codec(c));
}

#[inline]
fn rem_bytes(r: &Reader<'_>) -> usize {
    r.b.len().saturating_sub(r.at)
}

fn take_u8(r: &mut Reader<'_>) -> Result<u8, BoundedDecodeError> {
    let slice = r.take(1).map_err(|_| BoundedDecodeError::ShortInput {
        need: 1,
        have: rem_bytes(r),
    })?;
    slice
        .first()
        .copied()
        .ok_or(BoundedDecodeError::ShortInput { need: 1, have: 0 })
}

fn take_bool(r: &mut Reader<'_>) -> Result<bool, BoundedDecodeError> {
    match take_u8(r)? {
        0 => Ok(false),
        1 => Ok(true),
        tag => Err(BoundedDecodeError::InvalidTag { what: "bool", tag }),
    }
}

fn take_u32(r: &mut Reader<'_>) -> Result<u32, BoundedDecodeError> {
    let slice = r.take(4).map_err(|_| BoundedDecodeError::ShortInput {
        need: 4,
        have: rem_bytes(r),
    })?;
    let arr: [u8; 4] = slice.try_into().map_err(|_| BoundedDecodeError::ShortInput {
        need: 4,
        have: slice.len(),
    })?;
    Ok(u32::from_le_bytes(arr))
}

fn take_u64(r: &mut Reader<'_>) -> Result<u64, BoundedDecodeError> {
    let slice = r.take(8).map_err(|_| BoundedDecodeError::ShortInput {
        need: 8,
        have: rem_bytes(r),
    })?;
    let arr: [u8; 8] = slice.try_into().map_err(|_| BoundedDecodeError::ShortInput {
        need: 8,
        have: slice.len(),
    })?;
    Ok(u64::from_le_bytes(arr))
}

fn take_f32_finite(r: &mut Reader<'_>, what: &'static str) -> Result<f32, BoundedDecodeError> {
    let slice = r.take(4).map_err(|_| BoundedDecodeError::ShortInput {
        need: 4,
        have: rem_bytes(r),
    })?;
    let arr: [u8; 4] = slice.try_into().map_err(|_| BoundedDecodeError::ShortInput {
        need: 4,
        have: slice.len(),
    })?;
    let v = f32::from_le_bytes(arr);
    if !v.is_finite() {
        return Err(BoundedDecodeError::NonFiniteFloat { what });
    }
    Ok(v)
}

fn take_len_checked(
    r: &mut Reader<'_>,
    what: &'static str,
    min_item_bytes: usize,
) -> Result<usize, BoundedDecodeError> {
    let raw = take_u32(r)?;
    let len = usize::try_from(raw).map_err(|_| BoundedDecodeError::LengthPrefixTooLarge {
        what,
        len: usize::MAX,
        remaining: rem_bytes(r),
    })?;
    let remaining = rem_bytes(r);
    let max_possible = if min_item_bytes == 0 {
        remaining
    } else {
        remaining.saturating_div(min_item_bytes)
    };
    if len > max_possible {
        return Err(BoundedDecodeError::LengthPrefixTooLarge { what, len, remaining });
    }
    Ok(len)
}

fn take_bytes_checked(r: &mut Reader<'_>, what: &'static str, max_len: usize) -> Result<Vec<u8>, BoundedDecodeError> {
    let len = take_len_checked(r, what, 1)?;
    if len > max_len {
        return Err(BoundedDecodeError::LengthPrefixTooLarge {
            what,
            len,
            remaining: max_len,
        });
    }
    let slice = r.take(len).map_err(|_| BoundedDecodeError::ShortInput {
        need: len,
        have: rem_bytes(r),
    })?;
    let mut out = Vec::with_capacity(len);
    out.extend_from_slice(slice);
    Ok(out)
}

fn take_str_raw(r: &mut Reader<'_>, what: &'static str) -> Result<String, BoundedDecodeError> {
    let len = take_len_checked(r, what, 1)?;
    let slice = r.take(len).map_err(|_| BoundedDecodeError::ShortInput {
        need: len,
        have: rem_bytes(r),
    })?;
    let s = std::str::from_utf8(slice).map_err(|_| BoundedDecodeError::InvalidUtf8)?;
    Ok(s.to_owned())
}

fn take_color(r: &mut Reader<'_>) -> Result<Color, BoundedDecodeError> {
    Color::decode(r).map_err(|_| BoundedDecodeError::ShortInput {
        need: 4,
        have: rem_bytes(r),
    })
}

fn take_opt<T>(
    r: &mut Reader<'_>,
    what: &'static str,
    f: impl FnOnce(&mut Reader<'_>) -> Result<T, BoundedDecodeError>,
) -> Result<Option<T>, BoundedDecodeError> {
    match take_u8(r)? {
        0 => Ok(None),
        1 => Ok(Some(f(r)?)),
        tag => Err(BoundedDecodeError::InvalidTag { what, tag }),
    }
}

fn is_bidi_control(ch: char) -> bool {
    matches!(
        ch,
        '\u{202A}'..='\u{202E}'
            | '\u{2066}'..='\u{2069}'
            | '\u{200E}'..='\u{200F}'
            | '\u{061C}'
    )
}

fn is_c1_control(ch: char) -> bool {
    ('\u{0080}'..='\u{009F}').contains(&ch)
}

fn is_disallowed_action_id_char(ch: char) -> bool {
    is_bidi_control(ch) || ch < '\x20' || ch == '\x7F' || is_c1_control(ch)
}

/// Strip ANSI CSI/OSC sequences, disallowed ASCII & C1 control characters (including 8-bit CSI
/// `U+009B`), and Unicode BiDi override characters from `raw`, truncating cleanly to `max_chars`
/// Unicode scalar values.
pub(crate) fn sanitize_text(raw: &str, allow_multiline: bool, max_chars: usize, stats: &mut DecodeStats) -> String {
    // Most of it is printable ASCII, in which there is nothing to strip. Ids are asked for very often.
    if raw.len() <= max_chars && raw.is_ascii() && !raw.bytes().any(|b| b.is_ascii_control()) {
        return raw.to_owned();
    }
    strip_text(raw, allow_multiline, max_chars, stats)
}

fn strip_text(raw: &str, allow_multiline: bool, max_chars: usize, stats: &mut DecodeStats) -> String {
    let mut out = String::new();
    let mut chars = raw.chars().peekable();
    let mut kept = 0_usize;
    let mut in_csi = false;
    let mut in_osc = false;
    let mut osc_saw_esc = false;
    while let Some(ch) = chars.next() {
        if in_osc {
            stats.control_chars_stripped = stats.control_chars_stripped.saturating_add(1);
            if osc_saw_esc {
                osc_saw_esc = false;
                if ch == '\\' {
                    in_osc = false;
                } else if ch == '\x1B' {
                    osc_saw_esc = true;
                }
            } else if ch == '\x07' || ch == '\u{009C}' {
                in_osc = false;
            } else if ch == '\x1B' {
                osc_saw_esc = true;
            }
            continue;
        }
        if in_csi {
            stats.control_chars_stripped = stats.control_chars_stripped.saturating_add(1);
            if ('\u{0040}'..='\u{007E}').contains(&ch) {
                in_csi = false;
            }
            continue;
        }
        if ch == '\x1B' {
            stats.control_chars_stripped = stats.control_chars_stripped.saturating_add(1);
            match chars.peek().copied() {
                Some('[') => {
                    let _ = chars.next();
                    stats.control_chars_stripped = stats.control_chars_stripped.saturating_add(1);
                    in_csi = true;
                }
                Some(']') => {
                    let _ = chars.next();
                    stats.control_chars_stripped = stats.control_chars_stripped.saturating_add(1);
                    in_osc = true;
                }
                _ => {}
            }
            continue;
        }
        if ch == '\u{009B}' {
            stats.control_chars_stripped = stats.control_chars_stripped.saturating_add(1);
            in_csi = true;
            continue;
        }
        if ch == '\u{009D}' {
            stats.control_chars_stripped = stats.control_chars_stripped.saturating_add(1);
            in_osc = true;
            continue;
        }
        if is_bidi_control(ch) {
            stats.bidi_chars_stripped = stats.bidi_chars_stripped.saturating_add(1);
            continue;
        }
        let is_ctrl = ch < '\x20' || ch == '\x7F' || is_c1_control(ch);
        if is_ctrl && !(allow_multiline && matches!(ch, '\n' | '\t')) {
            stats.control_chars_stripped = stats.control_chars_stripped.saturating_add(1);
            continue;
        }
        if kept >= max_chars {
            stats.text_chars_truncated = stats.text_chars_truncated.saturating_add(1);
            continue;
        }
        out.push(ch);
        kept = kept.saturating_add(1);
    }
    out
}

/// Strip BiDi and ASCII control characters from an identifier string (never allowing newlines).
pub(crate) fn sanitize_identifier(raw: &str) -> String {
    let mut dummy = DecodeStats::default();
    sanitize_text(raw, false, 256, &mut dummy)
}

fn take_sanitized_str(
    r: &mut Reader<'_>,
    what: &'static str,
    allow_multiline: bool,
    max_chars: usize,
    stats: &mut DecodeStats,
) -> Result<String, BoundedDecodeError> {
    let raw = take_str_raw(r, what)?;
    Ok(sanitize_text(&raw, allow_multiline, max_chars, stats))
}

// Codec helpers for non-View structs (bounds checked via `rem_bytes`).
fn dec_err(e: BoundedDecodeError) -> DecodeError {
    DecodeError(e.to_string())
}

// ========================================================================= Geometry & style types

#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct Edges {
    pub top: f32,
    pub right: f32,
    pub bottom: f32,
    pub left: f32,
}

impl Edges {
    pub const ZERO: Edges = Edges {
        top: 0.0,
        right: 0.0,
        bottom: 0.0,
        left: 0.0,
    };

    pub const fn all(v: f32) -> Self {
        Self {
            top: v,
            right: v,
            bottom: v,
            left: v,
        }
    }

    pub const fn xy(x: f32, y: f32) -> Self {
        Self {
            top: y,
            right: x,
            bottom: y,
            left: x,
        }
    }

    pub const fn trbl(top: f32, right: f32, bottom: f32, left: f32) -> Self {
        Self {
            top,
            right,
            bottom,
            left,
        }
    }

    pub fn horiz(self) -> f32 {
        self.left + self.right
    }

    pub fn vert(self) -> f32 {
        self.top + self.bottom
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_f32(o, self.top);
        put_f32(o, self.right);
        put_f32(o, self.bottom);
        put_f32(o, self.left);
    }

    fn decode_finite(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        Ok(Self {
            top: take_f32_finite(r, "Edges.top")?,
            right: take_f32_finite(r, "Edges.right")?,
            bottom: take_f32_finite(r, "Edges.bottom")?,
            left: take_f32_finite(r, "Edges.left")?,
        })
    }
}

impl From<f32> for Edges {
    fn from(v: f32) -> Self {
        Self::all(v)
    }
}

impl From<(f32, f32)> for Edges {
    fn from((x, y): (f32, f32)) -> Self {
        Self::xy(x, y)
    }
}

/// Per-corner border radius in logical pixels.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct Radius {
    pub tl: f32,
    pub tr: f32,
    pub br: f32,
    pub bl: f32,
}

impl Radius {
    pub const ZERO: Radius = Radius {
        tl: 0.0,
        tr: 0.0,
        br: 0.0,
        bl: 0.0,
    };

    pub const fn all(r: f32) -> Self {
        Self {
            tl: r,
            tr: r,
            br: r,
            bl: r,
        }
    }

    pub const fn top(r: f32) -> Self {
        Self {
            tl: r,
            tr: r,
            br: 0.0,
            bl: 0.0,
        }
    }

    pub const fn bottom(r: f32) -> Self {
        Self {
            tl: 0.0,
            tr: 0.0,
            br: r,
            bl: r,
        }
    }

    pub const fn left(r: f32) -> Self {
        Self {
            tl: r,
            tr: 0.0,
            br: 0.0,
            bl: r,
        }
    }

    pub const fn right(r: f32) -> Self {
        Self {
            tl: 0.0,
            tr: r,
            br: r,
            bl: 0.0,
        }
    }

    pub fn is_zero(self) -> bool {
        self.tl <= 0.0 && self.tr <= 0.0 && self.br <= 0.0 && self.bl <= 0.0
    }

    pub fn max_corner(self) -> f32 {
        self.tl.max(self.tr).max(self.br).max(self.bl)
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_f32(o, self.tl);
        put_f32(o, self.tr);
        put_f32(o, self.br);
        put_f32(o, self.bl);
    }

    fn decode_finite(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        Ok(Self {
            tl: take_f32_finite(r, "Radius.tl")?,
            tr: take_f32_finite(r, "Radius.tr")?,
            br: take_f32_finite(r, "Radius.br")?,
            bl: take_f32_finite(r, "Radius.bl")?,
        })
    }
}

impl From<f32> for Radius {
    fn from(r: f32) -> Self {
        Self::all(r)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
// ---- Edges
pub enum BorderStyle {
    #[default]
    Solid,
    Dashed,
    Dotted,
}

impl BorderStyle {
    fn to_tag(self) -> u8 {
        match self {
            Self::Solid => 0,
            Self::Dashed => 1,
            Self::Dotted => 2,
        }
    }
    fn from_tag(tag: u8) -> Result<Self, BoundedDecodeError> {
        match tag {
            0 => Ok(Self::Solid),
            1 => Ok(Self::Dashed),
            2 => Ok(Self::Dotted),
            _ => Err(BoundedDecodeError::InvalidTag {
                what: "BorderStyle",
                tag,
            }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct Border {
    pub width: f32,
    pub color: Color,
    pub style: BorderStyle,
}

impl Border {
    pub const NONE: Border = Border {
        width: 0.0,
        color: Color::TRANSPARENT,
        style: BorderStyle::Solid,
    };

    pub const fn new(width: f32, color: Color) -> Self {
        Self {
            width,
            color,
            style: BorderStyle::Solid,
        }
    }

    pub const fn styled(width: f32, color: Color, style: BorderStyle) -> Self {
        Self { width, color, style }
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_f32(o, self.width);
        o.write_codec(&self.color);
        put_u8(o, self.style.to_tag());
    }

    fn decode_finite(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        Ok(Self {
            width: take_f32_finite(r, "Border.width")?,
            color: take_color(r)?,
            style: BorderStyle::from_tag(take_u8(r)?)?,
        })
    }

    fn decode_finite_bounded(r: &mut Reader<'_>, bounds: &ViewBounds) -> Result<Self, BoundedDecodeError> {
        let b = Self::decode_finite(r)?;
        if !bounds.allow_typed_actions && b.style != BorderStyle::Solid {
            return Err(BoundedDecodeError::BorderStyleNotAllowed);
        }
        Ok(b)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct BorderSides {
    pub top: Option<Border>,
    pub right: Option<Border>,
    pub bottom: Option<Border>,
    pub left: Option<Border>,
}

impl BorderSides {
    pub fn is_empty(&self) -> bool {
        [self.top, self.right, self.bottom, self.left]
            .into_iter()
            .flatten()
            .all(|b| b.width <= 0.0 || b.color.a == 0)
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_opt(o, &self.top, |out, b| b.encode_raw(out));
        put_opt(o, &self.right, |out, b| b.encode_raw(out));
        put_opt(o, &self.bottom, |out, b| b.encode_raw(out));
        put_opt(o, &self.left, |out, b| b.encode_raw(out));
    }

    fn decode_bounded(r: &mut Reader<'_>, bounds: &ViewBounds) -> Result<Self, BoundedDecodeError> {
        Ok(Self {
            top: take_opt(r, "BorderSides.top", |rd| Border::decode_finite_bounded(rd, bounds))?,
            right: take_opt(r, "BorderSides.right", |rd| Border::decode_finite_bounded(rd, bounds))?,
            bottom: take_opt(r, "BorderSides.bottom", |rd| Border::decode_finite_bounded(rd, bounds))?,
            left: take_opt(r, "BorderSides.left", |rd| Border::decode_finite_bounded(rd, bounds))?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct Outline {
    pub width: f32,
    pub offset: f32,
    pub color: Color,
    pub style: BorderStyle,
}

impl Outline {
    pub const fn new(width: f32, offset: f32, color: Color, style: BorderStyle) -> Self {
        Self {
            width,
            offset,
            color,
            style,
        }
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_f32(o, self.width);
        put_f32(o, self.offset);
        o.write_codec(&self.color);
        put_u8(o, self.style.to_tag());
    }

    fn decode_bounded(r: &mut Reader<'_>, bounds: &ViewBounds) -> Result<Self, BoundedDecodeError> {
        let width = take_f32_finite(r, "Outline.width")?;
        let offset = take_f32_finite(r, "Outline.offset")?;
        let color = take_color(r)?;
        let style = BorderStyle::from_tag(take_u8(r)?)?;
        if !bounds.allow_typed_actions && style != BorderStyle::Solid {
            return Err(BoundedDecodeError::BorderStyleNotAllowed);
        }
        Ok(Self {
            width,
            offset,
            color,
            style,
        })
    }
}

// ---- Effects
pub const MAX_GRADIENT_STOPS: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct BoxShadow {
    pub offset_x: f32,
    pub offset_y: f32,
    pub blur: f32,
    pub spread: f32,
    pub color: Color,
}

impl BoxShadow {
    pub const fn new(offset_x: f32, offset_y: f32, blur: f32, spread: f32, color: Color) -> Self {
        Self {
            offset_x,
            offset_y,
            blur,
            spread,
            color,
        }
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_f32(o, self.offset_x);
        put_f32(o, self.offset_y);
        put_f32(o, self.blur);
        put_f32(o, self.spread);
        o.write_codec(&self.color);
    }

    fn decode_finite(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        Ok(Self {
            offset_x: take_f32_finite(r, "BoxShadow.offset_x")?,
            offset_y: take_f32_finite(r, "BoxShadow.offset_y")?,
            blur: take_f32_finite(r, "BoxShadow.blur")?,
            spread: take_f32_finite(r, "BoxShadow.spread")?,
            color: take_color(r)?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct GradientStop {
    pub offset: f32,
    pub color: Color,
}

impl GradientStop {
    pub const fn new(offset: f32, color: Color) -> Self {
        Self { offset, color }
    }
}

/// Clamp gradient stop offsets into `[0.0, 1.0]` and raise each offset to at least the
/// running maximum so native (`tiny-skia`) and browser `<canvas>` follow CSS Images 3 §3.4.3.
pub(crate) fn normalize_gradient_stops(stops: &mut [GradientStop]) {
    let mut prev = 0.0_f32;
    for s in stops {
        let off = if s.offset.is_finite() {
            s.offset.clamp(0.0, 1.0)
        } else {
            0.0
        };
        let clamped = off.max(prev);
        s.offset = clamped;
        prev = clamped;
    }
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct LinearGradient {
    pub angle_deg: f32,
    pub stops: BoundedList<GradientStop, MAX_GRADIENT_STOPS>,
}

/// Horizontal x-axis color gradient painted strictly inside a [`DrawCmd::Text`]'s glyph masks.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct TextGradient {
    pub x0: f32,
    pub x1: f32,
    pub stops: BoundedList<GradientStop, MAX_GRADIENT_STOPS>,
}

impl TextGradient {
    pub fn new(x0: f32, x1: f32, mut stops: Vec<GradientStop>) -> Self {
        stops.truncate(MAX_GRADIENT_STOPS);
        normalize_gradient_stops(&mut stops);
        Self {
            x0: if x0.is_finite() { x0 } else { 0.0 },
            x1: if x1.is_finite() { x1 } else { 0.0 },
            stops: BoundedList(stops),
        }
    }
}

impl LinearGradient {
    pub fn new(angle_deg: f32, mut stops: Vec<GradientStop>) -> Self {
        stops.truncate(MAX_GRADIENT_STOPS);
        normalize_gradient_stops(&mut stops);
        Self {
            angle_deg,
            stops: BoundedList(stops),
        }
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_f32(o, self.angle_deg);
        put_u32(o, self.stops.len() as u32);
        for s in &self.stops {
            put_f32(o, s.offset);
            o.write_codec(&s.color);
        }
    }

    fn decode_bounded(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        let angle_deg = take_f32_finite(r, "LinearGradient.angle_deg")?;
        let count = take_len_checked(r, "LinearGradient.stops", 8)?;
        if count > MAX_GRADIENT_STOPS {
            return Err(BoundedDecodeError::GradientTooManyStops {
                count,
                max: MAX_GRADIENT_STOPS,
            });
        }
        let mut stops = Vec::with_capacity(count);
        for _ in 0..count {
            stops.push(GradientStop {
                offset: take_f32_finite(r, "GradientStop.offset")?,
                color: take_color(r)?,
            });
        }
        normalize_gradient_stops(&mut stops);
        Ok(Self {
            angle_deg,
            stops: BoundedList(stops),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct EdgeFade {
    pub top: f32,
    pub right: f32,
    pub bottom: f32,
    pub left: f32,
    pub solid_fraction: f32,
}

impl EdgeFade {
    pub fn is_empty(&self) -> bool {
        self.top <= 0.0 && self.right <= 0.0 && self.bottom <= 0.0 && self.left <= 0.0
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_f32(o, self.top);
        put_f32(o, self.right);
        put_f32(o, self.bottom);
        put_f32(o, self.left);
        put_f32(o, self.solid_fraction);
    }

    fn decode_finite(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        Ok(Self {
            top: take_f32_finite(r, "EdgeFade.top")?,
            right: take_f32_finite(r, "EdgeFade.right")?,
            bottom: take_f32_finite(r, "EdgeFade.bottom")?,
            left: take_f32_finite(r, "EdgeFade.left")?,
            solid_fraction: take_f32_finite(r, "EdgeFade.solid_fraction")?,
        })
    }
}

// ---- Placement
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct Insets {
    pub top: Option<f32>,
    pub right: Option<f32>,
    pub bottom: Option<f32>,
    pub left: Option<f32>,
}

impl Insets {
    pub const fn trbl(top: Option<f32>, right: Option<f32>, bottom: Option<f32>, left: Option<f32>) -> Self {
        Self {
            top,
            right,
            bottom,
            left,
        }
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_opt_f32(o, self.top);
        put_opt_f32(o, self.right);
        put_opt_f32(o, self.bottom);
        put_opt_f32(o, self.left);
    }

    fn decode_finite(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        Ok(Self {
            top: take_opt(r, "Insets.top", |rd| take_f32_finite(rd, "Insets.top"))?,
            right: take_opt(r, "Insets.right", |rd| take_f32_finite(rd, "Insets.right"))?,
            bottom: take_opt(r, "Insets.bottom", |rd| take_f32_finite(rd, "Insets.bottom"))?,
            left: take_opt(r, "Insets.left", |rd| take_f32_finite(rd, "Insets.left"))?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct SignedEdges {
    pub top: f32,
    pub right: f32,
    pub bottom: f32,
    pub left: f32,
}

impl SignedEdges {
    pub const ZERO: SignedEdges = SignedEdges {
        top: 0.0,
        right: 0.0,
        bottom: 0.0,
        left: 0.0,
    };

    pub const fn trbl(top: f32, right: f32, bottom: f32, left: f32) -> Self {
        Self {
            top,
            right,
            bottom,
            left,
        }
    }

    pub const fn xy(x: f32, y: f32) -> Self {
        Self {
            top: y,
            right: x,
            bottom: y,
            left: x,
        }
    }

    pub const fn all(v: f32) -> Self {
        Self {
            top: v,
            right: v,
            bottom: v,
            left: v,
        }
    }

    pub fn is_zero(&self) -> bool {
        self.top == 0.0 && self.right == 0.0 && self.bottom == 0.0 && self.left == 0.0
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_f32(o, self.top);
        put_f32(o, self.right);
        put_f32(o, self.bottom);
        put_f32(o, self.left);
    }

    fn decode_finite(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        Ok(Self {
            top: take_f32_finite(r, "SignedEdges.top")?,
            right: take_f32_finite(r, "SignedEdges.right")?,
            bottom: take_f32_finite(r, "SignedEdges.bottom")?,
            left: take_f32_finite(r, "SignedEdges.left")?,
        })
    }
}

// ---- Images
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
pub enum ImageFit {
    #[default]
    Contain,
    Cover,
    Fill,
    ScaleDown,
}

impl ImageFit {
    fn to_tag(self) -> u8 {
        match self {
            Self::Contain => 0,
            Self::Cover => 1,
            Self::Fill => 2,
            Self::ScaleDown => 3,
        }
    }
    fn from_tag(tag: u8) -> Result<Self, BoundedDecodeError> {
        match tag {
            0 => Ok(Self::Contain),
            1 => Ok(Self::Cover),
            2 => Ok(Self::Fill),
            3 => Ok(Self::ScaleDown),
            _ => Err(BoundedDecodeError::InvalidTag { what: "ImageFit", tag }),
        }
    }
}

// ---- Scroll
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
pub enum ScrollAxis {
    None,
    X,
    #[default]
    Y,
    Both,
}

impl ScrollAxis {
    fn to_tag(self) -> u8 {
        match self {
            Self::None => 0,
            Self::X => 1,
            Self::Y => 2,
            Self::Both => 3,
        }
    }
    fn from_tag(tag: u8) -> Result<Self, BoundedDecodeError> {
        match tag {
            0 => Ok(Self::None),
            1 => Ok(Self::X),
            2 => Ok(Self::Y),
            3 => Ok(Self::Both),
            _ => Err(BoundedDecodeError::InvalidTag {
                what: "ScrollAxis",
                tag,
            }),
        }
    }
}

// ---- Text
/// More names than any list of families has. `View::font_stack` keeps to it and says so; a longer list is refused where it is read.
pub const MAX_FONT_STACK_LEN: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
pub enum WhiteSpace {
    #[default]
    Normal,
    Pre,
    PreWrap,
    NoWrap,
}

impl WhiteSpace {
    fn to_tag(self) -> u8 {
        match self {
            Self::Normal => 0,
            Self::Pre => 1,
            Self::PreWrap => 2,
            Self::NoWrap => 3,
        }
    }
    fn from_tag(tag: u8) -> Result<Self, BoundedDecodeError> {
        match tag {
            0 => Ok(Self::Normal),
            1 => Ok(Self::Pre),
            2 => Ok(Self::PreWrap),
            3 => Ok(Self::NoWrap),
            _ => Err(BoundedDecodeError::InvalidTag {
                what: "WhiteSpace",
                tag,
            }),
        }
    }
}

fn encode_font_stack(o: &mut impl WireSink, stack: &[String]) {
    put_u32(o, stack.len() as u32);
    for s in stack {
        put_str(o, s);
    }
}

fn decode_font_stack_bounded(
    r: &mut Reader<'_>,
    bounds: &ViewBounds,
    stats: &mut DecodeStats,
) -> Result<Vec<String>, BoundedDecodeError> {
    let len = take_len_checked(r, "font_stack", MIN_STRING_BYTES)?;
    if len > MAX_FONT_STACK_LEN {
        return Err(BoundedDecodeError::LengthPrefixTooLarge {
            what: "font_stack",
            len,
            remaining: MAX_FONT_STACK_LEN,
        });
    }
    if len > 0 && !bounds.allow_typed_actions {
        return Err(BoundedDecodeError::FontStackNotAllowed);
    }
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        out.push(take_sanitized_str(r, "font_stack.item", false, 64, stats)?);
    }
    Ok(out)
}

// ---- Sizes
/// Logical window dimensions published by the host (device pixels stay hidden inside the host).
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct WindowSize {
    pub width: f32,
    pub height: f32,
    pub scale_factor: f32,
}

impl Kind for WindowSize {
    const NAME: &'static str = KIND_WINDOW_SIZE;
    type Key = ();
    type Shape = funga_stroma::StateShape;
}
impl StateKind for WindowSize {
    type Backing = funga_stroma::SnapshotBacking;
    funga_stroma::compared_by_eq!();
    funga_stroma::copied_by_clone!();
}
impl StateOut for WindowSize {}
/// System colour scheme preference reported by the native OS window or browser `matchMedia`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, Codec)]
pub enum ColorScheme {
    #[default]
    Unknown,
    Light,
    Dark,
}

impl Kind for ColorScheme {
    const NAME: &'static str = KIND_COLOR_SCHEME;
    type Key = ();
    type Shape = funga_stroma::StateShape;
}
impl StateKind for ColorScheme {
    type Backing = funga_stroma::SnapshotBacking;
}
impl StateOut for ColorScheme {}
/// Application-supplied width threshold rule mapping logical window width to a named size class.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Codec)]
pub struct SizeClassThreshold {
    pub max_width: f32,
    pub name: String,
}

/// Resolve a named size class using app-supplied thresholds (ordered ascending by `max_width`).
/// Returns `"default"` if `rules` is empty or the last rule's name if `width_px` exceeds all caps.
pub fn resolve_size_class(width_px: f32, rules: &[SizeClassThreshold]) -> &str {
    let w = if width_px.is_finite() { width_px } else { 0.0 };
    for rule in rules {
        if w < rule.max_width {
            return rule.name.as_str();
        }
    }
    rules.last().map(|r| r.name.as_str()).unwrap_or("default")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
pub enum Align {
    #[default]
    Start,
    Center,
    End,
    Stretch,
}

impl Align {
    fn from_tag(tag: u8) -> Result<Self, BoundedDecodeError> {
        match tag {
            0 => Ok(Self::Start),
            1 => Ok(Self::Center),
            2 => Ok(Self::End),
            3 => Ok(Self::Stretch),
            _ => Err(BoundedDecodeError::InvalidTag { what: "Align", tag }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
pub enum Justify {
    #[default]
    Start,
    Center,
    End,
    SpaceBetween,
}

impl Justify {
    fn from_tag(tag: u8) -> Result<Self, BoundedDecodeError> {
        match tag {
            0 => Ok(Self::Start),
            1 => Ok(Self::Center),
            2 => Ok(Self::End),
            3 => Ok(Self::SpaceBetween),
            _ => Err(BoundedDecodeError::InvalidTag { what: "Justify", tag }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
pub enum TextOverflow {
    Clip,
    Ellipsis,
    #[default]
    Wrap,
}

impl TextOverflow {
    fn from_tag(tag: u8) -> Result<Self, BoundedDecodeError> {
        match tag {
            0 => Ok(Self::Clip),
            1 => Ok(Self::Ellipsis),
            2 => Ok(Self::Wrap),
            _ => Err(BoundedDecodeError::InvalidTag {
                what: "TextOverflow",
                tag,
            }),
        }
    }
}

// ---- Font
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, Codec)]
pub enum FontWeight {
    #[default]
    Regular,
    Bold,
    Thin,
    ExtraLight,
    Light,
    Medium,
    SemiBold,
    ExtraBold,
    Black,
    Custom(u16),
}

impl FontWeight {
    pub fn as_u16(self) -> u16 {
        match self {
            Self::Thin => 100,
            Self::ExtraLight => 200,
            Self::Light => 300,
            Self::Regular => 400,
            Self::Medium => 500,
            Self::SemiBold => 600,
            Self::Bold => 700,
            Self::ExtraBold => 800,
            Self::Black => 900,
            Self::Custom(w) => w.clamp(100, 900),
        }
    }

    pub fn from_u16(w: u16) -> Self {
        match w.clamp(100, 900) {
            100 => Self::Thin,
            200 => Self::ExtraLight,
            300 => Self::Light,
            400 => Self::Regular,
            500 => Self::Medium,
            600 => Self::SemiBold,
            700 => Self::Bold,
            800 => Self::ExtraBold,
            900 => Self::Black,
            other => Self::Custom(other),
        }
    }

    fn to_tag(self) -> u8 {
        match self {
            Self::Regular => 0,
            Self::Bold => 1,
            Self::Thin => 2,
            Self::ExtraLight => 3,
            Self::Light => 4,
            Self::Medium => 5,
            Self::SemiBold => 6,
            Self::ExtraBold => 7,
            Self::Black => 8,
            Self::Custom(_) => 9,
        }
    }

    fn encode_raw(self, out: &mut impl WireSink) {
        put_u8(out, self.to_tag());
        if let Self::Custom(w) = self {
            out.write_bytes(&w.clamp(100, 900).to_le_bytes());
        }
    }

    fn decode_bounded(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        let tag = take_u8(r)?;
        match tag {
            0 => Ok(Self::Regular),
            1 => Ok(Self::Bold),
            2 => Ok(Self::Thin),
            3 => Ok(Self::ExtraLight),
            4 => Ok(Self::Light),
            5 => Ok(Self::Medium),
            6 => Ok(Self::SemiBold),
            7 => Ok(Self::ExtraBold),
            8 => Ok(Self::Black),
            9 => {
                let slice = r.take(2).map_err(|_| BoundedDecodeError::ShortInput {
                    need: 2,
                    have: rem_bytes(r),
                })?;
                let arr: [u8; 2] = slice.try_into().map_err(|_| BoundedDecodeError::ShortInput {
                    need: 2,
                    have: slice.len(),
                })?;
                Ok(Self::Custom(u16::from_le_bytes(arr).clamp(100, 900)))
            }
            _ => Err(BoundedDecodeError::InvalidTag {
                what: "FontWeight",
                tag,
            }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, Codec)]
pub enum FontFamily {
    #[default]
    Sans,
    Mono,
}

impl FontFamily {
    fn from_tag(tag: u8) -> Result<Self, BoundedDecodeError> {
        match tag {
            0 => Ok(Self::Sans),
            1 => Ok(Self::Mono),
            _ => Err(BoundedDecodeError::InvalidTag {
                what: "FontFamily",
                tag,
            }),
        }
    }
}

/// Semantic responsive breakpoint class published by the host so applications avoid pixel math.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, Codec)]
pub enum ViewportClass {
    Compact,
    #[default]
    Medium,
    Wide,
}

impl ViewportClass {
    /// Classify `width_px` using the default [`ViewportBreakpoints`].
    pub fn from_width(width_px: f32) -> Self {
        Self::from_width_with(width_px, ViewportBreakpoints::default())
    }

    /// Classify `width_px` using caller-supplied [`ViewportBreakpoints`].
    pub fn from_width_with(width_px: f32, bp: ViewportBreakpoints) -> Self {
        if !width_px.is_finite() || width_px < bp.compact_below {
            Self::Compact
        } else if width_px < bp.medium_below {
            Self::Medium
        } else {
            Self::Wide
        }
    }
}

impl Kind for ViewportClass {
    const NAME: &'static str = KIND_VIEWPORT_CLASS;
    type Key = ();
    type Shape = funga_stroma::StateShape;
}
impl StateKind for ViewportClass {
    type Backing = funga_stroma::SnapshotBacking;
    funga_stroma::compared_by_eq!();
    funga_stroma::copied_by_clone!();
}
impl StateOut for ViewportClass {}
// ---- Icons
pub const MAX_ICON_PATHS: usize = 64;
pub const MAX_ICON_PATH_BYTES: usize = 32_768;

/// One SVG vector primitive normalized in a 24x24 viewBox.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Codec)]
pub struct IconPath {
    pub d: String,
    pub fill: bool,
    pub stroke: bool,
    pub even_odd: bool,
    pub opacity: f32,
}

impl IconPath {
    pub fn stroke(d: impl Into<String>) -> Self {
        Self {
            d: d.into(),
            fill: false,
            stroke: true,
            even_odd: false,
            opacity: 1.0,
        }
    }

    pub fn fill(d: impl Into<String>) -> Self {
        Self {
            d: d.into(),
            fill: true,
            stroke: false,
            even_odd: false,
            opacity: 1.0,
        }
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_str(o, &self.d);
        put_bool(o, self.fill);
        put_bool(o, self.stroke);
        put_bool(o, self.even_odd);
        put_f32(o, self.opacity);
    }

    fn decode_bounded(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        let d_len = take_len_checked(r, "IconPath.d", 1)?;
        if d_len > MAX_ICON_PATH_BYTES {
            return Err(BoundedDecodeError::LengthPrefixTooLarge {
                what: "IconPath.d",
                len: d_len,
                remaining: MAX_ICON_PATH_BYTES,
            });
        }
        let d_slice = r.take(d_len).map_err(|_| BoundedDecodeError::ShortInput {
            need: d_len,
            have: rem_bytes(r),
        })?;
        let d = std::str::from_utf8(d_slice)
            .map_err(|_| BoundedDecodeError::InvalidUtf8)?
            .to_owned();
        let fill = take_bool(r)?;
        let stroke = take_bool(r)?;
        let even_odd = take_bool(r)?;
        let opacity = take_f32_finite(r, "IconPath.opacity")?;
        Ok(Self {
            d,
            fill,
            stroke,
            even_odd,
            opacity,
        })
    }
}

/// Vector icon shape normalized inside a 24x24 viewBox.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Codec)]
pub struct IconShape {
    pub paths: Vec<IconPath>,
    pub stroke_width: f32,
}

impl IconShape {
    pub fn stroke(paths: impl Into<Vec<String>>) -> Self {
        Self {
            paths: paths.into().into_iter().map(IconPath::stroke).collect(),
            stroke_width: 1.5,
        }
    }

    pub fn fill(paths: impl Into<Vec<String>>) -> Self {
        Self {
            paths: paths.into().into_iter().map(IconPath::fill).collect(),
            stroke_width: 1.5,
        }
    }

    pub fn with_stroke_width(mut self, width: f32) -> Self {
        self.stroke_width = width;
        self
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_u32(o, self.paths.len() as u32);
        for p in &self.paths {
            p.encode_raw(o);
        }
        put_f32(o, self.stroke_width);
    }

    fn decode_bounded(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        let len = take_len_checked(r, "IconShape.paths", 8)?;
        if len > MAX_ICON_PATHS {
            return Err(BoundedDecodeError::LengthPrefixTooLarge {
                what: "IconShape.paths",
                len,
                remaining: MAX_ICON_PATHS,
            });
        }
        let mut paths = Vec::with_capacity(len);
        for _ in 0..len {
            paths.push(IconPath::decode_bounded(r)?);
        }
        let stroke_width = take_f32_finite(r, "IconShape.stroke_width")?;
        Ok(Self { paths, stroke_width })
    }
}

/// Icon source: inline shape (trusted views only) or host-resolved name (permitted in foreign views).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Codec)]
pub enum IconSource {
    Shape(IconShape),
    Named(String),
}

impl IconSource {
    fn encode_raw(&self, o: &mut impl WireSink) {
        match self {
            Self::Shape(shape) => {
                put_u8(o, 0);
                shape.encode_raw(o);
            }
            Self::Named(name) => {
                put_u8(o, 1);
                put_str(o, name);
            }
        }
    }

    fn decode_bounded(
        r: &mut Reader<'_>,
        bounds: &ViewBounds,
        stats: &mut DecodeStats,
    ) -> Result<Self, BoundedDecodeError> {
        match take_u8(r)? {
            0 => {
                if !bounds.allow_typed_actions {
                    return Err(BoundedDecodeError::IconShapeNotAllowed);
                }
                Ok(Self::Shape(IconShape::decode_bounded(r)?))
            }
            1 => {
                let name = take_sanitized_str(r, "IconSource.Named", false, 64, stats)?;
                Ok(Self::Named(name))
            }
            tag => Err(BoundedDecodeError::InvalidTag {
                what: "IconSource",
                tag,
            }),
        }
    }
}

// ========================================================================= Action targets

/// Interactive action target attached to a container or text input.
///
/// - `Typed` is reserved strictly for trusted native views and refused by the untrusted decoder.
/// - `PluginAction` is the only variant permitted inside untrusted guest views.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Codec)]
pub enum ActionTarget {
    Typed {
        kind: BoundedText<HOST_MAX_ACTION_KIND_BYTES>,
        key: BoundedList<u8, HOST_MAX_ACTION_PAYLOAD_BYTES>,
        payload: BoundedList<u8, HOST_MAX_ACTION_PAYLOAD_BYTES>,
    },
    PluginAction {
        action_id: ActionId,
        payload: BoundedList<u8, HOST_MAX_ACTION_PAYLOAD_BYTES>,
    },
}

impl ActionTarget {
    pub fn typed(kind: impl Into<String>, key: Vec<u8>, payload: Vec<u8>) -> Self {
        Self::Typed {
            kind: BoundedText(kind.into()),
            key: BoundedList(key),
            payload: BoundedList(payload),
        }
    }

    pub fn plugin_action(action_id: impl Into<String>, payload: Vec<u8>) -> Self {
        Self::PluginAction {
            action_id: ActionId(action_id.into()),
            payload: BoundedList(payload),
        }
    }

    #[cfg_attr(not(feature = "host"), allow(dead_code))]
    pub(crate) fn with_payload(&self, payload: Vec<u8>) -> Self {
        match self {
            Self::Typed { kind, key, .. } => Self::Typed {
                kind: kind.clone(),
                key: key.clone(),
                payload: BoundedList(payload),
            },
            Self::PluginAction { action_id, .. } => Self::PluginAction {
                action_id: action_id.clone(),
                payload: BoundedList(payload),
            },
        }
    }

    pub(crate) fn encode_raw(&self, o: &mut impl WireSink) {
        match self {
            Self::Typed { kind, key, payload } => {
                put_u8(o, 0);
                put_str(o, kind);
                put_bytes(o, key);
                put_bytes(o, payload);
            }
            Self::PluginAction { action_id, payload } => {
                put_u8(o, 1);
                put_str(o, action_id);
                put_bytes(o, payload);
            }
        }
    }

    pub(crate) fn decode_bounded(
        r: &mut Reader<'_>,
        bounds: &ViewBounds,
        stats: &mut DecodeStats,
    ) -> Result<Self, BoundedDecodeError> {
        match take_u8(r)? {
            0 => {
                if !bounds.allow_typed_actions {
                    stats.blocked_typed_actions = stats.blocked_typed_actions.saturating_add(1);
                    return Err(BoundedDecodeError::TypedActionForbidden);
                }
                let kind = take_sanitized_str(r, "ActionTarget.kind", false, HOST_MAX_ACTION_KIND_BYTES, stats)?;
                let key = take_bytes_checked(r, "ActionTarget.key", bounds.max_action_payload_bytes)?;
                let payload_len = take_len_checked(r, "ActionTarget.payload", 1)?;
                if payload_len > bounds.max_action_payload_bytes {
                    stats.rejected_action_payloads = stats.rejected_action_payloads.saturating_add(1);
                    return Err(BoundedDecodeError::ActionPayloadTooLarge {
                        len: payload_len,
                        max: bounds.max_action_payload_bytes,
                    });
                }
                let payload_slice = r.take(payload_len).map_err(|_| BoundedDecodeError::ShortInput {
                    need: payload_len,
                    have: rem_bytes(r),
                })?;
                let mut payload = Vec::with_capacity(payload_len);
                payload.extend_from_slice(payload_slice);
                Ok(Self::Typed {
                    kind: BoundedText(kind),
                    key: BoundedList(key),
                    payload: BoundedList(payload),
                })
            }
            1 => {
                let raw_id_len = take_len_checked(r, "ActionTarget.action_id", 1)?;
                if raw_id_len == 0 {
                    stats.rejected_action_ids = stats.rejected_action_ids.saturating_add(1);
                    return Err(BoundedDecodeError::InvalidActionId {
                        reason: "action_id must not be empty",
                    });
                }
                if raw_id_len > bounds.max_action_id_bytes {
                    stats.rejected_action_ids = stats.rejected_action_ids.saturating_add(1);
                    return Err(BoundedDecodeError::ActionIdTooLarge {
                        len: raw_id_len,
                        max: bounds.max_action_id_bytes,
                    });
                }
                let id_slice = r.take(raw_id_len).map_err(|_| BoundedDecodeError::ShortInput {
                    need: raw_id_len,
                    have: rem_bytes(r),
                })?;
                let id_str = std::str::from_utf8(id_slice).map_err(|_| BoundedDecodeError::InvalidUtf8)?;
                if id_str.chars().any(is_disallowed_action_id_char) {
                    stats.rejected_action_ids = stats.rejected_action_ids.saturating_add(1);
                    return Err(BoundedDecodeError::InvalidActionId {
                        reason: "action_id contains disallowed control or BiDi character",
                    });
                }
                let action_id = ActionId(id_str.to_owned());
                let payload_len = take_len_checked(r, "ActionTarget.payload", 1)?;
                if payload_len > bounds.max_action_payload_bytes {
                    stats.rejected_action_payloads = stats.rejected_action_payloads.saturating_add(1);
                    return Err(BoundedDecodeError::ActionPayloadTooLarge {
                        len: payload_len,
                        max: bounds.max_action_payload_bytes,
                    });
                }
                let payload_slice = r.take(payload_len).map_err(|_| BoundedDecodeError::ShortInput {
                    need: payload_len,
                    have: rem_bytes(r),
                })?;
                let mut payload = Vec::with_capacity(payload_len);
                payload.extend_from_slice(payload_slice);
                Ok(Self::PluginAction {
                    action_id,
                    payload: BoundedList(payload),
                })
            }
            tag => Err(BoundedDecodeError::InvalidTag {
                what: "ActionTarget",
                tag,
            }),
        }
    }
}

// ========================================================================= View AST

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TextSpan {
    pub text: String,
    pub size: Option<f32>,
    pub weight: Option<FontWeight>,
    pub family: Option<FontFamily>,
    pub color: Option<Color>,
    pub bg: Option<Color>,
    pub border: Option<Border>,
    pub radius: Option<Radius>,
    pub pad_x: f32,
    pub pad_y: f32,
    // ---- Text
    pub italic: Option<bool>,
    pub font_stack: Option<Vec<String>>,
    pub letter_spacing: Option<f32>,
    pub tabular_nums: Option<bool>,
    pub underline: Option<bool>,
    pub strikethrough: Option<bool>,
}

impl TextSpan {
    pub fn plain(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            size: None,
            weight: None,
            family: None,
            color: None,
            bg: None,
            border: None,
            radius: None,
            pad_x: 0.0,
            pad_y: 0.0,
            italic: None,
            font_stack: None,
            letter_spacing: None,
            tabular_nums: None,
            underline: None,
            strikethrough: None,
        }
    }

    pub fn size(mut self, size: f32) -> Self {
        self.size = Some(size);
        self
    }
    pub fn bold(mut self) -> Self {
        self.weight = Some(FontWeight::Bold);
        self
    }
    pub fn regular(mut self) -> Self {
        self.weight = Some(FontWeight::Regular);
        self
    }
    pub fn weight(mut self, weight: FontWeight) -> Self {
        self.weight = Some(weight);
        self
    }
    pub fn mono(mut self) -> Self {
        self.family = Some(FontFamily::Mono);
        self
    }
    pub fn sans(mut self) -> Self {
        self.family = Some(FontFamily::Sans);
        self
    }
    pub fn family(mut self, family: FontFamily) -> Self {
        self.family = Some(family);
        self
    }
    pub fn color(mut self, color: Color) -> Self {
        self.color = Some(color);
        self
    }
    pub fn bg(mut self, bg: Color) -> Self {
        self.bg = Some(bg);
        self
    }
    pub fn border(mut self, width: f32, color: Color) -> Self {
        self.border = Some(Border::new(width, color));
        self
    }
    pub fn radius(mut self, radius: impl Into<Radius>) -> Self {
        self.radius = Some(radius.into());
        self
    }
    pub fn pad_x(mut self, pad_x: f32) -> Self {
        self.pad_x = pad_x;
        self
    }
    pub fn pad_y(mut self, pad_y: f32) -> Self {
        self.pad_y = pad_y;
        self
    }
    // ---- Text
    pub fn italic(mut self, italic: bool) -> Self {
        self.italic = Some(italic);
        self
    }
    pub fn font_stack(mut self, stack: impl Into<Vec<String>>) -> Self {
        self.font_stack = Some(stack.into());
        self
    }
    pub fn letter_spacing(mut self, px: f32) -> Self {
        self.letter_spacing = Some(px);
        self
    }
    pub fn tabular_nums(mut self, enabled: bool) -> Self {
        self.tabular_nums = Some(enabled);
        self
    }
    pub fn underline(mut self, enabled: bool) -> Self {
        self.underline = Some(enabled);
        self
    }
    pub fn strikethrough(mut self, enabled: bool) -> Self {
        self.strikethrough = Some(enabled);
        self
    }

    pub fn has_pill(&self) -> bool {
        self.bg.is_some() || self.border.is_some_and(|b| b.width > 0.0 && b.color.a > 0)
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_str(o, &self.text);
        put_opt_f32(o, self.size);
        put_opt(o, &self.weight, |out, w| w.encode_raw(out));
        put_opt(o, &self.family, |out, f| out.write_codec(f));
        put_opt_color(o, &self.color);
        put_opt_color(o, &self.bg);
        put_opt(o, &self.border, |out, b| b.encode_raw(out));
        put_opt(o, &self.radius, |out, rad| rad.encode_raw(out));
        put_f32(o, self.pad_x);
        put_f32(o, self.pad_y);
        put_opt(o, &self.italic, |out, v| put_bool(out, *v));
        put_opt(o, &self.font_stack, |out, s| encode_font_stack(out, s));
        put_opt_f32(o, self.letter_spacing);
        put_opt(o, &self.tabular_nums, |out, v| put_bool(out, *v));
        put_opt(o, &self.underline, |out, v| put_bool(out, *v));
        put_opt(o, &self.strikethrough, |out, v| put_bool(out, *v));
    }

    fn decode_bounded(
        r: &mut Reader<'_>,
        allow_multiline: bool,
        bounds: &ViewBounds,
        stats: &mut DecodeStats,
    ) -> Result<Self, BoundedDecodeError> {
        let text = take_sanitized_str(r, "TextSpan.text", allow_multiline, bounds.max_text_chars, stats)?;
        let size = take_opt(r, "TextSpan.size", |rd| take_f32_finite(rd, "TextSpan.size"))?;
        let weight = take_opt(r, "TextSpan.weight", FontWeight::decode_bounded)?;
        let family = take_opt(r, "TextSpan.family", |rd| FontFamily::from_tag(take_u8(rd)?))?;
        let color = take_opt(r, "TextSpan.color", take_color)?;
        let bg = take_opt(r, "TextSpan.bg", take_color)?;
        let border = take_opt(r, "TextSpan.border", |rd| Border::decode_finite_bounded(rd, bounds))?;
        let radius = take_opt(r, "TextSpan.radius", Radius::decode_finite)?;
        let pad_x = take_f32_finite(r, "TextSpan.pad_x")?;
        let pad_y = take_f32_finite(r, "TextSpan.pad_y")?;
        let italic = take_opt(r, "TextSpan.italic", take_bool)?;
        let font_stack = take_opt(r, "TextSpan.font_stack", |rd| {
            decode_font_stack_bounded(rd, bounds, stats)
        })?;
        let letter_spacing = take_opt(r, "TextSpan.letter_spacing", |rd| {
            take_f32_finite(rd, "TextSpan.letter_spacing")
        })?;
        let tabular_nums = take_opt(r, "TextSpan.tabular_nums", take_bool)?;
        let underline = take_opt(r, "TextSpan.underline", take_bool)?;
        let strikethrough = take_opt(r, "TextSpan.strikethrough", take_bool)?;
        Ok(Self {
            text,
            size,
            weight,
            family,
            color,
            bg,
            border,
            radius,
            pad_x,
            pad_y,
            italic,
            font_stack,
            letter_spacing,
            tabular_nums,
            underline,
            strikethrough,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ContainerStyle {
    pub id: Option<String>,
    pub bg: Option<Color>,
    pub hover_bg: Option<Color>,
    pub border: Option<Border>,
    pub hover_border: Option<Border>,
    pub focused_border: Option<Border>,
    pub radius: Radius,
    pub padding: Edges,
    pub width: Option<f32>,
    pub height: Option<f32>,
    pub max_width: Option<f32>,
    pub max_height: Option<f32>,
    pub min_width: Option<f32>,
    pub min_height: Option<f32>,
    pub grow: f32,
    pub clip: bool,
    pub action: Option<ActionTarget>,
    pub disabled: bool,
    pub focusable: bool,
    // ---- Edges
    pub border_sides: Option<BorderSides>,
    pub outline: Option<Outline>,
    // ---- Effects
    pub shadow: Option<BoxShadow>,
    pub gradient: Option<LinearGradient>,
    pub edge_fade: Option<EdgeFade>,
    // ---- Placement
    pub inset: Option<Insets>,
    pub margin: SignedEdges,
    /// Paint order among siblings of the same container only; negative values still paint
    /// above the parent container's background (unlike CSS stacking contexts).
    pub z_index: i32,
    // ---- Scroll
    /// Sticky heading flag. Supported only inside `ViewNode::VirtualList`, and only while the
    /// heading row remains inside the provided row window.
    pub sticky: bool,
    // ---- Sizes
    pub width_fraction: Option<f32>,
    pub height_fraction: Option<f32>,
}

impl ContainerStyle {
    fn encode_raw(&self, o: &mut impl WireSink) {
        put_opt_str(o, &self.id);
        put_opt_color(o, &self.bg);
        put_opt_color(o, &self.hover_bg);
        put_opt(o, &self.border, |out, b| b.encode_raw(out));
        put_opt(o, &self.hover_border, |out, b| b.encode_raw(out));
        put_opt(o, &self.focused_border, |out, b| b.encode_raw(out));
        self.radius.encode_raw(o);
        self.padding.encode_raw(o);
        put_opt_f32(o, self.width);
        put_opt_f32(o, self.height);
        put_opt_f32(o, self.max_width);
        put_opt_f32(o, self.max_height);
        put_opt_f32(o, self.min_width);
        put_opt_f32(o, self.min_height);
        put_f32(o, self.grow);
        put_bool(o, self.clip);
        put_opt(o, &self.action, |out, a| a.encode_raw(out));
        put_bool(o, self.disabled);
        put_bool(o, self.focusable);
        // Additional fields
        put_opt(o, &self.border_sides, |out, bs| bs.encode_raw(out));
        put_opt(o, &self.outline, |out, ol| ol.encode_raw(out));
        put_opt(o, &self.shadow, |out, sh| sh.encode_raw(out));
        put_opt(o, &self.gradient, |out, g| g.encode_raw(out));
        put_opt(o, &self.edge_fade, |out, ef| ef.encode_raw(out));
        put_opt(o, &self.inset, |out, ins| ins.encode_raw(out));
        self.margin.encode_raw(o);
        o.write_bytes(&self.z_index.to_le_bytes());
        put_bool(o, self.sticky);
        put_opt_f32(o, self.width_fraction);
        put_opt_f32(o, self.height_fraction);
    }

    fn decode_bounded(
        r: &mut Reader<'_>,
        bounds: &ViewBounds,
        stats: &mut DecodeStats,
    ) -> Result<Self, BoundedDecodeError> {
        let id = take_opt(r, "ContainerStyle.id", |rd| {
            take_sanitized_str(rd, "ContainerStyle.id", false, bounds.max_text_chars, stats)
        })?;
        let bg = take_opt(r, "ContainerStyle.bg", take_color)?;
        let hover_bg = take_opt(r, "ContainerStyle.hover_bg", take_color)?;
        let border = take_opt(r, "ContainerStyle.border", |rd| {
            Border::decode_finite_bounded(rd, bounds)
        })?;
        let hover_border = take_opt(r, "ContainerStyle.hover_border", |rd| {
            Border::decode_finite_bounded(rd, bounds)
        })?;
        let focused_border = take_opt(r, "ContainerStyle.focused_border", |rd| {
            Border::decode_finite_bounded(rd, bounds)
        })?;
        let radius = Radius::decode_finite(r)?;
        let padding = Edges::decode_finite(r)?;
        let width = take_opt(r, "ContainerStyle.width", |rd| {
            take_f32_finite(rd, "ContainerStyle.width")
        })?;
        let height = take_opt(r, "ContainerStyle.height", |rd| {
            take_f32_finite(rd, "ContainerStyle.height")
        })?;
        let max_width = take_opt(r, "ContainerStyle.max_width", |rd| {
            take_f32_finite(rd, "ContainerStyle.max_width")
        })?;
        let max_height = take_opt(r, "ContainerStyle.max_height", |rd| {
            take_f32_finite(rd, "ContainerStyle.max_height")
        })?;
        let min_width = take_opt(r, "ContainerStyle.min_width", |rd| {
            take_f32_finite(rd, "ContainerStyle.min_width")
        })?;
        let min_height = take_opt(r, "ContainerStyle.min_height", |rd| {
            take_f32_finite(rd, "ContainerStyle.min_height")
        })?;
        let grow = take_f32_finite(r, "ContainerStyle.grow")?;
        let clip = take_bool(r)?;
        let action = take_opt(r, "ContainerStyle.action", |rd| {
            ActionTarget::decode_bounded(rd, bounds, stats)
        })?;
        let disabled = take_bool(r)?;
        let focusable = take_bool(r)?;
        // Additional fields
        let border_sides = take_opt(r, "ContainerStyle.border_sides", |rd| {
            BorderSides::decode_bounded(rd, bounds)
        })?;
        let outline = take_opt(r, "ContainerStyle.outline", |rd| Outline::decode_bounded(rd, bounds))?;
        let shadow = take_opt(r, "ContainerStyle.shadow", BoxShadow::decode_finite)?;
        if shadow.is_some() && !bounds.allow_typed_actions {
            return Err(BoundedDecodeError::ShadowNotAllowed);
        }
        let gradient = take_opt(r, "ContainerStyle.gradient", LinearGradient::decode_bounded)?;
        let edge_fade = take_opt(r, "ContainerStyle.edge_fade", EdgeFade::decode_finite)?;
        if edge_fade.is_some() && !bounds.allow_typed_actions {
            return Err(BoundedDecodeError::EdgeFadeNotAllowed);
        }
        let inset = take_opt(r, "ContainerStyle.inset", Insets::decode_finite)?;
        let margin = SignedEdges::decode_finite(r)?;
        let z_slice = r.take(4).map_err(|_| BoundedDecodeError::ShortInput {
            need: 4,
            have: rem_bytes(r),
        })?;
        let z_arr: [u8; 4] = z_slice.try_into().map_err(|_| BoundedDecodeError::ShortInput {
            need: 4,
            have: z_slice.len(),
        })?;
        let z_index = i32::from_le_bytes(z_arr);
        let sticky = take_bool(r)?;
        let width_fraction = take_opt(r, "ContainerStyle.width_fraction", |rd| {
            take_f32_finite(rd, "ContainerStyle.width_fraction")
        })?;
        let height_fraction = take_opt(r, "ContainerStyle.height_fraction", |rd| {
            take_f32_finite(rd, "ContainerStyle.height_fraction")
        })?;
        Ok(Self {
            id,
            bg,
            hover_bg,
            border,
            hover_border,
            focused_border,
            radius,
            padding,
            width,
            height,
            max_width,
            max_height,
            min_width,
            min_height,
            grow,
            clip,
            action,
            disabled,
            focusable,
            border_sides,
            outline,
            shadow,
            gradient,
            edge_fade,
            inset,
            margin,
            z_index,
            sticky,
            width_fraction,
            height_fraction,
        })
    }
}

/// Raw encoded view bytes carried inside `ViewNode::PluginSlot` for bounded streaming decode.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct UntrustedViewPayload {
    pub bytes: Vec<u8>,
}

impl UntrustedViewPayload {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self { bytes }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ViewNode {
    Box {
        style: ContainerStyle,
        child: Option<Box<ViewNode>>,
    },
    Row {
        style: ContainerStyle,
        gap: f32,
        align: Align,
        justify: Justify,
        wrap: bool,
        children: Vec<ViewNode>,
    },
    Column {
        style: ContainerStyle,
        gap: f32,
        align: Align,
        justify: Justify,
        children: Vec<ViewNode>,
    },
    Stack {
        style: ContainerStyle,
        align: Align,
        children: Vec<ViewNode>,
    },
    Text {
        id: Option<String>,
        text: String,
        size: f32,
        weight: FontWeight,
        family: FontFamily,
        color: Color,
        overflow: TextOverflow,
        max_lines: Option<u32>,
        // ---- Text
        italic: bool,
        font_stack: Vec<String>,
        line_height: Option<f32>,
        letter_spacing: f32,
        tabular_nums: bool,
        underline: bool,
        strikethrough: bool,
        white_space: WhiteSpace,
    },
    RichText {
        id: Option<String>,
        spans: Vec<TextSpan>,
        default_size: f32,
        default_weight: FontWeight,
        default_family: FontFamily,
        default_color: Color,
        overflow: TextOverflow,
        max_lines: Option<u32>,
        // ---- Text
        default_italic: bool,
        default_font_stack: Vec<String>,
        line_height: Option<f32>,
        default_letter_spacing: f32,
        default_tabular_nums: bool,
        default_underline: bool,
        default_strikethrough: bool,
        white_space: WhiteSpace,
    },
    Icon {
        id: Option<String>,
        source: IconSource,
        size: f32,
        stroke_width: Option<f32>,
        rotate_deg: f32,
        color: Color,
    },
    Circle {
        id: Option<String>,
        radius: f32,
        fill: Color,
        border_width: f32,
        border_color: Color,
        halo_radius: Option<f32>,
        halo_color: Option<Color>,
    },
    Divider {
        horizontal: bool,
        thickness: f32,
        color: Color,
    },
    Spacer {
        grow: f32,
        min_px: f32,
    },
    TextInput {
        id: String,
        value: String,
        placeholder: String,
        multiline: bool,
        max_lines: u32,
        masked: bool,
        size: f32,
        weight: FontWeight,
        family: FontFamily,
        color: Color,
        placeholder_color: Color,
        bg: Color,
        border: Border,
        focused_border: Border,
        radius: Radius,
        padding: Edges,
        disabled: bool,
        on_edit: Option<ActionTarget>,
        on_submit: Option<ActionTarget>,
        /// `None`: as high as the font makes it.
        line_height: Option<f32>,
    },
    VirtualList {
        id: Option<String>,
        scroll_id: String,
        total_items: u64,
        first_item_index: u64,
        item_keys: Vec<String>,
        gap: f32,
        padding: Edges,
        show_scrollbar: bool,
        scrollbar_color: Color,
        /// When scrolled to its end, keep following new items appended at the end.
        follows_end: bool,
        items: Vec<ViewNode>,
    },
    PluginSlot {
        id: Option<String>,
        plugin_id: String,
        title_badge: Option<String>,
        max_height: Option<f32>,
        border_color: Color,
        header_bg: Color,
        header_fg: Color,
        body_bg: Color,
        radius: Radius,
        payload: Option<UntrustedViewPayload>,
        fallback_text: String,
    },
    Child {
        frag_key: String,
    },
    Image {
        id: Option<String>,
        image_id: String,
        width: Option<f32>,
        height: Option<f32>,
        fit: ImageFit,
        radius: Radius,
    },
    // ---- Scroll
    ScrollBox {
        style: ContainerStyle,
        scroll_id: String,
        axis: ScrollAxis,
        child: Option<Box<ViewNode>>,
    },
    // ---- States of a style (wire tag 64)
    StateWrap {
        state: StateWrapStyle,
        child: Box<ViewNode>,
    },
    // ---- Overlays (wire tag 65)
    Overlay {
        spec: OverlaySpec,
        anchor: Box<ViewNode>,
        content: Option<Box<ViewNode>>,
    },
    // ---- Tooltip (wire tag 66)
    Tooltip {
        spec: TooltipSpec,
        content: TooltipContent,
        child: Box<ViewNode>,
    },
    // ---- Drag (wire tag 67)
    Drag {
        spec: DragSpec,
        child: Box<ViewNode>,
    },
    // ---- Selecting text (wire tag 68)
    Selectable {
        enabled: bool,
        child: Box<ViewNode>,
    },
    // ---- Links (wire tag 69)
    Links {
        id: Option<String>,
        links: Vec<SpanLink>,
        on_link: Option<ActionTarget>,
        child: Box<ViewNode>,
    },
    // ---- Text field extensions (wire tag 70)
    TextField {
        config: TextFieldConfig,
        child: Box<ViewNode>,
    },
    // ---- Motion (wire tag 71)
    Motion {
        spec: MotionSpec,
        child: Box<ViewNode>,
    },
}

impl Default for ViewNode {
    fn default() -> Self {
        Self::Spacer { grow: 0.0, min_px: 0.0 }
    }
}

impl ViewNode {
    /// Encode iteratively so deep trees cannot overflow the call stack.
    pub(crate) fn encode_iterative(&self, o: &mut impl WireSink) {
        let mut stack: Vec<&ViewNode> = Vec::new();
        stack.push(self);
        while let Some(node) = stack.pop() {
            match node {
                Self::Box { style, child } => {
                    put_u8(o, 0);
                    style.encode_raw(o);
                    match child {
                        None => put_u8(o, 0),
                        Some(ch) => {
                            put_u8(o, 1);
                            stack.push(ch);
                        }
                    }
                }
                Self::Row {
                    style,
                    gap,
                    align,
                    justify,
                    wrap,
                    children,
                } => {
                    put_u8(o, 1);
                    style.encode_raw(o);
                    put_f32(o, *gap);
                    o.write_codec(align);
                    o.write_codec(justify);
                    put_bool(o, *wrap);
                    put_u32(o, children.len() as u32);
                    for ch in children.iter().rev() {
                        stack.push(ch);
                    }
                }
                Self::Column {
                    style,
                    gap,
                    align,
                    justify,
                    children,
                } => {
                    put_u8(o, 2);
                    style.encode_raw(o);
                    put_f32(o, *gap);
                    o.write_codec(align);
                    o.write_codec(justify);
                    put_u32(o, children.len() as u32);
                    for ch in children.iter().rev() {
                        stack.push(ch);
                    }
                }
                Self::Stack { style, align, children } => {
                    put_u8(o, 3);
                    style.encode_raw(o);
                    o.write_codec(align);
                    put_u32(o, children.len() as u32);
                    for ch in children.iter().rev() {
                        stack.push(ch);
                    }
                }
                Self::Text {
                    id,
                    text,
                    size,
                    weight,
                    family,
                    color,
                    overflow,
                    max_lines,
                    italic,
                    font_stack,
                    line_height,
                    letter_spacing,
                    tabular_nums,
                    underline,
                    strikethrough,
                    white_space,
                } => {
                    put_u8(o, 4);
                    put_opt_str(o, id);
                    put_str(o, text);
                    put_f32(o, *size);
                    weight.encode_raw(o);
                    o.write_codec(family);
                    o.write_codec(color);
                    o.write_codec(overflow);
                    put_opt_u32(o, *max_lines);
                    put_bool(o, *italic);
                    encode_font_stack(o, font_stack);
                    put_opt_f32(o, *line_height);
                    put_f32(o, *letter_spacing);
                    put_bool(o, *tabular_nums);
                    put_bool(o, *underline);
                    put_bool(o, *strikethrough);
                    put_u8(o, white_space.to_tag());
                }
                Self::RichText {
                    id,
                    spans,
                    default_size,
                    default_weight,
                    default_family,
                    default_color,
                    overflow,
                    max_lines,
                    default_italic,
                    default_font_stack,
                    line_height,
                    default_letter_spacing,
                    default_tabular_nums,
                    default_underline,
                    default_strikethrough,
                    white_space,
                } => {
                    put_u8(o, 5);
                    put_opt_str(o, id);
                    put_u32(o, spans.len() as u32);
                    for sp in spans {
                        sp.encode_raw(o);
                    }
                    put_f32(o, *default_size);
                    default_weight.encode_raw(o);
                    o.write_codec(default_family);
                    o.write_codec(default_color);
                    o.write_codec(overflow);
                    put_opt_u32(o, *max_lines);
                    put_bool(o, *default_italic);
                    encode_font_stack(o, default_font_stack);
                    put_opt_f32(o, *line_height);
                    put_f32(o, *default_letter_spacing);
                    put_bool(o, *default_tabular_nums);
                    put_bool(o, *default_underline);
                    put_bool(o, *default_strikethrough);
                    put_u8(o, white_space.to_tag());
                }
                Self::Icon {
                    id,
                    source,
                    size,
                    stroke_width,
                    rotate_deg,
                    color,
                } => {
                    put_u8(o, 6);
                    put_opt_str(o, id);
                    source.encode_raw(o);
                    put_f32(o, *size);
                    put_opt_f32(o, *stroke_width);
                    put_f32(o, *rotate_deg);
                    o.write_codec(color);
                }
                Self::Circle {
                    id,
                    radius,
                    fill,
                    border_width,
                    border_color,
                    halo_radius,
                    halo_color,
                } => {
                    put_u8(o, 7);
                    put_opt_str(o, id);
                    put_f32(o, *radius);
                    o.write_codec(fill);
                    put_f32(o, *border_width);
                    o.write_codec(border_color);
                    put_opt_f32(o, *halo_radius);
                    put_opt_color(o, halo_color);
                }
                Self::Divider {
                    horizontal,
                    thickness,
                    color,
                } => {
                    put_u8(o, 8);
                    put_bool(o, *horizontal);
                    put_f32(o, *thickness);
                    o.write_codec(color);
                }
                Self::Spacer { grow, min_px } => {
                    put_u8(o, 9);
                    put_f32(o, *grow);
                    put_f32(o, *min_px);
                }
                Self::TextInput {
                    id,
                    value,
                    placeholder,
                    multiline,
                    max_lines,
                    masked,
                    size,
                    weight,
                    family,
                    color,
                    placeholder_color,
                    bg,
                    border,
                    focused_border,
                    radius,
                    padding,
                    disabled,
                    on_edit,
                    on_submit,
                    line_height,
                } => {
                    put_u8(o, 10);
                    put_str(o, id);
                    put_str(o, value);
                    put_str(o, placeholder);
                    put_bool(o, *multiline);
                    put_u32(o, *max_lines);
                    put_bool(o, *masked);
                    put_f32(o, *size);
                    o.write_codec(weight);
                    o.write_codec(family);
                    o.write_codec(color);
                    o.write_codec(placeholder_color);
                    o.write_codec(bg);
                    border.encode_raw(o);
                    focused_border.encode_raw(o);
                    radius.encode_raw(o);
                    padding.encode_raw(o);
                    put_bool(o, *disabled);
                    put_opt(o, on_edit, |out, a| a.encode_raw(out));
                    put_opt(o, on_submit, |out, a| a.encode_raw(out));
                    put_opt_f32(o, *line_height);
                }
                Self::VirtualList {
                    id,
                    scroll_id,
                    total_items,
                    first_item_index,
                    item_keys,
                    gap,
                    padding,
                    show_scrollbar,
                    scrollbar_color,
                    follows_end,
                    items,
                } => {
                    put_u8(o, 11);
                    put_opt_str(o, id);
                    put_str(o, scroll_id);
                    put_u64(o, *total_items);
                    put_u64(o, *first_item_index);
                    put_u32(o, item_keys.len() as u32);
                    for k in item_keys {
                        put_str(o, k);
                    }
                    put_f32(o, *gap);
                    padding.encode_raw(o);
                    put_bool(o, *show_scrollbar);
                    o.write_codec(scrollbar_color);
                    put_bool(o, *follows_end);
                    put_u32(o, items.len() as u32);
                    for ch in items.iter().rev() {
                        stack.push(ch);
                    }
                }
                Self::PluginSlot {
                    id,
                    plugin_id,
                    title_badge,
                    max_height,
                    border_color,
                    header_bg,
                    header_fg,
                    body_bg,
                    radius,
                    payload,
                    fallback_text,
                } => {
                    put_u8(o, 12);
                    put_opt_str(o, id);
                    put_str(o, plugin_id);
                    put_opt_str(o, title_badge);
                    put_opt_f32(o, *max_height);
                    o.write_codec(border_color);
                    o.write_codec(header_bg);
                    o.write_codec(header_fg);
                    o.write_codec(body_bg);
                    radius.encode_raw(o);
                    put_opt(o, payload, |out, p| put_bytes(out, &p.bytes));
                    put_str(o, fallback_text);
                }
                Self::Child { frag_key } => {
                    put_u8(o, 13);
                    put_str(o, frag_key);
                }
                Self::Image {
                    id,
                    image_id,
                    width,
                    height,
                    fit,
                    radius,
                } => {
                    put_u8(o, 32);
                    put_opt_str(o, id);
                    put_str(o, image_id);
                    put_opt_f32(o, *width);
                    put_opt_f32(o, *height);
                    put_u8(o, fit.to_tag());
                    radius.encode_raw(o);
                }
                // ---- Scroll
                Self::ScrollBox {
                    style,
                    scroll_id,
                    axis,
                    child,
                } => {
                    put_u8(o, 33);
                    style.encode_raw(o);
                    put_str(o, scroll_id);
                    put_u8(o, axis.to_tag());
                    match child {
                        None => put_u8(o, 0),
                        Some(ch) => {
                            put_u8(o, 1);
                            stack.push(ch);
                        }
                    }
                }
                // ---- States of a style
                Self::StateWrap { state, child } => {
                    put_u8(o, 64);
                    state.encode_raw(o);
                    stack.push(child);
                }
                // ---- Overlays
                Self::Overlay { spec, anchor, content } => {
                    put_u8(o, 65);
                    spec.encode_raw(o);
                    put_bool(o, content.is_some());
                    if let Some(c) = content {
                        stack.push(c);
                    }
                    stack.push(anchor);
                }
                // ---- Tooltip
                Self::Tooltip { spec, content, child } => {
                    put_u8(o, 66);
                    spec.encode_raw(o);
                    match content {
                        TooltipContent::Text(s) => {
                            put_u8(o, 0);
                            put_str(o, s);
                            stack.push(child);
                        }
                        TooltipContent::View(v) => {
                            put_u8(o, 1);
                            stack.push(v);
                            stack.push(child);
                        }
                    }
                }
                // ---- Drag
                Self::Drag { spec, child } => {
                    put_u8(o, 67);
                    spec.encode_raw(o);
                    stack.push(child);
                }
                // ---- Selecting text
                Self::Selectable { enabled, child } => {
                    put_u8(o, 68);
                    put_bool(o, *enabled);
                    stack.push(child);
                }
                // ---- Links
                Self::Links {
                    id,
                    links,
                    on_link,
                    child,
                } => {
                    put_u8(o, 69);
                    put_opt_str(o, id);
                    put_u32(o, links.len() as u32);
                    for link in links {
                        link.encode_raw(o);
                    }
                    put_opt(o, on_link, |out, a| a.encode_raw(out));
                    stack.push(child);
                }
                // ---- Text field
                Self::TextField { config, child } => {
                    put_u8(o, 70);
                    config.encode_raw(o);
                    stack.push(child);
                }
                // ---- Motion
                Self::Motion { spec, child } => {
                    put_u8(o, 71);
                    spec.encode_raw(o);
                    stack.push(child);
                }
            }
        }
    }
}

enum DecodeFrame {
    Box {
        style: ContainerStyle,
    },
    // ---- Scroll
    ScrollBox {
        style: ContainerStyle,
        scroll_id: String,
        axis: ScrollAxis,
    },
    Row {
        style: ContainerStyle,
        gap: f32,
        align: Align,
        justify: Justify,
        wrap: bool,
        remaining: usize,
        children: Vec<ViewNode>,
    },
    Column {
        style: ContainerStyle,
        gap: f32,
        align: Align,
        justify: Justify,
        remaining: usize,
        children: Vec<ViewNode>,
    },
    Stack {
        style: ContainerStyle,
        align: Align,
        remaining: usize,
        children: Vec<ViewNode>,
    },
    VirtualList {
        id: Option<String>,
        scroll_id: String,
        total_items: u64,
        first_item_index: u64,
        item_keys: Vec<String>,
        gap: f32,
        padding: Edges,
        show_scrollbar: bool,
        scrollbar_color: Color,
        /// When scrolled to its end, keep following new items appended at the end.
        follows_end: bool,
        remaining: usize,
        items: Vec<ViewNode>,
    },
    // ---- States of a style
    StateWrap {
        state: StateWrapStyle,
        pushed_group: bool,
    },
    // ---- Overlays
    OverlayAnchor {
        spec: OverlaySpec,
        has_content: bool,
    },
    OverlayContent {
        spec: OverlaySpec,
        anchor: ViewNode,
    },
    // ---- Tooltip
    TooltipText {
        spec: TooltipSpec,
        text: String,
    },
    TooltipViewChild {
        spec: TooltipSpec,
    },
    TooltipViewContent {
        spec: TooltipSpec,
        child: ViewNode,
    },
    // ---- Drag
    Drag {
        spec: DragSpec,
    },
    // ---- Selecting text
    Selectable {
        enabled: bool,
    },
    // ---- Links
    Links {
        id: Option<String>,
        links: Vec<SpanLink>,
        on_link: Option<ActionTarget>,
    },
    // ---- Text field
    TextField {
        config: TextFieldConfig,
    },
    // ---- Motion
    Motion {
        spec: MotionSpec,
    },
}

impl DecodeFrame {
    fn push_child(&mut self, child: ViewNode) {
        match self {
            Self::Row {
                remaining, children, ..
            }
            | Self::Column {
                remaining, children, ..
            }
            | Self::Stack {
                remaining, children, ..
            } => {
                children.push(child);
                *remaining = remaining.saturating_sub(1);
            }
            Self::VirtualList { remaining, items, .. } => {
                items.push(child);
                *remaining = remaining.saturating_sub(1);
            }
            Self::Box { .. }
            | Self::ScrollBox { .. }
            | Self::StateWrap { .. }
            | Self::OverlayAnchor { .. }
            | Self::OverlayContent { .. }
            | Self::TooltipText { .. }
            | Self::TooltipViewChild { .. }
            | Self::TooltipViewContent { .. }
            | Self::Drag { .. }
            | Self::Selectable { .. }
            | Self::Links { .. }
            | Self::TextField { .. }
            | Self::Motion { .. } => {}
        }
    }

    fn is_complete(&self) -> bool {
        match self {
            Self::Box { .. }
            | Self::ScrollBox { .. }
            | Self::StateWrap { .. }
            | Self::OverlayAnchor { .. }
            | Self::OverlayContent { .. }
            | Self::TooltipText { .. }
            | Self::TooltipViewChild { .. }
            | Self::TooltipViewContent { .. }
            | Self::Drag { .. }
            | Self::Selectable { .. }
            | Self::Links { .. }
            | Self::TextField { .. }
            | Self::Motion { .. } => true,
            Self::Row { remaining, .. }
            | Self::Column { remaining, .. }
            | Self::Stack { remaining, .. }
            | Self::VirtualList { remaining, .. } => *remaining == 0,
        }
    }

    fn finish(self, last_child: Option<ViewNode>) -> ViewNode {
        match self {
            Self::Box { style } => ViewNode::Box {
                style,
                child: last_child.map(Box::new),
            },
            Self::ScrollBox { style, scroll_id, axis } => ViewNode::ScrollBox {
                style,
                scroll_id,
                axis,
                child: last_child.map(Box::new),
            },
            Self::Row {
                style,
                gap,
                align,
                justify,
                wrap,
                children,
                ..
            } => ViewNode::Row {
                style,
                gap,
                align,
                justify,
                wrap,
                children,
            },
            Self::Column {
                style,
                gap,
                align,
                justify,
                children,
                ..
            } => ViewNode::Column {
                style,
                gap,
                align,
                justify,
                children,
            },
            Self::Stack {
                style, align, children, ..
            } => ViewNode::Stack { style, align, children },
            Self::VirtualList {
                id,
                scroll_id,
                total_items,
                first_item_index,
                item_keys,
                gap,
                padding,
                show_scrollbar,
                scrollbar_color,
                follows_end,
                items,
                ..
            } => ViewNode::VirtualList {
                id,
                scroll_id,
                total_items,
                first_item_index,
                item_keys,
                gap,
                padding,
                show_scrollbar,
                scrollbar_color,
                follows_end,
                items,
            },
            // ---- States of a style
            Self::StateWrap { state, .. } => ViewNode::StateWrap {
                state,
                child: Box::new(last_child.unwrap_or_default()),
            },
            // ---- Overlays
            Self::OverlayAnchor { spec, .. } => ViewNode::Overlay {
                spec,
                anchor: Box::new(last_child.unwrap_or_default()),
                content: None,
            },
            Self::OverlayContent { spec, anchor } => ViewNode::Overlay {
                spec,
                anchor: Box::new(anchor),
                content: Some(Box::new(last_child.unwrap_or_default())),
            },
            // ---- Tooltip
            Self::TooltipText { spec, text } => ViewNode::Tooltip {
                spec,
                content: TooltipContent::Text(text),
                child: Box::new(last_child.unwrap_or_default()),
            },
            Self::TooltipViewChild { spec } => ViewNode::Tooltip {
                spec,
                content: TooltipContent::Text(String::new()),
                child: Box::new(last_child.unwrap_or_default()),
            },
            Self::TooltipViewContent { spec, child } => ViewNode::Tooltip {
                spec,
                content: TooltipContent::View(Box::new(last_child.unwrap_or_default())),
                child: Box::new(child),
            },
            // ---- Drag
            Self::Drag { spec } => ViewNode::Drag {
                spec,
                child: Box::new(last_child.unwrap_or_default()),
            },
            // ---- Selecting text
            Self::Selectable { enabled } => ViewNode::Selectable {
                enabled,
                child: Box::new(last_child.unwrap_or_default()),
            },
            // ---- Links
            Self::Links { id, links, on_link } => ViewNode::Links {
                id,
                links,
                on_link,
                child: Box::new(last_child.unwrap_or_default()),
            },
            // ---- Text field
            Self::TextField { config } => ViewNode::TextField {
                config,
                child: Box::new(last_child.unwrap_or_default()),
            },
            // ---- Motion
            Self::Motion { spec } => ViewNode::Motion {
                spec,
                child: Box::new(last_child.unwrap_or_default()),
            },
        }
    }
}

fn decode_view_node_iterative(
    r: &mut Reader<'_>,
    bounds: &ViewBounds,
    stats: &mut DecodeStats,
) -> Result<ViewNode, BoundedDecodeError> {
    let max_depth = bounds.max_depth.min(MAX_HARD_DEPTH);
    let mut frames: Vec<DecodeFrame> = Vec::new();
    let mut active_groups: Vec<String> = Vec::new();
    let mut foreign_anim_loops: usize = 0;
    let mut pending_node: Option<ViewNode> = None;

    loop {
        if let Some(node) = pending_node.take() {
            if matches!(
                frames.last(),
                Some(DecodeFrame::OverlayAnchor { has_content: true, .. })
            ) && let Some(DecodeFrame::OverlayAnchor { spec, .. }) = frames.pop()
            {
                frames.push(DecodeFrame::OverlayContent { spec, anchor: node });
                continue;
            }
            if matches!(frames.last(), Some(DecodeFrame::TooltipViewChild { .. }))
                && let Some(DecodeFrame::TooltipViewChild { spec }) = frames.pop()
            {
                frames.push(DecodeFrame::TooltipViewContent { spec, child: node });
                continue;
            }
            if let Some(top) = frames.last_mut() {
                let is_single_child = matches!(
                    top,
                    DecodeFrame::Box { .. }
                        | DecodeFrame::ScrollBox { .. }
                        | DecodeFrame::StateWrap { .. }
                        | DecodeFrame::OverlayAnchor { .. }
                        | DecodeFrame::OverlayContent { .. }
                        | DecodeFrame::TooltipText { .. }
                        | DecodeFrame::TooltipViewContent { .. }
                        | DecodeFrame::Drag { .. }
                        | DecodeFrame::Selectable { .. }
                        | DecodeFrame::Links { .. }
                        | DecodeFrame::TextField { .. }
                        | DecodeFrame::Motion { .. }
                );
                if is_single_child {
                    if let Some(frame) = frames.pop() {
                        if let DecodeFrame::StateWrap { pushed_group: true, .. } = &frame {
                            let _ = active_groups.pop();
                        }
                        pending_node = Some(frame.finish(Some(node)));
                        continue;
                    }
                } else {
                    top.push_child(node);
                    if top.is_complete()
                        && let Some(frame) = frames.pop()
                    {
                        pending_node = Some(frame.finish(None));
                        continue;
                    }
                }
            } else {
                return Ok(node);
            }
        }

        let current_depth = frames.len().saturating_add(1);
        if current_depth > max_depth {
            stats.depth_limited = stats.depth_limited.saturating_add(1);
            return Err(BoundedDecodeError::DepthLimitExceeded {
                depth: current_depth,
                max: max_depth,
            });
        }
        let next_nodes = stats.nodes_decoded.saturating_add(1);
        if next_nodes > bounds.max_nodes {
            stats.nodes_truncated = stats.nodes_truncated.saturating_add(1);
            return Err(BoundedDecodeError::NodeLimitExceeded {
                nodes: next_nodes,
                max: bounds.max_nodes,
            });
        }
        stats.nodes_decoded = next_nodes;

        let tag = take_u8(r)?;
        match tag {
            0 => {
                let style = ContainerStyle::decode_bounded(r, bounds, stats)?;
                let has_child = take_bool(r)?;
                if has_child {
                    frames.push(DecodeFrame::Box { style });
                } else {
                    pending_node = Some(ViewNode::Box { style, child: None });
                }
            }
            1 => {
                let style = ContainerStyle::decode_bounded(r, bounds, stats)?;
                let gap = take_f32_finite(r, "Row.gap")?;
                let align = Align::from_tag(take_u8(r)?)?;
                let justify = Justify::from_tag(take_u8(r)?)?;
                let wrap = take_bool(r)?;
                let count = take_len_checked(r, "Row.children", MIN_VIEW_NODE_BYTES)?;
                if next_nodes.saturating_add(count) > bounds.max_nodes {
                    return Err(BoundedDecodeError::NodeLimitExceeded {
                        nodes: next_nodes.saturating_add(count),
                        max: bounds.max_nodes,
                    });
                }
                if count == 0 {
                    pending_node = Some(ViewNode::Row {
                        style,
                        gap,
                        align,
                        justify,
                        wrap,
                        children: Vec::new(),
                    });
                } else {
                    frames.push(DecodeFrame::Row {
                        style,
                        gap,
                        align,
                        justify,
                        wrap,
                        remaining: count,
                        children: Vec::with_capacity(count),
                    });
                }
            }
            2 => {
                let style = ContainerStyle::decode_bounded(r, bounds, stats)?;
                let gap = take_f32_finite(r, "Column.gap")?;
                let align = Align::from_tag(take_u8(r)?)?;
                let justify = Justify::from_tag(take_u8(r)?)?;
                let count = take_len_checked(r, "Column.children", MIN_VIEW_NODE_BYTES)?;
                if next_nodes.saturating_add(count) > bounds.max_nodes {
                    return Err(BoundedDecodeError::NodeLimitExceeded {
                        nodes: next_nodes.saturating_add(count),
                        max: bounds.max_nodes,
                    });
                }
                if count == 0 {
                    pending_node = Some(ViewNode::Column {
                        style,
                        gap,
                        align,
                        justify,
                        children: Vec::new(),
                    });
                } else {
                    frames.push(DecodeFrame::Column {
                        style,
                        gap,
                        align,
                        justify,
                        remaining: count,
                        children: Vec::with_capacity(count),
                    });
                }
            }
            3 => {
                let style = ContainerStyle::decode_bounded(r, bounds, stats)?;
                let align = Align::from_tag(take_u8(r)?)?;
                let count = take_len_checked(r, "Stack.children", MIN_VIEW_NODE_BYTES)?;
                if next_nodes.saturating_add(count) > bounds.max_nodes {
                    return Err(BoundedDecodeError::NodeLimitExceeded {
                        nodes: next_nodes.saturating_add(count),
                        max: bounds.max_nodes,
                    });
                }
                if count == 0 {
                    pending_node = Some(ViewNode::Stack {
                        style,
                        align,
                        children: Vec::new(),
                    });
                } else {
                    frames.push(DecodeFrame::Stack {
                        style,
                        align,
                        remaining: count,
                        children: Vec::with_capacity(count),
                    });
                }
            }
            4 => {
                let id = take_opt(r, "Text.id", |rd| {
                    take_sanitized_str(rd, "Text.id", false, bounds.max_text_chars, stats)
                })?;
                let raw_text = take_str_raw(r, "Text.text")?;
                let size = take_f32_finite(r, "Text.size")?;
                let weight = FontWeight::decode_bounded(r)?;
                let family = FontFamily::from_tag(take_u8(r)?)?;
                let color = take_color(r)?;
                let overflow = TextOverflow::from_tag(take_u8(r)?)?;
                let max_lines = take_opt(r, "Text.max_lines", take_u32)?;
                let italic = take_bool(r)?;
                let font_stack = decode_font_stack_bounded(r, bounds, stats)?;
                let line_height = take_opt(r, "Text.line_height", |rd| take_f32_finite(rd, "Text.line_height"))?;
                let letter_spacing = take_f32_finite(r, "Text.letter_spacing")?;
                let tabular_nums = take_bool(r)?;
                let underline = take_bool(r)?;
                let strikethrough = take_bool(r)?;
                let white_space = WhiteSpace::from_tag(take_u8(r)?)?;
                let allow_multiline = matches!(white_space, WhiteSpace::Pre | WhiteSpace::PreWrap)
                    || (white_space == WhiteSpace::Normal && overflow == TextOverflow::Wrap && max_lines != Some(1));
                let text = sanitize_text(&raw_text, allow_multiline, bounds.max_text_chars, stats);
                pending_node = Some(ViewNode::Text {
                    id,
                    text,
                    size,
                    weight,
                    family,
                    color,
                    overflow,
                    max_lines,
                    italic,
                    font_stack,
                    line_height,
                    letter_spacing,
                    tabular_nums,
                    underline,
                    strikethrough,
                    white_space,
                });
            }
            5 => {
                let id = take_opt(r, "RichText.id", |rd| {
                    take_sanitized_str(rd, "RichText.id", false, bounds.max_text_chars, stats)
                })?;
                let span_count = take_len_checked(r, "RichText.spans", MIN_SPAN_BYTES)?;
                let keep = span_count.min(bounds.max_spans);
                let mut spans = Vec::with_capacity(keep);
                for idx in 0..span_count {
                    // Decode with multiline allowed, then strip if overflow turns out single-line.
                    let sp = TextSpan::decode_bounded(r, true, bounds, stats)?;
                    if idx < bounds.max_spans {
                        spans.push(sp);
                    } else {
                        stats.spans_truncated = stats.spans_truncated.saturating_add(1);
                    }
                }
                let default_size = take_f32_finite(r, "RichText.default_size")?;
                let default_weight = FontWeight::decode_bounded(r)?;
                let default_family = FontFamily::from_tag(take_u8(r)?)?;
                let default_color = take_color(r)?;
                let overflow = TextOverflow::from_tag(take_u8(r)?)?;
                let max_lines = take_opt(r, "RichText.max_lines", take_u32)?;
                let default_italic = take_bool(r)?;
                let default_font_stack = decode_font_stack_bounded(r, bounds, stats)?;
                let line_height = take_opt(r, "RichText.line_height", |rd| {
                    take_f32_finite(rd, "RichText.line_height")
                })?;
                let default_letter_spacing = take_f32_finite(r, "RichText.default_letter_spacing")?;
                let default_tabular_nums = take_bool(r)?;
                let default_underline = take_bool(r)?;
                let default_strikethrough = take_bool(r)?;
                let white_space = WhiteSpace::from_tag(take_u8(r)?)?;
                if matches!(white_space, WhiteSpace::Normal | WhiteSpace::NoWrap)
                    && !(white_space == WhiteSpace::Normal && overflow == TextOverflow::Wrap && max_lines != Some(1))
                {
                    for sp in &mut spans {
                        if sp.text.contains('\n') || sp.text.contains('\t') {
                            sp.text = sanitize_text(&sp.text, false, bounds.max_text_chars, stats);
                        }
                    }
                }
                pending_node = Some(ViewNode::RichText {
                    id,
                    spans,
                    default_size,
                    default_weight,
                    default_family,
                    default_color,
                    overflow,
                    max_lines,
                    default_italic,
                    default_font_stack,
                    line_height,
                    default_letter_spacing,
                    default_tabular_nums,
                    default_underline,
                    default_strikethrough,
                    white_space,
                });
            }
            6 => {
                let id = take_opt(r, "Icon.id", |rd| {
                    take_sanitized_str(rd, "Icon.id", false, bounds.max_text_chars, stats)
                })?;
                let source = IconSource::decode_bounded(r, bounds, stats)?;
                let size = take_f32_finite(r, "Icon.size")?;
                let stroke_width = take_opt(r, "Icon.stroke_width", |rd| take_f32_finite(rd, "Icon.stroke_width"))?;
                let rotate_deg = take_f32_finite(r, "Icon.rotate_deg")?;
                let color = take_color(r)?;
                pending_node = Some(ViewNode::Icon {
                    id,
                    source,
                    size,
                    stroke_width,
                    rotate_deg,
                    color,
                });
            }
            7 => {
                let id = take_opt(r, "Circle.id", |rd| {
                    take_sanitized_str(rd, "Circle.id", false, bounds.max_text_chars, stats)
                })?;
                let radius = take_f32_finite(r, "Circle.radius")?;
                let fill = take_color(r)?;
                let border_width = take_f32_finite(r, "Circle.border_width")?;
                let border_color = take_color(r)?;
                let halo_radius = take_opt(r, "Circle.halo_radius", |rd| take_f32_finite(rd, "Circle.halo_radius"))?;
                let halo_color = take_opt(r, "Circle.halo_color", take_color)?;
                pending_node = Some(ViewNode::Circle {
                    id,
                    radius,
                    fill,
                    border_width,
                    border_color,
                    halo_radius,
                    halo_color,
                });
            }
            8 => {
                let horizontal = take_bool(r)?;
                let thickness = take_f32_finite(r, "Divider.thickness")?;
                let color = take_color(r)?;
                pending_node = Some(ViewNode::Divider {
                    horizontal,
                    thickness,
                    color,
                });
            }
            9 => {
                let grow = take_f32_finite(r, "Spacer.grow")?;
                let min_px = take_f32_finite(r, "Spacer.min_px")?;
                pending_node = Some(ViewNode::Spacer { grow, min_px });
            }
            10 => {
                if !bounds.allow_typed_actions {
                    return Err(BoundedDecodeError::TextInputNotAllowed);
                }
                let id = take_sanitized_str(r, "TextInput.id", false, bounds.max_text_chars, stats)?;
                let raw_val = take_str_raw(r, "TextInput.value")?;
                let raw_ph = take_str_raw(r, "TextInput.placeholder")?;
                let multiline = take_bool(r)?;
                let max_lines = take_u32(r)?;
                let masked = take_bool(r)?;
                let size = take_f32_finite(r, "TextInput.size")?;
                let weight = FontWeight::decode_bounded(r)?;
                let family = FontFamily::from_tag(take_u8(r)?)?;
                let color = take_color(r)?;
                let placeholder_color = take_color(r)?;
                let bg = take_color(r)?;
                let border = Border::decode_finite(r)?;
                let focused_border = Border::decode_finite(r)?;
                let radius = Radius::decode_finite(r)?;
                let padding = Edges::decode_finite(r)?;
                let disabled = take_bool(r)?;
                let on_edit = take_opt(r, "TextInput.on_edit", |rd| {
                    ActionTarget::decode_bounded(rd, bounds, stats)
                })?;
                let on_submit = take_opt(r, "TextInput.on_submit", |rd| {
                    ActionTarget::decode_bounded(rd, bounds, stats)
                })?;
                let value = sanitize_text(&raw_val, multiline, bounds.max_text_chars, stats);
                let placeholder = sanitize_text(&raw_ph, false, bounds.max_text_chars, stats);
                let line_height = take_opt(r, "TextInput.line_height", |rd| {
                    take_f32_finite(rd, "TextInput.line_height")
                })?;
                pending_node = Some(ViewNode::TextInput {
                    id,
                    value,
                    placeholder,
                    multiline,
                    max_lines,
                    masked,
                    size,
                    weight,
                    family,
                    color,
                    placeholder_color,
                    bg,
                    border,
                    focused_border,
                    radius,
                    padding,
                    disabled,
                    on_edit,
                    on_submit,
                    line_height,
                });
            }
            11 => {
                if !bounds.allow_typed_actions {
                    return Err(BoundedDecodeError::VirtualListNotAllowed);
                }
                let id = take_opt(r, "VirtualList.id", |rd| {
                    take_sanitized_str(rd, "VirtualList.id", false, bounds.max_text_chars, stats)
                })?;
                let scroll_id = take_sanitized_str(r, "VirtualList.scroll_id", false, bounds.max_text_chars, stats)?;
                let total_items = take_u64(r)?;
                let first_item_index = take_u64(r)?;
                let key_count = take_len_checked(r, "VirtualList.item_keys", MIN_STRING_BYTES)?;
                if key_count > bounds.max_nodes {
                    return Err(BoundedDecodeError::NodeLimitExceeded {
                        nodes: key_count,
                        max: bounds.max_nodes,
                    });
                }
                let mut item_keys = Vec::with_capacity(key_count);
                for _ in 0..key_count {
                    item_keys.push(take_sanitized_str(
                        r,
                        "VirtualList.item_key",
                        false,
                        bounds.max_text_chars,
                        stats,
                    )?);
                }
                let gap = take_f32_finite(r, "VirtualList.gap")?;
                let padding = Edges::decode_finite(r)?;
                let show_scrollbar = take_bool(r)?;
                let scrollbar_color = take_color(r)?;
                let follows_end = take_bool(r)?;
                let count = take_len_checked(r, "VirtualList.items", MIN_VIEW_NODE_BYTES)?;
                if next_nodes.saturating_add(count) > bounds.max_nodes {
                    return Err(BoundedDecodeError::NodeLimitExceeded {
                        nodes: next_nodes.saturating_add(count),
                        max: bounds.max_nodes,
                    });
                }
                if count == 0 {
                    pending_node = Some(ViewNode::VirtualList {
                        id,
                        scroll_id,
                        total_items,
                        first_item_index,
                        item_keys,
                        gap,
                        padding,
                        show_scrollbar,
                        scrollbar_color,
                        follows_end,
                        items: Vec::new(),
                    });
                } else {
                    frames.push(DecodeFrame::VirtualList {
                        id,
                        scroll_id,
                        total_items,
                        first_item_index,
                        item_keys,
                        gap,
                        padding,
                        show_scrollbar,
                        scrollbar_color,
                        follows_end,
                        remaining: count,
                        items: Vec::with_capacity(count),
                    });
                }
            }
            12 => {
                if !bounds.allow_typed_actions {
                    return Err(BoundedDecodeError::PluginSlotNotAllowed);
                }
                let id = take_opt(r, "PluginSlot.id", |rd| {
                    take_sanitized_str(rd, "PluginSlot.id", false, bounds.max_text_chars, stats)
                })?;
                let plugin_id = take_sanitized_str(r, "PluginSlot.plugin_id", false, 128, stats)?;
                let title_badge = take_opt(r, "PluginSlot.title_badge", |rd| {
                    take_sanitized_str(rd, "PluginSlot.title_badge", false, 64, stats)
                })?;
                let max_height = take_opt(r, "PluginSlot.max_height", |rd| {
                    take_f32_finite(rd, "PluginSlot.max_height")
                })?;
                let border_color = take_color(r)?;
                let header_bg = take_color(r)?;
                let header_fg = take_color(r)?;
                let body_bg = take_color(r)?;
                let radius = Radius::decode_finite(r)?;
                let payload = take_opt(r, "PluginSlot.payload", |rd| {
                    let bytes = take_bytes_checked(rd, "PluginSlot.payload", bounds.max_wire_bytes)?;
                    Ok(UntrustedViewPayload { bytes })
                })?;
                let fallback_text =
                    take_sanitized_str(r, "PluginSlot.fallback_text", true, bounds.max_text_chars, stats)?;
                pending_node = Some(ViewNode::PluginSlot {
                    id,
                    plugin_id,
                    title_badge,
                    max_height,
                    border_color,
                    header_bg,
                    header_fg,
                    body_bg,
                    radius,
                    payload,
                    fallback_text,
                });
            }
            13 => {
                if !bounds.allow_typed_actions {
                    return Err(BoundedDecodeError::ChildNotAllowed);
                }
                let frag_key = take_sanitized_str(r, "Child.frag_key", false, bounds.max_text_chars, stats)?;
                pending_node = Some(ViewNode::Child { frag_key });
            }
            32 => {
                if !bounds.allow_typed_actions {
                    return Err(BoundedDecodeError::ImageNotAllowed);
                }
                let id = take_opt(r, "Image.id", |rd| {
                    take_sanitized_str(rd, "Image.id", false, bounds.max_text_chars, stats)
                })?;
                let image_id = take_sanitized_str(r, "Image.image_id", false, bounds.max_text_chars, stats)?;
                let width = take_opt(r, "Image.width", |rd| take_f32_finite(rd, "Image.width"))?;
                let height = take_opt(r, "Image.height", |rd| take_f32_finite(rd, "Image.height"))?;
                let fit = ImageFit::from_tag(take_u8(r)?)?;
                let radius = Radius::decode_finite(r)?;
                pending_node = Some(ViewNode::Image {
                    id,
                    image_id,
                    width,
                    height,
                    fit,
                    radius,
                });
            }
            // ---- Scroll
            33 => {
                if !bounds.allow_typed_actions {
                    let scroll_depth = frames
                        .iter()
                        .filter(|f| matches!(f, DecodeFrame::ScrollBox { .. }))
                        .count();
                    if scroll_depth >= 1 {
                        return Err(BoundedDecodeError::ScrollDepthExceeded);
                    }
                }
                let style = ContainerStyle::decode_bounded(r, bounds, stats)?;
                let scroll_id = take_sanitized_str(r, "ScrollBox.scroll_id", false, bounds.max_text_chars, stats)?;
                let axis = ScrollAxis::from_tag(take_u8(r)?)?;
                let has_child = take_bool(r)?;
                if has_child {
                    frames.push(DecodeFrame::ScrollBox { style, scroll_id, axis });
                } else {
                    pending_node = Some(ViewNode::ScrollBox {
                        style,
                        scroll_id,
                        axis,
                        child: None,
                    });
                }
            }
            // ---- States of a style
            64 => {
                let state = StateWrapStyle::decode_bounded(r, bounds, &active_groups, stats)?;
                let pushed_group = if let Some(g) = &state.group {
                    active_groups.push(g.clone());
                    true
                } else {
                    false
                };
                frames.push(DecodeFrame::StateWrap { state, pushed_group });
            }
            // ---- Overlays
            65 => {
                if !bounds.allow_typed_actions {
                    return Err(BoundedDecodeError::OverlayNotAllowed);
                }
                let spec = OverlaySpec::decode_bounded(r, bounds, stats)?;
                let has_content = take_bool(r)?;
                frames.push(DecodeFrame::OverlayAnchor { spec, has_content });
            }
            // ---- Tooltip
            66 => {
                let spec = TooltipSpec::decode_bounded(r, bounds, stats)?;
                match take_u8(r)? {
                    0 => {
                        let text = take_sanitized_str(r, "Tooltip.text", false, bounds.max_text_chars, stats)?;
                        frames.push(DecodeFrame::TooltipText { spec, text });
                    }
                    1 => {
                        if !bounds.allow_typed_actions {
                            return Err(BoundedDecodeError::TooltipViewNotAllowed);
                        }
                        frames.push(DecodeFrame::TooltipViewChild { spec });
                    }
                    tag => {
                        return Err(BoundedDecodeError::InvalidTag {
                            what: "TooltipContent",
                            tag,
                        });
                    }
                }
            }
            // ---- Drag
            67 => {
                if !bounds.allow_typed_actions {
                    return Err(BoundedDecodeError::DragNotAllowed);
                }
                let spec = DragSpec::decode_bounded(r, bounds, stats)?;
                frames.push(DecodeFrame::Drag { spec });
            }
            // ---- Selecting text (allowed in foreign views: host-only)
            68 => {
                let enabled = take_bool(r)?;
                frames.push(DecodeFrame::Selectable { enabled });
            }
            // ---- Links (foreign views: safe schemes only, no typed action, host previews address)
            69 => {
                let id = take_opt(r, "Links.id", |rd| {
                    take_sanitized_str(rd, "Links.id", false, bounds.max_text_chars, stats)
                })?;
                let link_count = take_len_checked(r, "Links.links", MIN_SPAN_LINK_BYTES)?;
                let max_links = if bounds.allow_typed_actions {
                    bounds.max_spans
                } else {
                    UNTRUSTED_MAX_LINKS
                };
                if link_count > max_links {
                    return Err(BoundedDecodeError::LinkLimitExceeded {
                        count: link_count,
                        max: max_links,
                    });
                }
                let mut links = Vec::with_capacity(link_count);
                for _ in 0..link_count {
                    links.push(SpanLink::decode_bounded(r, bounds, stats)?);
                }
                let on_link = take_opt(r, "Links.on_link", |rd| ActionTarget::decode_bounded(rd, bounds, stats))?;
                if !bounds.allow_typed_actions && on_link.is_some() {
                    return Err(BoundedDecodeError::TypedActionForbidden);
                }
                frames.push(DecodeFrame::Links { id, links, on_link });
            }
            // ---- Text field (refused for foreign views, same as TextInput)
            70 => {
                if !bounds.allow_typed_actions {
                    return Err(BoundedDecodeError::TextInputNotAllowed);
                }
                let config = TextFieldConfig::decode_bounded(r, bounds, stats)?;
                frames.push(DecodeFrame::TextField { config });
            }
            // ---- Motion (foreign views: transitions refused, <= 4 small loops, period >= 100ms)
            71 => {
                let spec = MotionSpec::decode_bounded(r, bounds, stats)?;
                if !bounds.allow_typed_actions {
                    if !spec.transitions.is_empty() {
                        return Err(BoundedDecodeError::TransitionNotAllowed);
                    }
                    if let Some(anim) = &spec.anim_loop {
                        foreign_anim_loops = foreign_anim_loops.saturating_add(1);
                        if foreign_anim_loops > UNTRUSTED_MAX_ANIMATION_LOOPS {
                            return Err(BoundedDecodeError::AnimationLoopLimitExceeded {
                                count: foreign_anim_loops,
                                max: UNTRUSTED_MAX_ANIMATION_LOOPS,
                            });
                        }
                        let p = anim.period_ms();
                        if !(UNTRUSTED_MIN_ANIMATION_PERIOD_MS..=UNTRUSTED_MAX_ANIMATION_PERIOD_MS).contains(&p) {
                            return Err(BoundedDecodeError::InvalidAnimationPeriod {
                                period_ms: p,
                                min: UNTRUSTED_MIN_ANIMATION_PERIOD_MS,
                                max: UNTRUSTED_MAX_ANIMATION_PERIOD_MS,
                            });
                        }
                    }
                }
                frames.push(DecodeFrame::Motion { spec });
            }
            _ => {
                return Err(BoundedDecodeError::InvalidTag { what: "ViewNode", tag });
            }
        }
    }
}

// ========================================================================= View, Warnings & Bounded Decode

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewWarning {
    pub path: Vec<String>,
    pub element: String,
    pub modifier: String,
    pub message: String,
}

impl fmt::Display for ViewWarning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.path.is_empty() {
            write!(f, "{}: {} {}", self.element, self.modifier, self.message)
        } else {
            write!(f, "{}: {} {}", self.path.join("/"), self.modifier, self.message)
        }
    }
}

impl ViewWarning {
    fn encode_raw(&self, o: &mut impl WireSink) {
        put_u32(o, self.path.len() as u32);
        for seg in &self.path {
            put_str(o, seg);
        }
        put_str(o, &self.element);
        put_str(o, &self.modifier);
        put_str(o, &self.message);
    }

    fn decode_bounded(
        r: &mut Reader<'_>,
        bounds: &ViewBounds,
        stats: &mut DecodeStats,
    ) -> Result<Self, BoundedDecodeError> {
        let seg_count = take_len_checked(r, "ViewWarning.path", MIN_STRING_BYTES)?;
        if seg_count > bounds.max_depth.saturating_add(16) {
            return Err(BoundedDecodeError::DepthLimitExceeded {
                depth: seg_count,
                max: bounds.max_depth,
            });
        }
        let mut path = Vec::with_capacity(seg_count);
        for _ in 0..seg_count {
            path.push(take_sanitized_str(r, "ViewWarning.path_seg", false, 128, stats)?);
        }
        let element = take_sanitized_str(r, "ViewWarning.element", false, 64, stats)?;
        let modifier = take_sanitized_str(r, "ViewWarning.modifier", false, 64, stats)?;
        let message = take_sanitized_str(r, "ViewWarning.message", false, bounds.max_text_chars, stats)?;
        Ok(Self {
            path,
            element,
            modifier,
            message,
        })
    }
}

/// Complete declarative view state published directly as `mycena/View@1`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct View {
    pub root: ViewNode,
    pub ver: u64,
    pub state_epoch: u64,
    pub input_seq: u64,
    pub input_ts_ns: u64,
    pub warnings: Vec<ViewWarning>,
}

impl Kind for View {
    const NAME: &'static str = KIND_VIEW;
    type Key = Key;
    type Shape = funga_stroma::StateShape;
}
impl StateKind for View {
    type Backing = funga_stroma::SnapshotBacking;
    funga_stroma::compared_by_eq!();
    funga_stroma::copied_by_clone!();
}
impl StateData for View {}
impl StateOut for View {}

impl View {
    fn encode_to_sink(&self, out: &mut impl WireSink) {
        put_u8(out, VIEW_WIRE_VERSION);
        put_u64(out, self.ver);
        put_u64(out, self.state_epoch);
        put_u64(out, self.input_seq);
        put_u64(out, self.input_ts_ns);
        self.root.encode_iterative(out);
        put_u32(out, self.warnings.len() as u32);
        for w in &self.warnings {
            w.encode_raw(out);
        }
    }
}

impl Codec for View {
    fn encode(&self, out: &mut Vec<u8>) {
        self.encode_to_sink(out);
    }

    fn encoded_len(&self) -> Option<usize> {
        let mut sink = LenSink(Some(0));
        self.encode_to_sink(&mut sink);
        sink.0
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let res = decode_view_from_reader(r, &ViewBounds::host()).map_err(dec_err)?;
        Ok(res.view)
    }
}

/// Limits enforced by [`decode_view_bounded`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewBounds {
    pub max_depth: usize,
    pub max_nodes: usize,
    pub max_text_chars: usize,
    pub max_spans: usize,
    pub max_wire_bytes: usize,
    pub max_action_payload_bytes: usize,
    pub max_action_id_bytes: usize,
    pub allow_typed_actions: bool,
}

impl ViewBounds {
    pub const fn host() -> Self {
        Self {
            max_depth: HOST_MAX_DEPTH,
            max_nodes: HOST_MAX_NODES,
            max_text_chars: HOST_MAX_TEXT_CHARS,
            max_spans: HOST_MAX_SPANS,
            max_wire_bytes: HOST_MAX_WIRE_BYTES,
            max_action_payload_bytes: HOST_MAX_ACTION_PAYLOAD_BYTES,
            max_action_id_bytes: HOST_MAX_ACTION_ID_BYTES,
            allow_typed_actions: true,
        }
    }

    pub const fn untrusted() -> Self {
        Self {
            max_depth: UNTRUSTED_MAX_DEPTH,
            max_nodes: UNTRUSTED_MAX_NODES,
            max_text_chars: UNTRUSTED_MAX_TEXT_CHARS,
            max_spans: UNTRUSTED_MAX_SPANS,
            max_wire_bytes: UNTRUSTED_MAX_WIRE_BYTES,
            max_action_payload_bytes: UNTRUSTED_MAX_ACTION_PAYLOAD_BYTES,
            max_action_id_bytes: UNTRUSTED_MAX_ACTION_ID_BYTES,
            allow_typed_actions: false,
        }
    }
}

/// Accounting produced by [`decode_view_bounded`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct DecodeStats {
    pub nodes_decoded: usize,
    pub nodes_truncated: usize,
    pub text_chars_truncated: usize,
    pub spans_truncated: usize,
    pub control_chars_stripped: usize,
    pub bidi_chars_stripped: usize,
    pub non_finite_floats_sanitized: usize,
    pub blocked_typed_actions: usize,
    pub rejected_action_payloads: usize,
    pub rejected_action_ids: usize,
    pub depth_limited: usize,
}

impl DecodeStats {
    pub fn had_truncation(&self) -> bool {
        self.nodes_truncated > 0 || self.text_chars_truncated > 0 || self.spans_truncated > 0 || self.depth_limited > 0
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundedDecodeResult {
    pub view: View,
    pub stats: DecodeStats,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BoundedDecodeError {
    LimitExceeded {
        what: &'static str,
        len: usize,
        max: usize,
    },
    WireTooLarge {
        len: usize,
        max: usize,
    },
    UnsupportedVersion(u8),
    ShortInput {
        need: usize,
        have: usize,
    },
    InvalidUtf8,
    InvalidTag {
        what: &'static str,
        tag: u8,
    },
    LengthPrefixTooLarge {
        what: &'static str,
        len: usize,
        remaining: usize,
    },
    DepthLimitExceeded {
        depth: usize,
        max: usize,
    },
    NodeLimitExceeded {
        nodes: usize,
        max: usize,
    },
    NonFiniteFloat {
        what: &'static str,
    },
    TypedActionForbidden,
    VirtualListNotAllowed,
    TextInputNotAllowed,
    PluginSlotNotAllowed,
    ChildNotAllowed,
    InvalidActionId {
        reason: &'static str,
    },
    WarningsLimitExceeded {
        count: usize,
        max: usize,
    },
    ActionIdTooLarge {
        len: usize,
        max: usize,
    },
    ActionPayloadTooLarge {
        len: usize,
        max: usize,
    },
    // ---- Icons
    IconShapeNotAllowed,
    // ---- Font
    FontStackNotAllowed,
    ImageNotAllowed,
    // ---- Edges
    BorderStyleNotAllowed,
    // ---- Effects
    ShadowNotAllowed,
    EdgeFadeNotAllowed,
    GradientTooManyStops {
        count: usize,
        max: usize,
    },
    // ---- Scroll
    ScrollDepthExceeded,
    TrailingBytes {
        count: usize,
    },
    // ---- States of a style errors
    ForeignGroupNotOwned {
        group: String,
    },
    StateRuleLimitExceeded {
        count: usize,
        max: usize,
    },
    InvalidDelayMs {
        delay_ms: u32,
        max: u32,
    },
    // ---- Overlays errors
    OverlayNotAllowed,
    // ---- Tooltip errors
    TooltipViewNotAllowed,
    // ---- Drag errors
    DragNotAllowed,
    // ---- Links errors
    LinkLimitExceeded {
        count: usize,
        max: usize,
    },
    DisallowedLinkScheme {
        target: String,
    },
    // ---- Motion errors
    TransitionNotAllowed,
    AnimationLoopLimitExceeded {
        count: usize,
        max: usize,
    },
    InvalidAnimationPeriod {
        period_ms: u32,
        min: u32,
        max: u32,
    },
}

impl fmt::Display for BoundedDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LimitExceeded { what, len, max } => {
                write!(f, "{what} length {len} exceeds limit {max}")
            }
            Self::WireTooLarge { len, max } => {
                write!(f, "encoded view size {len} exceeds limit {max}")
            }
            Self::UnsupportedVersion(v) => write!(f, "unsupported view wire version {v}"),
            Self::ShortInput { need, have } => {
                write!(f, "short view input: need {need} bytes, have {have}")
            }
            Self::InvalidUtf8 => f.write_str("invalid UTF-8 in encoded view"),
            Self::InvalidTag { what, tag } => write!(f, "invalid {what} tag {tag}"),
            Self::LengthPrefixTooLarge { what, len, remaining } => {
                write!(f, "length prefix {len} for {what} exceeds available bound {remaining}")
            }
            Self::DepthLimitExceeded { depth, max } => {
                write!(f, "view nesting depth {depth} exceeds limit {max}")
            }
            Self::NodeLimitExceeded { nodes, max } => {
                write!(f, "view node count {nodes} exceeds limit {max}")
            }
            Self::NonFiniteFloat { what } => {
                write!(f, "non-finite float in {what} rejected")
            }
            Self::TypedActionForbidden => f.write_str("typed action target is forbidden in untrusted view"),
            Self::VirtualListNotAllowed => f.write_str("virtual_list is forbidden in untrusted view"),
            Self::TextInputNotAllowed => f.write_str("text_input is forbidden in untrusted view"),
            Self::PluginSlotNotAllowed => f.write_str("nested plugin_slot is forbidden in untrusted view"),
            Self::ChildNotAllowed => f.write_str("child fragment reference is forbidden in untrusted view"),
            Self::InvalidActionId { reason } => write!(f, "invalid action_id: {reason}"),
            Self::WarningsLimitExceeded { count, max } => {
                write!(f, "view warning count {count} exceeds limit {max}")
            }
            Self::ActionIdTooLarge { len, max } => {
                write!(f, "action_id length {len} exceeds limit {max}")
            }
            Self::ActionPayloadTooLarge { len, max } => {
                write!(f, "action payload length {len} exceeds limit {max}")
            }
            // ---- Icons
            Self::IconShapeNotAllowed => f.write_str("raw icon shape is forbidden in untrusted view; use a named icon"),
            // ---- Font
            Self::FontStackNotAllowed => {
                f.write_str("custom font stack is forbidden in untrusted view; use roles only")
            }
            Self::ImageNotAllowed => f.write_str("image is forbidden in untrusted view"),
            // ---- Edges
            Self::BorderStyleNotAllowed => {
                f.write_str("dashed or dotted border/outline is forbidden in untrusted view")
            }
            // ---- Effects
            Self::ShadowNotAllowed => f.write_str("box shadow is forbidden in untrusted view"),
            Self::EdgeFadeNotAllowed => f.write_str("edge fade mask is forbidden in untrusted view"),
            Self::GradientTooManyStops { count, max } => {
                write!(f, "linear gradient has {count} stops, exceeding limit {max}")
            }
            // ---- Scroll
            Self::ScrollDepthExceeded => f.write_str("untrusted view may contain at most one level of scroll box"),
            Self::TrailingBytes { count } => {
                write!(f, "unexpected {count} trailing byte(s) after encoded view")
            }
            // ---- States of a style errors
            Self::ForeignGroupNotOwned { group } => {
                write!(f, "foreign view referenced unowned ancestor group `{group}`")
            }
            Self::StateRuleLimitExceeded { count, max } => {
                write!(f, "state rule count {count} exceeds limit {max}")
            }
            Self::InvalidDelayMs { delay_ms, max } => {
                write!(f, "state delay {delay_ms} ms exceeds limit {max} ms")
            }
            // ---- Overlays errors
            Self::OverlayNotAllowed => f.write_str("overlay is forbidden in untrusted view"),
            // ---- Tooltip errors
            Self::TooltipViewNotAllowed => f.write_str("rich view tooltip is forbidden in untrusted view (text only)"),
            // ---- Drag errors
            Self::DragNotAllowed => f.write_str("drag handler is forbidden in untrusted view"),
            // ---- Links errors
            Self::LinkLimitExceeded { count, max } => {
                write!(f, "link count {count} exceeds limit {max}")
            }
            Self::DisallowedLinkScheme { target } => {
                write!(f, "disallowed link scheme in foreign view: `{target}`")
            }
            // ---- Motion errors
            Self::TransitionNotAllowed => f.write_str("property transition is forbidden in untrusted view"),
            Self::AnimationLoopLimitExceeded { count, max } => {
                write!(f, "animation loop count {count} exceeds limit {max}")
            }
            Self::InvalidAnimationPeriod { period_ms, min, max } => {
                write!(f, "animation period {period_ms} ms out of allowed range [{min}, {max}]")
            }
        }
    }
}

impl std::error::Error for BoundedDecodeError {}

fn decode_view_from_reader(r: &mut Reader<'_>, bounds: &ViewBounds) -> Result<BoundedDecodeResult, BoundedDecodeError> {
    let version = take_u8(r)?;
    if version != VIEW_WIRE_VERSION {
        return Err(BoundedDecodeError::UnsupportedVersion(version));
    }
    let ver = take_u64(r)?;
    let state_epoch = take_u64(r)?;
    let input_seq = take_u64(r)?;
    let input_ts_ns = take_u64(r)?;
    let mut stats = DecodeStats::default();
    let root = decode_view_node_iterative(r, bounds, &mut stats)?;
    let warn_count = take_len_checked(r, "View.warnings", MIN_WARNING_BYTES)?;
    let max_warns = if bounds.allow_typed_actions {
        bounds.max_nodes.min(HOST_MAX_WARNINGS)
    } else {
        16
    };
    if warn_count > max_warns && !bounds.allow_typed_actions {
        return Err(BoundedDecodeError::WarningsLimitExceeded {
            count: warn_count,
            max: max_warns,
        });
    }
    let mut warnings = Vec::with_capacity(warn_count.min(max_warns));
    for idx in 0..warn_count {
        let w = ViewWarning::decode_bounded(r, bounds, &mut stats)?;
        if idx < max_warns {
            warnings.push(w);
        }
    }
    Ok(BoundedDecodeResult {
        view: View {
            root,
            ver,
            state_epoch,
            input_seq,
            input_ts_ns,
            warnings,
        },
        stats,
    })
}

/// Streaming bounded, non-panicking binary decoder for [`View`].
///
/// Checks `bytes.len() <= bounds.max_wire_bytes` first, validates every length prefix before
/// allocating, decodes iteratively (zero call-stack overflow), rejects non-finite floats,
/// strips control/BiDi characters, and refuses `ActionTarget::Typed` when
/// `!bounds.allow_typed_actions`.
pub fn decode_view_bounded(bytes: &[u8], bounds: &ViewBounds) -> Result<BoundedDecodeResult, BoundedDecodeError> {
    if bytes.len() > bounds.max_wire_bytes {
        return Err(BoundedDecodeError::WireTooLarge {
            len: bytes.len(),
            max: bounds.max_wire_bytes,
        });
    }
    let mut r = Reader::new(bytes);
    let res = decode_view_from_reader(&mut r, bounds)?;
    let trailing = rem_bytes(&r);
    if trailing > 0 {
        return Err(BoundedDecodeError::TrailingBytes { count: trailing });
    }
    Ok(res)
}

// ========================================================================= DisplayList & DrawCmd

#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct Rect {
    pub x: f32,
    pub y: f32,
    pub w: f32,
    pub h: f32,
}

impl Rect {
    pub const ZERO: Rect = Rect {
        x: 0.0,
        y: 0.0,
        w: 0.0,
        h: 0.0,
    };

    pub const fn new(x: f32, y: f32, w: f32, h: f32) -> Self {
        Self { x, y, w, h }
    }

    pub fn right(self) -> f32 {
        self.x + self.w
    }

    pub fn bottom(self) -> f32 {
        self.y + self.h
    }

    pub fn is_empty(self) -> bool {
        !self.w.is_finite() || !self.h.is_finite() || self.w <= 0.0 || self.h <= 0.0
    }

    pub fn contains(self, px: f32, py: f32) -> bool {
        !self.is_empty() && px >= self.x && py >= self.y && px < self.right() && py < self.bottom()
    }

    pub fn intersect(self, other: Rect) -> Rect {
        let x0 = self.x.max(other.x);
        let y0 = self.y.max(other.y);
        let x1 = self.right().min(other.right());
        let y1 = self.bottom().min(other.bottom());
        if x1 <= x0 || y1 <= y0 {
            Rect::ZERO
        } else {
            Rect {
                x: x0,
                y: y0,
                w: x1 - x0,
                h: y1 - y0,
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Codec)]
pub enum DrawCmd {
    Rect {
        x: f32,
        y: f32,
        w: f32,
        h: f32,
        fill: Color,
    },
    RoundedRect {
        x: f32,
        y: f32,
        w: f32,
        h: f32,
        radius: Radius,
        fill: Color,
        border_width: f32,
        border_color: Color,
    },
    Line {
        x1: f32,
        y1: f32,
        x2: f32,
        y2: f32,
        width: f32,
        color: Color,
    },
    Circle {
        cx: f32,
        cy: f32,
        r: f32,
        fill: Color,
        border_width: f32,
        border_color: Color,
    },
    Icon {
        x: f32,
        y: f32,
        size: f32,
        shape: IconShape,
        stroke_width: f32,
        rotate_deg: f32,
        color: Color,
    },
    Text {
        x: f32,
        y: f32,
        baseline_y: f32,
        size: f32,
        weight: FontWeight,
        family: FontFamily,
        color: Color,
        text: String,
        // ---- Text
        italic: bool,
        synthesize_italic: bool,
        font_stack: Vec<String>,
        letter_spacing: f32,
        tabular_nums: bool,
        underline: bool,
        strikethrough: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        gradient: Option<TextGradient>,
    },
    PushClip {
        x: f32,
        y: f32,
        w: f32,
        h: f32,
    },
    PopClip,
    Image {
        x: f32,
        y: f32,
        w: f32,
        h: f32,
        image_id: String,
        fit: ImageFit,
        radius: Radius,
    },
    // ---- Edges
    BorderSides {
        x: f32,
        y: f32,
        w: f32,
        h: f32,
        radius: Radius,
        top: Option<Border>,
        right: Option<Border>,
        bottom: Option<Border>,
        left: Option<Border>,
    },
    Outline {
        x: f32,
        y: f32,
        w: f32,
        h: f32,
        radius: Radius,
        outline: Outline,
    },
    StyledLine {
        x1: f32,
        y1: f32,
        x2: f32,
        y2: f32,
        width: f32,
        color: Color,
        style: BorderStyle,
    },
    // ---- Effects
    BoxShadow {
        x: f32,
        y: f32,
        w: f32,
        h: f32,
        radius: Radius,
        shadow: BoxShadow,
    },
    LinearGradient {
        x: f32,
        y: f32,
        w: f32,
        h: f32,
        radius: Radius,
        gradient: LinearGradient,
    },
    PushEdgeFade {
        x: f32,
        y: f32,
        w: f32,
        h: f32,
        fade: EdgeFade,
    },
    PopEdgeFade,
    PushOpacity {
        alpha: f32,
    },
    PopOpacity,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Codec)]
pub struct SemanticBox {
    pub id: String,
    pub role: String,
    pub rect: Rect,
    pub label: String,
    pub paint_order: u32,
    pub disabled: bool,
    pub owner_plugin_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Codec)]
pub struct HitBox {
    pub id: String,
    pub rect: Rect,
    pub paint_order: u32,
    pub action: Option<ActionTarget>,
    pub disabled: bool,
    pub owner_plugin_id: Option<String>,
    pub is_text_input: bool,
    #[serde(default)]
    pub is_copy_target: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Codec)]
pub struct ScrollMetrics {
    pub scroll_id: String,
    pub visible_rows_hint: u32,
    pub content_height: f32,
    pub viewport_height: f32,
    pub max_scroll_px: f32,
    pub scroll_offset_px: f32,
    pub thumb_rect: Option<Rect>,
    // ---- Scroll
    pub scroll_x_px: f32,
    pub content_width: f32,
    pub viewport_width: f32,
    pub max_scroll_x_px: f32,
    pub thumb_rect_x: Option<Rect>,
    pub viewport_rect: Option<Rect>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Codec)]
pub struct FocusedInputRect {
    pub id: String,
    pub rect: Rect,
    pub multiline: bool,
    pub masked: bool,
    pub font_size: f32,
    pub family: FontFamily,
    pub caret_rect: Rect,
    // ---- Read-only flag mirrored by browser DOM textarea
    #[serde(default)]
    pub read_only: bool,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct DisplayList {
    pub frame_seq: u64,
    pub last_input_seq: u64,
    pub last_input_ts_ns: u64,
    pub width: f32,
    pub height: f32,
    pub scale_factor: f32,
    pub bg: Color,
    pub cmds: Vec<DrawCmd>,
    pub semantics: Vec<SemanticBox>,
    pub hit_boxes: Vec<HitBox>,
    pub scroll_metrics: Vec<ScrollMetrics>,
    pub focused_input_rect: Option<FocusedInputRect>,
    // ---- Resolved cursor shape for host/browser/window
    #[serde(default)]
    pub cursor: CursorShape,
    /// A menu or a dialog is open: Escape is for it, and closes it. Told with the picture, as whoever presses goes by that.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_overlay: bool,
}

impl Kind for DisplayList {
    const NAME: &'static str = KIND_DISPLAY_LIST;
    type Key = ();
    type Shape = funga_stroma::StateShape;
}
impl StateKind for DisplayList {
    type Backing = funga_stroma::SnapshotBacking;
    funga_stroma::compared_by_eq!();
    funga_stroma::copied_by_clone!();
}
impl StateOut for DisplayList {}

// ========================================================================= Input, focus, scroll, facts

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Codec)]
#[non_exhaustive]
pub enum InputEventKind {
    PointerMove {
        x: f32,
        y: f32,
    },
    PointerDown {
        x: f32,
        y: f32,
        button: u8,
        modifiers: u8,
    },
    PointerUp {
        x: f32,
        y: f32,
        button: u8,
        modifiers: u8,
    },
    Wheel {
        x: f32,
        y: f32,
        delta_x: f32,
        delta_y: f32,
    },
    KeyDown {
        key: String,
        modifiers: u8,
        repeat: bool,
    },
    KeyUp {
        key: String,
        modifiers: u8,
    },
    TextInsert {
        text: String,
    },
    CompositionUpdate {
        text: String,
    },
    CompositionEnd {
        text: String,
    },
    /// Paste plain text into the focused field. A front end sends either the paste shortcut's
    /// `KeyDown` (after updating [`Self::Clipboard`]) or `Paste`, never both for one paste action.
    Paste {
        text: String,
    },
    /// What the system's clipboard holds now, before a key that pastes; empty if it is no text.
    Clipboard {
        text: String,
    },
    /// The middle button where another program's selection is to go: into the field at that place.
    PasteAt {
        x: f32,
        y: f32,
        text: String,
    },
    Resize {
        width: f32,
        height: f32,
        scale_factor: f32,
    },
    FocusLost,
    /// The window has the keyboard again.
    FocusGained,
    // ---- Drag pointer cancel
    PointerCancel,
    /// Paste an image into the field that had focus when the user pasted (`target_id`, or the
    /// currently focused field when `None`). A front end sends either the paste shortcut's
    /// `KeyDown` (when pasting text from [`Self::Clipboard`]) or `PasteImage`, never both text and
    /// an image for one paste action.
    PasteImage {
        #[serde(default)]
        target_id: Option<String>,
        mime: String,
        bytes: BoundedList<u8, MAX_PASTE_IMAGE_BYTES>,
        width: u32,
        height: u32,
    },
    // ---- Pointer leave, window visibility & system colour scheme
    PointerLeave,
    WindowVisibility {
        visible: bool,
    },
    ColorSchemeChanged {
        scheme: ColorScheme,
    },
    /// A window paste shortcut and the text read for that key. Deliver them
    /// together so no other sender can substitute its clipboard contents.
    PasteKey {
        key: String,
        modifiers: u8,
        repeat: bool,
        text: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Codec)]
pub struct InputEvent {
    pub seq: u64,
    pub ts_ns: u64,
    pub kind: InputEventKind,
}

impl Kind for InputEvent {
    const NAME: &'static str = KIND_INPUT_EVENT;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}
/// Mailbox limits for [`InputEvent`], sized to admit up to [`MAX_PASTE_IMAGE_BYTES`]
/// pasted images alongside ordinary burst input.
pub const INPUT_EVENT_QUEUE: Queue = Queue {
    places: 64,
    bytes: 64 * (MAX_PASTE_IMAGE_BYTES + 64 * 1024),
};

impl RequestKind for InputEvent {
    type Reply = ();
    const QUEUE: Queue = INPUT_EVENT_QUEUE;
}
impl InKind for InputEvent {
    const IS_EVENT: bool = false;
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, Codec)]
pub struct FocusState {
    pub focused_id: Option<String>,
    pub hovered_id: Option<String>,
    pub caret_byte: usize,
    pub selection_anchor_byte: Option<usize>,
    pub revision: u64,
    // ---- Live caret box in window coordinates for overlay anchoring
    #[serde(default)]
    pub caret_rect: Option<Rect>,
    /// An input method is at work in the focused field: its keys are not the app's.
    #[serde(default)]
    pub composing: bool,
}

impl Kind for FocusState {
    const NAME: &'static str = KIND_FOCUS_STATE;
    type Key = ();
    type Shape = funga_stroma::StateShape;
}
impl StateKind for FocusState {
    type Backing = funga_stroma::SnapshotBacking;
    funga_stroma::compared_by_eq!();
    funga_stroma::copied_by_clone!();
}
impl StateOut for FocusState {}

/// Logical, pixel-free scroll state (`mycena/Scroll@1`) keyed by `scroll_id`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
pub struct ScrollState {
    pub anchor_key: Option<String>,
    pub anchor_index: u64,
    pub visible_rows_hint: u32,
    pub total_items: u64,
    pub stick_to_bottom: bool,
    pub at_top: bool,
    pub at_bottom: bool,
    pub revision: u64,
}

impl Kind for ScrollState {
    const NAME: &'static str = KIND_SCROLL_STATE;
    type Key = String;
    type Shape = funga_stroma::StateShape;
}
impl StateKind for ScrollState {
    type Backing = funga_stroma::SnapshotBacking;
    funga_stroma::compared_by_eq!();
    funga_stroma::copied_by_clone!();
}
impl StateOut for ScrollState {}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
pub struct TextEditCmd {
    pub id: String,
    pub value: String,
    pub cursor_byte: usize,
    pub revision: u64,
}

impl Kind for TextEditCmd {
    const NAME: &'static str = KIND_TEXT_EDIT;
    type Key = String;
    type Shape = funga_stroma::RequestShape;
}
impl RequestKind for TextEditCmd {
    type Reply = ();
}
impl InKind for TextEditCmd {
    const IS_EVENT: bool = false;
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
pub struct TextSubmit {
    pub id: String,
    pub value: String,
    /// What was held with Enter, as in [`InputEventKind::KeyDown`].
    pub modifiers: u8,
}

impl Kind for TextSubmit {
    const NAME: &'static str = KIND_TEXT_SUBMIT;
    type Key = String;
    type Shape = funga_stroma::RequestShape;
}
impl RequestKind for TextSubmit {
    type Reply = ();
}
impl InKind for TextSubmit {
    const IS_EVENT: bool = false;
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
pub struct PluginUiAction {
    pub plugin_id: String,
    pub action_id: String,
    pub payload: Vec<u8>,
}

impl Kind for PluginUiAction {
    const NAME: &'static str = KIND_PLUGIN_ACTION;
    type Key = String;
    type Shape = funga_stroma::RequestShape;
}
impl RequestKind for PluginUiAction {
    type Reply = ();
}
impl InKind for PluginUiAction {
    const IS_EVENT: bool = false;
}

/// Per-owner sanitization, truncation, and sandbox accounting for untrusted slots.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
pub struct OwnerFacts {
    pub owner_id: String,
    pub views_accepted: u64,
    pub views_truncated: u64,
    pub views_rejected: u64,
    pub blocked_foreign_actions: u64,
    pub sanitized_floats: u64,
    pub bidi_chars_stripped: u64,
    pub control_chars_stripped: u64,
    pub spans_truncated: u64,
    pub text_chars_truncated: u64,
}

impl OwnerFacts {
    pub fn new(owner_id: impl Into<String>) -> Self {
        Self {
            owner_id: owner_id.into(),
            ..Self::default()
        }
    }

    pub fn record_decode_stats(&mut self, stats: &DecodeStats) {
        if stats.had_truncation() {
            self.views_truncated = self.views_truncated.saturating_add(1);
        }
        self.blocked_foreign_actions = self
            .blocked_foreign_actions
            .saturating_add(stats.blocked_typed_actions as u64);
        self.sanitized_floats = self
            .sanitized_floats
            .saturating_add(stats.non_finite_floats_sanitized as u64);
        self.bidi_chars_stripped = self
            .bidi_chars_stripped
            .saturating_add(stats.bidi_chars_stripped as u64);
        self.control_chars_stripped = self
            .control_chars_stripped
            .saturating_add(stats.control_chars_stripped as u64);
        self.spans_truncated = self.spans_truncated.saturating_add(stats.spans_truncated as u64);
        self.text_chars_truncated = self
            .text_chars_truncated
            .saturating_add(stats.text_chars_truncated as u64);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
pub struct MycenaFacts {
    pub frames_laid_out: u64,
    pub dispatch_failures: u64,
    pub hit_boxes_clipped_out: u64,
    pub blocked_foreign_actions: u64,
    /// Things the user did that no target took in time and that are lost. The app should say so.
    pub inputs_refused: u64,
    /// Keys and text for an element that had the keyboard and is no longer in the view.
    pub keys_without_target: u64,
    /// Kinds of messages that a view sent to an address that nobody registered. In a test that is a fault.
    pub without_address: BTreeSet<String>,
    pub owners: BTreeMap<String, OwnerFacts>,
}

impl Kind for MycenaFacts {
    const NAME: &'static str = KIND_FACTS;
    type Key = ();
    type Shape = funga_stroma::StateShape;
}
impl StateKind for MycenaFacts {
    type Backing = funga_stroma::SnapshotBacking;
    funga_stroma::compared_by_eq!();
    funga_stroma::copied_by_clone!();
}
impl StateOut for MycenaFacts {}

// ========================================================================= States of a style

/// Pointer cursor shape requested by the view or resolved by host interaction state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, Codec)]
pub enum CursorShape {
    #[default]
    Default,
    Pointer,
    Text,
    ColResize,
    RowResize,
    Grab,
    Grabbing,
    Move,
    NotAllowed,
}

impl CursorShape {
    pub fn to_css(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Pointer => "pointer",
            Self::Text => "text",
            Self::ColResize => "col-resize",
            Self::RowResize => "row-resize",
            Self::Grab => "grab",
            Self::Grabbing => "grabbing",
            Self::Move => "move",
            Self::NotAllowed => "not-allowed",
        }
    }

    fn from_tag(tag: u8) -> Result<Self, BoundedDecodeError> {
        match tag {
            0 => Ok(Self::Default),
            1 => Ok(Self::Pointer),
            2 => Ok(Self::Text),
            3 => Ok(Self::ColResize),
            4 => Ok(Self::RowResize),
            5 => Ok(Self::Grab),
            6 => Ok(Self::Grabbing),
            7 => Ok(Self::Move),
            8 => Ok(Self::NotAllowed),
            _ => Err(BoundedDecodeError::InvalidTag {
                what: "CursorShape",
                tag,
            }),
        }
    }
}

/// Interactive, ancestor-group, or scroll-position state condition for `.when(state, style)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum StyleState {
    Hover,
    Pressed,
    Focus,
    Disabled,
    Selected,
    GroupHover(String),
    GroupPressed(String),
    GroupFocus(String),
    /// True when the named `VirtualList` or `ScrollBox` is further from its end/bottom than `min_px`.
    ScrolledFromEnd {
        scroll_id: String,
        min_px: u32,
    },
    /// True when the named `VirtualList` or `ScrollBox` is further from its start/top than `min_px`.
    ScrolledFromStart {
        scroll_id: String,
        min_px: u32,
    },
    /// Built-in host state active for ~1.5 s after this `.copies(..)` node is pressed.
    Copied,
    /// Built-in host state active for ~1.5 s after a `.copies(..)` node inside ancestor `group` is pressed, as long as
    /// that node is in the view.
    GroupCopied(String),
}

impl StyleState {
    /// Default distance threshold (`24` logical px) away from the bottom/end of `scroll_id`.
    pub fn scrolled_from_end(scroll_id: impl Into<String>) -> Self {
        Self::ScrolledFromEnd {
            scroll_id: scroll_id.into(),
            min_px: 24,
        }
    }

    /// Explicit distance threshold (`min_px` logical px) away from the bottom/end of `scroll_id`.
    pub fn scrolled_from_end_px(scroll_id: impl Into<String>, min_px: u32) -> Self {
        Self::ScrolledFromEnd {
            scroll_id: scroll_id.into(),
            min_px,
        }
    }

    /// Default distance threshold (`24` logical px) away from the top/start of `scroll_id`.
    pub fn scrolled_from_start(scroll_id: impl Into<String>) -> Self {
        Self::ScrolledFromStart {
            scroll_id: scroll_id.into(),
            min_px: 24,
        }
    }

    /// Explicit distance threshold (`min_px` logical px) away from the top/start of `scroll_id`.
    pub fn scrolled_from_start_px(scroll_id: impl Into<String>, min_px: u32) -> Self {
        Self::ScrolledFromStart {
            scroll_id: scroll_id.into(),
            min_px,
        }
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        match self {
            Self::Hover => put_u8(o, 0),
            Self::Pressed => put_u8(o, 1),
            Self::Focus => put_u8(o, 2),
            Self::Disabled => put_u8(o, 3),
            Self::Selected => put_u8(o, 4),
            Self::GroupHover(g) => {
                put_u8(o, 5);
                put_str(o, g);
            }
            Self::GroupPressed(g) => {
                put_u8(o, 6);
                put_str(o, g);
            }
            Self::GroupFocus(g) => {
                put_u8(o, 7);
                put_str(o, g);
            }
            Self::ScrolledFromEnd { scroll_id, min_px } => {
                put_u8(o, 8);
                put_str(o, scroll_id);
                put_u32(o, *min_px);
            }
            Self::ScrolledFromStart { scroll_id, min_px } => {
                put_u8(o, 9);
                put_str(o, scroll_id);
                put_u32(o, *min_px);
            }
            Self::Copied => put_u8(o, 10),
            Self::GroupCopied(g) => {
                put_u8(o, 11);
                put_str(o, g);
            }
        }
    }

    fn decode_bounded(
        r: &mut Reader<'_>,
        bounds: &ViewBounds,
        stats: &mut DecodeStats,
    ) -> Result<Self, BoundedDecodeError> {
        let max_g = if bounds.allow_typed_actions {
            128
        } else {
            UNTRUSTED_MAX_GROUP_NAME_CHARS
        };
        match take_u8(r)? {
            0 => Ok(Self::Hover),
            1 => Ok(Self::Pressed),
            2 => Ok(Self::Focus),
            3 => Ok(Self::Disabled),
            4 => Ok(Self::Selected),
            5 => Ok(Self::GroupHover(take_sanitized_str(
                r,
                "StyleState.GroupHover",
                false,
                max_g,
                stats,
            )?)),
            6 => Ok(Self::GroupPressed(take_sanitized_str(
                r,
                "StyleState.GroupPressed",
                false,
                max_g,
                stats,
            )?)),
            7 => Ok(Self::GroupFocus(take_sanitized_str(
                r,
                "StyleState.GroupFocus",
                false,
                max_g,
                stats,
            )?)),
            8 => {
                let scroll_id = take_sanitized_str(r, "StyleState.ScrolledFromEnd", false, max_g, stats)?;
                let min_px = take_u32(r)?;
                Ok(Self::ScrolledFromEnd { scroll_id, min_px })
            }
            9 => {
                let scroll_id = take_sanitized_str(r, "StyleState.ScrolledFromStart", false, max_g, stats)?;
                let min_px = take_u32(r)?;
                Ok(Self::ScrolledFromStart { scroll_id, min_px })
            }
            10 => Ok(Self::Copied),
            11 => Ok(Self::GroupCopied(take_sanitized_str(
                r,
                "StyleState.GroupCopied",
                false,
                max_g,
                stats,
            )?)),
            tag => Err(BoundedDecodeError::InvalidTag {
                what: "StyleState",
                tag,
            }),
        }
    }

    pub fn referenced_group(&self) -> Option<&str> {
        match self {
            Self::GroupHover(g) | Self::GroupPressed(g) | Self::GroupFocus(g) | Self::GroupCopied(g) => {
                Some(g.as_str())
            }
            _ => None,
        }
    }
}

/// Visual/behavioral overrides applied when a [`StyleState`] is active.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StyleOverride {
    pub bg: Option<Color>,
    pub border: Option<Border>,
    pub color: Option<Color>,
    pub opacity: Option<f32>,
    pub visible: Option<bool>,
    pub cursor: Option<CursorShape>,
}

impl StyleOverride {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn bg(mut self, c: Color) -> Self {
        self.bg = Some(c);
        self
    }

    pub fn border(mut self, width: f32, color: Color) -> Self {
        self.border = Some(Border::new(width, color));
        self
    }

    pub fn color(mut self, c: Color) -> Self {
        self.color = Some(c);
        self
    }

    pub fn opacity(mut self, alpha: f32) -> Self {
        self.opacity = Some(alpha);
        self
    }

    pub fn visible(mut self, visible: bool) -> Self {
        self.visible = Some(visible);
        self
    }

    pub fn cursor(mut self, cursor: CursorShape) -> Self {
        self.cursor = Some(cursor);
        self
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_opt_color(o, &self.bg);
        put_opt(o, &self.border, |out, b| b.encode_raw(out));
        put_opt_color(o, &self.color);
        put_opt_f32(o, self.opacity);
        put_opt(o, &self.visible, |out, v| put_bool(out, *v));
        put_opt(o, &self.cursor, |out, c| out.write_codec(c));
    }

    fn decode_bounded(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        let bg = take_opt(r, "StyleOverride.bg", take_color)?;
        let border = take_opt(r, "StyleOverride.border", Border::decode_finite)?;
        let color = take_opt(r, "StyleOverride.color", take_color)?;
        let opacity = take_opt(r, "StyleOverride.opacity", |rd| {
            take_f32_finite(rd, "StyleOverride.opacity")
        })?;
        let visible = take_opt(r, "StyleOverride.visible", take_bool)?;
        let cursor = take_opt(r, "StyleOverride.cursor", |rd| CursorShape::from_tag(take_u8(rd)?))?;
        Ok(Self {
            bg,
            border,
            color,
            opacity,
            visible,
            cursor,
        })
    }
}

/// Conditional state rule with an optional host-clock activation delay in milliseconds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StateRule {
    pub state: StyleState,
    pub delay_ms: u32,
    pub style: StyleOverride,
}

impl StateRule {
    pub fn new(state: StyleState, style: StyleOverride) -> Self {
        Self {
            state,
            delay_ms: 0,
            style,
        }
    }

    pub fn delayed(state: StyleState, delay_ms: u32, style: StyleOverride) -> Self {
        Self { state, delay_ms, style }
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        self.state.encode_raw(o);
        put_u32(o, self.delay_ms);
        self.style.encode_raw(o);
    }

    fn decode_bounded(
        r: &mut Reader<'_>,
        bounds: &ViewBounds,
        stats: &mut DecodeStats,
    ) -> Result<Self, BoundedDecodeError> {
        let state = StyleState::decode_bounded(r, bounds, stats)?;
        let delay_ms = take_u32(r)?;
        if !bounds.allow_typed_actions && delay_ms > UNTRUSTED_MAX_DELAY_MS {
            return Err(BoundedDecodeError::InvalidDelayMs {
                delay_ms,
                max: UNTRUSTED_MAX_DELAY_MS,
            });
        }
        let style = StyleOverride::decode_bounded(r)?;
        Ok(Self { state, delay_ms, style })
    }
}

/// Declarative state, group, opacity, visibility, cursor, and accessibility annotations on a node.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct StateWrapStyle {
    pub id: Option<String>,
    pub group: Option<String>,
    pub selected: bool,
    pub disabled: bool,
    pub focusable: bool,
    pub opacity: Option<f32>,
    pub visible: Option<bool>,
    pub cursor: Option<CursorShape>,
    pub role: Option<String>,
    pub accessible_name: Option<String>,
    pub rules: Vec<StateRule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copies: Option<String>,
}

impl StateWrapStyle {
    fn encode_raw(&self, o: &mut impl WireSink) {
        put_opt_str(o, &self.id);
        put_opt_str(o, &self.group);
        put_bool(o, self.selected);
        put_bool(o, self.disabled);
        put_bool(o, self.focusable);
        put_opt_f32(o, self.opacity);
        put_opt(o, &self.visible, |out, v| put_bool(out, *v));
        put_opt(o, &self.cursor, |out, c| out.write_codec(c));
        put_opt_str(o, &self.role);
        put_opt_str(o, &self.accessible_name);
        put_u32(o, self.rules.len() as u32);
        for rule in &self.rules {
            rule.encode_raw(o);
        }
        put_opt_str(o, &self.copies);
    }

    fn decode_bounded(
        r: &mut Reader<'_>,
        bounds: &ViewBounds,
        active_groups: &[String],
        stats: &mut DecodeStats,
    ) -> Result<Self, BoundedDecodeError> {
        let id = take_opt(r, "StateWrap.id", |rd| {
            take_sanitized_str(rd, "StateWrap.id", false, bounds.max_text_chars, stats)
        })?;
        let max_g = if bounds.allow_typed_actions {
            128
        } else {
            UNTRUSTED_MAX_GROUP_NAME_CHARS
        };
        let group = take_opt(r, "StateWrap.group", |rd| {
            take_sanitized_str(rd, "StateWrap.group", false, max_g, stats)
        })?;
        if !bounds.allow_typed_actions
            && let Some(g) = &group
            && g.is_empty()
        {
            return Err(BoundedDecodeError::ForeignGroupNotOwned { group: g.clone() });
        }
        let selected = take_bool(r)?;
        let disabled = take_bool(r)?;
        let focusable = take_bool(r)?;
        let opacity = take_opt(r, "StateWrap.opacity", |rd| take_f32_finite(rd, "StateWrap.opacity"))?;
        let visible = take_opt(r, "StateWrap.visible", take_bool)?;
        let cursor = take_opt(r, "StateWrap.cursor", |rd| CursorShape::from_tag(take_u8(rd)?))?;
        let role = take_opt(r, "StateWrap.role", |rd| {
            take_sanitized_str(rd, "StateWrap.role", false, 64, stats)
        })?;
        let accessible_name = take_opt(r, "StateWrap.accessible_name", |rd| {
            take_sanitized_str(rd, "StateWrap.accessible_name", false, bounds.max_text_chars, stats)
        })?;
        let rule_count = take_len_checked(r, "StateWrap.rules", MIN_STATE_RULE_BYTES)?;
        let max_rules = if bounds.allow_typed_actions {
            HOST_MAX_STATE_RULES
        } else {
            UNTRUSTED_MAX_STATE_RULES
        };
        if rule_count > max_rules {
            return Err(BoundedDecodeError::StateRuleLimitExceeded {
                count: rule_count,
                max: max_rules,
            });
        }
        let mut rules = Vec::with_capacity(rule_count);
        for _ in 0..rule_count {
            let rule = StateRule::decode_bounded(r, bounds, stats)?;
            if !bounds.allow_typed_actions
                && let Some(ref_g) = rule.state.referenced_group()
            {
                let owned_by_self = group.as_deref() == Some(ref_g);
                let owned_by_ancestor = active_groups.iter().any(|ag| ag == ref_g);
                if ref_g.is_empty() || (!owned_by_self && !owned_by_ancestor) {
                    return Err(BoundedDecodeError::ForeignGroupNotOwned {
                        group: ref_g.to_owned(),
                    });
                }
            }
            rules.push(rule);
        }
        let max_copy = if bounds.allow_typed_actions {
            HOST_MAX_TEXT_CHARS
        } else {
            UNTRUSTED_MAX_COPY_CHARS
        };
        let copies = take_opt(r, "StateWrap.copies", |rd| {
            take_sanitized_str(rd, "StateWrap.copies", true, max_copy, stats)
        })?;
        Ok(Self {
            id,
            group,
            selected,
            disabled,
            focusable,
            opacity,
            visible,
            cursor,
            role,
            accessible_name,
            rules,
            copies,
        })
    }
}

// ========================================================================= Overlays

/// Declarative configuration of a floating overlay anchored to a view or text-field caret.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OverlaySpec {
    pub id: Option<String>,
    pub side: OverlaySide,
    pub align: OverlayAlign,
    pub offset: f32,
    pub kind: OverlayKind,
    pub flip_horizontal: bool,
    pub trap_focus: bool,
    pub anchor_to_caret: Option<String>,
    pub on_dismiss: Option<ActionTarget>,
    pub role: Option<String>,
    pub accessible_name: Option<String>,
    /// Covers the whole window in this colour, and the overlay stands in the middle of it.
    pub backdrop: Option<Color>,
    /// Sent when the anchor is pressed with the secondary button; the overlay then opens at the pointer.
    pub on_context: Option<Box<ActionTarget>>,
    /// A click on the anchor with the middle button.
    pub on_middle: Option<Box<ActionTarget>>,
}

impl Default for OverlaySpec {
    fn default() -> Self {
        Self {
            id: None,
            side: OverlaySide::Bottom,
            align: OverlayAlign::Start,
            offset: 4.0,
            kind: OverlayKind::Popover,
            flip_horizontal: false,
            trap_focus: true,
            anchor_to_caret: None,
            on_dismiss: None,
            role: None,
            accessible_name: None,
            backdrop: None,
            on_context: None,
            on_middle: None,
        }
    }
}

impl OverlaySpec {
    fn encode_raw(&self, o: &mut impl WireSink) {
        put_opt_str(o, &self.id);
        put_u8(o, self.side.to_tag());
        put_u8(o, self.align.to_tag());
        put_f32(o, self.offset);
        put_u8(o, self.kind.to_tag());
        put_bool(o, self.flip_horizontal);
        put_bool(o, self.trap_focus);
        put_opt_str(o, &self.anchor_to_caret);
        put_opt(o, &self.on_dismiss, |out, a| a.encode_raw(out));
        put_opt_str(o, &self.role);
        put_opt_str(o, &self.accessible_name);
        put_opt(o, &self.backdrop, |out, c| out.write_codec(c));
        put_opt(o, &self.on_context, |out, a| a.encode_raw(out));
        put_opt(o, &self.on_middle, |out, a| a.encode_raw(out));
    }

    fn decode_bounded(
        r: &mut Reader<'_>,
        bounds: &ViewBounds,
        stats: &mut DecodeStats,
    ) -> Result<Self, BoundedDecodeError> {
        let id = take_opt(r, "OverlaySpec.id", |rd| {
            take_sanitized_str(rd, "OverlaySpec.id", false, bounds.max_text_chars, stats)
        })?;
        let side_tag = take_u8(r)?;
        let side = OverlaySide::from_tag(side_tag).ok_or(BoundedDecodeError::InvalidTag {
            what: "OverlaySide",
            tag: side_tag,
        })?;
        let align_tag = take_u8(r)?;
        let align = OverlayAlign::from_tag(align_tag).ok_or(BoundedDecodeError::InvalidTag {
            what: "OverlayAlign",
            tag: align_tag,
        })?;
        let offset = take_f32_finite(r, "OverlaySpec.offset")?;
        let kind_tag = take_u8(r)?;
        let kind = OverlayKind::from_tag(kind_tag).ok_or(BoundedDecodeError::InvalidTag {
            what: "OverlayKind",
            tag: kind_tag,
        })?;
        let flip_horizontal = take_bool(r)?;
        let trap_focus = take_bool(r)?;
        let anchor_to_caret = take_opt(r, "OverlaySpec.anchor_to_caret", |rd| {
            take_sanitized_str(rd, "OverlaySpec.anchor_to_caret", false, bounds.max_text_chars, stats)
        })?;
        let on_dismiss = take_opt(r, "OverlaySpec.on_dismiss", |rd| {
            ActionTarget::decode_bounded(rd, bounds, stats)
        })?;
        let role = take_opt(r, "OverlaySpec.role", |rd| {
            take_sanitized_str(rd, "OverlaySpec.role", false, 64, stats)
        })?;
        let accessible_name = take_opt(r, "OverlaySpec.accessible_name", |rd| {
            take_sanitized_str(rd, "OverlaySpec.accessible_name", false, bounds.max_text_chars, stats)
        })?;
        let backdrop = take_opt(r, "OverlaySpec.backdrop", take_color)?;
        let on_context = take_opt(r, "OverlaySpec.on_context", |rd| {
            ActionTarget::decode_bounded(rd, bounds, stats).map(Box::new)
        })?;
        let on_middle = take_opt(r, "OverlaySpec.on_middle", |rd| {
            ActionTarget::decode_bounded(rd, bounds, stats).map(Box::new)
        })?;
        Ok(Self {
            id,
            side,
            align,
            offset,
            kind,
            flip_horizontal,
            trap_focus,
            anchor_to_caret,
            on_dismiss,
            role,
            accessible_name,
            backdrop,
            on_context,
            on_middle,
        })
    }
}

// ========================================================================= Tooltip

/// Content displayed inside a host-only tooltip (foreign views may use `Text` only).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum TooltipContent {
    Text(String),
    View(Box<ViewNode>),
}

/// Configuration for a host-only tooltip attached to an element.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TooltipSpec {
    pub delay_ms: u32,
    pub side: OverlaySide,
    pub align: OverlayAlign,
    pub offset: f32,
    pub accessible_name: Option<String>,
}

impl Default for TooltipSpec {
    fn default() -> Self {
        Self {
            delay_ms: 300,
            side: OverlaySide::Top,
            align: OverlayAlign::Center,
            offset: 8.0,
            accessible_name: None,
        }
    }
}

impl TooltipSpec {
    fn encode_raw(&self, o: &mut impl WireSink) {
        put_u32(o, self.delay_ms);
        put_u8(o, self.side.to_tag());
        put_u8(o, self.align.to_tag());
        put_f32(o, self.offset);
        put_opt_str(o, &self.accessible_name);
    }

    fn decode_bounded(
        r: &mut Reader<'_>,
        bounds: &ViewBounds,
        stats: &mut DecodeStats,
    ) -> Result<Self, BoundedDecodeError> {
        let delay_ms = take_u32(r)?;
        if !bounds.allow_typed_actions && delay_ms > UNTRUSTED_MAX_DELAY_MS {
            return Err(BoundedDecodeError::InvalidDelayMs {
                delay_ms,
                max: UNTRUSTED_MAX_DELAY_MS,
            });
        }
        let side_tag = take_u8(r)?;
        let side = OverlaySide::from_tag(side_tag).ok_or(BoundedDecodeError::InvalidTag {
            what: "TooltipSpec.side",
            tag: side_tag,
        })?;
        let align_tag = take_u8(r)?;
        let align = OverlayAlign::from_tag(align_tag).ok_or(BoundedDecodeError::InvalidTag {
            what: "TooltipSpec.align",
            tag: align_tag,
        })?;
        let offset = take_f32_finite(r, "TooltipSpec.offset")?;
        let accessible_name = take_opt(r, "TooltipSpec.accessible_name", |rd| {
            take_sanitized_str(rd, "TooltipSpec.accessible_name", false, bounds.max_text_chars, stats)
        })?;
        Ok(Self {
            delay_ms,
            side,
            align,
            offset,
            accessible_name,
        })
    }
}

// ========================================================================= Drag

/// Lifecycle phase of a pointer drag gesture.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Codec)]
pub enum DragPhase {
    Start,
    Move,
    End,
    Cancel,
}

/// Message sent by the host for a pointer drag gesture (`mycena/DragEvent@1`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Codec)]
pub struct DragEvent {
    pub id: String,
    pub tag: String,
    pub phase: DragPhase,
    pub x: f32,
    pub y: f32,
    pub start_x: f32,
    pub start_y: f32,
    pub dx: f32,
    pub dy: f32,
    pub modifiers: u8,
}

impl Kind for DragEvent {
    const NAME: &'static str = KIND_DRAG_EVENT;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}
impl RequestKind for DragEvent {
    type Reply = ();
}
impl InKind for DragEvent {
    const IS_EVENT: bool = false;
}

/// Declarative drag-handle configuration attached to a native view node.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DragSpec {
    pub id: Option<String>,
    pub tag: String,
    pub target: ActionTarget,
    pub threshold_px: f32,
    pub cursor: Option<CursorShape>,
    pub role: Option<String>,
    pub accessible_name: Option<String>,
}

impl DragSpec {
    fn encode_raw(&self, o: &mut impl WireSink) {
        put_opt_str(o, &self.id);
        put_str(o, &self.tag);
        self.target.encode_raw(o);
        put_f32(o, self.threshold_px);
        put_opt(o, &self.cursor, |out, c| out.write_codec(c));
        put_opt_str(o, &self.role);
        put_opt_str(o, &self.accessible_name);
    }

    fn decode_bounded(
        r: &mut Reader<'_>,
        bounds: &ViewBounds,
        stats: &mut DecodeStats,
    ) -> Result<Self, BoundedDecodeError> {
        let id = take_opt(r, "DragSpec.id", |rd| {
            take_sanitized_str(rd, "DragSpec.id", false, bounds.max_text_chars, stats)
        })?;
        let tag = take_sanitized_str(r, "DragSpec.tag", false, bounds.max_text_chars, stats)?;
        let target = ActionTarget::decode_bounded(r, bounds, stats)?;
        let threshold_px = take_f32_finite(r, "DragSpec.threshold_px")?;
        let cursor = take_opt(r, "DragSpec.cursor", |rd| CursorShape::from_tag(take_u8(rd)?))?;
        let role = take_opt(r, "DragSpec.role", |rd| {
            take_sanitized_str(rd, "DragSpec.role", false, 64, stats)
        })?;
        let accessible_name = take_opt(r, "DragSpec.accessible_name", |rd| {
            take_sanitized_str(rd, "DragSpec.accessible_name", false, bounds.max_text_chars, stats)
        })?;
        Ok(Self {
            id,
            tag,
            target,
            threshold_px,
            cursor,
            role,
            accessible_name,
        })
    }
}

// ========================================================================= Links

/// Visual overrides applied to a link span on hover (and optional persistent underline).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct LinkStyle {
    pub color: Option<Color>,
    pub bg: Option<Color>,
    pub underline: bool,
}

impl LinkStyle {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn color(mut self, color: Color) -> Self {
        self.color = Some(color);
        self
    }

    pub fn bg(mut self, bg: Color) -> Self {
        self.bg = Some(bg);
        self
    }

    pub fn underline(mut self, underline: bool) -> Self {
        self.underline = underline;
        self
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_opt_color(o, &self.color);
        put_opt_color(o, &self.bg);
        put_bool(o, self.underline);
    }

    fn decode_bounded(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        let color = take_opt(r, "LinkStyle.color", take_color)?;
        let bg = take_opt(r, "LinkStyle.bg", take_color)?;
        let underline = take_bool(r)?;
        Ok(Self { color, bg, underline })
    }
}

/// Validates that a link target from an untrusted (plugin) view uses an explicit safe scheme
/// (`https://`, `http://`, or `mailto:`) and never an active/local scheme like `javascript:` or `file:`.
pub fn is_safe_foreign_link_target(target: &str) -> bool {
    let trimmed = target.trim();
    if trimmed.is_empty() {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    lower.starts_with("https://") || lower.starts_with("http://") || lower.starts_with("mailto:")
}

/// Link annotation attached to span `span_index` of a `RichText` (or `0` for `Text`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SpanLink {
    pub span_index: u32,
    pub target: String,
    pub hover_style: LinkStyle,
    pub always_underline: bool,
    pub accessible_name: Option<String>,
}

impl SpanLink {
    fn encode_raw(&self, o: &mut impl WireSink) {
        put_u32(o, self.span_index);
        put_str(o, &self.target);
        self.hover_style.encode_raw(o);
        put_bool(o, self.always_underline);
        put_opt_str(o, &self.accessible_name);
    }

    fn decode_bounded(
        r: &mut Reader<'_>,
        bounds: &ViewBounds,
        stats: &mut DecodeStats,
    ) -> Result<Self, BoundedDecodeError> {
        let span_index = take_u32(r)?;
        let max_target = if bounds.allow_typed_actions {
            bounds.max_text_chars
        } else {
            UNTRUSTED_MAX_LINK_TARGET_CHARS
        };
        let target = take_sanitized_str(r, "SpanLink.target", false, max_target, stats)?;
        if !bounds.allow_typed_actions && !is_safe_foreign_link_target(&target) {
            return Err(BoundedDecodeError::DisallowedLinkScheme { target });
        }
        let hover_style = LinkStyle::decode_bounded(r)?;
        let always_underline = take_bool(r)?;
        let accessible_name = take_opt(r, "SpanLink.accessible_name", |rd| {
            take_sanitized_str(rd, "SpanLink.accessible_name", false, bounds.max_text_chars, stats)
        })?;
        Ok(Self {
            span_index,
            target,
            hover_style,
            always_underline,
            accessible_name,
        })
    }
}

/// Message sent when a user activates a link (`mycena/LinkClick@1`).
/// The host never opens URLs itself; the app decides how to handle `target`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
pub struct LinkClick {
    pub id: String,
    pub target: String,
    pub modifiers: u8,
    pub owner_plugin_id: Option<String>,
}

impl Kind for LinkClick {
    const NAME: &'static str = KIND_LINK_CLICK;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}
impl RequestKind for LinkClick {
    type Reply = ();
}
impl InKind for LinkClick {
    const IS_EVENT: bool = false;
}

// ========================================================================= Text field

/// Configurable Enter / modifier-Enter submit key vs newline key policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum SubmitKey {
    /// Plain `Enter` submits; `Shift+Enter` inserts a newline in multiline inputs.
    Enter,
    /// `Ctrl+Enter` / `Cmd+Enter` submits; plain `Enter` inserts a newline in multiline inputs.
    #[default]
    ModEnter,
    /// `Enter` inserts a newline; submitting via keyboard Enter is disabled.
    None,
}

impl SubmitKey {
    fn to_tag(self) -> u8 {
        match self {
            Self::Enter => 0,
            Self::ModEnter => 1,
            Self::None => 2,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, BoundedDecodeError> {
        match tag {
            0 => Ok(Self::Enter),
            1 => Ok(Self::ModEnter),
            2 => Ok(Self::None),
            _ => Err(BoundedDecodeError::InvalidTag { what: "SubmitKey", tag }),
        }
    }
}

/// Message dispatched when an image is pasted into a focused text field (`mycena/PastedImage@1`).
///
/// Without `bytes` there is one that could not be taken: it has a size and is larger than [`MAX_PASTE_IMAGE_BYTES`], or it has none and
/// is damaged. Whoever pasted it should hear of that.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, Codec)]
pub struct PastedImage {
    pub id: String,
    pub mime: String,
    pub bytes: BoundedList<u8, MAX_PASTE_IMAGE_BYTES>,
    pub width: u32,
    pub height: u32,
}

impl Kind for PastedImage {
    const NAME: &'static str = KIND_PASTED_IMAGE;
    type Key = ();
    type Shape = funga_stroma::RequestShape;
}
/// Mailbox limits for [`PastedImage`], sized to admit full-size pasted images up to
/// [`MAX_PASTE_IMAGE_BYTES`] plus framing metadata (4 places keeps memory bounded under a stuck receiver).
pub const PASTED_IMAGE_QUEUE: Queue = Queue {
    places: 4,
    bytes: 4 * (MAX_PASTE_IMAGE_BYTES + 64 * 1024),
};

impl RequestKind for PastedImage {
    type Reply = ();
    const QUEUE: Queue = PASTED_IMAGE_QUEUE;
}
impl InKind for PastedImage {
    const IS_EVENT: bool = false;
}

/// Text-field extensions attached around a `ViewNode::TextInput`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct TextFieldConfig {
    pub min_height: Option<f32>,
    pub max_height: Option<f32>,
    pub submit_key: SubmitKey,
    pub read_only: bool,
    /// Escape empties the field and leaves the keyboard in it, as a search field does.
    pub escape_clears: bool,
    /// Escape leaves the keyboard in it, for a field where one writes all the time.
    pub escape_stays: bool,
    /// The view around the field that belongs to it: a press there that means nothing else is one into the field.
    pub frame: Option<String>,
    pub on_paste_image: Option<ActionTarget>,
    pub role: Option<String>,
    pub accessible_name: Option<String>,
    /// The arrows up and down go through a list of the app's and not through the text.
    pub on_list_key: Option<ActionTarget>,
    /// And also Tab, with Shift or without, and Backspace when there is nothing to delete.
    pub list_has_tabs: bool,
    /// See `View::clears_on_submit`: with how many submits of this field the app has dealt.
    pub submits_taken: Option<u64>,
}

impl TextFieldConfig {
    fn encode_raw(&self, o: &mut impl WireSink) {
        put_opt_f32(o, self.min_height);
        put_opt_f32(o, self.max_height);
        put_u8(o, self.submit_key.to_tag());
        put_bool(o, self.read_only);
        put_bool(o, self.escape_clears);
        put_bool(o, self.escape_stays);
        put_opt_str(o, &self.frame);
        put_opt(o, &self.on_paste_image, |out, a| a.encode_raw(out));
        put_opt_str(o, &self.role);
        put_opt_str(o, &self.accessible_name);
        put_opt(o, &self.on_list_key, |out, a| a.encode_raw(out));
        put_bool(o, self.list_has_tabs);
        put_opt(o, &self.submits_taken, |out, n| put_u64(out, *n));
    }

    fn decode_bounded(
        r: &mut Reader<'_>,
        bounds: &ViewBounds,
        stats: &mut DecodeStats,
    ) -> Result<Self, BoundedDecodeError> {
        let min_height = take_opt(r, "TextFieldConfig.min_height", |rd| {
            take_f32_finite(rd, "TextFieldConfig.min_height")
        })?;
        let max_height = take_opt(r, "TextFieldConfig.max_height", |rd| {
            take_f32_finite(rd, "TextFieldConfig.max_height")
        })?;
        let submit_key = SubmitKey::from_tag(take_u8(r)?)?;
        let read_only = take_bool(r)?;
        let escape_clears = take_bool(r)?;
        let escape_stays = take_bool(r)?;
        let frame = take_opt(r, "TextFieldConfig.frame", |rd| {
            take_sanitized_str(rd, "TextFieldConfig.frame", false, 256, stats)
        })?;
        let on_paste_image = take_opt(r, "TextFieldConfig.on_paste_image", |rd| {
            ActionTarget::decode_bounded(rd, bounds, stats)
        })?;
        let role = take_opt(r, "TextFieldConfig.role", |rd| {
            take_sanitized_str(rd, "TextFieldConfig.role", false, 64, stats)
        })?;
        let accessible_name = take_opt(r, "TextFieldConfig.accessible_name", |rd| {
            take_sanitized_str(
                rd,
                "TextFieldConfig.accessible_name",
                false,
                bounds.max_text_chars,
                stats,
            )
        })?;
        let on_list_key = take_opt(r, "TextFieldConfig.on_list_key", |rd| {
            ActionTarget::decode_bounded(rd, bounds, stats)
        })?;
        let list_has_tabs = take_bool(r)?;
        let submits_taken = take_opt(r, "TextFieldConfig.submits_taken", take_u64)?;
        Ok(Self {
            min_height,
            max_height,
            submit_key,
            read_only,
            escape_clears,
            escape_stays,
            frame,
            on_paste_image,
            role,
            accessible_name,
            on_list_key,
            list_has_tabs,
            submits_taken,
        })
    }
}

// ========================================================================= Motion

/// Declarative property transition specification.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TransitionSpec {
    pub property: TransitionProperty,
    pub duration_ms: u32,
    pub curve: EasingCurve,
}

impl TransitionSpec {
    pub fn new(property: TransitionProperty, duration_ms: u32, curve: EasingCurve) -> Self {
        Self {
            property,
            duration_ms,
            curve,
        }
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        put_u8(o, self.property.to_tag());
        put_u32(o, self.duration_ms);
        match self.curve {
            EasingCurve::Linear => put_u8(o, 0),
            EasingCurve::Ease => put_u8(o, 1),
            EasingCurve::EaseIn => put_u8(o, 2),
            EasingCurve::EaseOut => put_u8(o, 3),
            EasingCurve::EaseInOut => put_u8(o, 4),
            EasingCurve::CubicBezier(x1, y1, x2, y2) => {
                put_u8(o, 5);
                put_f32(o, x1);
                put_f32(o, y1);
                put_f32(o, x2);
                put_f32(o, y2);
            }
            EasingCurve::Steps(n) => {
                put_u8(o, 6);
                put_u32(o, u32::from(n));
            }
        }
    }

    fn decode_bounded(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        let ptag = take_u8(r)?;
        let property = TransitionProperty::from_tag(ptag).ok_or(BoundedDecodeError::InvalidTag {
            what: "TransitionProperty",
            tag: ptag,
        })?;
        let duration_ms = take_u32(r)?;
        let curve = match take_u8(r)? {
            0 => EasingCurve::Linear,
            1 => EasingCurve::Ease,
            2 => EasingCurve::EaseIn,
            3 => EasingCurve::EaseOut,
            4 => EasingCurve::EaseInOut,
            5 => EasingCurve::CubicBezier(
                take_f32_finite(r, "EasingCurve.x1")?,
                take_f32_finite(r, "EasingCurve.y1")?,
                take_f32_finite(r, "EasingCurve.x2")?,
                take_f32_finite(r, "EasingCurve.y2")?,
            ),
            6 => EasingCurve::Steps(take_u32(r)?.min(u32::from(u16::MAX)) as u16),
            tag => {
                return Err(BoundedDecodeError::InvalidTag {
                    what: "EasingCurve",
                    tag,
                });
            }
        };
        Ok(Self {
            property,
            duration_ms,
            curve,
        })
    }
}

/// Repeating stepped host-clock animation loop.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MotionLoop {
    /// General stepped opacity pulse (allowed for bounded embedded views too).
    Pulse {
        period_ms: u32,
        steps: u16,
        min_opacity: f32,
        max_opacity: f32,
    },
}

impl MotionLoop {
    pub fn period_ms(&self) -> u32 {
        match self {
            Self::Pulse { period_ms, .. } => *period_ms,
        }
    }

    fn encode_raw(&self, o: &mut impl WireSink) {
        match self {
            Self::Pulse {
                period_ms,
                steps,
                min_opacity,
                max_opacity,
            } => {
                put_u8(o, 0);
                put_u32(o, *period_ms);
                put_u32(o, u32::from(*steps));
                put_f32(o, *min_opacity);
                put_f32(o, *max_opacity);
            }
        }
    }

    fn decode_bounded(r: &mut Reader<'_>) -> Result<Self, BoundedDecodeError> {
        match take_u8(r)? {
            0 => Ok(Self::Pulse {
                period_ms: take_u32(r)?,
                steps: take_u32(r)?.min(u32::from(u16::MAX)) as u16,
                min_opacity: take_f32_finite(r, "Pulse.min_opacity")?,
                max_opacity: take_f32_finite(r, "Pulse.max_opacity")?,
            }),
            tag => Err(BoundedDecodeError::InvalidTag {
                what: "MotionLoop",
                tag,
            }),
        }
    }
}

/// Declarative motion specification wrapping a node (`ViewNode::Motion`).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct MotionSpec {
    pub id: Option<String>,
    pub transitions: Vec<TransitionSpec>,
    pub anim_loop: Option<MotionLoop>,
    pub role: Option<String>,
    pub accessible_name: Option<String>,
}

impl MotionSpec {
    fn encode_raw(&self, o: &mut impl WireSink) {
        put_opt_str(o, &self.id);
        put_u32(o, self.transitions.len() as u32);
        for tr in &self.transitions {
            tr.encode_raw(o);
        }
        put_opt(o, &self.anim_loop, |out, lp| lp.encode_raw(out));
        put_opt_str(o, &self.role);
        put_opt_str(o, &self.accessible_name);
    }

    fn decode_bounded(
        r: &mut Reader<'_>,
        bounds: &ViewBounds,
        stats: &mut DecodeStats,
    ) -> Result<Self, BoundedDecodeError> {
        let id = take_opt(r, "MotionSpec.id", |rd| {
            take_sanitized_str(rd, "MotionSpec.id", false, bounds.max_text_chars, stats)
        })?;
        let tr_count = take_len_checked(r, "MotionSpec.transitions", MIN_TRANSITION_SPEC_BYTES)?;
        if tr_count > HOST_MAX_TRANSITIONS {
            return Err(BoundedDecodeError::StateRuleLimitExceeded {
                count: tr_count,
                max: HOST_MAX_TRANSITIONS,
            });
        }
        let mut transitions = Vec::with_capacity(tr_count);
        for _ in 0..tr_count {
            transitions.push(TransitionSpec::decode_bounded(r)?);
        }
        let anim_loop = take_opt(r, "MotionSpec.anim_loop", MotionLoop::decode_bounded)?;
        let role = take_opt(r, "MotionSpec.role", |rd| {
            take_sanitized_str(rd, "MotionSpec.role", false, 64, stats)
        })?;
        let accessible_name = take_opt(r, "MotionSpec.accessible_name", |rd| {
            take_sanitized_str(rd, "MotionSpec.accessible_name", false, bounds.max_text_chars, stats)
        })?;
        Ok(Self {
            id,
            transitions,
            anim_loop,
            role,
            accessible_name,
        })
    }
}

/// Compute the maximum nesting depth of a [`ViewNode`] tree iteratively (zero recursion, safe
/// against stack overflow on arbitrarily deep inputs). The root node is at depth `1` (one level).
pub fn view_node_depth(root: &ViewNode) -> usize {
    let mut stack: Vec<(&ViewNode, usize)> = vec![(root, 1)];
    let mut max_d = 0_usize;
    while let Some((node, d)) = stack.pop() {
        if d > max_d {
            max_d = d;
        }
        let next = d.saturating_add(1);
        match node {
            ViewNode::Box { child: Some(c), .. } | ViewNode::ScrollBox { child: Some(c), .. } => stack.push((c, next)),
            ViewNode::Row { children, .. } | ViewNode::Column { children, .. } | ViewNode::Stack { children, .. } => {
                for c in children {
                    stack.push((c, next));
                }
            }
            ViewNode::VirtualList { items, .. } => {
                for c in items {
                    stack.push((c, next));
                }
            }
            ViewNode::StateWrap { child, .. }
            | ViewNode::Drag { child, .. }
            | ViewNode::Selectable { child, .. }
            | ViewNode::Links { child, .. }
            | ViewNode::TextField { child, .. }
            | ViewNode::Motion { child, .. } => stack.push((child, next)),
            ViewNode::Overlay { anchor, content, .. } => {
                stack.push((anchor, next));
                if let Some(c) = content {
                    stack.push((c, next));
                }
            }
            ViewNode::Tooltip { content, child, .. } => {
                stack.push((child, next));
                if let TooltipContent::View(v) = content {
                    stack.push((v, next));
                }
            }
            ViewNode::Box { child: None, .. }
            | ViewNode::ScrollBox { child: None, .. }
            | ViewNode::Text { .. }
            | ViewNode::RichText { .. }
            | ViewNode::Icon { .. }
            | ViewNode::Circle { .. }
            | ViewNode::Divider { .. }
            | ViewNode::Spacer { .. }
            | ViewNode::TextInput { .. }
            | ViewNode::PluginSlot { .. }
            | ViewNode::Child { .. }
            | ViewNode::Image { .. } => {}
        }
    }
    max_d
}

/// A key by its name as in [`InputEventKind::KeyDown`], also `Control`, `Shift`, `Alt` and `Meta`, which nobody else is
/// told of. `modifiers` are those held after it: a press of `Control` has it in.
#[derive(Debug, Clone, PartialEq, Eq, funga_stroma::Message)]
#[message(name = "mycena/KeyPress@1", reply = ())]
pub struct KeyPress {
    pub key: String,
    pub modifiers: u8,
    pub repeat: bool,
    pub down: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_short_way_to_clean_text_gives_what_the_long_one_does() {
        let printable: String = (' '..='~').collect();
        let pieces = [
            "",
            "a",
            &printable,
            "\x1b[31mred",
            "\u{009b}1m",
            "\n",
            "\t",
            "\u{202e}x",
            "\u{7f}",
            "ä",
            "row/a:1",
        ];
        for a in pieces {
            for b in pieces {
                for max in [0, 1, 5, 94, 95, 96, 500] {
                    let raw = format!("{a}{b}");
                    let (mut short, mut long) = (DecodeStats::default(), DecodeStats::default());
                    let (one, other) = (
                        sanitize_text(&raw, false, max, &mut short),
                        strip_text(&raw, false, max, &mut long),
                    );
                    assert_eq!((one, short), (other, long), "{raw:?} to {max}");
                }
            }
        }
    }
}
