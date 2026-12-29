//! Which parts of a text are emoji: pictures in colour, however many characters each is written with (skin tones,
//! flags, families joined by U+200D). The grammar is that of Unicode's report 51; the tables are its data for
//! Unicode 16, as the crate `regex-syntax` 0.8.12 has them.

#![cfg_attr(not(feature = "fonts"), allow(dead_code))]

/// Shows a character as a picture, if it can be one.
pub const AS_PICTURE: char = '\u{fe0f}';
/// Shows it as a letter.
pub const AS_LETTER: char = '\u{fe0e}';
const JOINER: char = '\u{200d}';
const KEYCAP: char = '\u{20e3}';

fn is_in(table: &[(u32, u32)], ch: char) -> bool {
    let ch = u32::from(ch);
    let after = table.partition_point(|&(_, last)| last < ch);
    table.get(after).is_some_and(|&(first, _)| first <= ch)
}

fn is_tone(ch: char) -> bool {
    matches!(ch, '\u{1f3fb}'..='\u{1f3ff}')
}

fn is_flag_letter(ch: char) -> bool {
    matches!(ch, '\u{1f1e6}'..='\u{1f1ff}')
}

/// Says how to show what stands before it, and is itself not seen.
pub fn is_unseen(ch: char) -> bool {
    matches!(ch, JOINER | '\u{fe00}'..='\u{fe0f}')
}

/// How many bytes the emoji takes that `text` begins with; `None` if it begins with something else.
pub fn at(text: &str) -> Option<usize> {
    let first = text.chars().next()?;
    // Nearly every letter ends here.
    if first < '\u{a9}' && !matches!(first, '#' | '*' | '0'..='9') {
        return None;
    }
    let (mut end, mut is_picture) = one(text)?;
    while let Some(next) = text.get(end..).and_then(|rest| rest.strip_prefix(JOINER)) {
        let Some((len, _)) = one(next) else { break };
        end += JOINER.len_utf8() + len;
        is_picture = true;
    }
    is_picture.then_some(end)
}

/// Whether this is an emoji and nothing else.
pub fn is_emoji(text: &str) -> bool {
    at(text) == Some(text.len())
}

/// One that no joiner is part of: its bytes, and whether it is a picture without being joined to another.
fn one(text: &str) -> Option<(usize, bool)> {
    let mut chars = text.chars();
    let (first, second) = (chars.next()?, chars.next());
    let mut len = first.len_utf8();
    if matches!(first, '#' | '*' | '0'..='9') {
        let marked = second == Some(AS_PICTURE);
        let cap = if marked { chars.next() } else { second };
        let len = len + if marked { AS_PICTURE.len_utf8() } else { 0 } + KEYCAP.len_utf8();
        return (cap == Some(KEYCAP)).then_some((len, true));
    }
    if is_flag_letter(first) {
        let pair = second.filter(|c| is_flag_letter(*c)).map_or(0, char::len_utf8);
        return Some((len + pair, true));
    }
    if !is_in(EMOJI, first) || second == Some(AS_LETTER) {
        return None;
    }
    let marked = second.filter(|c| *c == AS_PICTURE || is_tone(*c));
    len += marked.map_or(0, char::len_utf8);
    // The flags of England, Scotland and Wales are written in letters that are not seen.
    let tags = text
        .get(len..)
        .unwrap_or_default()
        .chars()
        .take_while(|c| matches!(c, '\u{e0020}'..='\u{e007f}'));
    len += tags.map(char::len_utf8).sum::<usize>();
    Some((len, marked.is_some() || is_in(PICTURES, first)))
}

/// `Emoji_Presentation`: pictures without being asked for.
#[rustfmt::skip]
const PICTURES: &[(u32, u32)] = &[
    (0x231a, 0x231b), (0x23e9, 0x23ec), (0x23f0, 0x23f0), (0x23f3, 0x23f3), (0x25fd, 0x25fe),
    (0x2614, 0x2615), (0x2648, 0x2653), (0x267f, 0x267f), (0x2693, 0x2693), (0x26a1, 0x26a1),
    (0x26aa, 0x26ab), (0x26bd, 0x26be), (0x26c4, 0x26c5), (0x26ce, 0x26ce), (0x26d4, 0x26d4),
    (0x26ea, 0x26ea), (0x26f2, 0x26f3), (0x26f5, 0x26f5), (0x26fa, 0x26fa), (0x26fd, 0x26fd),
    (0x2705, 0x2705), (0x270a, 0x270b), (0x2728, 0x2728), (0x274c, 0x274c), (0x274e, 0x274e),
    (0x2753, 0x2755), (0x2757, 0x2757), (0x2795, 0x2797), (0x27b0, 0x27b0), (0x27bf, 0x27bf),
    (0x2b1b, 0x2b1c), (0x2b50, 0x2b50), (0x2b55, 0x2b55), (0x1f004, 0x1f004), (0x1f0cf, 0x1f0cf),
    (0x1f18e, 0x1f18e), (0x1f191, 0x1f19a), (0x1f1e6, 0x1f1ff), (0x1f201, 0x1f201), (0x1f21a, 0x1f21a),
    (0x1f22f, 0x1f22f), (0x1f232, 0x1f236), (0x1f238, 0x1f23a), (0x1f250, 0x1f251), (0x1f300, 0x1f320),
    (0x1f32d, 0x1f335), (0x1f337, 0x1f37c), (0x1f37e, 0x1f393), (0x1f3a0, 0x1f3ca), (0x1f3cf, 0x1f3d3),
    (0x1f3e0, 0x1f3f0), (0x1f3f4, 0x1f3f4), (0x1f3f8, 0x1f43e), (0x1f440, 0x1f440), (0x1f442, 0x1f4fc),
    (0x1f4ff, 0x1f53d), (0x1f54b, 0x1f54e), (0x1f550, 0x1f567), (0x1f57a, 0x1f57a), (0x1f595, 0x1f596),
    (0x1f5a4, 0x1f5a4), (0x1f5fb, 0x1f64f), (0x1f680, 0x1f6c5), (0x1f6cc, 0x1f6cc), (0x1f6d0, 0x1f6d2),
    (0x1f6d5, 0x1f6d7), (0x1f6dc, 0x1f6df), (0x1f6eb, 0x1f6ec), (0x1f6f4, 0x1f6fc), (0x1f7e0, 0x1f7eb),
    (0x1f7f0, 0x1f7f0), (0x1f90c, 0x1f93a), (0x1f93c, 0x1f945), (0x1f947, 0x1f9ff), (0x1fa70, 0x1fa7c),
    (0x1fa80, 0x1fa89), (0x1fa8f, 0x1fac6), (0x1face, 0x1fadc), (0x1fadf, 0x1fae9), (0x1faf0, 0x1faf8),
];

/// `Emoji` without the digits, `#` and `*`: can be pictures.
#[rustfmt::skip]
const EMOJI: &[(u32, u32)] = &[
    (0xa9, 0xa9), (0xae, 0xae), (0x203c, 0x203c), (0x2049, 0x2049), (0x2122, 0x2122),
    (0x2139, 0x2139), (0x2194, 0x2199), (0x21a9, 0x21aa), (0x231a, 0x231b), (0x2328, 0x2328),
    (0x23cf, 0x23cf), (0x23e9, 0x23f3), (0x23f8, 0x23fa), (0x24c2, 0x24c2), (0x25aa, 0x25ab),
    (0x25b6, 0x25b6), (0x25c0, 0x25c0), (0x25fb, 0x25fe), (0x2600, 0x2604), (0x260e, 0x260e),
    (0x2611, 0x2611), (0x2614, 0x2615), (0x2618, 0x2618), (0x261d, 0x261d), (0x2620, 0x2620),
    (0x2622, 0x2623), (0x2626, 0x2626), (0x262a, 0x262a), (0x262e, 0x262f), (0x2638, 0x263a),
    (0x2640, 0x2640), (0x2642, 0x2642), (0x2648, 0x2653), (0x265f, 0x2660), (0x2663, 0x2663),
    (0x2665, 0x2666), (0x2668, 0x2668), (0x267b, 0x267b), (0x267e, 0x267f), (0x2692, 0x2697),
    (0x2699, 0x2699), (0x269b, 0x269c), (0x26a0, 0x26a1), (0x26a7, 0x26a7), (0x26aa, 0x26ab),
    (0x26b0, 0x26b1), (0x26bd, 0x26be), (0x26c4, 0x26c5), (0x26c8, 0x26c8), (0x26ce, 0x26cf),
    (0x26d1, 0x26d1), (0x26d3, 0x26d4), (0x26e9, 0x26ea), (0x26f0, 0x26f5), (0x26f7, 0x26fa),
    (0x26fd, 0x26fd), (0x2702, 0x2702), (0x2705, 0x2705), (0x2708, 0x270d), (0x270f, 0x270f),
    (0x2712, 0x2712), (0x2714, 0x2714), (0x2716, 0x2716), (0x271d, 0x271d), (0x2721, 0x2721),
    (0x2728, 0x2728), (0x2733, 0x2734), (0x2744, 0x2744), (0x2747, 0x2747), (0x274c, 0x274c),
    (0x274e, 0x274e), (0x2753, 0x2755), (0x2757, 0x2757), (0x2763, 0x2764), (0x2795, 0x2797),
    (0x27a1, 0x27a1), (0x27b0, 0x27b0), (0x27bf, 0x27bf), (0x2934, 0x2935), (0x2b05, 0x2b07),
    (0x2b1b, 0x2b1c), (0x2b50, 0x2b50), (0x2b55, 0x2b55), (0x3030, 0x3030), (0x303d, 0x303d),
    (0x3297, 0x3297), (0x3299, 0x3299), (0x1f004, 0x1f004), (0x1f0cf, 0x1f0cf), (0x1f170, 0x1f171),
    (0x1f17e, 0x1f17f), (0x1f18e, 0x1f18e), (0x1f191, 0x1f19a), (0x1f1e6, 0x1f1ff), (0x1f201, 0x1f202),
    (0x1f21a, 0x1f21a), (0x1f22f, 0x1f22f), (0x1f232, 0x1f23a), (0x1f250, 0x1f251), (0x1f300, 0x1f321),
    (0x1f324, 0x1f393), (0x1f396, 0x1f397), (0x1f399, 0x1f39b), (0x1f39e, 0x1f3f0), (0x1f3f3, 0x1f3f5),
    (0x1f3f7, 0x1f4fd), (0x1f4ff, 0x1f53d), (0x1f549, 0x1f54e), (0x1f550, 0x1f567), (0x1f56f, 0x1f570),
    (0x1f573, 0x1f57a), (0x1f587, 0x1f587), (0x1f58a, 0x1f58d), (0x1f590, 0x1f590), (0x1f595, 0x1f596),
    (0x1f5a4, 0x1f5a5), (0x1f5a8, 0x1f5a8), (0x1f5b1, 0x1f5b2), (0x1f5bc, 0x1f5bc), (0x1f5c2, 0x1f5c4),
    (0x1f5d1, 0x1f5d3), (0x1f5dc, 0x1f5de), (0x1f5e1, 0x1f5e1), (0x1f5e3, 0x1f5e3), (0x1f5e8, 0x1f5e8),
    (0x1f5ef, 0x1f5ef), (0x1f5f3, 0x1f5f3), (0x1f5fa, 0x1f64f), (0x1f680, 0x1f6c5), (0x1f6cb, 0x1f6d2),
    (0x1f6d5, 0x1f6d7), (0x1f6dc, 0x1f6e5), (0x1f6e9, 0x1f6e9), (0x1f6eb, 0x1f6ec), (0x1f6f0, 0x1f6f0),
    (0x1f6f3, 0x1f6fc), (0x1f7e0, 0x1f7eb), (0x1f7f0, 0x1f7f0), (0x1f90c, 0x1f93a), (0x1f93c, 0x1f945),
    (0x1f947, 0x1f9ff), (0x1fa70, 0x1fa7c), (0x1fa80, 0x1fa89), (0x1fa8f, 0x1fac6), (0x1face, 0x1fadc),
    (0x1fadf, 0x1fae9), (0x1faf0, 0x1faf8),
];

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn an_emoji_is_as_long_as_what_belongs_to_one_picture() {
        let whole = [
            "😀",
            "👍🏽",
            "❤️",
            "1️⃣",
            "#⃣",
            "🇩🇪",
            "👨‍👩‍👧‍👦",
            "🏳️‍🌈",
            "👩🏽‍🚀",
            "❤️‍🔥",
            "🏴󠁧󠁢󠁥󠁮󠁧󠁿",
            "⌚",
            "🧑‍🤝‍🧑",
            "👁‍🗨",
        ];
        for e in whole {
            assert_eq!(at(e), Some(e.len()), "{e}");
            assert_eq!(at(&format!("{e}a")), Some(e.len()), "{e}");
            assert_eq!(at(&format!("{e}😀")), Some(e.len()), "{e}");
        }
        assert_eq!(at("🇩🇪🇫🇷"), Some("🇩🇪".len()));
        assert_eq!(at("😀\u{200d}"), Some("😀".len()));
    }

    #[test]
    fn letters_and_signs_that_are_not_asked_to_be_pictures_are_none() {
        for t in [
            "",
            "a",
            "1",
            "12",
            "#",
            "©",
            "❤",
            "✔",
            "☺",
            "⌚\u{fe0e}",
            "漢",
            "é",
            "→",
            "\u{200d}",
            "\u{fe0f}",
            "─",
        ] {
            assert_eq!(at(t), None, "{t}");
        }
        assert!(is_emoji("©\u{fe0f}") && !is_emoji("😀a"));
    }
}
