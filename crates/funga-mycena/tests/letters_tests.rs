//! Letters that come from other fonts, and where letters stand.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

#[path = "support/fonts.rs"]
#[allow(dead_code)]
mod fonts;

use funga_mycena::{
    Color, CpuRasterizer, FontBundle, FontBytes, FontFamily, FontList, FontMeasurer, FontWeight, LetterPlacing,
    MycenaConfig, MycenaHost, OtherFonts, TextMeasurer, TextStyle, text,
};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A broken font, one that lacks the letter, the one that has it, and one that must not be asked for.
#[derive(Clone, Default)]
struct List(Arc<AtomicUsize>);

impl FontList for List {
    fn font(&self, n: usize) -> Option<(FontBytes, u32)> {
        self.0.fetch_add(1, Ordering::SeqCst);
        let dir = fonts::dejavu_dir();
        let read = |p: &Path| FontBytes::from(std::fs::read(p).expect("font"));
        match n {
            0 => Some((FontBytes::from(b"no font".to_vec()), 0)),
            1 => Some((read(&dir.join("DejaVuSansMono-Bold.ttf")), 0)),
            2 => Some((read(&dir.join("DejaVuSans.ttf")), 0)),
            _ => panic!("the letter had been found"),
        }
    }
}

#[test]
fn a_letter_the_font_lacks_comes_from_the_first_that_has_it() {
    // DejaVuSansMono lacks Hebrew letters (א, ב) which DejaVuSans has.
    // Build `plain` from only mono faces so the bundle itself lacks Hebrew until `List` provides DejaVuSans.
    let dir = fonts::dejavu_dir();
    let mono_reg = dir.join("DejaVuSansMono.ttf");
    let mono_bold = dir.join("DejaVuSansMono-Bold.ttf");
    let plain = FontBundle::from_paths(&mono_reg, &mono_bold, &mono_reg, &mono_bold).expect("mono bundle");
    let sans_bundle = fonts::load_test_fonts();
    let list = List::default();
    let mut with = plain.clone();
    with.others = OtherFonts::new(list.clone());
    let (plain_m, m, sans_m) = (
        FontMeasurer::from_bundle(&plain).unwrap(),
        FontMeasurer::from_bundle(&with).unwrap(),
        FontMeasurer::from_bundle(&sans_bundle).unwrap(),
    );
    let mono = TextStyle::basic(FontWeight::Regular, FontFamily::Mono);
    let sans = TextStyle::basic(FontWeight::Regular, FontFamily::Sans);
    let width = |meas: &FontMeasurer, t: &str, st: TextStyle<'_>| meas.measure_width_styled(t, 16.0, st);
    assert_eq!(width(&m, "AV Tomorrow", mono), width(&plain_m, "AV Tomorrow", mono));
    assert_eq!(
        list.0.load(Ordering::SeqCst),
        0,
        "nothing is opened while nothing is missing"
    );

    let alef_w = width(&sans_m, "א", sans);
    assert!((width(&m, "aאb", mono) - (width(&m, "a", mono) + alef_w + width(&m, "b", mono))).abs() < 0.01);
    assert_eq!(list.0.load(Ordering::SeqCst), 3, "each is opened once");
    assert!(m.has_glyph_styled('א', mono) && !plain_m.has_glyph_styled('א', mono));

    let config = MycenaConfig::headless(60.0, 30.0)
        .with_measurer(Arc::new(m))
        .with_bg(Color::BLACK);
    let mut host = MycenaHost::new(config);
    host.set_root_view(text("אב").family(FontFamily::Mono).size(16.0).color(Color::WHITE));
    let pictures = [&with, &plain].map(|b| CpuRasterizer::new(b).unwrap().render(host.display_list()).unwrap());
    assert_ne!(
        pictures[0].rgba, pictures[1].rgba,
        "it is not the box for a missing letter"
    );
    let ink = |img: &funga_mycena::RasterImage| img.rgba.as_chunks::<4>().0.iter().filter(|p| p[0] > 100).count();
    assert!(
        ink(&pictures[0]) > 40,
        "fallback glyphs rendered: {}",
        ink(&pictures[0])
    );
}

#[test]
fn letters_stand_on_quarter_pixels_or_whole_ones() {
    let mut fonts = fonts::load_test_fonts();
    let style = TextStyle::default();
    let pens = |fonts: &FontBundle| {
        let m = FontMeasurer::from_bundle(fonts).unwrap();
        let mut pens = Vec::new();
        let end = m.walk("AVATAR, sample", 13.0, style, |_, _, _, _, pen| pens.push(pen));
        assert_eq!(
            end,
            m.measure_width_styled("AVATAR, sample", 13.0, style),
            "measured as painted"
        );
        pens
    };
    assert!(pens(&fonts).iter().any(|p| p.fract() != 0.0));
    fonts.placing = LetterPlacing::Whole;
    assert!(pens(&fonts).iter().all(|p| p.fract() == 0.0));
}

#[test]
fn rich_text_wrapped_link_preserves_graphemes_and_underlines() {
    use funga_mycena::{DrawCmd, code_span, rich_text, span};
    let word = "e\u{301}abcd".repeat(13);
    let mut h = MycenaHost::new(MycenaConfig::headless(110.0, 500.0));
    let dl = h.set_root_view(
        rich_text([code_span("id"), span(&word)])
            .id("r")
            .link_span(1, "https://example.org", Default::default())
            .link_always_underline(true),
    );
    let pieces: Vec<_> = dl
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { text, .. } if text != "id" => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert!(pieces.len() > 2);
    assert_eq!(pieces.concat(), word);
    assert!(pieces.iter().all(|s| !s.starts_with('\u{301}')));
    assert_eq!(
        dl.cmds
            .iter()
            .filter(|c| matches!(c, DrawCmd::Text { underline: true, .. }))
            .count(),
        pieces.len()
    );
}

#[test]
fn selecting_and_copying_across_wrapped_rich_text_breaks() {
    use funga_mycena::{DrawCmd, InputEvent, InputEventKind, MOD_CTRL, rich_text, span};
    let word = "abcdefghij".repeat(8);
    let mut h = MycenaHost::new(MycenaConfig::headless(110.0, 500.0));
    let dl = h.set_root_view(rich_text([span(&word)]).id("r").selectable(true));
    let lines: Vec<_> = dl
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { x, baseline_y, .. } => Some((*x + 0.1, *baseline_y - 2.0)),
            _ => None,
        })
        .collect();
    assert!(lines.len() > 2);
    let ev = |kind| InputEvent { kind, seq: 0, ts_ns: 0 };
    let (x, y) = lines[0];
    h.handle_input(ev(InputEventKind::PointerDown {
        x,
        y,
        button: 0,
        modifiers: 0,
    }));
    let y = lines.last().unwrap().1;
    h.handle_input(ev(InputEventKind::PointerMove { x: 109.0, y }));
    h.handle_input(ev(InputEventKind::PointerUp {
        x: 109.0,
        y,
        button: 0,
        modifiers: 0,
    }));
    h.handle_input(ev(InputEventKind::KeyDown {
        key: "c".into(),
        modifiers: MOD_CTRL,
        repeat: false,
    }));
    assert_eq!(h.clipboard(), word);
}

#[test]
fn rich_text_code_pill_and_wrap_keep_contiguous_byte_ranges() {
    use funga_mycena::{FixedFallbackMeasurer, FocusState, LayoutInput, code_span, layout, rich_text, span};
    let body = "x👩‍💻yz".repeat(9);
    let pill = "v1";
    let source = format!("{pill}{body}");
    let v = rich_text([code_span(pill), span(&body)]);
    let out = layout(&LayoutInput::from_focus(
        &v.root,
        (90.0, 500.0),
        Color::BLACK,
        &FocusState::default(),
        &Default::default(),
        &Default::default(),
        &FixedFallbackMeasurer,
    ));
    assert!(out.text_runs.len() > 3);
    let mut pos = 0;
    for run in out.text_runs {
        assert_eq!(run.byte_start, pos);
        assert_eq!(run.text, source[run.byte_start..run.byte_end]);
        assert_eq!(run.span_index, u32::from(pos != 0));
        pos = run.byte_end;
    }
    assert_eq!(pos, source.len());
}
