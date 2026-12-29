//! Emoji are pictures in colour, one for each however many characters it is written with, everywhere where text is.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

#[path = "support/emoji.rs"]
mod emoji;
#[path = "support/fonts.rs"]
#[allow(dead_code)]
mod fonts;

use funga_mycena::field::{FieldFont, PlacedField};
use funga_mycena::proto::WhiteSpace;
use funga_mycena::{
    Color, CpuRasterizer, FontBundle, FontBytes, FontFamily, FontList, FontMeasurer, FontWeight, MycenaConfig,
    MycenaHost, OtherFonts, RasterImage, TextMeasurer, TextStyle, text,
};
use std::sync::Arc;

const FAMILY: &str = "👨‍👩‍👧";
const ONE_EACH: [&str; 6] = ["😀", "👍🏽", "❤\u{fe0f}", "1\u{fe0f}\u{20e3}", "🇩🇪", FAMILY];

fn emoji_list() -> emoji::Emoji {
    let non_emoji_font = std::fs::read(fonts::dejavu_dir().join("DejaVuSans.ttf")).expect("DejaVuSans");
    emoji::Emoji { non_emoji_font }
}

fn bundle(with: impl FontList + 'static) -> FontBundle {
    let mut fonts = fonts::load_test_fonts();
    fonts.others = OtherFonts::new(with);
    fonts
}

fn measurer() -> FontMeasurer {
    FontMeasurer::from_bundle(&bundle(emoji_list())).unwrap()
}

fn width(m: &FontMeasurer, t: &str) -> f32 {
    m.measure_width_styled(t, 16.0, TextStyle::default())
}

fn near(a: f32, b: f32) -> bool {
    (a - b).abs() < 0.01
}

/// How many pixels between `x0` and `x1` are no grey.
fn coloured(image: &RasterImage, x0: u32, x1: u32) -> usize {
    let is = |p: &[u8]| p[..3].iter().max().unwrap() - p[..3].iter().min().unwrap() > 40;
    let row = |y: u32| {
        (x0..x1)
            .filter(move |x| is(&image.rgba[((y * image.width + x) * 4) as usize..][..4]))
            .count()
    };
    (0..image.height).map(row).sum()
}

fn draw(fonts: &FontBundle, view: funga_mycena::View, scale: f32, then: impl FnOnce(&mut MycenaHost)) -> RasterImage {
    let measurer = Arc::new(FontMeasurer::from_bundle(fonts).unwrap());
    let config = MycenaConfig::headless(200.0, 40.0)
        .with_measurer(measurer)
        .with_bg(Color::BLACK)
        .with_scale_factor(scale);
    let mut host = MycenaHost::new(config);
    host.set_root_view(view);
    then(&mut host);
    CpuRasterizer::new(fonts).unwrap().render(host.display_list()).unwrap()
}

#[test]
fn an_emoji_is_as_wide_as_one_picture() {
    let m = measurer();
    let one = width(&m, "😀");
    assert!(near(one, 16.0 * 2550.0 / 2048.0), "{one}");
    for e in ONE_EACH {
        assert!(near(width(&m, e), one), "{e}: {}", width(&m, e));
        assert!(
            near(width(&m, &format!("a{e}b")), width(&m, "a") + one + width(&m, "b")),
            "{e}"
        );
    }
    // Two whose joining the font does not know stand side by side, and the joiner is not seen.
    assert!(near(width(&m, "😀\u{200d}👍"), 2.0 * one));
    // Asked for as letters they are letters, and so are digits.
    assert!(near(width(&m, "❤\u{fe0e}"), width(&m, "❤")) && !near(width(&m, "❤"), one));
    let plain = FontMeasurer::from_bundle(&FontBundle {
        others: OtherFonts::default(),
        ..bundle(emoji_list())
    })
    .unwrap();
    assert_eq!(width(&m, "12 # * ©"), width(&plain, "12 # * ©"));
}

#[test]
fn no_line_ends_in_the_middle_of_an_emoji() {
    let m = measurer();
    let options = |width: f32, ellipsis: bool| funga_mycena::font::WrapOptions {
        max_width: width,
        max_lines: ellipsis.then_some(1),
        ellipsis,
    };
    let style = TextStyle::default();
    let wrap = |t: &str, w: f32, e: bool| {
        funga_mycena::font::wrap_text_styled(&m, t, 16.0, style, WhiteSpace::Normal, options(w, e))
    };
    assert_eq!(
        wrap(&FAMILY.repeat(3), 45.0, false),
        [FAMILY.repeat(2), FAMILY.to_owned()]
    );
    assert_eq!(
        wrap(&format!("{FAMILY}!"), 21.0, false),
        [FAMILY, "!"],
        "only what has no room at all is broken at a sign"
    );
    assert_eq!(
        wrap(&format!("no {FAMILY}! a"), 48.0, false),
        ["no".to_owned(), format!("{FAMILY}! a")]
    );
    let cut = wrap(&FAMILY.repeat(5), 60.0, true);
    assert_eq!(cut, [format!("{}…", FAMILY.repeat(2))]);

    let font = FieldFont {
        size: 16.0,
        weight: FontWeight::Regular,
        family: FontFamily::Sans,
    };
    let text = FAMILY.repeat(3);
    assert_eq!(
        PlacedField::break_lines(&m, &text, font, 45.0),
        [0..2 * FAMILY.len(), 2 * FAMILY.len()..3 * FAMILY.len()]
    );
}

#[test]
fn a_text_shows_them_in_colour_at_every_scale() {
    let (with, without) = (
        bundle(emoji_list()),
        FontBundle {
            others: OtherFonts::default(),
            ..bundle(emoji_list())
        },
    );
    let view = || text("a😀b").size(16.0).color(Color::WHITE);
    for scale in [1.0, 1.5, 2.0] {
        let image = draw(&with, view(), scale, |_| {});
        // 19.9 pixels wide, and round: more than half of its box.
        let (from, to) = (9.0 * scale, 32.0 * scale);
        let n = coloured(&image, from as u32, to as u32) as f32 / (scale * scale);
        assert!((150.0..420.0).contains(&n), "{scale}: {n}");
        assert_eq!(
            coloured(&image, 0, from as u32),
            0,
            "the letters keep the text's colour"
        );
        assert_eq!(coloured(&draw(&without, view(), scale, |_| {}), 0, image.width), 0);
    }
    // What is see-through as a text is so as a picture.
    let faint = draw(
        &with,
        text("😀").size(16.0).color(Color::rgba(255, 255, 255, 60)),
        1.0,
        |_| {},
    );
    let most = |i: &RasterImage| i.rgba.as_chunks::<4>().0.iter().map(|p| p[0]).max().unwrap();
    assert!(
        most(&faint) < 80 && most(&draw(&with, view(), 1.0, |_| {})) > 200,
        "{}",
        most(&faint)
    );
}

/// Its pictures begin as they should and are then something else.
struct Damaged;

impl FontList for Damaged {
    fn font(&self, _: usize) -> Option<(FontBytes, u32)> {
        None
    }

    fn emoji(&self, n: usize) -> Option<(FontBytes, u32)> {
        let mut bytes = include_bytes!("fixtures/emoji/emoji.ttf").to_vec();
        let starts: Vec<usize> = bytes
            .windows(4)
            .enumerate()
            .filter(|(_, w)| w == b"\x89PNG")
            .map(|(i, _)| i)
            .collect();
        for at in starts {
            bytes[at + 40..at + 200].fill(0xff);
        }
        (n == 0).then_some((FontBytes::from(bytes), 0))
    }
}

#[test]
fn a_damaged_picture_is_not_drawn_and_does_no_harm() {
    let image = draw(
        &bundle(Damaged),
        text("a😀b").size(16.0).color(Color::WHITE),
        1.0,
        |_| {},
    );
    assert_eq!(coloured(&image, 0, image.width), 0);
    assert!(
        image.rgba.as_chunks::<4>().0.iter().any(|p| p[0] > 200),
        "the letters beside it are there"
    );
}
