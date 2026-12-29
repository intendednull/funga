//! Repainting only what changed: always the same pixels as painting all, and small boxes for small changes.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

#[path = "support/fonts.rs"]
#[allow(dead_code)]
mod fonts;

use funga_mycena::proto::{DisplayList, DrawCmd, EdgeFade, FontFamily, FontWeight};
use funga_mycena::{Color, CpuRasterizer, MycenaConfig, MycenaHost, column};

fn bundle() -> funga_mycena::FontBundle {
    fonts::load_test_fonts()
}

struct Dice(u64);
impl Dice {
    fn roll(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
    fn at(&mut self, n: u64) -> f32 {
        self.roll(n) as f32 + self.roll(4) as f32 / 4.0
    }
}

fn mark(d: &mut Dice) -> DrawCmd {
    let color = Color::rgba(d.roll(256) as u8, d.roll(256) as u8, 200, 120 + d.roll(136) as u8);
    let (x, y) = (d.at(280), d.at(180));
    match d.roll(3) {
        0 => DrawCmd::Circle {
            cx: x,
            cy: y,
            r: 2.0 + d.at(9),
            fill: color,
            border_width: 0.0,
            border_color: color,
        },
        // tiny-skia asserts, in debug builds, at a box less than two pixels wide between pixels.
        1 => DrawCmd::Rect {
            x,
            y,
            w: 4.0 + d.at(60),
            h: 4.0 + d.at(30),
            fill: color,
        },
        _ => DrawCmd::Text {
            x,
            y,
            baseline_y: y + 12.0,
            size: 13.0,
            weight: FontWeight::Regular,
            family: FontFamily::Sans,
            color,
            text: format!("Ag{}", d.roll(1_000)),
            italic: false,
            synthesize_italic: false,
            font_stack: Vec::new(),
            letter_spacing: 0.0,
            tabular_nums: false,
            underline: d.roll(3) == 0,
            strikethrough: false,
            gradient: None,
        },
    }
}

/// Marks in clips and layers, up to three deep.
fn scene(d: &mut Dice, depth: u32) -> Vec<DrawCmd> {
    let mut out = Vec::new();
    for _ in 0..3 + d.roll(6) {
        if depth < 3 && d.roll(4) == 0 {
            let (push, pop) = match d.roll(3) {
                0 => (
                    DrawCmd::PushClip {
                        x: d.at(150),
                        y: d.at(90),
                        w: 30.0 + d.at(150),
                        h: 20.0 + d.at(100),
                    },
                    DrawCmd::PopClip,
                ),
                1 => (DrawCmd::PushOpacity { alpha: 0.5 }, DrawCmd::PopOpacity),
                _ => (
                    DrawCmd::PushEdgeFade {
                        x: 20.0,
                        y: 20.0,
                        w: 200.0,
                        h: 120.0,
                        fade: EdgeFade {
                            top: 9.0,
                            right: 9.0,
                            bottom: 9.0,
                            left: 9.0,
                            solid_fraction: 0.0,
                        },
                    },
                    DrawCmd::PopEdgeFade,
                ),
            };
            out.push(push);
            out.extend(scene(d, depth + 1));
            out.push(pop);
        } else {
            out.push(mark(d));
        }
    }
    out
}

fn is_mark(c: &DrawCmd) -> bool {
    matches!(c, DrawCmd::Circle { .. } | DrawCmd::Rect { .. } | DrawCmd::Text { .. })
}

fn blank() -> DisplayList {
    let mut host = MycenaHost::new(MycenaConfig::headless(300.0, 200.0));
    let mut dl = host.set_root_view(column(vec![])).clone();
    dl.cmds.clear();
    dl
}

/// `REPAINT_ROUNDS` for more; 60 take two minutes in a debug build.
#[test]
fn any_change_repaints_to_what_a_whole_painting_gives() {
    let mut raster = CpuRasterizer::new(&bundle()).unwrap();
    let mut d = Dice(0x5EED_1234_ABCD);
    let rounds: usize = std::env::var("REPAINT_ROUNDS")
        .ok()
        .and_then(|r| r.parse().ok())
        .unwrap_or(6);
    let mut small = 0;
    for round in 0..rounds {
        let mut now = blank();
        now.scale_factor = [1.0, 1.25, 2.0][round % 3];
        now.cmds = scene(&mut d, 0);
        let mut picture = raster.render(&now).unwrap();
        for step in 0..8 {
            let mut next = now.clone();
            for _ in 0..1 + d.roll(3) {
                let marks: Vec<usize> = (0..next.cmds.len()).filter(|i| is_mark(&next.cmds[*i])).collect();
                let Some(&i) = marks.get(d.roll(marks.len().max(1) as u64) as usize) else {
                    break;
                };
                match d.roll(4) {
                    0 => next.cmds.insert(i, mark(&mut d)),
                    1 => {
                        next.cmds.remove(i);
                    }
                    2 => next.cmds.swap(i, marks[0]),
                    _ => next.cmds[i] = mark(&mut d),
                }
            }
            if step == 7 {
                next.cmds = scene(&mut d, 0);
            }
            let boxes = raster.render_changes(&now, &next, &mut picture).unwrap();
            small += usize::from(boxes.iter().map(|b| b.w * b.h).sum::<f32>() < 300.0 * 200.0 / 2.0);
            let whole = raster.render(&next).unwrap();
            let wrong = picture
                .rgba
                .chunks(4)
                .zip(whole.rgba.chunks(4))
                .filter(|(a, b)| a != b)
                .count();
            assert_eq!(wrong, 0, "round {round}, step {step}: pixels differ; boxes {boxes:?}");
            now = next;
        }
    }
    assert!(
        small > rounds * 5,
        "most of the {} changes are small: {small}",
        rounds * 8
    );
}

#[test]
fn two_spinners_far_apart_are_two_small_boxes() {
    let mut raster = CpuRasterizer::new(&bundle()).unwrap();
    let mut dl = blank();
    let dot = |x: f32, y: f32, on: bool| DrawCmd::Circle {
        cx: x,
        cy: y,
        r: 3.0,
        fill: if on { Color::WHITE } else { Color::BLACK },
        border_width: 0.0,
        border_color: Color::BLACK,
    };
    let clip = |x: f32| DrawCmd::PushClip {
        x,
        y: 0.0,
        w: 150.0,
        h: 200.0,
    };
    let frame = |on: bool| {
        let mut all = vec![clip(0.0), dot(10.0, 10.0, on), DrawCmd::PopClip, clip(150.0)];
        // One dot of the second is missing now and then: the lists are not of one length.
        all.extend(
            [dot(280.0, 180.0, on)]
                .into_iter()
                .chain((!on).then(|| dot(280.0, 188.0, on))),
        );
        all.push(DrawCmd::PopClip);
        all
    };
    dl.cmds = frame(true);
    let mut picture = raster.render(&dl).unwrap();
    let mut next = dl.clone();
    next.cmds = frame(false);
    let boxes = raster.render_changes(&dl, &next, &mut picture).unwrap();
    assert_eq!(boxes.len(), 2, "{boxes:?}");
    assert!(boxes.iter().all(|b| b.w * b.h < 300.0), "{boxes:?}");
    assert_eq!(picture, raster.render(&next).unwrap());
}

#[test]
fn partial_repaint_handles_tiny_scale_factor_change() {
    let mut raster = CpuRasterizer::new(&bundle()).unwrap();
    let mut before = blank();
    before.width = 300.0;
    before.height = 100.0;
    before.cmds = vec![DrawCmd::Circle {
        cx: 250.0,
        cy: 50.0,
        r: 30.0,
        fill: Color::WHITE,
        border_width: 0.0,
        border_color: Color::WHITE,
    }];
    before.bg = Color::BLACK;
    let mut after = before.clone();
    after.scale_factor = 1.0009;
    let mut image = raster.render(&before).unwrap();
    raster.render_changes(&before, &after, &mut image).unwrap();
    let full = raster.render(&after).unwrap();
    assert_eq!(image.rgba.iter().zip(full.rgba).filter(|(a, b)| **a != *b).count(), 0);
}

#[test]
fn cpu_rasterizer_caps_scale_factor_at_eight() {
    let mut dl = blank();
    dl.width = 10.0;
    dl.height = 10.0;
    dl.scale_factor = 10.0;
    let image = CpuRasterizer::new(&bundle()).unwrap().render(&dl).unwrap();
    assert_eq!(image.width, 80);
}
