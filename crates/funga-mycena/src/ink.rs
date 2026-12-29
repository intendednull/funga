//! Letters as Chrome draws them on Linux: outlines fitted to whole pixels in height (FreeType's light
//! hinting, which skrifa has: a PostScript font's own, for others the auto-hinter), filled as Skia fills them, and weighed by the colour they are drawn in.

use crate::color::Color;
use crate::face::Face;
use crate::pictures::{LIMITS, MAX_FILE, Pixels};
use crate::raster::{MAX_GLYPH_CACHE_ENTRIES, MAX_IMAGE_CACHE_BYTES};
use funga_mycena_pictures::Decoding;
use skrifa::bitmap::{BitmapData, BitmapGlyph, Origin};
use skrifa::instance::Size;
use skrifa::outline::{
    DrawSettings, Engine, HintingInstance, HintingOptions, OutlineGlyphFormat, OutlinePen, SmoothMode, Target,
};
use skrifa::{GlyphId, MetadataProvider};
use std::collections::{HashMap, VecDeque};
use std::sync::OnceLock;

/// Sizes of faces whose hinter is kept.
const MAX_HINTERS: usize = 64;
/// Browsers slant a face that has no italic by this much for each pixel of height.
pub(crate) const SLANT: f32 = 0.25;

/// What covers the pixels around a pen that stands on a baseline: `left` from the pen, `top` from the
/// baseline (negative above it).
#[derive(Debug, Default, Clone)]
pub(crate) struct Ink {
    pub left: i32,
    pub top: i32,
    pub w: usize,
    pub cover: Vec<u8>,
    /// Of a letter that is a picture: its colours, already multiplied by the cover. Else empty: it takes the text's.
    pub paint: Vec<[u8; 3]>,
}

/// Letters as they were drawn, the oldest out first. Pictures among them make the second limit: at the largest size one
/// takes a megabyte.
#[derive(Default)]
pub(crate) struct Inks {
    kept: HashMap<Cut, Ink>,
    order: VecDeque<Cut>,
    bytes: usize,
}

impl Inks {
    pub fn len(&self) -> usize {
        self.kept.len()
    }

    pub fn get(&mut self, cut: Cut, draw: impl FnOnce() -> Ink) -> Option<&Ink> {
        if !self.kept.contains_key(&cut) {
            let ink = draw();
            self.bytes += ink.bytes();
            while self.kept.len() >= MAX_GLYPH_CACHE_ENTRIES || self.bytes > MAX_IMAGE_CACHE_BYTES {
                let Some(old) = self.order.pop_front() else { break };
                self.bytes -= self.kept.remove(&old).map_or(0, |i| i.bytes());
            }
            self.kept.insert(cut, ink);
            self.order.push_back(cut);
        }
        self.kept.get(&cut)
    }
}

impl Ink {
    pub fn bytes(&self) -> usize {
        self.cover.len() + self.paint.len() * 3
    }
}

/// How a letter is to be drawn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Cut {
    pub face: usize,
    pub glyph: u32,
    /// Device pixels, as bits.
    pub size: u32,
    /// Quarter pixels right of the whole one.
    pub quarters: u8,
    pub slant: bool,
    pub hint: bool,
}

/// Draws letters and keeps the hinters of the sizes in use.
#[derive(Default)]
pub(crate) struct Inker {
    hinters: HashMap<(usize, u32), Option<HintingInstance>>,
}

impl Inker {
    pub fn draw(&mut self, face: &Face, cut: Cut) -> Ink {
        let size = Size::new(f32::from_bits(cut.size));
        let Some(font) = face.font() else { return Ink::default() };
        if face.has_pictures()
            && let Some(glyph) = font.bitmap_strikes().glyph_for_size(size, GlyphId::new(cut.glyph))
            && let Some(ink) = picture(&glyph, face, cut)
        {
            return ink;
        }
        let outlines = font.outline_glyphs();
        let Some(glyph) = outlines.get(GlyphId::new(cut.glyph)) else {
            return Ink::default();
        };
        // A slanted letter has no more level lines to fit, so Skia does not hint it.
        let hinter = if cut.hint && !cut.slant {
            if self.hinters.len() >= MAX_HINTERS && !self.hinters.contains_key(&(cut.face, cut.size)) {
                self.hinters.clear();
            }
            self.hinters
                .entry((cut.face, cut.size))
                .or_insert_with(|| {
                    let target = Target::Smooth {
                        mode: SmoothMode::Light,
                        symmetric_rendering: true,
                        preserve_linear_metrics: true,
                    };
                    // As FreeType's light mode has it: a PostScript font brings what is needed itself.
                    let own = matches!(
                        outlines.format(),
                        Some(OutlineGlyphFormat::Cff | OutlineGlyphFormat::Cff2)
                    );
                    let engine = if own { Engine::Interpreter } else { Engine::Auto(None) };
                    let options = HintingOptions { engine, target };
                    HintingInstance::new(&outlines, size, face.location(), options).ok()
                })
                .as_ref()
        } else {
            None
        };
        let settings = match hinter {
            Some(h) => DrawSettings::hinted(h, false),
            None => DrawSettings::unhinted(size, face.location()),
        };
        let mut edges = Edges {
            right: f32::from(cut.quarters) / 4.0,
            slant: if cut.slant { SLANT } else { 0.0 },
            ..Edges::default()
        };
        // An outline that ends in an error is drawn as far as it came.
        let _ = glyph.draw(settings, &mut edges);
        edges.close();
        edges.fill()
    }
}

// ========================================================================= Pictures

/// The longest that a font's picture may take to decode.
const DECODING_NS: u64 = 500_000_000;

/// A font's picture at the size of the text, as Skia shows it: halved until it is at most about twice too large, then
/// drawn smoothly. What a font from anywhere may hold goes by the limits of all pictures (`pictures`).
fn picture(glyph: &BitmapGlyph<'_>, face: &Face, cut: Cut) -> Option<Ink> {
    let pixels = match &glyph.data {
        BitmapData::Png(file) if file.len() <= MAX_FILE => Decoding::begin(
            file.to_vec(),
            LIMITS,
            funga_stroma::now_ns().saturating_add(DECODING_NS),
        )
        .ok()?
        .step(usize::MAX)
        .ok()??,
        _ => return None,
    };
    let size = f32::from_bits(cut.size);
    let scale = size / glyph.ppem_y.max(1.0);
    let (w, h) = (pixels.width as f32 * scale, pixels.height as f32 * scale);
    // Whatever the font says of itself, a letter does not grow far beyond its line.
    if w.max(h) > size * 8.0 + 1.0 {
        return None;
    }
    let left = face.units_to(glyph.bearing_x, size) + glyph.inner_bearing_x * scale;
    let up = face.units_to(glyph.bearing_y, size) + glyph.inner_bearing_y * scale;
    let top = if glyph.placement_origin == Origin::TopLeft {
        -up
    } else {
        -up - h
    };
    if !(left.abs() < size * 8.0 && top.abs() < size * 8.0) {
        return None;
    }
    let slant = if cut.slant { SLANT } else { 0.0 };
    let left = left + f32::from(cut.quarters) / 4.0;
    // `y` grows downwards: what is above the baseline leans to the right.
    let (lean_top, lean_bottom) = (-top * slant, -(top + h) * slant);
    let (x0, x1) = (
        (left + lean_top.min(lean_bottom)).floor(),
        (left + w + lean_top.max(lean_bottom)).ceil(),
    );
    let (y0, y1) = (top.floor(), (top + h).ceil());

    let halved = (1.0 / scale).log2().round().max(0.0) as u32;
    let small = Small::of(&pixels, 1 << halved.min(12))?;
    let step = scale * (1 << halved.min(12)) as f32;
    let (out_w, out_h) = ((x1 - x0) as usize, (y1 - y0) as usize);
    let mut ink = Ink {
        left: x0 as i32,
        top: y0 as i32,
        w: out_w,
        cover: Vec::with_capacity(out_w * out_h),
        paint: Vec::with_capacity(out_w * out_h),
    };
    for row in 0..out_h {
        let y = y0 + row as f32 + 0.5;
        for col in 0..out_w {
            let x = x0 + col as f32 + 0.5 + y * slant;
            let [r, g, b, a] = small
                .at((x - left) / step - 0.5, (y - top) / step - 0.5)
                .map(|v| (v + 0.5) as u8);
            ink.cover.push(a);
            ink.paint.push([r.min(a), g.min(a), b.min(a)]);
        }
    }
    Some(ink)
}

/// A picture made smaller by a whole number, multiplied by its cover.
struct Small {
    w: usize,
    pixels: Vec<[f32; 4]>,
}

impl Small {
    fn of(from: &Pixels, by: usize) -> Option<Self> {
        let (w, h) = (from.width as usize, from.height as usize);
        let (to_w, to_h) = (w.div_ceil(by), h.div_ceil(by));
        let mut pixels = vec![[0.0_f32; 4]; to_w.checked_mul(to_h)?];
        for (y, line) in from.rgba.chunks_exact(w.checked_mul(4)?).enumerate() {
            for (x, [r, g, b, a]) in line.as_chunks::<4>().0.iter().enumerate() {
                if let Some(to) = pixels.get_mut(y / by * to_w + x / by) {
                    let a = f32::from(*a);
                    for (to, v) in to.iter_mut().zip([
                        f32::from(*r) * a / 255.0,
                        f32::from(*g) * a / 255.0,
                        f32::from(*b) * a / 255.0,
                        a,
                    ]) {
                        *to += v;
                    }
                }
            }
        }
        let share = 1.0 / (by * by) as f32;
        pixels.iter_mut().flatten().for_each(|v| *v *= share);
        Some(Self { w: to_w, pixels })
    }

    fn pixel(&self, x: f32, y: f32) -> [f32; 4] {
        if x < 0.0 || y < 0.0 || x as usize >= self.w {
            return [0.0; 4];
        }
        self.pixels
            .get(y as usize * self.w + x as usize)
            .copied()
            .unwrap_or([0.0; 4])
    }

    /// Between the middles of four pixels.
    fn at(&self, x: f32, y: f32) -> [f32; 4] {
        let (x0, y0) = (x.floor(), y.floor());
        let (fx, fy) = (x - x0, y - y0);
        let corners = [
            (self.pixel(x0, y0), (1.0 - fx) * (1.0 - fy)),
            (self.pixel(x0 + 1.0, y0), fx * (1.0 - fy)),
            (self.pixel(x0, y0 + 1.0), (1.0 - fx) * fy),
            (self.pixel(x0 + 1.0, y0 + 1.0), fx * fy),
        ];
        let mut out = [0.0; 4];
        for (pixel, share) in corners {
            for (o, v) in out.iter_mut().zip(pixel) {
                *o += v * share;
            }
        }
        out
    }
}

// ========================================================================= Outlines to edges

/// Straight edges (x, y, x, y; y grows downwards), made of an outline the way Skia's analytic scan converter
/// (`SkAnalyticEdge`) makes them: few chords to a curve, and their ends on quarter pixels in height.
#[derive(Default)]
struct Edges {
    lines: Vec<[f32; 4]>,
    start: [f32; 2],
    at: [f32; 2],
    right: f32,
    slant: f32,
}

fn snap(y: f32) -> f32 {
    (y * 4.0 + 0.5).floor() / 4.0
}

/// Skia's `diff_to_shift`: how often a curve is halved that strays this far (in 256ths) from its chord.
fn halvings(dx: i32, dy: i32) -> u32 {
    let (a, b) = (dx.abs(), dy.abs());
    let far = a.max(b).saturating_add(a.min(b) / 2);
    let far = far.saturating_add(16) >> 5;
    (32 - far.leading_zeros()) / 2
}

fn fine(v: f32) -> i32 {
    (v * 256.0) as i32
}

fn mix(a: [f32; 2], b: [f32; 2], t: f32) -> [f32; 2] {
    let ([ax, ay], [bx, by]) = (a, b);
    [ax + (bx - ax) * t, ay + (by - ay) * t]
}

impl Edges {
    fn place(&self, x: f32, y: f32) -> [f32; 2] {
        [x + self.right + y * self.slant, -y]
    }

    fn edge(&mut self, [ax, ay]: [f32; 2], [bx, by]: [f32; 2]) {
        if ay != by {
            self.lines.push([ax, ay, bx, by]);
        }
    }

    fn straight(&mut self, to: [f32; 2]) {
        let ([ax, ay], [bx, by]) = (self.at, to);
        self.edge([ax, snap(ay)], [bx, snap(by)]);
        self.at = to;
    }

    /// `n` chords of a curve that only rises or only falls. Skia walks it from the top.
    fn chords(&mut self, a: [f32; 2], b: [f32; 2], n: u32, whole: bool, at: impl Fn(f32) -> [f32; 2]) {
        let down = a[1] <= b[1];
        let (first, last) = if down { (a, b) } else { (b, a) };
        let end = snap(last[1]);
        let mut from = [first[0], snap(first[1])];
        let mut before = first[1];
        for i in 1..=n {
            let t = i as f32 / n as f32;
            let [x, y] = if i == n {
                last
            } else {
                at(if down { t } else { 1.0 - t })
            };
            let to = if i == n {
                [x, end]
            } else if whole && y - before >= 2.0 {
                // A long chord ends on a whole pixel, moved along its own slope.
                let on = (y + 0.5).floor().min(end);
                let slope = if y == from[1] {
                    0.0
                } else {
                    (x - from[0]) / (y - from[1])
                };
                [x - slope * (y - on), on]
            } else {
                [x, snap(y).min(end)]
            };
            before = y;
            if down {
                self.edge(from, to)
            } else {
                self.edge(to, from)
            }
            from = to;
        }
    }

    fn quad(&mut self, a: [f32; 2], b: [f32; 2], c: [f32; 2]) {
        let bend = |a: f32, b: f32, c: f32| (fine(b) * 2 - fine(a) - fine(c)) >> 2;
        let n = 1 << halvings(bend(a[0], b[0], c[0]), bend(a[1], b[1], c[1])).clamp(1, 6);
        self.chords(a, c, n, true, |t| mix(mix(a, b, t), mix(b, c, t), t));
    }

    fn cubic(&mut self, a: [f32; 2], b: [f32; 2], c: [f32; 2], d: [f32; 2]) {
        // Skia's `cubic_delta_from_line`: the distance from the chord at one and at two thirds.
        let bend = |a: f32, b: f32, c: f32, d: f32| {
            let (a, b, c, d) = (fine(a), fine(b), fine(c), fine(d));
            let one = ((a * 8 - b * 15 + 6 * c + d) * 19) >> 9;
            let two = ((a + 6 * b - c * 15 + d * 8) * 19) >> 9;
            one.abs().max(two.abs())
        };
        let n = 1 << (halvings(bend(a[0], b[0], c[0], d[0]), bend(a[1], b[1], c[1], d[1])) + 1).min(6);
        self.chords(a, d, n, false, |t| {
            let (ab, bc, cd) = (mix(a, b, t), mix(b, c, t), mix(c, d, t));
            mix(mix(ab, bc, t), mix(bc, cd, t), t)
        });
    }

    /// The share of each pixel that lies inside. Parts that overlap count once.
    fn fill(&self) -> Ink {
        // An outline of a broken font may lie anywhere; a letter does not.
        const FAR: f32 = 4096.0;
        let near = |l: &&[f32; 4]| l.iter().all(|v| v.abs() < FAR);
        let lines = || self.lines.iter().filter(near);
        let (mut x0, mut y0, mut x1, mut y1) = (f32::MAX, f32::MAX, f32::MIN, f32::MIN);
        for &[ax, ay, bx, by] in lines() {
            (x0, x1) = (x0.min(ax).min(bx), x1.max(ax).max(bx));
            (y0, y1) = (y0.min(ay).min(by), y1.max(ay).max(by));
        }
        if x0 > x1 {
            return Ink::default();
        }
        let (left, top) = (x0.floor(), y0.floor());
        let (w, h) = (
            (x1.ceil() - left).max(1.0) as usize,
            (y1.ceil() - top).max(1.0) as usize,
        );
        // How much the cover changes from the pixel before; one more column takes what lies right of all.
        let mut change = vec![0.0_f32; (w + 2) * h];
        let mut add = |row: usize, x: usize, v: f32| {
            if let Some(c) = change.get_mut(row * (w + 2) + x) {
                *c += v;
            }
        };
        for &[ax, ay, bx, by] in lines() {
            let (way, ax, ay, bx, by) = if ay < by {
                (1.0, ax, ay, bx, by)
            } else {
                (-1.0, bx, by, ax, ay)
            };
            let (ax, ay, bx, by) = (ax - left, ay - top, bx - left, by - top);
            let slope = (bx - ax) / (by - ay);
            for row in ay as usize..(by.ceil() as usize).min(h) {
                let (from, to) = (ay.max(row as f32), by.min(row as f32 + 1.0));
                if to <= from {
                    continue;
                }
                let (p, q) = (ax + (from - ay) * slope, ax + (to - ay) * slope);
                let (p, q, high) = (p.min(q).max(0.0), p.max(q), way * (to - from));
                // What lies right of the edge is inside. `done` is how much of the row's height the columns
                // so far have been given.
                let mut done = 0.0;
                for x in p as usize..=(q as usize).min(w) {
                    let (l, r) = (x as f32, x as f32 + 1.0);
                    let inside = if q - p < 1e-6 {
                        r - p
                    } else {
                        // The part of the edge left of `r`, and the mean distance of it from `r`.
                        let (s, e) = (p.max(l), q.min(r));
                        let before = (s - p) / (q - p);
                        let here = (e - s) / (q - p);
                        before + here * (r - (s + e) / 2.0)
                    };
                    let inside = inside.clamp(0.0, 1.0);
                    add(row, x, high * (inside - done));
                    done = inside;
                }
                add(row, (q as usize).min(w) + 1, high * (1.0 - done));
            }
        }
        let mut cover = Vec::with_capacity(w * h);
        for row in change.chunks_exact(w + 2) {
            let mut sum = 0.0;
            cover.extend(row.iter().take(w).map(|c| {
                sum += c;
                (sum.abs().min(1.0) * 255.0 + 0.5) as u8
            }));
        }
        Ink {
            left: left as i32,
            top: top as i32,
            w,
            cover,
            paint: Vec::new(),
        }
    }
}

/// Where a curve through these heights turns, if it does.
fn turn(a: f32, b: f32, c: f32) -> Option<f32> {
    let t = (a - b) / (a - 2.0 * b + c);
    ((a - b) * (b - c) < 0.0 && t > 0.0 && t < 1.0).then_some(t)
}

impl OutlinePen for Edges {
    fn move_to(&mut self, x: f32, y: f32) {
        self.close();
        self.start = self.place(x, y);
        self.at = self.start;
    }

    fn line_to(&mut self, x: f32, y: f32) {
        self.straight(self.place(x, y));
    }

    fn quad_to(&mut self, bx: f32, by: f32, x: f32, y: f32) {
        let (a, b, c) = (self.at, self.place(bx, by), self.place(x, y));
        match turn(a[1], b[1], c[1]) {
            Some(t) => {
                let (ab, bc) = (mix(a, b, t), mix(b, c, t));
                let m = mix(ab, bc, t);
                self.quad(a, [ab[0], m[1]], m);
                self.quad(m, [bc[0], m[1]], c);
            }
            None => self.quad(a, b, c),
        }
        self.at = c;
    }

    fn curve_to(&mut self, bx: f32, by: f32, cx: f32, cy: f32, x: f32, y: f32) {
        let (mut a, mut b, mut c, d) = (self.at, self.place(bx, by), self.place(cx, cy), self.place(x, y));
        // Its height turns where this is 0: p t² + q t + r.
        let p = d[1] - a[1] + 3.0 * (b[1] - c[1]);
        let q = 2.0 * (a[1] - 2.0 * b[1] + c[1]);
        let r = b[1] - a[1];
        let root = (q * q - 4.0 * p * r).max(0.0).sqrt();
        let mut turns = if p.abs() < 1e-6 {
            [-r / q, 2.0]
        } else {
            [(-q - root) / (2.0 * p), (-q + root) / (2.0 * p)]
        };
        turns.sort_by(f32::total_cmp);
        let mut gone = 0.0;
        for t in turns {
            if !(t > gone && t < 1.0) {
                continue;
            }
            let t = (t - gone) / (1.0 - gone);
            let (ab, bc, cd) = (mix(a, b, t), mix(b, c, t), mix(c, d, t));
            let (abc, bcd) = (mix(ab, bc, t), mix(bc, cd, t));
            let m = mix(abc, bcd, t);
            self.cubic(a, ab, [abc[0], m[1]], m);
            (a, b, c) = (m, [bcd[0], m[1]], cd);
            gone += t * (1.0 - gone);
        }
        self.cubic(a, b, c, d);
        self.at = d;
    }

    fn close(&mut self) {
        if self.at != self.start {
            self.straight(self.start);
        }
    }
}

// ========================================================================= Contrast

const GAMMA: f32 = 1.2;
const CONTRAST: f32 = 0.2;

/// How much a pixel takes of a text's colour when a letter covers this much of it (`SkMaskGamma`, with what
/// Chrome sets on Linux). Light text comes out fuller, so that it looks as heavy as dark text does.
pub(crate) fn weigh(color: Color) -> &'static [u8; 256] {
    static TABLES: OnceLock<[[u8; 256]; 8]> = OnceLock::new();
    static PLAIN: [u8; 256] = [0; 256];
    let line = |v: u8| (f32::from(v) / 255.0).powf(GAMMA);
    let light = (0.2126 * line(color.r) + 0.7152 * line(color.g) + 0.0722 * line(color.b)).powf(1.0 / GAMMA);
    let step = (light * 255.0).round() as usize >> 5;
    TABLES
        .get_or_init(|| std::array::from_fn(table))
        .get(step)
        .unwrap_or(&PLAIN)
}

fn table(step: usize) -> [u8; 256] {
    // Skia tells eight lightnesses apart, and takes the ground to be the opposite of the text.
    let text = (step << 5 | step << 2 | step >> 1) as f32 / 255.0;
    let ground = 1.0 - text;
    let contrast = CONTRAST * ground.powf(GAMMA);
    std::array::from_fn(|i| {
        let raw = i as f32 / 255.0;
        let share = raw + (1.0 - raw) * contrast * raw;
        let mixed = (text.powf(GAMMA) * share + ground.powf(GAMMA) * (1.0 - share)).powf(1.0 / GAMMA);
        ((mixed - ground) / (text - ground) * 255.0 + 0.5).floor() as u8
    })
}
