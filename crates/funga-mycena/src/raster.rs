//! CPU software rasterizer (`tiny-skia` + `skrifa` + `png`) for Mycena [`DisplayList`]s.
//!
//! Supports every [`DrawCmd`] variant (including per-corner [`Radius`], nested clip stacks,
//! concentric halos, shape-based vector [`IconShape`] glyphs, and kerned text across
//! the 4-face static [`FontBundle`]) plus HiDPI `scale_factor` physical rendering and PNG export.

use crate::color::Color;
use crate::font::{FontBundle, FontError, FontMeasurer, TextStyle};
use crate::ink::{Cut, Ink, Inker, Inks, SLANT, weigh};
use crate::pictures::PictureStore;
use crate::proto::{
    Border, BoxShadow, DisplayList, DrawCmd, EdgeFade, FontFamily, FontWeight, IconShape, ImageFit, LinearGradient,
    Outline, Radius, Rect, TextGradient, normalize_gradient_stops,
};
use crate::raster_effects::{
    apply_edge_fade_mask, blur_alpha_separable, border_dash_pattern, css_linear_gradient_points,
};
use crate::svg_path::parse_svg_path;
use std::collections::HashMap;
use std::fmt;
use std::path::Path;
use tiny_skia::{
    FillRule, GradientStop as SkiaGradStop, LineCap, LineJoin, LinearGradient as SkiaLinearGrad, Mask, Paint,
    Path as SkiaPath, PathBuilder, Pixmap, PixmapPaint, Point, PremultipliedColorU8, Rect as SkRect, Shader,
    SpreadMode, Stroke, StrokeDash, Transform,
};

pub const MAX_RASTER_DIM: u32 = 8_192;
pub(crate) const MAX_GLYPH_CACHE_ENTRIES: usize = 16_384;
pub const MAX_IMAGE_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_IMAGE_DIM: u32 = 4_096;
pub(crate) const MAX_IMAGES: usize = 128;
pub(crate) const MAX_IMAGE_CACHE_BYTES: usize = 64 * 1024 * 1024;
const BEZIER_KAPPA: f32 = 0.552_284_8;
/// From this scale on a browser does not fit letters to the pixels any more.
pub(crate) const UNHINTED_FROM: f32 = 1.5;

/// Errors returned by [`CpuRasterizer`] and PNG export helpers.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RasterError {
    Font(FontError),
    InvalidDimensions { width: u32, height: u32 },
    PixmapAlloc { width: u32, height: u32 },
    PngEncode(String),
    PngDecode(String),
    ImageTooLarge { bytes: usize, max: usize },
    ImageLimitExceeded { count: usize, max: usize },
    InvalidImageBuffer { expected: usize, got: usize },
    Io { path: String, message: String },
}

impl fmt::Debug for RasterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for RasterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Font(e) => write!(f, "{e}"),
            Self::InvalidDimensions { width, height } => {
                write!(f, "invalid raster dimensions {width}x{height}")
            }
            Self::PixmapAlloc { width, height } => {
                write!(f, "failed to allocate {width}x{height} pixmap")
            }
            Self::PngEncode(msg) => write!(f, "PNG encode failed: {msg}"),
            Self::PngDecode(msg) => write!(f, "PNG decode failed: {msg}"),
            Self::ImageTooLarge { bytes, max } => {
                write!(f, "image size {bytes} bytes exceeds limit {max}")
            }
            Self::ImageLimitExceeded { count, max } => {
                write!(f, "image count {count} exceeds limit {max}")
            }
            Self::InvalidImageBuffer { expected, got } => {
                write!(f, "image RGBA buffer length {got} does not match expected {expected}")
            }
            Self::Io { path, message } => write!(f, "failed to write `{path}`: {message}"),
        }
    }
}

impl std::error::Error for RasterError {}

impl From<FontError> for RasterError {
    fn from(value: FontError) -> Self {
        Self::Font(value)
    }
}

/// Straight (non-premultiplied) RGBA8 rendered frame buffer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RasterImage {
    pub width: u32,
    pub height: u32,
    pub rgba: Vec<u8>,
}

impl RasterImage {
    /// Sample straight RGBA8 pixel at `(x, y)` (returns `None` if out of bounds).
    pub fn pixel(&self, x: u32, y: u32) -> Option<Color> {
        if x >= self.width || y >= self.height {
            return None;
        }
        let idx = (y as usize)
            .checked_mul(self.width as usize)?
            .checked_add(x as usize)?
            .checked_mul(4)?;
        let r = *self.rgba.get(idx)?;
        let g = *self.rgba.get(idx.checked_add(1)?)?;
        let b = *self.rgba.get(idx.checked_add(2)?)?;
        let a = *self.rgba.get(idx.checked_add(3)?)?;
        Some(Color { r, g, b, a })
    }

    pub fn encode_png(&self) -> Result<Vec<u8>, RasterError> {
        encode_png(self)
    }

    pub fn write_png(&self, path: &Path) -> Result<(), RasterError> {
        write_png(self, path)
    }
}

/// Encode a [`RasterImage`] as an RGBA8 PNG byte buffer.
pub fn encode_png(image: &RasterImage) -> Result<Vec<u8>, RasterError> {
    if image.width == 0 || image.height == 0 {
        return Err(RasterError::InvalidDimensions {
            width: image.width,
            height: image.height,
        });
    }
    let expected = (image.width as usize)
        .checked_mul(image.height as usize)
        .and_then(|n| n.checked_mul(4))
        .ok_or(RasterError::InvalidDimensions {
            width: image.width,
            height: image.height,
        })?;
    if image.rgba.len() != expected {
        return Err(RasterError::PngEncode(format!(
            "RGBA buffer length {} does not match {}x{}x4 ({expected})",
            image.rgba.len(),
            image.width,
            image.height
        )));
    }
    let mut buf = Vec::new();
    {
        let mut encoder = png::Encoder::new(&mut buf, image.width, image.height);
        encoder.set_color(png::ColorType::Rgba);
        encoder.set_depth(png::BitDepth::Eight);
        let mut writer = encoder
            .write_header()
            .map_err(|e| RasterError::PngEncode(e.to_string()))?;
        writer
            .write_image_data(&image.rgba)
            .map_err(|e| RasterError::PngEncode(e.to_string()))?;
    }
    Ok(buf)
}

/// Write a [`RasterImage`] as an RGBA8 PNG file to `path`.
pub fn write_png(image: &RasterImage, path: &Path) -> Result<(), RasterError> {
    let bytes = encode_png(image)?;
    std::fs::write(path, bytes).map_err(|e| RasterError::Io {
        path: path.display().to_string(),
        message: e.to_string(),
    })
}

struct CachedImage {
    width: u32,
    height: u32,
    rgba: Vec<u8>, // straight RGBA8
}

struct EdgeFadeFrame {
    parent_pixmap: Pixmap,
    x: f32,
    y: f32,
    w: f32,
    h: f32,
    fade: EdgeFade,
}

struct OpacityFrame {
    parent_pixmap: Pixmap,
    alpha: f32,
}

/// Deterministic CPU rasterizer with a bounded 16,384-entry glyph cache and bounded image cache.
pub struct CpuRasterizer {
    measurer: FontMeasurer,
    inker: Inker,
    inks: Inks,
    images: HashMap<String, CachedImage>,
    image_bytes: usize,
    image_gen: u64,
    dirty_image_gen: u64,
    pictures: PictureStore,
    pictures_seen: u64,
    /// The canvas of the last partial repaint, for the next one. Only the box that is painted is cleared.
    canvas: Option<Pixmap>,
}

impl CpuRasterizer {
    pub fn new(fonts: &FontBundle) -> Result<Self, RasterError> {
        let measurer = FontMeasurer::from_bundle(fonts)?;
        Ok(Self {
            measurer,
            inker: Inker::default(),
            inks: Inks::default(),
            images: HashMap::new(),
            image_bytes: 0,
            image_gen: 0,
            dirty_image_gen: 0,
            pictures: PictureStore::default(),
            pictures_seen: 0,
            canvas: None,
        })
    }

    /// Paint what comes into this store too, under the names it has there.
    #[must_use]
    pub fn with_pictures(mut self, pictures: PictureStore) -> Self {
        self.pictures = pictures;
        self
    }

    pub fn measurer(&self) -> &FontMeasurer {
        &self.measurer
    }

    pub fn glyph_cache_len(&self) -> usize {
        self.inks.len()
    }

    // ---- Images
    /// Register straight RGBA8 pixel data under `id` subject to size/count/cache bounds.
    pub fn register_image_rgba(
        &mut self,
        id: impl Into<String>,
        width: u32,
        height: u32,
        rgba: Vec<u8>,
    ) -> Result<(), RasterError> {
        let id = id.into();
        if width == 0 || height == 0 || width > MAX_IMAGE_DIM || height > MAX_IMAGE_DIM {
            return Err(RasterError::InvalidDimensions { width, height });
        }
        let expected = (width as usize)
            .checked_mul(height as usize)
            .and_then(|n| n.checked_mul(4))
            .ok_or(RasterError::InvalidDimensions { width, height })?;
        if expected > MAX_IMAGE_BYTES {
            return Err(RasterError::ImageTooLarge {
                bytes: expected,
                max: MAX_IMAGE_BYTES,
            });
        }
        if rgba.len() != expected {
            return Err(RasterError::InvalidImageBuffer {
                expected,
                got: rgba.len(),
            });
        }
        let old_bytes = self.images.get(&id).map(|im| im.rgba.len()).unwrap_or(0);
        if !self.images.contains_key(&id) && self.images.len() >= MAX_IMAGES {
            return Err(RasterError::ImageLimitExceeded {
                count: self.images.len().saturating_add(1),
                max: MAX_IMAGES,
            });
        }
        let new_total = self.image_bytes.saturating_sub(old_bytes).saturating_add(expected);
        if new_total > MAX_IMAGE_CACHE_BYTES {
            return Err(RasterError::ImageTooLarge {
                bytes: new_total,
                max: MAX_IMAGE_CACHE_BYTES,
            });
        }
        self.image_bytes = new_total;
        self.images.insert(id, CachedImage { width, height, rgba });
        self.image_gen = self.image_gen.wrapping_add(1);
        Ok(())
    }

    /// Decode a PNG buffer and register its RGBA8 pixels under `id`.
    pub fn register_image_png(&mut self, id: impl Into<String>, png_bytes: &[u8]) -> Result<(u32, u32), RasterError> {
        if png_bytes.len() > MAX_IMAGE_BYTES {
            return Err(RasterError::ImageTooLarge {
                bytes: png_bytes.len(),
                max: MAX_IMAGE_BYTES,
            });
        }
        let mut decoder = png::Decoder::new(std::io::Cursor::new(png_bytes));
        decoder.set_transformations(png::Transformations::EXPAND | png::Transformations::STRIP_16);
        let mut reader = decoder.read_info().map_err(|e| RasterError::PngDecode(e.to_string()))?;
        let info = reader.info();
        let (w, h) = (info.width, info.height);
        if w == 0 || h == 0 || w > MAX_IMAGE_DIM || h > MAX_IMAGE_DIM {
            return Err(RasterError::InvalidDimensions { width: w, height: h });
        }
        let out_size = reader
            .output_buffer_size()
            .ok_or_else(|| RasterError::PngDecode("missing output buffer size".into()))?;
        if out_size > MAX_IMAGE_BYTES {
            return Err(RasterError::ImageTooLarge {
                bytes: out_size,
                max: MAX_IMAGE_BYTES,
            });
        }
        let mut buf = vec![0_u8; out_size];
        let out_info = reader
            .next_frame(&mut buf)
            .map_err(|e| RasterError::PngDecode(e.to_string()))?;
        let used = buf.get(..out_info.buffer_size()).unwrap_or(&[]);
        let rgba = match out_info.color_type {
            png::ColorType::Rgba => used.to_vec(),
            png::ColorType::Rgb => {
                let mut v = Vec::with_capacity((w as usize).saturating_mul(h as usize).saturating_mul(4));
                let (chunks, _) = used.as_chunks::<3>();
                for &[r, g, b] in chunks {
                    v.extend_from_slice(&[r, g, b, 255]);
                }
                v
            }
            png::ColorType::GrayscaleAlpha => {
                let mut v = Vec::with_capacity((w as usize).saturating_mul(h as usize).saturating_mul(4));
                let (chunks, _) = used.as_chunks::<2>();
                for &[g, a] in chunks {
                    v.extend_from_slice(&[g, g, g, a]);
                }
                v
            }
            png::ColorType::Grayscale => {
                let mut v = Vec::with_capacity((w as usize).saturating_mul(h as usize).saturating_mul(4));
                for &g in used {
                    v.extend_from_slice(&[g, g, g, 255]);
                }
                v
            }
            other => {
                return Err(RasterError::PngDecode(format!("unsupported PNG color type {other:?}")));
            }
        };
        self.register_image_rgba(id, w, h, rgba)?;
        Ok((w, h))
    }

    pub fn remove_image(&mut self, id: &str) -> bool {
        if let Some(im) = self.images.remove(id) {
            self.image_bytes = self.image_bytes.saturating_sub(im.rgba.len());
            self.image_gen = self.image_gen.wrapping_add(1);
            true
        } else {
            false
        }
    }

    pub fn image_size(&self, id: &str) -> Option<(u32, u32)> {
        self.images.get(id).map(|im| (im.width, im.height))
    }

    pub fn image_cache_bytes(&self) -> usize {
        self.image_bytes
    }

    /// Rasterize `dl` into a physical straight-RGBA8 [`RasterImage`].
    pub fn render(&mut self, dl: &DisplayList) -> Result<RasterImage, RasterError> {
        let (scale, phys_w, phys_h) = compute_raster_dims(dl)?;
        let pixmap = self.render_to_pixmap(dl, scale, phys_w, phys_h, None)?;
        let rgba = unpremultiply_pixmap(&pixmap);
        Ok(RasterImage {
            width: phys_w,
            height: phys_h,
            rgba,
        })
    }

    /// Incrementally redraw only what changed between `prev` and `next` into `target`.
    /// Returns `Ok(None)` when no pixels changed, or `Ok(Some(dirty_rect))` in logical coordinates: the box
    /// around all of [`CpuRasterizer::render_changes`].
    pub fn render_dirty(
        &mut self,
        prev: &DisplayList,
        next: &DisplayList,
        target: &mut RasterImage,
    ) -> Result<Option<Rect>, RasterError> {
        let changed = self.render_changes(prev, next, target)?;
        Ok(changed.into_iter().fold(None, |all, r| Some(union_opt_rect(all, r))))
    }

    /// Repaint into `target`, which shows `prev`, each part that `next` changes, and say which parts those are
    /// (logical units). Two spinners at two ends of a window are two small boxes.
    pub fn render_changes(
        &mut self,
        prev: &DisplayList,
        next: &DisplayList,
        target: &mut RasterImage,
    ) -> Result<Vec<Rect>, RasterError> {
        let version = self.pictures.version();
        if std::mem::replace(&mut self.pictures_seen, version) != version {
            self.image_gen = self.image_gen.wrapping_add(1);
        }
        let (scale, phys_w, phys_h) = compute_raster_dims(next)?;
        let whole = Rect::new(0.0, 0.0, next.width, next.height);
        let same_window = target.width == phys_w
            && target.height == phys_h
            && target.rgba.len() == (phys_w as usize).saturating_mul(phys_h as usize).saturating_mul(4)
            && prev.width.to_bits() == next.width.to_bits()
            && prev.height.to_bits() == next.height.to_bits()
            && prev.scale_factor.to_bits() == next.scale_factor.to_bits()
            && prev.bg == next.bg
            && self.dirty_image_gen == self.image_gen;
        let boxes = if same_window {
            self.changed_boxes(prev, next)
        } else {
            None
        };
        let Some(boxes) = boxes else {
            *target = self.render(next)?;
            self.dirty_image_gen = self.image_gen;
            return Ok(vec![whole]);
        };
        let mut done = Vec::with_capacity(boxes.len());
        for b in boxes {
            let (x0, y0, x1, y1) = physical_clip_bounds(b, scale, phys_w, phys_h);
            if x0 >= x1 || y0 >= y1 {
                continue;
            }
            // Whole device pixels, so that nothing that touches one of them is left out.
            let b = Rect::new(
                x0 as f32 / scale,
                y0 as f32 / scale,
                (x1 - x0) as f32 / scale,
                (y1 - y0) as f32 / scale,
            );
            let pixmap = self.render_to_pixmap(next, scale, phys_w, phys_h, Some((x0, y0, x1, y1)))?;
            let stride = phys_w as usize * 4;
            let across = x0.max(0) as usize * 4..x1.max(0) as usize * 4;
            let lines = pixmap
                .data()
                .chunks_exact(stride)
                .zip(target.rgba.chunks_exact_mut(stride));
            for (from, to) in lines.skip(y0.max(0) as usize).take((y1 - y0).max(0) as usize) {
                let (Some(from), Some(to)) = (from.get(across.clone()), to.get_mut(across.clone())) else {
                    continue;
                };
                for (&[r, g, b, a], to) in from.as_chunks::<4>().0.iter().zip(to.as_chunks_mut::<4>().0) {
                    let (r, g, b) = unpremultiply_pixel(r, g, b, a);
                    *to = [r, g, b, a];
                }
            }
            self.canvas = Some(pixmap);
            done.push(b);
        }
        Ok(done)
    }

    /// The boxes around the commands that differ. `None`: something changed that reaches beyond its own box (a clip, a
    /// layer), or too much.
    ///
    /// What is the same in both lists stays in the same order, so outside of these boxes every pixel is painted by
    /// the same commands as before.
    fn changed_boxes(&self, prev: &DisplayList, next: &DisplayList) -> Option<Vec<Rect>> {
        /// So far apart two lists are looked at to find where they agree again.
        const APART: usize = 24;
        const MAX_BOXES: usize = 6;
        let (a, b) = (&prev.cmds, &next.cmds);
        let (mut i, mut j) = (0, 0);
        let mut boxes = Vec::new();
        while i < a.len() || j < b.len() {
            if i < a.len() && a.get(i) == b.get(j) {
                (i, j) = (i + 1, j + 1);
                continue;
            }
            let agree =
                |p: usize, q: usize| (0..2).all(|k| a.get(p + k) == b.get(q + k)) && (p <= a.len() && q <= b.len());
            let steps = (1..=APART).flat_map(|n| (0..=n).map(move |p| (p, n - p)));
            let (p, q) = steps
                .map(|(p, q)| (i + p, j + q))
                .find(|(p, q)| agree(*p, *q))
                .unwrap_or((a.len(), b.len()));
            let mut all = None;
            for cmd in a.get(i..p)?.iter().chain(b.get(j..q)?) {
                all = Some(union_opt_rect(all, cmd_conservative_bounds(cmd, &self.measurer)?));
            }
            boxes.extend(all);
            (i, j) = (p, q);
        }
        // Ink may lie a little beyond its bounds; and boxes that meet are one.
        let mut apart: Vec<Rect> = Vec::new();
        for b in boxes {
            let mut b = Rect::new(b.x - 2.0, b.y - 2.0, b.w + 4.0, b.h + 4.0);
            while let Some(i) = apart.iter().position(|o| !o.intersect(b).is_empty()) {
                b = union_opt_rect(Some(b), apart.swap_remove(i));
            }
            apart.push(b);
        }
        if apart.len() > MAX_BOXES {
            let all = apart.into_iter().fold(None, |all, r| Some(union_opt_rect(all, r)));
            return Some(all.into_iter().collect());
        }
        Some(apart)
    }

    fn render_to_pixmap(
        &mut self,
        dl: &DisplayList,
        scale: f32,
        phys_w: u32,
        phys_h: u32,
        dirty_clip: Option<(i32, i32, i32, i32)>,
    ) -> Result<Pixmap, RasterError> {
        let new = || {
            Pixmap::new(phys_w, phys_h).ok_or(RasterError::PixmapAlloc {
                width: phys_w,
                height: phys_h,
            })
        };
        let mut pixmap = match dirty_clip {
            Some(b) => {
                let kept = self
                    .canvas
                    .take()
                    .filter(|c| c.width() == phys_w && c.height() == phys_h);
                let mut canvas = kept.map_or_else(new, Ok)?;
                clear_box(&mut canvas, b, skia_color(dl.bg));
                canvas
            }
            None => {
                let mut canvas = new()?;
                canvas.fill(skia_color(dl.bg));
                canvas
            }
        };

        let full_clip = Rect::new(0.0, 0.0, phys_w as f32 / scale, phys_h as f32 / scale);
        // Keep `clip_stack` and the active mask identical to a full render so `tiny-skia` always
        // uses the exact same masked/unmasked blitter path (zero 1-LSB divergence at AA edges);
        // `dirty_clip` is used solely to cull non-intersecting commands and copy-back bounds.
        let cull_clip = dirty_clip.map(|(x0, y0, x1, y1)| {
            Rect::new(
                x0 as f32 / scale,
                y0 as f32 / scale,
                (x1 - x0) as f32 / scale,
                (y1 - y0) as f32 / scale,
            )
        });
        // An edge between two pixels colours both.
        let hair = 1.0 / scale;
        let reach = |b: Rect| Rect::new(b.x - hair, b.y - hair, b.w + 2.0 * hair, b.h + 2.0 * hair);
        let mut clip_stack = vec![full_clip];
        let mut active = ClipMask {
            rect: full_clip,
            any: false,
            made: None,
            size: (scale, phys_w, phys_h),
        };
        let mut fade_stack: Vec<EdgeFadeFrame> = Vec::new();
        let mut opacity_stack: Vec<OpacityFrame> = Vec::new();

        // With a box to paint: where each command's ink may be, if it may be in the box at all.
        let near: Option<Vec<Option<Rect>>> = cull_clip.map(|dc| {
            let bounds = |c| {
                cmd_conservative_bounds(c, &self.measurer)
                    .map(reach)
                    .filter(|b| !b.intersect(dc).is_empty())
            };
            dl.cmds.iter().map(bounds).collect()
        });
        let mut skip_to = 0;
        for (index, cmd) in dl.cmds.iter().enumerate() {
            if index < skip_to {
                continue;
            }
            if let (Some(dc), Some(near)) = (cull_clip, &near) {
                match cmd {
                    DrawCmd::PushClip { .. } | DrawCmd::PopClip | DrawCmd::PopEdgeFade | DrawCmd::PopOpacity => {}
                    // A layer is as large as the window; one without anything in the box is passed over.
                    DrawCmd::PushEdgeFade { .. } | DrawCmd::PushOpacity { .. } => {
                        let end = layer_end(&dl.cmds, index);
                        if near
                            .get(index..end)
                            .is_some_and(|inside| inside.iter().all(Option::is_none))
                        {
                            skip_to = end;
                            continue;
                        }
                    }
                    _ => {
                        let cur_clip = reach(clip_stack.last().copied().unwrap_or(full_clip)).intersect(dc);
                        let bounds = near.get(index).copied().flatten();
                        if bounds.is_none_or(|b| b.intersect(cur_clip).is_empty()) {
                            continue;
                        }
                    }
                }
            }
            match cmd {
                DrawCmd::PushClip { x, y, w, h } => {
                    let parent = clip_stack.last().copied().unwrap_or(full_clip);
                    let next = parent.intersect(Rect::new(*x, *y, *w, *h));
                    clip_stack.push(next);
                    active.set(next, true);
                }
                DrawCmd::PopClip => {
                    if clip_stack.len() > 1 {
                        let _ = clip_stack.pop();
                    }
                    let cur = clip_stack.last().copied().unwrap_or(full_clip);
                    active.set(cur, !clip_covers_all(cur, scale, phys_w, phys_h));
                }
                DrawCmd::PushEdgeFade { x, y, w, h, fade } => {
                    if let Some(off) = Pixmap::new(phys_w, phys_h) {
                        let parent = std::mem::replace(&mut pixmap, off);
                        fade_stack.push(EdgeFadeFrame {
                            parent_pixmap: parent,
                            x: *x,
                            y: *y,
                            w: *w,
                            h: *h,
                            fade: *fade,
                        });
                    }
                }
                DrawCmd::PopEdgeFade => {
                    if let Some(frame) = fade_stack.pop() {
                        let mut layer = std::mem::replace(&mut pixmap, frame.parent_pixmap);
                        apply_edge_fade_mask(&mut layer, frame.x, frame.y, frame.w, frame.h, scale, frame.fade);
                        pixmap.draw_pixmap(
                            0,
                            0,
                            layer.as_ref(),
                            &PixmapPaint::default(),
                            Transform::identity(),
                            active.get(),
                        );
                    }
                }
                DrawCmd::PushOpacity { alpha } => {
                    let a = if alpha.is_finite() { alpha.clamp(0.0, 1.0) } else { 1.0 };
                    if let Some(off) = Pixmap::new(phys_w, phys_h) {
                        let parent = std::mem::replace(&mut pixmap, off);
                        opacity_stack.push(OpacityFrame {
                            parent_pixmap: parent,
                            alpha: a,
                        });
                    }
                }
                DrawCmd::PopOpacity => {
                    if let Some(frame) = opacity_stack.pop() {
                        let layer = std::mem::replace(&mut pixmap, frame.parent_pixmap);
                        if frame.alpha > 0.0 {
                            let paint = PixmapPaint {
                                opacity: frame.alpha,
                                ..PixmapPaint::default()
                            };
                            pixmap.draw_pixmap(0, 0, layer.as_ref(), &paint, Transform::identity(), active.get());
                        }
                    }
                }
                DrawCmd::BoxShadow {
                    x,
                    y,
                    w,
                    h,
                    radius,
                    shadow,
                } => {
                    draw_box_shadow(&mut pixmap, *x, *y, *w, *h, *radius, *shadow, scale, active.get());
                }
                DrawCmd::LinearGradient {
                    x,
                    y,
                    w,
                    h,
                    radius,
                    gradient,
                } => {
                    draw_linear_gradient(&mut pixmap, *x, *y, *w, *h, *radius, gradient, scale, active.get());
                }
                DrawCmd::BorderSides {
                    x,
                    y,
                    w,
                    h,
                    radius,
                    top,
                    right,
                    bottom,
                    left,
                } => {
                    draw_border_sides(
                        &mut pixmap,
                        *x,
                        *y,
                        *w,
                        *h,
                        *radius,
                        [*top, *right, *bottom, *left],
                        scale,
                        active.get(),
                    );
                }
                DrawCmd::Outline {
                    x,
                    y,
                    w,
                    h,
                    radius,
                    outline,
                } => {
                    draw_outline(&mut pixmap, *x, *y, *w, *h, *radius, *outline, scale, active.get());
                }
                DrawCmd::StyledLine {
                    x1,
                    y1,
                    x2,
                    y2,
                    width,
                    color,
                    style,
                } => {
                    draw_styled_segment(
                        &mut pixmap,
                        *x1 * scale,
                        *y1 * scale,
                        *x2 * scale,
                        *y2 * scale,
                        Border::styled(*width * scale, *color, *style),
                        active.get(),
                    );
                }
                DrawCmd::Image {
                    x,
                    y,
                    w,
                    h,
                    image_id,
                    fit,
                    radius,
                } => {
                    let picture = self.pictures.get(image_id);
                    let kept = self
                        .images
                        .get(image_id)
                        .map(|i| (i.width, i.height, i.rgba.as_slice()));
                    if let Some(img) = kept.or_else(|| picture.as_ref().map(|p| (p.width, p.height, p.rgba.as_slice())))
                    {
                        draw_image(&mut pixmap, img, *x, *y, *w, *h, *fit, *radius, scale, active.get());
                    }
                }
                DrawCmd::Rect { x, y, w, h, fill } => {
                    if fill.a == 0 || *w <= 0.0 || *h <= 0.0 {
                        continue;
                    }
                    let all = SkRect::from_xywh(x * scale, y * scale, w * scale, h * scale);
                    // Backgrounds are as large as the window: of those only what lies in the box, and a little more,
                    // so that no edge of the box becomes one of the rectangle.
                    let part = all.and_then(|r| match dirty_clip {
                        Some((x0, y0, x1, y1)) => SkRect::from_ltrb(
                            r.left().max(x0 as f32 - 2.0),
                            r.top().max(y0 as f32 - 2.0),
                            r.right().min(x1 as f32 + 2.0),
                            r.bottom().min(y1 as f32 + 2.0),
                        ),
                        None => Some(r),
                    });
                    if let Some(sk_rect) = part {
                        let paint = solid_paint(*fill, true);
                        pixmap.fill_rect(sk_rect, &paint, Transform::identity(), active.get());
                    }
                }
                DrawCmd::RoundedRect {
                    x,
                    y,
                    w,
                    h,
                    radius,
                    fill,
                    border_width,
                    border_color,
                } => {
                    if *w <= 0.0 || *h <= 0.0 {
                        continue;
                    }
                    let px = x * scale;
                    let py = y * scale;
                    let pw = w * scale;
                    let ph = h * scale;
                    let scaled_r = Radius {
                        tl: radius.tl * scale,
                        tr: radius.tr * scale,
                        br: radius.br * scale,
                        bl: radius.bl * scale,
                    };
                    if fill.a > 0
                        && let Some(path) = build_rounded_rect_path(px, py, pw, ph, scaled_r)
                    {
                        let paint = solid_paint(*fill, true);
                        pixmap.fill_path(&path, &paint, FillRule::Winding, Transform::identity(), active.get());
                    }
                    if *border_width > 0.0 && border_color.a > 0 {
                        let sw = (border_width * scale).max(0.5);
                        let inset = sw * 0.5;
                        let bw = (pw - sw).max(0.0);
                        let bh = (ph - sw).max(0.0);
                        let inner_r = Radius {
                            tl: (scaled_r.tl - inset).max(0.0),
                            tr: (scaled_r.tr - inset).max(0.0),
                            br: (scaled_r.br - inset).max(0.0),
                            bl: (scaled_r.bl - inset).max(0.0),
                        };
                        if bw > 0.0
                            && bh > 0.0
                            && let Some(path) = build_rounded_rect_path(px + inset, py + inset, bw, bh, inner_r)
                        {
                            let paint = solid_paint(*border_color, true);
                            let stroke = Stroke {
                                width: sw,
                                line_cap: LineCap::Butt,
                                line_join: LineJoin::Miter,
                                ..Stroke::default()
                            };
                            pixmap.stroke_path(&path, &paint, &stroke, Transform::identity(), active.get());
                        }
                    }
                }
                DrawCmd::Line {
                    x1,
                    y1,
                    x2,
                    y2,
                    width,
                    color,
                } => {
                    if *width <= 0.0 || color.a == 0 {
                        continue;
                    }
                    let mut pb = PathBuilder::new();
                    pb.move_to(x1 * scale, y1 * scale);
                    pb.line_to(x2 * scale, y2 * scale);
                    if let Some(path) = pb.finish() {
                        let paint = solid_paint(*color, true);
                        let stroke = Stroke {
                            width: (width * scale).max(1.0),
                            line_cap: LineCap::Butt,
                            line_join: LineJoin::Miter,
                            ..Stroke::default()
                        };
                        pixmap.stroke_path(&path, &paint, &stroke, Transform::identity(), active.get());
                    }
                }
                DrawCmd::Circle {
                    cx,
                    cy,
                    r,
                    fill,
                    border_width,
                    border_color,
                } => {
                    if *r <= 0.0 {
                        continue;
                    }
                    let pcx = cx * scale;
                    let pcy = cy * scale;
                    let pr = r * scale;
                    if fill.a > 0
                        && let Some(path) = PathBuilder::from_circle(pcx, pcy, pr)
                    {
                        let paint = solid_paint(*fill, true);
                        pixmap.fill_path(&path, &paint, FillRule::Winding, Transform::identity(), active.get());
                    }
                    if *border_width > 0.0 && border_color.a > 0 {
                        let sw = (border_width * scale).max(0.5);
                        let stroke_r = (pr - sw * 0.5).max(0.25);
                        if let Some(path) = PathBuilder::from_circle(pcx, pcy, stroke_r) {
                            let paint = solid_paint(*border_color, true);
                            let stroke = Stroke {
                                width: sw,
                                ..Stroke::default()
                            };
                            pixmap.stroke_path(&path, &paint, &stroke, Transform::identity(), active.get());
                        }
                    }
                }
                DrawCmd::Icon {
                    x,
                    y,
                    size,
                    shape,
                    stroke_width,
                    rotate_deg,
                    color,
                } => {
                    if *size <= 0.0 || color.a == 0 {
                        continue;
                    }
                    draw_icon(
                        &mut pixmap,
                        IconDraw {
                            shape,
                            x: x * scale,
                            y: y * scale,
                            size: size * scale,
                            stroke_w: if stroke_width.is_finite() && *stroke_width > 0.0 {
                                *stroke_width
                            } else {
                                shape.stroke_width
                            },
                            rotate_deg: if rotate_deg.is_finite() { *rotate_deg } else { 0.0 },
                            color: *color,
                        },
                        active.get(),
                    );
                }
                DrawCmd::Text {
                    x,
                    y: _,
                    baseline_y,
                    size,
                    weight,
                    family,
                    color,
                    text,
                    italic,
                    synthesize_italic,
                    font_stack,
                    letter_spacing,
                    tabular_nums,
                    underline,
                    strikethrough,
                    gradient,
                } => {
                    let has_grad = gradient.as_ref().is_some_and(|g| !g.stops.is_empty());
                    if text.is_empty() || *size <= 0.0 || (!has_grad && color.a == 0) {
                        continue;
                    }
                    let clip = clip_stack.last().copied().unwrap_or(full_clip);
                    let eff_clip = cull_clip.map(|dc| clip.intersect(dc)).unwrap_or(clip);
                    let phys_clip = physical_clip_bounds(eff_clip, scale, phys_w, phys_h);
                    if phys_clip.0 >= phys_clip.2 || phys_clip.1 >= phys_clip.3 {
                        continue;
                    }
                    let capped_size = if size.is_finite() && *size > 0.0 {
                        size.min(512.0)
                    } else {
                        0.0
                    };
                    if capped_size <= 0.0 {
                        continue;
                    }
                    self.draw_text(
                        &mut pixmap,
                        TextDraw {
                            text,
                            start_x: x * scale,
                            baseline_y: baseline_y * scale,
                            phys_size: capped_size * scale,
                            scale,
                            weight: *weight,
                            family: *family,
                            italic: *italic,
                            synthesize_italic: *synthesize_italic,
                            font_stack,
                            letter_spacing: *letter_spacing * scale,
                            tabular_nums: *tabular_nums,
                            underline: *underline,
                            strikethrough: *strikethrough,
                            color: *color,
                            gradient: gradient.as_ref(),
                            clip: phys_clip,
                            mask: active.get(),
                        },
                    );
                }
            }
        }

        while let Some(frame) = opacity_stack.pop() {
            let layer = std::mem::replace(&mut pixmap, frame.parent_pixmap);
            if frame.alpha > 0.0 {
                let paint = PixmapPaint {
                    opacity: frame.alpha,
                    ..PixmapPaint::default()
                };
                pixmap.draw_pixmap(0, 0, layer.as_ref(), &paint, Transform::identity(), active.get());
            }
        }
        while let Some(frame) = fade_stack.pop() {
            let mut layer = std::mem::replace(&mut pixmap, frame.parent_pixmap);
            apply_edge_fade_mask(&mut layer, frame.x, frame.y, frame.w, frame.h, scale, frame.fade);
            pixmap.draw_pixmap(
                0,
                0,
                layer.as_ref(),
                &PixmapPaint::default(),
                Transform::identity(),
                active.get(),
            );
        }

        Ok(pixmap)
    }

    fn draw_text(&mut self, pixmap: &mut Pixmap, args: TextDraw<'_>) {
        let style = TextStyle {
            weight: args.weight,
            family: args.family,
            italic: args.italic,
            font_stack: args.font_stack,
            letter_spacing: args.letter_spacing,
            tabular_nums: args.tabular_nums,
        };
        // Letters beyond this size are drawn at it and made larger.
        let size = args.phys_size.clamp(0.25, 512.0);
        let zoom = (args.phys_size / 512.0).max(1.0);
        let style = TextStyle {
            letter_spacing: args.letter_spacing / zoom,
            ..style
        };
        let baseline = args.baseline_y.round() as i32;
        let weights = weigh(args.color);
        let img_w = pixmap.width() as usize;
        let mask = args.mask.map(|m| m.data());
        let (inks, inker) = (&mut self.inks, &mut self.inker);
        let end = self
            .measurer
            .walk(args.text, size, style, |glyph, face, index, slanted, pen| {
                // Skia rounds to the nearest quarter of a pixel.
                let at = args.start_x + pen * zoom + 0.125;
                let whole = at.floor();
                let cut = Cut {
                    face: index,
                    glyph,
                    size: size.to_bits(),
                    quarters: ((at - whole) * 4.0) as u8,
                    slant: args.synthesize_italic || slanted,
                    hint: args.scale < UNHINTED_FROM,
                };
                if let Some(ink) = inks.get(cut, || inker.draw(face, cut)) {
                    stamp(
                        pixmap.pixels_mut(),
                        img_w,
                        mask,
                        ink,
                        whole as i32,
                        baseline,
                        zoom,
                        weights,
                        &args,
                    );
                }
            });
        let pen_x = args.start_x + end * zoom;

        let total_w = (pen_x - args.start_x).max(0.0);
        if total_w > 0.0 && (args.underline || args.strikethrough) {
            let thick = (args.phys_size * 0.065).max(1.0);
            let paint = text_decoration_paint(args.color, args.gradient, args.scale);
            if args.underline {
                let uy = args.baseline_y + (args.phys_size * 0.08).max(1.0);
                if let Some(r) = SkRect::from_xywh(args.start_x, uy, total_w, thick) {
                    pixmap.fill_rect(r, &paint, Transform::identity(), args.mask);
                }
            }
            if args.strikethrough {
                let sy = args.baseline_y - args.phys_size * 0.28;
                if let Some(r) = SkRect::from_xywh(args.start_x, sy, total_w, thick) {
                    pixmap.fill_rect(r, &paint, Transform::identity(), args.mask);
                }
            }
        }
    }
}

/// A picture's pixel, already multiplied by its cover, over another.
pub(crate) fn over(under: [u8; 4], paint: [u8; 3], cover: u8, solid: u8) -> [u8; 4] {
    let part = |v: u8| (u32::from(v) * u32::from(solid) + 127) / 255;
    let rest = 255 - part(cover);
    let [dr, dg, db, da] = under;
    let [r, g, b] = paint;
    [(r, dr), (g, dg), (b, db), (cover, da)].map(|(s, d)| (part(s) + (u32::from(d) * rest + 127) / 255).min(255) as u8)
}

/// Put a letter's ink on the pixels, its pen at (`x`, `y`).
#[allow(clippy::too_many_arguments)]
fn stamp(
    pixels: &mut [PremultipliedColorU8],
    width: usize,
    mask: Option<&[u8]>,
    ink: &Ink,
    x: i32,
    y: i32,
    zoom: f32,
    weights: &[u8; 256],
    args: &TextDraw<'_>,
) {
    if ink.w == 0 {
        return;
    }
    let (clip_x0, clip_y0, clip_x1, clip_y1) = args.clip;
    let zoomed = |v: usize| (v as f32 * zoom).ceil() as i32;
    let left = x.saturating_add((ink.left as f32 * zoom).round() as i32);
    let top = y.saturating_add((ink.top as f32 * zoom).round() as i32);
    let right = left.saturating_add(zoomed(ink.w)).min(clip_x1);
    let bottom = top.saturating_add(zoomed(ink.cover.len() / ink.w)).min(clip_y1);
    let from = |v: i32| {
        if zoom == 1.0 {
            v as usize
        } else {
            (v as f32 / zoom) as usize
        }
    };
    for py in top.max(clip_y0)..bottom {
        let Some(line) = ink.cover.chunks_exact(ink.w).nth(from(py - top)) else {
            continue;
        };
        let paints = ink.paint.chunks_exact(ink.w).nth(from(py - top));
        for px in left.max(clip_x0)..right {
            let at = (py as usize).saturating_mul(width).saturating_add(px as usize);
            if let Some(paints) = paints {
                // A picture has its own colours; of the text's it takes how solid that is.
                if let (Some(&cover), Some(&paint)) = (line.get(from(px - left)), paints.get(from(px - left)))
                    && cover > 0
                    && mask.is_none_or(|d| d.get(at).is_some_and(|m| *m > 0))
                    && let Some(dst) = pixels.get_mut(at)
                {
                    let [r, g, b, a] = over(
                        [dst.red(), dst.green(), dst.blue(), dst.alpha()],
                        paint,
                        cover,
                        args.color.a,
                    );
                    *dst = PremultipliedColorU8::from_rgba(r.min(a), g.min(a), b.min(a), a).unwrap_or(*dst);
                }
                continue;
            }
            let cover = line
                .get(from(px - left))
                .and_then(|c| weights.get(usize::from(*c)))
                .copied()
                .unwrap_or(0);
            if cover == 0 || mask.is_some_and(|d| d.get(at).copied().unwrap_or(0) == 0) {
                continue;
            }
            let color = match args.gradient {
                Some(grad) => sample_text_gradient(grad, px as f32 + 0.5, args.scale, args.color),
                None => args.color,
            };
            let alpha = (u16::from(cover) * u16::from(color.a) + 127) / 255;
            if alpha > 0
                && let Some(dst) = pixels.get_mut(at)
            {
                *dst = blend_glyph_pixel(*dst, color, alpha as u8);
            }
        }
    }
}

// ========================================================================= Color & clip helpers

#[inline]
fn sample_text_gradient(grad: &TextGradient, phys_x: f32, scale: f32, fallback: Color) -> Color {
    let Some(first) = grad.stops.first() else {
        return fallback;
    };
    let Some(last) = grad.stops.last() else {
        return first.color;
    };
    if grad.stops.len() == 1 {
        return first.color;
    }
    let gx0 = grad.x0 * scale;
    let gx1 = grad.x1 * scale;
    let span = gx1 - gx0;
    if !span.is_finite() || span <= 1e-4 {
        return first.color;
    }
    let t = ((phys_x - gx0) / span).clamp(0.0, 1.0);
    if t <= first.offset {
        return first.color;
    }
    if t >= last.offset {
        return last.color;
    }
    for pair in grad.stops.windows(2) {
        let (Some(a), Some(b)) = (pair.first(), pair.get(1)) else {
            continue;
        };
        if t <= b.offset {
            let d = b.offset - a.offset;
            let k = if d > 1e-6 {
                ((t - a.offset) / d).clamp(0.0, 1.0)
            } else {
                1.0
            };
            let mix = |u: u8, v: u8| -> u8 {
                let f = f32::from(u) + (f32::from(v) - f32::from(u)) * k;
                f.round().clamp(0.0, 255.0) as u8
            };
            return Color::rgba(
                mix(a.color.r, b.color.r),
                mix(a.color.g, b.color.g),
                mix(a.color.b, b.color.b),
                mix(a.color.a, b.color.a),
            );
        }
    }
    last.color
}

fn text_decoration_paint(fallback: Color, gradient: Option<&TextGradient>, scale: f32) -> Paint<'static> {
    if let Some(grad) = gradient
        && !grad.stops.is_empty()
    {
        let gx0 = grad.x0 * scale;
        let gx1 = grad.x1 * scale;
        if grad.stops.len() >= 2 && gx0.is_finite() && gx1.is_finite() && gx1 > gx0 {
            let sk_stops: Vec<tiny_skia::GradientStop> = grad
                .stops
                .iter()
                .map(|s| {
                    tiny_skia::GradientStop::new(
                        if s.offset.is_finite() {
                            s.offset.clamp(0.0, 1.0)
                        } else {
                            0.0
                        },
                        skia_color(s.color),
                    )
                })
                .collect();
            if let Some(shader) = tiny_skia::LinearGradient::new(
                Point::from_xy(gx0, 0.0),
                Point::from_xy(gx1, 0.0),
                sk_stops,
                SpreadMode::Pad,
                Transform::identity(),
            ) {
                return Paint {
                    shader,
                    anti_alias: false,
                    ..Paint::default()
                };
            }
        }
        if let Some(first) = grad.stops.first() {
            return solid_paint(first.color, false);
        }
    }
    solid_paint(fallback, false)
}

#[inline]
fn skia_color(c: Color) -> tiny_skia::Color {
    tiny_skia::Color::from_rgba8(c.r, c.g, c.b, c.a)
}

#[inline]
fn solid_paint(c: Color, anti_alias: bool) -> Paint<'static> {
    Paint {
        shader: Shader::SolidColor(skia_color(c)),
        anti_alias,
        ..Paint::default()
    }
}

#[inline]
fn blend_glyph_pixel(dst: PremultipliedColorU8, color: Color, src_a: u8) -> PremultipliedColorU8 {
    let sa = u32::from(src_a);
    let inv = 255_u32.saturating_sub(sa);
    let sr = (u32::from(color.r) * sa + 127) / 255;
    let sg = (u32::from(color.g) * sa + 127) / 255;
    let sb = (u32::from(color.b) * sa + 127) / 255;

    let dr = u32::from(dst.red());
    let dg = u32::from(dst.green());
    let db = u32::from(dst.blue());
    let da = u32::from(dst.alpha());

    let out_r = (sr + (dr * inv + 127) / 255).min(255) as u8;
    let out_g = (sg + (dg * inv + 127) / 255).min(255) as u8;
    let out_b = (sb + (db * inv + 127) / 255).min(255) as u8;
    let out_a = (sa + (da * inv + 127) / 255).min(255) as u8;
    PremultipliedColorU8::from_rgba(out_r, out_g, out_b, out_a).unwrap_or(dst)
}

#[inline]
fn unpremultiply_pixel(r: u8, g: u8, b: u8, a: u8) -> (u8, u8, u8) {
    if a == 255 {
        (r, g, b)
    } else if a == 0 {
        (0, 0, 0)
    } else {
        let av = u32::from(a);
        let half = av / 2;
        (
            ((u32::from(r) * 255 + half) / av).min(255) as u8,
            ((u32::from(g) * 255 + half) / av).min(255) as u8,
            ((u32::from(b) * 255 + half) / av).min(255) as u8,
        )
    }
}

fn unpremultiply_pixmap(pixmap: &Pixmap) -> Vec<u8> {
    let data = pixmap.data();
    let mut out = Vec::with_capacity(data.len());
    let (chunks, _rem) = data.as_chunks::<4>();
    for &[r, g, b, a] in chunks {
        let (ur, ug, ub) = unpremultiply_pixel(r, g, b, a);
        out.extend_from_slice(&[ur, ug, ub, a]);
    }
    out
}

fn compute_raster_dims(dl: &DisplayList) -> Result<(f32, u32, u32), RasterError> {
    let scale = if dl.scale_factor.is_finite() && dl.scale_factor > 0.0 {
        dl.scale_factor.clamp(0.25, 8.0)
    } else {
        1.0
    };
    let raw_w = (dl.width.max(0.0) * scale).round();
    let raw_h = (dl.height.max(0.0) * scale).round();
    if !raw_w.is_finite() || !raw_h.is_finite() || raw_w < 1.0 || raw_h < 1.0 {
        return Err(RasterError::InvalidDimensions { width: 0, height: 0 });
    }
    let phys_w = (raw_w as u32).clamp(1, MAX_RASTER_DIM);
    let phys_h = (raw_h as u32).clamp(1, MAX_RASTER_DIM);
    Ok((scale, phys_w, phys_h))
}

fn union_opt_rect(acc: Option<Rect>, r: Rect) -> Rect {
    match acc {
        None => r,
        Some(a) => {
            let x0 = a.x.min(r.x);
            let y0 = a.y.min(r.y);
            let x1 = a.right().max(r.right());
            let y1 = a.bottom().max(r.bottom());
            Rect::new(x0, y0, (x1 - x0).max(0.0), (y1 - y0).max(0.0))
        }
    }
}

fn cmd_conservative_bounds(cmd: &DrawCmd, measurer: &FontMeasurer) -> Option<Rect> {
    match cmd {
        DrawCmd::PushClip { .. }
        | DrawCmd::PopClip
        | DrawCmd::PushEdgeFade { .. }
        | DrawCmd::PopEdgeFade
        | DrawCmd::PushOpacity { .. }
        | DrawCmd::PopOpacity => None,
        DrawCmd::Rect { x, y, w, h, .. }
        | DrawCmd::Image { x, y, w, h, .. }
        | DrawCmd::LinearGradient { x, y, w, h, .. } => Some(Rect::new(*x, *y, *w, *h)),
        DrawCmd::RoundedRect {
            x,
            y,
            w,
            h,
            border_width,
            ..
        } => {
            let pad = border_width.max(0.0);
            Some(Rect::new(x - pad, y - pad, w + pad * 2.0, h + pad * 2.0))
        }
        DrawCmd::BorderSides {
            x,
            y,
            w,
            h,
            top,
            right,
            bottom,
            left,
            ..
        } => {
            let max_bw = [*top, *right, *bottom, *left]
                .into_iter()
                .flatten()
                .map(|b| b.width.max(0.0))
                .fold(0.0_f32, f32::max);
            Some(Rect::new(x - max_bw, y - max_bw, w + max_bw * 2.0, h + max_bw * 2.0))
        }
        DrawCmd::Outline {
            x, y, w, h, outline, ..
        } => {
            let expand = outline.offset.max(0.0) + outline.width.max(0.0) + 1.0;
            Some(Rect::new(x - expand, y - expand, w + expand * 2.0, h + expand * 2.0))
        }
        DrawCmd::BoxShadow { x, y, w, h, shadow, .. } => {
            let sigma = shadow.blur.max(0.0) * 0.5;
            let blur_pad = (sigma * 3.0).ceil() + 2.0;
            let x0 = (x + shadow.offset_x - shadow.spread - blur_pad).min(*x);
            let y0 = (y + shadow.offset_y - shadow.spread - blur_pad).min(*y);
            let x1 = (x + w + shadow.offset_x + shadow.spread + blur_pad).max(x + w);
            let y1 = (y + h + shadow.offset_y + shadow.spread + blur_pad).max(y + h);
            Some(Rect::new(x0, y0, (x1 - x0).max(0.0), (y1 - y0).max(0.0)))
        }
        DrawCmd::Line {
            x1, y1, x2, y2, width, ..
        }
        | DrawCmd::StyledLine {
            x1, y1, x2, y2, width, ..
        } => {
            let pad = width.max(1.0);
            let lx = x1.min(*x2) - pad;
            let ly = y1.min(*y2) - pad;
            Some(Rect::new(
                lx,
                ly,
                (x1 - x2).abs() + pad * 2.0,
                (y1 - y2).abs() + pad * 2.0,
            ))
        }
        DrawCmd::Circle {
            cx,
            cy,
            r,
            border_width,
            ..
        } => {
            let rad = r.max(0.0) + border_width.max(0.0) + 1.0;
            Some(Rect::new(cx - rad, cy - rad, rad * 2.0, rad * 2.0))
        }
        DrawCmd::Icon {
            x,
            y,
            size,
            stroke_width,
            ..
        } => {
            let pad = size.max(0.0) * 0.5 + stroke_width.max(2.0);
            Some(Rect::new(x - pad, y - pad, size + pad * 2.0, size + pad * 2.0))
        }
        DrawCmd::Text {
            x,
            y: _,
            baseline_y,
            size,
            weight,
            family,
            italic,
            font_stack,
            letter_spacing,
            tabular_nums,
            text,
            ..
        } => {
            let ts = TextStyle {
                weight: *weight,
                family: *family,
                italic: *italic,
                font_stack,
                letter_spacing: *letter_spacing,
                tabular_nums: *tabular_nums,
            };
            let m = crate::font::TextMeasurer::metrics_styled(measurer, *size, ts);
            let tw = crate::font::TextMeasurer::measure_width_styled(measurer, text, *size, ts);
            let desc_shear = (m.descent.max(*size * 0.4) * SLANT).ceil();
            let asc_shear = (m.ascent.max(*size * 1.1) * SLANT).ceil();
            let bearing_pad = (*size * 0.35).ceil().max(4.0);
            let left_pad = desc_shear + bearing_pad;
            let right_pad = asc_shear + bearing_pad;
            let top_pad = (*size * 0.2).ceil().max(4.0);
            let bot_pad = (*size * 0.35).ceil().max(4.0);
            Some(Rect::new(
                x - left_pad,
                baseline_y - m.ascent - top_pad,
                tw + left_pad + right_pad,
                m.ascent + m.descent + top_pad + bot_pad,
            ))
        }
    }
}

fn clamp_corner_radii(w: f32, h: f32, r: Radius) -> (f32, f32, f32, f32) {
    if w <= 0.0 || h <= 0.0 {
        return (0.0, 0.0, 0.0, 0.0);
    }
    let tl = if r.tl.is_finite() && r.tl > 0.0 { r.tl } else { 0.0 };
    let tr = if r.tr.is_finite() && r.tr > 0.0 { r.tr } else { 0.0 };
    let br = if r.br.is_finite() && r.br > 0.0 { r.br } else { 0.0 };
    let bl = if r.bl.is_finite() && r.bl > 0.0 { r.bl } else { 0.0 };
    let mut factor = 1.0_f32;
    if tl + tr > 0.0 {
        factor = factor.min(w / (tl + tr));
    }
    if tr + br > 0.0 {
        factor = factor.min(h / (tr + br));
    }
    if br + bl > 0.0 {
        factor = factor.min(w / (br + bl));
    }
    if bl + tl > 0.0 {
        factor = factor.min(h / (bl + tl));
    }
    let f = factor.max(0.0);
    (tl * f, tr * f, br * f, bl * f)
}

fn physical_clip_bounds(clip: Rect, scale: f32, phys_w: u32, phys_h: u32) -> (i32, i32, i32, i32) {
    if clip.is_empty() {
        return (0, 0, 0, 0);
    }
    let x0 = (clip.x * scale).floor().clamp(0.0, phys_w as f32) as i32;
    let y0 = (clip.y * scale).floor().clamp(0.0, phys_h as f32) as i32;
    let x1 = (clip.right() * scale).ceil().clamp(0.0, phys_w as f32) as i32;
    let y1 = (clip.bottom() * scale).ceil().clamp(0.0, phys_h as f32) as i32;
    (x0, y0, x1.max(x0), y1.max(y0))
}

fn clip_covers_all(clip: Rect, scale: f32, phys_w: u32, phys_h: u32) -> bool {
    let (x0, y0, x1, y1) = physical_clip_bounds(clip, scale, phys_w, phys_h);
    x0 <= 0 && y0 <= 0 && x1 >= phys_w as i32 && y1 >= phys_h as i32
}

/// The mask of the clip in force, as large as the window: made when something is painted through it, not before.
struct ClipMask {
    rect: Rect,
    /// Whether there is one at all.
    any: bool,
    made: Option<Option<Mask>>,
    size: (f32, u32, u32),
}

impl ClipMask {
    fn set(&mut self, rect: Rect, any: bool) {
        (self.rect, self.any, self.made) = (rect, any, None);
    }

    fn get(&mut self) -> Option<&Mask> {
        if !self.any {
            return None;
        }
        let (scale, w, h) = self.size;
        self.made
            .get_or_insert_with(|| build_clip_mask(self.rect, scale, w, h))
            .as_ref()
    }
}

/// The index after the `Pop` that belongs to the layer which begins at `from`.
fn layer_end(cmds: &[DrawCmd], from: usize) -> usize {
    let mut open = 0_usize;
    for (i, cmd) in cmds.iter().enumerate().skip(from) {
        match cmd {
            DrawCmd::PushEdgeFade { .. } | DrawCmd::PushOpacity { .. } => open += 1,
            DrawCmd::PopEdgeFade | DrawCmd::PopOpacity => {
                open = open.saturating_sub(1);
                if open == 0 {
                    return i + 1;
                }
            }
            _ => {}
        }
    }
    cmds.len()
}

fn clear_box(canvas: &mut Pixmap, (x0, y0, x1, y1): (i32, i32, i32, i32), color: tiny_skia::Color) {
    let (width, color) = (canvas.width() as usize, color.premultiply().to_color_u8());
    let lines = canvas.pixels_mut().chunks_exact_mut(width.max(1));
    for line in lines.skip(y0.max(0) as usize).take((y1 - y0).max(0) as usize) {
        if let Some(part) = line.get_mut(x0.max(0) as usize..x1.max(0) as usize) {
            part.fill(color);
        }
    }
}

fn build_clip_mask(clip: Rect, scale: f32, phys_w: u32, phys_h: u32) -> Option<Mask> {
    let mut mask = Mask::new(phys_w, phys_h)?;
    if clip.is_empty() {
        return Some(mask);
    }
    if let Some(sk_rect) = SkRect::from_xywh(clip.x * scale, clip.y * scale, clip.w * scale, clip.h * scale) {
        let path = PathBuilder::from_rect(sk_rect);
        mask.fill_path(&path, FillRule::Winding, false, Transform::identity());
    }
    Some(mask)
}

// ========================================================================= RoundedRect & Icon paths

/// Build a CSS/Canvas-compatible per-corner rounded rectangle Bezier path.
pub(crate) fn build_rounded_rect_path(x: f32, y: f32, w: f32, h: f32, radius: Radius) -> Option<SkiaPath> {
    if !x.is_finite() || !y.is_finite() || !w.is_finite() || !h.is_finite() || w <= 0.0 || h <= 0.0 {
        return None;
    }
    let mut tl = if radius.tl.is_finite() { radius.tl.max(0.0) } else { 0.0 };
    let mut tr = if radius.tr.is_finite() { radius.tr.max(0.0) } else { 0.0 };
    let mut br = if radius.br.is_finite() { radius.br.max(0.0) } else { 0.0 };
    let mut bl = if radius.bl.is_finite() { radius.bl.max(0.0) } else { 0.0 };

    let mut scale = 1.0_f32;
    let top_sum = tl + tr;
    if top_sum > w && top_sum > 0.0 {
        scale = scale.min(w / top_sum);
    }
    let bot_sum = bl + br;
    if bot_sum > w && bot_sum > 0.0 {
        scale = scale.min(w / bot_sum);
    }
    let left_sum = tl + bl;
    if left_sum > h && left_sum > 0.0 {
        scale = scale.min(h / left_sum);
    }
    let right_sum = tr + br;
    if right_sum > h && right_sum > 0.0 {
        scale = scale.min(h / right_sum);
    }
    tl *= scale;
    tr *= scale;
    br *= scale;
    bl *= scale;

    let x1 = x + w;
    let y1 = y + h;
    let mut pb = PathBuilder::new();
    pb.move_to(x + tl, y);
    pb.line_to(x1 - tr, y);
    if tr > 0.0 {
        let c = tr * BEZIER_KAPPA;
        pb.cubic_to(x1 - tr + c, y, x1, y + tr - c, x1, y + tr);
    }
    pb.line_to(x1, y1 - br);
    if br > 0.0 {
        let c = br * BEZIER_KAPPA;
        pb.cubic_to(x1, y1 - br + c, x1 - br + c, y1, x1 - br, y1);
    }
    pb.line_to(x + bl, y1);
    if bl > 0.0 {
        let c = bl * BEZIER_KAPPA;
        pb.cubic_to(x + bl - c, y1, x, y1 - bl + c, x, y1 - bl);
    }
    pb.line_to(x, y + tl);
    if tl > 0.0 {
        let c = tl * BEZIER_KAPPA;
        pb.cubic_to(x, y + tl - c, x + tl - c, y, x + tl, y);
    }
    pb.close();
    pb.finish()
}

struct IconDraw<'a> {
    shape: &'a IconShape,
    x: f32,
    y: f32,
    size: f32,
    stroke_w: f32,
    rotate_deg: f32,
    color: Color,
}

struct TextDraw<'a> {
    text: &'a str,
    start_x: f32,
    baseline_y: f32,
    phys_size: f32,
    scale: f32,
    weight: FontWeight,
    family: FontFamily,
    italic: bool,
    synthesize_italic: bool,
    font_stack: &'a [String],
    letter_spacing: f32,
    tabular_nums: bool,
    underline: bool,
    strikethrough: bool,
    color: Color,
    gradient: Option<&'a TextGradient>,
    clip: (i32, i32, i32, i32),
    mask: Option<&'a Mask>,
}

// ---- Edges
fn draw_styled_segment(pixmap: &mut Pixmap, x1: f32, y1: f32, x2: f32, y2: f32, border: Border, mask: Option<&Mask>) {
    if border.width <= 0.0 || border.color.a == 0 {
        return;
    }
    let len = (x2 - x1).hypot(y2 - y1);
    if len <= 0.0 {
        return;
    }
    let mut pb = PathBuilder::new();
    pb.move_to(x1, y1);
    pb.line_to(x2, y2);
    let Some(path) = pb.finish() else {
        return;
    };
    let paint = solid_paint(border.color, true);
    let dash =
        border_dash_pattern(border.style, border.width, len).and_then(|(arr, phase)| StrokeDash::new(arr, phase));
    let stroke = Stroke {
        width: border.width.max(0.5),
        line_cap: LineCap::Butt,
        line_join: LineJoin::Miter,
        dash,
        ..Stroke::default()
    };
    pixmap.stroke_path(&path, &paint, &stroke, Transform::identity(), mask);
}

#[allow(clippy::too_many_arguments)]
fn draw_border_sides(
    pixmap: &mut Pixmap,
    x: f32,
    y: f32,
    w: f32,
    h: f32,
    radius: Radius,
    sides: [Option<Border>; 4], // top, right, bottom, left
    scale: f32,
    mask: Option<&Mask>,
) {
    if w <= 0.0 || h <= 0.0 {
        return;
    }
    let px = x * scale;
    let py = y * scale;
    let pw = w * scale;
    let ph = h * scale;
    let (tl, tr, br, bl) = clamp_corner_radii(
        pw,
        ph,
        Radius {
            tl: radius.tl * scale,
            tr: radius.tr * scale,
            br: radius.br * scale,
            bl: radius.bl * scale,
        },
    );
    if let Some(b) = sides[0] {
        let bw = b.width * scale;
        draw_styled_segment(
            pixmap,
            px + tl,
            py + bw * 0.5,
            px + pw - tr,
            py + bw * 0.5,
            Border::styled(bw, b.color, b.style),
            mask,
        );
    }
    if let Some(b) = sides[1] {
        let bw = b.width * scale;
        draw_styled_segment(
            pixmap,
            px + pw - bw * 0.5,
            py + tr,
            px + pw - bw * 0.5,
            py + ph - br,
            Border::styled(bw, b.color, b.style),
            mask,
        );
    }
    if let Some(b) = sides[2] {
        let bw = b.width * scale;
        draw_styled_segment(
            pixmap,
            px + bl,
            py + ph - bw * 0.5,
            px + pw - br,
            py + ph - bw * 0.5,
            Border::styled(bw, b.color, b.style),
            mask,
        );
    }
    if let Some(b) = sides[3] {
        let bw = b.width * scale;
        draw_styled_segment(
            pixmap,
            px + bw * 0.5,
            py + tl,
            px + bw * 0.5,
            py + ph - bl,
            Border::styled(bw, b.color, b.style),
            mask,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn draw_outline(
    pixmap: &mut Pixmap,
    x: f32,
    y: f32,
    w: f32,
    h: f32,
    radius: Radius,
    outline: Outline,
    scale: f32,
    mask: Option<&Mask>,
) {
    if w <= 0.0 || h <= 0.0 || outline.width <= 0.0 || outline.color.a == 0 {
        return;
    }
    let ow = (outline.width * scale).max(0.5);
    let off = outline.offset * scale;
    let expand = off + ow * 0.5;
    let ox = x * scale - expand;
    let oy = y * scale - expand;
    let ow_box = (w * scale + expand * 2.0).max(0.0);
    let oh_box = (h * scale + expand * 2.0).max(0.0);
    if ow_box <= 0.0 || oh_box <= 0.0 {
        return;
    }
    let out_rad = Radius {
        tl: (radius.tl * scale + expand).max(0.0),
        tr: (radius.tr * scale + expand).max(0.0),
        br: (radius.br * scale + expand).max(0.0),
        bl: (radius.bl * scale + expand).max(0.0),
    };
    let Some(path) = build_rounded_rect_path(ox, oy, ow_box, oh_box, out_rad) else {
        return;
    };
    let paint = solid_paint(outline.color, true);
    let dash = border_dash_pattern(outline.style, ow, 2.0 * (ow_box + oh_box))
        .and_then(|(arr, phase)| StrokeDash::new(arr, phase));
    let stroke = Stroke {
        width: ow,
        line_cap: LineCap::Butt,
        line_join: LineJoin::Miter,
        dash,
        ..Stroke::default()
    };
    pixmap.stroke_path(&path, &paint, &stroke, Transform::identity(), mask);
}

// ---- Effects
#[allow(clippy::too_many_arguments)]
fn draw_linear_gradient(
    pixmap: &mut Pixmap,
    x: f32,
    y: f32,
    w: f32,
    h: f32,
    radius: Radius,
    gradient: &LinearGradient,
    scale: f32,
    mask: Option<&Mask>,
) {
    if w <= 0.0 || h <= 0.0 || gradient.stops.is_empty() {
        return;
    }
    let px = x * scale;
    let py = y * scale;
    let pw = w * scale;
    let ph = h * scale;
    let (p0, p1) = css_linear_gradient_points(px, py, pw, ph, gradient.angle_deg);
    let start = Point::from_xy(p0.0, p0.1);
    let end = Point::from_xy(p1.0, p1.1);
    let mut norm_stops = gradient.stops.clone();
    normalize_gradient_stops(&mut norm_stops);
    let mut stops: Vec<SkiaGradStop> = norm_stops
        .iter()
        .map(|s| SkiaGradStop::new(s.offset, skia_color(s.color)))
        .collect();
    if stops.len() == 1
        && let Some(only) = norm_stops.first()
    {
        stops.push(SkiaGradStop::new(1.0, skia_color(only.color)));
    }
    let Some(shader) = SkiaLinearGrad::new(start, end, stops, SpreadMode::Pad, Transform::identity()) else {
        return;
    };
    let scaled_r = Radius {
        tl: radius.tl * scale,
        tr: radius.tr * scale,
        br: radius.br * scale,
        bl: radius.bl * scale,
    };
    if let Some(path) = build_rounded_rect_path(px, py, pw, ph, scaled_r) {
        let paint = Paint {
            shader,
            anti_alias: true,
            ..Paint::default()
        };
        pixmap.fill_path(&path, &paint, FillRule::Winding, Transform::identity(), mask);
    }
}

#[allow(clippy::too_many_arguments)]
fn draw_box_shadow(
    pixmap: &mut Pixmap,
    x: f32,
    y: f32,
    w: f32,
    h: f32,
    radius: Radius,
    shadow: BoxShadow,
    scale: f32,
    mask: Option<&Mask>,
) {
    if w <= 0.0 || h <= 0.0 || shadow.color.a == 0 {
        return;
    }
    let ox = if shadow.offset_x.is_finite() {
        shadow.offset_x * scale
    } else {
        0.0
    };
    let oy = if shadow.offset_y.is_finite() {
        shadow.offset_y * scale
    } else {
        0.0
    };
    let blur = if shadow.blur.is_finite() {
        shadow.blur.max(0.0) * scale
    } else {
        0.0
    };
    let spread = if shadow.spread.is_finite() {
        shadow.spread * scale
    } else {
        0.0
    };

    let sx = x * scale + ox - spread;
    let sy = y * scale + oy - spread;
    let sw = w * scale + spread * 2.0;
    let sh = h * scale + spread * 2.0;
    if sw <= 0.0 || sh <= 0.0 {
        return;
    }

    let sigma = blur * 0.5;
    let pad = if sigma > 0.05 { (sigma * 3.0).ceil() + 2.0 } else { 2.0 };
    let bx0 = (sx - pad).floor().max(0.0) as i32;
    let by0 = (sy - pad).floor().max(0.0) as i32;
    let bx1 = (sx + sw + pad).ceil().min(pixmap.width() as f32) as i32;
    let by1 = (sy + sh + pad).ceil().min(pixmap.height() as f32) as i32;
    if bx0 >= bx1 || by0 >= by1 {
        return;
    }
    let bw = (bx1 - bx0) as u32;
    let bh = (by1 - by0) as u32;
    let Some(mut tmp) = Pixmap::new(bw, bh) else {
        return;
    };
    let s_rad = Radius {
        tl: (radius.tl * scale + spread).max(0.0),
        tr: (radius.tr * scale + spread).max(0.0),
        br: (radius.br * scale + spread).max(0.0),
        bl: (radius.bl * scale + spread).max(0.0),
    };
    if let Some(sp) = build_rounded_rect_path(sx - bx0 as f32, sy - by0 as f32, sw, sh, s_rad) {
        tmp.fill_path(
            &sp,
            &solid_paint(Color::WHITE, true),
            FillRule::Winding,
            Transform::identity(),
            None,
        );
    }

    let mut alpha_buf: Vec<u8> = tmp.pixels().iter().map(|p| p.alpha()).collect();
    blur_alpha_separable(&mut alpha_buf, bw as usize, bh as usize, sigma);

    // Mask out the element's interior rounded rect so non-inset shadow never bleeds inside.
    let mut interior = Pixmap::new(bw, bh);
    if let Some(ref mut ip) = interior {
        let e_rad = Radius {
            tl: radius.tl * scale,
            tr: radius.tr * scale,
            br: radius.br * scale,
            bl: radius.bl * scale,
        };
        if let Some(ep) = build_rounded_rect_path(
            x * scale - bx0 as f32,
            y * scale - by0 as f32,
            w * scale,
            h * scale,
            e_rad,
        ) {
            ip.fill_path(
                &ep,
                &solid_paint(Color::WHITE, true),
                FillRule::Winding,
                Transform::identity(),
                None,
            );
        }
    }

    let img_w = pixmap.width() as usize;
    let mask_data = mask.map(|m| m.data());
    let pixels = pixmap.pixels_mut();
    for row in 0..bh as usize {
        let py = by0 as usize + row;
        let p_row_off = py.saturating_mul(img_w);
        let l_row_off = row.saturating_mul(bw as usize);
        for col in 0..bw as usize {
            let px = bx0 as usize + col;
            let li = l_row_off.saturating_add(col);
            let Some(&sa) = alpha_buf.get(li) else {
                continue;
            };
            if sa == 0 {
                continue;
            }
            let int_a = interior
                .as_ref()
                .and_then(|ip| ip.pixels().get(li))
                .map(|p| p.alpha())
                .unwrap_or(0);
            let outside_factor = 255_u64.saturating_sub(u64::from(int_a));
            if outside_factor == 0 {
                continue;
            }
            let m_a = mask_data
                .and_then(|d| d.get(p_row_off.saturating_add(px)))
                .copied()
                .unwrap_or(255);
            let combined_a = ((u64::from(sa) * u64::from(shadow.color.a) * outside_factor * u64::from(m_a))
                + 127 * 255 * 255)
                / (255 * 255 * 255);
            if combined_a == 0 {
                continue;
            }
            if let Some(dst) = pixels.get_mut(p_row_off.saturating_add(px)) {
                *dst = blend_glyph_pixel(*dst, shadow.color, combined_a.min(255) as u8);
            }
        }
    }
}

// ---- Images
#[allow(clippy::too_many_arguments)]
fn draw_image(
    pixmap: &mut Pixmap,
    (width, height, rgba): (u32, u32, &[u8]),
    x: f32,
    y: f32,
    w: f32,
    h: f32,
    fit: ImageFit,
    radius: Radius,
    scale: f32,
    outer_mask: Option<&Mask>,
) {
    if w <= 0.0 || h <= 0.0 || width == 0 || height == 0 {
        return;
    }
    let dx0 = x * scale;
    let dy0 = y * scale;
    let dw_box = w * scale;
    let dh_box = h * scale;
    let iw = width as f32;
    let ih = height as f32;

    let (draw_x, draw_y, draw_w, draw_h, src_x, src_y, src_w, src_h) = match fit {
        ImageFit::Fill => (dx0, dy0, dw_box, dh_box, 0.0, 0.0, iw, ih),
        ImageFit::Contain | ImageFit::ScaleDown => {
            let mut s = (dw_box / iw).min(dh_box / ih);
            if fit == ImageFit::ScaleDown {
                s = s.min(1.0);
            }
            let rw = iw * s;
            let rh = ih * s;
            (
                dx0 + (dw_box - rw) * 0.5,
                dy0 + (dh_box - rh) * 0.5,
                rw,
                rh,
                0.0,
                0.0,
                iw,
                ih,
            )
        }
        ImageFit::Cover => {
            let s = (dw_box / iw).max(dh_box / ih);
            let sw = dw_box / s;
            let sh = dh_box / s;
            (dx0, dy0, dw_box, dh_box, (iw - sw) * 0.5, (ih - sh) * 0.5, sw, sh)
        }
    };
    if draw_w <= 0.0 || draw_h <= 0.0 || src_w <= 0.0 || src_h <= 0.0 {
        return;
    }

    let pw = pixmap.width() as usize;
    let ph = pixmap.height() as usize;
    let px0 = draw_x.floor().clamp(0.0, pw as f32) as usize;
    let py0 = draw_y.floor().clamp(0.0, ph as f32) as usize;
    let px1 = (draw_x + draw_w).ceil().clamp(0.0, pw as f32) as usize;
    let py1 = (draw_y + draw_h).ceil().clamp(0.0, ph as f32) as usize;
    if px0 >= px1 || py0 >= py1 {
        return;
    }

    let scaled_r = Radius {
        tl: radius.tl * scale,
        tr: radius.tr * scale,
        br: radius.br * scale,
        bl: radius.bl * scale,
    };
    let rad_mask = if !scaled_r.is_zero()
        && let Some(mut m) = Mask::new(pixmap.width(), pixmap.height())
        && let Some(p) = build_rounded_rect_path(dx0, dy0, dw_box, dh_box, scaled_r)
    {
        m.fill_path(&p, FillRule::Winding, true, Transform::identity());
        Some(m)
    } else {
        None
    };

    let outer_d = outer_mask.map(|m| m.data());
    let rad_d = rad_mask.as_ref().map(|m| m.data());
    let pixels = pixmap.pixels_mut();
    for py in py0..py1 {
        let v = ((py as f32 + 0.5 - draw_y) / draw_h).clamp(0.0, 1.0);
        let sy = (src_y + v * src_h - 0.5).clamp(0.0, (height.saturating_sub(1)) as f32);
        let sy0 = sy.floor() as usize;
        let row_off = py.saturating_mul(pw);
        for px in px0..px1 {
            let u = ((px as f32 + 0.5 - draw_x) / draw_w).clamp(0.0, 1.0);
            let sx = (src_x + u * src_w - 0.5).clamp(0.0, (width.saturating_sub(1)) as f32);
            let sx0 = sx.floor() as usize;
            let idx = (sy0.saturating_mul(width as usize).saturating_add(sx0)).saturating_mul(4);
            let (Some(&r), Some(&g), Some(&b), Some(&a)) =
                (rgba.get(idx), rgba.get(idx + 1), rgba.get(idx + 2), rgba.get(idx + 3))
            else {
                continue;
            };
            if a == 0 {
                continue;
            }
            let p_idx = row_off.saturating_add(px);
            let om = outer_d.and_then(|d| d.get(p_idx)).copied().unwrap_or(255);
            let rm = rad_d.and_then(|d| d.get(p_idx)).copied().unwrap_or(255);
            let eff_a = ((u32::from(a) * u32::from(om) * u32::from(rm) + 127 * 255) / (255 * 255)).min(255) as u8;
            if eff_a == 0 {
                continue;
            }
            if let Some(dst) = pixels.get_mut(p_idx) {
                *dst = blend_glyph_pixel(*dst, Color::rgba(r, g, b, eff_a), eff_a);
            }
        }
    }
}

fn draw_icon(pixmap: &mut Pixmap, args: IconDraw<'_>, mask: Option<&Mask>) {
    let x = args.x;
    let y = args.y;
    let size = args.size;
    if !size.is_finite() || size <= 0.0 || args.color.a == 0 {
        return;
    }
    let s = size / 24.0;
    let mut tf = Transform::from_translate(-12.0, -12.0);
    if args.rotate_deg.is_finite() && args.rotate_deg != 0.0 {
        tf = tf.post_rotate(args.rotate_deg);
    }
    tf = tf.post_translate(12.0, 12.0).post_scale(s, s).post_translate(x, y);

    let stroke = Stroke {
        width: if args.stroke_w.is_finite() && args.stroke_w > 0.0 {
            args.stroke_w
        } else {
            1.5
        },
        line_cap: LineCap::Round,
        line_join: LineJoin::Round,
        ..Stroke::default()
    };

    for p in &args.shape.paths {
        if p.d.is_empty() {
            continue;
        }
        let op = if p.opacity.is_finite() {
            p.opacity.clamp(0.0, 1.0)
        } else {
            1.0
        };
        if op <= 0.0 {
            continue;
        }
        let Some(path) = parse_svg_path(&p.d) else {
            continue;
        };
        let col = Color::rgba(
            args.color.r,
            args.color.g,
            args.color.b,
            (args.color.a as f32 * op).round().clamp(0.0, 255.0) as u8,
        );
        let paint = solid_paint(col, true);
        if p.fill {
            let rule = if p.even_odd {
                FillRule::EvenOdd
            } else {
                FillRule::Winding
            };
            pixmap.fill_path(&path, &paint, rule, tf, mask);
        }
        if p.stroke {
            pixmap.stroke_path(&path, &paint, &stroke, tf, mask);
        }
    }
}
