//! Regression and fuzz tests covering edges, gradients, shadows, fades, and icon paths.

#[path = "support/fonts.rs"]
#[allow(dead_code)]
mod fonts;

use funga_mycena::color::Color;
use funga_mycena::font::{FontBundle, FontMeasurer, TextMeasurer, TextStyle};
use funga_mycena::layout::{LayoutExtras, LayoutInput, layout_with_extras};
use funga_mycena::proto::{
    Border, BorderStyle, BoxShadow, DisplayList, DrawCmd, EdgeFade, Edges, FontFamily, FontWeight, GradientStop,
    IconPath, IconShape, ImageFit, LinearGradient, Outline, Radius, Rect, ScrollAxis, SignedEdges, TextOverflow,
    UntrustedViewPayload, ViewBounds, ViewNode,
};
use funga_mycena::raster::{CpuRasterizer, RasterImage};
use funga_mycena::verify::visible_by_id;
use funga_mycena::view::{column, empty, plugin_slot, rich_text, row, scroll, span, text};
use funga_stroma::Codec;
use std::collections::BTreeMap;

type TestRes = Result<(), String>;

fn load_bundle() -> Result<FontBundle, String> {
    Ok(fonts::load_test_fonts())
}

fn run_layout(
    root: &ViewNode,
    measurer: &dyn TextMeasurer,
    w: f32,
    h: f32,
    bg: Color,
    scale_factor: f32,
    scroll_xy: Option<&BTreeMap<String, (f32, f32)>>,
) -> funga_mycena::layout::LayoutOutput {
    let scrolls = BTreeMap::new();
    let children = BTreeMap::new();
    let extras = LayoutExtras::new().with_scroll_xy(scroll_xy);
    layout_with_extras(
        &LayoutInput {
            root,
            viewport_w: w,
            viewport_h: h,
            scale_factor,
            bg,
            frame_seq: 1,
            last_input_seq: 0,
            last_input_ts_ns: 0,
            hovered_id: None,
            focused_id: None,
            caret: None,
            scroll_offsets: &scrolls,
            child_views: &children,
            measurer,
            untrusted_bounds: ViewBounds::untrusted(),
        },
        &extras,
    )
}

fn count_non_bg_outside(img: &RasterImage, bg: Color, clip: (u32, u32, u32, u32)) -> usize {
    let (cx0, cy0, cx1, cy1) = clip;
    let mut bad = 0_usize;
    for y in 0..img.height {
        for x in 0..img.width {
            if x >= cx0 && x < cx1 && y >= cy0 && y < cy1 {
                continue;
            }
            if let Some(p) = img.pixel(x, y)
                && p != bg
            {
                bad += 1;
            }
        }
    }
    bad
}

// =========================================================================: Clipping

#[test]
fn must_fix_1_host_underline_and_strikethrough_are_clipped() -> TestRes {
    let bundle = load_bundle()?;
    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let mut raster = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let bg = Color::rgb(16, 18, 17);

    let root = row([text("underlined text that is much longer than forty pixels")
        .size(16.0)
        .color(Color::rgb(255, 80, 80))
        .underline(true)
        .strikethrough(true)
        .overflow(TextOverflow::Clip)])
    .width(40.0)
    .clip(true);

    let out = run_layout(&root.root, &measurer, 300.0, 40.0, bg, 1.0, None);
    let img = raster.render(&out.display_list).map_err(|e| e.to_string())?;
    let leaked = count_non_bg_outside(&img, bg, (0, 0, 40, 40));
    assert_eq!(leaked, 0, "expected 0 pixels outside 40px host clip, got {leaked}");
    Ok(())
}

#[test]
fn must_fix_1_foreign_plugin_underline_is_clipped_to_slot() -> TestRes {
    let bundle = load_bundle()?;
    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let mut raster = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let bg = Color::rgb(16, 18, 17);

    let evil_view = text("aaaaaaaaaaaa")
        .size(16.0)
        .color(Color::rgb(255, 0, 200))
        .letter_spacing(200.0)
        .underline(true)
        .strikethrough(true)
        .overflow(TextOverflow::Clip);
    let slot = plugin_slot("evil", Some(UntrustedViewPayload::new(evil_view.to_bytes()))).max_height(100.0);
    let root = row([slot]).width(120.0).clip(true);

    let out = run_layout(&root.root, &measurer, 360.0, 140.0, bg, 1.0, None);
    let img = raster.render(&out.display_list).map_err(|e| e.to_string())?;
    let mut leaked_plugin = 0_usize;
    for y in 0..img.height {
        for x in 120..img.width {
            if let Some(p) = img.pixel(x, y)
                && p != bg
            {
                leaked_plugin += 1;
            }
        }
    }
    assert_eq!(
        leaked_plugin, 0,
        "foreign plugin leaked {leaked_plugin} pixels right of 120px slot"
    );
    Ok(())
}

#[test]
fn must_fix_1_all_draw_cmds_obey_clip_native() -> TestRes {
    let bundle = load_bundle()?;
    let mut raster = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let bg = Color::rgb(12, 14, 16);

    // 4x4 opaque cyan image
    let mut img_rgba = Vec::with_capacity(4 * 4 * 4);
    for _ in 0..16 {
        img_rgba.extend_from_slice(&[0, 240, 220, 255]);
    }
    raster
        .register_image_rgba("clip_test_img", 4, 4, img_rgba)
        .map_err(|e| e.to_string())?;

    let clip = Rect::new(60.0, 40.0, 100.0, 80.0);
    let fg = Color::rgb(255, 110, 60);
    let dl = DisplayList {
        has_overlay: false,
        frame_seq: 1,
        last_input_seq: 0,
        last_input_ts_ns: 0,
        width: 220.0,
        height: 160.0,
        scale_factor: 1.0,
        bg,
        cmds: vec![
            DrawCmd::PushClip {
                x: clip.x,
                y: clip.y,
                w: clip.w,
                h: clip.h,
            },
            DrawCmd::Rect {
                x: 10.0,
                y: 10.0,
                w: 200.0,
                h: 140.0,
                fill: Color::rgb(30, 60, 120),
            },
            DrawCmd::RoundedRect {
                x: 20.0,
                y: 15.0,
                w: 180.0,
                h: 130.0,
                radius: Radius::all(12.0),
                fill: Color::rgb(50, 90, 40),
                border_width: 4.0,
                border_color: fg,
            },
            DrawCmd::BorderSides {
                x: 30.0,
                y: 20.0,
                w: 160.0,
                h: 120.0,
                radius: Radius::ZERO,
                top: Some(Border::styled(4.0, fg, BorderStyle::Dashed)),
                right: Some(Border::styled(4.0, fg, BorderStyle::Dotted)),
                bottom: Some(Border::styled(4.0, fg, BorderStyle::Solid)),
                left: Some(Border::styled(4.0, fg, BorderStyle::Dashed)),
            },
            DrawCmd::Outline {
                x: 55.0,
                y: 35.0,
                w: 110.0,
                h: 90.0,
                radius: Radius::all(4.0),
                outline: Outline {
                    width: 6.0,
                    offset: 4.0,
                    color: Color::rgb(255, 220, 40),
                    style: BorderStyle::Dashed,
                },
            },
            DrawCmd::BoxShadow {
                x: 50.0,
                y: 30.0,
                w: 120.0,
                h: 100.0,
                radius: Radius::all(8.0),
                shadow: BoxShadow {
                    offset_x: 0.0,
                    offset_y: 0.0,
                    blur: 24.0,
                    spread: 12.0,
                    color: Color::rgba(255, 0, 120, 220),
                },
            },
            DrawCmd::LinearGradient {
                x: 15.0,
                y: 15.0,
                w: 190.0,
                h: 130.0,
                radius: Radius::all(6.0),
                gradient: LinearGradient::new(
                    90.0,
                    vec![
                        GradientStop::new(0.0, Color::rgba(240, 40, 40, 180)),
                        GradientStop::new(1.0, Color::rgba(40, 80, 240, 180)),
                    ],
                ),
            },
            DrawCmd::Line {
                x1: 0.0,
                y1: 0.0,
                x2: 220.0,
                y2: 160.0,
                width: 4.0,
                color: fg,
            },
            DrawCmd::StyledLine {
                x1: 0.0,
                y1: 160.0,
                x2: 220.0,
                y2: 0.0,
                width: 4.0,
                color: Color::rgb(80, 255, 100),
                style: BorderStyle::Dashed,
            },
            DrawCmd::Circle {
                cx: 60.0,
                cy: 40.0,
                r: 35.0,
                fill: Color::rgba(255, 255, 0, 200),
                border_width: 3.0,
                border_color: fg,
            },
            DrawCmd::Icon {
                x: 140.0,
                y: 95.0,
                size: 50.0,
                shape: IconShape::stroke(vec!["M0 0L24 24M24 0L0 24".to_owned()]).with_stroke_width(3.0),
                stroke_width: 3.0,
                rotate_deg: 25.0,
                color: Color::rgb(255, 120, 255),
            },
            DrawCmd::Image {
                x: 40.0,
                y: 25.0,
                w: 150.0,
                h: 110.0,
                image_id: "clip_test_img".to_owned(),
                fit: ImageFit::Fill,
                radius: Radius::all(4.0),
            },
            DrawCmd::PushEdgeFade {
                x: 20.0,
                y: 20.0,
                w: 180.0,
                h: 120.0,
                fade: EdgeFade {
                    top: 12.0,
                    right: 12.0,
                    bottom: 12.0,
                    left: 12.0,
                    solid_fraction: 0.0,
                },
            },
            DrawCmd::Rect {
                x: 10.0,
                y: 10.0,
                w: 200.0,
                h: 140.0,
                fill: Color::rgba(255, 255, 255, 100),
            },
            DrawCmd::PopEdgeFade,
            DrawCmd::Text {
                x: 20.0,
                y: 60.0,
                baseline_y: 80.0,
                size: 24.0,
                weight: FontWeight::Bold,
                family: FontFamily::Sans,
                color: Color::rgb(255, 255, 255),
                text: "jfgÉ clipped underline & strike".to_owned(),
                italic: true,
                synthesize_italic: true,
                font_stack: Vec::new(),
                letter_spacing: 6.0,
                tabular_nums: true,
                underline: true,
                strikethrough: true,
                gradient: None,
            },
            DrawCmd::PopClip,
        ],
        semantics: Vec::new(),
        hit_boxes: Vec::new(),
        scroll_metrics: Vec::new(),
        focused_input_rect: None,
        cursor: Default::default(),
    };

    let img = raster.render(&dl).map_err(|e| e.to_string())?;
    let leaked = count_non_bg_outside(&img, bg, (60, 40, 160, 120));
    assert_eq!(
        leaked, 0,
        "expected 0 pixels outside clip across all DrawCmds, got {leaked}"
    );
    // Confirm interior actually received paint.
    assert!(
        img.pixel(100, 80).is_some_and(|p| p != bg),
        "interior should not remain bg"
    );
    Ok(())
}

// =========================================================================: Margins

#[test]
fn should_fix_2_margins_participate_in_flex_flow() -> TestRes {
    let bundle = load_bundle()?;
    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let bg = Color::rgb(0, 0, 0);

    // Row with gap 6 and three 20px squares, 2nd and 3rd with marginLeft: -8 -> x = [0, 18, 36]
    let r = row([
        empty().id("sq0").width(20.0).height(20.0),
        empty()
            .id("sq1")
            .width(20.0)
            .height(20.0)
            .margin(SignedEdges::trbl(0.0, 0.0, 0.0, -8.0)),
        empty()
            .id("sq2")
            .width(20.0)
            .height(20.0)
            .margin(SignedEdges::trbl(0.0, 0.0, 0.0, -8.0)),
    ])
    .gap(6.0);
    let out = run_layout(&r.root, &measurer, 200.0, 100.0, bg, 1.0, None);
    let x0 = visible_by_id(&out.display_list, "sq0").ok_or("sq0 missing")?.rect.x;
    let x1 = visible_by_id(&out.display_list, "sq1").ok_or("sq1 missing")?.rect.x;
    let x2 = visible_by_id(&out.display_list, "sq2").ok_or("sq2 missing")?.rect.x;
    assert_eq!((x0, x1, x2), (0.0, 18.0, 36.0));

    // marginHorizontal: -13 in a column with 60px content box (x=20..80) -> x=7, w=86
    let c = column([empty().id("bleed").height(20.0).margin(SignedEdges::xy(-13.0, 0.0))])
        .width(100.0)
        .padding(Edges::all(20.0));
    let out2 = run_layout(&c.root, &measurer, 100.0, 100.0, bg, 1.0, None);
    let bleed = visible_by_id(&out2.display_list, "bleed").ok_or("bleed missing")?;
    assert_eq!((bleed.rect.x, bleed.rect.w), (7.0, 86.0));

    // Positive margins reserve space between siblings and in parent cross-axis.
    let pos_r = row([
        empty()
            .id("p0")
            .width(20.0)
            .height(10.0)
            .margin(SignedEdges::xy(5.0, 0.0)),
        empty().id("p1").width(20.0).height(10.0),
    ])
    .gap(4.0);
    let out3 = run_layout(&pos_r.root, &measurer, 200.0, 100.0, bg, 1.0, None);
    let p0 = visible_by_id(&out3.display_list, "p0").ok_or("p0 missing")?;
    let p1 = visible_by_id(&out3.display_list, "p1").ok_or("p1 missing")?;
    assert_eq!((p0.rect.x, p1.rect.x), (5.0, 34.0));
    Ok(())
}

// =========================================================================: Unbounded shares

#[test]
fn should_fix_3_share_of_unbounded_scroll_axis_is_auto() -> TestRes {
    let bundle = load_bundle()?;
    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let bg = Color::rgb(0, 0, 0);

    let y_scroll = scroll(
        ScrollAxis::Y,
        "sy",
        column([
            empty().id("half").height_share(0.5),
            text("hello").id("after").size(14.0),
        ])
        .gap(0.0),
    )
    .height(300.0)
    .width(200.0);
    let out_y = run_layout(&y_scroll.root, &measurer, 400.0, 400.0, bg, 1.0, None);
    let info_y = out_y.scroll_boxes.get("sy").ok_or("missing sy")?;
    assert!(
        info_y.content_height < 100.0 && info_y.max_scroll_y == 0.0,
        "expected indefinite height_share=auto (0), got content_height={}, max_sy={}",
        info_y.content_height,
        info_y.max_scroll_y
    );
    let after = visible_by_id(&out_y.display_list, "after").ok_or("after missing")?;
    assert_eq!(after.rect.y, 0.0, "text should sit at y=0 when half-share is auto");

    let x_scroll = scroll(
        ScrollAxis::X,
        "sx",
        row([empty().id("xhalf").width_share(0.5), text("hi").id("xafter").size(14.0)]).gap(0.0),
    )
    .width(300.0)
    .height(100.0);
    let out_x = run_layout(&x_scroll.root, &measurer, 400.0, 400.0, bg, 1.0, None);
    let info_x = out_x.scroll_boxes.get("sx").ok_or("missing sx")?;
    assert!(
        info_x.content_width < 100.0 && info_x.max_scroll_x == 0.0,
        "expected indefinite width_share=auto (0), got content_width={}, max_sx={}",
        info_x.content_width,
        info_x.max_scroll_x
    );

    // Definite container inside Y scroll DOES resolve height_share.
    let def_y = scroll(
        ScrollAxis::Y,
        "def",
        column([empty().id("dhalf").height_share(0.5)]).height(200.0),
    )
    .height(300.0)
    .width(200.0);
    let out_def = run_layout(&def_y.root, &measurer, 400.0, 400.0, bg, 1.0, None);
    let dhalf = visible_by_id(&out_def.display_list, "dhalf").ok_or("dhalf missing")?;
    assert_eq!(dhalf.rect.h, 100.0);
    Ok(())
}

// =========================================================================: Gradient stops

#[test]
fn should_fix_4_gradient_stops_normalized_css_order() -> TestRes {
    let g = LinearGradient::new(
        90.0,
        vec![
            GradientStop::new(0.8, Color::rgb(255, 0, 0)),
            GradientStop::new(0.2, Color::rgb(0, 0, 255)),
        ],
    );
    assert_eq!(g.stops.first().map(|s| s.offset), Some(0.8));
    assert_eq!(g.stops.get(1).map(|s| s.offset), Some(0.8));

    let bundle = load_bundle()?;
    let mut raster = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let bg = Color::rgb(0, 0, 0);
    let dl = DisplayList {
        has_overlay: false,
        frame_seq: 1,
        last_input_seq: 0,
        last_input_ts_ns: 0,
        width: 100.0,
        height: 20.0,
        scale_factor: 1.0,
        bg,
        cmds: vec![DrawCmd::LinearGradient {
            x: 0.0,
            y: 0.0,
            w: 100.0,
            h: 20.0,
            radius: Radius::ZERO,
            // Bypass constructor to prove rasterizer normalizes too.
            gradient: LinearGradient {
                angle_deg: 90.0,
                stops: vec![
                    GradientStop::new(0.8, Color::rgb(255, 0, 0)),
                    GradientStop::new(0.2, Color::rgb(0, 0, 255)),
                ]
                .try_into()
                .map_err(|e: funga_mycena::BoundedDecodeError| e.to_string())?,
            },
        }],
        semantics: Vec::new(),
        hit_boxes: Vec::new(),
        scroll_metrics: Vec::new(),
        focused_input_rect: None,
        cursor: Default::default(),
    };
    let img = raster.render(&dl).map_err(|e| e.to_string())?;
    let p_mid = img.pixel(50, 10).ok_or("missing p_mid")?;
    let p_end = img.pixel(90, 10).ok_or("missing p_end")?;
    assert_eq!((p_mid.r, p_mid.g, p_mid.b), (255, 0, 0));
    assert_eq!((p_end.r, p_end.g, p_end.b), (0, 0, 255));
    Ok(())
}

// =========================================================================: Measure cache & reporting

#[test]
fn should_fix_5_measure_cache_completes_1000x11_and_reports_depth_cut() -> TestRes {
    let bundle = load_bundle()?;
    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let bg = Color::rgb(0, 0, 0);

    let mut rows = Vec::with_capacity(1_000);
    for i in 0..1_000 {
        let mut node = empty().id(format!("item-{i}")).height(2.0).width(10.0);
        for _ in 0..10 {
            node = column([node]).gap(0.0);
        }
        rows.push(node);
    }
    let root = column(rows).gap(0.0);
    let out = run_layout(&root.root, &measurer, 400.0, 4_000.0, bg, 1.0, None);
    assert_eq!(
        out.measures_dropped, 0,
        "measure cache should avoid dropping any measures"
    );
    assert!(
        visible_by_id(&out.display_list, "item-999").is_some(),
        "last item in 1,000x11 tree must not disappear"
    );

    // Depth > MAX_LAYOUT_DEPTH (96) reports measures_dropped > 0.
    let mut deep = empty().width(10.0).height(10.0);
    for _ in 0..105 {
        deep = column([deep]);
    }
    let out_deep = run_layout(&deep.root, &measurer, 100.0, 100.0, bg, 1.0, None);
    assert!(
        out_deep.measures_dropped > 0,
        "depth-truncated measure must be reported in LayoutOutput.measures_dropped"
    );
    Ok(())
}

// ========================================================================= Note 6: render_dirty

#[test]
fn render_dirty_handles_image_reregister_and_large_synth_italic() -> TestRes {
    let bundle = load_bundle()?;
    let mut raster = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let bg = Color::rgb(20, 22, 24);

    let solid = |r: u8, g: u8, b: u8| -> Vec<u8> { (0..16).flat_map(|_| [r, g, b, 255]).collect() };
    raster
        .register_image_rgba("avatar", 4, 4, solid(255, 0, 0))
        .map_err(|e| e.to_string())?;
    let dl = DisplayList {
        has_overlay: false,
        frame_seq: 1,
        last_input_seq: 0,
        last_input_ts_ns: 0,
        width: 240.0,
        height: 120.0,
        scale_factor: 1.0,
        bg,
        cmds: vec![
            DrawCmd::Image {
                x: 10.0,
                y: 10.0,
                w: 40.0,
                h: 40.0,
                image_id: "avatar".to_owned(),
                fit: ImageFit::Fill,
                radius: Radius::ZERO,
            },
            DrawCmd::Text {
                x: 80.0,
                y: 30.0,
                baseline_y: 66.0,
                size: 32.0,
                weight: FontWeight::Bold,
                family: FontFamily::Sans,
                color: Color::rgb(240, 245, 250),
                text: "jfgÉqy".to_owned(),
                italic: true,
                synthesize_italic: true,
                font_stack: Vec::new(),
                letter_spacing: 0.0,
                tabular_nums: false,
                underline: true,
                strikethrough: true,
                gradient: None,
            },
        ],
        semantics: Vec::new(),
        hit_boxes: Vec::new(),
        scroll_metrics: Vec::new(),
        focused_input_rect: None,
        cursor: Default::default(),
    };

    let mut target = raster.render(&dl).map_err(|e| e.to_string())?;
    assert_eq!(target.pixel(20, 20), Some(Color::rgb(255, 0, 0)));

    // Re-register under same id -> render_dirty must redraw!
    raster
        .register_image_rgba("avatar", 4, 4, solid(0, 200, 80))
        .map_err(|e| e.to_string())?;
    let dirty = raster.render_dirty(&dl, &dl, &mut target).map_err(|e| e.to_string())?;
    assert!(dirty.is_some(), "image re-register must invalidate render_dirty");
    let full = raster.render(&dl).map_err(|e| e.to_string())?;
    assert_eq!(target, full, "target must match full render after image re-register");

    // Remove the large synthetic italic text -> zero ghost pixels anywhere.
    let mut dl2 = dl.clone();
    dl2.cmds.pop();
    let _ = raster.render_dirty(&dl, &dl2, &mut target).map_err(|e| e.to_string())?;
    let full2 = raster.render(&dl2).map_err(|e| e.to_string())?;
    assert_eq!(target, full2, "large synth-italic removal left stale pixels");
    Ok(())
}

struct XorShift64(u64);
impl XorShift64 {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, max: u32) -> f32 {
        (self.next() % u64::from(max.max(1))) as f32
    }
}

#[test]
fn render_dirty_fuzz_matches_full_render_pixel_for_pixel() -> TestRes {
    let bundle = load_bundle()?;
    let mut raster = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let mut rng = XorShift64(0xCAFE_BABE_1234_5678);

    let make_img = |r: u8, g: u8, b: u8| -> Vec<u8> { (0..16).flat_map(|_| [r, g, b, 255]).collect() };
    raster
        .register_image_rgba("img0", 4, 4, make_img(80, 180, 255))
        .map_err(|e| e.to_string())?;

    let build_frame = |rng: &mut XorShift64, seq: u64| -> DisplayList {
        let (w, h, scale) = match seq % 15 {
            0 => (320.0, 200.0, 1.0),
            5 => (320.0, 200.0, 1.5),
            10 => (280.0, 180.0, 1.0),
            _ => (320.0, 200.0, 1.0),
        };
        let bg = if seq.is_multiple_of(23) {
            Color::rgb(28, 30, 34)
        } else {
            Color::rgb(18, 20, 22)
        };
        let mut items = vec![
            DrawCmd::BoxShadow {
                x: 20.0 + rng.range(80),
                y: 20.0 + rng.range(60),
                w: 50.0,
                h: 36.0,
                radius: Radius::all(6.0),
                shadow: BoxShadow {
                    offset_x: 2.0,
                    offset_y: 4.0,
                    blur: 10.0,
                    spread: 2.0,
                    color: Color::rgba(0, 0, 0, 180),
                },
            },
            DrawCmd::LinearGradient {
                x: 10.0 + rng.range(100),
                y: 10.0 + rng.range(80),
                w: 90.0,
                h: 40.0,
                radius: Radius::all(8.0),
                gradient: LinearGradient::new(
                    rng.range(360),
                    vec![
                        GradientStop::new(0.0, Color::rgb(220, 60, 80)),
                        GradientStop::new(1.0, Color::rgb(60, 120, 240)),
                    ],
                ),
            },
            DrawCmd::Icon {
                x: 40.0 + rng.range(160),
                y: 30.0 + rng.range(100),
                size: 28.0,
                shape: IconShape::stroke(vec!["M2 12H22M12 2V22".to_owned()]).with_stroke_width(3.0),
                stroke_width: 3.0,
                rotate_deg: rng.range(360),
                color: Color::rgb(120, 255, 160),
            },
            DrawCmd::Image {
                x: 12.0 + rng.range(120),
                y: 12.0 + rng.range(80),
                w: 36.0,
                h: 36.0,
                image_id: "img0".to_owned(),
                fit: ImageFit::Fill,
                radius: Radius::all(4.0),
            },
            DrawCmd::Text {
                x: 30.0 + rng.range(80),
                y: 20.0 + rng.range(80),
                baseline_y: 52.0 + rng.range(80),
                size: 28.0,
                weight: FontWeight::Bold,
                family: FontFamily::Sans,
                color: Color::rgb(250, 240, 210),
                text: "jfgÉqy!".to_owned(),
                italic: true,
                synthesize_italic: seq.is_multiple_of(2),
                font_stack: Vec::new(),
                letter_spacing: (seq % 4) as f32,
                tabular_nums: seq.is_multiple_of(3),
                underline: (seq % 2) == 1,
                strikethrough: (seq % 3) == 1,
                gradient: None,
            },
        ];
        if seq.is_multiple_of(3) {
            items.reverse();
        }
        let mut cmds = Vec::new();
        if seq.is_multiple_of(7) {
            cmds.push(DrawCmd::PushClip {
                x: 24.0,
                y: 16.0,
                w: 220.0,
                h: 140.0,
            });
            cmds.extend(items);
            cmds.push(DrawCmd::PopClip);
        } else if seq.is_multiple_of(11) {
            cmds.push(DrawCmd::PushEdgeFade {
                x: 16.0,
                y: 16.0,
                w: 240.0,
                h: 150.0,
                fade: EdgeFade {
                    top: 12.0,
                    right: 12.0,
                    bottom: 12.0,
                    left: 12.0,
                    solid_fraction: 0.0,
                },
            });
            cmds.extend(items);
            cmds.push(DrawCmd::PopEdgeFade);
        } else {
            cmds.extend(items);
        }
        DisplayList {
            has_overlay: false,
            frame_seq: seq,
            last_input_seq: seq,
            last_input_ts_ns: seq * 16_000_000,
            width: w,
            height: h,
            scale_factor: scale,
            bg,
            cmds,
            semantics: Vec::new(),
            hit_boxes: Vec::new(),
            scroll_metrics: Vec::new(),
            focused_input_rect: None,
            cursor: Default::default(),
        }
    };

    let mut prev_dl = build_frame(&mut rng, 1);
    let mut target = raster.render(&prev_dl).map_err(|e| e.to_string())?;
    for seq in 2_u64..=80 {
        if seq.is_multiple_of(13) {
            let r = (rng.next() % 255) as u8;
            let g = (rng.next() % 255) as u8;
            let b = (rng.next() % 255) as u8;
            raster
                .register_image_rgba("img0", 4, 4, make_img(r, g, b))
                .map_err(|e| e.to_string())?;
        }
        let next_dl = if seq.is_multiple_of(19) {
            prev_dl.clone()
        } else {
            build_frame(&mut rng, seq)
        };
        let _ = raster
            .render_dirty(&prev_dl, &next_dl, &mut target)
            .map_err(|e| e.to_string())?;
        let full = raster.render(&next_dl).map_err(|e| e.to_string())?;
        if target != full {
            let mut first = None;
            let mut count = 0_usize;
            for y in 0..full.height {
                for x in 0..full.width {
                    let a = target.pixel(x, y);
                    let b = full.pixel(x, y);
                    if a != b {
                        if first.is_none() {
                            first = Some((x, y, a, b));
                        }
                        count += 1;
                    }
                }
            }
            return Err(format!(
                "frame {seq} diverged: {count} px differ, first={first:?}, prev_cmds={:?}, next_cmds={:?}",
                prev_dl.cmds, next_dl.cmds
            ));
        }
        prev_dl = next_dl;
    }
    Ok(())
}

// ========================================================================= Notes 7, 8, 11

#[test]
fn exact_phys_font_size_and_above_512_scaling() -> TestRes {
    let bundle = load_bundle()?;
    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let mut raster = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let bg = Color::rgb(0, 0, 0);

    // Logical 13px @ 1.1 scale = 14.3 physical px (must NOT round down to 14.25).
    let sample = "WWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWWW";
    let expected_phys_w = measurer.measure_width_styled(sample, 13.0 * 1.1, TextStyle::default());
    let dl = DisplayList {
        has_overlay: false,
        frame_seq: 1,
        last_input_seq: 0,
        last_input_ts_ns: 0,
        width: 700.0,
        height: 40.0,
        scale_factor: 1.1,
        bg,
        cmds: vec![DrawCmd::Text {
            x: 10.0,
            y: 4.0,
            baseline_y: 22.0,
            size: 13.0,
            weight: FontWeight::Regular,
            family: FontFamily::Sans,
            color: Color::rgb(255, 255, 255),
            text: sample.to_owned(),
            italic: false,
            synthesize_italic: false,
            font_stack: Vec::new(),
            letter_spacing: 0.0,
            tabular_nums: false,
            underline: true,
            strikethrough: false,
            gradient: None,
        }],
        semantics: Vec::new(),
        hit_boxes: Vec::new(),
        scroll_metrics: Vec::new(),
        focused_input_rect: None,
        cursor: Default::default(),
    };
    let img = raster.render(&dl).map_err(|e| e.to_string())?;
    let mut max_x = 0_u32;
    for y in 0..img.height {
        for x in 0..img.width {
            if img.pixel(x, y).is_some_and(|p| p != bg) {
                max_x = max_x.max(x);
            }
        }
    }
    let drawn_w = (max_x as f32 + 1.0) - (10.0 * 1.1);
    assert!(
        (drawn_w - expected_phys_w).abs() <= 2.0,
        "13px@1.1 drawn_w={drawn_w} drifted from exact 14.3px width={expected_phys_w}"
    );

    // Logical 400px @ 2.0 scale -> 800 physical px (must NOT shrink to 512px!).
    let dl_big = DisplayList {
        has_overlay: false,
        frame_seq: 1,
        last_input_seq: 0,
        last_input_ts_ns: 0,
        width: 400.0,
        height: 400.0,
        scale_factor: 2.0,
        bg,
        cmds: vec![DrawCmd::Text {
            x: 10.0,
            y: 10.0,
            baseline_y: 350.0,
            size: 400.0,
            weight: FontWeight::Bold,
            family: FontFamily::Sans,
            color: Color::rgb(255, 255, 255),
            text: "W".to_owned(),
            italic: false,
            synthesize_italic: false,
            font_stack: Vec::new(),
            letter_spacing: 0.0,
            tabular_nums: false,
            underline: false,
            strikethrough: false,
            gradient: None,
        }],
        semantics: Vec::new(),
        hit_boxes: Vec::new(),
        scroll_metrics: Vec::new(),
        focused_input_rect: None,
        cursor: Default::default(),
    };
    let img_big = raster.render(&dl_big).map_err(|e| e.to_string())?;
    let mut big_max_x = 0_u32;
    let mut big_min_x = u32::MAX;
    for y in 0..img_big.height {
        for x in 0..img_big.width {
            if img_big.pixel(x, y).is_some_and(|p| p != bg) {
                big_min_x = big_min_x.min(x);
                big_max_x = big_max_x.max(x);
            }
        }
    }
    let big_w = big_max_x.saturating_sub(big_min_x);
    assert!(big_w > 600, "400px@2.0 'W' should span >600 physical px, got {big_w}");
    Ok(())
}

#[test]
fn letter_spacing_matches_css_across_richtext_runs() -> TestRes {
    let bundle = load_bundle()?;
    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let bg = Color::rgb(0, 0, 0);

    let plain = text("hello world").id("plain").size(14.0).letter_spacing(3.0);
    let rich = rich_text([
        span("hello").letter_spacing(3.0),
        span(" ").letter_spacing(3.0),
        span("world").letter_spacing(3.0),
    ])
    .id("rich")
    .size(14.0)
    .letter_spacing(3.0);

    let out_p = run_layout(&plain.root, &measurer, 400.0, 60.0, bg, 1.0, None);
    let out_r = run_layout(&rich.root, &measurer, 400.0, 60.0, bg, 1.0, None);
    let wp = visible_by_id(&out_p.display_list, "plain")
        .ok_or("plain missing")?
        .rect
        .w;
    let wr = visible_by_id(&out_r.display_list, "rich").ok_or("rich missing")?.rect.w;
    assert_eq!(
        wp, wr,
        "RichText width ({wr}) must equal Text width ({wp}) with letter_spacing"
    );
    Ok(())
}

#[test]
fn svg_path_limit_4096_commands() -> TestRes {
    let bundle = load_bundle()?;
    let mut raster = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let bg = Color::rgb(0, 0, 0);

    // 4,096 dummy moves inside (0,0) followed by a visible line across (0,0)->(24,24).
    let mut d = String::from("M0 0");
    for _ in 0..4_096 {
        d.push_str("L1 1");
    }
    d.push_str("M0 24L24 0");

    let dl = DisplayList {
        has_overlay: false,
        frame_seq: 1,
        last_input_seq: 0,
        last_input_ts_ns: 0,
        width: 48.0,
        height: 48.0,
        scale_factor: 1.0,
        bg,
        cmds: vec![DrawCmd::Icon {
            x: 12.0,
            y: 12.0,
            size: 24.0,
            shape: IconShape {
                paths: vec![IconPath {
                    d,
                    fill: false,
                    stroke: true,
                    even_odd: false,
                    opacity: 1.0,
                }],
                stroke_width: 2.0,
            },
            stroke_width: 2.0,
            rotate_deg: 0.0,
            color: Color::rgb(255, 0, 0),
        }],
        semantics: Vec::new(),
        hit_boxes: Vec::new(),
        scroll_metrics: Vec::new(),
        focused_input_rect: None,
        cursor: Default::default(),
    };
    let img = raster.render(&dl).map_err(|e| e.to_string())?;
    // The trailing M0 24 L24 0 must NOT be drawn because command count > 4,096.
    assert_eq!(img.pixel(30, 18), Some(bg));
    Ok(())
}
