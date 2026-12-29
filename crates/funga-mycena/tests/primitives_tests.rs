//! Tests for styling primitives, icons, images, scroll boxes, dirty-region redraw
//! bit-equivalence, and Gaussian blur / linear gradient / dash math.

#[path = "support/fonts.rs"]
#[allow(dead_code)]
mod fonts;

use funga_mycena::color::Color;
use funga_mycena::font::{
    FaceMeta, FontBundle, FontMeasurer, TextMeasurer, TextStyle, css_line_box_baseline, resolve_face_meta,
};
use funga_mycena::layout::{LayoutExtras, LayoutInput, layout, layout_with_extras};
use funga_mycena::proto::{
    BorderStyle, BoundedDecodeError, BoxShadow, DisplayList, DrawCmd, EdgeFade, Edges, FontFamily, FontWeight,
    GradientStop, IconPath, IconShape, ImageFit, LinearGradient, Radius, Rect, ScrollAxis, SignedEdges,
    SizeClassThreshold, ViewBounds, WhiteSpace, WindowSize, decode_view_bounded, resolve_size_class,
};
use funga_mycena::raster::CpuRasterizer;
use funga_mycena::raster_effects::{blur_alpha_separable, border_dash_pattern, css_linear_gradient_points};
use funga_mycena::verify::{assert_solid_fill_rgb, canonical_display_list_json, diff_display_lists, visible_by_id};
use funga_mycena::view::{
    column, empty, icon, icon_named, image, rich_text, row, scroll, span, stack, text, virtual_list,
};
use funga_stroma::Codec;
use std::collections::BTreeMap;

type TestRes = Result<(), String>;

fn load_bundle() -> Result<FontBundle, String> {
    let dir = fonts::dejavu_dir();
    let mut b = fonts::load_test_fonts();
    let extra = dir.join("DejaVuSans-ExtraLight.ttf");
    if extra.is_file() {
        b = b
            .add_named_face_path("DejaVu Sans", FontFamily::Sans, FontWeight::ExtraLight, false, &extra)
            .map_err(|e| e.to_string())?;
    }
    Ok(b)
}

fn run_layout(
    root: &funga_mycena::proto::ViewNode,
    measurer: &dyn TextMeasurer,
    w: f32,
    h: f32,
    extras: &LayoutExtras<'_>,
) -> funga_mycena::layout::LayoutOutput {
    let scrolls = BTreeMap::new();
    let children = BTreeMap::new();
    layout_with_extras(
        &LayoutInput {
            root,
            viewport_w: w,
            viewport_h: h,
            scale_factor: 1.0,
            bg: Color::rgb(20, 22, 26),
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
        extras,
    )
}

// ========================================================================= 1. Icons

#[test]
fn icons_allowlist_and_planted_fault() -> TestRes {
    let bundle = load_bundle()?;
    let meas = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;

    let mut host_icons = BTreeMap::new();
    host_icons.insert(
        "plus".to_owned(),
        IconShape::stroke(vec!["M12 4V20".into(), "M4 12H20".into()]).with_stroke_width(2.0),
    );
    let extras = LayoutExtras::new().with_host_icons(&host_icons);

    let good = icon_named("plus").size(20.0).rotate(45.0).color(Color::WHITE);
    let out = run_layout(&good.root, &meas, 64.0, 64.0, &extras);
    let has_icon = out
        .display_list
        .cmds
        .iter()
        .any(|c| matches!(c, DrawCmd::Icon { rotate_deg, .. } if (*rotate_deg - 45.0).abs() < 0.01));
    assert!(has_icon, "named icon must resolve via host allowlist");

    // Planted fault: raw icon shape from an untrusted plugin view MUST be rejected.
    let rogue = icon(IconShape::stroke(vec!["M0 0L24 24".into()])).size(16.0);
    assert!(matches!(
        decode_view_bounded(&rogue.to_bytes(), &ViewBounds::untrusted()),
        Err(BoundedDecodeError::IconShapeNotAllowed)
    ));
    // Verify diff catches mutated rotation (planted fault).
    let mut bad_dl = out.display_list.clone();
    if let Some(DrawCmd::Icon { rotate_deg, .. }) = bad_dl.cmds.first_mut() {
        *rotate_deg = 0.0;
    }
    assert!(!diff_display_lists(&out.display_list, &bad_dl).is_empty());
    Ok(())
}

// ========================================================================= 2. Fonts

#[test]
fn font_matching_css_l4_and_synthetic_italic() -> TestRes {
    let metas = vec![
        FaceMeta {
            role: FontFamily::Sans,
            family_name: "sans".into(),
            weight: 400,
            italic: false,
        },
        FaceMeta {
            role: FontFamily::Sans,
            family_name: "sans".into(),
            weight: 700,
            italic: false,
        },
        FaceMeta {
            role: FontFamily::Sans,
            family_name: "DejaVu Sans".into(),
            weight: 200,
            italic: false,
        },
        FaceMeta {
            role: FontFamily::Sans,
            family_name: "DejaVu Sans".into(),
            weight: 400,
            italic: false,
        },
        FaceMeta {
            role: FontFamily::Sans,
            family_name: "DejaVu Sans".into(),
            weight: 700,
            italic: false,
        },
    ];
    let stack = vec!["DejaVu Sans".to_owned()];
    // Empty font_stack keeps the first exact-weight match (index 0 base Sans, not a later named face).
    assert_eq!(
        resolve_face_meta(&metas, FontFamily::Sans, &[], FontWeight::Regular, false),
        (0, false)
    );
    assert_eq!(
        resolve_face_meta(&metas, FontFamily::Sans, &[], FontWeight::Bold, false),
        (1, false)
    );
    // 300 -> 200 ExtraLight; 500 -> 400 Regular; 600 -> 700 Bold; italic -> synthesize_italic=true.
    assert_eq!(
        resolve_face_meta(&metas, FontFamily::Sans, &stack, FontWeight::Light, false),
        (2, false)
    );
    assert_eq!(
        resolve_face_meta(&metas, FontFamily::Sans, &stack, FontWeight::Medium, false),
        (3, false)
    );
    assert_eq!(
        resolve_face_meta(&metas, FontFamily::Sans, &stack, FontWeight::SemiBold, false),
        (4, false)
    );
    assert_eq!(
        resolve_face_meta(&metas, FontFamily::Sans, &stack, FontWeight::Regular, true),
        (3, true)
    );

    // Planted fault: foreign view supplying custom font_stack MUST be rejected.
    let bad = text("nope").font_stack(vec!["DejaVu Sans".to_owned()]);
    assert!(matches!(
        decode_view_bounded(&bad.to_bytes(), &ViewBounds::untrusted()),
        Err(BoundedDecodeError::FontStackNotAllowed)
    ));

    // Synthetic italic pixels must differ from upright pixels.
    let bundle = load_bundle()?;
    let meas = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let mut r = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let upright = run_layout(
        &text("H").size(24.0).color(Color::WHITE).root,
        &meas,
        48.0,
        48.0,
        &LayoutExtras::default(),
    );
    let slanted = run_layout(
        &text("H").size(24.0).italic(true).color(Color::WHITE).root,
        &meas,
        48.0,
        48.0,
        &LayoutExtras::default(),
    );
    assert_ne!(
        r.render(&upright.display_list).map_err(|e| e.to_string())?.rgba,
        r.render(&slanted.display_list).map_err(|e| e.to_string())?.rgba
    );
    Ok(())
}

// ========================================================================= 3. Text

#[test]
fn text_metrics_decorations_and_whitespace() -> TestRes {
    let bundle = load_bundle()?;
    let meas = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let mut r = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;

    let m = meas.metrics(14.0, FontWeight::Regular, FontFamily::Sans);
    let (lh, base) = css_line_box_baseline(m, Some(24.0));
    assert!((lh - 24.0).abs() < 0.01);
    // In whole pixels, as a browser does: 13 up and 3 down of DejaVu Sans, and 4 of the 8 that are left.
    assert_eq!((m.ascent.round(), m.descent.round(), base), (13.0, 3.0, 17.0));

    // Tabular digits make "111" and "888" identical width.
    let tab_style = TextStyle {
        weight: FontWeight::Regular,
        family: FontFamily::Sans,
        italic: false,
        font_stack: &[],
        letter_spacing: 0.0,
        tabular_nums: true,
    };
    let w1 = meas.measure_width_styled("111", 14.0, tab_style);
    let w8 = meas.measure_width_styled("888", 14.0, tab_style);
    assert!((w1 - w8).abs() < 0.01, "tabular nums mismatch: {w1} vs {w8}");

    // WhiteSpace::Pre preserves spaces & never soft-wraps.
    let pre = text("a    b    c    d").white_space(WhiteSpace::Pre).size(14.0);
    let pre_out = run_layout(&pre.root, &meas, 40.0, 80.0, &LayoutExtras::default());
    let text_cmds: Vec<_> = pre_out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(text_cmds, vec!["a    b    c    d"]);

    // RichText span underline + strikethrough + letter_spacing render ink below baseline.
    let rt = rich_text([
        span("Hello").underline(true).letter_spacing(2.0).color(Color::WHITE),
        span(" world").strikethrough(true).color(Color::WHITE),
    ])
    .size(16.0);
    let rt_plain = rich_text([span("Hello"), span(" world")]).size(16.0);
    let dl1 = run_layout(&rt.root, &meas, 240.0, 60.0, &LayoutExtras::default()).display_list;
    let dl2 = run_layout(&rt_plain.root, &meas, 240.0, 60.0, &LayoutExtras::default()).display_list;
    assert_ne!(
        r.render(&dl1).map_err(|e| e.to_string())?.rgba,
        r.render(&dl2).map_err(|e| e.to_string())?.rgba
    );
    // Planted fault: dropping letter_spacing or underline on a span must be caught by display-list diff.
    let mut bad_dl = dl1.clone();
    if let Some(DrawCmd::Text {
        letter_spacing,
        underline,
        ..
    }) = bad_dl.cmds.first_mut()
    {
        *letter_spacing = 0.0;
        *underline = false;
    }
    assert!(
        !diff_display_lists(&dl1, &bad_dl).is_empty(),
        "text fault must be caught by diff"
    );

    // WhiteSpace::NoWrap keeps text (and RichText) on one line and collapses whitespace/newlines.
    let nw = text("Tab\n  one   two   three")
        .white_space(WhiteSpace::NoWrap)
        .size(14.0);
    let nw_out = run_layout(&nw.root, &meas, 40.0, 80.0, &LayoutExtras::default());
    let nw_lines: Vec<_> = nw_out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(nw_lines, vec!["Tab one two three"]);
    let nw_ell = text("Tab\n  one   two   three")
        .white_space(WhiteSpace::NoWrap)
        .size(14.0)
        .ellipsis();
    let nw_ell_out = run_layout(&nw_ell.root, &meas, 40.0, 80.0, &LayoutExtras::default());
    let nw_ell_lines: Vec<_> = nw_ell_out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(nw_ell_lines, vec!["Tab…"]);
    let nw_rt = rich_text([span("Tab one "), span("two three")])
        .size(14.0)
        .white_space(WhiteSpace::NoWrap);
    let nw_rt_out = run_layout(&nw_rt.root, &meas, 40.0, 80.0, &LayoutExtras::default());
    let nw_ys: Vec<f32> = nw_rt_out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { y, .. } => Some(*y),
            _ => None,
        })
        .collect();
    assert!(nw_ys.len() >= 2);
    assert!(
        nw_ys.windows(2).all(|w| matches!(w, [a, b] if (*a - *b).abs() < 0.01)),
        "NoWrap RichText must stay on one line: {nw_ys:?}"
    );
    // Encode/decode round-trip for WhiteSpace::NoWrap (and invalid tag rejection).
    let nw_dec = decode_view_bounded(&nw.to_bytes(), &ViewBounds::untrusted()).map_err(|e| e.to_string())?;
    let nw_dec_out = run_layout(&nw_dec.view.root, &meas, 40.0, 80.0, &LayoutExtras::default());
    assert_eq!(nw_dec_out.display_list.cmds, nw_out.display_list.cmds);

    // Kerning across two adjacent RichText runs ("A" + "V") matches single-run "AV".
    let k_av = meas.kern('A', 'V', 18.0, FontWeight::Regular, FontFamily::Sans);
    assert!(k_av < -0.1, "expected negative AV kerning, got {k_av}");
    let adv_a = meas.advance_char('A', 18.0, FontWeight::Regular, FontFamily::Sans);
    let two_runs = rich_text([span("A"), span("V")]).size(18.0);
    let tr_out = run_layout(&two_runs.root, &meas, 200.0, 40.0, &LayoutExtras::default());
    let xs: Vec<f32> = tr_out
        .display_list
        .cmds
        .iter()
        .filter_map(|c| match c {
            DrawCmd::Text { x, .. } => Some(*x),
            _ => None,
        })
        .collect();
    let [x0, x1] = xs.as_slice() else {
        return Err(format!("expected 2 text runs, got {xs:?}"));
    };
    assert!(
        ((*x1 - *x0) - (adv_a + k_av)).abs() < 0.02,
        "run boundary must apply AV kerning: dx={} adv_a={adv_a} k_av={k_av}",
        *x1 - *x0
    );

    // Raster of single-run "AV" matches kerned two-run "A"+"V".
    let single_av = text("AV").size(18.0).color(Color::WHITE);
    let single_dl = run_layout(&single_av.root, &meas, 60.0, 32.0, &LayoutExtras::default()).display_list;
    let two_dl = run_layout(
        &rich_text([span("A").color(Color::WHITE), span("V").color(Color::WHITE)])
            .size(18.0)
            .root,
        &meas,
        60.0,
        32.0,
        &LayoutExtras::default(),
    )
    .display_list;
    assert_eq!(
        r.render(&single_dl).map_err(|e| e.to_string())?.rgba,
        r.render(&two_dl).map_err(|e| e.to_string())?.rgba,
        "single-run AV and kerned two-run A+V must rasterize identically"
    );

    // Kerning in ellipsis truncation, WhiteSpace::Pre, and TextInput caret placement.
    let av_w = meas.measure_width("AV", 16.0, FontWeight::Regular, FontFamily::Sans);
    let ell_w = meas.measure_width("…", 16.0, FontWeight::Regular, FontFamily::Sans);
    let ell_k = meas.kern('V', '…', 16.0, FontWeight::Regular, FontFamily::Sans);
    let fitted = funga_mycena::font::truncate_ellipsis(
        &meas,
        "AVXYZ",
        16.0,
        FontWeight::Regular,
        FontFamily::Sans,
        av_w + ell_k + ell_w,
    );
    assert_eq!(fitted, "AV…");
    let pre_av = text("AV    To").white_space(WhiteSpace::Pre).size(16.0);
    let pre_av_out = run_layout(&pre_av.root, &meas, 20.0, 40.0, &LayoutExtras::default());
    let pre_w = meas.measure_width("AV    To", 16.0, FontWeight::Regular, FontFamily::Sans);
    assert!(
        pre_av_out
            .display_list
            .cmds
            .iter()
            .any(|c| matches!(c, DrawCmd::Text { text, .. } if text == "AV    To"))
    );
    let sum_pre = "AV    To"
        .chars()
        .map(|c| meas.advance_char(c, 16.0, FontWeight::Regular, FontFamily::Sans))
        .sum::<f32>();
    assert!(
        pre_w < sum_pre - 0.1,
        "pre text width must include kerning: {pre_w} vs {sum_pre}"
    );
    let inp = funga_mycena::view::text_input("k_inp", "AV").size(16.0);
    let caret = funga_mycena::layout::TextInputCaret {
        id: "k_inp".to_owned(),
        caret_byte: 2,
        selection_start_byte: None,
        selection_end_byte: None,
    };
    let scrolls = BTreeMap::new();
    let children = BTreeMap::new();
    let inp_out = layout(&LayoutInput {
        root: &inp.root,
        viewport_w: 200.0,
        viewport_h: 40.0,
        scale_factor: 1.0,
        bg: Color::rgb(20, 22, 21),
        frame_seq: 1,
        last_input_seq: 0,
        last_input_ts_ns: 0,
        hovered_id: None,
        focused_id: Some("k_inp"),
        caret: Some(&caret),
        scroll_offsets: &scrolls,
        child_views: &children,
        measurer: &meas,
        untrusted_bounds: ViewBounds::untrusted(),
    });
    let caret_x = inp_out
        .display_list
        .focused_input_rect
        .map(|f| f.caret_rect.x)
        .unwrap_or(-1.0);
    let start_x = inp_out
        .display_list
        .cmds
        .iter()
        .find_map(|c| match c {
            DrawCmd::Text { x, text, .. } if text == "AV" => Some(*x),
            _ => None,
        })
        .unwrap_or(0.0);
    assert!(
        ((caret_x - start_x) - av_w).abs() < 1.0,
        "caret must sit at kerned AV advance: dx={} av_w={av_w}",
        caret_x - start_x
    );
    Ok(())
}

// ========================================================================= 4. Images

#[test]
fn images_bounds_and_planted_fault() -> TestRes {
    let bundle = load_bundle()?;
    let meas = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let mut r = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;

    // 2x2 red/green/blue/white RGBA image.
    let rgba = vec![255, 0, 0, 255, 0, 255, 0, 255, 0, 0, 255, 255, 255, 255, 255, 255];
    r.register_image_rgba("quad", 2, 2, rgba).map_err(|e| e.to_string())?;
    let mut sizes = BTreeMap::new();
    sizes.insert("quad".to_owned(), (2_u32, 2_u32));
    let extras = LayoutExtras::new().with_image_sizes(&sizes);

    let v = image("quad")
        .width(20.0)
        .height(20.0)
        .fit(ImageFit::Fill)
        .radius(Radius::all(4.0));
    let out = run_layout(&v.root, &meas, 40.0, 40.0, &extras);
    let img = r.render(&out.display_list).map_err(|e| e.to_string())?;
    assert_eq!(img.pixel(5, 5), Some(Color::rgb(255, 0, 0)));
    assert_eq!(img.pixel(15, 5), Some(Color::rgb(0, 255, 0)));
    assert_eq!(img.pixel(5, 15), Some(Color::rgb(0, 0, 255)));

    // Planted fault: foreign view containing Image MUST be rejected.
    assert!(matches!(
        decode_view_bounded(&v.to_bytes(), &ViewBounds::untrusted()),
        Err(BoundedDecodeError::ImageNotAllowed)
    ));
    // Oversized image registration rejected.
    assert!(r.register_image_rgba("huge", 5000, 1, vec![0; 20_000]).is_err());
    Ok(())
}

// ========================================================================= 5. Edges

#[test]
fn edges_dashed_dotted_outline_and_planted_fault() -> TestRes {
    let bundle = load_bundle()?;
    let meas = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let mut r = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;

    // Check Blink-matched dash periods.
    assert_eq!(
        border_dash_pattern(BorderStyle::Dashed, 1.0, 5.0).map(|p| p.0),
        Some(vec![3.0, 2.0])
    );
    assert_eq!(
        border_dash_pattern(BorderStyle::Dashed, 3.0, 9.0).map(|p| p.0),
        Some(vec![6.0, 3.0])
    );
    assert_eq!(
        border_dash_pattern(BorderStyle::Dotted, 2.0, 10.0).map(|p| p.0),
        Some(vec![2.0, 2.0])
    );

    let v = empty()
        .width(80.0)
        .height(40.0)
        .bg(Color::rgb(30, 30, 30))
        .border_top(2.0, Color::WHITE, BorderStyle::Dashed)
        .border_bottom(2.0, Color::rgb(100, 200, 100), BorderStyle::Dotted)
        .outline(1.0, 3.0, Color::rgb(255, 120, 0), BorderStyle::Solid);
    let out = run_layout(&v.root, &meas, 120.0, 80.0, &LayoutExtras::default());
    let json = canonical_display_list_json(&out.display_list)?;
    assert!(json.contains("BorderSides") && json.contains("Outline"));
    let img = r.render(&out.display_list).map_err(|e| e.to_string())?;
    assert_eq!(
        img.pixel(2, 1),
        Some(Color::WHITE),
        "dashed top border should start on a dash"
    );

    // Planted fault: dashed border in untrusted view MUST be rejected.
    let bad = empty()
        .width(20.0)
        .height(20.0)
        .border(1.0, Color::WHITE)
        .border_style(BorderStyle::Dashed);
    assert!(matches!(
        decode_view_bounded(&bad.to_bytes(), &ViewBounds::untrusted()),
        Err(BoundedDecodeError::BorderStyleNotAllowed)
    ));
    Ok(())
}

// ========================================================================= 6. Effects

#[test]
fn shadow_gradient_edge_fade_and_chrome_blur() -> TestRes {
    // 1. Validate Gaussian blur against Chrome's measured blur=8 / sigma=4 values (max diff <= 6/255).
    let w = 160_usize;
    let h = 140_usize;
    let mut alpha = vec![0_u8; w * h];
    for y in 40..100 {
        for x in 40..120 {
            if let Some(p) = alpha.get_mut(y * w + x) {
                *p = 255;
            }
        }
    }
    blur_alpha_separable(&mut alpha, w, h, 4.0);
    // Measured Chrome R on white background for rgb(0,0,0) blur=8, dx=-12..-1 at y=70:
    let chrome_r = [254_u8, 254, 253, 251, 247, 241, 232, 219, 204, 184, 162, 139];
    let mut max_diff = 0_u8;
    for (i, &want) in chrome_r.iter().enumerate() {
        let x = 40 - 12 + i;
        let sa = alpha.get(70 * w + x).copied().unwrap_or(0);
        let got_r = 255_u8.saturating_sub(sa);
        max_diff = max_diff.max(got_r.abs_diff(want));
    }
    assert!(
        max_diff <= 6,
        "box-shadow blur=8 max pixel diff vs Chrome is {max_diff} (must be <= 6)"
    );

    // 2. Gradient endpoint geometry matches CSS Images 3 §6.1.
    let ((x0, _), (x1, _)) = css_linear_gradient_points(0.0, 0.0, 100.0, 40.0, 90.0);
    assert!((x0 - 0.0).abs() < 0.01 && (x1 - 100.0).abs() < 0.01);

    // 3. Planted faults: shadow and edge_fade rejected in foreign views; >16 gradient stops rejected.
    let sh_view = empty()
        .width(20.0)
        .height(20.0)
        .shadow(BoxShadow::new(0.0, 4.0, 8.0, 0.0, Color::BLACK));
    assert!(matches!(
        decode_view_bounded(&sh_view.to_bytes(), &ViewBounds::untrusted()),
        Err(BoundedDecodeError::ShadowNotAllowed)
    ));
    let ef_view = empty().width(20.0).height(20.0).edge_fade(EdgeFade {
        top: 8.0,
        right: 0.0,
        bottom: 0.0,
        left: 0.0,
        solid_fraction: 0.0,
    });
    assert!(matches!(
        decode_view_bounded(&ef_view.to_bytes(), &ViewBounds::untrusted()),
        Err(BoundedDecodeError::EdgeFadeNotAllowed)
    ));
    let stops: Vec<_> = (0..17)
        .map(|i| GradientStop::new(i as f32 / 16.0, Color::WHITE))
        .collect();
    // Constructor clamps stops to MAX_GRADIENT_STOPS.
    assert_eq!(LinearGradient::new(90.0, stops).stops.len(), 16);
    // Forged wire bytes claiming 17 stops are rejected by decode_view_bounded.
    let grad_ok = empty().width(20.0).height(20.0).gradient(LinearGradient::new(
        90.0,
        vec![
            GradientStop::new(0.0, Color::WHITE),
            GradientStop::new(1.0, Color::BLACK),
        ],
    ));
    let mut forged = grad_ok.to_bytes();
    let mut needle = Vec::with_capacity(8);
    needle.extend_from_slice(&90.0_f32.to_le_bytes());
    needle.extend_from_slice(&2_u32.to_le_bytes());
    let pos = forged
        .windows(8)
        .position(|w| w == needle.as_slice())
        .ok_or("gradient header not found in wire bytes")?;
    forged[pos + 4..pos + 8].copy_from_slice(&17_u32.to_le_bytes());
    // Pad enough trailing bytes so take_len_checked passes and GradientTooManyStops fires.
    forged.extend(std::iter::repeat_n(0_u8, 15 * 8));
    assert!(matches!(
        decode_view_bounded(&forged, &ViewBounds::untrusted()),
        Err(BoundedDecodeError::GradientTooManyStops { .. })
    ));

    // 4. End-to-end render of shadow + gradient + edge fade.
    let bundle = load_bundle()?;
    let meas = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let mut r = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let card = empty()
        .width(80.0)
        .height(40.0)
        .radius(Radius::all(6.0))
        .shadow(BoxShadow::new(0.0, 4.0, 8.0, 0.0, Color::rgba(0, 0, 0, 180)))
        .gradient(LinearGradient::new(
            90.0,
            vec![
                GradientStop::new(0.0, Color::rgb(255, 0, 0)),
                GradientStop::new(1.0, Color::rgb(0, 0, 255)),
            ],
        ))
        .edge_fade(EdgeFade {
            top: 0.0,
            right: 16.0,
            bottom: 0.0,
            left: 0.0,
            solid_fraction: 0.0,
        });
    let scene = stack([card.at(Some(20.0), None, None, Some(20.0))]);
    let out = run_layout(&scene.root, &meas, 140.0, 100.0, &LayoutExtras::default());
    let img = r.render(&out.display_list).map_err(|e| e.to_string())?;
    let left_px = img.pixel(24, 40).ok_or("missing left pixel")?;
    let right_px = img.pixel(95, 40).ok_or("missing right pixel")?;
    assert!(left_px.r > left_px.b, "gradient left must be redder: {left_px:?}");
    let _ = right_px;
    Ok(())
}

// ========================================================================= 7. Placement

#[test]
fn placement_insets_negative_margin_and_z_index() -> TestRes {
    let bundle = load_bundle()?;
    let meas = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let mut r = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;

    let back_high_z = empty()
        .id("high")
        .width(40.0)
        .height(40.0)
        .bg(Color::rgb(255, 0, 0))
        .z_index(10)
        .at(Some(10.0), None, None, Some(10.0));
    let front_low_z = empty()
        .id("low")
        .width(40.0)
        .height(40.0)
        .bg(Color::rgb(0, 255, 0))
        .z_index(1)
        .at(Some(10.0), None, None, Some(10.0));
    let neg_m = empty()
        .id("neg")
        .width(20.0)
        .height(20.0)
        .bg(Color::rgb(0, 0, 255))
        .margin(SignedEdges::trbl(-5.0, 0.0, 0.0, 0.0));

    let scene = stack([back_high_z, front_low_z, neg_m]);
    let out = run_layout(&scene.root, &meas, 80.0, 80.0, &LayoutExtras::default());
    let img = r.render(&out.display_list).map_err(|e| e.to_string())?;
    // Higher z_index (red) must paint on top of lower z_index (green).
    assert_eq!(img.pixel(25, 25), Some(Color::rgb(255, 0, 0)));
    assert_solid_fill_rgb(&out.display_list, &img, "high", Color::rgb(255, 0, 0), 0)?;
    // Planted fault: inverting z_index puts green on top of red, caught by assert_solid_fill_rgb.
    let bad_scene = stack([
        empty()
            .id("high")
            .width(40.0)
            .height(40.0)
            .bg(Color::rgb(255, 0, 0))
            .z_index(1)
            .at(Some(10.0), None, None, Some(10.0)),
        empty()
            .id("low")
            .width(40.0)
            .height(40.0)
            .bg(Color::rgb(0, 255, 0))
            .z_index(10)
            .at(Some(10.0), None, None, Some(10.0)),
    ]);
    let swapped_out = run_layout(&bad_scene.root, &meas, 80.0, 80.0, &LayoutExtras::default());
    let swapped_img = r.render(&swapped_out.display_list).map_err(|e| e.to_string())?;
    assert!(
        assert_solid_fill_rgb(&out.display_list, &swapped_img, "high", Color::rgb(255, 0, 0), 0).is_err(),
        "inverted z_index fault must be caught"
    );
    Ok(())
}

// ========================================================================= 8. Scroll & Sticky

#[test]
fn scroll_boxes_sticky_and_planted_fault() -> TestRes {
    let bundle = load_bundle()?;
    let meas = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;

    let inner_col = column((0..10).map(|i| text(format!("row {i}")).size(14.0)).collect::<Vec<_>>());
    let sb = scroll(ScrollAxis::Both, "sb1", inner_col)
        .max_width(80.0)
        .max_height(60.0);
    let mut scroll_xy = BTreeMap::new();
    scroll_xy.insert("sb1".to_owned(), (10.0_f32, 30.0_f32));
    let extras = LayoutExtras::new().with_scroll_xy(Some(&scroll_xy));
    let out = run_layout(&sb.root, &meas, 200.0, 200.0, &extras);
    let info = out.scroll_boxes.get("sb1").ok_or("missing scroll_box info")?;
    assert!(info.max_scroll_y > 0.0);

    // Planted fault: nested ScrollBox (depth 2) in foreign view MUST be rejected.
    let nested = scroll(ScrollAxis::Y, "outer", scroll(ScrollAxis::Y, "inner", text("x")));
    assert!(matches!(
        decode_view_bounded(&nested.to_bytes(), &ViewBounds::untrusted()),
        Err(BoundedDecodeError::ScrollDepthExceeded)
    ));

    // Sticky heading in VirtualList stays pinned at y=0 while scrolling past it.
    let items: Vec<_> = (0..8)
        .map(|i| {
            if i == 0 {
                empty()
                    .id("sticky-hdr")
                    .height(20.0)
                    .bg(Color::rgb(255, 0, 0))
                    .sticky(true)
            } else {
                empty().height(30.0).bg(Color::rgb(0, 100, 0))
            }
        })
        .collect();
    let vlist = virtual_list("vl", 8, 0, (0..8).map(|i| format!("k{i}")).collect(), items);
    let mut scrolls = BTreeMap::new();
    scrolls.insert("vl".to_owned(), 45.0_f32);
    let vl_out = layout(&LayoutInput {
        root: &vlist.root,
        viewport_w: 120.0,
        viewport_h: 100.0,
        scale_factor: 1.0,
        bg: Color::BLACK,
        frame_seq: 1,
        last_input_seq: 0,
        last_input_ts_ns: 0,
        hovered_id: None,
        focused_id: None,
        caret: None,
        scroll_offsets: &scrolls,
        child_views: &BTreeMap::new(),
        measurer: &meas,
        untrusted_bounds: ViewBounds::untrusted(),
    });
    let sticky_sem = vl_out
        .display_list
        .semantics
        .iter()
        .find(|s| s.id == "sticky-hdr")
        .ok_or("missing sticky sem")?;
    assert!(
        (sticky_sem.rect.y - 0.0).abs() < 0.01,
        "sticky header should pin at top, got y={}",
        sticky_sem.rect.y
    );
    Ok(())
}

// ========================================================================= 9. Sizes & Dirty Redraw

#[test]
fn sizes_window_class_and_dirty_redraw() -> TestRes {
    let rules = vec![
        SizeClassThreshold {
            max_width: 600.0,
            name: "phone".into(),
        },
        SizeClassThreshold {
            max_width: 1100.0,
            name: "tablet".into(),
        },
        SizeClassThreshold {
            max_width: f32::MAX,
            name: "desktop".into(),
        },
    ];
    assert_eq!(resolve_size_class(480.0, &rules), "phone");
    assert_eq!(resolve_size_class(900.0, &rules), "tablet");
    assert_eq!(resolve_size_class(1440.0, &rules), "desktop");

    let ws = WindowSize {
        width: 1440.0,
        height: 900.0,
        scale_factor: 2.0,
    };
    assert_eq!(WindowSize::from_bytes(&ws.to_bytes()).map_err(|e| e.0)?, ws);

    let bundle = load_bundle()?;
    let meas = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let share_box = empty().id("half").width_share(0.5).height_share(0.25).bg(Color::WHITE);
    let out = run_layout(&share_box.root, &meas, 200.0, 120.0, &LayoutExtras::default());
    let sem = visible_by_id(&out.display_list, "half").ok_or("missing sem")?;
    assert!((sem.rect.w - 100.0).abs() < 0.5 && (sem.rect.h - 30.0).abs() < 0.5);
    // Planted fault: wrong share fraction (0.75 instead of 0.5) must be caught by diff_display_lists.
    let wrong_share = empty().id("half").width_share(0.75).height_share(0.25).bg(Color::WHITE);
    let wrong_out = run_layout(&wrong_share.root, &meas, 200.0, 120.0, &LayoutExtras::default());
    assert!(!diff_display_lists(&out.display_list, &wrong_out.display_list).is_empty());

    // Dirty redraw must match full render bit-for-bit.
    let mut r = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;
    let prev = DisplayList {
        has_overlay: false,
        frame_seq: 1,
        last_input_seq: 0,
        last_input_ts_ns: 0,
        width: 120.0,
        height: 80.0,
        scale_factor: 1.0,
        bg: Color::rgb(10, 12, 14),
        cmds: vec![
            DrawCmd::Rect {
                x: 10.0,
                y: 10.0,
                w: 30.0,
                h: 30.0,
                fill: Color::rgb(255, 0, 0),
            },
            DrawCmd::Rect {
                x: 60.0,
                y: 20.0,
                w: 30.0,
                h: 30.0,
                fill: Color::rgb(0, 255, 0),
            },
        ],
        semantics: Vec::new(),
        hit_boxes: Vec::new(),
        scroll_metrics: Vec::new(),
        focused_input_rect: None,
        cursor: Default::default(),
    };
    let mut next = prev.clone();
    next.frame_seq = 2;
    if let Some(DrawCmd::Rect { fill, .. }) = next.cmds.get_mut(1) {
        *fill = Color::rgb(0, 0, 255);
    }
    let mut target = r.render(&prev).map_err(|e| e.to_string())?;
    let dirty = r.render_dirty(&prev, &next, &mut target).map_err(|e| e.to_string())?;
    assert!(dirty.is_some());
    let full_next = r.render(&next).map_err(|e| e.to_string())?;
    assert_eq!(
        target.rgba, full_next.rgba,
        "render_dirty must match full render bit-for-bit"
    );
    // Unchanged frame returns None.
    assert_eq!(
        r.render_dirty(&next, &next, &mut target).map_err(|e| e.to_string())?,
        None
    );
    Ok(())
}

#[test]
fn icon_shape_roundtrip_and_opacity_check() -> TestRes {
    let p = IconShape {
        paths: vec![IconPath {
            d: "M12 2a10 10 0 110 20 10 10 0 110-20z".into(),
            fill: true,
            stroke: false,
            even_odd: true,
            opacity: 0.4,
        }],
        stroke_width: 1.5,
    };
    assert_eq!(IconShape::from_bytes(&p.to_bytes()).map_err(|e| e.0)?, p);
    let _ = Rect::new(0.0, 0.0, 1.0, 1.0);
    let _ = Edges::ZERO;
    let _ = row([]);
    Ok(())
}

/// A view is read back as it was written, or the builder says what is over a limit. The UI font stack has nine names, and the
/// ninth was lost where only eight were written.
#[test]
fn what_is_over_a_limit_is_said() {
    use funga_mycena::motion::{EasingCurve, TransitionProperty};
    use funga_mycena::proto::{
        HOST_MAX_SPANS, HOST_MAX_STATE_RULES, HOST_MAX_TEXT_CHARS, HOST_MAX_TRANSITIONS, HOST_MAX_WARNINGS, LinkStyle,
        MAX_FONT_STACK_LEN, StyleOverride, StyleState, View, ViewNode,
    };
    let names = |n: usize| (0..n).map(|i| format!("Family {i}")).collect::<Vec<_>>();
    let back = |v: &View| View::from_bytes(&v.to_bytes()).ok();
    let said = |v: &View| {
        v.validate()
            .iter()
            .map(|w| format!("{} {}", w.modifier, w.message))
            .collect::<Vec<_>>()
    };

    for n in [9, MAX_FONT_STACK_LEN] {
        let v = column(vec![
            text("a").font_stack(names(n)),
            rich_text(vec![span("b").font_stack(names(n))]).font_stack(names(n)),
        ]);
        assert_eq!((back(&v), said(&v)), (Some(v.clone()), vec![]), "{n} names");
    }
    let v = text("a").font_stack(names(MAX_FONT_STACK_LEN + 8));
    assert!(matches!(&v.root, ViewNode::Text { font_stack, .. } if *font_stack == names(MAX_FONT_STACK_LEN)));
    assert!(
        said(&v).len() == 1 && said(&v).iter().all(|w| w.contains("40 families")),
        "{:?}",
        said(&v)
    );
    assert_eq!(back(&v), Some(v));
    let v = rich_text(vec![span("b").font_stack(names(40)), span("c")]);
    assert_eq!((back(&v), said(&v).len()), (Some(v.clone()), 1));

    // What is only too much for a view that is written out stays whole here, and is said.
    let spans = |n: usize| rich_text((0..n).map(|i| span(i.to_string())).collect::<Vec<_>>());
    let links = |n: usize| {
        (0..n).fold(text("a"), |v, i| {
            v.link_span(i, "https://a.example", LinkStyle::default())
        })
    };
    let rules = |n: usize| (0..n).fold(text("a"), |v, _| v.when(StyleState::Hover, StyleOverride::default()));
    let moves = |n: usize| {
        (0..n).fold(text("a"), |v, _| {
            v.transition(TransitionProperty::Opacity, 100, EasingCurve::Linear)
        })
    };
    let long = |n: usize| text("ä".repeat(n));
    type Make<'a> = &'a dyn Fn(usize) -> View;
    let all: [(&str, Make<'_>, usize); 5] = [
        ("spans", &spans, HOST_MAX_SPANS),
        ("links", &links, HOST_MAX_SPANS),
        ("rules", &rules, HOST_MAX_STATE_RULES),
        ("transitions", &moves, HOST_MAX_TRANSITIONS),
        ("characters", &long, HOST_MAX_TEXT_CHARS),
    ];
    for (what, make, max) in all {
        let v = make(max);
        assert_eq!(
            (back(&v) == Some(v.clone()), said(&v)),
            (true, vec![]),
            "{what}, as many as there may be"
        );
        let v = make(max + 1);
        assert!(
            said(&v).len() == 1 && said(&v).iter().all(|w| w.contains(what)),
            "{what}, one more: {:?}",
            said(&v)
        );
        assert_ne!(back(&v), Some(v), "{what}: then the limit is not one");
    }

    // `.rotate(..)` applies to icons only: one warning each.
    let v = column((0..300).map(|_| text("a").rotate(1.0)).collect::<Vec<_>>());
    assert_eq!(
        (v.validate().len(), back(&v) == Some(v.clone())),
        (HOST_MAX_WARNINGS, true)
    );
    assert!(
        v.validate().last().is_some_and(|w| w.message.contains("not shown")),
        "{:?}",
        v.validate().last()
    );
}
