//! Runnable showcase exercising core styling, typography, gradient, shadow, edge fade, and scroll primitives.
//! Optionally writes a native PNG and DisplayList JSON when given an output directory argument.

use funga_mycena::color::Color;
use funga_mycena::font::{FontBundle, FontMeasurer};
use funga_mycena::layout::{LayoutExtras, LayoutInput, layout_with_extras};
use funga_mycena::proto::{
    Align, BorderStyle, BoxShadow, EdgeFade, FontFamily, FontWeight, GradientStop, IconPath, IconShape, ImageFit,
    LinearGradient, Radius, ScrollAxis, SignedEdges, SizeClassThreshold, ViewBounds, WhiteSpace, resolve_size_class,
};
use funga_mycena::raster::CpuRasterizer;
use funga_mycena::theme::Theme;
use funga_mycena::view::{column, empty, icon, image, rich_text, row, scroll, span, stack, text, virtual_list};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

fn find_font(name: &str) -> Result<PathBuf, String> {
    if let Ok(env_dir) = std::env::var("MYCENA_TEST_FONT_DIR") {
        let p = Path::new(&env_dir).join(name);
        if p.is_file() {
            return Ok(p);
        }
    }
    if let Ok(out) = std::process::Command::new("fc-list")
        .args(["--format", "%{file}\n"])
        .output()
    {
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            let p = Path::new(line.trim());
            if p.file_name().and_then(|n| n.to_str()) == Some(name) && p.is_file() {
                return Ok(p.to_path_buf());
            }
        }
    }
    for dir in [
        "/usr/share/fonts/truetype/dejavu",
        "/usr/share/fonts/dejavu",
        "/usr/share/fonts/TTF",
    ] {
        let p = Path::new(dir).join(name);
        if p.is_file() {
            return Ok(p);
        }
    }
    Err(format!("missing font `{name}`"))
}

fn main() -> Result<(), String> {
    let mut bundle = FontBundle::from_paths(
        &find_font("DejaVuSans.ttf")?,
        &find_font("DejaVuSans-Bold.ttf")?,
        &find_font("DejaVuSansMono.ttf")?,
        &find_font("DejaVuSansMono-Bold.ttf")?,
    )
    .map_err(|e| e.to_string())?;
    if let Ok(p) = find_font("DejaVuSans-ExtraLight.ttf") {
        bundle = bundle
            .add_named_face_path("DejaVu Sans", FontFamily::Sans, FontWeight::ExtraLight, false, &p)
            .map_err(|e| e.to_string())?;
    }
    if let Ok(p) = find_font("DejaVuSans-Oblique.ttf") {
        bundle = bundle
            .add_named_face_path("DejaVu Sans", FontFamily::Sans, FontWeight::Regular, true, &p)
            .map_err(|e| e.to_string())?;
    }

    let measurer = FontMeasurer::from_bundle(&bundle).map_err(|e| e.to_string())?;
    let mut raster = CpuRasterizer::new(&bundle).map_err(|e| e.to_string())?;

    // Register a small crisp checkerboard avatar image.
    let mut avatar = Vec::with_capacity(16 * 16 * 4);
    for y in 0..16 {
        for x in 0..16 {
            let even = ((x / 4) + (y / 4)) % 2 == 0;
            if even {
                avatar.extend_from_slice(&[53, 194, 100, 255]);
            } else {
                avatar.extend_from_slice(&[28, 34, 32, 255]);
            }
        }
    }
    raster
        .register_image_rgba("avatar", 16, 16, avatar)
        .map_err(|e| e.to_string())?;
    let mut image_sizes = BTreeMap::new();
    image_sizes.insert("avatar".to_owned(), (16_u32, 16_u32));

    let ring_icon = IconShape {
        paths: vec![IconPath {
            d: "M12 2a10 10 0 100 20 10 10 0 100-20zm0 5a5 5 0 110 10 5 5 0 110-10z".into(),
            fill: true,
            stroke: false,
            even_odd: true,
            opacity: 0.85,
        }],
        stroke_width: 1.5,
    };

    let thresholds = [
        SizeClassThreshold {
            max_width: 640.0,
            name: "narrow".into(),
        },
        SizeClassThreshold {
            max_width: 1200.0,
            name: "wide".into(),
        },
    ];
    let size_class = resolve_size_class(960.0, &thresholds);

    let theme = Theme::dark();
    let header = row([
        icon(ring_icon).size(20.0).rotate(15.0).color(theme.link),
        text(format!("Primitives Showcase ({size_class})"))
            .size(18.0)
            .weight(FontWeight::Bold)
            .color(theme.fg),
        image("avatar")
            .width(28.0)
            .height(28.0)
            .fit(ImageFit::Cover)
            .radius(Radius::all(6.0)),
    ])
    .gap(12.0)
    .align(Align::Center);

    let card = column([
        header,
        text("Light 300 mapped via CSS Fonts Level 4 to ExtraLight")
            .size(13.0)
            .weight(FontWeight::Light)
            .font_stack(vec!["DejaVu Sans".into()])
            .color(theme.muted),
        rich_text([
            span("Regular "),
            span("italic").italic(true).color(theme.link),
            span(" · "),
            span("underline").underline(true),
            span(" · "),
            span("strike").strikethrough(true),
            span(" · 1234567890").tabular_nums(true),
        ])
        .size(13.0)
        .line_height(20.0)
        .color(theme.fg),
        text("pre   preserved   spacing")
            .mono()
            .white_space(WhiteSpace::Pre)
            .size(12.0)
            .color(theme.subtle),
    ])
    .width_share(0.85)
    .padding(16.0)
    .gap(8.0)
    .radius(Radius::all(10.0))
    .shadow(BoxShadow::new(0.0, 8.0, 16.0, 0.0, Color::rgba(0, 0, 0, 140)))
    .gradient(LinearGradient::new(
        135.0,
        vec![
            GradientStop::new(0.0, theme.panel),
            GradientStop::new(1.0, theme.surface),
        ],
    ))
    .border_top(2.0, theme.accent, BorderStyle::Dashed)
    .border_bottom(2.0, theme.link, BorderStyle::Dotted)
    .outline(
        1.0,
        3.0,
        Color::rgba(theme.link.r, theme.link.g, theme.link.b, 160),
        BorderStyle::Solid,
    );

    let scroll_demo = scroll(
        ScrollAxis::Y,
        "demo-scroll",
        column(
            (0..6)
                .map(|i| text(format!("Scroll item {i}")).size(12.0))
                .collect::<Vec<_>>(),
        ),
    )
    .max_height(64.0)
    .edge_fade(EdgeFade {
        top: 0.0,
        right: 0.0,
        bottom: 20.0,
        left: 0.0,
        solid_fraction: 0.0,
    });

    let sticky_demo = virtual_list(
        "demo-vl",
        4,
        0,
        vec!["h".into(), "a".into(), "b".into(), "c".into()],
        vec![
            empty()
                .id("sticky-top")
                .height(18.0)
                .bg(Color::rgb(42, 64, 52))
                .sticky(true),
            text("Row A").size(12.0),
            text("Row B").size(12.0),
            text("Row C").size(12.0),
        ],
    );

    let badge_overlay = text("Z=5").size(11.0).bold().color(Color::WHITE);
    let root = stack([
        column([card, scroll_demo, sticky_demo.height(60.0)])
            .padding(24.0)
            .gap(16.0)
            .margin(SignedEdges::ZERO),
        row([badge_overlay])
            .bg(Color::rgb(53, 194, 100))
            .padding((8.0, 3.0))
            .radius(Radius::all(4.0))
            .z_index(5)
            .at(Some(12.0), Some(16.0), None, None),
    ]);

    let mut scrolls = BTreeMap::new();
    scrolls.insert("demo-vl".to_owned(), 24.0_f32);
    let extras = LayoutExtras::new().with_image_sizes(&image_sizes);
    let out = layout_with_extras(
        &LayoutInput {
            root: &root.root,
            viewport_w: 640.0,
            viewport_h: 420.0,
            scale_factor: 1.0,
            bg: theme.bg,
            frame_seq: 1,
            last_input_seq: 0,
            last_input_ts_ns: 0,
            hovered_id: None,
            focused_id: None,
            caret: None,
            scroll_offsets: &scrolls,
            child_views: &BTreeMap::new(),
            measurer: &measurer,
            untrusted_bounds: ViewBounds::untrusted(),
        },
        &extras,
    );
    let img = raster.render(&out.display_list).map_err(|e| e.to_string())?;
    if let Some(dir) = std::env::args().nth(1) {
        let out_dir = PathBuf::from(dir);
        std::fs::create_dir_all(&out_dir).map_err(|e| e.to_string())?;
        img.write_png(&out_dir.join("primitives_showcase.png"))
            .map_err(|e| e.to_string())?;
        let json = serde_json::to_string_pretty(&out.display_list).map_err(|e| e.to_string())?;
        std::fs::write(out_dir.join("primitives_showcase.json"), json).map_err(|e| e.to_string())?;
        println!("wrote {}", out_dir.display());
    } else {
        println!(
            "rendered {}x{} ({} cmds)",
            img.width,
            img.height,
            out.display_list.cmds.len()
        );
    }
    Ok(())
}
