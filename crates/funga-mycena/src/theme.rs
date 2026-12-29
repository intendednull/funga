//! Built-in neutral colour themes and configurable host UI settings.
//!
//! Both [`Theme::dark`] and [`Theme::light`] maintain at least WCAG 2.1 AA contrast (`4.5:1`) for
//! primary, muted, subtle, link, and accent-button text against their surfaces.

use crate::color::Color;
use crate::proto::ColorScheme;
use funga_stroma::State;
use serde::{Deserialize, Serialize};

/// Neutral colour palette used by default view constructors, host tooltips, selection highlights,
/// scrollbars, and confirmation dialogs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, State)]
#[state(name = "mycena/Theme@1")]
pub struct Theme {
    /// Window background.
    pub bg: Color,
    /// Secondary card or container surface.
    pub surface: Color,
    /// Elevated panel, tooltip, or input surface.
    pub panel: Color,
    /// Standard control border.
    pub border: Color,
    /// Subtle divider line.
    pub divider: Color,
    /// Primary text and icon colour.
    pub fg: Color,
    /// Secondary label text colour.
    pub muted: Color,
    /// Placeholder and caption text colour.
    pub subtle: Color,
    /// Primary accent fill (buttons, focused input borders).
    pub accent: Color,
    /// Disabled accent fill.
    pub accent_disabled: Color,
    /// Text colour on [`Self::accent`].
    pub accent_fg: Color,
    /// Muted text colour on [`Self::accent_disabled`].
    pub accent_disabled_fg: Color,
    /// Hyperlink text colour.
    pub link: Color,
    /// Hyperlink hover colour.
    pub link_hover: Color,
    /// Highlight colour for security warnings (such as external link hosts).
    pub warning: Color,
    /// Overlay scrollbar thumb colour.
    pub scrollbar: Color,
    /// Document text selection fill.
    pub selection: Color,
    /// Focused text-input selection fill.
    pub input_selection: Color,
    /// Focused text-input selected text colour.
    pub input_selection_fg: Color,
}

impl Theme {
    /// Built-in neutral dark theme.
    pub const fn dark() -> Self {
        Self {
            bg: Color::rgb(20, 22, 26),
            surface: Color::rgb(28, 31, 38),
            panel: Color::rgb(36, 40, 48),
            border: Color::rgb(54, 60, 72),
            divider: Color::rgb(42, 47, 58),
            fg: Color::rgb(236, 239, 244),
            muted: Color::rgb(166, 176, 192),
            subtle: Color::rgb(144, 156, 174),
            accent: Color::rgb(37, 99, 235),
            accent_disabled: Color::rgb(30, 58, 110),
            accent_fg: Color::rgb(255, 255, 255),
            accent_disabled_fg: Color::rgb(176, 186, 204),
            link: Color::rgb(96, 165, 250),
            link_hover: Color::rgb(147, 197, 253),
            warning: Color::rgb(245, 158, 11),
            scrollbar: Color::rgba(148, 163, 184, 102),
            selection: Color::rgba(59, 130, 246, 96),
            input_selection: Color::rgb(29, 78, 216),
            input_selection_fg: Color::rgb(255, 255, 255),
        }
    }

    /// Built-in neutral light theme.
    pub const fn light() -> Self {
        Self {
            bg: Color::rgb(255, 255, 255),
            surface: Color::rgb(246, 247, 249),
            panel: Color::rgb(236, 238, 242),
            border: Color::rgb(208, 213, 221),
            divider: Color::rgb(228, 231, 236),
            fg: Color::rgb(24, 27, 32),
            muted: Color::rgb(71, 84, 103),
            subtle: Color::rgb(83, 94, 112),
            accent: Color::rgb(29, 78, 216),
            accent_disabled: Color::rgb(147, 180, 245),
            accent_fg: Color::rgb(255, 255, 255),
            accent_disabled_fg: Color::rgb(236, 239, 244),
            link: Color::rgb(29, 78, 216),
            link_hover: Color::rgb(30, 64, 175),
            warning: Color::rgb(180, 83, 9),
            scrollbar: Color::rgba(100, 116, 139, 102),
            selection: Color::rgba(37, 99, 235, 72),
            input_selection: Color::rgb(37, 99, 235),
            input_selection_fg: Color::rgb(255, 255, 255),
        }
    }
    /// Pick [`Self::light`] for [`ColorScheme::Light`] and [`Self::dark`] otherwise.
    pub const fn for_scheme(scheme: ColorScheme) -> Self {
        match scheme {
            ColorScheme::Light => Self::light(),
            ColorScheme::Dark | ColorScheme::Unknown => Self::dark(),
        }
    }
}

impl Default for Theme {
    fn default() -> Self {
        Self::dark()
    }
}

/// Logical-width thresholds separating [`crate::ViewportClass::Compact`], `Medium`, and `Wide`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ViewportBreakpoints {
    /// Widths strictly below this threshold resolve to `Compact`.
    pub compact_below: f32,
    /// Widths at or above `compact_below` and strictly below this resolve to `Medium`; wider
    /// viewports resolve to `Wide`.
    pub medium_below: f32,
}

impl Default for ViewportBreakpoints {
    fn default() -> Self {
        Self {
            compact_below: 960.0,
            medium_below: 1440.0,
        }
    }
}

/// Configurable labels shown in host-owned foreign-link hover previews and confirmation dialogs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeignLinkStrings {
    /// Prefix placed before the owner name in the confirmation title (e.g. `"Open external link from"`).
    pub dialog_title_prefix: String,
    /// Prefix placed before the ASCII host name (e.g. `"Host: "`).
    pub host_prefix: String,
    /// Cancel button label.
    pub cancel_label: String,
    /// Confirm/open button label.
    pub open_label: String,
    /// Prefix for the dialog's accessible name.
    pub confirm_a11y_prefix: String,
}

impl Default for ForeignLinkStrings {
    fn default() -> Self {
        Self {
            dialog_title_prefix: "Open external link from".to_owned(),
            host_prefix: "Host: ".to_owned(),
            cancel_label: "Cancel".to_owned(),
            open_label: "Open".to_owned(),
            confirm_a11y_prefix: "Confirm opening link ".to_owned(),
        }
    }
}

/// Configurable text chrome for embedded untrusted view slots.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmbeddedSlotChrome {
    /// Prefix prepended to the slot title in its header strip (e.g. `"Embedded · "`).
    pub header_prefix: String,
    /// Default fallback text shown when an embedded view fails validation or is absent.
    pub fallback_text: String,
}

impl Default for EmbeddedSlotChrome {
    fn default() -> Self {
        Self {
            header_prefix: "Embedded · ".to_owned(),
            fallback_text: "Embedded view unavailable".to_owned(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dark_and_light_themes_meet_wcag_aa_contrast() {
        for (name, t) in [("dark", Theme::dark()), ("light", Theme::light())] {
            for (bg_name, bg) in [("bg", t.bg), ("surface", t.surface), ("panel", t.panel)] {
                assert!(
                    t.fg.contrast_ratio(bg) >= 7.0,
                    "{name} fg on {bg_name}: {}",
                    t.fg.contrast_ratio(bg)
                );
                assert!(
                    t.muted.contrast_ratio(bg) >= 4.5,
                    "{name} muted on {bg_name}: {}",
                    t.muted.contrast_ratio(bg)
                );
                assert!(
                    t.subtle.contrast_ratio(bg) >= 4.5,
                    "{name} subtle on {bg_name}: {}",
                    t.subtle.contrast_ratio(bg)
                );
                assert!(
                    t.link.contrast_ratio(bg) >= 4.5,
                    "{name} link on {bg_name}: {}",
                    t.link.contrast_ratio(bg)
                );
            }
            assert!(
                t.accent_fg.contrast_ratio(t.accent) >= 4.5,
                "{name} accent_fg on accent: {}",
                t.accent_fg.contrast_ratio(t.accent)
            );
            assert!(
                t.input_selection_fg.contrast_ratio(t.input_selection) >= 4.5,
                "{name} input_selection_fg on input_selection: {}",
                t.input_selection_fg.contrast_ratio(t.input_selection)
            );
        }
    }
}
