//! System sans-serif, monospace, script-fallback, and colour-emoji font discovery for native
//! windows (`window` feature).
//!
//! Uses `skrifa` (already required by the `fonts` feature) to inspect OpenType/TrueType metadata
//! without adding extra runtime or C library dependencies. On Unix desktops it queries `fc-match`
//! first so user fontconfig preferences and system fallback chains are respected, then falls back
//! to scanning standard system font directories in fixed order (system directories before user
//! directories).

use crate::font::{FontBundle, FontBytes, FontError, FontList, OtherFonts};
use skrifa::raw::TableProvider;
use skrifa::{FontRef, MetadataProvider};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

const MAX_SCAN_DEPTH: usize = 5;
const SCAN_TIME_BUDGET: Duration = Duration::from_secs(5);

/// Discover ordinary system sans-serif and monospace fonts (regular and bold) along with a
/// lazy system fallback [`FontList`] for other scripts and colour emoji.
pub fn load_system_fonts() -> Result<FontBundle, FontError> {
    #[cfg(all(unix, not(target_os = "macos")))]
    if let Some(mut bundle) = load_via_fontconfig() {
        bundle.others = OtherFonts::new(SystemFontList::new());
        return Ok(bundle);
    }

    let dirs = standard_font_dirs();
    let mut bundle = load_fonts_from_dirs(&dirs)?;
    bundle.others = OtherFonts::new(SystemFontList::new());
    Ok(bundle)
}

#[cfg(all(unix, not(target_os = "macos")))]
fn load_via_fontconfig() -> Option<FontBundle> {
    let regular = fc_match_bytes("sans-serif:weight=regular")?;
    let bold = fc_match_bytes("sans-serif:weight=bold").unwrap_or_else(|| regular.clone());
    let mono = fc_match_bytes("monospace:weight=regular")?;
    let mono_bold = fc_match_bytes("monospace:weight=bold").unwrap_or_else(|| mono.clone());
    Some(FontBundle::from_bytes(regular, bold, mono, mono_bold))
}

#[cfg(all(unix, not(target_os = "macos")))]
fn fc_match_bytes(pattern: &str) -> Option<Vec<u8>> {
    let output = std::process::Command::new("fc-match")
        .args(["--format", "%{file}\n%{index}\n", pattern])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?;
    let mut lines = text.lines();
    let path_str = lines.next()?.trim();
    let index: u32 = lines.next().unwrap_or("0").trim().parse().unwrap_or(0);
    // `FontBundle::from_bytes` reads face index 0; skip non-zero TTC entries so the directory
    // scan can pick a standalone regular/bold face instead.
    if path_str.is_empty() || index != 0 {
        return None;
    }
    let path = Path::new(path_str);
    let bytes = std::fs::read(path).ok()?;
    let font = validate_font(path, &bytes, 0)?;
    if !has_latin_letters(&font) {
        return None;
    }
    Some(bytes)
}

fn validate_font<'a>(path: &Path, bytes: &'a [u8], index: u32) -> Option<FontRef<'a>> {
    let font = match FontRef::from_index(bytes, index & 0xffff) {
        Ok(f) => f,
        Err(e) => {
            funga_stroma::log(&format!("mycena: skipping unreadable font `{}`: {e}", path.display()));
            return None;
        }
    };
    // Verify every table record fits within the file so truncated files are skipped instead of
    // failing later during measurement or rasterization.
    let len = bytes.len();
    for rec in font.table_directory.table_records() {
        let start = rec.offset.get() as usize;
        let size = rec.length.get() as usize;
        if start.checked_add(size).is_none_or(|end| end > len) {
            funga_stroma::log(&format!(
                "mycena: skipping truncated font `{}` (table `{}` exceeds file length {len})",
                path.display(),
                rec.tag.get()
            ));
            return None;
        }
    }
    if let Err(e) = font.head() {
        funga_stroma::log(&format!(
            "mycena: skipping damaged font `{}` (head): {e}",
            path.display()
        ));
        return None;
    }
    if let Err(e) = font.hhea() {
        funga_stroma::log(&format!(
            "mycena: skipping damaged font `{}` (hhea): {e}",
            path.display()
        ));
        return None;
    }
    if let Err(e) = font.cmap() {
        funga_stroma::log(&format!(
            "mycena: skipping damaged font `{}` (cmap): {e}",
            path.display()
        ));
        return None;
    }
    if let Err(e) = font.hmtx() {
        funga_stroma::log(&format!(
            "mycena: skipping damaged font `{}` (hmtx): {e}",
            path.display()
        ));
        return None;
    }
    Some(font)
}

fn has_latin_letters(font: &FontRef<'_>) -> bool {
    let cmap = font.charmap();
    ['A', 'M', 'Z', 'a', 'e', 'm', 'z']
        .iter()
        .all(|&ch| cmap.map(ch).is_some())
}

/// System directories come first and user directories last so a large user font folder cannot
/// starve system discovery.
fn standard_font_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        dirs.push(PathBuf::from("/usr/share/fonts"));
        dirs.push(PathBuf::from("/usr/local/share/fonts"));
        dirs.push(PathBuf::from("/run/current-system/sw/share/fonts"));
        if let Some(xdg) = std::env::var_os("XDG_DATA_HOME") {
            dirs.push(PathBuf::from(xdg).join("fonts"));
        } else if let Some(home) = std::env::var_os("HOME") {
            dirs.push(PathBuf::from(home).join(".local/share/fonts"));
        }
    }
    #[cfg(target_os = "macos")]
    {
        dirs.push(PathBuf::from("/System/Library/Fonts/Supplemental"));
        dirs.push(PathBuf::from("/System/Library/Fonts"));
        dirs.push(PathBuf::from("/Library/Fonts"));
        if let Some(home) = std::env::var_os("HOME") {
            dirs.push(PathBuf::from(home).join("Library/Fonts"));
        }
    }
    #[cfg(target_os = "windows")]
    {
        if let Some(windir) = std::env::var_os("WINDIR") {
            dirs.push(PathBuf::from(windir).join("Fonts"));
        } else {
            dirs.push(PathBuf::from("C:\\Windows\\Fonts"));
        }
        if let Some(local) = std::env::var_os("LOCALAPPDATA") {
            dirs.push(PathBuf::from(local).join("Microsoft\\Windows\\Fonts"));
        }
    }
    dirs
}

#[derive(Clone)]
struct Candidate {
    score: u32,
    bytes: Vec<u8>,
}

struct Slots {
    sans_reg: Option<Candidate>,
    sans_bold: Option<Candidate>,
    mono_reg: Option<Candidate>,
    mono_bold: Option<Candidate>,
}

impl Slots {
    fn new() -> Self {
        Self {
            sans_reg: None,
            sans_bold: None,
            mono_reg: None,
            mono_bold: None,
        }
    }

    fn complete(&self) -> bool {
        self.sans_reg.is_some() && self.sans_bold.is_some() && self.mono_reg.is_some() && self.mono_bold.is_some()
    }

    fn consider(slot: &mut Option<Candidate>, score: u32, bytes: Vec<u8>) {
        if slot.as_ref().is_none_or(|cur| score < cur.score) {
            *slot = Some(Candidate { score, bytes });
        }
    }
}

fn preferred_family_rank(name_lower: &str, is_mono: bool) -> u32 {
    if is_mono {
        if name_lower.contains("dejavu") && name_lower.contains("mono") {
            0
        } else if name_lower.contains("liberation") && name_lower.contains("mono") {
            1
        } else if name_lower.contains("noto") && name_lower.contains("mono") {
            2
        } else if name_lower.contains("jetbrains") || name_lower.contains("consolas") || name_lower.contains("menlo") {
            3
        } else if name_lower.contains("mono") || name_lower.contains("courier") {
            5
        } else {
            10
        }
    } else if name_lower.contains("dejavu") && name_lower.contains("sans") && !name_lower.contains("condensed") {
        0
    } else if name_lower.contains("liberation") && name_lower.contains("sans") {
        1
    } else if name_lower.contains("noto") && name_lower.contains("sans") {
        2
    } else if name_lower.contains("segoe") || name_lower.contains("helvetica") || name_lower.contains("arial") {
        3
    } else if name_lower.contains("sans") {
        5
    } else {
        10
    }
}

fn is_font_file(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("ttf") || ext.eq_ignore_ascii_case("otf"))
}

fn inspect_file(path: &Path, slots: &mut Slots) {
    let Ok(bytes) = std::fs::read(path) else {
        return;
    };
    let Some(font) = validate_font(path, &bytes, 0) else {
        return;
    };
    if !has_latin_letters(&font) {
        return;
    }
    let (weight, italic, panose_mono) = font
        .os2()
        .map(|os2| {
            let w = os2.us_weight_class();
            let sel = os2.fs_selection().bits();
            let is_italic = (sel & 0x0001) != 0 || (sel & 0x0200) != 0;
            let panose_mono = os2.panose_10().get(3).copied() == Some(9);
            (w, is_italic, panose_mono)
        })
        .unwrap_or((400, false, false));
    if italic {
        return;
    }
    let post_mono = font.post().is_ok_and(|p| p.is_fixed_pitch() != 0);
    let file_lower = path
        .file_name()
        .and_then(|n| n.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    if file_lower.contains("italic")
        || file_lower.contains("oblique")
        || file_lower.contains("emoji")
        || file_lower.contains("symbol")
    {
        return;
    }
    let is_mono = post_mono || panose_mono || file_lower.contains("mono");
    let rank = preferred_family_rank(&file_lower, is_mono);

    if (300..=550).contains(&weight) {
        let score = rank
            .saturating_mul(1000)
            .saturating_add(u32::from(weight.abs_diff(400)));
        if is_mono {
            Slots::consider(&mut slots.mono_reg, score, bytes);
        } else {
            Slots::consider(&mut slots.sans_reg, score, bytes);
        }
    } else if (600..=850).contains(&weight) {
        let score = rank
            .saturating_mul(1000)
            .saturating_add(u32::from(weight.abs_diff(700)));
        if is_mono {
            Slots::consider(&mut slots.mono_bold, score, bytes);
        } else {
            Slots::consider(&mut slots.sans_bold, score, bytes);
        }
    }
}

fn scan_dir(dir: &Path, depth: usize, deadline: Instant, slots: &mut Slots) {
    if depth > MAX_SCAN_DEPTH || Instant::now() >= deadline {
        return;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
    paths.sort();
    let mut subdirs = Vec::new();
    for path in paths {
        if Instant::now() >= deadline {
            return;
        }
        if path.is_dir() {
            subdirs.push(path);
        } else if is_font_file(&path) {
            inspect_file(&path, slots);
            if slots.complete()
                && slots.sans_reg.as_ref().is_some_and(|c| c.score < 1000)
                && slots.mono_reg.as_ref().is_some_and(|c| c.score < 1000)
            {
                return;
            }
        }
    }
    for sub in subdirs {
        scan_dir(&sub, depth.saturating_add(1), deadline, slots);
    }
}

/// Discover sans-serif and monospace fonts from an explicit list of directories.
pub(crate) fn load_fonts_from_dirs(dirs: &[PathBuf]) -> Result<FontBundle, FontError> {
    let mut slots = Slots::new();
    let deadline = Instant::now() + SCAN_TIME_BUDGET;
    let mut searched = Vec::new();
    for dir in dirs {
        if Instant::now() >= deadline {
            break;
        }
        searched.push(dir.display().to_string());
        scan_dir(dir, 0, deadline, &mut slots);
    }
    match (slots.sans_reg, slots.mono_reg) {
        (Some(sans), Some(mono)) => {
            let sans_bold = slots.sans_bold.map_or_else(|| sans.bytes.clone(), |c| c.bytes);
            let mono_bold = slots.mono_bold.map_or_else(|| mono.bytes.clone(), |c| c.bytes);
            Ok(FontBundle::from_bytes(sans.bytes, sans_bold, mono.bytes, mono_bold))
        }
        (None, None) => Err(FontError::NoSystemFonts {
            missing: "sans-serif or monospace",
            searched,
        }),
        (None, Some(_)) => Err(FontError::NoSystemFonts {
            missing: "sans-serif",
            searched,
        }),
        (Some(_), None) => Err(FontError::NoSystemFonts {
            missing: "monospace",
            searched,
        }),
    }
}

/// Lazy system fallback font list used by [`load_system_fonts`] for scripts outside the base Latin
/// sans/mono faces (CJK, Hangul, Arabic, etc.) and colour emoji.
struct SystemFontList {
    fallbacks: OnceLock<Vec<(PathBuf, u32)>>,
    emojis: OnceLock<Vec<(PathBuf, u32)>>,
}

impl SystemFontList {
    fn new() -> Self {
        Self {
            fallbacks: OnceLock::new(),
            emojis: OnceLock::new(),
        }
    }

    fn fallback_paths(&self) -> &[(PathBuf, u32)] {
        self.fallbacks.get_or_init(discover_fallback_paths)
    }

    fn emoji_paths(&self) -> &[(PathBuf, u32)] {
        self.emojis.get_or_init(discover_emoji_paths)
    }
}

fn read_font_entry(path: &Path, index: u32) -> (FontBytes, u32) {
    match std::fs::read(path) {
        Ok(bytes) => (FontBytes::new(bytes), index),
        Err(e) => {
            funga_stroma::log(&format!(
                "mycena: skipping unreadable fallback font `{}`: {e}",
                path.display()
            ));
            // Empty bytes are ignored by `FontMeasurer` so the next fallback font is tried.
            (FontBytes::new(Vec::<u8>::new()), 0)
        }
    }
}

impl FontList for SystemFontList {
    fn font(&self, n: usize) -> Option<(FontBytes, u32)> {
        let (path, idx) = self.fallback_paths().get(n)?;
        Some(read_font_entry(path, *idx))
    }

    fn family(&self, name: &str, bold: bool, italic: bool) -> Option<(FontBytes, u32)> {
        #[cfg(all(unix, not(target_os = "macos")))]
        {
            let weight = if bold { "bold" } else { "regular" };
            let slant = if italic { "italic" } else { "roman" };
            let pattern = format!("{name}:weight={weight}:slant={slant}");
            let output = std::process::Command::new("fc-match")
                .args(["--format", "%{file}\t%{index}\n", &pattern])
                .output()
                .ok()?;
            if !output.status.success() {
                return None;
            }
            let text = String::from_utf8(output.stdout).ok()?;
            let line = text.lines().next()?;
            let (file, idx_str) = line.split_once('\t')?;
            let idx: u32 = idx_str.trim().parse::<u32>().unwrap_or(0) & 0xffff;
            let bytes = std::fs::read(file.trim()).ok()?;
            Some((FontBytes::new(bytes), idx))
        }
        #[cfg(not(all(unix, not(target_os = "macos"))))]
        {
            let _ = (name, bold, italic);
            None
        }
    }

    fn emoji(&self, n: usize) -> Option<(FontBytes, u32)> {
        let (path, idx) = self.emoji_paths().get(n)?;
        Some(read_font_entry(path, *idx))
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
fn fc_sort_entries(pattern: &str, color_only: Option<bool>) -> Vec<(PathBuf, u32)> {
    let Ok(output) = std::process::Command::new("fc-match")
        .args(["--sort", "--format", "%{file}\t%{index}\t%{color}\n", pattern])
        .output()
    else {
        return Vec::new();
    };
    if !output.status.success() {
        return Vec::new();
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for line in text.lines() {
        let mut parts = line.split('\t');
        let Some(file) = parts.next().map(str::trim).filter(|s| !s.is_empty()) else {
            continue;
        };
        let path = PathBuf::from(file);
        let is_sfnt = is_font_file(&path)
            || path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("ttc") || e.eq_ignore_ascii_case("otc"));
        if !is_sfnt {
            continue;
        }
        // Fontconfig packs variable-font named-instance ids in the upper 16 bits of `%{index}`.
        let idx: u32 = parts.next().unwrap_or("0").trim().parse::<u32>().unwrap_or(0) & 0xffff;
        let is_color = parts.next().is_some_and(|c| c.trim().eq_ignore_ascii_case("true"));
        if let Some(want_color) = color_only
            && is_color != want_color
        {
            continue;
        }
        let key = (path, idx);
        if seen.insert(key.clone()) {
            out.push(key);
        }
    }
    out
}

fn discover_fallback_paths() -> Vec<(PathBuf, u32)> {
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let entries = fc_sort_entries("sans-serif", Some(false));
        if !entries.is_empty() {
            return entries;
        }
    }
    collect_dir_fonts(false)
}

fn discover_emoji_paths() -> Vec<(PathBuf, u32)> {
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let entries = fc_sort_entries("emoji", Some(true));
        if !entries.is_empty() {
            return entries;
        }
    }
    collect_dir_fonts(true)
}

fn collect_dir_fonts(emoji_only: bool) -> Vec<(PathBuf, u32)> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let deadline = Instant::now() + SCAN_TIME_BUDGET;
    for dir in standard_font_dirs() {
        collect_dir_fonts_rec(&dir, 0, deadline, emoji_only, &mut seen, &mut out);
    }
    out
}

fn collect_dir_fonts_rec(
    dir: &Path,
    depth: usize,
    deadline: Instant,
    emoji_only: bool,
    seen: &mut HashSet<PathBuf>,
    out: &mut Vec<(PathBuf, u32)>,
) {
    if depth > MAX_SCAN_DEPTH || Instant::now() >= deadline {
        return;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
    paths.sort();
    let mut subdirs = Vec::new();
    for path in paths {
        if Instant::now() >= deadline {
            return;
        }
        if path.is_dir() {
            subdirs.push(path);
        } else if is_font_file(&path)
            || path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("ttc"))
        {
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .map(str::to_ascii_lowercase)
                .unwrap_or_default();
            let looks_emoji = name.contains("emoji") || name.contains("seguiemj");
            if emoji_only != looks_emoji {
                continue;
            }
            if seen.insert(path.clone()) {
                out.push((path, 0));
            }
        }
    }
    for sub in subdirs {
        collect_dir_fonts_rec(&sub, depth.saturating_add(1), deadline, emoji_only, seen, out);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use crate::font::{FontMeasurer, TextMeasurer};

    #[cfg(target_os = "linux")]
    const MANY_USER_FONTS: usize = 512;

    #[test]
    fn finds_system_sans_and_monospace_fonts() {
        let bundle = load_system_fonts().expect("system sans and mono fonts should be discoverable");
        let measurer = FontMeasurer::from_bundle(&bundle).expect("discovered fonts should parse");
        assert!(measurer.has_glyph('A', crate::FontWeight::Regular, crate::FontFamily::Sans));
        assert!(measurer.has_glyph('A', crate::FontWeight::Regular, crate::FontFamily::Mono));
    }

    #[test]
    fn empty_dirs_return_actionable_error() {
        let err = load_fonts_from_dirs(&[]).expect_err("empty directory list must fail");
        let msg = err.to_string();
        assert!(msg.contains("no system"), "{msg}");
        assert!(msg.contains(".fonts(...)"), "{msg}");
    }

    /// A folder of its own, with these files as links to or copies of real fonts.
    #[cfg(target_os = "linux")]
    fn folder(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("mycena-fonts-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }
    #[cfg(target_os = "linux")] // fontconfig finds the real fonts for it
    fn real(pattern: &str) -> Vec<u8> {
        fc_match_bytes(pattern).expect("DejaVu for the test")
    }
    fn letters(bundle: &FontBundle) -> bool {
        FontMeasurer::from_bundle(bundle)
            .is_ok_and(|m| m.has_glyph('A', crate::FontWeight::Regular, crate::FontFamily::Sans))
    }

    #[test]
    #[cfg(target_os = "linux")] // fontconfig finds the real fonts for it
    fn many_fonts_of_the_user_do_not_hide_those_of_the_system() {
        let (user, system) = (folder("user"), folder("system"));
        let mono = real("DejaVu Sans Mono");
        std::fs::write(user.join("m0.ttf"), &mono).unwrap();
        for i in 1..MANY_USER_FONTS {
            std::fs::hard_link(user.join("m0.ttf"), user.join(format!("m{i}.ttf"))).unwrap();
        }
        std::fs::write(system.join("DejaVuSans.ttf"), real("DejaVu Sans")).unwrap();
        let got = load_fonts_from_dirs(&[user, system]);
        assert!(got.is_ok(), "{:?}", got.err());
    }

    #[test]
    #[cfg(target_os = "linux")] // fontconfig finds the real fonts for it
    fn a_font_without_letters_is_not_the_sans() {
        let dir = folder("symbols");
        // The fixture has no letters. Its tables say "monospaced"; those of a font of symbols don't.
        let mut symbols = include_bytes!("../tests/fixtures/emoji/emoji.ttf").to_vec();
        let u32_at = |b: &[u8], at: usize| u32::from_be_bytes(b[at..at + 4].try_into().unwrap()) as usize;
        for table in 0..usize::from(symbols[5]) {
            let entry = 12 + 16 * table;
            let at = u32_at(&symbols, entry + 8);
            match &symbols[entry..entry + 4] {
                b"post" => symbols[at + 12..at + 16].fill(0),
                b"OS/2" => symbols[at + 35] = 0,
                _ => {}
            }
        }
        std::fs::write(dir.join("NotoSansSymbols-Regular.ttf"), symbols).unwrap();
        std::fs::write(dir.join("OpenSans-Regular.ttf"), real("DejaVu Sans")).unwrap();
        std::fs::write(dir.join("DejaVuSansMono.ttf"), real("DejaVu Sans Mono")).unwrap();
        assert!(letters(&load_fonts_from_dirs(&[dir]).unwrap()));
    }

    #[test]
    #[cfg(target_os = "linux")] // fontconfig finds the real fonts for it
    fn a_damaged_font_is_passed_over() {
        let (broken, good) = (folder("broken"), folder("good"));
        let sans = real("DejaVu Sans");
        for cut in [sans.len() / 2, 4_000, 600] {
            std::fs::write(broken.join("DejaVuSans.ttf"), &sans[..cut]).unwrap();
            std::fs::write(good.join("DejaVuSans.ttf"), &sans).unwrap();
            std::fs::write(good.join("DejaVuSansMono.ttf"), real("DejaVu Sans Mono")).unwrap();
            let bundle = load_fonts_from_dirs(&[broken.clone(), good.clone()]).unwrap();
            assert!(
                letters(&bundle),
                "cut at {cut}: {:?}",
                FontMeasurer::from_bundle(&bundle).err()
            );
        }
    }

    /// With the fonts of Google's Noto alone, if they are here (`NOTO_DIR`), and no `fc-match`.
    #[test]
    fn noto_alone_gives_letters() {
        let Some(dir) = std::env::var_os("NOTO_DIR") else {
            return;
        };
        let mut slots = Slots::new();
        scan_dir(Path::new(&dir), 0, Instant::now() + SCAN_TIME_BUDGET, &mut slots);
        println!(
            "scores {:?} {:?}",
            slots.sans_reg.as_ref().map(|c| c.score),
            slots.mono_reg.as_ref().map(|c| c.score)
        );
        let bundle = load_fonts_from_dirs(&[PathBuf::from(dir)]).unwrap();
        assert!(letters(&bundle));
    }

    /// Whether this computer has a font for that language. Only fontconfig can be asked; macOS has them all.
    fn has_font_for(language: &str) -> bool {
        let list = || {
            std::process::Command::new("fc-list")
                .arg(format!(":lang={language}"))
                .output()
        };
        cfg!(target_os = "macos") || list().is_ok_and(|out| out.status.success() && !out.stdout.is_empty())
    }

    /// What a person may type into the first field of a first window, as far as this computer has fonts for it.
    #[test]
    fn a_window_has_other_scripts_and_emoji() {
        let m = FontMeasurer::from_bundle(&load_system_fonts().unwrap()).unwrap();
        for (language, text) in [("ja", "日本"), ("ko", "한"), ("und-zsye", "🙂")] {
            if !has_font_for(language) {
                println!("not looked at, since there is no font for it: {text}");
                continue;
            }
            let missing = m.missing_glyphs(text, crate::FontWeight::Regular, crate::FontFamily::Sans);
            assert!(missing.is_empty(), "{missing:?}");
        }
    }
}
