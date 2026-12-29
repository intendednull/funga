//! Test-only discovery of the static DejaVu font bundle from `MYCENA_TEST_FONT_DIR`,
//! `fc-list`, or standard system font directories.

use funga_mycena::FontBundle;
use std::path::{Path, PathBuf};

const REQUIRED_FACES: [&str; 4] = [
    "DejaVuSans.ttf",
    "DejaVuSans-Bold.ttf",
    "DejaVuSansMono.ttf",
    "DejaVuSansMono-Bold.ttf",
];

const FALLBACK_DIRS: [&str; 4] = [
    "/usr/share/fonts/truetype/dejavu",
    "/usr/share/fonts/dejavu",
    "/usr/share/fonts/TTF",
    "/Library/Fonts",
];

fn has_all_faces(dir: &Path) -> bool {
    REQUIRED_FACES.iter().all(|f| dir.join(f).is_file())
}

#[allow(dead_code)]
pub fn dejavu_dir() -> PathBuf {
    if let Some(env_dir) = std::env::var_os("MYCENA_TEST_FONT_DIR").map(PathBuf::from)
        && has_all_faces(&env_dir)
    {
        return env_dir;
    }
    if let Ok(out) = std::process::Command::new("fc-list")
        .args(["--format", "%{file}\n"])
        .output()
    {
        let text = String::from_utf8_lossy(&out.stdout);
        for line in text.lines() {
            if let Some(parent) = Path::new(line.trim()).parent()
                && has_all_faces(parent)
            {
                return parent.to_path_buf();
            }
        }
    }
    for dir in FALLBACK_DIRS {
        let p = Path::new(dir);
        if has_all_faces(p) {
            return p.to_path_buf();
        }
    }
    panic!("DejaVu fonts not found; set MYCENA_TEST_FONT_DIR to a directory with DejaVuSans*.ttf")
}

#[allow(dead_code)]
pub fn load_test_fonts() -> FontBundle {
    let dir = dejavu_dir();
    FontBundle::from_paths(
        &dir.join("DejaVuSans.ttf"),
        &dir.join("DejaVuSans-Bold.ttf"),
        &dir.join("DejaVuSansMono.ttf"),
        &dir.join("DejaVuSansMono-Bold.ttf"),
    )
    .expect("load static DejaVu test FontBundle")
}
