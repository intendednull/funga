//! Fail-closed tests for `funga_trametes::private_file` (`0600` files in `0700` directories).
#![cfg(unix)]

use std::fs::{self, Permissions};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use funga_trametes::private_file::{
    CreateOutcome, PrivateFileError, create_private_file, ensure_private_dir, read_private_file, replace_private_file,
    verify_private_dir,
};

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(name: &str) -> Self {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("funga-trametes-pf-{name}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        fs::set_permissions(&path, Permissions::from_mode(0o700)).unwrap();
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn mode_bits(path: &Path) -> u32 {
    fs::symlink_metadata(path).unwrap().permissions().mode() & 0o7777
}

fn assert_no_secret_in_error(err: &PrivateFileError, secret: &str) {
    let disp = format!("{err}");
    let dbg = format!("{err:?}");
    assert!(!disp.contains(secret), "Display leaked secret: {disp}");
    assert!(!dbg.contains(secret), "Debug leaked secret: {dbg}");
}

fn list_names(dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        out.push(entry.unwrap().file_name().to_string_lossy().into_owned());
    }
    out.sort();
    out
}

#[test]
fn round_trip_creates_0700_dir_and_0600_file() {
    let tmp = TempDir::new("round-trip");
    let private_dir = tmp.path().join("nested").join("secrets");
    let file = private_dir.join("identity.json");

    // Missing parent dir: read returns Ok(None), verify_private_dir fails closed.
    assert!(read_private_file(&file, 1024).unwrap().is_none());
    assert!(matches!(
        verify_private_dir(&private_dir),
        Err(PrivateFileError::NotFound { .. })
    ));

    let secret = b"{\"secret\":\"super-secret-value-12345\"}";
    assert_eq!(create_private_file(&file, secret).unwrap(), CreateOutcome::Created);
    assert_eq!(mode_bits(&private_dir), 0o700);
    assert_eq!(mode_bits(&file), 0o600);
    assert_eq!(list_names(&private_dir), vec!["identity.json"]);

    verify_private_dir(&private_dir).unwrap();
    let got = read_private_file(&file, 1024).unwrap().expect("file should exist");
    assert_eq!(got.as_slice(), secret);

    // Calling create again leaves the existing file untouched.
    assert_eq!(
        create_private_file(&file, b"different-payload").unwrap(),
        CreateOutcome::AlreadyExists
    );
    assert_eq!(read_private_file(&file, 1024).unwrap().unwrap().as_slice(), secret);
    assert_eq!(list_names(&private_dir), vec!["identity.json"]);

    // Missing file inside valid 0700 dir returns Ok(None).
    assert!(
        read_private_file(&private_dir.join("missing.json"), 1024)
            .unwrap()
            .is_none()
    );

    // Empty file with max_bytes == 0 succeeds.
    let empty = private_dir.join("empty");
    assert_eq!(create_private_file(&empty, b"").unwrap(), CreateOutcome::Created);
    assert_eq!(mode_bits(&empty), 0o600);
    assert_eq!(read_private_file(&empty, 0).unwrap().unwrap().as_slice(), b"");
}

#[test]
fn ensure_private_dir_creates_0700_and_accepts_trailing_slash() {
    let tmp = TempDir::new("ensure-dir");
    let dir = tmp.path().join("vault");
    ensure_private_dir(&dir).unwrap();
    assert_eq!(mode_bits(&dir), 0o700);

    let with_slash = PathBuf::from(format!("{}/", dir.display()));
    ensure_private_dir(&with_slash).unwrap();
    verify_private_dir(&with_slash).unwrap();
}

#[test]
fn symlink_target_file_is_rejected() {
    let tmp = TempDir::new("symlink-file");
    let dir = tmp.path().join("dir");
    ensure_private_dir(&dir).unwrap();

    let secret = "TOP-SECRET-SYMLINK-PAYLOAD";
    let real = tmp.path().join("real.txt");
    fs::write(&real, secret.as_bytes()).unwrap();
    fs::set_permissions(&real, Permissions::from_mode(0o600)).unwrap();

    let link = dir.join("target.json");
    symlink(&real, &link).unwrap();

    let err = read_private_file(&link, 1024).unwrap_err();
    assert!(matches!(err, PrivateFileError::Symlink { .. }), "unexpected err: {err}");
    assert_no_secret_in_error(&err, secret);

    // create_private_file must not follow or overwrite the symlink.
    assert_eq!(
        create_private_file(&link, b"new").unwrap(),
        CreateOutcome::AlreadyExists
    );
    assert_eq!(fs::read_to_string(&real).unwrap(), secret);
    assert!(fs::symlink_metadata(&link).unwrap().file_type().is_symlink());

    // replace_private_file fails closed on a symlink target without touching the target file.
    let err = replace_private_file(&link, b"replaced").unwrap_err();
    assert!(matches!(err, PrivateFileError::Symlink { .. }), "unexpected err: {err}");
    assert_eq!(fs::read_to_string(&real).unwrap(), secret);
    assert!(fs::symlink_metadata(&link).unwrap().file_type().is_symlink());
}

#[test]
fn symlink_leaf_parent_directory_is_rejected() {
    let tmp = TempDir::new("symlink-dir");
    let real_dir = tmp.path().join("real-dir");
    ensure_private_dir(&real_dir).unwrap();
    let link_dir = tmp.path().join("link-dir");
    symlink(&real_dir, &link_dir).unwrap();
    let link_dir_slash = PathBuf::from(format!("{}/", link_dir.display()));
    let link_dir_dot = PathBuf::from(format!("{}/.", link_dir.display()));
    let link_dir_dot_slash = PathBuf::from(format!("{}/./", link_dir.display()));
    let link_dir_dots = PathBuf::from(format!("{}/././", link_dir.display()));

    let secret = "SYMLINK-DIR-SECRET";
    let real_file = real_dir.join("key.json");
    create_private_file(&real_file, secret.as_bytes()).unwrap();

    for candidate in [
        &link_dir,
        &link_dir_slash,
        &link_dir_dot,
        &link_dir_dot_slash,
        &link_dir_dots,
    ] {
        assert!(
            matches!(verify_private_dir(candidate), Err(PrivateFileError::Symlink { .. })),
            "expected Symlink error for {}",
            candidate.display()
        );
        assert!(
            matches!(ensure_private_dir(candidate), Err(PrivateFileError::Symlink { .. })),
            "expected Symlink error for {}",
            candidate.display()
        );
    }

    for through_link in [
        link_dir.join("key.json"),
        PathBuf::from(format!("{}/./key.json", link_dir.display())),
        PathBuf::from(format!("{}/././key.json", link_dir.display())),
    ] {
        let err = read_private_file(&through_link, 1024).unwrap_err();
        assert!(
            matches!(err, PrivateFileError::Symlink { .. }),
            "unexpected err for {}: {err}",
            through_link.display()
        );
        assert_no_secret_in_error(&err, secret);

        assert!(matches!(
            replace_private_file(&through_link, b"abc"),
            Err(PrivateFileError::Symlink { .. })
        ));
    }

    assert!(matches!(
        create_private_file(&link_dir.join("new.json"), b"abc"),
        Err(PrivateFileError::Symlink { .. })
    ));
    assert!(matches!(
        create_private_file(&PathBuf::from(format!("{}/./new.json", link_dir.display())), b"abc"),
        Err(PrivateFileError::Symlink { .. })
    ));

    // Dangling symlink leaf dir (including trailing `/.`) is also rejected (never created through).
    let dangling = tmp.path().join("dangling-dir");
    symlink(tmp.path().join("nowhere"), &dangling).unwrap();
    let dangling_dot = PathBuf::from(format!("{}/.", dangling.display()));
    for candidate in [&dangling, &dangling_dot] {
        assert!(matches!(
            verify_private_dir(candidate),
            Err(PrivateFileError::Symlink { .. })
        ));
        assert!(matches!(
            ensure_private_dir(candidate),
            Err(PrivateFileError::Symlink { .. })
        ));
    }
}

#[test]
fn fifo_target_is_rejected_without_hanging() {
    let tmp = TempDir::new("fifo");
    let dir = tmp.path().join("dir");
    ensure_private_dir(&dir).unwrap();
    let fifo = dir.join("pipe");
    let status = Command::new("mkfifo")
        .arg("-m")
        .arg("0600")
        .arg(&fifo)
        .status()
        .unwrap();
    assert!(status.success(), "mkfifo failed");

    let (tx, rx) = std::sync::mpsc::channel();
    let fifo_clone = fifo.clone();
    thread::spawn(move || {
        let res = read_private_file(&fifo_clone, 1024);
        let _ = tx.send(res);
    });

    let err = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("read_private_file hung on FIFO")
        .unwrap_err();
    assert!(
        matches!(err, PrivateFileError::NotRegularFile { .. }),
        "unexpected err: {err}"
    );
}

#[test]
fn loose_file_permissions_are_rejected() {
    let tmp = TempDir::new("loose-file");
    let dir = tmp.path().join("dir");
    ensure_private_dir(&dir).unwrap();
    let secret = "LOOSE-FILE-SECRET-TOKEN";

    for mode in [0o644, 0o640, 0o604] {
        let file = dir.join(format!("mode-{mode:o}.json"));
        fs::write(&file, secret.as_bytes()).unwrap();
        fs::set_permissions(&file, Permissions::from_mode(mode)).unwrap();

        let err = read_private_file(&file, 1024).unwrap_err();
        assert!(
            matches!(err, PrivateFileError::InsecureMode { actual_mode, expected_mode: 0o600, .. } if actual_mode == mode),
            "unexpected err for {mode:04o}: {err}"
        );
        let msg = err.to_string();
        assert!(msg.contains("0600"), "error should mention 0600: {msg}");
        assert!(
            msg.contains(&file.display().to_string()),
            "error should name path: {msg}"
        );
        assert_no_secret_in_error(&err, secret);

        // Existing loose file must not be silently chmodded or overwritten by replace.
        let rerr = replace_private_file(&file, b"new").unwrap_err();
        assert!(matches!(
            rerr,
            PrivateFileError::InsecureMode {
                expected_mode: 0o600,
                ..
            }
        ));
        assert_eq!(mode_bits(&file), mode);
    }
}

#[test]
fn loose_parent_directory_permissions_are_rejected_without_chmod() {
    let tmp = TempDir::new("loose-dir");
    let secret = "LOOSE-DIR-SECRET-TOKEN";

    for mode in [0o755, 0o711, 0o770] {
        let dir = tmp.path().join(format!("dir-{mode:o}"));
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, Permissions::from_mode(mode)).unwrap();
        let file = dir.join("secret.json");
        fs::write(&file, secret.as_bytes()).unwrap();
        fs::set_permissions(&file, Permissions::from_mode(0o600)).unwrap();

        let verr = verify_private_dir(&dir).unwrap_err();
        assert!(
            matches!(verr, PrivateFileError::InsecureMode { actual_mode, expected_mode: 0o700, .. } if actual_mode == mode),
            "unexpected err for {mode:04o}: {verr}"
        );
        let msg = verr.to_string();
        assert!(msg.contains("0700"), "error should mention 0700: {msg}");
        assert!(
            msg.contains(&dir.display().to_string()),
            "error should name path: {msg}"
        );

        assert!(matches!(
            ensure_private_dir(&dir),
            Err(PrivateFileError::InsecureMode {
                expected_mode: 0o700,
                ..
            })
        ));
        let rerr = read_private_file(&file, 1024).unwrap_err();
        assert!(matches!(
            rerr,
            PrivateFileError::InsecureMode {
                expected_mode: 0o700,
                ..
            }
        ));
        assert_no_secret_in_error(&rerr, secret);

        assert!(matches!(
            create_private_file(&dir.join("new.json"), b"abc"),
            Err(PrivateFileError::InsecureMode {
                expected_mode: 0o700,
                ..
            })
        ));
        assert!(matches!(
            replace_private_file(&file, b"abc"),
            Err(PrivateFileError::InsecureMode {
                expected_mode: 0o700,
                ..
            })
        ));

        // Never silently chmod an insecure existing directory.
        assert_eq!(mode_bits(&dir), mode);
    }
}

#[test]
fn oversized_file_is_rejected_before_allocation() {
    let tmp = TempDir::new("oversized");
    let dir = tmp.path().join("dir");
    ensure_private_dir(&dir).unwrap();

    let file = dir.join("blob.bin");
    let secret = "OVERSIZED-SECRET-DATA";
    create_private_file(&file, secret.as_bytes()).unwrap();

    // Exact boundary succeeds.
    assert_eq!(
        read_private_file(&file, secret.len()).unwrap().unwrap().as_slice(),
        secret.as_bytes()
    );

    // One byte over fails closed without echoing contents.
    let err = read_private_file(&file, secret.len() - 1).unwrap_err();
    assert!(
        matches!(err, PrivateFileError::TooLarge { size, max_bytes, .. } if size == secret.len() as u64 && max_bytes == secret.len() - 1),
        "unexpected err: {err}"
    );
    assert_no_secret_in_error(&err, secret);

    // Large file with tiny cap rejected cleanly.
    let big = dir.join("big.bin");
    let payload = vec![0x42u8; 2 * 1024 * 1024];
    create_private_file(&big, &payload).unwrap();
    let err = read_private_file(&big, 64).unwrap_err();
    assert!(matches!(
        err,
        PrivateFileError::TooLarge { size, max_bytes: 64, .. } if size == (2 * 1024 * 1024) as u64
    ));
}

#[test]
fn concurrent_create_via_link_allows_exactly_one_winner() {
    let tmp = TempDir::new("race");
    let dir = tmp.path().join("dir");
    ensure_private_dir(&dir).unwrap();
    let target = dir.join("keypair.json");

    let threads = 16usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::with_capacity(threads);
    for idx in 0..threads {
        let barrier = Arc::clone(&barrier);
        let target = target.clone();
        handles.push(thread::spawn(move || {
            let payload = format!("winner-payload-{idx:02}");
            barrier.wait();
            let outcome = create_private_file(&target, payload.as_bytes()).unwrap();
            (outcome, payload)
        }));
    }

    let mut winners = Vec::new();
    let mut losers = 0usize;
    for handle in handles {
        let (outcome, payload) = handle.join().unwrap();
        match outcome {
            CreateOutcome::Created => winners.push(payload),
            CreateOutcome::AlreadyExists => losers += 1,
        }
    }

    assert_eq!(winners.len(), 1, "expected exactly one winner, got {winners:?}");
    assert_eq!(losers, threads - 1);
    assert_eq!(mode_bits(&target), 0o600);
    assert_eq!(list_names(&dir), vec!["keypair.json"]);
    let stored = read_private_file(&target, 1024).unwrap().unwrap();
    assert_eq!(stored.as_slice(), winners[0].as_bytes());
}

#[test]
fn replace_private_file_updates_atomically_keeping_0600() {
    let tmp = TempDir::new("replace");
    let dir = tmp.path().join("dir");
    let file = dir.join("config.json");

    replace_private_file(&file, b"first-version").unwrap();
    assert_eq!(mode_bits(&dir), 0o700);
    assert_eq!(mode_bits(&file), 0o600);
    assert_eq!(
        read_private_file(&file, 1024).unwrap().unwrap().as_slice(),
        b"first-version"
    );

    replace_private_file(&file, b"second-version-with-more-bytes").unwrap();
    assert_eq!(mode_bits(&file), 0o600);
    assert_eq!(
        read_private_file(&file, 1024).unwrap().unwrap().as_slice(),
        b"second-version-with-more-bytes"
    );
    assert_eq!(list_names(&dir), vec!["config.json"]);
}

#[test]
fn wrong_kind_and_invalid_paths_are_rejected() {
    let tmp = TempDir::new("kinds");
    let dir = tmp.path().join("dir");
    ensure_private_dir(&dir).unwrap();
    let file = dir.join("regular");
    create_private_file(&file, b"data").unwrap();

    assert!(matches!(
        verify_private_dir(&file),
        Err(PrivateFileError::NotDirectory { .. })
    ));
    assert!(matches!(
        ensure_private_dir(&file),
        Err(PrivateFileError::NotDirectory { .. })
    ));
    assert!(matches!(
        read_private_file(&dir, 1024),
        Err(PrivateFileError::NotRegularFile { .. })
    ));

    for bad in ["", "/", ".", "..", "dir/file/"] {
        assert!(
            matches!(
                read_private_file(Path::new(bad), 1024),
                Err(PrivateFileError::InvalidPath { .. })
            ),
            "expected InvalidPath for {bad:?}"
        );
        assert!(
            matches!(
                create_private_file(Path::new(bad), b"x"),
                Err(PrivateFileError::InvalidPath { .. })
            ),
            "expected InvalidPath for {bad:?}"
        );
        assert!(
            matches!(
                replace_private_file(Path::new(bad), b"x"),
                Err(PrivateFileError::InvalidPath { .. })
            ),
            "expected InvalidPath for {bad:?}"
        );
    }

    assert!(matches!(
        verify_private_dir(Path::new("")),
        Err(PrivateFileError::InvalidPath { .. })
    ));
}
