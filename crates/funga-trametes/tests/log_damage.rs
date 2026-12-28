//! Opening a damaged log. What a bad frame says of its own length or flags is not believed. A mark behind it says that it was synced, so
//! it is damage, and refused; without one it is what a crash cut short, and the whole batch is cut.

mod common;

use common::{Crash, SimDisk};
use funga_trametes::log::{LogKind, LogOptions, Order};
use funga_trametes::{Disk, DiskError, Home};
use std::path::Path;
use std::sync::Arc;

fn refuse(found: u32, _: &[u8]) -> Result<Vec<u8>, String> {
    Err(format!("no upgrade from version {found}"))
}

const KIND: LogKind = LogKind {
    name: "test/Row",
    version: 1,
    upgrade: refuse,
};
const SEG: &str = "/h/logs/k6b/g0000000001/00000000000000000001.seg";

fn write(disk: &SimDisk, batches: &[&[&[u8]]]) {
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let mut log = home.log("k", KIND, LogOptions::default()).unwrap();
    for b in batches {
        log.append_batch(&b.iter().map(|e| e.to_vec()).collect::<Vec<_>>())
            .unwrap();
    }
}

/// Batches `[alpha1 alpha2 alpha3]`, `[bravo]`, `[last-1 last-2 last-3]`: only the last can be torn.
fn three_batches() -> SimDisk {
    let disk = SimDisk::new();
    write(
        &disk,
        &[
            &[b"alpha1", b"alpha2", b"alpha3"],
            &[b"bravo"],
            &[b"last-1", b"last-2", b"last-3"],
        ],
    );
    disk
}

/// The frame holding `payload` starts 9 bytes before it.
fn frame_start(bytes: &[u8], payload: &[u8]) -> usize {
    bytes.windows(payload.len()).position(|w| w == payload).unwrap() - 9
}

fn damage(disk: &SimDisk, f: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut bytes = disk.file(Path::new(SEG)).unwrap();
    f(&mut bytes);
    disk.plant(Path::new(SEG), &bytes);
    bytes
}

/// The same file as a crash leaves it that came before the last batch was synced: without the mark behind it.
fn unsynced(disk: &SimDisk) {
    damage(disk, |b| b.truncate(b.len() - MARK));
}
const MARK: usize = 17;

fn open(disk: &SimDisk) -> Result<funga_trametes::log::Log, DiskError> {
    Home::open_on(Arc::new(disk.clone()), "/h", "test")
        .unwrap()
        .log("k", KIND, LogOptions::default())
}

fn kept(log: &funga_trametes::log::Log) -> Vec<String> {
    let h = log.head();
    log.range(1, 1, h.last, 99, u64::MAX, Order::Forward)
        .unwrap()
        .into_iter()
        .map(|e| String::from_utf8(e.bytes).unwrap())
        .collect()
}

fn refused(disk: &SimDisk, damaged: &[u8], what: &str) {
    match open(disk) {
        Err(e) => assert!(matches!(e, DiskError::Corrupt { .. }), "{what}: {e}"),
        Ok(log) => panic!("{what}: cut, not refused: kept {:?}", kept(&log)),
    }
    assert_eq!(disk.file(Path::new(SEG)).unwrap(), damaged, "{what}: left as it is");
}

fn cut_to(disk: &SimDisk, want: &[&str], what: &str) {
    let log = open(disk).unwrap_or_else(|e| panic!("{what}: refused: {e}"));
    assert!(log.recovered().is_some(), "{what}: the cut is reported");
    assert_eq!(kept(&log), want, "{what}");
}

const ACKED: [&str; 4] = ["alpha1", "alpha2", "alpha3", "bravo"];

#[test]
fn a_bad_length_in_an_acknowledged_batch_is_refused() {
    for (payload, what) in [
        (&b"alpha1"[..], "the batch's first frame"),
        (b"alpha2", "the middle of the batch"),
    ] {
        let disk = three_batches();
        let damaged = damage(&disk, |b| {
            let f = frame_start(b, payload);
            b[f] ^= 0x01;
        });
        refused(&disk, &damaged, what);
    }
    // A length so large the frame claims to run past the end: the same.
    let disk = three_batches();
    let damaged = damage(&disk, |b| {
        let f = frame_start(b, b"alpha1");
        b[f + 3] ^= 0x40;
    });
    refused(&disk, &damaged, "a length past the end");
}

#[test]
fn a_bad_flag_never_decides() {
    // A spurious batch end inside the last batch: still a torn last batch, cut.
    let disk = three_batches();
    unsynced(&disk);
    damage(&disk, |b| {
        let f = frame_start(b, b"last-1");
        b[f + 4] |= 1;
    });
    cut_to(&disk, &ACKED, "a spurious batch-end flag in the last batch");
    // A cleared batch end on an acknowledged batch with another after it: refused.
    let disk = three_batches();
    let damaged = damage(&disk, |b| {
        let f = frame_start(b, b"alpha3");
        b[f + 4] &= !1;
    });
    refused(&disk, &damaged, "a cleared batch end before bravo");
}

#[test]
fn damage_in_the_batch_before_the_last_is_refused_whatever_became_of_the_last() {
    for cut in [0, MARK, MARK + 5, MARK + 30] {
        for (payload, at, bit, what) in [(&b"bravo"[..], 9, 0xff, "a payload"), (b"alpha3", 4, 1, "a batch end")] {
            let disk = three_batches();
            let damaged = damage(&disk, |b| {
                let f = frame_start(b, payload);
                b[f + at] ^= bit;
                b.truncate(b.len() - cut);
            });
            refused(&disk, &damaged, what);
        }
    }
}

/// Before its mark reached the disk the last batch may have been torn, and after that it was synced.
#[test]
fn damage_in_the_last_batch_is_cut_only_if_nothing_says_that_it_was_synced() {
    for (payload, at, what) in [
        (&b"last-2"[..], 0, "a bad length"),
        (b"last-1", 9, "an out-of-order page"),
        (b"last-3", 9, "the last frame"),
    ] {
        let flip = |b: &mut Vec<u8>| {
            let f = frame_start(b, payload);
            b[f + at] ^= 0x01;
        };
        let disk = three_batches();
        let damaged = damage(&disk, flip);
        refused(&disk, &damaged, what);
        let disk = three_batches();
        unsynced(&disk);
        damage(&disk, flip);
        cut_to(&disk, &ACKED, what);
    }
}

/// CRC-32C, to build a frame as the log writes it.
fn crc32c(bytes: &[u8]) -> u32 {
    let mut c = !0u32;
    for &b in bytes {
        c ^= u32::from(b);
        for _ in 0..8 {
            c = if c & 1 != 0 { 0x82f6_3b78 ^ (c >> 1) } else { c >> 1 };
        }
    }
    !c
}

fn frame(payload: &[u8], last: bool) -> Vec<u8> {
    let len = (payload.len() as u32).to_le_bytes();
    let flags = [u8::from(last)];
    let crc = crc32c(&[&len[..], &flags, payload].concat()).to_le_bytes();
    [&len[..], &flags, &crc, payload].concat()
}

/// Frame-shaped bytes inside a payload cannot decide: a whole fake frame with a batch end, inside
/// the last batch's damaged entry, is no mark.
#[test]
fn a_fake_frame_inside_a_damaged_payload_cannot_decide() {
    let mut carrier = b"junk-before-".to_vec();
    carrier.extend(frame(b"fake", true));
    carrier.extend(b"-junk-after");
    let disk = SimDisk::new();
    write(
        &disk,
        &[&[b"alpha1", b"alpha2"], &[b"bravo"], &[&carrier, b"last-2", b"last-3"]],
    );
    unsynced(&disk);
    damage(&disk, |b| {
        let f = frame_start(b, b"junk-before-");
        b[f] ^= 0x01;
    });
    cut_to(
        &disk,
        &["alpha1", "alpha2", "bravo"],
        "a fake frame in the last batch's damaged entry",
    );
}

/// An entry that is itself a piece of such a file has marks in it. They name another place than their own, so they say nothing.
#[test]
fn a_mark_that_is_part_of_an_entry_says_nothing() {
    let inner = three_batches();
    let inner = inner.file(Path::new(SEG)).unwrap();
    let disk = SimDisk::new();
    write(&disk, &[&[b"alpha1"], &[b"torn", &inner]]);
    unsynced(&disk);
    damage(&disk, |b| {
        let f = frame_start(b, b"torn");
        b[f] ^= 0x01;
    });
    cut_to(&disk, &["alpha1"], "marks in an entry");
}

/// Each stamp is synced and marked by itself, so damage in any of them is refused, the last one too.
#[test]
fn a_bad_stamp_length_is_refused() {
    let disk = SimDisk::new();
    {
        let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
        let mut log = home.log("k", KIND, LogOptions::default()).unwrap();
        log.append_batch(&[b"e1".to_vec(), b"e2".to_vec(), b"e3".to_vec()])
            .unwrap();
        for p in 1..=3u64 {
            log.stamp(1, p, format!("s{p}").as_bytes()).unwrap();
        }
    }
    let path = Path::new("/h/logs/k6b/g0000000001/stamps");
    let whole = disk.file(path).unwrap();
    // The header has 6 bytes, and each stamp 9 + 16 + 2 and its mark.
    for stamp in 0..3 {
        let mut damaged = whole.clone();
        damaged[6 + stamp * (27 + MARK)] ^= 0x01;
        disk.plant(path, &damaged);
        let Err(e) = open(&disk) else {
            panic!("stamp {stamp}, which was acknowledged, was cut")
        };
        assert!(matches!(e, DiskError::Corrupt { .. }), "{e}");
        assert_eq!(disk.file(path).unwrap(), damaged);
    }
}

/// A sealed segment's damage is refused on read (its index says what was
/// acknowledged).
#[test]
fn a_damaged_sealed_segment_is_refused_on_read() {
    let disk = SimDisk::new();
    let home = Home::open_on(Arc::new(disk.clone()), "/h", "test").unwrap();
    let opts = LogOptions {
        segment_bytes: 40,
        ..LogOptions::default()
    };
    {
        let mut log = home.log("k", KIND, opts).unwrap();
        for i in 1..=10u64 {
            log.append_batch(&[format!("e{i}").into_bytes()]).unwrap();
        }
    }
    let seg = Path::new(SEG);
    let mut bytes = disk.file(seg).unwrap();
    let at = bytes.windows(2).position(|w| w == b"e1").unwrap();
    bytes[at] ^= 0xff;
    disk.plant(seg, &bytes);
    let log = home.log("k", KIND, opts).unwrap();
    assert!(log.range(1, 1, 10, 99, u64::MAX, Order::Forward).is_err());
}

/// Two generations. The first has the entries `first` and `tiny` and a stamp, and is finished.
fn finished_generation() -> SimDisk {
    let disk = SimDisk::new();
    write(&disk, &[&[b"first"], &[b"tiny"]]);
    let mut log = open(&disk).unwrap();
    log.stamp(1, 1, b"s").unwrap();
    log.new_generation().unwrap();
    disk
}

/// The entry is shorter than a mark, so its length alone does not tell it from the rest of one.
#[test]
fn a_damaged_small_last_entry_of_a_finished_segment_is_refused_without_its_index_too() {
    let index = Path::new(SEG).with_extension("idx");
    for crash in [Crash::Process, Crash::Machine] {
        let disk = finished_generation().after(crash);
        disk.remove(&index).unwrap();
        let read = |disk: &SimDisk| open(disk).unwrap().range(1, 1, 9, 9, u64::MAX, Order::Forward);
        assert_eq!(read(&disk).unwrap().len(), 2, "{crash:?}: whole");
        disk.remove(&index).unwrap();
        let whole = disk.file(Path::new(SEG)).unwrap();
        let entry = frame_start(&whole, b"tiny");
        for at in entry..whole.len() {
            let damaged = damage(&disk, |b| b[at] ^= 0x01);
            let got = read(&disk);
            assert!(
                matches!(got, Err(DiskError::Corrupt { .. })),
                "{crash:?}, byte {at}: {got:?}"
            );
            assert_eq!(disk.file(Path::new(SEG)).unwrap(), damaged, "left as it is");
            disk.plant(Path::new(SEG), &whole);
        }
        // Cut just before the entry, the file ends with the mark of the one before it.
        for len in entry + 1..whole.len() {
            damage(&disk, |b| b.truncate(len));
            let got = read(&disk);
            assert!(
                matches!(got, Err(DiskError::Corrupt { .. })),
                "{crash:?}, cut at {len}: {got:?}"
            );
            disk.plant(Path::new(SEG), &whole);
        }
    }
}

/// Nothing is written to the stamps of an old generation, so there a bad last stamp is no write that was cut short.
#[test]
fn a_damaged_last_stamp_of_an_old_generation_is_refused() {
    let path = Path::new("/h/logs/k6b/g0000000001/stamps");
    for crash in [Crash::Process, Crash::Machine] {
        let disk = finished_generation().after(crash);
        let read = |disk: &SimDisk| open(disk).unwrap().stamps_after(1, 0, 9, u64::MAX);
        assert_eq!(read(&disk).unwrap().len(), 1, "{crash:?}: whole");
        let whole = disk.file(path).unwrap();
        for len in 1..whole.len() {
            disk.plant(path, &whole[..len]);
            assert!(
                matches!(read(&disk), Err(DiskError::Corrupt { .. })),
                "{crash:?}, cut at {len}"
            );
        }
        for at in 6..whole.len() {
            let mut damaged = whole.clone();
            damaged[at] ^= 0x01;
            disk.plant(path, &damaged);
            assert!(
                matches!(read(&disk), Err(DiskError::Corrupt { .. })),
                "{crash:?}, byte {at}"
            );
        }
    }
}

/// A process is killed, the next one finishes the segment or the generation, and then the machine crashes, at any point of it. The
/// mark that the first one left was not synced, and may have been only a piece.
#[test]
fn a_crash_while_a_segment_is_finished_leaves_a_log_that_can_be_read() {
    let options = LogOptions {
        segment_bytes: 50,
        ..LogOptions::default()
    };
    for piece in [0, 5, MARK] {
        for roll in [false, true] {
            let mut finished = false;
            for point in 1..60 {
                let first = SimDisk::new();
                write(&first, &[&[b"an entry of thirty bytes, just"]]);
                damage(&first, |b| b.truncate(b.len() - MARK + piece));
                let disk = first.after(Crash::Process);
                let open = |disk: &SimDisk| {
                    Home::open_on(Arc::new(disk.clone()), "/h", "test").and_then(|h| h.log("k", KIND, options))
                };
                disk.crash_at(point);
                if let Ok(mut log) = open(&disk) {
                    match roll {
                        true => _ = log.append_batch(&[b"the next segment".to_vec()]),
                        false => _ = log.new_generation(),
                    }
                }
                finished = !disk.crashed();
                for crash in [Crash::Machine, Crash::Torn(5), Crash::Process] {
                    // The index may be lost later. The segment alone has to say that it is whole, too.
                    for index in [true, false] {
                        let what = format!("piece {piece}, roll {roll}, point {point}, {crash:?}, index {index}");
                        let disk = disk.after(crash);
                        if !index {
                            let _ = disk.remove(&Path::new(SEG).with_extension("idx"));
                        }
                        let log = open(&disk).unwrap_or_else(|e| panic!("{what}: {e}"));
                        let read = log.range(1, 1, 1, 9, u64::MAX, Order::Forward);
                        let read = read.unwrap_or_else(|e| panic!("{what}: {e}"));
                        assert_eq!(read[0].bytes, b"an entry of thirty bytes, just", "{what}");
                    }
                }
                if finished {
                    break;
                }
            }
            assert!(finished, "every point was reached");
        }
    }
}

/// The largest batch behind a mark of which a crash left a piece is a write that was cut short like any other.
#[test]
fn the_largest_batch_behind_a_torn_mark_is_cut() {
    use funga_trametes::log::MAX_BATCH_BYTES;
    let disk = SimDisk::new();
    write(&disk, &[&[b"alpha"]]);
    let whole = disk.file(Path::new(SEG)).unwrap();
    let mark = whole.len() - MARK;
    for (left, refused) in [(4, false), (MARK, true)] {
        let mut bytes = whole.clone();
        // What is not left of the mark is zero, or it is something else than the mark.
        bytes[mark + left.min(MARK - 1)..].fill(if refused { 0xff } else { 0 });
        bytes.resize(whole.len() + MAX_BATCH_BYTES as usize, 0xff);
        disk.plant(Path::new(SEG), &bytes);
        match refused {
            true => assert!(matches!(open(&disk), Err(DiskError::Corrupt { .. }))),
            false => cut_to(&disk, &["alpha"], "a torn mark and a torn batch"),
        }
    }
}

/// Whoever is told of a cut can see that no entry was lost with it.
#[test]
fn a_cut_says_if_it_was_only_the_mark() {
    // After 8 bytes the rest of its checksum is missing.
    for (left, only_mark) in [(0, true), (5, true), (8, true), (8, false)] {
        let disk = three_batches();
        damage(&disk, |b| {
            let mark = b.len() - MARK;
            b[mark + left..].fill(0);
            if !only_mark {
                b[mark + 3] = 7;
            }
        });
        let log = open(&disk).unwrap();
        let cut = log.recovered().unwrap();
        assert_eq!(cut.dropped_bytes, MARK as u64);
        assert_eq!(cut.reason.contains("mark"), only_mark, "{cut:?}");
        assert_eq!(kept(&log).len(), 7);
    }
}
