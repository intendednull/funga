//! Pictures that are handed over while a program runs: who sees them when, and what is left of them.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]

#[path = "support/fonts.rs"]
#[allow(dead_code)]
mod fonts;

use funga_mycena::host::{MycenaConfig, MycenaFace, MycenaPlugin, SetView};
use funga_mycena::pictures::{MAX_FILE, Outcome, Picture, PictureCmd, PictureStore, own_pictures};
use funga_mycena::view::{column, image};
use funga_mycena::{Color, CpuRasterizer};
use funga_stroma::{FamilyRead, Key, Plugin, Runtime, Setup, SetupError, StateSlot, WatchFamily};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// One colour, `side` by `side`; noise takes longer and is as large as its pixels.
fn png(side: u32, color: [u8; 4], noise: bool) -> Vec<u8> {
    let mut seed = 7_u32;
    let mut rgba = Vec::with_capacity((side * side * 4) as usize);
    for _ in 0..side * side {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        rgba.extend(if noise {
            [(seed >> 24) as u8, (seed >> 16) as u8, (seed >> 8) as u8, 255]
        } else {
            color
        });
    }
    let mut out = Vec::new();
    let mut encoder = png::Encoder::new(&mut out, side, side);
    encoder.set_color(png::ColorType::Rgba);
    encoder.set_compression(png::Compression::Fast);
    let mut writer = encoder.write_header().unwrap();
    writer.write_image_data(&rgba).unwrap();
    writer.finish().unwrap();
    out
}

struct Owner(&'static str);

impl Plugin for Owner {
    type Face = StateSlot<funga_mycena::pictures::PictureOwner>;
    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        Ok(own_pictures(s, self.0))
    }
}

/// Looks into the store as soon as it hears that a picture is ready.
struct Watcher(FamilyRead<Picture>, PictureStore, Arc<Mutex<Vec<(String, bool)>>>);

impl Plugin for Watcher {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        let Self(rows, store, seen) = self;
        s.for_each_in(rows, move |key, row, sub| {
            let (store, seen) = (store.clone(), Arc::clone(&seen));
            sub.actor(
                move |p: funga_stroma::Watch<Picture>| {
                    if matches!(p.value().0, Outcome::Ready { .. }) {
                        seen.lock().unwrap().push((key.clone(), store.get(&key).is_some()));
                    }
                },
                row,
            );
            Ok(())
        });
        s.actor(|_: WatchFamily<Picture>| {}, rows);
        Ok(())
    }
}

struct Rig {
    rt: Runtime,
    face: MycenaFace,
    store: PictureStore,
}

impl Rig {
    fn new() -> Self {
        let rt = Runtime::builder().native_workers(2).build();
        let store = PictureStore::default();
        let config = MycenaConfig::headless(64.0, 64.0).with_pictures(store.clone());
        let (_, face) = rt.add(MycenaPlugin::new(config), "m").unwrap();
        Self { rt, face, store }
    }

    fn send(&self, cmd: PictureCmd) {
        let _ = self.rt.block_on(self.face.picture_cmd.send(cmd)).unwrap();
    }

    fn put(&self, owner: &str, key: &str, bytes: Vec<u8>) {
        self.send(PictureCmd::Put {
            owner: owner.into(),
            key: key.into(),
            bytes,
        });
    }

    fn drop_it(&self, key: &str) {
        self.send(PictureCmd::Drop { key: key.into() });
    }

    fn outcome(&self, key: &str) -> Option<Outcome> {
        self.rt
            .block_on(self.face.pictures.get(key.to_owned()))
            .unwrap()
            .map(|p| p.0)
    }

    fn until(&self, what: &str, ok: impl Fn() -> bool) {
        let end = Instant::now() + Duration::from_secs(20);
        while !ok() {
            assert!(Instant::now() < end, "waited in vain for {what}");
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    fn ready(&self, key: &str, side: u32) {
        self.until(key, || {
            self.outcome(key)
                == Some(Outcome::Ready {
                    width: side,
                    height: side,
                })
        });
    }

    fn refused(&self, key: &str) -> String {
        self.until(key, || matches!(self.outcome(key), Some(Outcome::Refused { .. })));
        let Some(Outcome::Refused { why }) = self.outcome(key) else {
            panic!()
        };
        why
    }

    fn rows(&self) -> usize {
        self.rt.family_keys(self.face.pictures).len()
    }
}

const RED: [u8; 4] = [200, 10, 20, 255];
const BLUE: [u8; 4] = [10, 20, 200, 255];

#[test]
fn a_picture_is_painted_and_another_takes_its_place() {
    let rig = Rig::new();
    rig.rt.add(Owner("a"), "a").unwrap();
    let mut raster = CpuRasterizer::new(&fonts::load_test_fonts())
        .unwrap()
        .with_pictures(rig.store.clone());
    let view = column(vec![image("a:one")]).bg(Color::BLACK).width(64.0).height(64.0);
    rig.rt
        .block_on(rig.face.set_view.send(SetView::new("root", view)))
        .unwrap()
        .unwrap();
    rig.put("a", "a:one", png(16, RED, false));
    rig.ready("a:one", 16);
    let list = || rig.face.display_list.get().unwrap().unwrap();
    let shows = |list: &funga_mycena::DisplayList| {
        list.cmds
            .iter()
            .any(|c| matches!(c, funga_mycena::DrawCmd::Image { h, .. } if *h == 16.0))
    };
    std::thread::sleep(Duration::from_millis(200));
    assert!(shows(&list()), "{:?} {:?}", list().cmds, rig.outcome("a:one"));
    let first = list();
    let mut target = raster.render(&first).unwrap();
    let has = |t: &funga_mycena::raster::RasterImage, c: [u8; 4]| t.rgba.chunks(4).any(|p| p == c);
    assert!(has(&target, RED));

    // The same size, so that nothing in the list is different but the frame.
    rig.put("a", "a:one", png(16, BLUE, false));
    rig.until("a new frame", || list().frame_seq > first.frame_seq);
    let second = list();
    raster.render_changes(&first, &second, &mut target).unwrap();
    assert!(has(&target, BLUE) && !has(&target, RED), "it is painted again");
    rig.drop_it("a:one");
    rig.until("the end of it", || rig.store.held() == (0, 0));
    rig.until("a frame without it", || list().frame_seq > second.frame_seq);
}

#[test]
fn the_pixels_are_there_before_anybody_hears_of_them() {
    let rig = Rig::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    rig.rt
        .add(
            Watcher(rig.face.pictures, rig.store.clone(), Arc::clone(&seen)),
            "watcher",
        )
        .unwrap();
    rig.rt.add(Owner("a"), "a").unwrap();
    for i in 0..60 {
        rig.put("a", &format!("a:{i}"), png(4, RED, false));
    }
    rig.until("all of them", || seen.lock().unwrap().len() >= 60);
    let without: Vec<_> = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, there)| !there)
        .cloned()
        .collect();
    assert_eq!(without, []);
}

#[test]
fn fifty_pictures_opened_and_closed_leave_nothing() {
    let rig = Rig::new();
    rig.rt.add(Owner("a"), "a").unwrap();
    for i in 0..50 {
        let key = format!("a:{i}");
        rig.put("a", &key, png(32, RED, true));
        if i % 2 == 0 {
            rig.ready(&key, 32);
        }
        rig.drop_it(&key);
    }
    rig.until("nothing", || rig.rows() == 0 && rig.store.held() == (0, 0));
    // Nothing that was on its way comes later.
    rig.put("a", "a:last", png(8, RED, false));
    rig.ready("a:last", 8);
    assert_eq!((rig.rows(), rig.store.held()), (1, (1, 256)));
}

#[test]
fn what_is_dropped_or_put_again_while_it_is_made_is_for_nothing() {
    let rig = Rig::new();
    rig.rt.add(Owner("a"), "a").unwrap();
    let large = png(1_800, RED, true);
    rig.put("a", "a:large", large.clone());
    rig.put("a", "a:waits", png(8, RED, false));
    rig.drop_it("a:large");
    rig.drop_it("a:waits");
    rig.until("nothing", || rig.rows() == 0);
    rig.put("a", "a:large", large);
    rig.put("a", "a:large", png(8, BLUE, false));
    rig.ready("a:large", 8);
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(rig.store.held(), (1, 256));
    assert_eq!(rig.store.get("a:large").unwrap().rgba[..4], BLUE);
}

#[test]
fn an_owner_that_ends_without_a_word_leaves_nothing() {
    let rig = Rig::new();
    let (a, _) = rig.rt.add(Owner("a"), "a").unwrap();
    rig.rt.add(Owner("b"), "b").unwrap();
    rig.put("a", "a:1", png(16, RED, false));
    rig.put("b", "b:1", png(16, BLUE, false));
    rig.ready("a:1", 16);
    rig.ready("b:1", 16);
    rig.put("a", "a:2", png(1_500, RED, true));
    rig.rt.remove(a);
    rig.until("its pictures to go", || rig.rows() == 1 && rig.store.held().0 == 1);
    // What was still on its way, and what never had an owner.
    rig.put("a", "a:3", png(16, RED, false));
    rig.put("nobody", "nobody:1", png(16, RED, false));
    rig.until("these too", || rig.rows() == 1 && rig.store.held().0 == 1);
    assert!(rig.store.get("b:1").is_some());
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!((rig.rows(), rig.store.held().0), (1, 1));
}

#[test]
fn a_refused_picture_says_why_and_the_next_one_is_made() {
    let rig = Rig::new();
    rig.rt.add(Owner("a"), "a").unwrap();
    rig.put("a", "a:1", png(16, RED, false));
    rig.ready("a:1", 16);
    rig.put("a", "a:1", Vec::new());
    assert_eq!(rig.refused("a:1"), "The picture is empty");
    assert_eq!(rig.store.held(), (0, 0), "the one before is not shown for it");
    let mut half = png(64, RED, true);
    half.truncate(half.len() / 2);
    rig.put("a", "a:2", half);
    assert_eq!(rig.refused("a:2"), "The picture is damaged");
    rig.put("a", "a:3", vec![0; MAX_FILE + 1]);
    assert_eq!(rig.refused("a:3"), "The file is too large to show as a picture");
    rig.put("a", "a:4", png(16, BLUE, false));
    rig.ready("a:4", 16);
}

#[test]
fn decoding_and_scaling_refuse_expired_deadline() {
    let bytes = funga_mycena::encode_png(&funga_mycena::RasterImage {
        width: 1,
        height: 1,
        rgba: vec![255; 4],
    })
    .unwrap();
    let lim = funga_mycena_pictures::Limits { side: 1, pixels: 1 };
    let read = |until| funga_mycena_pictures::Decoding::begin(bytes.clone(), lim, until).and_then(|d| d.whole());
    let ok = read(u64::MAX).unwrap();
    assert!(funga_stroma::now_ns() > 0);
    assert!(read(0).is_err());
    assert!(funga_mycena_pictures::scale_to(&ok, 2, 2, 0).is_err());
}
