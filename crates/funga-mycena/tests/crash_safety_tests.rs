//! Regression tests for crash and pre-commit-rollback safety in Mycena's host,
//! fragment view bindings, and picture decoder.

use funga_mycena::host::{
    ActionRegistry, CopySink, MycenaConfig, MycenaFace, MycenaPlugin, SetView, bind_fragment_view,
};
use funga_mycena::pictures::{Outcome, PictureCmd, PictureStore, own_pictures};
use funga_mycena::proto::DisplayList;
use funga_mycena::{Component, Theme, Ui, View, button, column, link, testing::App, text};
use funga_stroma::{In, Key, Message, Out, Plugin, Read, Runtime, Setup, SetupError, State, To, Watch};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "crash_safe/Label@1")]
struct Label(String);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "crash_safe/SetLabel@1", reply = ())]
struct SetLabel(String);

fn on_set_label(m: In<SetLabel>, s: &mut Label) {
    s.0 = m.into_inner().0;
}

fn label_view(l: Watch<Label>) -> Out<View> {
    Out(text(&l.0))
}

struct RootLabel;

impl Component for RootLabel {
    type Face = To<SetLabel>;
    fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<To<SetLabel>, SetupError> {
        let label = ui.state_with(Label("v1".into()), s);
        let set = ui.message::<SetLabel>(s);
        s.group(label).on(set, on_set_label);
        ui.view(label_view, (label.read_only(),), s);
        Ok(set)
    }
}

struct MountRootLabel {
    face: MycenaFace,
    actions: funga_mycena::host::ActionRegistryHandle,
    theme: Read<Theme>,
}

impl Plugin for MountRootLabel {
    type Face = To<SetLabel>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<SetLabel>, SetupError> {
        Ui::mount_root(RootLabel, &self.face, self.actions, self.theme, s)
    }
}

struct FixedTheme;

impl Plugin for FixedTheme {
    type Face = Read<Theme>;
    fn build(self, _: Key, s: &mut Setup) -> Result<Read<Theme>, SetupError> {
        Ok(s.state_with((), Theme::dark()).read_only())
    }
}

fn dl_contains(dl: &DisplayList, needle: &str) -> bool {
    format!("{dl:?}").contains(needle)
}

#[test]
fn on_display_list_panic_keeps_views_and_display_list_consistent() {
    let rt = Runtime::stepped(1);
    let actions = ActionRegistry::new().into_shared();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = calls.clone();
    let cfg = MycenaConfig::headless(320.0, 200.0)
        .with_actions(actions.clone())
        .with_on_display_list(Arc::new(move |dl| {
            calls_cb.fetch_add(1, Ordering::SeqCst);
            if dl_contains(dl, "v2") {
                panic!("transient embedder callback failure");
            }
        }));
    let (_ui_h, face) = rt.add(MycenaPlugin::new(cfg), "ui").unwrap();
    let (_th_h, theme) = rt.add(FixedTheme, "theme").unwrap();
    let (_root_h, set_label) = rt
        .add(
            MountRootLabel {
                face,
                actions: actions.clone(),
                theme,
            },
            "root",
        )
        .unwrap();
    rt.run_until_settled(10_000);
    assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("v1")));

    // Embedder callback panics on "v2": committed views and display_list must still show "v2".
    set_label.try_send(SetLabel("v2".into())).unwrap();
    rt.run_until_settled(10_000);
    assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("v2")));
    assert!(dl_contains(&face.display_list.get().unwrap().unwrap(), "v2"));

    // Subsequent update "v3" still reaches both views and the callback.
    let before = calls.load(Ordering::SeqCst);
    set_label.try_send(SetLabel("v3".into())).unwrap();
    rt.run_until_settled(10_000);
    assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("v3")));
    assert!(dl_contains(&face.display_list.get().unwrap().unwrap(), "v3"));
    assert!(calls.load(Ordering::SeqCst) > before);
}

#[test]
fn panicking_link_mapper_does_not_tear_mycena_host() {
    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "crash_safe/Clicks@1")]
    struct Clicks(u32);

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "crash_safe/Clicked@1", reply = ())]
    struct Clicked;

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "crash_safe/MappedLink@1", reply = ())]
    struct MappedLink(String);

    struct LinkPanicComp;

    impl Component for LinkPanicComp {
        type Face = ();
        fn build(self, ui: &mut Ui, s: &mut Setup) -> Result<(), SetupError> {
            let clicks = ui.state::<Clicks>(s);
            let clicked = ui.message::<Clicked>(s);
            let bad_to = ui.message::<MappedLink>(s);
            let bad_link = ui.on_link(bad_to, |_| panic!("bad link mapper"));
            s.group(clicks).on(clicked, |_: In<Clicked>, c: &mut Clicks| c.0 += 1);
            s.actor(|_: In<MappedLink>| (), bad_link);
            ui.view(
                |c: Watch<Clicks>, clicked: To<Clicked>, bad_link: To<MappedLink>| {
                    Out(column([
                        text(format!("clicks: {}", c.0)),
                        link("Broken", "app:bad").on_link_mapped(bad_link),
                        button("Good").sends(clicked, Clicked),
                    ]))
                },
                (clicks.read_only(), clicked, bad_link),
                s,
            );
            Ok(())
        }
    }

    let mut app = App::builder().size(320, 200).mount(LinkPanicComp).unwrap();
    assert!(app.has_text("clicks: 0"));
    // Clicking the link whose mapper panics must be caught cleanly (dispatch failure, no crash).
    let err = app
        .press("Broken")
        .expect_err("panicking mapper reports dispatch failure");
    let msg = err.to_string();
    assert!(
        msg.contains("dispatch failure") && !msg.contains("crashed"),
        "expected caught dispatch failure, got: {msg}"
    );
    app.press("Good").unwrap();
    assert!(app.has_text("clicks: 1"), "texts after recovery: {:?}", app.texts());
}

#[test]
fn panicking_copy_sink_does_not_tear_mycena_host() {
    struct PanickingCopySink;
    impl CopySink for PanickingCopySink {
        fn copied(&self, _text: &str) {
            panic!("clipboard unavailable");
        }
        fn selected(&self, _text: &str) {
            panic!("selection unavailable");
        }
    }

    let rt = Runtime::stepped(10);
    let actions = ActionRegistry::new().into_shared();
    let cfg = MycenaConfig::headless(320.0, 200.0)
        .with_actions(actions.clone())
        .with_copies(Arc::new(PanickingCopySink));
    let (_ui_h, face) = rt.add(MycenaPlugin::new(cfg), "ui").unwrap();
    let (_th_h, theme) = rt.add(FixedTheme, "theme").unwrap();
    let (_root_h, set_label) = rt
        .add(
            MountRootLabel {
                face,
                actions: actions.clone(),
                theme,
            },
            "root",
        )
        .unwrap();
    rt.run_until_settled(10_000);

    // CopySink panics inside CopyText: must be caught without crashing MycenaPlugin.
    face.copy_text
        .try_send(funga_mycena::CopyText("secret".into()))
        .unwrap();
    rt.run_until_settled(10_000);
    set_label.try_send(SetLabel("still-alive".into())).unwrap();
    rt.run_until_settled(10_000);
    assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("still-alive")));
}

#[cfg(feature = "faults")]
#[test]
fn set_view_pre_commit_fail_does_not_freeze_flush_scheduled() {
    use funga_stroma::faults::{Fault, Issue, Plan};
    let rt = Runtime::stepped(2);
    let (_ui_h, face) = rt.add(MycenaPlugin::headless(320.0, 200.0), "ui").unwrap();
    rt.run_until_settled(10_000);

    // Pre-commit Fault::Fail on SetView rolls back FlushViews; flush_scheduled must not stay true.
    let report = rt
        .fault_case(
            Plan::default()
                .once("mycena/SetView@1", Fault::Fail)
                .expect(Issue::Unanswered, "mycena/SetView@1", 1),
            || {
                face.set_view
                    .try_send(SetView::new("root", text("v1")))
                    .map_err(|e| e.to_string())?;
                rt.run_until_settled(10_000);
                face.set_view
                    .try_send(SetView::new("root", text("v2")))
                    .map_err(|e| e.to_string())?;
                rt.run_until_settled(10_000);
                Ok(())
            },
        )
        .unwrap();
    assert!(!report.hits.is_empty());

    assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("v2")));
    assert!(dl_contains(&face.display_list.get().unwrap().unwrap(), "v2"));
}

#[cfg(feature = "faults")]
#[test]
fn flush_views_pre_commit_fail_replays_mount_changes() {
    use funga_stroma::faults::{Fault, Issue, Plan};
    let rt = Runtime::stepped(3);
    let actions = ActionRegistry::new().into_shared();
    let cfg = MycenaConfig::headless(320.0, 200.0).with_actions(actions.clone());
    let (_ui_h, face) = rt.add(MycenaPlugin::new(cfg), "ui").unwrap();
    let (_th_h, theme) = rt.add(FixedTheme, "theme").unwrap();
    let (_root_h, set_label) = rt
        .add(
            MountRootLabel {
                face,
                actions: actions.clone(),
                theme,
            },
            "root",
        )
        .unwrap();
    rt.run_until_settled(10_000);
    assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("v1")));

    // Pre-commit Fault::Fail on FlushViews must not lose the mount's "v2" change.
    let report = rt
        .fault_case(
            Plan::default().once("mycena/FlushViews@1", Fault::Fail).expect(
                Issue::Unanswered,
                "mycena/FlushViews@1",
                1,
            ),
            || {
                set_label.try_send(SetLabel("v2".into())).map_err(|e| e.to_string())?;
                rt.run_until_settled(10_000);
                Ok(())
            },
        )
        .unwrap();
    assert!(!report.hits.is_empty());

    assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("v2")));
    assert!(dl_contains(&face.display_list.get().unwrap().unwrap(), "v2"));
}

#[cfg(feature = "faults")]
#[test]
fn bind_fragment_view_recovers_after_retry_failure() {
    use funga_stroma::faults::{Fault, Issue, Plan};

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "crash_safe/PublishFrag@1", reply = ())]
    struct PublishFrag(String);

    struct BoundFrag {
        set_view: To<SetView>,
    }

    impl Plugin for BoundFrag {
        type Face = (To<PublishFrag>, To<PublishFrag>);
        fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let view_slot = s.state_with(Key::from("frag"), text("v1"));
            let publish = s.message::<PublishFrag>(());
            s.group(view_slot)
                .on(publish, |m: In<PublishFrag>, v: &mut View| *v = text(m.into_inner().0));
            let _ = bind_fragment_view(s, self.set_view, "root", view_slot.read_only());
            let other = s.state_with(Key::from("other"), text("v1"));
            let second = s.private_message::<PublishFrag>(());
            s.group(other)
                .on(second, |m: In<PublishFrag>, v: &mut View| *v = text(m.into_inner().0));
            bind_fragment_view(s, self.set_view, "second", other.read_only());
            Ok((publish, second))
        }
    }

    let rt = Runtime::stepped(4);
    let (_ui_h, face) = rt.add(MycenaPlugin::headless(320.0, 200.0), "ui").unwrap();
    let (_frag_h, (publish, second)) = rt
        .add(
            BoundFrag {
                set_view: face.set_view,
            },
            "frag",
        )
        .unwrap();
    rt.run_until_settled(10_000);
    assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("v1")));

    // First SetView attempt hits Full, then FragmentRetry fails before commit: fallback timer
    // must still read Dep<View> and deliver "v2".
    let plan = Plan::default()
        .once("mycena/SetView@1", Fault::Full)
        .expect(Issue::PassedFull, "mycena/SetView@1", 1)
        .once("mycena/FragmentRetry@1", Fault::Fail)
        .expect(Issue::Unanswered, "mycena/FragmentRetry@1", 1);
    let report = rt
        .fault_case(plan, || {
            publish.try_send(PublishFrag("v2".into())).map_err(|e| e.to_string())?;
            rt.run_until_settled(10_000);
            second.try_send(PublishFrag("other".into())).unwrap();
            rt.advance_by(Duration::from_millis(50), 10_000);
            assert_eq!(rt.family_get(face.views, Key::from("second")), Some(text("other")));
            Ok(())
        })
        .unwrap();
    assert!(!report.hits.is_empty());

    assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("v2")));
    assert!(dl_contains(&face.display_list.get().unwrap().unwrap(), "v2"));
}

#[cfg(all(feature = "faults", feature = "painter"))]
fn tiny_png() -> Vec<u8> {
    let mut out = Vec::new();
    let mut enc = png::Encoder::new(&mut out, 2, 2);
    enc.set_color(png::ColorType::Rgba);
    let mut w = enc.write_header().unwrap();
    w.write_image_data(&[255u8; 16]).unwrap();
    w.finish().unwrap();
    out
}

#[cfg(all(feature = "faults", feature = "painter"))]
struct PicOwner(&'static str);

#[cfg(all(feature = "faults", feature = "painter"))]
impl Plugin for PicOwner {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        let _ = own_pictures(s, self.0);
        Ok(())
    }
}

#[cfg(all(feature = "faults", feature = "painter"))]
#[test]
fn pictures_step_pre_commit_fail_never_leaves_decoding_or_leaked_pixels() {
    use funga_stroma::faults::{Fault, Issue, Plan};
    let rt = Runtime::stepped(5);
    let store = PictureStore::default();
    let cfg = MycenaConfig::headless(64.0, 64.0).with_pictures(store.clone());
    let (_ui_h, face) = rt.add(MycenaPlugin::new(cfg), "ui").unwrap();
    let (_ow_h, ()) = rt.add(PicOwner("p"), "own").unwrap();
    rt.run_until_settled(10_000);

    let plan =
        Plan::default()
            .once("mycena/PictureStep@1", Fault::Fail)
            .expect(Issue::Unanswered, "mycena/PictureStep@1", 1);
    let report = rt
        .fault_case(plan, || {
            face.picture_cmd
                .try_send(PictureCmd::Put {
                    owner: "p".into(),
                    key: "p/a".into(),
                    bytes: tiny_png(),
                })
                .map_err(|e| e.to_string())?;
            rt.advance_by(Duration::from_millis(200), 20_000);
            Ok(())
        })
        .unwrap();
    assert!(!report.hits.is_empty());

    let outcome = rt.family_get(face.pictures, "p/a".to_owned()).map(|p| p.0);
    assert_eq!(
        store.version(),
        u64::from(store.get("p/a").is_some()),
        "rolled-back pixels were published"
    );
    assert!(
        !matches!(outcome, Some(Outcome::Decoding)),
        "picture stayed stuck in Decoding after step failure: {outcome:?}"
    );
    match outcome {
        Some(Outcome::Ready { .. }) => assert!(store.get("p/a").is_some()),
        Some(Outcome::Refused { .. }) | None => assert_eq!(store.held().0, 0, "leaked pixels in PictureStore"),
        Some(Outcome::Decoding) => unreachable!(),
    }
}

#[cfg(all(feature = "faults", feature = "painter"))]
#[test]
fn pictures_drop_pre_commit_fail_keeps_store_and_row_in_sync() {
    use funga_stroma::faults::{Fault, Issue, Plan};
    let rt = Runtime::stepped(6);
    let store = PictureStore::default();
    let cfg = MycenaConfig::headless(64.0, 64.0).with_pictures(store.clone());
    let (_ui_h, face) = rt.add(MycenaPlugin::new(cfg), "ui").unwrap();
    let (_ow_h, ()) = rt.add(PicOwner("p"), "own").unwrap();
    face.picture_cmd
        .try_send(PictureCmd::Put {
            owner: "p".into(),
            key: "p/b".into(),
            bytes: tiny_png(),
        })
        .unwrap();
    rt.advance_by(Duration::from_millis(50), 20_000);
    assert!(matches!(
        rt.family_get(face.pictures, "p/b".to_owned()).map(|p| p.0),
        Some(Outcome::Ready { width: 2, height: 2 })
    ));
    assert!(store.get("p/b").is_some());

    // Pre-commit Fault::Fail on Drop rolls back rows.remove; PictureStore must still hold pixels.
    let plan =
        Plan::default()
            .once("mycena/PictureCmd@1", Fault::Fail)
            .expect(Issue::Unanswered, "mycena/PictureCmd@1", 1);
    let report = rt
        .fault_case(plan, || {
            face.picture_cmd
                .try_send(PictureCmd::Drop { key: "p/b".into() })
                .map_err(|e| e.to_string())?;
            rt.run_until_settled(10_000);
            Ok(())
        })
        .unwrap();
    assert!(!report.hits.is_empty());

    assert!(matches!(
        rt.family_get(face.pictures, "p/b".to_owned()).map(|p| p.0),
        Some(Outcome::Ready { width: 2, height: 2 })
    ));
    assert!(
        store.get("p/b").is_some(),
        "PictureStore dropped pixels even though Drop rolled back"
    );
}

#[cfg(all(feature = "faults", feature = "painter"))]
#[test]
fn pictures_tell_survives_full_and_step_fail() {
    use funga_stroma::faults::{Fault, Issue, Plan};
    let rt = Runtime::stepped(7);
    let store = PictureStore::default();
    let cfg = MycenaConfig::headless(64.0, 64.0).with_pictures(store.clone());
    let (_ui_h, face) = rt.add(MycenaPlugin::new(cfg), "ui").unwrap();
    let (_ow_h, ()) = rt.add(PicOwner("p"), "own").unwrap();
    face.set_view
        .try_send(SetView::new("root", funga_mycena::view::image("p/c")))
        .unwrap();
    rt.run_until_settled(10_000);

    // PictureChanged hits Full, then the first retry PictureStep fails before commit:
    // known.tell survives in State and RECOVER delivers the notice to MycenaHost.
    let plan = Plan::default()
        .once("mycena/PictureChanged@1", Fault::Full)
        .expect(Issue::PassedFull, "mycena/PictureChanged@1", 1)
        .nth("mycena/PictureStep@1", Fault::Fail, 3)
        .expect(Issue::Unanswered, "mycena/PictureStep@1", 1);
    let report = rt
        .fault_case(plan, || {
            face.picture_cmd
                .try_send(PictureCmd::Put {
                    owner: "p".into(),
                    key: "p/c".into(),
                    bytes: tiny_png(),
                })
                .map_err(|e| e.to_string())?;
            rt.advance_by(Duration::from_millis(200), 20_000);
            Ok(())
        })
        .unwrap();
    assert_eq!(report.hits.len(), 2);

    let outcome = rt.family_get(face.pictures, "p/c".to_owned()).map(|p| p.0);
    assert!(
        !matches!(outcome, Some(Outcome::Decoding)),
        "picture stayed Decoding: {outcome:?}"
    );
    // Zero pending timers at rest after recovery completes.
    assert_eq!(rt.pending_oneshot_timers(), 0);
}

#[cfg(all(feature = "faults", feature = "painter"))]
#[test]
fn pictures_step_panic_reconciles_decoding_and_keeps_store_clean() {
    use funga_stroma::faults::{Fault, Issue, Plan};
    let rt = Runtime::stepped(8);
    let store = PictureStore::default();
    let cfg = MycenaConfig::headless(64.0, 64.0).with_pictures(store.clone());
    let (_ui_h, face) = rt.add(MycenaPlugin::new(cfg), "ui").unwrap();
    let (_ow_h, ()) = rt.add(PicOwner("p"), "own").unwrap();
    rt.run_until_settled(10_000);

    // Real handler crash (Fault::Panic) resets Local<Desk> to empty: RECOVER timer must mark
    // the orphaned Decoding row Refused and restore PictureStore with zero leaked pixels.
    let plan =
        Plan::default()
            .once("mycena/PictureStep@1", Fault::Panic)
            .expect(Issue::Unanswered, "mycena/PictureStep@1", 1);
    let report = rt
        .fault_case(plan, || {
            face.picture_cmd
                .try_send(PictureCmd::Put {
                    owner: "p".into(),
                    key: "p/panic".into(),
                    bytes: tiny_png(),
                })
                .map_err(|e| e.to_string())?;
            rt.advance_by(Duration::from_millis(200), 20_000);
            Ok(())
        })
        .unwrap();
    assert!(!report.hits.is_empty());

    let outcome = rt.family_get(face.pictures, "p/panic".to_owned()).map(|p| p.0);
    assert!(
        matches!(outcome, Some(Outcome::Refused { .. })),
        "expected orphaned Decoding row to become Refused after Desk reset, got {outcome:?}"
    );
    assert_eq!(store.held().0, 0, "leaked pixels in PictureStore after crash");
    assert_eq!(rt.pending_oneshot_timers(), 0);
}

#[cfg(feature = "faults")]
#[test]
fn bind_fragment_view_recovers_after_retry_panic() {
    use funga_stroma::faults::{Fault, Issue, Plan};

    #[derive(Debug, Clone, PartialEq, Eq, Message)]
    #[message(name = "crash_safe/PublishFragPanic@1", reply = ())]
    struct PublishFragPanic(String);

    struct BoundFrag {
        set_view: To<SetView>,
    }

    impl Plugin for BoundFrag {
        type Face = To<PublishFragPanic>;
        fn build(self, _: Key, s: &mut Setup) -> Result<To<PublishFragPanic>, SetupError> {
            let view_slot = s.state_with(Key::from("frag-p"), text("v1"));
            let publish = s.message::<PublishFragPanic>(());
            s.group(view_slot).on(publish, |m: In<PublishFragPanic>, v: &mut View| {
                *v = text(m.into_inner().0)
            });
            let _ = bind_fragment_view(s, self.set_view, "root", view_slot.read_only());
            Ok(publish)
        }
    }

    let rt = Runtime::stepped(9);
    let (_ui_h, face) = rt.add(MycenaPlugin::headless(320.0, 200.0), "ui").unwrap();
    let (_frag_h, publish) = rt
        .add(
            BoundFrag {
                set_view: face.set_view,
            },
            "frag",
        )
        .unwrap();
    rt.run_until_settled(10_000);
    assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("v1")));

    // First SetView hits Full, then FragmentRetry crashes (Fault::Panic): fallback timer still
    // reads authoritative Dep<View> and delivers "v2".
    let plan = Plan::default()
        .once("mycena/SetView@1", Fault::Full)
        .expect(Issue::PassedFull, "mycena/SetView@1", 1)
        .once("mycena/FragmentRetry@1", Fault::Panic)
        .expect(Issue::Unanswered, "mycena/FragmentRetry@1", 1);
    let report = rt
        .fault_case(plan, || {
            publish
                .try_send(PublishFragPanic("v2".into()))
                .map_err(|e| e.to_string())?;
            rt.advance_by(Duration::from_millis(50), 10_000);
            Ok(())
        })
        .unwrap();
    assert!(!report.hits.is_empty());

    assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("v2")));
    assert!(dl_contains(&face.display_list.get().unwrap().unwrap(), "v2"));
}

#[cfg(feature = "faults")]
#[test]
fn flush_views_panic_replays_mount_changes() {
    use funga_stroma::faults::{Fault, Issue, Plan};
    let rt = Runtime::stepped(11);
    let actions = ActionRegistry::new().into_shared();
    let cfg = MycenaConfig::headless(320.0, 200.0).with_actions(actions.clone());
    let (_ui_h, face) = rt.add(MycenaPlugin::new(cfg), "ui").unwrap();
    let (_th_h, theme) = rt.add(FixedTheme, "theme").unwrap();
    let (_root_h, set_label) = rt
        .add(
            MountRootLabel {
                face,
                actions: actions.clone(),
                theme,
            },
            "root",
        )
        .unwrap();
    rt.run_until_settled(10_000);
    assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("v1")));

    let report = rt
        .fault_case(
            Plan::default().once("mycena/FlushViews@1", Fault::Panic).expect(
                Issue::Unanswered,
                "mycena/FlushViews@1",
                1,
            ),
            || {
                set_label.try_send(SetLabel("v2".into())).map_err(|e| e.to_string())?;
                rt.run_until_settled(10_000);
                Ok(())
            },
        )
        .unwrap();
    assert!(!report.hits.is_empty());

    assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("v2")));
    assert!(dl_contains(&face.display_list.get().unwrap().unwrap(), "v2"));
}

#[cfg(feature = "faults")]
#[test]
fn first_flush_retry_preserves_the_mount_identity_for_later_removal() {
    use funga_stroma::faults::{Fault, Issue, Plan};
    let rt = Runtime::stepped(91);
    let actions = ActionRegistry::new().into_shared();
    let cfg = MycenaConfig::headless(320.0, 200.0).with_actions(actions.clone());
    let (_, face) = rt.add(MycenaPlugin::new(cfg), "ui").unwrap();
    let (_, theme) = rt.add(FixedTheme, "theme").unwrap();
    rt.run_until_settled(10_000);
    let plan =
        Plan::default()
            .once("mycena/FlushViews@1", Fault::Panic)
            .expect(Issue::Unanswered, "mycena/FlushViews@1", 1);
    let mount = || {
        rt.add(
            MountRootLabel {
                face,
                actions: actions.clone(),
                theme,
            },
            "root",
        )
        .unwrap()
    };
    rt.fault_case(plan, || {
        let (first, _) = mount();
        rt.run_until_settled(10_000);
        assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("v1")));
        rt.remove(first);
        rt.run_until_settled(10_000);
        assert_eq!(rt.family_get(face.views, Key::from("root")), None);
        let (second, _) = mount();
        rt.run_until_settled(10_000);
        rt.remove(second);
        let (third, label) = mount();
        label.try_send(SetLabel("replacement".into())).unwrap();
        rt.run_until_settled(10_000);
        assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("replacement")));
        rt.remove(third);
        rt.run_until_settled(10_000);
        assert_eq!(rt.family_get(face.views, Key::from("root")), None);
        Ok(())
    })
    .unwrap();
}

#[cfg(feature = "faults")]
#[test]
fn failed_view_does_not_surface_on_an_unrelated_flush() {
    use funga_stroma::faults::{Fault, Issue, Plan};
    let rt = Runtime::stepped(92);
    let (_, face) = rt.add(MycenaPlugin::headless(320.0, 200.0), "ui").unwrap();
    rt.run_until_settled(10_000);
    let plan = Plan::default()
        .once("mycena/SetView@1", Fault::Fail)
        .expect(Issue::Unanswered, "mycena/SetView@1", 1);
    rt.fault_case(plan, || {
        face.set_view
            .try_send(SetView::new("discard", text("rejected")))
            .unwrap();
        rt.run_until_settled(10_000);
        face.set_view.try_send(SetView::new("root", text("live"))).unwrap();
        rt.run_until_settled(10_000);
        assert_eq!(rt.family_get(face.views, Key::from("root")), Some(text("live")));
        assert_eq!(rt.family_get(face.views, Key::from("discard")), None);
        Ok(())
    })
    .unwrap();
}

#[cfg(all(feature = "faults", feature = "painter"))]
#[test]
fn rejected_picture_replacement_is_not_decoded_by_an_unrelated_step() {
    use funga_stroma::faults::{Fault, Issue, Plan};
    let rt = Runtime::stepped(93);
    let store = PictureStore::default();
    let cfg = MycenaConfig::headless(64.0, 64.0).with_pictures(store.clone());
    let (_, face) = rt.add(MycenaPlugin::new(cfg), "ui").unwrap();
    let (_, ()) = rt.add(PicOwner("p"), "own").unwrap();
    let put = |key: &str, bytes| {
        face.picture_cmd
            .try_send(PictureCmd::Put {
                owner: "p".into(),
                key: key.to_string(),
                bytes,
            })
            .unwrap()
    };
    put("p/a", tiny_png());
    rt.advance_by(Duration::from_millis(100), 20_000);
    let original = store.get("p/a").unwrap();
    let plan =
        Plan::default()
            .once("mycena/PictureCmd@1", Fault::Fail)
            .expect(Issue::Unanswered, "mycena/PictureCmd@1", 1);
    rt.fault_case(plan, || {
        put("p/a", vec![0]);
        rt.run_until_settled(2000);
        put("p/b", tiny_png());
        rt.advance_by(Duration::from_millis(100), 20_000);
        assert!(store.get("p/b").is_some());
        assert!(store.get("p/a").is_some_and(|p| Arc::ptr_eq(&p, &original)));
        Ok(())
    })
    .unwrap();
}

#[cfg(all(feature = "faults", feature = "painter"))]
#[test]
fn decoder_cannot_reuse_a_rejected_buffer_after_crash() {
    use funga_stroma::faults::{Fault, Issue, Plan};
    let rt = Runtime::stepped(94);
    let store = PictureStore::default();
    let cfg = MycenaConfig::headless(64.0, 64.0).with_pictures(store.clone());
    let (_, face) = rt.add(MycenaPlugin::new(cfg), "ui").unwrap();
    let (_, ()) = rt.add(PicOwner("p"), "own").unwrap();
    let plan = Plan::default()
        .once("mycena/PictureStep@1", Fault::Panic)
        .nth("mycena/PictureCmd@1", Fault::Fail, 2)
        .expect(Issue::Unanswered, "mycena/PictureStep@1", 1)
        .expect(Issue::Unanswered, "mycena/PictureCmd@1", 1);
    rt.fault_case(plan, || {
        let put = |bytes| {
            face.picture_cmd
                .try_send(PictureCmd::Put {
                    owner: "p".into(),
                    key: "p/a".into(),
                    bytes,
                })
                .unwrap()
        };
        put(vec![0]);
        rt.advance_by(Duration::from_millis(3), 20_000);
        put(tiny_png());
        rt.advance_by(Duration::from_millis(150), 20_000);
        assert!(store.get("p/a").is_none());
        assert!(matches!(
            rt.family_get(face.pictures, "p/a".to_string()).unwrap().0,
            Outcome::Refused { .. }
        ));
        Ok(())
    })
    .unwrap();
}

#[cfg(all(feature = "faults", feature = "painter"))]
#[test]
fn two_failed_steps_cannot_leave_a_decoder_stranded() {
    use funga_stroma::faults::{Fault, Issue, Plan};
    let rt = Runtime::stepped(95);
    let (_, face) = rt.add(MycenaPlugin::headless(64.0, 64.0), "ui").unwrap();
    let (_, ()) = rt.add(PicOwner("p"), "own").unwrap();
    let plan = Plan::default()
        .one_in("mycena/PictureStep@1", Fault::Fail, 1, 2)
        .expect(Issue::Unanswered, "mycena/PictureStep@1", 2);
    rt.fault_case(plan, || {
        face.picture_cmd
            .try_send(PictureCmd::Put {
                owner: "p".into(),
                key: "p/a".into(),
                bytes: tiny_png(),
            })
            .unwrap();
        rt.advance_by(Duration::from_millis(200), 20_000);
        assert_ne!(
            rt.family_get(face.pictures, "p/a".to_string()).unwrap().0,
            Outcome::Decoding
        );
        assert_eq!(rt.pending_oneshot_timers(), 0);
        Ok(())
    })
    .unwrap();
}

#[cfg(all(feature = "faults", feature = "painter"))]
#[test]
fn delayed_missing_owner_cannot_remove_the_replacement_picture() {
    use funga_stroma::faults::{Fault, Plan};
    let rt = Runtime::stepped(96);
    let (_, face) = rt.add(MycenaPlugin::headless(64.0, 64.0), "ui").unwrap();
    let put = || {
        face.picture_cmd
            .try_send(PictureCmd::Put {
                owner: "p".into(),
                key: "p/a".into(),
                bytes: tiny_png(),
            })
            .unwrap()
    };
    let plan = Plan::default().once("mycena/PictureLook@1", Fault::Commit(Duration::from_millis(40)));
    let report = rt
        .fault_case(plan, || {
            put();
            rt.run_until_settled(10_000);
            let (owner, ()) = rt.add(PicOwner("p"), "own").unwrap();
            put();
            rt.advance_by(Duration::from_millis(150), 20_000);
            assert!(matches!(
                rt.family_get(face.pictures, "p/a".to_string()).map(|p| p.0),
                Some(Outcome::Ready { .. })
            ));
            rt.remove(owner);
            rt.advance_by(Duration::from_millis(150), 20_000);
            assert!(rt.family_get(face.pictures, "p/a".to_string()).is_none());
            Ok(())
        })
        .unwrap();
    assert_eq!(report.hits.len(), 1);
}

#[cfg(feature = "faults")]
#[test]
fn removal_before_the_first_replay_clears_layout_and_row() {
    use funga_stroma::faults::{Fault, Issue, Plan};
    let rt = Runtime::stepped(97);
    let actions = ActionRegistry::new().into_shared();
    let cfg = MycenaConfig::headless(320.0, 200.0).with_actions(actions.clone());
    let (_, face) = rt.add(MycenaPlugin::new(cfg), "ui").unwrap();
    let (_, theme) = rt.add(FixedTheme, "theme").unwrap();
    rt.run_until_settled(10_000);
    let plan = Plan::default()
        .once("mycena/FlushViews@1", Fault::Fail)
        .nth("mycena/FlushViews@1", Fault::Queued(Duration::from_millis(30)), 2)
        .expect(Issue::Unanswered, "mycena/FlushViews@1", 1);
    let report = rt
        .fault_case(plan, || {
            let (first, _) = rt.add(MountRootLabel { face, actions, theme }, "root").unwrap();
            rt.run_until_settled(10_000);
            rt.remove(first);
            rt.advance_by(Duration::from_millis(100), 20_000);
            assert_eq!(rt.family_get(face.views, Key::from("root")), None);
            assert!(!dl_contains(&face.display_list.get().unwrap().unwrap(), "v1"));
            Ok(())
        })
        .unwrap();
    assert_eq!(report.hits.len(), 2);
}
