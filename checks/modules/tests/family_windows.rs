//! Module and grant-filtered family tests: a module outliving a family's owner, missed-change
//! reporting through `changes_since`, bounded sub-range windows inside a module, and windows with
//! per-key read grants.
use funga_stroma::{
    CallError, Face, FamilyRead, FamilySlot, In, Key, Local, Message, OptWindow, Out, Plugin, Read, Reply, Runtime,
    Setup, SetupError, State, To, WindowSpec, local, prefix,
};
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::{LoadOpts, ModStatus};
use funga_stroma_host::perm::Dir;
use funga_stroma_host::wt::{WtConfig, engine as wt_engine};
use std::collections::BTreeMap;
use std::ops::RangeBounds;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "rows/Row@1", key = String)]
struct Row(u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "rows/Edit@1", key = (), reply = Result<(), CallError>)]
struct Edit {
    id: String,
    to: Option<u64>,
}

fn edit(m: In<Edit>, rows: FamilySlot<Row>) -> Reply<Result<(), CallError>> {
    let e = m.into_inner();
    Reply(match e.to {
        Some(n) => rows.put(e.id, Row(n)),
        None => rows.remove(e.id),
    })
}

struct Owner;
impl Plugin for Owner {
    type Face = To<Edit>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Edit>, SetupError> {
        let rows = s.family_slot::<Row>("rows");
        let ask = s.message::<Edit>(());
        s.actor(edit, (ask, rows));
        Ok(ask)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Rows@1", key = (), reply = Result<Vec<(String, u64)>, CallError>)]
struct Rows;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Since@1", key = (), reply = Result<(u64, bool, u64), CallError>)]
struct Since(u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Shown@1", key = String)]
struct Shown {
    runs: u64,
    rows: Vec<(String, u64)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Point@1", key = (), reply = ())]
struct Point(WindowSpec<String>);

fn point(m: In<Point>) -> (Out<WindowSpec<String>>, Reply<()>) {
    (Out(m.into_inner().0), Reply(()))
}

fn show(w: OptWindow<Row>, mut runs: Local<u64>) -> Out<Shown> {
    *runs += 1;
    Out(Shown {
        runs: *runs,
        rows: w.rows().iter().map(|(k, r)| (k.clone(), r.0)).collect(),
    })
}

struct Lens(&'static str);
impl Plugin for Lens {
    type Face = ();
    fn build(self, _: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.bind_grants_module(self.0);
        let rows: FamilyRead<Row> = s.family_in::<Row>("rows");
        let tail = s.window_tail_in(rows, prefix("b/"), 2);
        let head = s.window_head_in(rows, "b/2".to_string()..="b/5".to_string(), 2);
        let cursor = s.private_state_with("cursor", WindowSpec::tail(1));
        let moved = s.window_around(rows, cursor.read_only(), 100);
        let ask = s.message::<Point>(());
        s.actor_to(point, ask, cursor);
        for (name, w) in [("tail", tail), ("head", head), ("moved", moved)] {
            let shown = s.state_with(name.to_string(), Shown::default());
            s.actor_to(show, (w, local(0u64)), shown);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Face)]
struct Eye {
    tail: Read<Shown>,
    head: Read<Shown>,
    moved: Read<Shown>,
    point: To<Point>,
}

struct Look(Option<&'static str>);
impl Plugin for Look {
    type Face = Eye;
    fn build(self, _: Key, s: &mut Setup) -> Result<Eye, SetupError> {
        let mut shown = |name: &str| match self.0 {
            Some(inst) => s.import_state_from::<Shown>(inst, name.to_string()),
            None => s.import_state::<Shown>(name.to_string()),
        };
        let (tail, head, moved) = (shown("tail"), shown("head"), shown("moved"));
        let point = match self.0 {
            Some(inst) => s.import_message_from::<Point>(inst, ()),
            None => s.import_message::<Point>(()),
        };
        Ok(Eye {
            tail,
            head,
            moved,
            point,
        })
    }
}

struct AskRows;
impl Plugin for AskRows {
    type Face = To<Rows>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Rows>, SetupError> {
        Ok(s.import_message_from::<Rows>("family-windows", ()))
    }
}

struct AskSince;
impl Plugin for AskSince {
    type Face = To<Since>;
    fn build(self, _: Key, s: &mut Setup) -> Result<To<Since>, SetupError> {
        Ok(s.import_message_from::<Since>("family-windows", ()))
    }
}

fn until(rt: &Runtime, what: &str, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(20), "waited for {what}");
        if rt.is_stepped() {
            let _ = rt.advance_by(Duration::from_millis(1), 100_000);
        } else {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

fn model(rows: &BTreeMap<String, u64>, spec: &WindowSpec<String>) -> Vec<(String, u64)> {
    let mine: Vec<(String, u64)> = rows
        .iter()
        .filter(|(k, _)| spec.range.contains(*k))
        .map(|(k, n)| (k.clone(), *n))
        .collect();
    let last = |v: Vec<(String, u64)>, n: u32| v[v.len().saturating_sub(n as usize)..].to_vec();
    match (spec.mode, &spec.anchor) {
        (1, _) => mine.into_iter().take(spec.limit as usize).collect(),
        (_, None) => last(mine, spec.limit),
        (_, Some(a)) => {
            let (lower, rest): (Vec<_>, Vec<_>) = mine.into_iter().partition(|(k, _)| k < a);
            let (own, higher): (Vec<_>, Vec<_>) = rest.into_iter().partition(|(k, _)| k == a);
            last(lower, spec.before)
                .into_iter()
                .chain(own)
                .chain(higher.into_iter().take(spec.after as usize))
                .collect()
        }
    }
}

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
    fn key(&mut self) -> String {
        format!("{}/{}", ["a", "b", "bb", "c"][self.below(4) as usize], self.below(8))
    }
    fn spec(&mut self) -> WindowSpec<String> {
        let spec = match self.below(3) {
            0 => WindowSpec::tail(1 + self.below(4) as u32),
            1 => WindowSpec::head(1 + self.below(4) as u32),
            _ => WindowSpec::around(self.key(), self.below(4) as u32, self.below(4) as u32),
        };
        match self.below(4) {
            0 => spec,
            1 => spec.within(self.key()..self.key()),
            _ => spec.within(prefix(["a/", "b/", "b", "d"][self.below(4) as usize])),
        }
    }
}

fn windows_hold_a_part(rt: &Runtime, from_mod: Option<&'static str>, rounds: u64, may: impl Fn(&str) -> bool) {
    let (_o, edit) = rt.add(Owner, ()).unwrap();
    let (_e, eye) = rt.add(Look(from_mod), ()).unwrap();
    let shown = |name: &str| match name {
        "tail" => eye.tail.get().unwrap().unwrap(),
        "head" => eye.head.get().unwrap().unwrap(),
        _ => eye.moved.get().unwrap().unwrap(),
    };
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let mut rows = BTreeMap::new();
    let mut specs = [
        ("tail", WindowSpec::tail(2).within(prefix("b/"))),
        (
            "head",
            WindowSpec::head(2).within("b/2".to_string()..="b/5".to_string()),
        ),
        ("moved", WindowSpec::tail(1)),
    ];
    let settle = || {
        let _ = rt.advance_by(Duration::from_millis(1), 100_000);
    };
    settle();
    let (mut neighbours, mut changes) = (0, 0);
    for round in 0..rounds {
        if rng.below(6) == 0 {
            specs[2].1 = rng.spec();
            let to = specs[2].1.clone();
            rt.block_on(async move { eye.point.ask(Point(to)).await })
                .unwrap()
                .unwrap();
            settle();
        }
        let before: Vec<Shown> = specs.iter().map(|(name, _)| shown(name)).collect();
        let (id, to) = (rng.key(), (rng.below(3) != 0).then_some(round));
        match to {
            Some(n) => rows.insert(id.clone(), n),
            None => rows.remove(&id),
        };
        rt.block_on(edit.ask(Edit { id: id.clone(), to }))
            .unwrap()
            .unwrap()
            .unwrap();
        settle();
        for ((name, spec), was) in specs.iter().zip(before) {
            let now = shown(name);
            let seen = rows
                .iter()
                .filter(|(k, _)| may(k))
                .map(|(k, n)| (k.clone(), *n))
                .collect();
            assert_eq!(
                now.rows,
                model(&seen, spec),
                "round {round}, {name}: {spec:?} after {id} = {to:?} in {rows:?}"
            );
            changes += u32::from(now.rows != was.rows);
            if !spec.range.contains(&id) {
                neighbours += 1;
                assert_eq!(
                    now.runs, was.runs,
                    "round {round}, {name}: woken by the neighbour {id}, {spec:?}"
                );
            }
        }
    }
    assert!(
        neighbours > rounds / 2 && u64::from(changes) > rounds / 8,
        "{neighbours} neighbours, {changes} changes"
    );
}

#[test]
fn a_module_that_reads_a_family_outlives_its_owner_too() {
    for real in [false, true] {
        let rt = if real {
            Runtime::builder().native_workers(2).module_workers(1).build()
        } else {
            Runtime::stepped(3)
        };
        let (_c, core) = rt.add(CorePlugins::default(), ()).unwrap();
        let host = core.loader.as_ref().unwrap().host.clone();
        host.grants()
            .grant_kind::<Row>("family-windows", Dir::Read, None, "test")
            .unwrap();
        let wasm = module_tests::wasm("test-family-windows");
        let engine = wt_engine(WtConfig::for_runtime(&rt)).unwrap();
        let opts = LoadOpts {
            name: Some("family-windows".into()),
            ..Default::default()
        };
        let loaded = host.load(&wasm, &engine, &Arrangement::for_runtime(&rt), opts).unwrap();
        until(&rt, "the module to run", || match host.status(&loaded.m) {
            ModStatus::Failed(why) => panic!("{why}"),
            s => s == ModStatus::Running,
        });
        let (_a, rows) = rt.add(AskRows, ()).unwrap();
        let sees = |want: &[(&str, u64)]| {
            let want: Vec<(String, u64)> = want.iter().map(|(k, n)| (k.to_string(), *n)).collect();
            assert_eq!(rt.block_on(rows.ask(Rows)).unwrap().unwrap(), Ok(want));
        };
        for n in 0..3 {
            let (owner, edit) = rt.add(Owner, ()).unwrap();
            let put = |to| {
                rt.block_on(edit.ask(Edit { id: "a".into(), to }))
                    .unwrap()
                    .unwrap()
                    .unwrap()
            };
            put(Some(n));
            sees(&[("a", n)]);
            put(None);
            sees(&[]);
            put(Some(n + 10));
            sees(&[("a", n + 10)]);
            rt.remove(owner);
            sees(&[]);
        }
        host.unload_nowait(&loaded.m);
        until(&rt, "the module to be gone", || {
            matches!(host.status(&loaded.m), ModStatus::Unloaded)
        });
        assert!(
            rt.host_system()
                .lookup_family_scoped(
                    "rows/Row@1",
                    &funga_stroma_core::system::managed_family_ns(&Key::from("rows").to_wire_bytes())
                )
                .is_none()
        );
        rt.shutdown();
    }
}

/// A module has no `watch_range`: it asks for the changes since the last it knows, and is told when some are missing.
#[test]
fn a_module_that_asks_for_changes_is_told_that_some_are_missing() {
    let rt = Runtime::stepped(31);
    let (_, edit) = rt.add(Owner, ()).unwrap();
    rt.block_on(edit.ask(Edit {
        id: "stays".into(),
        to: Some(1),
    }))
    .unwrap()
    .unwrap()
    .unwrap();
    let (_c, core) = rt.add(CorePlugins::default(), ()).unwrap();
    let host = core.loader.as_ref().unwrap().host.clone();
    host.grants()
        .grant_kind::<Row>("family-windows", Dir::Read, None, "test")
        .unwrap();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).unwrap();
    let wasm = module_tests::wasm("test-family-windows");
    let opts = LoadOpts {
        name: Some("family-windows".into()),
        ..Default::default()
    };
    let loaded = host.load(&wasm, &eng, &Arrangement::for_runtime(&rt), opts).unwrap();
    until(&rt, "the module to run", || match host.status(&loaded.m) {
        ModStatus::Failed(why) => panic!("{why}"),
        s => s == ModStatus::Running,
    });
    let (_a, since) = rt.add(AskSince, ()).unwrap();
    let ask = |seq| {
        rt.block_on(async move { since.ask(Since(seq)).await })
            .unwrap()
            .unwrap()
            .unwrap()
    };
    let (at, missed, listed) = ask(0);
    assert!(!missed && listed == 1);
    rt.block_on(async move {
        for i in 0..2_100u64 {
            edit.ask(Edit {
                id: "guest".into(),
                to: Some(i),
            })
            .await
            .unwrap()
            .unwrap();
            edit.ask(Edit {
                id: "guest".into(),
                to: None,
            })
            .await
            .unwrap()
            .unwrap();
        }
    })
    .unwrap();
    let (now, missed, listed) = ask(at);
    assert!(missed && listed == 0 && now == at + 4_200, "{now} {missed} {listed}");
    assert_eq!(ask(now), (now, false, 0));
}

#[test]
fn a_modules_windows_over_a_part_of_a_family() {
    let rt = Runtime::stepped(12);
    let (_c, core) = rt.add(CorePlugins::default(), ()).unwrap();
    let host = core.loader.as_ref().unwrap().host.clone();
    host.grants()
        .grant_kind::<Row>("family-windows", Dir::Read, None, "test")
        .unwrap();
    let eng = wt_engine(WtConfig::for_runtime(&rt)).unwrap();
    let wasm = module_tests::wasm("test-family-windows");
    let opts = LoadOpts {
        name: Some("family-windows".into()),
        ..Default::default()
    };
    let m = host.load(&wasm, &eng, &Arrangement::for_runtime(&rt), opts).unwrap();
    until(&rt, "the module to run", || match host.status(&m.m) {
        ModStatus::Failed(why) => panic!("{why}"),
        s => s == ModStatus::Running,
    });
    windows_hold_a_part(&rt, Some("family-windows"), 600, |_| true);
}

/// A plugin that may read some of the rows only: its windows hold the next readable row instead and
/// subscribe up to the rows it actually shows.
#[test]
fn a_window_over_rows_of_which_some_may_not_be_read() {
    let rt = Runtime::stepped(14);
    let (_c, core) = rt.add(CorePlugins::default(), ()).unwrap();
    let host = core.loader.as_ref().unwrap().host.clone();
    let may = |k: &str| k.bytes().last().is_some_and(|c| c % 3 != 0);
    for owner in ["a", "b", "bb", "c"] {
        for key in (0..8).map(|i| format!("{owner}/{i}")).filter(|k| may(k)) {
            host.grants()
                .grant_kind_key::<Row>("lens", &key, Dir::Read, None, "test")
                .unwrap();
        }
    }
    rt.add(Lens("lens"), ()).unwrap();
    windows_hold_a_part(&rt, None, 1_500, may);
}
