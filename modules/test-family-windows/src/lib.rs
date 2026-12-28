//! Reads a family written by another plugin, returning its rows, delta changes since a sequence,
//! and bounded sub-range windows over it.
use funga_stroma::{CallError, FamilyRead, In, Local, Message, OptWindow, Out, Reply, Setup, State, WindowSpec, local};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "rows/Row@1", key = String)]
pub struct Row(pub u64);

/// All rows, in order.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Rows@1", key = (), reply = Result<Vec<(String, u64)>, CallError>)]
pub struct Rows;

async fn on_rows(_: In<Rows>, rows: FamilyRead<Row>) -> Reply<Result<Vec<(String, u64)>, CallError>> {
    let got = rows.try_range_values_limited(.., 100).await;
    Reply(got.map(|v| v.into_iter().map(|(k, r)| (k, r.0)).collect()))
}

/// What changed since a sequence: the latest, whether some are missing, and how many are listed.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Since@1", key = (), reply = Result<(u64, bool, u64), CallError>)]
pub struct Since(pub u64);

async fn on_since(m: In<Since>, rows: FamilyRead<Row>) -> Reply<Result<(u64, bool, u64), CallError>> {
    Reply(
        rows.changes_since(m.0, 10_000)
            .await
            .map(|(seq, missed, list)| (seq, missed, list.len() as u64)),
    )
}

/// What a window holds, and how often its handler ran.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Shown@1", key = String)]
pub struct Shown {
    pub runs: u64,
    pub rows: Vec<(String, u64)>,
}

/// Moves the third window.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Point@1", key = (), reply = ())]
pub struct Point(pub WindowSpec<String>);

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

#[funga_stroma::module(
    name = "family-windows",
    memory_soft = 16_777_216,
    memory_strict = false,
    export_open = [Rows, Since, Shown, Point],
    needs = [opt_read(Row)],
)]
fn entry(s: &mut Setup) {
    let rows = s.import_family_in::<Row>("rows");
    let ask = s.message::<Rows>(());
    s.actor(on_rows, (ask, rows));
    let ask = s.message::<Since>(());
    s.actor(on_since, (ask, rows));

    let tail = s.window_tail_in(rows, funga_stroma::prefix("b/"), 2);
    let head = s.window_head_in(rows, "b/2".to_string()..="b/5".to_string(), 2);
    let cursor = s.private_state_with("cursor", WindowSpec::tail(1));
    let moved = s.window_around(rows, cursor.read_only(), 100);
    let ask = s.message::<Point>(());
    s.actor_to(point, ask, cursor);
    for (name, w) in [("tail", tail), ("head", head), ("moved", moved)] {
        let shown = s.state_with(name.to_string(), Shown::default());
        s.actor_to(show, (w, local(0u64)), shown);
    }
}
