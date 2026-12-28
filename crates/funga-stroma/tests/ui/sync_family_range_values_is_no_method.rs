use funga_stroma::{FamilyRead, In, Message, Reply, State, WatchFamily};

#[derive(Clone, Default, State)]
#[state(name = "ui/Row@1", key = u64)]
struct Row(String);

#[derive(Clone, Copy, Message)]
#[message(name = "ui/Ask@1", reply = usize)]
struct Ask;

// Synchronous mid-handler family range/all/entries methods are not supported.
fn bad_range(_: In<Ask>, fam: FamilyRead<Row>) -> Reply<usize> {
    let rows = fam.range_values(..);
    Reply(rows.len())
}

fn bad_watch_entries(wf: WatchFamily<Row>) {
    let _ = wf.entries();
}

fn main() {
    let _ = bad_range;
    let _ = bad_watch_entries;
}
