use funga_stroma::{FamilyRead, In, Message, Reply, State};

#[derive(Clone, Default, State)]
#[state(name = "ui/GetRow@1", key = u64)]
struct GetRow(u64);

#[derive(Clone, Copy, Message)]
#[message(name = "ui/GetAsk@1", reply = Option<GetRow>)]
struct GetAsk(u64);

// `FamilyRead::get` is an async future and cannot return synchronously in a `fn` handler.
fn bad_sync_get(m: In<GetAsk>, fam: FamilyRead<GetRow>) -> Reply<Option<GetRow>> {
    let v: Option<GetRow> = fam.get(m.0);
    Reply(v)
}

fn main() {
    let _ = bad_sync_get;
}
