//! Has a state and a family, with first values of its own, and does nothing about keeping them: that is left to a plugin of the host.
use funga_stroma::{CallError, FamilySlot, In, Message, Reply, Setup, State};

#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "$module/Doc@1", key = ())]
pub struct Doc(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, State)]
#[state(name = "$module/Row@1", key = u64)]
pub struct Row(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Edit@1", key = (), reply = Result<(), CallError>)]
pub enum Edit {
    Doc(Doc),
    /// Let the first restore be interrupted while this module holds the request.
    AfterRestart(Doc),
    Rows(Vec<(u64, Row)>),
    Remove(u64),
}

#[derive(Message)]
#[message(name = "$module/Pause@1", key = (), reply = ())]
struct Pause;

async fn pause(_: In<Pause>) -> Result<Reply<()>, CallError> {
    funga_stroma::sleep(std::time::Duration::from_secs(60)).await?;
    Ok(Reply(()))
}

async fn on_edit(
    m: In<Edit>,
    doc: &mut Doc,
    rows: FamilySlot<Row>,
    wait: funga_stroma::To<Pause>,
) -> Result<Reply<Result<(), CallError>>, CallError> {
    match m.into_inner() {
        Edit::Doc(new) => *doc = new,
        Edit::AfterRestart(new) => {
            if !funga_stroma::was_restarted() {
                wait.ask(Pause).await?;
            }
            *doc = new;
        }
        Edit::Rows(new) => {
            for (key, row) in new {
                rows.put(key, row)?;
            }
        }
        Edit::Remove(key) => {
            rows.remove(key)?;
        }
    }
    Ok(Reply(Ok(())))
}

#[funga_stroma::module(
    name = "test-owner",
    version = "1.0.0",
    exports = [Doc, Edit],
    export_dynamic = [Row],
    opt_clock,
)]
fn entry(s: &mut Setup) {
    let doc = s.state_with((), Doc(1));
    let rows = s.family_slot::<Row>(());
    let edit = s.message::<Edit>(());
    let wait = s.private_message::<Pause>(());
    s.actor(pause, wait);
    s.group(doc).on_with(edit, on_edit, (rows, wait));
}
