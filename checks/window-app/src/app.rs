//! A real window with a module host, a supervised child and a final durable edit.

use funga_mycena::{Align, Component, Justify, Ui, WindowError, button, column, window};
use funga_stroma::{CallError, In, Key, Message, Plugin, Read, Runtime, Setup, SetupError, State, To, at_commit};
use funga_stroma_host::Host;
use funga_trametes::{DiskStore, Get, Put, StoreFlush};
use funga_xylaria::{Output, ProcessEvent, Processes, ProcessesFace, Spawn, Spec, StopAll};
use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, Default, Clone, PartialEq, Eq, State)]
#[state(name = "window_check/Revision@1")]
struct Revision(u64);

#[derive(Clone, Debug, Message)]
#[message(name = "window_check/Edit@1", reply = ())]
struct Edit;

fn edit(_: In<Edit>, revision: &mut Revision) -> Result<(), CallError> {
    revision.0 += 1;
    let n = revision.0;
    at_commit(move || println!("edit {n}"))
}

fn event(ev: In<ProcessEvent>) -> Result<(), CallError> {
    match ev.into_inner().what {
        Output::Started { pid } => at_commit(move || println!("started {pid}"))?,
        Output::SpawnFailed(why) => at_commit(move || eprintln!("helper failed: {why}"))?,
        _ => {}
    }
    Ok(())
}

struct Services;

impl Plugin for Services {
    type Face = (Read<Revision>, To<Edit>, ProcessesFace);

    fn build(self, _: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        let revision = s.state::<Revision>(());
        let change = s.message::<Edit>(());
        s.group(revision).on(change, edit);
        let deliver = s.private_message::<ProcessEvent>(());
        s.actor(event, deliver);
        let children = s.add(
            Processes {
                deliver,
                companion: None,
                inherits: |key| key == "PATH",
            },
            "children",
        )?;
        Ok((revision.read_only(), change, children))
    }
}

struct Editor(To<Edit>);

impl Component for Editor {
    type Face = ();

    fn build(self, ui: &mut Ui, _: &mut Setup) -> Result<(), SetupError> {
        let change = ui.action(self.0);
        ui.static_view(
            column([button("Edit").sends(change, Edit)])
                .align(Align::Center)
                .justify(Justify::Center)
                .grow(1.0),
        );
        Ok(())
    }
}

fn failure(e: impl std::fmt::Display) -> WindowError {
    WindowError::Window(e.to_string())
}

pub fn run() -> Result<(), WindowError> {
    let mut args = std::env::args_os().skip(1);
    let dir = PathBuf::from(args.next().ok_or_else(|| failure("pass a new store directory"))?);
    let mode = args.next().unwrap_or_default();
    if mode == "verify" {
        // Open the disk again in a fresh process, after the window has gone away.
        let rt = Runtime::builder().build();
        let (_, disk) = rt.add(DiskStore::new(dir), "edits")?;
        let saved = rt
            .block_on(disk.store.api.get.ask(Get { key: "last".into() }))
            .map_err(failure)?
            .map_err(failure)?;
        if saved.as_deref() != Some(b"2") {
            return Err(failure("the second edit did not survive closing"));
        }
        return Ok(());
    }
    let stall = mode == "stall";
    let timeout = if stall {
        Duration::from_millis(1500)
    } else {
        Duration::from_secs(3)
    };
    let result = window("Closing")
        .size(320, 220)
        .shutdown_timeout(timeout)
        .run_with(|rt| {
            let host = Host::attach(rt).map_err(failure)?;
            let (_, disk) = rt.add(DiskStore::new(dir), "edits")?;
            let (_, (revision, change, children)) = rt.add(Services, ())?;
            let spawn = Spawn {
                name: "helper".into(),
                spec: Spec {
                    argv: vec!["sleep".into(), "30".into()],
                    ..Spec::default()
                },
            };
            rt.block_on(children.spawn.ask(spawn))
                .map_err(failure)?
                .map_err(failure)?
                .map_err(failure)?;
            Ok((Editor(change), async move {
                let _host = host;
                let left = children
                    .stop_all
                    .ask(StopAll { within_ms: 1000 })
                    .await
                    .map_err(failure)?;
                if left != 0 {
                    return Err(failure("the helper survived StopAll"));
                }
                let last = revision
                    .get()
                    .map_err(failure)?
                    .ok_or_else(|| failure("missing edit state"))?;
                let put = Put {
                    key: "last".into(),
                    val: last.0.to_string().into_bytes(),
                };
                let outcome = disk.store.api.put.ask(put).await.map_err(failure)?;
                if !outcome.is_stored() {
                    return Err(failure(format!("edit refused: {outcome:?}")));
                }
                disk.flush.ask(StoreFlush).await.map_err(failure)?.map_err(failure)?;
                println!("saved {}", last.0);
                if stall {
                    std::future::pending::<()>().await;
                }
                Ok(())
            }))
        });
    if stall {
        match result {
            Err(WindowError::Window(why)) if why.contains("closing work timed out") => return Ok(()),
            Ok(()) => return Err(failure("unreported close timeout")),
            Err(e) => return Err(e),
        }
    }
    result
}
