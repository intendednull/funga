# funga-trametes

Trametes is storage for programs written with [Stroma](https://github.com/intendednull/funga): values by key, states that are
still there after a restart, and logs.

```rust
use funga_stroma::{Face, In, Key, Message, Plugin, Read, Reply, Runtime, Setup, SetupError, State, To};
use funga_trametes::{DiskStore, PersistFlush, PersistPlugin};

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "counter/Count@1", key = ())]
pub struct Count(pub i32);

#[derive(Debug, Clone, Message)]
#[message(name = "counter/Change@1", key = (), reply = ())]
pub enum Change {
    Add(i32),
    /// What was stored comes back as a message, since only this group writes the state.
    Restore(Count),
}

fn on_change(m: In<Change>, count: &mut Count) -> Reply<()> {
    match m.into_inner() {
        Change::Add(n) => count.0 += n,
        Change::Restore(stored) => *count = stored,
    }
    Reply(())
}

pub struct Counter {
    pub dir: std::path::PathBuf,
}

#[derive(Clone, Face)]
pub struct CounterFace {
    pub count: Read<Count>,
    pub change: To<Change>,
    /// Answers when all changes are saved.
    pub flush: To<PersistFlush>,
}

impl Plugin for Counter {
    type Face = CounterFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<CounterFace, SetupError> {
        let disk = s.add(DiskStore::new(self.dir), "main")?;
        let count = s.state::<Count>(());
        let change = s.message::<Change>(());
        s.group(count).on(change, on_change);
        let api = disk.store.api;
        let saved = PersistPlugin::new(count.read_only(), "count", api.get, api.put, change, Change::Restore);
        let saved = s.add(saved.with_sync(disk.store.sync), "saved")?;
        Ok(CounterFace { count: count.read_only(), change, flush: saved.flush })
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join(format!("counter-{}", std::process::id()));
    for start in 1..=2 {
        let rt = Runtime::stepped(42);
        let (_plugin, counter) = rt.add(Counter { dir: dir.clone() }, ())?;
        rt.run_until_settled(1_000);
        rt.block_on(counter.change.ask(Change::Add(5)))??;
        rt.block_on(counter.flush.ask(PersistFlush))???;
        assert_eq!(counter.count.get(), Ok(Some(Count(5 * start))));
    }
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
```

- **What can't be read is an error, not "nothing there".** All that is on the disk has a checksum, and after each sync a mark says how
  far it went, so damage is told from a write that a crash cut short. There is one gap. A crash of the machine can lose the last mark,
  and if what was synced last is then damaged as well, it can't be told from a write that was cut short. It is cut off when the store or
  the log is opened, and `recovered` says so. A saved state carries its kind and version too. If a restore fails, nothing is written
  over what is stored.
- **A write to the disk survives the end of the process at once, and a crash of the machine 50 ms later**, or as soon as a
  `StoreSync` is answered. Several entries can be stored in one step, all or none.
- **A store may be shared.** Each module gets a part to itself, whatever keys it uses.
- **Logs** keep entries in order, with positions, retention, and watchers that miss nothing or are told what they missed.
- **Tests can crash the disk** at every single write of a store or a log, through the trait `Disk`.

A WebAssembly module has the store's messages, the versions, and the plugins that save states. The host has the store.

A directory belongs to one process at a time. In it are `lock`, `journal`, `records/` with a file for each record, and `logs/`
with a directory for each log. `lock` says who has the directory; on Windows, where nobody can read a locked file, `lock.holder`
does. Every other file begins with four letters and the number of its format.

Early development: much will still change. Changes that break your code come with a new minor version (0.2, 0.3).

Licensed under either of Apache-2.0 or MIT, at your option.
