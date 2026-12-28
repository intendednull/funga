//! A stepped runtime with a module host in it, for tests. `checks/modules.sh` builds the modules.
#![allow(clippy::unwrap_used, clippy::panic, clippy::disallowed_macros)]

pub mod fake_store;
pub mod perm_harness;
pub mod real;
pub mod steps;
pub mod synthetic;
pub mod test_net;

use funga_stroma::{Codec, Key, Plugin, Read, RequestKind, Runtime, Setup, SetupError, StateData, StateKind, To};
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::{Arrangement, Loaded};
use funga_stroma_host::module::{Host, LoadOpts, ModStatus};
use funga_stroma_host::perm::{Dir, UserOnlyPolicy};
use funga_stroma_host::wt::{WtConfig, WtEngine, engine};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// How the code under test runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Way {
    Plugin,
    Module,
}

pub const BOTH: [Way; 2] = [Way::Plugin, Way::Module];

pub struct Rig {
    pub rt: Runtime,
    pub host: Host,
    engine: Arc<WtEngine>,
    arrangement: Arrangement,
}

impl Rig {
    pub fn new(seed: u64) -> Self {
        Self::with_runtime(Runtime::stepped(seed), seed)
    }

    pub fn with_runtime(rt: Runtime, seed: u64) -> Self {
        let core = CorePlugins::default().memory_budget(64 << 20).with_seeded_random(seed);
        let (_core, face) = rt.add(core, ()).unwrap();
        let host = face.loader.unwrap().host;
        host.grants().set_policy(Arc::new(UserOnlyPolicy));
        let engine = engine(WtConfig::for_runtime(&rt)).unwrap();
        let arrangement = Arrangement::for_runtime(&rt);
        let rig = Self {
            rt,
            host,
            engine,
            arrangement,
        };
        rig.settle();
        rig
    }

    pub fn settle(&self) {
        self.rt.run_until_settled(10_000);
    }

    /// Lets the runtime's clock go on, and does what falls due.
    pub fn pass(&self, time: Duration) {
        self.rt.advance_by(time, 10_000);
    }

    /// Lets the module `name` use `K` of the instance `of`. A plugin of the program needs no permission.
    pub fn allow<K: funga_stroma::Kind>(&self, name: &str, of: &str, dirs: &[Dir]) {
        for dir in dirs {
            self.host
                .grants()
                .grant_module::<K>(name, of, *dir, None, "test")
                .unwrap();
        }
    }

    /// Starts one of the modules under the name `name`, natively or from its WebAssembly file, and gives its face.
    /// A module has no face of its own: `import` makes the same one from what the module exports.
    pub fn start<P: Plugin>(
        &self,
        way: Way,
        name: &str,
        plugin: P,
        import: fn(&mut Setup, &str) -> P::Face,
    ) -> P::Face {
        let face = match way {
            Way::Plugin => self.rt.add(plugin, name).unwrap().1,
            Way::Module => {
                self.load(name);
                self.rt.add(Import(import), name).unwrap().1
            }
        };
        self.settle();
        face
    }

    /// Starts the module from its file.
    pub fn load(&self, name: &str) -> Loaded {
        self.load_as(name, name)
    }

    /// Starts the module `file` under the name `name`.
    pub fn load_as(&self, file: &str, name: &str) -> Loaded {
        let opts = LoadOpts {
            name: Some(name.into()),
            ..Default::default()
        };
        let module = self.try_load(file, opts).unwrap();
        self.wait_running(&module);
        module
    }

    /// Loads the module `file` and does not wait for it to run.
    pub fn try_load(&self, file: &str, opts: LoadOpts) -> Result<Loaded, String> {
        let loaded = self.host.load(&wasm(file), &self.engine, &self.arrangement, opts);
        loaded.map_err(|e| format!("{e:?}"))
    }

    /// The face of a module that runs.
    pub fn import<F>(&self, name: &str, import: fn(&mut Setup, &str) -> F) -> F {
        self.rt.add(Import(import), name).unwrap().1
    }

    /// Puts the module `name` in the place of one that runs.
    pub fn swap(&self, module: &Loaded, name: &str) {
        let staged = self.host.stage(&wasm(name), &self.engine).unwrap();
        let (host, m) = (self.host.clone(), module.m.clone());
        self.rt
            .block_on(async move { host.swap_staged_async(&m, staged).await })
            .unwrap()
            .unwrap();
        self.wait_running(module);
    }

    pub fn restart(&self, module: &Loaded) {
        self.host.restart(&module.m, "test");
        self.wait_running(module);
    }

    fn wait_running(&self, module: &Loaded) {
        for _ in 0..30 {
            self.settle();
            if matches!(self.host.status(&module.m), ModStatus::Running) {
                return;
            }
            self.pass(Duration::from_millis(1));
        }
        panic!("the module does not run: {:?}", self.host.status(&module.m));
    }

    /// Asks, and waits for the answer.
    pub fn ask<M>(&self, to: &To<M>, m: M) -> M::Reply
    where
        M: RequestKind + Codec + Send + Sync + 'static,
        M::Reply: Codec,
    {
        self.rt.block_on(to.ask(m)).unwrap().unwrap()
    }

    /// The newest value of a state, when all is done that can be done now.
    pub fn look<S: StateKind + Codec + StateData + Clone>(&self, state: &Read<S>) -> S {
        self.settle();
        state.get().unwrap().unwrap()
    }
}

/// The directory where built `.wasm` modules live (`STROMA_MODULES`, or `target/modules/.../release`).
pub fn wasm_dir() -> PathBuf {
    std::env::var_os("STROMA_MODULES").map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/modules/wasm32-unknown-unknown/release"),
        PathBuf::from,
    )
}

/// The file that `checks/modules.sh` built for a module of `modules/`: `test-<what>`, or the name of an example.
pub fn wasm(name: &str) -> Vec<u8> {
    let stem = name.replace('-', "_");
    let file = if stem.starts_with("test_") {
        format!("{stem}.wasm")
    } else {
        format!("example_{stem}.wasm")
    };
    let file = wasm_dir().join(file);
    std::fs::read(&file).unwrap_or_else(|e| panic!("{}: {e}. checks/modules.sh builds it", file.display()))
}

struct Import<F>(fn(&mut Setup, &str) -> F);
impl<F> Plugin for Import<F> {
    type Face = F;
    fn build(self, of: Key, s: &mut Setup) -> Result<F, SetupError> {
        Ok(self.0(s, &of.to_string()))
    }
}
