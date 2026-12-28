//! Native plugins and explicit runtime builder.
//!
//! A `NativePlugin` is a reusable setup unit (not UI-specific): `build(self, key, &mut NativeSetup) -> Face`
//! declares its slots, spawns its actors under an owned `ScopeId`, and returns a `Face` of handles
//! others may wire against explicitly. Dropping or removing the returned `NativePluginHandle`
//! stops every actor, nested plugin, and slot owned by that plugin instance.
use crate::kind::{EventKind, RequestKind, StateKind};
use crate::sched::{Policy, Sched, SchedCfg};
use crate::slot::{EventRef, ReqRef, ScopeId, StateRef, Visibility};
use crate::system::{StopReport, System};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct PluginRecord {
    pub name: String,
    pub key: String,
    pub scope: ScopeId,
    pub slots: Vec<String>,
    pub children: Vec<PluginRecord>,
}

pub struct NativeSetup {
    sys: System,
    scope: ScopeId,
    name: String,
    key: String,
    slots: Vec<String>,
    children: Vec<(NativePluginHandle, PluginRecord)>,
}

impl NativeSetup {
    pub fn new(sys: System, parent_scope: ScopeId, name: impl Into<String>, key: impl Into<String>) -> Self {
        let name = name.into();
        let key = key.into();
        let scope = sys.new_scope(parent_scope, &format!("plugin:{name}[{key}]"), None);
        Self {
            sys,
            scope,
            name,
            key,
            slots: Vec::new(),
            children: Vec::new(),
        }
    }

    pub fn sys(&self) -> &System {
        &self.sys
    }
    pub fn scope(&self) -> ScopeId {
        self.scope
    }

    pub fn state<T: StateKind>(&mut self, key: T::Key) -> StateRef<T> {
        let r = self.sys.state_in::<T>(self.scope, Visibility::Exported, key);
        self.slots.push(r.core.label());
        r
    }

    pub fn event<T: EventKind>(&mut self, key: T::Key) -> EventRef<T> {
        let r = self.sys.event_in::<T>(self.scope, Visibility::Exported, key);
        self.slots.push(r.core.label());
        r
    }

    pub fn request<T: RequestKind>(&mut self, key: T::Key) -> ReqRef<T> {
        let r = self.sys.request_in::<T>(
            self.scope,
            Visibility::Exported,
            key,
            crate::system::DEFAULT_MAILBOX,
            crate::Overload::TellSender,
        );
        self.slots.push(r.core.label());
        r
    }

    pub fn note_slot(&mut self, label: impl Into<String>) {
        self.slots.push(label.into());
    }

    /// Add a nested plugin owned by this plugin's scope. Returns its handle + `Face`.
    pub fn add<P: NativePlugin>(&mut self, plugin: P, key: P::Key) -> Result<(NativePluginHandle, P::Face), String>
    where
        P::Key: std::fmt::Display,
    {
        let key_str = key.to_string();
        let mut child_setup = NativeSetup::new(self.sys.clone(), self.scope, P::NAME, key_str);
        match plugin.build(key, &mut child_setup) {
            Ok(face) => {
                let (handle, rec) = child_setup.finish();
                self.children.push((handle.clone(), rec));
                Ok((handle, face))
            }
            Err(e) => {
                let scope = child_setup.scope;
                let sys = self.sys.clone();
                let _ = crate::seam::block_on(sys.stop_scope(scope, true, "plugin build failed"));
                sys.remove_scope(scope);
                Err(e)
            }
        }
    }

    pub fn finish(self) -> (NativePluginHandle, PluginRecord) {
        let rec = PluginRecord {
            name: self.name.clone(),
            key: self.key.clone(),
            scope: self.scope,
            slots: self.slots,
            children: self.children.iter().map(|(_, r)| r.clone()).collect(),
        };
        let handle = NativePluginHandle {
            sys: self.sys,
            scope: self.scope,
            name: self.name,
            key: self.key,
        };
        (handle, rec)
    }
}

/// Owned handle to a mounted native plugin instance. Removing it stops all actors,
/// nested plugins, and slots owned by this plugin.
#[derive(Clone)]
pub struct NativePluginHandle {
    sys: System,
    scope: ScopeId,
    pub name: String,
    pub key: String,
}

impl NativePluginHandle {
    pub fn scope(&self) -> ScopeId {
        self.scope
    }

    pub async fn remove(self) -> StopReport {
        let rep = self.sys.stop_scope(self.scope, true, "plugin removed").await;
        self.sys.remove_scope(self.scope);
        rep
    }

    pub fn remove_blocking(self) -> StopReport {
        crate::seam::block_on(self.remove())
    }
}

/// General native plugin trait: declares slots, spawns actors into `setup`, returns a `Face`.
pub trait NativePlugin: Sized {
    const NAME: &'static str;
    type Key;
    type Face;
    fn build(self, key: Self::Key, setup: &mut NativeSetup) -> Result<Self::Face, String>;
}

/// Explicit runtime configuration builder (no global runtime instance).
#[derive(Debug, Clone)]
pub struct RuntimeBuilder {
    pub sched_cfg: SchedCfg,
}

impl Default for RuntimeBuilder {
    fn default() -> Self {
        Self {
            sched_cfg: SchedCfg {
                native: 2,
                module: 4,
                main: true,
                main_external: true,
                policy: Policy::Vrt,
                granularity_ns: 200_000,
                wake_credit_ns: 1_000_000,
                slice_ns: 2_000_000,
                affinity: true,
                spin_ns: 0,
                wake_preempt: true,
                native_cfg: crate::sched::NativeCfg::default(),
            },
        }
    }
}

impl RuntimeBuilder {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn native_workers(mut self, n: usize) -> Self {
        self.sched_cfg.native = n;
        self
    }
    pub fn module_workers(mut self, n: usize) -> Self {
        self.sched_cfg.module = n;
        self
    }
    pub fn main_external(mut self, ext: bool) -> Self {
        self.sched_cfg.main = true;
        self.sched_cfg.main_external = ext;
        self
    }
    pub fn policy(mut self, p: Policy) -> Self {
        self.sched_cfg.policy = p;
        self
    }
    pub fn wake_preempt(mut self, on: bool) -> Self {
        self.sched_cfg.wake_preempt = on;
        self
    }
    pub fn granularity(mut self, d: Duration) -> Self {
        self.sched_cfg.granularity_ns = d.as_nanos() as u64;
        self
    }
    pub fn spin(mut self, d: Duration) -> Self {
        self.sched_cfg.spin_ns = d.as_nanos() as u64;
        self
    }

    pub fn build(self) -> RuntimeApp {
        let sched = Sched::new(self.sched_cfg);
        let sys = System::new(sched.rt());
        RuntimeApp {
            sched,
            sys,
            plugins: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

/// Explicitly constructed runtime instance hosting native plugins.
#[derive(Clone)]
pub struct RuntimeApp {
    pub sched: Sched,
    pub sys: System,
    plugins: Arc<Mutex<Vec<(NativePluginHandle, PluginRecord)>>>,
}

impl RuntimeApp {
    /// Construct a `RuntimeApp` wrapper sharing an existing scheduler and `System`.
    pub fn from_parts(sched: Sched, sys: System) -> Self {
        Self {
            sched,
            sys,
            plugins: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn add_plugin<P: NativePlugin>(&self, plugin: P, key: P::Key) -> Result<(NativePluginHandle, P::Face), String>
    where
        P::Key: std::fmt::Display,
    {
        let key_str = key.to_string();
        let mut setup = NativeSetup::new(self.sys.clone(), self.sys.root, P::NAME, key_str);
        match plugin.build(key, &mut setup) {
            Ok(face) => {
                let (handle, rec) = setup.finish();
                self.plugins.lock().push((handle.clone(), rec));
                Ok((handle, face))
            }
            Err(e) => {
                let scope = setup.scope;
                let _ = crate::seam::block_on(self.sys.stop_scope(scope, true, "plugin build failed"));
                self.sys.remove_scope(scope);
                Err(e)
            }
        }
    }

    pub fn plugin_records(&self) -> Vec<PluginRecord> {
        self.plugins.lock().iter().map(|(_, r)| r.clone()).collect()
    }

    pub fn remove_plugin_blocking(&self, handle: NativePluginHandle) -> StopReport {
        let scope = handle.scope();
        self.plugins.lock().retain(|(h, _)| h.scope() != scope);
        handle.remove_blocking()
    }

    pub fn shutdown(&self) {
        self.sched.shutdown();
    }
}
