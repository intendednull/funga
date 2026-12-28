//! Loading WebAssembly modules into a [`Runtime`], in a few lines and with strict defaults.
//!
//! ```ignore
//! let host = Host::attach(&rt)?;
//! host.grants().allow_state::<Bonus>("counter", "host")?;
//! let counter = host.load_file("example_counter.wasm").name("counter").start(Duration::from_secs(10))?;
//! let total = rt.block_on(counter.ask(Step(5)))??;
//! ```
//!
//! The defaults are the strictest there are: [`WtConfig::untrusted_plugin`],
//! [`LoadOpts::untrusted`], and [`UserOnlyPolicy`] with `honour_open = false` (nothing granted).
//! Lower-level controls stay reachable via [`Host::builder`], [`ModuleLoad::opts`],
//! [`Grants::raw`], [`Host::raw_host`], and [`Loaded::mod_shared`]. Load only modules you trust all the same,
//! as long as the first page of the crate says so.

use crate::core_plugins::CorePlugins;
use crate::decl::{self, INTERFACE_V2_FORMAT, ModuleBinaryError};
use crate::manager::{Arrangement, LoadErr, StagedModule};
use crate::module::{LoadOpts, LogBudget, ModHandle, ModShared, ModStatus, SwapReport, UnloadReport};
use crate::perm::{Dir, GrantError, MissingGrant, Policy, RateLimit, UserOnlyPolicy};
use crate::wt::{WtConfig, WtEngine, engine as build_wt_engine};
use funga_stroma::{CallError, Codec, RequestKind, Runtime, SetupError, StateKind};
use funga_stroma_core::Key as _;
use funga_stroma_core::System;
use funga_stroma_core::erased::{Erased, ErasedReq, Want};
use funga_stroma_core::slot::SlotCore;
use std::any::TypeId;
use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

const CLEANUP_TIMEOUT: Duration = Duration::from_secs(2);
type ResolvedReq = (System, Arc<SlotCore>, Arc<dyn ErasedReq>);

/// Errors returned by [`Host`], [`HostBuilder`], [`Grants`], [`Grant`], [`ModuleLoad`], and [`Loaded`].
#[derive(Debug)]
pub enum HostError {
    Setup(SetupError),
    Engine(String),
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    NotAModule {
        target: String,
        detail: String,
    },
    WrongVersion {
        target: String,
        found: u32,
        detail: String,
    },
    Grant(GrantError),
    MissingGrants {
        module: String,
        missing: Vec<MissingGrant>,
    },
    StartFailed {
        module: String,
        reason: String,
    },
    StartTimeout {
        module: String,
        timeout: Duration,
        status: ModStatus,
    },
    SwapFailed {
        module: String,
        reason: String,
    },
    UnloadFailed {
        module: String,
        reason: String,
    },
}

impl fmt::Display for HostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Setup(e) => write!(
                f,
                "could not attach module host: {e}; if `CorePlugins` was already added, clone the existing `Host`"
            ),
            Self::Engine(m) => write!(f, "could not create Wasmtime engine: {m}"),
            Self::Io { path, source } => write!(
                f,
                "could not read module file `{}`: {source}; check that the file exists and is readable",
                path.display()
            ),
            Self::NotAModule { target, detail } => write!(
                f,
                "`{target}` is not a valid Stroma WebAssembly module ({detail}); build it for `wasm32-unknown-unknown` with `#[funga_stroma::module(...)]`"
            ),
            Self::WrongVersion { target, found, detail } => write!(
                f,
                "module `{target}` uses interface version {found}, but this host supports interface {INTERFACE_V2_FORMAT} only ({detail}); rebuild against a matching `funga-stroma` version"
            ),
            Self::Grant(GrantError::NeedsExporter { kind }) => write!(
                f,
                "kind `{kind}` is module-scoped and needs an exporter; call `host.grants().to(module).from_module(exporter).state::<S>()` (or `.call::<M>()`)"
            ),
            Self::Grant(GrantError::AlreadyQualified { kind, exporter }) => write!(
                f,
                "kind `{kind}` is already qualified and cannot be scoped under `{exporter}`; omit `.from_module(...)`"
            ),
            Self::Grant(e) => fmt::Display::fmt(e, f),
            Self::MissingGrants { module, missing } => {
                let list: Vec<String> = missing.iter().map(ToString::to_string).collect();
                write!(
                    f,
                    "module `{module}` did not start because required grant(s) are missing: {}; {}",
                    list.join(", "),
                    missing_hint(module, missing)
                )
            }
            Self::StartFailed { module, reason } => write!(f, "module `{module}` failed to start: {reason}"),
            Self::StartTimeout {
                module,
                timeout,
                status,
            } => write!(
                f,
                "module `{module}` did not reach `Running` within {timeout:?} (status `{status:?}`); increase the timeout or call `.spawn()` to inspect status"
            ),
            Self::SwapFailed { module, reason } => write!(f, "could not swap module `{module}`: {reason}"),
            Self::UnloadFailed { module, reason } => write!(f, "could not unload module `{module}`: {reason}"),
        }
    }
}

impl std::error::Error for HostError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Setup(e) => Some(e),
            Self::Io { source, .. } => Some(source),
            Self::Grant(e) => Some(e),
            _ => None,
        }
    }
}

fn missing_hint(module: &str, missing: &[MissingGrant]) -> String {
    let mut actions = Vec::new();
    let has_whole_state = missing
        .iter()
        .any(|g| matches!(g.dir, Dir::Read | Dir::Subscribe) && g.key.is_none());
    let has_keyed_state = missing
        .iter()
        .any(|g| matches!(g.dir, Dir::Read | Dir::Subscribe) && g.key.is_some());
    if has_whole_state {
        actions.push(format!("call `host.grants().allow_state::<S>(\"{module}\", \"host\")` (or `.to(\"{module}\").from_module(exporter).state::<S>()`)"));
    }
    if has_keyed_state {
        actions.push(format!("call `host.grants().to(\"{module}\").key(&k).state::<S>()` (add `.from_module(exporter)` for a module kind)"));
    }
    let has_whole_call = missing.iter().any(|g| g.dir == Dir::Call && g.key.is_none());
    let has_keyed_call = missing.iter().any(|g| g.dir == Dir::Call && g.key.is_some());
    if has_whole_call {
        actions.push(format!("call `host.grants().allow_call::<M>(\"{module}\", \"host\")` (or `.to(\"{module}\").from_module(exporter).call::<M>()`)"));
    }
    if has_keyed_call {
        actions.push(format!(
            "call `host.grants().to(\"{module}\").key(&k).call::<M>()` (add `.from_module(exporter)` for a module kind)"
        ));
    }
    if missing.iter().any(|g| g.dir == Dir::Service && g.kind == "core/Now@1") {
        actions.push(format!("call `host.grants().to(\"{module}\").clock()`"));
    }
    if missing
        .iter()
        .any(|g| g.dir == Dir::Service && g.kind == "core/RandomBytes@1")
    {
        actions.push(format!("call `host.grants().to(\"{module}\").random()`"));
    }
    if actions.is_empty() {
        "grant them on `host.grants()` before `.start(...)`, or call `.spawn()` to grant after loading".into()
    } else {
        format!(
            "{} before `.start(...)`, or call `.spawn()` to grant after loading",
            actions.join("; ")
        )
    }
}

fn map_load_err(target: &str, err: LoadErr, is_swap: bool) -> HostError {
    match err {
        LoadErr::Binary(ModuleBinaryError::NotAModule(detail)) => HostError::NotAModule {
            target: target.into(),
            detail,
        },
        LoadErr::Binary(ModuleBinaryError::WrongVersion { found, detail, .. }) => HostError::WrongVersion {
            target: target.into(),
            found,
            detail,
        },
        LoadErr::MissingGrants(missing) => HostError::MissingGrants {
            module: target.into(),
            missing,
        },
        LoadErr::Compile(reason) | LoadErr::Prepare(reason) | LoadErr::SwapRefused(reason) if is_swap => {
            HostError::SwapFailed {
                module: target.into(),
                reason,
            }
        }
        LoadErr::Compile(reason) | LoadErr::Prepare(reason) | LoadErr::SwapRefused(reason) => HostError::StartFailed {
            module: target.into(),
            reason,
        },
    }
}

fn default_wt_config(rt: &Runtime) -> WtConfig {
    let mut cfg = WtConfig::untrusted_plugin();
    if rt.is_stepped() {
        (cfg.ticks_per_check, cfg.epoch_tick, cfg.max_wall_ms_per_turn) = (0, None, None);
    }
    cfg
}

/// Anything that can be loaded or swapped into a [`Host`]: a `.wasm` path, bytes, or [`StagedModule`].
pub enum ModuleSource {
    File(PathBuf),
    Bytes(Vec<u8>),
    Staged(Box<StagedModule>),
}

macro_rules! impl_source {
    ($($ty:ty => $v:expr),* $(,)?) => {
        $(impl From<$ty> for ModuleSource { fn from(x: $ty) -> Self { $v(x) } })*
    };
}
impl_source!(
    &Path => |p: &Path| Self::File(p.to_path_buf()),
    PathBuf => Self::File,
    &PathBuf => |p: &PathBuf| Self::File(p.clone()),
    &str => |p: &str| Self::File(PathBuf::from(p)),
    Vec<u8> => Self::Bytes,
    &[u8] => |b: &[u8]| Self::Bytes(b.to_vec()),
    StagedModule => |s: StagedModule| Self::Staged(Box::new(s)),
);

/// Builder for attaching a [`Host`] with custom engine, arrangement, policy, or default [`LoadOpts`].
#[must_use = "it does nothing until its last method is called"]
pub struct HostBuilder<'a> {
    rt: &'a Runtime,
    engine: Option<Arc<WtEngine>>,
    arrangement: Option<Arrangement>,
    policy: Option<Arc<dyn Policy>>,
    default_opts: LoadOpts,
}

impl<'a> HostBuilder<'a> {
    /// Use a custom [`WtEngine`] instead of the untrusted default.
    pub fn engine(mut self, engine: Arc<WtEngine>) -> Self {
        self.engine = Some(engine);
        self
    }
    /// Override the execution [`Arrangement`] (defaults to [`Arrangement::for_runtime`]).
    pub fn arrangement(mut self, arrangement: Arrangement) -> Self {
        self.arrangement = Some(arrangement);
        self
    }
    /// Override the permission [`Policy`] (defaults to [`UserOnlyPolicy`], nothing auto-granted).
    pub fn policy(mut self, policy: Arc<dyn Policy>) -> Self {
        self.policy = Some(policy);
        self
    }
    /// Override default [`LoadOpts`]. Begin with [`LoadOpts::untrusted`] so untrusted limits stay active.
    pub fn opts(mut self, opts: LoadOpts) -> Self {
        self.default_opts = opts;
        self
    }

    /// Attach the module host to the runtime.
    pub fn attach(self) -> Result<Host, HostError> {
        let mut plugins = CorePlugins::default().with_log_budget(LogBudget::default());
        if self.rt.is_stepped() {
            plugins = plugins.with_seeded_random(1);
        }
        let (_handle, face) = self.rt.add(plugins, ()).map_err(HostError::Setup)?;
        let raw = face
            .loader
            .ok_or_else(|| HostError::Engine("CorePlugins mounted without loader".into()))?
            .host;
        raw.grants()
            .set_policy(self.policy.unwrap_or_else(|| Arc::new(UserOnlyPolicy)));
        raw.grants().set_honour_open(false);
        let engine = match self.engine {
            Some(eng) => eng,
            None => build_wt_engine(default_wt_config(self.rt)).map_err(HostError::Engine)?,
        };
        Ok(Host {
            rt: self.rt.for_inside(),
            raw,
            engine,
            arrangement: self.arrangement.unwrap_or_else(|| Arrangement::for_runtime(self.rt)),
            default_opts: self.default_opts,
        })
    }
}

/// High-level module host attached to a [`Runtime`]. Does **not** keep the runtime open.
#[derive(Clone)]
pub struct Host {
    rt: Runtime,
    raw: crate::module::Host,
    engine: Arc<WtEngine>,
    arrangement: Arrangement,
    default_opts: LoadOpts,
}

impl Host {
    /// Attach a module host to `rt` with strict defaults and nothing granted.
    pub fn attach(rt: &Runtime) -> Result<Self, HostError> {
        Self::builder(rt).attach()
    }

    /// Customize engine, arrangement, policy, or default [`LoadOpts`] before attaching.
    pub fn builder(rt: &Runtime) -> HostBuilder<'_> {
        let mut default_opts = LoadOpts::untrusted("");
        default_opts.name = None;
        HostBuilder {
            rt,
            engine: None,
            arrangement: None,
            policy: None,
            default_opts,
        }
    }

    /// Manage permission grants for modules on this host.
    pub fn grants(&self) -> Grants<'_> {
        Grants {
            inner: self.raw.grants(),
        }
    }
    /// Prepare to load a WebAssembly module from a `.wasm` file on disk.
    pub fn load_file(&self, path: impl AsRef<Path>) -> ModuleLoad<'_> {
        self.load(path.as_ref())
    }
    /// Prepare to load a WebAssembly module from a file, bytes, or [`StagedModule`].
    pub fn load(&self, source: impl Into<ModuleSource>) -> ModuleLoad<'_> {
        ModuleLoad {
            host: self,
            source: source.into(),
            opts: self.default_opts.clone(),
            engine: None,
            wait_for_grants: false,
        }
    }
    /// Escape hatch to the underlying [`crate::module::Host`].
    pub fn raw_host(&self) -> &crate::module::Host {
        &self.raw
    }
    /// Escape hatch to the host's default [`WtEngine`].
    pub fn engine(&self) -> &Arc<WtEngine> {
        &self.engine
    }
}

/// Permission grants on a [`Host`].
pub struct Grants<'a> {
    inner: &'a crate::perm::Grants,
}

impl<'a> Grants<'a> {
    /// Grant `module` read + subscribe access to a fixed-prefix host state `S`.
    pub fn allow_state<S: StateKind>(&self, module: &str, by: &str) -> Result<(), HostError>
    where
        S::Key: 'static,
    {
        self.to(module).by(by).state::<S>()
    }
    /// Grant `module` call access to a fixed-prefix host request `M`.
    pub fn allow_call<M: RequestKind>(&self, module: &str, by: &str) -> Result<(), HostError>
    where
        M::Key: 'static,
    {
        self.to(module).by(by).call::<M>()
    }
    /// Begin granting access to `module` (defaults to `by("host")`).
    pub fn to(&self, module: &'a str) -> Grant<'a> {
        Grant::new(self.inner, module, false)
    }
    /// Begin revoking access from `module`.
    pub fn revoke_from(&self, module: &'a str) -> Grant<'a> {
        Grant::new(self.inner, module, true)
    }
    /// Escape hatch to the underlying [`crate::perm::Grants`].
    pub fn raw(&self) -> &'a crate::perm::Grants {
        self.inner
    }
}

/// Builder for granting or revoking one need (`host.grants().to(m)` / `.revoke_from(m)`).
#[must_use = "it does nothing until its last method is called"]
pub struct Grant<'a> {
    inner: &'a crate::perm::Grants,
    module: &'a str,
    by: &'a str,
    exporter: Option<&'a str>,
    key: Option<(TypeId, Vec<u8>)>,
    rate: Option<RateLimit>,
    revoke: bool,
}

impl<'a> Grant<'a> {
    fn new(inner: &'a crate::perm::Grants, module: &'a str, revoke: bool) -> Self {
        Self {
            inner,
            module,
            by: "host",
            exporter: None,
            key: None,
            rate: None,
            revoke,
        }
    }
    /// Record who granted the permission (default `"host"`).
    pub fn by(mut self, by: &'a str) -> Self {
        self.by = by;
        self
    }
    /// Qualify a module-scoped (`$module/` or relative) kind under `exporter`.
    pub fn from_module(mut self, exporter: &'a str) -> Self {
        self.exporter = Some(exporter);
        self
    }
    /// Narrow this grant or revocation to one key.
    pub fn key<K: funga_stroma_core::Key + 'static>(mut self, key: &K) -> Self {
        self.key = Some((TypeId::of::<K>(), key.encode_key()));
        self
    }
    /// Cap how often the granted need may be used.
    pub fn rate(mut self, rate: RateLimit) -> Self {
        self.rate = Some(rate);
        self
    }

    fn resolve_kind<K: funga_stroma::Kind>(&self) -> Result<String, HostError> {
        match self.exporter {
            Some(exp) => crate::perm::Grants::qualify_module_kind_err::<K>(exp),
            None => crate::perm::Grants::require_qualified_kind_err::<K>().map(str::to_string),
        }
        .map_err(HostError::Grant)
    }

    fn key_bytes<K: 'static>(&self) -> Result<Option<&[u8]>, HostError> {
        match &self.key {
            None => Ok(None),
            Some((tid, bytes)) if *tid == TypeId::of::<K>() => Ok(Some(bytes.as_slice())),
            Some(_) => Err(HostError::Grant(GrantError::InvalidTarget(format!(
                "key type passed to `.key(...)` does not match `{}`",
                std::any::type_name::<K>()
            )))),
        }
    }

    fn revoke_dir(&self, kind: &str, kb: Option<&[u8]>, dir: Dir) {
        match kb {
            Some(b) => {
                self.inner.revoke_key(self.module, kind, b, dir);
            }
            None => {
                self.inner.revoke(self.module, kind, dir);
            }
        }
    }

    fn apply(&self, kind: &str, kb: Option<&[u8]>, dir: Dir) -> Result<(), HostError> {
        if self.revoke {
            self.revoke_dir(kind, kb, dir);
            return Ok(());
        }
        match kb {
            Some(b) => self
                .inner
                .try_grant_key_err(self.module, kind, b, dir, self.rate, self.by),
            None => self.inner.try_grant_err(self.module, kind, dir, self.rate, self.by),
        }
        .map_err(HostError::Grant)
    }

    /// Grant or revoke read + subscribe access to state `S`.
    pub fn state<S: StateKind>(self) -> Result<(), HostError>
    where
        S::Key: 'static,
    {
        let (kind, kb) = (self.resolve_kind::<S>()?, self.key_bytes::<S::Key>()?);
        self.apply(&kind, kb, Dir::Read)?;
        if let Err(e) = self.apply(&kind, kb, Dir::Subscribe) {
            if !self.revoke {
                self.revoke_dir(&kind, kb, Dir::Read);
            }
            return Err(e);
        }
        Ok(())
    }
    /// Grant or revoke call access to request `M`.
    pub fn call<M: RequestKind>(self) -> Result<(), HostError>
    where
        M::Key: 'static,
    {
        let (kind, kb) = (self.resolve_kind::<M>()?, self.key_bytes::<M::Key>()?);
        self.apply(&kind, kb, Dir::Call)
    }
    /// Grant or revoke the clock service (`core/Now@1`).
    pub fn clock(self) -> Result<(), HostError> {
        self.apply("core/Now@1", None, Dir::Service)
    }
    /// Grant or revoke the random-bytes service (`core/RandomBytes@1`).
    pub fn random(self) -> Result<(), HostError> {
        self.apply("core/RandomBytes@1", None, Dir::Service)
    }
}

/// Builder for loading and starting one WebAssembly module on a [`Host`].
#[must_use = "it does nothing until its last method is called"]
pub struct ModuleLoad<'a> {
    host: &'a Host,
    source: ModuleSource,
    opts: LoadOpts,
    engine: Option<Arc<WtEngine>>,
    wait_for_grants: bool,
}

impl<'a> ModuleLoad<'a> {
    /// Set the loaded module instance name (replaces `$module/` in declared kinds).
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.opts.name = Some(name.into());
        self
    }
    /// Use a specific [`WtEngine`] for this module instead of the host default.
    pub fn engine(mut self, engine: Arc<WtEngine>) -> Self {
        self.engine = Some(engine);
        self
    }
    /// Replace [`LoadOpts`]. Begin with [`LoadOpts::untrusted`] so untrusted limits stay active.
    pub fn opts(mut self, opts: LoadOpts) -> Self {
        self.opts = opts;
        self
    }
    /// Wait through [`ModStatus::WaitingForPermission`] up to `timeout` (default `false`: fail fast).
    pub fn wait_for_grants(mut self, wait: bool) -> Self {
        self.wait_for_grants = wait;
        self
    }

    fn spawn_owned(
        rt: Runtime,
        raw: crate::module::Host,
        engine: Arc<WtEngine>,
        arr: Arrangement,
        source: ModuleSource,
        opts: LoadOpts,
    ) -> Result<Loaded, HostError> {
        let target = match &source {
            ModuleSource::File(p) => p.display().to_string(),
            ModuleSource::Bytes(_) => opts.name.clone().unwrap_or_else(|| "<bytes>".into()),
            ModuleSource::Staged(s) => opts.name.clone().unwrap_or_else(|| s.decl().module().into()),
        };
        let loaded = match source {
            ModuleSource::File(path) => {
                let bytes = std::fs::read(&path).map_err(|source| HostError::Io { path, source })?;
                raw.load_typed(&bytes, &engine, &arr, opts)
            }
            ModuleSource::Bytes(bytes) => raw.load_typed(&bytes, &engine, &arr, opts),
            ModuleSource::Staged(staged) => raw.load_staged_typed(&staged, &arr, opts),
        }
        .map_err(|e| map_load_err(&target, e, false))?;
        Ok(Loaded {
            rt,
            host: raw,
            engine,
            m: loaded.m,
        })
    }

    /// Compile and launch the module without waiting for [`ModStatus::Running`].
    pub fn spawn(self) -> Result<Loaded, HostError> {
        let engine = self.engine.unwrap_or_else(|| self.host.engine.clone());
        Self::spawn_owned(
            self.host.rt.clone(),
            self.host.raw.clone(),
            engine,
            self.host.arrangement.clone(),
            self.source,
            self.opts,
        )
    }

    /// Compile, launch, and wait up to `timeout` for [`ModStatus::Running`] (real and stepped).
    /// Unloads the unstarted module on error so the name can be retried.
    pub fn start(self, timeout: Duration) -> Result<Loaded, HostError> {
        let wait = self.wait_for_grants;
        let loaded = self.spawn()?;
        match wait_running(&loaded.rt, &loaded.host, &loaded.m, None, timeout, wait) {
            Ok(()) => Ok(loaded),
            Err(err) => {
                let _ = loaded.unload(CLEANUP_TIMEOUT);
                Err(err)
            }
        }
    }

    /// Async counterpart to [`Self::start`], safe inside a runtime task or [`Runtime::block_on`].
    pub fn start_async(self, timeout: Duration) -> impl Future<Output = Result<Loaded, HostError>> + Send + 'static {
        let (rt, raw, arr) = (
            self.host.rt.clone(),
            self.host.raw.clone(),
            self.host.arrangement.clone(),
        );
        let engine = self.engine.unwrap_or_else(|| self.host.engine.clone());
        let (source, opts, wait) = (self.source, self.opts, self.wait_for_grants);
        async move {
            let loaded = Self::spawn_owned(rt, raw, engine, arr, source, opts)?;
            match wait_running_async(&loaded.host, &loaded.m, None, timeout, wait).await {
                Ok(()) => Ok(loaded),
                Err(err) => {
                    let _ = loaded.host.unload_graceful_async(&loaded.m, Duration::ZERO).await;
                    Err(err)
                }
            }
        }
    }
}

fn is_settled(status: &ModStatus, min_gen: Option<u64>, inst_gen: u64, wait: bool) -> bool {
    match status {
        ModStatus::Running => min_gen.is_none_or(|g| inst_gen > g),
        ModStatus::WaitingForPermission(_) => !wait,
        ModStatus::Failed(_) | ModStatus::Stopped | ModStatus::Unloaded => true,
        _ => false,
    }
}

fn status_result(
    m: &ModShared,
    status: ModStatus,
    min_gen: Option<u64>,
    inst_gen: u64,
    timeout: Duration,
) -> Result<(), HostError> {
    match status {
        ModStatus::Running if min_gen.is_none_or(|g| inst_gen > g) => Ok(()),
        ModStatus::WaitingForPermission(_) => Err(HostError::MissingGrants {
            module: m.name().into(),
            missing: m.missing_grants(),
        }),
        ModStatus::Failed(reason) => Err(HostError::StartFailed {
            module: m.name().into(),
            reason,
        }),
        ModStatus::Stopped => Err(HostError::StartFailed {
            module: m.name().into(),
            reason: "module stopped before becoming ready".into(),
        }),
        ModStatus::Unloaded => Err(HostError::StartFailed {
            module: m.name().into(),
            reason: "module was unloaded before becoming ready".into(),
        }),
        other => Err(HostError::StartTimeout {
            module: m.name().into(),
            timeout,
            status: other,
        }),
    }
}

async fn wait_running_async(
    host: &crate::module::Host,
    m: &Arc<ModShared>,
    min_gen: Option<u64>,
    timeout: Duration,
    wait: bool,
) -> Result<(), HostError> {
    let mc = m.clone();
    let status = match host
        .wait_status_async(m, move |s| is_settled(s, min_gen, mc.instance_gen(), wait), timeout)
        .await
    {
        Ok(s) | Err(s) => s,
    };
    status_result(m, status, min_gen, m.instance_gen(), timeout)
}

fn wait_running(
    rt: &Runtime,
    host: &crate::module::Host,
    m: &Arc<ModShared>,
    min_gen: Option<u64>,
    timeout: Duration,
    wait: bool,
) -> Result<(), HostError> {
    let (h, mc) = (host.clone(), m.clone());
    match rt.block_on(async move { wait_running_async(&h, &mc, min_gen, timeout, wait).await }) {
        Ok(res) => res,
        Err(_) => status_result(m, m.status(), min_gen, m.instance_gen(), timeout),
    }
}

/// Handle to a loaded WebAssembly module. Does **not** keep the [`Runtime`] open.
#[derive(Clone)]
pub struct Loaded {
    rt: Runtime,
    host: crate::module::Host,
    engine: Arc<WtEngine>,
    m: Arc<ModShared>,
}

impl crate::module::sealed::Sealed for Loaded {
    fn mod_shared(&self) -> &ModShared {
        &self.m
    }
}
impl ModHandle for Loaded {}

/// Keyed view on a [`Loaded`] module, returned by [`Loaded::at`].
pub struct LoadedAt<'a, K> {
    loaded: &'a Loaded,
    key: &'a K,
}

impl<'a, K: funga_stroma_core::Key> LoadedAt<'a, K> {
    /// Send a request to a keyed message exported by this module and await its reply.
    pub fn ask<M: RequestKind<Key = K> + Codec>(
        &self,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send + 'static
    where
        M::Reply: Codec,
    {
        self.loaded.ask_at(self.key, msg)
    }
    /// Non-blocking one-way send to a keyed message exported by this module.
    pub fn try_send<M: RequestKind<Key = K> + Codec>(&self, msg: M) -> Result<(), CallError> {
        self.loaded.try_send_at(self.key, msg)
    }
    /// Read the latest value of a keyed state exported by this module.
    pub fn read<S: StateKind<Key = K> + Codec>(&self) -> Result<Option<S>, CallError> {
        self.loaded.read_at(self.key)
    }
}

impl Loaded {
    /// Loaded instance name.
    pub fn name(&self) -> &str {
        self.m.name()
    }
    /// Current lifecycle status.
    pub fn status(&self) -> ModStatus {
        self.m.status()
    }
    /// Escape hatch to the underlying [`ModShared`].
    pub fn mod_shared(&self) -> &Arc<ModShared> {
        &self.m
    }
    /// Wait up to `timeout` for [`ModStatus::Running`] (useful after [`ModuleLoad::spawn`]).
    pub fn wait_running(&self, timeout: Duration) -> Result<(), HostError> {
        wait_running(&self.rt, &self.host, &self.m, None, timeout, true)
    }
    /// Address a keyed message or state exported by this module.
    pub fn at<'a, K: funga_stroma_core::Key>(&'a self, key: &'a K) -> LoadedAt<'a, K> {
        LoadedAt { loaded: self, key }
    }
    /// Send a request to a unit-keyed message exported by this module and await its reply.
    pub fn ask<M: RequestKind<Key = ()> + Codec>(
        &self,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send + 'static
    where
        M::Reply: Codec,
    {
        self.ask_at(&(), msg)
    }
    /// Non-blocking one-way send to a unit-keyed message exported by this module.
    pub fn try_send<M: RequestKind<Key = ()> + Codec>(&self, msg: M) -> Result<(), CallError> {
        self.try_send_at(&(), msg)
    }
    /// Read the latest value of a unit-keyed state exported by this module.
    pub fn read<S: StateKind<Key = ()> + Codec>(&self) -> Result<Option<S>, CallError> {
        self.read_at(&())
    }

    fn resolve_slot<K: funga_stroma::Kind>(
        &self,
        shape: &str,
        key: &K::Key,
    ) -> Result<(System, Arc<SlotCore>), CallError> {
        if self.m.is_unloaded() {
            return Err(CallError::Gone(format!("module `{}` has been unloaded", self.m.name())));
        }
        let kind = decl::resolve_kind_for_module(K::NAME, self.m.name());
        let kb = key.encode_key();
        let sys = self.host.sys.clone();
        let core = sys.lookup_ns(&kind, &[], &kb).or_else(|| {
            let fam_ns = funga_stroma_core::system::managed_family_ns(&funga_stroma::Key::unit().to_wire_bytes());
            sys.lookup_ns(&kind, &fam_ns, &kb)
        });
        let Some(core) = core else {
            return Err(CallError::Gone(format!(
                "module `{}` does not export `{kind}` (status: {:?})",
                self.m.name(),
                self.m.status()
            )));
        };
        if core.module() != Some(self.m.id()) {
            return Err(CallError::Gone(format!(
                "slot `{kind}` is not owned by module `{}`",
                self.m.name()
            )));
        }
        if core.shape != shape {
            return Err(CallError::Decode(format!(
                "slot `{kind}` is a {} slot, not {shape}",
                core.shape
            )));
        }
        if let Err((existing, incoming)) = core.check_or_set_shape_fp(K::KIND_FP) {
            return Err(CallError::Decode(format!(
                "type mismatch on `{kind}`: slot {existing:#018x}, caller {incoming:#018x}"
            )));
        }
        Ok((sys, core))
    }

    fn resolve_req<M: RequestKind>(&self, key: &M::Key) -> Result<ResolvedReq, CallError> {
        let (sys, core) = self.resolve_slot::<M>("request", key)?;
        sys.check_current_perm_slot(&core, "call")?;
        if let Some(e) = sys.call_target_error(&core, funga_stroma_core::seam::current_actor()) {
            return Err(e);
        }
        let Some(Erased::Req(er)) = sys.erased(&core) else {
            return Err(CallError::InvalidHandle);
        };
        Ok((sys, core, er))
    }

    fn ask_at<M: RequestKind + Codec>(
        &self,
        key: &M::Key,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send + 'static
    where
        M::Reply: Codec,
    {
        let sent = self.resolve_req::<M>(key).and_then(|(sys, core, er)| {
            match er.send_for(
                &msg.to_bytes(),
                0,
                Want::Answer,
                None,
                None,
                sys.rt.now(),
                funga_stroma_core::account::cost::ENVELOPE,
            ) {
                Ok(Some(rx)) => Ok((core, rx)),
                Ok(None) => Err(CallError::NoReply),
                Err(e) => Err(e),
            }
        });
        async move {
            let (core, rx) = sent?;
            let bytes = rx.await?;
            M::Reply::from_bytes(&bytes).map_err(|e| {
                core.record_decode_failure(&e.0);
                CallError::Decode(e.0)
            })
        }
    }

    fn try_send_at<M: RequestKind + Codec>(&self, key: &M::Key, msg: M) -> Result<(), CallError> {
        let (sys, _core, er) = self.resolve_req::<M>(key)?;
        let _ = er.send(
            &msg.to_bytes(),
            0,
            false,
            None,
            None,
            sys.rt.now(),
            funga_stroma_core::account::cost::ENVELOPE,
        )?;
        Ok(())
    }

    fn read_at<S: StateKind + Codec>(&self, key: &S::Key) -> Result<Option<S>, CallError> {
        let (sys, core) = self.resolve_slot::<S>("state", key)?;
        sys.check_current_perm_slot(&core, "read")?;
        let Some(Erased::State(st)) = sys.erased(&core) else {
            return Err(CallError::InvalidHandle);
        };
        if let Some(reason) = core.gone_reason() {
            return Err(CallError::Gone(reason));
        }
        match st.latest() {
            None => Ok(None),
            Some((_, bytes)) => S::from_bytes(&bytes).map(Some).map_err(|e| {
                core.record_decode_failure(&e.0);
                CallError::Decode(e.0)
            }),
        }
    }

    /// Restart in place (preserving host-owned state and grants) and wait for [`ModStatus::Running`].
    pub fn restart(&self, why: &str, timeout: Duration) -> Result<(), HostError> {
        let prev_gen = self.m.instance_gen.load(Ordering::SeqCst);
        self.host.restart(&self.m, why);
        wait_running(&self.rt, &self.host, &self.m, Some(prev_gen), timeout, false)
    }

    /// Hot-swap this module to a `.wasm` file, bytes, or [`StagedModule`], keeping state and grants.
    pub fn swap(&self, source: impl Into<ModuleSource>) -> Result<SwapReport, HostError> {
        self.rt
            .block_on(self.swap_async(source))
            .map_err(|e| HostError::SwapFailed {
                module: self.name().into(),
                reason: e.to_string(),
            })?
    }

    /// Async counterpart to [`Self::swap`], safe inside a runtime task or [`Runtime::block_on`].
    pub fn swap_async(
        &self,
        source: impl Into<ModuleSource>,
    ) -> impl Future<Output = Result<SwapReport, HostError>> + Send + 'static {
        let (source, host, engine, m) = (source.into(), self.host.clone(), self.engine.clone(), self.m.clone());
        async move {
            let staged = match source {
                ModuleSource::File(path) => {
                    let bytes = std::fs::read(&path).map_err(|source| HostError::Io {
                        path: path.clone(),
                        source,
                    })?;
                    host.stage_typed(&bytes, &engine)
                        .map_err(|e| map_load_err(&path.display().to_string(), e, true))?
                }
                ModuleSource::Bytes(bytes) => host
                    .stage_typed(&bytes, &engine)
                    .map_err(|e| map_load_err(m.name(), e, true))?,
                ModuleSource::Staged(staged) => *staged,
            };
            host.swap_staged_async_typed(&m, staged)
                .await
                .map_err(|e| map_load_err(m.name(), e, true))
        }
    }

    /// Unload this module, ending its grants and removing its slots.
    pub fn unload(&self, timeout: Duration) -> Result<UnloadReport, HostError> {
        if self.rt.is_stepped() {
            let (host, m) = (self.host.clone(), self.m.clone());
            return self
                .rt
                .block_on(async move { host.unload_graceful_async(&m, timeout).await })
                .map_err(|e| HostError::UnloadFailed {
                    module: self.name().into(),
                    reason: e.to_string(),
                })?
                .map_err(|reason| HostError::UnloadFailed {
                    module: self.name().into(),
                    reason,
                });
        }
        self.host
            .unload(&self.m, timeout)
            .map_err(|reason| HostError::UnloadFailed {
                module: self.name().into(),
                reason,
            })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn default_wt_config_is_untrusted_on_real_and_stepped() {
        let stepped = Runtime::stepped(7);
        let scfg = default_wt_config(&stepped);
        assert!(scfg.untrusted_profile && scfg.max_fuel_per_turn.is_some() && scfg.epoch_tick.is_none());

        let real = Runtime::builder().native_workers(1).module_workers(1).build();
        let rcfg = default_wt_config(&real);
        assert!(rcfg.untrusted_profile && rcfg.max_wall_ms_per_turn == Some(5_000) && rcfg.epoch_tick.is_some());
        let end = real.end_watch();
        drop(real);
        assert!(end.wait(Duration::from_secs(5)));
    }

    #[test]
    fn wrong_interface_version_is_typed() {
        let rt = Runtime::stepped(9);
        let host = Host::attach(&rt).unwrap();
        let wasm = wat::parse_str(
            r#"(module (memory (export "memory") 1 2)
                (func (export "stroma2_alloc") (param i32) (result i32) i32.const 0)
                (func (export "stroma2_in_ptr") (result i32) i32.const 0)
                (func (export "stroma2_enter") (param i32 i32) (result i32) i32.const 0)
                (func (export "stroma2_out_ptr") (result i32) i32.const 0)
                (func (export "stroma2_panic_ptr") (result i32) i32.const 0)
                (func (export "stroma2_panic_len") (result i32) i32.const 0))"#,
        )
        .unwrap();
        let with_decl = decl::append_custom_section(
            &wasm,
            decl::DECL_SECTION_V2,
            br#"{"format":99,"module":"old","entry":"entry","version":"1.0.0"}"#,
        );
        let err = host
            .load(with_decl)
            .name("old")
            .start(Duration::from_secs(1))
            .err()
            .unwrap();
        assert!(matches!(err, HostError::WrongVersion { found: 99, .. }), "got {err:?}");
        assert!(err.to_string().contains("interface 2"));
    }
}
