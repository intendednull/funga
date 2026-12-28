//! Loading, pre-compile swap staging, swapping, and unloading modules.
use crate::decl::{self, ModuleDecl};
use crate::guest::GuestFactory;
pub use crate::module::SwapReport;
use crate::module::*;
use crate::wt::{WtEngine, WtFactory};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

#[derive(Clone)]
pub struct Arrangement(ArrangementInner);

#[derive(Clone)]
enum ArrangementInner {
    ThreadPerModule {
        nice: i32,
    },
    Fair(funga_stroma_core::sched::Sched),
    /// Deterministic stepped execution directly on a stepped runtime's `Rt` (no OS threads,
    /// no epoch threads — uses Wasmtime fuel async-yielding via `WtConfig::deterministic()`).
    Stepped(funga_stroma_core::Rt),
}

impl Arrangement {
    pub fn thread_per_module(nice: i32) -> Self {
        Arrangement(ArrangementInner::ThreadPerModule { nice })
    }
    pub fn fair(sched: funga_stroma_core::sched::Sched) -> Self {
        Arrangement(ArrangementInner::Fair(sched))
    }
    pub fn stepped(rt: funga_stroma_core::Rt) -> Self {
        Arrangement(ArrangementInner::Stepped(rt))
    }
    pub fn name(&self) -> &'static str {
        match &self.0 {
            ArrangementInner::ThreadPerModule { .. } => "thread-per-module",
            ArrangementInner::Fair(s) => match s.0.cfg.policy {
                funga_stroma_core::sched::Policy::Fifo => "fifo",
                funga_stroma_core::sched::Policy::Vrt => "virtual-runtime",
                funga_stroma_core::sched::Policy::Drr => "deficit-round-robin",
            },
            ArrangementInner::Stepped(_) => "stepped",
        }
    }
    pub fn needs_async_store(&self) -> bool {
        !matches!(&self.0, ArrangementInner::ThreadPerModule { .. })
    }

    /// Choose the matching execution arrangement for a `funga_stroma::Runtime` (real -> `Fair`,
    /// stepped -> `Stepped`).
    pub fn for_runtime(rt: &funga_stroma::Runtime) -> Self {
        use funga_stroma_core::seam::RuntimeHostAccess;
        match rt.host_sched() {
            Some(sched) => Arrangement(ArrangementInner::Fair(sched.clone())),
            None => Arrangement(ArrangementInner::Stepped(rt.host_rt().clone())),
        }
    }
}

pub struct Loaded {
    pub m: Arc<ModShared>,
    pub compile_ms: f64,
    pub decl_ms: f64,
}

/// Pre-compiled module ready for `Host::load_staged` instantiation or `Host::swap_staged`
/// hand-over without recompiling. Cheaply cloneable and reusable across multiple module instances
/// and runtimes sharing the same `WtEngine`.
///
/// Fields are private so callers cannot mutate `imports` or replace `decl` between
/// `StagedModule::compile` and `Host::load_staged` / `Host::swap_staged`.
#[derive(Clone)]
pub struct StagedModule {
    pub(crate) decl: ModuleDecl,
    pub(crate) factory: Arc<dyn GuestFactory>,
    pub(crate) imports: Vec<String>,
    pub(crate) uses_plain_clock: bool,
    pub(crate) wasm_bytes: Arc<[u8]>,
    pub(crate) wasm_sha256: String,
    pub(crate) compile: Duration,
    /// Which clock measured `compile` (`ClockKind::Wall` for native Cranelift compilation).
    pub(crate) compile_clock: ClockKind,
    /// Effective `(strict, soft_bytes)` baked into the pre-compiled Cranelift artifact.
    pub(crate) compiled_strict: bool,
    pub(crate) compiled_soft: u64,
    pub(crate) untrusted_engine: bool,
}

impl StagedModule {
    /// Compile `bytes` once via Cranelift with explicit host-enforced `(strict, soft_bytes)`
    /// memory capping before compilation (so untrusted guests with `memory_strict: false` cannot
    /// bypass pre-compile capping or force per-load/restart Cranelift recompilation).
    pub fn compile_with_limits(
        bytes: &[u8],
        engine: &Arc<WtEngine>,
        strict: bool,
        soft_bytes: u64,
    ) -> Result<Self, String> {
        let t0 = std::time::Instant::now();
        let parsed = if engine.cfg.untrusted_profile {
            decl::read_v2_module_untrusted(bytes, &decl::WasmGateLimits::untrusted())?
        } else {
            decl::read_v2_module_for_host(bytes)?
        };
        let uses_plain_clock = parsed.binary.uses_plain_clock;
        let mut decl = parsed.decl;
        let eff_strict = if engine.cfg.untrusted_profile { true } else { strict };
        let eff_soft = if engine.cfg.untrusted_profile {
            if soft_bytes == 0 {
                decl::DEFAULT_UNTRUSTED_MEMORY_SOFT
            } else {
                soft_bytes.min(decl::DEFAULT_UNTRUSTED_MEMORY_SOFT)
            }
        } else {
            soft_bytes
        };
        funga_stroma_wire::__apply_load_overrides(&mut decl, Some(eff_strict), (eff_soft > 0).then_some(eff_soft));
        let wasm_sha256 = decl::sha256_hex(bytes);
        let compile_bytes: std::borrow::Cow<'_, [u8]> = if eff_strict && eff_soft > 0 {
            std::borrow::Cow::Owned(decl::cap_wasm_memory_max_bytes(bytes, eff_soft)?)
        } else {
            std::borrow::Cow::Borrowed(bytes)
        };
        let f = WtFactory::compile(engine.clone(), &compile_bytes)?;
        let compile = t0.elapsed();
        Ok(Self {
            decl,
            factory: Arc::new(f),
            imports: Vec::new(),
            uses_plain_clock,
            wasm_bytes: Arc::from(bytes),
            wasm_sha256,
            compile,
            compile_clock: ClockKind::Wall,
            compiled_strict: eff_strict,
            compiled_soft: eff_soft,
            untrusted_engine: engine.cfg.untrusted_profile,
        })
    }

    /// Compile `bytes` once via Cranelift and validate its declaration and module interface via
    /// [`decl::read_v2_module_for_host`]. On untrusted engines (`WtConfig::untrusted_plugin()`),
    /// host policy overrides `memory_strict: false` and enforces strict capping at
    /// `<= DEFAULT_UNTRUSTED_MEMORY_SOFT` before Cranelift runs.
    pub fn compile(bytes: &[u8], engine: &Arc<WtEngine>) -> Result<Self, String> {
        let parsed = if engine.cfg.untrusted_profile {
            decl::read_v2_module_untrusted(bytes, &decl::WasmGateLimits::untrusted())?
        } else {
            decl::read_v2_module_for_host(bytes)?
        };
        let (strict, soft) = if engine.cfg.untrusted_profile {
            let cap = if parsed.decl.memory_soft() == 0 {
                decl::DEFAULT_UNTRUSTED_MEMORY_SOFT
            } else {
                parsed.decl.memory_soft().min(decl::DEFAULT_UNTRUSTED_MEMORY_SOFT)
            };
            (true, cap)
        } else {
            (parsed.decl.memory_strict(), parsed.decl.memory_soft())
        };
        Self::compile_with_limits(bytes, engine, strict, soft)
    }

    pub fn decl(&self) -> &ModuleDecl {
        &self.decl
    }
    pub fn imports(&self) -> &[String] {
        &self.imports
    }
    pub fn wasm_sha256(&self) -> &str {
        &self.wasm_sha256
    }
    pub fn compile_duration(&self) -> Duration {
        self.compile
    }
    pub fn compile_clock(&self) -> ClockKind {
        self.compile_clock
    }
    pub fn compiled_strict(&self) -> bool {
        self.compiled_strict
    }
    pub fn compiled_soft(&self) -> u64 {
        self.compiled_soft
    }
}

pub type BatchLoadResult = Vec<(Arc<ModShared>, Vec<String>)>;
type PreparedBatchItem = (Arc<ModShared>, Arc<dyn GuestFactory>, Vec<String>);

impl Host {
    pub fn load(
        &self,
        bytes: &[u8],
        engine: &Arc<WtEngine>,
        arr: &Arrangement,
        opts: LoadOpts,
    ) -> Result<Loaded, String> {
        let t0 = std::time::Instant::now();
        let parsed = if engine.cfg.untrusted_profile {
            decl::read_v2_module_untrusted(bytes, &decl::WasmGateLimits::untrusted())?
        } else {
            decl::read_v2_module_for_host(bytes)?
        };
        let uses_plain_clock = parsed.binary.uses_plain_clock;
        let decl_parsed = parsed.decl;
        let sha = decl::sha256_hex(bytes);
        let decl_ms = t0.elapsed().as_secs_f64() * 1e3;
        let eff_strict = if engine.cfg.untrusted_profile {
            true
        } else {
            opts.strict.unwrap_or(decl_parsed.memory_strict())
        };
        let eff_soft = if engine.cfg.untrusted_profile {
            let raw = opts.soft.unwrap_or(decl_parsed.memory_soft());
            if raw == 0 {
                decl::DEFAULT_UNTRUSTED_MEMORY_SOFT
            } else {
                raw.min(decl::DEFAULT_UNTRUSTED_MEMORY_SOFT)
            }
        } else {
            opts.soft.unwrap_or(decl_parsed.memory_soft())
        };
        let mut opts = opts;
        if engine.cfg.untrusted_profile {
            opts.strict = Some(eff_strict);
            opts.soft = Some(eff_soft);
        }
        let compile_bytes: std::borrow::Cow<'_, [u8]> = if eff_strict && eff_soft > 0 {
            std::borrow::Cow::Owned(decl::cap_wasm_memory_max_bytes(bytes, eff_soft)?)
        } else {
            std::borrow::Cow::Borrowed(bytes)
        };
        let factory = WtFactory::compile(engine.clone(), &compile_bytes)?;
        let compile_ms = factory.compile_ms;
        let m = self.prepare_decl("module", decl_parsed, opts)?;
        m.uses_plain_clock.store(uses_plain_clock, Ordering::Release);
        m.set_wasm_sha256_str(sha, bytes);
        self.launch(m.clone(), Arc::new(factory), Vec::new(), arr.clone());
        Ok(Loaded { m, compile_ms, decl_ms })
    }

    /// Instantiate a new module from a pre-compiled [`StagedModule`] without recompiling. Each
    /// instance gets isolated WASM linear memory, scope, handles, grants, and lifecycle
    /// (`compile_ms == 0.0`).
    pub fn load_staged(&self, staged: &StagedModule, arr: &Arrangement, mut opts: LoadOpts) -> Result<Loaded, String> {
        let eff_strict = if staged.untrusted_engine {
            true
        } else {
            opts.strict.unwrap_or(staged.compiled_strict)
        };
        let eff_soft = if staged.untrusted_engine {
            let raw = opts.soft.unwrap_or(staged.compiled_soft);
            if raw == 0 {
                decl::DEFAULT_UNTRUSTED_MEMORY_SOFT
            } else {
                raw.min(decl::DEFAULT_UNTRUSTED_MEMORY_SOFT)
            }
        } else {
            opts.soft.unwrap_or(staged.compiled_soft)
        };
        if staged.untrusted_engine {
            opts.strict = Some(eff_strict);
            opts.soft = Some(eff_soft);
        }
        let override_bytes: Option<Arc<[u8]>> =
            if eff_strict && eff_soft > 0 && (eff_strict != staged.compiled_strict || eff_soft != staged.compiled_soft)
            {
                Some(Arc::from(decl::cap_wasm_memory_max_bytes(
                    &staged.wasm_bytes,
                    eff_soft,
                )?))
            } else {
                None
            };
        let m = self.prepare_decl("module", staged.decl.clone(), opts)?;
        m.uses_plain_clock.store(staged.uses_plain_clock, Ordering::Release);
        m.set_wasm_sha256_str(staged.wasm_sha256.clone(), &staged.wasm_bytes);
        if let Some(capped) = override_bytes {
            *m.wasm_bytes_for_inst.write() = capped;
        }
        self.launch(m.clone(), staged.factory.clone(), staged.imports.clone(), arr.clone());
        Ok(Loaded {
            m,
            compile_ms: 0.0,
            decl_ms: 0.0,
        })
    }

    pub fn load_batch(
        &self,
        items: Vec<(Vec<u8>, Arc<WtEngine>, LoadOpts)>,
        arr: &Arrangement,
    ) -> Result<BatchLoadResult, String> {
        let mut compiled = Vec::with_capacity(items.len());
        for (bytes, eng, mut opts) in items {
            let parsed = if eng.cfg.untrusted_profile {
                decl::read_v2_module_untrusted(&bytes, &decl::WasmGateLimits::untrusted())?
            } else {
                decl::read_v2_module_for_host(&bytes)?
            };
            let uses_plain_clock = parsed.binary.uses_plain_clock;
            let d = parsed.decl;
            let sha = decl::sha256_hex(&bytes);
            let eff_strict = if eng.cfg.untrusted_profile {
                true
            } else {
                opts.strict.unwrap_or(d.memory_strict())
            };
            let eff_soft = if eng.cfg.untrusted_profile {
                let raw = opts.soft.unwrap_or(d.memory_soft());
                if raw == 0 {
                    decl::DEFAULT_UNTRUSTED_MEMORY_SOFT
                } else {
                    raw.min(decl::DEFAULT_UNTRUSTED_MEMORY_SOFT)
                }
            } else {
                opts.soft.unwrap_or(d.memory_soft())
            };
            if eng.cfg.untrusted_profile {
                opts.strict = Some(eff_strict);
                opts.soft = Some(eff_soft);
            }
            let compile_bytes: std::borrow::Cow<'_, [u8]> = if eff_strict && eff_soft > 0 {
                std::borrow::Cow::Owned(decl::cap_wasm_memory_max_bytes(&bytes, eff_soft)?)
            } else {
                std::borrow::Cow::Borrowed(&bytes)
            };
            let f = WtFactory::compile(eng, &compile_bytes)?;
            compiled.push((
                d,
                sha,
                uses_plain_clock,
                bytes,
                Arc::new(f) as Arc<dyn GuestFactory>,
                opts,
            ));
        }
        let mut prepared: Vec<PreparedBatchItem> = Vec::with_capacity(compiled.len());
        for (d, sha, uses_plain_clock, raw_bytes, f, opts) in compiled {
            match self.prepare_decl("module", d, opts) {
                Ok(m) => {
                    m.uses_plain_clock.store(uses_plain_clock, Ordering::Release);
                    m.set_wasm_sha256_str(sha, &raw_bytes);
                    prepared.push((m, f, Vec::new()));
                }
                Err(e) => {
                    for (prev, _, _) in prepared.into_iter().rev() {
                        self.rollback_prepared(&prev, &e);
                    }
                    return Err(e);
                }
            }
        }
        let report: Vec<_> = prepared
            .iter()
            .map(|(m, _, i)| (m.clone(), self.check_permissions(m, i)))
            .collect();
        for (m, f, i) in prepared {
            self.launch(m, f, i, arr.clone());
        }
        Ok(report)
    }

    fn launch(&self, m: Arc<ModShared>, factory: Arc<dyn GuestFactory>, imports: Vec<String>, arr: Arrangement) {
        let host = self.clone();
        let m_task = m.clone();
        let want_shard = matches!(&arr.0, ArrangementInner::Fair(s) if s.0.cfg.wake_preempt);
        let shard_target = if want_shard {
            factory.preempt_target_for(m.id)
        } else {
            None
        };
        let use_shard = shard_target.is_some();
        let factory_hook = if use_shard { None } else { factory.preempt_hook() };
        // Wire a direct host interrupt hook on `ModShared` so `stop`, `restart`, `unload`, and `kill`
        // interrupt a spinning guest immediately even without a periodic epoch ticker.
        let direct_interrupt = shard_target
            .as_ref()
            .map(|(_, h)| h.clone())
            .or_else(|| factory_hook.as_ref().map(|(_, h)| h.clone()))
            .or_else(|| factory.preempt_hook().map(|(_, h)| h));
        *m.interrupt_fn.lock() = direct_interrupt;
        let run = run_module_driver(host, m, factory, imports, use_shard);
        match arr.0 {
            ArrangementInner::ThreadPerModule { nice } => {
                let name = format!("mod-{}", m_task.name);
                let o = crate::opt::get();
                let fast = o.spin_ns > 0 || o.handoff;
                let m2 = m_task.clone();
                #[cfg(debug_assertions)]
                const MOD_STACK: usize = 8 << 20;
                #[cfg(not(debug_assertions))]
                const MOD_STACK: usize = 4 << 20;
                if let Err(e) = std::thread::Builder::new()
                    .name(name)
                    .stack_size(MOD_STACK)
                    .spawn(move || {
                        if nice != 0 {
                            unsafe {
                                libc::setpriority(libc::PRIO_PROCESS, 0, nice);
                            }
                        }
                        if fast {
                            crate::modthread::run(m2, run)
                        } else {
                            funga_stroma_core::seam::block_on(run)
                        }
                    })
                {
                    let msg = format!("failed to spawn module thread: {e}");
                    m_task.set_status(ModStatus::Failed(msg.clone()));
                    m_task.set_ending(funga_stroma_core::system::ActorEnding::NeverStarted(msg.clone()));
                    *m_task.health.last_error.lock() = Some(msg);
                }
            }
            ArrangementInner::Fair(s) => {
                let tid = if let Some((key, h)) = shard_target {
                    s.register_preempt_target(key, h)
                } else {
                    if let Some((id, h)) = factory_hook {
                        s.add_preempt_hook(id, h);
                    }
                    0
                };
                let name = m_task.name.clone();
                match s.spawn_module_with_target(&name, tid, run) {
                    Ok(g) => {
                        let wm = Arc::downgrade(&m_task);
                        let _ = g.on_cpu.set(Box::new(move |dt| {
                            if let Some(m) = wm.upgrade() {
                                m.health.cpu_ns.fetch_add(dt, Ordering::Relaxed);
                            }
                        }));
                        *m_task.sched.lock() = Some(s.clone());
                        *m_task.sched_group.lock() = Some(g);
                        if m_task.is_unloaded() || m_task.ctl.kill.load(Ordering::Acquire) {
                            m_task.preempt_for_stop();
                        }
                    }
                    Err(e) => {
                        let msg = format!("failed to schedule module `{name}`: {e}");
                        m_task.set_status(ModStatus::Failed(msg.clone()));
                        *m_task.health.last_error.lock() = Some(msg);
                    }
                }
            }
            ArrangementInner::Stepped(rt) => {
                let name = format!("mod-{}", m_task.name);
                rt.spawn(&name, run);
            }
        }
    }

    /// Pre-compile a WASM module offline while existing instances continue running, so
    /// `Host::load_staged` and `Host::swap_staged` do not compile during instantiation or hand-over.
    pub fn stage(&self, bytes: &[u8], engine: &Arc<WtEngine>) -> Result<StagedModule, String> {
        StagedModule::compile(bytes, engine)
    }

    /// Pre-compile a new WASM module offline with host-enforced `(strict, soft_bytes)` memory capping.
    pub fn stage_with_limits(
        &self,
        bytes: &[u8],
        engine: &Arc<WtEngine>,
        strict: bool,
        soft_bytes: u64,
    ) -> Result<StagedModule, String> {
        StagedModule::compile_with_limits(bytes, engine, strict, soft_bytes)
    }

    /// Hand over a pre-compiled `StagedModule` to an already-loaded module `m`. Checks export
    /// kind-prefix ownership, shape fingerprints, host `LoadOpts` memory overrides, and required
    /// permissions before stopping the running instance.
    pub fn swap_staged(&self, m: &Arc<ModShared>, mut staged: StagedModule) -> Result<SwapReport, String> {
        let raw_strict = staged.compiled_strict;
        let raw_soft = staged.compiled_soft;
        resolve_decl_for_module(&mut staged.decl, &m.name);
        m.apply_load_overrides(&mut staged.decl);
        if staged.untrusted_engine {
            let capped_soft = if staged.decl.memory_soft() == 0 {
                decl::DEFAULT_UNTRUSTED_MEMORY_SOFT
            } else {
                staged.decl.memory_soft().min(decl::DEFAULT_UNTRUSTED_MEMORY_SOFT)
            };
            funga_stroma_wire::__apply_load_overrides(&mut staged.decl, Some(true), Some(capped_soft));
        }
        let inst_bytes: Arc<[u8]> = if staged.decl.memory_strict()
            && staged.decl.memory_soft() > 0
            && (staged.decl.memory_strict() != raw_strict || staged.decl.memory_soft() != raw_soft)
        {
            Arc::from(decl::cap_wasm_memory_max_bytes(
                &staged.wasm_bytes,
                staged.decl.memory_soft(),
            )?)
        } else {
            Arc::from(&[][..])
        };
        for e in staged.decl.exports() {
            if let Err(refusal) = check_export_kind_allowed(&self.grants, &m.name, e.export(), e.shape()) {
                if e.optional() {
                    continue;
                }
                return Err(format!("swap refused: {refusal}"));
            }
        }
        self.check_decl_shape_fps(m, &staged.decl)
            .map_err(|e| format!("swap refused: {e}"))?;
        let bindings = m.import_binding_map();
        let old = std::mem::replace(&mut *m.decl.write(), staged.decl.clone());
        if let Err(e) = self
            .grants
            .register_and_verify_ceilings_with_bindings(&m.name, &staged.decl, &bindings)
        {
            let _ = self
                .grants
                .register_and_verify_ceilings_with_bindings(&m.name, &old, &bindings);
            *m.decl.write() = old;
            return Err(format!("swap refused: {e}"));
        }
        let prev_plain_clock = m.uses_plain_clock.swap(staged.uses_plain_clock, Ordering::AcqRel);
        let svc_diffs = self.check_undeclared_service_imports(m, &staged.imports);
        m.uses_plain_clock.store(prev_plain_clock, Ordering::Release);
        if !svc_diffs.is_empty() {
            let _ = self
                .grants
                .register_and_verify_ceilings_with_bindings(&m.name, &old, &bindings);
            *m.decl.write() = old;
            let summary = svc_diffs.iter().map(ToString::to_string).collect::<Vec<_>>().join("; ");
            return Err(format!("swap refused, declared-vs-actual mismatch: {summary}"));
        }
        let missing_providers = self.check_missing_providers(m, &staged.imports);
        if !missing_providers.is_empty() {
            let _ = self
                .grants
                .register_and_verify_ceilings_with_bindings(&m.name, &old, &bindings);
            *m.decl.write() = old;
            return Err(format!(
                "swap refused, missing required provider plugin(s): {}",
                missing_providers.join(", ")
            ));
        }
        let missing = self.check_permissions(m, &staged.imports);
        if !missing.is_empty() && !matches!(m.status(), ModStatus::WaitingForPermission(_)) {
            let _ = self
                .grants
                .register_and_verify_ceilings_with_bindings(&m.name, &old, &bindings);
            *m.decl.write() = old;
            return Err(format!("swap refused, waiting for permission: {missing:?}"));
        }
        let _ = self
            .grants
            .register_and_verify_ceilings_with_bindings(&m.name, &old, &bindings);
        *m.decl.write() = old;
        self.swap_with(
            m,
            SwapPayload {
                factory: staged.factory,
                decl: Box::new(staged.decl),
                imports: staged.imports,
                uses_plain_clock: staged.uses_plain_clock,
                wasm_sha256: staged.wasm_sha256,
                wasm_bytes_for_inst: inst_bytes,
            },
            Duration::ZERO,
            staged.compile_clock,
        )
    }

    /// Async variant of [`Host::swap_staged`] (safe on a single-threaded stepped `Runtime`).
    pub async fn swap_staged_async(&self, m: &Arc<ModShared>, mut staged: StagedModule) -> Result<SwapReport, String> {
        let raw_strict = staged.compiled_strict;
        let raw_soft = staged.compiled_soft;
        resolve_decl_for_module(&mut staged.decl, &m.name);
        m.apply_load_overrides(&mut staged.decl);
        if staged.untrusted_engine {
            let capped_soft = if staged.decl.memory_soft() == 0 {
                decl::DEFAULT_UNTRUSTED_MEMORY_SOFT
            } else {
                staged.decl.memory_soft().min(decl::DEFAULT_UNTRUSTED_MEMORY_SOFT)
            };
            funga_stroma_wire::__apply_load_overrides(&mut staged.decl, Some(true), Some(capped_soft));
        }
        let inst_bytes: Arc<[u8]> = if staged.decl.memory_strict()
            && staged.decl.memory_soft() > 0
            && (staged.decl.memory_strict() != raw_strict || staged.decl.memory_soft() != raw_soft)
        {
            Arc::from(decl::cap_wasm_memory_max_bytes(
                &staged.wasm_bytes,
                staged.decl.memory_soft(),
            )?)
        } else {
            Arc::from(&[][..])
        };
        for e in staged.decl.exports() {
            if let Err(refusal) = check_export_kind_allowed(&self.grants, &m.name, e.export(), e.shape()) {
                if e.optional() {
                    continue;
                }
                return Err(format!("swap refused: {refusal}"));
            }
        }
        self.check_decl_shape_fps(m, &staged.decl)
            .map_err(|e| format!("swap refused: {e}"))?;
        let bindings = m.import_binding_map();
        let old = std::mem::replace(&mut *m.decl.write(), staged.decl.clone());
        if let Err(e) = self
            .grants
            .register_and_verify_ceilings_with_bindings(&m.name, &staged.decl, &bindings)
        {
            let _ = self
                .grants
                .register_and_verify_ceilings_with_bindings(&m.name, &old, &bindings);
            *m.decl.write() = old;
            return Err(format!("swap refused: {e}"));
        }
        let prev_plain_clock = m.uses_plain_clock.swap(staged.uses_plain_clock, Ordering::AcqRel);
        let svc_diffs = self.check_undeclared_service_imports(m, &staged.imports);
        m.uses_plain_clock.store(prev_plain_clock, Ordering::Release);
        if !svc_diffs.is_empty() {
            let _ = self
                .grants
                .register_and_verify_ceilings_with_bindings(&m.name, &old, &bindings);
            *m.decl.write() = old;
            let summary = svc_diffs.iter().map(ToString::to_string).collect::<Vec<_>>().join("; ");
            return Err(format!("swap refused, declared-vs-actual mismatch: {summary}"));
        }
        let missing_providers = self.check_missing_providers(m, &staged.imports);
        if !missing_providers.is_empty() {
            let _ = self
                .grants
                .register_and_verify_ceilings_with_bindings(&m.name, &old, &bindings);
            *m.decl.write() = old;
            return Err(format!(
                "swap refused, missing required provider plugin(s): {}",
                missing_providers.join(", ")
            ));
        }
        let missing = self.check_permissions(m, &staged.imports);
        if !missing.is_empty() && !matches!(m.status(), ModStatus::WaitingForPermission(_)) {
            let _ = self
                .grants
                .register_and_verify_ceilings_with_bindings(&m.name, &old, &bindings);
            *m.decl.write() = old;
            return Err(format!("swap refused, waiting for permission: {missing:?}"));
        }
        let _ = self
            .grants
            .register_and_verify_ceilings_with_bindings(&m.name, &old, &bindings);
        *m.decl.write() = old;
        self.swap_with_async(
            m,
            SwapPayload {
                factory: staged.factory,
                decl: Box::new(staged.decl),
                imports: staged.imports,
                uses_plain_clock: staged.uses_plain_clock,
                wasm_sha256: staged.wasm_sha256,
                wasm_bytes_for_inst: inst_bytes,
            },
            staged.compile,
            staged.compile_clock,
        )
        .await
    }

    /// Compile, check permissions, stop the old instance, and start the new one under the same slots.
    pub fn swap(&self, m: &Arc<ModShared>, bytes: &[u8], engine: &Arc<WtEngine>) -> Result<SwapReport, String> {
        let staged = self.stage(bytes, engine)?;
        let compile = staged.compile;
        let compile_clock = staged.compile_clock;
        let mut rep = self.swap_staged(m, staged)?;
        rep.compile = compile;
        rep.compile_clock = compile_clock;
        Ok(rep)
    }

    /// Async ordinary swap (safe on single-threaded stepped `Runtime`).
    pub async fn swap_async(
        &self,
        m: &Arc<ModShared>,
        bytes: &[u8],
        engine: &Arc<WtEngine>,
    ) -> Result<SwapReport, String> {
        let staged = self.stage(bytes, engine)?;
        let compile = staged.compile;
        let compile_clock = staged.compile_clock;
        let mut rep = self.swap_staged_async(m, staged).await?;
        rep.compile = compile;
        rep.compile_clock = compile_clock;
        Ok(rep)
    }

    pub(crate) fn swap_with(
        &self,
        m: &Arc<ModShared>,
        payload: SwapPayload,
        compile: Duration,
        compile_clock: ClockKind,
    ) -> Result<SwapReport, String> {
        let gap_clock = rt_clock_kind(&self.sys.rt);
        let (tx, rx) = std::sync::mpsc::channel();
        m.control(Control::Swap(
            payload,
            Arc::new(move |r| {
                let _ = tx.send(r);
            }),
        ));
        let gap = rx.recv_timeout(Duration::from_secs(30)).map_err(|e| e.to_string())??;
        Ok(SwapReport {
            compile,
            compile_clock,
            gap,
            gap_clock,
        })
    }

    /// Unload module `m`. When idle, teardown runs directly on the caller without scheduling the
    /// module or its worker; if a WASM call is in flight, interrupts it and waits up to `timeout`
    /// for unwind.
    pub fn unload(&self, m: &impl ModHandle, timeout: Duration) -> Result<UnloadReport, String> {
        let m = m.mod_shared();
        if let Some(rep) = Self::unload_direct_or_arm(m, true) {
            return Ok(rep);
        }
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(rep) = Self::try_complete_unload_now(m) {
                return Ok(rep);
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return Err(format!("unload of {} did not finish within {timeout:?}", m.name));
            }
            let wait = (deadline - now).min(Duration::from_millis(2));
            m.ctl.kill.store(true, Ordering::SeqCst);
            m.preempt_for_stop();
            let mut live = m.live.lock();
            if let Some(rep) = live.unload_report.clone() {
                return Ok(rep);
            }
            if !live.in_call && !live.tearing_down {
                drop(live);
                continue;
            }
            let _ = m.live_cv.wait_for(&mut live, wait);
        }
    }

    pub fn wait_status(
        &self,
        m: &impl ModHandle,
        pred: impl Fn(&ModStatus) -> bool,
        timeout: Duration,
    ) -> Result<ModStatus, ModStatus> {
        let m = m.mod_shared();
        let t0 = std::time::Instant::now();
        loop {
            let s = m.status();
            if pred(&s) {
                return Ok(s);
            }
            if t0.elapsed() > timeout {
                return Err(s);
            }
            std::thread::sleep(Duration::from_micros(200));
        }
    }
}
