//! A module host on the real runtime, for tests.

use funga_stroma::{PluginHandle, Runtime, RuntimeApp};
use funga_stroma_core::System;
use funga_stroma_core::sched::Sched;
use funga_stroma_core::seam::RuntimeHostAccess;
use funga_stroma_host::core_plugins::CorePlugins;
use funga_stroma_host::manager::Arrangement;
use funga_stroma_host::module::Host;
use funga_stroma_host::wt::{Interrupt, WtConfig, WtEngine, engine, ticker_wt};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

pub struct TestHostEnv {
    pub app: RuntimeApp,
    pub sched: Sched,
    pub sys: System,
    pub host: Host,
    pub engine: Arc<WtEngine>,
    pub arr: Arrangement,
    core_handle: Option<PluginHandle>,
    stop_ticker: Arc<AtomicBool>,
}

impl TestHostEnv {
    pub fn try_new(budget_bytes: i64, main_external: bool) -> Result<Self, String> {
        let app = Runtime::builder()
            .native_workers(2)
            .module_workers(2)
            .main_external(main_external)
            .build();
        let (h_core, core) = app
            .add(
                CorePlugins::default().memory_budget(budget_bytes).without_supervision(),
                (),
            )
            .map_err(|e| format!("CorePlugins in TestHostEnv: {e}"))?;
        let loader = core
            .loader
            .ok_or_else(|| "ModuleLoaderPlugin disabled in TestHostEnv".to_string())?;
        let host = loader.host;
        let sched = app
            .host_sched()
            .ok_or_else(|| "real runtime missing scheduler".to_string())?
            .clone();
        let sys = app.host_system().clone();
        let eng = engine(WtConfig {
            interrupt: Interrupt::Epoch,
            async_yield: true,
            ticks_per_check: 1,
            ..Default::default()
        })?;
        let stop_ticker = ticker_wt(&eng, Duration::from_millis(2));
        let arr = Arrangement::fair(sched.clone());
        Ok(Self {
            app,
            sched,
            sys,
            host,
            engine: eng,
            arr,
            core_handle: Some(h_core),
            stop_ticker,
        })
    }

    pub fn new(budget_bytes: i64, main_external: bool) -> Self {
        Self::try_new(budget_bytes, main_external).unwrap()
    }
}

impl Drop for TestHostEnv {
    fn drop(&mut self) {
        if let Some(h) = self.core_handle.take() {
            h.remove();
        }
        self.stop_ticker.store(true, Ordering::Relaxed);
        self.sched.shutdown();
    }
}
