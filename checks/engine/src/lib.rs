//! An engine that runs no WebAssembly at all: a test says what the module answers. For the tests of the host's side of
//! an engine that is not Wasmtime.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_macros,
    clippy::indexing_slicing
)]

use funga_stroma::v2_wire::{Entry, OutboxWriter, SpawnSpecV2, TriggerSpecV2};
use funga_stroma::{EngineCap, Runtime};
use funga_stroma_host::engine::{
    EngineMod, EngineState, EnterOutcome, FactoryFut, GFut, Guest, GuestErr, GuestFactory, HostState, HostStateGuard,
};
use funga_stroma_host::module::ModStatus;
use std::sync::Arc;
use std::time::Duration;

pub fn step_until_eng_status(rt: &Runtime, m: &EngineMod, pred: impl Fn(&ModStatus) -> bool) -> ModStatus {
    for _ in 0..400 {
        let st = m.status();
        if pred(&st) {
            return st;
        }
        let _ = rt.run_until_settled(2_000);
        let st = m.status();
        if pred(&st) {
            return st;
        }
        let _ = rt.advance_by(Duration::from_millis(5), 2_000);
    }
    m.status()
}

pub fn make_req_spawn_spec_v2(name: &str, kind: &str, handle: u32, is_async: bool) -> SpawnSpecV2 {
    SpawnSpecV2 {
        name: name.into(),
        is_async,
        mode: 0,
        triggers: vec![TriggerSpecV2 {
            kind: kind.into(),
            shape: "request".into(),
            handle,
            is_batch: false,
            member_idx: 0,
            optional: false,
            key_bytes: Vec::new(),
            fp: 0,
        }],
        deps: Vec::new(),
        outs: Vec::new(),
        windows: Vec::new(),
        patterns: Vec::new(),
        declared_send_targets: Vec::new(),
        family_kind: String::new(),
        family_handle: 0,
    }
}

pub type EnterFn = dyn Fn(&mut HostState, &EngineCap, &Entry, &mut OutboxWriter) -> Result<(), GuestErr> + Send + Sync;

pub struct MockBehavior {
    pub cap: Arc<EngineCap>,
    pub fail_instantiate_after_bytes: Option<i64>,
    pub on_enter: Box<EnterFn>,
}

pub struct MockFactory {
    pub behavior: Arc<MockBehavior>,
}

struct MockGuest {
    st: HostState,
    outbox: Vec<u8>,
    behavior: Arc<MockBehavior>,
}

impl GuestFactory for MockFactory {
    fn instantiate(&self, mut st: HostState) -> Result<Box<dyn Guest>, String> {
        {
            let mut es = EngineState::open(&mut st, &self.behavior.cap)?;
            if !es.update_guest_memory(65_536) {
                return Err("module initial WASM memory exceeds budget".into());
            }
        }
        Ok(Box::new(MockGuest {
            st,
            outbox: Vec::new(),
            behavior: self.behavior.clone(),
        }))
    }

    fn instantiate_async<'a>(&'a self, mut st: HostState) -> FactoryFut<'a> {
        let b = self.behavior.clone();
        Box::pin(async move {
            if let Some(bytes) = b.fail_instantiate_after_bytes {
                let mut es = EngineState::open(&mut st, &b.cap).unwrap();
                let _ = es.update_guest_memory(bytes);
                return Err("simulated instantiate failure".to_string());
            }
            {
                let mut es = EngineState::open(&mut st, &b.cap).map_err(ToString::to_string)?;
                if !es.update_guest_memory(65_536) {
                    return Err("module initial WASM memory exceeds budget".into());
                }
            }
            Ok(Box::new(MockGuest {
                st,
                outbox: Vec::new(),
                behavior: b,
            }) as Box<dyn Guest>)
        })
    }

    fn engine(&self) -> &'static str {
        "mock-custom"
    }
}

impl Guest for MockGuest {
    fn st(&mut self) -> HostStateGuard<'_> {
        HostStateGuard::Ref(&mut self.st)
    }

    fn enter<'a>(&'a mut self, entry_bytes: &'a [u8]) -> GFut<'a, EnterOutcome> {
        let entry = match Entry::decode_from(entry_bytes) {
            Ok(e) => e,
            Err(e) => {
                return Box::pin(async move { Err(GuestErr::Trap(format!("Entry decode failed: {}", e.0))) });
            }
        };
        let mut ow = OutboxWriter::new();
        ow.reset();
        let res = (self.behavior.on_enter)(&mut self.st, &self.behavior.cap, &entry, &mut ow);
        match res {
            Ok(()) => {
                self.outbox = ow.finish().to_vec();
                let rc = self.outbox.len() as i32;
                Box::pin(async move { Ok(EnterOutcome { rc, panic_msg: None }) })
            }
            Err(err) => {
                self.outbox.clear();
                Box::pin(async move { Err(err) })
            }
        }
    }

    fn st_and_outbox(&mut self) -> (HostStateGuard<'_>, &[u8]) {
        (HostStateGuard::Ref(&mut self.st), &self.outbox)
    }

    fn memory_bytes(&mut self) -> usize {
        65_536
    }

    fn engine(&self) -> &'static str {
        "mock-custom"
    }
}
