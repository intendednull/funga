//! Strict 2 MiB (32 64-KiB pages) module testing engine-level `memory.maximum` enforcement
//! across load, crash restart, swap, and reclaim.

use funga_stroma::{In, Local, Reply, Setup, SetupError, local_default};
use test_abi_types::{StrictMemCmd, StrictMemReply};

#[derive(Default)]
struct HeldBufs {
    chunks: Vec<Vec<u8>>,
    total_bytes: u64,
}

fn current_wasm_pages() -> u32 {
    #[cfg(target_arch = "wasm32")]
    {
        core::arch::wasm32::memory_size(0) as u32
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        0
    }
}

fn try_grow_wasm_pages(delta_pages: u32) -> i64 {
    #[cfg(target_arch = "wasm32")]
    {
        let prev = core::arch::wasm32::memory_grow(0, delta_pages as usize);
        if prev == usize::MAX { -1 } else { prev as i64 }
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        let _ = delta_pages;
        -1
    }
}

fn trigger_wasm_trap() -> StrictMemReply {
    #[cfg(target_arch = "wasm32")]
    {
        core::arch::wasm32::unreachable()
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        StrictMemReply::CurrentPages(0)
    }
}

fn on_strict_cmd(cmd: In<StrictMemCmd>, mut held: Local<HeldBufs>) -> Reply<StrictMemReply> {
    match cmd.into_inner() {
        StrictMemCmd::CurrentPages => Reply(StrictMemReply::CurrentPages(current_wasm_pages())),
        StrictMemCmd::TryGrowPages(delta) => Reply(StrictMemReply::GrowPrevPages(try_grow_wasm_pages(delta))),
        StrictMemCmd::AllocWithin(n) => {
            let mut buf = vec![0x5Au8; n as usize];
            if let Some(first) = buf.first_mut() {
                *first = 0xA5;
            }
            held.total_bytes = held.total_bytes.saturating_add(buf.len() as u64);
            held.chunks.push(buf);
            Reply(StrictMemReply::AllocatedBytes(held.total_bytes))
        }
        StrictMemCmd::CrashNow => Reply(trigger_wasm_trap()),
    }
}

#[funga_stroma::module(
    name = "strict-mem",
    description = "Strict 2 MiB linear memory cap test module",
    memory_soft = 2_097_152,
    memory_strict = true,
    exports = [StrictMemCmd],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let cmd = s.message::<StrictMemCmd>(());
    s.actor(on_strict_cmd, (cmd, local_default::<HeldBufs>()));
    Ok(())
}
