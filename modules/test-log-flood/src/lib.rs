//! Zero-grant logging and log-flood test module. Declares zero `needs` so logging runs without
//! any permission prompt or grant and exercises per-module log rate budgets.

use funga_stroma::{In, Message, Reply, Setup, To};
use test_perm_types::{LogFloodCmd, LogFloodMultiCmd, LogFloodProgress};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/FloodStep@1", key = (), reply = ())]
struct FloodStep {
    remaining_chunks: u32,
    lines_per_chunk: u32,
    byte_len: u32,
    spin_iters: u64,
}

fn on_flood(cmd: In<LogFloodCmd>) -> Reply<u32> {
    let req = cmd.value();
    let line = "X".repeat(req.byte_len as usize);
    for _ in 0..req.lines {
        funga_stroma::log(&line);
    }
    Reply(req.lines)
}

fn on_flood_multi_start(cmd: In<LogFloodMultiCmd>, st: &mut LogFloodProgress, step_tx: To<FloodStep>) -> Reply<u32> {
    let req = cmd.value();
    *st = LogFloodProgress {
        chunks_done: 0,
        lines_emitted: 0,
        finished: req.chunks == 0,
    };
    if req.chunks > 0 {
        let _ = step_tx.try_send(FloodStep {
            remaining_chunks: req.chunks,
            lines_per_chunk: req.lines_per_chunk,
            byte_len: req.byte_len,
            spin_iters: req.spin_iters_per_chunk,
        });
    }
    Reply(req.chunks.saturating_mul(req.lines_per_chunk))
}

fn on_flood_step(m: In<FloodStep>, st: &mut LogFloodProgress, step_tx: To<FloodStep>) {
    let step = *m.value();
    if step.spin_iters > 0 {
        let mut acc = 1u64;
        for i in 0..step.spin_iters {
            acc = std::hint::black_box(acc.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(i));
        }
        let _ = std::hint::black_box(acc);
    }
    let line = "X".repeat(step.byte_len as usize);
    for _ in 0..step.lines_per_chunk {
        funga_stroma::log(&line);
    }
    st.chunks_done = st.chunks_done.saturating_add(1);
    st.lines_emitted = st.lines_emitted.saturating_add(step.lines_per_chunk);
    if step.remaining_chunks > 1 {
        let _ = step_tx.try_send(FloodStep {
            remaining_chunks: step.remaining_chunks - 1,
            lines_per_chunk: step.lines_per_chunk,
            byte_len: step.byte_len,
            spin_iters: step.spin_iters,
        });
    } else {
        st.finished = true;
    }
}

#[funga_stroma::module(
    name = "log-flood",
    version = "1.0.0",
    memory_soft = 8_388_608,
    exports = [LogFloodCmd, LogFloodMultiCmd, LogFloodProgress],
)]
fn entry(s: &mut Setup) {
    let flood = s.message::<LogFloodCmd>(());
    s.actor(on_flood, flood);

    let flood_multi = s.message::<LogFloodMultiCmd>(());
    let flood_step = s.private_message::<FloodStep>(());
    let progress = s.state::<LogFloodProgress>(());
    s.group(progress)
        .on_with(flood_multi, on_flood_multi_start, flood_step)
        .on_with(flood_step, on_flood_step, flood_step);
}
