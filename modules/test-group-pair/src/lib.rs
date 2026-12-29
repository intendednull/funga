//! Two-state handler group in a WebAssembly module: all four borrow modes, sync and async,
//! `Local<L>`, rollback on `Err`, crash/trap keeping committed states, and selective waking.
use funga_stroma::{HandlerErr, In, Local, Message, Out, Reply, Setup, State, Watch, local_default};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Alpha@1", key = ())]
pub struct Alpha(pub u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Beta@1", key = ())]
pub struct Beta(pub u64);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/AlphaWakes@1", key = ())]
pub struct AlphaWakes(pub Vec<u64>);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/BetaWakes@1", key = ())]
pub struct BetaWakes(pub Vec<u64>);

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/BothWakes@1", key = ())]
pub struct BothWakes(pub Vec<(u64, u64)>);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/SetBoth@1", key = (), reply = (u64, u64))]
pub struct SetBoth(pub u64, pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/SetAlpha@1", key = (), reply = (u64, u64))]
pub struct SetAlpha(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/SetBeta@1", key = (), reply = (u64, u64))]
pub struct SetBeta(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/LookBoth@1", key = (), reply = (u64, u64, u32))]
pub struct LookBoth;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/LookAsync@1", key = (), reply = (u64, u64))]
pub struct LookAsync;

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/SetBothAsync@1", key = (), reply = (u64, u64))]
pub struct SetBothAsync(pub u64, pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/FailBoth@1", key = (), reply = (u64, u64))]
pub struct FailBoth(pub u64, pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/CrashBoth@1", key = (), reply = (u64, u64))]
pub struct CrashBoth(pub u64, pub u64);

fn set_both(m: In<SetBoth>, a: &mut Alpha, b: &mut Beta, mut seen: Local<u32>) -> Reply<(u64, u64)> {
    *seen = seen.saturating_add(1);
    a.0 = m.0;
    b.0 = m.1;
    Reply((a.0, b.0))
}

fn set_alpha(m: In<SetAlpha>, a: &mut Alpha, b: &Beta, mut seen: Local<u32>) -> Reply<(u64, u64)> {
    *seen = seen.saturating_add(1);
    a.0 = m.0;
    Reply((a.0, b.0))
}

fn set_beta(m: In<SetBeta>, a: &Alpha, b: &mut Beta, mut seen: Local<u32>) -> Reply<(u64, u64)> {
    *seen = seen.saturating_add(1);
    b.0 = m.0;
    Reply((a.0, b.0))
}

fn look_both(_: In<LookBoth>, a: &Alpha, b: &Beta, seen: Local<u32>) -> Reply<(u64, u64, u32)> {
    Reply((a.0, b.0, *seen))
}

async fn look_async(_: In<LookAsync>, a: &Alpha, b: &Beta) -> Reply<(u64, u64)> {
    let before = (a.0, b.0);
    let _ = funga_stroma::sleep(core::time::Duration::from_millis(2)).await;
    Reply(if (a.0, b.0) == before {
        before
    } else {
        (u64::MAX, u64::MAX)
    })
}

async fn set_both_async(m: In<SetBothAsync>, a: &mut Alpha, b: &mut Beta) -> Reply<(u64, u64)> {
    let _ = funga_stroma::sleep(core::time::Duration::from_millis(2)).await;
    a.0 = m.0;
    b.0 = m.1;
    Reply((a.0, b.0))
}

fn fail_both(
    m: In<FailBoth>,
    a: &mut Alpha,
    b: &mut Beta,
    mut seen: Local<u32>,
) -> Result<Reply<(u64, u64)>, HandlerErr> {
    *seen = seen.saturating_add(1);
    a.0 = m.0;
    b.0 = m.1;
    Err(HandlerErr::Text("rolled back both".into()))
}

fn crash_both(m: In<CrashBoth>, a: &mut Alpha, b: &mut Beta, mut seen: Local<u32>) -> Reply<(u64, u64)> {
    *seen = seen.saturating_add(1);
    a.0 = m.0;
    b.0 = m.1;
    #[cfg(target_arch = "wasm32")]
    core::arch::wasm32::unreachable();
    #[cfg(not(target_arch = "wasm32"))]
    Reply((a.0, b.0))
}

fn watch_alpha(w: Watch<Alpha>, log: &mut AlphaWakes) {
    log.0.push(w.0);
}

fn watch_beta(w: Watch<Beta>, log: &mut BetaWakes) {
    log.0.push(w.0);
}

fn watch_both(wa: Watch<Alpha>, wb: Watch<Beta>, mut log: Local<Vec<(u64, u64)>>) -> Out<BothWakes> {
    log.push((wa.0, wb.0));
    Out(BothWakes(log.clone()))
}

#[funga_stroma::module(
    name = "group-pair",
    memory_soft = 16_777_216,
    memory_strict = false,
    export_open = [
        Alpha, Beta, AlphaWakes, BetaWakes, BothWakes,
        SetBoth, SetAlpha, SetBeta, LookBoth, LookAsync, SetBothAsync, FailBoth, CrashBoth
    ]
)]
fn entry(s: &mut Setup) {
    let a = s.state_with((), Alpha(1));
    let b = s.state_with((), Beta(10));
    let aw = s.state_with((), AlphaWakes::default());
    let bw = s.state_with((), BetaWakes::default());
    let both_w = s.state_with((), BothWakes::default());

    let (m_both, m_a, m_b, m_look, m_look_async, m_both_async, m_fail, m_crash) = (
        s.message::<SetBoth>(()),
        s.message::<SetAlpha>(()),
        s.message::<SetBeta>(()),
        s.message::<LookBoth>(()),
        s.message::<LookAsync>(()),
        s.message::<SetBothAsync>(()),
        s.message::<FailBoth>(()),
        s.message::<CrashBoth>(()),
    );

    s.group((a, b))
        .local_default::<u32>()
        .on(m_both, set_both)
        .on(m_a, set_alpha)
        .on(m_b, set_beta)
        .on(m_look, look_both)
        .on(m_look_async, look_async)
        .on(m_both_async, set_both_async)
        .on(m_fail, fail_both)
        .on(m_crash, crash_both);

    s.group(aw).on(a.read_only(), watch_alpha);
    s.group(bw).on(b.read_only(), watch_beta);
    s.actor_to(
        watch_both,
        (a.read_only(), b.read_only(), local_default::<Vec<(u64, u64)>>()),
        both_w,
    );
}
