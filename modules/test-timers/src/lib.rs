//! Test module for periodic timers, named handler timers, scoped sub-plugin timer names,
//! and refused timer waits inside handlers that hold uncommitted writes.
use funga_stroma::{
    CallError, Config, Ctx, Emit, FamilySlot, In, Key, Local, Message, Plugin, PluginHandle, Read, Reply, Setup,
    SetupError, State, To, Watch, local_with,
};
use std::time::Duration;

// Periodic work and refused timer-wait wire types

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/PeriodicWorkState@1", key = ())]
pub struct PeriodicWorkState {
    pub ticks: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/PeriodicWorkItem@1", key = String)]
pub struct PeriodicWorkItem {
    pub tick: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/BadLoopItem@1", key = String)]
pub struct BadLoopItem {
    pub tick: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, funga_stroma::Event)]
#[event(name = "$module/PeriodicWorkEv@1", key = ())]
pub struct PeriodicWorkEv {
    pub tick: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Message)]
#[message(name = "timers-ext/Ping@1", key = (), reply = ())]
pub struct PeriodicWorkPing {
    pub tick: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/BadMsgLoop@1", key = (), reply = Result<(), CallError>)]
pub struct BadMsgLoopCmd;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/BadGroupLoop@1", key = (), reply = Result<(), CallError>)]
pub struct BadGroupLoopCmd;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/TriggerBadWatch@1", key = (), reply = ())]
pub struct TriggerBadWatchCmd(pub u64);

/// Group handler that stages a state write and awaits a one-shot sleep.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/BadOneShotGroup@1", key = (), reply = Result<(), CallError>)]
pub struct BadOneShotGroupCmd;

/// One-shot timer target delivered by `Setup::after(...)`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/AfterFired@1", key = ())]
pub struct AfterFiredState {
    pub count: u64,
    pub last_tag: u64,
}

/// Mounts a child plugin that schedules `Setup::after(delay_ms, ...)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/MountAfterSub@1", key = (), reply = Result<(), CallError>)]
pub struct MountAfterSubCmd {
    pub delay_ms: u64,
    pub tag: u64,
}

/// State-driven interval configuration for named handler timers (`funga_stroma::after`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/SyncInterval@1", key = ())]
pub struct SyncIntervalState {
    pub interval_ms: u64,
    pub seq: u64,
}

/// Observed firings from the named `"sync_tick"` timer chain.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/SyncFired@1", key = ())]
pub struct SyncFiredState {
    pub ticks: u64,
    pub last_seq: u64,
}

/// Updates `SyncIntervalState` so the watcher re-arms `"sync_tick"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/SetSyncInterval@1", key = (), reply = ())]
pub struct SetSyncIntervalCmd {
    pub interval_ms: u64,
    pub seq: u64,
}

/// Cancels the named `"sync_tick"` timer via `funga_stroma::cancel_timer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/CancelSyncTimer@1", key = (), reply = Result<bool, CallError>)]
pub struct CancelSyncTimerCmd;

/// Stages a named timer and returns `Err` to test rollback.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/AbortNamedTimer@1", key = (), reply = Result<(), CallError>)]
pub struct AbortNamedTimerCmd {
    pub delay_ms: u64,
    pub seq: u64,
}

/// Starts a `loop { send; sleep_periodic }` handler so tests can verify it fails visibly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/StartOldLoop@1", key = (), reply = Result<(), CallError>)]
pub struct StartOldLoopCmd {
    pub period_ms: u64,
}

// Scoped sub-plugin named timers (shared by native and module tests)

/// How often each of two sub-plugins' named timers fired. Both arm the same name, `"tick"`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/ScopedTimerFired@1", key = ())]
pub struct ScopedTimerFired {
    pub a: u32,
    pub b: u32,
}

/// Ask both sub-plugins to arm their `"tick"` timer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/ScopedTimerArm@1", key = (), reply = ())]
pub struct ScopedTimerArm;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/ScopedArmSub@1", key = u32, reply = ())]
pub struct ScopedArmSub(pub u8);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/ScopedFired@1", key = (), reply = ())]
pub struct ScopedFired(pub u8);

fn on_scoped_fired(m: In<ScopedFired>, st: &mut ScopedTimerFired) {
    if m.0 == 1 {
        st.a = st.a.saturating_add(1);
    } else {
        st.b = st.b.saturating_add(1);
    }
}

fn on_scoped_arm_sub(m: In<ScopedArmSub>, fire: To<ScopedFired>) -> Result<(), CallError> {
    funga_stroma::after("tick", Duration::from_millis(20), fire, ScopedFired(m.0))
}

fn on_scoped_arm_both(_m: In<ScopedTimerArm>, a: To<ScopedArmSub>, b: To<ScopedArmSub>) -> Reply<()> {
    let _ = a.try_send(ScopedArmSub(1));
    let _ = b.try_send(ScopedArmSub(2));
    Reply(())
}

/// One sub-plugin that arms `"tick"` in its own scope.
pub struct ScopedArmer {
    pub tag: u8,
    pub fire: To<ScopedFired>,
}

impl Plugin for ScopedArmer {
    type Face = To<ScopedArmSub>;
    fn build(self, _key: Key, s: &mut Setup) -> Result<To<ScopedArmSub>, SetupError> {
        let arm = s.private_message::<ScopedArmSub>(u32::from(self.tag));
        s.actor(on_scoped_arm_sub, (arm, self.fire));
        Ok(arm)
    }
}

/// Two sub-plugins in one plugin (or module) arming the same timer name.
/// Both must fire (`a == 1 && b == 1`): the name belongs to its plugin.
pub struct TwoScopedTimers;

pub struct TwoScopedTimersFace {
    pub arm: To<ScopedTimerArm>,
    pub fired: Read<ScopedTimerFired>,
}

impl Plugin for TwoScopedTimers {
    type Face = TwoScopedTimersFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<TwoScopedTimersFace, SetupError> {
        let fired = s.state_with((), ScopedTimerFired::default());
        let fire = s.private_message::<ScopedFired>(());
        s.group(fired).on(fire, on_scoped_fired).finish();
        let a = s.add(ScopedArmer { tag: 1, fire }, "a")?;
        let b = s.add(ScopedArmer { tag: 2, fire }, "b")?;
        let arm = s.message::<ScopedTimerArm>(());
        s.actor(on_scoped_arm_both, (arm, a, b));
        Ok(TwoScopedTimersFace {
            arm,
            fired: fired.read_only(),
        })
    }
}

/// How often each of two sub-plugins' `"tick"` fired when armed from a `Watch<S>` handler.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/ScopedWatchFired@1", key = ())]
pub struct ScopedWatchFired {
    pub a: u32,
    pub b: u32,
}

/// Bump the watched state so both sub-plugins' watch handlers arm `"tick"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/ScopedWatchPoke@1", key = (), reply = ())]
pub struct ScopedWatchPoke;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/ScopedWatchGo@1", key = ())]
pub struct ScopedWatchGo {
    pub n: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/ScopedWatchTick@1", key = (), reply = ())]
pub struct ScopedWatchTick(pub u8);

fn on_scoped_watch_tick(m: In<ScopedWatchTick>, st: &mut ScopedWatchFired) {
    if m.0 == 1 {
        st.a = st.a.saturating_add(1);
    } else {
        st.b = st.b.saturating_add(1);
    }
}

fn on_scoped_watch_poke(_m: In<ScopedWatchPoke>, go: &mut ScopedWatchGo) -> Reply<()> {
    go.n = go.n.saturating_add(1);
    Reply(())
}

fn arm_from_watch(tag: u8, go: &ScopedWatchGo, fire: To<ScopedWatchTick>) {
    if go.n > 0 {
        let _ = funga_stroma::after("tick", Duration::from_millis(20), fire, ScopedWatchTick(tag));
    }
}

fn on_scoped_watch_arm_1(go: Watch<ScopedWatchGo>, fire: To<ScopedWatchTick>) {
    arm_from_watch(1, &go, fire);
}

fn on_scoped_watch_arm_2(go: Watch<ScopedWatchGo>, fire: To<ScopedWatchTick>) {
    arm_from_watch(2, &go, fire);
}

/// One sub-plugin whose `Watch<ScopedWatchGo>` handler arms `"tick"` in its own scope.
pub struct ScopedWatchArmer {
    pub tag: u8,
    pub go: Read<ScopedWatchGo>,
    pub fire: To<ScopedWatchTick>,
}

impl Plugin for ScopedWatchArmer {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), SetupError> {
        if self.tag == 1 {
            s.actor(on_scoped_watch_arm_1, (self.go, self.fire));
        } else {
            s.actor(on_scoped_watch_arm_2, (self.go, self.fire));
        }
        Ok(())
    }
}

/// Two sub-plugins arming the same timer name from `Watch<S>` handlers.
pub struct TwoWatchScopedTimers;

pub struct TwoWatchScopedTimersFace {
    pub poke: To<ScopedWatchPoke>,
    pub fired: Read<ScopedWatchFired>,
}

impl Plugin for TwoWatchScopedTimers {
    type Face = TwoWatchScopedTimersFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<TwoWatchScopedTimersFace, SetupError> {
        let fired = s.state_with((), ScopedWatchFired::default());
        let go = s.private_state_with((), ScopedWatchGo::default());
        let fire = s.private_message::<ScopedWatchTick>(());
        let poke = s.message::<ScopedWatchPoke>(());
        s.group(fired).on(fire, on_scoped_watch_tick).finish();
        s.group(go).on(poke, on_scoped_watch_poke).finish();
        s.add(
            ScopedWatchArmer {
                tag: 1,
                go: go.read_only(),
                fire,
            },
            "a",
        )?;
        s.add(
            ScopedWatchArmer {
                tag: 2,
                go: go.read_only(),
                fire,
            },
            "b",
        )?;
        Ok(TwoWatchScopedTimersFace {
            poke,
            fired: fired.read_only(),
        })
    }
}

/// Every way a plugin arms a named timer, each by two plugins arming `"tick"`.
/// Codes fired are `path * 10 + tag`: 0 build, 1 message handler, 2 group handler,
/// 3 async handler after await, 4 `for_each_in` child build, 5 armed by both then cancelled by 1.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/ArmPathsFired@1", key = ())]
pub struct ArmPathsFired {
    pub fired: Vec<u32>,
}

/// Start the handler-armed paths (1 to 5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/ArmPathsGo@1", key = (), reply = ())]
pub struct ArmPathsGo;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/ArmPathTick@1", key = (), reply = ())]
pub struct ArmPathTick(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/ArmPathRun@1", key = u32, reply = ())]
pub struct ArmPathRun;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/ArmPathCancel@1", key = u32, reply = ())]
pub struct ArmPathCancel(pub u8);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/ArmPathGroup@1", key = u32)]
pub struct ArmPathGroup {
    pub runs: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/ArmPathItem@1", key = u32)]
pub struct ArmPathItem {
    pub on: bool,
}

const ARM_DELAY: Duration = Duration::from_millis(20);

fn arm_tick(fire: To<ArmPathTick>, code: u32) -> Result<(), CallError> {
    funga_stroma::after("tick", ARM_DELAY, fire, ArmPathTick(code))
}

fn on_arm_path_tick(m: In<ArmPathTick>, st: &mut ArmPathsFired) {
    st.fired.push(m.0);
}

fn on_path_msg(_m: In<ArmPathRun>, fire: To<ArmPathTick>, code: Config<u32>) -> Result<(), CallError> {
    arm_tick(fire, *code)
}

fn on_path_group(
    _m: In<ArmPathRun>,
    st: &mut ArmPathGroup,
    fire: To<ArmPathTick>,
    code: Config<u32>,
) -> Result<(), CallError> {
    st.runs = st.runs.saturating_add(1);
    arm_tick(fire, *code)
}

async fn on_path_async(_m: In<ArmPathRun>, fire: To<ArmPathTick>, code: Config<u32>) -> Result<(), CallError> {
    funga_stroma::sleep(Duration::from_millis(1)).await?;
    arm_tick(fire, *code)
}

fn on_path_cancel(m: In<ArmPathCancel>, fire: To<ArmPathTick>, code: Config<u32>) -> Result<(), CallError> {
    if m.0 == 0 {
        arm_tick(fire, *code)
    } else {
        funga_stroma::cancel_timer("tick").map(|_| ())
    }
}

/// One plugin arming `"tick"` by one path.
pub struct PathArmer {
    pub path: u8,
    pub tag: u8,
    pub fire: To<ArmPathTick>,
}

pub enum PathArmerFace {
    Built,
    Run(To<ArmPathRun>),
    Cancel(To<ArmPathCancel>),
}

impl Plugin for PathArmer {
    type Face = PathArmerFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<PathArmerFace, SetupError> {
        let code = u32::from(self.path) * 10 + u32::from(self.tag);
        match self.path {
            0 => {
                arm_tick(self.fire, code).map_err(|e| SetupError::new("PathArmer", e.to_string(), "arm in build"))?;
                Ok(PathArmerFace::Built)
            }
            1 => {
                let run = s.private_message::<ArmPathRun>(code);
                s.actor(on_path_msg, (run, self.fire, code));
                Ok(PathArmerFace::Run(run))
            }
            2 => {
                let run = s.private_message::<ArmPathRun>(code);
                let st = s.private_state_with(code, ArmPathGroup::default());
                s.group(st).on_with(run, on_path_group, (self.fire, code)).finish();
                Ok(PathArmerFace::Run(run))
            }
            3 => {
                let run = s.private_message::<ArmPathRun>(code);
                s.actor(on_path_async, (run, self.fire, code));
                Ok(PathArmerFace::Run(run))
            }
            _ => {
                let c = s.private_message::<ArmPathCancel>(code);
                s.actor(on_path_cancel, (c, self.fire, code));
                Ok(PathArmerFace::Cancel(c))
            }
        }
    }
}

#[derive(Clone)]
struct ArmPathsTargets {
    runs: Vec<To<ArmPathRun>>,
    cancels: Vec<To<ArmPathCancel>>,
}

fn on_arm_paths_go(
    _m: In<ArmPathsGo>,
    items: FamilySlot<ArmPathItem>,
    t: Config<ArmPathsTargets>,
) -> Result<(), CallError> {
    for r in &t.runs {
        r.try_send(ArmPathRun)?;
    }
    for c in &t.cancels {
        c.try_send(ArmPathCancel(0))?;
    }
    if let Some(first) = t.cancels.first() {
        first.try_send(ArmPathCancel(1))?;
    }
    items.put(0, ArmPathItem { on: true })?;
    items.put(1, ArmPathItem { on: true })?;
    items.put(2, ArmPathItem { on: true })?;
    Ok(())
}

pub struct ArmPaths;

pub struct ArmPathsFace {
    pub go: To<ArmPathsGo>,
    pub fired: Read<ArmPathsFired>,
}

impl Plugin for ArmPaths {
    type Face = ArmPathsFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<ArmPathsFace, SetupError> {
        let fired = s.state_with((), ArmPathsFired::default());
        let fire = s.private_message::<ArmPathTick>(());
        s.group(fired).on(fire, on_arm_path_tick).finish();
        let mut targets = ArmPathsTargets {
            runs: Vec::new(),
            cancels: Vec::new(),
        };
        for path in 1..=5u8 {
            if path == 4 {
                continue;
            }
            for tag in 1..=2u8 {
                match s.add(PathArmer { path, tag, fire }, format!("p{path}t{tag}").as_str())? {
                    PathArmerFace::Built => {}
                    PathArmerFace::Run(r) => targets.runs.push(r),
                    PathArmerFace::Cancel(c) => targets.cancels.push(c),
                }
            }
        }
        let items = s.family_slot::<ArmPathItem>(());
        s.for_each_in(items.read_only(), move |k: u32, _item, s| {
            if k == 0 {
                for tag in 1..=2u8 {
                    s.add(PathArmer { path: 0, tag, fire }, format!("p0t{tag}").as_str())?;
                }
                return Ok(());
            }
            arm_tick(fire, 40 + k).map_err(|e| SetupError::new("for_each_in child", e.to_string(), "arm in build"))
        });
        let go = s.message::<ArmPathsGo>(());
        let r_list = targets.runs.clone();
        let c_list = targets.cancels.clone();
        let a_go = s.actor(on_arm_paths_go, (go, items, targets));
        for r in &r_list {
            s.declare_send_target(a_go, r);
        }
        for c in &c_list {
            s.declare_send_target(a_go, c);
        }
        Ok(ArmPathsFace {
            go,
            fired: fired.read_only(),
        })
    }
}

// Module-private messages and handlers

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/PeriodicTick@1", key = (), reply = ())]
struct PeriodicTick;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/AfterTick@1", key = (), reply = ())]
struct AfterTick(u64);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "$module/WatchTrig@1", key = ())]
struct WatchTrig(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/SyncTick@1", key = (), reply = ())]
struct SyncTick(u64);

fn on_set_sync_interval(m: In<SetSyncIntervalCmd>, st: &mut SyncIntervalState) -> Reply<()> {
    st.interval_ms = m.interval_ms;
    st.seq = m.seq;
    Reply(())
}

fn on_sync_interval_watch(iv: Watch<SyncIntervalState>, tick_to: To<SyncTick>) {
    if iv.interval_ms > 0 {
        let _ = funga_stroma::after(
            "sync_tick",
            Duration::from_millis(iv.interval_ms),
            tick_to,
            SyncTick(iv.seq),
        );
    } else {
        let _ = funga_stroma::cancel_timer("sync_tick");
    }
}

fn on_sync_tick(m: In<SyncTick>, st: &mut SyncFiredState, iv: Read<SyncIntervalState>, tick_to: To<SyncTick>) {
    st.ticks = st.ticks.saturating_add(1);
    st.last_seq = m.0;
    if let Ok(Some(cur)) = iv.get()
        && cur.interval_ms > 0
    {
        let _ = funga_stroma::after(
            "sync_tick",
            Duration::from_millis(cur.interval_ms),
            tick_to,
            SyncTick(cur.seq),
        );
    }
}

fn on_cancel_sync_timer(_m: In<CancelSyncTimerCmd>) -> Reply<Result<bool, CallError>> {
    Reply(funga_stroma::cancel_timer("sync_tick"))
}

fn on_abort_named_timer(
    m: In<AbortNamedTimerCmd>,
    tick_to: To<SyncTick>,
) -> Result<Reply<Result<(), CallError>>, CallError> {
    let req = m.into_inner();
    let _ = funga_stroma::after(
        "sync_tick",
        Duration::from_millis(req.delay_ms),
        tick_to,
        SyncTick(req.seq),
    );
    Err(CallError::Failed("deliberate-named-timer-abort".into()))
}

async fn on_old_loop(
    m: In<StartOldLoopCmd>,
    ping: To<PeriodicWorkPing>,
) -> Result<Reply<Result<(), CallError>>, CallError> {
    let period = Duration::from_millis(m.period_ms.max(1));
    let mut i = 1u64;
    loop {
        let _ = ping.try_send(PeriodicWorkPing { tick: 9_000 + i });
        funga_stroma::sleep_periodic(period).await?;
        i = i.saturating_add(1);
    }
}

fn on_after_tick(m: In<AfterTick>, st: &mut AfterFiredState) {
    st.count = st.count.saturating_add(1);
    st.last_tag = m.0;
}

struct AfterSubPlugin {
    delay_ms: u64,
    tag: u64,
    target: To<AfterTick>,
}

impl Plugin for AfterSubPlugin {
    type Face = ();
    fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
        s.after(Duration::from_millis(self.delay_ms), self.target, AfterTick(self.tag))?;
        Ok(())
    }
}

fn on_mount_after_sub(
    m: In<MountAfterSubCmd>,
    target: To<AfterTick>,
    mut mounted: Local<Vec<PluginHandle>>,
    ctx: Ctx,
) -> Reply<Result<(), CallError>> {
    let req = m.into_inner();
    match ctx.mount(
        AfterSubPlugin {
            delay_ms: req.delay_ms,
            tag: req.tag,
            target,
        },
        format!("after-{}", req.tag),
    ) {
        Ok((h, ())) => {
            mounted.push(h);
            Reply(Ok(()))
        }
        Err(e) => Reply(Err(CallError::Failed(e.to_string()))),
    }
}

async fn on_bad_oneshot_group(
    _m: In<BadOneShotGroupCmd>,
    st: &mut PeriodicWorkState,
) -> Result<Reply<Result<(), CallError>>, CallError> {
    st.ticks = st.ticks.saturating_add(555);
    match funga_stroma::sleep(Duration::from_millis(50)).await {
        Ok(()) => Ok(Reply(Ok(()))),
        Err(e) => Err(e),
    }
}

fn on_periodic_tick(
    _m: In<PeriodicTick>,
    st: &mut PeriodicWorkState,
    fam: FamilySlot<PeriodicWorkItem>,
    ev: Emit<PeriodicWorkEv>,
    ping: To<PeriodicWorkPing>,
) {
    st.ticks = st.ticks.saturating_add(1);
    let n = st.ticks;
    let _ = fam.put(format!("t{n}"), PeriodicWorkItem { tick: n });
    let _ = ev.emit(PeriodicWorkEv { tick: n });
    let _ = ping.try_send(PeriodicWorkPing { tick: n });
}

async fn on_bad_group_loop(
    _m: In<BadGroupLoopCmd>,
    st: &mut PeriodicWorkState,
) -> Result<Reply<Result<(), CallError>>, CallError> {
    st.ticks = st.ticks.saturating_add(999);
    match funga_stroma::sleep_periodic(Duration::from_millis(50)).await {
        Ok(()) => Ok(Reply(Ok(()))),
        Err(e) => Err(e),
    }
}

async fn on_bad_msg_loop(
    _m: In<BadMsgLoopCmd>,
    fam: FamilySlot<BadLoopItem>,
    ping: To<PeriodicWorkPing>,
) -> Result<Reply<Result<(), CallError>>, CallError> {
    let _ = fam.put("uncommitted".to_string(), BadLoopItem { tick: 777 });
    let _ = ping.try_send(PeriodicWorkPing { tick: 777 });
    match funga_stroma::sleep_periodic(Duration::from_millis(50)).await {
        Ok(()) => Ok(Reply(Ok(()))),
        Err(e) => Err(e),
    }
}

fn on_trigger_bad_watch(m: In<TriggerBadWatchCmd>, st: &mut WatchTrig) -> Reply<()> {
    st.0 = m.0;
    Reply(())
}

async fn on_bad_watch_loop(
    trig: Watch<WatchTrig>,
    ev: Emit<PeriodicWorkEv>,
    ping: To<PeriodicWorkPing>,
) -> Result<(), CallError> {
    if trig.0 == 0 {
        return Ok(());
    }
    let _ = ping.try_send(PeriodicWorkPing { tick: 888 });
    let _ = ev.emit(PeriodicWorkEv { tick: 888 });
    funga_stroma::sleep_periodic(Duration::from_millis(50)).await?;
    Ok(())
}

#[funga_stroma::module(
    "timers",
    memory_soft = 8388608,
    opt_clock,
    exports = [
        PeriodicWorkState,
        PeriodicWorkEv,
        AfterFiredState,
        MountAfterSubCmd,
        SyncIntervalState,
        SyncFiredState,
        SetSyncIntervalCmd,
        CancelSyncTimerCmd,
        AbortNamedTimerCmd,
        StartOldLoopCmd,
        BadMsgLoopCmd,
        BadGroupLoopCmd,
        BadOneShotGroupCmd,
        TriggerBadWatchCmd,
        ScopedTimerFired,
        ScopedTimerArm,
        ScopedWatchFired,
        ScopedWatchPoke,
        ArmPathsFired,
        ArmPathsGo,
    ],
    export_dynamic = [PeriodicWorkItem, BadLoopItem],
    needs = [opt_call(PeriodicWorkPing)],
)]
fn entry(s: &mut Setup) {
    let work_st = s.state_with((), PeriodicWorkState::default());
    let work_fam = s.family_slot::<PeriodicWorkItem>(());
    let work_ev = s.event::<PeriodicWorkEv>(());
    let ping = s.import_message::<PeriodicWorkPing>(());
    let tick = s.private_message::<PeriodicTick>(());
    let bad_group_cmd = s.message::<BadGroupLoopCmd>(());
    let bad_oneshot_group_cmd = s.message::<BadOneShotGroupCmd>(());

    s.group(work_st)
        .on_with(tick, on_periodic_tick, (work_fam, work_ev, ping))
        .on(bad_group_cmd, on_bad_group_loop)
        .on(bad_oneshot_group_cmd, on_bad_oneshot_group)
        .finish();

    s.every(Duration::from_millis(50), tick, PeriodicTick);

    let after_st = s.state_with((), AfterFiredState::default());
    let after_tick = s.private_message::<AfterTick>(());
    s.group(after_st).on(after_tick, on_after_tick).finish();
    let mount_after_cmd = s.message::<MountAfterSubCmd>(());
    s.actor(
        on_mount_after_sub,
        (mount_after_cmd, after_tick, local_with(Vec::<PluginHandle>::new)),
    );

    let sync_iv = s.state_with((), SyncIntervalState::default());
    let set_iv_cmd = s.message::<SetSyncIntervalCmd>(());
    s.group(sync_iv).on(set_iv_cmd, on_set_sync_interval).finish();

    let sync_fired = s.state_with((), SyncFiredState::default());
    let sync_tick = s.private_message::<SyncTick>(());
    s.group(sync_fired)
        .on_with(sync_tick, on_sync_tick, (sync_iv.read_only(), sync_tick))
        .finish();
    s.actor(on_sync_interval_watch, (sync_iv.read_only(), sync_tick));

    let cancel_sync_cmd = s.message::<CancelSyncTimerCmd>(());
    s.actor(on_cancel_sync_timer, cancel_sync_cmd);
    let abort_named_cmd = s.message::<AbortNamedTimerCmd>(());
    s.actor(on_abort_named_timer, (abort_named_cmd, sync_tick));

    let old_loop_cmd = s.message::<StartOldLoopCmd>(());
    s.actor(on_old_loop, (old_loop_cmd, ping));

    let bad_fam = s.family_slot::<BadLoopItem>(());
    let bad_msg_cmd = s.message::<BadMsgLoopCmd>(());
    s.actor(on_bad_msg_loop, (bad_msg_cmd, bad_fam, ping));

    let watch_trig = s.private_state_with((), WatchTrig(0));
    let trig_cmd = s.message::<TriggerBadWatchCmd>(());
    s.group(watch_trig).on(trig_cmd, on_trigger_bad_watch).finish();
    s.actor(on_bad_watch_loop, (watch_trig.read_only(), work_ev, ping));

    // Two sub-plugins arming the same named timer in one module.
    if let Err(e) = s.add(TwoScopedTimers, "scoped") {
        funga_stroma::log(&format!("TwoScopedTimers failed to build: {e:?}"));
    }
    if let Err(e) = s.add(TwoWatchScopedTimers, "watch-scoped") {
        funga_stroma::log(&format!("TwoWatchScopedTimers failed to build: {e:?}"));
    }
    if let Err(e) = s.add(ArmPaths, "arm-paths") {
        funga_stroma::log(&format!("ArmPaths failed to build: {e:?}"));
    }
}
