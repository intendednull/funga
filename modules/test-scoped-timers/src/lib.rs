//! Plugins and WebAssembly test module exercising per-plugin named timer scoping across every
//! arming path (build, message handler, group handler, async handler after await, `Watch<S>` pass
//! node, `for_each_in` child build, and cancellation).
use funga_stroma::{
    CallError, Config, FamilySlot, In, Key, Message, Plugin, Read, Reply, Setup, SetupError, State, To, Watch,
};
use std::time::Duration;

/// How often each of two sub-plugins' named timers fired when both arm `"tick"`.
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
    let _ = a.send(ScopedArmSub(1));
    let _ = b.send(ScopedArmSub(2));
    Reply(())
}

/// One sub-plugin arming the named timer `"tick"` in its own scope.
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

/// Two sub-plugins in one parent arming the same timer name `"tick"`.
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

/// Two sub-plugins arming `"tick"` from `Watch<S>` pass-node handlers.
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

/// Codes fired across every arming path (`path * 10 + tag`), each by two plugins arming `"tick"`.
/// Expected set natively and in a module: `[1, 2, 11, 12, 21, 22, 31, 32, 41, 42, 52]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/ArmPathsFired@1", key = ())]
pub struct ArmPathsFired {
    pub fired: Vec<u32>,
}

/// Start all handler-armed paths (1 through 5).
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
        r.send(ArmPathRun)?;
    }
    for c in &t.cancels {
        c.send(ArmPathCancel(0))?;
    }
    if let Some(first) = t.cancels.first() {
        first.send(ArmPathCancel(1))?;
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

#[funga_stroma::module(
    "scoped-timers",
    memory_soft = 8388608,
    opt_clock,
    exports = [
        ScopedTimerFired,
        ScopedTimerArm,
        ScopedWatchFired,
        ScopedWatchPoke,
        ArmPathsFired,
        ArmPathsGo,
    ],
)]
fn entry(s: &mut Setup) {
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
