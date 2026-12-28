//! Negative test module: declares `OptFeedState` and `OptFamRow` as optional (`opt_read`),
//! then binds one of required `Watch<OptFeedState>`, `Dep<OptFeedState>`, or
//! `WatchFamily<OptFamRow>` based on the loaded instance name so each setup refusal is verified.

use funga_stroma::{Dep, In, Message, Out, Setup, State, Watch, WatchFamily};
use test_perm_types::{OptFamRow, OptFeedState};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/BadOut@1", key = ())]
pub struct BadOut(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "$module/BadTrig@1", key = (), reply = ())]
struct BadTrig;

fn bad_watch_only(w: Watch<OptFeedState>) -> Out<BadOut> {
    Out(BadOut(w.0))
}

fn bad_dep_only(_m: In<BadTrig>, d: Dep<OptFeedState>) -> Out<BadOut> {
    Out(BadOut(d.0))
}

async fn bad_watch_family_only(f: WatchFamily<OptFamRow>) -> Out<BadOut> {
    Out(BadOut(f.len().await as u64))
}

#[funga_stroma::module(
    name = "bad-opt",
    exports = [BadOut],
    needs = [
        opt_read(OptFeedState),
        opt_read(OptFamRow),
    ],
)]
fn entry(s: &mut Setup) {
    #[cfg(target_arch = "wasm32")]
    let inst_name = funga_stroma::module_name();
    #[cfg(not(target_arch = "wasm32"))]
    let inst_name = String::new();

    let out = s.state::<BadOut>(());
    if inst_name.contains("dep") {
        let trig = s.private_message::<BadTrig>(());
        let st = s.import_state::<OptFeedState>(());
        s.actor_to(bad_dep_only, (trig, st), out);
    } else if inst_name.contains("fam") {
        let fam = s.import_family::<OptFamRow>();
        s.actor_to(bad_watch_family_only, fam, out);
    } else {
        let st = s.import_state::<OptFeedState>(());
        s.actor_to(bad_watch_only, st, out);
    }
}
