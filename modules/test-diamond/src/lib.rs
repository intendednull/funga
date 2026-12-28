//! WebAssembly test module exercising the in-module pass:
//! - Multi-stage diamond (`X -> A -> A2`, `X -> B`, `(A2, B) -> Join`) runs `Join` once per input
//!   with matching `(A2, B)` pairs.
//! - Explicit non-data ordering `s.chain((step1, step2, step3))` registered in reverse order.
//! - Negative control (`s.without_pass()`) observes mismatched pairs and extra runs.
use funga_stroma::{In, Key, Local, Message, Out, Plugin, Reply, Setup, SetupError, State, Watch, local_default};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "dia/X@1")]
pub struct ValX(pub u32);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "dia/A@1")]
pub struct ValA(pub u32);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "dia/A2@1")]
pub struct ValA2(pub u32);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "dia/B@1")]
pub struct ValB(pub u32);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, State)]
#[state(name = "dia/Join@1")]
pub struct JoinOut {
    pub a2: u32,
    pub b: u32,
    pub runs: u32,
    pub mismatches: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "dia/SetX@1", reply = u32)]
pub struct SetX(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "dia/GetChain@1", key = (), reply = Vec<u32>)]
pub struct GetChain;

fn set_x(m: In<SetX>) -> (Out<ValX>, Reply<u32>) {
    (Out(ValX(m.0)), Reply(m.0))
}

fn stage_a(x: Watch<ValX>) -> Out<ValA> {
    ValA(x.0 * 10)
}

fn stage_a2(a: Watch<ValA>) -> Out<ValA2> {
    ValA2(a.0 + 1)
}

fn stage_b(x: Watch<ValX>) -> Out<ValB> {
    ValB(x.0 * 10 + 1)
}

#[derive(Default)]
struct JoinStats {
    runs: u32,
    mismatches: u32,
}

fn stage_join(a2: Watch<ValA2>, b: Watch<ValB>, mut st: Local<JoinStats>) -> Out<JoinOut> {
    st.runs += 1;
    if a2.0 != b.0 {
        st.mismatches += 1;
    }
    JoinOut {
        a2: a2.0,
        b: b.0,
        runs: st.runs,
        mismatches: st.mismatches,
    }
}

struct DiamondPlugin {
    with_pass: bool,
    chain_log: Option<Arc<Mutex<Vec<u32>>>>,
}

impl Plugin for DiamondPlugin {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), SetupError> {
        if !self.with_pass {
            s.without_pass();
        }
        let set = s.message::<SetX>(&key);
        let x = s.state::<ValX>(&key);
        let a = s.state::<ValA>(&key);
        let a2 = s.state::<ValA2>(&key);
        let b = s.state::<ValB>(&key);
        let join = s.state::<JoinOut>(&key);

        // Register in scrambled order to verify topological sorting.
        s.actor_to(stage_join, (a2, b, local_default::<JoinStats>()), join);
        s.actor_to(stage_a2, (a,), a2);
        s.actor_to(stage_b, (x,), b);
        s.actor_to(stage_a, (x,), a);
        s.actor_to(set_x, (set,), x);

        if let Some(log) = self.chain_log {
            let l1 = log.clone();
            let l2 = log.clone();
            let l3 = log;
            // Register step 3, step 2, step 1 in reverse order, then order them with `s.chain`.
            let r3 = s.actor(
                move |_x: Watch<ValX>| {
                    l3.lock().unwrap_or_else(|e| e.into_inner()).push(3);
                },
                (x,),
            );
            let r2 = s.actor(
                move |_x: Watch<ValX>| {
                    l2.lock().unwrap_or_else(|e| e.into_inner()).push(2);
                },
                (x,),
            );
            let r1 = s.actor(
                move |_x: Watch<ValX>| {
                    l1.lock().unwrap_or_else(|e| e.into_inner()).push(1);
                },
                (x,),
            );
            s.chain((r1, r2, r3));
        }
        Ok(())
    }
}

#[funga_stroma::module(
    "dia",
    export_open = [SetX, ValX, ValA, ValA2, ValB, JoinOut, GetChain],
)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    let chain_log = Arc::new(Mutex::new(Vec::<u32>::new()));
    s.add(
        DiamondPlugin {
            with_pass: true,
            chain_log: Some(chain_log.clone()),
        },
        "pass",
    )?;
    s.add(
        DiamondPlugin {
            with_pass: false,
            chain_log: None,
        },
        "nopass",
    )?;

    let get_chain = s.message::<GetChain>(());
    s.actor(
        move |_req: In<GetChain>| -> Reply<Vec<u32>> {
            Reply(chain_log.lock().unwrap_or_else(|e| e.into_inner()).clone())
        },
        (get_chain,),
    );
    Ok(())
}
