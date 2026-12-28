//! Opt-in lockstep helper on top of the core. The core stamps every derived value with the
//! cause of the trigger that produced it (root input slot + version). This helper watches two
//! derived states and publishes a combined value only when both come from the same cause, so a
//! reader never sees a pair that never existed. Without stamping it falls back to "both present".
use super::*;
use crate::chan::state::{CellHold, Snapshot};
use crate::kind::StateKind;
use crate::slot::{CellOf, StateRef};

pub struct LockState<A: StateKind, B: StateKind>
where
    CellOf<A>: CellHold<A>,
    CellOf<B>: CellHold<B>,
{
    pub a: Option<Snapshot<A>>,
    pub b: Option<Snapshot<B>>,
    pub published: u64,
    pub held_back: u64,
}

fn try_pub<A: StateKind, B: StateKind, P: StateKind>(
    s: &mut LockState<A, B>,
    out: &Out<'_, P>,
    make: fn(&A, &B) -> P,
    fallback: bool,
) where
    CellOf<A>: CellHold<A>,
    CellOf<B>: CellHold<B>,
{
    let (Some(a), Some(b)) = (&s.a, &s.b) else { return };
    let same = match (a.meta.cause, b.meta.cause) {
        (Some(x), Some(y)) => x == y,
        _ => fallback,
    };
    if same {
        out.publish(make(a, b));
        s.published += 1;
    } else {
        s.held_back += 1;
    }
}

/// Spawn the helper: `a` and `b` in, `make(a, b)` published to `out` only for matching causes.
/// `fallback`: when values carry no cause (stamping off), publish whenever both are present.
pub fn lockstep<A, B, P>(
    sys: &crate::System,
    name: &str,
    a: StateRef<A>,
    b: StateRef<B>,
    out: StateRef<P>,
    make: fn(&A, &B) -> P,
    fallback: bool,
) -> Result<ActorHandle, String>
where
    A: StateKind,
    B: StateKind,
    P: StateKind,
    CellOf<A>: CellHold<A>,
    CellOf<B>: CellHold<B>,
{
    let on_a = move |s: &mut LockState<A, B>, x: In<A>, o: Out<P>| {
        s.a = Some(x.into_inner());
        try_pub(s, &o, make, fallback);
    };
    let on_b = move |s: &mut LockState<A, B>, x: In<B>, o: Out<P>| {
        s.b = Some(x.into_inner());
        try_pub(s, &o, make, fallback);
    };
    sys.actor(name)
        .group(|| LockState {
            a: None,
            b: None,
            published: 0,
            held_back: 0,
        })
        .on(on_a, (a, out.clone()))
        .on(on_b, (b, out))
        .spawn()
}
