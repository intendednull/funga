//! In a module, the check that a state comes back as it was written (natively and on the host: `funga_stroma_core::state_check`, where the
//! reasons are). The host sees only the bytes a module writes, so the module does it itself, in a debug build: a release build must
//! not carry the code for it, and cannot know whether it runs on a stepped runtime. It says so in the log, once for a kind.
#[cfg(debug_assertions)]
mod on {
    use crate::codec::{Codec, StateKind};
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    /// As natively.
    const FIRST_COMMITS: u32 = 200;

    thread_local! {
        /// How often each kind was checked, and whether it was found at fault.
        static SEEN: RefCell<BTreeMap<&'static str, (u32, bool)>> = const { RefCell::new(BTreeMap::new()) };
    }

    /// Why `value` is another after it was written out and read back (as `back` in `funga_stroma_core::state_check`).
    fn difference<S: StateKind + Codec>(value: &S) -> Option<String> {
        let bytes = value.to_bytes();
        let read = match S::from_bytes(&bytes) {
            Ok(v) => v,
            Err(e) => return Some(format!("cannot be read back from what was written ({})", e.0)),
        };
        match value.same_as(&read) {
            Some(true) => None,
            Some(false) if value.same_as(value) == Some(true) => {
                Some("comes back different after it is written out and read back".into())
            }
            _ => (read.to_bytes() != bytes).then(|| "is written out differently after it is read back".into()),
        }
    }

    pub(crate) fn check_state<S: StateKind + Codec>(value: &S) {
        let go = SEEN.with(|s| {
            let mut s = s.borrow_mut();
            let e = s.entry(S::NAME).or_default();
            e.0 = e.0.saturating_add(1);
            e.0 <= FIRST_COMMITS && !e.1
        });
        if go && let Some(why) = difference(value) {
            SEEN.with(|s| s.borrow_mut().entry(S::NAME).or_default().1 = true);
            crate::guest_rt::log_str(&format!(
                "state `{}` {why}. Every handler gets its state that way, so what the codec leaves out is lost: encode every field, and let a \
                 state hold plain data only",
                S::NAME
            ));
        }
    }
}
#[cfg(debug_assertions)]
pub(crate) use on::check_state;

#[cfg(not(debug_assertions))]
#[inline(always)]
pub(crate) fn check_state<S: crate::codec::StateKind + crate::codec::Codec>(_: &S) {}
