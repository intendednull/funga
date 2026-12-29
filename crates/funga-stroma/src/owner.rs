use crate::native_rt::{NativeParamReg, NativeWatchEntry};
use crate::params::{NotLocal, RunInput, StagedLookup, StateTrigger};
use crate::{BundleField, FamilyRead, HandlerErr, OwnerId, Param, ParamMeta, ParamWire, Read, StateKind};
use funga_stroma_core::system::{resolve_family_handle, resolve_follow_handle, resolve_sys};
use funga_stroma_core::{FamilyHandleId, HandleId};
use parking_lot::Mutex;
use std::sync::Arc;

/// Run once with the current owner, then when the owner changes. Wire a [`Read`] or a [`FamilyRead`].
/// An owner appears when setup succeeds, even for an empty state or family. [`None`] means there
/// is no owner. As with a value watch, several changes can come together. If an owner is replaced
/// before the handler runs, it sees the new [`OwnerId`] and may never see the gap.
///
/// In an `Inputs` bundle, use `state.into()` or `family.into()` for the wiring field.
/// Available to plugins of the host. A module keeps its identity across a swap or a restart in place.
///
/// ```
/// use funga_stroma::{Read, Setup, State, WatchOwner};
///
/// #[derive(Clone, PartialEq, State)]
/// #[state(name = "example/Total@1", key = ())]
/// struct Total(u64);
///
/// fn changed(WatchOwner(owner): WatchOwner) {
///     println!("owner = {owner:?}");
/// }
///
/// fn watch(s: &mut Setup, total: Read<Total>) {
///     s.actor(changed, total);
/// }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatchOwner(pub Option<OwnerId>);

impl WatchOwner {
    /// The current owner, if there is one.
    pub fn value(&self) -> Option<OwnerId> {
        self.0
    }
}

#[derive(Clone, Copy)]
pub enum Source {
    State(HandleId),
    Family(FamilyHandleId),
}

impl Source {
    pub(crate) fn owner(self) -> Option<OwnerId> {
        match self {
            Self::State(id) => {
                let (sys, core) = resolve_follow_handle(id).ok()?;
                sys.check_current_perm_slot(&core, "read").ok()?;
                let owner = *core.owner.lock();
                sys.owner_ready(owner, core.id).then_some(OwnerId(core.id))
            }
            Self::Family(id) => {
                let (sys, fam) = resolve_family_handle(id).ok()?;
                sys.check_current_perm_family(&fam, "read").ok()?;
                let owner = (*fam.owner_scope.lock())?;
                sys.owner_ready(owner, fam.id).then_some(OwnerId(owner))
            }
        }
    }
}

impl<S: StateKind> From<Read<S>> for Source {
    fn from(state: Read<S>) -> Self {
        Self::State(state.id)
    }
}

impl<S: StateKind> From<FamilyRead<S>> for Source {
    fn from(family: FamilyRead<S>) -> Self {
        Self::Family(family.id)
    }
}

impl BundleField for WatchOwner {
    type FieldMode = StateTrigger;
    type FieldWiring = Source;

    fn field_to_wiring(source: Source) -> Source {
        source
    }
}

impl<S: StateKind> ParamWire<WatchOwner> for Read<S> {
    fn into_param_wiring(self) -> Source {
        self.into()
    }
}

impl<S: StateKind> ParamWire<WatchOwner> for FamilyRead<S> {
    fn into_param_wiring(self) -> Source {
        self.into()
    }
}

/// A handler can watch several owners. The first signal can run it with all the new
/// owners before the other signals arrive. Remember what it received on that run.
pub struct Observation {
    source: Source,
    seen: Arc<Mutex<Seen>>,
}

#[derive(Default)]
struct Seen {
    value: Option<WatchOwner>,
    version: u64,
}

impl Param for WatchOwner {
    type Mode = StateTrigger;
    type LocalTag = NotLocal;
    type Wiring = Source;
    type State = Observation;

    // There is no state dependency or module input for the owner itself.
    const META_COUNT: u32 = 0;

    fn init(source: Source, _: &mut Vec<ParamMeta>) -> Observation {
        Observation {
            source,
            seen: Arc::default(),
        }
    }

    fn fetch(st: &mut Observation, _: &mut RunInput, _: &dyn StagedLookup) -> Result<Self, HandlerErr> {
        let current = Self(st.source.owner());
        st.seen.lock().value = Some(current);
        Ok(current)
    }

    fn register_native(st: &Observation, reg: &mut NativeParamReg) {
        let source = st.source;
        let seen = st.seen.clone();
        let subscription = match source {
            Source::State(id) => resolve_sys(id.sys)
                .and_then(|sys| sys.watch_state_owner(id.slot))
                .map(|n| (id.slot, n)),
            Source::Family(id) => resolve_sys(id.sys)
                .and_then(|sys| sys.watch_family_owner(id.fam))
                .map(|n| (id.fam, n)),
        };
        let (id, notify) = match subscription {
            Ok(pair) => pair,
            Err(e) => return reg.add_error("owner", e),
        };
        reg.watches.push(NativeWatchEntry {
            // A handler can watch both the value and its owner. Bit 63 is for family contents.
            slot_id: (1 << 62) | id,
            core: None,
            notify,
            version_fn: Box::new(move || {
                let current = Self(source.owner());
                let mut seen = seen.lock();
                if seen.value != Some(current) {
                    seen.value = Some(current);
                    seen.version += 1;
                }
                Some(seen.version)
            }),
            rebirth: None,
            rebind_fn: None,
        });
    }
}
