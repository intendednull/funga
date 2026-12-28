//! A module that does as it is told: nothing, crash, or spin forever. Its names are instance-scoped
//! so a test can load it more than once.
use funga_stroma::{In, Message, Reply, Setup, State};

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Do@1", key = (), reply = u64)]
pub enum Do {
    /// Return how many commands it has received.
    Nothing,
    Crash,
    Spin,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Told@1", key = ())]
pub struct Told(pub u64);

fn on_do(m: In<Do>, st: &mut Told) -> Reply<u64> {
    st.0 += 1;
    match m.into_inner() {
        Do::Nothing => {}
        Do::Crash => {
            #[cfg(target_arch = "wasm32")]
            core::arch::wasm32::unreachable();
        }
        Do::Spin => loop {
            std::hint::black_box(());
        },
    }
    Reply(st.0)
}

#[funga_stroma::module(name = "worker", memory_soft = 16_777_216, memory_strict = false, export_open = [Do, Told])]
fn entry(s: &mut Setup) {
    let (ask, told) = (s.message::<Do>(()), s.state_with((), Told::default()));
    s.group(told).on(ask, on_do);
}
