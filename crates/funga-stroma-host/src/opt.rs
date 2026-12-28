//! Runtime host configuration options.
//!
//! Options are set explicitly rather than read from environment variables.
use std::sync::OnceLock;

#[derive(Debug, Clone, Default)]
pub struct Opt {
    #[cfg(not(target_arch = "wasm32"))]
    pub spin_ns: u64,
    #[cfg(not(target_arch = "wasm32"))]
    pub handoff: bool,
    pub malloc: bool,
    pub hostpath: bool,
    pub nameidx: bool,
    #[cfg(not(target_arch = "wasm32"))]
    pub fiberpool: bool,
}

pub fn get() -> &'static Opt {
    static O: OnceLock<Opt> = OnceLock::new();
    O.get_or_init(Opt::default)
}

/// Apply process-wide settings (allocator). Called once by the host at start.
pub fn apply_process() {
    let o = get();
    if o.hostpath {
        let _ = tsc_scale();
    }
    if o.malloc {
        // glibc: never return freed memory to the OS between messages, never use a fresh mmap per
        // large buffer; transient buffers then reuse warm pages instead of faulting in new ones.
        #[cfg(target_os = "linux")]
        unsafe {
            libc::mallopt(libc::M_MMAP_THRESHOLD, 256 << 20);
            libc::mallopt(libc::M_TRIM_THRESHOLD, 1 << 30);
        }
    }
}

/// Wall clock for per-call CPU accounting, in ns.
#[cfg(not(target_arch = "wasm32"))]
#[inline]
pub fn clock_ns() -> u64 {
    if get().hostpath {
        #[cfg(target_arch = "x86_64")]
        {
            let (base, mul) = tsc_scale();
            let t = unsafe { core::arch::x86_64::_rdtsc() };
            return ((t.wrapping_sub(base) as u128 * mul as u128) >> 32) as u64;
        }
    }
    static B: OnceLock<std::time::Instant> = OnceLock::new();
    B.get_or_init(std::time::Instant::now).elapsed().as_nanos() as u64
}

#[cfg(all(target_arch = "x86_64", not(target_arch = "wasm32")))]
fn tsc_scale() -> (u64, u64) {
    static S: OnceLock<(u64, u64)> = OnceLock::new();
    *S.get_or_init(|| {
        let i0 = std::time::Instant::now();
        let t0 = unsafe { core::arch::x86_64::_rdtsc() };
        while i0.elapsed() < std::time::Duration::from_millis(5) {
            std::hint::spin_loop();
        }
        let ns = i0.elapsed().as_nanos() as u64;
        let t1 = unsafe { core::arch::x86_64::_rdtsc() };
        (
            t0,
            ((ns as u128) << 32).checked_div((t1 - t0) as u128).unwrap_or(1 << 32) as u64,
        )
    })
}

#[cfg(not(all(target_arch = "x86_64", not(target_arch = "wasm32"))))]
fn tsc_scale() -> (u64, u64) {
    (0, 1 << 32)
}

/// Spin up to `spin_ns` waiting for `ready()`; true if it became ready.
#[cfg(not(target_arch = "wasm32"))]
#[inline]
pub fn spin_until(spin_ns: u64, ready: impl Fn() -> bool) -> bool {
    if spin_ns == 0 {
        return ready();
    }
    let t0 = std::time::Instant::now();
    let mut i = 0u32;
    loop {
        if ready() {
            return true;
        }
        std::hint::spin_loop();
        i = i.wrapping_add(1);
        if i.is_multiple_of(64) && t0.elapsed().as_nanos() as u64 >= spin_ns {
            return ready();
        }
    }
}
