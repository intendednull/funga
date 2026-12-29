//! Host clock abstractions, transition curves, and stepped animation loops.
//!
//! Pure `wasm32`-clean core logic; tests hand in a [`ManualClock`] so two hosts given the same
//! pointer and time produce identical frames, and idle hosts arm zero timers and draw zero frames.

use crate::color::Color;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Host frame-rate cap minimum step in milliseconds (~30 fps).
#[cfg_attr(not(feature = "host"), allow(dead_code))]
pub(crate) const MOTION_MIN_FRAME_MS: u64 = 33;

/// Property animated when its declarative value changes between frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TransitionProperty {
    Opacity,
    Bg,
    Color,
    Width,
    Height,
    OffsetX,
    OffsetY,
}

impl TransitionProperty {
    pub(crate) fn to_tag(self) -> u8 {
        match self {
            Self::Opacity => 0,
            Self::Bg => 1,
            Self::Color => 2,
            Self::Width => 3,
            Self::Height => 4,
            Self::OffsetX => 5,
            Self::OffsetY => 6,
        }
    }

    pub(crate) fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            0 => Some(Self::Opacity),
            1 => Some(Self::Bg),
            2 => Some(Self::Color),
            3 => Some(Self::Width),
            4 => Some(Self::Height),
            5 => Some(Self::OffsetX),
            6 => Some(Self::OffsetY),
            _ => None,
        }
    }
}

/// Interpolation easing curve for transitions (CSS Transitions standard curves).
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
pub enum EasingCurve {
    #[default]
    Linear,
    Ease,
    EaseIn,
    EaseOut,
    EaseInOut,
    CubicBezier(f32, f32, f32, f32),
    Steps(u16),
}

#[inline]
fn clean_unit(v: f32, default: f32) -> f32 {
    if v.is_finite() { v.clamp(0.0, 1.0) } else { default }
}

impl EasingCurve {
    pub fn evaluate(self, raw_t: f32) -> f32 {
        let t = clean_unit(raw_t, 0.0);
        match self {
            Self::Linear => t,
            Self::Ease => cubic_bezier_y(0.25, 0.1, 0.25, 1.0, t),
            Self::EaseIn => cubic_bezier_y(0.42, 0.0, 1.0, 1.0, t),
            Self::EaseOut => cubic_bezier_y(0.0, 0.0, 0.58, 1.0, t),
            Self::EaseInOut => cubic_bezier_y(0.42, 0.0, 0.58, 1.0, t),
            Self::CubicBezier(x1, y1, x2, y2) => cubic_bezier_y(x1, y1, x2, y2, t),
            Self::Steps(n) => {
                let steps = n.max(1) as f32;
                if t >= 1.0 { 1.0 } else { (t * steps).floor() / steps }
            }
        }
    }
}

fn sample_cubic(a: f32, b: f32, u: f32) -> f32 {
    let inv = 1.0 - u;
    3.0 * inv * inv * u * a + 3.0 * inv * u * u * b + u * u * u
}

/// Solve unit cubic-bezier `y(x)` for `x in [0, 1]` using 10 binary-search iterations.
pub(crate) fn cubic_bezier_y(x1: f32, y1: f32, x2: f32, y2: f32, x: f32) -> f32 {
    let target = clean_unit(x, 0.0);
    let cx1 = clean_unit(x1, 0.0);
    let cx2 = clean_unit(x2, 1.0);
    let cy1 = if y1.is_finite() { y1 } else { 0.0 };
    let cy2 = if y2.is_finite() { y2 } else { 1.0 };
    let mut lo = 0.0_f32;
    let mut hi = 1.0_f32;
    let mut u = target;
    for _ in 0..10 {
        u = 0.5 * (lo + hi);
        let sx = sample_cubic(cx1, cx2, u);
        if sx < target {
            lo = u;
        } else {
            hi = u;
        }
    }
    sample_cubic(cy1, cy2, u)
}

/// Linearly interpolate two sRGB colors at eased factor `t in [0, 1]`.
#[cfg_attr(not(feature = "host"), allow(dead_code))]
pub(crate) fn lerp_color(a: Color, b: Color, t: f32) -> Color {
    let k = clean_unit(t, 0.0);
    let mix = |u: u8, v: u8| -> u8 {
        let f = f32::from(u) + (f32::from(v) - f32::from(u)) * k;
        f.round().clamp(0.0, 255.0) as u8
    };
    Color::rgba(mix(a.r, b.r), mix(a.g, b.g), mix(a.b, b.b), mix(a.a, b.a))
}

/// Linearly interpolate two scalars at eased factor `t in [0, 1]`.
#[cfg_attr(not(feature = "host"), allow(dead_code))]
pub(crate) fn lerp_f32(a: f32, b: f32, t: f32) -> f32 {
    a + (b - a) * clean_unit(t, 0.0)
}

/// Compute discrete step index and next wake timestamp (at the next step boundary, or at least
/// [`MOTION_MIN_FRAME_MS`] after `now_ms`) for a globally phase-synced stepped loop
/// (`now_ms % period_ms`).
#[cfg_attr(not(feature = "host"), allow(dead_code))]
pub(crate) fn stepped_loop_phase(now_ms: u64, period_ms: u32, steps: u16) -> (u16, u64) {
    let period = u64::from(period_ms.max(1));
    let n_steps = u64::from(steps.max(1));
    let cycle_start = (now_ms / period).saturating_mul(period);
    let elapsed = now_ms.saturating_sub(cycle_start);
    let step_idx = ((elapsed.saturating_mul(n_steps)) / period).min(n_steps.saturating_sub(1));
    let next_step = step_idx.saturating_add(1);
    let next_offset = next_step
        .saturating_mul(period)
        .saturating_add(n_steps.saturating_sub(1))
        / n_steps;
    let raw_next = cycle_start.saturating_add(next_offset.max(elapsed.saturating_add(1)));
    let capped_next = raw_next.max(now_ms.saturating_add(MOTION_MIN_FRAME_MS));
    (step_idx as u16, capped_next)
}

mod internal {
    use super::{clean_unit, lerp_f32, stepped_loop_phase};

    /// Compute triangle-wave stepped opacity and next wake timestamp for a pulse loop.
    #[cfg_attr(not(any(feature = "host", feature = "internals")), allow(dead_code))]
    pub fn stepped_pulse_state(
        now_ms: u64,
        period_ms: u32,
        steps: u16,
        min_opacity: f32,
        max_opacity: f32,
        reduce_motion: bool,
    ) -> (f32, Option<u64>) {
        let lo = clean_unit(min_opacity, 0.0);
        let hi = clean_unit(max_opacity, 1.0).max(lo);
        if reduce_motion {
            return (hi, None);
        }
        let s = steps.max(2);
        let (step, next_wake) = stepped_loop_phase(now_ms, period_ms, s);
        let frac = f32::from(step) / f32::from(s);
        let wave = if frac <= 0.5 { frac * 2.0 } else { (1.0 - frac) * 2.0 };
        (lerp_f32(lo, hi, wave), Some(next_wake))
    }
}

#[cfg(not(feature = "internals"))]
#[cfg_attr(not(feature = "host"), allow(unused_imports))]
pub(crate) use internal::stepped_pulse_state;
#[cfg(feature = "internals")]
pub use internal::stepped_pulse_state;

/// Monotonic millisecond clock used by `MycenaHost` for state delays, tooltip delays,
/// click timing, transitions, and animation loops.
pub trait HostClock: Send + Sync {
    fn now_ms(&self) -> u64;
}

/// Deterministic clock driven explicitly by tests.
#[derive(Debug, Default)]
pub struct ManualClock {
    now_ms: AtomicU64,
}

impl ManualClock {
    pub fn new(start_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            now_ms: AtomicU64::new(start_ms),
        })
    }

    pub fn set_ms(&self, ms: u64) {
        self.now_ms.store(ms, Ordering::SeqCst);
    }

    pub fn advance_ms(&self, delta_ms: u64) -> u64 {
        let prev = self.now_ms.fetch_add(delta_ms, Ordering::SeqCst);
        prev.saturating_add(delta_ms)
    }

    pub fn now_ms(&self) -> u64 {
        self.now_ms.load(Ordering::SeqCst)
    }
}

impl HostClock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.now_ms.load(Ordering::SeqCst)
    }
}

/// Clock reading Stroma's monotonic runtime clock (`funga_stroma::try_now_ns()`), so stepped Stroma
/// runtimes drive Mycena time directly via `rt.advance_time(...)`.
#[derive(Debug, Default, Clone, Copy)]
pub struct StromaClock;

impl StromaClock {
    pub fn new() -> Arc<Self> {
        Arc::new(Self)
    }
}

impl HostClock for StromaClock {
    fn now_ms(&self) -> u64 {
        funga_stroma::try_now_ns().map(|ns| ns / 1_000_000).unwrap_or(0)
    }
}

/// Monotonic wall clock backed by `std::time::Instant` for live native hosts.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug)]
pub struct SystemClock {
    start: std::time::Instant,
}

#[cfg(not(target_arch = "wasm32"))]
impl SystemClock {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            start: std::time::Instant::now(),
        })
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Default for SystemClock {
    fn default() -> Self {
        Self {
            start: std::time::Instant::now(),
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl HostClock for SystemClock {
    fn now_ms(&self) -> u64 {
        let ms = self.start.elapsed().as_millis();
        u64::try_from(ms).unwrap_or(u64::MAX)
    }
}
