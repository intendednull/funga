//! Module permissions. Grants are scoped to a module, an explicit target kind (and optional key),
//! and a direction. They are checked before guest code runs (declared required needs against
//! grants, and declared needs against actual imports) and on every handle use, so revocations take
//! effect immediately.
//!
//! Refusals return `funga_stroma_core::Refusal { target, direction, reason, fix }`, distinguishing
//! `NoGrant`, `Revoked`, and `RateLimited`. Rate limits use sliding-window nanosecond accounting,
//! scoped to the loaded module instance and purged on unload.
use funga_stroma_core::{Key, Refusal, RefusalReason};
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Dir {
    Read,
    Subscribe,
    Call,
    Serve,
    Publish,
    Emit,
    Service,
}

impl Dir {
    pub fn parse(s: &str) -> Option<Dir> {
        Some(match s {
            "read" => Dir::Read,
            "subscribe" => Dir::Subscribe,
            "call" => Dir::Call,
            "serve" => Dir::Serve,
            "publish" => Dir::Publish,
            "emit" => Dir::Emit,
            "service" => Dir::Service,
            _ => return None,
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Dir::Read => "read",
            Dir::Subscribe => "subscribe",
            Dir::Call => "call",
            Dir::Serve => "serve",
            Dir::Publish => "publish",
            Dir::Emit => "emit",
            Dir::Service => "service",
        }
    }
}

/// Maximum `max_calls` supported by [`RateLimit`].
///
/// Accepted limits (`max_calls <= MAX_RATE_LIMIT_CALLS`) store exact per-call nanosecond
/// timestamps (`<= 8 KiB` per grant, no bucket approximation). Larger limits are refused rather
/// than approximated.
pub const MAX_RATE_LIMIT_CALLS: u32 = 1024;

/// Sliding-window rate limit.
///
/// Allows at most `max_calls` (`<= MAX_RATE_LIMIT_CALLS`) in any rolling interval
/// `[t, t + period)` using exact per-call nanosecond timestamps, preventing boundary bursts from
/// doubling the rate.
///
/// - [`RateLimit::new`] returns `Err` for `period.is_zero()`, durations exceeding `u64::MAX`
///   nanoseconds, `max_calls == 0`, or `max_calls > MAX_RATE_LIMIT_CALLS`, rather than clamping or
///   approximating the limit.
/// - [`RateLimit::per_sec`], [`RateLimit::per_min`], and [`RateLimit::per_hour`] build common
///   fixed-period limits directly (`max_calls == 0` refuses every call with
///   `RefusalReason::RateLimited`; values above `MAX_RATE_LIMIT_CALLS` fail [`RateLimit::validate`]
///   and are rejected when installing grants).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RateLimit {
    max_calls: u32,
    period: Duration,
    period_ns: u64,
}

impl RateLimit {
    /// Construct a sliding-window rate limit for a positive `period`.
    ///
    /// Returns `Err` if `max_calls == 0`, `max_calls > MAX_RATE_LIMIT_CALLS`, `period.is_zero()`,
    /// or `period` exceeds `u64::MAX` ns.
    pub fn new(max_calls: u32, period: Duration) -> Result<Self, String> {
        if max_calls == 0 {
            return Err("invalid rate limit: max_calls must be >= 1 (revoke the grant to allow 0 calls)".into());
        }
        if max_calls > MAX_RATE_LIMIT_CALLS {
            return Err(format!(
                "invalid rate limit: max_calls ({max_calls}) exceeds MAX_RATE_LIMIT_CALLS ({MAX_RATE_LIMIT_CALLS}); exact rolling sliding-window enforcement supports at most {MAX_RATE_LIMIT_CALLS} calls per period"
            ));
        }
        if period.is_zero() {
            return Err("invalid rate limit: period must be positive (> 0)".into());
        }
        let nanos = period.as_nanos();
        let Ok(period_ns) = u64::try_from(nanos) else {
            return Err("invalid rate limit: period exceeds maximum representable duration".into());
        };
        if period_ns == 0 {
            return Err("invalid rate limit: period must be at least 1ns".into());
        }
        Ok(Self {
            max_calls,
            period,
            period_ns,
        })
    }

    /// Validate that this rate limit can be enforced within bounded per-grant memory
    /// (`max_calls <= MAX_RATE_LIMIT_CALLS` and `period_ns > 0`).
    pub fn validate(&self) -> Result<(), String> {
        if self.period_ns == 0 {
            return Err("invalid rate limit: period must be at least 1ns".into());
        }
        if self.max_calls > MAX_RATE_LIMIT_CALLS {
            return Err(format!(
                "invalid rate limit: max_calls ({}) exceeds MAX_RATE_LIMIT_CALLS ({MAX_RATE_LIMIT_CALLS}); exact rolling sliding-window enforcement supports at most {MAX_RATE_LIMIT_CALLS} calls per period",
                self.max_calls
            ));
        }
        Ok(())
    }

    /// At most `max_calls` calls per rolling `1s` window.
    pub const fn per_sec(max_calls: u32) -> Self {
        Self {
            max_calls,
            period: Duration::from_secs(1),
            period_ns: 1_000_000_000,
        }
    }

    /// At most `max_calls` calls per rolling `60s` (`1 min`) window.
    pub const fn per_min(max_calls: u32) -> Self {
        Self {
            max_calls,
            period: Duration::from_secs(60),
            period_ns: 60_000_000_000,
        }
    }

    /// At most `max_calls` calls per rolling `3600s` (`1 hour`) window.
    pub const fn per_hour(max_calls: u32) -> Self {
        Self {
            max_calls,
            period: Duration::from_secs(3600),
            period_ns: 3_600_000_000_000,
        }
    }

    /// Construct a [`RateLimit`] from a declared [`funga_stroma_wire::DeclCeiling`].
    pub fn from_ceiling(c: funga_stroma_wire::DeclCeiling) -> Result<Self, String> {
        Self::new(c.max_calls, Duration::from_nanos(c.period_ns))
    }

    pub const fn max_calls(&self) -> u32 {
        self.max_calls
    }

    pub const fn period(&self) -> Duration {
        self.period
    }

    pub const fn period_ns(&self) -> u64 {
        self.period_ns
    }

    fn summary(&self) -> String {
        if self.period == Duration::from_secs(1) {
            format!("{}/s", self.max_calls)
        } else if self.period == Duration::from_secs(60) {
            format!("{}/min", self.max_calls)
        } else if self.period == Duration::from_secs(3600) {
            format!("{}/hr", self.max_calls)
        } else {
            format!("{} per {:?}", self.max_calls, self.period)
        }
    }
}

#[derive(Debug, Clone)]
pub struct Grant {
    pub rate_limit: Option<RateLimit>,
    pub granted_by: String,
    /// True if this grant was derived solely from an `export_open` declaration.
    /// Calling `set_honour_open(false)` or `refuse_open_exports()` revokes all `from_open` grants
    /// immediately while preserving explicit grants.
    pub from_open: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    Grant,
    Deny(String),
    AskUser,
}

/// What a grant request is about.
#[derive(Debug, Clone)]
pub struct Ask {
    pub module: String,
    pub kind: String,
    pub dir: Dir,
    pub required: bool,
    pub open: bool,
    pub owner: Option<String>,
}

/// Replaceable permission policy. May consult remembered user answers.
pub trait Policy: Send + Sync {
    fn name(&self) -> &'static str;
    fn decide(&self, a: &Ask, user: &HashMap<(String, String, Dir), bool>) -> Decision;
}

/// Default policy: a module may always use its own slots; read/subscribe facts marked open by the
/// exporter (`export_open` / `export_dynamic_open`) are granted unless the host refuses open
/// exports (`Grants::refuse_open_exports`); commands (`Dir::Call`) are never auto-granted via
/// `open`; host services listed in `safe_services` are granted; everything else asks the user.
/// A remembered user answer takes precedence over all of these.
pub struct DefaultPolicy {
    pub safe_services: Vec<String>,
}

impl Policy for DefaultPolicy {
    fn name(&self) -> &'static str {
        "default"
    }
    fn decide(&self, a: &Ask, user: &HashMap<(String, String, Dir), bool>) -> Decision {
        if let Some(ans) = user.get(&(a.module.clone(), a.kind.clone(), a.dir)) {
            return if *ans {
                Decision::Grant
            } else {
                Decision::Deny("denied by user".into())
            };
        }
        if a.owner.as_deref() == Some(a.module.as_str()) {
            return Decision::Grant;
        }
        if a.dir == Dir::Service && self.safe_services.iter().any(|s| s == &a.kind) {
            return Decision::Grant;
        }
        // Only read/subscribe facts declared open may be auto-granted; commands (`Dir::Call`)
        // are never auto-granted via `open`.
        if a.open && matches!(a.dir, Dir::Read | Dir::Subscribe) {
            return Decision::Grant;
        }
        Decision::AskUser
    }
}

/// A stricter policy: only remembered user answers count.
pub struct UserOnlyPolicy;

impl Policy for UserOnlyPolicy {
    fn name(&self) -> &'static str {
        "user-only"
    }
    fn decide(&self, a: &Ask, user: &HashMap<(String, String, Dir), bool>) -> Decision {
        if a.owner.as_deref() == Some(a.module.as_str()) {
            return Decision::Grant;
        }
        match user.get(&(a.module.clone(), a.kind.clone(), a.dir)) {
            Some(true) => Decision::Grant,
            Some(false) => Decision::Deny("denied by user".into()),
            None => Decision::AskUser,
        }
    }
}

type KindScope = (String, String, Dir);
type KeyGrantMap = HashMap<KindScope, HashMap<Vec<u8>, Grant>>;
type RevokedKeySet = HashSet<(String, String, Vec<u8>, Dir)>;
type RateKey = (String, u64, String, Dir);
type PerKeyRateKey = (String, u64, String, Vec<u8>, Dir);

#[derive(Default)]
pub(crate) struct RateWindow {
    /// Monotonic nanosecond timestamps of admitted calls in the active rolling `period_ns`
    /// window (`len() <= MAX_RATE_LIMIT_CALLS = 1024`, `<= 8 KiB` per grant).
    timestamps: VecDeque<u64>,
}

#[derive(Debug, Clone)]
struct PatternCeiling {
    module: String,
    pattern: String,
    kind_tail: String,
    dir: Dir,
    ceiling: funga_stroma_wire::DeclCeiling,
}

pub struct Grants {
    map: RwLock<HashMap<KindScope, Grant>>,
    /// Per-key grants on shared kinds `(module, kind, dir) -> { key_bytes -> Grant }`.
    key_map: RwLock<KeyGrantMap>,
    /// Tracks previously granted entries that were explicitly revoked, so `allowed*()` / `check_*()`
    /// return `RefusalReason::Revoked` rather than `RefusalReason::NoGrant`.
    revoked: RwLock<HashSet<KindScope>>,
    key_revoked: RwLock<RevokedKeySet>,
    pub(crate) policy: RwLock<Arc<dyn Policy>>,
    pub(crate) user: RwLock<HashMap<KindScope, bool>>,
    pub(crate) prompts: RwLock<Vec<Ask>>,
    pub(crate) version: AtomicU64,
    pub(crate) notify: Arc<funga_stroma_core::notify::Notify>,
    pub(crate) checks: AtomicU64,
    pub(crate) denials: AtomicU64,
    pub(crate) enforce: AtomicBool,
    /// Whether this host honours `export_open` declarations (default `true`; call
    /// `refuse_open_exports()` or `set_honour_open(false)` to deny even open exports).
    pub(crate) honour_open: AtomicBool,
    /// Instance-scoped epoch per module name, incremented and purged on module load/unload.
    instance_epoch: RwLock<HashMap<String, u64>>,
    /// Bounded sliding-window call counts per `(module, epoch, kind, dir)`.
    rate: RwLock<HashMap<RateKey, RateWindow>>,
    /// Bounded sliding-window call counts per `(module, epoch, kind, key_bytes, dir)`.
    key_rate: RwLock<HashMap<PerKeyRateKey, RateWindow>>,
    /// Module-declared rate ceilings per `(module, concrete_kind, dir)`.
    ceilings: RwLock<HashMap<KindScope, funga_stroma_wire::DeclCeiling>>,
    /// Module-declared rate ceilings on `<prefix>*` pattern needs.
    pattern_ceilings: RwLock<Vec<PatternCeiling>>,
}

impl Grants {
    pub fn new(policy: Arc<dyn Policy>) -> Arc<Grants> {
        Arc::new(Grants {
            map: Default::default(),
            key_map: Default::default(),
            revoked: Default::default(),
            key_revoked: Default::default(),
            policy: RwLock::new(policy),
            user: Default::default(),
            prompts: Default::default(),
            version: AtomicU64::new(0),
            notify: funga_stroma_core::notify::Notify::new(),
            checks: AtomicU64::new(0),
            denials: AtomicU64::new(0),
            enforce: true.into(),
            honour_open: true.into(),
            instance_epoch: Default::default(),
            rate: Default::default(),
            key_rate: Default::default(),
            ceilings: Default::default(),
            pattern_ceilings: Default::default(),
        })
    }

    /// Validate explicit target naming: `module` must name one concrete instance and `kind` must
    /// be `<prefix>/<Name>@<ver>`, rejecting empty names, whitespace, wildcards (`*`), extra `/`,
    /// missing or invalid `@<ver>`, and unqualified `$module/`.
    pub fn validate_grant_target(module: &str, kind: &str) -> Result<(), String> {
        if module.is_empty()
            || module.contains('*')
            || module.contains('/')
            || module.contains('\0')
            || module.starts_with('$')
            || module.chars().any(char::is_whitespace)
        {
            return Err(format!(
                "invalid grant module `{module}`: must name one explicit module instance (no empty, whitespace, wildcard `*`, `/`, or `$`)"
            ));
        }
        if kind.is_empty()
            || kind.contains('*')
            || kind.contains('\0')
            || kind.starts_with("$module/")
            || kind.chars().any(char::is_whitespace)
        {
            return Err(format!(
                "invalid grant target `{kind}`: must name an explicit `<prefix>/<Name>@<ver>` kind (no empty, whitespace, wildcard `*`, or unqualified `$module/`)"
            ));
        }
        let Some((prefix, rest)) = kind.split_once('/') else {
            return Err(format!(
                "invalid grant target `{kind}`: expected explicit `<prefix>/<Name>@<ver>` target"
            ));
        };
        if prefix.is_empty() || prefix.contains('$') || rest.is_empty() || rest.contains('/') {
            return Err(format!(
                "invalid grant target `{kind}`: expected single `<prefix>/<Name>@<ver>` with non-empty `<prefix>` and no extra `/`"
            ));
        }
        let Some((name_part, ver_part)) = rest.split_once('@') else {
            return Err(format!(
                "invalid grant target `{kind}`: missing `@<version>` suffix (expected `<prefix>/<Name>@<ver>`)"
            ));
        };
        if name_part.is_empty() || ver_part.is_empty() || ver_part.contains('@') {
            return Err(format!(
                "invalid grant target `{kind}`: both `<Name>` and `<ver>` in `<prefix>/<Name>@<ver>` must be non-empty"
            ));
        }
        if ver_part.starts_with('0')
            || !ver_part.bytes().all(|b| b.is_ascii_digit())
            || !ver_part.parse::<u32>().is_ok_and(|v| v > 0)
        {
            return Err(format!(
                "invalid grant target `{kind}`: `@<ver>` suffix `{ver_part}` must be a positive decimal integer (>= 1) without leading zeros or trailing characters"
            ));
        }
        Ok(())
    }

    /// Reset sliding-window rate-limit counts and ceilings for `module` and advance its instance
    /// epoch when a new instance loads, preserving any pre-load grants installed before `load`.
    pub fn reset_module_rate_counts(&self, module: &str) {
        {
            let mut ep = self.instance_epoch.write();
            let cur = ep.entry(module.to_string()).or_insert(0);
            *cur = cur.wrapping_add(1);
        }
        self.rate.write().retain(|k, _| k.0 != module);
        self.key_rate.write().retain(|k, _| k.0 != module);
        self.ceilings.write().retain(|k, _| k.0 != module);
        self.pattern_ceilings.write().retain(|p| p.module != module);
    }

    /// Remove all grants, revocations, remembered user answers, pending prompts, rate ceilings, and
    /// rate-limit counts for `module` on unload so a later instance under the same name starts clean.
    pub fn purge_module_instance(&self, module: &str) {
        self.reset_module_rate_counts(module);
        self.map.write().retain(|k, _| k.0 != module);
        self.key_map.write().retain(|k, _| k.0 != module);
        self.revoked.write().retain(|k| k.0 != module);
        self.key_revoked.write().retain(|k| k.0 != module);
        self.user.write().retain(|k, _| k.0 != module);
        self.prompts.write().retain(|p| p.module != module);
        self.ceilings.write().retain(|k, _| k.0 != module);
        self.pattern_ceilings.write().retain(|p| p.module != module);
        self.version.fetch_add(1, Ordering::SeqCst);
        self.notify.notify();
    }

    /// Look up the module-declared rate ceiling, if any, covering `(module, kind, dir)`.
    pub fn declared_ceiling(&self, module: &str, kind: &str, dir: Dir) -> Option<funga_stroma_wire::DeclCeiling> {
        if let Some(&c) = self.ceilings.read().get(&(module.to_string(), kind.to_string(), dir)) {
            return Some(c);
        }
        let (inst, tail) = kind.split_once('/')?;
        let pc = self.pattern_ceilings.read();
        for p in pc.iter() {
            if p.module == module
                && p.dir == dir
                && p.kind_tail == tail
                && funga_stroma_wire::matches_instance_pattern(&p.pattern, inst)
            {
                return Some(p.ceiling);
            }
        }
        None
    }

    fn validate_against_ceiling(
        &self,
        module: &str,
        kind: &str,
        dir: Dir,
        rate: Option<RateLimit>,
    ) -> Result<(), String> {
        let Some(ceil) = self.declared_ceiling(module, kind, dir) else {
            return Ok(());
        };
        let Some(rl) = rate else {
            return Err(format!(
                "cannot loosen declared rate ceiling on `{kind}` ({}) for module `{module}`: proposed Unlimited, but module declared ceiling <= {} (host may tighten and never loosen)",
                dir.name(),
                ceil.summary()
            ));
        };
        if !ceil.allows_proposed(rl.max_calls, rl.period_ns) {
            return Err(format!(
                "cannot loosen declared rate ceiling on `{kind}` ({}) for module `{module}`: proposed {}, which exceeds module's declared ceiling <= {} (host may tighten and never loosen)",
                dir.name(),
                rl.summary(),
                ceil.summary()
            ));
        }
        Ok(())
    }

    /// Register all module-declared rate ceilings from `decl` under `module` and verify that no
    /// already-installed pre-load or swap-preserved grant loosens any declared ceiling.
    pub fn register_and_verify_ceilings(
        &self,
        module: &str,
        decl: &funga_stroma_wire::ModuleDecl,
    ) -> Result<(), String> {
        self.register_and_verify_ceilings_with_bindings(module, decl, &HashMap::new())
    }

    /// Variant of [`Self::register_and_verify_ceilings`] that resolves loader-rebound imports
    /// (`LoadOpts::bind_import`) so ceilings attach to the concrete target kind the module reaches.
    pub fn register_and_verify_ceilings_with_bindings(
        &self,
        module: &str,
        decl: &funga_stroma_wire::ModuleDecl,
        bindings: &HashMap<String, String>,
    ) -> Result<(), String> {
        let mut new_exact = Vec::new();
        let mut new_pat = Vec::new();
        for n in decl.derived_needs() {
            let Some(ceil) = n.ceiling() else {
                continue;
            };
            let Some(dir) = Dir::parse(n.dir()) else {
                continue;
            };
            if let Some(pat) = n.pattern() {
                new_pat.push(PatternCeiling {
                    module: module.to_string(),
                    pattern: pat.to_string(),
                    kind_tail: n.kind_tail().to_string(),
                    dir,
                    ceiling: ceil,
                });
            } else {
                let eff_kind = bindings.get(n.need()).cloned().unwrap_or_else(|| n.need().to_string());
                new_exact.push(((module.to_string(), eff_kind, dir), ceil));
            }
        }
        // Validate existing explicit grants before installing or running the module.
        let check_kind_ceil = |kind: &str, dir: Dir| -> Option<funga_stroma_wire::DeclCeiling> {
            for ((_, k, d), c) in &new_exact {
                if k == kind && *d == dir {
                    return Some(*c);
                }
            }
            let (inst, tail) = kind.split_once('/')?;
            for p in &new_pat {
                if p.dir == dir && p.kind_tail == tail && funga_stroma_wire::matches_instance_pattern(&p.pattern, inst)
                {
                    return Some(p.ceiling);
                }
            }
            None
        };
        {
            let m = self.map.read();
            for ((mod_name, kind, dir), g) in m.iter() {
                if mod_name != module || g.from_open {
                    continue;
                }
                if let Some(ceil) = check_kind_ceil(kind, *dir) {
                    match g.rate_limit {
                        None => {
                            return Err(format!(
                                "cannot loosen declared rate ceiling on `{kind}` ({}) for module `{module}`: existing grant is Unlimited, but module declared ceiling <= {}",
                                dir.name(),
                                ceil.summary()
                            ));
                        }
                        Some(rl) if !ceil.allows_proposed(rl.max_calls, rl.period_ns) => {
                            return Err(format!(
                                "cannot loosen declared rate ceiling on `{kind}` ({}) for module `{module}`: existing grant ({}) exceeds module's declared ceiling <= {}",
                                dir.name(),
                                rl.summary(),
                                ceil.summary()
                            ));
                        }
                        Some(_) => {}
                    }
                }
            }
        }
        {
            let km = self.key_map.read();
            for ((mod_name, kind, dir), bucket) in km.iter() {
                if mod_name != module {
                    continue;
                }
                if let Some(ceil) = check_kind_ceil(kind, *dir) {
                    for g in bucket.values() {
                        if g.from_open {
                            continue;
                        }
                        match g.rate_limit {
                            None => {
                                return Err(format!(
                                    "cannot loosen declared rate ceiling on `{kind}` ({}) for module `{module}`: existing per-key grant is Unlimited, but module declared ceiling <= {}",
                                    dir.name(),
                                    ceil.summary()
                                ));
                            }
                            Some(rl) if !ceil.allows_proposed(rl.max_calls, rl.period_ns) => {
                                return Err(format!(
                                    "cannot loosen declared rate ceiling on `{kind}` ({}) for module `{module}`: existing per-key grant ({}) exceeds module's declared ceiling <= {}",
                                    dir.name(),
                                    rl.summary(),
                                    ceil.summary()
                                ));
                            }
                            Some(_) => {}
                        }
                    }
                }
            }
        }
        {
            let mut cm = self.ceilings.write();
            cm.retain(|k, _| k.0 != module);
            for (k, c) in new_exact {
                cm.insert(k, c);
            }
        }
        {
            let mut pm = self.pattern_ceilings.write();
            pm.retain(|p| p.module != module);
            pm.extend(new_pat);
        }
        Ok(())
    }

    /// Return sorted unique exporter instance names matching `<pattern>/<kind_tail>` currently
    /// granted to `module` for `dir`.
    pub fn granted_pattern_instances(&self, module: &str, pattern: &str, kind_tail: &str, dir: Dir) -> Vec<String> {
        let mut set = std::collections::BTreeSet::new();
        {
            let m = self.map.read();
            for ((mod_name, kind, d), g) in m.iter() {
                if mod_name == module
                    && *d == dir
                    && self.grant_active(g)
                    && let Some((inst, tail)) = kind.split_once('/')
                    && tail == kind_tail
                    && funga_stroma_wire::matches_instance_pattern(pattern, inst)
                {
                    set.insert(inst.to_string());
                }
            }
        }
        {
            let km = self.key_map.read();
            for ((mod_name, kind, d), bucket) in km.iter() {
                if mod_name == module
                    && *d == dir
                    && bucket.values().any(|g| self.grant_active(g))
                    && let Some((inst, tail)) = kind.split_once('/')
                    && tail == kind_tail
                    && funga_stroma_wire::matches_instance_pattern(pattern, inst)
                {
                    set.insert(inst.to_string());
                }
            }
        }
        set.into_iter().collect()
    }

    #[inline]
    fn current_epoch(&self, module: &str) -> u64 {
        self.instance_epoch.read().get(module).copied().unwrap_or(0)
    }

    /// Checked explicit grant, returning `Err` on empty/wildcard/unqualified targets or rate limits
    /// exceeding [`MAX_RATE_LIMIT_CALLS`].
    pub fn try_grant(
        &self,
        module: &str,
        kind: &str,
        dir: Dir,
        rate: Option<RateLimit>,
        by: &str,
    ) -> Result<(), String> {
        Self::validate_grant_target(module, kind)?;
        if let Some(rl) = rate {
            rl.validate()?;
        }
        self.validate_against_ceiling(module, kind, dir, rate)?;
        self.grant_inner(module, kind, dir, rate, by, false);
        Ok(())
    }

    pub fn grant(&self, module: &str, kind: &str, dir: Dir, rate: Option<RateLimit>, by: &str) {
        if Self::validate_grant_target(module, kind).is_err() {
            self.denials.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if rate.is_some_and(|rl| rl.validate().is_err()) {
            self.denials.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if self.validate_against_ceiling(module, kind, dir, rate).is_err() {
            self.denials.fetch_add(1, Ordering::Relaxed);
            return;
        }
        self.grant_inner(module, kind, dir, rate, by, false);
    }

    fn grant_inner(&self, module: &str, kind: &str, dir: Dir, rate: Option<RateLimit>, by: &str, from_open: bool) {
        if Self::validate_grant_target(module, kind).is_err() {
            self.denials.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if rate.is_some_and(|rl| rl.validate().is_err()) {
            self.denials.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let key = (module.to_string(), kind.to_string(), dir);
        self.revoked.write().remove(&key);
        self.map.write().insert(
            key,
            Grant {
                rate_limit: rate,
                granted_by: by.into(),
                from_open,
            },
        );
        self.version.fetch_add(1, Ordering::SeqCst);
        self.notify.notify();
    }

    /// Checked explicit per-key grant, returning `Err` on empty/wildcard/unqualified targets or
    /// rate limits exceeding [`MAX_RATE_LIMIT_CALLS`].
    pub fn try_grant_key(
        &self,
        module: &str,
        kind: &str,
        key_bytes: &[u8],
        dir: Dir,
        rate: Option<RateLimit>,
        by: &str,
    ) -> Result<(), String> {
        Self::validate_grant_target(module, kind)?;
        if let Some(rl) = rate {
            rl.validate()?;
        }
        self.validate_against_ceiling(module, kind, dir, rate)?;
        self.grant_key_unchecked(module, kind, key_bytes, dir, rate, by);
        Ok(())
    }

    /// Checked explicit per-key grant with typed key.
    pub fn try_grant_key_typed<K: funga_stroma_core::Key>(
        &self,
        module: &str,
        kind: &str,
        key: &K,
        dir: Dir,
        rate: Option<RateLimit>,
        by: &str,
    ) -> Result<(), String> {
        self.try_grant_key(module, kind, &key.encode_key(), dir, rate, by)
    }

    /// Checked typed grant for an already-qualified kind `K`.
    pub fn try_grant_typed<K: funga_stroma_core::Kind>(
        &self,
        module: &str,
        dir: Dir,
        rate: Option<RateLimit>,
        by: &str,
    ) -> Result<String, String> {
        self.grant_kind::<K>(module, dir, rate, by)
    }

    /// Grant access to a single key on a shared kind (`(module, kind, key_bytes, dir)`).
    pub fn grant_key(&self, module: &str, kind: &str, key_bytes: &[u8], dir: Dir, rate: Option<RateLimit>, by: &str) {
        if Self::validate_grant_target(module, kind).is_err() {
            self.denials.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if rate.is_some_and(|rl| rl.validate().is_err()) {
            self.denials.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if self.validate_against_ceiling(module, kind, dir, rate).is_err() {
            self.denials.fetch_add(1, Ordering::Relaxed);
            return;
        }
        self.grant_key_unchecked(module, kind, key_bytes, dir, rate, by);
    }

    fn grant_key_unchecked(
        &self,
        module: &str,
        kind: &str,
        key_bytes: &[u8],
        dir: Dir,
        rate: Option<RateLimit>,
        by: &str,
    ) {
        if rate.is_some_and(|rl| rl.validate().is_err()) {
            self.denials.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let rev_k = (module.to_string(), kind.to_string(), key_bytes.to_vec(), dir);
        self.key_revoked.write().remove(&rev_k);
        self.key_map
            .write()
            .entry((module.to_string(), kind.to_string(), dir))
            .or_default()
            .insert(
                key_bytes.to_vec(),
                Grant {
                    rate_limit: rate,
                    granted_by: by.into(),
                    from_open: false,
                },
            );
        self.version.fetch_add(1, Ordering::SeqCst);
        self.notify.notify();
    }

    /// Grant access to a single typed key on a shared kind.
    pub fn grant_key_typed<K: funga_stroma_core::Key>(
        &self,
        module: &str,
        kind: &str,
        key: &K,
        dir: Dir,
        rate: Option<RateLimit>,
        by: &str,
    ) {
        self.grant_key(module, kind, &key.encode_key(), dir, rate, by);
    }

    /// Qualify a module-scoped relative kind (`"Name@ver"` or `"$module/Name@ver"`) under loader
    /// instance name `exporter`, rejecting already-qualified kinds (`"prefix/Name@ver"`) so
    /// relative and fixed-prefix kinds cannot silently mismatch.
    pub fn qualify_module_kind<K: funga_stroma_core::Kind>(exporter: &str) -> Result<String, String> {
        if exporter.is_empty()
            || exporter.contains('*')
            || exporter.contains('/')
            || exporter.contains('\0')
            || exporter.starts_with('$')
            || exporter.chars().any(char::is_whitespace)
        {
            return Err(format!(
                "invalid exporter module instance name `{exporter}`: must be a non-empty loader instance name without whitespace, `*`, `/`, `\\0`, or leading `$`"
            ));
        }
        let raw = K::NAME;
        if let Some(rest) = raw.strip_prefix("$module/") {
            if rest.is_empty() || rest.contains('/') || rest.contains('*') {
                return Err(format!(
                    "invalid relative kind `{raw}`: expected `$module/<Name>@<ver>`"
                ));
            }
            let q = format!("{exporter}/{rest}");
            Self::validate_grant_target(exporter, &q)?;
            return Ok(q);
        }
        if raw.contains('/') {
            return Err(format!(
                "kind `{raw}` is already qualified and cannot be qualified under exporter `{exporter}`; use `Grants::grant_kind::<K>` / `grant_kind_key::<K>` for fixed-prefix kinds, or define `{raw}` as a relative own-kind (`\"Name@ver\"`)"
            ));
        }
        if raw.is_empty() || raw.contains('*') {
            return Err("kind name must not be empty or contain wildcards".into());
        }
        let q = format!("{exporter}/{raw}");
        Self::validate_grant_target(exporter, &q)?;
        Ok(q)
    }

    fn require_qualified_kind<K: funga_stroma_core::Kind>() -> Result<&'static str, String> {
        let raw = K::NAME;
        if raw.is_empty() || !raw.contains('/') || raw.starts_with("$module/") || raw.contains('*') {
            return Err(format!(
                "kind `{raw}` is a relative or invalid module kind and requires an explicit exporter instance name; use `Grants::grant_module::<K>(caller, exporter, ...)` or `grant_module_key::<K>(caller, exporter, key, ...)`"
            ));
        }
        Ok(raw)
    }

    /// Typed host grant helper for a module-scoped relative kind `K`: qualifies
    /// `"{exporter}/{K::NAME}"` and rejects already-qualified kinds or malformed names.
    pub fn grant_module<K: funga_stroma_core::Kind>(
        &self,
        module: &str,
        exporter: &str,
        dir: Dir,
        rate: Option<RateLimit>,
        by: &str,
    ) -> Result<String, String> {
        let qualified = Self::qualify_module_kind::<K>(exporter)?;
        self.try_grant(module, &qualified, dir, rate, by)?;
        Ok(qualified)
    }

    /// Typed per-key host grant helper for a module-scoped relative kind `K`.
    pub fn grant_module_key<K: funga_stroma_core::Kind>(
        &self,
        module: &str,
        exporter: &str,
        key: &K::Key,
        dir: Dir,
        rate: Option<RateLimit>,
        by: &str,
    ) -> Result<String, String> {
        let qualified = Self::qualify_module_kind::<K>(exporter)?;
        self.try_grant_key(module, &qualified, &key.encode_key(), dir, rate, by)?;
        Ok(qualified)
    }

    /// Typed revoke counterpart to [`Self::grant_module`].
    pub fn revoke_module<K: funga_stroma_core::Kind>(
        &self,
        module: &str,
        exporter: &str,
        dir: Dir,
    ) -> Result<bool, String> {
        let qualified = Self::qualify_module_kind::<K>(exporter)?;
        Ok(self.revoke(module, &qualified, dir))
    }

    /// Typed per-key revoke counterpart to [`Self::grant_module_key`].
    pub fn revoke_module_key<K: funga_stroma_core::Kind>(
        &self,
        module: &str,
        exporter: &str,
        key: &K::Key,
        dir: Dir,
    ) -> Result<bool, String> {
        let qualified = Self::qualify_module_kind::<K>(exporter)?;
        Ok(self.revoke_key_typed(module, &qualified, key, dir))
    }

    /// Typed host grant helper for an already-qualified kind `K`.
    pub fn grant_kind<K: funga_stroma_core::Kind>(
        &self,
        module: &str,
        dir: Dir,
        rate: Option<RateLimit>,
        by: &str,
    ) -> Result<String, String> {
        let qualified = Self::require_qualified_kind::<K>()?;
        self.try_grant(module, qualified, dir, rate, by)?;
        Ok(qualified.to_string())
    }

    /// Typed per-key host grant helper for an already-qualified kind `K`.
    pub fn grant_kind_key<K: funga_stroma_core::Kind>(
        &self,
        module: &str,
        key: &K::Key,
        dir: Dir,
        rate: Option<RateLimit>,
        by: &str,
    ) -> Result<String, String> {
        let qualified = Self::require_qualified_kind::<K>()?;
        self.try_grant_key(module, qualified, &key.encode_key(), dir, rate, by)?;
        Ok(qualified.to_string())
    }

    /// Typed revoke counterpart to [`Self::grant_kind`].
    pub fn revoke_kind<K: funga_stroma_core::Kind>(&self, module: &str, dir: Dir) -> Result<bool, String> {
        let qualified = Self::require_qualified_kind::<K>()?;
        Ok(self.revoke(module, qualified, dir))
    }

    /// Typed per-key revoke counterpart to [`Self::grant_kind_key`].
    pub fn revoke_kind_key<K: funga_stroma_core::Kind>(
        &self,
        module: &str,
        key: &K::Key,
        dir: Dir,
    ) -> Result<bool, String> {
        let qualified = Self::require_qualified_kind::<K>()?;
        Ok(self.revoke_key_typed(module, qualified, key, dir))
    }

    pub fn revoke(&self, module: &str, kind: &str, dir: Dir) -> bool {
        let key = (module.to_string(), kind.to_string(), dir);
        let removed = self.map.write().remove(&key).is_some();
        if removed {
            self.revoked.write().insert(key);
        }
        self.version.fetch_add(1, Ordering::SeqCst);
        self.notify.notify();
        removed
    }

    pub fn revoke_key(&self, module: &str, kind: &str, key_bytes: &[u8], dir: Dir) -> bool {
        let scope = (module.to_string(), kind.to_string(), dir);
        let removed = {
            let mut km = self.key_map.write();
            let rem = km
                .get_mut(&scope)
                .is_some_and(|bucket| bucket.remove(key_bytes).is_some());
            if km.get(&scope).is_some_and(HashMap::is_empty) {
                km.remove(&scope);
            }
            rem
        };
        if removed {
            self.key_revoked
                .write()
                .insert((module.to_string(), kind.to_string(), key_bytes.to_vec(), dir));
        }
        self.version.fetch_add(1, Ordering::SeqCst);
        self.notify.notify();
        removed
    }

    pub fn revoke_key_typed<K: funga_stroma_core::Key>(&self, module: &str, kind: &str, key: &K, dir: Dir) -> bool {
        self.revoke_key(module, kind, &key.encode_key(), dir)
    }

    pub fn revoke_all(&self, module: &str) {
        {
            let mut m = self.map.write();
            let mut rev = self.revoked.write();
            let keys: Vec<_> = m.keys().filter(|k| k.0 == module).cloned().collect();
            for k in keys {
                m.remove(&k);
                rev.insert(k);
            }
        }
        {
            let mut km = self.key_map.write();
            let mut krev = self.key_revoked.write();
            let scopes: Vec<_> = km.keys().filter(|k| k.0 == module).cloned().collect();
            for sc in scopes {
                if let Some(bucket) = km.remove(&sc) {
                    for kb in bucket.into_keys() {
                        krev.insert((sc.0.clone(), sc.1.clone(), kb, sc.2));
                    }
                }
            }
        }
        self.version.fetch_add(1, Ordering::SeqCst);
        self.notify.notify();
    }

    pub fn user_answer(&self, module: &str, kind: &str, dir: Dir, allow: bool) {
        self.user.write().insert((module.into(), kind.into(), dir), allow);
        self.prompts
            .write()
            .retain(|p| !(p.module == module && p.kind == kind && p.dir == dir));
        if allow {
            self.grant(module, kind, dir, None, "user");
        } else {
            self.revoke(module, kind, dir);
        }
    }

    pub fn set_policy(&self, p: Arc<dyn Policy>) {
        *self.policy.write() = p;
        self.version.fetch_add(1, Ordering::SeqCst);
        self.notify.notify();
    }

    /// Control whether this host honours `export_open` declarations.
    ///
    /// Setting `false` requires an explicit grant for every inter-module access (including
    /// `export_open` kinds) and immediately revokes existing grants derived solely from
    /// `export_open`.
    pub fn set_honour_open(&self, honour: bool) {
        self.honour_open.store(honour, Ordering::SeqCst);
        if !honour {
            {
                let mut m = self.map.write();
                let mut rev = self.revoked.write();
                let to_remove: Vec<_> = m.iter().filter(|(_, g)| g.from_open).map(|(k, _)| k.clone()).collect();
                for k in to_remove {
                    m.remove(&k);
                    rev.insert(k);
                }
            }
            {
                let mut km = self.key_map.write();
                let mut krev = self.key_revoked.write();
                let mut empty_scopes = Vec::new();
                for (sc, bucket) in km.iter_mut() {
                    let to_remove: Vec<Vec<u8>> = bucket
                        .iter()
                        .filter(|(_, g)| g.from_open)
                        .map(|(kb, _)| kb.clone())
                        .collect();
                    for kb in to_remove {
                        bucket.remove(&kb);
                        krev.insert((sc.0.clone(), sc.1.clone(), kb, sc.2));
                    }
                    if bucket.is_empty() {
                        empty_scopes.push(sc.clone());
                    }
                }
                for sc in empty_scopes {
                    km.remove(&sc);
                }
            }
        }
        self.version.fetch_add(1, Ordering::SeqCst);
        self.notify.notify();
    }

    /// Refuse to honour `export_open` declarations on this host.
    pub fn refuse_open_exports(&self) {
        self.set_honour_open(false);
    }

    /// Whether this host currently honours `export_open` declarations.
    pub fn honour_open(&self) -> bool {
        self.honour_open.load(Ordering::SeqCst)
    }

    #[inline]
    fn grant_active(&self, g: &Grant) -> bool {
        !g.from_open || self.honour_open.load(Ordering::Acquire)
    }

    pub fn is_granted(&self, module: &str, kind: &str, dir: Dir) -> bool {
        self.map
            .read()
            .get(&(module.to_string(), kind.to_string(), dir))
            .is_some_and(|g| self.grant_active(g))
    }

    pub fn is_granted_key(&self, module: &str, kind: &str, key_bytes: &[u8], dir: Dir) -> bool {
        if self.is_granted(module, kind, dir) {
            return true;
        }
        self.key_map
            .read()
            .get(&(module.to_string(), kind.to_string(), dir))
            .and_then(|bucket| bucket.get(key_bytes))
            .is_some_and(|g| self.grant_active(g))
    }

    /// True if `module` has either a kind-wide grant or at least one per-key grant on `(kind, dir)`.
    pub fn has_any_key_grant(&self, module: &str, kind: &str, dir: Dir) -> bool {
        if self.is_granted(module, kind, dir) {
            return true;
        }
        self.key_map
            .read()
            .get(&(module.to_string(), kind.to_string(), dir))
            .is_some_and(|bucket| bucket.values().any(|g| self.grant_active(g)))
    }

    /// Check that `module` holds a kind-wide or per-key grant for `kind` under any of `dirs`,
    /// returning `RefusalReason::Revoked` (not `NoGrant`) when a previous grant on
    /// `(module, kind, dir)` or `(module, kind, key, dir)` was revoked.
    pub fn check_any_key_grant(&self, module: &str, kind: &str, dirs: &[Dir]) -> Result<(), Refusal> {
        if !self.enforce.load(Ordering::Relaxed) {
            return Ok(());
        }
        for &d in dirs {
            if self.has_any_key_grant(module, kind, d) {
                return Ok(());
            }
        }
        self.denials.fetch_add(1, Ordering::Relaxed);
        let primary = dirs.first().copied().unwrap_or(Dir::Read);
        let was_revoked = {
            let rev = self.revoked.read();
            dirs.iter()
                .any(|&d| rev.contains(&(module.to_string(), kind.to_string(), d)))
        } || {
            let krev = self.key_revoked.read();
            krev.iter()
                .any(|(m, k, _, d)| m == module && k == kind && dirs.contains(d))
        };
        let (reason, fix) = if was_revoked {
            (
                RefusalReason::Revoked,
                format!(
                    "re-grant `{}` permission on `{kind}` for module `{module}`",
                    primary.name()
                ),
            )
        } else {
            (
                RefusalReason::NoGrant,
                format!("grant `{}` permission on `{kind}` to module `{module}`", primary.name()),
            )
        };
        Err(Refusal::new(kind, primary.name(), reason, fix))
    }

    #[inline]
    fn check_sliding_window(
        w: &mut RateWindow,
        rl: RateLimit,
        now_ns: u64,
        module: &str,
        kind: &str,
        dir: Dir,
        denials: &AtomicU64,
    ) -> Result<(), Refusal> {
        if rl.max_calls > MAX_RATE_LIMIT_CALLS || rl.period_ns == 0 {
            denials.fetch_add(1, Ordering::Relaxed);
            return Err(Refusal::new(
                kind,
                dir.name(),
                RefusalReason::RateLimited,
                format!(
                    "rate limit ({}) exceeds MAX_RATE_LIMIT_CALLS ({MAX_RATE_LIMIT_CALLS}) for module `{module}`",
                    rl.summary()
                ),
            ));
        }
        while let Some(&oldest_ts) = w.timestamps.front() {
            if now_ns.saturating_sub(oldest_ts) >= rl.period_ns {
                w.timestamps.pop_front();
            } else {
                break;
            }
        }
        if w.timestamps.len() >= rl.max_calls as usize {
            denials.fetch_add(1, Ordering::Relaxed);
            return Err(Refusal::new(
                kind,
                dir.name(),
                RefusalReason::RateLimited,
                format!(
                    "reduce call rate to `{kind}` or raise the rate limit ({}) for module `{module}`",
                    rl.summary()
                ),
            ));
        }
        w.timestamps.push_back(now_ns);
        Ok(())
    }

    /// Per-key scan filter with full sliding-window rate accounting (`now_ns` in monotonic ns).
    #[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
    pub(crate) fn try_allow_key_in_scan(
        &self,
        scope: &KindScope,
        key_bytes: &[u8],
        now_ns: u64,
    ) -> Result<bool, Refusal> {
        if !self.enforce.load(Ordering::Relaxed) {
            return Ok(true);
        }
        let gr = {
            let km = self.key_map.read();
            let Some(bucket) = km.get(scope) else {
                return Ok(false);
            };
            let Some(g) = bucket.get(key_bytes).filter(|g| self.grant_active(g)) else {
                return Ok(false);
            };
            g.clone()
        };
        self.checks.fetch_add(1, Ordering::Relaxed);
        if let Some(rl) = gr.rate_limit {
            let ep = self.current_epoch(&scope.0);
            let per_key = (scope.0.clone(), ep, scope.1.clone(), key_bytes.to_vec(), scope.2);
            let mut map = self.key_rate.write();
            let q = map.entry(per_key).or_default();
            Self::check_sliding_window(q, rl, now_ns, &scope.0, &scope.1, scope.2, &self.denials)?;
        }
        Ok(true)
    }

    /// Check grant existence without consuming a rate-limit token.
    pub fn check_grant(&self, module: &str, kind: &str, dir: Dir) -> Result<(), Refusal> {
        self.check_grant_key(module, kind, &[], dir)
    }

    pub fn check_grant_key(&self, module: &str, kind: &str, key_bytes: &[u8], dir: Dir) -> Result<(), Refusal> {
        if !self.enforce.load(Ordering::Relaxed) {
            return Ok(());
        }
        let kind_key = (module.to_string(), kind.to_string(), dir);
        if self.map.read().get(&kind_key).is_some_and(|g| self.grant_active(g)) {
            return Ok(());
        }
        if self
            .key_map
            .read()
            .get(&kind_key)
            .and_then(|bucket| bucket.get(key_bytes))
            .is_some_and(|g| self.grant_active(g))
        {
            return Ok(());
        }
        let per_key = (module.to_string(), kind.to_string(), key_bytes.to_vec(), dir);
        self.denials.fetch_add(1, Ordering::Relaxed);
        let was_revoked = self.revoked.read().contains(&kind_key) || self.key_revoked.read().contains(&per_key);
        let (reason, fix) = if was_revoked {
            (
                RefusalReason::Revoked,
                format!("re-grant `{}` permission on `{kind}` for module `{module}`", dir.name()),
            )
        } else {
            (
                RefusalReason::NoGrant,
                format!(
                    "grant `{}` permission on `{kind}` (or this key) to module `{module}`",
                    dir.name()
                ),
            )
        };
        Err(Refusal::new(kind, dir.name(), reason, fix))
    }

    /// Check on use with exact nanosecond timestamp (`now_ns`).
    pub fn allowed_ns(&self, module: &str, kind: &str, dir: Dir, now_ns: u64) -> Result<(), Refusal> {
        self.allowed_key_ns(module, kind, &[], dir, now_ns)
    }

    /// Per-key check on use with exact nanosecond timestamp (`now_ns`).
    pub fn allowed_key_ns(
        &self,
        module: &str,
        kind: &str,
        key_bytes: &[u8],
        dir: Dir,
        now_ns: u64,
    ) -> Result<(), Refusal> {
        self.checks.fetch_add(1, Ordering::Relaxed);
        if !self.enforce.load(Ordering::Relaxed) {
            return Ok(());
        }
        let kind_key = (module.to_string(), kind.to_string(), dir);
        if let Some(gr) = self.map.read().get(&kind_key).filter(|g| self.grant_active(g)).cloned() {
            if let Some(rl) = gr.rate_limit {
                let ep = self.current_epoch(module);
                let rate_key = (module.to_string(), ep, kind.to_string(), dir);
                let mut map = self.rate.write();
                let q = map.entry(rate_key).or_default();
                Self::check_sliding_window(q, rl, now_ns, module, kind, dir, &self.denials)?;
            }
            return Ok(());
        }
        if let Some(gr) = self
            .key_map
            .read()
            .get(&kind_key)
            .and_then(|bucket| bucket.get(key_bytes))
            .filter(|g| self.grant_active(g))
            .cloned()
        {
            if let Some(rl) = gr.rate_limit {
                let ep = self.current_epoch(module);
                let per_key = (module.to_string(), ep, kind.to_string(), key_bytes.to_vec(), dir);
                let mut map = self.key_rate.write();
                let q = map.entry(per_key).or_default();
                Self::check_sliding_window(q, rl, now_ns, module, kind, dir, &self.denials)?;
            }
            return Ok(());
        }
        let per_key = (module.to_string(), kind.to_string(), key_bytes.to_vec(), dir);
        self.denials.fetch_add(1, Ordering::Relaxed);
        let was_revoked = self.revoked.read().contains(&kind_key) || self.key_revoked.read().contains(&per_key);
        let (reason, fix) = if was_revoked {
            (
                RefusalReason::Revoked,
                format!("re-grant `{}` permission on `{kind}` for module `{module}`", dir.name()),
            )
        } else {
            (
                RefusalReason::NoGrant,
                format!(
                    "grant `{}` permission on `{kind}` (or this key) to module `{module}`",
                    dir.name()
                ),
            )
        };
        Err(Refusal::new(kind, dir.name(), reason, fix))
    }

    /// Convenience wrapper accepting whole seconds (`now_s`), converting to nanoseconds.
    pub fn allowed(&self, module: &str, kind: &str, dir: Dir, now_s: u64) -> Result<(), Refusal> {
        self.allowed_ns(module, kind, dir, now_s.saturating_mul(1_000_000_000))
    }

    /// Per-key convenience wrapper accepting whole seconds (`now_s`), converting to nanoseconds.
    pub fn allowed_key(&self, module: &str, kind: &str, key_bytes: &[u8], dir: Dir, now_s: u64) -> Result<(), Refusal> {
        self.allowed_key_ns(module, kind, key_bytes, dir, now_s.saturating_mul(1_000_000_000))
    }

    /// Ask the policy about every need and return required needs (`a.required == true`) that remain
    /// ungranted. Optional needs do not block module start.
    pub fn resolve(&self, asks: &[Ask]) -> Vec<String> {
        let mut missing = vec![];
        let pol = self.policy.read().clone();
        let honour_open = self.honour_open();
        for a in asks {
            if self.has_any_key_grant(&a.module, &a.kind, a.dir) {
                continue;
            }
            let eff = if a.open && (!honour_open || !matches!(a.dir, Dir::Read | Dir::Subscribe)) {
                let mut cloned = a.clone();
                cloned.open = false;
                cloned
            } else {
                a.clone()
            };
            let user_guard = self.user.read();
            let explicitly_revoked = a.owner.as_deref() != Some(a.module.as_str())
                && self.revoked.read().contains(&(a.module.clone(), a.kind.clone(), a.dir))
                && !user_guard
                    .get(&(a.module.clone(), a.kind.clone(), a.dir))
                    .copied()
                    .unwrap_or(false);
            let d = if explicitly_revoked {
                Decision::AskUser
            } else {
                pol.decide(&eff, &user_guard)
            };
            let from_open = if d == Decision::Grant && eff.open {
                let mut without_open = eff.clone();
                without_open.open = false;
                pol.decide(&without_open, &user_guard) != Decision::Grant
            } else {
                false
            };
            drop(user_guard);
            match d {
                Decision::Grant => {
                    let auto_rate = self
                        .declared_ceiling(&a.module, &a.kind, a.dir)
                        .and_then(|c| RateLimit::from_ceiling(c).ok());
                    self.grant_inner(&a.module, &a.kind, a.dir, auto_rate, pol.name(), from_open);
                }
                Decision::Deny(_) => {
                    if a.required {
                        missing.push(format!("{} {} (denied)", a.dir.name(), a.kind));
                    }
                }
                Decision::AskUser => {
                    let mut p = self.prompts.write();
                    if !p
                        .iter()
                        .any(|x| x.module == a.module && x.kind == a.kind && x.dir == a.dir)
                    {
                        p.push(eff);
                    }
                    if a.required {
                        missing.push(format!("{} {}", a.dir.name(), a.kind));
                    }
                }
            }
        }
        missing
    }

    pub fn list(&self) -> Vec<(String, String, &'static str, String)> {
        let mut v: Vec<_> = self
            .map
            .read()
            .iter()
            .map(|((m, k, d), g)| (m.clone(), k.clone(), d.name(), g.granted_by.clone()))
            .collect();
        v.sort();
        v
    }

    pub fn prompts(&self) -> Vec<Ask> {
        self.prompts.read().clone()
    }

    pub fn version(&self) -> u64 {
        self.version.load(Ordering::SeqCst)
    }

    pub fn checks(&self) -> u64 {
        self.checks.load(Ordering::Relaxed)
    }

    pub fn denials(&self) -> u64 {
        self.denials.load(Ordering::Relaxed)
    }

    pub fn policy_name(&self) -> &'static str {
        self.policy.read().name()
    }

    /// Maximum timestamp count currently held by any single sliding-window rate limiter (`<= 1024`).
    pub fn max_rate_window_buckets(&self) -> usize {
        let m1 = self.rate.read().values().map(|w| w.timestamps.len()).max().unwrap_or(0);
        let m2 = self
            .key_rate
            .read()
            .values()
            .map(|w| w.timestamps.len())
            .max()
            .unwrap_or(0);
        m1.max(m2)
    }

    /// Total heap bytes currently allocated across all `RateWindow` timestamp ring buffers (`0` when
    /// no rate-limited grant has admitted a call).
    pub fn rate_window_allocated_bytes(&self) -> usize {
        let c1: usize = self
            .rate
            .read()
            .values()
            .map(|w| w.timestamps.capacity() * std::mem::size_of::<u64>())
            .sum();
        let c2: usize = self
            .key_rate
            .read()
            .values()
            .map(|w| w.timestamps.capacity() * std::mem::size_of::<u64>())
            .sum();
        c1.saturating_add(c2)
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
    pub(crate) fn peek_clock_for_entry(&self, module: &str, now_ns: u64) -> Result<(), RefusalReason> {
        if !self.enforce.load(Ordering::Relaxed) {
            return Ok(());
        }
        let k = (module.to_string(), "core/Now@1".to_string(), Dir::Service);
        let Some(gr) = self.map.read().get(&k).filter(|g| self.grant_active(g)).cloned() else {
            return if self.revoked.read().contains(&k) {
                Err(RefusalReason::Revoked)
            } else {
                Err(RefusalReason::NoGrant)
            };
        };
        if let Some(rl) = gr.rate_limit {
            if rl.max_calls > MAX_RATE_LIMIT_CALLS || rl.period_ns == 0 {
                return Err(RefusalReason::RateLimited);
            }
            let ep = self.current_epoch(module);
            let rate_key = (module.to_string(), ep, "core/Now@1".to_string(), Dir::Service);
            let mut map = self.rate.write();
            let q = map.entry(rate_key).or_default();
            while let Some(&oldest_ts) = q.timestamps.front() {
                if now_ns.saturating_sub(oldest_ts) >= rl.period_ns {
                    q.timestamps.pop_front();
                } else {
                    break;
                }
            }
            if q.timestamps.len() >= rl.max_calls as usize {
                return Err(RefusalReason::RateLimited);
            }
        }
        Ok(())
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
    pub(crate) fn check_clock_for_entry(&self, module: &str, now_ns: u64) -> Result<(), RefusalReason> {
        if !self.enforce.load(Ordering::Relaxed) {
            return Ok(());
        }
        let k = (module.to_string(), "core/Now@1".to_string(), Dir::Service);
        let Some(gr) = self.map.read().get(&k).filter(|g| self.grant_active(g)).cloned() else {
            return if self.revoked.read().contains(&k) {
                Err(RefusalReason::Revoked)
            } else {
                Err(RefusalReason::NoGrant)
            };
        };
        if let Some(rl) = gr.rate_limit {
            if rl.max_calls > MAX_RATE_LIMIT_CALLS || rl.period_ns == 0 {
                return Err(RefusalReason::RateLimited);
            }
            let ep = self.current_epoch(module);
            let rate_key = (module.to_string(), ep, "core/Now@1".to_string(), Dir::Service);
            let mut map = self.rate.write();
            let q = map.entry(rate_key).or_default();
            while let Some(&oldest_ts) = q.timestamps.front() {
                if now_ns.saturating_sub(oldest_ts) >= rl.period_ns {
                    q.timestamps.pop_front();
                } else {
                    break;
                }
            }
            if q.timestamps.len() >= rl.max_calls as usize {
                return Err(RefusalReason::RateLimited);
            }
            q.timestamps.push_back(now_ns);
        }
        Ok(())
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
    pub(crate) fn was_revoked_key(&self, module: &str, kind: &str, key_bytes: &[u8], dir: Dir) -> bool {
        let kind_key = (module.to_string(), kind.to_string(), dir);
        if self.revoked.read().contains(&kind_key) {
            return true;
        }
        let per_key = (module.to_string(), kind.to_string(), key_bytes.to_vec(), dir);
        self.key_revoked.read().contains(&per_key)
    }

    #[cfg(any(not(target_arch = "wasm32"), feature = "custom-engine"))]
    pub(crate) fn note_denial(&self) {
        self.denials.fetch_add(1, Ordering::Relaxed);
    }
}
