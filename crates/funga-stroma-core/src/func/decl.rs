//! Declarations derived from function signatures. The same information a WebAssembly guest
//! library writes into its module file at build time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParamDecl {
    pub role: &'static str,
    pub kind: &'static str,
    pub shape: &'static str,
}

#[derive(Debug, Clone)]
pub struct ActorDecl {
    pub name: String,
    pub params: Vec<ParamDecl>,
    pub output: Option<ParamDecl>,
    pub is_async: bool,
}

impl ActorDecl {
    pub fn to_json(&self) -> String {
        let ps: Vec<String> = self
            .params
            .iter()
            .map(|p| {
                format!(
                    "{{\"role\":\"{}\",\"kind\":\"{}\",\"shape\":\"{}\"}}",
                    p.role, p.kind, p.shape
                )
            })
            .collect();
        let out = self
            .output
            .map(|p| format!(",\"output\":{{\"kind\":\"{}\",\"shape\":\"{}\"}}", p.kind, p.shape))
            .unwrap_or_default();
        format!(
            "{{\"actor\":\"{}\",\"async\":{},\"params\":[{}]{}}}",
            self.name,
            self.is_async,
            ps.join(","),
            out
        )
    }
    /// What this actor needs from outside, derived from its parameters: read state, subscribe
    /// events, or call requests on the consumer side; publish, emit, or serve on the producer side.
    pub fn needs(&self) -> Vec<(String, &'static str)> {
        let mut v = vec![];
        for p in &self.params {
            let dir = match (p.role, p.shape) {
                ("in", "state") | ("dep", _) | ("opt", _) | ("hold", _) | ("lookup", _) => "read",
                ("in", "event") => "subscribe",
                ("in", "request") => "serve",
                ("out", "state") => "publish",
                ("out", "event") => "emit",
                ("out", "request") => "call",
                _ => continue,
            };
            v.push((p.kind.to_string(), dir));
        }
        if let Some(o) = self.output {
            v.push((o.kind.to_string(), if o.shape == "event" { "emit" } else { "publish" }));
        }
        v
    }
}

/// Compile-time JSON encoding of a declaration record (used by the guest library to write a
/// custom section with no code running; also usable natively).
pub const fn json_len(name: &str, mut ps: &[ParamDecl]) -> usize {
    let mut n = 10 + name.len() + 12;
    while let Some((p, rest)) = ps.split_first() {
        n += 32 + p.role.len() + p.kind.len() + p.shape.len();
        ps = rest;
        if !ps.is_empty() {
            n += 1;
        }
    }
    n + 3
}
pub const fn json<const N: usize>(name: &str, mut ps: &[ParamDecl]) -> [u8; N] {
    let mut out = [b' '; N];
    let mut dst: &mut [u8] = &mut out;
    macro_rules! put {
        ($s:expr) => {{
            let mut b = $s.as_bytes();
            while let Some((&ch, rest)) = b.split_first() {
                let cur = dst;
                if let Some((slot, tail)) = cur.split_first_mut() {
                    *slot = ch;
                    dst = tail;
                } else {
                    dst = &mut [];
                }
                b = rest;
            }
        }};
    }
    put!("{\"actor\":\"");
    put!(name);
    put!("\",\"params\":[");
    while let Some((p, rest)) = ps.split_first() {
        put!("{\"role\":\"");
        put!(p.role);
        put!("\",\"kind\":\"");
        put!(p.kind);
        put!("\",\"shape\":\"");
        put!(p.shape);
        put!("\"}");
        ps = rest;
        if !ps.is_empty() {
            put!(",");
        }
    }
    put!("]}\n");
    out
}
