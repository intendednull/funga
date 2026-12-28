//! Slot status and errors passed across a module boundary.
use crate::{Codec, DecodeError, Reader, fp_tag};

/// Reason why a permission or ownership check was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RefusalReason {
    /// No grant exists for this module, kind, and direction.
    NoGrant,
    /// A previous grant was revoked at runtime.
    Revoked,
    /// A rate limit on the grant was exceeded.
    RateLimited,
    /// The caller attempted to serve or publish to a slot it does not own.
    NotOwner,
    /// The target slot is private to another module.
    PrivateSlot,
    /// The kind's wire-shape fingerprint does not match the other side's.
    ShapeFingerprintMismatch,
    /// Synchronous `To::try_send` called on a WASM handle that was not declared via `s.declare_send_target`.
    UndeclaredSendTarget,
}

impl RefusalReason {
    pub fn as_str(self) -> &'static str {
        match self {
            RefusalReason::NoGrant => "no grant",
            RefusalReason::Revoked => "grant revoked",
            RefusalReason::RateLimited => "rate limited",
            RefusalReason::NotOwner => "not slot owner",
            RefusalReason::PrivateSlot => "private slot",
            RefusalReason::ShapeFingerprintMismatch => "shape fingerprint mismatch",
            RefusalReason::UndeclaredSendTarget => "undeclared send target",
        }
    }
}

impl std::fmt::Display for RefusalReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Codec for RefusalReason {
    const SHAPE_FP: u64 = fp_tag("stroma:RefusalReason:v1");
    fn encode(&self, out: &mut Vec<u8>) {
        let tag: u8 = match self {
            RefusalReason::NoGrant => 0,
            RefusalReason::Revoked => 1,
            RefusalReason::RateLimited => 2,
            RefusalReason::NotOwner => 3,
            RefusalReason::PrivateSlot => 4,
            RefusalReason::ShapeFingerprintMismatch => 5,
            RefusalReason::UndeclaredSendTarget => 6,
        };
        tag.encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        Some(1)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match u8::decode(r)? {
            0 => Ok(RefusalReason::NoGrant),
            1 => Ok(RefusalReason::Revoked),
            2 => Ok(RefusalReason::RateLimited),
            3 => Ok(RefusalReason::NotOwner),
            4 => Ok(RefusalReason::PrivateSlot),
            5 => Ok(RefusalReason::ShapeFingerprintMismatch),
            6 => Ok(RefusalReason::UndeclaredSendTarget),
            t => Err(DecodeError(format!("unknown RefusalReason tag {t}"))),
        }
    }
}

/// Permission refusal propagated identically across native and WASM boundaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    /// Kind or target slot name (e.g., `"store/Put@1"`).
    pub target: String,
    /// Requested direction (e.g., `"call"`, `"read"`, `"publish"`, `"subscribe"`).
    pub direction: String,
    /// Machine-readable refusal reason.
    pub reason: RefusalReason,
    /// Actionable next step for fixing the refusal.
    pub fix: String,
}

impl Refusal {
    pub fn new(
        target: impl Into<String>,
        direction: impl Into<String>,
        reason: RefusalReason,
        fix: impl Into<String>,
    ) -> Self {
        Self {
            target: target.into(),
            direction: direction.into(),
            reason,
            fix: fix.into(),
        }
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "refused `{}` on `{}` ({}): {}",
            self.direction, self.target, self.reason, self.fix
        )
    }
}

impl Codec for Refusal {
    const SHAPE_FP: u64 = fp_tag("stroma:Refusal:v1");
    fn encode(&self, out: &mut Vec<u8>) {
        self.target.encode(out);
        self.direction.encode(out);
        self.reason.encode(out);
        self.fix.encode(out);
    }
    fn encoded_len(&self) -> Option<usize> {
        self.target
            .encoded_len()?
            .checked_add(self.direction.encoded_len()?)?
            .checked_add(self.reason.encoded_len()?)?
            .checked_add(self.fix.encoded_len()?)
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Refusal {
            target: String::decode(r)?,
            direction: String::decode(r)?,
            reason: RefusalReason::decode(r)?,
            fix: String::decode(r)?,
        })
    }
}

/// Structured error returned by slot calls, reads, and guest/native boundaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError {
    /// Permission or ownership refusal (structured across native and WASM boundaries).
    Refused(Refusal),
    /// Mailbox full; the sender was told at send time.
    Full,
    /// This message cannot fit even in an empty queue. Sizes are in bytes.
    /// The current module protocol conveys this as a Failed diagnostic.
    TooLarge { size: usize, limit: usize },
    /// Pushed out by a newer message (drop-oldest).
    DroppedOldest,
    /// Replaced by a newer message with the same key (newest-per-key).
    Superseded,
    /// The actor crashed while handling this request; it will not be delivered again.
    Crashed(String),
    /// The handler ended without replying.
    NoReply,
    /// The deadline passed.
    Deadline,
    /// The slot was removed; handles to it report gone.
    Gone(String),
    /// A dependency had no value and the actor is set to fail visibly.
    DependencyMissing(String),
    /// The handler returned an application error.
    Failed(String),
    /// Stopped while waiting or in-flight.
    Stopped,
    /// Payload failed to decode.
    Decode(String),
    /// Stale or invalid generation-tagged handle.
    InvalidHandle,
    /// Module or global memory budget refused the allocation.
    OutOfMemory,
}

impl CallError {
    pub fn is_refused(&self) -> bool {
        matches!(self, CallError::Refused(_))
    }
    pub fn refusal(&self) -> Option<&Refusal> {
        match self {
            CallError::Refused(r) => Some(r),
            _ => None,
        }
    }
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CallError::Refused(r) => write!(f, "{r}"),
            CallError::TooLarge { size, limit } => write!(
                f,
                "message too large: {size} bytes, limit {limit}; split it, or let its receiver declare a larger `Queue`"
            ),
            CallError::Full => write!(f, "mailbox full: retry later or raise mailbox capacity"),
            CallError::DroppedOldest => write!(f, "message dropped (drop-oldest overload policy)"),
            CallError::Superseded => write!(f, "message superseded by a newer message with the same key"),
            CallError::Crashed(s) => write!(f, "handler crashed: {s}"),
            CallError::NoReply => write!(f, "handler finished without sending a reply"),
            CallError::Deadline => write!(f, "request deadline exceeded"),
            CallError::Gone(s) => write!(f, "slot removed: {s}"),
            CallError::DependencyMissing(s) => write!(f, "dependency has no value yet: {s}"),
            CallError::Failed(s) => write!(f, "handler error: {s}"),
            CallError::Stopped => write!(f, "actor stopped before completing the request"),
            CallError::Decode(s) => write!(f, "codec decode error: {s}"),
            CallError::InvalidHandle => write!(f, "invalid or stale slot handle (generation mismatch)"),
            CallError::OutOfMemory => write!(f, "memory budget exceeded"),
        }
    }
}

impl std::error::Error for CallError {}

impl Codec for CallError {
    const SHAPE_FP: u64 = fp_tag("stroma:CallError:v1");
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            CallError::Refused(r) => {
                0u8.encode(out);
                r.encode(out);
            }
            CallError::TooLarge { size, limit } => {
                14u8.encode(out);
                size.encode(out);
                limit.encode(out);
            }
            CallError::Full => {
                1u8.encode(out);
            }
            CallError::DroppedOldest => {
                2u8.encode(out);
            }
            CallError::Superseded => {
                3u8.encode(out);
            }
            CallError::Crashed(s) => {
                4u8.encode(out);
                s.encode(out);
            }
            CallError::NoReply => {
                5u8.encode(out);
            }
            CallError::Deadline => {
                6u8.encode(out);
            }
            CallError::Gone(s) => {
                7u8.encode(out);
                s.encode(out);
            }
            CallError::DependencyMissing(s) => {
                8u8.encode(out);
                s.encode(out);
            }
            CallError::Failed(s) => {
                9u8.encode(out);
                s.encode(out);
            }
            CallError::Stopped => {
                10u8.encode(out);
            }
            CallError::Decode(s) => {
                11u8.encode(out);
                s.encode(out);
            }
            CallError::InvalidHandle => {
                12u8.encode(out);
            }
            CallError::OutOfMemory => {
                13u8.encode(out);
            }
        }
    }
    fn encoded_len(&self) -> Option<usize> {
        match self {
            CallError::TooLarge { .. } => Some(17),
            CallError::Refused(r) => 1usize.checked_add(r.encoded_len()?),
            CallError::Crashed(s)
            | CallError::Gone(s)
            | CallError::DependencyMissing(s)
            | CallError::Failed(s)
            | CallError::Decode(s) => 1usize.checked_add(s.encoded_len()?),
            CallError::Full
            | CallError::DroppedOldest
            | CallError::Superseded
            | CallError::NoReply
            | CallError::Deadline
            | CallError::Stopped
            | CallError::InvalidHandle
            | CallError::OutOfMemory => Some(1),
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match u8::decode(r)? {
            0 => Ok(CallError::Refused(Refusal::decode(r)?)),
            1 => Ok(CallError::Full),
            2 => Ok(CallError::DroppedOldest),
            3 => Ok(CallError::Superseded),
            4 => Ok(CallError::Crashed(String::decode(r)?)),
            5 => Ok(CallError::NoReply),
            6 => Ok(CallError::Deadline),
            7 => Ok(CallError::Gone(String::decode(r)?)),
            8 => Ok(CallError::DependencyMissing(String::decode(r)?)),
            9 => Ok(CallError::Failed(String::decode(r)?)),
            10 => Ok(CallError::Stopped),
            11 => Ok(CallError::Decode(String::decode(r)?)),
            12 => Ok(CallError::InvalidHandle),
            13 => Ok(CallError::OutOfMemory),
            14 => Ok(CallError::TooLarge {
                size: usize::decode(r)?,
                limit: usize::decode(r)?,
            }),
            t => Err(DecodeError(format!("unknown CallError tag {t}"))),
        }
    }
}

/// Slot lifecycle status, including `Gone` (removed) and `WaitingForPermission` (the providing
/// module may not start yet).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    Empty,
    Starting,
    Ready,
    Stopping,
    Stopped,
    Failed(String),
    Gone(String),
    WaitingForPermission(Vec<String>),
}
impl Status {
    pub fn is_live(&self) -> bool {
        matches!(self, Status::Ready | Status::Starting)
    }
    pub fn name(&self) -> &'static str {
        match self {
            Status::Empty => "empty",
            Status::Starting => "starting",
            Status::Ready => "ready",
            Status::Stopping => "stopping",
            Status::Stopped => "stopped",
            Status::Failed(_) => "failed",
            Status::Gone(_) => "gone",
            Status::WaitingForPermission(_) => "waiting-for-permission",
        }
    }
}
impl Codec for Status {
    const SHAPE_FP: u64 = fp_tag("stroma:Status:v1");
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Status::Empty => 0u8.encode(out),
            Status::Starting => 1u8.encode(out),
            Status::Ready => 2u8.encode(out),
            Status::Stopping => 3u8.encode(out),
            Status::Stopped => 4u8.encode(out),
            Status::Failed(s) => {
                5u8.encode(out);
                s.encode(out);
            }
            Status::Gone(s) => {
                6u8.encode(out);
                s.encode(out);
            }
            Status::WaitingForPermission(v) => {
                7u8.encode(out);
                v.encode(out);
            }
        }
    }
    fn encoded_len(&self) -> Option<usize> {
        match self {
            Status::Empty | Status::Starting | Status::Ready | Status::Stopping | Status::Stopped => Some(1),
            Status::Failed(s) | Status::Gone(s) => 1usize.checked_add(s.encoded_len()?),
            Status::WaitingForPermission(v) => 1usize.checked_add(v.encoded_len()?),
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match u8::decode(r)? {
            0 => Ok(Status::Empty),
            1 => Ok(Status::Starting),
            2 => Ok(Status::Ready),
            3 => Ok(Status::Stopping),
            4 => Ok(Status::Stopped),
            5 => Ok(Status::Failed(String::decode(r)?)),
            6 => Ok(Status::Gone(String::decode(r)?)),
            7 => Ok(Status::WaitingForPermission(Vec::<String>::decode(r)?)),
            t => Err(DecodeError(format!("unknown Status tag {t}"))),
        }
    }
}
