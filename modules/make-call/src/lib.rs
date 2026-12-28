//! Asks another module and waits for the answer, then tells a third one, and says what it does when it may not.
use funga_stroma::{CallError, Codec, Face, In, Key, Message, Plugin, RefusalReason, Reply, Setup, SetupError, To};

/// Required quote service on `"pricing"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "Quote@1", key = (), reply = u64)]
pub struct QuoteReq {
    pub units: u32,
}

/// Optional audit notification on `"audit"` (checkout still succeeds if ungranted or rate-limited).
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "Ping@1", key = (), reply = ())]
pub struct AuditPing {
    pub sku: String,
    pub total_cents: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Codec)]
pub struct CheckoutReceipt {
    pub total_cents: u64,
    pub audit_status: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "$module/Checkout@1", key = (), reply = Result<CheckoutReceipt, String>)]
pub struct CheckoutReq {
    pub sku: String,
    pub units: u32,
}

#[derive(Clone, Face)]
pub struct MakeCallFace {
    pub checkout: To<CheckoutReq>,
}

async fn handle_checkout(
    req: In<CheckoutReq>,
    quote: To<QuoteReq>,
    audit: To<AuditPing>,
) -> Reply<Result<CheckoutReceipt, String>> {
    let order = req.value();
    let total_cents = match quote.ask(QuoteReq { units: order.units }).await {
        Ok(cents) => cents,
        Err(CallError::Refused(r)) => {
            return Reply(Err(format!("quote refused ({:?}): {}", r.reason, r.target)));
        }
        Err(e) => return Reply(Err(format!("quote failed: {e}"))),
    };
    let audit_status = match audit.try_send(AuditPing {
        sku: order.sku.clone(),
        total_cents,
    }) {
        Ok(()) => "logged".to_string(),
        Err(CallError::Refused(r)) => match r.reason {
            RefusalReason::NoGrant => "skipped:no-grant".to_string(),
            RefusalReason::Revoked => "skipped:revoked".to_string(),
            RefusalReason::RateLimited => "skipped:rate-limited".to_string(),
            other => format!("skipped:{other:?}"),
        },
        Err(e) => format!("skipped:{e}"),
    };
    Reply(Ok(CheckoutReceipt {
        total_cents,
        audit_status,
    }))
}

pub fn wire_make_call(s: &mut Setup) -> MakeCallFace {
    let checkout = s.message::<CheckoutReq>(());
    let quote = s.import_message_from::<QuoteReq>("pricing", ());
    let audit = s.import_message_from::<AuditPing>("audit", ());
    s.actor(handle_checkout, (checkout, quote, audit));
    MakeCallFace { checkout }
}

pub struct MakeCallExamplePlugin;

impl Plugin for MakeCallExamplePlugin {
    type Face = MakeCallFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        Ok(wire_make_call(s))
    }
}

#[funga_stroma::module(
    name = "make-call",
    version = "1.0.0",
    exports = [CheckoutReq],
    needs = [
        call("pricing", QuoteReq),
        opt_call("audit", AuditPing),
    ],
)]
fn entry(s: &mut Setup) {
    let _ = wire_make_call(s);
}
