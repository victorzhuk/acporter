use std::time::{Duration, Instant};

use serde_json::Value;

/// The cumulative session cost one worker reported with a usage update.
#[derive(Debug, Clone, PartialEq)]
pub struct Cost {
    pub amount: serde_json::Number,
    pub currency: String,
}

/// The context counts and cost of one completed turn.
#[derive(Debug, Clone, PartialEq)]
pub struct TurnUsage {
    pub context_used: u64,
    pub context_size: u64,
    pub cost: Option<Cost>,
}

/// The admission state of one prompt: which session it belongs to, when
/// it was admitted, and the activity observed while it was outstanding.
pub(super) struct TurnMeter {
    pub(super) session_id: String,
    pub(super) admitted: Instant,
    pub(super) first_update: Option<Duration>,
    pub(super) usage: Option<TurnUsage>,
}

/// Reads one `usage_update` as bounded context counts and an optional
/// cost; any malformed member refuses the whole update. A missing or
/// null cost carries no value and lets the caller retain the last one.
pub(super) fn usage_update(update: &Value) -> Option<TurnUsage> {
    let context_used = update["used"].as_u64()?;
    let context_size = update["size"].as_u64()?;
    let cost = match update.get("cost") {
        None | Some(Value::Null) => None,
        Some(value) => Some(cost_of(value)?),
    };
    Some(TurnUsage {
        context_used,
        context_size,
        cost,
    })
}

/// One cost object: a numeric amount and a nonempty currency of at most
/// 64 UTF-8 bytes without control characters.
fn cost_of(value: &Value) -> Option<Cost> {
    let currency = value.get("currency")?.as_str()?;
    let amount = value.get("amount")?.as_number()?.clone();
    let valid =
        !currency.is_empty() && currency.len() <= 64 && !currency.chars().any(char::is_control);
    valid.then_some(Cost {
        amount,
        currency: currency.to_owned(),
    })
}
