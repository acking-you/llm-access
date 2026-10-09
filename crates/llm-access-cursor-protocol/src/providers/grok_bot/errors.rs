//! Failure codes from Grok Bot desktop 0.68.1's agent protocol.
use serde_json::Value;

use super::client::UpstreamStatus;

pub(super) fn failure(
    code: &Value,
    message: Option<&str>,
    account: Option<&str>,
) -> UpstreamStatus {
    let code = match code.as_u64() {
        Some(1) => "internal",
        Some(2) => "timeout",
        Some(3) => "usage_limit",
        Some(4) => "rate_limit",
        Some(5) => "team_policy_unavailable",
        Some(6) => "unpaid_invoice",
        _ => code.as_str().unwrap_or("unknown"),
    };
    let kind = code
        .strip_prefix("GROK_BOT_TURN_FAILURE_CODE_")
        .unwrap_or(code)
        .to_ascii_lowercase();
    let status = match kind.as_str() {
        "usage_limit" => 402,
        // Match the shared Cursor billing classification; this is not a
        // transient provider failure and must not become a generic 502.
        "rate_limit" | "unpaid_invoice" => 429,
        "timeout" => 504,
        "team_policy_unavailable" => 503,
        _ => 502,
    };
    let mut detail = format!("Agent request failed: {code}");
    if let Some(account) = account.filter(|v| !v.is_empty()) {
        detail.push_str(&format!(" (account: {account})"));
    }
    if let Some(message) = message.filter(|v| !v.is_empty()) {
        detail.push_str(": ");
        detail.push_str(message);
    }
    UpstreamStatus {
        status,
        message: detail,
        retry_after: None,
    }
}

pub(super) fn accepted(sent: &Value) -> anyhow::Result<()> {
    // The official client treats accepted/duplicate delivery as authoritative;
    // dispatched can be false for a durable duplicate. Never resubmit a prompt.
    let delivery = match sent["delivery"].as_u64() {
        Some(1..=3) => return Ok(()),
        Some(4) => Some("GROK_BOT_USER_MESSAGE_DELIVERY_REFUSED"),
        _ => sent["delivery"].as_str(),
    };
    match delivery {
        Some(
            "GROK_BOT_USER_MESSAGE_DELIVERY_ACCEPTED_BOX"
            | "GROK_BOT_USER_MESSAGE_DELIVERY_ACCEPTED_TEMPORAL"
            | "GROK_BOT_USER_MESSAGE_DELIVERY_DUPLICATE",
        ) => Ok(()),
        Some("GROK_BOT_USER_MESSAGE_DELIVERY_REFUSED") => {
            Err(failure(&sent["refusal"]["failureCode"], sent["refusal"]["message"].as_str(), None)
                .into())
        },
        _ => anyhow::bail!("Grok Bot did not confirm message acceptance"),
    }
}
