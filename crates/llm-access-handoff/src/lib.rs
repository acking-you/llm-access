//! Narrow correlation contract between a reviewed request and its loopback
//! peer. Bodies and authentication headers never enter recovery receipts.
mod image_history;
mod observe;
mod origin;

use http::HeaderValue;
pub use image_history::{
    ephemeral_marker, message_fingerprint, plain_text, tool_return, Content, ImageHistory,
};
pub use llm_access_valkey::RequestCacheConfig;
pub use observe::{Observations, ToolReply};
pub use origin::{Issuer, Ledger, RoutingContext};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// Per-attempt service metadata, stamped only by the approved sender.
pub const HANDOFF: &str = "x-lg-handoff";
/// Correlated, bounded metadata removed at the upstream boundary.
pub const RECEIPT: &str = "x-lg-recovery";

fn digest(parts: &[&str]) -> String {
    let mut h = Sha256::new();
    for part in parts {
        h.update((part.len() as u64).to_le_bytes());
        h.update(part.as_bytes());
    }
    format!("{:x}", h.finalize())
}

fn hex(v: &str, n: usize) -> bool {
    v.len() == n
        && v.bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}
fn safe_name(v: &str) -> bool {
    !v.trim().is_empty()
        && v.len() <= 128
        && v.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:/+ @".contains(&b))
}

/// Check a management lookup before constructing a loopback URL or header.
pub fn valid_pair(id: &str, usage: &str) -> bool {
    hex(id, 32) && usage_id(usage)
}
fn usage_id(value: &str) -> bool {
    let Some(rest) = value.strip_prefix("llm-usage-") else {
        return false;
    };
    let Some(uuid) = rest.get(..36) else {
        return false;
    };
    let suffix = &rest[uuid.len()..];
    uuid::Uuid::try_parse(uuid).is_ok_and(|u| u.to_string() == uuid)
        && (suffix.is_empty()
            || suffix.strip_prefix('-').is_some_and(|n| {
                (1..=4).contains(&n.len()) && n.bytes().all(|b| b.is_ascii_digit())
            }))
}

/// Unforgeable by a request header. The scope is not included in Debug or
/// Usage.
pub struct Link {
    echo_plan: origin::directory::Plan,
    restored: usize,
    data: Value,
    mismatch: Option<&'static str>,
}

impl Link {
    /// Reconstitute only a verified, already-emitted Bash history item for
    /// the protected peer. The client's payload and all other providers keep
    /// the original bytes. A failed projection closes admission.
    pub fn restore_history(&mut self, client: &Value, wire: &[u8]) -> Option<Vec<u8>> {
        if self.denial().is_some() {
            return None;
        }
        match self.echo_plan.apply(client, wire) {
            Ok(Some((body, count))) => {
                self.restored = count;
                Some(body)
            },
            Ok(None) => None,
            Err(()) => {
                self.data["ownership"] = json!("conflict");
                self.mismatch = Some("directory_echo_unverified");
                None
            },
        }
    }
    fn note_echoes(&self, record: &mut Value) {
        if self.restored != 0 {
            record["restored_directory_echoes"] = json!(self.restored);
        }
    }

    /// A denial must skip this node before acquisition of the shared quota.
    pub fn denial(&self) -> Option<&'static str> {
        if !self.data["usage_id"].as_str().is_some_and(usage_id) {
            return Some("invalid_reference");
        }
        match self.data["ownership"].as_str() {
            Some("verified" | "self_contained") => None,
            Some("mixed") => Some("mixed_source"),
            _ => Some("scope_conflict"),
        }
    }

    /// This is the only private header built from the link, independent of
    /// any client-supplied service metadata.
    pub fn header(&self) -> Option<HeaderValue> {
        self.header_with_history(None)
    }

    /// Keep pre-pruning fingerprints out of the public pending/receipt
    /// object even when the loopback request later fails.
    pub fn header_with_history(
        &self,
        history: Option<(&ImageHistory, usize, usize)>,
    ) -> Option<HeaderValue> {
        if self.denial().is_some() || (self.echo_plan.requires_projection() && self.restored == 0) {
            return None;
        }
        let raw = if let Some((history, input, retained)) = history {
            let mut value = self.data.clone();
            value["image_history"] = history.wire(input, retained)?;
            value.to_string()
        } else {
            self.data.to_string()
        };
        if raw.len() > 1024 || !raw.is_ascii() {
            return None;
        }
        let mut header = HeaderValue::from_str(&raw).ok()?;
        header.set_sensitive(true);
        Some(header)
    }

    /// Construct a content-free record even on a network error. A request
    /// written to the loopback socket does not prove a CLI submission.
    pub fn pending(&self, model: &str, protocol: &str) -> Value {
        let mut data = self.data.clone();
        if let Some(obj) = data.as_object_mut() {
            obj.remove("scope");
        }
        if let Some(reason) = self.mismatch {
            data["tool_match_failure"] = json!(reason);
        }
        self.note_echoes(&mut data);
        data["instance"] = json!("claude-code");
        data["model"] = json!(model);
        data["protocol"] = json!(protocol);
        data["stage"] = json!("P3");
        data["status"] = json!("failed");
        data["failure"] = json!(self.denial().unwrap_or("receipt_missing"));
        data["receipt_verified"] = json!(false);
        data["sent_to_liftgate"] = json!(false);
        data
    }

    /// Validate the reply against this attempt including provider, model,
    /// originating request and physical protocol. Never forward extra fields.
    pub fn receive(&self, bytes: &[u8], model: &str, protocol: &str) -> Option<Value> {
        let mut receipt =
            detail(bytes, self.data["id"].as_str()?, self.data["usage_id"].as_str()?)?;
        // Liftgate may run a Claude Code away recap on Haiku. An
        // ordinary model mismatch must still invalidate the receipt.
        let wire_model = receipt.get("recap_for_model").unwrap_or(&receipt["model"]);
        if wire_model != model
            || receipt["protocol"] != protocol
            || ["source", "source_model", "source_usage_id", "requested_model"]
                .iter()
                .any(|&k| receipt[k] != self.data[k])
        {
            return None;
        }
        self.note_echoes(&mut receipt);
        receipt["ownership"] = self.data["ownership"].clone();
        receipt["sent_to_liftgate"] = json!(true);
        Some(receipt)
    }
}
fn allowed(v: &Value, options: &[&str]) -> bool {
    v.as_str().is_some_and(|s| options.contains(&s))
}
fn small_number(v: &Value) -> bool {
    v.as_u64().is_some_and(|n| n < (1u64 << 53))
}

/// Decode only the administrator-facing subset. No untrusted free-form errors,
/// file paths, HTTP values, tool arguments or prompt content are passed
/// through.
pub fn detail(bytes: &[u8], id: &str, usage: &str) -> Option<Value> {
    if !valid_pair(id, usage) || bytes.is_empty() || bytes.len() > 4096 || !bytes.is_ascii() {
        return None;
    }
    let v: Value = serde_json::from_slice(bytes).ok()?;
    let stages = ["fresh", "P0", "P1", "P2", "P3"];
    if v["id"] != id
        || v["usage_id"] != usage
        || v["instance"] != "claude-code"
        || !allowed(&v["protocol"], &["anthropic_messages", "openai_responses"])
        || !allowed(&v["source"], &["grok", "kiro", "liftgate", "client", "other", "unknown"])
        || !allowed(&v["stage"], &stages)
        || (!v["failed_stage"].is_null() && !allowed(&v["failed_stage"], &stages))
        || !allowed(&v["status"], &[
            "loading",
            "running",
            "waiting",
            "completed",
            "failed",
            "cancelled",
        ])
        || !allowed(&v["files"], &["none", "staging", "present", "reclaimed", "cleanup_failed"])
        || !v["model"]
            .as_str()
            .is_some_and(|s| s.starts_with("claude-") && safe_name(s))
        || !v["requested_model"].as_str().is_some_and(safe_name)
        || (!v["source_model"].is_null() && !v["source_model"].as_str().is_some_and(safe_name))
        || (!v["source_usage_id"].is_null() && !v["source_usage_id"].as_str().is_some_and(usage_id))
        || (!v["failure"].is_null()
            && !allowed(&v["failure"], &[
                "invalid_batch",
                "attachment_limit",
                "input_limit",
                "incomplete_read",
                "reader_unavailable",
                "scope_conflict",
                "mixed_source",
                "unverified_login",
                "history_too_large",
                "context_limit",
                "storage_unavailable",
                "capacity",
                "integrity",
                "not_acknowledged",
                "instance_busy",
                "five_hour_limit",
                "seven_day_limit",
                "unverified_fork",
                "rejected",
                "interrupted",
                "cancelled",
                "upstream",
                "expired",
                "invalid_reference",
                "replay",
            ]))
    {
        return None;
    }
    let mut out = json!({"receipt_verified":true});
    if let Some(value) = v.get("recap_for_model").filter(|value| !value.is_null()) {
        let from = value.as_str()?;
        if !safe_name(from)
            || !from.starts_with("claude-")
            || v["model"] != "claude-haiku-5-5"
            || v["model"] == from
        {
            return None;
        }
        out["recap_for_model"] = value.clone();
    }
    if let Some(reference) = v.get("session_ref").filter(|s| !s.is_null()) {
        let value = reference.as_str()?;
        if value.len() != 24
            || !value
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return None;
        }
        out["session_ref"] = reference.clone();
    }
    for k in [
        "id",
        "usage_id",
        "source_usage_id",
        "source",
        "source_model",
        "requested_model",
        "instance",
        "model",
        "protocol",
        "stage",
        "failed_stage",
        "status",
        "failure",
        "files",
    ] {
        out[k] = v[k].clone();
    }
    for k in [
        "messages",
        "calls",
        "results",
        "tools",
        "images",
        "estimated_tokens",
        "file_bytes",
        "created_ms",
        "accessed_ms",
        "acknowledged_ms",
        "elapsed_ms",
        "deleted_ms",
        "retired_ms",
        "reclaim_ms",
    ] {
        if !v[k].is_null() && !small_number(&v[k]) {
            return None;
        }
        out[k] = v[k].clone();
    }
    if let Some(t) = v["transfer"].as_object() {
        if !t.get("trigger").is_some_and(|n| {
            allowed(n, &[
                "ordinary",
                "live",
                "resume",
                "external_tools",
                "input_limit",
                "both",
                "large_history",
                "large_tool_history",
            ])
        }) {
            return None;
        }
        let mut transfer = json!({"trigger":t.get("trigger")});
        // Keep an otherwise valid receipt if a newer peer adds a reason.
        // Never copy free-form upstream diagnostics into Usage.
        if let Some(code) = t.get("tool_match_failure").filter(|v| allowed(v, &[
            "no_waiter", "already_received", "model_changed", "instructions_changed", "response_mismatch", "prefix_changed", "proof_missing", "issuer_mismatch", "parent_mismatch", "history_length", "batch_changed", "not_results_only", "image_count", "duplicate_result", "incomplete_batch", "ambiguous_turn"
        ])) {
            transfer["tool_match_failure"] = code.clone();
        }
        let tags: &[(&str, &[&str])] = &[
            ("method", &[
                "direct",
                "live_tool",
                "live_prefix",
                "native_resume",
                "transcript_fork",
                "inline_history",
                "reader",
            ]),
            ("reuse", &[
                "first_turn",
                "awaiting_tool",
                "exact_prefix",
                "verified_checkpoint",
                "no_checkpoint",
                "ambiguous",
                "foreign_results",
                "expired_tool_results",
                "compacted_tool",
                "auxiliary_history",
                "no_text_boundary",
                "large_delta",
            ]),
            ("summary_source", &["transcript"]),
            ("text_source", &["display", "stop", "transcript"]),
        ];
        for &(field, values) in tags {
            if let Some(value) = t.get(field).filter(|v| !v.is_null()) {
                if !allowed(value, values) {
                    return None;
                }
                transfer[field] = value.clone();
            }
        }
        for k in [
            "normalized_bytes",
            "paste_limit",
            "input_limit",
            "prompt_bytes",
            "image_count",
            "image_bytes",
            "image_count_limit",
            "image_bytes_limit",
            "prepared_count",
            "prepared_bytes",
            "removed",
            "removed_bytes",
            "optimized",
            "submitted_ms",
            "matched_messages",
            "delta_messages",
            "archived_images",
            "pruned_prefix_images",
            "reader_calls",
            "first_summary_ms",
            "first_text_ms",
            "first_tool_ms",
            "reader_bytes",
            "reader_parts",
            "confirmed_parts",
        ] {
            if let Some(n) = t.get(k) {
                if !n.is_null() && !small_number(n) {
                    return None;
                }
                transfer[k] = n.clone();
            }
        }
        if let Some(usage) = t.get("native_usage").filter(|v| !v.is_null()) {
            let mut projected = json!({});
            for k in ["inputTokens", "outputTokens", "cachedReadTokens", "cachedWriteTokens"] {
                let n = usage.get(k)?;
                if !small_number(n) {
                    return None;
                }
                projected[k] = n.clone();
            }
            transfer["native_usage"] = projected;
        }
        for k in ["count_exceeded", "bytes_exceeded", "usage_shared"] {
            if let Some(b) = t.get(k) {
                transfer[k] = json!(b.as_bool()?);
            }
        }
        if let Some(log) = t.get("terminal").filter(|v| !v.is_null()) {
            let mut proof = json!({});
            for field in ["prepare_ms", "paste_ms", "pasted_bytes", "ack_ms"] {
                let value = &log[field];
                if !(small_number(value) || field == "ack_ms" && value.is_null()) {
                    return None;
                }
                proof[field] = value.clone();
            }
            for field in ["suffix_visible", "enter_sent", "hook_received"] {
                proof[field] = json!(log[field].as_bool()?);
            }
            if !log["issue"].is_null()
                && !allowed(&log["issue"], &[
                    "prepare_timeout",
                    "paste_timeout",
                    "suffix_timeout",
                    "ack_timeout",
                    "image_prefix",
                    "text_mismatch",
                    "missing_expectation",
                    "session_mismatch",
                    "prompt_mismatch",
                    "invalid_callback",
                    "unexpected_callback",
                    "hook_size",
                    "hook_queue",
                ])
            {
                return None;
            }
            proof["issue"] = log["issue"].clone();
            if log.get("hook_text_bytes").is_some() || log.get("first_difference_byte").is_some() {
                let size = &log["hook_text_bytes"];
                let offset = &log["first_difference_byte"];
                if log["issue"] != "text_mismatch"
                    || !small_number(size)
                    || offset.as_u64()? > size.as_u64()?.min(log["pasted_bytes"].as_u64()?)
                {
                    return None;
                }
                proof["hook_text_bytes"] = size.clone();
                proof["first_difference_byte"] = offset.clone();
            }
            transfer["terminal"] = proof;
        }
        out["transfer"] = transfer;
    }
    Some(out)
}

#[cfg(test)]
mod tests;
