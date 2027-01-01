//! Decode CreateResponse SSE and normalize provider errors.
//! Encoding belongs exclusively to the canonical request compiler.

mod arguments;
mod functions;
mod snapshots;
mod terminal;

use std::collections::BTreeMap;

use anyhow::{bail, Context};
use functions::Call;
use serde_json::{json, Map, Value};
use snapshots::{index, Ledger};
pub use terminal::TerminalReceipt;

use crate::wire::{
    AssistantResponseEvent, CodeReferenceEvent, ContextUsageEvent, Event, MetadataEvent,
    MeteringEvent, ReasoningContentEvent, RefusalDetails, ResponsesRefusal, StopDetails,
    TokenUsage, ToolUseEvent,
};

pub fn normalized_error(status: u16, body: &Value) -> (String, Value) {
    let error = body.get("error").unwrap_or(body);
    let mut code = error["code"]
        .as_str()
        .or_else(|| error["reason"].as_str())
        .unwrap_or_default();
    let mut kind = error["type"]
        .as_str()
        .or_else(|| error["__type"].as_str())
        .unwrap_or_default();
    if kind.is_empty()
        && [
            "invalid_request",
            "not_found",
            "too_many_requests",
            "insufficient_quota",
            "server_error",
            "model_error",
        ]
        .contains(&code)
    {
        kind = code;
        code = "";
    }
    let kind = kind.to_ascii_lowercase();
    let reason = if status == 413 {
        "CONTENT_LENGTH_EXCEEDS_THRESHOLD"
    } else {
        match code {
            "context_length_exceeded" => "CONTENT_LENGTH_EXCEEDS_THRESHOLD",
            "model_not_found" => "INVALID_MODEL_ID",
            "invalid_function_parameters" => "TOOL_SCHEMA_INVALID",
            "invalid_json" => "REQUEST_BODY_INVALID_JSON",
            "kiro:model_requires_user_opt_in" => "MODEL_REQUIRES_USER_OPT_IN",
            "server_is_overloaded" => "MODEL_TEMPORARILY_UNAVAILABLE",
            "rate_limit_exceeded" => "USER_REQUEST_RATE_EXCEEDED",
            other => other,
        }
    };
    let reason = if reason.starts_with("kiro:") {
        reason.trim_start_matches("kiro:").to_ascii_uppercase()
    } else {
        reason.to_string()
    };
    let exception = if status == 429
        || kind == "too_many_requests"
        || kind.contains("throttl")
        || code == "rate_limit_exceeded"
    {
        "ThrottlingException"
    } else if status == 402
        || kind.contains("quota")
        || kind.contains("insufficient")
        || code == "credit_balance_exhausted"
    {
        "ServiceQuotaExceededException"
    } else if code == "kiro:model_requires_user_opt_in" || kind == "not_found" {
        "ValidationException"
    } else if status == 403 || kind.contains("access") || code == "access_denied" {
        "AccessDeniedException"
    } else if matches!(status, 400 | 413)
        || kind.contains("invalid")
        || kind.contains("validation")
        || matches!(
            code,
            "model_not_found" | "context_length_exceeded" | "kiro:model_requires_user_opt_in"
        )
        || code.starts_with("invalid_")
        || code.starts_with("unsupported_")
        || code.starts_with("missing_")
    {
        "ValidationException"
    } else if status == 503 || code == "server_is_overloaded" {
        "ServiceUnavailableException"
    } else {
        "InternalServerException"
    };
    let mut output = json!({"__type":exception,"message":error["message"].as_str().or_else(|| error["Message"].as_str()).unwrap_or("CreateResponse failed")});
    output["createResponseError"] = error.clone();
    if !reason.is_empty() {
        output["reason"] = json!(reason);
    } else if kind == "model_error" {
        output["reason"] = json!("MODEL_TEMPORARILY_UNAVAILABLE");
    }
    if let Some(retry) = body.get("retryAfterMilliseconds") {
        output["retryAfterMilliseconds"] = retry.clone();
    }
    (exception.into(), output)
}

// Some peers report the item status only in the final response snapshot.
// An absent snapshot is common for streamed calls. An explicit failure is
// authoritative even if function_call_arguments.done arrived first.
fn unfinished_call(item: &Value) -> bool {
    item["type"] == "function_call"
        && item
            .get("status")
            .is_some_and(|status| !status.is_null() && status != "completed")
}

fn unfinished_message(item: &Value) -> bool {
    item["type"] == "message"
        && item
            .get("status")
            .is_some_and(|status| !status.is_null() && status != "completed")
}

#[derive(Default)]
pub struct Decoder {
    pending: Vec<u8>,
    ledger: Box<Ledger>,
    calls: BTreeMap<usize, Call>,
    call_ids: BTreeMap<String, usize>,
    argument_bytes: usize,
    announced_model: Option<String>,
    terminal_model: Option<String>,
    receipt: Option<Box<TerminalReceipt>>,
    conflict: Option<String>,
    discarded_bytes: usize,
    terminal: bool,
    refusal_seen: bool,
    message_incomplete: bool,
    refusal_text: String,
}

const MAX_REFUSAL_TEXT_BYTES: usize = 16 * 1024;

fn append_refusal_text(buffer: &mut String, text: &str) {
    let remaining = MAX_REFUSAL_TEXT_BYTES.saturating_sub(buffer.len());
    buffer.push_str(&text[..text.floor_char_boundary(remaining)]);
}

impl Decoder {
    /// Identity reported by the upstream, when present. Never infer one from
    /// a requested model, an item of user content or a fallback target.
    pub fn reported_models(&self) -> [Option<&str>; 2] {
        [self.announced_model.as_deref(), self.terminal_model.as_deref()]
    }

    pub fn push(&mut self, bytes: &[u8]) -> anyhow::Result<Vec<Event>> {
        let mut output = Vec::new();
        for part in bytes.split_inclusive(|byte| *byte == b'\n') {
            if self.pending.len().saturating_add(part.len()) > 4 * 1024 * 1024 {
                bail!("CreateResponse SSE line exceeds 4 MiB");
            }
            self.pending.extend_from_slice(part);
            if part.last() == Some(&b'\n') {
                let line = std::mem::take(&mut self.pending);
                self.line(&line, &mut output)?;
            }
        }
        Ok(output)
    }

    pub fn finish(&mut self) -> anyhow::Result<Vec<Event>> {
        let mut output = Vec::new();
        let line = std::mem::take(&mut self.pending);
        if !line.is_empty() {
            self.line(&line, &mut output)?;
        }
        if !self.terminal {
            bail!("CreateResponse stream ended before a terminal response event");
        }
        Ok(output)
    }

    fn line(&mut self, line: &[u8], output: &mut Vec<Event>) -> anyhow::Result<()> {
        if self.terminal {
            return Ok(());
        }
        if self.conflict.is_some() || self.refusal_seen {
            self.discarded_bytes = self.discarded_bytes.saturating_add(line.len());
            if self.discarded_bytes > 8 * 1024 * 1024 {
                bail!("CreateResponse did not settle after refusal or stream conflict");
            }
        }
        let line = std::str::from_utf8(line).context("invalid CreateResponse SSE UTF-8")?;
        let Some(data) = line.strip_prefix("data:").map(str::trim) else {
            return Ok(());
        };
        if data.is_empty() || data == "[DONE]" {
            return Ok(());
        }
        // The stable IDE ignores malformed/auxiliary data lines. A stream
        // still needs a terminal response event before it can finish.
        let Ok(value) = serde_json::from_str::<Value>(data) else {
            return Ok(());
        };
        // After a contradiction do not forward further content. Drain only
        // to a bounded terminal receipt, so a billed error remains visible.
        let terminal = matches!(
            value["type"].as_str(),
            Some(
                "response.completed"
                    | "response.incomplete"
                    | "response.failed"
                    | "response.cancelled"
                    | "error"
            )
        );
        if !terminal && self.conflict.is_none() {
            self.observe_refusal(&value);
            // A refusal is authoritative even when the final receipt omits
            // the output. Keep draining to settle, never publish later tools.
            if self.refusal_seen {
                return Ok(());
            }
        }
        if self.conflict.is_none() {
            let start = output.len();
            match self.event(&value, output) {
                Ok(()) => return Ok(()),
                Err(error) if !terminal && self.ledger.is_empty() => return Err(error),
                Err(error) => {
                    output.truncate(start);
                    self.conflict = Some(error.to_string());
                },
            }
        }
        if terminal {
            self.settle(&value, "conflict");
            let response = if value["type"] == "error" { &value } else { &value["response"] };
            if response["usage"].is_object() {
                emit_usage(MetadataEvent::default(), &response["usage"], false, output);
            }
            output.push(Event::Error {
                error_code: "InconsistentResponseStream".into(),
                error_message: self
                    .conflict
                    .take()
                    .context("missing CreateResponse validation failure")?,
            });
            self.terminal = true;
        }
        Ok(())
    }

    fn event(&mut self, value: &Value, output: &mut Vec<Event>) -> anyhow::Result<()> {
        match value["type"].as_str().unwrap_or_default() {
            "response.created" => {
                if let Some(model) = value["response"]["model"]
                    .as_str()
                    .filter(|id| !id.is_empty() && id.len() <= 1024)
                {
                    self.announced_model.get_or_insert_with(|| model.to_owned());
                }
            },
            "response.output_text.delta" | "response.output_text.done" => {
                self.ledger.text_event(value, output)?;
            },
            "response.content_part.done" if value["part"]["type"] == "output_text" => {
                self.ledger.text_event(value, output)?;
            },
            "response.output_item.added" | "response.output_item.done"
                if value["item"]["type"] == "message" =>
            {
                let item = &value["item"];
                let position = index(value, "output_index")?;
                if value["type"] == "response.output_item.added" {
                    self.ledger.slot(
                        snapshots::Kind::Message,
                        position,
                        snapshots::identifier(item, "id")?,
                    )?;
                } else {
                    self.message_incomplete |= unfinished_message(item);
                    self.ledger.message(item, position, output)?;
                }
            },
            "response.reasoning_text.delta" | "response.reasoning.delta" => {
                output.push(Event::ReasoningContent(ReasoningContentEvent {
                    text: value["delta"].as_str().map(str::to_owned),
                    ..Default::default()
                }));
            },
            "response.output_item.done" if value["item"]["type"] == "reasoning" => {
                if let Some(encoded) = value["item"]["encrypted_content"].as_str() {
                    if let Ok(seal) = serde_json::from_str::<Value>(encoded) {
                        if let Some(redacted) =
                            seal["redactedContent"].as_str().filter(|s| !s.is_empty())
                        {
                            output.push(Event::ReasoningContent(ReasoningContentEvent {
                                redacted_content: Some(redacted.to_owned()),
                                ..Default::default()
                            }));
                        } else if let Some(signature) = seal
                            .pointer("/reasoningText/signature")
                            .and_then(Value::as_str)
                        {
                            output.push(Event::ReasoningContent(ReasoningContentEvent {
                                signature: Some(signature.to_owned()),
                                ..Default::default()
                            }));
                        }
                    }
                }
            },
            "response.output_item.added" | "response.output_item.done"
                if value["item"]["type"] == "function_call" =>
            {
                self.function_item(
                    &value["item"],
                    index(value, "output_index")?,
                    value["type"] == "response.output_item.added",
                    output,
                )?;
            },
            "response.function_call_arguments.delta" | "response.function_call_arguments.done" => {
                self.function_arguments(value, output)?;
            },
            "response.completed" | "response.incomplete" => self.complete(value, output)?,
            "error" | "response.failed" | "response.cancelled" => {
                let error = if value["type"] == "error" {
                    value.get("error").unwrap_or(value)
                } else {
                    &value["response"]["error"]
                };
                let response = if value["type"] == "error" { value } else { &value["response"] };
                self.settle(value, "upstream_error");
                self.failure(response, error, output);
            },
            "kiro:code_reference.added" => {
                let references: Vec<_> = value["annotations"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|v| v.get("type").is_none_or(|t| t == "kiro:code_reference"))
                    .map(|v| {
                        let mut out = Map::new();
                        for (source, target) in [
                            ("license_name", "licenseName"),
                            ("repository", "repository"),
                            ("url", "url"),
                            ("recommendation_content_span", "recommendationContentSpan"),
                        ] {
                            if let Some(value) = v.get(source) {
                                out.insert(target.into(), value.clone());
                            }
                        }
                        Value::Object(out)
                    })
                    .collect();
                if !references.is_empty() {
                    output.push(Event::CodeReference(CodeReferenceEvent { references }));
                }
            },
            _ => {},
        }
        Ok(())
    }

    fn observe_refusal(&mut self, value: &Value) {
        match value["type"].as_str() {
            Some("response.refusal.delta") => {
                self.refusal_seen = true;
                if let Some(delta) = value["delta"].as_str() {
                    append_refusal_text(&mut self.refusal_text, delta);
                }
            },
            Some("response.refusal.done") => self.refusal_snapshot(value),
            Some("response.content_part.added" | "response.content_part.done")
                if value["part"]["type"] == "refusal" =>
            {
                self.refusal_snapshot(&value["part"])
            },
            Some("response.output_item.added" | "response.output_item.done") => {
                self.observe_message_refusal(&value["item"]);
            },
            _ => {},
        }
    }

    fn observe_message_refusal(&mut self, item: &Value) {
        for part in item["content"].as_array().into_iter().flatten() {
            if part["type"] == "refusal" {
                self.refusal_snapshot(part);
            }
        }
    }

    fn refusal_snapshot(&mut self, part: &Value) {
        self.refusal_seen = true;
        // Keep the first refusal on a contradiction. A cumulative snapshot
        // may only complete an exact prefix, never replace or repeat it.
        if let Some(tail) = part["refusal"]
            .as_str()
            .and_then(|text| text.strip_prefix(self.refusal_text.as_str()))
        {
            append_refusal_text(&mut self.refusal_text, tail);
        }
    }

    fn complete(&mut self, value: &Value, output: &mut Vec<Event>) -> anyhow::Result<()> {
        let response = &value["response"];
        if !response.is_object() {
            bail!("missing CreateResponse terminal response");
        }
        if let Some(model) = response["model"].as_str().filter(|m| !m.is_empty()) {
            if model.len() > 1024 {
                bail!("invalid CreateResponse model identifier");
            }
            self.terminal_model = Some(model.to_owned());
        }
        let status = &response["status"];
        let error = terminal::error_shape(response.get("error"));
        let placeholder =
            error == "empty" && status == "completed" && value["type"] == "response.completed";
        if matches!(status.as_str(), Some("failed" | "cancelled" | "canceled"))
            || !matches!(error, "absent" | "null" | "empty")
        {
            self.settle(value, "upstream_error");
            self.failure(response, &response["error"], output);
            return Ok(());
        }
        // Kiro also closes a successful tool response with requires_action.
        // This is a handoff to the client, never a generic text completion.
        let handoff = value["type"] == "response.completed" && status == "requires_action";
        if (!status.is_null() && status != "completed" && status != "incomplete" && !handoff)
            || (error == "empty" && !placeholder)
        {
            bail!("CreateResponse terminal status does not confirm completion");
        }
        let incomplete_reason = response
            .pointer("/incomplete_details/reason")
            .and_then(Value::as_str);
        let filtered = incomplete_reason == Some("content_filter");
        let items = response
            .get("output")
            .map(|v| {
                v.as_array()
                    .context("invalid CreateResponse output snapshot")
            })
            .transpose()?
            .map_or(&[][..], Vec::as_slice);
        for item in items {
            self.observe_message_refusal(item);
        }
        let observed_refusal = filtered || self.refusal_seen;
        let incomplete = value["type"] == "response.incomplete"
            || response["status"] == "incomplete"
            || incomplete_reason.is_some()
            || self.message_incomplete
            || items.iter().any(unfinished_message);
        let completed = !incomplete && !observed_refusal && !items.iter().any(unfinished_call);
        if !observed_refusal {
            for (position, item) in items.iter().enumerate() {
                match item["type"].as_str() {
                    Some("message") if completed || incomplete => {
                        self.ledger.message(item, Some(position as u64), output)?;
                    },
                    Some("function_call") if completed => {
                        self.function_item(item, Some(position as u64), false, output)?;
                    },
                    _ => {},
                }
            }
        }
        let tools_complete =
            completed && !self.calls.is_empty() && self.calls.values().all(|call| !call.incomplete);
        if handoff
            && !observed_refusal
            && !incomplete
            && (!tools_complete || !self.calls.values().all(functions::Call::confirmed_action))
        {
            bail!("CreateResponse requires_action lacks a complete group of client calls");
        }
        if tools_complete {
            self.close_functions(&response["output"], output)?;
        }
        let reason = if filtered {
            "CONTENT_FILTERED"
        } else if incomplete {
            match incomplete_reason {
                Some("max_output_tokens") => "MAX_TOKENS",
                Some("compaction_required_for_model_handoff") => {
                    "COMPACTION_REQUIRED_FOR_MODEL_HANDOFF"
                },
                _ => "INCOMPLETE",
            }
        } else if tools_complete {
            // Responses completes the response even when it is the client's
            // turn to run tools. Keep that handoff in Messages and SSE.
            "TOOL_USE"
        } else {
            "END_TURN"
        };
        let mut metadata = MetadataEvent {
            stop_reason: Some(reason.to_owned()),
            ..Default::default()
        };
        if observed_refusal {
            metadata.stop_details = Some(StopDetails {
                responses_refusal: Some(ResponsesRefusal {
                    terminal_event: value["type"].as_str().unwrap_or_default().into(),
                    response_id: response["id"].as_str().map(str::to_owned),
                    incomplete_reason: incomplete_reason.map(str::to_owned),
                    text: (!self.refusal_text.is_empty()).then(|| self.refusal_text.clone()),
                }),
                refusal: filtered.then(|| RefusalDetails {
                    category: Some("content_filter".to_owned()),
                    ..Default::default()
                }),
            });
            if !filtered && !self.refusal_text.is_empty() {
                output.push(Event::AssistantResponse(AssistantResponseEvent {
                    content: std::mem::take(&mut self.refusal_text),
                    ..Default::default()
                }));
            }
        }
        emit_usage(metadata, &response["usage"], filtered, output);
        self.settle(
            value,
            if observed_refusal {
                "refused"
            } else if incomplete {
                "incomplete"
            } else if tools_complete {
                "tools"
            } else if !self.calls.is_empty() || items.iter().any(unfinished_call) {
                "withheld"
            } else {
                "text"
            },
        );
        self.terminal = true;
        Ok(())
    }

    fn failure(&mut self, response: &Value, error: &Value, output: &mut Vec<Event>) {
        if let Some(model) = response["model"]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 1024)
        {
            self.terminal_model = Some(model.to_owned());
        }
        if response["usage"].is_object() {
            emit_usage(MetadataEvent::default(), &response["usage"], false, output);
        }
        let (kind, payload) = normalized_error(0, error);
        output.push(Event::Exception {
            exception_type: kind,
            message: payload.to_string(),
        });
        self.terminal = true;
    }
}

fn emit_usage(mut metadata: MetadataEvent, usage: &Value, filtered: bool, output: &mut Vec<Event>) {
    if let (Some(input), Some(output_tokens)) =
        (usage["input_tokens"].as_u64(), usage["output_tokens"].as_u64())
    {
        let cached = usage
            .pointer("/input_tokens_details/cached_tokens")
            .and_then(Value::as_u64)
            .unwrap_or_default()
            .min(input);
        metadata.token_usage = Some(TokenUsage {
            uncached_input_tokens: input - cached,
            cache_read_input_tokens: cached,
            output_tokens,
            total_tokens: usage["total_tokens"].as_u64(),
            ..Default::default()
        });
    }
    let refusal_metadata = if filtered {
        Some(metadata)
    } else {
        output.push(Event::Metadata(metadata));
        None
    };
    if let Some(percent) = usage["kiro:context_usage_percentage"]
        .as_f64()
        .filter(|n| n.is_finite())
    {
        output.push(Event::ContextUsage(ContextUsageEvent {
            context_usage_percentage: percent,
        }));
    }
    let credits = &usage["kiro:credits"];
    if let Some(amount) = credits["value"]
        .as_f64()
        .filter(|n| n.is_finite() && *n >= 0.0)
    {
        output.push(Event::Metering(MeteringEvent {
            // Responses identifies credits by field name. Generate has a
            // generic metering event and must still supply its own unit.
            unit: match credits.get("unit") {
                None => Some("credit".into()),
                Some(unit) => unit.as_str().map(str::to_owned),
            },
            _unit_plural: credits["unit_plural"].as_str().map(str::to_owned),
            usage: Some(amount),
        }));
    }
    // The native stream stops at a typed refusal. Deliver any
    // terminal usage observations before that outcome.
    if let Some(metadata) = refusal_metadata {
        output.push(Event::Metadata(metadata));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(events: &[Value]) -> Vec<Event> {
        let input: Vec<u8> = events
            .iter()
            .flat_map(|value| format!("data: {value}\r\n\r\n").into_bytes())
            .collect();
        let mut decoder = Decoder::default();
        let mut decoded = Vec::new();
        // Splits UTF-8, JSON and CRLF at arbitrary boundaries.
        for byte in input {
            decoded.extend(decoder.push(&[byte]).expect("valid fixture"));
        }
        decoded.extend(decoder.finish().expect("valid fixture"));
        decoded
    }

    #[test]
    fn snapshot_tails_are_delivered_once_before_usage_and_tool_handoff() {
        let message = json!({"type":"message","role":"assistant","id":"m0","content":[
            {"type":"output_text","text":"检查完毕"},{"type":"output_text","text":"。"}
        ]});
        let call = json!({"type":"function_call","id":"t1","call_id":"same","name":"inspect","arguments":r#"{"a":1}"#,"status":"completed"});
        let terminal = json!({"type":"response.completed","response":{
            "output":[message,call,{"type":"function_call","id":"t2","call_id":"parallel","name":"read","arguments":"{}"}],
            "usage":{"input_tokens":8,"output_tokens":2,"kiro:credits":{"value":0.25}}
        }});
        let events = decode(&[
            json!({"type":"response.output_item.added","output_index":0,"item":{"id":"m0","type":"message","content":[]}}),
            json!({"type":"response.output_text.delta","item_id":"m0","delta":"检查"}),
            json!({"type":"response.output_text.done","output_index":0,"text":"检查完"}),
            json!({"type":"response.output_item.done","item":message}),
            json!({"type":"response.output_item.added","output_index":1,"item":{"id":"t1","call_id":"same","type":"function_call","name":"inspect"}}),
            json!({"type":"response.function_call_arguments.delta","item_id":"t1","delta":r#"{"a":"#}),
            json!({"type":"response.function_call_arguments.done","output_index":1,"arguments":r#"{"a":1}"#}),
            json!({"type":"response.output_item.done","item":call}),
            terminal.clone(),
            terminal,
        ]);
        let mut text = String::new();
        let mut arguments = String::new();
        let mut stopped = vec![];
        let mut credits = vec![];
        let mut usage = vec![];
        for event in events {
            match event {
                Event::AssistantResponse(fragment) => text.push_str(&fragment.content),
                Event::ToolUse(call) if call.stop => stopped.push(call.tool_use_id),
                Event::ToolUse(call) if call.tool_use_id == "same" => {
                    arguments.push_str(&call.input)
                },
                Event::Metering(amount) => credits.push(amount.credit_usage()),
                Event::Metadata(meta) => {
                    assert_eq!(meta.stop_reason.as_deref(), Some("TOOL_USE"));
                    usage.push(meta.token_usage.map(|u| u.output_tokens));
                },
                _ => {},
            }
        }
        assert_eq!(text, "检查完毕。");
        assert_eq!(arguments, r#"{"a":1}"#);
        assert_eq!(stopped, ["same", "parallel"]);
        assert_eq!(credits, [Some(0.25)]);
        assert_eq!(usage, [Some(2)]);
    }

    #[test]
    fn contradictory_snapshots_or_unaddressed_parallel_arguments_never_complete_a_tool() {
        let start = json!({"type":"response.output_item.added","output_index":1,"item":{
            "type":"function_call","id":"i","name":"inspect","call_id":"one","arguments":"{}"
        }});
        for last in [
            json!({"type":"response.function_call_arguments.delta","delta":"unassigned"}),
            json!({"type":"response.function_call_arguments.done","item_id":"i","arguments":"{\"different\":true}"}),
            json!({"type":"response.function_call_arguments.delta","output_index":0,"item_id":"i","delta":"wrong slot"}),
            json!({"type":"response.output_item.done","item":{"type":"function_call","id":"i","call_id":"two"}}),
            json!({"type":"response.output_item.done","item":{"type":"function_call","id":"i","name":"wrong"}}),
            json!({"type":"response.output_item.added","item":{"type":"function_call","id":"duplicate","call_id":"one","name":"inspect"}}),
            json!({"type":"response.output_text.done","output_index":1,"text":"wrong kind"}),
            json!({"type":"response.completed","response":{"output":[{"type":"function_call","id":"k","name":"read","arguments":"{"}]}}),
        ] {
            let mut decoder = Decoder::default();
            let other = json!({"type":"response.output_item.added","output_index":0,"item":{
                "type":"function_call","id":"k","call_id":"two","name":"read"
            }});
            let events = decoder
                .push(format!("data: {start}\ndata: {other}\n").as_bytes())
                .expect("prefix");
            assert!(!events.iter().any(|e| matches!(e, Event::ToolUse(_))));
            let mut drained = decoder
                .push(format!("data: {last}\n").as_bytes())
                .expect("drain");
            let receipt = json!({"type":"response.completed","response":{"usage":{"kiro:credits":{"value":0.2}}}});
            drained.extend(
                decoder
                    .push(format!("data: {receipt}\n").as_bytes())
                    .expect("settle"),
            );
            assert!(matches!(drained.last(), Some(Event::Error { .. })), "{last}");
            assert!(!drained.iter().any(|e| matches!(e, Event::ToolUse(_))));
            if last["type"] != "response.completed" {
                assert!(drained
                    .iter()
                    .any(|e| matches!(e,Event::Metering(c) if c.credit_usage()==Some(0.2))));
            }
        }
        let mut decoder = Decoder::default();
        let partial = json!({"type":"response.output_text.delta","delta":"already sent"});
        let end = json!({"type":"response.output_text.done","text":"something else"});
        let denied = decoder
            .push(format!("data: {partial}\ndata: {end}\ndata: {partial}\n").as_bytes())
            .expect("drain");
        assert!(matches!(denied.as_slice(), [Event::AssistantResponse(_)]));
        assert!(decoder.finish().is_err());
    }

    #[test]
    fn parallel_function_batches_use_output_order_and_require_complete_arguments() {
        let first = json!({"type":"response.output_item.done","output_index":0,
            "item":{"type":"function_call","id":"i0","name":"one","arguments":"{}"}});
        let second = json!({"type":"response.output_item.added","output_index":1,
            "item":{"type":"function_call","id":"i1","name":"two"}});
        let delta =
            json!({"type":"response.function_call_arguments.delta","item_id":"i1","delta":"{}"});
        let end = json!({"type":"response.completed","response":{}});
        let incomplete = decode(&[second.clone(), first.clone(), delta.clone(), end.clone()]);
        assert!(!incomplete.iter().any(|e| matches!(e, Event::ToolUse(_))));
        assert!(matches!(incomplete.last(), Some(Event::Error { .. })));
        let valid = decode(&[
            second,
            first,
            delta,
            json!({"type":"response.function_call_arguments.done","item_id":"i1","arguments":"{}"}),
            end,
        ]);
        let order: Vec<_> = valid
            .iter()
            .filter_map(|event| match event {
                Event::ToolUse(tool) if tool.stop => Some(tool.tool_use_id.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(order, ["i0", "i1"]);
    }

    #[test]
    fn public_only_declaration_accepts_exact_echo_without_overriding_a_real_item_id() {
        let declaration = json!({"type":"response.output_item.added","item":{"type":"function_call","name":"read","call_id":"a"}});
        let args =
            json!({"type":"response.function_call_arguments.done","item_id":"a","arguments":"{}"});
        let end = json!({"type":"response.completed","response":{"output":[
            {"type":"function_call","id":"native-a","call_id":"a","arguments":"{}"}
        ]}});
        let valid = decode(&[declaration.clone(), args.clone(), end.clone()]);
        assert_eq!(
            valid
                .iter()
                .filter(|v| matches!(v,Event::ToolUse(t) if t.stop && t.tool_use_id=="a"))
                .count(),
            1
        );
        let mut explicit = declaration;
        explicit["item"]["id"] = json!("native-a");
        let mismatch = decode(&[explicit, args, end]);
        assert!(matches!(mismatch.last(), Some(Event::Error { .. })));
        assert!(!mismatch.iter().any(|v| matches!(v, Event::ToolUse(_))));
    }

    #[test]
    fn public_call_ids_match_partial_snapshots_and_cannot_cross_parallel_slots() {
        let a = json!({"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"i0","call_id":"a","name":"read"}});
        let b = json!({"type":"response.output_item.added","output_index":1,"item":{"type":"function_call","call_id":"b","name":"edit"}});
        let end = json!({"type":"response.completed","response":{"output":[
            {"type":"function_call","call_id":"a","arguments":"{}"},
            {"type":"function_call","id":"i1","call_id":"b","arguments":r#"{"x":42}"#}
        ]}});
        let valid = decode(&[
            a.clone(),
            b.clone(),
            json!({"type":"response.function_call_arguments.delta","output_index":1,"call_id":"b","delta":r#"{"x":"#}),
            json!({"type":"response.function_call_arguments.done","call_id":"a","arguments":"{}"}),
            end.clone(),
        ]);
        assert!(valid
            .iter()
            .any(|e| matches!(e,Event::ToolUse(t) if t.tool_use_id=="b"&&t.input==r#"{"x":42}"#)));
        assert_eq!(
            valid
                .iter()
                .filter(|e| matches!(e,Event::ToolUse(t) if t.stop))
                .count(),
            2
        );
        let crossed = decode(&[
            a,
            b,
            json!({"type":"response.function_call_arguments.delta","item_id":"i0","call_id":"b","delta":"{}"}),
            end,
        ]);
        assert!(matches!(crossed.last(), Some(Event::Error { .. })));
        assert!(!crossed.iter().any(|e| matches!(e, Event::ToolUse(_))));
    }

    #[test]
    fn terminal_conflict_discards_the_whole_batch_and_settles_once() {
        for bad in [r#"{"a":1,"a":2}"#, "[]", "{", r#"{"x":123,}"#] {
            let end = json!({"type":"response.completed","response":{"output":[
                {"type":"function_call","id":"a","name":"read","arguments":"{}"},
                {"type":"function_call","id":"b","name":"write","arguments":bad}
            ],"usage":{"input_tokens":2,"output_tokens":1,"kiro:credits":{"value":0.1}}}});
            let events = decode(&[end.clone(), end]);
            assert!(
                matches!(events.as_slice(),[Event::Metadata(m),Event::Metering(c),Event::Error{..}]
                if m.stop_reason.is_none()&&c.credit_usage()==Some(0.1))
            );
        }
    }

    #[test]
    fn never_append_a_missing_prefix_after_later_text_was_sent() {
        let events = decode(&[
            json!({"type":"response.output_text.delta","output_index":0,"content_index":1,"delta":"tail"}),
            json!({"type":"response.completed","response":{"output":[{"type":"message","content":[
                {"type":"output_text","text":"leading"},{"type":"output_text","text":"tail"}
            ]}]}}),
        ]);
        assert!(
            matches!(events.as_slice(),[Event::AssistantResponse(text),Event::Error{..}] if text.content=="tail")
        );
    }

    #[test]
    fn failed_terminal_preserves_billed_usage_and_never_promotes_failed_output() {
        for kind in ["response.failed", "response.completed"] {
            let end = json!({"type":kind,"response":{"status":"failed",
                "error":{"code":"rate_limit_exceeded","message":"slow down"},
                "output":[{"type":"message","content":[{"type":"output_text","text":"do not emit"}]}],
                "usage":{"input_tokens":14,"input_tokens_details":{"cached_tokens":11},"output_tokens":3,"kiro:credits":{"value":0.03}}
            }});
            let events = decode(&[end.clone(), end]);
            assert!(
                matches!(events.as_slice(),[Event::Metadata(m),Event::Metering(c),Event::Exception{..}]
                if m.stop_reason.is_none() && m.token_usage.is_some_and(|u|
                    u.cache_read_input_tokens==11 && u.uncached_input_tokens==3 && u.output_tokens==3)
                && c.credit_usage()==Some(0.03))
            );
        }
    }

    #[test]
    fn sse_retains_usage_and_interleaved_tool_identity() {
        let events = decode(&[
            json!({"type":"response.output_text.delta","delta":"你好"}),
            json!({"type":"response.output_item.added","item":{"type":"function_call","id":"i1","call_id":"c1","name":"one"}}),
            json!({"type":"response.output_item.added","item":{"type":"function_call","id":"i2","call_id":"c2","name":"two"}}),
            json!({"type":"response.function_call_arguments.delta","item_id":"i1","delta":"{}"}),
            json!({"type":"response.function_call_arguments.done","item_id":"i1","arguments":"{}"}),
            json!({"type":"response.output_item.done","item":{"type":"function_call","id":"i1","arguments":"{}","status":"completed"}}),
            json!({"type":"response.output_item.done","item":{"type":"function_call","id":"i2","arguments":"{}"}}),
            json!({"type":"response.completed","response":{"usage":{"input_tokens":20,"input_tokens_details":{"cached_tokens":5},"output_tokens":3,"kiro:credits":{"value":0.25},"kiro:context_usage_percentage":4}}}),
        ]);
        assert!(events
            .iter()
            .any(|e| matches!(e, Event::ToolUse(t) if t.tool_use_id == "c1" && t.input == "{}")));
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, Event::ToolUse(t) if t.stop))
                .count(),
            2
        );
        assert!(events.iter().any(
            |e| matches!(e, Event::Metadata(m) if m.stop_reason.as_deref() == Some("TOOL_USE")
                && m.token_usage.expect("valid fixture").total_input_tokens() == 20)
        ));
        assert!(events
            .iter()
            .any(|e| matches!(e, Event::Metering(m) if m.usage == Some(0.25))));
    }

    #[test]
    fn completed_arguments_cannot_override_an_incomplete_or_refused_turn() {
        for (item_status, terminal, reason) in [
            ("incomplete", json!({"type":"response.completed","response":{}}), "END_TURN"),
            (
                "completed",
                json!({"type":"response.completed","response":{"output":[{"type":"function_call","id":"i","status":"incomplete"}]}}),
                "END_TURN",
            ),
            (
                "completed",
                json!({"type":"response.incomplete","response":{"incomplete_details":{"reason":"max_output_tokens"}}}),
                "MAX_TOKENS",
            ),
            (
                "completed",
                json!({"type":"response.incomplete","response":{"incomplete_details":{"reason":"content_filter"}}}),
                "CONTENT_FILTERED",
            ),
            (
                "completed",
                json!({"type":"response.completed","response":{"output":[{"content":[{"type":"refusal","refusal":"declined"}]}]}}),
                "END_TURN",
            ),
        ] {
            let events = decode(&[
                json!({"type":"response.output_item.added","item":{"type":"function_call","id":"i","call_id":"c","name":"read"}}),
                json!({"type":"response.function_call_arguments.done","item_id":"i","arguments":"{}"}),
                json!({"type":"response.output_item.done","item":{"type":"function_call","id":"i","status":item_status}}),
                terminal,
            ]);
            assert!(events.iter().any(
                |e| matches!(e, Event::Metadata(m) if m.stop_reason.as_deref() == Some(reason))
            ));
            assert!(!events.iter().any(|e| matches!(e, Event::ToolUse(_))));
        }
    }

    #[test]
    fn oversized_tool_identifiers_cannot_accumulate_or_expand_deltas() {
        for field in ["id", "call_id", "name"] {
            let mut item = json!({"type":"function_call","id":"i","call_id":"c","name":"read"});
            item[field] = json!("x".repeat(1025));
            let mut decoder = Decoder::default();
            let data =
                format!("data: {}\n", json!({"type":"response.output_item.added","item":item}));
            assert!(decoder.push(data.as_bytes()).is_err());
            assert!(decoder.calls.is_empty());
        }
    }

    #[test]
    fn refusal_in_any_message_snapshot_suppresses_an_earlier_call_and_settles_once() {
        let part = json!({"type":"refusal","refusal":"Not allowed"});
        for event in [
            json!({"type":"response.content_part.added","part":part}),
            json!({"type":"response.content_part.done","part":part}),
            json!({"type":"response.output_item.added","item":{"type":"message","content":[part]}}),
            json!({"type":"response.output_item.done","item":{"type":"message","content":[part]}}),
        ] {
            let events = decode(&[
                json!({"type":"response.output_item.done","item":{"type":"function_call","id":"x","name":"edit","arguments":"{}"}}),
                event,
                json!({"type":"response.output_text.delta","delta":"not sent"}),
                json!({"type":"response.completed","response":{"usage":{"kiro:credits":{"value":0.01}}}}),
            ]);
            assert!(!events.iter().any(|v| matches!(v, Event::ToolUse(_))));
            let messages: Vec<_> = events
                .iter()
                .filter_map(|v| match v {
                    Event::AssistantResponse(text) => Some(text.content.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(messages, ["Not allowed"]);
            assert_eq!(
                events
                    .iter()
                    .filter(|v| matches!(v, Event::Metering(_)))
                    .count(),
                1
            );
        }
    }

    #[test]
    fn refusal_snapshot_extends_only_a_verified_prefix() {
        let events = decode(&[
            json!({"type":"response.refusal.delta","delta":"拒"}),
            json!({"type":"response.refusal.done","refusal":"拒绝"}),
            json!({"type":"response.completed","response":{"output":[{"content":[{"type":"refusal","refusal":"contradiction"}]}]}}),
        ]);
        assert!(
            matches!(&events[..], [Event::AssistantResponse(text),Event::Metadata(_)] if text.content=="拒绝")
        );
    }

    #[test]
    fn cancelled_incomplete_or_invalid_snapshots_cannot_authorize_a_tool() {
        for terminal in [
            json!({"type":"response.cancelled","response":{}}),
            json!({"type":"response.completed","response":{"output":{}}}),
            json!({"type":"response.completed","response":{"output":[
                {"type":"function_call","id":"x","name":"edit","arguments":"{}"},
                {"type":"message","status":"incomplete"}
            ]}}),
        ] {
            let mut terminal = terminal;
            terminal["response"]["usage"] = json!({"kiro:credits":{"value":0.01}});
            let events = decode(&[
                json!({"type":"response.output_item.done","item":{"type":"function_call","id":"x","name":"edit","arguments":"{}"}}),
                terminal,
            ]);
            assert!(!events.iter().any(|v| matches!(v, Event::ToolUse(_))));
            assert_eq!(
                events
                    .iter()
                    .filter(|v| matches!(v, Event::Metering(_)))
                    .count(),
                1
            );
            assert!(events.iter().any(|v|matches!(v,Event::Error{..}|Event::Exception{..})
                || matches!(v,Event::Metadata(m) if m.stop_reason.as_deref()==Some("INCOMPLETE"))));
        }
    }

    #[test]
    fn refusal_text_preserves_the_actual_terminal_reason() {
        for (reason, expected) in [(None, "END_TURN"), (Some("max_output_tokens"), "MAX_TOKENS")] {
            let terminal = reason.map_or_else(
                || json!({"type":"response.completed","response":{"id":"resp-1"}}),
                |reason| json!({"type":"response.incomplete","response":{"id":"resp-1","incomplete_details":{"reason":reason}}}),
            );
            let events = decode(&[
                json!({"type":"response.refusal.delta","delta":"SAFE"}),
                json!({"type":"response.refusal.done","refusal":"SAFE"}),
                terminal,
            ]);
            assert!(
                matches!(events.as_slice(), [Event::AssistantResponse(text), Event::Metadata(metadata)]
                if text.content == "SAFE" && metadata.stop_reason.as_deref() == Some(expected)
                && metadata.refusal().is_none()
                && metadata.stop_details.as_ref().and_then(|details| details.responses_refusal.as_ref())
                    .is_some_and(|refusal| refusal.text.as_deref() == Some("SAFE")
                        && refusal.response_id.as_deref() == Some("resp-1")))
            );
        }
    }

    #[test]
    fn explicit_filter_captures_the_reason_without_emitting_refusal_text_as_output() {
        let events = decode(&[
            json!({"type":"response.refusal.done","refusal":"provider refusal explanation"}),
            json!({"type":"response.incomplete","response":{
                "id":"resp-filter","incomplete_details":{"reason":"content_filter"},
                "usage":{"kiro:credits":{"value":0.002}}
            }}),
        ]);
        assert!(matches!(events.as_slice(), [Event::Metering(credits), Event::Metadata(metadata)]
            if credits.usage == Some(0.002)
            && metadata.stop_reason.as_deref() == Some("CONTENT_FILTERED")
            && metadata.refusal().and_then(|details| details.category).as_deref() == Some("content_filter")
            && metadata.stop_details.as_ref().and_then(|details| details.responses_refusal.as_ref())
                .is_some_and(|refusal| refusal.text.as_deref() == Some("provider refusal explanation"))));
        let events = decode(&[json!({"type":"response.incomplete","response":{}})]);
        assert!(matches!(events.as_slice(), [Event::Metadata(metadata)]
            if metadata.stop_reason.as_deref() == Some("INCOMPLETE")));
    }

    #[test]
    fn incomplete_and_error_do_not_complete_open_tools() {
        for terminal in [
            json!({"type":"response.incomplete","response":{"incomplete_details":{"reason":"compaction_required_for_model_handoff"}}}),
            json!({"type":"response.failed","response":{"error":{"code":"rate_limit_exceeded","message":"slow down"}}}),
        ] {
            let events = decode(&[
                json!({"type":"response.output_item.added","item":{"type":"function_call","id":"t","name":"read"}}),
                terminal,
            ]);
            assert!(!events
                .iter()
                .any(|e| matches!(e,Event::ToolUse(t) if t.stop)));
            assert!(events.iter().any(|e| matches!(e,Event::Exception{exception_type,..} if exception_type == "ThrottlingException") || matches!(e,Event::Metadata(m) if m.stop_reason.as_deref() == Some("COMPACTION_REQUIRED_FOR_MODEL_HANDOFF"))));
        }
        assert!(Decoder::default().finish().is_err());
    }
}

#[cfg(test)]
mod error_tests {
    use super::*;
    #[test]
    fn type_only_and_code_only_stream_errors_keep_their_classification() {
        for (kind, expected) in [
            ("too_many_requests", "ThrottlingException"),
            ("invalid_request", "ValidationException"),
            ("not_found", "ValidationException"),
            ("insufficient_quota", "ServiceQuotaExceededException"),
            ("model_error", "InternalServerException"),
        ] {
            for field in ["type", "code"] {
                let (exception, _) =
                    normalized_error(0, &json!({field:kind,"message":"upstream message"}));
                assert_eq!(exception, expected, "{field}={kind}");
            }
        }
        assert_eq!(
            normalized_error(403, &json!({"error":{"code":"kiro:model_requires_user_opt_in"}})).0,
            "ValidationException"
        );
    }
}
