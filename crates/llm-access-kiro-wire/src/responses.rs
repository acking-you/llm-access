//! Decode CreateResponse SSE and normalize provider errors.
//! Encoding belongs exclusively to the canonical request compiler.

use std::collections::BTreeMap;

use anyhow::{bail, Context};
use serde_json::{json, Map, Value};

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

#[derive(Default)]
struct Call {
    id: String,
    name: String,
    has_arguments: bool,
    stopped: bool,
    incomplete: bool,
}

// Some peers report the item status only in the final response snapshot.
// An absent snapshot is common for streamed calls. An explicit failure is
// authoritative even if function_call_arguments.done arrived first.
fn unfinished_call(item: &Value) -> bool {
    item["type"] == "function_call" && item["status"].as_str().is_some_and(|s| s != "completed")
}

#[derive(Default)]
pub struct Decoder {
    pending: Vec<u8>,
    calls: BTreeMap<String, Call>,
    current_call: Option<String>,
    terminal: bool,
    refusal_seen: bool,
    refusal_text: String,
}

const MAX_REFUSAL_TEXT_BYTES: usize = 16 * 1024;

fn append_refusal_text(buffer: &mut String, text: &str) {
    let remaining = MAX_REFUSAL_TEXT_BYTES.saturating_sub(buffer.len());
    buffer.push_str(&text[..text.floor_char_boundary(remaining)]);
}

impl Decoder {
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
        self.event(&value, output)
    }

    fn event(&mut self, value: &Value, output: &mut Vec<Event>) -> anyhow::Result<()> {
        if self.terminal {
            return Ok(());
        }
        match value["type"].as_str().unwrap_or_default() {
            "response.output_text.delta" => {
                output.push(Event::AssistantResponse(AssistantResponseEvent {
                    content: value["delta"].as_str().context("invalid CreateResponse text delta")?.to_owned(),
                    ..Default::default()
                }));
            },
            "response.reasoning_text.delta" | "response.reasoning.delta" => {
                output.push(Event::ReasoningContent(ReasoningContentEvent {
                    text: value["delta"].as_str().map(str::to_owned),
                    ..Default::default()
                }));
            },
            "response.refusal.delta" => {
                // The terminal event determines whether this text belongs to a
                // completed message or a content-filtered turn.
                self.refusal_seen = true;
                if let Some(text) = value["delta"].as_str() {
                    append_refusal_text(&mut self.refusal_text, text);
                }
            },
            "response.refusal.done" => {
                self.refusal_seen = true;
                if self.refusal_text.is_empty() {
                    if let Some(text) = value["refusal"].as_str() {
                        append_refusal_text(&mut self.refusal_text, text);
                    }
                }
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
            "response.output_item.added" if value["item"]["type"] == "function_call" => {
                let item = &value["item"];
                let id = item["call_id"]
                    .as_str()
                    .or_else(|| item["id"].as_str())
                    .filter(|s| !s.is_empty())
                    .context("missing CreateResponse call id")?;
                let key = item["id"].as_str().filter(|key| !key.is_empty()).unwrap_or(id);
                let name = item["name"].as_str().filter(|name| !name.is_empty())
                    .context("missing CreateResponse function name")?;
                // The decoder retains identifiers and repeats them on every delta.
                if [id, key, name].iter().any(|value| value.len() > 1024) {
                    bail!("CreateResponse tool identifier exceeds 1024 bytes");
                }
                if self.calls.len() >= 4096 || self.calls.contains_key(key) {
                    bail!("duplicate or excessive CreateResponse tool calls");
                }
                let args = item["arguments"].as_str().unwrap_or_default();
                let call = Call {
                    id: id.into(),
                    name: name.into(),
                    has_arguments: !args.is_empty(),
                    ..Call::default()
                };
                emit_call(output, &call, args, false);
                self.current_call = Some(key.into());
                self.calls.insert(key.into(), call);
            },
            "response.function_call_arguments.delta" | "response.function_call_arguments.done" => {
                let key = value["item_id"]
                    .as_str()
                    .or(self.current_call.as_deref())
                    .context("CreateResponse arguments without function call")?;
                let call = self
                    .calls
                    .get_mut(key)
                    .context("unknown CreateResponse function call")?;
                if call.stopped {
                    return Ok(());
                }
                if value["type"] == "response.function_call_arguments.delta" {
                    let delta = value["delta"]
                        .as_str()
                        .context("invalid CreateResponse arguments delta")?;
                    call.has_arguments |= !delta.is_empty();
                    emit_call(output, call, delta, false);
                } else {
                    if !call.has_arguments {
                        emit_call(
                            output,
                            call,
                            value["arguments"].as_str().unwrap_or_default(),
                            false,
                        );
                    }
                    emit_call(output, call, "", true);
                    call.stopped = true;
                }
            },
            "response.output_item.done" if value["item"]["type"] == "function_call" => {
                let item = &value["item"];
                let key = item["id"]
                    .as_str()
                    .or_else(|| item["call_id"].as_str())
                    .context("missing CreateResponse completed call id")?;
                let call = self
                    .calls
                    .get_mut(key)
                    .context("unknown CreateResponse completed call")?;
                // The arguments can close before the item reports its final status.
                call.incomplete |= unfinished_call(item);
                if !call.stopped && !call.has_arguments {
                    emit_call(
                        output,
                        call,
                        item["arguments"].as_str().unwrap_or_default(),
                        false,
                    );
                    call.has_arguments = true;
                }
            },
            "response.completed" | "response.incomplete" => {
                let response = &value["response"];
                let incomplete =
                    value["type"] == "response.incomplete" || response["status"] == "incomplete";
                let incomplete_reason = response
                    .pointer("/incomplete_details/reason")
                    .and_then(Value::as_str);
                let filtered = incomplete && incomplete_reason == Some("content_filter");
                let refusal_part = response["output"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .flat_map(|item| item["content"].as_array().into_iter().flatten())
                    .find(|part| part["type"] == "refusal");
                if self.refusal_text.is_empty() {
                    if let Some(text) = refusal_part.and_then(|part| part["refusal"].as_str()) {
                        append_refusal_text(&mut self.refusal_text, text);
                    }
                }
                let observed_refusal = filtered || self.refusal_seen || refusal_part.is_some();
                let completed = !incomplete
                    && !observed_refusal
                    && matches!(response["status"].as_str(), None | Some("completed"))
                    && !response["output"]
                        .as_array()
                        .is_some_and(|items| items.iter().any(unfinished_call));
                if completed {
                    for call in self
                        .calls
                        .values_mut()
                        .filter(|call| !call.stopped && !call.incomplete)
                    {
                        emit_call(output, call, "", true);
                        call.stopped = true;
                    }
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
                } else if completed
                    && !self.calls.is_empty()
                    && self.calls.values().all(|call| call.stopped && !call.incomplete)
                {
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
                            text: (!self.refusal_text.is_empty()).then(||self.refusal_text.clone()),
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
                let usage = &response["usage"];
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
                    output.push(Event::ContextUsage(ContextUsageEvent { context_usage_percentage: percent }));
                }
                let credits = &usage["kiro:credits"];
                if let Some(amount) = credits["value"].as_f64().filter(|n| n.is_finite()) {
                    output.push(Event::Metering(MeteringEvent {
                        unit: credits["unit"].as_str().map(str::to_owned),
                        _unit_plural: credits["unit_plural"].as_str().map(str::to_owned),
                        usage: Some(amount),
                    }));
                }
                // The native stream stops at a typed refusal. Deliver any
                // terminal usage observations before that outcome.
                if let Some(metadata) = refusal_metadata {
                    output.push(Event::Metadata(metadata));
                }
                self.terminal = true;
            },
            "error" | "response.failed" => {
                let error = if value["type"] == "error" {
                    value.get("error").unwrap_or(value)
                } else {
                    &value["response"]["error"]
                };
                let (kind, payload) = normalized_error(0, error);
                output.push(Event::Exception { exception_type: kind, message: payload.to_string() });
                self.terminal = true;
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
}

fn emit_call(output: &mut Vec<Event>, call: &Call, args: &str, stop: bool) {
    output.push(Event::ToolUse(ToolUseEvent {
        tool_use_id: call.id.clone(),
        name: call.name.clone(),
        input: args.to_owned(),
        stop,
    }));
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
