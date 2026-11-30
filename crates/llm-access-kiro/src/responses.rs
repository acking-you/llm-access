//! Kiro IDE CreateResponse request and SSE transport adapter.
//!
//! The gateway keeps one native event pipeline for usage, tools and errors.
//! This adapter changes only the account-selected upstream wire protocol.

use std::collections::BTreeMap;

use anyhow::{bail, Context};
use serde_json::{json, Map, Value};

use crate::parser::frame::encode_json_frame as frame;

pub fn request(
    native: &Value,
    agent_mode: &str,
    mode_identifier: Option<&str>,
) -> anyhow::Result<Value> {
    let state = native
        .get("conversationState")
        .context("missing Kiro conversationState")?;
    let current = state
        .get("currentMessage")
        .context("missing Kiro currentMessage")?;
    let user = current
        .get("userInputMessage")
        .context("missing Kiro userInputMessage")?;
    let mut input = Vec::new();
    for message in state["history"]
        .as_array()
        .into_iter()
        .flatten()
        .chain(std::iter::once(current))
    {
        append_message(message, &mut input);
    }
    let mut result =
        json!({"model":user["modelId"],"input":input,"stream":true,"origin":"AI_EDITOR"});
    for (source, target) in [("systemPrompt", "instructions"), ("profileArn", "profileArn")] {
        if let Some(value) = native.get(source) {
            result[target] = value.clone();
        }
    }
    let tools: Vec<_> = user.pointer("/userInputMessageContext/tools").and_then(Value::as_array)
        .into_iter().flatten().filter_map(|tool| {
            let spec = &tool["toolSpecification"];
            spec["name"].as_str().filter(|name| !name.is_empty())?;
            Some(json!({"type":"function","name":spec["name"],"description":spec["description"],"parameters":spec["inputSchema"]["json"]}))
        }).collect();
    if !tools.is_empty() {
        result["tools"] = json!(tools);
    }
    let mut metadata = Map::new();
    metadata.insert("kiro:agent_mode".into(), json!(agent_mode));
    if let Some(mode) = mode_identifier.filter(|mode| !mode.is_empty()) {
        metadata.insert("kiro:mode_identifier".into(), json!(mode));
    }
    if state["agentTaskType"] == "spectask" {
        metadata.insert("kiro:agent_task_type".into(), json!("spectask"));
    }
    for (source, target) in [
        ("conversationId", "kiro:conversation_id"),
        ("rootConversationId", "kiro:root_conversation_id"),
        ("agentContinuationId", "kiro:agent_continuation_id"),
    ] {
        if let Some(value) = state.get(source) {
            metadata.insert(target.into(), value.clone());
        }
    }
    result["metadata"] = Value::Object(metadata);
    let additional = &native["additionalModelRequestFields"];
    // The IDE serializes the selected thinking type and effort independently.
    let nonempty = |path| {
        additional
            .pointer(path)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
    };
    let mut reasoning = Map::new();
    for (name, value) in [
        ("type", nonempty("/thinking/type")),
        ("effort", nonempty("/output_config/effort").or_else(|| nonempty("/reasoning/effort"))),
        ("summary", nonempty("/thinking/display")),
    ] {
        if let Some(value) = value {
            reasoning.insert(name.into(), json!(value));
        }
    }
    if !reasoning.is_empty() {
        result["reasoning"] = Value::Object(reasoning);
    }
    Ok(result)
}

fn append_message(message: &Value, input: &mut Vec<Value>) {
    if let Some(user) = message.get("userInputMessage") {
        for result in user
            .pointer("/userInputMessageContext/toolResults")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let text = result["content"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|item| item["text"].as_str().unwrap_or_default())
                .collect::<Vec<_>>()
                .join("\n");
            input.push(
                json!({"type":"function_call_output","call_id":result["toolUseId"],"output":text}),
            );
        }
        let mut content = Vec::new();
        let text = user["content"].as_str().unwrap_or_default();
        if !text.is_empty() {
            content.push(json!({"type":"input_text","text":text}));
        }
        for image in user["images"].as_array().into_iter().flatten() {
            if let Some(bytes) = image.pointer("/source/bytes").and_then(Value::as_str) {
                let format = image["format"]
                    .as_str()
                    .unwrap_or("png")
                    .to_ascii_lowercase();
                content.push(json!({"type":"input_image","image_url":format!("data:image/{format};base64,{bytes}")}));
            }
        }
        for doc in user["documents"].as_array().into_iter().flatten() {
            if let Some(bytes) = doc.pointer("/source/bytes").and_then(Value::as_str) {
                let format = doc["format"]
                    .as_str()
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                let mime = match format.as_str() {
                    "pdf" => "application/pdf",
                    "csv" => "text/csv",
                    "txt" => "text/plain",
                    "md" => "text/markdown",
                    "html" => "text/html",
                    "doc" => "application/msword",
                    "docx" => {
                        "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
                    },
                    "xls" => "application/vnd.ms-excel",
                    "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    _ => "application/octet-stream",
                };
                let name = doc["name"].as_str().unwrap_or_default();
                content.push(json!({"type":"input_file","filename":format!("{name}.{format}"),"file_data":format!("data:{mime};base64,{bytes}")}));
            }
        }
        if content.len() == 1 && content[0]["type"] == "input_text" {
            input.push(json!({"role":"user","content":text}));
        } else if !content.is_empty() {
            input.push(json!({"role":"user","content":content}));
        }
    }
    if let Some(assistant) = message.get("assistantResponseMessage") {
        if let Some(reasoning) = assistant.get("reasoningContent") {
            input.push(
                json!({"type":"reasoning","summary":[],"encrypted_content":reasoning.to_string()}),
            );
        }
        if let Some(text) = assistant["content"].as_str().filter(|s| !s.is_empty()) {
            input.push(json!({"role":"assistant","content":text}));
        }
        for tool in assistant["toolUses"].as_array().into_iter().flatten() {
            let args = match tool.get("input") {
                Some(Value::String(text)) => text.clone(),
                Some(value) => value.to_string(),
                None => "{}".into(),
            };
            input.push(json!({"type":"function_call","call_id":tool["toolUseId"],"name":tool["name"],"arguments":args}));
        }
    }
}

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
    pub fn push(&mut self, bytes: &[u8]) -> anyhow::Result<Vec<u8>> {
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

    pub fn finish(&mut self) -> anyhow::Result<Vec<u8>> {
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

    fn line(&mut self, line: &[u8], output: &mut Vec<u8>) -> anyhow::Result<()> {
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

    fn event(&mut self, value: &Value, output: &mut Vec<u8>) -> anyhow::Result<()> {
        if self.terminal {
            return Ok(());
        }
        match value["type"].as_str().unwrap_or_default() {
            "response.output_text.delta" => {
                emit(output, "assistantResponseEvent", json!({"content":value["delta"]}))
            },
            "response.reasoning_text.delta" | "response.reasoning.delta" => {
                emit(output, "reasoningContentEvent", json!({"text":value["delta"]}))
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
                            emit(
                                output,
                                "reasoningContentEvent",
                                json!({"redactedContent":redacted}),
                            );
                        } else if let Some(signature) = seal
                            .pointer("/reasoningText/signature")
                            .and_then(Value::as_str)
                        {
                            emit(output, "reasoningContentEvent", json!({"signature":signature}));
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
                let key = item["id"].as_str().unwrap_or(id).to_string();
                let args = item["arguments"].as_str().unwrap_or_default();
                let call = Call {
                    id: id.into(),
                    name: item["name"]
                        .as_str()
                        .context("missing CreateResponse function name")?
                        .into(),
                    has_arguments: !args.is_empty(),
                    ..Call::default()
                };
                emit_call(output, &call, args, false);
                self.current_call = Some(key.clone());
                self.calls.insert(key, call);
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
                if !call.stopped {
                    if !call.has_arguments {
                        emit_call(
                            output,
                            call,
                            item["arguments"].as_str().unwrap_or_default(),
                            false,
                        );
                        call.has_arguments = true;
                    }
                    call.incomplete = item["status"] == "incomplete";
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
                if !incomplete && !observed_refusal {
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
                } else {
                    "END_TURN"
                };
                let mut metadata = json!({"stopReason":reason});
                if observed_refusal {
                    metadata["stopDetails"]["responsesRefusal"] = json!({
                        "terminalEvent": value["type"],
                        "responseId": response["id"].as_str(),
                        "incompleteReason": incomplete_reason,
                        "text": (!self.refusal_text.is_empty()).then_some(self.refusal_text.as_str()),
                    });
                    if filtered {
                        metadata["stopDetails"]["refusal"] = json!({"category":"content_filter"});
                    } else if !self.refusal_text.is_empty() {
                        emit(
                            output,
                            "assistantResponseEvent",
                            json!({"content":self.refusal_text}),
                        );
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
                    metadata["tokenUsage"] = json!({"uncachedInputTokens":input-cached,"cacheReadInputTokens":cached,"outputTokens":output_tokens,"totalTokens":usage["total_tokens"]});
                }
                let refusal_metadata = if filtered {
                    Some(metadata)
                } else {
                    emit(output, "metadataEvent", metadata);
                    None
                };
                if let Some(percent) = usage["kiro:context_usage_percentage"]
                    .as_f64()
                    .filter(|n| n.is_finite())
                {
                    emit(output, "contextUsageEvent", json!({"contextUsagePercentage":percent}));
                }
                let credits = &usage["kiro:credits"];
                if let Some(amount) = credits["value"].as_f64().filter(|n| n.is_finite()) {
                    let mut metering = json!({"usage":amount});
                    if let Some(unit) = credits.get("unit") {
                        metering["unit"] = unit.clone();
                    }
                    if let Some(unit) = credits.get("unit_plural") {
                        metering["unitPlural"] = unit.clone();
                    }
                    emit(output, "meteringEvent", metering);
                }
                // The native stream stops at a typed refusal. Deliver any
                // terminal usage observations before that outcome.
                if let Some(metadata) = refusal_metadata {
                    emit(output, "metadataEvent", metadata);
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
                frame(output, "exception", ":exception-type", &kind, &payload);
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
                    emit(output, "codeReferenceEvent", json!({"references":references}));
                }
            },
            _ => {},
        }
        Ok(())
    }
}

fn emit_call(output: &mut Vec<u8>, call: &Call, args: &str, stop: bool) {
    emit(
        output,
        "toolUseEvent",
        json!({"toolUseId":call.id,"name":call.name,"input":args,"stop":stop}),
    );
}
fn emit(output: &mut Vec<u8>, kind: &str, payload: Value) {
    frame(output, "event", ":event-type", kind, &payload);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{parser::decoder::EventStreamDecoder, wire::Event};

    fn decode(events: &[Value]) -> Vec<Event> {
        let input: Vec<u8> = events
            .iter()
            .flat_map(|value| format!("data: {value}\r\n\r\n").into_bytes())
            .collect();
        let mut decoder = Decoder::default();
        let mut binary = Vec::new();
        // Splits UTF-8, JSON and CRLF at arbitrary boundaries.
        for byte in input {
            binary.extend(decoder.push(&[byte]).expect("valid fixture"));
        }
        binary.extend(decoder.finish().expect("valid fixture"));
        let mut wire = EventStreamDecoder::new();
        wire.feed(&binary).expect("valid fixture");
        wire.decode_iter()
            .map(|frame| Event::from_frame(frame.expect("valid fixture")).expect("valid fixture"))
            .collect()
    }

    #[test]
    fn request_preserves_instructions_tools_reasoning_media_and_effort() {
        let body = json!({"systemPrompt":"system","profileArn":"profile","additionalModelRequestFields":{"thinking":{"type":"disabled"}},"conversationState":{"conversationId":"c","history":[{"assistantResponseMessage":{"content":"answer","reasoningContent":{"redactedContent":"seal"},"toolUses":[{"toolUseId":"t","name":"read","input":{"file":"a"}}]}}],"currentMessage":{"userInputMessage":{"modelId":"model","content":"看图","images":[{"format":"png","source":{"bytes":"img"}}],"userInputMessageContext":{"toolResults":[{"toolUseId":"t","content":[{"text":"result"}]}],"tools":[{"toolSpecification":{"name":"read","description":"Read","inputSchema":{"json":{"type":"object"}}}}]}}}}});
        let output = request(&body, "vibe", None).expect("valid fixture");
        assert_eq!(output["instructions"], "system");
        assert_eq!(output["reasoning"], json!({"type":"disabled"}));
        assert_eq!(output["input"][0]["encrypted_content"], r#"{"redactedContent":"seal"}"#);
        assert_eq!(output["input"][3]["type"], "function_call_output");
        assert_eq!(output["input"][4]["content"][1]["image_url"], "data:image/png;base64,img");
    }

    #[test]
    fn reasoning_matches_ide_1_5_49_reference_outputs() {
        // Verified by executing the published IDE's iWa/hHr/fHr/mHr helpers.
        // Bundle SHA-256:
        // 96c33041490731910fcfe66d6e4aeeaf2530f41857622ae7231203a88b9dabe6.
        let cases: Vec<Value> =
            serde_json::from_str(include_str!("responses_reasoning_1_5_49.json"))
                .expect("IDE reference outputs");
        for case in cases {
            let body = json!({
                "conversationState": {"currentMessage": {"userInputMessage": {"modelId":"model", "content":"Hello"}}},
                "additionalModelRequestFields": case["input"]
            });
            let output = request(&body, "vibe", None).expect("valid request");
            assert_eq!(output.get("reasoning"), case["expected"].get("reasoning"), "{case}");
        }
    }

    #[test]
    fn spec_task_metadata_preserves_conversation_identity() {
        for task in [Value::Null, json!("vibe"), json!("spectask")] {
            let output = request(&json!({"conversationState": {
                "agentTaskType":task, "conversationId":"turn", "rootConversationId":"root", "agentContinuationId":"continuation",
                "currentMessage":{"userInputMessage":{"modelId":"model", "content":"Hello"}}
            }}), "spec", Some("spec")).expect("valid request");
            assert_eq!(output["metadata"]["kiro:mode_identifier"], "spec");
            assert_eq!(
                output["metadata"]["kiro:agent_task_type"],
                if task == "spectask" { json!("spectask") } else { Value::Null }
            );
            assert_eq!(output["metadata"]["kiro:conversation_id"], "turn");
            assert_eq!(output["metadata"]["kiro:root_conversation_id"], "root");
            assert_eq!(output["metadata"]["kiro:agent_continuation_id"], "continuation");
        }
    }

    #[test]
    fn sse_retains_usage_and_interleaved_tool_identity() {
        let events = decode(&[
            json!({"type":"response.output_text.delta","delta":"你好"}),
            json!({"type":"response.output_item.added","item":{"type":"function_call","id":"i1","call_id":"c1","name":"one"}}),
            json!({"type":"response.output_item.added","item":{"type":"function_call","id":"i2","call_id":"c2","name":"two"}}),
            json!({"type":"response.function_call_arguments.delta","item_id":"i1","delta":"{}"}),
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
            |e| matches!(e, Event::Metadata(m) if m.token_usage.expect("valid fixture").total_input_tokens() == 20)
        ));
        assert!(events
            .iter()
            .any(|e| matches!(e, Event::Metering(m) if m.usage == Some(0.25))));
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
