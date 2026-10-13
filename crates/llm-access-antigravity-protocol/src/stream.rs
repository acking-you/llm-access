//! Cloud Code SSE framing and the Messages content-block lifecycle.
use std::{convert::Infallible, time::Duration};

use axum::{
    body::Body,
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use llm_access_support::sse::SseDecoder;
use serde_json::{Value, json};

use crate::usage::UsageTracker;

pub(super) async fn collect_response(response: Response) -> Response {
    let (parts, body) = response.into_parts();
    let result = match axum::body::to_bytes(body, 16 * 1024 * 1024).await {
        Ok(bytes) => llm_access_managed_protocol::anthropic::accumulate::message_from_sse(&bytes),
        Err(error) => Err(error.into()),
    };
    let mut response = match result {
        Ok(message) => axum::Json(message).into_response(),
        Err(error) => super::upstream_error(axum::http::StatusCode::BAD_GATEWAY, error.to_string()),
    };
    response.extensions_mut().extend(parts.extensions);
    response
}

pub(super) fn stream_response(
    upstream: reqwest::Response,
    model: &str,
    usage: UsageTracker,
) -> Response {
    let handle = usage.handle.clone();
    let state = State::new(upstream.bytes_stream(), model, usage);
    let stream = futures_util::stream::unfold(state, |mut state| async move {
        state
            .next()
            .await
            .map(|bytes| (Ok::<_, Infallible>(bytes), state))
    });
    let mut response = (
        [("content-type", "text/event-stream"), ("cache-control", "no-cache")],
        Body::from_stream(stream),
    )
        .into_response();
    response.extensions_mut().insert(handle);
    response
}
fn event(kind: &str, value: Value) -> Bytes {
    Bytes::from(format!("event: {kind}\ndata: {value}\n\n"))
}
struct State<S> {
    upstream: S,
    decoder: SseDecoder,
    model: String,
    started: bool,
    done: bool,
    next_index: usize,
    open: Option<(usize, bool)>,
    saw_finish: bool,
    has_tools: bool,
    stop_reason: &'static str,
    usage: UsageTracker,
    grounding: super::Output,
    replay: super::content_replay::Replay,
}
impl<S> State<S> {
    fn new(upstream: S, model: &str, usage: UsageTracker) -> Self {
        Self {
            upstream,
            decoder: SseDecoder::default(),
            model: model.into(),
            started: false,
            done: false,
            next_index: 0,
            open: None,
            saw_finish: false,
            has_tools: false,
            stop_reason: "end_turn",
            usage,
            grounding: super::Output::default(),
            replay: super::content_replay::Replay::default(),
        }
    }
    fn close(&mut self, out: &mut Vec<u8>) {
        if let Some((index, _)) = self.open.take() {
            out.extend(event(
                "content_block_stop",
                json!({"type":"content_block_stop","index":index}),
            ));
        }
    }
    fn block(&mut self, out: &mut Vec<u8>, block: Value, delta: Option<Value>) {
        self.close(out);
        let index = self.next_index;
        self.next_index += 1;
        out.extend(event(
            "content_block_start",
            json!({"type":"content_block_start","index":index,"content_block":block}),
        ));
        if let Some(delta) = delta {
            out.extend(event(
                "content_block_delta",
                json!({"type":"content_block_delta","index":index,"delta":delta}),
            ));
        }
        out.extend(event("content_block_stop", json!({"type":"content_block_stop","index":index})));
    }
    fn consume(&mut self, value: &Value, out: &mut Vec<u8>) -> anyhow::Result<()> {
        let root = value.get("response").unwrap_or(value);
        if let Some(error) = root.get("error") {
            anyhow::bail!("Cloud Code rejected the streaming request: {error}");
        }
        self.usage.observe(root);
        let Some(candidate) = root["candidates"].as_array().and_then(|c| c.first()) else {
            return Ok(());
        };
        if let Some(reason) = candidate["finishReason"].as_str() {
            match reason {
                "STOP" => self.saw_finish = true,
                "MAX_TOKENS" => {
                    self.saw_finish = true;
                    self.stop_reason = "max_tokens";
                },
                _ => anyhow::bail!("Cloud Code stopped generation: {reason}"),
            }
        }
        for part in candidate["content"]["parts"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if !self.model.starts_with("claude-") {
                self.replay.parts.push(part.clone());
            }
            if let Some(call) = part.get("functionCall") {
                let id = format!("call_{}", uuid::Uuid::new_v4().simple());
                self.replay.call_ids.push(id.clone());
                if let Some(signature) = super::call_signature(&id, part) {
                    self.block(out, json!({"type":"redacted_thinking","data":signature}), None);
                }
                self.block(out,json!({"type":"tool_use","id":id,"name":call["name"],"input":{}}),Some(json!({"type":"input_json_delta","partial_json":call.get("args").cloned().unwrap_or_else(||json!({})).to_string()})));
                self.replay.visible_parts += 1;
                self.has_tools = true;
                continue;
            }
            let thought = part["thought"].as_bool().unwrap_or(false);
            if let Some(text) = part["text"].as_str().filter(|s| !s.is_empty()) {
                if self.open.is_none_or(|(_, kind)| kind != thought) {
                    self.close(out);
                    let index = self.next_index;
                    self.next_index += 1;
                    self.open = Some((index, thought));
                    self.replay.visible_parts += 1;
                    let block = if thought {
                        json!({"type":"thinking","thinking":""})
                    } else {
                        json!({"type":"text","text":""})
                    };
                    out.extend(event(
                        "content_block_start",
                        json!({"type":"content_block_start","index":index,"content_block":block}),
                    ));
                }
                let index = self.open.expect("open content block").0;
                let delta = if thought {
                    json!({"type":"thinking_delta","thinking":text})
                } else {
                    json!({"type":"text_delta","text":text})
                };
                out.extend(event(
                    "content_block_delta",
                    json!({"type":"content_block_delta","index":index,"delta":delta}),
                ));
            }
            if let Some(signature) = part["thoughtSignature"].as_str()
                && let Some((index, true)) = self.open
            {
                // Gemini's full native turn is carried by the tagged replay
                // block. An untagged copy here would look like native reasoning
                // to Codex/Grok when a later request changes providers.
                if self.model.starts_with("claude-") {
                    out.extend(event("content_block_delta",json!({"type":"content_block_delta","index":index,"delta":{"type":"signature_delta","signature":signature}})));
                }
                self.close(out);
            }
        }
        // Grounding metadata may arrive after text. Keep citations on the same
        // text block so both Messages and Responses consumers see them.
        let mut parsed = super::extract_output(value.to_string().as_bytes());
        for query in parsed.queries {
            if !self.grounding.queries.contains(&query) {
                self.grounding.queries.push(query);
            }
        }
        parsed
            .citations
            .retain(|citation| !self.grounding.citations.contains(citation));
        self.grounding.citations.extend(parsed.citations.clone());
        if !parsed.citations.is_empty() {
            let index = if let Some((index, false)) = self.open {
                index
            } else {
                self.close(out);
                let index = self.next_index;
                self.next_index += 1;
                self.open = Some((index, false));
                self.replay.visible_parts += 1;
                out.extend(event("content_block_start",json!({"type":"content_block_start","index":index,"content_block":{"type":"text","text":""}})));
                index
            };
            for citation in parsed.citations {
                out.extend(event("content_block_delta",json!({"type":"content_block_delta","index":index,"delta":{"type":"citations_delta","citation":citation}})));
            }
        }
        Ok(())
    }
    fn fail(&mut self, message: &str) -> Bytes {
        self.done = true;
        self.usage
            .failed(axum::http::StatusCode::BAD_GATEWAY, message);
        event(
            "error",
            json!({
                "type":"error",
                "error":{
                    "type":"api_error",
                    "message":super::public_error_message(axum::http::StatusCode::BAD_GATEWAY, message)
                }
            }),
        )
    }
}
impl<S, E> State<S>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    async fn next(&mut self) -> Option<Bytes> {
        if self.done {
            return None;
        }
        if !self.started {
            self.started = true;
            return Some(event(
                "message_start",
                json!({"type":"message_start","message":{"id":format!("msg_{}",uuid::Uuid::new_v4().simple()),"type":"message","role":"assistant","model":self.model,"content":[],"usage":{"input_tokens":0,"output_tokens":0}}}),
            ));
        }
        loop {
            match tokio::time::timeout(Duration::from_secs(15), self.upstream.next()).await {
                Err(_) => return Some(event("ping", json!({"type":"ping"}))),
                Ok(Some(Err(_))) => return Some(self.fail("Cloud Code response stream failed")),
                Ok(None) => {
                    if self.decoder.finish().is_err() || !self.saw_finish {
                        return Some(
                            self.fail("Cloud Code stream ended before a complete response"),
                        );
                    }
                    self.done = true;
                    let mut out = Vec::new();
                    self.close(&mut out);
                    for block in super::search::grounding_blocks(&self.grounding) {
                        let delta = (block["type"] == "server_tool_use").then(|| json!({"type":"input_json_delta","partial_json":block["input"].to_string()}));
                        let mut block = block;
                        if delta.is_some() {
                            block["input"] = json!({});
                        }
                        self.block(&mut out, block, delta);
                        self.replay.visible_parts += 1;
                    }
                    if let Some(block) = self.replay.block() {
                        self.block(&mut out, block, None);
                    }
                    let reason = if self.has_tools && self.stop_reason != "max_tokens" {
                        "tool_use"
                    } else {
                        self.stop_reason
                    };
                    let (input, output, read, write) = self.usage.snapshot().messages_counts();
                    let mut usage = json!({"input_tokens":input,"output_tokens":output,"cache_read_input_tokens":read,"cache_creation_input_tokens":write});
                    if !self.grounding.queries.is_empty() {
                        usage["server_tool_use"] = json!({"web_search_requests":1});
                    }
                    out.extend(event("message_delta",json!({"type":"message_delta","delta":{"stop_reason":reason},"usage":usage})));
                    out.extend(event("message_stop", json!({"type":"message_stop"})));
                    return Some(Bytes::from(out));
                },
                Ok(Some(Ok(bytes))) => {
                    let events = match self.decoder.push(&bytes) {
                        Ok(events) => events,
                        Err(_) => return Some(self.fail("Cloud Code SSE frame is invalid")),
                    };
                    let mut out = Vec::new();
                    for frame in events {
                        if frame.data.trim() == "[DONE]" {
                            continue;
                        }
                        let value = match serde_json::from_str::<Value>(&frame.data) {
                            Ok(v) => v,
                            Err(_) => return Some(self.fail("Cloud Code SSE payload is invalid")),
                        };
                        if let Err(error) = self.consume(&value, &mut out) {
                            out.extend(self.fail(&error.to_string()));
                            break;
                        }
                    }
                    if !out.is_empty() {
                        return Some(Bytes::from(out));
                    }
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn signed_text_and_signature_only_chunks_survive_stream_and_buffering() {
        let parts = json!([
            {"text":"Thinking", "thought":true, "thoughtSignature":"thought-signature"},
            {"text":"hello", "thoughtSignature":"text-signature"},
            {"functionCall":{"id":"upstream-call","name":"read","args":{"path":"a"}}, "thoughtSignature":"call-signature"},
            {"thoughtSignature":"trailing-signature"}
        ]);
        let mut chunks = Vec::new();
        for part in parts.as_array().unwrap() {
            let frame = json!({"response":{"candidates":[{"content":{"parts":[part]}}]}});
            chunks.push(Ok::<_, std::io::Error>(Bytes::from(format!("data: {frame}\n\n"))));
        }
        chunks.push(Ok(Bytes::from(
            "data: {\"response\":{\"candidates\":[{\"finishReason\":\"STOP\"}]}}\n\n",
        )));
        let mut state = State::new(
            futures_util::stream::iter(chunks),
            "gemini-4-argon-low",
            UsageTracker::new(None, "signed".into()),
        );
        let mut bytes = Vec::new();
        while let Some(chunk) = state.next().await {
            bytes.extend(chunk);
        }
        let message =
            llm_access_managed_protocol::anthropic::accumulate::message_from_sse(&bytes).unwrap();
        assert!(
            message["content"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|block| block["type"] == "thinking")
                .all(|block| block.get("signature").is_none())
        );
        super::super::tests::assert_signed_turn_round_trip(&message, &parts);
        let response = collect_response(Body::from(bytes).into_response()).await;
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let message = serde_json::from_slice(&body).unwrap();
        super::super::tests::assert_signed_turn_round_trip(&message, &parts);
    }

    #[tokio::test]
    async fn buffered_claude_tool_response_requires_completion_and_keeps_usage() {
        for finish in [Some("STOP"), Some("OTHER"), None] {
            let mut candidate = json!({"content":{"parts":[{"functionCall":{"name":"capture","args":{"return":true}}}]}});
            if let Some(finish) = finish {
                candidate["finishReason"] = json!(finish);
            }
            let input = json!({"candidates":[candidate],"usageMetadata":{"promptTokenCount":12,"candidatesTokenCount":8}});
            let tracker = UsageTracker::new(None, "buffered".into());
            let handle = tracker.handle.clone();
            let mut state = State::new(
                futures_util::stream::iter(vec![Ok::<_, std::io::Error>(Bytes::from(format!(
                    "data: {input}\n\n"
                )))]),
                "claude-sonnet-4-6",
                tracker,
            );
            let mut all = Vec::new();
            while let Some(chunk) = state.next().await {
                all.extend(chunk);
            }
            let mut response = Body::from(all).into_response();
            response.extensions_mut().insert(handle);
            let response = collect_response(response).await;
            assert!(
                response
                    .extensions()
                    .get::<llm_access_managed_protocol::usage::UsageProvenanceHandle>()
                    .is_some()
            );
            assert_eq!(response.status().as_u16(), if finish == Some("STOP") { 200 } else { 502 });
            let value: Value = serde_json::from_slice(
                &axum::body::to_bytes(response.into_body(), 1024 * 1024)
                    .await
                    .unwrap(),
            )
            .unwrap();
            if finish == Some("STOP") {
                assert_eq!(value["content"][0]["input"]["return"], true);
                assert_eq!(value["stop_reason"], "tool_use");
                assert_eq!(value["usage"]["output_tokens"], 8);
            }
        }
    }
    #[tokio::test]
    async fn utf8_parallel_calls_signatures_and_citations_survive_chunk_boundaries() {
        let value = json!({"candidates":[{"content":{"parts":[{"text":"你好"},{"functionCall":{"id":"up-1","name":"read_file","args":{"path":"a"}},"thoughtSignature":"signed-1"},{"functionCall":{"id":"up-2","name":"read_file","args":{"path":"b"}},"thoughtSignature":"signed-2"}]},"finishReason":"STOP","groundingMetadata":{"groundingChunks":[{"web":{"uri":"https://example.test/evidence","title":"Evidence"}}]}}],"usageMetadata":{"promptTokenCount":12,"candidatesTokenCount":8}});
        let wire = format!("data: {value}\r\n\r\n");
        let chunks = wire
            .as_bytes()
            .chunks(1)
            .map(|b| Ok::<_, std::io::Error>(Bytes::copy_from_slice(b)))
            .collect::<Vec<_>>();
        let (monitor, mut completions) =
            llm_access_managed_protocol::monitor::MonitorHandle::with_completion_channel();
        monitor.request_started(
            "stream-usage",
            None,
            llm_access_managed_protocol::monitor::EndpointKind::Responses,
        );
        let tracker = UsageTracker::new(Some(monitor.clone()), "stream-usage".into());
        let mut state = State::new(futures_util::stream::iter(chunks), "gemini-fixture", tracker);
        let mut all = Vec::new();
        while let Some(chunk) = state.next().await {
            all.extend(chunk);
        }
        monitor.request_completed("stream-usage", 200, None, None);
        let completion = completions.recv().await.expect("monitored completion");
        assert_eq!(completion.input_tokens, Some(12));
        assert_eq!(completion.output_tokens, Some(8));
        assert!(completion.usage_provenance.expect("usage").complete());
        let mut converter = llm_access_managed_protocol::openai::AnthropicToResponses::new(
            "response-fixture".into(),
            "gemini-fixture".into(),
        );
        let mut responses = converter.push(&all);
        responses.extend(converter.finish());
        let events = llm_access_managed_protocol::anthropic::sse::parse_sse_events(&responses);
        let completed = events
            .iter()
            .filter_map(|e| serde_json::from_str::<Value>(&e.data).ok())
            .find(|v| v["type"] == "response.completed")
            .expect("completed");
        let output = completed["response"]["output"].as_array().expect("output");
        assert_eq!(
            output
                .iter()
                .filter(|item| item["type"] == "function_call")
                .count(),
            2
        );
        assert!(
            output
                .iter()
                .filter(|item| item["type"] == "message")
                .any(|item| item["content"][0]["annotations"][0]["url"]
                    == "https://example.test/evidence")
        );
        let mut input = output.clone();
        for call in output.iter().filter(|item| item["type"] == "function_call") {
            input.push(json!({"type":"function_call_output","call_id":call["call_id"],"output":"file contents"}));
        }
        let messages = llm_access_managed_protocol::openai::responses_to_messages(
            &json!({"model":"gemini-fixture","input":input}),
        )
        .expect("Responses replay");
        let replay = super::super::messages_to_gemini(&messages);
        let parts: Vec<_> = replay["contents"]
            .as_array()
            .expect("contents")
            .iter()
            .flat_map(|m| m["parts"].as_array().expect("parts"))
            .collect();
        let calls: Vec<_> = parts
            .iter()
            .filter(|p| p.get("functionCall").is_some())
            .collect();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0]["thoughtSignature"], "signed-1");
        assert_eq!(calls[1]["thoughtSignature"], "signed-2");
        let results: Vec<_> = parts
            .iter()
            .filter(|p| p.get("functionResponse").is_some())
            .collect();
        assert_eq!(results[0]["functionResponse"]["name"], "read_file");
        assert_eq!(results[0]["functionResponse"]["id"], "up-1");
        assert_eq!(results[1]["functionResponse"]["id"], "up-2");
        let raw = String::from_utf8(all).expect("UTF-8");
        assert!(raw.contains("你好"));
        assert!(raw.contains("citations_delta"));
    }
    #[tokio::test]
    async fn broken_or_truncated_stream_never_reports_success() {
        for input in [vec![Err(std::io::Error::other("lost stream"))], vec![Ok(
            Bytes::from_static(b"data: {\"candidates\":[]}"),
        )]] {
            let mut state = State::new(
                futures_util::stream::iter(input),
                "gemini-fixture",
                UsageTracker::new(None, "broken".into()),
            );
            let mut all = Vec::new();
            while let Some(chunk) = state.next().await {
                all.extend(chunk);
            }
            let text = String::from_utf8(all).expect("UTF-8");
            assert!(text.contains("event: error"));
            assert!(!text.contains("event: message_stop"));
        }
    }
}
