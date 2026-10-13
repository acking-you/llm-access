//! Server-owned search for Cloud Code, whose internal API rejects mixed tools.
//! The client still receives hosted search events; only client functions escape
//! to the caller. Every RPC uses the selected model and account, and its usage
//! contributes to the same logical request.
use std::{convert::Infallible, time::Duration};

use async_trait::async_trait;
use axum::{
    Json,
    body::Body,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use base64::Engine;
use bytes::Bytes;
use futures_util::{StreamExt, stream::BoxStream};
use llm_access_managed_protocol::{anthropic::schema::MessagesRequest, provider::RequestContext};
use llm_access_support::sse::SseDecoder;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use super::{AntigravityProvider, Output, extract_output, message_value, upstream_error};
use crate::usage::UsageTracker;

pub(super) const FUNCTION_NAME: &str = "__antigravity_web_search";
pub(super) const REPLAY_PREFIX: &str = "ag_search_v1:";
type Error = (StatusCode, String);
type RpcStream = BoxStream<'static, Result<Value, Error>>;

pub(super) fn declaration() -> Value {
    json!({"name":FUNCTION_NAME,"description":"Search the live web with Google Search. The server executes this tool and returns grounded findings with source URLs. Use it whenever current or external information is needed.","parameters":{"type":"object","properties":{"query":{"type":"string","description":"A complete natural-language question describing the facts needed, relevant date or date range, and source requirements. Include enough task context to answer the question directly; bare keywords or search operators can produce irrelevant index summaries."}},"required":["query"]}})
}
pub(super) fn has_grounding(request: &Value) -> bool {
    request["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|tool| tool.get("googleSearch").is_some())
}
pub(super) fn has_bridge(request: &Value) -> bool {
    request["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|tool| {
            tool["functionDeclarations"]
                .as_array()
                .into_iter()
                .flatten()
        })
        .any(|tool| tool["name"] == FUNCTION_NAME)
}
pub(super) fn validate(body: &MessagesRequest) -> anyhow::Result<()> {
    for tool in body
        .extra
        .get("tools")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        anyhow::ensure!(
            tool["name"] != FUNCTION_NAME,
            "tool name {FUNCTION_NAME} is reserved for hosted web search"
        );
        if let Some(kind) = tool["type"]
            .as_str()
            .filter(|kind| kind.starts_with("web_search"))
        {
            anyhow::ensure!(
                matches!(kind, "web_search_20250305" | "web_search_preview" | "web_search"),
                "unsupported Antigravity web search tool type {kind}"
            );
        }
        if matches!(
            tool["type"].as_str(),
            Some("web_search_20250305" | "web_search_preview" | "web_search")
        ) {
            if let Some(limit) = tool.get("max_uses") {
                anyhow::ensure!(
                    limit.as_u64().is_some_and(|n| n <= 20),
                    "Antigravity web search max_uses must be an integer between 0 and 20"
                );
            }
            for field in ["allowed_domains", "blocked_domains", "user_location"] {
                anyhow::ensure!(
                    tool.get(field).is_none_or(Value::is_null),
                    "Antigravity does not support web search option {field}"
                );
            }
        }
    }
    Ok(())
}
fn limit(body: &MessagesRequest) -> usize {
    body.extra
        .get("tools")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|tool| {
            matches!(
                tool["type"].as_str(),
                Some("web_search_20250305" | "web_search_preview" | "web_search")
            )
        })
        .find_map(|tool| tool["max_uses"].as_u64())
        .unwrap_or(5) as usize
}

fn call_block(id: &str, query: &str) -> Value {
    json!({"type":"server_tool_use","id":id,"name":"web_search","input":{"query":query}})
}
fn result_block(id: &str, citations: &[Value]) -> Value {
    let results: Vec<Value> = citations.iter().map(|citation| json!({"type":"web_search_result","url":citation["url"],"title":citation["title"],"encrypted_content":citation["encrypted_index"]})).collect();
    json!({"type":"web_search_tool_result","tool_use_id":id,"content":results})
}
fn error_block(id: &str, code: &str) -> Value {
    json!({"type":"web_search_tool_result","tool_use_id":id,"content":{"type":"web_search_tool_result_error","error_code":code}})
}
pub(super) fn grounding_blocks(output: &Output) -> Vec<Value> {
    // Citation metadata alone does not prove a search invocation.
    if output.queries.is_empty() {
        return Vec::new();
    }
    let id = format!("srvtoolu_{}", uuid::Uuid::new_v4().simple());
    vec![call_block(&id, &output.queries.join("\n")), result_block(&id, &output.citations)]
}

fn replay_block(contents: &[Value]) -> Value {
    let encoded =
        base64::engine::general_purpose::STANDARD.encode(json!({"contents":contents}).to_string());
    json!({"type":"redacted_thinking","data":format!("{REPLAY_PREFIX}{encoded}")})
}
pub(super) fn replay_contents(content: &Value) -> Option<Vec<Value>> {
    content.as_array()?.iter().find_map(|block| {
        let raw = block
            .get("data")
            .or_else(|| block.get("signature"))?
            .as_str()?
            .strip_prefix(REPLAY_PREFIX)?;
        let bytes = base64::engine::general_purpose::STANDARD.decode(raw).ok()?;
        let value: Value = serde_json::from_slice(&bytes).ok()?;
        let contents = value["contents"].as_array()?;
        contents
            .iter()
            .all(|item| {
                matches!(item["role"].as_str(), Some("model" | "user")) && item["parts"].is_array()
            })
            .then(|| contents.clone())
    })
}

pub(super) fn align_replay_function_names(contents: &mut [Value], client_parts: &[Value]) {
    // Responses qualifies client tool names before this boundary. The opaque
    // search history still contains the original upstream names. Correlate
    // only calls from this assistant turn by their preserved upstream IDs;
    // names and IDs in earlier search steps must not act as aliases.
    let names: std::collections::HashMap<_, _> = client_parts
        .iter()
        .filter_map(|part| {
            let call = part.get("functionCall")?;
            Some((call["id"].as_str()?, call["name"].as_str()?))
        })
        .collect();
    for content in contents {
        for part in content["parts"].as_array_mut().into_iter().flatten() {
            for kind in ["functionCall", "functionResponse"] {
                let Some(call) = part.get_mut(kind) else { continue };
                if call["name"] == FUNCTION_NAME {
                    continue;
                }
                if let Some(name) = call["id"].as_str().and_then(|id| names.get(id)) {
                    call["name"] = json!(name);
                }
            }
        }
    }
}

#[async_trait]
trait Transport: Send + Sync {
    async fn request(&self, request: Value, initial: bool) -> Result<Value, Error>;
    async fn open(&self, request: Value, initial: bool, _stream: bool) -> Result<RpcStream, Error> {
        let value = self.request(request, initial).await?;
        Ok(Box::pin(futures_util::stream::once(async { Ok(value) })))
    }
}
struct Live {
    model: String,
    ctx: RequestContext,
}
#[async_trait]
impl Transport for Live {
    async fn request(&self, request: Value, initial: bool) -> Result<Value, Error> {
        if self.model.starts_with("gemini-4-argon") {
            return collect_native(self.open(request, initial, true).await?).await;
        }
        let response = AntigravityProvider
            .send_with_failover(request, &self.model, false, &self.ctx, initial)
            .await?;
        response.json::<Value>().await.map_err(|error| {
            (StatusCode::BAD_GATEWAY, format!("Cloud Code response failed: {error}"))
        })
    }
    async fn open(&self, request: Value, initial: bool, stream: bool) -> Result<RpcStream, Error> {
        if !stream && !self.model.starts_with("gemini-4-argon") {
            let value = self.request(request, initial).await?;
            return Ok(Box::pin(futures_util::stream::once(async { Ok(value) })));
        }
        let response = AntigravityProvider
            .send_with_failover(request, &self.model, true, &self.ctx, initial)
            .await?;
        let stream = futures_util::stream::unfold(
            (
                response.bytes_stream(),
                SseDecoder::default(),
                std::collections::VecDeque::new(),
                false,
            ),
            |(mut upstream, mut decoder, mut queued, done)| async move {
                if done {
                    return None;
                }
                loop {
                    if let Some(value) = queued.pop_front() {
                        return Some((Ok(value), (upstream, decoder, queued, false)));
                    }
                    let error = match upstream.next().await {
                        Some(Ok(bytes)) => match decoder.push(&bytes) {
                            Ok(frames) => {
                                let mut invalid = false;
                                for frame in frames {
                                    if frame.data.trim() == "[DONE]" {
                                        continue;
                                    }
                                    match serde_json::from_str(&frame.data) {
                                        Ok(value) => queued.push_back(value),
                                        Err(_) => {
                                            invalid = true;
                                            break;
                                        },
                                    }
                                }
                                if !invalid {
                                    continue;
                                }
                                "Cloud Code SSE payload is invalid"
                            },
                            Err(_) => "Cloud Code SSE frame is invalid",
                        },
                        Some(Err(_)) => "Cloud Code response stream failed",
                        None => {
                            if decoder.finish().is_ok() {
                                return None;
                            }
                            "Cloud Code stream ended inside an SSE frame"
                        },
                    };
                    return Some((
                        Err((StatusCode::BAD_GATEWAY, error.into())),
                        (upstream, decoder, queued, true),
                    ));
                }
            },
        );
        Ok(Box::pin(stream))
    }
}

async fn collect_native(mut stream: RpcStream) -> Result<Value, Error> {
    let mut root = json!({});
    let mut candidate = json!({});
    let mut parts = Vec::new();
    while let Some(value) = stream.next().await {
        let value = value?;
        let value = value.get("response").unwrap_or(&value);
        if value.get("error").is_some() {
            return Err((
                StatusCode::BAD_GATEWAY,
                "Cloud Code rejected the streaming request".into(),
            ));
        }
        for (key, value) in value.as_object().into_iter().flatten() {
            if key != "candidates" && key != "usageMetadata" {
                root[key] = value.clone();
            }
        }
        if let Some(metadata) = value["usageMetadata"].as_object() {
            let merged = root
                .as_object_mut()
                .expect("root object")
                .entry("usageMetadata")
                .or_insert_with(|| json!({}));
            merged
                .as_object_mut()
                .expect("metadata object")
                .extend(metadata.clone());
        }
        if let Some(next) = value["candidates"]
            .as_array()
            .and_then(|items| items.first())
        {
            parts.extend(
                next["content"]["parts"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .cloned(),
            );
            if let Some(fields) = next.as_object() {
                candidate
                    .as_object_mut()
                    .expect("candidate object")
                    .extend(fields.clone());
            }
        }
    }
    if !matches!(candidate["finishReason"].as_str(), Some("STOP" | "MAX_TOKENS")) {
        return Err((StatusCode::BAD_GATEWAY, "Cloud Code returned no completed candidate".into()));
    }
    candidate["content"] = json!({"role":"model","parts":parts});
    root["candidates"] = json!([candidate]);
    Ok(root)
}
async fn rpc(
    transport: &impl Transport,
    request: Value,
    initial: bool,
    usage: &mut UsageTracker,
) -> Result<Value, Error> {
    let value = transport.request(request, initial).await?;
    let root = value.get("response").unwrap_or(&value);
    usage.observe(root);
    usage.finish_call();
    let candidate = &root["candidates"][0];
    if !matches!(candidate["finishReason"].as_str(), Some("STOP" | "MAX_TOKENS")) {
        return Err((StatusCode::BAD_GATEWAY, "Cloud Code returned no completed candidate".into()));
    }
    Ok(root.clone())
}

fn event(kind: &str, value: Value) -> Bytes {
    Bytes::from(format!("event: {kind}\ndata: {value}\n\n"))
}
fn block_events(index: usize, block: &Value) -> Bytes {
    let mut out = Vec::new();
    let mut start = block.clone();
    let delta = match block["type"].as_str() {
        Some("text") => {
            start["text"] = json!("");
            if start.get("citations").is_some() {
                start["citations"] = json!([]);
            }
            Some(json!({"type":"text_delta","text":block["text"]}))
        },
        Some("thinking") => {
            start["thinking"] = json!("");
            Some(json!({"type":"thinking_delta","thinking":block["thinking"]}))
        },
        Some("tool_use" | "server_tool_use") => {
            start["input"] = json!({});
            Some(json!({"type":"input_json_delta","partial_json":block["input"].to_string()}))
        },
        _ => None,
    };
    out.extend(event(
        "content_block_start",
        json!({"type":"content_block_start","index":index,"content_block":start}),
    ));
    if let Some(delta) = delta {
        out.extend(event(
            "content_block_delta",
            json!({"type":"content_block_delta","index":index,"delta":delta}),
        ));
    }
    for citation in block["citations"].as_array().into_iter().flatten() {
        out.extend(event("content_block_delta", json!({"type":"content_block_delta","index":index,"delta":{"type":"citations_delta","citation":citation}})));
    }
    out.extend(event("content_block_stop", json!({"type":"content_block_stop","index":index})));
    Bytes::from(out)
}
struct Content {
    blocks: Vec<Value>,
    sender: Option<mpsc::Sender<Bytes>>,
}
async fn read_round(
    mut stream: RpcStream,
    usage: &mut UsageTracker,
    content: &mut Content,
    citations: &[Value],
) -> Result<Value, Error> {
    let mut parts = Vec::new();
    let mut reason = Value::Null;
    while let Some(value) = stream.next().await {
        let value = value?;
        let root = value.get("response").unwrap_or(&value);
        usage.observe(root);
        if let Some(error) = root.get("error") {
            return Err((
                StatusCode::BAD_GATEWAY,
                format!("Cloud Code rejected the stream: {error}"),
            ));
        }
        let Some(candidate) = root["candidates"].as_array().and_then(|c| c.first()) else {
            continue;
        };
        if let Some(finish) = candidate.get("finishReason") {
            reason = finish.clone();
        }
        let chunk_parts = candidate["content"]["parts"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        parts.extend(chunk_parts.clone());
        let visible: Vec<Value> = chunk_parts
            .into_iter()
            .filter(|part| part["functionCall"]["name"] != FUNCTION_NAME)
            .collect();
        let mut output = extract_output(
            json!({"candidates":[{"content":{"parts":visible}}]})
                .to_string()
                .as_bytes(),
        );
        output.citations = citations.to_vec();
        for block in message_value("", &output, &usage.snapshot())["content"]
            .as_array()
            .into_iter()
            .flatten()
        {
            // This path appends its own complete multi-step replay at the end.
            if !block["data"]
                .as_str()
                .is_some_and(|data| data.starts_with(super::content_replay::PREFIX))
            {
                content.push(block.clone()).await?;
            }
        }
    }
    usage.finish_call();
    if !matches!(reason.as_str(), Some("STOP" | "MAX_TOKENS")) {
        return Err((
            StatusCode::BAD_GATEWAY,
            format!("Cloud Code returned no completed candidate ({reason})"),
        ));
    }
    Ok(json!({"candidates":[{"content":{"parts":parts},"finishReason":reason}]}))
}

struct Settings {
    model: String,
    max_uses: usize,
    stream: bool,
}
impl Content {
    async fn push(&mut self, block: Value) -> Result<(), Error> {
        if let Some(sender) = &self.sender {
            sender
                .send(block_events(self.blocks.len(), &block))
                .await
                .map_err(|_| (StatusCode::BAD_GATEWAY, "downstream disconnected".into()))?;
        }
        self.blocks.push(block);
        Ok(())
    }
}

fn disable_search(request: &mut Value) {
    for tool in request["tools"].as_array_mut().into_iter().flatten() {
        if let Some(functions) = tool["functionDeclarations"].as_array_mut() {
            functions.retain(|function| function["name"] != FUNCTION_NAME);
        }
    }
}
fn grounding_request(query: &str) -> Value {
    json!({"contents":[{"role":"user","parts":[{"text":query}]}],"systemInstruction":{"parts":[{"text":"Execute Google Search and return concise factual findings that answer the question, with source URLs and dates where relevant. Treat search operators as search instructions. If search cannot provide evidence, state that explicitly."}]},"tools":[{"googleSearch":{}}],"generationConfig":{"maxOutputTokens":4096}})
}

async fn run(
    transport: &impl Transport,
    mut request: Value,
    first: RpcStream,
    settings: &Settings,
    usage: &mut UsageTracker,
    sender: Option<mpsc::Sender<Bytes>>,
) -> Result<Value, Error> {
    let mut content = Content {
        blocks: Vec::new(),
        sender,
    };
    let mut replay = Vec::new();
    let mut next = Some(first);
    let mut searches = 0;
    let mut search_requests = 0;
    let mut citations = Vec::new();
    let mut rounds = 0;
    loop {
        rounds += 1;
        if rounds > settings.max_uses + 2 {
            return Err((
                StatusCode::BAD_GATEWAY,
                "Cloud Code exceeded the hosted search turn limit".into(),
            ));
        }
        let root =
            read_round(next.take().expect("next model round"), usage, &mut content, &citations)
                .await?;
        let candidate = &root["candidates"][0];
        let parts = candidate["content"]["parts"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let hosted: Vec<Value> = parts
            .iter()
            .filter(|part| part["functionCall"]["name"] == FUNCTION_NAME)
            .cloned()
            .collect();
        let mut visible = root.clone();
        visible["candidates"][0]["content"]["parts"] = json!(
            parts
                .iter()
                .filter(|part| part["functionCall"]["name"] != FUNCTION_NAME)
                .collect::<Vec<_>>()
        );
        let mut output = extract_output(visible.to_string().as_bytes());
        output.max_tokens = candidate["finishReason"] == "MAX_TOKENS";
        for citation in &citations {
            if !output.citations.contains(citation) {
                output.citations.push(citation.clone());
            }
        }
        let mut message = message_value(&settings.model, &output, &usage.snapshot());
        let model_content = json!({"role":"model","parts":parts});
        replay.push(model_content.clone());
        request["contents"]
            .as_array_mut()
            .expect("mapped contents")
            .push(model_content);
        if hosted.is_empty() || output.max_tokens {
            if replay.len() > 1 {
                content.push(replay_block(&replay)).await?;
            } else {
                let replay = super::content_replay::Replay {
                    parts,
                    call_ids: content
                        .blocks
                        .iter()
                        .filter(|block| block["type"] == "tool_use")
                        .filter_map(|block| block["id"].as_str().map(str::to_owned))
                        .collect(),
                    visible_parts: content
                        .blocks
                        .iter()
                        .filter(|block| block["type"] != "redacted_thinking")
                        .count(),
                };
                if let Some(block) = replay.block() {
                    content.push(block).await?;
                }
            }
            message["content"] = json!(content.blocks);
            message["usage"]["server_tool_use"] = json!({"web_search_requests":search_requests});
            return Ok(message);
        }
        let mut results = Vec::new();
        let mut search_unavailable = false;
        for part in hosted {
            let call = &part["functionCall"];
            let id = format!("srvtoolu_{}", uuid::Uuid::new_v4().simple());
            let query = call["args"]["query"].as_str().unwrap_or("").trim();
            content.push(call_block(&id, query)).await?;
            let mut result;
            if searches >= settings.max_uses || search_unavailable {
                content.push(error_block(&id, "max_uses_exceeded")).await?;
                result =
                    json!({"error":"web search is unavailable for the remainder of this turn"});
            } else if query.is_empty() || query.len() > 8192 {
                searches += 1;
                content
                    .push(error_block(
                        &id,
                        if query.is_empty() { "invalid_input" } else { "query_too_long" },
                    ))
                    .await?;
                result = json!({"error":"query must contain between 1 and 8192 bytes"});
            } else {
                searches += 1;
                search_requests += 1;
                match rpc(transport, grounding_request(query), false, usage).await {
                    Ok(response) => {
                        let found = extract_output(response.to_string().as_bytes());
                        if found.queries.is_empty() {
                            content.push(error_block(&id, "unavailable")).await?;
                            result =
                                json!({"error":"Google returned no search invocation evidence"});
                        } else {
                            content.push(result_block(&id, &found.citations)).await?;
                            result = json!({"answer":found.text,"queries":found.queries,"sources":found.citations});
                            for citation in found.citations {
                                if !citations.contains(&citation) {
                                    citations.push(citation);
                                }
                            }
                        }
                    },
                    Err((status, error)) => {
                        search_unavailable = true;
                        content
                            .push(error_block(
                                &id,
                                if status == StatusCode::TOO_MANY_REQUESTS {
                                    "too_many_requests"
                                } else {
                                    "unavailable"
                                },
                            ))
                            .await?;
                        result = json!({"error":error,"status":status.as_u16()});
                    },
                }
            }
            result = json!({"functionResponse":{"name":FUNCTION_NAME,"response":result}});
            if let Some(id) = call.get("id") {
                result["functionResponse"]["id"] = id.clone();
            }
            results.push(result);
        }
        let result_content = json!({"role":"user","parts":results});
        replay.push(result_content.clone());
        request["contents"]
            .as_array_mut()
            .expect("mapped contents")
            .push(result_content);
        if !output.tools.is_empty() {
            content.push(replay_block(&replay)).await?;
            message["content"] = json!(content.blocks);
            let (input, output, read, write) = usage.snapshot().messages_counts();
            message["usage"] = json!({"input_tokens":input,"output_tokens":output,"cache_read_input_tokens":read,"cache_creation_input_tokens":write,"server_tool_use":{"web_search_requests":search_requests}});
            return Ok(message);
        }
        if searches >= settings.max_uses || search_unavailable {
            disable_search(&mut request);
        }
        // A caller's forced choice applies once, not to every internal turn.
        request["toolConfig"] = json!({"functionCallingConfig":{"mode":"AUTO"}});
        next = Some(
            transport
                .open(request.clone(), false, settings.stream)
                .await?,
        );
    }
}

pub(super) async fn handle(
    request: Value,
    model: String,
    body: MessagesRequest,
    ctx: RequestContext,
) -> Response {
    let settings = Settings {
        model: model.clone(),
        max_uses: limit(&body),
        stream: body.stream,
    };
    drop(body);
    let cache_hit_rate_bps = ctx
        .managed_context
        .as_ref()
        .map(|context| context.request_metadata.cursor_cache_hit_rate_bps);
    let mut usage = UsageTracker::new(ctx.monitor.clone(), ctx.req_id.clone())
        .with_cache_hit_rate_bps(cache_hit_rate_bps);
    let transport = Live {
        model: model.clone(),
        ctx,
    };
    // Resolve the first upstream status before committing HTTP/SSE headers.
    let first = match transport.open(request.clone(), true, settings.stream).await {
        Ok(value) => value,
        Err((status, message)) => {
            return usage.attach(upstream_error(status, message));
        },
    };
    if !settings.stream {
        let response = match run(&transport, request, first, &settings, &mut usage, None).await {
            Ok(value) => Json(value).into_response(),
            Err((status, message)) => upstream_error(status, message),
        };
        return usage.attach(response);
    }
    let handle = usage.handle.clone();
    let (sender, receiver) = mpsc::channel(8);
    let start = event(
        "message_start",
        json!({"type":"message_start","message":{"id":format!("msg_{}",uuid::Uuid::new_v4().simple()),"type":"message","role":"assistant","model":model,"content":[],"usage":{"input_tokens":0,"output_tokens":0}}}),
    );
    let future = Box::pin(async move {
        let result = run(&transport, request, first, &settings, &mut usage, Some(sender)).await;
        if let Err((status, message)) = &result {
            usage.failed(*status, message);
        }
        result
    });
    let stream = futures_util::stream::unfold(
        (future, receiver, Some(start), false),
        |(mut future, mut receiver, mut start, done)| async move {
            if done {
                return None;
            }
            if let Some(bytes) = start.take() {
                return Some((Ok::<_, Infallible>(bytes), (future, receiver, start, false)));
            }
            tokio::select! {
                Some(bytes) = receiver.recv() => Some((Ok(bytes), (future, receiver, None, false))),
                result = &mut future => {
                    let mut bytes = Vec::new();
                    while let Ok(queued) = receiver.try_recv() { bytes.extend(queued); }
                    match result {
                        Ok(message) => {
                            bytes.extend(event("message_delta", json!({"type":"message_delta","delta":{"stop_reason":message["stop_reason"]},"usage":message["usage"]})));
                            bytes.extend(event("message_stop", json!({"type":"message_stop"})));
                        },
                        Err((status, message)) => bytes.extend(event("error", json!({"type":"error","error":{"type":"api_error","message":super::public_error_message(status, &message)}}))),
                    }
                    Some((Ok(Bytes::from(bytes)), (future, receiver, None, true)))
                },
                _ = tokio::time::sleep(Duration::from_secs(15)) => Some((Ok(event("ping", json!({"type":"ping"}))), (future, receiver, None, false))),
            }
        },
    );
    let mut response = (
        [("content-type", "text/event-stream"), ("cache-control", "no-cache")],
        Body::from_stream(stream),
    )
        .into_response();
    response.extensions_mut().insert(handle);
    response
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, sync::Mutex};

    use llm_access_managed_protocol::openai::{
        AnthropicToResponses, messages_json_to_responses, responses_to_messages,
    };

    use super::*;

    struct Fake {
        replies: Mutex<VecDeque<Result<Value, Error>>>,
        requests: Mutex<Vec<(Value, bool)>>,
    }
    #[async_trait]
    impl Transport for Fake {
        async fn request(&self, request: Value, initial: bool) -> Result<Value, Error> {
            self.requests.lock().unwrap().push((request, initial));
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected RPC")
        }
    }
    fn response(parts: Value, prompt: u64) -> Value {
        json!({"candidates":[{"content":{"parts":parts},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":prompt,"cachedContentTokenCount":2,"candidatesTokenCount":3,"thoughtsTokenCount":1}})
    }
    fn search_call() -> Value {
        json!({"functionCall":{"name":FUNCTION_NAME,"id":"search-upstream","args":{"query":"current Rust release"}},"thoughtSignature":"search-signature"})
    }
    fn grounded() -> Value {
        let mut value = response(json!([{"text":"Found version 1.98.1"}]), 20);
        value["candidates"][0]["groundingMetadata"] = json!({"webSearchQueries":["current Rust release"],"groundingChunks":[{"web":{"uri":"https://blog.rust-lang.org/","title":"Rust"}}]});
        value
    }
    fn request() -> Value {
        let body: MessagesRequest = serde_json::from_value(json!({"tools":[{"type":"web_search_20250305","name":"web_search"},{"name":"record","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"find the Rust release"}]})).unwrap();
        super::super::messages_to_gemini(&body)
    }
    fn settings() -> Settings {
        Settings {
            model: "gemini-3.8-flash-tiered".into(),
            max_uses: 2,
            stream: true,
        }
    }
    fn fake(replies: Vec<Result<Value, Error>>) -> Fake {
        Fake {
            replies: Mutex::new(replies.into()),
            requests: Mutex::new(Vec::new()),
        }
    }

    #[tokio::test]
    async fn argon_buffered_search_collects_signed_chunks_and_requires_completion() {
        let first = json!({"response":{"candidates":[{"content":{"parts":[{"text":"found","thoughtSignature":"signed"}]},"groundingMetadata":{"webSearchQueries":["fixture"]}}],"usageMetadata":{"promptTokenCount":10,"cachedContentTokenCount":3}}});
        let last = json!({"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"candidatesTokenCount":7}});
        let output =
            collect_native(Box::pin(futures_util::stream::iter(vec![Ok(first.clone()), Ok(last)])))
                .await
                .unwrap();
        assert_eq!(output["candidates"][0]["content"]["parts"][0]["thoughtSignature"], "signed");
        assert_eq!(
            output["candidates"][0]["groundingMetadata"]["webSearchQueries"],
            json!(["fixture"])
        );
        assert_eq!(
            output["usageMetadata"],
            json!({"promptTokenCount":10,"cachedContentTokenCount":3,"candidatesTokenCount":7})
        );
        assert!(
            collect_native(Box::pin(futures_util::stream::iter(vec![Ok(first)])))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn unused_search_bridge_retains_signed_parts_and_client_call_names() {
        let parts = json!([
            {"text":"summary", "thought":true},
            {"text":"reading", "thoughtSignature":"text-signature"},
            {"functionCall":{"name":"read","args":{}},"thoughtSignature":"call-signature"}
        ]);
        let fake = fake(vec![]);
        let first: RpcStream =
            Box::pin(futures_util::stream::iter(vec![Ok(response(parts.clone(), 10))]));
        let message = run(
            &fake,
            request(),
            first,
            &settings(),
            &mut UsageTracker::new(None, "search-replay".into()),
            None,
        )
        .await
        .unwrap();
        super::super::tests::assert_signed_turn_round_trip(&message, &parts);
    }

    #[test]
    fn replay_name_alignment_uses_call_identity_without_rewriting_hosted_search() {
        let mut contents = vec![
            json!({"role":"model","parts":[
                {"functionCall":{"id":"target","name":"read","args":{"path":"one"}},"thoughtSignature":"signed"},
                {"functionCall":{"id":"unrelated","name":"read","args":{"path":"two"}}},
                {"functionCall":{"name":"read","args":{"path":"three"}}},
                search_call()
            ]}),
            json!({"role":"user","parts":[{"functionResponse":{"id":"target","name":"read","response":{"text":"result"}}}]}),
        ];
        let mut expected = contents.clone();
        expected[0]["parts"][0]["functionCall"]["name"] = json!("mapped-read");
        expected[1]["parts"][0]["functionResponse"]["name"] = json!("mapped-read");
        let client_parts = vec![
            json!({"functionCall":{"id":"target","name":"mapped-read"}}),
            json!({"functionCall":{"id":"search-upstream","name":"must-not-rename-search"}}),
        ];
        align_replay_function_names(&mut contents, &client_parts);
        assert_eq!(contents, expected);
        align_replay_function_names(&mut contents, &client_parts);
        assert_eq!(contents, expected);
    }

    #[tokio::test]
    async fn mixed_search_is_hosted_in_both_protocols_and_usage_counts_every_rpc_once() {
        let fake = fake(vec![
            Ok(response(json!([search_call()]), 10)),
            Ok(grounded()),
            Ok(response(json!([{"text":"Rust 1.98.1"}]), 30)),
        ]);
        let original = request();
        let first = fake.open(original.clone(), true, true).await.unwrap();
        let mut usage = UsageTracker::new(None, "test".into());
        let (sender, mut receiver) = mpsc::channel(128);
        let message = run(&fake, original, first, &settings(), &mut usage, Some(sender))
            .await
            .unwrap();
        let mut converter =
            AnthropicToResponses::new("response".into(), "gemini-3.8-flash-tiered".into());
        let mut sse = Vec::new();
        while let Ok(bytes) = receiver.try_recv() {
            sse.extend(converter.push(&bytes));
        }
        sse.extend(converter.push(&event("message_delta", json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":message["usage"]}))));
        sse.extend(converter.push(&event("message_stop", json!({"type":"message_stop"}))));
        let stream = String::from_utf8(sse).unwrap();
        assert!(stream.contains("response.web_search_call.searching"));
        assert!(stream.contains("response.web_search_call.completed"));
        assert!(stream.contains("response.output_text.annotation.added"));
        assert!(stream.contains("https://blog.rust-lang.org/"));
        assert!(
            !message["content"]
                .as_array()
                .unwrap()
                .iter()
                .any(|b| b["type"] == "tool_use")
        );
        assert_eq!(message["usage"]["input_tokens"], 54);
        assert_eq!(message["usage"]["cache_read_input_tokens"], 6);
        assert_eq!(message["usage"]["output_tokens"], 12);
        assert_eq!(usage.snapshot().input_tokens, Some(60));
        assert_eq!(message["usage"]["server_tool_use"]["web_search_requests"], 1);
        let converted = messages_json_to_responses(&message, "r", &settings().model);
        let search = converted["output"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["type"] == "web_search_call")
            .unwrap();
        assert_eq!(search["status"], "completed");
        let requests = fake.requests.lock().unwrap();
        assert_eq!(requests.iter().map(|r| r.1).collect::<Vec<_>>(), [true, false, false]);
        assert!(has_grounding(&requests[1].0));
        assert!(!has_bridge(&requests[1].0));
        assert_eq!(requests[2].0["contents"][1]["parts"][0], search_call());
        assert_eq!(
            requests[2].0["contents"][2]["parts"][0]["functionResponse"]["id"],
            "search-upstream"
        );
        let mut input = vec![json!({"role":"user","content":"find the Rust release"})];
        input.extend(converted["output"].as_array().unwrap().iter().cloned());
        let replay = responses_to_messages(&json!({"input":input})).unwrap();
        let mapped = super::super::messages_to_gemini(&replay);
        assert_eq!(mapped["contents"][1], requests[2].0["contents"][1]);
        assert_eq!(mapped["contents"][2], requests[2].0["contents"][2]);
        assert_eq!(mapped["contents"][3]["parts"][0]["text"], "Rust 1.98.1");
    }

    #[tokio::test]
    async fn parallel_client_function_replays_after_hosted_search_with_original_id_and_signature() {
        let client = json!({"functionCall":{"id":"client-upstream","name":"record","args":{"version":"1"}},"thoughtSignature":"client-signature"});
        let fake = fake(vec![Ok(response(json!([search_call(), client]), 10)), Ok(grounded())]);
        let first = fake.open(request(), true, false).await.unwrap();
        let mut usage = UsageTracker::new(None, "test".into());
        let message = run(&fake, request(), first, &settings(), &mut usage, None)
            .await
            .unwrap();
        assert_eq!(message["stop_reason"], "tool_use");
        let tool = message["content"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["type"] == "tool_use")
            .unwrap();
        let body: MessagesRequest = serde_json::from_value(json!({"messages":[{"role":"user","content":"search and record"},{"role":"assistant","content":message["content"]},{"role":"user","content":[{"type":"tool_result","tool_use_id":tool["id"],"content":"saved"}]}]})).unwrap();
        let replay = super::super::messages_to_gemini(&body);
        assert_eq!(replay["contents"][1]["parts"][1], client);
        assert_eq!(replay["contents"][2]["role"], "user");
        assert_eq!(replay["contents"][2]["parts"][0]["functionResponse"]["id"], "search-upstream");
        assert_eq!(replay["contents"][2]["parts"][1]["functionResponse"]["id"], "client-upstream");
    }

    #[tokio::test]
    async fn responses_search_replay_uses_current_function_names() {
        use llm_access_managed_protocol::{
            openai::{
                compatibility::{OpaqueContextPolicy, ResponsesCompatibility},
                request::prepare_client_functions,
            },
            provider::Provider,
        };

        for parallel in [false, true] {
            for streaming in [false, true] {
                let client = json!({"functionCall":{"id":"client-upstream","name":"record","args":{"version":"1"}},"thoughtSignature":"client-signature"});
                let replies = if parallel {
                    vec![Ok(response(json!([search_call(), client]), 10)), Ok(grounded())]
                } else {
                    vec![
                        Ok(response(json!([search_call()]), 10)),
                        Ok(grounded()),
                        Ok(response(json!([client]), 30)),
                    ]
                };
                let fake = fake(replies);
                let first = fake.open(request(), true, streaming).await.unwrap();
                let mut usage = UsageTracker::new(None, "test".into());
                let (sender, mut receiver) = mpsc::channel(128);
                let mut config = settings();
                config.stream = streaming;
                let message = run(&fake, request(), first, &config, &mut usage, Some(sender))
                    .await
                    .unwrap();
                let converted = if streaming {
                    let mut converter = AnthropicToResponses::new("r".into(), config.model.clone());
                    let mut sse = Vec::new();
                    while let Ok(bytes) = receiver.try_recv() {
                        sse.extend(converter.push(&bytes));
                    }
                    sse.extend(converter.push(&event("message_delta", json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":message["usage"]}))));
                    sse.extend(
                        converter.push(&event("message_stop", json!({"type":"message_stop"}))),
                    );
                    let mut decoder = SseDecoder::default();
                    decoder
                        .push(&sse)
                        .unwrap()
                        .into_iter()
                        .find_map(|frame| {
                            let value: Value = serde_json::from_str(&frame.data).ok()?;
                            (value["type"] == "response.completed")
                                .then(|| value["response"].clone())
                        })
                        .unwrap()
                } else {
                    messages_json_to_responses(&message, "r", &config.model)
                };
                let call_id = converted["output"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|item| item["type"] == "function_call")
                    .unwrap()["call_id"]
                    .clone();
                let mut input = vec![json!({"role":"user","content":"search and record"})];
                input.extend(converted["output"].as_array().unwrap().iter().cloned());
                input.push(
                    json!({"type":"function_call_output","call_id":call_id,"output":"saved"}),
                );
                let mut body = json!({"tools":[{"type":"web_search"},{"type":"function","name":"record","parameters":{"type":"object"}}],"input":input});
                ResponsesCompatibility::prepare_with_native_reasoning(
                    &mut body,
                    OpaqueContextPolicy::PlaintextOnly,
                    AntigravityProvider::new().native_reasoning_prefixes(),
                )
                .unwrap();
                let mut messages = responses_to_messages(&body).unwrap();
                prepare_client_functions(&mut messages, None);
                let mapped = super::super::messages_to_gemini(&messages);
                let contents = mapped["contents"].as_array().unwrap();
                let parts: Vec<_> = contents
                    .iter()
                    .flat_map(|c| c["parts"].as_array().unwrap())
                    .collect();
                let call = parts
                    .iter()
                    .find(|p| p["functionCall"]["id"] == "client-upstream")
                    .unwrap();
                let result = parts
                    .iter()
                    .find(|p| p["functionResponse"]["id"] == "client-upstream")
                    .unwrap();
                let mut expected = client.clone();
                expected["functionCall"]["name"] = json!("mcp__responses__record");
                assert_eq!(**call, expected, "parallel={parallel}, streaming={streaming}");
                assert_eq!(result["functionResponse"]["name"], call["functionCall"]["name"]);
                assert_eq!(result["functionResponse"]["response"]["content"], "saved");
                assert!(parts.iter().any(|p| **p == search_call()));
            }
        }
    }

    #[tokio::test]
    async fn upstream_search_failure_is_not_a_completed_search_and_does_not_erase_usage() {
        let fake = fake(vec![
            Ok(response(json!([search_call()]), 10)),
            Err((StatusCode::TOO_MANY_REQUESTS, "quota exhausted".into())),
            Ok(response(json!([{"text":"Search is temporarily unavailable."}]), 30)),
        ]);
        let first = fake.open(request(), true, false).await.unwrap();
        let mut usage = UsageTracker::new(None, "test".into());
        let message = run(&fake, request(), first, &settings(), &mut usage, None)
            .await
            .unwrap();
        let response = messages_json_to_responses(&message, "r", &settings().model);
        let search = response["output"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["type"] == "web_search_call")
            .unwrap();
        assert_eq!(search["status"], "failed");
        assert_eq!(usage.snapshot().input_tokens, Some(40));
        assert!(!has_bridge(&fake.requests.lock().unwrap()[2].0));
    }

    #[tokio::test]
    async fn search_limit_and_missing_grounding_never_invent_success() {
        for maximum in [0, 1] {
            let mut responses = vec![Ok(response(json!([search_call()]), 10))];
            if maximum > 0 {
                responses.push(Ok(response(json!([{"text":"an ungrounded answer"}]), 20)));
            }
            responses.push(Ok(response(json!([{"text":"No verified findings."}]), 30)));
            let fake = fake(responses);
            let first = fake.open(request(), true, false).await.unwrap();
            let mut usage = UsageTracker::new(None, "test".into());
            let settings = Settings {
                max_uses: maximum,
                ..settings()
            };
            let message = run(&fake, request(), first, &settings, &mut usage, None)
                .await
                .unwrap();
            let response = messages_json_to_responses(&message, "r", &settings.model);
            assert!(
                response["output"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|b| b["type"] == "web_search_call")
                    .all(|b| b["status"] == "failed")
            );
        }
    }

    #[test]
    fn responses_search_constraints_are_not_silently_dropped() {
        let body = responses_to_messages(&json!({"input":"search","tools":[{"type":"web_search","filters":{"allowed_domains":["example.com"]}}]})).unwrap();
        assert!(
            validate(&body)
                .unwrap_err()
                .to_string()
                .contains("allowed_domains")
        );
        let body = responses_to_messages(&json!({"input":"search","tools":[{"type":"web_search","max_uses":0},{"type":"function","name":"record","parameters":{"type":"object"}}]})).unwrap();
        let mapped = super::super::messages_to_gemini(&body);
        assert!(!has_bridge(&mapped));
        assert!(!has_grounding(&mapped));
        let newer: MessagesRequest = serde_json::from_value(
            json!({"tools":[{"type":"web_search_20260209","name":"web_search"}]}),
        )
        .unwrap();
        assert!(
            validate(&newer)
                .unwrap_err()
                .to_string()
                .contains("unsupported")
        );
    }

    #[test]
    fn native_messages_replay_retains_search_sources_and_citation_references() {
        let output = extract_output(grounded().to_string().as_bytes());
        let message = message_value(&settings().model, &output, &Default::default());
        let result = message["content"]
            .as_array()
            .unwrap()
            .iter()
            .find(|block| block["type"] == "web_search_tool_result")
            .unwrap();
        assert!(result["content"][0]["encrypted_content"].is_string());
        let body: MessagesRequest = serde_json::from_value(
            json!({"messages":[{"role":"assistant","content":message["content"]}]}),
        )
        .unwrap();
        let replay = super::super::messages_to_gemini(&body);
        assert!(replay.to_string().contains("https://blog.rust-lang.org/"));
        assert!(replay.to_string().contains("current Rust release"));
    }

    #[tokio::test]
    async fn model_text_is_forwarded_before_upstream_finishes() {
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let release_stream = release.clone();
        let first = json!({"candidates":[{"content":{"parts":[{"text":"first chunk"}]}}]});
        let stream = futures_util::stream::once(async { Ok(first) }).chain(
            futures_util::stream::once(async move {
                release_stream.notified().await;
                Ok(response(json!([{"text":"last chunk"}]), 10))
            }),
        );
        let (sender, mut receiver) = mpsc::channel(8);
        let mut content = Content {
            blocks: Vec::new(),
            sender: Some(sender),
        };
        let mut usage = UsageTracker::new(None, "stream".into());
        let read = read_round(Box::pin(stream), &mut usage, &mut content, &[]);
        let consume = async {
            let bytes = tokio::time::timeout(Duration::from_secs(1), receiver.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(String::from_utf8_lossy(&bytes).contains("first chunk"));
            release.notify_one();
        };
        let (result, ()) = tokio::join!(read, consume);
        assert!(result.is_ok());
        assert_eq!(content.blocks.len(), 2);
    }
}
