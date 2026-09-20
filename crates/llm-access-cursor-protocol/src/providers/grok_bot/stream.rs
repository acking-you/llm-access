//! Inference frames and hosted web tools rendered through the shared SSE
//! encoder.

use std::collections::BTreeMap;

use anyhow::{Context, bail};
use bytes::Bytes;
use futures_util::StreamExt;
use prost::Message;
use serde_json::{Value, json};
use tokio::sync::mpsc::Sender;

use super::{
    client::{self, Client},
    proto,
    request::{self, HostedTool, PreparedRequest},
};
use crate::{
    provider::RequestContext,
    providers::cursor::{
        connect::{
            ConnectFrameDecoder, FLAG_END, FLAG_GZIP, decode_gzip_frame, parse_connect_error,
        },
        request::json_to_prost_struct,
        response::CursorStreamEvent,
        sse::CursorSseEncoder,
        usage::UsageProvenance,
    },
};

pub type Output = Result<Bytes, std::io::Error>;

#[derive(Default)]
struct Call {
    id: String,
    name: String,
    args: String,
    complete: bool,
}
struct Turn {
    history: proto::CoreMessage,
    calls: Vec<Call>,
    usage: UsageProvenance,
    limited: bool,
}

#[derive(Default)]
struct Activity {
    searches: u64,
    fetches: u64,
    rounds: u64,
    invocations: Vec<String>,
    tools: Vec<Value>,
    uses: BTreeMap<String, u64>,
}

pub async fn run(
    client: Client,
    response: reqwest::Response,
    mut request: PreparedRequest,
    mut encoder: CursorSseEncoder,
    ctx: RequestContext,
    tx: Sender<Output>,
) -> anyhow::Result<()> {
    let mut response = response;
    let mut total: Option<UsageProvenance> = None;
    let mut activity = Activity::default();
    for iteration in 0..9 {
        activity.rounds += 1;
        if let Some(invocation) = &request.wire.invocation_id {
            activity.invocations.push(invocation.clone());
        }
        let turn = read_turn(response, &mut encoder, &ctx, &tx, total.as_ref(), &activity).await?;
        total = Some(combine(total.as_ref(), &turn.usage));
        let usage = total.as_ref().expect("turn usage");
        observe(&mut encoder, &ctx, usage, &activity);
        request.wire.messages.push(turn.history);
        let mut external = Vec::new();
        let mut hosted = Vec::new();
        for call in turn.calls {
            if !request.allowed.contains(&call.name) {
                bail!("Grok Bot returned an undeclared tool");
            }
            if let Some(kind) = request.hosted.get(&call.name) {
                hosted.push((call, *kind));
            } else {
                external.push(call);
            }
        }
        if iteration == 8 && !hosted.is_empty() {
            bail!("Grok Bot exceeded the hosted tool round limit");
        }
        for (call, spec) in hosted {
            let kind = spec.kind;
            let input: Value = serde_json::from_str(&call.args)?;
            let id = public_tool_id(&call.id);
            let field = if kind == HostedTool::Search { "query" } else { "url" };
            let query = request::required(&input, field)?;
            let (method, payload, start) = if kind == HostedTool::Search {
                (
                    "RunWebSearch",
                    json!({"searchTerm":query,"modelId":request.wire.requested_model.as_ref().map(|m| m.model_id.as_str()).unwrap_or_default()}),
                    CursorStreamEvent::HostedSearchStarted {
                        tool_use_id: id.clone(),
                        query: query.into(),
                    },
                )
            } else {
                let url = url::Url::parse(query).context("Invalid web fetch URL")?;
                if !matches!(url.scheme(), "http" | "https")
                    || url.host_str().is_none()
                    || !url.username().is_empty()
                    || url.password().is_some()
                {
                    bail!("Web fetch requires an HTTP(S) URL without credentials");
                }
                ("RunWebFetch", json!({"url":query}), CursorStreamEvent::HostedFetchStarted {
                    tool_use_id: id.clone(),
                    url: query.into(),
                })
            };
            encoder.push_event(&start);
            flush(&mut encoder, &tx).await?;
            let started = std::time::Instant::now();
            let uses = activity.uses.entry(call.name.clone()).or_default();
            let limit_reached = spec.max_uses.is_some_and(|limit| *uses >= limit);
            let result = if limit_reached {
                Err(anyhow::anyhow!("max_uses_exceeded"))
            } else {
                *uses += 1;
                if kind == HostedTool::Search {
                    activity.searches += 1;
                } else {
                    activity.fetches += 1;
                }
                observe(&mut encoder, &ctx, usage, &activity);
                client
                    .unary("aiserver.v1.AiService", method, payload, &ctx)
                    .await
            };
            let status = result.as_ref().err().and_then(|error| {
                error
                    .downcast_ref::<client::UpstreamStatus>()
                    .map(|error| error.status)
            });
            let parsed = result.and_then(|result| {
                hosted_content(kind, &result, query)
                    .map(|(content, error)| (result, content, error))
            });
            let (result, content, is_error, error) = match parsed {
                Ok((result, content, is_error)) => (result, content, is_error, None),
                Err(error) => {
                    let message = error.to_string();
                    let code = if limit_reached { "max_uses_exceeded" } else { "unavailable" };
                    let content = json!({"type":if kind == HostedTool::Search {"web_search_tool_result_error"} else {"web_fetch_tool_result_error"},"error_code":code});
                    (json!({"error":code}), content, true, Some(message))
                },
            };
            activity.tools.push(json!({
                "tool_call_id":id, "tool_name":call.name, "operation":method,
                "status":if is_error {"error"} else {"completed"}, "upstream_status":status,
                "duration_ms":started.elapsed().as_millis() as u64,
                "error":error, "limit_reached":limit_reached,
                "result_count":result.get("documents").and_then(Value::as_array).map(Vec::len),
            }));
            let event = if kind == HostedTool::Search {
                CursorStreamEvent::HostedSearch {
                    tool_use_id: id,
                    query: query.into(),
                    result_content: content,
                }
            } else {
                CursorStreamEvent::HostedFetch {
                    tool_use_id: id,
                    url: query.into(),
                    result_content: content,
                }
            };
            encoder.push_event(&event);
            request
                .wire
                .messages
                .push(request::tool_result(&call.id, &call.name, &result, is_error));
            observe(&mut encoder, &ctx, usage, &activity);
            flush(&mut encoder, &tx).await?;
        }
        if !external.is_empty() {
            for call in external {
                encoder.emit_tool_block(&public_tool_id(&call.id), &call.name, &call.args);
            }
            encoder.finish_with_reason("tool_use");
            return flush(&mut encoder, &tx).await;
        }
        if request.wire.messages.last().is_none_or(|m| m.role != 3) || turn.limited {
            encoder.finish_with_reason(if turn.limited { "max_tokens" } else { "end_turn" });
            return flush(&mut encoder, &tx).await;
        }
        request.wire.invocation_id = Some(uuid::Uuid::new_v4().to_string());
        response = client.inference(&request.wire, &ctx).await?;
        if !response.status().is_success() {
            bail!("Grok Bot continuation returned HTTP {}", response.status().as_u16());
        }
    }
    bail!("Grok Bot hosted tool round limit")
}

async fn read_turn(
    response: reqwest::Response,
    encoder: &mut CursorSseEncoder,
    ctx: &RequestContext,
    tx: &Sender<Output>,
    previous: Option<&UsageProvenance>,
    activity: &Activity,
) -> anyhow::Result<Turn> {
    let mut stream = response.bytes_stream();
    let mut decoder = ConnectFrameDecoder::new();
    let mut ended = false;
    let mut extended = false;
    let mut response_messages = false;
    let mut usage = UsageProvenance::default();
    let mut calls: BTreeMap<String, Call> = BTreeMap::new();
    let mut order = Vec::new();
    let mut history = proto::CoreMessage {
        role: 2,
        ..Default::default()
    };
    let mut thinking = proto::ReasoningPart::default();
    let mut limited = false;
    let mut content_bytes = 0usize;
    while let Some(chunk) = tokio::time::timeout(client::IDLE_TIMEOUT, stream.next())
        .await
        .context("Grok Bot stream idle timeout")?
    {
        for frame in decoder.push_with_limit(chunk?, client::MAX_FRAME)? {
            if ended {
                bail!("Grok Bot frame after end trailer");
            }
            if frame.flags & !(FLAG_END | FLAG_GZIP) != 0 {
                bail!("Unknown Grok Bot Connect flags");
            }
            let payload = if frame.flags & FLAG_GZIP != 0 {
                decode_gzip_frame(&frame.payload)?
            } else {
                frame.payload.to_vec()
            };
            if frame.flags & FLAG_END != 0 {
                if let Some(error) = parse_connect_error(&payload) {
                    return Err(error.into());
                }
                if !payload.is_empty() {
                    let _: Value =
                        serde_json::from_slice(&payload).context("Invalid Connect trailer")?;
                }
                ended = true;
                continue;
            }
            let frame = proto::StreamResponse::decode(payload.as_slice())
                .context("Invalid Grok Bot protobuf")?;
            if let Some(error) = frame.error {
                if error.is_output_token_limit_error || error.error_type == 3 {
                    limited = true;
                } else {
                    bail!("{}", error.message);
                }
            }
            if let Some(info) = frame.response_info {
                response_messages |= !info.messages.is_empty();
                if let Some(error) = info.error_message.filter(|e| !e.is_empty()) {
                    bail!("{error}");
                }
                if !info.model.is_empty() {
                    if let Some(monitor) = &ctx.monitor {
                        monitor.model_resolved(&ctx.req_id, &info.model);
                    }
                }
            }
            if let Some(part) = frame.thinking_part {
                content_bytes = content_bytes.saturating_add(part.text.len());
                thinking.text.push_str(&part.text);
                encoder.emit_thinking_delta(&part.text);
                if let Some(signature) = part.signature {
                    content_bytes = content_bytes.saturating_add(signature.len());
                    thinking.signature = Some(signature);
                }
                if part.is_final {
                    encoder.finish_thinking(Some(thinking.signature.as_deref().unwrap_or("")));
                    history.reasoning_parts.push(std::mem::take(&mut thinking));
                }
            }
            if let Some(part) = frame.text_part {
                content_bytes = content_bytes.saturating_add(part.text.len());
                if !thinking.text.is_empty() || thinking.signature.is_some() {
                    encoder.finish_thinking(Some(thinking.signature.as_deref().unwrap_or("")));
                    history.reasoning_parts.push(std::mem::take(&mut thinking));
                }
                history.text.get_or_insert_default().push_str(&part.text);
                encoder.emit_text_delta(&part.text);
            }
            if let Some(part) = frame.tool_call_part {
                content_bytes = content_bytes.saturating_add(
                    part.args.len() + part.tool_call_id.len() + part.tool_name.len(),
                );
                if part.tool_call_id.is_empty() {
                    bail!("Grok Bot tool call has no id");
                }
                if !calls.contains_key(&part.tool_call_id) {
                    order.push(part.tool_call_id.clone());
                }
                let call = calls
                    .entry(part.tool_call_id.clone())
                    .or_insert_with(|| Call {
                        id: part.tool_call_id,
                        ..Default::default()
                    });
                if call.complete {
                    bail!("Grok Bot tool delta after completion");
                }
                if !part.tool_name.is_empty() {
                    if !call.name.is_empty() && call.name != part.tool_name {
                        bail!("Grok Bot tool name changed");
                    }
                    call.name = part.tool_name;
                }
                if part.is_complete {
                    if !part.args.is_empty() {
                        call.args = part.args;
                    }
                    call.complete = true;
                    let input: Value = serde_json::from_str(&call.args)
                        .context("Grok Bot tool args are invalid JSON")?;
                    history.tool_calls.push(proto::ToolCall {
                        tool_call_id: call.id.clone(),
                        tool_name: call.name.clone(),
                        args: Some(
                            json_to_prost_struct(&input).context("Tool args must be an object")?,
                        ),
                        ..Default::default()
                    });
                } else {
                    call.args.push_str(&part.args);
                }
                if call.args.len() > client::MAX_FRAME || order.len() > 128 {
                    bail!("Grok Bot tool payload exceeds limit");
                }
            }
            if let Some(basic) = frame.usage.filter(|_| !extended) {
                usage.record(
                    Some(counter(basic.prompt_tokens)?),
                    Some(counter(basic.completion_tokens)?),
                    None,
                    None,
                    None,
                );
            }
            if let Some(report) = frame.extended_usage {
                extended = true;
                usage.record(
                    Some(counter(report.input_tokens)?),
                    Some(counter(report.output_tokens)?),
                    Some(counter(report.cache_read_tokens)?),
                    Some(counter(report.cache_write_tokens)?),
                    None,
                );
            }
            // Basic and extended reports are snapshots, never deltas. Missing
            // reasoning remains unknown; no estimate enters the usage journal.
            observe(encoder, ctx, &combine(previous, &usage), activity);
            if content_bytes > 32 * 1024 * 1024 {
                bail!("Grok Bot output exceeds limit");
            }
            flush(encoder, tx).await?;
        }
    }
    if !ended || decoder.buffered() != 0 {
        bail!("Grok Bot stream ended without a complete trailer");
    }
    if response_messages
        && history.text.is_none()
        && thinking.text.is_empty()
        && history.reasoning_parts.is_empty()
        && calls.is_empty()
    {
        bail!("Grok Bot returned response messages without streaming their content");
    }
    if calls.values().any(|c| !c.complete || c.name.is_empty()) {
        bail!("Grok Bot stream ended with an incomplete tool call");
    }
    if !thinking.text.is_empty() || thinking.signature.is_some() {
        encoder.finish_thinking(Some(thinking.signature.as_deref().unwrap_or("")));
        history.reasoning_parts.push(thinking);
    }
    Ok(Turn {
        history,
        calls: order
            .into_iter()
            .filter_map(|id| calls.remove(&id))
            .collect(),
        usage,
        limited,
    })
}

fn counter(value: i32) -> anyhow::Result<u64> {
    u64::try_from(value).context("Negative Grok Bot token count")
}

fn combine(previous: Option<&UsageProvenance>, current: &UsageProvenance) -> UsageProvenance {
    let Some(previous) = previous else {
        return current.clone();
    };
    let sum = |a: Option<u64>, b: Option<u64>| a?.checked_add(b?);
    UsageProvenance {
        input_tokens: sum(previous.input_tokens, current.input_tokens),
        output_tokens: sum(previous.output_tokens, current.output_tokens),
        cache_read_tokens: sum(previous.cache_read_tokens, current.cache_read_tokens),
        cache_write_tokens: sum(previous.cache_write_tokens, current.cache_write_tokens),
        reasoning_tokens: sum(previous.reasoning_tokens, current.reasoning_tokens),
        ..Default::default()
    }
}

fn observe(
    encoder: &mut CursorSseEncoder,
    ctx: &RequestContext,
    usage: &UsageProvenance,
    activity: &Activity,
) {
    encoder.replace_usage(usage.clone());
    if let Some(monitor) = &ctx.monitor {
        monitor.usage_provenance_updated(&ctx.req_id, usage.clone());
        let mut details = client::usage_details(usage, activity.searches, activity.fetches);
        details["inference_rounds"] = json!(activity.rounds);
        details["inference_invocation_ids"] = json!(activity.invocations);
        details["hosted_tool_events"] = json!(activity.tools);
        monitor.provider_usage_details_updated(&ctx.req_id, details);
    }
}

async fn flush(encoder: &mut CursorSseEncoder, tx: &Sender<Output>) -> anyhow::Result<()> {
    let bytes = encoder.take_bytes();
    if !bytes.is_empty() {
        tx.send(Ok(Bytes::from(bytes)))
            .await
            .context("Grok Bot downstream disconnected")?;
    }
    Ok(())
}

pub fn public_tool_id(raw: &str) -> String {
    use base64::Engine;
    format!("call_gb_{}", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw))
}

pub fn upstream_tool_id(public: &str) -> String {
    use base64::Engine;
    public
        .strip_prefix("call_gb_")
        .and_then(|s| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(s)
                .ok()
        })
        .and_then(|s| String::from_utf8(s).ok())
        .unwrap_or_else(|| public.to_string())
}

fn hosted_content(kind: HostedTool, result: &Value, query: &str) -> anyhow::Result<(Value, bool)> {
    if kind == HostedTool::Search {
        let docs = result
            .get("documents")
            .map(|v| v.as_array().context("Invalid web search documents"))
            .transpose()?
            .map(Vec::as_slice)
            .unwrap_or_default();
        Ok((Value::Array(docs.iter().map(|doc| json!({"type":"web_search_result","url":doc["url"],"title":doc["title"],"encrypted_content":doc["text"]})).collect()),false))
    } else if let Some(success) = result.get("success") {
        Ok((
            json!({"type":"web_fetch_result","url":query,"content":{"type":"document","source":{"type":"text","media_type":"text/plain","data":success["content"]}}}),
            false,
        ))
    } else if result.get("error").is_some() {
        Ok((json!({"type":"web_fetch_tool_result_error","error_code":"unavailable"}), true))
    } else {
        bail!("Web fetch response has no result")
    }
}
