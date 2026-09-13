//! Google Cloud Code transport used by Antigravity accounts.
use std::{
    convert::Infallible,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use axum::{
    Json,
    body::Body,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use llm_access_core::store::{CursorUpstream, ProviderProxyConfig};
use serde_json::{Value, json};

use crate::{
    anthropic::{
        error::json_error,
        schema::{CountTokensResponse, MessagesRequest},
    },
    provider::{Provider, RequestContext},
};
const MODELS: &[&str] =
    &["gemini-3-flash", "gemini-3-pro-high", "gemini-3.1-pro-high", "gemini-3.1-flash"];
const MAX_ACCOUNT_ATTEMPTS: usize = 3;
static ROUTE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

pub struct AntigravityProvider;
impl Default for AntigravityProvider {
    fn default() -> Self {
        Self::new()
    }
}
impl AntigravityProvider {
    pub fn new() -> Self {
        Self
    }
    async fn send(
        &self,
        request: Value,
        model: &str,
        stream: bool,
        ctx: &RequestContext,
    ) -> Result<reqwest::Response, (StatusCode, String)> {
        let managed = ctx.managed_cursor.as_ref().ok_or((
            StatusCode::UNAUTHORIZED,
            "Antigravity requires a managed account route".into(),
        ))?;
        let mut candidates = managed.candidates(CursorUpstream::Antigravity);
        if candidates.len() > 1 {
            let n = ROUTE_SEQUENCE.fetch_add(1, Ordering::Relaxed) as usize % candidates.len();
            candidates.rotate_left(n);
        }
        candidates.truncate(MAX_ACCOUNT_ATTEMPTS);
        let mut last = None;
        for (index, candidate) in candidates.into_iter().enumerate() {
            let selection = if index == 0 {
                managed.select_initial(candidate)
            } else {
                managed
                    .select_failover(candidate, (MAX_ACCOUNT_ATTEMPTS - 1) as u32)
                    .and_then(|x| {
                        x.ok_or(crate::provider::CursorAccountPoolError {
                            status: 503,
                            message: "No Antigravity account available".into(),
                            retry_after_secs: None,
                        })
                    })
            };
            let selection = match selection {
                Ok(x) => x,
                Err(e) => {
                    last = Some((
                        StatusCode::from_u16(e.status).unwrap_or(StatusCode::SERVICE_UNAVAILABLE),
                        e.message,
                    ));
                    continue;
                },
            };
            if let Some(m) = ctx.monitor.as_ref() {
                m.account_selected(&ctx.req_id, &selection.credential.account_name);
            }
            let mut credential = selection.credential.clone();
            if crate::managed_auth::credential_needs_refresh(&credential) {
                match managed.refresh_current(&credential.access_token).await {
                    Ok(Some(refreshed)) => credential = refreshed,
                    Ok(None) => {
                        last = Some((
                            StatusCode::UNAUTHORIZED,
                            "Antigravity token expired and cannot be refreshed".into(),
                        ));
                        continue;
                    },
                    Err(error) => {
                        last = Some((StatusCode::SERVICE_UNAVAILABLE, error.message));
                        continue;
                    },
                }
            }
            let client = client_for(credential.proxy.as_ref());
            let project = fetch_project(&client, &credential.access_token)
                .await
                .ok()
                .flatten();
            let mut envelope = json!({"requestId":format!("agent/{}/{}",now_ms(),uuid::Uuid::new_v4()),"request":request,"model":model,"userAgent":"antigravity","requestType":"agent","enabledCreditTypes":["GOOGLE_ONE_AI"]});
            if let Some(project) = project.as_deref() {
                envelope["project"] = json!(project);
            }
            let path = if stream { ":streamGenerateContent?alt=sse" } else { ":generateContent" };
            for base in [
                "https://cloudcode-pa.googleapis.com/v1internal",
                "https://daily-cloudcode-pa.googleapis.com/v1internal",
            ] {
                // The project returned by loadCodeAssist is an envelope field.
                // Sending it as x-goog-user-project can make Google treat the
                // consumer project as a caller-owned quota project and reject
                // an otherwise valid OAuth token with USER_PROJECT_DENIED.
                // Match AntigravityManager: retry one 403 without that header.
                let attempts = usize::from(project.is_some()) + 1;
                for attempt in 0..attempts {
                    let mut req = client
                        // Code Assist's internal RPC uses a colon directly after
                        // the `/v1internal` prefix (`.../v1internal:generateContent`).
                        // A slash here is a different, nonexistent resource.
                        .post(internal_endpoint(base, path))
                        .bearer_auth(&credential.access_token)
                        .header("content-type", "application/json")
                        .header("user-agent", "antigravity");
                    if attempt == 0 {
                        if let Some(project) = project.as_deref() {
                            req = req.header("x-goog-user-project", project);
                        }
                    }
                    match req.json(&envelope).send().await {
                        Ok(r) if r.status().is_success() => return Ok(r),
                        Ok(r) => {
                            let status = r.status();
                            let text = r.text().await.unwrap_or_default();
                            if status == StatusCode::FORBIDDEN && attempt == 0 && project.is_some()
                            {
                                continue;
                            }
                            last = Some((
                                status,
                                if text.is_empty() {
                                    "Antigravity upstream rejected request".into()
                                } else {
                                    text
                                },
                            ));
                            // A token may expire between the preflight check and
                            // the request. Refresh once on the same account before
                            // allowing the normal account failover path to run.
                            if status == StatusCode::UNAUTHORIZED
                                && credential.refresh_token.is_some()
                                && let Ok(Some(refreshed)) =
                                    managed.refresh_current(&credential.access_token).await
                            {
                                credential = refreshed;
                                continue;
                            }
                        },
                        Err(e) => last = Some((StatusCode::BAD_GATEWAY, e.to_string())),
                    }
                }
            }
        }
        Err(last.unwrap_or((
            StatusCode::SERVICE_UNAVAILABLE,
            "No eligible Antigravity account is available".into(),
        )))
    }
}
#[async_trait]
impl Provider for AntigravityProvider {
    fn name(&self) -> &'static str {
        "antigravity"
    }
    fn supported_models(&self) -> Vec<String> {
        MODELS.iter().map(|x| (*x).into()).collect()
    }
    async fn handle_count_tokens(&self, body: MessagesRequest, _ctx: RequestContext) -> Response {
        let text = body
            .messages
            .iter()
            .map(|m| m.content.to_string())
            .collect::<Vec<_>>()
            .join(" ");
        Json(CountTokensResponse {
            input_tokens: (text.chars().count() as u64 / 4).max(1),
        })
        .into_response()
    }
    async fn handle_messages(&self, body: MessagesRequest, ctx: RequestContext) -> Response {
        let requested_model = body.model.clone().unwrap_or_else(|| MODELS[0].into());
        let model = normalize_model(&requested_model);
        if !is_supported_model(&model) {
            return json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                format!("unsupported Antigravity model `{requested_model}`"),
            );
        }
        let request = messages_to_gemini(&body);
        let upstream = match self.send(request, &model, body.stream, &ctx).await {
            Ok(r) => r,
            Err((s, m)) => return json_error(s, "upstream_error", m),
        };
        if body.stream {
            return stream_response(upstream, &model);
        }
        let bytes = match upstream.bytes().await {
            Ok(b) => b,
            Err(e) => return json_error(StatusCode::BAD_GATEWAY, "upstream_error", e.to_string()),
        };
        anthropic_response(&model, &extract_output(&bytes))
    }
}
fn normalize_model(model: &str) -> String {
    let model = model.strip_prefix("antigravity:").unwrap_or(model);
    model.strip_prefix("models/").unwrap_or(model).to_string()
}
fn is_supported_model(model: &str) -> bool {
    MODELS.contains(&model) || model.starts_with("gemini-")
}

fn client_for(proxy: Option<&ProviderProxyConfig>) -> reqwest::Client {
    let builder = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(120))
        .pool_max_idle_per_host(16);
    llm_access_support::provider_http::apply_provider_proxy(builder, proxy)
        .expect("valid provider proxy")
        .build()
        .expect("Antigravity HTTP client")
}
fn messages_to_gemini(body: &MessagesRequest) -> Value {
    let mut contents = Vec::new();
    let mut system = Vec::new();
    if let Some(s) = body.extra.get("system") {
        system.extend(parts(s));
    }
    for m in &body.messages {
        let p = parts(&m.content);
        if m.role == "system" {
            system.extend(p);
        } else {
            contents.push(json!({"role":if m.role=="assistant"{"model"}else{"user"},"parts":p}));
        }
    }
    let mut generation = json!({});
    if let Some(v) = body.max_tokens {
        generation["maxOutputTokens"] = json!(v);
    }
    for (src, dst) in [
        ("temperature", "temperature"),
        ("top_p", "topP"),
        ("top_k", "topK"),
        ("stop_sequences", "stopSequences"),
    ] {
        if let Some(v) = body.extra.get(src) {
            generation[dst] = v.clone();
        }
    }
    if let Some(format) = body.extra.get("response_format") {
        if format["type"] == "json_object" {
            generation["responseMimeType"] = json!("application/json");
        } else if let Some(schema) = format.get("json_schema").and_then(|x| x.get("schema")) {
            generation["responseMimeType"] = json!("application/json");
            generation["responseSchema"] = schema.clone();
        }
    }
    if let Some(thinking) = body.extra.get("thinking") {
        if thinking["type"] == "enabled" {
            generation["thinkingConfig"] =
                json!({"includeThoughts":true,"thinkingBudget":thinking["budget_tokens"]});
        }
    }
    let mut r = json!({"contents":contents,"generationConfig":generation});
    if !system.is_empty() {
        r["systemInstruction"] = json!({"parts":system});
    }
    if let Some(tools) = body.extra.get("tools").and_then(Value::as_array) {
        let mut declarations = Vec::new();
        let mut google_search = false;
        for tool in tools {
            match tool.get("type").and_then(Value::as_str) {
                // Anthropic and Responses both use a server-owned web search
                // tool. Gemini's Code Assist endpoint exposes the equivalent
                // as Google Search grounding; treating it as a client
                // function would make the caller execute a tool that should
                // run inside the provider.
                Some("web_search_20250305" | "web_search_preview" | "web_search") => {
                    google_search = true;
                },
                Some("web_fetch_20250910" | "web_fetch") => {
                    // Code Assist has no separate page-fetch declaration. A
                    // search grounding tool still lets the model retrieve and
                    // cite the relevant page content.
                    google_search = true;
                },
                _ => {
                    let Some(name) = tool.get("name").and_then(Value::as_str) else {
                        continue;
                    };
                    declarations.push(json!({
                        "name": name,
                        "description": tool
                            .get("description")
                            .cloned()
                            .unwrap_or(Value::String(String::new())),
                        "parameters": tool
                            .get("input_schema")
                            .cloned()
                            .unwrap_or_else(|| json!({"type":"object"}))
                    }));
                },
            }
        }
        let mut translated_tools = Vec::new();
        // The v1internal Code Assist endpoint rejects a Google Search
        // grounding declaration when function declarations are present. This
        // is also how Antigravity Manager's request mapper behaves: custom
        // functions win, otherwise the hosted search tool is injected.
        if !declarations.is_empty() {
            translated_tools.push(json!({"functionDeclarations": declarations}));
        } else if google_search {
            translated_tools.push(json!({"googleSearch": {}}));
        }
        if !translated_tools.is_empty() {
            r["tools"] = Value::Array(translated_tools);
        }
    }
    if let Some(choice) = body.extra.get("tool_choice") {
        let mode = choice
            .get("type")
            .and_then(Value::as_str)
            .or_else(|| choice.as_str());
        if let Some(mode) = mode {
            // Hosted Google Search is selected by the presence of the
            // `googleSearch` tool. Gemini does not accept it as a function
            // name in functionCallingConfig.
            if choice.get("name").and_then(Value::as_str) == Some("web_search")
                || choice.get("name").and_then(Value::as_str) == Some("web_fetch")
            {
                return r;
            }
            r["toolConfig"] = json!({"functionCallingConfig":{"mode":match mode { "none" => "NONE", "any"|"required"|"tool" => "ANY", _ => "AUTO" }}});
        }
    }
    r
}
fn parts(v: &Value) -> Vec<Value> {
    match v { Value::String(s) => vec![json!({"text":s})], Value::Array(a) => a.iter().filter_map(|x| match x["type"].as_str()? { "text" => Some(json!({"text":x["text"].as_str().unwrap_or("")})), "thinking" => Some(json!({"text":x["thinking"].as_str().unwrap_or(""),"thought":true})), "image" => image_part(x), "tool_use" => Some(json!({"functionCall":{"name":x["name"].as_str().unwrap_or("tool"),"args":x.get("input").cloned().unwrap_or_else(|| json!({}))}})), "tool_result" => Some(json!({"functionResponse":{"name":x["tool_use_id"].as_str().unwrap_or("tool"),"response":{"content":x.get("content").cloned().unwrap_or(Value::Null)}}})), _ => None }).collect(), _ => vec![] }
}
fn image_part(v: &Value) -> Option<Value> {
    let source = v.get("source")?;
    match source["type"].as_str()? {
        "base64" => Some(
            json!({"inlineData":{"mimeType":source["media_type"].as_str().unwrap_or("application/octet-stream"),"data":source["data"].as_str().unwrap_or("")}}),
        ),
        "url" => Some(json!({"fileData":{"fileUri":source["url"].as_str().unwrap_or("")}})),
        _ => None,
    }
}
#[derive(Default)]
struct Output {
    text: String,
    thinking: String,
    input: u64,
    output: u64,
    tools: Vec<Value>,
    citations: Vec<Value>,
}
fn extract_output(bytes: &[u8]) -> Output {
    let mut out = Output::default();
    let text = String::from_utf8_lossy(bytes);
    let values: Vec<Value> = text
        .lines()
        .filter_map(|line| {
            line.strip_prefix("data:")
                .map(str::trim)
                .and_then(|x| serde_json::from_str(x).ok())
        })
        .collect();
    let roots = if values.is_empty() {
        serde_json::from_slice::<Value>(bytes)
            .ok()
            .into_iter()
            .collect()
    } else {
        values
    };
    for value in roots {
        let x = value.get("response").unwrap_or(&value);
        if let Some(c) = x["candidates"].as_array().and_then(|a| a.first()) {
            for p in c["content"]["parts"].as_array().into_iter().flatten() {
                if let Some(t) = p["text"].as_str() {
                    if p["thought"].as_bool().unwrap_or(false) {
                        out.thinking.push_str(t);
                    } else {
                        out.text.push_str(t);
                    }
                }
                if let Some(call) = p.get("functionCall") {
                    out.tools.push(call.clone());
                }
            }
        }
        out.input = x["usageMetadata"]["promptTokenCount"]
            .as_u64()
            .unwrap_or(out.input);
        out.output = x["usageMetadata"]["candidatesTokenCount"]
            .as_u64()
            .unwrap_or(out.output);
        let grounding = x["groundingMetadata"].as_object().or_else(|| {
            x["candidates"]
                .as_array()
                .and_then(|candidates| candidates.first())
                .and_then(|candidate| candidate["groundingMetadata"].as_object())
        });
        if let Some(chunks) = grounding
            .and_then(|value| value.get("groundingChunks"))
            .and_then(Value::as_array)
        {
            for chunk in chunks {
                let Some(web) = chunk.get("web") else {
                    continue;
                };
                let Some(url) = web.get("uri").and_then(Value::as_str) else {
                    continue;
                };
                if url.is_empty() || out.citations.iter().any(|item| item["url"] == url) {
                    continue;
                }
                out.citations.push(json!({
                    "type": "web_search_result_location",
                    "url": url,
                    "title": web.get("title").cloned().unwrap_or(Value::Null)
                }));
            }
        }
    }
    out
}
fn anthropic_response(model: &str, o: &Output) -> Response {
    let mut content = Vec::new();
    if !o.thinking.is_empty() {
        content.push(json!({"type":"thinking","thinking":o.thinking}));
    }
    if !o.text.is_empty() {
        let mut text = json!({"type":"text","text":o.text});
        if !o.citations.is_empty() {
            text["citations"] = Value::Array(o.citations.clone());
        }
        content.push(text);
    }
    for call in &o.tools {
        content.push(json!({"type":"tool_use","id":format!("call_{}",uuid::Uuid::new_v4().simple()),"name":call["name"].as_str().unwrap_or("tool"),"input":call.get("args").cloned().unwrap_or_else(||json!({}))}));
    }
    Json(json!({"id":format!("msg_{}",uuid::Uuid::new_v4().simple()),"type":"message","role":"assistant","model":model,"content":content,"stop_reason":if o.tools.is_empty(){"end_turn"}else{"tool_use"},"usage":{"input_tokens":o.input,"output_tokens":o.output}})).into_response()
}
fn stream_response(upstream: reqwest::Response, model: &str) -> Response {
    let state = StreamState {
        upstream: upstream.bytes_stream(),
        model: model.to_string(),
        id: format!("msg_{}", uuid::Uuid::new_v4().simple()),
        buffer: String::new(),
        started: false,
        tool_started: false,
        text_index: None,
        thinking_index: None,
        tool_index: None,
        next_index: 0,
        tool_args: String::new(),
        stop_reason: "end_turn",
        input_tokens: 0,
        output_tokens: 0,
        done: false,
    };
    let stream = futures_util::stream::unfold(state, |mut state| async move {
        state
            .next()
            .await
            .map(|x| (Ok::<Bytes, Infallible>(x), state))
    });
    (
        [("content-type", "text/event-stream"), ("cache-control", "no-cache")],
        Body::from_stream(stream),
    )
        .into_response()
}
struct StreamState<S> {
    upstream: S,
    model: String,
    id: String,
    buffer: String,
    started: bool,
    tool_started: bool,
    text_index: Option<usize>,
    thinking_index: Option<usize>,
    tool_index: Option<usize>,
    next_index: usize,
    tool_args: String,
    stop_reason: &'static str,
    input_tokens: u64,
    output_tokens: u64,
    done: bool,
}
impl<S> StreamState<S>
where
    S: Stream<Item = Result<Bytes, reqwest::Error>> + Unpin,
{
    async fn next(&mut self) -> Option<Bytes> {
        if self.done {
            return None;
        }
        if !self.started {
            self.started = true;
            return Some(sse(
                "message_start",
                json!({"type":"message_start","message":{"id":self.id,"type":"message","role":"assistant","model":self.model,"content":[],"usage":{"input_tokens":0,"output_tokens":0}}}),
            ));
        }
        loop {
            match tokio::time::timeout(std::time::Duration::from_secs(15), self.upstream.next())
                .await
            {
                Err(_) => return Some(sse("ping", json!({"type":"ping"}))),
                Ok(Some(Ok(chunk))) => {
                    self.buffer.push_str(&String::from_utf8_lossy(&chunk));
                    let mut output = String::new();
                    while let Some(pos) = self.buffer.find('\n') {
                        let line = self.buffer[..pos].trim().to_string();
                        self.buffer.drain(..=pos);
                        let Some(data) = line.strip_prefix("data:").map(str::trim) else {
                            continue;
                        };
                        let Ok(value) = serde_json::from_str::<Value>(data) else {
                            continue;
                        };
                        let root = value.get("response").unwrap_or(&value);
                        self.input_tokens = root
                            .pointer("/usageMetadata/promptTokenCount")
                            .and_then(Value::as_u64)
                            .unwrap_or(self.input_tokens);
                        self.output_tokens = root
                            .pointer("/usageMetadata/candidatesTokenCount")
                            .and_then(Value::as_u64)
                            .unwrap_or(self.output_tokens);
                        let Some(parts) = root
                            .pointer("/candidates/0/content/parts")
                            .and_then(Value::as_array)
                        else {
                            continue;
                        };
                        for part in parts {
                            if let Some(call) = part.get("functionCall") {
                                let name =
                                    call.get("name").and_then(Value::as_str).unwrap_or("tool");
                                let args = call
                                    .get("args")
                                    .cloned()
                                    .unwrap_or_else(|| json!({}))
                                    .to_string();
                                if !self.tool_started {
                                    self.tool_started = true;
                                    self.stop_reason = "tool_use";
                                    let index = self.next_index;
                                    self.next_index += 1;
                                    self.tool_index = Some(index);
                                    output.push_str(&String::from_utf8_lossy(&sse("content_block_start", json!({"type":"content_block_start","index":index,"content_block":{"type":"tool_use","id":format!("call_{}", uuid::Uuid::new_v4().simple()),"name":name,"input":{}}}))));
                                }
                                let delta = if args.starts_with(&self.tool_args) {
                                    args[self.tool_args.len()..].to_string()
                                } else {
                                    args.clone()
                                };
                                self.tool_args = args;
                                if !delta.is_empty() {
                                    output.push_str(&String::from_utf8_lossy(&sse("content_block_delta", json!({"type":"content_block_delta","index":self.tool_index.unwrap_or(0),"delta":{"type":"input_json_delta","partial_json":delta}}))));
                                }
                                continue;
                            }
                            let Some(text) = part.get("text").and_then(Value::as_str) else {
                                continue;
                            };
                            if text.is_empty() {
                                continue;
                            }
                            let thought = part
                                .get("thought")
                                .and_then(Value::as_bool)
                                .unwrap_or(false);
                            if thought {
                                let index = self.thinking_index.unwrap_or_else(|| {
                                    let index = self.next_index;
                                    self.next_index += 1;
                                    self.thinking_index = Some(index);
                                    output.push_str(&String::from_utf8_lossy(&sse("content_block_start", json!({"type":"content_block_start","index":index,"content_block":{"type":"thinking","thinking":""}}))));
                                    index
                                });
                                output.push_str(&String::from_utf8_lossy(&sse("content_block_delta", json!({"type":"content_block_delta","index":index,"delta":{"type":"thinking_delta","thinking":text}}))));
                            } else {
                                let index = self.text_index.unwrap_or_else(|| {
                                    let index = self.next_index;
                                    self.next_index += 1;
                                    self.text_index = Some(index);
                                    output.push_str(&String::from_utf8_lossy(&sse("content_block_start", json!({"type":"content_block_start","index":index,"content_block":{"type":"text","text":""}}))));
                                    index
                                });
                                output.push_str(&String::from_utf8_lossy(&sse("content_block_delta", json!({"type":"content_block_delta","index":index,"delta":{"type":"text_delta","text":text}}))));
                            }
                        }
                    }
                    if !output.is_empty() {
                        return Some(Bytes::from(output));
                    }
                },
                Ok(Some(Err(_))) => {
                    self.done = true;
                    return Some(Bytes::from_static(
                        b"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
                    ));
                },
                Ok(None) => {
                    self.done = true;
                    let mut bytes = Vec::new();
                    if let Some(index) = self.thinking_index {
                        bytes.extend_from_slice(&sse(
                            "content_block_stop",
                            json!({"type":"content_block_stop","index":index}),
                        ));
                    }
                    if let Some(index) = self.text_index {
                        bytes.extend_from_slice(&sse(
                            "content_block_stop",
                            json!({"type":"content_block_stop","index":index}),
                        ));
                    }
                    if let Some(index) = self.tool_index {
                        bytes.extend_from_slice(&sse(
                            "content_block_stop",
                            json!({"type":"content_block_stop","index":index}),
                        ));
                    }
                    let delta = sse(
                        "message_delta",
                        json!({"type":"message_delta","delta":{"stop_reason":self.stop_reason},"usage":{"input_tokens":self.input_tokens,"output_tokens":self.output_tokens}}),
                    );
                    let stop = sse("message_stop", json!({"type":"message_stop"}));
                    bytes.extend_from_slice(&delta);
                    bytes.extend_from_slice(&stop);
                    return Some(Bytes::from(bytes));
                },
            }
        }
    }
}
fn sse(event: &str, value: Value) -> Bytes {
    Bytes::from(format!("event: {event}\ndata: {value}\n\n"))
}
async fn fetch_project(c: &reqwest::Client, token: &str) -> anyhow::Result<Option<String>> {
    let body = json!({"metadata":{"ideType":"ANTIGRAVITY"}});
    for endpoint in [
        "https://cloudcode-pa.googleapis.com/v1internal:loadCodeAssist",
        "https://daily-cloudcode-pa.googleapis.com/v1internal:loadCodeAssist",
        "https://daily-cloudcode-pa.sandbox.googleapis.com/v1internal:loadCodeAssist",
    ] {
        let response = c
            .post(endpoint)
            .bearer_auth(token)
            .header("user-agent", "antigravity/1.0")
            .header("content-type", "application/json")
            .json(&body)
            .send()
            .await?;
        if response.status().is_success() {
            let value = response.json::<Value>().await?;
            return Ok(value
                .get("cloudaicompanionProject")
                .and_then(Value::as_str)
                .or_else(|| value.get("projectId").and_then(Value::as_str))
                .map(str::to_string));
        }
        if !matches!(response.status().as_u16(), 429 | 500..=599) {
            break;
        }
    }
    Ok(None)
}
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn internal_endpoint(base: &str, action: &str) -> String {
    format!("{}{}", base.trim_end_matches('/'), action)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gemini_request_preserves_tools_images_thinking_and_json_mode() {
        let request: MessagesRequest = serde_json::from_value(json!({
            "model": "antigravity:gemini-3-flash",
            "max_tokens": 256,
            "system": [{"type":"text","text":"Be concise"}],
            "thinking": {"type":"enabled","budget_tokens":128},
            "response_format": {"type":"json_object"},
            "tools": [{"name":"lookup","description":"Find one item","input_schema":{"type":"object"}}],
            "messages": [{"role":"user","content":[
                {"type":"text","text":"hello"},
                {"type":"image","source":{"type":"base64","media_type":"image/png","data":"AQI="}}
            ]}]
        })).unwrap();
        let value = messages_to_gemini(&request);
        assert_eq!(value["contents"][0]["parts"][0]["text"], "hello");
        assert_eq!(value["contents"][0]["parts"][1]["inlineData"]["mimeType"], "image/png");
        assert_eq!(value["tools"][0]["functionDeclarations"][0]["name"], "lookup");
        assert_eq!(value["generationConfig"]["responseMimeType"], "application/json");
        assert_eq!(value["generationConfig"]["thinkingConfig"]["thinkingBudget"], 128);
        assert_eq!(value["systemInstruction"]["parts"][0]["text"], "Be concise");
    }

    #[test]
    fn hosted_web_search_uses_google_grounding_without_function_tools() {
        let request: MessagesRequest = serde_json::from_value(json!({
            "model": "gemini-3-flash",
            "tools": [{"type":"web_search_20250305","name":"web_search"}],
            "tool_choice": {"type":"tool","name":"web_search"},
            "messages": [{"role":"user","content":"find current news"}]
        }))
        .unwrap();
        let value = messages_to_gemini(&request);
        assert_eq!(value["tools"][0], json!({"googleSearch": {}}));
        assert!(value.get("toolConfig").is_none());

        let mixed_tools: MessagesRequest = serde_json::from_value(json!({
            "model": "gemini-3-flash",
            "tools": [
                {"type":"web_search_20250305","name":"web_search"},
                {"name":"lookup","description":"Find one item","input_schema":{"type":"object"}}
            ],
            "messages": [{"role":"user","content":"find current news"}]
        }))
        .unwrap();
        let mixed_value = messages_to_gemini(&mixed_tools);
        assert!(mixed_value["tools"][0].get("googleSearch").is_none());
        assert_eq!(mixed_value["tools"][0]["functionDeclarations"][0]["name"], "lookup");

        let function_choice: MessagesRequest = serde_json::from_value(json!({
            "tools": [{"name":"lookup","input_schema":{"type":"object"}}],
            "tool_choice": {"type":"tool","name":"lookup"},
            "messages": [{"role":"user","content":"look up one item"}]
        }))
        .unwrap();
        assert_eq!(
            messages_to_gemini(&function_choice)["toolConfig"]["functionCallingConfig"]["mode"],
            "ANY"
        );
    }

    #[test]
    fn grounding_chunks_become_anthropic_web_citations() {
        let bytes = br#"{"candidates":[{"content":{"parts":[{"text":"answer"}]},"groundingMetadata":{"groundingChunks":[{"web":{"uri":"https://example.com","title":"Example"}}]}}],"usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":2}}"#;
        let output = extract_output(bytes);
        assert_eq!(output.citations, vec![json!({
            "type":"web_search_result_location",
            "url":"https://example.com",
            "title":"Example"
        })]);
    }

    #[test]
    fn dynamic_gemini_ids_and_prefixed_models_are_accepted() {
        assert_eq!(normalize_model("antigravity:models/gemini-3.2-pro"), "gemini-3.2-pro");
        assert!(is_supported_model("gemini-3.2-pro"));
        assert!(!is_supported_model("claude-sonnet"));
    }

    #[test]
    fn cloud_code_stream_events_are_accumulated() {
        let bytes = br#"data: {"response":{"candidates":[{"content":{"parts":[{"text":"a"}]}}]}}
data: {"candidates":[{"content":{"parts":[{"text":"b","thought":true}]}}]}
"#;
        let output = extract_output(bytes);
        assert_eq!(output.text, "a");
        assert_eq!(output.thinking, "b");
    }

    #[test]
    fn internal_endpoint_uses_code_assist_colon_rpc_shape() {
        assert_eq!(
            internal_endpoint("https://cloudcode-pa.googleapis.com/v1internal", ":generateContent"),
            "https://cloudcode-pa.googleapis.com/v1internal:generateContent"
        );
        assert_eq!(
            internal_endpoint(
                "https://cloudcode-pa.googleapis.com/v1internal/",
                ":streamGenerateContent?alt=sse"
            ),
            "https://cloudcode-pa.googleapis.com/v1internal:streamGenerateContent?alt=sse"
        );
    }
}
