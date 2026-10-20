//! Google Cloud Code transport used by Antigravity accounts.
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use llm_access_core::{
    store::{ManagedAccountProvider, ProviderProxyConfig},
    usage::UsageUpstreamRequest,
};
use llm_access_managed_protocol::{
    anthropic::{
        error::{json_error, json_error_with_upstream_details},
        schema::{CountTokensResponse, MessagesRequest},
    },
    provider::{Provider, RequestContext},
};
use serde_json::{Value, json};

use crate::cloud_code::fetch_project;

pub(super) fn upstream_error(status: StatusCode, message: impl Into<String>) -> Response {
    let message = message.into();
    json_error_with_upstream_details(
        status,
        "upstream_error",
        public_error_message(status, &message),
        message,
    )
}

fn public_error_message(status: StatusCode, message: &str) -> &'static str {
    if status == StatusCode::PAYLOAD_TOO_LARGE
        || message.to_ascii_lowercase().contains("input is too long")
        || message.to_ascii_lowercase().contains("prompt too long")
    {
        return "The request is too large for the selected model.";
    }
    llm_access_managed_protocol::anthropic::error::public_upstream_error_message(status)
}
/// Default model advertised and routed by the Antigravity data plane.
pub const DEFAULT_MODEL: &str = "gemini-3.8-flash-tiered";
const MODELS: &[&str] = &[
    DEFAULT_MODEL,
    "gemini-3-flash",
    "gemini-3-pro-high",
    "gemini-3.1-pro-high",
    "gemini-3.1-flash",
];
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
        self.send_with_failover(request, model, stream, ctx, true)
            .await
    }
    async fn send_with_failover(
        &self,
        request: Value,
        model: &str,
        stream: bool,
        ctx: &RequestContext,
        allow_failover: bool,
    ) -> Result<reqwest::Response, (StatusCode, String)> {
        let managed = ctx.managed_context.as_ref().ok_or((
            StatusCode::UNAUTHORIZED,
            "Antigravity requires a managed account route".into(),
        ))?;
        let mut candidates = if !allow_failover {
            managed
                .current_selection()
                .map(|selection| vec![selection.credential])
                .unwrap_or_else(|| managed.candidates(ManagedAccountProvider::Antigravity))
        } else {
            managed.candidates(ManagedAccountProvider::Antigravity)
        };
        if candidates.len() > 1 {
            let n = llm_access_managed_protocol::provider::session_route_rotation(
                ctx.session_id.as_deref(),
                ROUTE_SEQUENCE.fetch_add(1, Ordering::Relaxed) as usize,
            ) % candidates.len();
            candidates.rotate_left(n);
        }
        let max_swaps = candidates.len().saturating_sub(1).min(u32::MAX as usize) as u32;
        // Busy/RPM-blocked accounts must not hide later available accounts.
        // select_failover limits actual account swaps after admission.
        if !allow_failover {
            candidates.truncate(1);
        }
        let mut last = None;
        let mut selected_any = false;
        let request_type = if search::has_grounding(&request) { "web_search" } else { "agent" };
        let mut envelope = json!({"model":model,"userAgent":"antigravity","requestType":request_type,"enabledCreditTypes":["GOOGLE_ONE_AI"]});
        envelope["request"] = request;
        for candidate in candidates {
            let selection = if !selected_any {
                managed.select_initial(candidate)
            } else {
                managed.select_failover(candidate, max_swaps).and_then(|x| {
                    x.ok_or(llm_access_managed_protocol::provider::ManagedAccountPoolError {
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
            selected_any = true;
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
            let mut session = fetch_project(&client, &credential.access_token).await;
            if matches!(session, Err((StatusCode::UNAUTHORIZED, _)))
                && credential.refresh_token.is_some()
                && let Ok(Some(refreshed)) = managed.refresh_current(&credential.access_token).await
            {
                credential = refreshed;
                session = fetch_project(&client, &credential.access_token).await;
            }
            let session = match session {
                Ok(session) => session,
                Err((status, message)) => {
                    record_upstream_attempt(
                        ctx,
                        json!({
                            "reason":"cloud_code_session_failed", "retry_scope":"account",
                            "account_name":credential.account_name, "status_code":status.as_u16(),
                            "upstream_error":safe_upstream_error(&message),
                        }),
                    );
                    last = Some((status, message));
                    continue;
                },
            };
            let project = session.project.as_deref();
            envelope["requestId"] = json!(format!("agent/{}/{}", now_ms(), uuid::Uuid::new_v4()));
            envelope
                .as_object_mut()
                .expect("request envelope")
                .remove("project");
            if let Some(project) = project {
                envelope["project"] = json!(project);
            }
            let path = if stream { ":streamGenerateContent?alt=sse" } else { ":generateContent" };
            // IDE 2.5.5 chooses this host from paidTier.usesGcpTos. A consumer
            // account must not probe the enterprise host before every request.
            let base = session.generation_base;
            // The companion project is an envelope field, not a caller-owned
            // x-goog-user-project. The only same-account retry is OAuth renewal.
            for attempt in 0..2 {
                let req = client
                    .post(internal_endpoint(base, path))
                    .bearer_auth(&credential.access_token)
                    .header("content-type", "application/json")
                    .header("user-agent", crate::cloud_code::user_agent());
                let request = match req.json(&envelope).build() {
                    Ok(request) => request,
                    Err(error) => {
                        last = Some((StatusCode::BAD_GATEWAY, error.to_string()));
                        continue;
                    },
                };
                if let Some(monitor) = &ctx.monitor {
                    monitor.upstream_request_resolved(
                        &ctx.req_id,
                        UsageUpstreamRequest::from_http_request(
                            request.method().as_str(),
                            request.url(),
                            request.headers(),
                        ),
                        request.body().and_then(reqwest::Body::as_bytes),
                    );
                }
                let started = Instant::now();
                let response = client.execute(request).await;
                let mut diagnostics = json!({
                    "reason":"upstream_http_attempt", "retry_scope":"endpoint",
                    "account_name":credential.account_name, "model":model,
                    "endpoint":internal_endpoint(base, path),
                    "project_present":project.is_some(),
                    "quota_project_header":false,
                    "headers_wait_ms":started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,
                });
                if let Ok(response) = &response {
                    diagnostics["status_code"] = json!(response.status().as_u16());
                    diagnostics["retry_after_seconds"] = json!(
                        response
                            .headers()
                            .get("retry-after")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|v| v.parse::<u64>().ok())
                    );
                }
                if response.is_ok()
                    && let Some(monitor) = &ctx.monitor
                {
                    monitor.upstream_headers_received(&ctx.req_id);
                }
                match response {
                    Ok(r) if r.status().is_success() => {
                        record_upstream_attempt(ctx, diagnostics);
                        return Ok(r);
                    },
                    Ok(r) => {
                        let status = r.status();
                        let text = r.text().await.unwrap_or_default();
                        diagnostics["upstream_error"] = safe_upstream_error(&text);
                        record_upstream_attempt(ctx, diagnostics);
                        if !self.account_retryable_error(status.as_u16(), &text) {
                            // Another endpoint/account cannot fix a request
                            // rejection. Let the dispatcher advance its model
                            // or provider layer using this original error.
                            return Err((
                                status,
                                if text.is_empty() {
                                    "Antigravity upstream rejected request".into()
                                } else {
                                    text
                                },
                            ));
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
                            && attempt == 0
                            && credential.refresh_token.is_some()
                            && let Ok(Some(refreshed)) =
                                managed.refresh_current(&credential.access_token).await
                        {
                            credential = refreshed;
                            continue;
                        }
                        break;
                    },
                    Err(e) => {
                        diagnostics["reason"] = json!("upstream_transport_error");
                        diagnostics["timeout"] = json!(e.is_timeout());
                        record_upstream_attempt(ctx, diagnostics);
                        last = Some((StatusCode::BAD_GATEWAY, e.to_string()));
                        break;
                    },
                }
            }
        }
        Err(last.unwrap_or((
            StatusCode::SERVICE_UNAVAILABLE,
            "No eligible Antigravity account is available".into(),
        )))
    }
}

fn record_upstream_attempt(ctx: &RequestContext, diagnostics: Value) {
    if let Some(monitor) = &ctx.monitor {
        monitor.account_route_decision(&ctx.req_id, diagnostics);
    }
}

fn safe_upstream_error(body: &str) -> Value {
    let value: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let error = &value["error"];
    // Keep machine-readable reasons for each endpoint without persisting
    // validation URLs, account/project identifiers, or arbitrary error bodies.
    let reasons: Vec<_> = error["details"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|detail| detail["@type"] == "type.googleapis.com/google.rpc.ErrorInfo")
        .filter_map(|detail| detail["reason"].as_str())
        .filter(|reason| {
            reason.len() <= 128 && reason.bytes().all(|c| c.is_ascii_uppercase() || c == b'_')
        })
        .take(8)
        .collect();
    json!({
        "code":error["code"].as_u64(),
        "status":error["status"].as_str().filter(|status| status.len() <= 64 && status.bytes().all(|c| c.is_ascii_uppercase() || c == b'_')),
        "reasons":reasons,
    })
}
#[async_trait]
impl Provider for AntigravityProvider {
    fn name(&self) -> &'static str {
        "antigravity"
    }
    fn account_retryable_error(&self, status: u16, message: &str) -> bool {
        if llm_access_managed_protocol::error_policy::account_retryable_status(status) {
            return true;
        }
        // Google's typed device/account validation rejection belongs to this
        // account, not every account's allowance for the requested model.
        // An arbitrary 403 or a matching phrase is not sufficient evidence.
        status == 403
            && safe_upstream_error(message)["reasons"]
                .as_array()
                .is_some_and(|reasons| reasons.iter().any(|reason| reason == "VALIDATION_REQUIRED"))
    }
    fn supported_models(&self) -> Vec<String> {
        MODELS.iter().map(|x| (*x).into()).collect()
    }
    fn native_reasoning_prefixes(&self) -> &'static [&'static str] {
        &[CALL_SIGNATURE_PREFIX, search::REPLAY_PREFIX, content_replay::PREFIX]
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
        let requested_model = body.model.clone().unwrap_or_else(|| DEFAULT_MODEL.into());
        let model = normalize_model(&requested_model);
        if !is_supported_model(&model)
            && !ctx
                .managed_context
                .as_ref()
                .is_some_and(|ctx| ctx.has_advertised_model(ManagedAccountProvider::Antigravity))
        {
            return json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                format!("unsupported Antigravity model `{requested_model}`"),
            );
        }
        if let Err(error) = validate_tool_results(&body) {
            return json_error(StatusCode::BAD_REQUEST, "invalid_request_error", error.to_string());
        }
        if !model.starts_with("claude-") {
            for message in &body.messages {
                if let Err(error) = content_replay::decode(&message.content) {
                    return json_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        error.to_string(),
                    );
                }
            }
        }
        if let Err(error) = search::validate(&body) {
            return json_error(StatusCode::BAD_REQUEST, "invalid_request_error", error.to_string());
        }
        let request = messages_to_gemini(&body);
        if let Some(monitor) = &ctx.monitor {
            monitor.provider_request_adapted(&ctx.req_id, "antigravity", json!({
                "system_parts": request["systemInstruction"]["parts"].as_array().map_or(0, Vec::len),
                "contents": request["contents"].as_array().map_or(0, Vec::len),
                "max_output_tokens": request["generationConfig"]["maxOutputTokens"].as_u64(),
                "thinking_budget_tokens": request["generationConfig"]["thinkingConfig"]["thinkingBudget"].as_u64(),
                "thinking_level": request["generationConfig"]["thinkingConfig"]["thinkingLevel"].as_str(),
                "include_thoughts": request["generationConfig"]["thinkingConfig"]["includeThoughts"].as_bool(),
            }));
        }
        if let Some(managed) = ctx.managed_context.as_ref()
            && managed.request_metadata.key_reasoning_mode
                == llm_access_core::store::KeyReasoningMode::Cap
            && let Some(ceiling) = managed.request_metadata.key_reasoning_effort
            && let Err(error) = validate_reasoning_ceiling(&request, ceiling)
        {
            return json_error(StatusCode::BAD_REQUEST, "invalid_request_error", error);
        }
        // Claude drops a trailing assistant prefill below, so a prefill-only
        // history maps to no content at all. Reject it here instead of sending
        // an empty conversation upstream.
        if request["contents"].as_array().is_none_or(Vec::is_empty) {
            return json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "messages must include at least one user message",
            );
        }
        if let Err(error) = validate_request_schemas(&request) {
            return json_error(StatusCode::BAD_REQUEST, "invalid_request_error", error.to_string());
        }
        if search::has_bridge(&request) {
            return search::handle(request, model, body, ctx).await;
        }
        let stream = body.stream;
        // Cloud Code's Claude unary endpoint can finish with OTHER and no
        // candidate for a valid tool request that succeeds on its SSE endpoint.
        // Use the working upstream transport, retaining the client's response mode.
        // Argon has a lower unary output cap. Retain the streaming transport
        // and its normal output limit when the caller wants one JSON result.
        let upstream_stream =
            stream || model.starts_with("claude-") || model.starts_with("gemini-4-argon");
        drop(body);
        let upstream = match self.send(request, &model, upstream_stream, &ctx).await {
            Ok(r) => r,
            Err((s, m)) => return upstream_error(s, m),
        };
        let cache_hit_rate_bps = ctx
            .managed_context
            .as_ref()
            .map(|context| context.request_metadata.cursor_cache_hit_rate_bps);
        let mut usage = crate::usage::UsageTracker::new(ctx.monitor.clone(), ctx.req_id.clone())
            .with_cache_hit_rate_bps(cache_hit_rate_bps);
        if upstream_stream {
            let response = stream_response(upstream, &model, usage);
            return if stream { response } else { stream::collect_response(response).await };
        }
        let bytes = match upstream.bytes().await {
            Ok(b) => b,
            Err(e) => return upstream_error(StatusCode::BAD_GATEWAY, e.to_string()),
        };
        let value: Value = match serde_json::from_slice(&bytes) {
            Ok(value) => value,
            Err(error) => {
                return upstream_error(
                    StatusCode::BAD_GATEWAY,
                    format!("Cloud Code returned invalid JSON: {error}"),
                );
            },
        };
        let root = value.get("response").unwrap_or(&value);
        usage.observe(root);
        let reason = root
            .pointer("/candidates/0/finishReason")
            .and_then(Value::as_str);
        if !matches!(reason, Some("STOP" | "MAX_TOKENS")) {
            return upstream_error(
                StatusCode::BAD_GATEWAY,
                format!(
                    "Cloud Code returned no completed candidate ({})",
                    reason.unwrap_or("missing finish reason")
                ),
            );
        }
        let mut output = extract_output(&bytes);
        output.max_tokens = reason == Some("MAX_TOKENS");
        usage.attach(anthropic_response(&model, &output, &usage.snapshot()))
    }
}
pub(crate) fn normalize_model(model: &str) -> String {
    let model = model.trim();
    let model = model.strip_prefix("antigravity:").unwrap_or(model);
    let model = model.strip_prefix("models/").unwrap_or(model);
    match model {
        "" | "default" => DEFAULT_MODEL.to_string(),
        _ => model.to_string(),
    }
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
fn validate_tool_results(body: &MessagesRequest) -> anyhow::Result<()> {
    let mut calls = std::collections::HashSet::new();
    for message in &body.messages {
        for block in message.content.as_array().into_iter().flatten() {
            if block["type"] == "tool_use" {
                if let Some(id) = block["id"].as_str() {
                    calls.insert(id);
                }
            } else if block["type"] == "tool_result" {
                anyhow::ensure!(
                    block["tool_use_id"]
                        .as_str()
                        .is_some_and(|id| calls.contains(id)),
                    "tool_result has no preceding tool_use with the same id"
                );
            }
        }
    }
    Ok(())
}
fn validate_request_schemas(request: &Value) -> anyhow::Result<()> {
    if let Some(tools) = request["tools"].as_array() {
        for (i, tool) in tools.iter().enumerate() {
            if let Some(functions) = tool["functionDeclarations"].as_array() {
                for (j, function) in functions.iter().enumerate() {
                    if let Some(parameters) = function.get("parameters") {
                        schema::validate_claude_schema(
                            parameters,
                            &format!("tools/{i}/functionDeclarations/{j}/parameters"),
                        )?;
                    }
                }
            }
        }
    }
    if let Some(schema) = request["generationConfig"].get("responseSchema") {
        schema::validate_claude_schema(schema, "generationConfig/responseSchema")?;
    }
    Ok(())
}

// Validate the actual Cloud Code controls: some models map medium to high,
// and an absent config or dynamic budget lets the provider choose the effort.
fn validate_reasoning_ceiling(
    request: &Value,
    ceiling: llm_access_core::store::KeyReasoningEffort,
) -> Result<(), &'static str> {
    let config = &request["generationConfig"]["thinkingConfig"];
    let allowed = if let Some(level) = config.get("thinkingLevel").and_then(Value::as_str) {
        matches!(level, "none" | "minimal")
            || llm_access_core::store::KeyReasoningEffort::parse(level)
                .is_some_and(|level| level <= ceiling)
    } else {
        config
            .get("thinkingBudget")
            .and_then(Value::as_u64)
            .is_some_and(|budget| budget <= ceiling.budget_ceiling())
    };
    if allowed {
        Ok(())
    } else {
        Err("This model or thinking configuration cannot honor the key reasoning ceiling; select \
             a supported lower effort or an explicit bounded budget")
    }
}

fn uses_thinking_levels(model: &str) -> bool {
    model.starts_with("gemini-3")
        || model == "gemini-4-argon"
        || model.starts_with("gemini-4-argon-")
}

fn model_effort(model: &str) -> Option<&str> {
    uses_thinking_levels(model)
        .then(|| model.rsplit('-').next())
        .flatten()
        .filter(|level| matches!(*level, "low" | "medium" | "high"))
}

fn messages_to_gemini(body: &MessagesRequest) -> Value {
    let model = normalize_model(body.model.as_deref().unwrap_or_default());
    let claude = model.starts_with("claude-");
    let mut contents = Vec::new();
    let mut system = Vec::new();
    if let Some(s) = body.extra.get("system") {
        system.extend(parts(s));
    }
    let mut names = std::collections::HashMap::new();
    let mut signatures = std::collections::HashMap::new();
    for message in &body.messages {
        for block in message.content.as_array().into_iter().flatten() {
            if block["type"] == "tool_use"
                && let (Some(id), Some(name)) = (block["id"].as_str(), block["name"].as_str())
            {
                names.insert(id.to_owned(), name.to_owned());
            }
            if let Some(metadata) = signature_metadata(block)
                && let Some(id) = metadata["call_id"].as_str()
            {
                signatures.insert(id.to_owned(), metadata);
            }
        }
    }
    for m in &body.messages {
        let mut p = mapped_parts(&m.content, &names, &signatures, claude);
        if !claude
            && m.role == "assistant"
            && let Some(mut replay) = search::replay_contents(&m.content)
        {
            if let Some(previous) = contents.pop_if(|last: &mut Value| last["role"] == "model") {
                p.extend(
                    previous["parts"]
                        .as_array()
                        .expect("constructed parts")
                        .iter()
                        .cloned(),
                );
            }
            search::align_replay_function_names(&mut replay, &p);
            contents.extend(replay);
            continue;
        }
        if !claude
            && m.role == "assistant"
            && let Some((replay, visible_parts)) = content_replay::parts(&m.content, &names)
        {
            // Responses may split one assistant turn across message, reasoning,
            // and function items. The trailing envelope replaces that whole turn.
            let mut previous = contents
                .pop_if(|last: &mut Value| last["role"] == "model")
                .and_then(|last| last["parts"].as_array().cloned())
                .unwrap_or_default();
            previous.extend(p);
            previous.truncate(previous.len().saturating_sub(visible_parts));
            previous.extend(replay);
            contents.push(json!({"role":"model","parts":previous}));
            continue;
        }
        if m.role == "system" {
            system.extend(p);
        } else {
            if p.is_empty() {
                continue;
            }
            let role = if m.role == "assistant" { "model" } else { "user" };
            if let Some(previous) = contents
                .last_mut()
                .filter(|last: &&mut Value| last["role"] == role)
            {
                previous["parts"]
                    .as_array_mut()
                    .expect("constructed parts")
                    .extend(p);
            } else {
                contents.push(json!({"role":role,"parts":p}));
            }
        }
    }
    if claude {
        // Cloud Code's Claude adapter exposes Anthropic's contract, which has
        // no assistant prefill: the turn must end with a user message. Drop the
        // trailing model content like the Kiro converter does instead of letting
        // the upstream reject the whole request.
        while contents.last().is_some_and(|last| last["role"] == "model") {
            contents.pop();
        }
    } else {
        allow_unsigned_tool_history(&mut contents);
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
            if claude {
                let mut schema = schema.clone();
                schema::claude_parameters(&mut schema);
                generation["responseSchema"] = schema;
            } else {
                // The typed responseSchema rejects JSON Schema metadata and unions.
                let mut schema = schema.clone();
                schema::gemini_parameters(&mut schema);
                generation["responseJsonSchema"] = schema;
            }
        }
    }
    if let Some(effort) = body
        .extra
        .get("output_config")
        .and_then(|v| v.get("effort"))
        .and_then(Value::as_str)
        .or_else(|| {
            // Native model IDs already encode these picker preferences. Explicit
            // client/key effort wins; an explicit token budget stays authoritative.
            (body
                .extra
                .get("thinking")
                .is_none_or(|v| v["type"] == "adaptive"))
            .then(|| model_effort(&model))
            .flatten()
        })
    {
        let include = body
            .extra
            .get("thinking")
            .and_then(|v| v.get("display"))
            .and_then(Value::as_str)
            != Some("omitted");
        if uses_thinking_levels(&model) {
            let level = match effort {
                "low" | "minimal" | "fast" => "low",
                "medium" if model.contains("flash") || model.starts_with("gemini-4-argon") => {
                    "medium"
                },
                _ => "high",
            };
            generation["thinkingConfig"] = json!({"includeThoughts":include,"thinkingLevel":level});
        } else {
            // Cloud Code exposes Claude's budget-based contract, not its native
            // output_config API. Normalize Claude's output and thinking caps
            // together below, including explicit thinking.budget_tokens.
            let budget: u32 = match effort {
                "low" | "minimal" | "fast" => 1024,
                "medium" => 8192,
                "high" => 24576,
                _ => 32768,
            };
            let budget = if claude {
                budget
            } else {
                body.max_tokens
                    .map_or(budget, |max| budget.min(max.saturating_sub(1)))
            };
            generation["thinkingConfig"] =
                json!({"includeThoughts":include,"thinkingBudget":budget});
        }
    } else if let Some(thinking) = body.extra.get("thinking")
        && thinking["type"] == "enabled"
    {
        generation["thinkingConfig"] =
            json!({"includeThoughts":true,"thinkingBudget":thinking["budget_tokens"]});
    }
    if uses_thinking_levels(&model)
        && body
            .extra
            .get("thinking")
            .is_some_and(|value| value["type"] == "adaptive")
        && generation.get("thinkingConfig").is_none()
    {
        generation["thinkingConfig"] =
            json!({"includeThoughts":body.extra["thinking"]["display"] != "omitted"});
    }
    if claude && let Some(budget) = generation["thinkingConfig"]["thinkingBudget"].as_u64() {
        // Match Antigravity's Claude default instead of letting Cloud Code
        // choose an implicit output cap that can equal the thinking budget.
        // An explicit caller cap remains authoritative for the whole turn.
        let max = body.max_tokens.unwrap_or(64_000);
        generation["maxOutputTokens"] = json!(max);
        if max <= 1024 {
            generation
                .as_object_mut()
                .expect("generation config")
                .remove("thinkingConfig");
        } else {
            generation["thinkingConfig"]["thinkingBudget"] =
                json!(budget.clamp(1024, u64::from(max - 1)));
        }
    }
    let mut r = json!({"contents":contents,"generationConfig":generation});
    if !system.is_empty() {
        r["systemInstruction"] = json!({"parts":system});
    }
    if let Some(tools) = body.extra.get("tools").and_then(Value::as_array) {
        // Cloud Code's Claude adapter translates `parameters` into Anthropic
        // input_schema and ignores parametersJsonSchema. Gemini instead needs
        // the JSON Schema Value field to accept keywords outside its Schema
        // proto (such as $schema, $defs and exclusiveMinimum).
        let schema_field = if claude { "parameters" } else { "parametersJsonSchema" };
        let mut declarations = Vec::new();
        let mut google_search = false;
        let has_search_tool = tools.iter().any(|tool| {
            matches!(
                tool["type"].as_str(),
                Some("web_search_20250305" | "web_search_preview" | "web_search")
            )
        });
        for tool in tools {
            match tool.get("type").and_then(Value::as_str) {
                // Anthropic and Responses both use a server-owned web search
                // tool. Gemini's Code Assist endpoint exposes the equivalent
                // as Google Search grounding; treating it as a client
                // function would make the caller execute a tool that should
                // run inside the provider.
                Some("web_search_20250305" | "web_search_preview" | "web_search") => {
                    google_search |= tool["max_uses"].as_u64() != Some(0);
                },
                Some("web_fetch_20250910" | "web_fetch") => {
                    // Code Assist has no separate page-fetch declaration. A
                    // search grounding tool still lets the model retrieve and
                    // cite the relevant page content.
                    // The shared Responses adapter also advertises page-open
                    // alongside search. It must not override search max_uses.
                    if !has_search_tool {
                        google_search = true;
                    }
                },
                _ => {
                    let Some(name) = tool.get("name").and_then(Value::as_str) else {
                        continue;
                    };
                    let mut parameters = tool
                        .get("input_schema")
                        .cloned()
                        .unwrap_or_else(|| json!({"type":"object"}));
                    if schema_field == "parameters" {
                        schema::claude_parameters(&mut parameters);
                    } else {
                        schema::gemini_parameters(&mut parameters);
                    }
                    let mut declaration = json!({
                        "name": name,
                        "description": tool
                            .get("description")
                            .cloned()
                            .unwrap_or(Value::String(String::new()))
                    });
                    declaration[schema_field] = parameters;
                    declarations.push(declaration);
                },
            }
        }
        let mut translated_tools = Vec::new();
        // Cloud Code rejects grounding alongside functions even with tool
        // context circulation enabled. The gateway owns this function and
        // executes a separate grounded request using the same model/account.
        let disabled = body
            .extra
            .get("tool_choice")
            .is_some_and(|choice| choice == "none" || choice["type"] == "none");
        google_search &= !disabled;
        if !declarations.is_empty() {
            if google_search {
                declarations.push(search::declaration());
            }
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
            // Cloud Code's Claude adapter rejects thinking together with a
            // forced tool call. The caller's tool choice is authoritative;
            // disable only the incompatible thinking block for this turn.
            if claude && matches!(mode, "tool" | "any" | "required") {
                r["generationConfig"]
                    .as_object_mut()
                    .expect("generation config")
                    .remove("thinkingConfig");
            }
            // Hosted Google Search is selected by the presence of the
            // `googleSearch` tool. Gemini does not accept it as a function
            // name in functionCallingConfig.
            let hosted_choice = choice
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| {
                    body.extra
                        .get("tools")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .any(|tool| {
                            tool["name"] == name
                                && matches!(
                                    tool["type"].as_str(),
                                    Some(
                                        "web_search_20250305"
                                            | "web_search_preview"
                                            | "web_search"
                                            | "web_fetch_20250910"
                                            | "web_fetch"
                                    )
                                )
                        })
                });
            if hosted_choice {
                if search::has_bridge(&r) {
                    r["toolConfig"] = json!({"functionCallingConfig":{"mode":"ANY","allowedFunctionNames":[search::FUNCTION_NAME]}});
                }
                return r;
            }
            r["toolConfig"] = json!({"functionCallingConfig":{"mode":match mode { "none" => "NONE", "any"|"required"|"tool" => "ANY", _ => "AUTO" }}});
            if mode == "tool"
                && let Some(name) = choice.get("name").and_then(Value::as_str)
            {
                r["toolConfig"]["functionCallingConfig"]["allowedFunctionNames"] = json!([name]);
            }
        }
    }
    r
}
#[path = "content_replay.rs"]
mod content_replay;
#[path = "schema.rs"]
mod schema;
#[path = "search.rs"]
mod search;
const CALL_SIGNATURE_PREFIX: &str = "ag_call_v1:";
const IMPORTED_HISTORY_SIGNATURE: &str = "skip_thought_signature_validator";

fn allow_unsigned_tool_history(contents: &mut [Value]) {
    // Google explicitly supports this marker for tool history imported from
    // another model, or clients that cannot return the original signature:
    // https://ai.google.dev/gemini-api/docs/generate-content/thought-signatures#faqs
    // Only the first function call in each model step requires a signature.
    // Preserve real signatures and unsigned subsequent parallel calls exactly.
    for content in contents {
        if content["role"] != "model" {
            continue;
        }
        let Some(first_call) = content["parts"].as_array_mut().and_then(|parts| {
            parts
                .iter_mut()
                .find(|part| part.get("functionCall").is_some())
        }) else {
            continue;
        };
        if first_call["thoughtSignature"]
            .as_str()
            .is_none_or(|signature| signature.is_empty())
        {
            first_call["thoughtSignature"] = json!(IMPORTED_HISTORY_SIGNATURE);
        }
    }
}

fn call_signature(id: &str, part: &Value) -> Option<String> {
    use base64::Engine;
    let signature = part.get("thoughtSignature").and_then(Value::as_str);
    if signature.is_none() && part.pointer("/functionCall/id").is_none() {
        return None;
    }
    let value =
        json!({"call_id":id,"signature":signature,"upstream_id":part.pointer("/functionCall/id")});
    Some(format!(
        "{CALL_SIGNATURE_PREFIX}{}",
        base64::engine::general_purpose::STANDARD.encode(value.to_string())
    ))
}
fn signature_metadata(block: &Value) -> Option<Value> {
    use base64::Engine;
    let raw = block
        .get("data")
        .or_else(|| block.get("signature"))?
        .as_str()?
        .strip_prefix(CALL_SIGNATURE_PREFIX)?;
    let bytes = base64::engine::general_purpose::STANDARD.decode(raw).ok()?;
    serde_json::from_slice(&bytes).ok()
}
fn parts(v: &Value) -> Vec<Value> {
    mapped_parts(v, &Default::default(), &Default::default(), false)
}
fn claude_tool_call_id(id: &str) -> String {
    if !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
    {
        id.to_owned()
    } else {
        use sha2::{Digest, Sha256};
        format!("{:x}", Sha256::digest(id.as_bytes()))
    }
}
fn mapped_parts(
    v: &Value,
    names: &std::collections::HashMap<String, String>,
    signatures: &std::collections::HashMap<String, Value>,
    claude: bool,
) -> Vec<Value> {
    if let Some(text) = v.as_str() {
        return vec![json!({"text":text})];
    }
    v.as_array().into_iter().flatten().filter_map(|block| {
        match block["type"].as_str()? {
            "text"=>Some(json!({"text":block["text"].as_str().unwrap_or("")})),
            "thinking"=>{
                if signature_metadata(block).is_some() { return None; }
                // Gateway-tagged replay belongs to another provider. Preserve
                // readable history without putting its envelope in Google's
                // bytes-typed thoughtSignature. Native Gemini signatures and
                // identically named fields in tool/user data remain untouched.
                if !claude && block["signature"].as_str().is_some_and(llm_access_support::provider_replay::is_tagged) {
                    return block["thinking"].as_str().filter(|text| !text.is_empty()).map(|text| json!({"text":text}));
                }
                // Imported Gemini/OpenAI reasoning cannot be authenticated by
                // Claude. Keep its readable context as text, not a signed
                // Anthropic thinking block.
                if claude { return Some(json!({"text":block["thinking"].as_str().unwrap_or("")})); }
                let mut part=json!({"text":block["thinking"].as_str().unwrap_or(""),"thought":true});
                if let Some(signature)=block.get("signature").and_then(Value::as_str) { part["thoughtSignature"]=json!(signature); }
                Some(part)
            },
            "image"=>image_part(block),
            "tool_use"=>{
                let mut part=json!({"functionCall":{"name":block["name"],"args":block.get("input").cloned().unwrap_or_else(||json!({}))}});
                if claude && let Some(id)=block["id"].as_str() { part["functionCall"]["id"]=json!(claude_tool_call_id(id)); }
                if let Some(metadata)=block["id"].as_str().and_then(|id|signatures.get(id)) {
                    if !claude && !metadata["signature"].is_null() { part["thoughtSignature"]=metadata["signature"].clone(); }
                    if let Some(id)=metadata["upstream_id"].as_str() { part["functionCall"]["id"]=json!(if claude { claude_tool_call_id(id) } else { id.to_owned() }); }
                } else if !claude {
                    // Imported calls can be merged into one model content by
                    // Responses conversion without preserving native step boundaries.
                    // Mark each imported call, not just the first merged call.
                    part["thoughtSignature"] = json!(IMPORTED_HISTORY_SIGNATURE);
                }
                Some(part)
            },
            "tool_result"=>{
                let id=block["tool_use_id"].as_str()?;
                let name=names.get(id)?;
                let mut part=json!({"functionResponse":{"name":name,"response":{"content":block.get("content").cloned().unwrap_or(Value::Null)}}});
                if claude { part["functionResponse"]["id"]=json!(claude_tool_call_id(id)); }
                if let Some(id)=signatures.get(id).and_then(|metadata|metadata["upstream_id"].as_str()) {part["functionResponse"]["id"]=json!(if claude { claude_tool_call_id(id) } else { id.to_owned() });}
                Some(part)
            },
            "server_tool_use" | "web_search_tool_result" => Some(json!({"text":format!("Previous hosted web search activity:\n{block}")})),
            _=>None,
        }
    }).collect()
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
    tools: Vec<Value>,
    citations: Vec<Value>,
    queries: Vec<String>,
    max_tokens: bool,
    native_parts: Vec<Value>,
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
                out.native_parts.push(p.clone());
                if let Some(t) = p["text"].as_str() {
                    if p["thought"].as_bool().unwrap_or(false) {
                        out.thinking.push_str(t);
                    } else {
                        out.text.push_str(t);
                    }
                }
                if let Some(call) = p.get("functionCall") {
                    let mut call = call.clone();
                    call["thoughtSignature"] =
                        p.get("thoughtSignature").cloned().unwrap_or(Value::Null);
                    out.tools.push(call);
                }
            }
        }
        let grounding = x["groundingMetadata"].as_object().or_else(|| {
            x["candidates"]
                .as_array()
                .and_then(|candidates| candidates.first())
                .and_then(|candidate| candidate["groundingMetadata"].as_object())
        });
        for query in grounding
            .and_then(|g| g.get("webSearchQueries"))
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            if !query.is_empty() && !out.queries.iter().any(|q| q == query) {
                out.queries.push(query.to_string());
            }
        }
        if let Some(chunks) = grounding
            .and_then(|value| value.get("groundingChunks"))
            .and_then(Value::as_array)
        {
            for (index, chunk) in chunks.iter().enumerate() {
                let Some(web) = chunk.get("web") else {
                    continue;
                };
                let Some(url) = web.get("uri").and_then(Value::as_str) else {
                    continue;
                };
                if url.is_empty() || out.citations.iter().any(|item| item["url"] == url) {
                    continue;
                }
                let title = web.get("title").and_then(Value::as_str).unwrap_or(url);
                let cited_text = grounding
                    .and_then(|g| g.get("groundingSupports"))
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .find(|support| {
                        support["groundingChunkIndices"]
                            .as_array()
                            .is_some_and(|indices| {
                                indices.iter().any(|i| i.as_u64() == Some(index as u64))
                            })
                    })
                    .and_then(|support| support.pointer("/segment/text"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .chars()
                    .take(150)
                    .collect::<String>();
                // Provider-owned opaque source reference. Cloud Code has no
                // Anthropic citation token; clients echo this source payload.
                use base64::Engine;
                let source = json!({"url":url,"title":title,"cited_text":cited_text});
                let reference = format!(
                    "ag_source_v1:{}",
                    base64::engine::general_purpose::STANDARD.encode(source.to_string())
                );
                out.citations.push(json!({
                    "type": "web_search_result_location",
                    "url": url,
                    "title": title,
                    "cited_text": cited_text,
                    "encrypted_index": reference
                }));
            }
        }
    }
    out
}
fn anthropic_response(
    model: &str,
    o: &Output,
    usage: &llm_access_managed_protocol::usage::UsageProvenance,
) -> Response {
    Json(message_value(model, o, usage)).into_response()
}
fn message_value(
    model: &str,
    o: &Output,
    usage: &llm_access_managed_protocol::usage::UsageProvenance,
) -> Value {
    let mut content = Vec::new();
    if !o.thinking.is_empty() {
        content.push(json!({"type":"thinking","thinking":o.thinking}));
    }
    content.extend(search::grounding_blocks(o));
    if !o.text.is_empty() {
        let mut text = json!({"type":"text","text":o.text});
        if !o.citations.is_empty() {
            text["citations"] = Value::Array(o.citations.clone());
        }
        content.push(text);
    }
    let mut replay = content_replay::Replay {
        parts: o.native_parts.clone(),
        ..Default::default()
    };
    for call in &o.tools {
        let id = format!("call_{}", uuid::Uuid::new_v4().simple());
        replay.call_ids.push(id.clone());
        if let Some(signature) = call_signature(
            &id,
            &json!({"functionCall":call,"thoughtSignature":call["thoughtSignature"]}),
        ) {
            content.push(json!({"type":"redacted_thinking","data":signature}));
        }
        content.push(json!({"type":"tool_use","id":id,"name":call["name"].as_str().unwrap_or("tool"),"input":call.get("args").cloned().unwrap_or_else(||json!({}))}));
    }
    replay.visible_parts = content
        .iter()
        .filter(|block| block["type"] != "redacted_thinking")
        .count();
    if !model.starts_with("claude-")
        && let Some(block) = replay.block()
    {
        content.push(block);
    }
    let (input, output, read, write) = usage.messages_counts();
    let mut message = json!({"id":format!("msg_{}",uuid::Uuid::new_v4().simple()),"type":"message","role":"assistant","model":model,"content":content,"stop_reason":if o.max_tokens{"max_tokens"}else if o.tools.is_empty(){"end_turn"}else{"tool_use"},"usage":{"input_tokens":input,"output_tokens":output,"cache_read_input_tokens":read,"cache_creation_input_tokens":write}});
    if !o.queries.is_empty() {
        message["usage"]["server_tool_use"] = json!({"web_search_requests":1});
    }
    message
}
#[path = "stream.rs"]
mod stream;
use stream::stream_response;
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

    pub(super) fn assert_signed_turn_round_trip(message: &Value, native: &Value) {
        // Exercise both public protocols, including function-name qualification
        // and Responses splitting reasoning, text and calls into separate items.
        for responses in [false, true] {
            let mut request = if responses {
                let response = llm_access_managed_protocol::openai::messages_json_to_responses(
                    message,
                    "r",
                    "gemini-4-argon-low",
                );
                let mut history = json!({"model":"gemini-4-argon-low","input":response["output"]});
                let adaptation = llm_access_managed_protocol::openai::compatibility::ResponsesCompatibility::prepare_with_native_reasoning(
                    &mut history,
                    llm_access_managed_protocol::openai::compatibility::OpaqueContextPolicy::PlaintextOnly,
                    AntigravityProvider::new().native_reasoning_prefixes(),
                ).unwrap();
                assert_eq!(adaptation.diagnostics()["omitted_encrypted_parts"], 0);
                llm_access_managed_protocol::openai::responses_to_messages(&history).unwrap()
            } else {
                serde_json::from_value::<MessagesRequest>(json!({"model":"gemini-4-argon-low","messages":[{"role":"assistant","content":message["content"]}]})).unwrap()
            };
            let mut results = Vec::new();
            for message in &mut request.messages {
                assert!(content_replay::decode(&message.content).is_ok());
                for block in message.content.as_array_mut().into_iter().flatten() {
                    if block["type"] == "tool_use" {
                        block["name"] = json!("functions.read");
                        results.push(
                            json!({"type":"tool_result","tool_use_id":block["id"],"content":"OK"}),
                        );
                    }
                }
            }
            request.messages.push(serde_json::from_value(json!({"role":"user","content":if results.is_empty(){json!("continue")}else{json!(results)}})).unwrap());
            let converted = messages_to_gemini(&request);
            let mut expected = native.clone();
            for part in expected.as_array_mut().unwrap() {
                if part.get("functionCall").is_some() {
                    part["functionCall"]["name"] = json!("functions.read");
                }
            }
            assert_eq!(converted["contents"][0]["parts"], expected, "Responses={responses}");
            assert_eq!(converted["contents"].as_array().unwrap().len(), 2);
            if !results.is_empty() {
                assert_eq!(
                    converted["contents"][1]["parts"][0]["functionResponse"]["name"],
                    "functions.read"
                );
                assert_eq!(
                    converted["contents"][1]["parts"][0]["functionResponse"]["id"],
                    native[2]["functionCall"]["id"]
                );
            }
        }
    }

    #[test]
    fn buffered_signed_text_and_thoughts_keep_native_parts_on_replay() {
        for id in [None, Some("google-call")] {
            let mut native = json!([
                {"text":"Reasoning summary", "thought":true, "thoughtSignature":"thought-signature"},
                {"text":"Reading.","thoughtSignature":"text-signature"},
                {"functionCall":{"name":"read","args":{"path":"a"}},"thoughtSignature":"tool-signature"},
                {"text":"","thoughtSignature":"trailing-signature"}
            ]);
            if let Some(id) = id {
                native[2]["functionCall"]["id"] = json!(id);
            }
            let output = extract_output(
                json!({"candidates":[{"content":{"parts":native}}]})
                    .to_string()
                    .as_bytes(),
            );
            let message = message_value("gemini-4-argon-low", &output, &Default::default());
            assert_signed_turn_round_trip(&message, &native);
        }
    }

    #[test]
    fn native_replay_preserves_earlier_adjacent_assistant_context() {
        let native = json!([{"text":"answer","thoughtSignature":"signed"}]);
        let output = extract_output(
            json!({"candidates":[{"content":{"parts":native}}]})
                .to_string()
                .as_bytes(),
        );
        let message = message_value("gemini-4-argon-low", &output, &Default::default());
        for split in [false, true] {
            let mut messages = vec![json!({"role":"assistant","content":"earlier context"})];
            if split {
                for block in message["content"].as_array().unwrap() {
                    messages.push(json!({"role":"assistant","content":[block]}));
                }
            } else {
                messages.push(json!({"role":"assistant","content":message["content"]}));
            }
            let body =
                serde_json::from_value(json!({"model":"gemini-4-argon-low","messages":messages}))
                    .unwrap();
            assert_eq!(
                messages_to_gemini(&body)["contents"][0]["parts"],
                json!([{"text":"earlier context"}, native[0]])
            );
        }
    }

    #[test]
    fn argon_uses_native_levels_and_keeps_explicit_effort_authoritative() {
        for level in ["low", "medium", "high"] {
            let body: MessagesRequest = serde_json::from_value(json!({"model":format!("gemini-4-argon-{level}"),"messages":[{"role":"user","content":"hello"}]})).unwrap();
            let converted = messages_to_gemini(&body);
            assert_eq!(
                converted["generationConfig"]["thinkingConfig"],
                json!({"thinkingLevel":level,"includeThoughts":true})
            );
            let mut body = body;
            body.extra
                .insert("output_config".into(), json!({"effort":"medium"}));
            body.extra
                .insert("thinking".into(), json!({"type":"adaptive","display":"omitted"}));
            let converted = messages_to_gemini(&body);
            assert_eq!(
                converted["generationConfig"]["thinkingConfig"],
                json!({"thinkingLevel":"medium","includeThoughts":false})
            );
            assert!(
                validate_reasoning_ceiling(
                    &converted,
                    llm_access_core::store::KeyReasoningEffort::Medium
                )
                .is_ok()
            );
            assert!(
                validate_reasoning_ceiling(
                    &converted,
                    llm_access_core::store::KeyReasoningEffort::Low
                )
                .is_err()
            );
        }
        let body: MessagesRequest = serde_json::from_value(json!({"model":"gemini-4-argon","messages":[{"role":"user","content":"hello"}],"output_config":{"effort":"high"}})).unwrap();
        assert_eq!(
            messages_to_gemini(&body)["generationConfig"]["thinkingConfig"]["thinkingLevel"],
            "high"
        );
        let body: MessagesRequest = serde_json::from_value(json!({"model":"gemini-4-argon-low","messages":[{"role":"user","content":"hello"}],"thinking":{"type":"enabled","budget_tokens":512}})).unwrap();
        assert_eq!(
            messages_to_gemini(&body)["generationConfig"]["thinkingConfig"]["thinkingBudget"],
            512
        );
    }

    #[test]
    fn cloud_code_system_metadata_cleanup_preserves_the_request() {
        for model in ["gemini-3.8-flash-tiered", "claude-sonnet-4-6"] {
            for stream in [false, true] {
                let mut body: MessagesRequest = serde_json::from_value(json!({
                    "model":model,"stream":stream,"max_tokens":32000,
                    "system":[{"type":"text","text":"x-anthropic-billing-header: cc_version=2.1.153; cch=fixture;"}, {"type":"text","text":"Keep all instructions."}],
                    "messages":[{"role":"user","content":"Use the original tools and history."}],
                    "tools":[{"name":"inspect","input_schema":{"type":"object","properties":{}}}],
                    "output_config":{"effort":"medium"}
                })).unwrap();
                let before = messages_to_gemini(&body);
                let mut input = serde_json::to_value(&body).unwrap();
                assert!(llm_access_core::client_instructions::normalize(&mut input).changed());
                body = serde_json::from_value(input).unwrap();
                let after = messages_to_gemini(&body);
                for field in ["contents", "tools", "generationConfig"] {
                    assert_eq!(before[field], after[field]);
                }
                assert_eq!(
                    after["systemInstruction"]["parts"],
                    json!([{"text":"Keep all instructions."}])
                );
                assert_eq!(body.stream, stream);
            }
        }
    }

    #[test]
    fn upstream_attempt_reasons_exclude_sensitive_details() {
        let raw = json!({"error":{"code":403,"status":"PERMISSION_DENIED","message":"private account/project data", "details":[
            {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"VALIDATION_REQUIRED","metadata":{"validation_url":"https://accounts.google.com/private-token"}},
            {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"arbitrary secret"}
        ]}});
        assert_eq!(
            safe_upstream_error(&raw.to_string()),
            json!({"code":403,"status":"PERMISSION_DENIED","reasons":["VALIDATION_REQUIRED"]})
        );
        assert_eq!(
            safe_upstream_error("not JSON"),
            json!({"code":null,"status":null,"reasons":[]})
        );
    }

    #[test]
    fn only_typed_google_account_validation_403_can_try_another_account() {
        let provider = AntigravityProvider::new();
        let validation = json!({"error":{"code":403,"status":"PERMISSION_DENIED","details":[{
            "@type":"type.googleapis.com/google.rpc.ErrorInfo", "reason":"VALIDATION_REQUIRED"
        }]}})
        .to_string();
        assert!(provider.account_retryable_error(403, &validation));
        for body in [
            "VALIDATION_REQUIRED".to_owned(),
            json!({"error":{"message":"VALIDATION_REQUIRED"}}).to_string(),
            json!({"error":{"details":[{"reason":"VALIDATION_REQUIRED"}]}}).to_string(),
            validation.replace("VALIDATION_REQUIRED", "SERVICE_DISABLED"),
        ] {
            assert!(!provider.account_retryable_error(403, &body), "{body}");
        }
        assert!(!provider.account_retryable_error(400, &validation));
        assert!(provider.account_retryable_error(401, "token expired"));
    }

    #[test]
    fn trusted_messages_fallback_keeps_google_replay_but_never_sends_foreign_signatures() {
        let native_part = json!({"text":"native context", "thought":true, "thoughtSignature":"native-signed-part"});
        let replay = content_replay::Replay {
            parts: vec![native_part.clone()],
            call_ids: vec![],
            visible_parts: 1,
        }
        .block()
        .unwrap();
        let mut body: MessagesRequest = serde_json::from_value(json!({
            "model":"gemini-3.8-flash-tiered", "messages":[
                {"role":"assistant", "content":[
                    {"type":"thinking", "thinking":"foreign context", "signature":"cursor-proxy"},
                    {"type":"thinking", "thinking":"native context", "signature":"native-signed-part"},
                    replay
                ]},
                {"role":"user", "content":"continue"}
            ]
        })).unwrap();
        llm_access_managed_protocol::anthropic::history::prepare_fallback_history(
            &mut body,
            AntigravityProvider::new().native_reasoning_prefixes(),
        )
        .unwrap();
        assert_eq!(
            messages_to_gemini(&body)["contents"][0]["parts"],
            json!([
                {"text":"foreign context"}, native_part
            ])
        );
    }

    #[tokio::test]
    async fn upstream_error_hides_cloud_code_details_but_retains_usage_detail() {
        let raw = r#"{"error":{"message":"quota project USER_PROJECT_DENIED: project-123"}}"#;
        let response = upstream_error(StatusCode::FORBIDDEN, raw);
        assert_eq!(
            response
                .extensions()
                .get::<llm_access_managed_protocol::anthropic::error::UpstreamErrorDetails>()
                .map(|details| details.message.as_str()),
            Some(raw)
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("error body");
        let body: Value = serde_json::from_slice(&body).expect("JSON error body");
        assert_eq!(body["error"]["message"], "The upstream provider denied this request.");
        assert!(!body.to_string().contains("project-123"));
    }

    #[test]
    fn optional_key_effort_preserves_client_level_and_budget_in_cloud_code_wire() {
        use llm_access_core::store::{KeyReasoningEffort, KeyReasoningMode};
        for mode in
            [KeyReasoningMode::Default, KeyReasoningMode::Passthrough, KeyReasoningMode::Force]
        {
            let mut body = json!({"model":"gemini-3.8-flash","max_tokens":16384,
                "messages":[{"role":"user","content":"hello"}],"output_config":{"effort":"low"}});
            mode.apply(KeyReasoningEffort::Medium, &mut body, true);
            let request = serde_json::from_value(body).expect("messages request");
            assert_eq!(
                messages_to_gemini(&request)["generationConfig"]["thinkingConfig"]["thinkingLevel"],
                if mode == KeyReasoningMode::Force { "medium" } else { "low" }
            );
            let mut body = json!({"model":"claude-sonnet-4-6","max_tokens":16384,
                "messages":[{"role":"user","content":"hello"}],"thinking":{"type":"enabled","budget_tokens":4096}});
            mode.apply(KeyReasoningEffort::Medium, &mut body, true);
            let request = serde_json::from_value(body).expect("messages request");
            assert_eq!(
                messages_to_gemini(&request)["generationConfig"]["thinkingConfig"]
                    ["thinkingBudget"],
                if mode == KeyReasoningMode::Force { 8192 } else { 4096 }
            );
        }
    }

    #[test]
    fn ceiling_rejects_upscaled_or_unbounded_cloud_code_thinking() {
        use llm_access_core::store::KeyReasoningEffort;
        for (model, controls, allowed) in [
            ("gemini-3.8-flash", json!({"output_config":{"effort":"medium"}}), true),
            ("gemini-3.1-pro", json!({"output_config":{"effort":"medium"}}), false),
            ("gemini-3.1-pro", json!({"output_config":{"effort":"low"}}), true),
            ("claude-sonnet-4-6", json!({"output_config":{"effort":"medium"}}), true),
            ("gemini-3.8-flash", json!({"thinking":{"type":"enabled","budget_tokens":-1}}), false),
            ("gemini-3.8-flash", json!({"thinking":{"type":"enabled","budget_tokens":1024}}), true),
            ("gemini-3.8-flash", json!({"thinking":{"type":"disabled"}}), false),
        ] {
            let mut body = json!({"model":model,"max_tokens":16384,"messages":[{"role":"user","content":"hello"}]});
            body.as_object_mut()
                .expect("valid test fixture")
                .extend(controls.as_object().expect("valid test fixture").clone());
            let request = messages_to_gemini(&serde_json::from_value(body).expect("request"));
            assert_eq!(
                validate_reasoning_ceiling(&request, KeyReasoningEffort::Medium).is_ok(),
                allowed,
                "{model}: {request}"
            );
        }
    }

    #[test]
    fn key_effort_maps_to_cloud_code_thinking_contract() {
        for (model, expected) in [
            ("gemini-3.8-flash", json!({"includeThoughts":true,"thinkingLevel":"medium"})),
            ("claude-sonnet-4-6", json!({"includeThoughts":true,"thinkingBudget":8192})),
        ] {
            let request: MessagesRequest = serde_json::from_value(json!({"model":model,"max_tokens":16384,"messages":[{"role":"user","content":"hello"}],"output_config":{"effort":"medium"}})).expect("valid test fixture");
            assert_eq!(
                messages_to_gemini(&request)["generationConfig"]["thinkingConfig"],
                expected
            );
        }
    }

    #[test]
    fn claude_thinking_without_client_output_limit_has_an_explicit_larger_cap() {
        use llm_access_core::store::KeyReasoningEffort;
        for model in ["claude-sonnet-4-6", "claude-opus-4-6-thinking"] {
            for (effort, budget) in [
                (KeyReasoningEffort::Low, 1024),
                (KeyReasoningEffort::Medium, 8192),
                (KeyReasoningEffort::High, 24576),
                (KeyReasoningEffort::Xhigh, 32768),
                (KeyReasoningEffort::Max, 32768),
            ] {
                let mut body =
                    json!({"model":model,"input":"hello","reasoning":{"effort":"xhigh"}});
                effort.apply(&mut body, false);
                let request =
                    llm_access_managed_protocol::openai::responses_to_messages(&body).unwrap();
                let config = messages_to_gemini(&request)["generationConfig"].clone();
                assert_eq!(config["maxOutputTokens"], 64000);
                assert_eq!(config["thinkingConfig"]["thinkingBudget"], budget);
            }
        }
    }

    #[test]
    fn claude_thinking_budget_respects_explicit_output_caps_and_minimum() {
        for limit in [None, Some(1), Some(1024), Some(1025), Some(8192), Some(16384)] {
            for budget in [128_u64, 1024, 8192, 65536, u64::MAX] {
                for effort in [None, Some("medium")] {
                    let mut body = json!({"model":"claude-sonnet-4-6","max_tokens":limit,
                        "messages":[{"role":"user","content":"hello"}],
                        "thinking":{"type":"enabled","budget_tokens":budget}});
                    if let Some(effort) = effort {
                        body["output_config"] = json!({"effort":effort});
                    }
                    let request: MessagesRequest = serde_json::from_value(body).unwrap();
                    let config = messages_to_gemini(&request)["generationConfig"].clone();
                    let max = limit.unwrap_or(64000);
                    assert_eq!(config["maxOutputTokens"], max);
                    if max <= 1024 {
                        assert!(config.get("thinkingConfig").is_none(), "{config}");
                    } else {
                        let budget = config["thinkingConfig"]["thinkingBudget"].as_u64().unwrap();
                        assert!((1024..max).contains(&budget), "{config}");
                    }
                }
            }
        }
    }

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
    fn claude_forced_tool_choice_disables_incompatible_thinking() {
        let body: MessagesRequest = serde_json::from_value(json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 4096,
            "messages": [{"role":"user","content":"use lookup"}],
            "tools": [{"name":"lookup","description":"lookup","input_schema":{"type":"object"}}],
            "tool_choice": {"type":"tool","name":"lookup"},
            "thinking": {"type":"enabled","budget_tokens":1024}
        }))
        .expect("valid Messages request");
        let request = messages_to_gemini(&body);
        assert!(request["generationConfig"].get("thinkingConfig").is_none(), "{request}");
        assert_eq!(
            request["toolConfig"]["functionCallingConfig"]["allowedFunctionNames"],
            json!(["lookup"])
        );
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
        assert_eq!(
            mixed_value["tools"][0]["functionDeclarations"][1]["name"],
            search::FUNCTION_NAME
        );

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
        let client_fetch: MessagesRequest = serde_json::from_value(json!({
            "tools":[{"type":"web_search_20250305","name":"web_search"},{"name":"web_fetch","input_schema":{"type":"object"}}],
            "tool_choice":{"type":"tool","name":"web_fetch"}
        })).unwrap();
        assert_eq!(
            messages_to_gemini(&client_fetch)["toolConfig"]["functionCallingConfig"]
                ["allowedFunctionNames"],
            json!(["web_fetch"])
        );
    }

    #[tokio::test]
    async fn buffered_response_preserves_function_signature_for_next_turn() {
        let upstream = json!({"candidates":[{"content":{"parts":[{"functionCall":{"id":"up-buffered","name":"read_file","args":{"path":"file"}},"thoughtSignature":"opaque-buffered"}]},"finishReason":"STOP"}]});
        let messages = anthropic_response(
            "gemini-fixture",
            &extract_output(upstream.to_string().as_bytes()),
            &Default::default(),
        );
        let bytes = axum::body::to_bytes(messages.into_body(), usize::MAX)
            .await
            .unwrap();
        let messages: Value = serde_json::from_slice(&bytes).unwrap();
        let response = llm_access_managed_protocol::openai::messages_json_to_responses(
            &messages,
            "r",
            "gemini-fixture",
        );
        let mut history = json!({"input":response["output"]});
        let adaptation = llm_access_managed_protocol::openai::compatibility::ResponsesCompatibility::prepare_with_native_reasoning(
            &mut history,
            llm_access_managed_protocol::openai::compatibility::OpaqueContextPolicy::PlaintextOnly,
            AntigravityProvider::new().native_reasoning_prefixes(),
        ).unwrap();
        assert_eq!(adaptation.diagnostics()["omitted_encrypted_parts"], 0);
        let request = llm_access_managed_protocol::openai::responses_to_messages(&history).unwrap();
        let replay = messages_to_gemini(&request);
        assert_eq!(replay["contents"][0]["parts"][0]["thoughtSignature"], "opaque-buffered");
        assert_eq!(replay["contents"][0]["parts"][0]["functionCall"]["id"], "up-buffered");
    }

    #[test]
    fn imported_tool_history_preserves_arguments_and_results_across_steps() {
        let request = llm_access_managed_protocol::openai::responses_to_messages(&json!({
            "input": [
                {"role":"user","content":"Read two measurements, then summarize."},
                {"type":"function_call","call_id":"foreign-1","name":"read","arguments":"{\"count\":2}"},
                {"type":"function_call_output","call_id":"foreign-1","output":"37"},
                {"type":"function_call","call_id":"foreign-2","name":"read","arguments":"{\"count\":3}"},
                {"type":"function_call_output","call_id":"foreign-2","output":"41"}
            ]
        }))
        .unwrap();
        let replay = messages_to_gemini(&request);
        let contents = replay["contents"].as_array().unwrap();
        assert_eq!(contents.len(), 5);
        for (call_index, count, result) in [(1, 2, "37"), (3, 3, "41")] {
            let call = &contents[call_index]["parts"][0];
            assert_eq!(call["thoughtSignature"], IMPORTED_HISTORY_SIGNATURE);
            assert_eq!(call["functionCall"], json!({"name":"read","args":{"count":count}}));
            assert_eq!(
                contents[call_index + 1]["parts"][0]["functionResponse"]["response"]["content"],
                result
            );
        }
    }

    #[test]
    fn every_imported_call_gets_a_signature_after_assistant_messages_merge() {
        let request = llm_access_managed_protocol::openai::responses_to_messages(&json!({
            "input": [
                {"role":"user","content":"Read both files."},
                {"type":"function_call","call_id":"foreign-1","name":"read","arguments":"{\"path\":\"a\"}"},
                {"role":"assistant","content":"Also read the second file."},
                {"type":"function_call","call_id":"foreign-2","name":"read","arguments":"{\"path\":\"b\"}"},
                {"type":"function_call_output","call_id":"foreign-1","output":"first"},
                {"type":"function_call_output","call_id":"foreign-2","output":"second"}
            ]
        })).unwrap();
        let replay = messages_to_gemini(&request);
        let calls: Vec<_> = replay["contents"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|content| content["parts"].as_array().unwrap())
            .filter(|part| part.get("functionCall").is_some())
            .collect();
        assert_eq!(calls.len(), 2);
        for call in calls {
            assert_eq!(call["thoughtSignature"], IMPORTED_HISTORY_SIGNATURE);
        }
    }

    #[test]
    fn history_import_marker_only_fills_missing_first_call_signatures() {
        for signature in [Value::Null, json!(""), json!("original-signed-part")] {
            let mut contents = vec![
                json!({"role":"model","parts":[
                    {"text":"Parallel reads"},
                    {"functionCall":{"name":"read","args":{"path":"a"}},"thoughtSignature":signature},
                    {"functionCall":{"name":"read","args":{"path":"b"}}}
                ]}),
                json!({"role":"user","parts":[
                    {"functionResponse":{"name":"read","response":{"content":"a"}}},
                    {"functionResponse":{"name":"read","response":{"content":"b"}}}
                ]}),
            ];
            let original = contents.clone();
            allow_unsigned_tool_history(&mut contents);
            let expected = if signature.as_str().is_some_and(|s| !s.is_empty()) {
                signature
            } else {
                json!(IMPORTED_HISTORY_SIGNATURE)
            };
            assert_eq!(contents[0]["parts"][1]["thoughtSignature"], expected);
            assert_eq!(contents[0]["parts"][0], original[0]["parts"][0]);
            assert_eq!(contents[0]["parts"][2], original[0]["parts"][2]);
            assert_eq!(contents[1], original[1]);
            let once = contents.clone();
            allow_unsigned_tool_history(&mut contents);
            assert_eq!(contents, once);
        }
    }

    #[test]
    fn responses_json_schema_reaches_gemini_generation_config() {
        let request = llm_access_managed_protocol::openai::responses_to_messages(&json!({"input":"make JSON","text":{"format":{"type":"json_schema","name":"record","schema":{"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"]}}}})).unwrap();
        let upstream = messages_to_gemini(&request);
        assert_eq!(upstream["generationConfig"]["responseMimeType"], "application/json");
        assert_eq!(upstream["generationConfig"]["responseJsonSchema"]["required"], json!(["ok"]));
    }

    #[test]
    fn tool_and_output_schemas_follow_the_selected_model_transport() {
        let schema = json!({"$schema":"https://json-schema.org/draft/2020-12/schema", "type":"object", "properties":{
            "kind":{"type":"string","const":"record"},
            "value":{"type":["string","null"]},
            "labels":{"type":"object","patternProperties":{".*":{"type":"string"}}}
        }});
        for model in ["claude-sonnet-4-6", "gemini-3.8-flash"] {
            let request = llm_access_managed_protocol::openai::responses_to_messages(&json!({
                "model":model, "input":"return a record", "tools":[{"type":"function","name":"record","parameters":schema}],
                "text":{"format":{"type":"json_schema","name":"record","schema":schema}}
            })).unwrap();
            let upstream = messages_to_gemini(&request);
            validate_request_schemas(&upstream).unwrap();
            let generation = &upstream["generationConfig"];
            let tool = &upstream["tools"][0]["functionDeclarations"][0];
            assert_eq!(generation["responseMimeType"], "application/json");
            if model.starts_with("gemini") {
                assert_eq!(generation["responseJsonSchema"], schema);
                assert_eq!(tool["parametersJsonSchema"], schema);
                assert!(generation.get("responseSchema").is_none());
            } else {
                let expected = json!({"type":"object","properties":{
                    "kind":{"type":"string","enum":["record"]},
                    "value":{"type":"string","nullable":true},
                    "labels":{"type":"object","additionalProperties":{"type":"string"}}
                }});
                assert_eq!(tool["parameters"], expected);
                assert_eq!(generation["responseSchema"], expected);
                assert!(generation.get("responseJsonSchema").is_none());
            }
        }
    }

    #[test]
    fn unsupported_claude_schema_is_normalized_before_upstream_dispatch() {
        let schema = json!({"type":"object","patternProperties":{"^x-":{"type":"string"}}});
        for model in ["claude-sonnet-4-6", "gemini-3.8-flash"] {
            let body: MessagesRequest = serde_json::from_value(json!({"model":model,
                "messages":[{"role":"user","content":"test"}],
                "tools":[{"name":"record","input_schema":schema}]
            }))
            .unwrap();
            let request = messages_to_gemini(&body);
            validate_request_schemas(&request).unwrap();
            if model.starts_with("claude") {
                assert!(
                    request["tools"][0]["functionDeclarations"][0]["parameters"]
                        .get("patternProperties")
                        .is_none()
                );
            } else {
                assert_eq!(
                    request["tools"][0]["functionDeclarations"][0]["parametersJsonSchema"],
                    schema
                );
            }
        }
    }

    #[test]
    fn client_tool_json_schema_preserves_metadata_nested_constraints_and_refs() {
        let schema = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$defs": {"positive": {"type": "number", "exclusiveMinimum": 0}},
            "type": "object",
            "properties": {
                "items": {"type": "array", "items": {"$ref": "#/$defs/positive"}},
                "limit": {"type": "integer", "exclusiveMinimum": 0, "exclusiveMaximum": 10},
                "nested": {"type": "object", "properties": {"$schema": {"type": "string"}}}
            },
            "required": ["items", "limit"],
            "additionalProperties": false
        });
        let messages: MessagesRequest = serde_json::from_value(json!({
            "messages": [{"role":"user", "content":"record values"}],
            "tools": [{"name":"record", "input_schema":schema}]
        }))
        .unwrap();
        let responses = llm_access_managed_protocol::openai::responses_to_messages(&json!({
            "input":"record values",
            "tools":[{"type":"function", "name":"record", "parameters":schema}]
        }))
        .unwrap();
        for request in [messages, responses] {
            let upstream = messages_to_gemini(&request);
            let declaration = &upstream["tools"][0]["functionDeclarations"][0];
            assert_eq!(declaration["name"], "record");
            assert_eq!(declaration["parametersJsonSchema"], schema);
            assert!(declaration.get("parameters").is_none());
        }
    }

    #[test]
    fn claude_tool_schema_reaches_cloud_code_input_schema() {
        let schema = json!({
            "type": "object",
            "$defs": {"item": {"type": "string", "enum": ["a", "b"]}},
            "properties": {
                "item": {"$ref": "#/$defs/item"},
                "count": {"anyOf": [{"type": "integer", "exclusiveMinimum": 0}, {"type": "null"}]}
            },
            "required": ["item"],
            "additionalProperties": false
        });
        for model in ["claude-sonnet-4-6", "antigravity:models/claude-sonnet-4-6"] {
            let request = llm_access_managed_protocol::openai::responses_to_messages(&json!({
                "model": model,
                "input": "record values",
                "tools": [{"type": "function", "name": "record", "parameters": schema}]
            }))
            .unwrap();
            let upstream = messages_to_gemini(&request);
            let declaration = &upstream["tools"][0]["functionDeclarations"][0];
            let mut expected = schema.clone();
            schema::claude_parameters(&mut expected);
            assert_eq!(declaration["parameters"], expected);
            assert!(declaration.get("parametersJsonSchema").is_none());
        }
    }

    #[test]
    fn tool_encryption_annotation_is_only_removed_for_google_schema_parameters() {
        for model in ["claude-sonnet-4-6", "gemini-3.8-flash"] {
            let body: MessagesRequest = serde_json::from_value(json!({
                "model":model,"messages":[{"role":"user","content":"test"}],
                "tools":[{"name":"secret","input_schema":{"type":"object","properties":{
                    "token":{"type":"string","encrypted":true}, "encrypted":{"type":"boolean"}
                }}}]
            }))
            .unwrap();
            let upstream = messages_to_gemini(&body);
            let declaration = &upstream["tools"][0]["functionDeclarations"][0];
            if model.starts_with("claude") {
                assert_eq!(
                    declaration["parameters"]["properties"]["token"],
                    json!({"type":"string"})
                );
                assert_eq!(
                    declaration["parameters"]["properties"]["encrypted"],
                    json!({"type":"boolean"})
                );
            } else {
                assert_eq!(
                    declaration["parametersJsonSchema"]["properties"]["token"]["encrypted"],
                    true
                );
            }
        }
    }

    #[test]
    fn claude_drops_trailing_assistant_prefill() {
        let request: MessagesRequest = serde_json::from_value(json!({
            "model":"claude-sonnet-4-6", "messages":[
                {"role":"user", "content":"first user"},
                {"role":"assistant", "content":"first assistant"},
                {"role":"user", "content":"actual current user"},
                {"role":"assistant", "content":"prefill that should be dropped"}
            ]
        }))
        .unwrap();
        let contents = messages_to_gemini(&request)["contents"].clone();
        let contents = contents.as_array().unwrap();
        assert_eq!(contents.len(), 3);
        assert_eq!(contents.last().unwrap()["role"], "user");
        assert_eq!(contents.last().unwrap()["parts"][0]["text"], "actual current user");
    }

    #[test]
    fn gemini_keeps_trailing_assistant_content() {
        let request: MessagesRequest = serde_json::from_value(json!({
            "model":"gemini-3-flash", "messages":[
                {"role":"user", "content":"ask"},
                {"role":"assistant", "content":"partial answer"}
            ]
        }))
        .unwrap();
        let contents = messages_to_gemini(&request)["contents"].clone();
        let contents = contents.as_array().unwrap();
        assert_eq!(contents.len(), 2);
        assert_eq!(contents.last().unwrap()["role"], "model");
    }

    #[test]
    fn claude_assistant_only_history_maps_to_no_contents() {
        let request: MessagesRequest = serde_json::from_value(json!({
            "model":"claude-sonnet-4-6",
            "messages":[{"role":"assistant", "content":"prefill only"}]
        }))
        .unwrap();
        assert!(
            messages_to_gemini(&request)["contents"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn orphan_tool_results_are_rejected() {
        let request: MessagesRequest = serde_json::from_value(json!({"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"missing","content":"result"}]}]})).unwrap();
        assert!(validate_tool_results(&request).is_err());
    }

    #[test]
    fn claude_imported_tool_ids_match_results_without_normalization_collisions() {
        let request: MessagesRequest = serde_json::from_value(json!({
            "model":"claude-sonnet-4-6", "messages":[
                {"role":"assistant", "content":[
                    {"type":"tool_use", "id":"call_valid", "name":"first", "input":{}},
                    {"type":"tool_use", "id":"call/invalid", "name":"second", "input":{}},
                    {"type":"tool_use", "id":"call?invalid", "name":"third", "input":{}}
                ]},
                {"role":"user", "content":[
                    {"type":"tool_result", "tool_use_id":"call_valid", "content":"one"},
                    {"type":"tool_result", "tool_use_id":"call/invalid", "content":"two"},
                    {"type":"tool_result", "tool_use_id":"call?invalid", "content":"three"}
                ]}
            ]
        }))
        .unwrap();
        let upstream = messages_to_gemini(&request);
        let calls = &upstream["contents"][0]["parts"];
        let results = &upstream["contents"][1]["parts"];
        assert_eq!(calls[0]["functionCall"]["id"], "call_valid");
        assert_ne!(calls[1]["functionCall"]["id"], calls[2]["functionCall"]["id"]);
        for index in 0..3 {
            let id = calls[index]["functionCall"]["id"].as_str().unwrap();
            assert!(!id.is_empty() && id.len() <= 64);
            assert_eq!(results[index]["functionResponse"]["id"], id);
            assert!(calls[index].get("thoughtSignature").is_none());
        }
    }

    #[test]
    fn gemini_imports_foreign_thinking_without_altering_native_or_tool_signatures() {
        use llm_access_support::provider_replay::{self, Source};

        for source in [Source::Grok, Source::Codex, Source::Kiro] {
            let signature = provider_replay::encode(
                source,
                &json!({
                    "type":"reasoning", "id":"rs-foreign", "encrypted_content":"foreign-cipher"
                }),
            )
            .unwrap();
            for text in ["past context", ""] {
                let body: MessagesRequest = serde_json::from_value(json!({
                    "model":"gemini-3.8-flash-tiered", "messages":[
                        {"role":"assistant", "content":[
                            {"type":"thinking", "thinking":text, "signature":signature},
                            {"type":"thinking", "thinking":"native context", "signature":"bmF0aXZl"},
                            {"type":"tool_use", "id":"call-1", "name":"read", "input":{"signature":signature}}
                        ]},
                        {"role":"user", "content":[
                            {"type":"tool_result", "tool_use_id":"call-1", "content":signature},
                            {"type":"text", "text":signature}
                        ]}
                    ]
                })).unwrap();
                let upstream = messages_to_gemini(&body);
                let mut expected = Vec::new();
                if !text.is_empty() {
                    expected.push(json!({"text":text}));
                }
                expected.extend([
                    json!({"text":"native context", "thought":true, "thoughtSignature":"bmF0aXZl"}),
                    json!({"functionCall":{"name":"read", "args":{"signature":signature}}, "thoughtSignature":IMPORTED_HISTORY_SIGNATURE}),
                ]);
                assert_eq!(upstream["contents"][0]["parts"], json!(expected));
                assert_eq!(
                    upstream["contents"][1]["parts"],
                    json!([
                        {"functionResponse":{"name":"read", "response":{"content":signature}}},
                        {"text":signature}
                    ])
                );
            }
        }
    }

    #[test]
    fn claude_keeps_foreign_thinking_as_text_without_replaying_its_signature() {
        let body: MessagesRequest = serde_json::from_value(json!({
            "model":"claude-sonnet-4-6", "messages":[
                {"role":"assistant", "content":[{"type":"thinking", "thinking":"past context", "signature":"foreign-signature"}]},
                {"role":"user", "content":"continue"}
            ]
        })).unwrap();
        let upstream = messages_to_gemini(&body);
        assert_eq!(upstream["contents"][0]["parts"][0], json!({"text":"past context"}));
    }

    #[test]
    fn claude_does_not_replay_opaque_gemini_search_or_signatures() {
        use base64::Engine;
        let signature = call_signature(
            "client_call",
            &json!({
                "functionCall":{"id":"gemini/foreign", "name":"lookup"},
                "thoughtSignature":"gemini-signature"
            }),
        )
        .unwrap();
        let replay = base64::engine::general_purpose::STANDARD.encode(json!({
            "contents":[{"role":"model", "parts":[{"text":"opaque search", "thought":true, "thoughtSignature":"foreign"}]}]
        }).to_string());
        let body: MessagesRequest = serde_json::from_value(json!({
            "model":"claude-sonnet-4-6", "messages":[
                {"role":"assistant", "content":[
                    {"type":"redacted_thinking", "data":format!("ag_search_v1:{replay}")},
                    {"type":"redacted_thinking", "data":signature},
                    {"type":"tool_use", "id":"client_call", "name":"lookup", "input":{}}
                ]},
                {"role":"user", "content":[{"type":"tool_result", "tool_use_id":"client_call", "content":"found"}]}
            ]
        })).unwrap();
        let upstream = messages_to_gemini(&body);
        assert_eq!(upstream["contents"][0]["parts"].as_array().unwrap().len(), 1);
        let call = &upstream["contents"][0]["parts"][0];
        assert!(call.get("thoughtSignature").is_none());
        assert_eq!(call["functionCall"]["name"], "lookup");
        assert_eq!(call["functionCall"]["id"], claude_tool_call_id("gemini/foreign"));
        assert_eq!(
            upstream["contents"][1]["parts"][0]["functionResponse"]["id"],
            call["functionCall"]["id"]
        );
    }

    #[test]
    fn claude_normalizes_tool_schemas_discovered_in_responses_history() {
        use llm_access_managed_protocol::openai::compatibility::{
            OpaqueContextPolicy, ResponsesCompatibility,
        };
        let mut body = json!({
            "model":"claude-sonnet-4-6",
            "input":[
                {"type":"tool_search_call", "execution":"client", "call_id":"search-1", "arguments":"{}"},
                {"type":"tool_search_output", "execution":"client", "call_id":"search-1", "tools":[{
                    "type":"function", "name":"discovered", "parameters":{
                        "type":"object", "$defs":{"value":{"type":"string"}},
                        "properties":{
                            "value":{"$ref":"#/$defs/value"},
                            "target":{"anyOf":[
                                {"type":"object", "properties":{"a":{"type":"string"}}},
                                {"type":"object", "properties":{"b":{"type":"integer"}}}
                            ]}
                        }
                    }
                }]},
                {"role":"user", "content":"use the discovered tool"}
            ]
        });
        ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::PlaintextOnly).unwrap();
        let messages = llm_access_managed_protocol::openai::responses_to_messages(&body).unwrap();
        let upstream = messages_to_gemini(&messages);
        let parameters = &upstream["tools"][0]["functionDeclarations"][0]["parameters"];
        assert_eq!(parameters["defs"]["value"]["type"], "string");
        assert_eq!(parameters["properties"]["value"]["ref"], "#/defs/value");
        assert_eq!(parameters["properties"]["target"]["type"], "object");
        assert_eq!(
            parameters["properties"]["target"]["anyOf"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn grounding_chunks_become_anthropic_web_citations() {
        let bytes = br#"{"candidates":[{"content":{"parts":[{"text":"answer"}]},"groundingMetadata":{"groundingChunks":[{"web":{"uri":"https://example.com","title":"Example"}}]}}],"usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":2}}"#;
        let output = extract_output(bytes);
        assert_eq!(output.citations.len(), 1);
        assert_eq!(output.citations[0]["url"], "https://example.com");
        assert_eq!(output.citations[0]["title"], "Example");
        assert!(
            output.citations[0]["encrypted_index"]
                .as_str()
                .unwrap()
                .starts_with("ag_source_v1:")
        );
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
