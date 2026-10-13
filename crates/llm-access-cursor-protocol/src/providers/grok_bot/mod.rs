//! Grok Bot inference in the existing Cursor gateway binary and policy plane.

mod client;
mod errors;
mod inference_auth;
pub mod models;
pub(crate) mod request;
mod stream;

use async_trait::async_trait;
use axum::{
    Json,
    body::{Body, to_bytes},
    http::StatusCode,
    response::{IntoResponse, Response},
};

use crate::{
    anthropic::{
        error::{json_error, json_error_with_upstream_details},
        schema::MessagesRequest,
    },
    provider::{Provider, RequestContext},
};

pub struct GrokBotProvider {
    base: String,
}

fn best_effort_reasoning(ctx: &RequestContext) -> bool {
    ctx.managed_context
        .as_ref()
        .filter(|managed| {
            !matches!(
                managed.request_metadata.key_reasoning_mode,
                llm_access_core::store::KeyReasoningMode::Force
                    | llm_access_core::store::KeyReasoningMode::Cap
            )
        })
        .and_then(|managed| managed.requested_model())
        == Some(crate::registry::GROK_POOL_AUTO)
}

/// Official stable desktop bundle used to verify the Bot wire contract.
pub const CLIENT_VERSION: &str = "0.70.2";

pub(crate) fn request_checksum(access_token: &str) -> String {
    inference_auth::current_checksum(&crate::providers::cursor::auth::cursor_account_digest(
        access_token,
    ))
}

/// Check the official renewal exchange and ensure its subject matches the
/// managed OAuth identity before saving the separate box credential.
pub async fn validate_inference_credential(
    credential: &llm_access_core::store::ManagedAccountCredential,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        credential.upstream_provider == llm_access_core::store::ManagedAccountProvider::GrokBot,
        "Grok Bot credential required"
    );
    client::Client::new(
        &GrokBotProvider::default().base,
        crate::managed_auth::decode_admin_credential(credential)?,
    )?
    .check_inference_credential()
    .await
}

impl Default for GrokBotProvider {
    fn default() -> Self {
        Self {
            base: std::env::var("GROK_BOT_BASE_URL")
                .unwrap_or_else(|_| crate::config::cursor_auth_base_url()),
        }
    }
}

#[async_trait]
impl Provider for GrokBotProvider {
    fn error_policy(&self) -> llm_access_managed_protocol::error_policy::ErrorPolicy {
        llm_access_managed_protocol::error_policy::ErrorPolicy(
            crate::retry::classify_proxy_error_status,
        )
    }
    fn name(&self) -> &'static str {
        "grok_bot"
    }
    fn supported_models(&self) -> Vec<String> {
        models::SUPPORTED_MODELS
            .iter()
            .map(|id| format!("grok-bot:{id}"))
            .collect()
    }

    async fn handle_messages(&self, body: MessagesRequest, ctx: RequestContext) -> Response {
        let model = models::resolve_model(body.model.as_deref().unwrap_or(models::DEFAULT_MODEL))
            .to_owned();
        let request = match request::prepare(&body, &model, best_effort_reasoning(&ctx)) {
            Ok(request) => request,
            Err(error) => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    error.to_string(),
                );
            },
        };
        if let Some(monitor) = &ctx.monitor {
            monitor.model_resolved(&ctx.req_id, &model);
            monitor.usage_provenance_updated(&ctx.req_id, Default::default());
            monitor.provider_request_adapted(&ctx.req_id, "grok_bot", request.diagnostics.clone());
        }
        let client = match client::open(&self.base, &ctx).await {
            Ok(opened) => opened,
            Err(error) => {
                let status = error
                    .downcast_ref::<client::UpstreamStatus>()
                    .and_then(|e| StatusCode::from_u16(e.status).ok())
                    .unwrap_or(StatusCode::BAD_GATEWAY);
                let raw = error.to_string();
                let mut response = json_error_with_upstream_details(
                    status,
                    crate::retry::anthropic_error_kind_for_status(status.as_u16(), &raw),
                    crate::providers::public_upstream_error_message(status, &raw),
                    raw,
                );
                if let Some(retry) = error
                    .downcast_ref::<client::UpstreamStatus>()
                    .and_then(|e| e.retry_after.as_ref())
                {
                    response
                        .headers_mut()
                        .insert(http::header::RETRY_AFTER, retry.clone());
                }
                return response;
            },
        };
        let encoder = crate::providers::cursor::sse::CursorSseEncoder::new(
            format!("msg_{}", uuid::Uuid::new_v4().simple()),
            &model,
        );
        let usage = encoder.usage_handle();
        let (tx, rx) = tokio::sync::mpsc::channel::<stream::Output>(8);
        let (completed, outcome) = tokio::sync::oneshot::channel();
        let (ready, accepted) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let monitor = ctx.monitor.clone();
            let request_id = ctx.req_id.clone();
            let result = stream::run(client, request, encoder, ctx, tx.clone(), ready).await;
            let result = result.map_err(|error| {
                let message = error.to_string();
                let status = error
                    .downcast_ref::<crate::providers::cursor::connect::ConnectEndError>()
                    .map(|e| e.status)
                    .or_else(|| {
                        error
                            .downcast_ref::<client::UpstreamStatus>()
                            .map(|e| e.status)
                    })
                    .unwrap_or(502);
                (
                    status,
                    message,
                    error
                        .downcast_ref::<client::UpstreamStatus>()
                        .and_then(|e| e.retry_after.clone()),
                )
            });
            if let Err((status, message, _)) = &result {
                if let Some(monitor) = &monitor {
                    monitor.provider_attempt_failed(&request_id, Some(*status), message);
                }
                let kind = crate::retry::anthropic_error_kind_for_status(*status, message);
                let bytes = crate::providers::grok::translate::stream::stream_error_with_details(
                    kind, message,
                );
                let _ = tx.send(Ok(bytes.into())).await;
            }
            // An HTTP body error can discard the queued SSE error before it is
            // flushed. Finish the stream normally and retain the typed failure
            // separately for buffered Messages and Responses callers.
            let _ = completed.send(result);
        });
        let was_accepted = accepted.await.is_ok();
        let chunks = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|chunk| (chunk, rx))
        });
        let mut response = (
            [("content-type", "text/event-stream"), ("cache-control", "no-cache")],
            Body::from_stream(chunks),
        )
            .into_response();
        response.extensions_mut().insert(usage.clone());
        if body.stream && was_accepted {
            return response;
        }
        let collected = to_bytes(response.into_body(), 64 * 1024 * 1024).await;
        match outcome.await {
            Ok(Err((status, message, retry_after))) => {
                let status = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
                let mut response = json_error_with_upstream_details(
                    status,
                    crate::retry::anthropic_error_kind_for_status(status.as_u16(), &message),
                    crate::providers::public_upstream_error_message(status, &message),
                    message,
                );
                if let Some(value) = retry_after {
                    response
                        .headers_mut()
                        .insert(http::header::RETRY_AFTER, value);
                }
                return response;
            },
            Err(_) => {
                return json_error(
                    StatusCode::BAD_GATEWAY,
                    "api_error",
                    "Grok Bot stream task ended unexpectedly",
                );
            },
            Ok(Ok(())) => {},
        }
        match collected {
            Ok(bytes) => match crate::anthropic::accumulate::message_from_sse(&bytes) {
                Ok(value) => {
                    let mut response = Json(value).into_response();
                    response.extensions_mut().insert(usage);
                    response
                },
                Err(error) => json_error(StatusCode::BAD_GATEWAY, "api_error", error.to_string()),
            },
            Err(_) => json_error(StatusCode::BAD_GATEWAY, "api_error", "Grok Bot stream failed"),
        }
    }

    async fn handle_responses(
        &self,
        body: serde_json::Value,
        model: String,
        ctx: RequestContext,
        _headers: http::HeaderMap,
    ) -> Response {
        let mut messages = match request::from_responses(&body, &model, best_effort_reasoning(&ctx))
        {
            Ok(messages) => messages,
            Err(error) => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    error.to_string(),
                );
            },
        };
        let functions = crate::openai::request::prepare_client_functions(
            &mut messages,
            body.get("tool_choice"),
        );
        crate::server::responses::wrap_anthropic_as_responses_with_functions(
            self.handle_messages(messages, ctx).await,
            &model,
            functions,
        )
        .await
    }

    async fn handle_count_tokens(&self, body: MessagesRequest, _ctx: RequestContext) -> Response {
        // The agent API has no authoritative token-count endpoint. Match
        // the existing local estimate surface without billing the estimate.
        let count = serde_json::to_vec(&body)
            .map(|bytes| bytes.len().div_ceil(4))
            .unwrap_or(0);
        Json(serde_json::json!({"input_tokens":count})).into_response()
    }
}

#[cfg(test)]
mod tests;
