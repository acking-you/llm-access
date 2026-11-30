//! Shared output and accounting for gateway-executed tools across model turns.
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};

use async_trait::async_trait;
use axum::http::StatusCode;
use llm_access_core::{
    store::{
        AnthropicUpstreamChannelUsageDelta, AuthenticatedKey, CodexSessionSnapshot, ControlStore,
    },
    usage::UsageEvent,
};
use llm_access_kiro::anthropic::stream::SseEvent;
use serde_json::{json, Value};
use tokio::sync::oneshot;

pub(super) struct UsageCollector {
    inner: Arc<dyn ControlStore>,
    state: Mutex<(UsageEvent, usize)>,
}

#[async_trait]
impl ControlStore for UsageCollector {
    async fn resolve_codex_identity_aliases(
        &self,
        proposed: &[llm_access_core::store::CodexIdentityAlias],
    ) -> anyhow::Result<Vec<llm_access_core::store::CodexIdentityAlias>> {
        self.inner.resolve_codex_identity_aliases(proposed).await
    }
    async fn load_codex_session_snapshots(&self) -> anyhow::Result<Vec<CodexSessionSnapshot>> {
        self.inner.load_codex_session_snapshots().await
    }
    async fn save_codex_session_snapshots(
        &self,
        snapshots: &[CodexSessionSnapshot],
    ) -> anyhow::Result<()> {
        self.inner.save_codex_session_snapshots(snapshots).await
    }
    async fn authenticate_bearer_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        self.inner.authenticate_bearer_secret(secret).await
    }
    async fn record_codex_image_key_usage(
        &self,
        key: &str,
        tokens: Option<u64>,
        at: i64,
    ) -> anyhow::Result<()> {
        self.inner
            .record_codex_image_key_usage(key, tokens, at)
            .await
    }
    async fn record_anthropic_upstream_channel_usage(
        &self,
        channel: &str,
        delta: AnthropicUpstreamChannelUsageDelta,
    ) -> anyhow::Result<()> {
        self.inner
            .record_anthropic_upstream_channel_usage(channel, delta)
            .await
    }
    async fn apply_usage_rollup(&self, event: &UsageEvent) -> anyhow::Result<()> {
        self.apply_usage_rollup_owned(event.clone()).await
    }
    async fn apply_usage_rollup_owned(&self, mut event: UsageEvent) -> anyhow::Result<()> {
        let mut state = self.state.lock().expect("hosted usage lock");
        if state.1 > 0 {
            let previous = &state.0;
            if [&event, previous].iter().any(|event| {
                event
                    .routing_diagnostics_json
                    .as_deref()
                    .is_some_and(|raw| raw.contains("\"request_accounting\""))
            }) {
                let mut batch = llm_access_core::store::UsageRollupBatch::from_usage_events(
                    event.event_id.clone(),
                    None,
                    event.created_at_ms,
                    &[previous.clone(), event.clone()],
                )?;
                let mut diagnostics: Value = event
                    .routing_diagnostics_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str(raw).ok())
                    .unwrap_or_else(|| json!({}));
                diagnostics["request_accounting"] =
                    serde_json::to_value(llm_access_core::store::RequestUsageAccounting {
                        key: batch.deltas.pop().expect("source key"),
                        accounts: batch.account_model_deltas,
                    })?;
                event.routing_diagnostics_json = Some(diagnostics.to_string());
            }
            event.input_uncached_tokens = event
                .input_uncached_tokens
                .saturating_add(previous.input_uncached_tokens);
            event.input_cached_tokens = event
                .input_cached_tokens
                .saturating_add(previous.input_cached_tokens);
            event.output_tokens = event.output_tokens.saturating_add(previous.output_tokens);
            event.billable_tokens = event
                .billable_tokens
                .saturating_add(previous.billable_tokens);
            let credits =
                |value: &Option<String>| value.as_ref().and_then(|value| value.parse::<f64>().ok());
            event.credit_usage =
                match (credits(&previous.credit_usage), credits(&event.credit_usage)) {
                    (Some(a), Some(b)) => Some((a + b).to_string()),
                    (Some(a), None) | (None, Some(a)) => Some(a.to_string()),
                    _ => None,
                };
            event.usage_missing |= previous.usage_missing;
            event.credit_usage_missing |= previous.credit_usage_missing;
        }
        state.0 = event;
        state.1 += 1;
        Ok(())
    }
}

pub(super) struct UsageGuard {
    pub collector: Arc<UsageCollector>,
    started: Instant,
    initial_elapsed_ms: i64,
    committed: bool,
    pending_turn: Option<oneshot::Receiver<()>>,
    pub searches: usize,
    pub streaming: bool,
}
impl UsageGuard {
    pub fn new(inner: Arc<dyn ControlStore>, base: UsageEvent) -> Self {
        let initial_elapsed_ms = base.timing.latency_ms.unwrap_or(0);
        Self {
            collector: Arc::new(UsageCollector {
                inner,
                state: Mutex::new((base, 0)),
            }),
            started: Instant::now(),
            initial_elapsed_ms,
            committed: false,
            pending_turn: None,
            searches: 0,
            streaming: false,
        }
    }
    pub fn observe_upstream(&self, meta: &super::ProviderUsageMetadata) {
        let mut state = self.collector.state.lock().expect("hosted usage lock");
        state.0.upstream_request.clone_from(&meta.upstream_request);
        state.0.retry.clone_from(&meta.retry);
    }

    pub fn track_streaming_turn(&mut self) -> oneshot::Sender<()> {
        let (recorded, pending) = oneshot::channel();
        self.pending_turn = Some(pending);
        recorded
    }

    fn commit(
        &mut self,
        status: StatusCode,
        error: Option<(&str, &str)>,
    ) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        self.committed = true;
        let collector = self.collector.clone();
        let pending_turn = self.pending_turn.take();
        let searches = self.searches;
        let streaming = self.streaming;
        let error = error.map(|(class, message)| (class.to_owned(), message.to_owned()));
        let elapsed_ms = self
            .initial_elapsed_ms
            .saturating_add(self.started.elapsed().as_millis().min(i64::MAX as u128) as i64);
        tokio::spawn(async move {
            // On disconnect the native turn records partial usage from Drop.
            // Snapshot the aggregate after that record has reached the collector.
            if let Some(recorded) = pending_turn {
                let _ = recorded.await;
            }
            let (mut event, rounds) = collector.state.lock().expect("hosted usage lock").clone();
            event.status_code = i64::from(status.as_u16());
            // MCP returns no credit meter. Retain known model credits without
            // claiming they cover the independently executed searches.
            event.credit_usage_missing |= searches > 0;
            event.timing.latency_ms = Some(elapsed_ms);
            event.timing.stream_finish_ms = event.timing.latency_ms;
            if streaming {
                let turn_closed = status.is_success()
                    || error
                        .as_ref()
                        .is_some_and(|(class, _)| class == "kiro_upstream_refusal");
                event.stream.stream_completed_cleanly = Some(turn_closed);
                event.stream.downstream_disconnect = Some(false);
                event.stream.final_event_type =
                    Some(if turn_closed { "message_stop" } else { "error" }.into());
            }
            if let Some((class, message)) = error {
                event.error_class = Some(class);
                event.error_message = Some(message);
            }
            if !status.is_success() && event.error_message.is_none() {
                event.error_class = Some("hosted_tool_execution_failed".into());
                event.error_message =
                    Some(format!("Hosted tool execution failed with HTTP {status}"));
            }
            if status.as_u16() == 499 {
                event.usage_missing = true;
                event.stream.downstream_disconnect = Some(true);
                event.stream.stream_completed_cleanly = Some(false);
            }
            let mut diagnostics = event
                .routing_diagnostics_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .filter(Value::is_object)
                .unwrap_or_else(|| json!({}));
            diagnostics["hosted_tools"] =
                json!({"model_turns":rounds,"web_search_requests":searches});
            event.routing_diagnostics_json = Some(diagnostics.to_string());
            let result = collector.inner.apply_usage_rollup_owned(event).await;
            if let Err(error) = &result {
                tracing::error!(%error, "failed to persist hosted-tool usage");
            }
            result
        })
    }
    pub async fn finish(
        &mut self,
        status: StatusCode,
        error: Option<(&str, &str)>,
    ) -> anyhow::Result<()> {
        self.commit(status, error).await?
    }
}
impl Drop for UsageGuard {
    fn drop(&mut self) {
        if !self.committed {
            self.commit(
                StatusCode::from_u16(499).expect("status"),
                Some((
                    "downstream_disconnected",
                    "Client disconnected during hosted tool execution",
                )),
            );
        }
    }
}

pub(super) fn tool_block_events(index: usize, mut start: Value) -> Vec<SseEvent> {
    let input = start
        .get_mut("input")
        .map(|input| std::mem::replace(input, json!({})).to_string());
    let mut events = vec![SseEvent::new(
        "content_block_start",
        json!({"type":"content_block_start","index":index,"content_block":start}),
    )];
    if let Some(input) = input {
        events.push(SseEvent::new(
            "content_block_delta",
            json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":input}}),
        ));
    }
    events.push(SseEvent::new(
        "content_block_stop",
        json!({"type":"content_block_stop","index":index}),
    ));
    events
}

pub(super) fn add_usage(total: &mut Value, usage: &Value) {
    for field in
        ["input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens"]
    {
        let value = total[field]
            .as_u64()
            .unwrap_or(0)
            .saturating_add(usage[field].as_u64().unwrap_or(0));
        total[field] = json!(value);
    }
}
