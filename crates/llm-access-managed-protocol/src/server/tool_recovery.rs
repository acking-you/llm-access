//! Bounded, isolated regeneration of an unexecuted custom-tool call.
//! The original stream and its call IDs survive; correction text is internal.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use http::HeaderMap;
use serde_json::{Value, json};

use super::dispatch::{RecoverySelection, RecoveryTarget};
use crate::{
    monitor::{CompletedRequest, EndpointKind, MonitorHandle, OpenAiResponsesUsageTracker},
    openai::compatibility::recovery::CustomToolRecovery,
};

const MAX_RECOVERIES: usize = 2;
const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

/// Also records partial/unknown usage if the client disconnects during repair.
/// The nested inference has no durable event of its own.
struct RecoveryAttempt {
    monitor: MonitorHandle,
    completions: tokio::sync::mpsc::Receiver<CompletedRequest>,
    id: String,
    parent: Option<MonitorHandle>,
    parent_id: String,
}

impl Drop for RecoveryAttempt {
    fn drop(&mut self) {
        self.monitor
            .request_abandoned(&self.id, "custom-tool correction cancelled");
        if let Ok(attempt) = self.completions.try_recv()
            && let Some(parent) = &self.parent
        {
            parent.tool_recovery_finished(&self.parent_id, attempt);
        }
    }
}

pub(super) struct ToolRecovery {
    target: RecoveryTarget,
    original: Value,
    headers: HeaderMap,
    attempts: usize,
    usage: Vec<Value>,
}

impl ToolRecovery {
    pub(super) fn new(target: RecoveryTarget, original: Value, headers: HeaderMap) -> Self {
        Self {
            target,
            original,
            headers,
            attempts: 0,
            usage: Vec::new(),
        }
    }
}

#[async_trait::async_trait]
impl CustomToolRecovery for ToolRecovery {
    async fn regenerate(&mut self, call: &Value, visible: &[Value], error: &str) -> Result<String> {
        if self.attempts == MAX_RECOVERIES {
            bail!("custom-tool correction budget exhausted: {error}");
        }
        let name = call["name"].as_str().context("custom call has no name")?;
        let tool = self.original["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|tool| tool["type"] == "function" && tool["name"] == name)
            .context("custom call has no declared function schema")?
            .clone();
        let mut body = self.original.clone();
        let root = body
            .as_object_mut()
            .context("correction request is not an object")?;
        if root
            .get("previous_response_id")
            .is_some_and(|value| !value.is_null())
            || root
                .get("conversation")
                .is_some_and(|value| !value.is_null())
        {
            bail!("custom-tool correction requires explicit conversation history");
        }
        let mut input = match root.remove("input") {
            Some(Value::Array(items)) => items,
            Some(Value::String(text)) => vec![json!({"role":"user", "content":text})],
            _ => Vec::new(),
        };
        input.extend(
            visible
                .iter()
                .filter(|item| item["type"] == "message")
                .cloned(),
        );
        input.push(json!({"role":"user", "content":format!(
            "Tool validation feedback: the following generated call was rejected BEFORE execution: {}. \
             Validation error: {error}. Regenerate only this tool call using its declared schema. \
             Put the exact raw tool text in the string field `input`. Do not repeat earlier output \
             or invoke any other tool. The tool has not run.",
            json!({"name":name, "arguments":call.get("arguments")})
        )}));
        self.attempts += 1;
        self.usage.push(Value::Null);
        let correction_id = format!("tool-correction-{}", uuid::Uuid::new_v4());
        root.insert("input".into(), Value::Array(input));
        root.insert("tools".into(), json!([tool]));
        root.insert("tool_choice".into(), json!({"type":"function", "name":name}));
        root.insert("parallel_tool_calls".into(), json!(false));
        root.insert("stream".into(), json!(false));
        root.insert("store".into(), json!(false));
        root.insert("prompt_cache_key".into(), json!(&correction_id));
        root.remove("client_metadata");
        let RecoverySelection {
            provider,
            model,
            mut context,
        } = self.target.snapshot();
        root.insert("model".into(), json!(&model));
        let parent = context.monitor.take();
        let parent_id = context.req_id.clone();
        let (monitor, completions) = MonitorHandle::with_completion_channel();
        monitor.request_started(
            monitor
                .reserve_completion()
                .await
                .context("reserve correction usage")?,
            &correction_id,
            Some(correction_id.clone()),
            EndpointKind::Responses,
        );
        monitor.provider_selected(&correction_id, provider.name(), &model, None);
        let _attempt = RecoveryAttempt {
            monitor: monitor.clone(),
            completions,
            id: correction_id.clone(),
            parent,
            parent_id,
        };
        context.req_id = correction_id.clone();
        context.session_id = Some(correction_id.clone());
        context.client_request_id = Some(correction_id.clone());
        context.stainless_helper = None;
        context.claude_code = Default::default();
        context.monitor = Some(monitor.clone());
        // Retain the already-authorized account/key leases. A fresh session
        // prevents interference with the original turn's pending tools.
        let mut headers = self.headers.clone();
        for name in [
            "x-grok-conv-id",
            "x-grok-req-id",
            "x-grok-session-id",
            "x-session-id",
            "anthropic-session-id",
            "x-claude-code-session-id",
            "x-claude-code-agent-id",
            "x-claude-code-parent-agent-id",
            "x-stainless-helper",
            "x-grok-turn-idx",
            "x-grok-doom-loop-check",
            "x-compaction-at",
            "x-compactions-remaining",
        ] {
            headers.remove(name);
        }
        let result = tokio::time::timeout(Duration::from_secs(60), async {
            let response = provider
                .handle_responses(body, model, context, headers)
                .await;
            let status = response.status();
            let stream = response
                .headers()
                .get(http::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.contains("text/event-stream"));
            let bytes = axum::body::to_bytes(response.into_body(), MAX_RESPONSE_BYTES).await?;
            let mut observer = OpenAiResponsesUsageTracker::default();
            // Providers own token provenance, including Cursor's cache-write
            // bucket. Only retain the raw wire usage here; reparsing the public
            // totals must not overwrite those more precise provider counters.
            observer.push(&bytes);
            if let Some(details) = observer.provider_usage_details() {
                monitor.provider_usage_details_updated(&correction_id, details);
            }
            let value = if stream {
                let mut decoder = llm_access_support::sse::SseDecoder::new(MAX_RESPONSE_BYTES);
                let mut terminal = None;
                for frame in decoder.push(&bytes)? {
                    if frame.data == "[DONE]" {
                        continue;
                    }
                    let event: Value = serde_json::from_str(&frame.data)?;
                    if matches!(event["type"].as_str(), Some("response.failed" | "error")) {
                        bail!("provider rejected custom-tool correction");
                    }
                    if event["type"] == "response.completed" {
                        terminal = Some(event["response"].clone());
                    }
                }
                decoder.finish()?;
                terminal.context("correction stream has no completed response")?
            } else {
                serde_json::from_slice::<Value>(&bytes)?
            };
            *self.usage.last_mut().expect("started attempt") =
                value.get("usage").cloned().unwrap_or(Value::Null);
            if !status.is_success()
                || value["status"] == "failed"
                || value["status"] == "incomplete"
            {
                bail!("custom-tool correction failed with status {status}");
            }
            let calls: Vec<_> = value["output"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|item| item["type"] == "function_call")
                .collect();
            if calls.len() != 1 || calls[0]["name"] != name {
                bail!("correction must return exactly the requested function");
            }
            Ok::<_, anyhow::Error>(
                calls[0]["arguments"]
                    .as_str()
                    .context("correction arguments must be a string")?
                    .to_string(),
            )
        })
        .await;
        let result = result
            .context("custom-tool correction timed out")
            .and_then(|result| result);
        if result.is_ok() {
            monitor.request_completed(&correction_id, 200, None, None);
        } else {
            monitor.request_failed(&correction_id, Some(502), "custom-tool correction failed");
        }
        result
    }

    fn usage(&self) -> &[Value] {
        &self.usage
    }
}

#[cfg(test)]
mod tests;
