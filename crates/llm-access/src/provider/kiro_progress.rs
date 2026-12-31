//! Content progress is distinct from HTTP headers, SSE framing and keep-alives.
//! Keep counters in memory; merge into diagnostics once when recording usage.

use llm_access_kiro::{anthropic::stream::SseEvent, wire::Event};
use serde::Serialize;
use serde_json::Value;

use super::ProviderUsageMetadata;

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum ContentKind {
    Thinking,
    Text,
    Tool,
    ToolInput,
}

#[derive(Debug, Clone, Default, Serialize)]
pub(super) struct ContentProgress {
    first_content_ms: Option<i64>,
    first_thinking_ms: Option<i64>,
    first_text_ms: Option<i64>,
    first_tool_ms: Option<i64>,
    first_tool_input_ms: Option<i64>,
    last_content_ms: Option<i64>,
    last_content_kind: Option<ContentKind>,
    max_content_gap_ms: i64,
    max_content_gap_after: Option<ContentKind>,
}

impl ContentProgress {
    fn observe(&mut self, kind: ContentKind, elapsed_ms: i64) {
        self.first_content_ms.get_or_insert(elapsed_ms);
        match kind {
            ContentKind::Thinking => self.first_thinking_ms.get_or_insert(elapsed_ms),
            ContentKind::Text => self.first_text_ms.get_or_insert(elapsed_ms),
            ContentKind::Tool => self.first_tool_ms.get_or_insert(elapsed_ms),
            ContentKind::ToolInput => {
                self.first_tool_ms.get_or_insert(elapsed_ms);
                self.first_tool_input_ms.get_or_insert(elapsed_ms)
            },
        };
        if let Some(last) = self.last_content_ms {
            let gap = elapsed_ms.saturating_sub(last);
            if gap > self.max_content_gap_ms {
                self.max_content_gap_ms = gap;
                self.max_content_gap_after = self.last_content_kind;
            }
        }
        self.last_content_ms = Some(elapsed_ms);
        self.last_content_kind = Some(kind);
    }

    fn snapshot(&self, elapsed_ms: i64) -> Value {
        let mut value = serde_json::to_value(self).expect("content progress is serializable");
        value["trailing_wait_ms"] = self
            .last_content_ms
            .map(|last| elapsed_ms.saturating_sub(last))
            .into();
        value
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct KiroStreamProgress {
    upstream: ContentProgress,
    downstream: ContentProgress,
}

impl ProviderUsageMetadata {
    pub(super) fn observe_kiro_content(&mut self, event: &Event) {
        let elapsed = self.elapsed_ms();
        let progress = self
            .kiro_stream_progress
            .get_or_insert_with(Default::default);
        let kind = match event {
            Event::AssistantResponse(value) if !value.content.is_empty() => ContentKind::Text,
            Event::ReasoningContent(value)
                if value.text.as_deref().is_some_and(|text| !text.is_empty()) =>
            {
                ContentKind::Thinking
            },
            Event::PendingTool {
                arguments: true,
            } => ContentKind::ToolInput,
            Event::PendingTool {
                arguments: false,
            } => ContentKind::Tool,
            Event::ToolUse(value) if !value.input.is_empty() => ContentKind::ToolInput,
            Event::ToolUse(value) if !value.name.is_empty() => ContentKind::Tool,
            _ => return,
        };
        progress.upstream.observe(kind, elapsed);
    }

    pub(super) fn observe_kiro_sse_content(&mut self, event: &SseEvent) {
        let elapsed = self.elapsed_ms();
        let kind = if event.event == "content_block_delta" {
            let delta = &event.data["delta"];
            let (kind, field) = match delta["type"].as_str() {
                Some("thinking_delta") => (ContentKind::Thinking, "thinking"),
                Some("text_delta") => (ContentKind::Text, "text"),
                Some("input_json_delta") => (ContentKind::ToolInput, "partial_json"),
                _ => return,
            };
            if !delta[field]
                .as_str()
                .is_some_and(|text| !text.trim().is_empty())
            {
                return;
            }
            kind
        } else if event.event == "content_block_start"
            && event.data["content_block"]["type"] == "tool_use"
        {
            ContentKind::Tool
        } else {
            return;
        };
        self.kiro_stream_progress
            .get_or_insert_with(Default::default)
            .downstream
            .observe(kind, elapsed);
    }

    pub(super) fn kiro_progress_diagnostics_json(&self) -> Option<String> {
        let Some(progress) = &self.kiro_stream_progress else {
            return self.protocol_diagnostics();
        };
        let mut diagnostics = self
            .routing_diagnostics_json
            .as_deref()
            .and_then(|text| serde_json::from_str::<Value>(text).ok())
            .and_then(|value| value.as_object().cloned())
            .unwrap_or_default();
        let elapsed = self.stream_finish_ms.unwrap_or_else(|| self.elapsed_ms());
        diagnostics.insert(
            "kiro_stream_progress".into(),
            serde_json::json!({
                "upstream": progress.upstream.snapshot(elapsed),
                "downstream": progress.downstream.snapshot(elapsed),
            }),
        );
        let mut value = Value::Object(diagnostics);
        self.protocol_trace.append_to(&mut value);
        Some(value.to_string())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn progress_distinguishes_reasoning_tool_start_and_buffered_parameters() {
        let mut progress = ContentProgress::default();
        progress.observe(ContentKind::Thinking, 8_000);
        progress.observe(ContentKind::Thinking, 35_000);
        progress.observe(ContentKind::Tool, 40_000);
        progress.observe(ContentKind::ToolInput, 126_000);
        progress.observe(ContentKind::ToolInput, 126_100);
        let snapshot = progress.snapshot(130_000);
        assert_eq!(snapshot["first_content_ms"], 8_000);
        assert_eq!(snapshot["first_text_ms"], Value::Null);
        assert_eq!(snapshot["first_tool_ms"], 40_000);
        assert_eq!(snapshot["first_tool_input_ms"], 126_000);
        assert_eq!(snapshot["max_content_gap_ms"], 86_000);
        assert_eq!(snapshot["max_content_gap_after"], "tool");
        assert_eq!(snapshot["trailing_wait_ms"], 3_900);
    }

    #[test]
    fn framing_signatures_and_heartbeat_do_not_count_as_visible_content() {
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/messages");
        meta.observe_keepalive_write(14);
        for data in [
            json!({"type":"message_start"}),
            json!({"type":"content_block_start","content_block":{"type":"thinking"}}),
            json!({"type":"content_block_delta","delta":{"type":"signature_delta","signature":"sig"}}),
            json!({"type":"content_block_delta","delta":{"type":"text_delta","text":" "}}),
        ] {
            let event = SseEvent::new(
                data["type"].as_str().expect("valid regression fixture"),
                data.clone(),
            );
            meta.observe_stream_write(event.to_sse_string().len(), Some(&event.event));
            meta.observe_kiro_sse_content(&event);
        }
        assert!(meta.first_sse_write_ms.is_some());
        assert!(meta.kiro_stream_progress.is_none());
        meta.routing_diagnostics_json = Some(json!({"existing":true}).to_string());
        meta.observe_kiro_sse_content(&SseEvent::new(
            "content_block_delta",
            json!({
                "delta":{"type":"thinking_delta","thinking":"Working"}
            }),
        ));
        let snapshot: Value = serde_json::from_str(
            &meta
                .kiro_progress_diagnostics_json()
                .expect("valid regression fixture"),
        )
        .expect("valid regression fixture");
        assert_eq!(snapshot["existing"], true);
        assert!(snapshot["kiro_stream_progress"]["downstream"]["first_thinking_ms"].is_number());
        assert!(snapshot["kiro_stream_progress"]["downstream"]["first_text_ms"].is_null());
    }
}
