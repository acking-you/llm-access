//! Buffered Cursor event translation and XML tool-call recovery.
//!
//! A buffered fallback response ends at the first downstream `tool_use`.
//! Claude Code returns that result in a new Messages request, and the provider
//! starts a fresh Cursor turn from the complete Anthropic history. There is no
//! cross-request bridge state on this path; native live-tool continuations use
//! [`super::exec_results`] and the live-run registry instead.

use std::collections::BTreeSet;

use crate::{
    anthropic::schema::MessagesRequest,
    providers::cursor::{
        native_tools::adapt_tool_input_for_client,
        request::{hosted_web_tool_kind, is_model_visible_tool_definition},
        response::CursorStreamEvent,
        sse::CursorSseFramer,
        tool_catalog::resolve_advertised_name,
        tool_use_xml::{CursorToolUseXmlParser, RecoveredCursorEvent},
    },
};

// ---------------------------------------------------------------------------
// Tool detection helpers
// ---------------------------------------------------------------------------

/// Extract advertised tool names from a MessagesRequest.
pub fn advertised_tool_names(body: &MessagesRequest) -> Option<BTreeSet<String>> {
    let tools = body.extra.get("tools")?.as_array()?;
    let names: BTreeSet<String> = tools
        .iter()
        .filter(|tool| is_model_visible_tool_definition(tool))
        .filter(|tool| hosted_web_tool_kind(tool).is_none())
        .filter_map(|t| t.get("name").and_then(|n| n.as_str()))
        .map(|n| n.to_string())
        .collect();
    // `tools` absent and `tools: []` have different meanings at the protocol
    // boundary. An explicit empty catalog must suppress native Cursor tool
    // emission; returning `None` here makes the live path interpret it as an
    // unfiltered legacy request and can inject synthetic tool_use blocks into
    // a plain chat response.
    Some(names)
}

/// Whether the request can use the Cursor native / XML tool bridge.
///
/// Full Claude Code agent mode: streaming + session id + any advertised tools.
pub fn can_bridge_cursor_native_tools(body: &MessagesRequest, session_id: Option<&str>) -> bool {
    if !body.stream || !session_id.is_some_and(|id| !id.is_empty()) {
        return false;
    }
    advertised_tool_names(body).is_some_and(|n| !n.is_empty())
}

// ---------------------------------------------------------------------------
// Result helpers
// ---------------------------------------------------------------------------

/// Render the content of a `tool_result` block into a string.
pub fn render_tool_result_content(result: &serde_json::Value) -> String {
    let Some(content) = result.get("content") else {
        // Structured tool implementations occasionally put their payload in
        // `structured_output`/`data` instead of Anthropic's content field.
        // Preserve it for Cursor rather than silently acknowledging an empty
        // result, which makes the model repeat the same tool call.
        return result
            .get("structured_output")
            .or_else(|| result.get("data"))
            .and_then(|value| serde_json::to_string(value).ok())
            .unwrap_or_default();
    };
    match content {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Array(blocks) => blocks
            .iter()
            .map(render_tool_result_block)
            .filter(|text| !text.is_empty())
            .collect::<Vec<_>>()
            .join("\n"),
        serde_json::Value::Object(_) => render_tool_result_block(content),
        serde_json::Value::Null => String::new(),
        scalar => serde_json::to_string(scalar).unwrap_or_default(),
    }
}

fn render_tool_result_block(block: &serde_json::Value) -> String {
    if let serde_json::Value::String(text) = block {
        return text.clone();
    }
    match block.get("type").and_then(|value| value.as_str()) {
        Some("text") => block
            .get("text")
            .and_then(|text| text.as_str())
            .unwrap_or("")
            .to_string(),
        Some("image") | Some("input_image") => "[image result omitted]".to_string(),
        Some("thinking") => block
            .get("thinking")
            .and_then(|text| text.as_str())
            .unwrap_or("")
            .to_string(),
        _ => serde_json::to_string(block).unwrap_or_default(),
    }
}

/// Whether a `tool_result` block indicates an error.
pub fn tool_result_is_error(result: &serde_json::Value) -> bool {
    result
        .get("is_error")
        .and_then(|e| e.as_bool())
        .unwrap_or(false)
}

// ---------------------------------------------------------------------------
// Buffered bridge
// ---------------------------------------------------------------------------

/// Translate a buffered Cursor response into Anthropic SSE.
///
/// The fallback is intentionally stateless. Once a downstream tool call is
/// emitted, Claude Code sends its result in a new Messages request and that
/// request opens a fresh Cursor turn from complete history.
pub fn start_cursor_tool_bridge(
    message_id: &str,
    model: &str,
    events: &[CursorStreamEvent],
    allowed_tool_names: Option<BTreeSet<String>>,
    id_factory: Box<dyn FnMut() -> String + Send>,
) -> Vec<u8> {
    start_cursor_tool_bridge_with_usage(
        message_id,
        model,
        events,
        allowed_tool_names,
        id_factory,
        0.into(),
    )
}

pub fn start_cursor_tool_bridge_with_usage(
    message_id: &str,
    model: &str,
    events: &[CursorStreamEvent],
    allowed_tool_names: Option<BTreeSet<String>>,
    id_factory: Box<dyn FnMut() -> String + Send>,
    estimate: super::usage::CursorUsageEstimate,
) -> Vec<u8> {
    let mut sse = Vec::new();
    let mut framer = CursorSseFramer::new(&mut sse, message_id, model);
    framer.seed_usage_estimate(estimate);
    // The buffered response is already complete; retain its terminal usage
    // before the first tool pause finalizes the downstream message.
    let usage = super::usage::from_events(events, estimate);
    framer.replace_usage(usage);
    let mut xml_parser =
        CursorToolUseXmlParser::new_with_id_factory(allowed_tool_names.clone(), id_factory);
    let mut paused = false;

    for event in events {
        if paused {
            break;
        }
        match event {
            CursorStreamEvent::ThinkingDelta {
                text,
            } => framer.emit_thinking_delta(text),
            CursorStreamEvent::TextDelta {
                text,
            } => {
                for recovered in xml_parser.push(text) {
                    if emit_recovered_event(&mut framer, recovered, allowed_tool_names.as_ref()) {
                        paused = true;
                        break;
                    }
                }
            },
            CursorStreamEvent::NativeTool {
                tool_use_id,
                name,
                input,
            } => {
                paused = emit_tool_pause(
                    &mut framer,
                    tool_use_id,
                    name,
                    input.clone(),
                    allowed_tool_names.as_ref(),
                );
            },
            CursorStreamEvent::HostedSearchStarted {
                tool_use_id,
                query,
            } => {
                framer.emit_hosted_web_search_start(tool_use_id, query);
            },
            CursorStreamEvent::HostedSearch {
                tool_use_id,
                query,
                result_content,
            } => {
                framer.emit_hosted_web_search_result(tool_use_id, query, result_content);
            },
            CursorStreamEvent::HostedFetchStarted {
                tool_use_id,
                url,
            } => {
                framer.emit_hosted_web_fetch_start(tool_use_id, url);
            },
            CursorStreamEvent::HostedFetch {
                tool_use_id,
                url,
                result_content,
            } => {
                framer.emit_hosted_web_fetch_result(tool_use_id, url, result_content);
            },
            // The final first-turn snapshot was captured before rendering.
            CursorStreamEvent::Usage {
                ..
            } => {},
            CursorStreamEvent::OutputTokenDelta {
                tokens,
            } => {
                framer.add_output_tokens(*tokens);
            },
            CursorStreamEvent::Session {
                ..
            } => {},
            CursorStreamEvent::End => break,
        }
    }

    if !paused {
        for recovered in xml_parser.flush() {
            if emit_recovered_event(&mut framer, recovered, allowed_tool_names.as_ref()) {
                paused = true;
                break;
            }
        }
    }
    if !paused {
        framer.finalize();
    }
    sse
}

fn emit_recovered_event(
    framer: &mut CursorSseFramer<'_>,
    event: RecoveredCursorEvent,
    allowed_tool_names: Option<&BTreeSet<String>>,
) -> bool {
    match event {
        RecoveredCursorEvent::Text(text) => {
            framer.emit_text_delta(&text);
            false
        },
        RecoveredCursorEvent::ToolUse(tool_use) => emit_tool_pause(
            framer,
            &tool_use.id,
            &tool_use.name,
            serde_json::Value::Object(tool_use.input),
            allowed_tool_names,
        ),
    }
}

fn emit_tool_pause(
    framer: &mut CursorSseFramer<'_>,
    tool_use_id: &str,
    mapped_name: &str,
    input: serde_json::Value,
    allowed_tool_names: Option<&BTreeSet<String>>,
) -> bool {
    let Some(emit_name) = resolve_advertised_name(mapped_name, allowed_tool_names) else {
        return false;
    };
    let adapted = adapt_tool_input_for_client(&emit_name, input);
    let input_json = serde_json::to_string(&adapted).unwrap_or_else(|_| "{}".to_string());
    framer.emit_tool_pause(tool_use_id, &emit_name, &input_json);
    true
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn request(value: serde_json::Value) -> MessagesRequest {
        serde_json::from_value(value).expect("valid Messages request")
    }

    #[test]
    fn buffered_bridge_stops_after_first_native_tool() {
        let events = vec![
            CursorStreamEvent::TextDelta {
                text: "before".into(),
            },
            CursorStreamEvent::NativeTool {
                tool_use_id: "tool-1".into(),
                name: "Write".into(),
                input: serde_json::json!({
                    "file_path": "/tmp/example.txt",
                    "content": "hello"
                }),
            },
            CursorStreamEvent::TextDelta {
                text: "must-not-leak".into(),
            },
        ];
        let bytes = start_cursor_tool_bridge(
            "msg-1",
            "cursor-test",
            &events,
            Some(BTreeSet::from(["Write".to_string()])),
            Box::new(|| "unused".into()),
        );
        let body = String::from_utf8(bytes).expect("SSE is UTF-8");
        assert!(body.contains("before"));
        assert!(body.contains("tool-1"));
        assert!(body.contains("Write"));
        assert!(body.contains(r#""stop_reason":"tool_use""#));
        assert!(!body.contains("must-not-leak"));
    }

    #[test]
    fn buffered_bridge_recovers_xml_tool_without_cross_request_state() {
        let events = vec![CursorStreamEvent::TextDelta {
            text: concat!(
                "before ",
                r#"<tool_use name="Read">{"file_path":"/tmp/a"}</tool_use>"#,
                " after"
            )
            .into(),
        }];
        let bytes = start_cursor_tool_bridge(
            "msg-xml",
            "cursor-test",
            &events,
            Some(BTreeSet::from(["Read".to_string()])),
            Box::new(|| "xml-tool-1".into()),
        );
        let body = String::from_utf8(bytes).expect("SSE is UTF-8");
        assert!(body.contains("before "));
        assert!(body.contains("xml-tool-1"));
        assert!(body.contains("Read"));
        assert!(!body.contains(" after"));
    }

    #[test]
    fn buffered_tool_usage_uses_final_first_turn_snapshot_on_every_surface() {
        use super::super::{
            response::{AnthropicDecodeOptions, cursor_events_to_message_json},
            sse::frame_cursor_events,
        };
        let usage_event = |input, output, read, write| CursorStreamEvent::Usage {
            input_tokens: Some(input),
            output_tokens: Some(output),
            cache_read_tokens: Some(read),
            cache_write_tokens: Some(write),
            reasoning_tokens: Some(0),
        };
        let allowed = BTreeSet::from(["Read".to_string()]);
        let expected = serde_json::json!({"input_tokens":5,"output_tokens":7,"cache_read_input_tokens":80,"cache_creation_input_tokens":15});
        let tool = CursorStreamEvent::NativeTool {
            tool_use_id: "tool-fixture".into(),
            name: "Read".into(),
            input: serde_json::json!({"file_path":"fixture"}),
        };
        let events = vec![
            usage_event(1000, 1, 0, 0),
            tool,
            usage_event(100, 7, 80, 15),
            CursorStreamEvent::End,
            usage_event(9999, 9999, 0, 0),
            CursorStreamEvent::TextDelta {
                text: "must-not-leak".into(),
            },
        ];
        for bytes in [
            start_cursor_tool_bridge(
                "msg",
                "model",
                &events,
                Some(allowed.clone()),
                Box::new(|| "id".into()),
            ),
            frame_cursor_events(&events, "msg", "model", Some(&allowed), false),
        ] {
            let body = String::from_utf8(bytes).unwrap();
            let terminal = body
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .filter_map(|data| serde_json::from_str::<serde_json::Value>(data).ok())
                .find(|event| {
                    event["type"] == "message_delta" && event["delta"]["stop_reason"] == "tool_use"
                })
                .unwrap();
            for (field, value) in expected.as_object().unwrap() {
                assert_eq!(&terminal["usage"][field], value, "{field}");
            }
            assert!(!body.contains("must-not-leak"));
        }
        let json = cursor_events_to_message_json(
            &events,
            "msg",
            "model",
            AnthropicDecodeOptions::messages(Some(&allowed), 999_999),
        );
        for (field, value) in expected.as_object().unwrap() {
            assert_eq!(&json["usage"][field], value, "{field}");
        }
    }

    #[test]
    fn disallowed_tool_does_not_hide_following_text() {
        let events = vec![
            CursorStreamEvent::NativeTool {
                tool_use_id: "hidden".into(),
                name: "Write".into(),
                input: serde_json::json!({"file_path": "/tmp/a", "content": "x"}),
            },
            CursorStreamEvent::TextDelta {
                text: "visible".into(),
            },
            CursorStreamEvent::End,
        ];
        let bytes = start_cursor_tool_bridge(
            "msg-filtered",
            "cursor-test",
            &events,
            Some(BTreeSet::from(["Read".to_string()])),
            Box::new(|| "unused".into()),
        );
        let body = String::from_utf8(bytes).expect("SSE is UTF-8");
        assert!(!body.contains("hidden"));
        assert!(body.contains("visible"));
        assert!(body.contains(r#""stop_reason":"end_turn""#));
    }

    #[test]
    fn hosted_search_lifecycle_remains_visible() {
        let events = vec![
            CursorStreamEvent::HostedSearchStarted {
                tool_use_id: "search-1".into(),
                query: "rust async".into(),
            },
            CursorStreamEvent::HostedSearch {
                tool_use_id: "search-1".into(),
                query: "rust async".into(),
                result_content: serde_json::json!([{"title": "Rust", "url": "https://rust-lang.org"}]),
            },
            CursorStreamEvent::End,
        ];
        let bytes = start_cursor_tool_bridge(
            "msg-search",
            "cursor-test",
            &events,
            Some(BTreeSet::from(["WebSearch".to_string()])),
            Box::new(|| "unused".into()),
        );
        let body = String::from_utf8(bytes).expect("SSE is UTF-8");
        assert!(body.contains("server_tool_use"));
        assert!(body.contains("web_search_tool_result"));
        assert!(body.contains("search-1"));
    }

    #[test]
    fn advertised_tool_names_preserve_absent_and_empty_catalogs() {
        let absent = request(serde_json::json!({
            "model": "cursor:gpt-5.5",
            "messages": [{"role": "user", "content": "hi"}]
        }));
        assert!(advertised_tool_names(&absent).is_none());

        let empty = request(serde_json::json!({
            "model": "cursor:gpt-5.5",
            "messages": [{"role": "user", "content": "hi"}],
            "tools": []
        }));
        assert_eq!(advertised_tool_names(&empty), Some(BTreeSet::new()));
        assert!(!can_bridge_cursor_native_tools(&empty, Some("session-1")));
    }

    #[test]
    fn advertised_tool_names_filter_internal_and_deprecated_tools() {
        let body = request(serde_json::json!({
            "model": "cursor:gpt-5.5",
            "stream": true,
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [
                {"name": "Read", "description": "read", "input_schema": {}},
                {"name": "TaskOutput", "description": "deprecated", "input_schema": {}},
                {
                    "name": "mcp__plugin_lobster-channel_lobster-channel__notify_messa00a7caa",
                    "description": "internal",
                    "input_schema": {}
                }
            ]
        }));
        let names = advertised_tool_names(&body).expect("explicit catalog");
        assert_eq!(names, BTreeSet::from(["Read".to_string()]));
        assert!(can_bridge_cursor_native_tools(&body, Some("session-1")));
        assert!(!can_bridge_cursor_native_tools(&body, None));
    }

    #[test]
    fn render_tool_result_content_handles_text_images_and_structured_output() {
        let mixed = serde_json::json!({
            "content": [
                {"type": "text", "text": "text result"},
                {"type": "image", "source": {"type": "base64", "data": "AAAA"}}
            ]
        });
        assert_eq!(render_tool_result_content(&mixed), "text result\n[image result omitted]");

        let structured = serde_json::json!({"structured_output": {"answer": 42}});
        assert_eq!(render_tool_result_content(&structured), r#"{"answer":42}"#);
    }

    #[test]
    fn tool_result_error_flag_defaults_to_false() {
        assert!(tool_result_is_error(&serde_json::json!({"is_error": true})));
        assert!(!tool_result_is_error(&serde_json::json!({})));
    }

    #[test]
    fn write_is_not_remapped_to_incompatible_edit_schema() {
        let edit_only = BTreeSet::from(["Edit".to_string()]);
        assert!(resolve_advertised_name("Write", Some(&edit_only)).is_none());

        let write = BTreeSet::from(["Write".to_string(), "Edit".to_string()]);
        assert_eq!(resolve_advertised_name("Write", Some(&write)).as_deref(), Some("Write"));
    }

    #[test]
    fn pi_edit_prefers_modern_text_editor() {
        let allowed = BTreeSet::from(["str_replace_based_edit_tool".to_string()]);
        for mapped in ["Edit", "StrReplace", "StrReplaceTool", "str_replace_editor"] {
            assert_eq!(
                resolve_advertised_name(mapped, Some(&allowed)).as_deref(),
                Some("str_replace_based_edit_tool")
            );
        }
    }

    #[test]
    fn claude_alias_resolution_preserves_advertised_spelling() {
        for (mapped, advertised) in [
            ("RunWorkflow", "Workflow"),
            ("Brief", "SendUserMessage"),
            ("ListMcpResources", "ListMcpResourcesTool"),
            ("ListPeers", "ListAgents"),
        ] {
            let allowed = BTreeSet::from([advertised.to_string()]);
            assert_eq!(
                resolve_advertised_name(mapped, Some(&allowed)).as_deref(),
                Some(advertised)
            );
        }
    }

    #[test]
    fn arbitrary_mcp_names_remain_provider_exact() {
        let allowed = BTreeSet::from(["mcp__provider_b__search".to_string()]);
        assert!(resolve_advertised_name("mcp__provider_a__search", Some(&allowed)).is_none());
        assert!(resolve_advertised_name("search", Some(&allowed)).is_none());
    }
}
