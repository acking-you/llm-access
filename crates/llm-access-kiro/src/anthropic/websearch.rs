//! Pure web search request and response shaping for the Anthropic-compatible
//! Kiro path.

use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use super::{
    stream::{anthropic_usage_json, SseEvent},
    types::MessagesRequest,
};

#[derive(Debug, Serialize)]
pub struct McpRequest {
    pub id: String,
    pub jsonrpc: String,
    pub method: String,
    pub params: McpParams,
}

#[derive(Debug, Serialize)]
pub struct McpParams {
    pub name: String,
    pub arguments: McpArguments,
}

#[derive(Debug, Serialize)]
pub struct McpArguments {
    pub query: String,
}

#[derive(Debug, Deserialize)]
pub struct McpResponse {
    pub error: Option<McpError>,
    pub result: Option<McpResult>,
}

#[derive(Debug, Deserialize)]
pub struct McpError {
    pub code: Option<i32>,
    pub message: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct McpResult {
    #[serde(default)]
    pub content: Vec<McpContent>,
    #[serde(default, rename = "isError")]
    pub is_error: bool,
    #[serde(rename = "structuredContent")]
    pub structured_content: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
pub enum McpContent {
    #[serde(rename = "text")]
    Text { text: String },
    #[serde(other)]
    Other,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WebSearchResults {
    pub results: Vec<WebSearchResult>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WebSearchResult {
    pub title: String,
    pub url: String,
    pub snippet: Option<String>,
    #[serde(rename = "publishedDate")]
    pub published_date: Option<i64>,
}

const WEB_SEARCH_QUERY_PREFIX: &str = "Perform a web search for the query: ";

pub fn has_web_search_tool(req: &MessagesRequest) -> bool {
    req.tools
        .as_ref()
        .is_some_and(|tools| tools.iter().any(|tool| tool.is_hosted_web_search()))
}

pub fn should_route_mcp_web_search(req: &MessagesRequest) -> bool {
    has_web_search_tool(req)
        && req.tools.as_ref().is_some_and(|tools| {
            tools.len() == 1 && tools[0].max_uses.is_none_or(|limit| limit > 0)
        })
        && req
            ._tool_choice
            .as_ref()
            .and_then(|choice| choice.get("type"))
            .and_then(serde_json::Value::as_str)
            != Some("none")
        && latest_message_is_user(req)
        && (has_prefixed_search_query(req) || tool_choice_forces_web_search(req))
}

pub fn extract_search_query(req: &MessagesRequest) -> Option<String> {
    let text = latest_user_message_text(req)?;
    let text = text.trim();
    let query = text
        .strip_prefix(WEB_SEARCH_QUERY_PREFIX)
        .unwrap_or(text)
        .trim()
        .to_string();
    (!query.is_empty()).then_some(query)
}

fn latest_message_is_user(req: &MessagesRequest) -> bool {
    req.messages
        .last()
        .is_some_and(|message| message.role == "user")
}

fn latest_user_message_text(req: &MessagesRequest) -> Option<String> {
    let message = req
        .messages
        .iter()
        .rev()
        .find(|message| message.role == "user")?;
    message_text(message)
}

fn message_text(message: &super::types::Message) -> Option<String> {
    match &message.content {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Array(arr) => {
            let first_block = arr.first()?;
            if first_block.get("type")?.as_str()? == "text" {
                Some(first_block.get("text")?.as_str()?.to_string())
            } else {
                None
            }
        },
        _ => None,
    }
}

fn has_prefixed_search_query(req: &MessagesRequest) -> bool {
    latest_user_message_text(req)
        .as_deref()
        .is_some_and(|text| text.trim_start().starts_with(WEB_SEARCH_QUERY_PREFIX))
}

fn tool_choice_forces_web_search(req: &MessagesRequest) -> bool {
    let Some(tool_choice) = req
        ._tool_choice
        .as_ref()
        .and_then(serde_json::Value::as_object)
    else {
        return false;
    };
    match tool_choice.get("type").and_then(serde_json::Value::as_str) {
        Some("tool") => tool_choice
            .get("name")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|name| name == "web_search"),
        Some("any") => true,
        _ => false,
    }
}

pub fn create_mcp_request(query: &str) -> (String, McpRequest) {
    let request_id = format!(
        "web_search_tooluse_{}_{}",
        Uuid::new_v4().simple(),
        chrono::Utc::now().timestamp_millis()
    );
    let tool_use_id = format!("srvtoolu_{}", &Uuid::new_v4().simple().to_string()[..32]);
    (tool_use_id, McpRequest {
        id: request_id,
        jsonrpc: "2.0".to_string(),
        method: "tools/call".to_string(),
        params: McpParams {
            name: "web_search".to_string(),
            arguments: McpArguments {
                query: query.to_string(),
            },
        },
    })
}

pub fn parse_search_results(mcp_response: &McpResponse) -> Option<WebSearchResults> {
    let result = mcp_response.result.as_ref()?;
    if result.is_error {
        return None;
    }
    result
        .structured_content
        .as_ref()
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .or_else(|| {
            result.content.iter().find_map(|content| match content {
                McpContent::Text {
                    text,
                } => serde_json::from_str(text).ok(),
                McpContent::Other => None,
            })
        })
}

pub fn estimate_output_tokens(summary: &str) -> i32 {
    ((summary.chars().count() as i32) + 3) / 4
}

pub fn generate_websearch_events(
    model: &str,
    query: &str,
    tool_use_id: &str,
    search_results: Option<&WebSearchResults>,
    input_tokens: i32,
    summary: &str,
    output_tokens: i32,
) -> Vec<SseEvent> {
    let message_id = format!("msg_{}", &Uuid::new_v4().simple().to_string()[..24]);
    let mut final_usage = anthropic_usage_json(input_tokens, output_tokens, 0);
    final_usage["server_tool_use"] = json!({"web_search_requests": 1});
    let mut events = vec![SseEvent::new(
        "message_start",
        json!({
            "type": "message_start",
            "message": {
                "id": message_id,
                "type": "message",
                "role": "assistant",
                "model": model,
                "content": [],
                "stop_details": null,
                "stop_reason": null,
                "stop_sequence": null,
                "usage": anthropic_usage_json(input_tokens, 3, 0)
            }
        }),
    )];

    let decision_text = format!("I'll search for \"{query}\".");
    events.push(SseEvent::new(
        "content_block_start",
        json!({
            "type": "content_block_start",
            "index": 0,
            "content_block": {"type": "text", "text": ""}
        }),
    ));
    events.push(SseEvent::new(
        "content_block_delta",
        json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": decision_text}
        }),
    ));
    events.push(SseEvent::new(
        "content_block_stop",
        json!({"type": "content_block_stop", "index": 0}),
    ));

    events.push(SseEvent::new(
        "content_block_start",
        json!({
            "type": "content_block_start",
            "index": 1,
            "content_block": {
                "id": tool_use_id,
                "type": "server_tool_use",
                "name": "web_search",
                "input": {}
            }
        }),
    ));
    events.push(SseEvent::new(
        "content_block_delta",
        json!({
            "type": "content_block_delta",
            "index": 1,
            "delta": {"type": "input_json_delta", "partial_json": ""}
        }),
    ));
    let input_json = serde_json::to_string(&json!({"query": query}))
        .expect("web search query input should serialize");
    for chunk in input_json.chars().collect::<Vec<_>>().chunks(24) {
        let partial_json: String = chunk.iter().collect();
        events.push(SseEvent::new(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 1,
                "delta": {"type": "input_json_delta", "partial_json": partial_json}
            }),
        ));
    }
    events.push(SseEvent::new(
        "content_block_stop",
        json!({"type": "content_block_stop", "index": 1}),
    ));

    events.push(SseEvent::new(
        "content_block_start",
        json!({
            "type": "content_block_start",
            "index": 2,
            "content_block": {
                "type": "web_search_tool_result",
                "tool_use_id": tool_use_id,
                "content": create_search_result_blocks(search_results)
            }
        }),
    ));
    events.push(SseEvent::new(
        "content_block_stop",
        json!({"type": "content_block_stop", "index": 2}),
    ));

    events.push(SseEvent::new(
        "content_block_start",
        json!({
            "type": "content_block_start",
            "index": 3,
            "content_block": {"type": "text", "text": ""}
        }),
    ));
    for chunk in summary.chars().collect::<Vec<_>>().chunks(100) {
        let text: String = chunk.iter().collect();
        events.push(SseEvent::new(
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 3,
                "delta": {"type": "text_delta", "text": text}
            }),
        ));
    }
    events.push(SseEvent::new(
        "content_block_stop",
        json!({"type": "content_block_stop", "index": 3}),
    ));
    events.push(SseEvent::new(
        "message_delta",
        json!({
            "type": "message_delta",
            "delta": {"stop_reason": "end_turn", "stop_sequence": null, "stop_details": null},
            "usage": final_usage,
            "context_management": {"applied_edits": []}
        }),
    ));
    events.push(SseEvent::new("message_stop", json!({"type": "message_stop"})));
    events
}

pub fn create_non_stream_content_blocks(
    query: &str,
    tool_use_id: &str,
    search_results: &Option<WebSearchResults>,
    summary: &str,
) -> Vec<serde_json::Value> {
    vec![
        json!({
            "type": "text",
            "text": format!("I'll search for \"{query}\".")
        }),
        json!({
            "type": "server_tool_use",
            "id": tool_use_id,
            "name": "web_search",
            "input": {"query": query}
        }),
        json!({
            "type": "web_search_tool_result",
            "tool_use_id": tool_use_id,
            "content": create_search_result_blocks(search_results.as_ref())
        }),
        json!({
            "type": "text",
            "text": summary
        }),
    ]
}

pub fn generate_search_summary(query: &str, results: &Option<WebSearchResults>) -> String {
    let mut summary = format!("Here are the search results for \"{query}\":\n\n");
    if let Some(results) = results {
        for (index, result) in results.results.iter().enumerate() {
            summary.push_str(&format!("{}. **{}**\n", index + 1, result.title));
            if let Some(snippet) = &result.snippet {
                let snippet = truncate_chars(snippet, 200);
                summary.push_str(&format!("   {snippet}\n"));
            }
            summary.push_str(&format!("   Source: {}\n\n", result.url));
        }
    } else {
        summary.push_str("No results found.\n");
    }
    summary.push_str(
        "\nPlease note that these are web search results and may not be fully accurate or \
         up-to-date.",
    );
    summary
}

pub fn create_search_result_blocks(
    search_results: Option<&WebSearchResults>,
) -> Vec<serde_json::Value> {
    search_results
        .map(|results| {
            results
                .results
                .iter()
                .map(|result| {
                    let page_age = result.published_date.and_then(|ms| {
                        chrono::DateTime::from_timestamp_millis(ms)
                            .map(|dt| dt.format("%B %-d, %Y").to_string())
                    });
                    json!({
                        "type": "web_search_result",
                        "title": result.title,
                        "url": result.url,
                        "encrypted_content": result.snippet.clone().unwrap_or_default(),
                        "page_age": page_age
                    })
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

fn truncate_chars(value: &str, max_chars: usize) -> String {
    match value.char_indices().nth(max_chars) {
        Some((idx, _)) => format!("{}...", &value[..idx]),
        None => value.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::types::{Message, Tool},
        *,
    };

    #[test]
    fn mcp_result_accepts_optional_fields_and_searches_all_text_blocks() {
        for result in [
            json!({"content":[
                {"type":"image", "data":"AA==", "mimeType":"image/png"},
                {"type":"text", "text":"Search metadata"},
                {"type":"text", "text":r#"{"results":[{"title":"Example","url":"https://example.com"}]}"#}
            ]}),
            json!({"structuredContent":{"results":[{"title":"Example","url":"https://example.com"}]}}),
        ] {
            let response: McpResponse =
                serde_json::from_value(json!({"result":result})).expect("MCP result");
            assert!(!response.result.as_ref().expect("result").is_error);
            let results = parse_search_results(&response).expect("search results");
            assert_eq!(results.results.len(), 1);
            assert_eq!(results.results[0].url, "https://example.com");
        }
    }

    #[test]
    fn mcp_tool_errors_are_not_search_results() {
        let response: McpResponse = serde_json::from_value(json!({"result":{
            "isError":true, "structuredContent":{"results":[]},
            "content":[{"type":"text","text":"upstream search failed"}]
        }}))
        .expect("MCP error result");
        assert!(parse_search_results(&response).is_none());
        let empty: McpResponse =
            serde_json::from_value(json!({"result":{}})).expect("empty MCP result");
        assert!(parse_search_results(&empty).is_none());
    }

    fn base_request(tools: Option<Vec<Tool>>, content: serde_json::Value) -> MessagesRequest {
        MessagesRequest {
            model: "claude-sonnet-4-6".to_string(),
            _max_tokens: 1024,
            messages: vec![Message {
                role: "user".to_string(),
                content,
            }],
            stream: true,
            system: None,
            tools,
            _tool_choice: None,
            thinking: None,
            output_config: None,
            metadata: None,
        }
    }

    #[test]
    fn detects_pure_web_search_tool_only() {
        let req = base_request(
            Some(vec![Tool {
                tool_type: Some("web_search_20250305".to_string()),
                name: "web_search".to_string(),
                description: String::new(),
                input_schema: Default::default(),
                max_uses: Some(8),
            }]),
            serde_json::json!("test"),
        );
        assert!(has_web_search_tool(&req));
    }

    #[test]
    fn auto_web_search_tool_does_not_route_to_mcp() {
        let mut req = base_request(
            Some(vec![Tool {
                tool_type: Some("web_search_20250305".to_string()),
                name: "web_search".to_string(),
                description: String::new(),
                input_schema: Default::default(),
                max_uses: Some(8),
            }]),
            serde_json::json!([{"type": "text", "text": "answer from your model normally"}]),
        );
        req._tool_choice = Some(serde_json::json!({"type": "auto"}));
        assert!(!should_route_mcp_web_search(&req));
    }

    #[test]
    fn prefixed_web_search_request_routes_to_mcp() {
        let req = base_request(
            Some(vec![Tool {
                tool_type: Some("web_search_20250305".to_string()),
                name: "web_search".to_string(),
                description: String::new(),
                input_schema: Default::default(),
                max_uses: Some(8),
            }]),
            serde_json::json!([{
                "type": "text",
                "text": "Perform a web search for the query: static flow kiro"
            }]),
        );
        assert!(should_route_mcp_web_search(&req));
    }

    #[test]
    fn forced_web_search_tool_choice_routes_to_mcp() {
        let mut req = base_request(
            Some(vec![Tool {
                tool_type: Some("web_search_20250305".to_string()),
                name: "web_search".to_string(),
                description: String::new(),
                input_schema: Default::default(),
                max_uses: Some(8),
            }]),
            serde_json::json!([{"type": "text", "text": "static flow kiro"}]),
        );
        req._tool_choice = Some(serde_json::json!({"type": "tool", "name": "web_search"}));
        assert!(should_route_mcp_web_search(&req));

        req._tool_choice = Some(serde_json::json!({"type": "none"}));
        req.messages[0].content = serde_json::json!("Perform a web search for the query: Kiro");
        assert!(!should_route_mcp_web_search(&req));
        req._tool_choice = Some(serde_json::json!({"type": "any"}));
        req.tools.as_mut().expect("tools")[0].max_uses = Some(0);
        assert!(!should_route_mcp_web_search(&req));
    }

    #[test]
    fn websearch_stream_uses_server_tool_input_deltas_and_result_link() {
        let events = generate_websearch_events(
            "claude-opus-4-7",
            "latest AI news today",
            "srvtoolu_test",
            None,
            10,
            "summary",
            3,
        );
        let tool_start = events
            .iter()
            .find(|event| {
                event.event == "content_block_start"
                    && event.data["content_block"]["type"] == "server_tool_use"
            })
            .expect("server_tool_use block should start");
        assert_eq!(tool_start.data["content_block"]["input"], serde_json::json!({}));
        assert!(events.iter().any(|event| {
            event.event == "content_block_delta"
                && event.data["index"] == serde_json::json!(1)
                && event.data["delta"]["type"] == "input_json_delta"
                && event.data["delta"]["partial_json"]
                    .as_str()
                    .is_some_and(|partial| partial.contains("latest AI"))
        }));

        let result_start = events
            .iter()
            .find(|event| {
                event.event == "content_block_start"
                    && event.data["content_block"]["type"] == "web_search_tool_result"
            })
            .expect("web_search_tool_result block should start");
        assert_eq!(result_start.data["content_block"]["tool_use_id"], "srvtoolu_test");

        let message_delta = events
            .iter()
            .find(|event| event.event == "message_delta")
            .expect("message_delta should be emitted");
        assert_eq!(message_delta.data["delta"]["stop_sequence"], serde_json::json!(null));
        assert_eq!(message_delta.data["usage"]["server_tool_use"]["web_search_requests"], 1);
    }

    #[test]
    fn existing_server_web_search_transcript_does_not_route_to_mcp_again() {
        let mut req = base_request(
            Some(vec![Tool {
                tool_type: Some("web_search_20250305".to_string()),
                name: "web_search".to_string(),
                description: String::new(),
                input_schema: Default::default(),
                max_uses: Some(8),
            }]),
            serde_json::json!([{
                "type": "text",
                "text": "Perform a web search for the query: static flow kiro"
            }]),
        );
        req.messages.push(Message {
            role: "assistant".to_string(),
            content: serde_json::json!([{
                "type": "server_tool_use",
                "name": "web_search",
                "id": "srvtoolu_test",
                "input": {"query": "static flow kiro"}
            }]),
        });
        assert!(!should_route_mcp_web_search(&req));
    }

    #[test]
    fn latest_user_prefixed_search_routes_after_prior_server_transcript() {
        let mut req = base_request(
            Some(vec![Tool {
                tool_type: Some("web_search_20250305".to_string()),
                name: "web_search".to_string(),
                description: String::new(),
                input_schema: Default::default(),
                max_uses: Some(8),
            }]),
            serde_json::json!("first turn"),
        );
        req.messages.push(Message {
            role: "assistant".to_string(),
            content: serde_json::json!([
                {"type": "server_tool_use", "name": "web_search", "id": "srvtoolu_test", "input": {"query": "old query"}},
                {"type": "web_search_tool_result", "content": []}
            ]),
        });
        req.messages.push(Message {
            role: "user".to_string(),
            content: serde_json::json!([{
                "type": "text",
                "text": "Perform a web search for the query: new query"
            }]),
        });

        assert!(should_route_mcp_web_search(&req));
    }

    #[test]
    fn extracts_query_from_latest_user_turn() {
        let mut req = base_request(
            None,
            serde_json::json!([{
                "type": "text",
                "text": "Perform a web search for the query: old query"
            }]),
        );
        req.messages.push(Message {
            role: "assistant".to_string(),
            content: serde_json::json!("old answer"),
        });
        req.messages.push(Message {
            role: "user".to_string(),
            content: serde_json::json!([{
                "type": "text",
                "text": "Perform a web search for the query: new query"
            }]),
        });

        assert_eq!(extract_search_query(&req).as_deref(), Some("new query"));
    }

    #[test]
    fn custom_search_tool_is_not_a_hosted_search() {
        let mut req = base_request(
            Some(vec![Tool {
                tool_type: None,
                name: "web_search".to_string(),
                description: String::new(),
                input_schema: Default::default(),
                max_uses: Some(8),
            }]),
            serde_json::json!("test"),
        );
        req._tool_choice = Some(serde_json::json!({"type": "tool", "name": "web_search"}));

        assert!(!has_web_search_tool(&req));
        assert!(!should_route_mcp_web_search(&req));
    }

    #[test]
    fn rejects_mixed_tools_for_web_search_short_circuit() {
        let req = base_request(
            Some(vec![
                Tool {
                    tool_type: Some("web_search_20250305".to_string()),
                    name: "web_search".to_string(),
                    description: String::new(),
                    input_schema: Default::default(),
                    max_uses: Some(8),
                },
                Tool {
                    tool_type: Some("custom".to_string()),
                    name: "other".to_string(),
                    description: String::new(),
                    input_schema: Default::default(),
                    max_uses: None,
                },
            ]),
            serde_json::json!("test"),
        );
        assert!(has_web_search_tool(&req));
        assert!(!should_route_mcp_web_search(&req));
    }

    #[test]
    fn extracts_prefixed_query() {
        let req = base_request(
            None,
            serde_json::json!([{
                "type": "text",
                "text": "Perform a web search for the query: static flow kiro"
            }]),
        );
        assert_eq!(extract_search_query(&req).as_deref(), Some("static flow kiro"));
    }

    #[test]
    fn websearch_stream_message_start_reports_total_input_tokens_without_cache_breakdown() {
        let events = generate_websearch_events(
            "claude-sonnet-4-6",
            "static flow kiro",
            "toolu_test",
            None,
            125,
            "summary",
            16,
        );
        let message_start = events
            .iter()
            .find(|event| event.event == "message_start")
            .expect("should include message_start");
        assert_eq!(message_start.data["message"]["usage"]["input_tokens"], serde_json::json!(125));
        assert_eq!(
            message_start.data["message"]["usage"]["cache_creation_input_tokens"],
            serde_json::json!(0)
        );
        assert_eq!(
            message_start.data["message"]["usage"]["cache_read_input_tokens"],
            serde_json::json!(0)
        );
        assert_eq!(message_start.data["message"]["stop_details"], serde_json::json!(null));
        assert_eq!(message_start.data["message"]["stop_sequence"], serde_json::json!(null));
        assert_eq!(message_start.data["message"]["usage"]["service_tier"], "standard");
    }
}
