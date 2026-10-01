use std::collections::HashMap;

use serde_json::Value;

use super::reducer::{ReducerEvent, reduce_upstream_bytes};

pub fn accumulate_response(
    upstream: &[u8],
    message_id: &str,
    model: &str,
) -> anyhow::Result<Value> {
    let mut blocks: Vec<Value> = Vec::new();
    let mut block_positions = HashMap::new();
    let mut stop = "end_turn".to_string();
    let mut input = 0;
    let mut cache_read = 0;
    let mut output = 0;
    let mut web_search_requests = 0;
    let mut x_search_requests = 0;
    let reduced = reduce_upstream_bytes(upstream)?;
    for event in reduced {
        match event {
            ReducerEvent::ThinkingStart(index) => {
                block_positions.insert(index, blocks.len());
                blocks.push(serde_json::json!({"type":"thinking","thinking":"","signature":""}))
            },
            ReducerEvent::ThinkingDelta(index, text) => {
                if let Some(block) = block_positions
                    .get(&index)
                    .and_then(|position| blocks.get_mut(*position))
                {
                    block["thinking"] = Value::String(format!(
                        "{}{}",
                        block["thinking"].as_str().unwrap_or(""),
                        text
                    ));
                }
            },
            ReducerEvent::ThinkingSignature(index, signature) => {
                if let Some(block) = block_positions
                    .get(&index)
                    .and_then(|position| blocks.get_mut(*position))
                {
                    block["signature"] = Value::String(signature);
                }
            },
            ReducerEvent::TextStart(index) => {
                block_positions.insert(index, blocks.len());
                blocks.push(serde_json::json!({"type":"text","text":""}))
            },
            ReducerEvent::TextDelta(index, text) => {
                if let Some(block) = block_positions
                    .get(&index)
                    .and_then(|position| blocks.get_mut(*position))
                {
                    block["text"] =
                        Value::String(format!("{}{}", block["text"].as_str().unwrap_or(""), text));
                }
            },
            ReducerEvent::CompactionStart(index) => {
                block_positions.insert(index, blocks.len());
                blocks.push(serde_json::json!({"type":"compaction","content":""}))
            },
            ReducerEvent::CompactionDelta(index, text) => {
                if let Some(block) = block_positions
                    .get(&index)
                    .and_then(|position| blocks.get_mut(*position))
                {
                    block["content"] = Value::String(format!(
                        "{}{}",
                        block["content"].as_str().unwrap_or(""),
                        text
                    ));
                }
            },
            ReducerEvent::ToolStart(index, id, name) => {
                block_positions.insert(index, blocks.len());
                blocks.push(serde_json::json!({"type":"tool_use","id":id,"name":name,"input":{}}))
            },
            ReducerEvent::ToolDelta(index, text) => {
                if let Some(block) = block_positions
                    .get(&index)
                    .and_then(|position| blocks.get_mut(*position))
                {
                    let raw = format!(
                        "{}{}",
                        block.get("_args").and_then(Value::as_str).unwrap_or(""),
                        text
                    );
                    block["_args"] = Value::String(raw);
                }
            },
            ReducerEvent::ToolStop(index) => {
                if let Some(block) = block_positions
                    .get(&index)
                    .and_then(|position| blocks.get_mut(*position))
                {
                    let raw = block.get("_args").and_then(Value::as_str).unwrap_or("{}");
                    block["input"] = serde_json::from_str(raw)?;
                    block.as_object_mut().unwrap().remove("_args");
                }
            },
            ReducerEvent::HostedSearchStart {
                index,
                id,
            } => {
                block_positions.insert(index, blocks.len());
                blocks.push(serde_json::json!({"type":"server_tool_use","id":id,"name":"web_search","input":{}}));
            },
            ReducerEvent::HostedSearchInput {
                index,
                query,
            } => {
                if let Some(block) = block_positions
                    .get(&index)
                    .and_then(|position| blocks.get_mut(*position))
                {
                    block["input"] = serde_json::json!({"query":query});
                }
            },
            ReducerEvent::HostedSearchResult {
                index,
                id,
                content,
            } => {
                block_positions.insert(index, blocks.len());
                blocks.push(serde_json::json!({"type":"web_search_tool_result","tool_use_id":id,"content":content}));
            },
            ReducerEvent::Citation(index, annotation) => {
                if let Some(block) = block_positions
                    .get(&index)
                    .and_then(|position| blocks.get_mut(*position))
                {
                    let citations = block
                        .as_object_mut()
                        .unwrap()
                        .entry("citations")
                        .or_insert_with(|| Value::Array(Vec::new()));
                    citations.as_array_mut().unwrap().push(serde_json::json!({
                        "type":"web_search_result_location",
                        "url":annotation.get("url").and_then(Value::as_str).unwrap_or_default(),
                        "title":annotation.get("title").and_then(Value::as_str).unwrap_or_default(),
                        "cited_text":annotation.get("text").and_then(Value::as_str).unwrap_or_default()
                    }));
                }
            },
            ReducerEvent::Finish {
                stop_reason,
                input_tokens,
                cache_read_tokens,
                output_tokens,
                web_search_requests: web_requests,
                x_search_requests: x_requests,
            } => {
                stop = stop_reason;
                input = input_tokens;
                cache_read = cache_read_tokens;
                output = output_tokens;
                web_search_requests = web_requests;
                x_search_requests = x_requests;
            },
            _ => {},
        }
    }
    let hosted_search_requests = web_search_requests + x_search_requests;
    Ok(
        serde_json::json!({"id":message_id,"type":"message","role":"assistant","model":model,"content":blocks,"stop_reason":stop,"stop_sequence":null,"usage":{"input_tokens":input,"cache_read_input_tokens":cache_read,"output_tokens":output,"server_tool_use":{"web_search_requests":hosted_search_requests,"x_search_requests":x_search_requests}}}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accumulate_response_tracks_two_interleaved_tool_calls() {
        let input = b"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_1\",\"name\":\"first\"}}\n\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_2\",\"name\":\"second\"}}\n\ndata: {\"type\":\"response.function_call_arguments.delta\",\"call_id\":\"call_1\",\"delta\":\"{\\\"value\\\":1}\"}\n\ndata: {\"type\":\"response.function_call_arguments.delta\",\"call_id\":\"call_2\",\"delta\":\"{\\\"value\\\":2}\"}\n\ndata: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_2\"}}\n\ndata: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_1\"}}\n\ndata: {\"type\":\"response.completed\",\"response\":{}}\n\n";
        let response = accumulate_response(input, "message", "grok-4.5").unwrap();

        assert_eq!(response["content"][0]["input"]["value"], 1);
        assert_eq!(response["content"][1]["input"]["value"], 2);
    }

    #[test]
    fn accumulate_response_preserves_grok_hosted_search_lifecycle() {
        let input = b"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"web_search_call\",\"id\":\"ws_1\"}}\n\ndata: {\"type\":\"response.web_search_call.in_progress\",\"item_id\":\"ws_1\"}\n\ndata: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"web_search_call\",\"id\":\"ws_1\",\"status\":\"completed\",\"action\":{\"type\":\"search\",\"query\":\"rust async\",\"sources\":[{\"type\":\"url\",\"url\":\"https://tokio.rs\",\"title\":\"Tokio\"}]}}}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{}}}\n\n";
        let response = accumulate_response(input, "message", "grok-4.6").unwrap();

        assert_eq!(response["content"][0]["type"], "server_tool_use");
        assert_eq!(response["content"][0]["name"], "web_search");
        assert_eq!(response["content"][0]["input"]["query"], "rust async");
        assert_eq!(response["content"][1]["type"], "web_search_tool_result");
        assert_eq!(response["content"][1]["content"][0]["url"], "https://tokio.rs");
        assert_eq!(response["usage"]["server_tool_use"]["web_search_requests"], 1);

        let responses =
            crate::openai::messages_json_to_responses(&response, "resp_grok_search", "grok-4.6");
        assert_eq!(responses["status"], "completed");
        assert_eq!(responses["output"][0]["type"], "web_search_call");
        assert_eq!(responses["output"][0]["status"], "completed");
        assert_eq!(responses["output"][0]["action"]["type"], "search");
        assert_eq!(responses["output"][0]["action"]["query"], "rust async");
        assert_eq!(responses["output"][0]["action"]["sources"][0]["url"], "https://tokio.rs");
    }
}
