//! Chat Completions transport adapted into the gateway's Responses lifecycle.
use super::*;

fn encode_json_sse_chunk(value: &Value) -> Bytes {
    llm_access_sse::encode_sse(value["type"].as_str(), &value.to_string())
}

pub(super) fn request(body: &Value) -> Result<Value, String> {
    let messages = llm_access_managed_protocol::openai::responses_to_messages(body)
        .map_err(|error| error.to_string())?;
    let mut out = json!({"model":body["model"],"stream":body["stream"].as_bool().unwrap_or(false)});
    let mut turns = Vec::new();
    if let Some(system) = messages.extra.get("system") {
        turns.push(json!({"role":"system","content":system}));
    }
    for message in &messages.messages {
        if message.content.is_string() {
            turns.push(json!({"role":message.role,"content":message.content}));
            continue;
        }
        let mut content = Vec::new();
        let mut calls = Vec::new();
        let mut results = Vec::new();
        for block in message
            .content
            .as_array()
            .ok_or("Unsupported chat message content")?
        {
            match block["type"].as_str() {
                Some("text") => content.push(json!({"type":"text","text":block["text"]})),
                Some("image") => content.push(json!({"type":"image_url","image_url":{"url":llm_access_managed_protocol::translate::image_block_to_url(block)}})),
                Some("tool_use") => calls.push(json!({"id":block["id"],"type":"function","function":{"name":block["name"],"arguments":serde_json::to_string(&block["input"]).map_err(|error| error.to_string())?}})),
                Some("tool_result") => {
                    let value = &block["content"];
                    let text = if let Some(text) = value.as_str() { text.to_string() }
                        else if let Some(blocks) = value.as_array() {
                            let mut parts = Vec::new();
                            for block in blocks {
                                if block["type"] != "text" { return Err("This chat service cannot represent non-text tool results".into()); }
                                parts.push(block["text"].as_str().ok_or("Invalid tool result")?);
                            }
                            parts.join("\n")
                        } else { return Err("Invalid chat tool result".into()); };
                    results.push(json!({"role":"tool","tool_call_id":block["tool_use_id"],"content":text}));
                },
                Some("thinking" | "redacted_thinking") => {},
                _ => return Err("The custom Chat Completions service cannot represent this content block".into()),
            }
        }
        if !content.is_empty() || !calls.is_empty() {
            let mut turn = json!({"role":message.role,"content":content});
            if !calls.is_empty() {
                turn["tool_calls"] = json!(calls);
            }
            turns.push(turn);
        }
        turns.extend(results);
    }
    out["messages"] = json!(turns);
    if let Some(max) = messages.max_tokens {
        out["max_completion_tokens"] = json!(max);
    }
    if let Some(tools) = messages.extra.get("tools").and_then(Value::as_array) {
        let mut functions = Vec::new();
        for tool in tools {
            if tool.get("input_schema").is_none() {
                return Err("Hosted tools require a Responses-capable custom service".into());
            }
            let mut function = json!({"name":tool["name"],"parameters":tool["input_schema"]});
            for field in ["description", "strict"] {
                if let Some(value) = tool.get(field) {
                    function[field] = value.clone();
                }
            }
            functions.push(json!({"type":"function","function":function}));
        }
        if !functions.is_empty() {
            out["tools"] = json!(functions);
        }
    }
    if let Some(choice) = body.get("tool_choice") {
        out["tool_choice"] = if choice["type"] == "function" {
            json!({"type":"function","function":{"name":choice["name"]}})
        } else if choice.is_string() {
            choice.clone()
        } else {
            return Err("Unsupported Chat Completions tool choice".into());
        };
    }
    for field in ["temperature", "top_p", "parallel_tool_calls", "seed", "user"] {
        if let Some(value) = body.get(field) {
            out[field] = value.clone();
        }
    }
    if let Some(effort) = body.pointer("/reasoning/effort") {
        out["reasoning_effort"] = effort.clone();
    }
    if let Some(format) = body.pointer("/text/format") {
        out["response_format"] = if format["type"] == "json_schema" {
            let mut schema = format.clone();
            schema
                .as_object_mut()
                .expect("format object")
                .remove("type");
            json!({"type":"json_schema","json_schema":schema})
        } else {
            format.clone()
        };
    }
    if out["stream"] == true {
        out["stream_options"] = json!({"include_usage":true});
    }
    Ok(out)
}

fn completed(
    message: &Value,
    usage: &Value,
    id: &str,
    model: &str,
    reason: &str,
) -> Result<Value, String> {
    if !matches!(reason, "stop" | "tool_calls" | "length") {
        return Err("Custom service did not complete successfully".into());
    }
    let mut output = Vec::new();
    if let Some(text) = message
        .get("content")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
    {
        output.push(json!({"id":format!("msg_{id}"),"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":text,"annotations":[]}]}));
    }
    if let Some(reasoning) = message
        .get("reasoning_content")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
    {
        output.push(json!({"id":format!("rs_{id}"),"type":"reasoning","summary":[{"type":"summary_text","text":reasoning}]}));
    }
    if let Some(calls) = message.get("tool_calls").and_then(Value::as_array) {
        for (index, call) in calls.iter().enumerate() {
            if call["function"]["name"].as_str().is_none_or(str::is_empty)
                || call["id"].as_str().is_none_or(str::is_empty)
                || !call["function"]["arguments"].is_string()
            {
                return Err("Incomplete custom service tool call".into());
            }
            output.push(json!({"id":format!("fc_{id}_{index}"),"type":"function_call","status":"completed","call_id":call["id"],"name":call["function"]["name"],"arguments":call["function"]["arguments"]}));
        }
    }
    let mut response = json!({"id":id,"object":"response","model":model,"status":if reason == "length" {"incomplete"} else {"completed"},"output":output});
    if reason == "length" {
        response["incomplete_details"] = json!({"reason":"max_output_tokens"});
    }
    if !usage.is_null() {
        response["usage"] = json!({"input_tokens":usage["prompt_tokens"],"output_tokens":usage["completion_tokens"],"total_tokens":usage["total_tokens"],"input_tokens_details":{"cached_tokens":usage.pointer("/prompt_tokens_details/cached_tokens").cloned().unwrap_or(json!(0))}});
    }
    Ok(response)
}

#[derive(Default, serde::Serialize)]
struct ToolCall {
    id: String,
    function: ToolFunction,
}

#[derive(Default, serde::Serialize)]
struct ToolFunction {
    name: String,
    arguments: String,
}

impl ToolCall {
    fn append(&mut self, delta: &Value) {
        if let Some(id) = delta["id"].as_str() {
            self.id.clear();
            self.id.push_str(id);
        }
        if let Some(name) = delta["function"]["name"].as_str() {
            self.function.name.push_str(name);
        }
        if let Some(arguments) = delta["function"]["arguments"].as_str() {
            // Keep capacity across deltas; copying the accumulated JSON string on
            // each token makes long tool arguments quadratic in time and allocation.
            self.function.arguments.push_str(arguments);
        }
    }
}

fn bounded_chunks(body: Body) -> impl futures_util::Stream<Item = Result<Bytes, io::Error>> {
    stream! {
        let mut chunks = body.into_data_stream();
        let mut remaining = MAX_FALLBACK_RESPONSE_BYTES;
        while let Some(chunk) = chunks.next().await {
            match chunk {
                Ok(chunk) if chunk.len() <= remaining => { remaining -= chunk.len(); yield Ok(chunk); },
                Ok(_) => { yield Err(io::Error::other("Custom service stream exceeds size limit")); return; },
                Err(_) => { yield Err(io::Error::other("Custom Chat Completions stream failed")); return; },
            }
        }
    }
}

pub(super) async fn response(response: Response, model: &str) -> Response {
    if !response.status().is_success() {
        return response;
    }
    if !is_event_stream(response.headers()) {
        let result = read_limited_body(response).await.and_then(|body| {
            let value: Value = serde_json::from_slice(&body).map_err(|error| error.to_string())?;
            let choice = value["choices"]
                .as_array()
                .and_then(|choices| choices.first())
                .ok_or("Missing custom service choice")?;
            if !choice["message"].is_object() {
                return Err("Invalid custom service message".into());
            }
            completed(
                &choice["message"],
                &value["usage"],
                value["id"].as_str().unwrap_or("resp_custom"),
                model,
                choice["finish_reason"]
                    .as_str()
                    .ok_or("Missing custom service completion reason")?,
            )
        });
        return match result {
            Ok(value) => axum::Json(value).into_response(),
            Err(message) => {
                (StatusCode::BAD_GATEWAY, axum::Json(json!({"error":{"message":message}})))
                    .into_response()
            },
        };
    }
    let model = model.to_string();
    let body = stream! {
        let id = format!("resp_{}", uuid::Uuid::new_v4().simple());
        // Bound raw bytes before SSE parsing, including unterminated frames.
        let events = bounded_chunks(response.into_body()).eventsource();
        futures_util::pin_mut!(events);
        let mut text = String::new();
        let mut reasoning = String::new();
        let mut calls = BTreeMap::<usize, ToolCall>::new();
        let mut usage = Value::Null;
        let mut finished = None;
        let mut started_text = false;
        yield Ok::<Bytes, io::Error>(encode_json_sse_chunk(&json!({"type":"response.created","response":{"id":id,"object":"response","status":"in_progress","model":model,"output":[]}})));
        while let Some(event) = events.next().await {
            let event = match event { Ok(event) => event, Err(_) => { yield Err(io::Error::other("Custom Chat Completions stream failed")); return; } };
            if event.data.trim() == "[DONE]" { break; }
            let value: Value = match serde_json::from_str(&event.data) { Ok(value) => value, Err(_) => { yield Err(io::Error::other("Invalid custom service stream JSON")); return; } };
            if !value["error"].is_null() { yield Err(io::Error::other("Custom service reported a stream error")); return; }
            if value["usage"].is_object() { usage = value["usage"].clone(); }
            let Some(choice) = value["choices"].as_array().and_then(|choices| choices.first()) else { continue; };
            let delta = &choice["delta"];
            if let Some(part) = delta["content"].as_str().filter(|text| !text.is_empty()) {
                if !started_text {
                    started_text = true;
                    yield Ok(encode_json_sse_chunk(&json!({"type":"response.output_item.added","output_index":0,"item":{"id":format!("msg_{id}"),"type":"message","role":"assistant","status":"in_progress","content":[]}})));
                    yield Ok(encode_json_sse_chunk(&json!({"type":"response.content_part.added","output_index":0,"content_index":0,"item_id":format!("msg_{id}"),"part":{"type":"output_text","text":"","annotations":[]}})));
                }
                text.push_str(part);
                yield Ok(encode_json_sse_chunk(&json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"item_id":format!("msg_{id}"),"delta":part})));
            }
            if let Some(part) = delta["reasoning_content"].as_str() { reasoning.push_str(part); }
            if let Some(parts) = delta["tool_calls"].as_array() {
                for part in parts {
                    let Some(index) = part["index"].as_u64().filter(|index| *index < 1024) else { yield Err(io::Error::other("Invalid tool-call index")); return; };
                    calls.entry(index as usize).or_default().append(part);
                }
            }
            if let Some(reason) = choice["finish_reason"].as_str() { finished = Some(reason.to_string()); }
        }
        let Some(reason) = finished else { yield Err(io::Error::other("Custom service stream ended without completion")); return; };
        let message = json!({"content":text,"reasoning_content":reasoning,"tool_calls":calls.into_values().collect::<Vec<_>>()});
        let completed = match completed(&message, &usage, &id, &model, &reason) { Ok(value) => value, Err(message) => { yield Err(io::Error::other(message)); return; } };
        for (index, item) in completed["output"].as_array().expect("output array").iter().enumerate() {
            if item["type"] == "message" {
                yield Ok(encode_json_sse_chunk(&json!({"type":"response.output_text.done","output_index":index,"content_index":0,"item_id":item["id"],"text":text})));
                yield Ok(encode_json_sse_chunk(&json!({"type":"response.content_part.done","output_index":index,"content_index":0,"item_id":item["id"],"part":item["content"][0]})));
            } else {
                yield Ok(encode_json_sse_chunk(&json!({"type":"response.output_item.added","output_index":index,"item":item})));
            }
            yield Ok(encode_json_sse_chunk(&json!({"type":"response.output_item.done","output_index":index,"item":item})));
        }
        yield Ok(encode_json_sse_chunk(&json!({"type":if reason == "length" {"response.incomplete"} else {"response.completed"},"response":completed})));
    };
    ([(header::CONTENT_TYPE, "text/event-stream")], Body::from_stream(body)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unterminated_sse_frame_is_bounded_before_parsing() {
        let chunk = Bytes::from(vec![b'x'; 1024 * 1024]);
        let chunks =
            futures_util::stream::iter((0..33).map(move |_| Ok::<_, io::Error>(chunk.clone())))
                .chain(futures_util::stream::pending());
        let response = ([(header::CONTENT_TYPE, "text/event-stream")], Body::from_stream(chunks))
            .into_response();
        let response = super::response(response, "model").await;
        let result =
            tokio::time::timeout(Duration::from_secs(5), read_limited_body(response)).await;
        assert!(result
            .expect("must fail before awaiting more bytes")
            .is_err());
    }

    #[test]
    fn tool_fragments_append_without_copying_the_existing_prefix() {
        let mut call = ToolCall::default();
        call.function.arguments.reserve(8192);
        let allocation = call.function.arguments.as_ptr();
        for _ in 0..1000 {
            call.append(&json!({"function":{"arguments":"abcd"}}));
        }
        assert_eq!(call.function.arguments, "abcd".repeat(1000));
        assert_eq!(call.function.arguments.as_ptr(), allocation);
    }

    #[test]
    fn request_preserves_model_function_schema_and_tool_history() {
        let value = request(&json!({"model":"alias","input":[
            {"role":"user","content":"read"},{"type":"function_call","call_id":"c","name":"read","arguments":"{}"},
            {"type":"function_call_output","call_id":"c","output":"done"}],
            "tools":[{"type":"function","name":"read","parameters":{"type":"object","required":["path"]}}]})).expect("valid test fixture");
        assert_eq!(value["model"], "alias");
        assert_eq!(value["messages"][1]["tool_calls"][0]["id"], "c");
        assert_eq!(value["messages"][2]["tool_call_id"], "c");
        assert_eq!(value["tools"][0]["function"]["parameters"]["required"], json!(["path"]));
    }

    #[tokio::test]
    async fn streamed_tool_fragments_reach_messages_with_complete_arguments_and_usage() {
        let chunks = [
            json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_test","function":{"name":"read","arguments":"{\"pa"}}]},"finish_reason":null}]}),
            json!({"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"th\":\"file\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":12,"completion_tokens":6}}),
        ];
        let mut raw: String = chunks
            .iter()
            .map(|chunk| format!("data: {chunk}\n\n"))
            .collect();
        raw.push_str("data: [DONE]\n\n");
        let response = ([(header::CONTENT_TYPE, "text/event-stream")], raw).into_response();
        let response = super::super::adapt(
            response,
            Prepared {
                body: Bytes::new(),
                url: String::new(),
                protocol: FallbackServiceProtocol::ChatCompletions,
                messages_downstream: true,
                restore_names: BTreeMap::new(),
            },
            "original",
        )
        .await;
        let raw = read_limited_body(response)
            .await
            .expect("valid test fixture");
        let text = String::from_utf8(raw.to_vec()).expect("valid test fixture");
        let events: Vec<Value> = text
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .map(|line| serde_json::from_str(line).expect("valid test fixture"))
            .collect();
        assert!(events
            .iter()
            .any(|event| event["content_block"]["id"] == "call_test"));
        let arguments: String = events
            .iter()
            .filter_map(|event| event["delta"]["partial_json"].as_str())
            .collect();
        assert_eq!(
            serde_json::from_str::<Value>(&arguments).expect("valid test fixture"),
            json!({"path":"file"})
        );
        assert!(events.iter().any(|event| event["type"] == "message_stop"));
        assert!(events
            .iter()
            .any(|event| event["usage"]["output_tokens"] == 6));
    }
}
