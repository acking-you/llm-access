use std::{collections::VecDeque, sync::Arc};

use axum::{body::Body, response::Response};
use parking_lot::Mutex;

use super::*;
use crate::{
    anthropic::schema::MessagesRequest,
    monitor::{CompletedRequest, RequestStatus},
    openai::compatibility::{OpaqueContextPolicy, ResponsesCompatibility},
    provider::{Provider, RequestContext},
    server::{
        dispatch::{ProviderRequest, dispatch_with_recovery},
        telemetry::{RequestMonitorGuard, monitor_response_body},
    },
};

struct Stub {
    replies: Mutex<VecDeque<(Value, bool)>>,
    requests: Mutex<Vec<(Value, RequestContext)>>,
}

#[async_trait::async_trait]
impl Provider for Stub {
    fn name(&self) -> &'static str {
        "fixture"
    }
    fn supported_models(&self) -> Vec<String> {
        vec!["grok-4.6".into()]
    }
    async fn handle_messages(&self, _: MessagesRequest, _: RequestContext) -> Response {
        unreachable!()
    }
    async fn handle_count_tokens(&self, _: MessagesRequest, _: RequestContext) -> Response {
        unreachable!()
    }
    async fn handle_responses(
        &self,
        body: Value,
        _: String,
        context: RequestContext,
        headers: HeaderMap,
    ) -> Response {
        if context.req_id.starts_with("tool-correction-") {
            assert_ne!(context.session_id.as_deref(), Some("original-session"));
            assert!(!headers.contains_key("x-grok-conv-id"));
        }
        self.requests.lock().push((body, context.clone()));
        let (value, stream) = self
            .replies
            .lock()
            .pop_front()
            .expect("unexpected provider invocation");
        let mut usage = OpenAiResponsesUsageTracker::default();
        let (input, cached, output) = usage.push(value.to_string().as_bytes());
        if let Some(monitor) = &context.monitor {
            if let Some(details) = usage.provider_usage_details() {
                monitor.provider_usage_details_updated(&context.req_id, details);
            }
            monitor.usage_updated_with_cache(&context.req_id, input, cached, Some(0), output);
            if let Some(write) = value
                .pointer("/usage/input_tokens_details/cache_write_tokens")
                .and_then(Value::as_u64)
            {
                monitor.usage_provenance_updated(&context.req_id, crate::usage::UsageProvenance {
                    input_tokens: value["usage"]["input_tokens"].as_u64(),
                    output_tokens: output,
                    cache_read_tokens: cached,
                    cache_write_tokens: Some(write),
                    reasoning_tokens: Some(0),
                    ..Default::default()
                });
            }
        }
        if stream {
            let bytes = stream_response(&value);
            // Include UTF-8 and JSON escape boundaries across network chunks.
            let chunks: Vec<_> = bytes
                .chunks(7)
                .map(|chunk| Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(chunk)))
                .collect();
            Response::builder()
                .header("content-type", "text/event-stream")
                .body(Body::from_stream(futures_util::stream::iter(chunks)))
                .unwrap()
        } else {
            Response::builder()
                .header("content-type", "application/json")
                .body(Body::from(value.to_string()))
                .unwrap()
        }
    }
}

#[tokio::test]
async fn correction_preserves_cursor_cache_write_accounting() {
    let original = request();
    let mut normalized = original.clone();
    ResponsesCompatibility::prepare(&mut normalized, OpaqueContextPolicy::Reject).unwrap();
    let name = &normalized["tools"][1]["name"];
    let replies = ["{}", "{\"input\":\"text(1);\"}"].map(|arguments| {
        let mut response = reply(name, arguments);
        response["usage"]["input_tokens_details"]["cache_write_tokens"] = json!(3);
        (response, false)
    });
    let stub = Arc::new(Stub {
        replies: Mutex::new(replies.into()),
        requests: Mutex::new(Vec::new()),
    });
    let (output, completion) = run(stub, original).await;
    assert_eq!(completion.input_tokens, Some(10));
    assert_eq!(completion.cache_read_tokens, Some(4));
    assert_eq!(completion.cache_write_tokens, Some(6));
    assert_eq!(completion.usage_provenance.unwrap().uncached_input(), Some(10));
    let value: Value = serde_json::from_str(&output).unwrap();
    assert_eq!(value["usage"]["input_tokens"], 20);
    assert_eq!(value["usage"]["input_tokens_details"]["cache_write_tokens"], 6);
}

fn stream_response(response: &Value) -> Vec<u8> {
    let mut events =
        vec![json!({"type":"response.created", "response":{"id":"resp_original","output":[]}})];
    for (index, item) in response["output"].as_array().unwrap().iter().enumerate() {
        let mut added = item.clone();
        if item["type"] == "function_call" {
            added["arguments"] = json!("");
        }
        events.push(json!({"type":"response.output_item.added","output_index":index,"item":added}));
        if item["type"] == "function_call" {
            events.push(json!({"type":"response.function_call_arguments.delta","item_id":item["id"],"output_index":index,"delta":item["arguments"]}));
            events.push(json!({"type":"response.function_call_arguments.done","item_id":item["id"],"output_index":index,"arguments":item["arguments"]}));
        }
        events.push(json!({"type":"response.output_item.done","output_index":index,"item":item}));
    }
    events.push(json!({"type":"response.completed","response":response}));
    events
        .into_iter()
        .flat_map(|event| {
            llm_access_support::sse::encode_sse(event["type"].as_str(), &event.to_string())
        })
        .collect()
}

fn request() -> Value {
    json!({"model":"grok-4.6","stream":true,"input":[
        {"role":"user","content":"execute once"},
        {"type":"function_call","name":"read","call_id":"prior_call","arguments":"{}"},
        {"type":"function_call_output","call_id":"prior_call","output":"prior result"}
    ],"tools":[{"type":"function","name":"read","parameters":{"type":"object"}},
        {"type":"namespace","name":"functions","tools":[{"type":"custom","name":"exec"}]}]})
}

fn reply(name: &Value, arguments: &str) -> Value {
    json!({"id":"resp_original","object":"response","status":"completed","output":[
        {"type":"message","id":"msg_original","role":"assistant","content":[{"type":"output_text","text":"I will run it once."}]},
        {"type":"function_call","id":"item_original","call_id":"call_original","name":name,"arguments":arguments}
    ],"usage":{"input_tokens":10,"output_tokens":3,"total_tokens":13,"input_tokens_details":{"cached_tokens":2},"cost_in_usd_ticks":7}})
}

async fn run(stub: Arc<Stub>, original: Value) -> (String, CompletedRequest) {
    let mut body = original;
    let adapter = ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    let (monitor, mut completions) = MonitorHandle::with_completion_channel();
    monitor.request_started(
        monitor
            .try_reserve_completion()
            .expect("completion capacity"),
        "original-request",
        Some("original-session".into()),
        EndpointKind::Responses,
    );
    let context = RequestContext {
        req_id: "original-request".into(),
        client_request_id: Some("client-original".into()),
        stainless_helper: None,
        session_id: Some("original-session".into()),
        provider: "fixture".into(),
        monitor: Some(monitor.clone()),
        managed_context: None,
        claude_code: Default::default(),
        hold_http_until_live_open: true,
    };
    let mut headers = HeaderMap::new();
    headers.insert("x-grok-conv-id", "original-session".parse().unwrap());
    let mut response = dispatch_with_recovery(
        stub,
        None,
        "grok-4.6".into(),
        context,
        ProviderRequest::Responses {
            body: body.clone(),
            headers: headers.clone(),
        },
    )
    .await;
    let target = response
        .extensions_mut()
        .remove::<RecoveryTarget>()
        .unwrap();
    let response = adapter
        .restore_response_with_recovery(
            response,
            Some(monitor.clone()),
            "original-request".into(),
            Some(Box::new(ToolRecovery::new(target, body, headers))),
        )
        .await;
    let response = monitor_response_body(
        response,
        RequestMonitorGuard::new(Some(monitor), "original-request".into()),
    );
    let bytes = axum::body::to_bytes(response.into_body(), MAX_RESPONSE_BYTES)
        .await
        .unwrap();
    (String::from_utf8(bytes.to_vec()).unwrap(), completions.try_recv().unwrap())
}

#[tokio::test]
async fn malformed_tool_is_regenerated_once_with_history_ids_and_usage_preserved() {
    for stream in [false, true] {
        let original = request();
        let mut normalized = original.clone();
        ResponsesCompatibility::prepare(&mut normalized, OpaqueContextPolicy::Reject).unwrap();
        let name = &normalized["tools"][1]["name"];
        let raw = "text(\"你好\\n\");\n";
        let stub = Arc::new(Stub {
            replies: Mutex::new(VecDeque::from([
                (reply(name, "{\"input\":42}"), stream),
                (reply(name, &json!({"input":raw}).to_string()), false),
            ])),
            requests: Mutex::new(Vec::new()),
        });
        let (output, completion) = run(stub.clone(), original).await;
        assert_eq!(completion.status, RequestStatus::Completed, "{output}");
        assert_eq!(completion.input_tokens, Some(16));
        assert_eq!(completion.output_tokens, Some(6));
        assert_eq!(completion.cache_read_tokens, Some(4));
        assert_eq!(
            completion.provider_usage_details.as_ref().unwrap()["samples"]
                .as_array()
                .unwrap()
                .last()
                .unwrap()["usage"]["cost_in_usd_ticks"],
            14
        );
        let terminal = if stream {
            let mut decoder = llm_access_support::sse::SseDecoder::new(MAX_RESPONSE_BYTES);
            let events: Vec<Value> = decoder
                .push(output.as_bytes())
                .unwrap()
                .into_iter()
                .map(|frame| serde_json::from_str(&frame.data).unwrap())
                .collect();
            for (i, event) in events.iter().enumerate() {
                assert_eq!(event["sequence_number"], i);
            }
            assert_eq!(
                events
                    .iter()
                    .filter(|event| event["type"] == "response.custom_tool_call_input.done")
                    .count(),
                1
            );
            assert_eq!(
                events
                    .iter()
                    .filter(|event| event["type"] == "response.output_item.done"
                        && event["item"]["type"] == "custom_tool_call")
                    .count(),
                1
            );
            events.last().unwrap()["response"].clone()
        } else {
            serde_json::from_str(&output).unwrap()
        };
        assert_eq!(terminal["output"][1]["type"], "custom_tool_call");
        assert_eq!(terminal["output"][1]["id"], "item_original");
        assert_eq!(terminal["output"][1]["call_id"], "call_original");
        assert_eq!(terminal["output"][1]["namespace"], "functions");
        assert_eq!(terminal["output"][1]["input"], raw);
        assert_eq!(terminal["usage"]["input_tokens"], 20);
        assert_eq!(terminal["usage"]["cost_in_usd_ticks"], 14);
        // The subsequent tool result still pairs with the original call ID.
        let mut continuation = request();
        continuation["input"].as_array_mut().unwrap().extend([
            terminal["output"][1].clone(),
            json!({"type":"custom_tool_call_output", "call_id":"call_original", "output":"executed once"}),
        ]);
        ResponsesCompatibility::prepare(&mut continuation, OpaqueContextPolicy::Reject).unwrap();
        crate::openai::responses_to_messages(&continuation).unwrap();
        let requests = stub.requests.lock();
        assert_eq!(requests.len(), 2);
        let correction = &requests[1].0;
        assert_eq!(correction["tools"].as_array().unwrap().len(), 1);
        assert_eq!(correction["tool_choice"], json!({"type":"function","name":name}));
        assert_eq!(correction["parallel_tool_calls"], false);
        for i in 0..3 {
            assert_eq!(correction["input"][i], normalized["input"][i]);
        }
        assert_eq!(correction["input"][3]["content"][0]["text"], "I will run it once.");
        assert_eq!(
            completion.responses_adaptation.unwrap()["tool_recovery_attempts"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }
}

#[test]
fn cancelling_a_correction_retains_partial_usage_in_the_parent() {
    let (parent, mut finished) = MonitorHandle::with_completion_channel();
    parent.request_started(
        parent
            .try_reserve_completion()
            .expect("completion capacity"),
        "parent",
        None,
        EndpointKind::Responses,
    );
    parent.usage_updated("parent", Some(10), Some(2));
    let (monitor, completions) = MonitorHandle::with_completion_channel();
    monitor.request_started(
        monitor
            .try_reserve_completion()
            .expect("completion capacity"),
        "correction",
        None,
        EndpointKind::Responses,
    );
    monitor.usage_updated("correction", Some(20), None);
    drop(RecoveryAttempt {
        monitor,
        completions,
        id: "correction".into(),
        parent: Some(parent.clone()),
        parent_id: "parent".into(),
    });
    parent.request_abandoned("parent", "client disconnected");
    let completed = finished.try_recv().unwrap();
    assert_eq!(completed.status, RequestStatus::Abandoned);
    assert_eq!(completed.input_tokens, Some(30));
    assert_eq!(completed.output_tokens, None);
    assert_eq!(
        completed.responses_adaptation.unwrap()["tool_recovery_attempts"][0]["error"],
        "custom-tool correction cancelled"
    );
}

#[tokio::test]
async fn correction_budget_is_bounded_and_invalid_input_never_becomes_executable() {
    let original = request();
    let mut normalized = original.clone();
    ResponsesCompatibility::prepare(&mut normalized, OpaqueContextPolicy::Reject).unwrap();
    let invalid = reply(&normalized["tools"][1]["name"], "{}");
    let stub = Arc::new(Stub {
        replies: Mutex::new(VecDeque::from([
            (invalid.clone(), true),
            (invalid.clone(), false),
            (invalid, true),
        ])),
        requests: Mutex::new(Vec::new()),
    });
    let (output, completion) = run(stub.clone(), original).await;
    assert_eq!(stub.requests.lock().len(), 3);
    assert_eq!(completion.status, RequestStatus::Failed);
    assert!(output.contains("response.failed"));
    assert!(!output.contains("custom_tool_call"), "{output}");
    assert_eq!(completion.input_tokens, Some(24));
    assert_eq!(
        completion.responses_adaptation.unwrap()["tool_recovery_attempts"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}
