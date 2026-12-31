use bytes::Bytes;
use llm_access_sse::SseDecoder;
use serde_json::json;

use super::*;

fn request(value: Value) -> Request<Body> {
    Request::post("/v1/responses")
        .body(Body::from(value.to_string()))
        .expect("fixture")
}

async fn body(value: Response) -> Value {
    let bytes = to_bytes(value.into_body(), 64 * 1024).await.expect("body");
    serde_json::from_slice(&bytes).expect("JSON")
}

#[tokio::test]
async fn late_context_and_valid_images_remain_portable_to_messages_fallback() {
    let req = request(json!({"model":"claude-opus-5-6","input":[
        {"role":"system","content":"base"},
        {"role":"user","content":[{"type":"input_image","image_url":"DATA:IMAGE/JPG;BASE64,AA=="}]},
        {"type":"function_call","name":"read","arguments":"{}","call_id":"a"},
        {"role":"system","content":"later"},
        {"type":"function_call_output","call_id":"a","output":[
            {"type":"image_url","image_url":{"url":"data:image/png;base64,AA=="}}
        ]}
    ]}));
    let (request, _) = prepare(req, 8192).await.expect("bridge");
    let bytes = to_bytes(request.into_body(), 8192).await.expect("body");
    let body: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(body["system"], "base");
    assert_eq!(
        body["messages"][0]["content"][0],
        json!({"type":"image","source":{"type":"base64","media_type":"image/jpeg","data":"AA=="}})
    );
    assert_eq!(body["messages"][2], json!({"role":"system","content":"later"}));
    assert_eq!(
        body["messages"][3]["content"][0]["content"][0],
        json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":"AA=="}})
    );
}

#[tokio::test]
async fn malformed_inline_data_is_deferred_only_for_tool_reconciliation() {
    let invalid = json!({"type":"input_image","image_url":"data:text/plain;base64,AA=="});
    let user = request(json!({"model":"example","input":[{"role":"user","content":[invalid]}]}));
    assert!(prepare(user, 8192).await.is_err());
    let orphan = request(json!({"model":"example","input":[
        {"type":"function_call_output","call_id":"unpaired","output":[invalid]},
        {"role":"user","content":"next"}
    ]}));
    let (request, _) = prepare(orphan, 8192).await.expect("defer until pairing");
    let bytes = to_bytes(request.into_body(), 8192).await.expect("body");
    let body: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(body["messages"][0]["content"][0]["content"][0]["type"], "image_url");
}

#[tokio::test]
async fn structured_history_and_client_tools_round_trip_without_losing_usage() {
    let input = request(json!({
        "model":"claude-sonnet-4-6","instructions":"You are helpful.","store":false,
        "input":[
            {"type":"message","role":"user","content":[{"type":"input_text","text":"time?"}]},
            {"type":"function_call","name":"read_time","arguments":"{}","call_id":"c1"},
            {"type":"function_call_output","output":"noon","call_id":"c1"}
        ],
        "tools":[{"type":"function","name":"read_time","parameters":{"type":"object","properties":{}}}],
        "max_output_tokens":123,"reasoning":{"effort":"high"},
        "text":{"format":{"type":"json_schema","name":"time","schema":{"type":"object"}}}
    }));
    let (request, reply) = prepare(input, 8192).await.expect("valid history");
    let (parts, payload) = request.into_parts();
    assert_eq!(parts.uri, "/v1/messages");
    let bytes = to_bytes(payload, 8192).await.expect("request bytes");
    assert_eq!(parts.headers[header::CONTENT_LENGTH], bytes.len().to_string());
    let value: Value = serde_json::from_slice(&bytes).expect("Messages");
    assert_eq!(value["system"], "You are helpful.");
    assert_eq!(value["max_tokens"], 123);
    assert_eq!(value["output_config"]["effort"], "high");
    assert_eq!(value["output_config"]["format"]["type"], "json_schema");
    let wire = &value["tools"][0]["name"];
    assert_eq!(&value["messages"][1]["content"][0]["name"], wire);
    assert_eq!(value["messages"][2]["content"][0]["tool_use_id"], "c1");
    let response = Json(json!({
        "role":"assistant","type":"message","stop_reason":"tool_use",
        "content":[{"type":"tool_use","id":"c2","name":wire,"input":{}}],
        "usage":{"input_tokens":8,"output_tokens":4}
    }))
    .into_response();
    let result = body(reply.finish(response, "test".into()).await).await;
    assert_eq!(result["object"], "response");
    assert_eq!(result["status"], "completed");
    assert_eq!(result["output"][0]["type"], "function_call");
    assert_eq!(result["output"][0]["name"], "read_time");
    assert_eq!(result["output"][0]["call_id"], "c2");
    assert_eq!(result["usage"]["output_tokens"], 4);
}

#[tokio::test]
async fn fragmented_stream_never_reports_truncation_as_success() {
    for complete in [true, false] {
        let (_, reply) =
            prepare(request(json!({"model":"sonnet","input":"hello","stream":true})), 4096)
                .await
                .expect("request");
        let mut messages = vec![
            json!({"type":"message_start","message":{"id":"m","usage":{"input_tokens":2}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"你好"}}),
        ];
        if complete {
            messages.extend([
                json!({"type":"content_block_stop","index":0}),
                json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}),
                json!({"type":"message_stop"}),
            ]);
        }
        let data: String = messages
            .iter()
            .map(|event| format!("data: {event}\r\n\r\n"))
            .collect();
        let chunks: Vec<_> = data
            .as_bytes()
            .chunks(5)
            .map(|chunk| Ok::<_, std::io::Error>(Bytes::copy_from_slice(chunk)))
            .collect();
        let response = Response::builder()
            .header(header::CONTENT_TYPE, "text/event-stream")
            .body(Body::from_stream(futures_util::stream::iter(chunks)))
            .expect("response");
        let converted = reply.finish(response, "stream".into()).await;
        assert_eq!(converted.status(), StatusCode::OK);
        let bytes = to_bytes(converted.into_body(), 64 * 1024)
            .await
            .expect("body");
        let events = SseDecoder::default().push(&bytes).expect("SSE");
        let values: Vec<Value> = events
            .iter()
            .map(|event| serde_json::from_str(&event.data).expect("event"))
            .collect();
        assert_eq!(values.first().expect("start")["type"], "response.created");
        assert!(values
            .iter()
            .any(|v| v["type"] == "response.output_text.delta" && v["delta"] == "你好"));
        assert!(values
            .windows(2)
            .all(|pair| pair[0]["sequence_number"].as_u64() < pair[1]["sequence_number"].as_u64()));
        assert_eq!(
            values.last().expect("end")["type"],
            if complete { "response.completed" } else { "response.failed" }
        );
        assert_eq!(
            values
                .iter()
                .filter(|v| v["type"] == "response.completed")
                .count(),
            usize::from(complete)
        );
    }
}

#[tokio::test]
async fn invalid_or_unavailable_context_fails_before_dispatch_and_retry_hints_survive() {
    for invalid in [
        json!({"previous_response_id":"resp_1"}),
        json!({"store":true}),
        json!({"stream":"yes"}),
        json!({"max_output_tokens":-1}),
    ] {
        let mut input = json!({"model":"sonnet","input":"test"});
        input
            .as_object_mut()
            .expect("object")
            .extend(invalid.as_object().expect("fields").clone());
        let Err(rejection) = prepare(request(input), 4096).await else {
            panic!("invalid request accepted")
        };
        assert_eq!(rejection.status(), StatusCode::BAD_REQUEST);
        assert!(body(normalize_error(rejection).await).await["error"]["param"].is_string());
    }
    let Err(rejection) =
        prepare(request(json!({"model":"sonnet","input":"x".repeat(200)})), 128).await
    else {
        panic!("oversized input")
    };
    assert_eq!(rejection.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let response = Response::builder()
        .status(429)
        .header(header::RETRY_AFTER, "15")
        .body(Body::from(r#"{"error":{"message":"Please retry"}}"#))
        .expect("response");
    let converted = normalize_error(response).await;
    assert_eq!(converted.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(converted.headers()[header::RETRY_AFTER], "15");
    assert_eq!(body(converted).await["error"]["type"], "rate_limit_error");
}
