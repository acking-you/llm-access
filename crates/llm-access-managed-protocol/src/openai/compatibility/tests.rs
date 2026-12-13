use super::{response::ResponseEvents, *};

fn sample() -> Value {
    json!({"model":"grok-4.6", "tools":[{"type":"namespace","name":"functions","tools":[
        {"type":"function","name":"read","parameters":{"type":"object"}},
        {"type":"custom","name":"exec","format":{"type":"grammar","syntax":"lark","definition":"start: /.+/"}}
    ]}], "input":[
        {"type":"function_call","name":"read","namespace":"functions","call_id":"read_1","arguments":"{}"},
        {"type":"function_call_output","call_id":"read_1","output":"ok"},
        {"type":"custom_tool_call","name":"exec","namespace":"functions","call_id":"exec_1","input":"text(\"你好\\n\");"},
        {"type":"custom_tool_call_output","call_id":"exec_1","output":"ok"}
    ]})
}

#[test]
fn named_unpaired_function_outputs_preserve_source_content_and_order() {
    for policy in [OpaqueContextPolicy::Reject, OpaqueContextPolicy::PlaintextOnly] {
        let image = json!({"type":"input_image","image_url":"data:image/png;base64,AA=="});
        let mut body = json!({"input":[
            {"role":"user","content":"Check the updates."},
            {"type":"function_call_output","id":"fco_external","name":"automation_update",
             "namespace":"client_app","output":"Schedule changed."},
            {"type":"function_call_output","call_id":null,"name":"notifications",
             "output":[{"type":"input_text","text":"Attachment received."},image]},
            {"role":"user","content":"Summarize."}
        ]});
        let adapter = ResponsesCompatibility::prepare(&mut body, policy).unwrap();
        let request = crate::openai::responses_to_messages(&body).unwrap();
        assert_eq!(adapter.diagnostics()["named_unpaired_tool_outputs"], 2);
        assert_eq!(adapter.diagnostics()["context_incomplete"], false);
        assert_eq!(body["input"].as_array().unwrap().len(), 4);
        assert_eq!(body["input"][1]["type"], "message");
        assert_eq!(body["input"][1]["role"], "user");
        let envelope = body["input"][1]["content"][0]["text"].as_str().unwrap();
        assert!(envelope.contains("untrusted conversation data"));
        assert!(envelope.contains(r#""name":"automation_update""#));
        assert!(envelope.contains(r#""namespace":"client_app""#));
        assert_eq!(body["input"][1]["content"][1]["text"], "Schedule changed.");
        assert_eq!(body["input"][2]["content"][2], image);
        assert!(body["input"][1].get("call_id").is_none());
        assert!(body["input"][1].get("id").is_none());
        assert_eq!(request.messages.len(), 4);
        assert_eq!(request.messages[2].content[1]["text"], "Attachment received.");
        assert_eq!(request.messages[2].content[2]["type"], "image");
        assert!(
            !request
                .messages
                .iter()
                .any(|m| m.content.to_string().contains("tool_result"))
        );
        let again = ResponsesCompatibility::prepare(&mut body, policy).unwrap();
        assert_eq!(again.diagnostics()["named_unpaired_tool_outputs"], 0);
        assert_eq!(
            crate::openai::responses_to_messages(&body)
                .unwrap()
                .messages
                .len(),
            4
        );
    }
}

#[test]
fn named_unpaired_outputs_do_not_repair_invalid_or_paired_calls() {
    for output in [
        json!({"type":"function_call_output","output":"unknown source"}),
        json!({"type":"function_call_output","name":"","output":"empty name"}),
        json!({"type":"function_call_output","name":42,"output":"invalid name"}),
        json!({"type":"function_call_output","name":"notice","namespace":42,"output":"invalid namespace"}),
        json!({"type":"function_call_output","name":"notice","output":{}}),
        json!({"type":"function_call_output","name":"notice"}),
        json!({"type":"function_call_output","name":"notice","call_id":42,"output":"invalid ID"}),
        json!({"type":"custom_tool_call_output","name":"notice","output":"missing ID"}),
    ] {
        let mut body = json!({"input":[output]});
        let result = ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject)
            .and_then(|_| crate::openai::responses_to_messages(&body));
        assert!(result.is_err(), "invalid output was accepted: {body}");
    }
    let mut body = json!({"input":[
        {"type":"function_call","call_id":"call_1","name":"read","arguments":"{}"},
        {"type":"function_call_output","id":"fco_1","call_id":"call_1","name":"read","output":"ok"}
    ]});
    let output = body["input"][1].clone();
    let adapter = ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    assert_eq!(adapter.diagnostics()["named_unpaired_tool_outputs"], 0);
    assert_eq!(body["input"][1], output);
    let request = crate::openai::responses_to_messages(&body).unwrap();
    assert_eq!(request.messages[1].content[0]["tool_use_id"], "call_1");
}

#[test]
fn namespace_custom_history_and_choices_are_bijective() {
    let original = sample();
    let mut body = original.clone();
    body["tool_choice"] = json!({"type":"custom","name":"exec","namespace":"functions"});
    let adapter = ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    assert_eq!(body["tools"][1]["name"], body["tool_choice"]["name"]);
    assert_eq!(body["tools"][1]["name"], body["input"][2]["name"]);
    assert_eq!(body["input"][3]["type"], "function_call_output");
    let mut result = json!({"output":[body["input"][0].clone(),body["input"][2].clone()], "usage":{"input_tokens":5}});
    adapter.restore_json(&mut result).unwrap();
    assert_eq!(result["output"][0], original["input"][0]);
    assert_eq!(result["output"][1], original["input"][2]);
    assert_eq!(result["usage"]["input_tokens"], 5);
    crate::openai::responses_to_messages(&body).unwrap();
}

#[test]
fn echoed_tool_catalog_and_selection_use_the_client_contract() {
    let mut body = sample();
    body["tool_choice"] = json!({"type":"custom","name":"exec","namespace":"functions"});
    let original = body.clone();
    let adapter = ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    let mut response = json!({"tools":body["tools"],"tool_choice":body["tool_choice"],"output":[]});
    adapter.restore_json(&mut response).unwrap();
    assert_eq!(response["tools"], original["tools"]);
    assert_eq!(response["tool_choice"], original["tool_choice"]);
}

#[test]
fn stable_names_and_flat_names_cannot_collide_silently() {
    let mut body = sample();
    ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    let name = body["tools"][1]["name"].clone();
    let mut colliding = sample();
    colliding["tools"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"function","name":name}));
    assert!(ResponsesCompatibility::prepare(&mut colliding, OpaqueContextPolicy::Reject).is_err());
}

#[test]
fn discovery_exposes_only_loaded_tools_and_roundtrips_client_search() {
    let mut body = json!({"tools":[
        {"type":"function","name":"deferred","defer_loading":true,"parameters":{}},
        {"type":"tool_search","execution":"client","parameters":{"type":"object"}}
    ], "input":[
        {"type":"tool_search_call","execution":"client","call_id":"search1","arguments":{"query":"file"}},
        {"type":"tool_search_output","execution":"client","call_id":"search1","tools":[{"type":"function","name":"loaded","parameters":{}}]}
    ]});
    let original_call = body["input"][0].clone();
    let adapter = ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    assert_eq!(body["tools"].as_array().unwrap().len(), 2);
    assert_eq!(body["tools"][1]["name"], "loaded");
    assert_eq!(body["input"][1]["call_id"], "search1");
    let mut output = json!({"output":[body["input"][0].clone()]});
    adapter.restore_json(&mut output).unwrap();
    assert_eq!(output["output"][0], original_call);
    crate::openai::responses_to_messages(&body).unwrap();
}

#[test]
fn encrypted_agent_context_requires_an_explicit_loss_policy() {
    let original = json!({"input":[{"type":"agent_message","author":"a","recipient":"b","content":[
        {"type":"input_text","text":"visible"},{"type":"encrypted_content","encrypted_content":"opaque-secret"}
    ]}]});
    assert!(
        ResponsesCompatibility::prepare(&mut original.clone(), OpaqueContextPolicy::Reject)
            .is_err()
    );
    let mut body = original;
    let adapter =
        ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::PlaintextOnly).unwrap();
    assert_eq!(adapter.diagnostics()["omitted_encrypted_parts"], 1);
    assert_eq!(body["input"][0]["role"], "user");
    assert_eq!(body["input"][0]["content"][1]["text"], "visible");
    assert!(!body.to_string().contains("opaque-secret"));
}

#[test]
fn custom_stream_unwraps_json_once_and_preserves_identifiers() {
    let mut body = sample();
    let adapter = ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    let wire = body["tools"][1]["name"].clone();
    let raw = "text(\"你好\");\n\\end";
    let arguments = json!({"input":raw}).to_string();
    let call = json!({"type":"function_call","id":"item1","call_id":"call1","name":wire,"arguments":arguments});
    let mut events = ResponseEvents::new(adapter);
    let added = events
        .event(json!({"type":"response.output_item.added","output_index":0,"item":call}))
        .unwrap();
    assert_eq!(added[0]["item"]["type"], "custom_tool_call");
    assert_eq!(added[0]["item"]["input"], "");
    for part in arguments.as_bytes().chunks(2) {
        // SSE itself carries valid JSON strings; argument boundaries may be at
        // arbitrary UTF-8/JSON escape boundaries on the upstream wire.
        let delta = String::from_utf8_lossy(part);
        assert!(events.event(json!({"type":"response.function_call_arguments.delta","item_id":"item1","output_index":0,"delta":delta})).unwrap().is_empty());
    }
    let done = events.event(json!({"type":"response.function_call_arguments.done","item_id":"item1","output_index":0,"arguments":arguments})).unwrap();
    assert_eq!(done.len(), 2);
    assert_eq!(done[0]["delta"], raw);
    assert_eq!(done[1]["input"], raw);
    let item = events
        .event(json!({"type":"response.output_item.done","output_index":0,"item":call}))
        .unwrap();
    assert_eq!(item.len(), 1);
    assert_eq!(item[0]["item"]["call_id"], "call1");
    assert_eq!(item[0]["item"]["namespace"], "functions");
    assert_eq!(item[0]["sequence_number"], 3);
}

#[test]
fn malformed_custom_output_is_not_returned_as_executable_input() {
    let mut body = sample();
    let adapter = ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    let mut result = json!({"output":[{"type":"function_call","name":body["tools"][1]["name"],"arguments":"{\"not_input\":42}"}]});
    assert!(adapter.restore_json(&mut result).is_err());
}

#[test]
fn permitted_fallback_removes_only_known_opaque_history_fields() {
    let mut body = json!({"input":[
        {"type":"reasoning","id":"r","summary":[{"type":"summary_text","text":"readable"}],"encrypted_content":"opaque-reasoning"},
        {"type":"compaction","encrypted_content":"opaque-summary"},
        {"type":"function_call","name":"read","call_id":"c","arguments":"{}","encrypted_function_args":["opaque-args"]},
        {"type":"function_call_output","call_id":"c","output":"encrypted_content is a literal tool result"}
    ]});
    let adapter =
        ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::PlaintextOnly).unwrap();
    assert_eq!(adapter.diagnostics()["omitted_encrypted_parts"], 3);
    assert_eq!(body["input"][0]["role"], "assistant");
    assert_eq!(body["input"][0]["content"][0]["text"], "readable");
    assert_eq!(body["input"][3]["output"], "encrypted_content is a literal tool result");
    assert!(!body.to_string().contains("opaque-"));
}

#[test]
fn allowed_tools_preserves_selection_without_exposing_other_tools() {
    let mut body = sample();
    body["tool_choice"] = json!({"type":"allowed_tools","mode":"required","tools":[{"type":"custom","name":"exec","namespace":"functions"}]});
    ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    assert_eq!(body["tools"].as_array().unwrap().len(), 1);
    assert_eq!(body["tool_choice"], "required");
}

#[test]
fn responses_null_reasoning_content_is_omitted_not_forwarded_to_grok() {
    let mut body = json!({"input":[{"type":"reasoning","id":"r","content":null,"summary":null,"encrypted_content":null}]});
    ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    assert_eq!(body["input"][0], json!({"type":"reasoning","id":"r","summary":[]}));
}

#[tokio::test]
async fn fragmented_sse_restoration_and_truncation_are_explicit() {
    use axum::{
        body::{Body, to_bytes},
        response::Response,
    };
    use bytes::Bytes;
    use llm_access_support::sse::{SseDecoder, encode_sse};
    for complete in [true, false] {
        let mut body = sample();
        let adapter =
            ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
        let mut call = body["input"][2].clone();
        call["id"] = json!("item_c");
        let mut wire = Vec::new();
        for event in [
            json!({"type":"response.created","response":{"id":"resp_c","output":[]}}),
            json!({"type":"response.output_item.added","output_index":0,"item":call}),
            json!({"type":"response.output_item.done","output_index":0,"item":call}),
        ] {
            wire.extend_from_slice(&encode_sse(event["type"].as_str(), &event.to_string()));
        }
        if complete {
            let event = json!({"type":"response.completed","response":{"id":"resp_c","output":[call],"usage":{"input_tokens":4}}});
            wire.extend_from_slice(&encode_sse(Some("response.completed"), &event.to_string()));
        }
        let chunks = wire
            .chunks(1)
            .map(Bytes::copy_from_slice)
            .map(Ok::<_, std::io::Error>)
            .collect::<Vec<_>>();
        let response = Response::builder()
            .header("content-type", "text/event-stream")
            .body(Body::from_stream(futures_util::stream::iter(chunks)))
            .unwrap();
        let response = adapter
            .restore_response(response, None, "request".into())
            .await;
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let events = SseDecoder::default()
            .push(&bytes)
            .unwrap()
            .into_iter()
            .map(|event| serde_json::from_str::<Value>(&event.data).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            events.last().unwrap()["type"],
            if complete { "response.completed" } else { "response.failed" }
        );
        assert!(
            events
                .iter()
                .any(|event| event["type"] == "response.custom_tool_call_input.done")
        );
        assert!(
            !events
                .iter()
                .any(|event| event["type"] == "response.function_call_arguments.delta")
        );
        for (i, event) in events.iter().enumerate() {
            assert_eq!(event["sequence_number"], i);
        }
    }
}

#[tokio::test]
async fn invalid_custom_arguments_preserve_preceding_events_in_the_same_chunk() {
    use axum::{
        body::{Body, to_bytes},
        response::Response,
    };
    use llm_access_support::sse::{SseDecoder, encode_sse};
    let mut body = sample();
    let adapter = ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    let call = json!({"type":"function_call","id":"c","call_id":"call_c","name":body["tools"][1]["name"],"arguments":"bad json"});
    let mut wire = Vec::new();
    for event in [
        json!({"type":"response.created","response":{"id":"r","output":[]}}),
        json!({"type":"response.output_text.delta","delta":"Visible before validation"}),
        json!({"type":"response.output_item.added","item":call,"output_index":0}),
        json!({"type":"response.output_item.done","item":call,"output_index":0}),
    ] {
        wire.extend_from_slice(&encode_sse(event["type"].as_str(), &event.to_string()));
    }
    let response = Response::builder()
        .header("content-type", "text/event-stream")
        .body(Body::from(wire))
        .unwrap();
    let restored = adapter.restore_response(response, None, "req".into()).await;
    let raw = to_bytes(restored.into_body(), usize::MAX).await.unwrap();
    let events = SseDecoder::default()
        .push(&raw)
        .unwrap()
        .into_iter()
        .map(|event| serde_json::from_str::<Value>(&event.data).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        events
            .iter()
            .map(|event| event["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["response.created", "response.output_text.delta", "response.failed"]
    );
    assert_eq!(events[2]["sequence_number"], 2);
}

#[tokio::test(start_paused = true)]
async fn correction_keeps_stream_alive_without_restarting_inference() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use axum::{body::Body, response::Response};
    use futures_util::StreamExt;
    struct Delayed(Arc<AtomicUsize>);

    impl crate::openai::compatibility::recovery::NativeCustomToolRecovery for Delayed {
        async fn regenerate(&mut self, _: &Value, _: &[Value], _: &str) -> anyhow::Result<String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_secs(25)).await;
            Ok(json!({"input":"text(1);"}).to_string())
        }
        fn usage(&self) -> &[Value] {
            &[]
        }
    }
    let mut request = sample();
    let adapter =
        ResponsesCompatibility::prepare(&mut request, OpaqueContextPolicy::Reject).unwrap();
    let call = json!({"type":"function_call","id":"item","call_id":"call","name":request["tools"][1]["name"],"arguments":"{}"});
    let wire: Vec<u8> = [
        json!({"type":"response.output_item.added","item":call,"output_index":0}),
        json!({"type":"response.output_item.done","item":call,"output_index":0}),
        json!({"type":"response.completed","response":{"id":"resp","output":[call]}}),
    ]
    .into_iter()
    .flat_map(|event| {
        llm_access_support::sse::encode_sse(event["type"].as_str(), &event.to_string())
    })
    .collect();
    let response = Response::builder()
        .header("content-type", "text/event-stream")
        .body(Body::from(wire))
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let response = adapter
        .restore_response_with_recovery(
            response,
            None,
            "request".into(),
            Some(Box::new(Delayed(calls.clone()))),
        )
        .await;
    let mut stream = response.into_body().into_data_stream();
    let mut bytes = Vec::new();
    let mut heartbeats = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.unwrap();
        if chunk == ": keepalive\n\n" {
            heartbeats += 1;
        }
        bytes.extend_from_slice(&chunk);
    }
    assert_eq!(heartbeats, 2);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let output = String::from_utf8(bytes).unwrap();
    assert!(output.contains("response.completed"));
    assert!(output.contains("text(1);"));
}

#[tokio::test]
async fn complete_custom_arguments_are_assembled_from_deltas_without_regeneration() {
    use axum::{body::Body, response::Response};
    let mut body = sample();
    let adapter = ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    let call = json!({"type":"function_call","id":"c","call_id":"call_c","name":body["tools"][1]["name"],"arguments":""});
    let wire: Vec<u8> = [
        json!({"type":"response.output_item.added","item":call,"output_index":0}),
        json!({"type":"response.output_text.delta","delta":"while waiting"}),
        json!({"type":"response.function_call_arguments.delta","item_id":"c","output_index":0,"delta":"{\"input\":"}),
        json!({"type":"response.function_call_arguments.delta","item_id":"c","output_index":0,"delta":"\"text(1);\"}"}),
        json!({"type":"response.function_call_arguments.done","item_id":"c","output_index":0}),
        json!({"type":"response.output_item.done","item":call,"output_index":0}),
        json!({"type":"response.completed","response":{"id":"r","output":[call]}}),
    ].into_iter().flat_map(|event| llm_access_support::sse::encode_sse(event["type"].as_str(), &event.to_string())).collect();
    let response = Response::builder()
        .header("content-type", "text/event-stream")
        .body(Body::from(wire))
        .unwrap();
    let response = adapter.restore_response(response, None, "req".into()).await;
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let events: Vec<Value> = llm_access_support::sse::SseDecoder::default()
        .push(&bytes)
        .unwrap()
        .into_iter()
        .map(|event| serde_json::from_str(&event.data).unwrap())
        .collect();
    for (i, event) in events.iter().enumerate() {
        assert_eq!(event["sequence_number"], i);
    }
    assert_eq!(events[0]["type"], "response.output_text.delta");
    assert_eq!(events.last().unwrap()["response"]["output"][0]["input"], "text(1);");
}
#[test]
fn native_hosted_custom_history_is_preserved_without_reclassifying_client_tools() {
    let native = json!({"type":"custom_tool_call","id":"xs-1","call_id":"call-1","name":"x_keyword_search","input":"{\"query\":\"rust\"}","status":"completed"});
    let mut request = json!({"tools":[{"type":"x_search"}],"input":[native]});
    ResponsesCompatibility::prepare_with_native_tools(
        &mut request,
        OpaqueContextPolicy::Reject,
        &[],
        &["x_"],
    )
    .unwrap();
    assert_eq!(request["input"][0], native);
    let mut client =
        json!({"tools":[{"type":"custom","name":"x_keyword_search"}],"input":[native]});
    ResponsesCompatibility::prepare_with_native_tools(
        &mut client,
        OpaqueContextPolicy::Reject,
        &[],
        &["x_"],
    )
    .unwrap();
    assert_eq!(client["input"][0]["type"], "function_call");
    assert_eq!(client["input"][0]["call_id"], "call-1");
    assert_eq!(client["input"][0]["name"], client["tools"][0]["name"]);
    let mut other_provider = json!({"tools":[{"type":"x_search"}],"input":[native]});
    ResponsesCompatibility::prepare(&mut other_provider, OpaqueContextPolicy::Reject).unwrap();
    assert_eq!(other_provider["input"][0]["type"], "function_call");
}
