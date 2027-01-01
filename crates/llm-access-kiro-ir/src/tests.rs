use llm_access_kiro_wire::wire::{KiroDocument, KiroImage, ReasoningContent, ToolUseEntry};
use serde_json::{json, Value};

use super::*;

fn compile(plan: EffectiveRequest) -> Value {
    let encoded = plan.compile(Some("test-profile")).expect("compile");
    let refreshed = encoded
        .body_for_profile(Some("changed"))
        .expect("profile refresh");
    let updated: Value = serde_json::from_slice(&refreshed).expect("refreshed JSON");
    assert_eq!(updated["profileArn"], "changed");
    serde_json::from_slice(&encoded).expect("compiled JSON")
}

fn conversation() -> Arc<Conversation> {
    let mut ir = Conversation::single("model-1", "session", "read".into());
    ir.instructions = Some("instruction".into());
    ir.session.spec = true;
    ir.session.continuation = Some("agent".into());
    ir.history.push(Turn::User(std::mem::take(&mut ir.current)));
    ir.history.push(Turn::Assistant(Assistant {
        message_id: None,
        parts: vec![AssistantPart::Call(
            ToolUseEntry::new("read1", "read").with_input(json!({"reasoningContent":"argument"})),
        )],
    }));
    ir.current.push(UserPart::Output(Output {
        id: "read1".into(),
        text: String::new(),
        failed: false,
        media: vec![
            Media::Image(KiroImage::from_base64("png", "abc")),
            Media::Document(KiroDocument::from_base64("test", "pdf", "xyz")),
        ],
    }));
    Arc::new(ir)
}

#[test]
fn parallel_outputs_precede_all_media_and_user_text_in_current_and_historical_turns() {
    for history in [false, true] {
        let mut request = conversation().as_ref().clone();
        let Some(Turn::Assistant(assistant)) = request.history.last_mut() else {
            panic!("assistant fixture")
        };
        assistant
            .parts
            .push(AssistantPart::Call(ToolUseEntry::new("bash2", "bash")));
        request.current.push(UserPart::Text("interleaved".into()));
        request.current.push(UserPart::Output(Output {
            id: "bash2".into(),
            text: "command failed".into(),
            failed: true,
            media: vec![Media::Image(KiroImage::from_base64("png", "two"))],
        }));
        request.current.push(UserPart::Text("after".into()));
        if history {
            request
                .history
                .push(Turn::User(std::mem::take(&mut request.current)));
            request.history.push(Turn::Assistant(Assistant {
                message_id: None,
                parts: vec![AssistantPart::Text("done".into())],
            }));
            request.current.push(UserPart::Text("continue".into()));
        }
        let mut plan = EffectiveRequest::new(request.into(), Protocol::Responses);
        plan.thinking_prefix = Some("prefix".into());
        let response = compile(plan);
        let items = response["input"].as_array().expect("items");
        assert_eq!(items[3]["call_id"], "read1");
        assert_eq!(
            items[4],
            json!({"type":"function_call_output","call_id":"bash2","output":"command failed"})
        );
        let content = items[5]["content"].as_array().expect("user content");
        let offset = usize::from(!history);
        assert_eq!(content.len(), offset + 5);
        if !history {
            assert_eq!(content[0]["text"], "prefix");
        }
        assert_eq!(content[offset]["type"], "input_image");
        assert_eq!(content[offset + 1]["type"], "input_file");
        assert_eq!(content[offset + 2]["text"], "interleaved");
        assert_eq!(content[offset + 3]["image_url"], "data:image/png;base64,two");
        assert_eq!(content[offset + 4]["text"], "after");
        if history {
            assert_eq!(items[6]["content"], "done");
        }
    }
}

#[test]
fn independent_wires_preserve_semantics_without_cross_transport_padding() {
    let snapshot = conversation();
    let generate = compile(EffectiveRequest::new(snapshot.clone(), Protocol::Generate));
    let mut plan = EffectiveRequest::new(snapshot.clone(), Protocol::Responses);
    plan.controls = Reasoning {
        mode: Some("adaptive".into()),
        effort: Some("high".into()),
        summary: Some("summarized".into()),
        ..Default::default()
    };
    let responses = compile(plan);
    assert_eq!(
        generate["conversationState"]["history"][1]["assistantResponseMessage"]["content"],
        " "
    );
    assert_eq!(
        generate["conversationState"]["currentMessage"]["userInputMessage"]["content"],
        "(document attached)"
    );
    assert_eq!(generate["systemPrompt"], "instruction");
    assert!(generate.get("input").is_none());
    assert_eq!(responses["instructions"], "instruction");
    assert!(responses.get("conversationState").is_none());
    assert_eq!(responses["metadata"]["kiro:mode_identifier"], "spec");
    assert_eq!(responses["metadata"]["kiro:agent_continuation_id"], "agent");
    assert_eq!(
        responses["reasoning"],
        json!({"effort":"high","type":"adaptive","summary":"summarized"})
    );
    let items = responses["input"].as_array().expect("input");
    assert_eq!(items.len(), 4);
    assert_eq!(items[1]["type"], "function_call");
    assert_eq!(items[2], json!({"type":"function_call_output","call_id":"read1","output":""}));
    assert_eq!(items[3]["content"][0]["type"], "input_image");
    assert_eq!(items[3]["content"][1]["type"], "input_file");
    assert!(!responses.to_string().contains("(empty result)"));
    assert_eq!(responses["profileArn"], "test-profile");
    assert_eq!(Arc::strong_count(&snapshot), 1);
}

#[test]
fn disabled_instruction_field_keeps_the_original_messages_in_order() {
    for protocol in [Protocol::Responses, Protocol::Generate] {
        let snapshot = conversation();
        let (field, history) = match protocol {
            Protocol::Responses => ("instructions", "/input"),
            Protocol::Generate => ("systemPrompt", "/conversationState/history"),
        };
        let enabled = EffectiveRequest::new(snapshot.clone(), protocol);
        let with_field = compile(enabled.clone());
        let mut disabled = enabled;
        disabled.system_field = false;
        let fallback = compile(disabled.clone());
        assert!(fallback.get(field).is_none());
        let messages = fallback
            .pointer(history)
            .and_then(Value::as_array)
            .expect("messages");
        match protocol {
            Protocol::Responses => {
                assert_eq!(messages[0], json!({"role":"user","content":"instruction"}));
                assert_eq!(messages[1], json!({"role":"assistant","content":INSTRUCTION_ACK}));
            },
            Protocol::Generate => {
                assert_eq!(messages[0]["userInputMessage"]["content"], "instruction");
                assert_eq!(messages[1]["assistantResponseMessage"]["content"], INSTRUCTION_ACK);
            },
        }
        assert_eq!(
            &messages[2..],
            with_field
                .pointer(history)
                .and_then(Value::as_array)
                .expect("original")
        );
        Arc::make_mut(&mut disabled.conversation).instructions = None;
        let absent = compile(disabled);
        assert!(absent.get(field).is_none());
        assert_eq!(absent.pointer(history), with_field.pointer(history));
        assert_eq!(snapshot.instructions.as_deref(), Some("instruction"));
    }
}

#[test]
fn edits_and_continuation_are_scoped_to_the_selected_attempt() {
    let mut source = conversation();
    Arc::make_mut(&mut source).history.insert(
        1,
        Turn::Assistant(Assistant {
            message_id: None,
            parts: vec![AssistantPart::Reasoning(ReasoningContent::RedactedContent {
                redacted_content: "sealed".into(),
            })],
        }),
    );
    for protocol in [Protocol::Generate, Protocol::Responses] {
        let mut plan = EffectiveRequest::new(source.clone(), protocol);
        plan.apply_budget(vec![Edit::Shorten("read1".into(), "short".into())]);
        let mut encoded = plan.compile(None).expect("compile");
        assert!(encoded.without_reasoning());
        assert!(!encoded.without_reasoning());
        let text = std::str::from_utf8(&encoded).expect("utf8");
        assert!(text.contains("argument") && text.contains("short") && !text.contains("sealed"));
        let mut next = encoded.plan().clone();
        next.advance(
            vec![AssistantMessage::new("")
                .with_tool_uses(vec![ToolUseEntry::new("call2", "web_search")])],
            vec![ToolResult::success("call2", "found")],
            true,
        );
        let out = compile(next);
        assert!(out.to_string().contains("found"));
        let original = compile(EffectiveRequest::new(source.clone(), protocol)).to_string();
        assert!(
            original.contains("sealed")
                && !original.contains("short")
                && !original.contains("found")
        );
    }
}

#[test]
fn reasoning_matches_ide_1_5_49_reference_outputs() {
    // Existing reference cases from bundle SHA-256
    // 96c33041490731910fcfe66d6e4aeeaf2530f41857622ae7231203a88b9dabe6.
    let cases: Vec<Value> = serde_json::from_str(include_str!("responses_reasoning_1_5_49.json"))
        .expect("IDE reference outputs");
    for case in cases {
        let mut plan = EffectiveRequest::new(conversation(), Protocol::Responses);
        // Translate the historical fixture's source fields at the test
        // boundary. The compiler only receives semantic controls.
        let read = |path| {
            case["input"]
                .pointer(path)?
                .as_str()
                .filter(|v| !v.is_empty())
                .map(str::to_owned)
        };
        plan.controls = Reasoning {
            mode: read("/thinking/type"),
            effort: read("/output_config/effort").or_else(|| read("/reasoning/effort")),
            summary: read("/thinking/display"),
            ..Default::default()
        };
        let output = compile(plan);
        assert_eq!(output.get("reasoning"), case["expected"].get("reasoning"), "{case}");
    }
}

#[test]
fn responses_preserves_sealed_reasoning_text_call_order_tools_media_and_session() {
    for spec in [false, true] {
        let mut request = Conversation::single("model", "turn", String::new());
        request.session.root = Some("root".into());
        request.session.continuation = Some("continuation".into());
        request.session.spec = spec;
        request.instructions = Some("system".into());
        request.tools.push(
            serde_json::from_value(json!({"toolSpecification":{
                "name":"read","description":"Read","inputSchema":{"json":{"type":"object"}}
            }}))
            .expect("tool"),
        );
        request.history.push(Turn::Assistant(Assistant {
            message_id: None,
            parts: vec![
                AssistantPart::Reasoning(ReasoningContent::RedactedContent {
                    redacted_content: "seal".into(),
                }),
                AssistantPart::Text("answer".into()),
                AssistantPart::Call(ToolUseEntry::new("t", "read").with_input(json!({"file":"a"}))),
            ],
        }));
        request.current = vec![
            UserPart::Output(Output {
                id: "t".into(),
                text: "result".into(),
                failed: false,
                media: vec![],
            }),
            UserPart::Text("看图".into()),
            UserPart::Media(Media::Image(KiroImage::from_base64("png", "img"))),
        ];
        let output = compile(EffectiveRequest::new(request.into(), Protocol::Responses));
        assert_eq!(output["instructions"], "system");
        assert_eq!(output["tools"][0]["parameters"], json!({"type":"object"}));
        assert_eq!(output["input"][0]["encrypted_content"], r#"{"redactedContent":"seal"}"#);
        assert_eq!(output["input"][1]["content"], "answer");
        assert_eq!(output["input"][2]["arguments"], r#"{"file":"a"}"#);
        assert_eq!(output["input"][3]["type"], "function_call_output");
        assert_eq!(output["input"][4]["content"][1]["image_url"], "data:image/png;base64,img");
        let metadata = &output["metadata"];
        assert_eq!(metadata["kiro:mode_identifier"].as_str(), spec.then_some("spec"));
        assert_eq!(metadata["kiro:agent_task_type"].as_str(), spec.then_some("spectask"));
        assert_eq!(metadata["kiro:conversation_id"], "turn");
        assert_eq!(metadata["kiro:root_conversation_id"], "root");
        assert_eq!(metadata["kiro:agent_continuation_id"], "continuation");
    }
}
