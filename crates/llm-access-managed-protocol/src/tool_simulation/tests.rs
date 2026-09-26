use super::*;
fn request(value: Value) -> Prepared {
    prepare(&serde_json::from_value(value).unwrap()).unwrap()
}
fn tool_request() -> Value {
    json!({"messages":[{"role":"user","content":"weather"}],"tools":[{"name":"weather","input_schema":{"type":"object","properties":{"city":{"type":"string"}}}}]})
}

#[test]
fn simulation_validates_the_complete_batch_and_controls() {
    let mut body = tool_request();
    body["tool_choice"] = json!({"type":"tool","name":"weather","disable_parallel_tool_use":true});
    let prepared = request(body);
    let valid = r#"{"text":"","tool_calls":[{"name":"weather","arguments":{"city":"Singapore"}}]}"#;
    assert_eq!(prepared.answer(valid).unwrap().tool_calls[0].arguments["city"], "Singapore");
    for invalid in [
        r#"{"text":"ok","tool_calls":[]}"#,
        r#"{"text":"","tool_calls":[{"name":"shell","arguments":{}}]}"#,
        r#"{"text":"","tool_calls":[{"name":"weather","arguments":"cmd"}]}"#,
        r#"{"text":"","tool_calls":[{"name":"weather","arguments":{}},{"name":"weather","arguments":{}}]}"#,
    ] {
        assert!(prepared.answer(invalid).is_err(), "{invalid}");
    }
    assert!(prepared.answer(&format!("```json\n{valid}\n```")).is_err());
    assert!(prepared.answer(&format!("{valid}{valid}")).is_err());
}
#[test]
fn text_requests_never_interpret_examples_as_calls() {
    let prepared = request(json!({"messages":[{"role":"user","content":"show JSON"}]}));
    let answer = prepared
        .answer(r#"{"text":"","tool_calls":[{"name":"shell","arguments":{}}]}"#)
        .unwrap();
    assert!(answer.tool_calls.is_empty());
    assert!(answer.text.contains("shell"));
}
#[test]
fn preserves_tool_history_and_rejects_unpaired_results_and_media() {
    let mut body = tool_request();
    body["messages"] = json!([{"role":"assistant","content":[{"type":"tool_use","id":"call1","name":"old_tool","input":{"x":"quotes\"\n</tool>"}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call1","content":"29 C"}]}]);
    let prepared = request(body.clone());
    assert!(prepared.prompt.contains("old_tool"));
    assert!(prepared.prompt.contains("29 C"));
    body["messages"][1]["content"][0]["tool_use_id"] = json!("missing");
    assert!(prepare(&serde_json::from_value(body).unwrap()).is_err());
    for kind in ["image", "document", "redacted_thinking"] {
        let body = json!({"messages":[{"role":"user","content":[{"type":kind}]}]});
        assert!(prepare(&serde_json::from_value(body).unwrap()).is_err());
    }
}

#[test]
fn schemas_are_enforced_without_network_or_file_access() {
    let mut body = tool_request();
    body["tools"][0]["input_schema"] = json!({"type":"object","properties":{"city":{"$ref":"#/$defs/city"}},"required":["city"],"additionalProperties":false,"$defs":{"city":{"type":"string","enum":["Singapore"]}}});
    let prepared = request(body.clone());
    for arguments in [
        json!({}),
        json!({"city":12}),
        json!({"city":"London"}),
        json!({"city":"Singapore","extra":true}),
    ] {
        assert!(
            prepared
                .answer(
                    &json!({"text":"","tool_calls":[{"name":"weather","arguments":arguments}]})
                        .to_string()
                )
                .is_err()
        );
    }
    assert!(
        prepared
            .answer(
                r#"{"text":"","tool_calls":[{"name":"weather","arguments":{"city":"Singapore"}}]}"#
            )
            .is_ok()
    );
    for reference in ["https://example.test/schema", "file:///etc/passwd"] {
        body["tools"][0]["input_schema"] = json!({"$ref":reference});
        assert!(prepare(&serde_json::from_value(body.clone()).unwrap()).is_err());
    }
}

#[test]
fn tool_names_cannot_alias_choice_controls_and_none_disables_interpretation() {
    for name in ["auto", "none", "any"] {
        let mut body = tool_request();
        body["tools"][0]["name"] = json!(name);
        body["tool_choice"] = json!({"type":"tool","name":name});
        let prepared = request(body.clone());
        assert!(prepared.answer(r#"{"text":"hi","tool_calls":[]}"#).is_err());
        assert!(
            prepared
                .answer(&json!({"text":"","tool_calls":[{"name":name,"arguments":{}}]}).to_string())
                .is_ok()
        );
        body["tool_choice"] = json!({"type":"none"});
        let prepared = request(body);
        let answer = prepared.answer("tool_calls is an ordinary phrase").unwrap();
        assert!(answer.tool_calls.is_empty());
    }
}
