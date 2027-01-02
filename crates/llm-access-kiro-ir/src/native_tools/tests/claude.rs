use std::collections::HashMap;

use super::*;

fn compile(
    c: &mut Conversation,
    declared: usize,
    choice: Option<&Value>,
    hosted: bool,
) -> Result<ToolBridge, &'static str> {
    let original = c.tools.clone();
    let declarations = original.iter().take(declared).map(|t| {
        let s = &t.tool_specification;
        ClaudeDeclaration {
            name: &s.name,
            qualified: &s.name,
            schema: s.input_schema.json.clone(),
        }
    });
    c.bind_claude_catalog(
        ClaudeCatalog {
            family: "claude-code",
            deferred_placeholder: false,
            verified: None,
            aliases: &HashMap::new(),
            structured: None,
            hosted_search: hosted,
            choice,
            lower: std::convert::identity,
        },
        declarations,
    )
}

fn previous(c: &mut Conversation, name: &str, value: Value) {
    c.history
        .push(Turn::User(vec![UserPart::Text("Use it".to_owned())]));
    c.history.push(Turn::Assistant(Assistant {
        message_id: None,
        parts: vec![AssistantPart::Call(ToolUseEntry::new("id-1", name).with_input(value))],
    }));
    c.current = vec![UserPart::Output(Output {
        id: "id-1".into(),
        text: "already completed".into(),
        failed: false,
        media: vec![],
    })];
}

#[test]
fn business_catalog_is_atomic_reversible_and_stable_across_both_compilers() {
    let mut c = ir(vec![
        decl("Read", "file_path"),
        decl("show_tool_panel", ""),
        decl("mcp__Project-X__List-Notes", "title"),
        decl("AskUserQuestion", "question"),
        decl("ToolSearch", "query"),
        decl("tool_search", "query"),
    ]);
    previous(&mut c, "mcp__Project-X__List-Notes", json!({"title":"keep me"}));
    let original = c.clone();
    let plan = compile(&mut c, 6, None, false).expect("catalog");
    let receipt = plan.receipt().expect("receipt");
    assert_eq!(receipt["declared"], 6);
    assert_eq!(receipt["mapped"], 1);
    assert_eq!(receipt["mcp"], 3);
    assert_eq!(receipt["excluded_reasons"], json!({"panel":1,"duplicate_search":1}));
    assert!(!receipt.to_string().contains("Notes"));
    assert_eq!(original.tools.len(), 6);
    assert_eq!(c.tools.len(), 4);
    assert_eq!(c.tools[0].tool_specification.name, "read_file");
    assert_eq!(c.tools[1].tool_specification.name, "mcp_project_x_list_notes");
    assert_eq!(c.tools[2].tool_specification.name, "mcp_client_askuserquestion");
    assert_eq!(c.tools[3].tool_specification.name, "mcp_client_toolsearch");
    for protocol in [Protocol::Responses, Protocol::Generate] {
        let encode = |c: Conversation| {
            String::from_utf8(
                EffectiveRequest::new(Arc::new(c), protocol)
                    .compile(None)
                    .expect("compiled")
                    .to_vec(),
            )
            .expect("json")
        };
        let wire = encode(c.clone());
        assert_eq!(wire.matches("mcp_project_x_list_notes").count(), 2, "{wire}");
        assert_eq!(wire.matches("already completed").count(), 1);
        assert!(!wire.contains("show_tool_panel") && !wire.contains("mcp__Project-X"));
        let mut retry = original.clone();
        plan.apply_again(&mut retry).expect("stable replay");
        assert_eq!(wire, encode(retry));
    }
    let mut changed = original;
    changed.tools[1].tool_specification.description = "Changed during recovery".to_owned();
    assert!(plan.apply_again(&mut changed).is_err());
    let mut stream = ToolStream::new(&plan);
    assert!(stream
        .push(&call("one", "mcp_project_x_list_notes", r#"{"tit"#, false))
        .expect("open")
        .is_empty());
    assert!(stream
        .push(&call("two", "read_file", r#"{"path":"a"}"#, true))
        .expect("wait")
        .is_empty());
    let calls = stream
        .push(&call("one", "", r#"le":"x"}"#, true))
        .expect("restore");
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].name, "mcp__Project-X__List-Notes");
    assert_eq!(calls[0].input, r#"{"title":"x"}"#);
    assert_eq!(calls[1].name, "Read");
    assert_eq!(calls[1].input, r#"{"file_path":"a"}"#);
    assert_eq!(plan.receipt().expect("stats")["mcp_restored"], 1);
    assert_eq!(
        stream
            .push(&call("one", "mcp_project_x_list_notes", "{}", true))
            .err(),
        Some("invalid_sequence")
    );
}

#[test]
fn only_previously_authorized_calls_are_deliverable_and_history_keeps_its_pair() {
    let mut c = ir(vec![decl("hide_tool_panel", ""), decl("old_action", "a")]);
    c.tools[1].tool_specification.description = "Tool used in conversation history".into();
    previous(&mut c, "old_action", json!({"a":"done"}));
    let plan = compile(&mut c, 1, None, false).expect("history only");
    assert_eq!(c.tools.len(), 1);
    assert_eq!(c.tools[0].tool_specification.name, "mcp_history_old_action");
    assert_eq!(plan.receipt().expect("receipt")["history_only"], 1);
    for n in
        ["mcp_history_old_action", "old_action", "hide_tool_panel", "mcp_client_hide_tool_panel"]
    {
        let mut stream = ToolStream::new(&plan);
        assert!(stream.active());
        assert_eq!(stream.push(&call("unauthorized", n, "{}", true)).err(), Some("undeclared"));
    }
    let mut c = ir(vec![decl("hide_tool_panel", ""), decl("Bash", "command")]);
    previous(&mut c, "hide_tool_panel", json!({}));
    let plan = compile(&mut c, 2, None, false).expect("active history");
    assert_eq!(plan.receipt().expect("stats")["excluded"], 0);
    let mut c = ir(vec![decl("toggle_tool_panel", ""), decl("Bash", "command")]);
    let pin = json!({"type":"tool","name":"toggle_tool_panel"});
    let plan = compile(&mut c, 2, Some(&pin), false).expect("pin");
    let restored = ToolStream::new(&plan)
        .push(&call("one", "mcp_client_toggle_tool_panel", "{}", true))
        .expect("pinned");
    assert_eq!(restored[0].name, "toggle_tool_panel");
    assert_eq!(
        ToolStream::new(&plan)
            .push(&call("two", "run_command", r#"{"command":"test"}"#, true))
            .err(),
        Some("undeclared")
    );
}

#[test]
fn no_partial_mapping_for_conflicts_drift_or_untrusted_schema() {
    let mut reference = decl("plugin", "a");
    reference.tool_specification.input_schema.json["properties"]["a"]["$ref"] =
        json!("https://invalid.example/schema.json");
    for mut c in [
        ir(vec![decl("Read", "file_path"), decl("read_file", "path")]),
        ir(vec![decl("Read", "file_path"), decl("run_command", "wrong")]),
        ir(vec![decl("Read", "file_path"), reference]),
    ] {
        let original = json!(c.tools);
        assert!(compile(&mut c, 2, None, false).is_err());
        assert_eq!(json!(c.tools), original);
        assert!(c.tool_bridge.receipt().is_none());
    }
    let mut c = ir(vec![decl("task", "x")]);
    previous(&mut c, "task", json!({"x":9}));
    assert_eq!(compile(&mut c, 1, None, false).err(), Some("history"));
}

#[test]
fn mcp_collisions_are_deterministic_bounded_and_never_grant_hosted_search() {
    let long = "a".repeat(80);
    let mut c = ir(vec![
        decl("op-a", ""),
        decl("op_a", ""),
        decl(&format!("{long}b"), ""),
        decl(&format!("{long}c"), ""),
        decl("web_search", "query"),
        decl("mcp_client_op_a", ""),
    ]);
    let bridge = compile(&mut c, 6, None, false).expect("collision suffixes");
    let names: Vec<_> = c
        .tools
        .iter()
        .map(|t| t.tool_specification.name.as_str())
        .collect();
    assert_eq!(names[0], "mcp_client_op_a_1");
    assert_eq!(names[1], "mcp_client_op_a_2");
    assert!(names.iter().all(|name| name.len() <= 63));
    assert!(names[3].ends_with("_1"));
    assert_eq!(names[4], "mcp_client_web_search");
    assert_eq!(
        ToolStream::new(&bridge)
            .push(&call("id", "web_search", r#"{"query":"x"}"#, true))
            .err(),
        Some("undeclared")
    );
    let mut c = ir(vec![decl("web_search", "query")]);
    let hosted = compile(&mut c, 1, None, true).expect("hosted");
    assert_eq!(hosted.receipt().expect("receipt")["hosted"], 1);
    assert_eq!(c.tools[0].tool_specification.name, "web_search");
}
