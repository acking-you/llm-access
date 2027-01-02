use std::sync::Arc;

use llm_access_kiro_wire::wire::{Tool, ToolUseEvent};
use serde_json::{json, Value};

use super::*;
use crate::{Assistant, EffectiveRequest, Output, Protocol, UserPart};

mod claude;

fn decl(name: &str, keys: &str) -> Tool {
    let mut properties = serde_json::Map::new();
    for key in keys.split_whitespace() {
        properties.insert(key.into(), json!({"type":"string"}));
    }
    serde_json::from_value(json!({"toolSpecification":{
        "name":name,"description":"Client function",
        "inputSchema":{"json":{"type":"object","properties":properties,
            "required":keys.split_whitespace().collect::<Vec<_>>(),"additionalProperties":false}}
    }}))
    .expect("fixture")
}
fn call(id: &str, name: &str, input: &str, stop: bool) -> ToolUseEvent {
    ToolUseEvent {
        tool_use_id: id.to_owned(),
        name: name.to_owned(),
        input: input.into(),
        stop,
    }
}
fn ir(tools: Vec<Tool>) -> Conversation {
    let mut c = Conversation::single("model", "session", "hello".into());
    c.tools = tools;
    c
}

#[test]
fn all_six_families_round_trip_without_exposing_arguments_or_granting_tools() {
    for (family, name, source, target, dest) in [
        ("codex", "exec_command", "cmd workdir", "run_command", "command cwd"),
        (
            "claude-code",
            "Edit",
            "file_path old_string new_string",
            "str_replace",
            "path oldStr newStr",
        ),
        ("claude-code", "Read", "file_path", "read_file", "path"),
        ("claude-code", "Glob", "pattern", "file_search", "query"),
        ("claude-code", "WebFetch", "url", "web_fetch", "url"),
        ("opencode", "edit", "filePath oldString newString", "str_replace", "path oldStr newStr"),
        ("opencode", "read", "filePath", "read_file", "path"),
        ("omp", "write", "i path content", "fs_write", "i path text"),
        ("pi", "write", "path content", "fs_write", "path text"),
        ("pi", "ls", "path", "list_directory", "path"),
        (
            "dsh",
            "edit",
            "file_path old_string new_string sandbox_permissions",
            "str_replace",
            "path oldStr newStr sandbox_permissions",
        ),
        ("dsh", "read", "file_path", "read_file", "path"),
        ("dsh", "glob", "pattern path", "file_search", "query path"),
        ("dsh", "grep", "pattern path include", "grep_search", "query path includePattern"),
    ] {
        let mut c = ir(vec![decl(name, source)]);
        let args = |keys: &str| {
            Value::Object(
                keys.split_whitespace()
                    .enumerate()
                    .map(|(i, f)| (f.into(), json!(format!("private-{i}🚲"))))
                    .collect(),
            )
        };
        let bridge = c.bind_client_tools(family, false);
        let spec = &c.tools[0].tool_specification;
        assert_eq!(spec.name, target, "{family}");
        assert!(rules::same_name(target));
        assert_eq!(
            spec.input_schema.json["required"],
            json!(dest.split_whitespace().collect::<Vec<_>>())
        );
        assert_eq!(spec.input_schema.json["additionalProperties"], false);
        let mut adapter = ToolStream::new(&bridge);
        let line = args(dest).to_string();
        let index = line.find('🚲').expect("emoji");
        assert!(adapter
            .push(&call("one", target, &line[..index], false))
            .expect("delta")
            .is_empty());
        let reply = adapter
            .push(&call("one", "", &line[index..], true))
            .expect("stop");
        assert_eq!(reply[0].name, name);
        assert_eq!(reply[0].tool_use_id, "one");
        assert_eq!(serde_json::from_str::<Value>(&reply[0].input).expect("args"), args(source));
        assert!(adapter.finish().is_ok());
        let receipt = bridge.receipt().expect("receipt");
        assert_eq!(receipt["restored"], 1);
        assert!(!receipt.to_string().contains("private"));
    }
}

#[test]
fn dsh_search_keeps_optional_paths_and_never_relabels_an_interpreter() {
    let mut c = ir(vec![
        decl("glob", "pattern path"),
        decl("grep", "pattern include path"),
        decl("pwsh", "command description"),
        decl("web_fetch", "url"),
    ]);
    for tool in &mut c.tools[..2] {
        tool.tool_specification.input_schema.json["required"] = json!(["pattern"]);
    }
    let original = json!(c.tools[2..]);
    let bridge = c.bind_client_tools("dsh", false);
    let report = bridge.receipt().expect("receipt");
    assert_eq!(report["mapped"], 2);
    assert_eq!(report["skipped"], json!({"no_equivalent":1,"same_name":1}));
    assert_eq!(json!(c.tools[2..]), original);
    for tool in &c.tools[..2] {
        assert_eq!(tool.tool_specification.input_schema.json["required"], json!(["query"]));
    }
    let mut adapter = ToolStream::new(&bridge);
    let calls = adapter
        .push(&call("id", "grep_search", r#"{"query":"entry"}"#, true))
        .expect("result");
    assert_eq!(calls[0].name, "grep");
    assert_eq!(calls[0].input, r#"{"pattern":"entry"}"#);
    let unchanged = adapter
        .push(&call("id-web", "web_fetch", r#"{"url":"sample"}"#, true))
        .expect("verbatim");
    assert_eq!(unchanged[0].name, "web_fetch");
    assert_eq!(bridge.receipt().expect("receipt")["restored"], 1);
    assert_eq!(
        adapter
            .push(&call("id-shell", "run_command", "{}", true))
            .err(),
        Some("undeclared")
    );
}

#[test]
fn response_groups_withhold_unmodified_calls_and_do_not_commit_partial_counters() {
    let tools = || {
        ir(vec![
            decl("Read", "file_path"),
            decl("Write", "file_path content"),
            decl("approval", "question"),
        ])
    };
    for reject in [false, true] {
        let bridge = tools().bind_client_tools("claude-code", false);
        let mut stream = ToolStream::new(&bridge);
        stream.group_response_calls(3);
        for (id, name, text) in [
            ("one", "approval", r#"{"question":"continue"}"#),
            ("two", "read_file", r#"{"path":"b"}"#),
        ] {
            assert!(stream
                .push(&call(id, name, text, false))
                .expect("pending")
                .is_empty());
            assert!(stream
                .push(&call(id, name, "", true))
                .expect("held")
                .is_empty());
        }
        assert_eq!(bridge.receipt().expect("receipt")["restored"], 0);
        let args = if reject {
            r#"{"path":"c","text":"x","content":"y"}"#
        } else {
            r#"{"path":"c","text":"x"}"#
        };
        let result = stream.push(&call("three", "fs_write", args, true));
        let report = bridge.receipt().expect("receipt");
        if reject {
            assert_eq!(result.err(), Some("argument_name"));
            assert_eq!(report["restored"], 0);
            assert_eq!(report["bindings"][0]["restored"], 0);
        } else {
            let names = result
                .expect("group")
                .into_iter()
                .map(|e| e.name)
                .collect::<Vec<_>>();
            assert_eq!(names, ["approval", "Read", "Write"]);
            assert_eq!(report["restored"], 2);
        }
        assert_eq!(stream.pending(), 0);
    }
    let mut stream = ToolStream::new(&tools().bind_client_tools("claude-code", false));
    stream.group_response_calls(65);
    for index in 0..64 {
        assert!(stream
            .push(&call(&format!("call-{index}"), "approval", "{}", true))
            .expect("within budget")
            .is_empty());
    }
    assert_eq!(stream.push(&call("another", "approval", "{}", true)).err(), Some("budget"));
    assert_eq!(stream.pending(), 0);
}

#[test]
fn both_compilers_keep_the_same_call_result_and_native_schema_across_retry() {
    let mut c = ir(vec![decl("Write", "file_path content")]);
    c.history
        .push(Turn::User(vec![UserPart::Text("Do it".into())]));
    c.history.push(Turn::Assistant(Assistant {
        message_id: None,
        parts: vec![AssistantPart::Call(
            ToolUseEntry::new("id-1", "Write")
                .with_input(json!({"file_path":"path","content":"file_path"})),
        )],
    }));
    c.current = vec![UserPart::Output(Output {
        id: "id-1".into(),
        text: "Write file_path".into(),
        failed: false,
        media: vec![],
    })];
    let original = c.clone();
    let bridge = c.bind_client_tools("claude-code", false);
    assert_eq!(bridge.receipt().expect("receipt")["bindings"][0]["history"], 1);
    assert_eq!(original.tools[0].tool_specification.name, "Write");
    for protocol in [Protocol::Generate, Protocol::Responses] {
        let encode = |conversation: Conversation| {
            let compiled = EffectiveRequest::new(Arc::new(conversation), protocol)
                .compile(None)
                .expect("compile");
            serde_json::from_slice::<Value>(&compiled).expect("json")
        };
        let value = encode(c.clone());
        let mut retry = original.clone();
        bridge.apply_again(&mut retry).expect("same contract");
        assert_eq!(value, encode(retry));
        assert!(value.to_string().contains("Write file_path"));
        let arguments = if protocol == Protocol::Responses {
            assert_eq!(value["tools"][0]["name"], "fs_write");
            let item = value["input"]
                .as_array()
                .expect("input")
                .iter()
                .find(|v| v["type"] == "function_call")
                .expect("call");
            assert_eq!(item["name"], "fs_write");
            assert_eq!(item["call_id"], "id-1");
            serde_json::from_str::<Value>(item["arguments"].as_str().expect("args"))
                .expect("object")
        } else {
            let state = &value["conversationState"];
            let frame = &state["currentMessage"]["userInputMessage"]["userInputMessageContext"];
            assert_eq!(frame["tools"][0]["toolSpecification"]["name"], "fs_write");
            assert_eq!(frame["toolResults"][0]["toolUseId"], "id-1");
            let item = &state["history"][1]["assistantResponseMessage"]["toolUses"][0];
            assert_eq!(item["name"], "fs_write");
            assert_eq!(item["toolUseId"], "id-1");
            item["input"].clone()
        };
        assert_eq!(arguments, json!({"path":"path","text":"file_path"}));
    }
}

#[test]
fn conflicting_or_incompatible_tools_and_history_remain_verbatim() {
    for (tools, reason) in [
        (
            vec![decl("Write", "file_path content"), decl("fs_write", "file_path content")],
            "collision",
        ),
        (vec![decl("Read", "file_path path")], "collision"),
        (vec![decl("Write", "content")], "schema"),
        (
            vec![decl("mcp__private_client__Read", "file_path"), decl("web_search", "query")],
            "no_equivalent",
        ),
    ] {
        let mut c = ir(tools);
        let before = json!(c.tools);
        let bridge = c.bind_client_tools("claude-code", false);
        assert_eq!(
            bridge.receipt().expect("receipt")["skipped"][reason],
            if reason == "no_equivalent" { 2 } else { 1 }
        );
        assert_eq!(before, json!(c.tools));
        assert!(!ToolStream::new(&bridge).active());
        assert!(!bridge
            .receipt()
            .expect("stats")
            .to_string()
            .contains("private_client"));
    }
    let mut c = ir(vec![decl("Read", "file_path")]);
    c.history.push(Turn::Assistant(Assistant {
        message_id: None,
        parts: vec![AssistantPart::Call(
            ToolUseEntry::new("old", "Read").with_input(json!({"path":"changed"})),
        )],
    }));
    let receipt = c
        .bind_client_tools("claude-code", false)
        .receipt()
        .expect("receipt");
    assert_eq!(receipt["skipped"]["history"], 1);
    assert_eq!(c.tools[0].tool_specification.name, "Read");
    let mut c = ir(vec![decl("bash", "command"), decl("shell", "command workdir")]);
    let receipt = c
        .bind_client_tools("opencode", false)
        .receipt()
        .expect("receipt");
    assert_eq!(receipt["skipped"]["collision"], 2);
    let mut c = ir(vec![decl("Read", "file_path")]);
    assert!(c.bind_client_tools("unknown", false).receipt().is_none());
    assert_eq!(
        c.bind_client_tools("claude-code", true)
            .receipt()
            .expect("receipt")["skipped"]["pinned"],
        1
    );
    assert_eq!(c.tools[0].tool_specification.name, "Read");
}

#[test]
fn parallel_calls_cannot_cross_ids_sessions_or_emit_twice() {
    let mut c = ir(vec![decl("Write", "file_path content"), decl("Read", "file_path")]);
    let bridge = c.bind_client_tools("claude-code", false);
    let mut a = ToolStream::new(&bridge);
    let mut b = ToolStream::new(&bridge);
    assert!(a
        .push(&call("1", "fs_write", "{\"path\":", false))
        .expect("partial")
        .is_empty());
    let read = call("2", "read_file", r#"{"path":"r"}"#, true);
    assert!(a.push(&read).expect("out of order").is_empty());
    assert_eq!(b.push(&read).expect("isolated")[0].name, "Read");
    let ready = a
        .push(&call("1", "fs_write", r#""w","text":"z"}"#, true))
        .expect("finish");
    assert_eq!(ready.len(), 2);
    assert_eq!((&ready[0].name[..], &ready[0].tool_use_id[..]), ("Write", "1"));
    assert_eq!((&ready[1].name[..], &ready[1].tool_use_id[..]), ("Read", "2"));
    assert!(a.push(&read).is_err());
    assert_eq!(bridge.receipt().expect("receipt")["failure"], "invalid_sequence");
}

#[test]
fn invalid_truncated_and_oversized_calls_never_emit_client_instructions() {
    for (name, input) in [
        ("fs_write", r#"{"path":"a","path":"b","text":"x"}"#),
        ("fs_write", r#"{"path":"a","file_path":"b","text":"x"}"#),
        ("fs_write", r#"{"path":"a","text":"x","sudo":true}"#),
        ("fs_write", r#"{"path":"a","text":false}"#),
        ("fs_write", r#"{"text":"x"}"#),
        ("fs_write", "{} []"),
        ("delete_file", r#"{"path":"a"}"#),
    ] {
        let mut c = ir(vec![decl("Write", "file_path content")]);
        let mut flow = ToolStream::new(&c.bind_client_tools("claude-code", false));
        assert!(flow.push(&call("id", name, input, true)).is_err());
        assert_eq!(flow.pending(), 0);
    }
    let mut c = ir(vec![decl("Write", "file_path content")]);
    let bridge = c.bind_client_tools("claude-code", false);
    let mut flow = ToolStream::new(&bridge);
    assert!(flow
        .push(&call("id", "fs_write", "{", false))
        .expect("first")
        .is_empty());
    assert!(flow.finish().is_err());
    let mut flow = ToolStream::new(&bridge);
    assert!(flow
        .push(&call("id", "fs_write", &" ".repeat(4 * 1024 * 1024 + 1), false))
        .is_err());
}

#[test]
fn client_extensions_and_nested_data_are_not_reinterpreted() {
    let mut tool = decl("exec_command", "cmd");
    let props = &mut tool.tool_specification.input_schema.json["properties"];
    props["prefix_rule"] = json!({"type":"array","items":{"type":"string"}});
    props["policy"] = json!({"type":"object","properties":{"cmd":{"type":"string"}}});
    let mut c = ir(vec![tool]);
    let bridge = c.bind_client_tools("codex", false);
    let input = json!({"command":"echo cmd","policy":{"cmd":"untouched"},"prefix_rule":["echo"]});
    let mut flow = ToolStream::new(&bridge);
    let ready = flow
        .push(&call("1", "run_command", &input.to_string(), true))
        .expect("restored");
    assert_eq!(
        serde_json::from_str::<Value>(&ready[0].input).expect("args"),
        json!({"cmd":"echo cmd","policy":{"cmd":"untouched"},"prefix_rule":["echo"]})
    );
    assert_eq!(
        c.tools[0].tool_specification.input_schema.json["properties"]["policy"]["properties"]
            ["cmd"]["type"],
        "string"
    );
}

#[test]
fn unmapped_tools_still_stream_and_cannot_consume_another_calls_arguments() {
    let mut c = ir(vec![decl("exec_command", "cmd"), decl("apply_patch", "patch")]);
    let bridge = c.bind_client_tools("codex", false);
    let mut stream = ToolStream::new(&bridge);
    let first = stream
        .push(&call("edit", "apply_patch", "{\"patch\":\"", false))
        .expect("first fragment");
    assert_eq!(first[0].input, "{\"patch\":\"");
    assert!(!first[0].stop);
    let cmd = call("run", "run_command", r#"{"command":"test"}"#, true);
    assert!(stream.push(&cmd).expect("interleave").is_empty());
    let tail = stream
        .push(&call("edit", "", "patch\"}", true))
        .expect("tail");
    assert_eq!(tail.len(), 2);
    assert_eq!(tail[0].name, "apply_patch");
    assert_eq!(tail[1].name, "exec_command");
    assert_eq!(tail[1].input, r#"{"cmd":"test"}"#);
    assert!(stream.finish().is_ok());
    let receipt = bridge.receipt().expect("receipt");
    assert_eq!(receipt["bindings"][0]["restored"], 1);
    assert!(stream.push(&cmd).is_err());
}

#[test]
fn aliases_require_live_declarations_and_never_infer_plugin_namespaces() {
    let mut c = ir(vec![
        decl("mcp__responses__Write", "file_path content"),
        decl("Read", "file_path"),
        decl("Edit", "file_path old_string new_string"),
    ]);
    let plan = c.bind_client_catalog(
        "claude-code",
        false,
        &[("mcp__responses__Write", "mcp__responses__Write"), ("Read", "Read")],
        None,
    );
    assert_eq!(plan.receipt().expect("stats")["mapped"], 1);
    assert_eq!(c.tools[0].tool_specification.name, "mcp__responses__Write");
    // Last tool is present in the upstream catalog for an old history turn
    // only. It must not be promoted to a callable tool.
    let mut stream = ToolStream::new(&plan);
    assert_eq!(stream.push(&call("old", "Edit", "{}", true)).err(), Some("undeclared"));
}

#[test]
fn directory_defaults_survive_round_trip_and_required_changes_stop_rebinding() {
    for (family, name) in [("pi", "ls"), ("omp", "ls"), ("opencode", "list")] {
        let mut list = decl(name, "path");
        list.tool_specification.input_schema.json["required"] = json!([]);
        let mut c = ir(vec![list]);
        let plan = c.bind_client_tools(family, false);
        assert_eq!(plan.alias(name), Some("list_directory"));
        assert_eq!(c.tools[0].tool_specification.input_schema.json["required"], json!([]));
        let mut stream = ToolStream::new(&plan);
        let calls = stream
            .push(&call("dir", "list_directory", "{}", true))
            .expect("default directory");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].name, name);
        assert_eq!(calls[0].input, "{}");
        let mut changed = ir(vec![decl(name, "path")]);
        assert!(plan.apply_again(&mut changed).is_err());
        assert_eq!(changed.tools[0].tool_specification.name, name);
    }
}

#[test]
fn ambiguous_effectful_defaults_keep_the_original_function() {
    for (name, fields) in [
        ("Bash", "command"),
        ("Write", "file_path content"),
        ("Edit", "file_path old_string new_string"),
    ] {
        let mut tool = decl(name, fields);
        tool.tool_specification.input_schema.json["required"] = json!([]);
        let mut c = ir(vec![tool]);
        let receipt = c
            .bind_client_tools("claude-code", false)
            .receipt()
            .expect("receipt");
        assert_eq!(receipt["skipped"]["schema"], 1);
        assert_eq!(c.tools[0].tool_specification.name, name);
    }
}

#[test]
fn references_and_ambiguous_optional_aliases_stay_untouched() {
    let mut tool = decl("Bash", "command run_in_background");
    let mut c = ir(vec![tool.clone()]);
    assert_eq!(
        c.bind_client_tools("claude-code", false)
            .receipt()
            .expect("shape")["skipped"]["schema"],
        1
    );
    let props = &mut tool.tool_specification.input_schema.json["properties"];
    props["run_in_background"] = json!({"type":"boolean"});
    props["redirect"] = json!({"$ref":"#/properties/command"});
    let mut c = ir(vec![tool.clone()]);
    assert_eq!(
        c.bind_client_tools("claude-code", false)
            .receipt()
            .expect("ref")["skipped"]["schema"],
        1
    );
    tool.tool_specification.input_schema.json["properties"]
        .as_object_mut()
        .expect("fixture properties")
        .remove("redirect");
    let mut c = ir(vec![tool.clone()]);
    let bridge = c.bind_client_tools("claude-code", false);
    assert_eq!(c.tools[0].tool_specification.name, "run_command");
    let mut altered = ir(vec![tool]);
    altered.tools[0].tool_specification.input_schema.json["properties"]["command"]["type"] =
        json!("integer");
    assert!(bridge.apply_again(&mut altered).is_err());
    assert_eq!(altered.tools[0].tool_specification.name, "Bash");
}

fn direct(tools: &[Tool]) -> Value {
    let declarations = tools
        .iter()
        .map(|t| {
            let spec = &t.tool_specification;
            json!({"name":spec.name,"input_schema":spec.input_schema.json})
        })
        .collect::<Vec<_>>();
    json!({"tools":declarations,"messages":[{"role":"user","content":"hello"}]})
}

#[test]
fn complete_bindings_are_independent_of_harness_score_and_require_unambiguous_targets() {
    let tools = [
        decl("read", "filePath"),
        decl("Write", "file_path content"),
        decl("edit", "path oldText newText"),
        decl("exec_command", "cmd workdir"),
        decl("glob", "pattern"),
        decl("Grep", "pattern glob"),
        decl("ls", "path"),
        decl("web_fetch", "url"),
    ];
    for count in 1..=tools.len() {
        let mut input = ir(tools[..count].to_vec());
        let verified =
            VerifiedCatalog::verify(&direct(&input.tools), count, None).expect("complete");
        let bridge = verified
            .bind(&mut input, &Default::default(), None)
            .expect("bound");
        let report = bridge.receipt().expect("receipt");
        assert_eq!(report["mapped"], count);
        assert_eq!(report["declared"], count);
        let mut retry = ir(tools[..count].to_vec());
        bridge.apply_again(&mut retry).expect("same request");
        assert_eq!(json!(input.tools), json!(retry.tools));
    }
    for (tools, reason) in [
        (
            vec![decl("Read", "file_path"), decl("mcp__client__exec_command", "cmd")],
            "no_equivalent",
        ),
        (vec![decl("Read", "file_path"), decl("read_file", "path")], "collision"),
        (vec![decl("read", "filePath path")], "collision"),
        (vec![decl("exec_command", "cmd"), decl("Bash", "command")], "collision"),
        (vec![decl("run_command", "cmd")], "schema"),
        (vec![decl("edit", "path oldText newText oldString newString")], "ambiguous"),
        (vec![decl("Write", "file_path")], "schema"),
    ] {
        assert_eq!(VerifiedCatalog::verify(&direct(&tools), tools.len(), None).err(), Some(reason));
    }
    let native = vec![decl("fs_write", "path text")];
    let mut request = direct(&native);
    request["messages"] = json!([{"role":"assistant","content":[{"type":"tool_use","name":"fs_write","input":{"path":"x","text":"y"}}]}]);
    let v = VerifiedCatalog::verify(&request, 1, None).expect("compatible native");
    let mut stream = ToolStream::new(
        &v.bind(&mut ir(native), &Default::default(), None)
            .expect("native"),
    );
    let out = stream
        .push(&call("id", "fs_write", r#"{"path":"z","text":"same"}"#, true))
        .expect("identity");
    assert_eq!(out[0].name, "fs_write");
    assert_eq!(stream.push(&call("bad", "fs_write", "{}", true)).err(), Some("argument_shape"));
}

#[test]
fn ingress_and_compiler_must_agree_on_the_whole_catalog() {
    let write = decl("Write", "file_path content");
    let mut request = direct(std::slice::from_ref(&write));
    let verify = |req: &Value| VerifiedCatalog::verify(req, 1, None);
    let approved = verify(&request).expect("single");
    for tools in [
        vec![],
        vec![decl("Read", "file_path")],
        vec![decl("Write", "file_path content extra")],
        vec![write.clone(), decl("fs_write", "path text")],
    ] {
        let mut input = ir(tools);
        let old = json!(input.tools);
        assert!(approved
            .bind(&mut input, &Default::default(), None)
            .is_err());
        assert_eq!(json!(input.tools), old);
    }
    assert_eq!(VerifiedCatalog::verify(&request, 2, None).err(), Some("declarations"));
    assert_eq!(
        VerifiedCatalog::verify(&request, 1, Some(&BTreeMap::new())).err(),
        Some("declarations")
    );
    request["tool_choice"] = json!({"type":"tool","name":"Write"});
    assert_eq!(verify(&request).err(), Some("pinned"));
    request["tool_choice"] = json!({"type":"auto"});
    request["messages"] = json!([{"role":"assistant","content":[{"type":"tool_use","name":"Write","input":{"path":"a","content":"missing original operand"}}]}]);
    assert_eq!(verify(&request).err(), Some("history"));
    request["messages"][0]["content"][0]["name"] = json!("fs_write");
    assert_eq!(verify(&request).err(), Some("history"));
    request["messages"] = json!([]);
    request["tools"][0]["input_schema"]["properties"]["content"]["type"] = json!("number");
    assert_eq!(verify(&request).err(), Some("schema"));
}

#[test]
fn public_spelling_variants_require_lossless_client_bindings() {
    let variants = [
        ("readFile", "filePath", "read_file", "path"),
        ("write_file", "path content", "fs_write", "path text"),
        ("strReplace", "path oldStr newStr", "str_replace", "path oldStr newStr"),
        ("runCommand", "command", "run_command", "command"),
        ("fileSearch", "query", "file_search", "query"),
        ("grepSearch", "query", "grep_search", "query"),
        ("listDirectory", "path", "list_directory", "path"),
        ("webFetch", "url", "web_fetch", "url"),
    ];
    let catalog = variants
        .iter()
        .map(|(name, keys, ..)| decl(name, keys))
        .collect::<Vec<_>>();
    for family in ["claude-code", "codex", "opencode", "pi", "omp", "dsh"] {
        let mut request = ir(catalog.clone());
        let bridge = request.bind_client_tools(family, false);
        assert_eq!(bridge.receipt().expect("mapped")["mapped"], 8);
        let mut collision = ir(vec![decl("writeFile", "filePath file_path content")]);
        let receipt = collision
            .bind_client_tools(family, false)
            .receipt()
            .expect("conflict");
        assert_eq!(receipt["skipped"]["collision"], 1);
    }
    for count in [1, 2, 6, 8] {
        let tools = &catalog[..count];
        let body = direct(tools);
        let proof = VerifiedCatalog::verify(&body, count, None).expect("public aliases");
        let mut request = ir(tools.to_vec());
        let bridge = proof
            .bind(&mut request, &Default::default(), None)
            .expect("native");
        let mut stream = ToolStream::new(&bridge);
        for (index, (src, old, dst, keys)) in variants.iter().take(count).enumerate() {
            let spec = &request.tools[index].tool_specification;
            assert_eq!(spec.name, *dst);
            assert_eq!(
                spec.input_schema.json["required"],
                json!(keys.split_whitespace().collect::<Vec<_>>())
            );
            let args = |s: &str| {
                Value::Object(
                    s.split_whitespace()
                        .enumerate()
                        .map(|(i, k)| (k.into(), json!(format!("private-{i}"))))
                        .collect(),
                )
            };
            let out = stream
                .push(&call(&format!("turn-{index}"), dst, &args(keys).to_string(), true))
                .expect("reversed");
            assert_eq!(out[0].name, *src);
            assert_eq!(serde_json::from_str::<Value>(&out[0].input).expect("input"), args(old));
        }
        assert!(!bridge
            .receipt()
            .expect("receipt")
            .to_string()
            .contains("private-"));
    }
    for (name, keys, reason) in [
        ("mcp__external__readFile", "filePath", "no_equivalent"),
        ("private.readFile", "filePath", "no_equivalent"),
        ("readFile", "filePath path", "collision"),
        ("write_file", "path data", "schema"),
        ("runCommand", "script", "schema"),
        ("webFetch", "endpoint", "schema"),
        ("privateTool", "path", "no_equivalent"),
    ] {
        assert_eq!(
            VerifiedCatalog::verify(&direct(&[decl(name, keys)]), 1, None).err(),
            Some(reason)
        );
    }
}

#[test]
fn rejected_catalog_reports_independent_failures_without_values_or_partial_approval() {
    let request = direct(&[
        decl("unlistedPrivateFunction", "cmd secretPath"),
        decl("read", "path file_path"),
        decl("Glob", "pattern"),
        decl("file_search", "query"),
        decl("mcp__private__read", "path"),
        decl("writeFile", "path content"),
    ]);
    let mut checks = None;
    let result = VerifiedCatalog::verify_with_inspection(&request, 6, None, |x| checks = Some(x));
    assert_eq!(result.err(), Some("no_equivalent"));
    let checks = checks.expect("failed");
    assert_eq!((checks.checked, checks.compatible), (6, 2));
    let issues = checks
        .issues
        .iter()
        .map(|x| (x.position, x.category, x.reason, x.shape))
        .collect::<Vec<_>>();
    assert_eq!(issues, [
        (1, "other", "no_equivalent", "command"),
        (2, "read", "parameter_collision", "multiple_paths"),
        (4, "file_search", "target_collision", "query"),
        (5, "mcp", "no_equivalent", "path"),
    ]);
    let preview = format!("{checks:?}");
    assert!(!preview.to_lowercase().contains("private") && !preview.contains("secretPath"));
    let many = direct(
        &(0..1024)
            .map(|i| decl(&format!("private{i}"), "url"))
            .collect::<Vec<_>>(),
    );
    let mut bounded = None;
    assert_eq!(
        VerifiedCatalog::verify_with_inspection(&many, 1024, None, |x| bounded = Some(x)).err(),
        Some("no_equivalent")
    );
    let bounded = bounded.expect("failed");
    assert_eq!((bounded.checked, bounded.compatible, bounded.issues.len()), (32, 0, 6));
}

#[test]
fn a_required_native_read_path_preserves_optional_aliases_without_overwriting_them() {
    for name in ["read", "Read", "readFile"] {
        for alias in ["filePath", "file_path"] {
            let mut read = decl(name, &format!("path {alias}"));
            read.tool_specification.input_schema.json["required"] = json!(["path"]);
            let request = direct(&[read.clone()]);
            let proof =
                VerifiedCatalog::verify(&request, 1, None).expect("already has required path");
            let mut conversation = ir(vec![read.clone()]);
            let plan = proof
                .bind(&mut conversation, &Default::default(), None)
                .expect("bind");
            let spec = &conversation.tools[0].tool_specification;
            assert_eq!(spec.name, "read_file");
            assert_eq!(spec.input_schema.json, read.tool_specification.input_schema.json);
            let mut stream = ToolStream::new(&plan);
            for (id, args) in [("a", json!({"path":"a"})), ("b", json!({"path":"b",alias:"c"}))] {
                let out = stream
                    .push(&call(id, "read_file", &args.to_string(), true))
                    .expect("call");
                assert_eq!(out[0].name, name);
                assert_eq!(serde_json::from_str::<Value>(&out[0].input).expect("object"), args);
            }
            let mut supplied = ir(vec![read.clone()]);
            let plan = supplied.bind_client_tools("opencode", false);
            assert_eq!(plan.alias(name), Some("read_file"));
            assert!(!plan
                .receipt()
                .expect("stats")
                .to_string()
                .contains("file_path"));
            for required in [json!([]), json!(["path", alias]), json!([alias])] {
                let mut ambiguous = request.clone();
                ambiguous["tools"][0]["input_schema"]["required"] = required;
                assert!(VerifiedCatalog::verify(&ambiguous, 1, None).is_err(), "{ambiguous}");
            }
            let mut invalid = request;
            invalid["tools"][0]["input_schema"]["properties"][alias]["type"] = json!("array");
            assert!(VerifiedCatalog::verify(&invalid, 1, None).is_err(), "{invalid}");
        }
    }
}

#[test]
fn custom_functions_are_checked_end_to_end_without_becoming_native_tools() {
    let mut declarations = vec![decl("Write", "file_path content"), decl("readFile", "filePath")];
    for i in 0..18 {
        declarations.push(decl(&format!("client_{i}"), "payload"));
    }
    let raw = direct(&declarations);
    let proof = VerifiedCatalog::verify_with_client_functions(
        &raw,
        20,
        None,
        std::convert::identity,
        |_| {},
    )
    .expect("all verified");
    assert_eq!(proof.custom_count(), 18);
    let mut input = ir(declarations.clone());
    let bridge = proof
        .bind(&mut input, &Default::default(), None)
        .expect("compiled");
    assert_eq!(input.tools[0].tool_specification.name, "fs_write");
    assert_eq!(input.tools[1].tool_specification.name, "read_file");
    assert_eq!(json!(&input.tools[2..]), json!(&declarations[2..]));
    let mut stream = ToolStream::new(&bridge);
    assert!(stream.active());
    assert!(stream
        .push(&call("one", "client_0", r#"{"pay"#, false))
        .expect("start")
        .is_empty());
    assert!(stream
        .push(&call("two", "read_file", r#"{"path":"p"}"#, true))
        .expect("next")
        .is_empty());
    let out = stream
        .push(&call("one", "", r#"load":"yes"}"#, true))
        .expect("done");
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].name, "client_0");
    assert_eq!(out[0].input, r#"{"payload":"yes"}"#);
    assert_eq!(out[1].name, "readFile");
    assert_eq!(out[1].input, r#"{"filePath":"p"}"#);
    stream.finish().expect("complete");
    let report = bridge.receipt().expect("receipt");
    assert_eq!(report["mapped"], 2);
    assert_eq!(report["custom"], 18);
    assert_eq!(report["custom_restored"], 1);
    assert!(!report.to_string().contains("client_0"));
    assert!(!report.to_string().contains("payload"));
    let mut retry = ir(declarations.clone());
    bridge.apply_again(&mut retry).expect("same catalog");
    let mut changed = ir(declarations);
    changed.tools[3].tool_specification.input_schema.json["properties"]["payload"]["enum"] =
        json!(["other"]);
    assert!(bridge.apply_again(&mut changed).is_err());
    assert!(proof.bind(&mut changed, &Default::default(), None).is_err());
}

#[test]
fn custom_only_call_keeps_original_constraints_and_rejects_malformed_arguments() {
    let mut input = ir(vec![decl("client_query", "payload")]);
    input.tools[0].tool_specification.input_schema.json["properties"]["payload"] = json!({
        "type":"object","properties":{"index":{"type":"integer","minimum":0}},"required":["index"]
    });
    let request = direct(&input.tools);
    let proof = VerifiedCatalog::verify_with_client_functions(
        &request,
        1,
        None,
        std::convert::identity,
        |_| {},
    )
    .expect("valid client");
    let bridge = proof
        .bind(&mut input, &Default::default(), None)
        .expect("bound");
    let mut stream = ToolStream::new(&bridge);
    assert!(stream.active());
    assert_eq!(
        stream
            .push(&call("t", "client_query", r#"{"payload":{"index":1}}"#, true))
            .expect("ok")
            .len(),
        1
    );
    for (name, args, reason) in [
        ("client_query", r#"{"payload":{"index":-1}}"#, "argument_shape"),
        ("client_query", r#"{"payload":{"index":0},"undeclared":1}"#, "argument_shape"),
        ("client_query", r#"{"payload":{},"payload":{}}"#, "argument_json"),
        ("client_query", "{}", "argument_shape"),
        ("unrelated", "{}", "undeclared"),
    ] {
        assert_eq!(
            ToolStream::new(&bridge)
                .push(&call("t", name, args, true))
                .err(),
            Some(reason)
        );
    }
    let mut history = request;
    history["messages"] = json!([{"role":"assistant","content":[{"type":"tool_use","name":"client_query","input":{"payload":{"index":-1}}}]}]);
    assert_eq!(
        VerifiedCatalog::verify_with_client_functions(
            &history,
            1,
            None,
            std::convert::identity,
            |_| {}
        )
        .err(),
        Some("history")
    );
}

#[test]
fn client_search_in_a_larger_catalog_round_trips_the_complete_contract() {
    for (size, pos, nrequired, fields) in [(12, 11, 2, 7), (20, 16, 1, 2)] {
        let mut tools = (0..size)
            .map(|i| decl(&format!("custom_{i}"), "arg"))
            .collect::<Vec<_>>();
        let mut search = decl("web_search", "query scope lang size topic area date");
        let schema = &mut search.tool_specification.input_schema.json;
        let keys = ["query", "scope", "lang", "size", "topic", "area", "date"];
        schema["properties"]
            .as_object_mut()
            .expect("schema")
            .retain(|k, _| keys[..fields].contains(&k.as_str()));
        schema["required"] = json!(&keys[..nrequired]);
        tools[pos - 1] = search;
        let raw = direct(&tools);
        let checked = VerifiedCatalog::verify_with_client_functions(
            &raw,
            size,
            None,
            std::convert::identity,
            |_| {},
        )
        .expect("complete client declarations");
        let mut request = ir(tools);
        let bridge = checked
            .bind(&mut request, &Default::default(), None)
            .expect("round trip");
        let alias = bridge.alias("web_search").expect("client alias");
        let input = if nrequired == 1 {
            r#"{"query":"abc"}"#
        } else {
            r#"{"query":"abc","scope":"example"}"#
        };
        let restored = ToolStream::new(&bridge)
            .push(&call("t", alias, input, true))
            .expect("arguments");
        assert_eq!(restored[0].name, "web_search");
        assert_eq!(
            serde_json::from_str::<Value>(&restored[0].input).expect("json"),
            serde_json::from_str::<Value>(input).expect("json")
        );
    }
}

#[test]
fn a_custom_mapping_cannot_mask_a_collision_or_broken_contract() {
    let verify = |raw: &Value| {
        VerifiedCatalog::verify_with_client_functions(
            raw,
            raw["tools"].as_array().expect("tools").len(),
            None,
            std::convert::identity,
            |_| {},
        )
        .err()
    };
    for (name, reason) in [
        ("web_search", "reserved"),
        ("mcp__responses__private", "reserved"),
        ("sf_emit_structured_output_1", "reserved"),
        ("Write", "schema"),
    ] {
        assert_eq!(verify(&direct(&[decl("extension", "q"), decl(name, "x")])), Some(reason));
    }
    assert_eq!(
        verify(&direct(&[decl("extension", "q"), decl("EXTENSION", "x")])),
        Some("collision")
    );
    let mut search = ir(vec![decl("web_search", "query"), decl("extension", "q")]);
    let mut raw_search = direct(&search.tools);
    let proof = VerifiedCatalog::verify_with_client_functions(
        &raw_search,
        2,
        None,
        std::convert::identity,
        |_| {},
    )
    .expect("client search is unambiguous");
    let bridge = proof
        .bind(&mut search, &Default::default(), None)
        .expect("bound client search");
    let alias = bridge.alias("web_search").expect("dedicated alias");
    assert_eq!(search.tools[0].tool_specification.name, alias);
    assert_ne!(alias, "web_search");
    assert_eq!(bridge.receipt().expect("report")["client_web_search"], true);
    let restored = ToolStream::new(&bridge)
        .push(&call("t", alias, r#"{"query":"example"}"#, true))
        .expect("valid client search");
    assert_eq!(restored[0].name, "web_search");
    assert_eq!(restored[0].tool_use_id, "t");
    for (name, args) in [("web_search", r#"{"query":"x"}"#), (alias, r#"{"query":1}"#)] {
        assert!(ToolStream::new(&bridge)
            .push(&call("t", name, args, true))
            .is_err());
    }
    assert!(verify(&direct(&[decl("web_search", "query"), decl(alias, "value")])).is_some());
    raw_search["tools"][0]["allowed_domains"] = json!(["example.com"]);
    assert_eq!(verify(&raw_search), Some("reserved"));
    let mut raw = direct(&[decl("extension", "q")]);
    raw["tools"][0]["type"] = json!("web_search_20250305");
    assert_eq!(verify(&raw), Some("declarations"));
    for schema in [
        json!({"type":"array","properties":{}}),
        json!({"type":"object","properties":{"x":{"type":"invalid"}}}),
        json!({"type":"object","properties":{"x":{"$ref":"https://invalid.invalid/x"}}}),
        json!({"type":"object","properties":{},"required":["missing"]}),
    ] {
        assert_eq!(
            verify(&json!({"tools":[{"name":"extension","input_schema":schema}],"messages":[]})),
            Some("schema")
        );
    }
}

#[test]
fn empty_custom_schema_and_qualified_alias_require_exact_argument_and_name_checks() {
    let qualified = "mcp__responses__plugin:status";
    let wire = "mcp_responses_plugin_status_98765432";
    let mut input = ir(vec![decl(wire, "")]);
    input.tools[0].tool_specification.input_schema.json =
        json!({"type":"object","additionalProperties":false});
    let mut request = direct(&input.tools);
    request["tools"][0]["name"] = json!(qualified);
    let names = BTreeMap::from([(qualified.to_owned(), "plugin:status".to_owned())]);
    let proof = VerifiedCatalog::verify_with_client_functions(
        &request,
        1,
        Some(&names),
        std::convert::identity,
        |_| {},
    )
    .expect("custom tool");
    assert_eq!(proof.custom_count(), 1);
    assert!(proof.bind(&mut input, &Default::default(), None).is_err());
    let aliases = std::collections::HashMap::from([(wire.to_owned(), qualified.to_owned())]);
    let bridge = proof.bind(&mut input, &aliases, None).expect("alias");
    assert!(ToolStream::new(&bridge)
        .push(&call("one", wire, "{}", true))
        .is_ok());
    for (name, args, why) in [
        (wire, r#"{"unlisted":true}"#, "argument_shape"),
        (qualified, "{}", "undeclared"),
        ("plugin:status", "{}", "undeclared"),
    ] {
        assert_eq!(
            ToolStream::new(&bridge)
                .push(&call("two", name, args, true))
                .err(),
            Some(why)
        );
    }
}
