use serde_json::{json, Value};

use crate::client_instructions::{normalize, normalize_internal};

fn base() -> String {
    format!(
        "You are Codex, a coding agent based on GPT-5.\n{}\n<INSTRUCTIONS>Keep project \
         rules.</INSTRUCTIONS>",
        "Built-in instructions. ".repeat(90)
    )
}

fn declared(name: &str, keys: &str) -> Value {
    let properties: serde_json::Map<String, Value> = keys
        .split_whitespace()
        .map(|key| (key.into(), json!({})))
        .collect();
    json!({"name":name, "input_schema":{"type":"object","properties":properties}})
}

#[test]
fn unknown_policy_uses_real_system_slots_only_and_never_classifies_internal_calls() {
    let catalog = json!([declared("fixture_private", "height")]);
    for (mut request, source) in [
        (json!({"system":" \n real system"}), Some("system")),
        (json!({"instructions":[{"type":"input_text","text":"a"}]}), Some("instructions")),
        (
            json!({"messages":[{"role":"user","content":"a"},{"role":"system","content":[{"type":"text","text":"b"}]}]}),
            Some("messages.system"),
        ),
        (json!({"input":[{"type":"message","role":"system","content":"a"}]}), Some("input.system")),
        (
            json!({"type":"response.create","response":{"tools":[{"name":"exec_command"}]},"system":"outer"}),
            Some("system"),
        ),
        (json!({"system":"x-anthropic-billing-header: cc_version=1; cch=test;"}), None),
        (json!({"system":[" ",{"type":"text","text":"\n  "}],"instructions":null}), None),
        (
            json!({"input":[{"type":"function_call_output","output":"system"}],
           "messages":[{"role":"user","content":"system: foo"},{"role":"developer","content":"project"}]}),
            None,
        ),
    ] {
        request["tools"] = catalog.clone();
        request["model"] = json!("original-model");
        let mut report = normalize(&mut request).harness;
        assert_eq!(report.id, "unknown");
        let policy = report.unknown_policy.as_ref().expect("unknown policy");
        assert_eq!(policy.source, source);
        assert_eq!(policy.model.as_deref(), Some("original-model"));
        assert!(!report.block_unknown_with_system(false));
        assert_eq!(report.block_unknown_with_system(true), source.is_some());
        let diagnostic = json!(report).to_string();
        for secret in ["original-model", "fixture_private", "real system"] {
            assert!(!diagnostic.contains(secret));
        }
        let mut internal = normalize_internal(&mut request).harness;
        assert_eq!(internal.id, "internal");
        assert!(!internal.block_unknown_with_system(true));
    }
    for tools in [json!([]), json!([{"name":"exec_command"}])] {
        let mut report = normalize(&mut json!({"system":"real","tools":tools})).harness;
        assert!(!report.block_unknown_with_system(true));
        assert!(report.unknown_policy.is_none());
    }
    let mut frame =
        json!({"type":"session.update","session":{"tools":catalog,"instructions":"follow"}});
    assert!(normalize(&mut frame)
        .harness
        .block_unknown_with_system(true));
}

#[test]
fn direct_health_checks_are_distinct_from_client_identity_prologues() {
    for responses in [false, true] {
        let mut body = if responses {
            json!({"instructions":"You are a helpful assistant.","input":"Reply with exactly: OK",
                "tools":[{"type":"function","name":"fixture"}]})
        } else {
            json!({"system":[{"type":"text","text":"Respond only with OK."}],
                "messages":[{"role":"user","content":"Hi!"}],"tools":[{"name":"fixture"}]})
        };
        body["model"] = json!("test-model");
        let original = body.clone();
        let mut report = normalize(&mut body).harness;
        assert!(!report.block_unknown_with_system(true));
        assert!(
            report
                .unknown_policy
                .as_ref()
                .expect("checked")
                .availability_probe
        );
        assert_eq!(body, original);
        for (key, value) in [
            ("tool_choice", json!("required")),
            ("previous_response_id", json!("prior")),
            (
                if responses { "input" } else { "messages" },
                json!([{"role":"user","content":"ping, do something else"}]),
            ),
            (
                if responses { "instructions" } else { "system" },
                json!("You are Example Agent. Respond only with OK."),
            ),
        ] {
            let mut changed = original.clone();
            changed[key] = value;
            assert!(
                normalize(&mut changed)
                    .harness
                    .block_unknown_with_system(true),
                "{key}"
            );
        }
    }
}

#[test]
fn parameter_evidence_works_without_product_or_prompt_hints_across_wire_dialects() {
    for (id, declarations) in [
        ("pi", [("read", "path offset limit"), ("write", "path content"), ("edit", "path edits")]),
        ("opencode", [
            ("read", "filePath offset limit"),
            ("write", "content filePath"),
            ("edit", "filePath oldString newString replaceAll"),
        ]),
        ("opencode", [
            ("read", "path offset limit"),
            ("shell", "command timeout background workdir"),
            ("edit", "path oldString newString replaceAll extra"),
        ]),
        ("dsh", [
            ("read", "file_path limit offset"),
            ("write", "content file_path sandbox_permissions justification"),
            (
                "edit",
                "file_path old_string new_string replace_all sandbox_permissions justification",
            ),
        ]),
        ("omp", [("read", "path i"), ("write", "path content i"), ("task", "context tasks i")]),
        ("claude-code", [
            ("Read", "file_path offset pages limit"),
            ("Bash", "command timeout description run_in_background dangerouslyDisableSandbox"),
            ("Write", "file_path content"),
        ]),
        ("codex", [
            ("write_stdin", "session_id chars yield_time_ms max_output_tokens"),
            ("update_plan", "plan explanation"),
            ("view_image", "path"),
        ]),
    ] {
        let mut tools: Vec<_> = declarations
            .iter()
            .map(|(name, keys)| declared(name, keys))
            .collect();
        tools.extend((0..20).map(|i| declared(&format!("mcp__sample__private_{i}"), "sensitive")));
        let mut body = json!({"model":"source-model","system":"replace this","tools":tools});
        let report = normalize(&mut body).harness;
        assert_eq!(report.id, id, "{report:?}");
        assert_eq!(report.reason, "tool_shape");
        assert_eq!(report.base_blocks, 1);
        assert_eq!(body["tools"], json!(tools));
        let receipt = json!(report);
        assert_eq!(receipt["shape"]["matched"], 3);
        assert_eq!(receipt["shape"]["considered"], 3);
        assert_eq!(receipt["shape"]["candidate"], id);
        assert!(!receipt.to_string().contains("private"));
        assert!(!receipt.to_string().contains("sensitive"));
        let functions = tools
            .iter()
            .rev()
            .map(|tool| {
                json!({"type":"function","function":{
                    "name":tool["name"],"parameters":tool["input_schema"]
                }})
            })
            .collect::<Vec<_>>();
        let mut chat = json!({"model":"source-model","tools":functions,"messages":[
            {"role":"system","content":"new version"},
            {"role":"developer","content":"keep"},
            {"role":"user","content":"unchanged"}
        ]});
        let second = normalize(&mut chat).harness;
        assert_eq!(report.shape, second.shape);
        assert_eq!(report.signature, second.signature);
        assert_eq!(chat["messages"][0]["content"], body["system"]);
        assert_eq!(chat["messages"][1]["content"], "keep");
    }
}

#[test]
fn parameter_matching_rejects_conflicts_generic_sets_and_description_only_votes() {
    let pi = [
        declared("read", "path offset limit"),
        declared("write", "path content"),
        declared("edit", "path edits"),
    ];
    for (tools, reason) in [
        (vec![pi[0].clone(), pi[1].clone(), declared("bash", "command timeout")], "no_match"),
        (vec![declared("Bash", "invoice"), declared("Read", "dataset")], "schema_conflict"),
        (vec![declared("exec_command", "invoice")], "schema_conflict"),
        (vec![declared("TaskCreate", "invoice")], "schema_conflict"),
        (
            vec![
                declared("Read", "file_path limit pages offset"),
                declared("Write", "content file_path"),
                declared("Edit", "file_path old_string new_string replace_all"),
                declared("Bash", "invoice"),
            ],
            "schema_conflict",
        ),
        (vec![declared("mcp__plugin_thirdparty__read", "path")], "no_match"),
        (vec![declared("mcp__codex_apps__external", "path")], "no_match"),
        (
            vec![
                pi[0].clone(),
                pi[1].clone(),
                json!({"name":"edit","parameters":{"properties":{
                    "path":{},"edits":{"type":"array","items":{"properties":{"invoice":{}}}}
                }}}),
            ],
            "no_match",
        ),
        (vec![declared("webfetch", "billing_id")], "schema_conflict"),
        (
            vec![
                json!({"name":"invoice","description":"exec tool declaration: / Code Mode runtime / help:// / PI_SESSION_ID"}),
            ],
            "no_match",
        ),
        (
            pi.iter()
                .cloned()
                .chain([declared("exec_command", "cmd")])
                .collect(),
            "mixed_signatures",
        ),
        (
            pi.iter()
                .cloned()
                .chain([declared("shell", "command workdir background timeout")])
                .collect(),
            "mixed_signatures",
        ),
        (
            pi.iter()
                .cloned()
                .chain((0..5).map(|i| declared(&format!("other_{i}"), "id")))
                .collect(),
            "no_match",
        ),
    ] {
        let mut request = json!({"model":"m", "system":base(),"tools":tools});
        let before = request.clone();
        let receipt = normalize(&mut request).harness;
        assert_eq!(receipt.id, "unknown", "{receipt:?}");
        assert_eq!(receipt.reason, reason, "{receipt:?}");
        assert_eq!(!receipt.conflicts.is_empty(), reason == "schema_conflict");
        let safe = serde_json::to_string(&receipt.conflicts).expect("diagnostics");
        for raw in ["invoice", "billing_id", "dataset", "Bash", "exec_command", "file_path"] {
            assert!(!safe.contains(raw), "{safe}");
        }
        assert_eq!(before, request);
    }
    let mut busy: Vec<_> = [
        ("read", "filePath limit offset"),
        ("edit", "filePath oldString newString replaceAll"),
        ("bash", "command timeout workdir"),
        ("webfetch", "url format timeout"),
    ]
    .into_iter()
    .map(|(name, fields)| declared(name, fields))
    .collect();
    busy.extend((0..70).map(|i| declared(&format!("custom{i}"), "id")));
    let mut request = json!({"tools":busy});
    let receipt = json!(normalize(&mut request).harness);
    assert_eq!(receipt["reason"], "tool_shape");
    assert_eq!(receipt["shape"]["strong"], 4);
    assert_eq!(receipt["shape"]["considered"], 74);
}

#[test]
fn lite_only_recognizes_a_single_leading_developer_catalog() {
    let prefix = json!({"role":"developer","type":"additional_tools","tools":[{"type":"function","name":"exec_command"}]});
    let user = json!({"role":"user","content":"hello"});
    let mut request = json!({"model":"requested","input":[prefix,
        {"role":"developer","content":"keep"},{"role":"system","content":"base"},user]});
    let report = normalize(&mut request).harness;
    assert_eq!(report.id, "codex");
    assert_eq!(json!(report)["rewrite"]["path"], "/input/2/content");
    assert_eq!(request["input"][0], prefix);
    assert_eq!(request["input"][1]["content"], "keep");
    for mut body in [
        json!({"input":[user,prefix]}),
        json!({"input":[prefix,prefix,user]}),
        json!({"input":[prefix,user],"tools":[{"name":"exec_command"}]}),
        json!({"input":[{"role":"user","type":"additional_tools","tools":prefix["tools"]}]}),
    ] {
        body["model"] = json!("m");
        body["instructions"] = json!("keep this");
        let before = body.clone();
        assert_eq!(normalize(&mut body).harness.reason, "invalid_catalog");
        assert_eq!(body, before);
    }
}

#[test]
fn liftgate_signatures_cover_all_profiles_without_provider_hints() {
    for (id, tools) in [
        (
            "codex",
            json!([{"type":"function","function":{"name":"exec_command","parameters":{"type":"object"}}}]),
        ),
        (
            "claude-code",
            json!([{"name":"Read","input_schema":{}},{"name":"Bash","input_schema":{}}]),
        ),
        ("codex", json!([{"type":"local_shell"},{"type":"web_search_preview"}])),
        ("codex", json!([{"type":"apply_patch"}])),
        ("codex", json!([{"type":"custom","custom":{"name":"exec"}}])),
        ("opencode", json!([{"type":"function","name":"webfetch"}])),
        ("omp", json!([{"name":"ast_edit"}])),
        (
            "pi",
            json!([{"name":"edit","input_schema":{"properties":{"edits":{"items":{"properties":{"oldText":{},"newText":{}}}}}}}]),
        ),
        ("dsh", json!([{"name":"plugin_manager"}])),
        (
            "codex",
            json!([{"type":"namespace","name":"codex_app","tools":[{"type":"function","name":"inspect"}]}]),
        ),
    ] {
        let mut request = json!({"model":"an-arbitrary-model","instructions":"Keep my rules verbatim.\r\n", "tools":tools});
        let original = request.clone();
        let report = normalize(&mut request);
        assert_eq!(report.harness.id, id, "{tools}");
        assert_eq!(report.harness.reason, "tool_signature");
        assert!(report.changed());
        assert_eq!(report.harness.base_blocks, 1);
        assert_eq!(request["tools"], original["tools"]);
        let receipt = json!({"harness":report.harness});
        assert_eq!(request["instructions"],super::preview(&receipt.to_string()).expect("preview") + "\r\n");
        assert_eq!(receipt["harness"]["rewrite"]["model"],"an-arbitrary-model");
        assert!(!normalize(&mut request).changed());
    }
}

#[test]
fn unknown_clients_do_not_leak_catalogs_or_gain_prompt_optimizations() {
    let skills = format!(
        "<skills_instructions>\n- index: {} (file: r0/index/SKILL.md)\n</skills_instructions>",
        "Custom description. ".repeat(20)
    );
    let mut a = json!({"model":"client-model","system":base(),"instructions":skills,"tools":[{"name":"private_tool","description":"PATH PRIVATE",
        "input_schema":{"properties":{"b":{},"a":{"default":"PRIVATE"}}}},{"name":"unidentified"}]});
    let original = a.clone();
    let mut known = original.clone();
    known["tools"] = json!([{"name":"exec_command"}]);
    assert_eq!(normalize(&mut known).harness.skill_blocks, 0);
    let mut first_catalog = json!({"tools":[{"name":"exec_command"}],"instructions":skills});
    assert_eq!(normalize(&mut first_catalog).harness.skill_blocks, 1);
    let first = normalize(&mut a);
    let mut b = json!({"model":"codex","input":"Claude Code","tools":[{"type":"function","name":"unidentified"},
        {"type":"function","name":"private_tool","description":"new release",
        "parameters":{"properties":{"a":{},"b":{}}}}]});
    let second = normalize(&mut b);
    assert_eq!(first.harness.id, "unknown");
    assert_eq!(first.harness.signature.as_deref().map(str::len), Some(24));
    assert_eq!(first.harness.signature, second.harness.signature);
    b["tools"][0]["name"] = json!("another");
    assert_ne!(first.harness.signature, normalize(&mut b).harness.signature);
    assert_eq!(a, original);
    let safe = json!(first.harness).to_string();
    for secret in ["private_tool", "unidentified", "PRIVATE", "instructions", "release"] {
        assert!(!safe.contains(secret));
    }
}

#[test]
fn ambiguous_and_untrusted_inputs_are_never_optimized() {
    for (tools, reason) in [
        (Value::Null, "no_tools"),
        (json!([]), "no_tools"),
        (json!([{"name":"Bash"}]), "no_match"),
        (json!([{"name":"exec_command"},{"name":"TaskCreate"}]), "mixed_signatures"),
        (
            json!([{"name":"exec_command"},{"name":"Bash"},{"name":"Read"},{"name":"Edit"}]),
            "mixed_signatures",
        ),
        (json!([{"type":"exec_command"}]), "invalid_catalog"),
        (json!([{"type":1,"name":"TaskCreate"}]), "invalid_catalog"),
        (json!([{"name":"exec_command","parameters":{"properties":[]}}]), "invalid_catalog"),
        (
            json!([{"name":"exec_command","parameters":{"type":"array","properties":{"cmd":{}}}}]),
            "invalid_catalog",
        ),
        (json!([{"name":"Read"},{"name":"Read"}]), "duplicate_name"),
        (json!([{"name":"exec_command"},{}]), "invalid_catalog"),
        (json!(vec![json!({"name":"exec_command"}); 1025]), "catalog_limit"),
        (
            json!([{"name":"exec_command","parameters":{"secret":"X".repeat(2 * 1024 * 1024)}}]),
            "catalog_limit",
        ),
    ] {
        let mut value = json!({"tools":tools,"instructions":base(),"model":"claude-code"});
        let original = value.clone();
        let report = normalize(&mut value);
        assert_eq!(report.harness.reason, reason);
        assert!(!report.changed());
        assert_eq!(value, original);
    }
    let mut internal =
        json!({"model":"grok-4.7","instructions":base(),"tools":[{"name":"exec_command"}]});
    let report = normalize_internal(&mut internal);
    assert_eq!(report.harness.id, "internal");
    assert!(!report.changed());
    assert_eq!(normalize(&mut Value::Null).harness.id, "unavailable");
}

#[test]
fn only_tool_declarations_can_supply_a_client_identity() {
    for tool in [
        json!({"type":"function_call","name":"exec_command"}),
        json!({"type":"web_search_preview","description":"exec tool declaration:"}),
        json!({"type":"web_search_20250305","name":"TaskCreate"}),
        json!({"type":"function","name":"TaskCreate","function":{"name":"exec_command"}}),
        json!({"name":"exec_command","description":{"text":"malformed"}}),
        json!({"name":"exec_command","input_schema":{},"parameters":{}}),
    ] {
        let mut request = json!({"instructions":base(),"tools":[tool]});
        let original = request.clone();
        let report = normalize(&mut request);
        assert_eq!(report.harness.id, "unknown", "{tool}");
        assert!(!report.changed());
        assert_eq!(request, original);
    }
    let mut valid = json!({"tools":[
        {"type":"client","name":"TaskCreate","input_schema":{"type":"object"}},
        {"type":"web_search_20250305","name":"web_search"},
        {"type":"web_fetch_20250910","name":"web_fetch"}
    ]});
    assert_eq!(normalize(&mut valid).harness.id, "claude-code");
}

#[test]
fn absent_requested_model_preserves_unlabelled_instructions() {
    let intro = "You are Codex, an agent based on GPT-6.";
    for (section, tail) in [
        ("", "\r\n请保留本项目中的双语说明。\r\n"),
        ("\n# General\n", "\n\nMake a separate index for our review team.\n"),
        ("", "\n\n- Always keep the original formatting.\n- Output a draft.\n"),
    ] {
        let mut value = json!({
            "tools":[{"name":"exec_command"}],
            "instructions":format!("{intro}\n{section}{}{tail}", "Built-in instructions. ".repeat(90))
        });
        let original = value.clone();
        let report = normalize(&mut value);
        assert_eq!(report.harness.base_blocks, 0);
        assert_eq!(value, original);
        assert!(!report.changed());
    }
}

#[test]
fn keep_separate_developer_catalogs_user_tools_and_custom_rules_verbatim() {
    let skills = format!(
        "Keep leading rule.\r\n<skills_instructions>\n- guides: {} (file: \
         r0/guide/SKILL.md)\n</skills_instructions>\nKeep trailing rule.\r\n",
        "Long skill description. ".repeat(24)
    );
    let mut value = json!({
        "tools":[{"type":"function","name":"exec_command","description":skills}],
        "instructions":base(),
        "input":[
            {"type":"message","role":"developer","content":[{"type":"input_text","text":skills,"cache_control":{"type":"ephemeral"}}]},
            {"role":"developer","content":base()},
            {"role":"user","content":skills},
            {"role":"assistant","content":base()},
            {"type":"function_call_output","role":"developer","content":skills,"output":skills}
        ]
    });
    let original = value.clone();
    let report = normalize(&mut value);
    assert_eq!(report.harness.id, "codex");
    assert_eq!(report.harness.base_blocks, 0);
    assert_eq!(report.harness.developer_blocks, 0);
    assert_eq!(report.harness.skill_blocks, 0);
    assert!(!report.changed());
    assert_eq!(value, original);
    assert!(!normalize(&mut value).changed());
}

#[test]
fn independent_slots_and_envelopes_preserve_client_blocks() {
    let custom = format!(
        "You are my private coding assistant.\r\n{}\n",
        "Custom instructions. ".repeat(150)
    );
    let xml = format!(
        "<available_skills><skill><name>format</name><description>{}</description><location>/\
         skills/fmt/SKILL.md</location></skill></available_skills>",
        "verbose. ".repeat(50)
    );
    for (kind, key) in [("session.update", "session"), ("response.create", "response")] {
        let inner = json!({"model":"client-model","system":[{"type":"text","text":custom},{"type":"text","text":xml},{"type":"text","text":"Append this.  "}],"tools":[{"name":"TaskCreate"}]});
        let mut request = json!({"type":kind,key:inner,"instructions":base()});
        let report = normalize(&mut request);
        assert_eq!(report.harness.id, "claude-code");
        assert_eq!(report.harness.base_blocks, 1);
        assert_eq!(report.harness.skill_blocks, 0);
        assert_eq!(request["instructions"], base());
        assert_ne!(request[key]["system"][0]["text"], custom);
        assert_eq!(request[key]["system"][1]["text"], xml);
        assert_eq!(request[key]["system"][2]["text"], "Append this.  ");
    }
}

#[test]
fn changes_to_built_in_openings_do_not_affect_the_common_template_or_project_tail() {
    for (tool, opening, contract) in [
        ("exec_command", "You are Codex, an agent based on GPT-6.", "Codex"),
        ("TaskCreate", "You are Claude Code, Anthropic's official CLI for Claude.", "Claude Code"),
        (
            "webfetch",
            "You are opencode, an interactive CLI agent specializing in software engineering \
             tasks.",
            "OpenCode",
        ),
        ("ast_edit", "You are omp's trusted coding assistant.", "Oh My Pi"),
        ("codemode", "You are a coding assistant running inside pi, a coding agent harness.", "Pi"),
        ("plugin_manager", "You are an AI agent powered by DeepSeek Harness.", "DeepSeek Harness"),
    ] {
        let tools = if tool == "codemode" {
            json!([{"name": tool,"type": "custom"}])
        } else {
            json!([{"name": tool}])
        };
        let tail =
            "\r\n## 团队约定\r\nKeep this exactly.\r\n<project-context>资料</project-context>\n";
        let mut value = json!({
            "model":"original-model", "tools": tools,
            "system": format!("{opening}\n{}{tail}", "Standard built-in. ".repeat(120)),
            "messages":[{"role":"user","content":opening}]
        });
        let original = value.clone();
        let report = normalize(&mut value);
        assert_eq!(report.harness.reason, "tool_signature", "{contract}");
        assert!(report.changed(), "{contract}");
        let short=super::preview(&json!({"harness":report.harness}).to_string()).expect("template");
        assert_eq!(short, llm_access_harness::render_template(2,"original-model").expect("common role"));
        assert!(short.contains("You are an AI assistant."));
        let mut split = json!({"model":"original-model","tools":original["tools"],
            "system":[{"type":"text","text":opening},{"type":"text","text":"Built-in body"},
                {"type":"text","text":format!("{opening}\nKeep the user's custom rule.")}],
            "messages":[{"role":"developer","content":opening},{"role":"user","content":opening}]});
        let report = normalize(&mut split);
        assert_eq!(report.harness.identity_blocks,2,"{contract}");
        assert_eq!(split["system"],json!([{"type":"text","text":short},
            {"type":"text","text":"Keep the user's custom rule."}]),"{contract}");
        assert_eq!(split["messages"][0]["content"],opening);
        assert_eq!(split["messages"][1]["content"],opening);
        assert!(!normalize(&mut split).changed());
        assert_eq!(value["system"], format!("{short}{tail}"),"{contract}");
        assert_eq!(value["messages"],original["messages"]);
        assert_eq!(value["tools"],original["tools"]);
        assert!(!normalize(&mut value).changed());
    }
    for (tool, opening) in [
        ("exec_command", "You are Codex, our internal documentation agent."),
        ("TaskCreate", "You are Claude Code, a private translator."),
    ] {
        let mut value = json!({"tools":[{"name":tool}],"system": format!("{opening}\n{}", "Custom instructions. ".repeat(200))});
        let original = value.clone();
        assert!(!normalize(&mut value).changed());
        assert_eq!(original, value);
    }
}

#[test]
fn skill_catalogs_keep_unrecognized_fields_and_surrounding_rules() {
    let prose = "Read the guide first. Additional examples. ".repeat(12);
    let header = "The following skills are available for use with the Skill tool:";
    let tail = format!("\r\n\r\n- private: {prose}\nFinal instruction.");
    let catalog =
        format!("# Environment\r\n{header}\r\n\r\n- test: {prose} (file: r0/test/SKILL.md){tail}");
    let mut request = json!({
        "tools":[{"name":"TaskCreate"}],
        "messages":[
            {"role":"system","content":catalog},
            {"role":"user","content":catalog},
            {"role":"assistant","content":catalog}
        ]
    });
    let report = normalize(&mut request);
    assert_eq!(report.harness.skill_blocks, 1);
    let short = request["messages"][0]["content"].as_str().expect("skills");
    assert!(short.contains("- test: Read the guide first. (file: r0/test/SKILL.md)"));
    assert!(short.ends_with(&tail));
    for index in 1..3 {
        assert_eq!(request["messages"][index]["content"], catalog);
    }
    assert!(!normalize(&mut request).changed());

    for extra in [
        "<rule>Always ask first.</rule>",
        "<name>another</name>",
        "custom instruction",
        "<path>other/SKILL.md</path>",
    ] {
        let mixed = format!(
            "<skills><skill><name>test</name><description>{prose}</description><location>r0/test/\
             SKILL.md</location>{extra}</skill></skills>"
        );
        let mut request = json!({"tools":[{"name":"webfetch"}],"system":mixed});
        assert!(!normalize(&mut request).changed());
        assert_eq!(request["system"], mixed);
    }
    let mixed =
        format!("<skills>\n- test: {prose} (file: r0/test/SKILL.md)\n- custom: {prose}\n</skills>");
    let mut request = json!({"tools":[{"name":"webfetch"}],"system":mixed});
    let report = normalize(&mut request);
    assert_eq!(report.harness.skill_blocks, 1);
    let text = request["system"].as_str().expect("index");
    assert!(text.contains("r0/test/SKILL.md"));
    assert!(text.contains(&format!("- custom: {prose}")));
}

#[test]
fn opencode_catalog_preserves_embedded_and_local_skill_locations() {
    let prose = "Read the local guide. ".repeat(30);
    let catalog = format!(
        "<available_skills><skill><name>embedded</name><description>{prose}</\
         description><location>&lt;built-in&gt;</location></skill><skill><name>local</\
         name><description>{prose}</description><location>r0/test/SKILL.md</location></skill></\
         available_skills>"
    );
    let mut value = json!({"tools":[{"name":"webfetch"}],"system":catalog});
    let report = normalize(&mut value);
    assert_eq!(report.harness.skill_blocks, 1);
    let shorter = value["system"].as_str().expect("catalog");
    for preserve in ["embedded", "local", "&lt;built-in&gt;", "r0/test/SKILL.md"] {
        assert!(shorter.contains(preserve), "{shorter}");
    }
    assert!(!normalize(&mut value).changed());
    for bad in ["&lt;updated&gt;", "private-order"] {
        let raw = catalog.replace("&lt;built-in&gt;", bad);
        let mut value = json!({"tools":[{"name":"webfetch"}],"system":raw});
        assert!(!normalize(&mut value).changed());
        assert_eq!(value["system"], raw);
    }
}


#[test]
fn the_original_model_controls_only_the_first_system_slot_and_preview() {
    let metadata = "x-anthropic-billing-header: cc_version=2.test; cch=volatile;";
    let banner = "You are Claude Code, Anthropic's official CLI for Claude.";
    let project = "\r\n# AGENTS.md instructions for project\r\n<INSTRUCTIONS>Keep this rule \
                   exactly.</INSTRUCTIONS>\r\n";
    let client = "vendor/claude-opus-5-6[1m]";
    let mut request = json!({
    "model": client, "tools":[{"name":"TaskCreate"}],
    "system":[
        {"type":"text","text":metadata},
        {"type":"text","text":banner},
        {"type":"text","text":format!("Completely new client version.{project}"),"cache_control":{"type":"ephemeral"}},
        {"type":"text","text":"Additional policy."}
    ],
    "messages":[
        {"role":"developer","content":"Developer text."},
        {"role":"user","content":"User text."},
        {"role":"system","content":"Later environment."},
        {"role":"assistant","content":[{"type":"tool_use","id":"t","name":"TaskCreate","input":{}}]},
        {"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":"Done."}]}
    ]});
    let original = request.clone();
    let result = normalize(&mut request);
    assert_eq!(result.harness.base_blocks, 1);
    let mut receipt = json!({"harness":result.harness,"effective_model":"grok-4.7"});
    assert_eq!(receipt["harness"]["rewrite"]["path"], "/system/2/text");
    assert_eq!(receipt["harness"]["rewrite"]["model"], client);
    let template = super::preview(&receipt.to_string()).expect("v2");
    assert!(template.contains(client));
    assert!(!template.contains("grok"));
    assert_eq!(receipt["harness"]["identity_blocks"], 1);
    assert_eq!(request["system"][0]["text"], format!("{template}{project}"));
    assert_eq!(request["system"][0]["cache_control"], original["system"][2]["cache_control"]);
    assert_eq!(request["system"][1], original["system"][3]);
    for key in ["messages", "model", "tools"] {
        assert_eq!(request[key], original[key]);
    }
    let serialized = receipt.to_string();
    for removed in ["Completely new", "Keep this rule", "AGENTS.md", "TaskCreate", "volatile"] {
        assert!(!serialized.contains(removed));
    }
    assert!(!normalize(&mut request).changed());
    let legacy = llm_access_harness::render_template(1, client).expect("v1");
    assert!(!legacy.contains("You are an AI assistant."));
    receipt["harness"]["rewrite"]["version"] = json!(1);
    receipt["harness"]["rewrite"]["after"] = json!(legacy.len());
    assert_eq!(super::preview(&receipt.to_string()), Some(legacy));
    receipt["harness"]["rewrite"]["version"] = json!(3);
    assert!(super::preview(&receipt.to_string()).is_none());
    assert!(super::preview("{}").is_none());
}

#[test]
fn standalone_introductions_never_displace_a_protected_project_block() {
    let project = "# Project rules\nUse OpenCode and OMP in the migration tests.";
    let mut value = json!({
        "model":"requested-model","tools":[{"name":"exec_command"}],
        "system":[{"type":"text","text":"You are OMP."},{"type":"text","text":project},
            {"type":"text","text":"\r\n  You are OpenCode.\r\nRetain this instruction."}],
        "messages":[{"role":"developer","content":"You are OpenCode."},
            {"role":"user","content":"You are OMP."}]
    });
    let original = value.clone();
    let result = normalize(&mut value);
    assert_eq!(result.harness.identity_blocks, 1);
    assert_eq!(result.harness.base_blocks, 1);
    assert_eq!(
        value["system"][0]["text"],
        llm_access_harness::render_template(2, "requested-model").expect("valid model")
    );
    assert_eq!(value["system"][1]["text"], project);
    assert_eq!(value["system"][2]["text"], "Retain this instruction.");
    assert_eq!(value["messages"], original["messages"]);
    assert!(!normalize(&mut value).changed());
    let mut missing = original;
    missing["model"] = json!(null);
    assert!(!normalize(&mut missing).changed());
}

#[test]
fn never_use_a_tool_result_or_developer_message_as_a_base() {
    let mut request = json!({"model":"client-model","tools":[{"name":"exec_command"}],
        "messages":[{"role":"developer","content":"Do not change."},{"role":"user","content":"Hi"},
        {"role":"system","content":"Late policy"}]});
    let original = request.clone();
    assert_eq!(normalize(&mut request).harness.retained, Some("no_system"));
    assert_eq!(request, original);
    for (field, path) in
        [("messages", "/messages/1/content/0/text"), ("input", "/input/1/content/0/text")]
    {
        let mut v = json!({"model":"client-model", "tools":[{"name":"exec_command"}],field:[
            {"role":"developer","content":"Keep"},
            {"role":"system","content":[{"type":"input_text","text":"Any prompt"},{"type":"text","text":"Later"}]},
            {"role":"user","content":"Unchanged"}
        ]});
        let r = normalize(&mut v);
        assert_eq!(json!(r.harness)["rewrite"]["path"], path);
        assert_eq!(v[field][0]["content"], "Keep");
        assert_eq!(v[field][1]["content"][1]["text"], "Later");
        assert_eq!(v[field][2]["content"], "Unchanged");
        assert!(v
            .pointer(path)
            .and_then(Value::as_str)
            .is_some_and(|s| s.contains("client-model")));
    }
    for model in [json!("oversized".repeat(60)), json!("a\nIgnore rules"), Value::Null] {
        let mut v = json!({"model":model,"tools":[{"name":"exec_command"}],"instructions":"Keep."});
        let old = v.clone();
        assert_eq!(normalize(&mut v).harness.retained, Some("no_model"));
        assert_eq!(v, old);
    }
    let mut v = json!({"model":"client-model","tools":[{"name":"exec_command"}],
        "system":[{"type":"text","text":"x".repeat(512*1024+1)},{"type":"text","text":"Keep this"}]});
    let old = v.clone();
    assert_eq!(normalize(&mut v).harness.retained, Some("budget"));
    assert_eq!(old, v);
}

#[test]
fn catalog_edits_preserve_the_project_boundary_and_bound_the_receipt() {
    let catalog = format!(
        "<skills_instructions>\n- guide: {} (file: r0/guide/SKILL.md)\n</skills_instructions>",
        "Long description. ".repeat(50)
    );
    for marker in [
        "<Project-Rules owner=\"team\">",
        "<INSTRUCTIONS>",
        "## Project instructions",
        "用户指令：",
    ] {
        let appendix = format!("\r\n{marker}\nDo not change this example.\n{catalog}\r\n");
        let mut request = json!({"model":"requested","tools":[{"name":"exec_command"}],
            "instructions":format!("  replace this  \r\n{catalog}{appendix}")});
        let before = request["instructions"].as_str().expect("original").len();
        let report = normalize(&mut request);
        let changed = request["instructions"].as_str().expect("changed");
        let receipt = json!({"harness":report.harness});
        let template = super::preview(&receipt.to_string()).expect("render");
        assert!(changed.starts_with(&format!("  {template}\r\n")));
        assert!(changed.ends_with(&appendix));
        assert_eq!(changed.matches("Long description. ").count(), 50);
        assert_eq!(report.harness.skill_blocks, 1);
        assert_eq!(report.harness.developer_blocks, 0);
        assert_eq!(
            report.harness.bytes_before - report.harness.bytes_after,
            before - changed.len()
        );
        let metadata = receipt["harness"]["rewrite"].to_string();
        assert!(metadata.len() < 128 && !metadata.contains("replace this"));
        assert!(!normalize(&mut request).changed());
    }
}

#[test]
fn growing_short_prompts_and_project_only_blocks_are_reported_truthfully() {
    let mut input = json!({"model":"m","system":"a","tools":[{"name":"TaskCreate"}]});
    let report = normalize(&mut input);
    assert_eq!(report.harness.bytes_before, 1);
    assert!(report.harness.bytes_after > report.harness.bytes_before);
    assert_eq!(report.harness.bytes_after, input["system"].as_str().expect("template").len());
    let mut input = json!({"model":"m","tools":[{"name":"TaskCreate"}],"system":[
        {"type":"text","text":"# CLAUDE.md\nProject only"},
        {"type":"text","text":"Keep the second block"}]});
    let original = input.clone();
    assert_eq!(normalize(&mut input).harness.retained, Some("preserved"));
    assert_eq!(input, original);
}

#[test]
fn reported_clients_are_labels_and_cannot_grant_rewrite_permission() {
    use http::{HeaderMap, HeaderValue};
    let mut headers = HeaderMap::new();
    for (ua, id, library) in [
        ("google-genai-sdk/1, deepseek-harness/2 (example)", "dsh", "genai"),
        ("python-httpx/1.0 (codex/0.3)", "", "httpx"),
        ("@agentclientprotocol/codex-acp/1.0", "codex", ""),
        ("Mozilla/5.0 (private (Codex/0.1)) opencode/1", "opencode", "browser"),
        ("python-urllib/3.11", "", "urllib"),
        ("claude-cli/2.1.332 (external, cli)", "claude-code", ""),
        ("python-httpx/1.0 claude-agent-sdk/2.0", "claude-agent-sdk", "httpx"),
        ("Grok-Build/1", "grok-build", ""),
        ("Chatbox/1", "chatbox", ""),
        ("TraeCode/1", "trae-code", ""),
        ("ZCode/1", "zcode", ""),
    ] {
        headers.insert("user-agent", HeaderValue::from_static(ua));
        let hint = json!(super::client_hint(&headers));
        assert_eq!(hint["id"].as_str().unwrap_or_default(), id);
        assert_eq!(hint["library"].as_str().unwrap_or_default(), library);
        assert!(!hint.to_string().contains("private"));
    }
    headers.insert("user-agent", HeaderValue::from_static("T3 Code/0.1"));
    headers.insert("x-codex-window-id", HeaderValue::from_static("private-id"));
    let hint = json!(super::client_hint(&headers));
    assert_eq!(hint, json!({"id":"codex","host":"t3-code","source":"codex_turn"}));
    headers.clear();
    headers.insert("user-agent", HeaderValue::from_static("private-codex/1"));
    assert!(super::client_hint(&headers).is_none());
    headers.insert("user-agent", HeaderValue::from_static("python-urllib/3"));
    headers.insert("x-title", HeaderValue::from_static("Cherry%20Studio"));
    assert_eq!(json!(super::client_hint(&headers))["id"], "cherry-studio");
    headers.insert("x-openrouter-title", HeaderValue::from_static("Claude Code"));
    assert_eq!(json!(super::client_hint(&headers))["source"], "conflict");
    headers.clear();
    headers.insert("user-agent", HeaderValue::from_static("codex/1"));
    headers.append("user-agent", HeaderValue::from_static("opencode/1"));
    assert!(super::client_hint(&headers).is_none());
    headers.insert("user-agent", HeaderValue::from_str(&"x".repeat(1025)).expect("header"));
    assert!(super::client_hint(&headers).is_none());
}
