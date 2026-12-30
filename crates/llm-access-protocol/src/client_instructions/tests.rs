use serde_json::{json, Value};

use crate::client_instructions::{normalize, normalize_internal};

fn base() -> String {
    format!(
        "You are Codex, a coding agent based on GPT-5.\n{}\n<INSTRUCTIONS>Keep project \
         rules.</INSTRUCTIONS>",
        "Built-in instructions. ".repeat(90)
    )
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
        assert!(!report.changed());
        assert_eq!(request, original);
    }
}

#[test]
fn unknown_clients_do_not_leak_catalogs_or_gain_prompt_optimizations() {
    let skills = format!(
        "<skills_instructions>\n- index: {} (file: r0/index/SKILL.md)\n</skills_instructions>",
        "Custom description. ".repeat(20)
    );
    let mut a = json!({"system":base(),"instructions":skills,"tools":[{"name":"private_tool","description":"PATH PRIVATE",
        "input_schema":{"properties":{"b":{},"a":{"default":"PRIVATE"}}}},{"name":"unidentified"}]});
    let original = a.clone();
    let mut known = original.clone();
    known["tools"] = json!([{"name":"exec_command"}]);
    assert_eq!(normalize(&mut known).harness.skill_blocks, 1);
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
    let mut internal = json!({"instructions":base(),"tools":[{"name":"exec_command"}]});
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
fn preserve_long_unreviewed_instructions_and_unlabelled_appendices() {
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
fn compact_only_reviewed_slots_keep_user_tools_and_custom_rules_and_repeat_safely() {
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
    assert_eq!(report.harness.developer_blocks, 1);
    assert_eq!(report.harness.skill_blocks, 1);
    assert!(report.harness.bytes_after < report.harness.bytes_before);
    assert_eq!(value["instructions"], original["instructions"]);
    let developer = value
        .pointer("/input/0/content/0/text")
        .and_then(Value::as_str)
        .expect("developer text");
    for keep in ["Keep leading rule.", "Keep trailing rule.\r\n", "guides", "r0/guide/SKILL.md"] {
        assert!(developer.contains(keep), "{developer}");
    }
    assert!(!developer.contains("Long skill description."));
    assert_eq!(value["tools"], original["tools"]);
    assert_eq!(
        value.pointer("/input/0/content/0/cache_control"),
        original.pointer("/input/0/content/0/cache_control")
    );
    for index in 1..5 {
        assert_eq!(value["input"][index], original["input"][index]);
    }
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
        let inner = json!({"system":[{"type":"text","text":custom},{"type":"text","text":xml},{"type":"text","text":"Append this.  "}],"tools":[{"name":"TaskCreate"}]});
        let mut request = json!({"type":kind,key:inner,"instructions":base()});
        let report = normalize(&mut request);
        assert_eq!(report.harness.id, "claude-code");
        assert_eq!(report.harness.base_blocks, 0);
        assert_eq!(report.harness.skill_blocks, 1);
        assert_eq!(request["instructions"], base());
        assert_eq!(request[key]["system"][0]["text"], custom);
        assert_eq!(request[key]["system"][2]["text"], "Append this.  ");
        let compact = request[key]["system"][1]["text"].as_str().expect("skills");
        assert!(
            compact.contains("format")
                && compact.contains("SKILL.md")
                && !compact.contains("verbose.")
        );
    }
}

#[test]
fn familiar_openings_are_not_permission_to_discard_unreviewed_rules() {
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
            "tools": tools,
            "system": format!("{opening}\n{}{tail}", "Standard built-in. ".repeat(120)),
            "messages":[{"role":"user","content":opening}]
        });
        let original = value.clone();
        let report = normalize(&mut value);
        assert_eq!(report.harness.reason, "tool_signature", "{contract}");
        assert!(!report.changed(), "{contract}");
        assert_eq!(value, original, "{contract}");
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
