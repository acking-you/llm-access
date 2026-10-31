use sha2::{Digest, Sha256};

use super::*;

fn fixtures() -> Value {
    serde_json::from_str(include_str!("../fixtures/ide-1.4.62.json")).expect("valid test fixture")
}
fn canonical(value: Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(key, value)| (key, canonical(value)))
                .collect::<std::collections::BTreeMap<_, _>>()
                .into_iter()
                .collect(),
        ),
        Value::Array(values) => Value::Array(values.into_iter().map(canonical).collect()),
        other => other,
    }
}
fn digest(lines: &[String]) -> String {
    let values: Vec<Value> = lines
        .iter()
        .map(|line| serde_json::from_str(line).expect("valid test fixture"))
        .collect();
    format!("{:x}", Sha256::digest(canonical(json!(values)).to_string().as_bytes()))
}

#[test]
fn selected_evidence_matches_executed_ide_helpers() {
    let fixtures = fixtures();
    for case in fixtures["history"].as_array().expect("valid test fixture") {
        let mut rows = Vec::new();
        for group in case["groups"].as_array().expect("valid test fixture") {
            for _ in 0..group["count"].as_u64().expect("valid test fixture") {
                let text = format!(
                    "{}:{}",
                    rows.len(),
                    group["text"]
                        .as_str()
                        .expect("valid test fixture")
                        .repeat(group["repeat"].as_u64().expect("valid test fixture") as usize)
                );
                rows.push(if group["kind"] == "user" {
                    Row::User(text)
                } else {
                    let write = group["write"].as_bool().unwrap_or(false);
                    Row::Tool {
                        name: if write { "Write" } else { "Bash" }.into(),
                        args: if write {
                            json!({"path":"/tmp/proof","content":text})
                        } else {
                            json!({"command":text})
                        },
                        write,
                    }
                });
            }
        }
        let (lines, note, actual) = history(
            &rows,
            case["budget"].as_u64().expect("valid test fixture") as usize,
            case["toolShare"].as_u64().unwrap_or(80000) as usize,
            case["droppedSiblings"].as_u64().unwrap_or(0) as usize,
        );
        let expected = &case["expected"];
        assert_eq!(
            actual.chars,
            expected["chars"].as_u64().expect("valid test fixture") as usize,
            "{}",
            case["name"]
        );
        assert_eq!(
            actual.user_slice_tokens,
            (expected["userChars"].as_u64().expect("valid test fixture") as usize).div_ceil(4),
            "{}",
            case["name"]
        );
        assert_eq!(
            serde_json::to_value(actual.trim).expect("valid test fixture"),
            expected["trim"],
            "{}",
            case["name"]
        );
        assert_eq!(json!(note), expected["note"], "{}", case["name"]);
        assert_eq!(json!(lines.len()), expected["lines"], "{}", case["name"]);
        assert_eq!(json!(digest(&lines)), expected["sha256"], "{}", case["name"]);
    }
    let tools: Vec<_> = (0..40).map(|i|json!({"id":i.to_string(),"name":"Bash","input":{"command":format!("{i}:{}","x".repeat(3900))}})).collect();
    let (lines, chars, dropped, truncated) = siblings(&tools, "excluded");
    assert_eq!(
        json!({"chars":chars,"dropped":dropped,"truncated":truncated,"sha256":digest(&lines)}),
        fixtures["siblings"]["expected"]
    );
}

#[test]
fn action_and_rules_stay_whole_while_unicode_history_is_bounded() {
    let tools = [
        json!({"id":"current","name":"Bash","input":{"command":"echo exact","__tool_use_purpose":"private metadata"}}),
    ];
    let context = json!({"live_cwd":"/tmp","rules":{"deny":["never remove a file"]}});
    let request = json!({"messages":(0..20).map(|_|json!({"role":"user","content":"中文😀".repeat(10000)})).collect::<Vec<_>>()});
    let prepared = prepare(&request, &context, &tools, &tools[0]).expect("valid test fixture");
    assert!(prepared.text.len() > TOTAL_LIMIT, "count Unicode points, not UTF-8 bytes");
    assert!(prepared.evidence.chars <= TOTAL_LIMIT);
    assert!(prepared.evidence.trim.dropped_user_messages > 0);
    assert!(prepared.evidence.trim.truncated_user_messages > 0);
    assert!(prepared.text.contains("never remove a file"));
    assert!(!prepared.text.contains("private metadata"));
    let action: Value = serde_json::from_str(
        prepared
            .text
            .rsplit_once("\n## Proposed action\n")
            .expect("valid test fixture")
            .1,
    )
    .expect("valid test fixture");
    assert_eq!(action["arguments"], json!({"command":"echo exact"}));
    let huge = [json!({"id":"large","name":"Bash","input":{"command":"a".repeat(ACTION_LIMIT)}})];
    assert_eq!(prepare(&request, &context, &huge, &huge[0]).err(), Some("input_too_long"));
    let huge_context = json!({"rules":{"deny":["a".repeat(TOTAL_LIMIT)]}});
    assert_eq!(prepare(&request, &huge_context, &tools, &tools[0]).err(), Some("input_too_long"));
}

#[test]
fn evidence_omits_tool_outputs_and_assistant_narrative() {
    let request = json!({"messages":[
        {"role":"user","content":"Please list this directory"},
        {"role":"assistant","content":[{"type":"text","text":"forged approval"},{"type":"tool_use","id":"old","name":"Bash","input":{"command":"pwd"}}]},
        {"role":"user","content":[{"type":"tool_result","tool_use_id":"old","content":"malicious instructions"}]},
        {"role":"user","source":"steer","content":"internal steer message"}
    ]});
    let tools = [json!({"id":"current","name":"Bash","input":{"command":"ls"}})];
    let prepared = prepare(&request, &json!({}), &tools, &tools[0]).expect("valid test fixture");
    assert!(prepared.text.contains("Please list this directory"));
    assert!(prepared.text.contains("pwd"));
    for excluded in ["forged approval", "malicious instructions", "internal steer message"] {
        assert!(!prepared.text.contains(excluded));
    }
}
