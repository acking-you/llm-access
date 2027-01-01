use super::*;
use crate::{
    budget_compaction::{compact_plan, measure},
    canonical::{generate::project, Assistant, Conversation, Output, Protocol},
    request_limits::MAX_INPUT_CONTENT_CHARS,
    wire::ToolUseEntry,
};

fn budget(tokens: u64) -> Budget {
    Budget {
        input_tokens: tokens,
        content_chars: MAX_INPUT_CONTENT_CHARS,
    }
}

fn assistant(parts: Vec<AssistantPart>) -> Turn {
    Turn::Assistant(Assistant {
        parts,
        ..Default::default()
    })
}

fn call(id: &str) -> AssistantPart {
    AssistantPart::Call(ToolUseEntry::new(id, "read_file"))
}

fn output(id: &str) -> UserPart {
    UserPart::Output(Output {
        id: id.into(),
        text: format!("result-{id}"),
        failed: false,
        media: Vec::new(),
    })
}

fn conversation() -> Conversation {
    let mut dialog = Conversation::single("gpt-5.6-sol", "root", "newest".into());
    dialog.instructions = Some("keep-instructions".into());
    dialog.history = vec![
        Turn::User(vec![UserPart::Text("obsolete ".repeat(1_000))]),
        assistant(vec![call("a-first"), call("b-second")]),
        Turn::User(vec![output("b-second"), output("a-first")]),
        assistant(vec![AssistantPart::Text("prior answer".into())]),
        Turn::User(vec![UserPart::Text("keep-intent".into())]),
        assistant(vec![call("pending")]),
    ];
    dialog.current.push(output("pending"));
    dialog
}

fn signed(label: &str, size: usize) -> AssistantPart {
    AssistantPart::Reasoning(crate::wire::ReasoningContent::ReasoningText {
        reasoning_text: crate::wire::ReasoningText {
            text: "summary".into(),
            signature: format!("{label}{}", "Z3e1L9q8".repeat(size)),
        },
    })
}

#[test]
fn single_long_tool_chain_can_fit_sol_without_cutting_prose_or_call_results() {
    let mut c = Conversation::single("gpt-5.6-sol", "root", "keep-current".into());
    c.instructions = Some("keep-system".into());
    c.history = vec![
        Turn::User(vec![UserPart::Text("keep-task".into())]),
        assistant(vec![
            signed("keep-protected", 4),
            AssistantPart::Call(ToolUseEntry::new("plan", "update_plan")),
        ]),
        Turn::User(vec![output("plan")]),
    ];
    // Synthetic 43 reasoning blocks, 51 calls, with parallel results
    // delivered in reverse order. No complete user exchange to drop.
    for i in 0..41 {
        let id = format!("step-{i}");
        let mut parts = vec![
            signed(&format!("history-{i}-seal"), 3200),
            AssistantPart::Text(format!("keep-answer-{i}")),
            AssistantPart::Call(
                ToolUseEntry::new(&id, "read_file")
                    .with_input(serde_json::json!({"signature":"keep-user-argument"})),
            ),
        ];
        let mut results = vec![output(&id)];
        if i < 8 {
            let other = format!("parallel-{i}");
            parts.push(call(&other));
            results.insert(0, output(&other));
        }
        c.history.push(assistant(parts));
        c.history.push(Turn::User(results));
    }
    c.history
        .push(assistant(vec![signed("keep-current-seal", 32), call("current")]));
    c.current.push(output("current"));
    let original = Arc::new(c);
    for (protocol, system) in [(Protocol::Generate, false), (Protocol::Responses, true)] {
        let mut plan = EffectiveRequest::new(original.clone(), protocol);
        plan.system_field = system;
        let mut state = project(&original, system, None);
        let r = compact_plan(&mut plan, &mut state, budget(900_000)).expect("valid");
        assert_eq!(r.outcome, "compacted");
        assert!(r.before.estimated_input_tokens > SHORT_CONTEXT);
        assert!(r.after.estimated_input_tokens <= SHORT_CONTEXT);
        assert_eq!(r.stages.len(), 1);
        assert_eq!(r.stages[0].operation, "omit_settled_tool_reasoning");
        let n = r
            .sol_short_context
            .as_ref()
            .expect("Sol policy")
            .omitted_tool_reasoning_blocks
            .expect("count");
        assert!((1..41).contains(&n));
        let audit = serde_json::to_string(&r).expect("report");
        assert!(!audit.contains("keep-") && !audit.contains("Z3e1L9q8"));
        let projected = project(&plan.conversation, system, None);
        assert_eq!(
            serde_json::to_vec(&projected).expect("fixture serialization"),
            serde_json::to_vec(&state).expect("fixture serialization")
        );
        let wire = plan.compile(None).expect("compile");
        let body = std::str::from_utf8(&wire).expect("fixture serialization");
        for kept in [
            "keep-system",
            "keep-task",
            "keep-answer-0",
            "keep-protected",
            "keep-user-argument",
            "keep-current-seal",
            "result-parallel-0",
            "result-step-0",
            "result-current",
            "keep-current",
            "history-40-seal",
        ] {
            assert!(body.contains(kept), "{kept}");
        }
        assert!(!body.contains("history-0-seal"));
        assert_eq!(body.matches("result-step-").count(), 41);
    }
    let intact = project(&original, true, None);
    assert!(serde_json::to_string(&intact)
        .expect("fixture serialization")
        .contains("history-0-seal"));
}

#[test]
fn tool_reasoning_never_uses_the_current_result_as_a_settled_boundary() {
    let mut c = Conversation::single("gpt-5.6-sol", "root", "latest".into());
    c.history = vec![
        Turn::User(vec![UserPart::Text("task".into())]),
        assistant(vec![signed("active", 400), call("active")]),
    ];
    c.current.push(output("active"));
    let mut state = project(&c, true, None);
    let mut plan = EffectiveRequest::new(Arc::new(c), Protocol::Responses);
    let report = compact_plan(&mut plan, &mut state, budget(500)).expect("valid");
    assert_eq!(report.outcome, "cannot_fit");
    assert_eq!(
        report
            .sol_short_context
            .expect("Sol policy")
            .omitted_tool_reasoning_blocks,
        None
    );
    let request = plan.compile(None).expect("compile");
    assert!(std::str::from_utf8(&request)
        .expect("fixture serialization")
        .contains("activeZ3e1"));
}

#[test]
fn a_closed_parallel_prefix_is_omitted_only_on_sol_and_both_protocols_keep_live_tools() {
    let original = Arc::new(conversation());
    for protocol in [Protocol::Generate, Protocol::Responses] {
        for system_field in [true, false] {
            let mut plan = EffectiveRequest::new(original.clone(), protocol);
            plan.system_field = system_field;
            let mut state = project(&plan.conversation, system_field, None);
            let report = compact_plan(&mut plan, &mut state, budget(500)).expect("valid");
            assert_eq!(report.outcome, "compacted");
            assert_eq!(
                report
                    .sol_short_context
                    .expect("Sol policy")
                    .omitted_history_messages,
                4
            );
            assert_eq!(report.stages[0].removed_exchanges, 2);
            assert!(report.after.estimated_input_tokens <= 500);
            assert_eq!(state.history.len(), if system_field { 2 } else { 4 });
            let projected = project(&plan.conversation, system_field, None);
            assert_eq!(
                serde_json::to_vec(&projected).expect("serialize state"),
                serde_json::to_vec(&state).expect("serialize state")
            );
            let wire = plan.compile(None).expect("compile request");
            let text = std::str::from_utf8(&wire).expect("wire UTF-8");
            for kept in ["keep-instructions", "keep-intent", "pending", "result-pending", "newest"]
            {
                assert!(text.contains(kept), "{kept}");
            }
            assert!(!text.contains("obsolete"));
            assert!(!text.contains("a-first"));
            assert_eq!(original.history.len(), 6);
        }
    }
    let mut other = conversation();
    other.model = "claude-opus-5.5".into();
    let mut plan = EffectiveRequest::new(Arc::new(other), Protocol::Responses);
    let mut state = project(&plan.conversation, true, None);
    let report = compact_plan(&mut plan, &mut state, budget(500)).expect("other model");
    assert!(report.sol_short_context.is_none());
    assert_eq!(report.outcome, "cannot_fit");
    assert_eq!(plan.conversation.history.len(), 6);
}

#[test]
fn sol_uses_real_bpe_and_preserves_the_exact_boundary_and_protected_input() {
    let mut c = Conversation::single("gpt-5.6-sol", "x", " a".into());
    let base = measure(&project(&c, true, None), None, &c.model)
        .expect("base size")
        .estimated_input_tokens;
    for extra in [0, 1] {
        c.current = vec![UserPart::Text(" a".repeat((SHORT_CONTEXT - base + 1 + extra) as usize))];
        let mut state = project(&c, true, None);
        let mut plan = EffectiveRequest::new(Arc::new(c.clone()), Protocol::Generate);
        let report = compact_plan(&mut plan, &mut state, budget(900_000)).expect("meter");
        assert_eq!(report.before.estimated_input_tokens, SHORT_CONTEXT + extra);
        assert_eq!(report.budget.input_tokens, SHORT_CONTEXT);
        assert_eq!(report.outcome, if extra == 0 { "within_budget" } else { "cannot_fit" });
        assert!(report.stages.is_empty());
    }
    assert_eq!(
        text_tokens("你好，世界 123456789"),
        bpe_openai::o200k_base().count("你好，世界 123456789") as u64
    );
}

#[test]
fn malformed_and_reused_ids_cannot_cross_the_cut() {
    for bad in [output("missing"), output("a-first"), output("pending")] {
        let mut c = conversation();
        c.current.push(bad);
        let mut state = project(&c, true, None);
        let mut plan = EffectiveRequest::new(Arc::new(c), Protocol::Responses);
        assert!(compact_plan(&mut plan, &mut state, budget(500)).is_err());
        assert_eq!(plan.conversation.history.len(), 6);
        assert_eq!(state.history.len(), 6);
    }
}

#[test]
fn repeated_appends_keep_same_cut_until_the_next_chunk() {
    let mut c = conversation();
    c.history.splice(
        ..0,
        (0..29).flat_map(|n| {
            [
                Turn::User(vec![UserPart::Text(format!("part{n} {}", " a".repeat(9_500)))]),
                assistant(vec![AssistantPart::Text("done".into())]),
            ]
        }),
    );
    for more in [1, 2800] {
        let mut c = c.clone();
        c.current.push(UserPart::Text(" b".repeat(more)));
        let mut state = project(&c, true, None);
        let mut plan = EffectiveRequest::new(Arc::new(c), Protocol::Responses);
        let report = compact_plan(&mut plan, &mut state, budget(900_000)).expect("valid");
        assert_eq!(report.outcome, "compacted");
        assert!(report.after.estimated_input_tokens < 250_000);
        let policy = report.sol_short_context.expect("Sol policy");
        assert_eq!(policy.omitted_history_messages, 8);
        assert_eq!(policy.removal_target_tokens, CHUNK);
    }
}

#[test]
fn alignment_never_discards_the_last_large_answer_if_an_earlier_cut_fits() {
    let mut c = Conversation::single("gpt-5.6-sol", "root", "latest".into());
    c.history = vec![
        Turn::User(vec![UserPart::Text(" a".repeat(10_000))]),
        assistant(vec![AssistantPart::Text("old answer".into())]),
        Turn::User(vec![UserPart::Text(" b".repeat(265_000))]),
        assistant(vec![AssistantPart::Text("important answer".into())]),
    ];
    let mut state = project(&c, true, None);
    let mut plan = EffectiveRequest::new(Arc::new(c), Protocol::Responses);
    let report = compact_plan(&mut plan, &mut state, budget(SHORT_CONTEXT)).expect("cut prefix");
    assert_eq!(report.outcome, "compacted");
    assert_eq!(
        report
            .sol_short_context
            .expect("Sol policy")
            .omitted_history_messages,
        2
    );
    assert!(report.after.estimated_input_tokens >= 265_000);
    assert!(report.after.estimated_input_tokens <= SHORT_CONTEXT);
    let wire = plan.compile(None).expect("compile request");
    assert!(std::str::from_utf8(&wire)
        .expect("wire UTF-8")
        .contains("important answer"));
}
