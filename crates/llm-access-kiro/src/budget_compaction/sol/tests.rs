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
