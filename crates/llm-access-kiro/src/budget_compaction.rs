//! Deterministic compaction of the final native request. No model calls.
//! Sol additionally bounds the short-context tier on every attempt.
//!
//! Only Sol may omit a prefix of completed turns. System instructions, schemas
//! and current user prose and media are immutable.
//! Tool outputs are shortened oldest first; only uniquely matched, completed
//! historical tool exchanges may subsequently be removed. Current calls stay
//! paired with their results. Failure to fit is explicit, never silent success.

mod pdf;
pub mod sol;
mod tokens;

use std::collections::{HashMap, HashSet};

use serde::Serialize;

use crate::{
    request_limits::message_content_chars,
    token::count_tokens,
    wire::{ConversationState, Message, ToolResult},
};

/// Budget of the fully converted input, after output and safety reservations.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct Budget {
    /// Approximate input-token ceiling (not a tokenizer guarantee).
    pub input_tokens: u64,
    /// Native cumulative text-character ceiling.
    pub content_chars: usize,
}

/// Size of the actual provider request, excluding credentials and envelope IDs.
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct Size {
    /// Estimated tokens, including tools, nested arguments/results and media.
    pub estimated_input_tokens: u64,
    /// Visual tokens for image attachments, excluding their transport
    /// encoding.
    pub estimated_image_tokens: u64,
    /// Present only for PDFs whose visible page trees support a media estimate.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pdf: Option<PdfBudget>,
    /// Same Unicode-character lower bound used by the native hard preflight.
    pub input_content_chars: usize,
}

/// Non-content diagnostics for budget estimation. These are not billed tokens.
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct PdfBudget {
    /// Attachments measured separately from the surrounding text.
    pub documents: u64,
    /// Visible page count across the measured attachments.
    pub pages: u64,
    /// Decoded bytes, excluding Base64 transport overhead.
    pub bytes: u64,
    /// Local reserve included in the overall input estimate.
    pub estimated_tokens: u64,
}

impl Size {
    fn fits(self, budget: Budget) -> bool {
        self.estimated_input_tokens <= budget.input_tokens
            && self.input_content_chars <= budget.content_chars
    }
}

/// One deterministic transformation, with no raw customer content.
#[derive(Debug, Serialize)]
pub struct Stage {
    /// Stable operation identifier for Usage visualization.
    pub operation: &'static str,
    /// Measured input before this stage.
    pub before: Size,
    /// Measured input after this stage.
    pub after: Size,
    /// Number of tool results shortened during this stage.
    pub shortened_results: usize,
    /// Number of complete historical call/result pairs removed.
    pub removed_exchanges: usize,
}

/// Versioned diagnostics persisted on both successful and rejected requests.
#[derive(Debug, Serialize)]
pub struct Report {
    /// Semantic edits used to compile the actual attempt. Never include user
    /// tool output in the diagnostic record.
    #[serde(skip)]
    pub edits: Vec<crate::canonical::Edit>,
    /// Diagnostic schema version.
    pub version: u8,
    /// within_budget, compacted, or cannot_fit.
    pub outcome: &'static str,
    /// Limits that caused work to start.
    pub triggers: Vec<&'static str>,
    /// Effective input budget.
    pub budget: Budget,
    /// Original provider request size.
    pub before: Size,
    /// Final provider request size.
    pub after: Size,
    /// Ordered transformations; no content or tool arguments are logged.
    pub stages: Vec<Stage>,
    /// Sol-specific billing guard. Absent on other models.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sol_short_context: Option<sol::Policy>,
    /// This path never requests an LLM summary.
    pub summary_model_calls: u8,
}

fn json_tokens(value: &impl Serialize) -> u64 {
    // Wire values are JSON-safe. Include schema/argument syntax, names, nested
    // result text and opaque media bytes conservatively instead of omitting them.
    count_tokens(&serde_json::to_string(value).expect("native wire JSON serialization"))
}

/// Estimate the converted input using the selected model's image rules.
pub fn measure(
    state: &ConversationState,
    system_prompt: Option<&str>,
    model: &str,
) -> Result<Size, String> {
    Ok(tokens::Counter::new(state, model)?.measure(state, system_prompt))
}

#[derive(Clone, Copy)]
struct Location {
    history: Option<usize>,
    result: usize,
}

fn result_mut(
    state: &mut ConversationState,
    location: Location,
) -> Result<&mut ToolResult, String> {
    let context = match location.history {
        None => {
            &mut state
                .current_message
                .user_input_message
                .user_input_message_context
        },
        Some(index) => {
            let Some(Message::User(message)) = state.history.get_mut(index) else {
                return Err("compaction result location does not refer to a user message".into());
            };
            &mut message.user_input_message.user_input_message_context
        },
    };
    context
        .tool_results
        .get_mut(location.result)
        .ok_or_else(|| "compaction result location is out of bounds".into())
}

fn protected_tool(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "askuserquestion"
            | "request_user_input"
            | "enterplanmode"
            | "exitplanmode"
            | "update_plan"
            | "skill"
            | "activate_skill"
    )
}

fn result_chars(result: &ToolResult) -> usize {
    result
        .content
        .iter()
        .filter_map(|block| block.get("text")?.as_str())
        .map(|text| text.chars().count())
        .sum()
}

fn clip(text: &str, cap: usize) -> Option<String> {
    let length = text.chars().count();
    if length <= cap {
        return None;
    }
    let marker = format!(
        "\n[Gateway budget compaction: middle of tool output omitted; original {length} \
         characters.]\n"
    );
    let remaining = cap.saturating_sub(marker.chars().count());
    let head = remaining / 2;
    let tail = remaining - head;
    let start = text.char_indices().nth(head).map_or(text.len(), |(i, _)| i);
    let end = text
        .char_indices()
        .rev()
        .nth(tail.saturating_sub(1))
        .map_or(text.len(), |(i, _)| i);
    Some(format!("{}{}{}", &text[..start], marker, if tail == 0 { "" } else { &text[end..] }))
}

/// Reduce a request in place, stopping as soon as both budgets fit. Callers
/// must reject `cannot_fit`; the report is useful even when nothing can be
/// removed.
pub fn compact(
    state: &mut ConversationState,
    system_prompt: Option<&str>,
    budget: Budget,
    model: &str,
) -> Result<Report, String> {
    compact_inner(state, system_prompt, budget, model, None)
}

/// Apply semantic edits to just this account's execution. Both compilers,
/// retries on another protocol and the cache see the same retained history.
pub fn compact_plan(
    plan: &mut crate::canonical::EffectiveRequest,
    state: &mut ConversationState,
    mut budget: Budget,
) -> Result<Report, String> {
    let model = plan.conversation.model.clone();
    let is_sol = sol::applies(&model);
    if is_sol {
        budget.input_tokens = budget.input_tokens.min(sol::SHORT_CONTEXT);
    }
    // Borrow instructions from the original Arc. A trim uses copy-on-write.
    let original = plan.conversation.clone();
    let system = plan
        .system_field
        .then_some(original.instructions.as_deref())
        .flatten();
    let mut report = compact_inner(state, system, budget, &model, is_sol.then_some(&mut *plan))?;
    if !report.edits.is_empty() {
        plan.apply_budget(std::mem::take(&mut report.edits));
        if is_sol {
            *state = crate::canonical::generate::project(
                &plan.conversation,
                plan.system_field,
                plan.thinking_prefix.as_deref(),
            );
            report.after = measure(state, system, &model)?;
            report.outcome = if report.after.fits(budget) { "compacted" } else { "cannot_fit" };
        }
    }
    Ok(report)
}

fn compact_inner(
    state: &mut ConversationState,
    system_prompt: Option<&str>,
    budget: Budget,
    model: &str,
    sol_plan: Option<&mut crate::canonical::EffectiveRequest>,
) -> Result<Report, String> {
    // Reuse media costs across all reductions of the same history.
    // A prefix cut builds a fresh counter for the new indices.
    let mut counter = tokens::Counter::new(state, model)?;
    let before = counter.measure(state, system_prompt);
    let mut report = Report {
        edits: Vec::new(),
        version: 1,
        outcome: "within_budget",
        triggers: Vec::new(),
        budget,
        before,
        after: before,
        stages: Vec::new(),
        sol_short_context: sol_plan.as_ref().map(|_| sol::Policy::new(budget)),
        summary_model_calls: 0,
    };
    if before.fits(budget) {
        return Ok(report);
    }
    if before.estimated_input_tokens > budget.input_tokens {
        report.triggers.push("input_tokens");
    }
    if before.input_content_chars > budget.content_chars {
        report.triggers.push("input_content_chars");
    }

    if let Some(plan) = sol_plan {
        sol::trim_history(plan, state, &mut counter, &mut report, system_prompt)?;
        sol::trim_tool_reasoning(plan, state, &counter, &mut report, system_prompt)?;
        if report.after.fits(budget) {
            report.outcome = "compacted";
            return Ok(report);
        }
    }

    let mut protected = HashSet::new();
    let mut calls = HashMap::<String, (usize, bool)>::new();
    for (index, message) in state.history.iter().enumerate() {
        if let Message::Assistant(message) = message {
            for call in message
                .assistant_response_message
                .tool_uses
                .iter()
                .flatten()
            {
                if protected_tool(&call.name) {
                    protected.insert(call.tool_use_id.clone());
                }
                calls
                    .entry(call.tool_use_id.clone())
                    .and_modify(|value| value.1 = false)
                    .or_insert((index, true));
            }
        }
    }
    let mut old = Vec::new();
    let mut current = Vec::new();
    let mut results = HashMap::<String, (Location, bool)>::new();
    for (index, message) in state.history.iter().enumerate() {
        if let Message::User(message) = message {
            for (result, value) in message
                .user_input_message
                .user_input_message_context
                .tool_results
                .iter()
                .enumerate()
            {
                let location = Location {
                    history: Some(index),
                    result,
                };
                results
                    .entry(value.tool_use_id.clone())
                    .and_modify(|value| value.1 = false)
                    .or_insert((location, true));
                if !protected.contains(&value.tool_use_id) {
                    old.push(location);
                }
            }
        }
    }
    for (result, value) in state
        .current_message
        .user_input_message
        .user_input_message_context
        .tool_results
        .iter()
        .enumerate()
    {
        // Never remove a historical call which the current message completes.
        calls.remove(&value.tool_use_id);
        if !protected.contains(&value.tool_use_id) {
            current.push(Location {
                history: None,
                result,
            });
        }
    }
    for (operation, locations, cap) in [
        ("shorten_old_tool_outputs", &old, 4096),
        ("minimize_old_tool_outputs", &old, 512),
        ("shorten_current_tool_outputs", &current, 4096),
        ("minimize_current_tool_outputs", &current, 512),
    ] {
        if report.after.fits(budget) {
            break;
        }
        let mut stage = Stage {
            operation,
            before: report.after,
            after: report.after,
            shortened_results: 0,
            removed_exchanges: 0,
        };
        for &location in locations {
            if report.after.fits(budget) {
                break;
            }
            let result = result_mut(state, location)?;
            let previous_tokens = counter.json_tokens(result);
            let previous_chars = result_chars(result);
            let mut changed = false;
            for block in &mut result.content {
                if let Some(clipped) = block
                    .get("text")
                    .and_then(|value| value.as_str())
                    .and_then(|text| clip(text, cap))
                {
                    block.insert("text".into(), clipped.into());
                    changed = true;
                }
            }
            if changed {
                report.edits.push(crate::canonical::Edit::Shorten(
                    result.tool_use_id.clone(),
                    result.content.iter().filter_map(|item| item.get("text")?.as_str()).collect::<Vec<_>>().join("\n"),
                ));
                report.after.estimated_input_tokens = report
                    .after
                    .estimated_input_tokens
                    .saturating_sub(previous_tokens)
                    .saturating_add(counter.json_tokens(result));
                report.after.input_content_chars = report
                    .after
                    .input_content_chars
                    .saturating_sub(previous_chars)
                    .saturating_add(result_chars(result));
                stage.shortened_results += 1;
            }
        }
        // Re-measure at stage boundaries: component estimates are not exactly
        // additive because short-string overhead and JSON framing differ.
        report.after = counter.measure(state, system_prompt);
        stage.after = report.after;
        if stage.shortened_results > 0 {
            report.stages.push(stage);
        }
    }
    if !report.after.fits(budget) {
        let mut pairs: Vec<_> = calls
            .into_iter()
            .filter_map(|(id, (call_index, unique))| {
                let (location, result_unique) = results.get(&id)?;
                (unique
                    && *result_unique
                    && !protected.contains(&id)
                    && location.history? > call_index)
                    .then_some((call_index, location.history?, id))
            })
            .collect();
        pairs.sort_by(|a, b| (a.0, &a.2).cmp(&(b.0, &b.2)));
        let mut stage = Stage {
            operation: "omit_completed_tool_exchanges",
            before: report.after,
            after: report.after,
            shortened_results: 0,
            removed_exchanges: 0,
        };
        for (call_index, result_index, id) in pairs {
            if report.after.fits(budget) {
                break;
            }
            report.edits.push(crate::canonical::Edit::Remove(id.clone()));
            let previous_tokens = counter
                .history(call_index, &state.history[call_index])
                .saturating_add(counter.history(result_index, &state.history[result_index]));
            let previous_chars = message_content_chars(&state.history[call_index])
                .saturating_add(message_content_chars(&state.history[result_index]));
            if let Message::Assistant(message) = &mut state.history[call_index] {
                let assistant = &mut message.assistant_response_message;
                if let Some(calls) = &mut assistant.tool_uses {
                    calls.retain(|call| call.tool_use_id != id);
                    if calls.is_empty() {
                        assistant.tool_uses = None;
                    }
                }
                if assistant.content.is_empty() {
                    assistant.content = "[Earlier completed tool exchange omitted by gateway \
                                         budget compaction.]"
                        .into();
                }
            }
            if let Message::User(message) = &mut state.history[result_index] {
                let user = &mut message.user_input_message;
                user.user_input_message_context
                    .tool_results
                    .retain(|result| result.tool_use_id != id);
                if user.content.is_empty()
                    && user.user_input_message_context.tool_results.is_empty()
                {
                    user.content =
                        "[Earlier tool result omitted by gateway budget compaction.]".into();
                }
            }
            report.after.estimated_input_tokens = report
                .after
                .estimated_input_tokens
                .saturating_sub(previous_tokens)
                .saturating_add(counter.history(call_index, &state.history[call_index]))
                .saturating_add(counter.history(result_index, &state.history[result_index]));
            report.after.input_content_chars = report
                .after
                .input_content_chars
                .saturating_sub(previous_chars)
                .saturating_add(message_content_chars(&state.history[call_index]))
                .saturating_add(message_content_chars(&state.history[result_index]));
            stage.removed_exchanges += 1;
        }
        report.after = counter.measure(state, system_prompt);
        stage.after = report.after;
        if stage.removed_exchanges > 0 {
            report.stages.push(stage);
        }
    }
    report.outcome = if report.after.fits(budget) { "compacted" } else { "cannot_fit" };
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{HistoryAssistantMessage, HistoryUserMessage, ToolUseEntry};

    pub(super) fn fixture(output: &str) -> ConversationState {
        let mut state = ConversationState::new("conversation");
        state.current_message.user_input_message.content =
            "Never delete user data. Continue.".into();
        state
            .history
            .push(Message::User(HistoryUserMessage::new("Keep the API compatible.", "model")));
        let mut assistant = HistoryAssistantMessage::new("I will inspect the file.");
        assistant.assistant_response_message.tool_uses =
            Some(vec![ToolUseEntry::new("call", "read_file")
                .with_input(serde_json::json!({"path":"README.md"}))]);
        state.history.push(Message::Assistant(assistant));
        state
            .current_message
            .user_input_message
            .user_input_message_context
            .tool_results
            .push(ToolResult::error("call", output));
        state
    }

    fn budget(chars: usize) -> Budget {
        Budget {
            input_tokens: u64::MAX,
            content_chars: chars,
        }
    }

    #[test]
    fn within_budget_is_byte_for_byte_unchanged() {
        let mut state = fixture("normal result");
        let original = serde_json::to_vec(&state).expect("wire");
        let report =
            compact(&mut state, Some("system instructions"), budget(1_000_000), "claude-opus-5.5")
                .expect("compaction");
        assert_eq!(report.outcome, "within_budget");
        assert!(report.stages.is_empty());
        assert_eq!(serde_json::to_vec(&state).expect("wire"), original);
    }

    #[test]
    fn huge_current_result_preserves_pair_status_utf8_and_user_instructions() {
        let mut state = fixture(&format!("BEGIN{}END", "中文😀".repeat(400_000)));
        let original_history = serde_json::to_vec(&state.history).expect("history");
        let report =
            compact(&mut state, Some("system instructions"), budget(1_000_000), "claude-opus-5.5")
                .expect("compaction");
        assert_eq!(report.outcome, "compacted");
        assert_eq!(report.summary_model_calls, 0);
        assert_eq!(serde_json::to_vec(&state.history).expect("history"), original_history);
        assert_eq!(
            state.current_message.user_input_message.content,
            "Never delete user data. Continue."
        );
        let result = &state
            .current_message
            .user_input_message
            .user_input_message_context
            .tool_results[0];
        assert_eq!(result.tool_use_id, "call");
        assert_eq!(result.status.as_deref(), Some("error"));
        assert!(result.is_error);
        let text = result.content[0]["text"].as_str().expect("text");
        assert!(text.starts_with("BEGIN"));
        assert!(text.ends_with("END"));
        assert!(text.contains("Gateway budget compaction"));
        assert!(report.after.input_content_chars <= 1_000_000);
        assert_eq!(
            report.after.estimated_input_tokens,
            measure(&state, Some("system instructions"), "claude-opus-5.5")
                .expect("measure")
                .estimated_input_tokens
        );
    }

    #[test]
    fn old_results_are_shortened_before_current_results() {
        let mut state = fixture("latest result must survive verbatim");
        let mut old = HistoryUserMessage::new("old user constraint", "model");
        old.user_input_message
            .user_input_message_context
            .tool_results
            .push(ToolResult::success("old", "x".repeat(100_000)));
        state.history.insert(0, Message::User(old));
        let current = serde_json::to_vec(&state.current_message).expect("current");
        let report =
            compact(&mut state, None, budget(10_000), "claude-opus-5.5").expect("compaction");
        assert_eq!(report.outcome, "compacted");
        assert_eq!(report.stages.len(), 1);
        assert_eq!(report.stages[0].operation, "shorten_old_tool_outputs");
        assert_eq!(serde_json::to_vec(&state.current_message).expect("current"), current);
    }

    #[test]
    fn oversized_historical_arguments_are_removed_only_with_completed_result() {
        let mut state = fixture("latest output");
        let mut assistant = HistoryAssistantMessage::new("Earlier implementation decision stays.");
        assistant.assistant_response_message.tool_uses =
            Some(vec![ToolUseEntry::new("old", "write_file")
                .with_input(serde_json::json!({"nested":{"data":"x".repeat(100_000)}}))]);
        let mut old = HistoryUserMessage::new("Earlier user constraint stays.", "model");
        old.user_input_message
            .user_input_message_context
            .tool_results
            .push(ToolResult::success("old", "written"));
        state.history.insert(1, Message::Assistant(assistant));
        state.history.insert(2, Message::User(old));
        let report =
            compact(&mut state, None, budget(5_000), "claude-opus-5.5").expect("compaction");
        assert_eq!(report.outcome, "compacted");
        assert_eq!(report.stages.last().expect("stage").removed_exchanges, 1);
        let json = serde_json::to_string(&state).expect("wire");
        assert!(!json.contains("\"toolUseId\":\"old\""));
        assert!(json.contains("Earlier implementation decision stays."));
        assert!(json.contains("Earlier user constraint stays."));
        assert!(json.contains("\"toolUseId\":\"call\""));
    }

    #[test]
    fn protected_content_and_unfinished_arguments_fail_without_erasing_them() {
        let mut state = fixture("tiny result");
        if let Message::Assistant(message) = &mut state.history[1] {
            message
                .assistant_response_message
                .tool_uses
                .as_mut()
                .expect("calls")[0]
                .input = serde_json::json!({"data":"x".repeat(100_000)});
        }
        let original = serde_json::to_vec(&state).expect("wire");
        let report =
            compact(&mut state, Some(&"system".repeat(10_000)), budget(5_000), "claude-opus-5.5")
                .expect("compaction");
        assert_eq!(report.outcome, "cannot_fit");
        assert_eq!(serde_json::to_vec(&state).expect("wire"), original);
    }

    #[test]
    fn user_answer_tools_are_protected_and_token_budget_is_independent_of_chars() {
        let mut state = fixture(&"user decision".repeat(5000));
        if let Message::Assistant(message) = &mut state.history[1] {
            message
                .assistant_response_message
                .tool_uses
                .as_mut()
                .expect("calls")[0]
                .name = "AskUserQuestion".into();
        }
        let original = serde_json::to_vec(&state).expect("wire");
        let report = compact(
            &mut state,
            None,
            Budget {
                input_tokens: 1000,
                content_chars: 1_000_000,
            },
            "claude-opus-5.5",
        )
        .expect("compaction");
        assert_eq!(report.outcome, "cannot_fit");
        assert_eq!(report.triggers, vec!["input_tokens"]);
        assert_eq!(serde_json::to_vec(&state).expect("wire"), original);
    }
}
