//! Sol can outgrow the short window in a single uninterrupted tool chain.
//! Omit optional replay blocks only on older settled exchanges. Never
//! count a signature at a discount while still sending it on the wire.
use std::{collections::HashSet, sync::Arc};

use super::{protected_tool, Counter, Report, Stage};
use crate::{
    canonical::{generate, AssistantPart, EffectiveRequest, Turn, UserPart},
    wire::{ConversationState, Message},
};

fn settled(parts: &[AssistantPart], reply: &[UserPart]) -> bool {
    if !parts
        .iter()
        .any(|p| matches!(p, AssistantPart::Reasoning(_)))
    {
        return false;
    }
    let results = reply
        .iter()
        .filter_map(|part| match part {
            UserPart::Output(out) => Some(out.id.as_str()),
            _ => None,
        })
        .collect::<HashSet<_>>();
    let mut has_call = false;
    for part in parts {
        if let AssistantPart::Call(call) = part {
            if protected_tool(&call.name) || !results.contains(call.tool_use_id.as_str()) {
                return false;
            }
            has_call = true;
        }
    }
    has_call
}

/// Called after trim_history has validated global call IDs and the wire
/// projection. The current user message is never a historical result.
pub(in crate::budget_compaction) fn trim_tool_reasoning(
    plan: &mut EffectiveRequest,
    state: &mut ConversationState,
    counter: &Counter,
    report: &mut Report,
    system: Option<&str>,
) -> Result<(), String> {
    let before = report.after;
    let mut tokens = before.estimated_input_tokens;
    if tokens <= report.budget.input_tokens {
        return Ok(());
    }
    let offset = if !plan.system_field && plan.conversation.instructions.is_some() { 2 } else { 0 };
    let mut omit = Vec::new();
    for (i, pair) in plan.conversation.history.windows(2).enumerate() {
        let [Turn::Assistant(phase), Turn::User(reply)] = pair else { continue };
        if !settled(&phase.parts, reply) {
            continue;
        }
        let index = offset + i;
        let wire = state
            .history
            .get_mut(index)
            .ok_or("Missing Sol assistant projection")?;
        let prior = counter.history(index, wire);
        let Message::Assistant(message) = wire else {
            return Err("Sol assistant projection has wrong role".into());
        };
        let a = &mut message.assistant_response_message;
        if a.reasoning_content.take().is_none() {
            continue;
        }
        if a.content.is_empty() {
            a.content.push(' ');
        }
        tokens = tokens
            .saturating_sub(prior)
            .saturating_add(counter.history(index, wire));
        omit.push(i);
        if tokens <= report.budget.input_tokens {
            break;
        }
    }
    if omit.is_empty() {
        return Ok(());
    }
    let mut removed = 0;
    let history = &mut Arc::make_mut(&mut plan.conversation).history;
    for index in omit {
        let Some(Turn::Assistant(phase)) = history.get_mut(index) else {
            return Err("Unexpected Sol reasoning block owner".into());
        };
        let count = phase.parts.len();
        phase
            .parts
            .retain(|part| !matches!(part, AssistantPart::Reasoning(_)));
        removed += count - phase.parts.len();
    }
    // No message or attachment moved, so the media cost indexes still match.
    *state =
        generate::project(&plan.conversation, plan.system_field, plan.thinking_prefix.as_deref());
    report.after = counter.measure(state, system);
    if let Some(policy) = &mut report.sol_short_context {
        policy.omitted_tool_reasoning_blocks = Some(removed);
    }
    report.stages.push(Stage {
        operation: "omit_settled_tool_reasoning",
        before,
        after: report.after,
        shortened_results: 0,
        removed_exchanges: 0,
    });
    Ok(())
}
