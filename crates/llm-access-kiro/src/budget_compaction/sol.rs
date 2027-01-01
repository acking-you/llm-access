//! Sol short-context cost guard. Work on one projected attempt, never on the
//! client's history. Cut only at verified, complete conversation boundaries.
mod reasoning;

use std::{
    collections::HashSet,
    num::NonZeroUsize,
    sync::{Arc, OnceLock},
};

use lru::LruCache;
use parking_lot::Mutex;
pub(super) use reasoning::trim_tool_reasoning;
use serde::Serialize;
use sha2::{Digest, Sha256};

use super::{protected_tool, tokens::Counter, Budget, Report, Stage};
use crate::{
    canonical::{AssistantPart, EffectiveRequest, Turn, UserPart},
    request_limits::message_content_chars,
    wire::ConversationState,
};

/// The long-context tier starts strictly above this many input tokens.
pub const SHORT_CONTEXT: u64 = 272_000;
/// Amortize invalidations as a conversation grows. Align to the *original*
/// prefix, so adding a small message usually leaves the exact same tail.
const CHUNK: u64 = 32_000;

/// Identify the resolved model, never a client alias or the account group.
pub fn applies(model: &str) -> bool {
    model.eq_ignore_ascii_case("gpt-5.6-sol") || model.eq_ignore_ascii_case("gpt-5-6-sol")
}

/// Safe for the journal. Contains neither text nor conversation identifiers.
#[derive(Debug, Serialize)]
pub struct Policy {
    /// Published maximum short-context input.
    pub limit: u64,
    /// Effective trigger after applying any stricter route/catalog limit.
    pub trigger: u64,
    /// Estimator name; final billing usage comes from the provider.
    pub estimator: &'static str,
    /// Number of old canonical messages dropped as a closed prefix.
    pub omitted_history_messages: usize,
    /// Signed or redacted blocks omitted only from settled historical tool
    /// turns.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub omitted_tool_reasoning_blocks: Option<usize>,
    /// Minimum removal aligned to a 32K prefix (best effort).
    pub removal_target_tokens: u64,
}

impl Policy {
    pub(super) fn new(budget: Budget) -> Self {
        Self {
            limit: SHORT_CONTEXT,
            trigger: budget.input_tokens,
            estimator: "o200k_base+vision",
            omitted_history_messages: 0,
            omitted_tool_reasoning_blocks: None,
            removal_target_tokens: 0,
        }
    }
}

type Counts = Mutex<LruCache<[u8; 32], u64>>;

pub(super) fn text_tokens(text: &str) -> u64 {
    // A large multi-turn conversation usually appends to the same prefix.
    // Keep only a bounded digest -> count cache. Never cache text, encoded
    // tokens or attachments; do the expensive work outside the lock.
    static COUNTS: OnceLock<Counts> = OnceLock::new();
    let count = || bpe_openai::o200k_base().count(text) as u64;
    if text.len() < 1024 {
        return count();
    }
    let key: [u8; 32] = Sha256::digest(text.as_bytes()).into();
    let counts =
        COUNTS.get_or_init(|| Mutex::new(LruCache::new(NonZeroUsize::new(8192).expect("nonzero"))));
    if let Some(cost) = counts.lock().get(&key).copied() {
        return cost;
    }
    let cost = count();
    counts.lock().put(key, cost);
    cost
}

fn starts_exchange(parts: &[UserPart]) -> bool {
    !parts.iter().any(|part| matches!(part, UserPart::Output(_)))
        && parts.iter().any(|part| match part {
            UserPart::Text(text) => !text.trim().is_empty(),
            UserPart::Media(_) => true,
            UserPart::Output(_) => false,
        })
}

#[derive(Default, Clone, Copy)]
struct Cut {
    messages: usize,
    pairs: usize,
}

/// Verify the *entire* ID set before taking a cut. A late duplicate must not
/// turn a valid-looking old result into an orphan or modify two calls by ID.
fn choose_cut(
    plan: &EffectiveRequest,
    state: &ConversationState,
    offset: usize,
    counter: &Counter,
    required_tokens: u64,
    target_tokens: u64,
    target_chars: usize,
) -> Result<Cut, String> {
    let conversation = &plan.conversation;
    let mut seen = HashSet::new();
    let mut pending = HashSet::new();
    let mut protected = false;
    let mut removed_tokens = 0u64;
    let mut removed_chars = 0usize;
    let mut best = Cut::default();
    let mut enough = false;
    let mut first_fit = None;
    for (index, turn) in conversation.history.iter().enumerate() {
        match turn {
            Turn::Assistant(phase) => {
                for part in &phase.parts {
                    if let AssistantPart::Call(call) = part {
                        let id = call.tool_use_id.as_str();
                        if id.is_empty() || !seen.insert(id) {
                            return Err("Ambiguous tool call ID in Sol context".into());
                        }
                        pending.insert(id);
                        protected |= protected_tool(&call.name);
                    }
                }
            },
            Turn::User(parts) => {
                for part in parts {
                    if let UserPart::Output(out) = part {
                        if !pending.remove(out.id.as_str()) {
                            return Err("Unpaired historical tool output in Sol context".into());
                        }
                    }
                }
            },
        }
        if enough || protected {
            continue;
        }
        let wire = &state.history[index + offset];
        removed_tokens = removed_tokens.saturating_add(counter.history(index + offset, wire));
        removed_chars = removed_chars.saturating_add(message_content_chars(wire));
        let boundary = match conversation.history.get(index + 1) {
            Some(Turn::User(parts)) => starts_exchange(parts),
            Some(Turn::Assistant(_)) => false,
            None => starts_exchange(&conversation.current),
        };
        if matches!(turn, Turn::Assistant(_)) && pending.is_empty() && boundary {
            // Do not discard a very large recent exchange just to round up
            // an already sufficient cut. Keep the last completed exchange
            // whenever a smaller safe prefix would fit.
            if let Some(fit) = first_fit {
                if index + 1 == conversation.history.len()
                    || removed_tokens > target_tokens.saturating_add(CHUNK)
                {
                    best = fit;
                    enough = true;
                    continue;
                }
            }
            best = Cut {
                messages: index + 1,
                pairs: seen.len(),
            };
            if removed_tokens >= required_tokens && removed_chars >= target_chars {
                first_fit.get_or_insert(best);
                enough = removed_tokens >= target_tokens;
            }
        }
    }
    for part in &conversation.current {
        if let UserPart::Output(out) = part {
            if !pending.remove(out.id.as_str()) {
                return Err("Unpaired current tool output in Sol context".into());
            }
        }
    }
    // Outstanding calls are kept on the current side of any cut.
    Ok(best)
}

pub(super) fn trim_history(
    plan: &mut EffectiveRequest,
    state: &mut ConversationState,
    counter: &mut Counter,
    report: &mut Report,
    system_prompt: Option<&str>,
) -> Result<(), String> {
    let offset = if !plan.system_field && plan.conversation.instructions.is_some() { 2 } else { 0 };
    if state.history.len() != offset + plan.conversation.history.len() {
        return Err("Sol context projection does not match canonical history".into());
    }
    let excess = report
        .before
        .estimated_input_tokens
        .saturating_sub(report.budget.input_tokens);
    let chars = report
        .before
        .input_content_chars
        .saturating_sub(report.budget.content_chars);
    let target = if report.budget.input_tokens == SHORT_CONTEXT {
        excess.div_ceil(CHUNK).saturating_mul(CHUNK)
    } else {
        excess
    };
    let cut = choose_cut(plan, state, offset, counter, excess, target, chars)?;
    if let Some(policy) = report.sol_short_context.as_mut() {
        policy.removal_target_tokens = target;
        policy.omitted_history_messages = cut.messages;
    }
    if cut.messages == 0 {
        return Ok(());
    }
    Arc::make_mut(&mut plan.conversation)
        .history
        .drain(..cut.messages);
    state.history.drain(offset..offset + cut.messages);
    *counter = Counter::new(state, &plan.conversation.model)?;
    report.after = counter.measure(state, system_prompt);
    report.stages.push(Stage {
        operation: "omit_closed_history_prefix",
        before: report.before,
        after: report.after,
        shortened_results: 0,
        removed_exchanges: cut.pairs,
    });
    Ok(())
}

#[cfg(test)]
mod tests;
