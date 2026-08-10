//! The two review action tools and the outcome slot that carries a decision
//! back out of a `rig` tool call.
//!
//! `rig`'s [`Tool::call`] cannot return a value to the caller of
//! `agent.prompt(...)`. So the applying tool records its [`ReviewToolOutcome`]
//! into [`ReviewToolState`]'s outcome slot, and the agent driver in
//! [`super::rig_agent`] reads it back with [`ReviewToolState::take_outcome`]
//! once the agent loop ends. The slot doubles as an "exactly one action per
//! review" guard.

use std::sync::{Arc, Mutex};

use llm_access_core::moderation::normalize_moderation_text;
use rig_core::{completion::ToolDefinition, tool::Tool};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::{ReviewToolContext, ReviewToolOutcome};
use crate::prompt::{KeywordCandidate, ReviewDecisionKind};

/// Minimum self-reported confidence required to lift a ban. Under the
/// default-deny policy ("better to over-ban than let anything through"), a
/// hesitant unban is refused so the session stays banned.
const MIN_UNBAN_CONFIDENCE: f64 = 0.85;

/// Shared state for the two review tools within one agent run.
///
/// `outcome_slot` is the *return channel* from inside a `rig` tool call back
/// out to the agent driver. Its state machine also enforces "exactly one
/// action per review": [`apply`](Self::apply) rejects a second write, and
/// [`take_outcome`](Self::take_outcome) lets the driver tell "a tool ran" from
/// "the model never acted".
#[derive(Clone)]
pub(super) struct ReviewToolState {
    context: ReviewToolContext,
    outcome_slot: Arc<Mutex<ReviewToolSlot>>,
}

impl ReviewToolState {
    pub(super) fn new(context: ReviewToolContext) -> Self {
        Self {
            context,
            outcome_slot: Arc::new(Mutex::new(ReviewToolSlot::Empty)),
        }
    }

    /// Take the decision the applying tool recorded, if any.
    pub(super) fn take_outcome(&self) -> Option<ReviewToolOutcome> {
        match &*self.outcome_slot.lock().ok()? {
            ReviewToolSlot::Applied(outcome) => Some(outcome.clone()),
            ReviewToolSlot::Empty | ReviewToolSlot::Applying => None,
        }
    }

    /// Reserve the single live moderation action before the admin write starts.
    fn reserve_action(&self) -> Result<(), ReviewToolError> {
        let mut slot = self
            .outcome_slot
            .lock()
            .map_err(|_| ReviewToolError::new("review tool outcome lock was poisoned"))?;
        match *slot {
            ReviewToolSlot::Empty => {
                *slot = ReviewToolSlot::Applying;
                Ok(())
            },
            ReviewToolSlot::Applying | ReviewToolSlot::Applied(_) => {
                Err(ReviewToolError::new("review action tool was already called"))
            },
        }
    }

    /// Release the reservation if the live moderation write failed.
    fn release_failed_action(&self) -> Result<(), ReviewToolError> {
        let mut slot = self
            .outcome_slot
            .lock()
            .map_err(|_| ReviewToolError::new("review tool outcome lock was poisoned"))?;
        if matches!(*slot, ReviewToolSlot::Applying) {
            *slot = ReviewToolSlot::Empty;
        }
        Ok(())
    }

    /// Store the completed action result after the live moderation write lands.
    fn record_applied_action(&self, outcome: ReviewToolOutcome) -> Result<(), ReviewToolError> {
        let mut slot = self
            .outcome_slot
            .lock()
            .map_err(|_| ReviewToolError::new("review tool outcome lock was poisoned"))?;
        match *slot {
            ReviewToolSlot::Applying => {
                *slot = ReviewToolSlot::Applied(outcome);
                Ok(())
            },
            ReviewToolSlot::Empty | ReviewToolSlot::Applied(_) => {
                Err(ReviewToolError::new("review action tool state changed unexpectedly"))
            },
        }
    }

    /// Validate that the model's arguments target *this* review and satisfy the
    /// decision-specific rules, returning the accepted keyword candidates.
    fn validate_args(
        &self,
        args: &ReviewToolArgs,
        decision: ReviewDecisionKind,
    ) -> Result<Vec<KeywordCandidate>, ReviewToolError> {
        if args.banned_session_id != self.context.banned_session_id {
            return Err(ReviewToolError::new("tool attempted to review a different session id"));
        }
        if args.hit_key != self.context.hit_key {
            return Err(ReviewToolError::new("tool attempted to review a different hit key"));
        }
        if !(0.0..=1.0).contains(&args.confidence) {
            return Err(ReviewToolError::new("confidence must be between 0 and 1"));
        }
        if decision == ReviewDecisionKind::Unban {
            if let Some(reason) = self.context.unban_veto_reason.as_deref() {
                return Err(ReviewToolError::new(format!(
                    "unban refused by deterministic safety policy: {reason}"
                )));
            }
            if args.confidence < MIN_UNBAN_CONFIDENCE {
                return Err(ReviewToolError::new(
                    "unban requires high confidence that the ENTIRE request is benign; keep the \
                     session banned unless you are certain",
                ));
            }
        }
        if args.reason.trim().is_empty() {
            return Err(ReviewToolError::new("reason is required"));
        }
        if args.safe_review_summary.trim().is_empty() {
            return Err(ReviewToolError::new("safe_review_summary is required"));
        }
        if decision == ReviewDecisionKind::Unban && !args.keyword_candidates.is_empty() {
            return Err(ReviewToolError::new("unban cannot include keyword candidates"));
        }
        if args.keyword_candidates.len() > 5 {
            return Err(ReviewToolError::new("at most 5 keyword candidates are allowed"));
        }
        let mut candidates = Vec::new();
        for candidate in &args.keyword_candidates {
            if !(0.0..=1.0).contains(&candidate.confidence) {
                return Err(ReviewToolError::new(
                    "keyword candidate confidence must be between 0 and 1",
                ));
            }
            if normalize_moderation_text(&candidate.keyword).is_empty() {
                return Err(ReviewToolError::new("keyword candidate cannot be empty"));
            }
            candidates.push(candidate.clone());
        }
        Ok(candidates)
    }

    /// Perform the moderation write for `decision` and record the outcome.
    ///
    /// This is where the real side effect happens: the admin `review_session`
    /// call bans/unbans the session. It runs inside the model's tool call, so
    /// the write is committed before the agent loop returns.
    async fn apply(
        &self,
        args: ReviewToolArgs,
        decision: ReviewDecisionKind,
    ) -> Result<ToolReviewOutput, ReviewToolError> {
        let keyword_candidates = self.validate_args(&args, decision)?;
        self.reserve_action()?;
        let note = format!(
            "ai-review: {}; hit_key={}; confidence={:.2}; reason={}",
            decision.as_str(),
            args.hit_key,
            args.confidence,
            args.reason.trim()
        );
        self.context
            .admin_client
            .review_session(
                self.context.banned_session_id,
                decision == ReviewDecisionKind::KeepBanned,
                Some(&note),
            )
            .await
            .map_err(|err| {
                let _ = self.release_failed_action();
                ReviewToolError::new(err.to_string())
            })?;
        let action_summary = match decision {
            ReviewDecisionKind::Unban => "session unbanned",
            ReviewDecisionKind::KeepBanned => "session kept banned",
        }
        .to_string();
        let outcome = ReviewToolOutcome {
            decision,
            confidence: args.confidence,
            reason: args.reason.trim().to_string(),
            safe_review_summary: args.safe_review_summary.trim().to_string(),
            keyword_candidates,
            action_summary: action_summary.clone(),
        };
        self.record_applied_action(outcome)?;
        Ok(ToolReviewOutput {
            status: "applied".to_string(),
            decision: decision.as_str().to_string(),
            action_summary,
        })
    }
}

/// Tool the model calls to mark a hit as a false positive and unban it.
#[derive(Clone)]
pub(super) struct UnbanSessionTool {
    state: ReviewToolState,
}

impl UnbanSessionTool {
    pub(super) fn new(state: ReviewToolState) -> Self {
        Self {
            state,
        }
    }
}

impl Tool for UnbanSessionTool {
    const NAME: &'static str = "unban_session";

    type Error = ReviewToolError;
    type Args = ReviewToolArgs;
    type Output = ToolReviewOutput;

    async fn definition(&self, _prompt: String) -> ToolDefinition {
        ToolDefinition {
            name: Self::NAME.to_string(),
            description: "Mark only the current exact moderation hit as a false positive. The \
                          session is released only when no other active hit remains; the keyword \
                          and future or moved occurrences are not whitelisted."
                .to_string(),
            parameters: review_tool_parameters(false),
        }
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        self.state.apply(args, ReviewDecisionKind::Unban).await
    }
}

/// Tool the model calls to keep a hit banned and suggest narrower keywords.
#[derive(Clone)]
pub(super) struct KeepBannedSessionTool {
    state: ReviewToolState,
}

impl KeepBannedSessionTool {
    pub(super) fn new(state: ReviewToolState) -> Self {
        Self {
            state,
        }
    }
}

impl Tool for KeepBannedSessionTool {
    const NAME: &'static str = "keep_banned_session";

    type Error = ReviewToolError;
    type Args = ReviewToolArgs;
    type Output = ToolReviewOutput;

    async fn definition(&self, _prompt: String) -> ToolDefinition {
        ToolDefinition {
            name: Self::NAME.to_string(),
            description: "Keep the current moderation hit banned and store precise keyword \
                          candidates for manual import."
                .to_string(),
            parameters: review_tool_parameters(true),
        }
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        self.state.apply(args, ReviewDecisionKind::KeepBanned).await
    }
}

#[derive(Debug, Clone)]
enum ReviewToolSlot {
    Empty,
    Applying,
    Applied(ReviewToolOutcome),
}

#[derive(Debug, Clone, Deserialize)]
pub(super) struct ReviewToolArgs {
    banned_session_id: i64,
    hit_key: String,
    confidence: f64,
    reason: String,
    safe_review_summary: String,
    #[serde(default)]
    keyword_candidates: Vec<KeywordCandidate>,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct ToolReviewOutput {
    status: String,
    decision: String,
    action_summary: String,
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub(super) struct ReviewToolError {
    message: String,
}

impl ReviewToolError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

/// JSON schema for a review tool's arguments; keyword candidates are only
/// offered on the keep-banned tool.
fn review_tool_parameters(include_keywords: bool) -> serde_json::Value {
    let mut properties = json!({
        "banned_session_id": {
            "type": "integer",
            "description": "The exact banned_session_id from the review packet."
        },
        "hit_key": {
            "type": "string",
            "description": "The exact hit_key from the review packet."
        },
        "confidence": {
            "type": "number",
            "minimum": 0,
            "maximum": 1
        },
        "reason": {
            "type": "string",
            "description": "Short reason for the decision."
        },
        "safe_review_summary": {
            "type": "string",
            "description": "Safe operator-facing summary of the reviewed request."
        }
    });
    if include_keywords {
        properties["keyword_candidates"] = json!({
            "type": "array",
            "maxItems": 5,
            "items": {
                "type": "object",
                "properties": {
                    "keyword": { "type": "string" },
                    "categories": {
                        "type": "array",
                        "items": { "type": "string" }
                    },
                    "rationale": { "type": "string" },
                    "confidence": {
                        "type": "number",
                        "minimum": 0,
                        "maximum": 1
                    }
                },
                "required": ["keyword", "rationale", "confidence"]
            }
        });
    }
    json!({
        "type": "object",
        "properties": properties,
        "required": [
            "banned_session_id",
            "hit_key",
            "confidence",
            "reason",
            "safe_review_summary"
        ]
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::actions::AdminClient;

    fn state() -> ReviewToolState {
        ReviewToolState::new(ReviewToolContext {
            banned_session_id: 1,
            hit_key: "hit".to_string(),
            system_prompt: String::new(),
            unban_veto_reason: None,
            admin_client: AdminClient::new("http://127.0.0.1:1".to_string(), None)
                .expect("build test admin client"),
        })
    }

    fn args(confidence: f64) -> ReviewToolArgs {
        ReviewToolArgs {
            banned_session_id: 1,
            hit_key: "hit".to_string(),
            confidence,
            reason: "r".to_string(),
            safe_review_summary: "s".to_string(),
            keyword_candidates: Vec::new(),
        }
    }

    #[test]
    fn low_confidence_unban_is_refused() {
        let err = state()
            .validate_args(&args(0.5), ReviewDecisionKind::Unban)
            .expect_err("a hesitant unban must be refused");
        assert!(err.to_string().contains("high confidence"));
    }

    #[test]
    fn high_confidence_unban_is_allowed() {
        assert!(state()
            .validate_args(&args(0.95), ReviewDecisionKind::Unban)
            .is_ok());
    }

    #[test]
    fn keep_banned_is_allowed_at_any_confidence() {
        // The confidence gate only guards unban; keeping banned is always safe.
        assert!(state()
            .validate_args(&args(0.1), ReviewDecisionKind::KeepBanned)
            .is_ok());
    }

    #[test]
    fn deterministic_veto_refuses_unban_but_allows_keep_banned() {
        let state = ReviewToolState::new(ReviewToolContext {
            banned_session_id: 1,
            hit_key: "hit".to_string(),
            system_prompt: String::new(),
            unban_veto_reason: Some("jailbreak hit".to_string()),
            admin_client: AdminClient::new("http://127.0.0.1:1".to_string(), None)
                .expect("build test admin client"),
        });

        let err = state
            .validate_args(&args(0.99), ReviewDecisionKind::Unban)
            .expect_err("deterministic policy must veto unban");
        assert!(err.to_string().contains("deterministic safety policy"));
        assert!(state
            .validate_args(&args(0.1), ReviewDecisionKind::KeepBanned)
            .is_ok());
    }
}
