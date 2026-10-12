//! Retry-budget decisions for Kiro Runtime event streams.

/// Kiro permits at most one retry that can duplicate visible assistant text.
/// Truncation and stream-error recovery share that budget.
#[derive(Debug, Default)]
pub(super) struct KiroStreamRetryBudget {
    duplication_retries_used: usize,
    reasoning_stall_retries_used: usize,
    stream_error_retries_used: usize,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct StreamErrorRetryInput {
    pub feature_enabled: bool,
    pub retryable_error: bool,
    pub attempt_number: usize,
    pub text_emitted: bool,
    pub reasoning_emitted: bool,
    pub tool_emitted: bool,
    pub reference_emitted: bool,
    pub stop_emitted: bool,
}

impl KiroStreamRetryBudget {
    pub fn try_body_retry(
        &mut self,
        error: &anyhow::Error,
        enabled: bool,
        reasoning_enabled: bool,
        attempt: usize,
    ) -> bool {
        if let Some(body) = error.downcast_ref::<super::kiro_timeout::BodyInterrupted>() {
            if body.idle && body.progress.pure_open_reasoning() {
                return self.try_reasoning_stall_retry(
                    enabled && reasoning_enabled,
                    attempt,
                    &body.progress,
                );
            }
            return self.try_stream_error_retry(StreamErrorRetryInput {
                feature_enabled: enabled,
                retryable_error: true,
                attempt_number: attempt,
                text_emitted: body.progress.text,
                reasoning_emitted: body.progress.reasoning,
                tool_emitted: body.progress.tool_seen,
                reference_emitted: body.progress.reference,
                stop_emitted: body.progress.stop,
            });
        }
        // Malformed frames and adapter validation errors are not transport retries.
        false
    }

    pub fn reset(&mut self) {
        *self = Self::default();
    }

    pub fn try_stream_error_retry(&mut self, input: StreamErrorRetryInput) -> bool {
        let retry_is_safe = !input.tool_emitted
            && !input.reference_emitted
            && !input.stop_emitted
            && (input.text_emitted || !input.reasoning_emitted);
        let duplication_budget_available = !input.text_emitted || self.duplication_retries_used < 1;
        if !input.feature_enabled
            || !input.retryable_error
            || input.attempt_number >= 3
            || !retry_is_safe
            || !duplication_budget_available
        {
            return false;
        }
        if input.text_emitted {
            self.duplication_retries_used += 1;
        }
        self.stream_error_retries_used += 1;
        true
    }

    pub fn try_truncated_response_retry(
        &mut self,
        feature_enabled: bool,
        attempt_number: usize,
    ) -> bool {
        if !feature_enabled || attempt_number >= 3 || self.duplication_retries_used >= 1 {
            return false;
        }
        self.duplication_retries_used += 1;
        true
    }

    pub fn stream_error_retries_used(&self) -> usize {
        self.stream_error_retries_used
    }
}

#[cfg(test)]
mod tests {
    use super::{KiroStreamRetryBudget, StreamErrorRetryInput};

    fn safe_input() -> StreamErrorRetryInput {
        StreamErrorRetryInput {
            feature_enabled: true,
            retryable_error: true,
            attempt_number: 1,
            text_emitted: false,
            reasoning_emitted: false,
            tool_emitted: false,
            reference_emitted: false,
            stop_emitted: false,
        }
    }

    #[test]
    fn text_duplication_budget_is_shared_with_truncation() {
        let mut budget = KiroStreamRetryBudget::default();
        assert!(budget.try_truncated_response_retry(true, 1));
        assert!(!budget.try_stream_error_retry(StreamErrorRetryInput {
            text_emitted: true,
            ..safe_input()
        }));
    }

    #[test]
    fn stream_error_retry_rejects_non_repeatable_output() {
        for input in [
            StreamErrorRetryInput {
                tool_emitted: true,
                ..safe_input()
            },
            StreamErrorRetryInput {
                reference_emitted: true,
                ..safe_input()
            },
            StreamErrorRetryInput {
                stop_emitted: true,
                ..safe_input()
            },
            StreamErrorRetryInput {
                reasoning_emitted: true,
                ..safe_input()
            },
        ] {
            assert!(!KiroStreamRetryBudget::default().try_stream_error_retry(input));
        }
    }

    #[test]
    fn stream_error_retry_respects_feature_error_and_attempt_gates() {
        for input in [
            StreamErrorRetryInput {
                feature_enabled: false,
                ..safe_input()
            },
            StreamErrorRetryInput {
                retryable_error: false,
                ..safe_input()
            },
            StreamErrorRetryInput {
                attempt_number: 3,
                ..safe_input()
            },
        ] {
            assert!(!KiroStreamRetryBudget::default().try_stream_error_retry(input));
        }
    }

    #[test]
    fn stream_error_retry_allows_one_visible_text_duplication() {
        let mut budget = KiroStreamRetryBudget::default();
        let input = StreamErrorRetryInput {
            text_emitted: true,
            reasoning_emitted: true,
            ..safe_input()
        };
        assert!(budget.try_stream_error_retry(input));
        assert_eq!(budget.stream_error_retries_used(), 1);
        assert!(!budget.try_stream_error_retry(input));
    }
}

/// Observed native events, independent of whether reasoning is displayed.
#[derive(Debug, Default, Clone)]
pub(super) struct StreamProgress {
    pub text: bool,
    pub reasoning: bool,
    pub sealed_reasoning: bool,
    pub reference: bool,
    pub stop: bool,
    pub failed: bool,
    tools: std::collections::HashSet<String>,
    tool_seen: bool,
    trailing_complete_tool: bool,
}

impl StreamProgress {
    pub fn observe(&mut self, event: &llm_access_kiro::wire::Event) {
        use llm_access_kiro::wire::Event;
        match event {
            Event::AssistantResponse(value) if !value.content.is_empty() => {
                self.text = true;
                self.trailing_complete_tool = false;
            },
            Event::ReasoningContent(value) => {
                self.reasoning = true;
                self.sealed_reasoning |= value.signature.as_ref().is_some_and(|s| !s.is_empty())
                    || value
                        .redacted_content
                        .as_ref()
                        .is_some_and(|s| !s.is_empty());
                self.trailing_complete_tool = false;
            },
            Event::ToolUse(value) => {
                self.tool_seen = true;
                if value.stop {
                    self.tools.remove(&value.tool_use_id);
                } else {
                    self.tools.insert(value.tool_use_id.clone());
                }
                self.trailing_complete_tool = value.stop;
            },
            Event::CodeReference(_) => self.reference = true,
            Event::Metadata(value) => {
                self.stop |= value.stop_reason.as_ref().is_some_and(|s| !s.is_empty())
            },
            Event::RuntimeError {
                ..
            }
            | Event::Error {
                ..
            }
            | Event::Exception {
                ..
            } => self.failed = true,
            _ => {},
        }
    }

    pub fn completion(
        &self,
        idle: bool,
        stream_error: bool,
        tool_continuation: bool,
    ) -> Option<&'static str> {
        if !stream_error || self.failed || !self.tools.is_empty() {
            return None;
        }
        if self.stop {
            Some("post_stop_complete")
        } else if idle && tool_continuation && self.tool_seen && self.trailing_complete_tool {
            Some("stall_tool_complete")
        } else {
            None
        }
    }

    pub fn pure_open_reasoning(&self) -> bool {
        self.reasoning
            && !self.text
            && !self.tool_seen
            && !self.reference
            && !self.stop
            && !self.sealed_reasoning
            && !self.failed
    }
}

impl KiroStreamRetryBudget {
    pub fn try_reasoning_stall_retry(
        &mut self,
        enabled: bool,
        attempt: usize,
        progress: &StreamProgress,
    ) -> bool {
        if !enabled
            || attempt >= 3
            || self.reasoning_stall_retries_used >= 1
            || !progress.pure_open_reasoning()
        {
            return false;
        }
        self.reasoning_stall_retries_used += 1;
        self.stream_error_retries_used += 1;
        true
    }
}

#[cfg(test)]
mod stable_tests {
    use llm_access_kiro::wire::{Event, MetadataEvent, ToolUseEvent};

    use super::*;
    #[test]
    fn post_stop_requires_all_tools_and_preserves_failures() {
        let mut state = StreamProgress::default();
        let tool = |stop| {
            Event::ToolUse(
                serde_json::from_value::<ToolUseEvent>(
                    serde_json::json!({"toolUseId":"t","name":"read","input":"{}","stop":stop}),
                )
                .expect("valid fixture"),
            )
        };
        state.observe(&tool(false));
        state.observe(&Event::Metadata(MetadataEvent {
            stop_reason: Some("END_TURN".into()),
            ..Default::default()
        }));
        assert_eq!(state.completion(true, true, true), None);
        state.observe(&tool(true));
        assert_eq!(state.completion(false, true, true), Some("post_stop_complete"));
        state.failed = true;
        assert_eq!(state.completion(true, true, true), None);
    }
    #[test]
    fn open_reasoning_stall_has_its_own_single_retry_budget() {
        let state = StreamProgress {
            reasoning: true,
            ..Default::default()
        };
        let mut budget = KiroStreamRetryBudget::default();
        assert!(budget.try_reasoning_stall_retry(true, 1, &state));
        assert!(!budget.try_reasoning_stall_retry(true, 2, &state));
        assert!(!KiroStreamRetryBudget::default().try_reasoning_stall_retry(
            true,
            1,
            &StreamProgress {
                sealed_reasoning: true,
                ..state
            }
        ));
    }
}
