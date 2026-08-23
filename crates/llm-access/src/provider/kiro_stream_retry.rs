//! Retry-budget decisions for Kiro Runtime event streams.

/// Kiro permits at most one retry that can duplicate visible assistant text.
/// Truncation and stream-error recovery share that budget.
#[derive(Debug, Default)]
pub(super) struct KiroStreamRetryBudget {
    duplication_retries_used: usize,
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
