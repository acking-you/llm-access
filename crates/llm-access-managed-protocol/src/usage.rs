//! Upstream usage provenance, independent of the downstream wire protocol.

use std::sync::{Arc, Mutex};

use serde::Serialize;
use serde_json::{Value, json};

/// Upstream reports inclusive input. Missing fields are not zero and estimates
/// must never become provider-reported accounting or override a real snapshot.
#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
pub struct UsageProvenance {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub cache_write_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub estimated_input_tokens: u64,
    pub estimated_output_tokens: u64,
    /// Opt-in managed-provider accounting policy. Raw upstream fields stay
    /// unchanged; the estimate only fills fields omitted by the provider.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor_cache_hit_rate_bps: Option<u16>,
}

impl UsageProvenance {
    /// Resolve usable counters without relabeling estimates as upstream data.
    pub fn accounting(&self) -> Self {
        let mut usage = self.clone();
        let Some(rate) = usage.cursor_cache_hit_rate_bps.take() else { return usage };
        let write = self.cache_write_tokens.unwrap_or(0);
        let input = self.input_tokens.unwrap_or(
            self.estimated_input_tokens
                .max(self.cache_read_tokens.unwrap_or(0).saturating_add(write)),
        );
        let read = self.cache_read_tokens.unwrap_or_else(|| {
            ((u128::from(input.saturating_sub(write)) * u128::from(rate.min(10_000))) / 10_000)
                as u64
        });
        usage.input_tokens = Some(input);
        usage.output_tokens = Some(self.output_tokens.unwrap_or(self.estimated_output_tokens));
        usage.cache_read_tokens = Some(read);
        usage.cache_write_tokens = Some(write);
        usage.reasoning_tokens = Some(self.reasoning_tokens.unwrap_or(0));
        usage
    }

    /// Wire and journal provenance for any counters filled by managed policy.
    pub fn estimation(&self) -> Value {
        let Some(rate) = self.cursor_cache_hit_rate_bps else { return Value::Null };
        json!({
            "input_tokens": self.input_tokens.is_none(),
            "output_tokens": self.output_tokens.is_none(),
            "cache_read_tokens": self.cache_read_tokens.is_none(),
            "cache_write_tokens": self.cache_write_tokens.is_none(),
            "reasoning_tokens": self.reasoning_tokens.is_none(),
            "cache_hit_rate_bps": rate,
        })
    }
    pub fn record(
        &mut self,
        input: Option<u64>,
        output: Option<u64>,
        read: Option<u64>,
        write: Option<u64>,
        reasoning: Option<u64>,
    ) {
        self.input_tokens = input.or(self.input_tokens);
        self.output_tokens = output.or(self.output_tokens);
        self.cache_read_tokens = read.or(self.cache_read_tokens);
        self.cache_write_tokens = write.or(self.cache_write_tokens);
        self.reasoning_tokens = reasoning.or(self.reasoning_tokens);
    }

    pub fn complete(&self) -> bool {
        self.uncached_input().is_some() && self.output_tokens.is_some()
    }

    pub fn uncached_input(&self) -> Option<u64> {
        self.input_tokens?.checked_sub(
            self.cache_read_tokens?
                .checked_add(self.cache_write_tokens?)?,
        )
    }

    /// Messages counts use uncached input. Managed policy fills missing fields;
    /// transports without the policy retain nullable cache counters and raw
    /// provenance.
    pub fn messages_counts(&self) -> (u64, u64, Option<u64>, Option<u64>) {
        if self.cursor_cache_hit_rate_bps.is_some() {
            return self.accounting().messages_counts();
        }
        (
            self.input_tokens
                .map(|input| {
                    input
                        .saturating_sub(self.cache_read_tokens.unwrap_or(0))
                        .saturating_sub(self.cache_write_tokens.unwrap_or(0))
                })
                .unwrap_or(self.estimated_input_tokens),
            self.output_tokens.unwrap_or(self.estimated_output_tokens),
            self.cache_read_tokens,
            self.cache_write_tokens,
        )
    }

    pub fn responses_usage(&self) -> Value {
        if self.cursor_cache_hit_rate_bps.is_some() {
            let mut usage = self.accounting().responses_usage();
            if let Some(object) = usage.as_object_mut() {
                object.insert("estimation".into(), self.estimation());
            }
            return usage;
        }
        let (Some(input), Some(output), Some(read), Some(write), Some(reasoning)) = (
            self.input_tokens,
            self.output_tokens,
            self.cache_read_tokens,
            self.cache_write_tokens,
            self.reasoning_tokens,
        ) else {
            return Value::Null;
        };
        let Some(total) = input.checked_add(output) else { return Value::Null };
        if !self.complete() || reasoning > output {
            return Value::Null;
        }
        // ResponseUsage requires numeric breakdowns. When any required field
        // is unknown, use nullable usage instead of malformed details or fake
        // zeroes. Partial real counters remain in internal diagnostics.
        json!({
            "input_tokens": input,
            "input_tokens_details": {"cached_tokens": read, "cache_write_tokens": write},
            "output_tokens": output,
            "output_tokens_details": {"reasoning_tokens": reasoning},
            "total_tokens": total,
        })
    }
}

/// Internal HTTP extension shared by the producer and Responses adapter.
/// This never adds private bookkeeping fields to Messages/Responses bodies.
#[derive(Clone, Debug, Default)]
pub struct UsageProvenanceHandle(Arc<Mutex<UsageProvenance>>);

impl UsageProvenanceHandle {
    pub fn snapshot(&self) -> UsageProvenance {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    pub fn set(&self, usage: UsageProvenance) {
        *self.0.lock().unwrap_or_else(|error| error.into_inner()) = usage;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_estimates_fill_missing_fields_and_preserve_real_zero() {
        let mut usage = UsageProvenance {
            estimated_input_tokens: 1000,
            estimated_output_tokens: 37,
            cursor_cache_hit_rate_bps: Some(7500),
            ..Default::default()
        };
        assert_eq!(usage.messages_counts(), (250, 37, Some(750), Some(0)));
        let wire = usage.responses_usage();
        assert_eq!(wire["input_tokens"], 1000);
        assert_eq!(wire["input_tokens_details"]["cached_tokens"], 750);
        assert_eq!(wire["total_tokens"], 1037);
        assert_eq!(wire["estimation"]["input_tokens"], true);
        assert!(usage.input_tokens.is_none());
        assert!(!usage.complete());
        usage.record(Some(100), Some(7), Some(0), None, None);
        assert_eq!(usage.messages_counts(), (100, 7, Some(0), Some(0)));
        assert_eq!(usage.responses_usage()["total_tokens"], 107);
        assert_eq!(usage.responses_usage()["estimation"]["cache_read_tokens"], false);
        usage.record(Some(0), Some(0), Some(0), Some(0), Some(0));
        assert_eq!(usage.responses_usage()["total_tokens"], 0);
    }

    #[test]
    fn cursor_cache_estimates_respect_write_tokens_and_boundary_rates() {
        for (rate, read, uncached) in [(0, 0, 80), (2500, 20, 60), (10000, 80, 0)] {
            let usage = UsageProvenance {
                input_tokens: Some(100),
                output_tokens: Some(1),
                cache_write_tokens: Some(20),
                cursor_cache_hit_rate_bps: Some(rate),
                ..Default::default()
            };
            assert_eq!(usage.messages_counts(), (uncached, 1, Some(read), Some(20)));
            assert_eq!(usage.responses_usage()["total_tokens"], 101);
        }
    }

    #[test]
    fn missing_usage_is_not_zero_and_estimates_are_messages_only() {
        let usage = UsageProvenance {
            estimated_input_tokens: 37_153,
            estimated_output_tokens: 478,
            ..Default::default()
        };
        assert!(!usage.complete());
        assert_eq!(usage.messages_counts(), (37_153, 478, None, None));
        assert!(usage.responses_usage().is_null());
        assert_eq!(usage.uncached_input(), None);
    }

    #[test]
    fn real_zero_replaces_any_estimate_and_null_does_not_erase_it() {
        let mut usage = UsageProvenance {
            estimated_input_tokens: 99,
            estimated_output_tokens: 999,
            ..Default::default()
        };
        usage.record(Some(0), Some(0), Some(0), Some(0), Some(0));
        usage.record(None, None, None, None, None);
        assert!(usage.complete());
        assert_eq!(usage.messages_counts(), (0, 0, Some(0), Some(0)));
        assert_eq!(usage.responses_usage()["total_tokens"], 0);
        assert_eq!(usage.responses_usage()["input_tokens_details"]["cached_tokens"], 0);
    }

    #[test]
    fn reported_cache_input_is_inclusive_only_for_responses() {
        let mut usage = UsageProvenance {
            estimated_input_tokens: 999_999,
            estimated_output_tokens: 999,
            ..Default::default()
        };
        usage.record(Some(100), Some(7), Some(80), Some(15), Some(2));
        assert_eq!(usage.messages_counts(), (5, 7, Some(80), Some(15)));
        assert_eq!(usage.responses_usage()["input_tokens"], 100);
        assert_eq!(usage.responses_usage()["total_tokens"], 107);
        assert_eq!(usage.responses_usage()["input_tokens_details"]["cache_write_tokens"], 15);
        assert_eq!(usage.responses_usage()["output_tokens_details"]["reasoning_tokens"], 2);
    }

    #[test]
    fn missing_breakdown_is_not_fabricated_when_totals_are_known() {
        let mut usage = UsageProvenance::default();
        usage.record(Some(100), Some(7), None, None, None);
        assert!(!usage.complete());
        assert!(usage.responses_usage().is_null());
        assert_eq!(usage.input_tokens, Some(100));
        assert_eq!(usage.uncached_input(), None);
        assert_eq!(usage.messages_counts(), (100, 7, None, None));
    }

    #[test]
    fn partial_upstream_report_does_not_become_complete() {
        let mut usage = UsageProvenance::default();
        usage.record(None, Some(7), Some(80), None, None);
        assert!(!usage.complete());
        assert!(usage.responses_usage().is_null());
        assert_eq!(usage.cache_read_tokens, Some(80));
    }

    #[test]
    fn required_responses_breakdowns_are_never_fabricated() {
        let mut usage = UsageProvenance::default();
        usage.record(Some(100), Some(7), Some(80), Some(15), None);
        assert!(usage.complete());
        assert!(usage.responses_usage().is_null());
        assert_eq!(usage.messages_counts(), (5, 7, Some(80), Some(15)));
        usage.record(None, None, None, None, Some(0));
        assert_eq!(usage.responses_usage()["output_tokens_details"]["reasoning_tokens"], 0);
    }

    #[test]
    fn inconsistent_or_overflowing_counters_cannot_form_responses_usage() {
        let mut usage = UsageProvenance::default();
        usage.record(Some(100), Some(7), Some(80), Some(30), Some(0));
        assert!(!usage.complete());
        assert!(usage.responses_usage().is_null());
        usage.record(Some(u64::MAX), Some(7), Some(0), Some(0), Some(0));
        assert!(usage.responses_usage().is_null());
        usage.record(Some(100), Some(7), Some(0), Some(0), Some(8));
        assert!(usage.responses_usage().is_null());
    }
}
