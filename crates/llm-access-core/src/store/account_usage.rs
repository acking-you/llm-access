//! Durable per-account token rollups and configurable per-model USD prices.

use serde::{Deserialize, Serialize};

use crate::provider::ProviderType;

/// Latest durable metering bucket for an account. It does not prove an
/// upstream HTTP outcome or grant access to any model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AdminLatestAccountUsage {
    /// Effective model recorded by the accounting ledger.
    pub model: String,
    /// Time of the most recent event in that bucket.
    pub last_used_at_ms: i64,
}

/// Raw token counts covered by a durable request-pricing bucket. Non-read input
/// includes cache writes, matching the original usage-event storage contract.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountPricingTokens {
    /// Non-read input tokens.
    pub input_uncached_tokens: i64,
    /// Cache read tokens.
    pub input_cached_tokens: i64,
    /// Cache write tokens (a subset of non-read input).
    pub cache_write_input_tokens: i64,
    /// Output tokens.
    pub output_tokens: i64,
}

impl AccountPricingTokens {
    /// Accumulate raw token counters in one pricing bucket.
    pub fn add_assign(&mut self, other: &Self) {
        self.input_uncached_tokens = self
            .input_uncached_tokens
            .saturating_add(other.input_uncached_tokens);
        self.input_cached_tokens = self
            .input_cached_tokens
            .saturating_add(other.input_cached_tokens);
        self.cache_write_input_tokens = self
            .cache_write_input_tokens
            .saturating_add(other.cache_write_input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(other.output_tokens);
    }
}

/// Per-million-token USD rates used to value one model's usage.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdminModelTokenPrice {
    /// Provider namespace owning the model id.
    pub provider_type: ProviderType,
    /// Exact model id recorded in account usage rollups.
    pub model: String,
    /// USD per million uncached input tokens.
    pub input_price_per_million_usd: f64,
    /// USD per million cached input tokens.
    pub cached_input_price_per_million_usd: f64,
    /// USD per million input tokens written to the prompt cache.
    pub cache_write_input_price_per_million_usd: f64,
    /// USD per million output tokens.
    pub output_price_per_million_usd: f64,
    /// Whether the row was seeded by a schema migration.
    pub is_default: bool,
    /// Last update timestamp in Unix milliseconds.
    pub updated_at_ms: i64,
}

/// Validated payload used to create or replace one model price.
#[derive(Debug, Clone, PartialEq)]
pub struct UpsertAdminModelTokenPrice {
    /// Provider namespace owning the model id.
    pub provider_type: ProviderType,
    /// Exact model id recorded in account usage rollups.
    pub model: String,
    /// USD per million uncached input tokens.
    pub input_price_per_million_usd: f64,
    /// USD per million cached input tokens.
    pub cached_input_price_per_million_usd: f64,
    /// USD per million input tokens written to the prompt cache.
    pub cache_write_input_price_per_million_usd: f64,
    /// USD per million output tokens.
    pub output_price_per_million_usd: f64,
    /// Last update timestamp in Unix milliseconds.
    pub updated_at_ms: i64,
}

/// USD cost breakdown derived from token counts and one current price row.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AdminUsageCost {
    /// Cost of uncached input tokens.
    pub input_usd: f64,
    /// Cost of cached input tokens.
    pub cached_input_usd: f64,
    /// Cost of cache writes, excluded from ordinary input cost.
    pub cache_write_input_usd: f64,
    /// Cost of output tokens.
    pub output_usd: f64,
    /// Sum of all priced token categories.
    pub total_usd: f64,
}

/// Durable usage totals for one account and one effective model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdminAccountModelUsage {
    /// Whether pre-migration credit history was reconciled.
    pub credit_history_complete: bool,
    /// Explicit upstream credit charges, retained independently of analytics.
    pub credit_total: f64,
    /// Requests lacking reliable credit metering.
    pub credit_missing_events: i64,
    /// Effective model id used for pricing.
    pub model: String,
    /// Cache writes, included in the historical non-read input counter.
    pub cache_write_input_tokens: i64,
    /// Uncached input tokens accumulated independently of analytics retention.
    pub input_uncached_tokens: i64,
    /// Cached input tokens accumulated independently of analytics retention.
    pub input_cached_tokens: i64,
    /// Output tokens accumulated independently of analytics retention.
    pub output_tokens: i64,
    /// Existing gateway billable-token total for comparison.
    pub billable_tokens: i64,
    /// Count of events where upstream token usage was unavailable.
    pub usage_missing_events: i64,
    /// Latest usage timestamp represented by the rollup.
    pub last_used_at_ms: Option<i64>,
    /// Current configured price, or `None` when the model is unpriced.
    pub price: Option<AdminModelTokenPrice>,
    /// Cost under the current configured price, or `None` when unpriced.
    pub cost: Option<AdminUsageCost>,
}

/// Durable usage totals displayed on the account detail page.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdminAccountUsageSummary {
    /// False when a model still has unreconciled pre-migration credit history.
    pub credit_history_complete: bool,
    /// Sum of known per-account credit charges; a lower bound when incomplete.
    pub credit_total: f64,
    /// Requests lacking reliable credit metering across models.
    pub credit_missing_events: i64,
    /// Provider namespace owning the account.
    pub provider_type: ProviderType,
    /// Exact account name.
    pub account_name: String,
    /// Cache writes across models, included in non-read input tokens.
    pub cache_write_input_tokens: i64,
    /// Uncached input tokens across all models.
    pub input_uncached_tokens: i64,
    /// Cached input tokens across all models.
    pub input_cached_tokens: i64,
    /// Output tokens across all models.
    pub output_tokens: i64,
    /// Existing gateway billable-token total across all models.
    pub billable_tokens: i64,
    /// Count of events where upstream token usage was unavailable.
    pub usage_missing_events: i64,
    /// Sum of costs for models that currently have a price.
    pub priced_cost_usd: AdminUsageCost,
    /// Complete account cost, omitted when any token-bearing model is unpriced.
    pub total_cost_usd: Option<f64>,
    /// Number of token-bearing model rows without a configured price.
    pub unpriced_model_count: usize,
    /// Latest usage timestamp represented by the rollup.
    pub last_used_at_ms: Option<i64>,
    /// Per-model details, ordered by most recent use.
    pub models: Vec<AdminAccountModelUsage>,
}

impl AdminUsageCost {
    /// Calculate a cost breakdown from token counts and configured rates.
    pub fn from_tokens(
        input_uncached_tokens: i64,
        input_cached_tokens: i64,
        cache_write_input_tokens: i64,
        output_tokens: i64,
        pricing_tier: &str,
        price: &AdminModelTokenPrice,
    ) -> Self {
        const TOKENS_PER_MILLION: f64 = 1_000_000.0;
        let write_tokens = cache_write_input_tokens.clamp(0, input_uncached_tokens.max(0));
        let (input_multiplier, output_multiplier) = match pricing_tier {
            "priority" => (2.0, 2.0),
            "ultrafast" => (6.0, 6.0),
            "flex" => (0.5, 0.5),
            "long_context_standard" => (2.0, 1.5),
            "long_context_priority" => (4.0, 3.0),
            "long_context_ultrafast" => (12.0, 9.0),
            "long_context_flex" => (1.0, 0.75),
            _ => (1.0, 1.0),
        };
        let input_usd = (input_uncached_tokens.max(0) - write_tokens) as f64
            * price.input_price_per_million_usd
            * input_multiplier
            / TOKENS_PER_MILLION;
        let cached_input_usd = input_cached_tokens.max(0) as f64
            * price.cached_input_price_per_million_usd
            * input_multiplier
            / TOKENS_PER_MILLION;
        let cache_write_input_usd =
            write_tokens as f64 * price.cache_write_input_price_per_million_usd * input_multiplier
                / TOKENS_PER_MILLION;
        let output_usd =
            output_tokens.max(0) as f64 * price.output_price_per_million_usd * output_multiplier
                / TOKENS_PER_MILLION;
        Self {
            input_usd,
            cached_input_usd,
            cache_write_input_usd,
            output_usd,
            total_usd: input_usd + cached_input_usd + cache_write_input_usd + output_usd,
        }
    }

    /// Add another model cost into an account total.
    pub fn add_assign(&mut self, other: &Self) {
        self.input_usd += other.input_usd;
        self.cached_input_usd += other.cached_input_usd;
        self.cache_write_input_usd += other.cache_write_input_usd;
        self.output_usd += other.output_usd;
        self.total_usd += other.total_usd;
    }
}

#[cfg(test)]
mod tests {
    use super::{AdminModelTokenPrice, AdminUsageCost};
    use crate::provider::ProviderType;

    #[test]
    fn calculates_separate_input_cached_and_output_costs() {
        let price = AdminModelTokenPrice {
            provider_type: ProviderType::Kiro,
            model: "claude-sonnet-4-6".to_string(),
            input_price_per_million_usd: 5.0,
            cached_input_price_per_million_usd: 0.5,
            cache_write_input_price_per_million_usd: 6.25,
            output_price_per_million_usd: 30.0,
            is_default: true,
            updated_at_ms: 1,
        };

        let cost =
            AdminUsageCost::from_tokens(1_000_000, 2_000_000, 0, 100_000, "standard", &price);

        assert_eq!(cost.input_usd, 5.0);
        assert_eq!(cost.cached_input_usd, 1.0);
        assert_eq!(cost.output_usd, 3.0);
        assert_eq!(cost.total_usd, 9.0);
    }

    #[test]
    fn astra_four_categories_and_context_tier_multipliers_do_not_double_count_writes() {
        let price = AdminModelTokenPrice {
            provider_type: ProviderType::Codex,
            model: "gpt-6-astra".into(),
            input_price_per_million_usd: 10.0,
            cached_input_price_per_million_usd: 1.0,
            cache_write_input_price_per_million_usd: 12.5,
            output_price_per_million_usd: 50.0,
            is_default: true,
            updated_at_ms: 1,
        };
        let cost =
            AdminUsageCost::from_tokens(200_000, 50_000, 100_000, 10_000, "standard", &price);
        assert_eq!(cost.input_usd, 1.0);
        assert_eq!(cost.cached_input_usd, 0.05);
        assert_eq!(cost.cache_write_input_usd, 1.25);
        assert_eq!(cost.output_usd, 0.5);
        assert!((cost.total_usd - 2.8).abs() < 1e-12);
        for (tier, expected) in [
            ("priority", 5.6),
            ("ultrafast", 16.8),
            ("flex", 1.4),
            ("long_context_standard", 5.35),
            ("long_context_priority", 10.7),
            ("long_context_ultrafast", 32.1),
            ("long_context_flex", 2.675),
        ] {
            let cost = AdminUsageCost::from_tokens(200_000, 50_000, 100_000, 10_000, tier, &price);
            assert!((cost.total_usd - expected).abs() < 1e-12, "tier {tier}: {}", cost.total_usd);
        }
    }
}
