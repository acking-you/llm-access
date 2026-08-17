//! Durable per-account token rollups and configurable per-model USD prices.

use serde::{Deserialize, Serialize};

use crate::provider::ProviderType;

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
    /// Cost of output tokens.
    pub output_usd: f64,
    /// Sum of all priced token categories.
    pub total_usd: f64,
}

/// Durable usage totals for one account and one effective model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdminAccountModelUsage {
    /// Effective model id used for pricing.
    pub model: String,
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

/// Durable usage totals displayed on one Codex or Kiro account detail page.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdminAccountUsageSummary {
    /// Provider namespace owning the account.
    pub provider_type: ProviderType,
    /// Exact account name.
    pub account_name: String,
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
        output_tokens: i64,
        price: &AdminModelTokenPrice,
    ) -> Self {
        const TOKENS_PER_MILLION: f64 = 1_000_000.0;
        let input_usd = input_uncached_tokens.max(0) as f64 * price.input_price_per_million_usd
            / TOKENS_PER_MILLION;
        let cached_input_usd = input_cached_tokens.max(0) as f64
            * price.cached_input_price_per_million_usd
            / TOKENS_PER_MILLION;
        let output_usd =
            output_tokens.max(0) as f64 * price.output_price_per_million_usd / TOKENS_PER_MILLION;
        Self {
            input_usd,
            cached_input_usd,
            output_usd,
            total_usd: input_usd + cached_input_usd + output_usd,
        }
    }

    /// Add another model cost into an account total.
    pub fn add_assign(&mut self, other: &Self) {
        self.input_usd += other.input_usd;
        self.cached_input_usd += other.cached_input_usd;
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
            provider_type: ProviderType::Codex,
            model: "gpt-5.6-sol".to_string(),
            input_price_per_million_usd: 5.0,
            cached_input_price_per_million_usd: 0.5,
            output_price_per_million_usd: 30.0,
            is_default: true,
            updated_at_ms: 1,
        };

        let cost = AdminUsageCost::from_tokens(1_000_000, 2_000_000, 100_000, &price);

        assert_eq!(cost.input_usd, 5.0);
        assert_eq!(cost.cached_input_usd, 1.0);
        assert_eq!(cost.output_usd, 3.0);
        assert_eq!(cost.total_usd, 9.0);
    }
}
