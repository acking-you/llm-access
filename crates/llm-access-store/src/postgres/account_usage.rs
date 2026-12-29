//! Durable upstream-account usage views and configurable model prices.

use anyhow::{anyhow, Context};
use llm_access_core::{
    provider::ProviderType,
    store::{
        native::AdminAccountUsageStore, AccountPricingTokens, AdminAccountModelUsage,
        AdminAccountUsageSummary, AdminModelTokenPrice, AdminUsageCost, UpsertAdminModelTokenPrice,
    },
};
use sqlx_core::{query::query, row::Row};

use super::PostgresControlRepository;

impl PostgresControlRepository {
    async fn account_exists(
        &self,
        provider_type: ProviderType,
        account_name: &str,
    ) -> anyhow::Result<bool> {
        let sql = match provider_type {
            ProviderType::Codex => {
                "SELECT EXISTS(SELECT 1 FROM llm_codex_accounts WHERE account_name = $1) AS exists"
            },
            ProviderType::Kiro => {
                "SELECT EXISTS(SELECT 1 FROM llm_kiro_accounts WHERE account_name = $1) AS exists"
            },
            ProviderType::Antigravity => {
                "SELECT EXISTS(SELECT 1 FROM llm_managed_accounts WHERE account_id = $1 AND \
                 upstream_provider = 'antigravity') AS exists"
            },
            ProviderType::Cursor => {
                "SELECT EXISTS(SELECT 1 FROM llm_managed_accounts WHERE account_id = $1 AND \
                 upstream_provider IN ('cursor', 'grok', 'grok_bot')) AS exists"
            },
            ProviderType::Opencode => {
                "SELECT EXISTS(SELECT 1 FROM llm_managed_accounts WHERE account_id = $1 AND \
                 upstream_provider = 'opencode') AS exists"
            },
        };
        let row = query(sql)
            .bind(account_name)
            .fetch_one(&self.client.pool)
            .await
            .context("load postgres account usage owner")?;
        row.try_get("exists")
            .context("decode postgres account usage owner")
    }

    async fn get_account_usage_impl(
        &self,
        provider_type: ProviderType,
        account_name: &str,
    ) -> anyhow::Result<Option<AdminAccountUsageSummary>> {
        self.ensure_connection_alive()?;
        if !self.account_exists(provider_type, account_name).await? {
            return Ok(None);
        }
        let rows = query(
            "SELECT
                r.model,
                r.pricing_usage::text AS pricing_usage,
                r.input_uncached_tokens,
                r.input_cached_tokens,
                r.output_tokens,
                r.billable_tokens,
                r.usage_missing_events,
                r.credit_total::text AS credit_total,
                r.credit_missing_events,
                r.credit_history_complete,
                r.last_used_at_ms,
                p.input_price_per_million_usd::text AS input_price,
                p.cached_input_price_per_million_usd::text AS cached_input_price,
                p.cache_write_input_price_per_million_usd::text AS cache_write_input_price,
                p.output_price_per_million_usd::text AS output_price,
                p.is_default,
                p.updated_at_ms AS price_updated_at_ms
             FROM llm_account_model_usage_rollups r
             LEFT JOIN llm_model_token_prices p
               ON p.provider_type = r.provider_type AND p.model = r.model
             WHERE r.provider_type = $1 AND r.account_name = $2
             ORDER BY r.last_used_at_ms DESC NULLS LAST, r.model ASC",
        )
        .bind(provider_type.as_storage_str())
        .bind(account_name)
        .fetch_all(&self.client.pool)
        .await
        .context("list postgres account model usage")?;

        let mut models = Vec::with_capacity(rows.len());
        let mut cache_write_input_tokens = 0_i64;
        let mut input_uncached_tokens = 0_i64;
        let mut input_cached_tokens = 0_i64;
        let mut output_tokens = 0_i64;
        let mut billable_tokens = 0_i64;
        let mut usage_missing_events = 0_i64;
        let mut credit_total = 0.0;
        let mut credit_missing_events = 0_i64;
        let mut credit_history_complete = true;
        let mut priced_cost_usd = AdminUsageCost::default();
        let mut unpriced_model_count = 0_usize;
        let mut last_used_at_ms: Option<i64> = None;

        for row in rows {
            let model_credit: String = row.try_get("credit_total")?;
            let model_credit: f64 = model_credit.parse().context("decode account credits")?;
            let model_credit_missing: i64 = row.try_get("credit_missing_events")?;
            credit_total += model_credit;
            credit_missing_events = credit_missing_events.saturating_add(model_credit_missing);
            let model_credit_complete: bool = row.try_get("credit_history_complete")?;
            credit_history_complete &= model_credit_complete;
            let model: String = row.try_get("model").context("decode account usage model")?;
            let model_input_uncached_tokens: i64 = row
                .try_get("input_uncached_tokens")
                .context("decode account usage uncached input")?;
            let model_input_cached_tokens: i64 = row
                .try_get("input_cached_tokens")
                .context("decode account usage cached input")?;
            let model_output_tokens: i64 = row
                .try_get("output_tokens")
                .context("decode account usage output")?;
            let model_billable_tokens: i64 = row
                .try_get("billable_tokens")
                .context("decode account usage billable")?;
            let model_usage_missing_events: i64 = row
                .try_get("usage_missing_events")
                .context("decode account usage missing count")?;
            let model_last_used_at_ms: Option<i64> = row
                .try_get("last_used_at_ms")
                .context("decode account usage last used")?;
            let price = decode_optional_model_price(&row, provider_type, &model)?;
            let pricing_usage: String = row
                .try_get("pricing_usage")
                .context("decode account pricing buckets")?;
            let buckets: std::collections::BTreeMap<String, AccountPricingTokens> =
                serde_json::from_str(&pricing_usage).context("parse account pricing buckets")?;
            let mut covered = AccountPricingTokens::default();
            for tokens in buckets.values() {
                covered.add_assign(tokens);
            }
            let cost = price.as_ref().map(|price| {
                // Historical or older-writer usage has no request buckets and
                // retains its original standard-rate valuation.
                let mut cost = AdminUsageCost::from_tokens(
                    model_input_uncached_tokens.saturating_sub(covered.input_uncached_tokens),
                    model_input_cached_tokens.saturating_sub(covered.input_cached_tokens),
                    0,
                    model_output_tokens.saturating_sub(covered.output_tokens),
                    "standard",
                    price,
                );
                for (tier, tokens) in &buckets {
                    cost.add_assign(&AdminUsageCost::from_tokens(
                        tokens.input_uncached_tokens,
                        tokens.input_cached_tokens,
                        tokens.cache_write_input_tokens,
                        tokens.output_tokens,
                        tier,
                        price,
                    ));
                }
                cost
            });
            let has_tokens = model_input_uncached_tokens > 0
                || model_input_cached_tokens > 0
                || model_output_tokens > 0;
            if let Some(cost) = &cost {
                priced_cost_usd.add_assign(cost);
            } else if has_tokens {
                unpriced_model_count = unpriced_model_count.saturating_add(1);
            }
            input_uncached_tokens =
                input_uncached_tokens.saturating_add(model_input_uncached_tokens);
            input_cached_tokens = input_cached_tokens.saturating_add(model_input_cached_tokens);
            cache_write_input_tokens =
                cache_write_input_tokens.saturating_add(covered.cache_write_input_tokens);
            output_tokens = output_tokens.saturating_add(model_output_tokens);
            billable_tokens = billable_tokens.saturating_add(model_billable_tokens);
            usage_missing_events = usage_missing_events.saturating_add(model_usage_missing_events);
            last_used_at_ms = match (last_used_at_ms, model_last_used_at_ms) {
                (Some(current), Some(next)) => Some(current.max(next)),
                (None, next) => next,
                (current, None) => current,
            };
            models.push(AdminAccountModelUsage {
                credit_history_complete: model_credit_complete,
                credit_total: model_credit,
                credit_missing_events: model_credit_missing,
                model,
                cache_write_input_tokens: covered.cache_write_input_tokens,
                input_uncached_tokens: model_input_uncached_tokens,
                input_cached_tokens: model_input_cached_tokens,
                output_tokens: model_output_tokens,
                billable_tokens: model_billable_tokens,
                usage_missing_events: model_usage_missing_events,
                last_used_at_ms: model_last_used_at_ms,
                price,
                cost,
            });
        }

        Ok(Some(AdminAccountUsageSummary {
            credit_history_complete,
            credit_total,
            credit_missing_events,
            provider_type,
            account_name: account_name.to_string(),
            cache_write_input_tokens,
            input_uncached_tokens,
            input_cached_tokens,
            output_tokens,
            billable_tokens,
            usage_missing_events,
            total_cost_usd: (unpriced_model_count == 0).then_some(priced_cost_usd.total_usd),
            priced_cost_usd,
            unpriced_model_count,
            last_used_at_ms,
            models,
        }))
    }
}

fn parse_price(value: &str, field: &str) -> anyhow::Result<f64> {
    let value = value
        .parse::<f64>()
        .with_context(|| format!("parse postgres {field}"))?;
    if value.is_finite() && value >= 0.0 {
        Ok(value)
    } else {
        Err(anyhow!("postgres {field} is not a finite non-negative number"))
    }
}

fn decode_optional_model_price(
    row: &sqlx_postgres::PgRow,
    provider_type: ProviderType,
    model: &str,
) -> anyhow::Result<Option<AdminModelTokenPrice>> {
    let Some(input_price): Option<String> = row
        .try_get("input_price")
        .context("decode optional model input price")?
    else {
        return Ok(None);
    };
    let cached_input_price: String = row
        .try_get("cached_input_price")
        .context("decode model cached input price")?;
    let output_price: String = row
        .try_get("output_price")
        .context("decode model output price")?;
    let cache_write_input_price: String = row
        .try_get("cache_write_input_price")
        .context("decode model cache write input price")?;
    Ok(Some(AdminModelTokenPrice {
        provider_type,
        model: model.to_string(),
        input_price_per_million_usd: parse_price(&input_price, "model input price")?,
        cached_input_price_per_million_usd: parse_price(
            &cached_input_price,
            "model cached input price",
        )?,
        output_price_per_million_usd: parse_price(&output_price, "model output price")?,
        cache_write_input_price_per_million_usd: parse_price(
            &cache_write_input_price,
            "model cache write input price",
        )?,
        is_default: row
            .try_get("is_default")
            .context("decode model price default flag")?,
        updated_at_ms: row
            .try_get("price_updated_at_ms")
            .context("decode model price update timestamp")?,
    }))
}

fn decode_model_price_row(row: &sqlx_postgres::PgRow) -> anyhow::Result<AdminModelTokenPrice> {
    let provider_raw: String = row
        .try_get("provider_type")
        .context("decode model price provider")?;
    let provider_type = ProviderType::from_storage_str(&provider_raw)
        .ok_or_else(|| anyhow!("unsupported model price provider `{provider_raw}`"))?;
    let model: String = row.try_get("model").context("decode model price model")?;
    decode_optional_model_price(row, provider_type, &model)?
        .ok_or_else(|| anyhow!("model price row unexpectedly has null rates"))
}

impl AdminAccountUsageStore for PostgresControlRepository {
    async fn latest_account_usage(
        &self,
        provider_type: ProviderType,
        names: &[String],
    ) -> anyhow::Result<
        std::collections::BTreeMap<String, llm_access_core::store::AdminLatestAccountUsage>,
    > {
        use llm_access_core::store::AdminLatestAccountUsage;

        if names.is_empty() {
            return Ok(std::collections::BTreeMap::new());
        }
        self.ensure_connection_alive()?;
        let rows = query(
            "SELECT DISTINCT ON (account_name) account_name, model, last_used_at_ms
             FROM llm_account_model_usage_rollups
             WHERE provider_type = $1 AND account_name = ANY($2::text[])
               AND last_used_at_ms IS NOT NULL
             ORDER BY account_name, last_used_at_ms DESC, model",
        )
        .bind(provider_type.as_storage_str())
        .bind(names)
        .fetch_all(&self.client.pool)
        .await
        .context("load latest per-account usage for inventory page")?;
        rows.into_iter()
            .map(|row| {
                Ok((row.try_get("account_name")?, AdminLatestAccountUsage {
                    model: row.try_get("model")?,
                    last_used_at_ms: row.try_get("last_used_at_ms")?,
                }))
            })
            .collect()
    }

    async fn get_admin_account_usage(
        &self,
        provider_type: ProviderType,
        account_name: &str,
    ) -> anyhow::Result<Option<AdminAccountUsageSummary>> {
        self.get_account_usage_impl(provider_type, account_name)
            .await
    }

    async fn list_admin_model_token_prices(&self) -> anyhow::Result<Vec<AdminModelTokenPrice>> {
        self.ensure_connection_alive()?;
        let rows = query(
            "SELECT
                provider_type,
                model,
                input_price_per_million_usd::text AS input_price,
                cached_input_price_per_million_usd::text AS cached_input_price,
                cache_write_input_price_per_million_usd::text AS cache_write_input_price,
                output_price_per_million_usd::text AS output_price,
                is_default,
                updated_at_ms AS price_updated_at_ms
             FROM llm_model_token_prices
             ORDER BY provider_type, model",
        )
        .fetch_all(&self.client.pool)
        .await
        .context("list postgres model token prices")?;
        rows.iter().map(decode_model_price_row).collect()
    }

    async fn upsert_admin_model_token_price(
        &self,
        price: UpsertAdminModelTokenPrice,
    ) -> anyhow::Result<AdminModelTokenPrice> {
        self.ensure_connection_alive()?;
        let row = query(
            "INSERT INTO llm_model_token_prices (
                provider_type,
                model,
                input_price_per_million_usd,
                cached_input_price_per_million_usd,
                cache_write_input_price_per_million_usd,
                output_price_per_million_usd,
                is_default,
                updated_at_ms
             ) VALUES (
                $1, $2, $3::double precision::numeric, $4::double precision::numeric,
                $7::double precision::numeric, $5::double precision::numeric, FALSE, $6
             )
             ON CONFLICT (provider_type, model) DO UPDATE SET
                input_price_per_million_usd = EXCLUDED.input_price_per_million_usd,
                cached_input_price_per_million_usd = EXCLUDED.cached_input_price_per_million_usd,
                cache_write_input_price_per_million_usd = \
             EXCLUDED.cache_write_input_price_per_million_usd,
                output_price_per_million_usd = EXCLUDED.output_price_per_million_usd,
                is_default = FALSE,
                updated_at_ms = EXCLUDED.updated_at_ms
             RETURNING
                provider_type,
                model,
                input_price_per_million_usd::text AS input_price,
                cached_input_price_per_million_usd::text AS cached_input_price,
                cache_write_input_price_per_million_usd::text AS cache_write_input_price,
                output_price_per_million_usd::text AS output_price,
                is_default,
                updated_at_ms AS price_updated_at_ms",
        )
        .bind(price.provider_type.as_storage_str())
        .bind(price.model)
        .bind(price.input_price_per_million_usd)
        .bind(price.cached_input_price_per_million_usd)
        .bind(price.output_price_per_million_usd)
        .bind(price.updated_at_ms)
        .bind(price.cache_write_input_price_per_million_usd)
        .fetch_one(&self.client.pool)
        .await
        .context("upsert postgres model token price")?;
        decode_model_price_row(&row)
    }

    async fn delete_admin_model_token_price(
        &self,
        provider_type: ProviderType,
        model: &str,
    ) -> anyhow::Result<bool> {
        self.ensure_connection_alive()?;
        let deleted =
            query("DELETE FROM llm_model_token_prices WHERE provider_type = $1 AND model = $2")
                .bind(provider_type.as_storage_str())
                .bind(model)
                .execute(&self.client.pool)
                .await
                .context("delete postgres model token price")?
                .rows_affected();
        Ok(deleted > 0)
    }
}
