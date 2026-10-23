//! Offline replay of the production credit-floor function over anonymized rows.
//! Usage: cargo run -p llm-access-kiro --example credit_input_floor_replay --
//! rows.json [max-input-growth-multiplier]

use std::{env, fs};

use anyhow::{Context, Result};
use llm_access_kiro::cache_policy::KiroCreditInputFloor;
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct Sample {
    model: String,
    credit_usage: Option<f64>,
    credit_usage_missing: bool,
    input_uncached_tokens: i32,
    input_cached_tokens: i32,
    #[serde(default)]
    small_request_burst: bool,
}

#[derive(Serialize)]
struct Adjusted {
    input_uncached_tokens: i32,
    input_cached_tokens: i32,
    applied: bool,
    growth_limit_applied: bool,
    growth_limit_bypassed: bool,
}

fn main() -> Result<()> {
    let path = env::args().nth(1).context("expected sample JSON path")?;
    let rows: Vec<Sample> = serde_json::from_slice(&fs::read(path)?)?;
    let mut policy = KiroCreditInputFloor::default();
    if let Some(multiplier) = env::args().nth(2) {
        policy.max_input_growth_multiplier = multiplier.parse().context("invalid multiplier")?;
    }
    policy.validate()?;
    let adjusted: Vec<Adjusted> = rows
        .into_iter()
        .map(|row| {
            let result = policy.apply_with_burst(
                &row.model,
                row.credit_usage,
                row.credit_usage_missing,
                row.input_uncached_tokens,
                row.input_cached_tokens,
                row.small_request_burst,
            );
            let (uncached, cached) = result
                .map_or((row.input_uncached_tokens, row.input_cached_tokens), |(u, c, _)| (u, c));
            Adjusted {
                input_uncached_tokens: uncached,
                input_cached_tokens: cached,
                applied: result.is_some(),
                growth_limit_applied: result
                    .is_some_and(|(_, _, adjustment)| adjustment.growth_limit_applied),
                growth_limit_bypassed: result
                    .is_some_and(|(_, _, adjustment)| adjustment.growth_limit_bypassed),
            }
        })
        .collect();
    serde_json::to_writer(std::io::stdout().lock(), &adjusted)?;
    Ok(())
}
