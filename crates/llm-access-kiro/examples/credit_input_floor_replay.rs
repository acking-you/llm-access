//! Offline replay of the production credit-floor function over anonymized rows.
//! Usage: cargo run -p llm-access-kiro --example credit_input_floor_replay --
//! rows.json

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
}

#[derive(Serialize)]
struct Adjusted {
    input_uncached_tokens: i32,
    input_cached_tokens: i32,
    applied: bool,
}

fn main() -> Result<()> {
    let path = env::args().nth(1).context("expected sample JSON path")?;
    let rows: Vec<Sample> = serde_json::from_slice(&fs::read(path)?)?;
    let policy = KiroCreditInputFloor::default();
    policy.validate()?;
    let adjusted: Vec<Adjusted> = rows
        .into_iter()
        .map(|row| {
            let result = policy.apply(
                &row.model,
                row.credit_usage,
                row.credit_usage_missing,
                row.input_uncached_tokens,
                row.input_cached_tokens,
            );
            let (uncached, cached) = result
                .map_or((row.input_uncached_tokens, row.input_cached_tokens), |(u, c, _)| (u, c));
            Adjusted {
                input_uncached_tokens: uncached,
                input_cached_tokens: cached,
                applied: result.is_some(),
            }
        })
        .collect();
    serde_json::to_writer(std::io::stdout().lock(), &adjusted)?;
    Ok(())
}
