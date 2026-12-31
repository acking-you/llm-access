//! A streaming receipt precedes the transcript. Enrich only the visible
//! page on an admin read. Never append to the event or its billing totals.
use std::{collections::HashMap, time::Instant};

use super::*;

const PAGE: usize = 128;
const MAX_BODY: usize = 32 * 1024;
type Key = (String, String);

#[derive(Clone, Copy)]
struct Sample {
    shared: bool,
    input: u64,
    read: u64,
    write: u64,
    output: u64,
}

#[derive(Default)]
pub(super) struct Cache {
    next_read: Option<Instant>,
    values: HashMap<Key, (Instant, Sample)>,
}

fn candidate(row: &Value) -> Option<Key> {
    if !(200..300).contains(&row["status_code"].as_u64()?)
        || ["input_uncached_tokens", "input_cached_tokens", "output_tokens"]
            .iter()
            .any(|&k| row[k] != 0)
    {
        return None;
    }
    let raw = row["routing_diagnostics_json"].as_str()?;
    if raw.len() > 256 * 1024 || !raw.contains("\"liftgate_recovery\"") {
        return None;
    }
    let root: Value = serde_json::from_str(raw).ok()?;
    let last = root["request_chain"]["attempts"]
        .as_array()
        .and_then(|list| list.last());
    let final_provider = last
        .and_then(|v| v.pointer("/routing_diagnostics_json/moderation_fallback/target_provider"))
        .or_else(|| root.pointer("/moderation_fallback/target_provider"));
    let visit = &root["liftgate_recovery"];
    let id = visit["id"].as_str()?;
    let usage = visit["usage_id"].as_str()?;
    if final_provider?.as_str()? != PROVIDER
        || visit["receipt_verified"] != true
        || !matches!(visit["status"].as_str(), Some("waiting" | "completed" | "running"))
        || visit["stage"] == "P3"
        || !visit["transfer"]["native_usage"].is_null()
        || !llm_access_handoff::valid_pair(id, usage)
        || (row["id"] != usage && last.is_none_or(|v| v["id"] != usage))
    {
        return None;
    }
    Some((id.to_owned(), usage.to_owned()))
}

fn decode(bytes: &[u8], requested: &[Key]) -> Option<HashMap<Key, Sample>> {
    type Counters = (String, String, bool, u64, u64, u64, u64);
    let values: Vec<Counters> = serde_json::from_slice(bytes).ok()?;
    if values.len() > requested.len() {
        return None;
    }
    let mut samples = HashMap::new();
    for (id, usage, shared, input, read, write, output) in values {
        let pair = (id, usage);
        let largest = input.max(read).max(write).max(output);
        if !(1..(1_u64 << 53)).contains(&largest)
            || !requested.contains(&pair)
            || samples
                .insert(pair, Sample {
                    shared,
                    input,
                    read,
                    write,
                    output,
                })
                .is_some()
        {
            return None;
        }
    }
    Some(samples)
}

async fn collect(
    service: &Service,
    limiter: &GlobalRequestLimiter,
    keys: &[Key],
) -> Option<HashMap<Key, Sample>> {
    let origin = service.base().strip_suffix("/p/claude-code/v1")?;
    limiter.admit_liftgate_usage_read().await.ok()?;
    let mut response = service
        .client
        .post(format!("{origin}/api/recovery/usage"))
        .header(header::AUTHORIZATION, service.authorization.clone())
        .json(keys)
        .send()
        .await
        .ok()?;
    if response.status() != axum::http::StatusCode::OK {
        return None;
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if bytes.len().saturating_add(chunk.len()) > MAX_BODY {
            return None;
        }
        bytes.extend_from_slice(&chunk);
    }
    decode(&bytes, keys)
}

pub(crate) async fn project_usage(rows: &mut [Value], limiter: &GlobalRequestLimiter) {
    let Some(service) = service() else { return };
    let keys: Vec<_> = rows
        .iter()
        .enumerate()
        .filter_map(|(i, row)| candidate(row).map(|key| (i, key)))
        .take(PAGE)
        .collect();
    if keys.is_empty() {
        return;
    }
    let now = Instant::now();
    let pending = {
        let mut cache = service.samples.lock();
        cache.values.retain(|_, (until, _)| *until > now);
        let mut pending = Vec::new();
        if cache.next_read.is_none_or(|until| until <= now) {
            for (_, key) in &keys {
                if !cache.values.contains_key(key) && !pending.contains(key) {
                    pending.push(key.clone());
                }
            }
            if !pending.is_empty() {
                cache.next_read = Some(now + Duration::from_secs(30));
            }
        }
        pending
    };
    if !pending.is_empty() {
        if let Ok(Some(samples)) =
            tokio::time::timeout(Duration::from_millis(350), collect(&service, limiter, &pending))
                .await
        {
            let mut cache = service.samples.lock();
            if cache.values.len() + samples.len() > 2048 {
                cache.values.clear();
            }
            for (key, sample) in samples {
                cache
                    .values
                    .insert(key, (now + Duration::from_secs(300), sample));
            }
        }
    }
    let cache = service.samples.lock();
    for (index, key) in keys {
        let Some((_, sample)) = cache.values.get(&key) else { continue };
        if let Some(row) = rows.get_mut(index) {
            row["liftgate_usage"] = json!({
                "id":key.0, "usage_id":key.1, "usage_shared":sample.shared,
                "native_usage":{"inputTokens":sample.input, "cachedReadTokens":sample.read,
                    "cachedWriteTokens":sample.write, "outputTokens":sample.output}
            });
        }
    }
}

#[cfg(test)]
mod tests;
