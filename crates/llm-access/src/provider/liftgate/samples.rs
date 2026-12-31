//! A streaming receipt precedes the transcript. Enrich only the visible
//! page on an admin read. Never append to the event or its billing totals.
use std::{collections::HashMap, time::Instant};

use super::*;

const PAGE: usize = 128;
const MAX_BODY: usize = 32 * 1024;
const READ_INTERVAL: Duration = Duration::from_secs(30);
const READ_BURST: u32 = 4;
const MAX_ENTRIES: usize = 2048;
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
    // Serialize misses only. The second caller checks for the first caller's
    // response before trying to reserve any foreground capacity.
    load: tokio::sync::Mutex<()>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    full_at: Option<Instant>,
    values: HashMap<Key, (Instant, Reading)>,
}

#[derive(Clone, Copy)]
enum Reading {
    Missing,
    Received(Sample),
}

impl State {
    fn lookup(&self, key: &Key, now: Instant) -> Option<Reading> {
        self.values
            .get(key)
            .and_then(|&(until, reading)| (until > now).then_some(reading))
    }

    // Allow adjacent pages and direct links without a global 30s blackout.
    // Replenish one read per 30 seconds. Every read also needs a shared slot.
    fn reserve(&mut self, now: Instant) -> bool {
        let base = self.full_at.unwrap_or(now).max(now);
        if base.duration_since(now) > READ_INTERVAL * (READ_BURST - 1) {
            return false;
        }
        self.full_at = Some(base + READ_INTERVAL);
        true
    }

    fn remember(&mut self, pending: Vec<Key>, mut samples: HashMap<Key, Sample>, now: Instant) {
        self.values.retain(|_, (until, _)| *until > now);
        if self.values.len() + pending.len() > MAX_ENTRIES {
            self.values.clear();
        }
        for key in pending {
            // Only a successfully decoded batch can establish a cache miss.
            // A shared native reading can still arrive after the wire reply.
            let (ttl, reading) = match samples.remove(&key) {
                Some(sample) => (Duration::from_secs(300), Reading::Received(sample)),
                None => (READ_INTERVAL, Reading::Missing),
            };
            self.values.insert(key, (now + ttl, reading));
        }
    }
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

async fn refresh(service: &Service, limiter: &GlobalRequestLimiter, keys: &[(usize, Key)]) {
    let cache = &service.samples;
    let _guard = cache.load.lock().await;
    let pending = {
        let mut state = cache.state.lock();
        let now = Instant::now();
        let mut pending = Vec::new();
        for (_, key) in keys {
            if state.lookup(key, now).is_none() && !pending.contains(key) {
                pending.push(key.clone());
            }
        }
        if pending.is_empty() || !state.reserve(now) {
            return;
        }
        pending
    };
    if let Some(samples) = collect(service, limiter, &pending).await {
        cache
            .state
            .lock()
            .remember(pending, samples, Instant::now());
    }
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
    let needs_read = {
        let state = service.samples.state.lock();
        let now = Instant::now();
        keys.iter().any(|(_, key)| state.lookup(key, now).is_none())
    };
    if needs_read {
        let _ = tokio::time::timeout(Duration::from_millis(350), refresh(&service, limiter, &keys))
            .await;
    }
    let cache = service.samples.state.lock();
    let now = Instant::now();
    for (index, key) in keys {
        let Some(row) = rows.get_mut(index) else { continue };
        row["liftgate_usage"] = match cache.lookup(&key, now) {
            None => json!({"id":key.0, "usage_id":key.1, "state":"pending"}),
            Some(Reading::Missing) => continue,
            Some(Reading::Received(sample)) => json!({
                "id":key.0, "usage_id":key.1, "usage_shared":sample.shared,
                "native_usage":{"inputTokens":sample.input, "cachedReadTokens":sample.read,
                    "cachedWriteTokens":sample.write, "outputTokens":sample.output}
            }),
        };
    }
}

#[cfg(test)]
mod tests;
