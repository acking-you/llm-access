//! Optional, bounded runtime snapshot alongside the small membership
//! projection. A schema failure can cost a new lookup for the selected
//! identity. It must neither erase that identity from the pool nor authorize an
//! unverified send.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use llm_access_core::store::KiroCatalogObservation;

use super::{
    super::{
        claude_access, consent_granted, AvailableModel, ListAvailableModelsResponse, MODEL_COOLDOWN,
    },
    CatalogState, Inventory, Origin,
};

const MAX_RAW: usize = 128 * 1024;
const MAX_PACKED: usize = 24 * 1024;

// Store only the typed model metadata. Neither the control-plane envelope,
// pagination token, route, credential nor any part of a request is serialized.
pub(in crate::provider) fn pack(catalog: &ListAvailableModelsResponse) -> Option<String> {
    if catalog.models.is_empty() || catalog.models.len() > 1024 {
        return None;
    }
    let raw = serde_json::to_vec(&(&catalog.default_model_id, &catalog.models)).ok()?;
    if raw.len() > MAX_RAW {
        return None;
    }
    let compressed = zstd::bulk::compress(&raw, 1).ok()?;
    (compressed.len() <= MAX_PACKED).then(|| STANDARD.encode(compressed))
}

fn unpack(row: &KiroCatalogObservation) -> Option<ListAvailableModelsResponse> {
    let packed = row.runtime_v1.as_ref()?;
    if row.scope_digest.is_none() || packed.len() > MAX_PACKED * 4 / 3 {
        return None;
    }
    let bytes = STANDARD.decode(packed).ok()?;
    let mut decompressor = zstd::bulk::Decompressor::new().ok()?;
    decompressor.window_log_max(17).ok()?;
    let raw = decompressor.decompress(&bytes, MAX_RAW).ok()?;
    let (default_model_id, models): (Option<String>, Vec<AvailableModel>) =
        serde_json::from_slice(&raw).ok()?;
    if models.len() != row.model_count
        || !models.iter().map(|m| &m.model_id).eq(row.listed.iter())
        || !models
            .iter()
            .filter(|m| !consent_granted(m))
            .map(|m| &m.model_id)
            .eq(row.restricted.iter())
    {
        return None;
    }
    let catalog = ListAvailableModelsResponse {
        models,
        default_model_id,
        next_token: None,
    };
    let listing = claude_access::Listing::from_catalog(&catalog);
    (listing.consent == row.claude).then_some(catalog)
}

pub(super) struct Prepared {
    inventory: Inventory,
    catalog: Option<(Instant, ListAvailableModelsResponse)>,
    daily: bool,
    denied: HashMap<String, Instant>,
}

impl Prepared {
    pub(super) fn new(row: KiroCatalogObservation, source: Origin, now_ms: i64) -> Self {
        let now = Instant::now();
        let daily = claude_access::rotation::configured();
        let ttl = if daily { claude_access::rotation::INVENTORY_TTL } else { MODEL_COOLDOWN };
        let age = Duration::from_millis(now_ms.saturating_sub(row.at_ms).max(0) as u64);
        let catalog = (row.at_ms <= now_ms && age < ttl)
            .then(|| Some((now.checked_sub(age)?, unpack(&row)?)))
            .flatten();
        let mut denied = HashMap::new();
        for (model, at_ms) in &row.rejections {
            let elapsed = Duration::from_millis(now_ms.saturating_sub(*at_ms).max(0) as u64);
            // When the rejection supersedes this listing, expiry must cause
            // on-demand verification, not resurrection of a stale positive.
            if elapsed < MODEL_COOLDOWN || *at_ms >= row.at_ms {
                if let Some(at) = now.checked_sub(elapsed.min(MODEL_COOLDOWN)) {
                    denied.insert(model.clone(), at);
                }
            }
        }
        Self {
            inventory: Inventory::restore(row, source, now_ms),
            catalog,
            daily,
            denied,
        }
    }

    pub(super) fn apply(self, state: &mut CatalogState) {
        state.daily = self.daily;
        for (model, at) in self.denied {
            state
                .rejected
                .entry(model)
                .and_modify(|old| *old = (*old).max(at))
                .or_insert(at);
        }
        if state.snapshot.is_none() {
            if let Some((sampled, mut catalog)) = self.catalog {
                state.listing = claude_access::Listing::from_catalog(&catalog);
                catalog.models.retain(|m| {
                    !state
                        .rejected
                        .get(&m.model_id)
                        .is_some_and(|at| *at >= sampled)
                });
                state.snapshot = Some((sampled, catalog));
            }
        }
        state.pool_inventory = Some(self.inventory);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn observation() -> KiroCatalogObservation {
        let catalog: ListAvailableModelsResponse = serde_json::from_value(serde_json::json!({
            "defaultModel": {"modelId": "one"},
            "models":[
                {"modelId":"one","tokenLimits":{"maxInputTokens":120000}},
                {"modelId":"two","refusalFallbackModels":[{"modelId":"one"}]},
                {"modelId":"two","consentStatus":"REQUIRED"},
                {"modelId":"three","rateMultiplier":1.5}
            ]
        }))
        .expect("catalog");
        KiroCatalogObservation {
            at_ms: 100_000,
            model_count: catalog.models.len(),
            listed: catalog.models.iter().map(|m| m.model_id.clone()).collect(),
            scope_digest: Some("a".repeat(64)),
            restricted: vec!["two".into()],
            runtime_v1: pack(&catalog),
            rejections: [("one".to_owned(), 101_000)].into(),
            ..Default::default()
        }
    }

    #[test]
    fn restored_pending_rejection_keeps_only_remaining_time_and_duplicate_consent_is_restrictive() {
        let row = observation();
        let catalog = unpack(&row).expect("complete");
        assert_eq!(catalog.default_model_id.as_deref(), Some("one"));
        assert_eq!(
            catalog.models[0]
                .token_limits
                .as_ref()
                .expect("window")
                .max_input_tokens,
            Some(120000)
        );
        assert_eq!(catalog.models[1].refusal_fallback_models[0].model_id, "one");
        let mut state = CatalogState::default();
        Prepared::new(row, Origin::Valkey, 130_000).apply(&mut state);
        let now = Instant::now();
        assert_eq!(state.availability("two", now), Some(false));
        assert_eq!(state.availability("three", now), Some(true));
        assert_eq!(state.availability("one", now + Duration::from_secs(150)), Some(false));
        assert_eq!(state.availability("one", now + Duration::from_secs(152)), None);
        assert_eq!(state.evidence(now).expect("cache").source, Origin::Valkey);
        let mut restored = CatalogState::default();
        let mut row = observation();
        row.at_ms = 110_000;
        Prepared::new(row, Origin::Postgres, 130_000).apply(&mut restored);
        assert_eq!(restored.availability("one", now), Some(false));
        assert_eq!(restored.availability("one", now + Duration::from_secs(152)), Some(true));
    }

    #[test]
    fn mismatched_or_old_snapshots_supply_only_candidate_evidence() {
        let mut row = observation();
        row.restricted.clear();
        assert!(unpack(&row).is_none());
        row = observation();
        row.listed.swap(0, 1);
        assert!(unpack(&row).is_none());
        row = observation();
        row.scope_digest = None;
        assert!(unpack(&row).is_none());
        row = observation();
        row.runtime_v1 = Some(
            STANDARD.encode(zstd::bulk::compress(&vec![42; MAX_RAW + 1], 1).expect("compress")),
        );
        assert!(unpack(&row).is_none());
        for now_ms in [99_000, 100_000_000] {
            let mut state = CatalogState::default();
            Prepared::new(observation(), Origin::Postgres, now_ms).apply(&mut state);
            assert!(
                !state
                    .evidence(Instant::now())
                    .expect("projection")
                    .runtime_ready
            );
            assert!(state.snapshot.is_none());
        }
    }
}
