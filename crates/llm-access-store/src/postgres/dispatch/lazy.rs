//! Request-path miss fill: Valkey slice first, then a Postgres key slice.
//!
//! The resulting `DispatchFillTrace` is consumed by the next resolve so Usage
//! can show whether the request stopped at `valkey` or `postgres`.

use llm_access_core::store::{DispatchLayerSample, PROVIDER_CODEX, PROVIDER_KIRO};

use super::{
    super::PostgresControlRepository,
    convert::{
        codex_entry_from_view, elapsed_us, key_entry_from_bundle, key_entry_from_codex_snapshot,
        key_entry_from_kiro_snapshot, kiro_entry_from_view, layer_sample, token_from_cached_auth,
    },
    valkey::mget_account_pair,
};
use crate::{
    local_dispatch_cache::{
        CodexRoutingEntry, DispatchFillTrace, KiroRoutingEntry, LocalDispatchCache, TokenEntry,
    },
    request_cache::{
        CachedAuthLookup, CachedCodexAccountView, CachedCodexRequestSnapshot,
        CachedKiroAccountView, CachedKiroRequestSnapshot,
    },
};

enum ValkeyFill {
    Filled(DispatchLayerSample),
    /// A cached negative bearer lookup is authoritative for its short TTL.
    Negative(u64),
    Miss,
}

impl PostgresControlRepository {
    pub(crate) async fn lazy_fill_dispatch_key(
        &self,
        cache: &LocalDispatchCache,
        key_hash: &str,
        local_lookup_us: u64,
    ) -> anyhow::Result<()> {
        let mut layers =
            vec![layer_sample("local_memory", false, local_lookup_us, None, None, None)];
        let valkey_started = std::time::Instant::now();
        match self.try_fill_from_valkey(cache, key_hash).await {
            Ok(ValkeyFill::Filled(sample)) => {
                cache.note_valkey_fill(sample.us.unwrap_or(sample.ms.max(0) as u64 * 1_000));
                layers.push(sample);
                record_fill(cache, key_hash, layers, "valkey");
                return Ok(());
            },
            Ok(ValkeyFill::Negative(us)) => {
                cache.note_valkey_fill(us);
                return Ok(());
            },
            Ok(ValkeyFill::Miss) => {
                layers.push(layer_sample(
                    "valkey",
                    false,
                    elapsed_us(valkey_started),
                    None,
                    None,
                    None,
                ));
            },
            Err(err) => {
                tracing::warn!(error = %err, "local dispatch valkey fill failed");
                layers.push(layer_sample(
                    "valkey",
                    false,
                    elapsed_us(valkey_started),
                    None,
                    None,
                    None,
                ));
            },
        }
        let started = std::time::Instant::now();
        // A Valkey miss can mean its auth/snapshot was stale and rejected by
        // the monotonic local merge. Bypass that same cached auth lookup here,
        // then replace it with the authoritative positive/negative result.
        let Some(auth) = self
            .load_authenticated_key_fresh_and_cache(key_hash)
            .await?
        else {
            return Ok(());
        };
        let Some((bundle, runtime, selected)) = self
            .load_snapshot_inputs(&auth.provider_type, &auth.key_id, None)
            .await?
        else {
            return Ok(());
        };
        let groups = cache.runtime_and_groups().1;
        let key = key_entry_from_bundle(&bundle, selected.clone(), &runtime, &groups);
        let (kiro, codex) = self
            .load_postgres_dispatch_slice(&auth.provider_type, &selected)
            .await?;
        let rows = kiro.len().saturating_add(codex.len()) as u64;
        // Publish the key, views, and tokens in one RCU update. Besides making
        // the slice atomic, the batch loader avoids the former O(accounts)
        // sequence of point queries on a cold/default-pool key.
        cache.apply_lazy_slice(key, kiro, codex);
        let us = elapsed_us(started);
        cache.note_postgres_fill(us);
        layers.push(layer_sample(
            "postgres",
            cache.authenticate(key_hash).is_some(),
            us,
            None,
            None,
            Some(rows),
        ));
        record_fill(cache, key_hash, layers, "postgres");
        Ok(())
    }

    async fn load_postgres_dispatch_slice(
        &self,
        provider: &str,
        selected: &[String],
    ) -> anyhow::Result<(
        Vec<(KiroRoutingEntry, Option<TokenEntry>)>,
        Vec<(CodexRoutingEntry, Option<TokenEntry>)>,
    )> {
        match provider {
            PROVIDER_KIRO => {
                let (views, mut tokens) = tokio::try_join!(
                    self.build_kiro_account_views(0, Some(selected)),
                    self.load_dispatch_token_delta_for_names(selected, &[]),
                )?;
                let entries = views
                    .into_values()
                    .map(|view| {
                        let mut entry = kiro_entry_from_view(view);
                        let token = tokens.kiro_auth.remove(&entry.account_name);
                        if let Some(token) = token.as_ref() {
                            entry.account_updated_at_ms = token.updated_at_ms;
                        }
                        (entry, token)
                    })
                    .collect();
                Ok((entries, Vec::new()))
            },
            PROVIDER_CODEX => {
                let (views, mut tokens) = tokio::try_join!(
                    self.build_codex_account_views(0, Some(selected)),
                    self.load_dispatch_token_delta_for_names(&[], selected),
                )?;
                let entries = views
                    .into_values()
                    .map(|view| {
                        let mut entry = codex_entry_from_view(view);
                        let token = tokens.codex_auth.remove(&entry.account_name);
                        if let Some(token) = token.as_ref() {
                            entry.account_updated_at_ms = token.updated_at_ms;
                        }
                        (entry, token)
                    })
                    .collect();
                Ok((Vec::new(), entries))
            },
            _ => Ok((Vec::new(), Vec::new())),
        }
    }

    async fn try_fill_from_valkey(
        &self,
        cache: &LocalDispatchCache,
        key_hash: &str,
    ) -> anyhow::Result<ValkeyFill> {
        let Some(request_cache) = self.request_cache.as_ref() else {
            return Ok(ValkeyFill::Miss);
        };
        let started = std::time::Instant::now();
        let Ok(Some(lookup)) = request_cache
            .get_json::<CachedAuthLookup>(&request_cache.auth_key(key_hash))
            .await
        else {
            return Ok(ValkeyFill::Miss);
        };
        let Some(auth) = lookup.key else {
            return Ok(ValkeyFill::Negative(elapsed_us(started)));
        };
        let provider = auth.provider_type.clone();
        let snapshot_key = request_cache.request_snapshot_key(&provider, &auth.key_id);
        let scope = self.proxy_scope.cache_key_segment();
        if provider == PROVIDER_KIRO {
            let Ok(Some(snapshot)) = request_cache
                .get_json::<CachedKiroRequestSnapshot>(&snapshot_key)
                .await
            else {
                return Ok(ValkeyFill::Miss);
            };
            let names = snapshot.selected_account_names.clone();
            let (tried, hit, views, auths) = mget_account_pair::<CachedKiroAccountView>(
                request_cache,
                PROVIDER_KIRO,
                &names,
                scope,
            )
            .await;
            if hit != tried
                || views
                    .iter()
                    .flatten()
                    .any(|view| view.generation != snapshot.generation)
            {
                return Ok(ValkeyFill::Miss);
            }
            let current_generation = self
                .current_dispatch_generation_checked(PROVIDER_KIRO)
                .await?;
            if snapshot.generation != current_generation {
                return Ok(ValkeyFill::Miss);
            }
            let mut kiro = Vec::new();
            let mut auths = auths.into_iter();
            for view in views {
                let auth = auths.next().flatten();
                let Some(view) = view else {
                    continue;
                };
                let token = auth.map(token_from_cached_auth);
                kiro.push((kiro_entry_from_view(view), token));
            }
            cache.apply_lazy_slice(
                key_entry_from_kiro_snapshot(snapshot, key_hash),
                kiro,
                Vec::new(),
            );
            if cache.authenticate(key_hash).is_none() {
                // A retained deletion clock or newer local key can reject an
                // otherwise generation-consistent legacy slice. Continue to
                // Postgres instead of reporting a fill that produced no key.
                return Ok(ValkeyFill::Miss);
            }
            return Ok(ValkeyFill::Filled(layer_sample(
                "valkey",
                true,
                elapsed_us(started),
                Some(tried),
                Some(hit),
                None,
            )));
        }
        if provider == PROVIDER_CODEX {
            let Ok(Some(snapshot)) = request_cache
                .get_json::<CachedCodexRequestSnapshot>(&snapshot_key)
                .await
            else {
                return Ok(ValkeyFill::Miss);
            };
            let names = snapshot.selected_account_names.clone();
            let (tried, hit, views, auths) = mget_account_pair::<CachedCodexAccountView>(
                request_cache,
                PROVIDER_CODEX,
                &names,
                scope,
            )
            .await;
            if hit != tried
                || views
                    .iter()
                    .flatten()
                    .any(|view| view.generation != snapshot.generation)
            {
                return Ok(ValkeyFill::Miss);
            }
            let current_generation = self
                .current_dispatch_generation_checked(PROVIDER_CODEX)
                .await?;
            if snapshot.generation != current_generation {
                return Ok(ValkeyFill::Miss);
            }
            let mut codex = Vec::new();
            let mut auths = auths.into_iter();
            for view in views {
                let auth = auths.next().flatten();
                let Some(view) = view else {
                    continue;
                };
                let token = auth.map(token_from_cached_auth);
                codex.push((codex_entry_from_view(view), token));
            }
            cache.apply_lazy_slice(
                key_entry_from_codex_snapshot(snapshot, key_hash),
                Vec::new(),
                codex,
            );
            if cache.authenticate(key_hash).is_none() {
                return Ok(ValkeyFill::Miss);
            }
            return Ok(ValkeyFill::Filled(layer_sample(
                "valkey",
                true,
                elapsed_us(started),
                Some(tried),
                Some(hit),
                None,
            )));
        }
        Ok(ValkeyFill::Miss)
    }
}

fn record_fill(
    cache: &LocalDispatchCache,
    key_hash: &str,
    layers: Vec<DispatchLayerSample>,
    terminal_layer: &str,
) {
    if let Some(key) = cache.authenticate(key_hash) {
        cache.record_fill_trace(&key.key_id, DispatchFillTrace {
            layers,
            terminal_layer: terminal_layer.to_string(),
        });
    }
}
