//! Per-account dispatch views for Codex and Kiro candidate resolution.
//!
//! Views are MGET'd by the names in the request snapshot. A generation miss
//! coalesces into one Postgres fill (all accounts when ≥16 names miss, else
//! only the missing names). Waiters that time out, fail, or still miss after
//! the fill use SQL ≤10 currently schedulable accounts.

use std::{collections::BTreeMap, sync::Arc, time::Instant};

use anyhow::Context;
use llm_access_core::store::{self as core_store, CodexRouteResolveTiming, KiroRouteResolveTiming};
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};

use super::{
    cache_coalesce::{CachedAccountViewFill, CoalesceError, Coalesced},
    cache_convert::{build_cached_kiro_account_view, cached_codex_account_view_from_row},
    elapsed_ms, PostgresControlRepository, ACCOUNT_VIEW_STAMPEDE_FILL_ALL_THRESHOLD,
    ROUTE_FALLBACK_ACCOUNT_LIMIT,
};

trait CachedGeneration {
    fn generation(&self) -> i64;
}

impl CachedGeneration for crate::request_cache::CachedCodexAccountView {
    fn generation(&self) -> i64 {
        self.generation
    }
}

impl CachedGeneration for crate::request_cache::CachedKiroAccountView {
    fn generation(&self) -> i64 {
        self.generation
    }
}

impl PostgresControlRepository {
    pub(super) async fn load_codex_account_views_cached(
        &self,
        account_names: &[String],
        timing: &mut CodexRouteResolveTiming,
    ) -> anyhow::Result<BTreeMap<String, crate::request_cache::CachedCodexAccountView>> {
        if account_names.is_empty() {
            return Ok(BTreeMap::new());
        }
        if self.request_cache.is_none() {
            let proxy_context = self
                .load_provider_proxy_resolution_context(core_store::PROVIDER_CODEX)
                .await?;
            return self
                .list_codex_route_candidate_rows_by_names(account_names)
                .await?
                .into_iter()
                .map(|row| {
                    let view = cached_codex_account_view_from_row(&row, 0, &proxy_context)?;
                    Ok((view.account_name.clone(), view))
                })
                .collect();
        }

        let generation = self
            .current_dispatch_generation(core_store::PROVIDER_CODEX)
            .await;
        let scope = self.proxy_scope.cache_key_segment();
        let (mut views_by_name, missing) = self
            .partition_cached_account_views::<crate::request_cache::CachedCodexAccountView>(
                core_store::PROVIDER_CODEX,
                account_names,
                generation,
                scope,
            )
            .await?;
        if missing.is_empty() {
            return Ok(views_by_name);
        }
        let fill_all = missing.len() >= ACCOUNT_VIEW_STAMPEDE_FILL_ALL_THRESHOLD;
        let mut coalesced_fallback = false;
        match self
            .rebuilds
            .codex_account_views
            .clone()
            .run(
                account_view_coalesce_key(
                    core_store::PROVIDER_CODEX,
                    scope,
                    generation,
                    &missing,
                    fill_all,
                ),
                || async {
                    self.rebuild_and_store_codex_account_views(
                        generation,
                        scope,
                        if fill_all { None } else { Some(missing.as_slice()) },
                    )
                    .await
                },
            )
            .await
        {
            Ok(filled) => {
                merge_cached_views(&mut views_by_name, &filled.value.views, &missing);
            },
            Err(err) => {
                coalesced_fallback = true;
                let fallback = self
                    .load_codex_schedulable_account_views_fallback(
                        Some(missing.as_slice()),
                        timing,
                        err.account_view_reason(),
                    )
                    .await?;
                merge_cached_views(&mut views_by_name, &fallback, &missing);
            },
        }
        if !coalesced_fallback {
            let still_missing = still_missing_names(&missing, &views_by_name);
            if !still_missing.is_empty() {
                let remainder = self
                    .load_codex_schedulable_account_views_fallback(
                        Some(still_missing.as_slice()),
                        timing,
                        "account_view_incomplete",
                    )
                    .await?;
                merge_cached_views(&mut views_by_name, &remainder, &still_missing);
            }
        }
        Ok(views_by_name)
    }

    pub(super) async fn load_kiro_account_views_cached(
        &self,
        account_names: &[String],
        timing: &mut KiroRouteResolveTiming,
    ) -> anyhow::Result<BTreeMap<String, crate::request_cache::CachedKiroAccountView>> {
        timing.account_view_selected_count = account_names.len() as u64;
        if account_names.is_empty() {
            return Ok(BTreeMap::new());
        }
        if self.request_cache.is_none() {
            let postgres_started = Instant::now();
            let views = self
                .build_kiro_account_views(0, Some(account_names))
                .await?;
            timing.account_view_postgres_ms = elapsed_ms(postgres_started);
            timing.account_view_missing_count = account_names.len() as u64;
            timing.account_view_loaded_count = views.len() as u64;
            timing.account_views_ms = timing.account_view_postgres_ms;
            return Ok(views);
        }

        let generation_started = Instant::now();
        let generation = self
            .current_dispatch_generation(core_store::PROVIDER_KIRO)
            .await;
        timing.account_view_generation_ms = elapsed_ms(generation_started);
        timing.generation_ms = timing
            .generation_ms
            .saturating_add(timing.account_view_generation_ms);
        let scope = self.proxy_scope.cache_key_segment();
        let mget_started = Instant::now();
        let (mut views_by_name, missing) = self
            .partition_cached_account_views::<crate::request_cache::CachedKiroAccountView>(
                core_store::PROVIDER_KIRO,
                account_names,
                generation,
                scope,
            )
            .await?;
        timing.account_view_mget_ms = elapsed_ms(mget_started);
        timing.account_view_missing_count = missing.len() as u64;
        if missing.is_empty() {
            timing.account_view_loaded_count = views_by_name.len() as u64;
            timing.account_views_ms = timing
                .account_view_generation_ms
                .saturating_add(timing.account_view_mget_ms);
            return Ok(views_by_name);
        }
        let fill_all = missing.len() >= ACCOUNT_VIEW_STAMPEDE_FILL_ALL_THRESHOLD;
        timing.account_view_fill_all = fill_all;
        let coalesce_started = Instant::now();
        let mut coalesced_fallback = false;
        match self
            .rebuilds
            .kiro_account_views
            .clone()
            .run(
                account_view_coalesce_key(
                    core_store::PROVIDER_KIRO,
                    scope,
                    generation,
                    &missing,
                    fill_all,
                ),
                || async {
                    self.rebuild_and_store_kiro_account_views(
                        generation,
                        scope,
                        if fill_all { None } else { Some(missing.as_slice()) },
                    )
                    .await
                },
            )
            .await
        {
            Ok(filled) => {
                apply_account_view_fill_timing(timing, &filled, elapsed_ms(coalesce_started));
                merge_cached_views(&mut views_by_name, &filled.value.views, &missing);
            },
            Err(err) => {
                coalesced_fallback = true;
                record_account_view_coalesce_error(timing, &err, elapsed_ms(coalesce_started));
                let fallback = self
                    .load_kiro_schedulable_account_views_fallback(
                        Some(missing.as_slice()),
                        timing,
                        err.account_view_reason(),
                    )
                    .await?;
                merge_cached_views(&mut views_by_name, &fallback, &missing);
            },
        }
        if !coalesced_fallback {
            let still_missing = still_missing_names(&missing, &views_by_name);
            if !still_missing.is_empty() {
                let remainder = self
                    .load_kiro_schedulable_account_views_fallback(
                        Some(still_missing.as_slice()),
                        timing,
                        "account_view_incomplete",
                    )
                    .await?;
                merge_cached_views(&mut views_by_name, &remainder, &still_missing);
            }
        }
        timing.account_view_loaded_count = views_by_name.len() as u64;
        timing.account_views_ms = timing
            .account_view_generation_ms
            .saturating_add(timing.account_view_mget_ms)
            .saturating_add(timing.account_view_postgres_ms)
            .saturating_add(timing.account_view_cache_write_ms)
            .saturating_add(timing.account_view_coalesce_wait_ms)
            .saturating_add(timing.route_fallback_ms);
        Ok(views_by_name)
    }

    async fn partition_cached_account_views<V>(
        &self,
        provider: &str,
        account_names: &[String],
        generation: i64,
        scope: &str,
    ) -> anyhow::Result<(BTreeMap<String, V>, Vec<String>)>
    where
        V: DeserializeOwned + Clone + CachedGeneration,
    {
        let cache = self
            .request_cache
            .as_ref()
            .context("request cache missing during account view load")?;
        let cache_keys = account_names
            .iter()
            .map(|name| cache.account_view_key(provider, name, scope))
            .collect::<Vec<_>>();
        let cached_values = match cache.mget_json::<V>(&cache_keys).await {
            Ok(values) => values,
            Err(err) => {
                tracing::warn!(
                    provider,
                    error = %err,
                    "request cache account view batch read failed"
                );
                vec![None; account_names.len()]
            },
        };
        let mut views_by_name = BTreeMap::new();
        let mut missing = Vec::new();
        for (account_name, cached) in account_names.iter().cloned().zip(cached_values) {
            if let Some(view) = cached.filter(|view| view.generation() == generation) {
                views_by_name.insert(account_name, view);
            } else {
                missing.push(account_name);
            }
        }
        Ok((views_by_name, missing))
    }

    async fn load_codex_schedulable_account_views_fallback(
        &self,
        account_names: Option<&[String]>,
        timing: &mut CodexRouteResolveTiming,
        reason: &str,
    ) -> anyhow::Result<BTreeMap<String, crate::request_cache::CachedCodexAccountView>> {
        let started = Instant::now();
        timing.route_fallback = true;
        timing.route_fallback_reason = reason.to_string();
        let rows = self
            .list_codex_schedulable_route_candidate_rows(
                account_names,
                ROUTE_FALLBACK_ACCOUNT_LIMIT,
            )
            .await?;
        let proxy_context = self
            .load_provider_proxy_resolution_context(core_store::PROVIDER_CODEX)
            .await?;
        let mut views = BTreeMap::new();
        for row in rows {
            let view = cached_codex_account_view_from_row(&row, 0, &proxy_context)?;
            views.insert(view.account_name.clone(), view);
        }
        timing.route_fallback_account_count = views.len() as u64;
        timing.route_fallback_ms = elapsed_ms(started);
        Ok(views)
    }

    async fn load_kiro_schedulable_account_views_fallback(
        &self,
        account_names: Option<&[String]>,
        timing: &mut KiroRouteResolveTiming,
        reason: &str,
    ) -> anyhow::Result<BTreeMap<String, crate::request_cache::CachedKiroAccountView>> {
        let started = Instant::now();
        timing.route_fallback = true;
        timing.route_fallback_reason = reason.to_string();
        let rows = self
            .list_kiro_schedulable_route_candidate_rows(account_names, ROUTE_FALLBACK_ACCOUNT_LIMIT)
            .await?;
        let names = rows
            .iter()
            .map(|row| row.account_name.clone())
            .collect::<Vec<_>>();
        let status_by_account = self
            .list_kiro_cached_status_parts_rows_by_names(&names)
            .await?;
        let views = self
            .kiro_account_views_from_rows(0, rows, status_by_account)
            .await?;
        timing.route_fallback_account_count = views.len() as u64;
        timing.route_fallback_ms = elapsed_ms(started);
        Ok(views)
    }

    async fn rebuild_and_store_kiro_account_views(
        &self,
        generation: i64,
        scope: &str,
        account_names: Option<&[String]>,
    ) -> anyhow::Result<CachedAccountViewFill<crate::request_cache::CachedKiroAccountView>> {
        let postgres_started = Instant::now();
        let views = self
            .build_kiro_account_views(generation, account_names)
            .await?;
        self.write_account_view_fill(
            core_store::PROVIDER_KIRO,
            scope,
            views,
            elapsed_ms(postgres_started),
        )
        .await
    }

    async fn rebuild_and_store_codex_account_views(
        &self,
        generation: i64,
        scope: &str,
        account_names: Option<&[String]>,
    ) -> anyhow::Result<CachedAccountViewFill<crate::request_cache::CachedCodexAccountView>> {
        let postgres_started = Instant::now();
        let views = self
            .build_codex_account_views(generation, account_names)
            .await?;
        self.write_account_view_fill(
            core_store::PROVIDER_CODEX,
            scope,
            views,
            elapsed_ms(postgres_started),
        )
        .await
    }

    /// Build one authoritative Codex account-view batch without Valkey.
    ///
    /// Dispatch lazy fill reuses this boundary so a key selecting many
    /// accounts performs one candidate query and one proxy-context load.
    pub(super) async fn build_codex_account_views(
        &self,
        generation: i64,
        account_names: Option<&[String]>,
    ) -> anyhow::Result<BTreeMap<String, crate::request_cache::CachedCodexAccountView>> {
        let proxy_context = self
            .load_provider_proxy_resolution_context(core_store::PROVIDER_CODEX)
            .await?;
        let rows = match account_names {
            Some(names) => self.list_codex_route_candidate_rows_by_names(names).await?,
            None => self.list_codex_route_candidate_rows().await?,
        };
        rows.into_iter()
            .map(|row| {
                let view = cached_codex_account_view_from_row(&row, generation, &proxy_context)?;
                Ok((view.account_name.clone(), view))
            })
            .collect()
    }

    /// Build one authoritative Kiro account-view batch without Valkey.
    pub(super) async fn build_kiro_account_views(
        &self,
        generation: i64,
        account_names: Option<&[String]>,
    ) -> anyhow::Result<BTreeMap<String, crate::request_cache::CachedKiroAccountView>> {
        let (rows, status_by_account) = match account_names {
            Some(names) => (
                self.list_kiro_route_candidate_rows_by_names(names).await?,
                self.list_kiro_cached_status_parts_rows_by_names(names)
                    .await?,
            ),
            None => (
                self.list_kiro_route_candidate_rows().await?,
                self.list_kiro_cached_status_parts_rows().await?,
            ),
        };
        self.kiro_account_views_from_rows(generation, rows, status_by_account)
            .await
    }

    async fn kiro_account_views_from_rows(
        &self,
        generation: i64,
        rows: Vec<super::KiroRouteCandidateRow>,
        status_by_account: BTreeMap<String, super::KiroCachedStatusParts>,
    ) -> anyhow::Result<BTreeMap<String, crate::request_cache::CachedKiroAccountView>> {
        let proxy_context = self
            .load_provider_proxy_resolution_context(core_store::PROVIDER_KIRO)
            .await?;
        let mut views = BTreeMap::new();
        for row in rows {
            let view = build_cached_kiro_account_view(
                &row,
                status_by_account.get(&row.account_name).cloned(),
                &proxy_context,
                generation,
            )?;
            views.insert(view.account_name.clone(), view);
        }
        Ok(views)
    }

    async fn write_account_view_fill<V>(
        &self,
        provider: &str,
        scope: &str,
        views: BTreeMap<String, V>,
        postgres_ms: i64,
    ) -> anyhow::Result<CachedAccountViewFill<V>>
    where
        V: Serialize + Clone,
    {
        let cache = self
            .request_cache
            .as_ref()
            .context("request cache missing during account view rebuild")?;
        let mut entries = Vec::with_capacity(views.len());
        for (name, view) in &views {
            let cache_key = cache.account_view_key(provider, name, scope);
            let ttl = cache.account_view_ttl(provider, name, scope);
            entries.push((cache_key, view.clone(), ttl));
        }
        let write_started = Instant::now();
        if let Err(err) = cache.set_json_many(&entries).await {
            tracing::warn!(
                provider,
                error = %err,
                count = entries.len(),
                "request cache account view batch write failed"
            );
        }
        Ok(CachedAccountViewFill {
            views: Arc::new(views),
            postgres_ms,
            write_ms: elapsed_ms(write_started),
        })
    }
}

fn still_missing_names<V>(wanted: &[String], views_by_name: &BTreeMap<String, V>) -> Vec<String> {
    wanted
        .iter()
        .filter(|name| !views_by_name.contains_key(*name))
        .cloned()
        .collect()
}

fn account_view_coalesce_key(
    provider: &str,
    scope: &str,
    generation: i64,
    missing: &[String],
    fill_all: bool,
) -> String {
    if fill_all {
        return format!("{provider}:acct-fill:{scope}:{generation}:all");
    }
    let mut names = missing.to_vec();
    names.sort();
    names.dedup();
    let mut hasher = Sha256::new();
    for name in &names {
        hasher.update(name.as_bytes());
        hasher.update([0xff]);
    }
    format!("{provider}:acct-fill:{scope}:{generation}:{:x}", hasher.finalize())
}

fn merge_cached_views<V: Clone>(
    views_by_name: &mut BTreeMap<String, V>,
    filled: &BTreeMap<String, V>,
    wanted: &[String],
) {
    for name in wanted {
        if views_by_name.contains_key(name) {
            continue;
        }
        if let Some(view) = filled.get(name) {
            views_by_name.insert(name.clone(), view.clone());
        }
    }
}

fn apply_account_view_fill_timing<V>(
    timing: &mut KiroRouteResolveTiming,
    filled: &Coalesced<CachedAccountViewFill<V>>,
    elapsed_ms_total: i64,
) {
    if filled.joined {
        timing.account_view_coalesced = true;
        timing.account_view_coalesce_wait_ms = timing
            .account_view_coalesce_wait_ms
            .saturating_add(elapsed_ms_total);
    } else {
        timing.account_view_postgres_ms = timing
            .account_view_postgres_ms
            .saturating_add(filled.value.postgres_ms);
        timing.account_view_cache_write_ms = timing
            .account_view_cache_write_ms
            .saturating_add(filled.value.write_ms);
    }
}

fn record_account_view_coalesce_error(
    timing: &mut KiroRouteResolveTiming,
    err: &CoalesceError,
    elapsed_ms_total: i64,
) {
    match err {
        CoalesceError::WaitTimedOut | CoalesceError::WaitFailed => {
            timing.account_view_coalesced = true;
            timing.account_view_coalesce_wait_ms = timing
                .account_view_coalesce_wait_ms
                .saturating_add(elapsed_ms_total);
        },
        CoalesceError::Rebuild(_) => {
            timing.account_view_postgres_ms = timing
                .account_view_postgres_ms
                .saturating_add(elapsed_ms_total);
        },
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::account_view_coalesce_key;

    #[test]
    fn account_view_coalesce_key_uses_generation_for_fill_all() {
        assert_eq!(
            account_view_coalesce_key("kiro", "core", 9, &["b".to_string(), "a".to_string()], true),
            "kiro:acct-fill:core:9:all"
        );
    }

    #[test]
    fn merge_cached_views_keeps_existing_hits() {
        let mut views = BTreeMap::from([("a".to_string(), 1_u8), ("b".to_string(), 2)]);
        let filled = BTreeMap::from([("b".to_string(), 9_u8), ("c".to_string(), 3)]);
        super::merge_cached_views(&mut views, &filled, &["b".to_string(), "c".to_string()]);
        assert_eq!(views.get("a"), Some(&1));
        assert_eq!(views.get("b"), Some(&2));
        assert_eq!(views.get("c"), Some(&3));
    }

    #[test]
    fn account_view_coalesce_key_is_stable_for_unsorted_names() {
        let left = account_view_coalesce_key(
            "kiro",
            "core",
            3,
            &["b".to_string(), "a".to_string()],
            false,
        );
        let right = account_view_coalesce_key(
            "kiro",
            "core",
            3,
            &["a".to_string(), "b".to_string()],
            false,
        );
        assert_eq!(left, right);
        assert!(left.starts_with("kiro:acct-fill:core:3:"));
        assert_ne!(left, account_view_coalesce_key("kiro", "core", 3, &["a".to_string()], false));
    }
}
