//! Reuse only completed aggregates from immutable usage files. The active
//! file, catalog membership and rows in the requested page are always live.
//! A browser may yield between files. No background job survives the read.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{anyhow, Context};
use llm_access_core::store::{
    UnknownHarnessGroup, UsageArchiveGap, UsageEventQuery, UsageEventTotals, UsageReviewRoutes,
};
use sha2::{Digest, Sha256};

use super::{
    read_totals, segment_fully_inside, ArchivedUsageSegment, DuckDbUsageRepository,
    UsageCatalogSegmentMatch, UsageGroups,
};
use crate::duckdb::credits::archive_generation;

/// Check availability before accumulating totals or planning offsets, even
/// on a cache hit. A directory listing costs one remote read per day. Keep
/// only catalog names in memory and confirm each miss individually. Treat
/// errors, an inaccessible archive root or a damaged database as failures.
pub(super) fn exclude_missing(
    root: &Path,
    parts: &mut Vec<UsageCatalogSegmentMatch>,
    query: &UsageEventQuery,
    cancel: &tokio::sync::oneshot::Sender<()>,
) -> anyhow::Result<Option<UsageArchiveGap>> {
    let mut days = HashMap::<&Path, HashMap<&std::ffi::OsStr, usize>>::new();
    for (index, part) in parts.iter().enumerate() {
        if query.limit == 0
            && !query.review_routes
            && query.harness.is_none()
            && part.matching_totals.is_some()
            && segment_fully_inside(&part.segment.clone().into(), query)
        {
            // Exact, catalog-only reports require no event file.
            continue;
        }
        let path = &part.segment.archive_path;
        let parent = path.parent().context("archive without parent")?;
        let name = path.file_name().context("archive without name")?;
        let previous = days.entry(parent).or_default().insert(name, index);
        anyhow::ensure!(previous.is_none(), "duplicate usage archive path");
    }
    let mut absent = HashSet::new();
    for (dir, mut wanted) in days {
        anyhow::ensure!(!cancel.is_closed(), "usage read cancelled");
        if wanted.len() > 1 {
            match std::fs::read_dir(dir) {
                Ok(entries) => {
                    for entry in entries {
                        wanted.remove(entry?.file_name().as_os_str());
                        if wanted.is_empty() {
                            break;
                        }
                    }
                },
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {},
                Err(err) => return Err(err.into()),
            }
        }
        for index in wanted.into_values() {
            anyhow::ensure!(!cancel.is_closed(), "usage read cancelled");
            if !parts[index].segment.archive_path.try_exists()? {
                absent.insert(index);
            }
        }
    }
    if absent.is_empty() {
        return Ok(None);
    }
    anyhow::ensure!(root.metadata()?.is_dir(), "usage archive root unavailable");
    let mut gap: Option<UsageArchiveGap> = None;
    for &index in &absent {
        let part = &parts[index].segment;
        if let Some(gap) = &mut gap {
            gap.segments += 1;
            gap.catalog_rows = gap.catalog_rows.saturating_add(part.row_count);
            gap.start_ms = gap.start_ms.zip(part.start_ms).map(|(a, b)| a.min(b));
            gap.end_ms = gap.end_ms.zip(part.end_ms).map(|(a, b)| a.max(b));
        } else {
            gap = Some(UsageArchiveGap {
                segments: 1,
                catalog_rows: part.row_count,
                start_ms: part.start_ms,
                end_ms: part.end_ms,
            });
        }
    }
    let mut index = 0;
    parts.retain(|_| {
        let keep = !absent.contains(&index);
        index += 1;
        keep
    });
    Ok(gap)
}

type DigestKey = [u8; 32];
const MAX_ENTRIES: usize = 2048;
const MAX_GROUPS: usize = 8192;
const MAX_PER_FILE: usize = 256;

struct Rollup {
    totals: UsageEventTotals,
    reviews: UsageReviewRoutes,
    unknown: Vec<UnknownHarnessGroup>,
}

#[derive(Default)]
pub(in crate::duckdb) struct ArchiveTotals {
    entries: HashMap<DigestKey, (Instant, Arc<Rollup>)>,
    groups: usize,
}

impl std::fmt::Debug for ArchiveTotals {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArchiveTotals")
            .field("files", &self.entries.len())
            .finish()
    }
}

impl ArchiveTotals {
    fn get(&mut self, key: &DigestKey) -> Option<Arc<Rollup>> {
        let (at, rollup) = self.entries.get_mut(key)?;
        *at = Instant::now();
        Some(Arc::clone(rollup))
    }

    fn put(&mut self, key: DigestKey, value: Rollup) {
        if self.entries.contains_key(&key) {
            return;
        }
        while self.entries.len() >= MAX_ENTRIES || self.groups + value.unknown.len() > MAX_GROUPS {
            let Some(old) = self
                .entries
                .iter()
                .min_by_key(|(_, (at, _))| *at)
                .map(|(key, _)| *key)
            else {
                return;
            };
            if let Some((_, expired)) = self.entries.remove(&old) {
                self.groups = self.groups.saturating_sub(expired.unknown.len());
            }
        }
        self.groups += value.unknown.len();
        self.entries.insert(key, (Instant::now(), Arc::new(value)));
    }
}

// A digest avoids retaining operator-entered filters. Account for every
// predicate. Source, offset and limit do not change an archive's aggregate.
fn scope(query: &UsageEventQuery, whole: bool) -> anyhow::Result<DigestKey> {
    let UsageEventQuery {
        review_routes,
        harness,
        key_id,
        provider_type,
        model,
        account_name,
        endpoint,
        status_code,
        status_kind,
        source: _,
        start_ms,
        end_ms,
        offset: _,
        limit: _,
    } = query;
    let filter = serde_json::to_vec(&(
        review_routes,
        harness.as_ref().map(|h| (h.id(), h.signature())),
        key_id,
        provider_type,
        model,
        account_name,
        endpoint,
        status_code,
        status_kind.map(|s| s.as_query_value()),
        (!whole).then_some((start_ms, end_ms)),
    ))
    .context("encode archive usage filter")?;
    Ok(Sha256::digest(filter).into())
}

pub(super) struct Scan<'a> {
    cache: &'a Mutex<ArchiveTotals>,
    query: &'a UsageEventQuery,
    budget: Option<Duration>,
    start: Instant,
    advanced: bool,
    scopes: Option<[DigestKey; 2]>,
}

impl<'a> Scan<'a> {
    pub(super) fn new(
        cache: &'a Mutex<ArchiveTotals>,
        query: &'a UsageEventQuery,
        budget: Option<Duration>,
        start: Instant,
    ) -> Self {
        Self {
            cache,
            query,
            budget,
            start,
            advanced: false,
            scopes: None,
        }
    }

    fn cache(&self) -> anyhow::Result<std::sync::MutexGuard<'_, ArchiveTotals>> {
        self.cache
            .lock()
            .map_err(|_| anyhow!("archive usage totals lock poisoned"))
    }

    pub(super) fn read(
        &mut self,
        part: &UsageCatalogSegmentMatch,
        groups: &mut UsageGroups,
    ) -> anyhow::Result<Option<UsageEventTotals>> {
        let segment = ArchivedUsageSegment::from(part.segment.clone());
        let whole = segment_fully_inside(&segment, self.query);
        if !self.query.review_routes && self.query.harness.is_none() {
            if whole {
                if let Some(totals) = &part.matching_totals {
                    return Ok(Some(totals.clone().into()));
                }
            }
            let conn = DuckDbUsageRepository::open_read_only_conn(&segment.archive_path)?;
            return super::fetch_usage_event_totals_from_conn(&conn, self.query, groups).map(Some);
        }
        // The catalog has already selected the current set of sealed files.
        // Do not stat remote files for every cache hit on every slice.
        // File-only catalogs still require the physical identity check.
        let version = || {
            part.publication
                .or_else(|| archive_generation(std::slice::from_ref(&segment)))
        };
        let generation = version();
        if self.scopes.is_none() {
            self.scopes = Some([scope(self.query, false)?, scope(self.query, true)?]);
        }
        let key: Option<DigestKey> = generation.zip(self.scopes).map(|(version, scopes)| {
            Sha256::new()
                .chain_update(version)
                .chain_update(part.segment.row_count.to_le_bytes())
                .chain_update(scopes[usize::from(whole)])
                .finalize()
                .into()
        });
        if let Some(key) = key {
            let cached = self.cache()?.get(&key);
            if let Some(item) = cached {
                groups.add_reviews(&item.reviews);
                for group in &item.unknown {
                    groups.merge(group.clone());
                }
                return Ok(Some(item.totals.clone()));
            }
        }
        // Always complete at least one new cacheable file before yielding.
        // A retry rechecks the current catalog, not an offset into a stale one.
        if self.advanced
            && self
                .budget
                .is_some_and(|budget| self.start.elapsed() >= budget)
        {
            return Ok(None);
        }
        let conn = DuckDbUsageRepository::open_read_only_conn(&segment.archive_path)?;
        let mut snapshot = key.map(|_| Vec::new());
        let (totals, reviews) = read_totals(&conn, self.query, |group| {
            if let Some(rows) = &mut snapshot {
                if rows.len() >= MAX_PER_FILE
                    || group.example_event_id.len() > 128
                    || group.signature.as_ref().is_some_and(|v| v.len() > 64)
                {
                    snapshot = None;
                } else {
                    rows.push(group.clone());
                }
            }
            groups.merge(group);
        })?;
        groups.add_reviews(&reviews);
        drop(conn);
        if let (Some(key), Some(unknown)) = (key, snapshot) {
            if version() == generation {
                self.cache()?.put(key, Rollup {
                    totals: totals.clone(),
                    reviews,
                    unknown,
                });
                self.advanced = true;
            }
        }
        Ok(Some(totals))
    }
}
