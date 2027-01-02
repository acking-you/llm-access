//! Usage-event read path: list/get/totals across active+archived tiers,
//! page planning, chart points, and row decoders.

use std::{path::Path, sync::Mutex, time::Duration};

mod archive;
use anyhow::{anyhow, Context};
pub(super) use archive::ArchiveTotals;
use duckdb::OptionalExt;
use llm_access_core::{
    provider::{ProtocolFamily, ProviderType, RouteStrategy},
    store::{
        UsageChartPoint, UsageEventInspection, UsageEventPage, UsageEventQuery, UsageEventScan,
        UsageEventSource, UsageEventStatusKind, UsageEventTotals, UsageFilterOptions,
    },
    usage::{UsageEvent, UsageRetryDetails, UsageStreamDetails, UsageTiming, UsageUpstreamRequest},
};

use super::{
    filter_options::{list_usage_filter_options_from_conn, merge_usage_event_totals},
    sql::{
        duckdb_relation_exists, duckdb_relation_has_rows, duckdb_table_columns,
        get_usage_event_detail_sql, list_usage_event_summaries_sql, usage_event_totals_sql,
    },
    util::{i64_to_usize, usize_to_i64},
    ArchivedUsageSegment, DuckDbUsageRepository, TieredDuckDbUsageConfig, TieredDuckDbUsageState,
    TieredUsageCatalogBackend, TieredUsagePageFetch, TieredUsagePartition,
    UsageEventDetailObjectRef, UsageEventDetailRow, USAGE_EVENT_PAGE_MAX_LIMIT,
};
use crate::usage_catalog::UsageCatalogSegmentMatch;

#[cfg(feature = "duckdb-runtime")]
pub fn list_usage_events_from_path(
    path: &Path,
    query: &UsageEventQuery,
) -> anyhow::Result<UsageEventPage> {
    let conn = DuckDbUsageRepository::open_read_only_conn(path)?;
    list_usage_events_from_conn(&conn, query)
}
#[cfg(feature = "duckdb-runtime")]
fn list_usage_events_from_conn(
    conn: &duckdb::Connection,
    query: &UsageEventQuery,
) -> anyhow::Result<UsageEventPage> {
    let mut groups = UsageGroups::default();
    let totals = fetch_usage_event_totals_from_conn(conn, query, &mut groups)?;
    let total = totals.event_count;
    let safe_limit = query.limit.min(USAGE_EVENT_PAGE_MAX_LIMIT);
    let safe_offset = query.offset;
    if safe_limit == 0 || safe_offset >= total {
        return Ok(UsageEventPage {
            archive_gap: None,
            review_routes: query.review_routes.then_some(groups.reviews),
            unknown_harnesses: groups.finish(),
            total,
            offset: safe_offset,
            limit: safe_limit,
            has_more: false,
            totals,
            events: Vec::new(),
        });
    }
    let fetch_count = total.saturating_sub(safe_offset).min(safe_limit);
    let reverse_offset = total.saturating_sub(safe_offset.saturating_add(fetch_count));
    let mut events =
        fetch_usage_event_summaries_from_conn(conn, query, fetch_count, reverse_offset)?;
    events.reverse();
    Ok(UsageEventPage {
        archive_gap: None,
        review_routes: query.review_routes.then_some(groups.reviews),
        unknown_harnesses: groups.finish(),
        total,
        offset: safe_offset,
        limit: safe_limit,
        has_more: safe_offset.saturating_add(events.len()) < total,
        totals,
        events,
    })
}
#[cfg(feature = "duckdb-runtime")]
#[derive(Default)]
struct UsageGroups {
    unknown:
        std::collections::BTreeMap<Option<String>, llm_access_core::store::UnknownHarnessGroup>,
    reviews: llm_access_core::store::UsageReviewRoutes,
}

impl UsageGroups {
    // Visit the active partition first, then the archives in page order.
    // Keep counting every accepted surface in older segments, even when full.
    // The page total still counts every request, including omitted groups.
    fn merge(&mut self, mut group: llm_access_core::store::UnknownHarnessGroup) {
        if let Some(previous) = self.unknown.get_mut(&group.signature) {
            let count = previous.request_count.saturating_add(group.request_count);
            if (group.last_seen_ms, &group.example_event_id)
                > (previous.last_seen_ms, &previous.example_event_id)
            {
                std::mem::swap(previous, &mut group);
            }
            previous.request_count = count;
            previous.blocked_count = previous.blocked_count.saturating_add(group.blocked_count);
            previous.no_equivalent_count = previous.no_equivalent_count.saturating_add(group.no_equivalent_count);
            previous.collision_count = previous.collision_count.saturating_add(group.collision_count);
            previous.schema_count = previous.schema_count.saturating_add(group.schema_count);
        } else if self.unknown.len() < 64 {
            self.unknown.insert(group.signature.clone(), group);
        }
    }
    fn add_reviews(&mut self, counts: &llm_access_core::store::UsageReviewRoutes) {
        let totals = &mut self.reviews;
        totals.reused = totals.reused.saturating_add(counts.reused);
        totals.dispatched = totals.dispatched.saturating_add(counts.dispatched);
        totals.grok_build = totals.grok_build.saturating_add(counts.grok_build);
        totals.succeeded = totals.succeeded.saturating_add(counts.succeeded);
        totals.stopped = totals.stopped.saturating_add(counts.stopped);
        totals.limited = totals.limited.saturating_add(counts.limited);
        totals.unverified = totals.unverified.saturating_add(counts.unverified);
    }

    fn finish(self) -> Vec<llm_access_core::store::UnknownHarnessGroup> {
        let mut groups: Vec<_> = self.unknown.into_values().collect();
        groups.sort_by_key(|g| std::cmp::Reverse((g.request_count, g.last_seen_ms)));
        groups
    }
}

fn fetch_usage_event_totals_from_conn(
    conn: &duckdb::Connection,
    query: &UsageEventQuery,
    groups: &mut UsageGroups,
) -> anyhow::Result<UsageEventTotals> {
    let (totals, reviews) = read_totals(conn, query, |group| groups.merge(group))?;
    groups.add_reviews(&reviews);
    Ok(totals)
}

fn read_totals(
    conn: &duckdb::Connection,
    query: &UsageEventQuery,
    mut on_group: impl FnMut(llm_access_core::store::UnknownHarnessGroup),
) -> anyhow::Result<(UsageEventTotals, llm_access_core::store::UsageReviewRoutes)> {
    let mut reviews = llm_access_core::store::UsageReviewRoutes::default();
    let breakdown = query.harness.as_ref().is_some_and(|h| h.overview());
    let sql = usage_event_totals_sql(conn, breakdown, query.review_routes)?;
    let mut stmt = conn.prepare(&sql).context("prepare usage event totals")?;
    let mut rows = stmt
        .query(duckdb::params![
            query.key_id.as_deref(),
            query.provider_type.as_deref(),
            query.start_ms,
            query.end_ms,
            query.model.as_deref(),
            query.account_name.as_deref(),
            query.endpoint.as_deref(),
            query.status_code,
            query.status_kind.map(UsageEventStatusKind::as_query_value),
            query.harness.as_ref().map(|h| h.id()),
            query.harness.as_ref().and_then(|h| h.signature()),
        ])
        .context("aggregate duckdb usage event totals")?;
    let mut totals = UsageEventTotals::default();
    while let Some(row) = rows.next()? {
        let part = UsageEventTotals {
            event_count: i64_to_usize(row.get(0)?),
            input_uncached_tokens: row.get::<_, i64>(1).map(|value| value.max(0) as u64)?,
            input_cached_tokens: row.get::<_, i64>(2).map(|value| value.max(0) as u64)?,
            output_tokens: row.get::<_, i64>(3).map(|value| value.max(0) as u64)?,
            billable_tokens: row.get::<_, i64>(4).map(|value| value.max(0) as u64)?,
            credit_total: row.get::<_, f64>(5)?,
            credit_missing_events: row.get::<_, i64>(6).map(|value| value.max(0) as u64)?,
        };
        merge_usage_event_totals(&mut totals, &part);
        if breakdown {
            on_group(llm_access_core::store::UnknownHarnessGroup {
                signature: row.get(7)?,
                last_seen_ms: row.get(8)?,
                example_event_id: row.get(9)?,
                tool_count: row.get(10)?,
                request_count: part.event_count,
                blocked_count: i64_to_usize(row.get(11)?),
                no_equivalent_count: i64_to_usize(row.get(12)?),
                collision_count: i64_to_usize(row.get(13)?),
                schema_count: i64_to_usize(row.get(14)?),
            });
        }
        if query.review_routes {
            let base = if breakdown { 15 } else { 7 };
            let counts = &mut reviews;
            for (offset, total) in [
                &mut counts.reused,
                &mut counts.dispatched,
                &mut counts.grok_build,
                &mut counts.succeeded,
                &mut counts.stopped,
                &mut counts.limited,
                &mut counts.unverified,
            ]
            .into_iter()
            .enumerate()
            {
                *total = total.saturating_add(i64_to_usize(row.get(base + offset)?));
            }
        }
    }
    Ok((totals, reviews))
}
#[cfg(feature = "duckdb-runtime")]
fn fetch_usage_event_summaries_from_conn(
    conn: &duckdb::Connection,
    query: &UsageEventQuery,
    limit: usize,
    offset: usize,
) -> anyhow::Result<Vec<UsageEvent>> {
    let sql = list_usage_event_summaries_sql(conn, query.review_routes)?;
    let mut stmt = conn
        .prepare(&sql)
        .context("prepare duckdb usage event summary query")?;
    let rows = stmt
        .query_map(
            duckdb::params![
                query.key_id.as_deref(),
                query.provider_type.as_deref(),
                query.start_ms,
                query.end_ms,
                query.model.as_deref(),
                query.account_name.as_deref(),
                query.endpoint.as_deref(),
                query.status_code,
                query.status_kind.map(UsageEventStatusKind::as_query_value),
                query.harness.as_ref().map(|h| h.id()),
                query.harness.as_ref().and_then(|h| h.signature()),
                usize_to_i64(limit),
                usize_to_i64(offset)
            ],
            decode_usage_event_summary_row,
        )
        .context("query duckdb usage events")?;
    rows.collect::<Result<Vec<_>, _>>()
        .context("collect duckdb usage events")
}
#[cfg(feature = "duckdb-runtime")]
pub(super) fn list_usage_events_from_tiered(
    state: &Mutex<TieredDuckDbUsageState>,
    catalog_backend: &TieredUsageCatalogBackend,
    archive_dir: &Path,
    query: &UsageEventQuery,
    budget: Option<Duration>,
    cancel: &tokio::sync::oneshot::Sender<()>,
) -> anyhow::Result<UsageEventScan> {
    let started = std::time::Instant::now();
    let safe_limit = query.limit.min(USAGE_EVENT_PAGE_MAX_LIMIT);
    let safe_offset = query.offset;
    let mut total = 0usize;
    let mut totals = UsageEventTotals::default();
    let mut archive_gap = None;
    let mut partitions = Vec::new();
    let mut groups = UsageGroups::default();
    let mut events = Vec::new();

    if query.source.includes_hot() {
        let active_path = {
            let state = state
                .lock()
                .map_err(|_| anyhow!("tiered duckdb state lock poisoned"))?;
            state.active_path.clone()
        };
        let conn = DuckDbUsageRepository::open_read_only_conn(&active_path)?;
        let partition_totals = fetch_usage_event_totals_from_conn(&conn, query, &mut groups)?;
        let count = partition_totals.event_count;
        total = total.saturating_add(count);
        merge_usage_event_totals(&mut totals, &partition_totals);
        if count > 0 {
            partitions.push(TieredUsagePartition {
                path: active_path,
                count,
            });
        }
    }

    if query.source.includes_archive() {
        let cache = state
            .lock()
            .map_err(|_| anyhow!("tiered duckdb state lock poisoned"))?
            .archive_totals
            .clone();
        let mut segments = archived_segment_matches_for_query(catalog_backend, query)?;
        archive_gap = archive::exclude_missing(archive_dir, &mut segments, query, cancel)?;
        let count = segments.len();
        let mut scan = archive::Scan::new(&cache, query, budget, started);
        for (index, part) in segments.into_iter().enumerate() {
            anyhow::ensure!(!cancel.is_closed(), "usage read cancelled");
            let Some(partition_totals) = scan.read(&part, &mut groups)? else {
                return Ok(UsageEventScan::Pending {
                    completed: index,
                    segments: count,
                });
            };
            let rows = partition_totals.event_count;
            if rows > 0 {
                total = total.saturating_add(rows);
                merge_usage_event_totals(&mut totals, &partition_totals);
                partitions.push(TieredUsagePartition {
                    path: part.segment.archive_path,
                    count: rows,
                });
            }
        }
    }

    if safe_limit > 0 && safe_offset < total {
        let plan = plan_tiered_usage_page_fetches(
            partitions.iter().map(|partition| partition.count),
            safe_offset,
            safe_limit,
        );
        for fetch in plan {
            anyhow::ensure!(!cancel.is_closed(), "usage read cancelled");
            let partition = &partitions[fetch.partition_index];
            let conn = DuckDbUsageRepository::open_read_only_conn(&partition.path)?;
            let reverse_offset = partition
                .count
                .saturating_sub(fetch.local_newest_offset.saturating_add(fetch.limit));
            let mut partition_events =
                fetch_usage_event_summaries_from_conn(&conn, query, fetch.limit, reverse_offset)?;
            partition_events.reverse();
            events.extend(partition_events);
        }
    }

    Ok(UsageEventScan::Ready(Box::new(UsageEventPage {
        archive_gap,
        review_routes: query.review_routes.then_some(groups.reviews),
        unknown_harnesses: groups.finish(),
        total,
        offset: safe_offset,
        limit: safe_limit,
        has_more: safe_offset.saturating_add(events.len()) < total,
        totals,
        events,
    })))
}
#[cfg(feature = "duckdb-runtime")]
pub fn plan_tiered_usage_page_fetches<I>(
    partition_counts: I,
    offset: usize,
    limit: usize,
) -> Vec<TieredUsagePageFetch>
where
    I: IntoIterator<Item = usize>,
{
    if limit == 0 {
        return Vec::new();
    }
    let mut remaining_offset = offset;
    let mut remaining_limit = limit;
    let mut fetches = Vec::new();

    for (partition_index, count) in partition_counts.into_iter().enumerate() {
        if count == 0 {
            continue;
        }
        if remaining_offset >= count {
            remaining_offset -= count;
            continue;
        }

        let available = count - remaining_offset;
        let fetch_limit = available.min(remaining_limit);
        fetches.push(TieredUsagePageFetch {
            partition_index,
            local_newest_offset: remaining_offset,
            limit: fetch_limit,
        });
        remaining_limit -= fetch_limit;
        remaining_offset = 0;
        if remaining_limit == 0 {
            break;
        }
    }

    fetches
}
#[cfg(feature = "duckdb-runtime")]
pub fn archived_segment_matches_for_query(
    catalog_backend: &TieredUsageCatalogBackend,
    query: &UsageEventQuery,
) -> anyhow::Result<Vec<UsageCatalogSegmentMatch>> {
    catalog_backend.archived_segment_matches_for_query(query)
}
#[cfg(feature = "duckdb-runtime")]
pub fn archived_segments_for_query(
    catalog_backend: &TieredUsageCatalogBackend,
    query: &UsageEventQuery,
) -> anyhow::Result<Vec<ArchivedUsageSegment>> {
    catalog_backend.archived_segments_for_query(query)
}
#[cfg(feature = "duckdb-runtime")]
fn segment_fully_inside(segment: &ArchivedUsageSegment, query: &UsageEventQuery) -> bool {
    let lower_ok = match (query.start_ms, segment.start_ms) {
        (Some(start), Some(segment_start)) => segment_start >= start,
        (Some(_), None) => false,
        (None, _) => true,
    };
    let upper_ok = match (query.end_ms, segment.end_ms) {
        (Some(end), Some(segment_end)) => segment_end < end,
        (Some(_), None) => false,
        (None, _) => true,
    };
    lower_ok && upper_ok
}
#[cfg(feature = "duckdb-runtime")]
pub fn get_usage_event_from_path(
    path: &Path,
    event_id: &str,
) -> anyhow::Result<Option<UsageEvent>> {
    Ok(get_usage_event_with_ref(path, event_id)?.map(|(event, _)| event))
}
#[cfg(feature = "duckdb-runtime")]
fn get_usage_event_from_conn(
    conn: &duckdb::Connection,
    event_id: &str,
) -> anyhow::Result<Option<UsageEvent>> {
    let sql = get_usage_event_detail_sql(conn)?;
    let mut stmt = conn
        .prepare(&sql)
        .context("prepare duckdb usage event detail query")?;
    match stmt.query_row(duckdb::params![event_id], decode_usage_event_detail_row) {
        Ok(event) => Ok(Some(event)),
        Err(duckdb::Error::QueryReturnedNoRows) => receipt_by_id(conn,event_id),
        Err(err) => Err(err).context("query duckdb usage event detail"),
    }
}
#[cfg(feature = "duckdb-runtime")]
fn receipt_by_id(conn: &duckdb::Connection, event_id: &str) -> anyhow::Result<Option<UsageEvent>> {
    if !duckdb_relation_exists(conn, "usage_receipts") {
        return Ok(None);
    }
    let row: Option<(String, Vec<u8>)> = conn
        .query_row(
            "SELECT request_id, payload_gzip FROM usage_receipts WHERE event_id=?1",
            duckdb::params![event_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((owner, payload)) = row else { return Ok(None) };
    decode_receipt(event_id, &owner, &payload).map(Some)
}

pub(super) fn decode_receipt(
    event_id: &str,
    owner: &str,
    payload: &[u8],
) -> anyhow::Result<UsageEvent> {
    use std::io::Read;
    const RECEIPT_BYTES: u64 = 16 * 1024 * 1024;
    let mut decoded = Vec::new();
    flate2::read::GzDecoder::new(payload)
        .take(RECEIPT_BYTES + 1)
        .read_to_end(&mut decoded)?;
    anyhow::ensure!(decoded.len() as u64 <= RECEIPT_BYTES, "oversized receipt");
    let event: UsageEvent = serde_json::from_slice(&decoded)?;
    anyhow::ensure!(
        event.event_id == event_id
            && llm_access_core::usage::record::receipt_owner(&event) == Some(owner),
        "invalid receipt linkage"
    );
    Ok(event)
}
#[cfg(feature = "duckdb-runtime")]
fn usage_event_detail_object_ref(
    conn: &duckdb::Connection,
    event_id: &str,
) -> anyhow::Result<Option<UsageEventDetailObjectRef>> {
    let columns = duckdb_table_columns(conn, "usage_events")?;
    for column in [
        "detail_object_path",
        "detail_object_offset",
        "detail_object_length",
        "detail_object_sha256",
    ] {
        if !columns.contains(column) {
            return Ok(None);
        }
    }
    let row = conn
        .query_row(
            "SELECT detail_object_path, detail_object_offset, detail_object_length,
                    detail_object_sha256
             FROM usage_events
             WHERE event_id = ?1",
            duckdb::params![event_id],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            },
        )
        .optional()
        .context("query duckdb usage event detail object ref")?;
    let Some((Some(relative_path), Some(offset), Some(length), Some(sha256))) = row else {
        return Ok(None);
    };
    if relative_path.trim().is_empty() || offset < 0 || length <= 0 || sha256.trim().is_empty() {
        return Ok(None);
    }
    let start = u64::try_from(offset).context("detail object offset exceeds u64")?;
    let length = u64::try_from(length).context("detail object length exceeds u64")?;
    let end = start
        .checked_add(length)
        .ok_or_else(|| anyhow!("detail object byte range overflows usize"))?;
    Ok(Some(UsageEventDetailObjectRef {
        relative_path,
        byte_range: start..end,
        sha256,
    }))
}
#[cfg(feature = "duckdb-runtime")]
fn merge_usage_event_detail_payloads(event: &mut UsageEvent, detail: UsageEventDetailRow) {
    event.request_headers_json = detail.request_headers_json;
    event.routing_diagnostics_json = detail.routing_diagnostics_json;
    event.last_message_content = detail.last_message_content;
    event.client_request_body_json = detail.client_request_body_json.map(Into::into);
    event.upstream_request_body_json = detail.upstream_request_body_json.map(Into::into);
    event.full_request_json = detail.full_request_json.map(Into::into);
    event.error_message = detail.error_message;
    event.error_body = detail.error_body;
    event.response_body = detail.response_body;
}
#[cfg(feature = "duckdb-runtime")]
fn get_usage_event_with_ref(
    path: &Path,
    event_id: &str,
) -> anyhow::Result<Option<(UsageEvent, Option<UsageEventDetailObjectRef>)>> {
    let conn = DuckDbUsageRepository::open_read_only_conn(path)?;
    let event = match get_usage_event_from_conn(&conn, event_id)? {
        Some(event) => event,
        None => return Ok(None),
    };
    let detail_ref = usage_event_detail_object_ref(&conn, event_id)?;
    Ok(Some((event, detail_ref)))
}
#[cfg(feature = "duckdb-runtime")]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum DetailRead {
    Complete,
    Inspect,
}

#[cfg(feature = "duckdb-runtime")]
impl DetailRead {
    pub(super) fn project(self, event: UsageEvent) -> UsageEventInspection {
        match self {
            Self::Complete => UsageEventInspection {
                event,
                payload_deferred: false,
            },
            Self::Inspect => UsageEventInspection::from_event(event),
        }
    }
}

#[cfg(feature = "duckdb-runtime")]
pub(super) fn get_usage_event_from_tiered(
    state: &Mutex<TieredDuckDbUsageState>,
    catalog_backend: &TieredUsageCatalogBackend,
    event_id: &str,
    mode: DetailRead,
) -> anyhow::Result<Option<UsageEventInspection>> {
    let (detail_store, active_path) = {
        let state = state
            .lock()
            .map_err(|_| anyhow!("tiered duckdb state lock poisoned"))?;
        (state.detail_store.clone(), state.active_path.clone())
    };
    let (mut event, detail_ref) = match get_usage_event_with_ref(&active_path, event_id)? {
        Some(found) => found,
        None => {
            let Some(segment) = locate_archived_segment(catalog_backend, event_id)? else {
                return Ok(None);
            };
            let Some(found) = get_usage_event_with_ref(&segment.archive_path, event_id)? else {
                return Ok(None);
            };
            found
        },
    };

    let mut deferred = false;
    if let (Some(store), Some(reference)) = (detail_store, detail_ref) {
        if let Some((detail, skipped)) = store.get_row_for_ref(event_id, &reference, mode)? {
            merge_usage_event_detail_payloads(&mut event, detail);
            deferred = skipped;
        }
    }
    let mut record = mode.project(event);
    record.payload_deferred |= deferred;
    Ok(Some(record))
}
#[cfg(feature = "duckdb-runtime")]
pub fn locate_archived_segment(
    catalog_backend: &TieredUsageCatalogBackend,
    event_id: &str,
) -> anyhow::Result<Option<ArchivedUsageSegment>> {
    catalog_backend.locate_archived_segment(event_id)
}
#[cfg(feature = "duckdb-runtime")]
pub fn usage_chart_points_from_tiered(
    _config: &TieredDuckDbUsageConfig,
    state: &Mutex<TieredDuckDbUsageState>,
    catalog_backend: &TieredUsageCatalogBackend,
    key_id: &str,
    start_ms: i64,
    bucket_ms: i64,
    bucket_count: usize,
) -> anyhow::Result<Vec<UsageChartPoint>> {
    let mut points = empty_usage_chart_points(start_ms, bucket_ms, bucket_count);
    if bucket_count == 0 {
        return Ok(points);
    }
    {
        let state = state
            .lock()
            .map_err(|_| anyhow!("tiered duckdb state lock poisoned"))?;
        let conn = DuckDbUsageRepository::open_read_only_conn(&state.active_path)?;
        add_usage_chart_points_from_conn(&mut points, &conn, key_id, start_ms, bucket_ms)?;
    }
    let query = UsageEventQuery {
        review_routes: false,
        harness: None,
        key_id: Some(key_id.to_string()),
        provider_type: None,
        model: None,
        account_name: None,
        endpoint: None,
        status_code: None,
        status_kind: None,
        source: UsageEventSource::Archive,
        start_ms: Some(start_ms),
        end_ms: Some(start_ms.saturating_add((bucket_count as i64).saturating_mul(bucket_ms))),
        limit: USAGE_EVENT_PAGE_MAX_LIMIT,
        offset: 0,
    };
    for segment_match in archived_segment_matches_for_query(catalog_backend, &query)? {
        let segment = ArchivedUsageSegment::from(segment_match.segment);
        let conn = DuckDbUsageRepository::open_read_only_conn(&segment.archive_path)?;
        add_usage_chart_points_from_conn(&mut points, &conn, key_id, start_ms, bucket_ms)?;
    }
    Ok(points)
}
#[cfg(feature = "duckdb-runtime")]
pub fn usage_chart_points_from_single_path(
    path: &Path,
    key_id: &str,
    start_ms: i64,
    bucket_ms: i64,
    bucket_count: usize,
) -> anyhow::Result<Vec<UsageChartPoint>> {
    let mut points = empty_usage_chart_points(start_ms, bucket_ms, bucket_count);
    if bucket_count == 0 {
        return Ok(points);
    }
    let conn = DuckDbUsageRepository::open_read_only_conn(path)?;
    add_usage_chart_points_from_conn(&mut points, &conn, key_id, start_ms, bucket_ms)?;
    Ok(points)
}
#[cfg(feature = "duckdb-runtime")]
fn empty_usage_chart_points(
    start_ms: i64,
    bucket_ms: i64,
    bucket_count: usize,
) -> Vec<UsageChartPoint> {
    (0..bucket_count)
        .map(|index| UsageChartPoint {
            bucket_start_ms: start_ms.saturating_add((index as i64).saturating_mul(bucket_ms)),
            tokens: 0,
        })
        .collect()
}
#[cfg(feature = "duckdb-runtime")]
pub fn list_usage_filter_options_from_path(
    path: &Path,
    query: &UsageEventQuery,
) -> anyhow::Result<UsageFilterOptions> {
    let conn = DuckDbUsageRepository::open_read_only_conn(path)?;
    list_usage_filter_options_from_conn(&conn, query)
}
#[cfg(feature = "duckdb-runtime")]
fn add_usage_chart_points_from_conn(
    points: &mut [UsageChartPoint],
    conn: &duckdb::Connection,
    key_id: &str,
    start_ms: i64,
    bucket_ms: i64,
) -> anyhow::Result<()> {
    if bucket_ms % 3_600_000 == 0
        && duckdb_relation_exists(conn, "usage_rollups_hourly")
        && duckdb_relation_has_rows(conn, "usage_rollups_hourly")
    {
        return add_usage_chart_points_from_hourly_rollups(
            points, conn, key_id, start_ms, bucket_ms,
        );
    }
    let end_ms = points
        .last()
        .map(|point| point.bucket_start_ms.saturating_add(bucket_ms))
        .unwrap_or(start_ms);
    let mut stmt = conn
        .prepare(
            "SELECT CAST(floor((created_at_ms - ?2) / ?3) AS BIGINT) AS bucket_index,
                    CAST(sum(input_uncached_tokens + output_tokens) AS BIGINT) AS tokens
             FROM usage_events
             WHERE key_id = ?1 AND created_at_ms >= ?2 AND created_at_ms < ?4
             GROUP BY bucket_index",
        )
        .context("prepare duckdb usage chart query")?;
    let mut rows = stmt
        .query(duckdb::params![key_id, start_ms, bucket_ms, end_ms])
        .context("query duckdb usage chart")?;
    while let Some(row) = rows.next().context("read duckdb usage chart row")? {
        let bucket_index: i64 = row.get(0)?;
        let tokens: i64 = row.get(1)?;
        if let Ok(index) = usize::try_from(bucket_index) {
            if let Some(point) = points.get_mut(index) {
                point.tokens = point.tokens.saturating_add(tokens.max(0) as u64);
            }
        }
    }
    Ok(())
}
#[cfg(feature = "duckdb-runtime")]
fn add_usage_chart_points_from_hourly_rollups(
    points: &mut [UsageChartPoint],
    conn: &duckdb::Connection,
    key_id: &str,
    start_ms: i64,
    bucket_ms: i64,
) -> anyhow::Result<()> {
    let end_ms = points
        .last()
        .map(|point| point.bucket_start_ms.saturating_add(bucket_ms))
        .unwrap_or(start_ms);
    let mut stmt = conn
        .prepare(
            "SELECT
                CAST(floor(((epoch(bucket_hour) * 1000)::BIGINT - ?2) / ?3) AS BIGINT) AS \
             bucket_index,
                CAST(sum(input_uncached_tokens + output_tokens) AS BIGINT) AS tokens
             FROM usage_rollups_hourly
             WHERE key_id = ?1
               AND (epoch(bucket_hour) * 1000)::BIGINT >= ?2
               AND (epoch(bucket_hour) * 1000)::BIGINT < ?4
             GROUP BY bucket_index",
        )
        .context("prepare duckdb hourly usage chart query")?;
    let mut rows = stmt
        .query(duckdb::params![key_id, start_ms, bucket_ms, end_ms])
        .context("query duckdb hourly usage chart")?;
    while let Some(row) = rows.next().context("read duckdb hourly usage chart row")? {
        let bucket_index: i64 = row.get(0)?;
        let tokens: i64 = row.get(1)?;
        if let Ok(index) = usize::try_from(bucket_index) {
            if let Some(point) = points.get_mut(index) {
                point.tokens = point.tokens.saturating_add(tokens.max(0) as u64);
            }
        }
    }
    Ok(())
}
#[cfg(feature = "duckdb-runtime")]
fn decode_usage_event_summary_row(row: &duckdb::Row<'_>) -> duckdb::Result<UsageEvent> {
    decode_usage_event_row(row, false)
}
#[cfg(feature = "duckdb-runtime")]
fn decode_usage_event_detail_row(row: &duckdb::Row<'_>) -> duckdb::Result<UsageEvent> {
    decode_usage_event_row(row, true)
}
#[cfg(feature = "duckdb-runtime")]
fn decode_usage_event_row(
    row: &duckdb::Row<'_>,
    include_detail_payload: bool,
) -> duckdb::Result<UsageEvent> {
    let provider_type_raw: String = row.get(2)?;
    let protocol_family_raw: String = row.get(3)?;
    let route_strategy_raw: Option<String> = row.get(8)?;
    let provider_type = ProviderType::from_storage_str(&provider_type_raw).ok_or_else(|| {
        duckdb::Error::FromSqlConversionFailure(
            2,
            duckdb::types::Type::Text,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid provider_type `{provider_type_raw}`"),
            )),
        )
    })?;
    let protocol_family =
        ProtocolFamily::from_storage_str(&protocol_family_raw).ok_or_else(|| {
            duckdb::Error::FromSqlConversionFailure(
                3,
                duckdb::types::Type::Text,
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid protocol_family `{protocol_family_raw}`"),
                )),
            )
        })?;
    let route_strategy_at_event = match route_strategy_raw.as_deref() {
        Some(value) => Some(RouteStrategy::from_storage_str(value).ok_or_else(|| {
            duckdb::Error::FromSqlConversionFailure(
                8,
                duckdb::types::Type::Text,
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid route_strategy_at_event `{value}`"),
                )),
            )
        })?),
        None => None,
    };
    Ok(UsageEvent {
        event_id: row.get(0)?,
        created_at_ms: row.get(1)?,
        provider_type,
        protocol_family,
        key_id: row.get(4)?,
        key_name: row.get(5)?,
        account_name: row.get(6)?,
        account_group_id_at_event: row.get(7)?,
        route_strategy_at_event,
        request_method: row.get(9)?,
        request_url: row.get(10)?,
        endpoint: row.get(11)?,
        model: row.get(12)?,
        mapped_model: row.get(13)?,
        status_code: row.get(14)?,
        request_body_bytes: row.get(15)?,
        quota_failover_count: u64::try_from(row.get::<_, i64>(16)?.max(0)).unwrap_or(u64::MAX),
        retry: decode_usage_retry_details(row, 17, 18, 19)?,
        routing_diagnostics_json: row.get(20)?,
        input_uncached_tokens: row.get(21)?,
        input_cached_tokens: row.get(22)?,
        output_tokens: row.get(23)?,
        billable_tokens: row.get(24)?,
        credit_usage: row.get(25)?,
        usage_missing: row.get(26)?,
        credit_usage_missing: row.get(27)?,
        stream: UsageStreamDetails {
            stream_completed_cleanly: row.get(37)?,
            downstream_disconnect: row.get(38)?,
            final_event_type: row.get(39)?,
            bytes_streamed: row.get(40)?,
        },
        client_ip: row
            .get::<_, Option<String>>(41)?
            .unwrap_or_else(|| "unknown".to_string()),
        ip_region: row
            .get::<_, Option<String>>(42)?
            .unwrap_or_else(|| "unknown".to_string()),
        error_class: row.get(43)?,
        session_blocked: row.get::<_, Option<bool>>(44)?.unwrap_or(false),
        response_image_count: if include_detail_payload { row.get(60)? } else { row.get(47)? },
        request_headers_json: if include_detail_payload {
            row.get::<_, Option<String>>(46)?
                .unwrap_or_else(|| "{}".to_string())
        } else {
            "{}".to_string()
        },
        upstream_request: if include_detail_payload {
            UsageUpstreamRequest {
                method: row.get(57)?,
                url: row.get(58)?,
                headers_json: row.get(59)?,
            }
        } else {
            UsageUpstreamRequest::default()
        },
        last_message_content: row.get(45)?,
        client_request_body_json: if include_detail_payload {
            row.get::<_, Option<String>>(47)?.map(Into::into)
        } else {
            None
        },
        upstream_request_body_json: if include_detail_payload {
            row.get::<_, Option<String>>(48)?.map(Into::into)
        } else {
            None
        },
        full_request_json: if include_detail_payload {
            row.get::<_, Option<String>>(49)?.map(Into::into)
        } else {
            None
        },
        error_message: if include_detail_payload { row.get(50)? } else { row.get(46)? },
        error_body: if include_detail_payload { row.get(51)? } else { None },
        response_body: if include_detail_payload { row.get(52)? } else { None },
        timing: UsageTiming {
            latency_ms: row.get(28)?,
            routing_wait_ms: row.get(29)?,
            upstream_headers_ms: row.get(30)?,
            post_headers_body_ms: row.get(31)?,
            request_body_read_ms: row.get(32)?,
            request_json_parse_ms: row.get(33)?,
            pre_handler_ms: row.get(34)?,
            first_sse_write_ms: row.get(35)?,
            stream_finish_ms: row.get(36)?,
            route_resolve_ms: if include_detail_payload { row.get(61)? } else { row.get(48)? },
            route_snapshot_ms: if include_detail_payload { row.get(62)? } else { row.get(49)? },
            route_account_views_ms: if include_detail_payload {
                row.get(63)?
            } else {
                row.get(50)?
            },
            rpm_normalize_ms: if include_detail_payload { row.get(64)? } else { row.get(51)? },
        },
    })
}

#[cfg(feature = "duckdb-runtime")]
fn decode_usage_retry_details(
    row: &duckdb::Row<'_>,
    count_index: usize,
    delay_index: usize,
    reasons_index: usize,
) -> duckdb::Result<UsageRetryDetails> {
    let reasons_json = row
        .get::<_, Option<String>>(reasons_index)?
        .unwrap_or_else(|| "[]".to_string());
    let reasons = serde_json::from_str::<Vec<String>>(&reasons_json).unwrap_or_default();
    Ok(UsageRetryDetails {
        same_account_retry_count: u64::try_from(row.get::<_, i64>(count_index)?.max(0))
            .unwrap_or(u64::MAX),
        same_account_retry_delay_ms: row.get::<_, i64>(delay_index)?.max(0),
        same_account_retry_reasons: reasons,
    })
}
