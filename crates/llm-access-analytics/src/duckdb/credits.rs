//! Kiro credits from one Beijing day. Read only the fact columns and linked
//! accounting receipts. Never unpack request chains or load detail objects.
use std::collections::{HashMap, HashSet};

use anyhow::{ensure, Context};
use duckdb::{params, Connection};
use llm_access_core::{
    provider::ProviderType,
    store::{UsageEventQuery, UsageEventSource},
};
use serde::Serialize;

use super::{
    query::{archived_segments_for_query, decode_receipt},
    sql::{duckdb_relation_exists, duckdb_table_columns, usage_event_filter_column_sql},
    DuckDbUsageRepository, DuckDbUsageRepositoryInner, TieredUsageCatalogBackend,
};
use crate::usage_catalog::credits::{CreditRollup, CreditSegment};

mod closed;
pub(super) use closed::{generation as archive_generation, ClosedDays};

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
const OFFSET: i64 = 8 * HOUR;
const MAX_EVENTS: usize = 250_000;
const MAX_KEYS: usize = 10_000;

/// Daily accounting, grouped by the key actually charged. Charges are never
/// inferred from balances or multiplied again for nested retries.
#[derive(Debug, Clone, Serialize)]
pub struct KiroCreditDay {
    as_of_ms: i64,
    start_ms: i64,
    end_ms: i64,
    totals: Totals,
    hourly: [Totals; 24],
    keys: Vec<KeySpend>,
    archive: Coverage,
}

#[derive(Debug, Clone, Default, Serialize)]
struct Coverage {
    recovered_segments: usize,
    unavailable_segments: usize,
    incomplete_hours: [bool; 24],
    // No timestamp is synthesized for key rollups. Adding this bucket to
    // the 24 measured hours reconciles all the reported daily totals.
    unallocated: Totals,
}

#[derive(Debug, Clone, Default, Serialize)]
struct KeySpend {
    key_id: String,
    key_name: String,
    last_at_ms: i64,
    #[serde(flatten)]
    totals: Totals,
}

#[derive(Debug, Clone, Default, Serialize)]
struct Totals {
    requests: usize,
    reviews: usize,
    missing: usize,
    metered: usize,
    metered_reviews: usize,
    credits: f64,
    review_credits: f64,
    catalog_records: usize,
}

impl Totals {
    fn add_rollup(&mut self, item: &CreditRollup) {
        self.catalog_records += item.count;
        if item.reviews {
            self.reviews += item.count;
            self.review_credits += item.amount;
        } else {
            self.requests += item.count;
        }
        self.credits += item.amount;
        self.missing += item.missing;
        // Only actual per-event receipts increment metered counters.
    }

    fn add(&mut self, review: bool, credits: Option<f64>, missing: bool) {
        let amount = credits.unwrap_or_default();
        if review {
            self.reviews += 1;
            self.review_credits += amount;
        } else {
            self.requests += 1;
        }
        self.metered += usize::from(credits.is_some());
        self.metered_reviews += usize::from(review && credits.is_some());
        self.credits += amount;
        // Missing and incomplete receipts are observed records, not proven
        // charges.
        self.missing += usize::from(missing || credits.is_none());
    }
}

struct Accumulator {
    day: KiroCreditDay,
    by_key: HashMap<String, usize>,
    seen: HashSet<String>,
}

struct Charge {
    at: i64,
    id: String,
    key: String,
    name: String,
    endpoint: String,
    amount: Option<String>,
    missing: bool,
}

impl Accumulator {
    fn new(now: i64, days_ago: u8) -> anyhow::Result<Self> {
        ensure!(
            days_ago <= 6 && (7 * DAY..i64::MAX - 2 * DAY).contains(&now),
            "invalid credit window"
        );
        let start_ms = (now + OFFSET).div_euclid(DAY) * DAY - OFFSET - i64::from(days_ago) * DAY;
        Ok(Self {
            day: KiroCreditDay {
                start_ms,
                end_ms: start_ms + DAY,
                as_of_ms: now,
                totals: Totals::default(),
                hourly: Default::default(),
                keys: Vec::new(),
                archive: Coverage::default(),
            },
            by_key: HashMap::new(),
            seen: HashSet::new(),
        })
    }

    fn add(&mut self, charge: Charge) -> anyhow::Result<()> {
        let Charge {
            at,
            id,
            key,
            name,
            endpoint,
            amount,
            missing,
        } = charge;
        ensure!((self.day.start_ms..self.day.end_ms).contains(&at), "invalid credit date");
        ensure!(
            !id.is_empty() && id.len() <= 256 && key.len() <= 256 && name.len() <= 1024,
            "invalid credit dimensions"
        );
        if !self.seen.insert(id) {
            return Ok(());
        }
        ensure!(self.seen.len() <= MAX_EVENTS, "credit event limit exceeded");
        let review = endpoint == "/internal/kiro-review";
        let value = amount
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|v| v.is_finite() && *v >= 0.);
        let row = self.row(key)?;
        if at >= row.last_at_ms {
            row.key_name = name;
            row.last_at_ms = at;
        }
        row.totals.add(review, value, missing);
        self.day.hourly[((at - self.day.start_ms) / HOUR) as usize].add(review, value, missing);
        self.day.totals.add(review, value, missing);
        ensure!(self.day.totals.credits.is_finite(), "non-finite credit total");
        Ok(())
    }

    fn row(&mut self, key: String) -> anyhow::Result<&mut KeySpend> {
        let index = *self.by_key.entry(key.clone()).or_insert_with(|| {
            self.day.keys.push(KeySpend {
                key_id: key,
                ..KeySpend::default()
            });
            self.day.keys.len() - 1
        });
        ensure!(self.day.keys.len() <= MAX_KEYS, "credit key limit exceeded");
        Ok(&mut self.day.keys[index])
    }

    fn recover(&mut self, segment: Option<CreditSegment>) -> anyhow::Result<()> {
        let Some(segment) = segment.filter(|s| self.seen.is_disjoint(&s.ids)) else {
            self.day.archive.unavailable_segments += 1;
            return Ok(());
        };
        ensure!(self.seen.len() + segment.ids.len() <= MAX_EVENTS, "credit event limit exceeded");
        self.seen.extend(segment.ids);
        for charge in segment.charges {
            let row = self.row(charge.key.clone())?;
            row.last_at_ms = row.last_at_ms.max(charge.last_ms);
            row.totals.add_rollup(&charge);
            self.day.archive.unallocated.add_rollup(&charge);
            self.day.totals.add_rollup(&charge);
        }
        self.day.archive.recovered_segments += 1;
        ensure!(self.day.totals.credits.is_finite(), "non-finite credit total");
        Ok(())
    }

    fn read(&mut self, conn: &Connection) -> anyhow::Result<()> {
        let start = self.day.start_ms;
        let end = self.day.end_ms.min(self.day.as_of_ms.saturating_add(1));
        let columns = duckdb_table_columns(conn, "usage_events")?;
        let field = |name, default| usage_event_filter_column_sql(&columns, "e", name, default);
        // DuckDB materializes query results. Bound each page independently
        // of the number of archived requests. No bodies or diagnostics.
        const BATCH: usize = 4096;
        let sql = format!(
            "SELECT e.created_at_ms, e.event_id, e.key_id, e.key_name, COALESCE({}, ''), CAST({} \
             AS VARCHAR), COALESCE({}, TRUE), e.rowid FROM usage_events e WHERE \
             e.provider_type='kiro' AND e.created_at_ms>=?1 AND e.created_at_ms<?2 AND e.rowid>?3 \
             ORDER BY e.rowid LIMIT {BATCH}",
            field("endpoint", "NULL"),
            field("credit_usage", "NULL"),
            field("credit_usage_missing", "TRUE")
        );
        let mut stmt = conn.prepare(&sql)?;
        let mut cursor = -1i64;
        let mut scanned = 0;
        loop {
            let mut rows = stmt.query(params![start, end, cursor])?;
            let mut count = 0;
            while let Some(row) = rows.next()? {
                count += 1;
                scanned += 1;
                ensure!(scanned <= MAX_EVENTS, "credit scan limit exceeded");
                cursor = row.get(7)?;
                self.add(Charge {
                    at: row.get(0)?,
                    id: row.get(1)?,
                    key: row.get(2)?,
                    name: row.get(3)?,
                    endpoint: row.get(4)?,
                    amount: row.get(5)?,
                    missing: row.get(6)?,
                })?;
            }
            if count < BATCH {
                break;
            }
        }
        if duckdb_relation_exists(conn, "usage_receipts") {
            self.read_receipts(conn, start, end)?;
        }
        Ok(())
    }

    fn read_receipts(&mut self, conn: &Connection, start: i64, end: i64) -> anyhow::Result<()> {
        // Receipts can be in a different segment or day from the parent. Read
        // bounded batches, not a day of compressed blobs in one result set.
        let mut stmt = conn.prepare(
            "SELECT rowid, event_id, request_id, payload_gzip FROM usage_receipts WHERE \
             created_at_ms>=?1 AND created_at_ms<?2 AND rowid>?3 ORDER BY rowid LIMIT 64",
        )?;
        let mut cursor = -1i64;
        let mut scanned = 0;
        loop {
            let mut rows = stmt.query(params![start, end, cursor])?;
            let mut count = 0;
            while let Some(row) = rows.next()? {
                cursor = row.get(0)?;
                count += 1;
                scanned += 1;
                ensure!(scanned <= MAX_EVENTS, "credit receipt limit exceeded");
                let id: String = row.get(1)?;
                if self.seen.contains(&id) {
                    continue;
                }
                let owner: String = row.get(2)?;
                let payload: Vec<u8> = row.get(3)?;
                let event = decode_receipt(&id, &owner, &payload)?;
                if event.provider_type == ProviderType::Kiro {
                    self.add(Charge {
                        id,
                        at: event.created_at_ms,
                        key: event.key_id,
                        name: event.key_name,
                        endpoint: event.endpoint,
                        amount: event.credit_usage,
                        missing: event.credit_usage_missing,
                    })?;
                }
            }
            if count < 64 {
                break;
            }
        }
        Ok(())
    }
}

impl DuckDbUsageRepository {
    /// Blocking worker-only scan of metered Kiro costs for a single UTC+8 day.
    pub fn kiro_credit_day(&self, now_ms: i64, days_ago: u8) -> anyhow::Result<KiroCreditDay> {
        let mut acc = Accumulator::new(now_ms, days_ago)?;
        match self.inner.as_ref() {
            DuckDbUsageRepositoryInner::Single {
                state, ..
            } => {
                let path = state
                    .lock()
                    .ok()
                    .context("single usage store lock poisoned")?
                    .path
                    .clone();
                acc.read(&Self::open_read_only_conn(&path)?)?;
            },
            DuckDbUsageRepositoryInner::Tiered {
                state,
                catalog_backend,
                ..
            } => {
                let path = state
                    .lock()
                    .ok()
                    .context("tiered usage store lock poisoned")?
                    .active_path
                    .clone();
                acc.read(&Self::open_read_only_conn(&path)?)?;
                // Do not filter the catalog by provider or key. A receipt-only
                // segment has no matching top-level key or provider rollup.
                let query = UsageEventQuery {
                    review_routes: false,
                    harness: None,
                    key_id: None,
                    provider_type: None,
                    model: None,
                    account_name: None,
                    endpoint: None,
                    status_code: None,
                    status_kind: None,
                    source: UsageEventSource::Archive,
                    start_ms: Some(acc.day.start_ms),
                    end_ms: Some(acc.day.end_ms),
                    limit: 1,
                    offset: 0,
                };
                let segments = archived_segments_for_query(catalog_backend, &query)?;
                // Always account for late arrivals first. If any are in
                // the active file, deduplication needs the full ID set.
                let version = if days_ago != 0 && acc.seen.is_empty() {
                    closed::generation(&segments)
                } else {
                    None
                };
                {
                    let mut guard = state.lock().ok().context("tiered usage store lock poisoned")?;
                    if guard.active_path == path {
                        if let Some(day) = guard.credit_days.get(&acc.day, version) {
                            return Ok(day);
                        }
                    }
                }
                let mut missing = Vec::new();
                for segment in &segments {
                    match Self::open_read_only_conn(&segment.archive_path) {
                        Ok(conn) => acc.read(&conn)?,
                        // Keep transient I/O, permission and decoding errors
                        // explicit. Never consume both sides of a partial scan.
                        Err(_) if !segment.archive_path.try_exists()? => {
                            // Segment boundaries are inclusive extrema.
                            for (i, gap) in acc.day.archive.incomplete_hours.iter_mut().enumerate()
                            {
                                let lo = acc.day.start_ms + i as i64 * HOUR;
                                *gap |= segment.start_ms.is_none_or(|t| t < lo + HOUR)
                                    && segment.end_ms.is_none_or(|t| t >= lo);
                            }
                            missing.push(segment.archive_path.clone());
                        },
                        Err(err) => return Err(err),
                    }
                }
                // Detail takes priority over aggregate evidence, regardless
                // of catalog ordering. Only missing files reach Postgres.
                for path in missing {
                    let backup = match catalog_backend.as_ref() {
                        TieredUsageCatalogBackend::Postgres(pg) => pg.credit_segment(
                            &path,
                            acc.day.start_ms,
                            acc.day.end_ms.min(now_ms.saturating_add(1)),
                            MAX_EVENTS.saturating_sub(acc.seen.len()),
                            MAX_KEYS,
                        )?,
                        TieredUsageCatalogBackend::Test(_) => None,
                    };
                    acc.recover(backup)?;
                }
                if let Some(version) = version.filter(|v| Some(*v) == closed::generation(&segments)) {
                    acc.day.sort_keys();
                    let mut guard = state.lock().ok().context("tiered usage store lock poisoned")?;
                    if guard.active_path == path {
                        guard.credit_days.put(&acc.day, version);
                    }
                    return Ok(acc.day);
                }
            },
        }
        acc.day.sort_keys();
        Ok(acc.day)
    }
}

impl KiroCreditDay {
    fn sort_keys(&mut self) {
        self.keys.sort_by(|a, b| {
            b.totals
                .credits
                .total_cmp(&a.totals.credits)
                .then_with(|| a.key_id.cmp(&b.key_id))
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn charge_archive_totals_only_once_without_inventing_an_hour() -> anyhow::Result<()> {
        let mut acc = Accumulator::new(10 * DAY, 0)?;
        let at = acc.day.start_ms;
        acc.add(Charge {
            at,
            id: "one".into(),
            key: "k".into(),
            name: "Business".into(),
            endpoint: "/v1/messages".into(),
            amount: Some("2".into()),
            missing: false,
        })?;
        let file = |id: &str| CreditSegment {
            ids: [id.to_owned(), "three".into()].into(),
            charges: vec![
                CreditRollup {
                    key: "k".into(),
                    last_ms: at + 100,
                    reviews: false,
                    count: 1,
                    missing: 1,
                    amount: 1.5,
                },
                CreditRollup {
                    key: "r".into(),
                    last_ms: at + 120,
                    reviews: true,
                    count: 1,
                    missing: 0,
                    amount: 0.75,
                },
            ],
        };
        acc.recover(Some(file("one")))?;
        assert_eq!(acc.day.archive.unavailable_segments, 1);
        assert_eq!(acc.day.totals.credits, 2.);
        acc.recover(Some(file("two")))?;
        acc.recover(Some(file("two")))?;
        assert_eq!(acc.day.archive.recovered_segments, 1);
        assert_eq!(acc.day.archive.unavailable_segments, 2);
        assert_eq!(acc.day.totals.credits, 4.25);
        assert_eq!(acc.day.totals.metered, 1);
        assert_eq!(acc.day.totals.missing, 1);
        assert_eq!(acc.day.totals.catalog_records, 2);
        assert_eq!(acc.day.totals.review_credits, 0.75);
        assert_eq!(acc.day.archive.unallocated.credits, 2.25);
        assert_eq!(acc.day.hourly.iter().map(|h| h.credits).sum::<f64>(), 2.);
        assert_eq!(acc.day.keys[0].totals.credits, 3.5);
        assert_eq!(acc.day.keys[0].key_name, "Business");
        Ok(())
    }
}
