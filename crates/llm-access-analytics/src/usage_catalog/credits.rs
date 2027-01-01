//! Recovery for unavailable immutable files. Only a whole segment with
//! complete locators and a uniquely classified spend per key can be used.
//! The normal read path never consults this projection.

use std::{collections::HashSet, path::Path};

use anyhow::Context;
use postgres::IsolationLevel;

use super::PostgresUsageCatalog;

pub(crate) struct CreditSegment {
    pub ids: HashSet<String>,
    pub charges: Vec<CreditRollup>,
}

pub(crate) struct CreditRollup {
    pub key: String,
    pub last_ms: i64,
    pub reviews: bool,
    pub count: usize,
    pub missing: usize,
    pub amount: f64,
}

impl PostgresUsageCatalog {
    pub(crate) fn credit_segment(
        &self,
        path: &Path,
        start: i64,
        end: i64,
        max_events: usize,
        max_keys: usize,
    ) -> anyhow::Result<Option<CreditSegment>> {
        let path = path.to_str().context("invalid usage archive path")?;
        self.with_client("missing credit archive", |client| {
            load_segment(client, path, start, end, max_events, max_keys)
        })
    }
}

fn load_segment(
    client: &mut postgres::Client,
    path: &str,
    start: i64,
    end: i64,
    max_events: usize,
    max_keys: usize,
) -> anyhow::Result<Option<CreditSegment>> {
    let mut tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()?;
    let Some(info) = tx.query_opt(
        "SELECT segment_id, row_count FROM llm_usage_segments
                 WHERE archive_path=$1 AND state='archived'
                 AND start_ms >= $2 AND end_ms < $3 AND start_ms <= end_ms",
        &[&path, &start, &end],
    )?
    else {
        return Ok(None);
    };
    let id: String = info.try_get(0)?;
    let count = usize::try_from(info.try_get::<_, i64>(1)?)?;
    if count == 0 || count > max_events {
        return Ok(None);
    }

    // Locators also include linked receipts. Their charges are not
    // in the key rollups, so an extra locator disqualifies the file.
    let rows = tx.query(
        "SELECT left(event_id,257) FROM llm_usage_segment_events
                 WHERE segment_id=$1 LIMIT $2",
        &[&id, &i64::try_from(count + 1)?],
    )?;
    if rows.len() != count {
        return Ok(None);
    }
    let mut ids = HashSet::with_capacity(count);
    for row in rows {
        let event: String = row.try_get(0)?;
        if event.is_empty() || event.len() > 256 || !ids.insert(event) {
            return Ok(None);
        }
    }

    let rows = tx.query(
        "WITH endpoints AS (
                    SELECT key_id, SUM(row_count)::bigint AS account_events,
                      SUM(CASE WHEN field_value='/internal/kiro-review'
                          THEN row_count ELSE 0 END)::bigint AS reviews
                    FROM llm_usage_segment_field_rollups
                    WHERE segment_id=$1 AND provider_type='kiro' AND field_name='endpoint'
                    GROUP BY key_id)
                 SELECT left(k.key_id,257), k.provider_type='kiro', k.row_count,
                    CASE WHEN length(k.credit_total::text)<=128 THEN k.credit_total::text
                         ELSE '' END, k.credit_missing_events,
                    k.first_used_at_ms, k.last_used_at_ms, e.account_events, e.reviews
                 FROM llm_usage_segment_key_rollups k LEFT JOIN endpoints e ON e.key_id=k.key_id
                 WHERE k.segment_id=$1 LIMIT $2",
        &[&id, &i64::try_from(max_keys + 1)?],
    )?;
    if rows.len() > max_keys {
        return Ok(None);
    }
    let mut unassigned = count;
    let mut charges = Vec::new();
    for row in rows {
        let n = usize::try_from(row.try_get::<_, i64>(2)?)?;
        if n == 0 || n > unassigned {
            return Ok(None);
        }
        unassigned -= n;
        if !row.try_get::<_, bool>(1)? {
            continue;
        }
        let key: String = row.try_get(0)?;
        let amount = row.try_get::<_, String>(3)?.parse::<f64>()?;
        let missing = usize::try_from(row.try_get::<_, i64>(4)?)?;
        let (Some(first), Some(last), Some(classified), Some(reviews)) = (
            row.try_get::<_, Option<i64>>(5)?,
            row.try_get::<_, Option<i64>>(6)?,
            row.try_get::<_, Option<i64>>(7)?,
            row.try_get::<_, Option<i64>>(8)?,
        ) else {
            return Ok(None);
        };
        // There is no per-endpoint amount. Never split a mixed key
        // by request counts, and never use a partial day.
        if key.len() > 256
            || !amount.is_finite()
            || amount < 0.0
            || missing > n
            || first < start
            || last >= end
            || first > last
            || usize::try_from(classified)? != n
            || (reviews != 0 && reviews != classified)
        {
            return Ok(None);
        }
        charges.push(CreditRollup {
            key,
            last_ms: last,
            reviews: reviews > 0,
            count: n,
            missing,
            amount,
        });
    }
    tx.commit()?;
    Ok((unassigned == 0).then_some(CreditSegment {
        ids,
        charges,
    }))
}

#[cfg(test)]
mod tests {
    use postgres::{Client, NoTls};

    use super::load_segment;

    #[test]
    fn only_complete_pure_key_archive_rollups_can_replace_a_missing_file() -> anyhow::Result<()> {
        let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
            eprintln!("skipping archive catalog test without isolated TEST_POSTGRES_URL");
            return Ok(());
        };
        let mut client = Client::connect(&url, NoTls)?;
        // Session-local objects only. Never alter existing usage tables.
        client.batch_execute(
            "
            SET search_path=pg_temp;
            CREATE TEMP TABLE llm_usage_segments (segment_id text, archive_path text, state text, \
             start_ms bigint, end_ms bigint, row_count bigint);
            CREATE TEMP TABLE llm_usage_segment_events (segment_id text, event_id text);
            CREATE TEMP TABLE llm_usage_segment_key_rollups (segment_id text,key_id \
             text,provider_type text,row_count bigint,credit_total text,credit_missing_events \
             bigint,first_used_at_ms bigint,last_used_at_ms bigint);
            CREATE TEMP TABLE llm_usage_segment_field_rollups (segment_id text,key_id \
             text,provider_type text,field_name text,field_value text,row_count bigint);
            INSERT INTO llm_usage_segments VALUES ('a','test','archived',100,150,4);
            INSERT INTO llm_usage_segment_events SELECT 'a', 'event-'||n::text FROM \
             generate_series(1,4) n;
            INSERT INTO llm_usage_segment_key_rollups VALUES
             \
             ('a','business','kiro',2,'1.75',1,100,120),('a','review','kiro',1,'0.25',0,125,125),\
             ('a','business','cursor',1,'99',0,150,150);
            INSERT INTO llm_usage_segment_field_rollups VALUES
             ('a','business','kiro','endpoint','/v1/messages',2),
             ('a','review','kiro','endpoint','/internal/kiro-review',1),
             ('a','','','endpoint','/v1/messages',3);
        ",
        )?;
        let get = |client: &mut Client| load_segment(client, "test", 100, 151, 10, 6);
        let summary = get(&mut client)?.expect("complete aggregate");
        assert_eq!(summary.ids.len(), 4);
        assert_eq!(summary.charges.len(), 2);
        assert_eq!(summary.charges.iter().map(|row| row.amount).sum::<f64>(), 2.);
        assert_eq!(
            summary
                .charges
                .iter()
                .find(|r| r.reviews)
                .expect("review key")
                .key,
            "review"
        );
        assert!(load_segment(&mut client, "test", 100, 150, 10, 6)?.is_none());
        assert!(load_segment(&mut client, "test", 101, 151, 10, 6)?.is_none());
        assert!(load_segment(&mut client, "test", 100, 151, 3, 6)?.is_none());
        assert!(load_segment(&mut client, "test", 100, 151, 10, 1)?.is_none());
        client.batch_execute("INSERT INTO llm_usage_segment_events VALUES ('a','receipt')")?;
        assert!(get(&mut client)?.is_none());
        client.batch_execute(
            "DELETE FROM llm_usage_segment_events WHERE event_id='receipt';
            UPDATE llm_usage_segment_field_rollups SET row_count=1 WHERE key_id='business'",
        )?;
        assert!(get(&mut client)?.is_none());
        client.batch_execute(
            "INSERT INTO llm_usage_segment_field_rollups VALUES
            ('a','business','kiro','endpoint','/internal/kiro-review',1)",
        )?;
        assert!(get(&mut client)?.is_none());
        Ok(())
    }
}
