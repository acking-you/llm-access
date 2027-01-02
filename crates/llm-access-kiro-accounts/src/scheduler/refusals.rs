//! One dispatch owner per host. Publish holds before persistence and never hold
//! an admission lock across IO. The local index contains no prompts or tool
//! arguments. The private Usage record owns the content sample.
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, OnceLock},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{ensure, Context};
use parking_lot::Mutex;
use rusqlite::{params, Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const WINDOW_MS: i64 = 3_600_000;
const DAY_MS: i64 = 86_400_000;
const KEEP_MS: i64 = 7 * DAY_MS;
const MAX_ROWS: i64 = 8192;
const MAX_PAGE: i64 = 1000;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    Conversation,
    ExcessiveRefusals,
    ModelRestricted,
    ContentFilter,
}

impl Reason {
    /// Only a provider-confirmed excessive-refusals restriction warrants a day.
    pub const fn window_ms(self) -> i64 {
        match self {
            Self::ExcessiveRefusals => DAY_MS,
            Self::Conversation | Self::ModelRestricted | Self::ContentFilter => WINDOW_MS,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Sample {
    pub reason: Reason,
    pub account_name: String,
    pub model: String,
    pub key_name: Option<String>,
    pub usage_id: Option<String>,
    pub observed_at_ms: i64,
    pub until_ms: i64,
    pub scope: String,
    pub messages: usize,
    pub input_kind: String,
    pub tool_results: usize,
    pub tool_errors: usize,
    pub downstream_started: bool,
    pub fallback_eligible: bool,
    pub history_tag: Option<String>,
    /// Key-scoped, explicit conversation only. Never used to authorize a send.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_tag: Option<String>,
    /// Only the previously computed tool-catalog fingerprint, never its
    /// contents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_signature: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_count: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_images: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct History {
    pub owner: String,
    pub length: usize,
    pub digest: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct Hold {
    pub reason: Reason,
    pub until_ms: i64,
    pub usage_id: Option<String>,
    #[serde(skip)]
    expires: Instant,
}

impl Hold {
    pub fn remaining(&self) -> Duration {
        self.expires.saturating_duration_since(Instant::now())
    }
}

#[derive(Default, Debug)]
struct Active {
    accounts: HashMap<[u8; 32], Hold>,
    histories: HashMap<History, Hold>,
}

fn account_digest(id: &str) -> [u8; 32] {
    Sha256::digest(id.as_bytes()).into()
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

impl Active {
    fn insert(&mut self, identity: [u8; 32], history: Option<History>, sample: &Sample, now: i64) {
        let remaining = sample
            .until_ms
            .saturating_sub(now)
            .clamp(0, sample.reason.window_ms());
        if remaining == 0 {
            return;
        }
        let hold = Hold {
            expires: Instant::now() + Duration::from_millis(remaining as u64),
            until_ms: sample.until_ms,
            usage_id: sample.usage_id.clone(),
            reason: sample.reason,
        };
        self.accounts.retain(|_, h| !h.remaining().is_zero());
        self.histories.retain(|_, h| !h.remaining().is_zero());
        if self
            .accounts
            .get(&identity)
            .is_none_or(|old| old.until_ms < hold.until_ms)
        {
            self.accounts.insert(identity, hold.clone());
        }
        if let Some(history) = history {
            if self
                .histories
                .get(&history)
                .is_none_or(|old| old.until_ms < hold.until_ms)
            {
                self.histories.insert(history, hold);
            }
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Page {
    pub enabled: bool,
    pub active_accounts: usize,
    pub active_histories: usize,
    pub total: i64,
    pub samples: Vec<Sample>,
    pub window_ms: i64,
    /// Duration for an explicit excessive-refusals restriction.
    pub excessive_refusals_window_ms: i64,
    /// Unique identities whose effective hold is for excessive refusals.
    pub active_excessive_accounts: usize,
    pub as_of_ms: i64,
    pub storage_degraded: bool,
}

#[derive(Debug)]
pub struct Book {
    pub enabled: bool,
    active: Mutex<Active>,
    db: OnceLock<Arc<Mutex<Connection>>>,
    degraded: std::sync::atomic::AtomicBool,
}

impl Book {
    pub(super) fn new(enabled: bool) -> Self {
        Self {
            enabled,
            active: Default::default(),
            db: OnceLock::new(),
            degraded: false.into(),
        }
    }

    pub fn account(&self, id: &str) -> Option<Hold> {
        if !self.enabled {
            return None;
        }
        let key = account_digest(id);
        self.active
            .lock()
            .accounts
            .get(&key)
            .filter(|h| !h.remaining().is_zero())
            .cloned()
    }

    pub(super) fn shortest(&self) -> Option<Duration> {
        self.active
            .lock()
            .accounts
            .values()
            .map(Hold::remaining)
            .filter(|d| !d.is_zero())
            .min()
    }

    pub fn history(&self, history: &History) -> Option<Hold> {
        self.active
            .lock()
            .histories
            .get(history)
            .filter(|h| !h.remaining().is_zero())
            .cloned()
    }

    pub fn prefix_lengths(&self, owner: &str, max: usize) -> Vec<usize> {
        let mut lengths: Vec<_> = self
            .active
            .lock()
            .histories
            .iter()
            .filter_map(|(history, hold)| {
                (history.owner == owner && history.length < max && !hold.remaining().is_zero())
                    .then_some(history.length)
            })
            .collect();
        lengths.sort_unstable();
        lengths.dedup();
        lengths
    }

    /// Called once before dispatch and before the review socket is opened.
    pub async fn open(self: &Arc<Self>, root: PathBuf) -> anyhow::Result<()> {
        let path = root.join("kiro-refusals-v1.sqlite3");
        let (db, active) = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
            if !path.try_exists()? {
                let mut options = std::fs::OpenOptions::new();
                options.create_new(true).write(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.mode(0o600);
                }
                options.open(&path)?;
            }
            let metadata = path.symlink_metadata()?;
            ensure!(metadata.is_file(), "invalid refusal index");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                ensure!(
                    metadata.permissions().mode() & 0o077 == 0,
                    "refusal index must be private"
                );
            }
            let db = Connection::open_with_flags(
                path,
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
            )?;
            db.busy_timeout(Duration::from_millis(250))?;
            db.execute_batch(
                "PRAGMA trusted_schema=OFF;
                CREATE TABLE IF NOT EXISTS refusal_v1(
                  id INTEGER PRIMARY KEY, observed INTEGER NOT NULL, until_ms INTEGER NOT NULL,
                  identity BLOB NOT NULL, history TEXT, sample TEXT NOT NULL);
                CREATE INDEX IF NOT EXISTS refusal_time ON refusal_v1(observed);",
            )?;
            let now = now_ms();
            db.execute("DELETE FROM refusal_v1 WHERE observed < ?1", [now - KEEP_MS])?;
            // Older versions gave every reason one hour. Rebase only verified
            // excessive-refusal holds on their original observation, including
            // expired one-hour rows, before selecting the live set. Keep newer
            // deadlines, identity and historical links intact on every restart.
            db.execute(
                "UPDATE refusal_v1
                 SET until_ms=observed+?1, sample=json_set(sample,'$.until_ms',observed+?1)
                 WHERE observed>?2 AND observed<=?3 AND until_ms<observed+?1
                 AND json_valid(sample) AND json_extract(sample,'$.reason')='excessive_refusals'
                 AND json_extract(sample,'$.observed_at_ms')=observed
                 AND json_extract(sample,'$.until_ms')=until_ms",
                params![DAY_MS, now - DAY_MS, now],
            )?;
            let mut active = Active::default();
            {
                let mut stmt = db.prepare(
                    "SELECT identity,history,sample FROM refusal_v1 WHERE until_ms>?1 ORDER BY \
                     observed",
                )?;
                let mut rows = stmt.query([now])?;
                while let Some(row) = rows.next()? {
                    let identity: [u8; 32] = row.get(0)?;
                    let history = row
                        .get::<_, Option<String>>(1)?
                        .as_deref()
                        .map(serde_json::from_str)
                        .transpose()?;
                    let sample: Sample = serde_json::from_str(&row.get::<_, String>(2)?)?;
                    active.insert(identity, history, &sample, now);
                }
            }
            Ok((db, active))
        })
        .await??;
        self.db
            .set(Arc::new(Mutex::new(db)))
            .map_err(|_| anyhow::anyhow!("refusal index already initialized"))?;
        *self.active.lock() = active;
        Ok(())
    }

    /// The caller must have observed an authoritative, upstream refusal on a
    /// real send. A cache hit never calls this function or renews the window.
    pub async fn record(&self, identity: &str, history: Option<History>, sample: Sample) -> bool {
        if !self.enabled {
            return false;
        }
        let identity = account_digest(identity);
        self.active
            .lock()
            .insert(identity, history.clone(), &sample, now_ms());
        let Some(db) = self.db.get().cloned() else { return false };
        let saved = tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let mut db = db.lock();
            let tx = db.transaction()?;
            tx.execute(
                "INSERT INTO refusal_v1(observed,until_ms,identity,history,sample) VALUES \
                 (?1,?2,?3,?4,?5)",
                params![
                    sample.observed_at_ms,
                    sample.until_ms,
                    identity.as_slice(),
                    history.as_ref().map(serde_json::to_string).transpose()?,
                    serde_json::to_string(&sample)?
                ],
            )?;
            // Never truncate a live hold, including an in-flight race.
            tx.execute(
                "DELETE FROM refusal_v1 WHERE observed < ?1 OR (until_ms<=?2 AND id <=
                (SELECT id FROM refusal_v1 ORDER BY id DESC LIMIT 1 OFFSET ?3))",
                params![sample.observed_at_ms - KEEP_MS, sample.observed_at_ms, MAX_ROWS],
            )?;
            tx.commit()?;
            Ok(())
        })
        .await;
        if !matches!(saved, Ok(Ok(()))) {
            self.degraded
                .store(true, std::sync::atomic::Ordering::Relaxed);
            tracing::error!("failed to save Kiro refusal sample, in-memory hold remains active");
            return false;
        }
        true
    }

    pub async fn page(&self) -> anyhow::Result<Page> {
        let now = now_ms();
        let mut page = Page {
            enabled: self.enabled,
            active_accounts: 0,
            active_histories: 0,
            total: 0,
            samples: vec![],
            window_ms: WINDOW_MS,
            excessive_refusals_window_ms: DAY_MS,
            active_excessive_accounts: 0,
            as_of_ms: now,
            storage_degraded: self.degraded.load(std::sync::atomic::Ordering::Relaxed),
        };
        if self.enabled {
            let active = self.active.lock();
            for hold in active
                .accounts
                .values()
                .filter(|h| !h.remaining().is_zero())
            {
                page.active_accounts += 1;
                if hold.reason == Reason::ExcessiveRefusals {
                    page.active_excessive_accounts += 1;
                }
            }
            page.active_histories = active
                .histories
                .values()
                .filter(|h| !h.remaining().is_zero())
                .count();
        }
        let Some(db) = self.db.get().cloned() else { return Ok(page) };
        tokio::task::spawn_blocking(move || -> anyhow::Result<Page> {
            let db = db.lock();
            page.total = db.query_row(
                "SELECT COUNT(*) FROM refusal_v1 WHERE observed>=?1",
                [now - KEEP_MS],
                |row| row.get(0),
            )?;
            let mut stmt = db.prepare(
                "SELECT sample FROM refusal_v1 WHERE observed>=?1 ORDER BY observed DESC,id DESC \
                 LIMIT ?2",
            )?;
            let rows =
                stmt.query_map(params![now - KEEP_MS, MAX_PAGE], |row| row.get::<_, String>(0))?;
            for raw in rows {
                page.samples.push(serde_json::from_str(&raw?)?);
            }
            Ok(page)
        })
        .await
        .context("refusal reader stopped")?
    }
}
