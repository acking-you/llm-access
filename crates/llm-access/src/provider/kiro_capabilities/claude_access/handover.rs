//! Optional, host-local handover of Kiro request starts during a rolling
//! upgrade. A drained predecessor supplies aggregate counts per routing
//! identity. The starts have no precise timestamp, so hold each for a whole
//! window from restoration. They affect admission only, never usage or credit.

use std::{
    collections::{HashMap, HashSet},
    io::Read,
    path::Path,
    time::{Duration, Instant},
};

use anyhow::{ensure, Context};
use llm_access_core::store::AdminKiroAccountStore;
use serde::Deserialize;

use super::{identity, identity_digest, kiro_rpm_scope, ProviderState, RpmLimiter};
use crate::provider::util::now_millis;

const NAME: &str = "llm-access-kiro-rpm";
const MAX_BYTES: u64 = 128 * 1024;
const WINDOW_MS: i64 = 60_000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Handover {
    version: u8,
    captured_at_ms: i64,
    // An array lets us reject duplicate identities rather than silently
    // keeping a smaller value from the last JSON member.
    starts: Vec<(String, u64)>,
}

fn read(path: &Path, now: i64) -> anyhow::Result<Option<Handover>> {
    let meta = match path.symlink_metadata() {
        Ok(value) => value,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    ensure!(meta.is_file() && meta.len() <= MAX_BYTES, "invalid Kiro RPM handover file");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(meta.permissions().mode() & 0o077 == 0, "Kiro RPM handover must be private");
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)?;
    ensure!(bytes.len() as u64 <= MAX_BYTES, "Kiro RPM handover exceeds limit");
    let data: Handover = serde_json::from_slice(&bytes)
        .map_err(|_| anyhow::anyhow!("malformed Kiro RPM handover"))?;
    ensure!(
        data.version == 1 && data.captured_at_ms > 0 && data.captured_at_ms <= now,
        "invalid Kiro RPM handover header"
    );
    if now - data.captured_at_ms >= WINDOW_MS {
        return Ok(None);
    }
    ensure!(data.starts.len() <= 1024, "too many Kiro RPM handover scopes");
    Ok(Some(data))
}

fn reserve<'a>(
    limiter: &RpmLimiter,
    data: Handover,
    identities: impl Iterator<Item = &'a str>,
) -> anyhow::Result<usize> {
    let index: HashMap<_, _> = identities.map(|id| (identity_digest(id), id)).collect();
    let mut seen = HashSet::new();
    let mut holds = Vec::new();
    for (digest, n) in data.starts {
        let id = index
            .get(&digest)
            .context("Kiro RPM handover identity changed")?;
        ensure!(
            seen.insert(digest) && n > 0 && n <= 4096 - holds.len() as u64,
            "invalid Kiro RPM handover count"
        );
        let scope = kiro_rpm_scope(id);
        for _ in 0..n {
            holds.push(
                limiter
                    .try_reserve(&scope, u64::MAX, Instant::now())
                    .map_err(|_| anyhow::anyhow!("Kiro RPM handover exceeds account limit"))?,
            );
        }
    }
    // Errors above drop the entire uncommitted batch. Admission, reviews
    // and retries all use the very same limiter after we publish it.
    let total = holds.len();
    for hold in holds {
        hold.commit();
    }
    Ok(total)
}

/// Called before opening any provider traffic, including review sockets.
pub(crate) async fn restore(
    provider: &ProviderState,
    accounts: &dyn AdminKiroAccountStore,
) -> anyhow::Result<()> {
    let Some(dir) = std::env::var_os("CREDENTIALS_DIRECTORY") else { return Ok(()) };
    let path = Path::new(&dir).join(NAME);
    ensure!(path.is_absolute(), "service credentials directory must be absolute");
    let Some(data) = tokio::task::spawn_blocking(move || read(&path, now_millis())).await?? else {
        return Ok(());
    };
    let identities = data.starts.len();
    let list = tokio::time::timeout(Duration::from_secs(10), accounts.list_admin_kiro_accounts())
        .await??;
    let starts = reserve(&provider.rpm_limiter, data, list.iter().map(identity))?;
    tracing::info!(identities, starts, "restored Kiro rolling RPM window");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn transfer(entries: &[(&str, u64)]) -> Handover {
        Handover {
            version: 1,
            captured_at_ms: 1,
            starts: entries
                .iter()
                .map(|(k, n)| (identity_digest(k), *n))
                .collect(),
        }
    }

    #[test]
    fn startup_uses_shared_window_for_review_retry_and_aliases_then_expires() -> anyhow::Result<()>
    {
        let limiter = RpmLimiter::with_scope_ceiling("kiro:", 10);
        let copy = limiter.clone();
        let before = Instant::now();
        let restored =
            reserve(&limiter, transfer(&[("a", 8), ("b", 10)]), ["a", "b", "a"].into_iter())?;
        assert_eq!(restored, 18);
        let after = Instant::now();
        let loads =
            copy.load_snapshots("kiro:", [("a", 10), ("a", 10), ("b", 10), ("c", 10)], after);
        assert_eq!(loads.iter().map(|r| r.started).collect::<Vec<_>>(), [8, 8, 10, 0]);
        assert!(loads.iter().all(|r| r.pending == 0));
        assert!(copy.try_reserve("kiro:b", 100, after).is_err());
        let call = limiter.try_reserve("kiro:a", 10, after).expect("call");
        let retry = copy.try_reserve("kiro:a", 100, after).expect("retry");
        assert!(limiter.try_reserve("kiro:a", 10, after).is_err());
        drop(call);
        drop(retry);
        assert_eq!(
            limiter
                .snapshot("kiro:a", 10, before + Duration::from_secs(59))
                .observed,
            8
        );
        assert_eq!(
            copy.snapshot("kiro:a", 10, after + Duration::from_secs(60))
                .observed,
            0
        );
        assert_eq!(copy.snapshot("other:b", 10, after).observed, 0);
        Ok(())
    }

    #[test]
    fn rejects_unknown_duplicate_and_oversize_without_partial_charges() {
        for items in [
            vec![("a", 2), ("stale", 1)],
            vec![("a", 9), ("a", 1)],
            vec![("a", 11)],
            vec![("a", 0)],
            vec![("a", u64::MAX)],
        ] {
            let limiter = RpmLimiter::with_scope_ceiling("kiro:", 10);
            assert!(reserve(&limiter, transfer(&items), ["a"].into_iter()).is_err());
            assert_eq!(limiter.snapshot("kiro:a", 10, Instant::now()).observed, 0);
        }
    }

    #[cfg(unix)]
    #[test]
    fn private_handover_has_a_strict_size_and_freshness_bound() -> anyhow::Result<()> {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let root = tempfile::tempdir()?;
        let path = root.path().join(NAME);
        assert!(read(&path, 60_000)?.is_none());
        let mut value =
            serde_json::json!({"version":1,"captured_at_ms":1,"starts":[[identity_digest("a"),2]]});
        std::fs::write(&path, value.to_string())?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
        assert!(read(&path, 60_000)?.is_some());
        assert!(read(&path, 60_001)?.is_none());
        assert!(read(&path, 0).is_err());
        symlink(&path, root.path().join("alias"))?;
        assert!(read(&root.path().join("alias"), 1).is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644))?;
        assert!(read(&path, 1).is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
        value["unexpected"] = true.into();
        std::fs::write(&path, value.to_string())?;
        assert!(read(&path, 1).is_err());
        std::fs::write(&path, vec![0; MAX_BYTES as usize + 1])?;
        assert!(read(&path, 1).is_err());
        Ok(())
    }
}
