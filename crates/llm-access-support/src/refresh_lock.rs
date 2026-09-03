//! Process-local coordination for provider credential refreshes.

use std::{
    collections::HashMap,
    sync::{Arc, LazyLock, Mutex},
};

type RefreshLock = Arc<tokio::sync::Mutex<()>>;

static REFRESH_LOCKS: LazyLock<Mutex<HashMap<(String, String), RefreshLock>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Return the process-wide refresh lock for one provider account.
///
/// Request-local provider adapters share this registry so rotating refresh
/// tokens cannot be consumed concurrently by two requests in the same process.
pub fn account_refresh_lock(
    provider: &str,
    account_name: &str,
) -> anyhow::Result<Arc<tokio::sync::Mutex<()>>> {
    let mut locks = REFRESH_LOCKS
        .lock()
        .map_err(|_| anyhow::anyhow!("provider refresh lock registry poisoned"))?;
    Ok(locks
        .entry((provider.to_string(), account_name.to_string()))
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::account_refresh_lock;

    #[test]
    fn shares_only_matching_provider_accounts() {
        let first = account_refresh_lock("cursor", "account-a").expect("first lock");
        let same = account_refresh_lock("cursor", "account-a").expect("shared lock");
        let other_provider =
            account_refresh_lock("codex", "account-a").expect("other provider lock");
        let other_account =
            account_refresh_lock("cursor", "account-b").expect("other account lock");

        assert!(Arc::ptr_eq(&first, &same));
        assert!(!Arc::ptr_eq(&first, &other_provider));
        assert!(!Arc::ptr_eq(&first, &other_account));
    }
}
