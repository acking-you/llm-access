//! Pluggable persistence for the Cursor multi-account pool.

use std::sync::{Arc, OnceLock};

use super::auth::StoredCursorAccounts;

/// Durable account-pool backend. The default is the on-disk JSON registry;
/// llm-access installs a Postgres-backed implementation at process start.
pub trait CursorAccountRegistry: Send + Sync {
    /// Load the full pool, or `None` when no registry has been written yet.
    fn load(&self) -> anyhow::Result<Option<StoredCursorAccounts>>;
    /// Atomically replace the pool.
    fn save(&self, stored: &StoredCursorAccounts) -> anyhow::Result<()>;
}

static OVERRIDE: OnceLock<Arc<dyn CursorAccountRegistry>> = OnceLock::new();

/// Install the process-wide account registry. Subsequent calls are ignored.
pub fn install_cursor_account_registry(store: Arc<dyn CursorAccountRegistry>) {
    let _ = OVERRIDE.set(store);
}

pub(crate) fn override_registry() -> Option<Arc<dyn CursorAccountRegistry>> {
    OVERRIDE.get().cloned()
}
