//! Disposable runtime-state paths used by protocol diagnostics and live-run
//! recovery. Credentials and policy are never read from local files.

use std::path::{Path, PathBuf};

/// Public app directory name below the platform state root.
pub const APP_DIR: &str = "llm-access-cursor";
const STATE_DIR_ENV: &str = "LLM_ACCESS_CURSOR_STATE_DIR";

/// Resolve the process-local state directory.
pub fn state_dir() -> PathBuf {
    if let Some(override_dir) = std::env::var_os(STATE_DIR_ENV).filter(|value| !value.is_empty()) {
        return PathBuf::from(override_dir);
    }
    if cfg!(windows) {
        let base = std::env::var("LOCALAPPDATA").unwrap_or_else(|_| {
            let profile = std::env::var("USERPROFILE").unwrap_or_else(|_| "/".into());
            format!("{profile}/AppData/Local")
        });
        return Path::new(&base).join(APP_DIR);
    }

    let base = std::env::var("XDG_STATE_HOME").unwrap_or_else(|_| {
        let home = std::env::var("HOME").unwrap_or_else(|_| "/".into());
        format!("{home}/.local/state")
    });
    Path::new(&base).join(APP_DIR)
}

/// Structured protocol log path.
pub fn log_file() -> PathBuf {
    state_dir().join("proxy.log")
}
