//! Operator status snapshot and process memory.

use std::path::Path;

use serde::Serialize;

use crate::AppState;

/// JSON body for `GET /status`.
#[derive(Debug, Clone, Serialize)]
pub struct StatusSnapshot {
    /// Upstream protocol label.
    pub protocol: &'static str,
    /// Cursor live-run / recent-request gauges.
    pub live: LiveStatus,
    /// Limiter gauges.
    pub limiter: LimiterStatus,
    /// This process memory.
    pub memory: MemoryStatus,
    /// Usage journal gauges.
    pub journal: JournalStatus,
    /// Official Cursor dashboard usage header, when known.
    pub account_usage: String,
}

/// Live Connect/Run gauges from the Cursor monitor.
#[derive(Debug, Clone, Serialize)]
pub struct LiveStatus {
    /// In-flight HTTP turns.
    pub active_requests: u64,
    /// Retained completed turns.
    pub recent_requests: u64,
    /// Distinct sessions currently tracked by the monitor.
    pub sessions: u64,
}

/// RPM / concurrency gauges.
#[derive(Debug, Clone, Serialize)]
pub struct LimiterStatus {
    /// Configured RPM.
    pub rpm_limit: u64,
    /// Configured prompt cap.
    pub prompt_max_concurrency: u64,
    /// Current in-flight prompts.
    pub prompt_in_flight: u64,
}

/// Process/cgroup memory.
#[derive(Debug, Clone, Serialize)]
pub struct MemoryStatus {
    /// Process RSS.
    pub rss_bytes: Option<u64>,
    /// cgroup current.
    pub cgroup_current_bytes: Option<u64>,
}

/// Journal writer gauges.
#[derive(Debug, Clone, Serialize)]
pub struct JournalStatus {
    /// Whether journal writes are enabled.
    pub enabled: bool,
    /// Active file path.
    pub active_path: Option<String>,
    /// Accumulated write failures.
    pub write_failures: u64,
}

/// Snapshot `/status` from live state.
pub fn snapshot(state: &AppState) -> StatusSnapshot {
    let runtime = state.runtime.try_read().ok();
    let rpm_limit = runtime.as_ref().map(|runtime| runtime.rpm).unwrap_or(30);
    let prompt_max = runtime
        .as_ref()
        .map(|runtime| runtime.prompt_max_concurrency)
        .unwrap_or(1);
    let monitor = state.monitor.snapshot();
    StatusSnapshot {
        protocol: "cursor-agent-run",
        live: LiveStatus {
            active_requests: monitor.active.len() as u64,
            recent_requests: monitor.recent.len() as u64,
            sessions: monitor.sessions.len() as u64,
        },
        limiter: LimiterStatus {
            rpm_limit,
            prompt_max_concurrency: prompt_max,
            prompt_in_flight: state.limiter.prompt_in_flight("cursor"),
        },
        memory: read_memory_status(),
        journal: state.journal.status(),
        account_usage: monitor.account_usage.header_line(),
    }
}

fn read_memory_status() -> MemoryStatus {
    let mut status = MemoryStatus {
        rss_bytes: None,
        cgroup_current_bytes: None,
    };
    if let Ok(text) = std::fs::read_to_string("/proc/self/status") {
        for line in text.lines() {
            if let Some(bytes) = parse_kib_line(line, "VmRSS:") {
                status.rss_bytes = Some(bytes);
            }
        }
    }
    if let Some(dir) = cgroup_dir(Path::new("/proc/self"), Path::new("/sys/fs/cgroup")) {
        status.cgroup_current_bytes = std::fs::read_to_string(dir.join("memory.current"))
            .ok()
            .and_then(|raw| raw.trim().parse().ok());
    }
    status
}

fn parse_kib_line(line: &str, prefix: &str) -> Option<u64> {
    let rest = line.strip_prefix(prefix)?.trim();
    let kib = rest.split_whitespace().next()?.parse::<u64>().ok()?;
    kib.checked_mul(1024)
}

fn cgroup_dir(proc_dir: &Path, cgroup_root: &Path) -> Option<std::path::PathBuf> {
    let raw = std::fs::read_to_string(proc_dir.join("cgroup")).ok()?;
    let relative = raw.lines().find_map(|line| {
        let mut parts = line.splitn(3, ':');
        let hierarchy = parts.next()?;
        let controllers = parts.next()?;
        let path = parts.next()?;
        (hierarchy == "0" && controllers.is_empty()).then_some(path)
    })?;
    let relative = relative.strip_prefix('/').unwrap_or(relative);
    Some(cgroup_root.join(relative))
}
