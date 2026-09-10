//! Process-wide opt-in and terminal failure latch for the optional solver.

use std::{sync::Arc, time::Duration};

use futures_util::StreamExt;
use once_cell::sync::Lazy;
use serde::Serialize;
use tokio::sync::Mutex;

use super::GrokResetError;

pub(super) static SERVICE: Lazy<Arc<ResetAvailability>> = Lazy::new(|| {
    Arc::new(ResetAvailability::new(
        crate::config::grok_reset_enabled(),
        crate::config::grok_clearance_solver_url(),
    ))
});

/// Availability of the optional Grok reset preparation service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GrokResetStatus {
    /// Explicit opt-in was not configured; no solver or reset requests are
    /// sent.
    Disabled,
    /// Enabled but the one-time health check has not completed.
    Unchecked,
    /// The service passed its health check and has not failed verification.
    Available,
    /// Configuration, health, or verification failed. Restart to check again.
    Unavailable,
}

impl GrokResetStatus {
    /// Whether reset preparation is currently permitted.
    pub fn is_available(self) -> bool {
        self == Self::Available
    }

    /// Sanitized explanation suitable for the operator console.
    pub fn message(self) -> &'static str {
        match self {
            Self::Disabled => "Grok reset is disabled",
            Self::Unchecked => "Grok verification service has not been checked",
            Self::Available => "Grok verification service is available",
            Self::Unavailable => {
                "Grok verification service is unavailable; automatic retries are stopped until the \
                 Cursor service restarts"
            },
        }
    }

    pub(super) fn error(self) -> GrokResetError {
        super::clearance::failure(self.message())
    }
}

/// Check once when enabled; subsequent reads never revive an unavailable
/// service.
pub async fn grok_reset_status() -> GrokResetStatus {
    SERVICE.status().await
}

pub(super) struct ResetAvailability {
    pub(super) endpoint: Option<String>,
    state: Mutex<GrokResetStatus>,
}

impl ResetAvailability {
    pub(super) fn new(enabled: bool, endpoint: Option<String>) -> Self {
        let state = if enabled { GrokResetStatus::Unchecked } else { GrokResetStatus::Disabled };
        Self {
            endpoint: endpoint.filter(|_| enabled),
            state: Mutex::new(state),
        }
    }

    pub(super) async fn status(&self) -> GrokResetStatus {
        // All accounts and request paths share one check, including failures.
        let mut state = self.state.lock().await;
        if *state == GrokResetStatus::Unchecked {
            *state = if self.probe().await.is_ok() {
                GrokResetStatus::Available
            } else {
                tracing::warn!(
                    "Grok verification health check failed; reset disabled until restart"
                );
                GrokResetStatus::Unavailable
            };
        }
        *state
    }

    pub(super) async fn require_available(&self) -> Result<(), GrokResetError> {
        let state = self.status().await;
        if state.is_available() { Ok(()) } else { Err(state.error()) }
    }

    pub(super) async fn fail(&self) {
        let mut state = self.state.lock().await;
        if *state == GrokResetStatus::Available {
            *state = GrokResetStatus::Unavailable;
            tracing::warn!("Grok browser verification failed; reset disabled until restart");
        }
    }

    async fn probe(&self) -> anyhow::Result<()> {
        let endpoint = self
            .endpoint
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("No solver"))?;
        let endpoint = url::Url::parse(endpoint.trim_end_matches('/'))?;
        anyhow::ensure!(matches!(endpoint.scheme(), "http" | "https"), "Invalid solver scheme");
        // FlareSolverr's /health is lightweight and does not launch a browser.
        // Resolve beside /v1 to preserve any configured reverse-proxy prefix.
        let health = endpoint.join("health")?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(3))
            .build()?;
        let response = client.get(health).send().await?.error_for_status()?;
        anyhow::ensure!(response.status().is_success(), "Unsuccessful solver health response");
        let mut bytes = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            anyhow::ensure!(
                bytes.len().saturating_add(chunk.len()) <= 4096,
                "Oversized health response"
            );
            bytes.extend_from_slice(&chunk);
        }
        let response: serde_json::Value = serde_json::from_slice(&bytes)?;
        anyhow::ensure!(
            response.get("status").and_then(|s| s.as_str()) == Some("ok"),
            "Invalid solver health response"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests;
