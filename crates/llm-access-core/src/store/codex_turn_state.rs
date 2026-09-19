//! Policies for account-bound Codex turn-state collection and reusable proxy
//! groups.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

/// A named selection of existing proxy slots, resolved in the executing node's
/// scope.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ProxyGroup {
    /// Stable group identifier.
    pub id: String,
    /// Operator-facing name.
    pub name: String,
    /// Whether background consumers may use this group.
    pub enabled: bool,
    /// Ordered existing proxy IDs; connection credentials remain in proxy
    /// storage.
    pub proxy_config_ids: Vec<String>,
}

/// Collection strategy, independent of each API key's injection switch.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TurnStateRefreshMode {
    /// Maintain up to five tickets and replace the earliest-expiring first.
    #[default]
    Standby,
    /// Keep a usable active ticket until expiry or rejection.
    OnDemand,
}

/// Local envelope heuristic; it is not a verified subscription or quality
/// signal.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TurnStateAccountMode {
    /// Read the selected account's plan hint, otherwise use the personal
    /// baseline.
    #[default]
    Auto,
    /// Apply the personal baseline.
    Personal,
    /// Apply the Team/Business baseline.
    Team,
}

/// Admission when an enabled key has no usable collected ticket.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TurnStateFallback {
    /// Preserve normal routing and account-ownership checks without injection.
    #[default]
    Passthrough,
    /// Reject before dispatch; collection remains exclusively in the
    /// background.
    Strict,
}

/// Egress used by requests that inject a collected ticket.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TurnStateEgressMode {
    /// Reuse the ticket's collection proxy.
    #[default]
    State,
    /// Keep the account's ordinary proxy binding.
    Account,
    /// Use the explicitly selected existing proxy slot.
    Fixed,
    /// Select a different available member of the collection proxy group.
    Random,
}

/// Global collector settings. Full ticket values are never persisted here.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct CodexTurnStateConfig {
    /// Enable background collection; existing tickets remain available for
    /// injection.
    pub collection_enabled: bool,
    /// Model used only by account-scoped background probes.
    pub collection_model: String,
    /// Active/standby maintenance strategy.
    pub refresh_mode: TurnStateRefreshMode,
    /// Proxy group used for collection; absent means the account's existing
    /// egress.
    pub proxy_group_id: Option<String>,
    /// Selected account plan rule.
    pub account_mode: TurnStateAccountMode,
    /// Expected personal ciphertext block count.
    pub baseline_blocks: u32,
    /// Expected Team/Business ciphertext block count.
    pub team_blocks: u32,
    /// Assumed lifetime from the upstream-issued timestamp, in seconds.
    pub state_ttl_seconds: u64,
    /// Promote a newer standby this many seconds before assumed expiry.
    pub refresh_before_seconds: u64,
    /// Deadline for one complete probe response, in seconds.
    pub probe_timeout_seconds: u64,
    /// Minimum interval between probe rounds, in seconds.
    pub probe_cooldown_seconds: u64,
    /// Maximum candidate egresses attempted in one round.
    pub max_probes_per_round: u32,
    /// Check cadence on the API's shared background workers, in seconds.
    pub check_interval_seconds: u64,
    /// Forget inactive account partitions after this interval, in seconds.
    pub idle_lifetime_seconds: u64,
    /// Bound the number of in-memory account partitions.
    pub max_sessions: u32,
    /// Behavior before dispatch when no ticket is available.
    pub state_fallback: TurnStateFallback,
    /// Egress policy for injected requests.
    pub egress_mode: TurnStateEgressMode,
    /// Existing proxy slot used by fixed egress.
    pub egress_proxy_config_id: Option<String>,
}

impl Default for CodexTurnStateConfig {
    fn default() -> Self {
        Self {
            collection_enabled: true,
            collection_model: "gpt-6-astra".into(),
            refresh_mode: TurnStateRefreshMode::Standby,
            proxy_group_id: None,
            account_mode: TurnStateAccountMode::Auto,
            baseline_blocks: 10,
            team_blocks: 12,
            state_ttl_seconds: 3600,
            refresh_before_seconds: 1200,
            probe_timeout_seconds: 20,
            probe_cooldown_seconds: 180,
            max_probes_per_round: 6,
            check_interval_seconds: 30,
            idle_lifetime_seconds: 1800,
            max_sessions: 4096,
            state_fallback: TurnStateFallback::Passthrough,
            egress_mode: TurnStateEgressMode::State,
            egress_proxy_config_id: None,
        }
    }
}

impl CodexTurnStateConfig {
    /// Reject invalid collection budgets and unresolved group references.
    pub fn validate(&self, groups: &[ProxyGroup]) -> Result<(), String> {
        if self.collection_model.trim().is_empty() || self.collection_model.len() > 128 {
            return Err("collection_model must contain 1..=128 bytes".into());
        }
        for (name, value, low, high) in [
            ("baseline_blocks", u64::from(self.baseline_blocks), 1, 32),
            ("team_blocks", u64::from(self.team_blocks), 1, 32),
            ("state_ttl_seconds", self.state_ttl_seconds, 120, 3600),
            ("refresh_before_seconds", self.refresh_before_seconds, 30, 3599),
            ("probe_timeout_seconds", self.probe_timeout_seconds, 1, 60),
            ("probe_cooldown_seconds", self.probe_cooldown_seconds, 30, 3600),
            ("max_probes_per_round", u64::from(self.max_probes_per_round), 1, 20),
            ("check_interval_seconds", self.check_interval_seconds, 5, 3600),
            ("idle_lifetime_seconds", self.idle_lifetime_seconds, 60, 86400),
            ("max_sessions", u64::from(self.max_sessions), 1, 16384),
        ] {
            if !(low..=high).contains(&value) {
                return Err(format!("codex_turn_state.{name} must be {low}..={high}"));
            }
        }
        if self.refresh_before_seconds >= self.state_ttl_seconds {
            return Err("refresh_before_seconds must be shorter than state_ttl_seconds".into());
        }
        if let Some(id) = &self.proxy_group_id {
            if !groups.iter().any(|group| &group.id == id) {
                return Err("turn-state collection proxy group does not exist".into());
            }
        }
        if self.egress_mode == TurnStateEgressMode::Fixed
            && self
                .egress_proxy_config_id
                .as_ref()
                .is_none_or(|id| id.trim().is_empty())
        {
            return Err("fixed turn-state egress requires a proxy slot".into());
        }
        if self.egress_mode == TurnStateEgressMode::Random && self.proxy_group_id.is_none() {
            return Err("random turn-state egress requires a proxy group".into());
        }
        validate_proxy_groups(groups)
    }
}

/// Validate group identities and bounded, duplicate-free memberships.
pub fn validate_proxy_groups(groups: &[ProxyGroup]) -> Result<(), String> {
    if groups.len() > 128 {
        return Err("at most 128 proxy groups are allowed".into());
    }
    let mut ids = HashSet::new();
    for group in groups {
        if group.id.is_empty()
            || group.id.len() > 128
            || !group
                .id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
            || !ids.insert(&group.id)
        {
            return Err("proxy group IDs must be unique ASCII letters, digits, '-' or '_'".into());
        }
        if group.name.trim().is_empty() || group.name.len() > 256 {
            return Err("proxy group names must contain 1..=256 bytes".into());
        }
        let members: HashSet<_> = group.proxy_config_ids.iter().collect();
        if group.proxy_config_ids.is_empty()
            || group.proxy_config_ids.len() > 1024
            || members.len() != group.proxy_config_ids.len()
            || members
                .iter()
                .any(|id| id.trim().is_empty() || id.len() > 256)
        {
            return Err("proxy groups require 1..=1024 distinct proxy slot IDs".into());
        }
    }
    Ok(())
}
