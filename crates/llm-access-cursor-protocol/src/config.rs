//! Environment-backed protocol settings for the Cursor and Grok adapters.
//!
//! Key, group, account, quota, and proxy policy belong to llm-access' shared
//! control plane. This module therefore contains only wire-level knobs needed
//! to speak the two upstream protocols; it deliberately has no writable config
//! file or account-routing state.

const DEFAULT_GROK_BASE_URL: &str = "https://cli-chat-proxy.grok.com/v1";
// xai-org/grok-build 2bdd1d6a: crates/codegen/xai-grok-version/Cargo.toml.
const DEFAULT_GROK_CLIENT_VERSION: &str = "1.0.45";
const DEFAULT_CURSOR_BASE_URL: &str = "https://agentn.api5.cursor.sh";
const DEFAULT_CURSOR_AUTH_BASE_URL: &str = "https://api2.cursor.sh";
const DEFAULT_CURSOR_CLIENT_VERSION: &str = "cli-2026.08.25-3e8eec8";

fn non_empty_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn parse_env_bool(raw: &str) -> bool {
    matches!(raw.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on")
}

/// Retain Cursor conversation checkpoints and KV blobs between completed runs.
/// Disabled by default to avoid resident conversation payloads and disk writes.
/// Active Run/tool-exchange state is independent of this startup setting.
pub fn cursor_conversation_persistence_enabled() -> bool {
    non_empty_env("CCP_CURSOR_CONVERSATION_PERSISTENCE_ENABLED")
        .is_some_and(|value| parse_env_bool(&value))
}

/// Grok's OpenAI-compatible data-plane endpoint.
pub fn grok_base_url() -> String {
    non_empty_env("CCP_GROK_BASE_URL").unwrap_or_else(|| DEFAULT_GROK_BASE_URL.to_string())
}

/// Consumer billing is separate from the CLI inference proxy.
pub fn grok_billing_base_url() -> String {
    non_empty_env("CCP_GROK_BILLING_BASE_URL").unwrap_or_else(|| "https://grok.com".into())
}

/// Version sent by the Grok adapter.
pub fn grok_client_version() -> String {
    non_empty_env("CCP_GROK_CLIENT_VERSION")
        .unwrap_or_else(|| DEFAULT_GROK_CLIENT_VERSION.to_string())
}

/// Cursor AgentService endpoint.
pub fn cursor_base_url() -> String {
    non_empty_env("CCP_CURSOR_BASE_URL").unwrap_or_else(|| DEFAULT_CURSOR_BASE_URL.to_string())
}

/// Cursor OAuth refresh endpoint. Agent Run uses a separate, HTTP/2-only host.
pub fn cursor_auth_base_url() -> String {
    non_empty_env("CCP_CURSOR_AUTH_BASE_URL")
        .unwrap_or_else(|| DEFAULT_CURSOR_AUTH_BASE_URL.to_string())
}

/// Cursor CLI version used in upstream protocol headers.
pub fn cursor_client_version() -> String {
    non_empty_env("CCP_CURSOR_CLIENT_VERSION")
        .unwrap_or_else(|| DEFAULT_CURSOR_CLIENT_VERSION.to_string())
}

/// Default `x-cursor-client-type` value.
pub fn cursor_client_type() -> String {
    non_empty_env("CCP_CURSOR_CLIENT_TYPE").unwrap_or_else(|| "cli".to_string())
}

/// Select the request-scoped Cursor surface without mutating global state.
///
/// `CCP_CURSOR_SAND_MODELS` is a comma/newline-separated list of
/// case-insensitive globs. This remains a transport choice; account selection
/// is always performed by the shared llm-access account pool.
pub fn cursor_client_type_for_model(model: &str) -> String {
    let policy = SandRoutingPolicy::from_env();
    if policy.matches_model(model) { "sand".to_string() } else { cursor_client_type() }
}

/// Optional IDE commit header. The normal CLI protocol omits it.
pub fn cursor_client_commit() -> Option<String> {
    non_empty_env("CCP_CURSOR_CLIENT_COMMIT")
}

/// Cursor's privacy-mode header. The official CLI defaults to enabled.
pub fn cursor_ghost_mode() -> bool {
    std::env::var("CCP_CURSOR_GHOST_MODE")
        .ok()
        .map(|value| parse_env_bool(&value))
        .unwrap_or(true)
}

/// Header profile: `cli` by default, or `ide` for IDE fingerprint headers.
pub fn cursor_client_profile() -> String {
    non_empty_env("CCP_CURSOR_CLIENT_PROFILE").unwrap_or_else(|| "cli".to_string())
}

/// Hard timeout used by buffered Cursor operations.
pub fn cursor_request_timeout_secs() -> u64 {
    non_empty_env("CCP_CURSOR_TIMEOUT_SECS")
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .map(|value| value.min(3_600))
        .unwrap_or(90)
}

/// OS spelling expected by Cursor protocol headers.
pub fn cursor_client_os() -> String {
    non_empty_env("CCP_CURSOR_CLIENT_OS").unwrap_or_else(|| match std::env::consts::OS {
        "macos" => "darwin".to_string(),
        other => other.to_string(),
    })
}

/// Architecture spelling expected by Cursor protocol headers.
pub fn cursor_client_arch() -> String {
    non_empty_env("CCP_CURSOR_CLIENT_ARCH").unwrap_or_else(|| match std::env::consts::ARCH {
        "aarch64" => "arm64".to_string(),
        "x86_64" => "x64".to_string(),
        other => other.to_string(),
    })
}

pub fn cursor_timezone() -> Option<String> {
    non_empty_env("CCP_CURSOR_TIMEZONE")
}

pub fn cursor_client_key() -> Option<String> {
    non_empty_env("CCP_CURSOR_CLIENT_KEY")
}

pub fn cursor_session_id() -> Option<String> {
    non_empty_env("CCP_CURSOR_SESSION_ID")
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct SandRoutingPolicy {
    patterns: Vec<String>,
}

impl SandRoutingPolicy {
    fn new(patterns: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        let mut normalized = Vec::new();
        for raw in patterns {
            let pattern = normalize_model(raw.as_ref());
            if !pattern.is_empty() && !normalized.contains(&pattern) {
                normalized.push(pattern);
            }
        }
        Self {
            patterns: normalized,
        }
    }

    fn from_env() -> Self {
        Self::new(
            std::env::var("CCP_CURSOR_SAND_MODELS")
                .unwrap_or_default()
                .split([',', '\n', '\r']),
        )
    }

    fn matches(&self, model: &str) -> bool {
        let model = normalize_model(model);
        !model.is_empty()
            && self
                .patterns
                .iter()
                .any(|pattern| model_pattern_matches(pattern, &model))
    }

    fn matches_model(&self, model: &str) -> bool {
        if self.matches(model) {
            return true;
        }
        if is_fable_family(model) && self.patterns.iter().any(|pattern| is_fable_family(pattern)) {
            return true;
        }

        let mut candidate = model.to_string();
        for _ in 0..2 {
            let Some(resolved) =
                crate::providers::cursor::model::resolve_cursor_model(&candidate).ok()
            else {
                break;
            };
            if self.matches(&resolved.model_id) {
                return true;
            }
            if resolved.model_id == candidate {
                break;
            }
            candidate = resolved.model_id;
        }
        false
    }
}

fn normalize_model(model: &str) -> String {
    let mut normalized = model.trim().to_ascii_lowercase();
    for suffix in ["[1m]", "[2m]"] {
        if normalized.ends_with(suffix) {
            normalized.truncate(normalized.len().saturating_sub(suffix.len()));
            break;
        }
    }
    for prefix in ["cursor-plan:", "cursor-ask:", "cursor-agent:", "cursor:"] {
        if let Some(rest) = normalized.strip_prefix(prefix) {
            normalized = rest.to_string();
            break;
        }
    }
    normalized.trim().to_string()
}

fn is_fable_family(model: &str) -> bool {
    let normalized = normalize_model(model);
    normalized == "fable"
        || normalized == "claude-fable-5"
        || normalized.starts_with("claude-fable-5-")
}

fn model_pattern_matches(pattern: &str, model: &str) -> bool {
    if glob_matches(pattern, model) {
        return true;
    }
    model
        .strip_suffix("-preview")
        .is_some_and(|candidate| glob_matches(pattern, candidate))
}

fn glob_matches(pattern: &str, text: &str) -> bool {
    let pattern = pattern.as_bytes();
    let text = text.as_bytes();
    let (mut pattern_index, mut text_index) = (0_usize, 0_usize);
    let mut star = None;
    let mut star_text = 0_usize;

    while text_index < text.len() {
        if pattern_index < pattern.len()
            && (pattern[pattern_index] == b'?' || pattern[pattern_index] == text[text_index])
        {
            pattern_index += 1;
            text_index += 1;
        } else if pattern_index < pattern.len() && pattern[pattern_index] == b'*' {
            star = Some(pattern_index);
            star_text = text_index;
            pattern_index += 1;
        } else if let Some(star_index) = star {
            pattern_index = star_index + 1;
            star_text += 1;
            text_index = star_text;
        } else {
            return false;
        }
    }
    while pattern_index < pattern.len() && pattern[pattern_index] == b'*' {
        pattern_index += 1;
    }
    pattern_index == pattern.len()
}

/// Explicit opt-in for browser-dependent Grok reset operations. Defaults off.
pub fn grok_reset_enabled() -> bool {
    non_empty_env("CCP_GROK_RESET_ENABLED").is_some_and(|value| parse_env_bool(&value))
}

/// Internal FlareSolverr v1 endpoint; setting a URL alone does not enable
/// reset.
pub fn grok_clearance_solver_url() -> Option<String> {
    non_empty_env("CCP_GROK_CLEARANCE_SOLVER_URL")
}

#[cfg(test)]
mod tests {
    use super::{SandRoutingPolicy, normalize_model};

    #[test]
    fn sand_policy_matches_aliases_and_preview_suffixes() {
        let policy = SandRoutingPolicy::new(["gemini-3.1-pro", "claude-fable-5"]);

        assert!(policy.matches_model("cursor:gemini-3.1-pro-preview"));
        assert!(policy.matches_model("claude-fable-5-thinking-max"));
        assert!(!policy.matches_model("gemini-3.1-pro-preview-high"));
    }

    #[test]
    fn model_normalization_removes_protocol_wrappers() {
        assert_eq!(normalize_model(" Cursor-Agent:Claude-Fable-5[1M] "), "claude-fable-5");
    }
}
