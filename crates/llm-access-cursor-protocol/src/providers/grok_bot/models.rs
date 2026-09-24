//! Bot inference allowlist verified against desktop 0.57.1 on 2026-09-20.
//! AiService.AvailableModels also includes models rejected by Bot inference.
//! Shared Grok aliases use the named Grok model verified with tool calls.

/// Bot default, independently verified from the shared Cursor model catalog.
/// Keep the upstream `default` ID available only as an explicit request.
pub const DEFAULT_MODEL: &str = "grok-4.6";

pub const SUPPORTED_MODELS: &[&str] = &[
    "default",
    "grok-4.7",
    "grok-4.6",
    "grok-4.5",
    "composer-2.5",
    "gpt-5.6-luna",
    "gpt-5.4-mini",
    "claude-haiku-4-5",
    "gemini-3.1-pro",
    "gemini-3-flash",
    "gemini-2.5-flash",
];

/// The shared Grok 4.7 alias uses Bot's verified named default.
pub fn resolve_model(model: &str) -> &str {
    match model.strip_prefix("grok-bot:").unwrap_or(model) {
        "grok-4.7" => DEFAULT_MODEL,
        model => model,
    }
}

pub fn supported(model: &str) -> bool {
    SUPPORTED_MODELS.contains(&model.strip_prefix("grok-bot:").unwrap_or(model))
}

pub fn context_window(model: &str) -> Option<u64> {
    match model.strip_prefix("grok-bot:").unwrap_or(model) {
        "grok-4.6" | "grok-4.5" => Some(256_000),
        "composer-2.5" | "claude-haiku-4-5" => Some(200_000),
        "gpt-5.6-luna" | "gpt-5.4-mini" => Some(272_000),
        "gemini-3.1-pro" | "gemini-3-flash" | "gemini-2.5-flash" => Some(1_000_000),
        _ => None,
    }
}

/// Model parameter IDs and values from the parameterized upstream catalog.
pub fn parameter_values(model: &str, parameter: &str) -> &'static [&'static str] {
    match (model, parameter) {
        ("grok-4.6", "effort") => &["low", "medium", "high", "xhigh"],
        ("grok-4.5", "effort") => &["low", "medium", "high"],
        ("gpt-5.6-luna", "reasoning") => &["none", "low", "medium", "high", "xhigh", "max"],
        ("gpt-5.4-mini", "reasoning") => &["none", "low", "medium", "high", "xhigh"],
        ("gpt-5.6-luna", "context") => &["272k", "1m"],
        ("grok-4.6" | "grok-4.5" | "composer-2.5" | "gpt-5.6-luna", "fast")
        | ("claude-haiku-4-5", "thinking") => &["false", "true"],
        _ => &[],
    }
}

pub fn effort_parameter(model: &str) -> Option<&'static str> {
    match model {
        "grok-4.6" | "grok-4.5" => Some("effort"),
        "gpt-5.6-luna" | "gpt-5.4-mini" => Some("reasoning"),
        _ => None,
    }
}
