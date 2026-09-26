//! The server-managed agent selects its own model. Named inference IDs are not
//! supported.
pub const DEFAULT_MODEL: &str = "default";
pub const SUPPORTED_MODELS: &[&str] = &[DEFAULT_MODEL];
pub fn resolve_model(model: &str) -> &str {
    model.strip_prefix("grok-bot:").unwrap_or(model)
}
pub fn supported(model: &str) -> bool {
    resolve_model(model) == DEFAULT_MODEL
}
