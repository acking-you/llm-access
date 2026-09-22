/// The previous shared 4.6 name follows the current Grok Build model.
pub fn resolve_model(model: &str) -> String {
    match model.strip_prefix("grok:").unwrap_or(model) {
        "grok-4.6" => "grok-4.7",
        model => model,
    }
    .to_string()
}

pub fn assert_allowed_model(model: &str) -> anyhow::Result<()> {
    if crate::registry::GROK_MODELS.contains(&model) {
        Ok(())
    } else {
        anyhow::bail!("unsupported Grok model")
    }
}
