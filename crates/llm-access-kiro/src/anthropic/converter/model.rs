//! Model-id mapping and per-model context-window sizing.

const GENERATION_5_EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];

/// Split a named thinking level from a public model alias. Keep the base id
/// intact so synced models retain their exact upstream spelling.
pub fn model_effort_alias(model: &str) -> Option<(&str, &'static str)> {
    let (base, suffix) = model.trim().rsplit_once('-')?;
    let effort = GENERATION_5_EFFORTS
        .into_iter()
        .find(|effort| suffix.eq_ignore_ascii_case(effort))?;
    Some((base.strip_suffix("-thinking").unwrap_or(base), effort))
}

/// Parsed public Generation 5 model alias.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Generation5ModelSpec {
    canonical_kiro_model_id: &'static str,
    identity_name: &'static str,
    default_effort: &'static str,
    effort: Option<&'static str>,
}

impl Generation5ModelSpec {
    pub const fn canonical_kiro_model_id(self) -> &'static str {
        self.canonical_kiro_model_id
    }

    pub const fn identity_name(self) -> &'static str {
        self.identity_name
    }

    pub const fn default_effort(self) -> &'static str {
        self.default_effort
    }

    pub const fn effort(self) -> Option<&'static str> {
        self.effort
    }
}

/// Parse supported Sonnet 5 and Opus 5 public aliases.
///
/// Both families accept the base and `-thinking` forms, plus the
/// `low`/`medium`/`high`/`xhigh`/`max` effort ladder with or without the
/// intermediate `-thinking-` segment.
pub fn generation_5_model_spec(model: &str) -> Option<Generation5ModelSpec> {
    let normalized = model.trim().to_ascii_lowercase().replace('.', "-");
    generation_5_model_spec_from_normalized(&normalized)
}

fn generation_5_model_spec_from_normalized(normalized: &str) -> Option<Generation5ModelSpec> {
    [("claude-sonnet-5", "Claude Sonnet 5", "high"), ("claude-opus-5", "Claude Opus 5", "xhigh")]
        .into_iter()
        .find_map(|(canonical_kiro_model_id, identity_name, default_effort)| {
            if normalized == canonical_kiro_model_id {
                return Some(Generation5ModelSpec {
                    canonical_kiro_model_id,
                    identity_name,
                    default_effort,
                    effort: None,
                });
            }
            let suffix = normalized
                .strip_prefix(canonical_kiro_model_id)?
                .strip_prefix('-')?;
            if suffix == "thinking" {
                return Some(Generation5ModelSpec {
                    canonical_kiro_model_id,
                    identity_name,
                    default_effort,
                    effort: None,
                });
            }
            let effort = suffix.strip_prefix("thinking-").unwrap_or(suffix);
            let effort = GENERATION_5_EFFORTS
                .iter()
                .copied()
                .find(|candidate| *candidate == effort)?;
            Some(Generation5ModelSpec {
                canonical_kiro_model_id,
                identity_name,
                default_effort,
                effort: Some(effort),
            })
        })
}

/// Maps an Anthropic model name (e.g. `"claude-sonnet-4-6"`) to the
/// canonical Kiro model identifier. Returns `None` for unrecognized models.
pub fn map_model(model: &str) -> Option<String> {
    let normalized = model.trim().to_ascii_lowercase().replace('.', "-");
    if let Some(spec) = generation_5_model_spec_from_normalized(&normalized) {
        return Some(spec.canonical_kiro_model_id().to_string());
    }
    if normalized.starts_with("claude-sonnet-5") || normalized.starts_with("claude-opus-5") {
        return None;
    }
    if normalized.contains("sonnet") {
        if normalized.contains("4-6") {
            Some("claude-sonnet-4.6".to_string())
        } else {
            Some("claude-sonnet-4.5".to_string())
        }
    } else if normalized.contains("opus") {
        if normalized.contains("4-8") {
            Some("claude-opus-4.8".to_string())
        } else if normalized.contains("4-7") {
            Some("claude-opus-4.7".to_string())
        } else if normalized.contains("4-5") {
            Some("claude-opus-4.5".to_string())
        } else {
            Some("claude-opus-4.6".to_string())
        }
    } else if normalized.contains("haiku") {
        Some("claude-haiku-4.5".to_string())
    } else {
        None
    }
}

/// Returns the context window size (in tokens) for the given model.
/// Newer long-context Kiro models get 1M; everything else defaults to 200K.
pub fn get_context_window_size(model: &str) -> i32 {
    let base = model_effort_alias(model).map_or(model, |(base, _)| base);
    if matches!(
        base.trim().to_ascii_lowercase().replace('.', "-").as_str(),
        "claude-opus-5-5" | "claude-opus-5-5-thinking"
    ) {
        return 1_000_000;
    }
    match map_model(model) {
        Some(mapped)
            if mapped == "claude-sonnet-5"
                || mapped == "claude-opus-5"
                || mapped == "claude-sonnet-4.6"
                || mapped == "claude-opus-4.6"
                || mapped == "claude-opus-4.7"
                || mapped == "claude-opus-4.8" =>
        {
            1_000_000
        },
        _ => 200_000,
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_context_window_size_matches_latest_kiro_model_rules() {
        for base in ["claude-opus-5.5", "claude-opus-5-5"] {
            for suffix in ["", "-thinking", "-high", "-thinking-max"] {
                assert_eq!(get_context_window_size(&format!("{base}{suffix}")), 1_000_000);
            }
        }
        for (family, canonical) in [("sonnet", "claude-sonnet-5"), ("opus", "claude-opus-5")] {
            for suffix in ["", "-thinking", "-low", "-medium", "-high", "-xhigh", "-max"] {
                let model = format!("claude-{family}-5{suffix}");
                assert_eq!(map_model(&model).as_deref(), Some(canonical), "{model}");
                assert_eq!(get_context_window_size(&model), 1_000_000, "{model}");
            }
            for effort in GENERATION_5_EFFORTS {
                let model = format!("claude-{family}-5-thinking-{effort}");
                assert_eq!(map_model(&model).as_deref(), Some(canonical), "{model}");
            }
        }
        assert_eq!(map_model("claude-opus-5-ultra"), None);
        assert_eq!(map_model("claude-sonnet-5-ultra"), None);
        assert_eq!(get_context_window_size("claude-sonnet-4-6"), 1_000_000);
        assert_eq!(get_context_window_size("claude-opus-4-20250514"), 1_000_000);
        assert_eq!(map_model("claude-opus-4-8"), Some("claude-opus-4.8".to_string()));
        assert_eq!(map_model("claude-opus-4.8"), Some("claude-opus-4.8".to_string()));
        assert_eq!(get_context_window_size("claude-opus-4-8"), 1_000_000);
        assert_eq!(map_model("claude-opus-4-7"), Some("claude-opus-4.7".to_string()));
        assert_eq!(get_context_window_size("claude-opus-4-7"), 1_000_000);
        assert_eq!(get_context_window_size("claude-sonnet-4-5-20250929"), 200_000);
    }
}
