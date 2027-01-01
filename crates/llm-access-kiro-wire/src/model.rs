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

// A single minor digit is part of the supported client grammar. Longer
// fragments can be dates or typos. Do not turn those into billable aliases.
fn minor_digit(base: &str, family: &str) -> Option<char> {
    let version = if let Some(version) = base.strip_prefix(family) {
        version.strip_prefix('-').unwrap_or(version)
    } else {
        base.strip_suffix(family)?.strip_suffix('-')?
    };
    let minor = version
        .strip_prefix("5-")
        .or_else(|| version.strip_prefix('5'))?;
    match minor.as_bytes() {
        [digit @ b'1'..=b'9'] => Some(char::from(*digit)),
        _ => None,
    }
}

/// Canonicalize public decimal aliases without granting Kiro availability.
/// Only per-account discovery may supply the actual native provider ID.
pub fn decimal_claude_alias(model: &str) -> Option<String> {
    if model.len() > 128 || !model.is_ascii() {
        return None;
    }
    let normalized = model
        .trim()
        .to_ascii_lowercase()
        .replace(['.', '_', ' '], "-");
    let name = normalized
        .strip_prefix("anthropic/")
        .or_else(|| normalized.strip_prefix("anthropic:"))
        .unwrap_or(&normalized);
    let name = name
        .strip_prefix("claude")
        .unwrap_or(name)
        .trim_start_matches('-');
    let name = name.strip_suffix("[1m]").unwrap_or(name);
    let (base, effort) =
        model_effort_alias(name).map_or((name, None), |(base, effort)| (base, Some(effort)));
    let suffix = if let Some(effort) = effort {
        format!("-{effort}")
    } else if base.ends_with("-thinking") {
        "-thinking".to_owned()
    } else {
        String::new()
    };
    let base = base.strip_suffix("-thinking").unwrap_or(base);
    let base = base.strip_suffix("[1m]").unwrap_or(base);
    for family in ["fable", "opus"] {
        if let Some(minor) = minor_digit(base, family) {
            return Some(format!("claude-{family}-5.{minor}{suffix}"));
        }
    }
    let id = match base {
        "opus-5-0" | "opus5-0" | "opus50" | "opus-50" | "5-0-opus" => "claude-opus-5",
        "sonnet-5-0" | "sonnet5-0" | "sonnet50" | "sonnet-50" | "5-0-sonnet" => "claude-sonnet-5",
        "sonnet-5-6" | "sonnet5-6" | "sonnet56" | "sonnet-56" | "5-6-sonnet" | "56-sonnet" => {
            "claude-sonnet-5.6"
        },
        "sonnet-5-5" | "sonnet5-5" | "sonnet55" | "sonnet-55" | "5-5-sonnet" => "claude-sonnet-5.5",
        _ => return None,
    };
    Some(format!("{id}{suffix}"))
}

/// Parsed public Generation 5 model alias.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Generation5ModelSpec {
    canonical_kiro_model_id: &'static str,
    identity_name: &'static str,
    effort: Option<&'static str>,
}

impl Generation5ModelSpec {
    /// Exact upstream identifier.
    pub const fn canonical_kiro_model_id(self) -> &'static str {
        self.canonical_kiro_model_id
    }

    /// Human-readable model family.
    pub const fn identity_name(self) -> &'static str {
        self.identity_name
    }

    /// Effort suffix supplied by the caller, if any.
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
    generation_5_model_spec_from_normalized(&normalized).or_else(|| {
        // Explicit .0 denotes the base release. Decimal releases with a
        // nonzero minor must still resolve through the account catalog.
        let id = decimal_claude_alias(model)?;
        generation_5_model_spec_from_normalized(&id)
    })
}

fn generation_5_model_spec_from_normalized(normalized: &str) -> Option<Generation5ModelSpec> {
    [("claude-sonnet-5", "Claude Sonnet 5"), ("claude-opus-5", "Claude Opus 5")]
        .into_iter()
        .find_map(|(canonical_kiro_model_id, identity_name)| {
            if normalized == canonical_kiro_model_id {
                return Some(Generation5ModelSpec {
                    canonical_kiro_model_id,
                    identity_name,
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
                effort: Some(effort),
            })
        })
}

/// Maps an Anthropic model name (e.g. `"claude-sonnet-4-6"`) to the
/// canonical Kiro model identifier. Returns `None` for unrecognized models.
pub fn map_model(model: &str) -> Option<String> {
    let normalized = model.trim().to_ascii_lowercase().replace('.', "-");
    if let Some(spec) = generation_5_model_spec(model) {
        return Some(spec.canonical_kiro_model_id().to_string());
    }
    if normalized.starts_with("claude-sonnet-5")
        || normalized.starts_with("claude-opus-5")
        || decimal_claude_alias(model).is_some()
    {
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
    // Recognition for fallback does not imply a larger native context.
    if decimal_claude_alias(model).is_some_and(|id| {
        let base = model_effort_alias(&id)
            .map_or_else(|| id.strip_suffix("-thinking").unwrap_or(&id), |(name, _)| name);
        matches!(base, "claude-opus-5" | "claude-opus-5.5" | "claude-opus-5.6")
            || base.starts_with("claude-sonnet-")
    }) {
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
    fn fable_minor_is_a_lookup_key_only() {
        for name in [
            "claude-fable-5-1",
            "Claude Fable 5.1",
            "anthropic/claude-fable-5.1[1m]",
            "fable5.1",
            "fable51",
        ] {
            assert_eq!(decimal_claude_alias(name).as_deref(), Some("claude-fable-5.1"));
            assert_eq!(map_model(name), None, "{name}");
            assert_eq!(get_context_window_size(name), 200_000, "{name}");
        }
        assert_eq!(
            decimal_claude_alias("claude-fable-5-1-thinking-high").as_deref(),
            Some("claude-fable-5.1-high")
        );
        for name in ["claude-fable-5", "claude-fable-5-11", "other:fable-5.1", "fable5.1-ultra"] {
            assert_eq!(decimal_claude_alias(name), None, "{name}");
        }
    }

    #[test]
    fn new_minor_is_a_directory_lookup_without_implied_capability_or_context() {
        for (family, minor) in [("fable", 2), ("fable", 3), ("opus", 7)] {
            let expected = format!("claude-{family}-5.{minor}");
            for spelling in [
                format!("claude-{family}-5-{minor}"),
                format!("anthropic/{family}5.{minor}"),
                format!("{family}5{minor}"),
                format!("5.{minor}-{family}"),
            ] {
                let input = format!("{spelling}[1m]-thinking-high");
                assert_eq!(decimal_claude_alias(&input), Some(format!("{expected}-high")));
                assert_eq!(map_model(&input), None);
                assert_eq!(generation_5_model_spec(&input), None);
                assert_eq!(get_context_window_size(&input), 200_000);
            }
        }
        for invalid in [
            "claude-fable-5-02",
            "fable-5-2-ultra",
            "claude-opus-5-66",
            "claude-fable-5-2-20270101",
            "other:fable-5-2",
            "claude-fable-5",
            "claude-fable-5-0",
            "opus-6-1",
            "model-fable-5.2",
        ] {
            assert!(decimal_claude_alias(invalid).is_none(), "{invalid}");
        }
    }

    #[test]
    fn zero_minor_uses_the_base_release_and_preserves_effort() {
        for family in ["opus", "sonnet"] {
            let base = format!("claude-{family}-5");
            for alias in [
                format!("{base}.0"),
                format!("anthropic/{base}-0"),
                format!("{family}5.0"),
                format!("Claude {family} 5.0[1m]"),
            ] {
                let name = format!("{alias}-thinking-high");
                assert_eq!(map_model(&name), Some(base.clone()));
                assert_eq!(generation_5_model_spec(&name).expect("5.0").effort(), Some("high"));
                assert_eq!(get_context_window_size(&alias), 1_000_000);
            }
            assert_eq!(map_model(&format!("{base}.01")), None);
            assert_eq!(map_model(&format!("{base}.5")), None);
        }
    }

    #[test]
    fn get_context_window_size_matches_latest_kiro_model_rules() {
        for base in [
            "claude-opus-5.5",
            "claude-opus-5-5",
            "Opus5.6",
            "Claude Opus 5.6",
            "claude-opus-5-6",
            "Sonnet56",
        ] {
            for suffix in ["", "-thinking", "-high", "-thinking-max"] {
                let input = format!("{base}{suffix}");
                assert_eq!(get_context_window_size(&input), 1_000_000);
                assert_eq!(map_model(&input), None, "do not downgrade {input}");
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
