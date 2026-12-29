//! Model aliases are scoped to an already selected destination. They never
//! decide node eligibility, credential ownership, billing or review policy.
use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::FallbackService;

/// Built-in protected destination. It has no operator-controlled URL or key.
pub const LIFTGATE_DESTINATION: &str = "liftgate-claude-code";

/// Stable tiers independent of provider release numbers and version dates.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ModelFamily {
    /// Claude Opus.
    Opus,
    /// Claude Haiku.
    Haiku,
    /// Claude Fable.
    Fable,
    /// Claude Sonnet.
    Sonnet,
    /// General-purpose GPT.
    Gpt,
    /// GPT Pro.
    GptPro,
    /// GPT Mini.
    GptMini,
    /// GPT Nano.
    GptNano,
    /// GPT Codex.
    GptCodex,
    /// GPT Sol.
    GptSol,
    /// GPT Luna.
    GptLuna,
    /// GPT Terra.
    GptTerra,
    /// GPT Astra.
    GptAstra,
}

impl ModelFamily {
    /// Order shared by administrative clients and previews.
    pub const ALL: [Self; 13] = [
        Self::Opus,
        Self::Haiku,
        Self::Fable,
        Self::Sonnet,
        Self::Gpt,
        Self::GptPro,
        Self::GptMini,
        Self::GptNano,
        Self::GptCodex,
        Self::GptSol,
        Self::GptLuna,
        Self::GptTerra,
        Self::GptAstra,
    ];

    /// Read the original ID once. Accept provider namespaces, dated Claude
    /// releases and the older version-before-tier spellings. Match whole
    /// tokens only (e.g. an unrelated name containing "opus" is not Opus).
    pub fn of(model: &str) -> Option<Self> {
        if model.len() > 256 || !model.is_ascii() {
            return None;
        }
        let lower = model.trim().to_ascii_lowercase();
        let name = lower
            .strip_suffix(":0")
            .unwrap_or(&lower)
            .rsplit(['/', ':'])
            .next()?;
        let name = name.split_once("anthropic.").map_or(name, |(_, id)| id);
        let mut tokens = name
            .split(['-', '_', '.', ' ', '[', ']'])
            .filter(|s| !s.is_empty());
        let head = tokens.next()?;
        if head == "gpt"
            || head
                .strip_prefix("gpt")
                .is_some_and(|n| n.starts_with(|c: char| c.is_ascii_digit()))
        {
            let mut tier = Self::Gpt;
            for token in tokens {
                match token {
                    "nano" => return Some(Self::GptNano),
                    "mini" => return Some(Self::GptMini),
                    "codex" => tier = Self::GptCodex,
                    "pro" => tier = Self::GptPro,
                    "sol" => tier = Self::GptSol,
                    "luna" => tier = Self::GptLuna,
                    "terra" => tier = Self::GptTerra,
                    "astra" => tier = Self::GptAstra,
                    _ => {},
                }
            }
            return Some(tier);
        }
        let tier = if matches!(head, "claude" | "5" | "55" | "56") {
            tokens.find(|token| !token.bytes().all(|b| b.is_ascii_digit()))?
        } else {
            head
        };
        // Compact version spellings such as Opus5.6 and ClaudeOpus56.
        let tier = tier.strip_prefix("claude").unwrap_or(tier);
        match tier.trim_end_matches(|c: char| c.is_ascii_digit()) {
            "opus" => Some(Self::Opus),
            "haiku" => Some(Self::Haiku),
            "fable" => Some(Self::Fable),
            "sonnet" => Some(Self::Sonnet),
            _ => None,
        }
    }
}

/// A user override. Absent entries use the destination's built-in policy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FamilyMapping {
    /// Protected Claude Code, the managed Cursor node, or custom:<service id>.
    pub destination: String,
    /// Family of the original public request.
    pub family: ModelFamily,
    /// Exact model ID or a protected catalog selector such as latest:opus.
    pub target: String,
}

impl FamilyMapping {
    /// Look up one model without feeding a result back into another rule.
    pub fn find<'a>(rules: &'a [Self], destination: &str, family: ModelFamily) -> Option<&'a str> {
        rules
            .iter()
            .find(|r| r.destination == destination && r.family == family)
            .map(|r| r.target.as_str())
    }

    /// Validate the full replacement, including stale service references.
    pub fn validate(rules: &[Self], services: &[FallbackService]) -> Result<(), &'static str> {
        if rules.len() > 512 {
            return Err("at most 512 family mappings are allowed");
        }
        let mut seen = BTreeSet::new();
        for rule in rules {
            let destination = rule.destination.as_str();
            if !seen.insert((destination, rule.family)) {
                return Err("duplicate destination and family");
            }
            let target = rule.target.as_str();
            if target.is_empty()
                || target.len() > 200
                || !target
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-:[]/".contains(&c))
                || target.contains("://")
                || target.contains("..")
            {
                return Err("invalid model mapping target");
            }
            if destination == LIFTGATE_DESTINATION {
                if !matches!(
                    target,
                    "latest:opus" | "latest:haiku" | "latest:sonnet" | "latest:fable"
                ) && Self::claude_version(target).is_none()
                {
                    return Err("Liftgate requires a versioned Claude model or latest family");
                }
            } else {
                if target.starts_with("latest:") {
                    return Err("this destination requires an exact model id");
                }
                if destination != "cursor"
                    && !destination
                        .strip_prefix("custom:")
                        .is_some_and(|id| services.iter().any(|s| s.id == id))
                {
                    return Err("unknown mapping destination");
                }
            }
        }
        Ok(())
    }

    /// Accept only stable versioned Claude IDs from the protected model list.
    /// Network/model selectors, provider prefixes and effort aliases cannot be
    /// injected into the fixed Claude Code transport.
    pub fn claude_version(id: &str) -> Option<(ModelFamily, [u32; 3])> {
        if id.len() > 80 {
            return None;
        }
        let (name, version) = id.strip_prefix("claude-")?.split_once('-')?;
        let family = match name {
            "opus" => ModelFamily::Opus,
            "haiku" => ModelFamily::Haiku,
            "sonnet" => ModelFamily::Sonnet,
            "fable" => ModelFamily::Fable,
            _ => return None,
        };
        let mut parts = version.split(['-', '.']);
        let mut numbers = [0; 3];
        for (i, number) in numbers.iter_mut().enumerate() {
            let Some(part) = parts.next() else { break };
            if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let parsed = part.parse::<u32>().ok()?;
            if i == 1 && part.len() == 8 && parts.clone().next().is_none() {
                numbers[2] = parsed;
                break;
            }
            *number = parsed;
        }
        (numbers[0] > 0 && parts.next().is_none()).then_some((family, numbers))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn family_is_independent_of_provider_version_and_context_suffix() {
        use ModelFamily::*;
        for (id, family) in [
            ("claude-opus-5.5", Opus),
            ("Claude Opus 4.8", Opus),
            ("Opus5.6", Opus),
            ("claude-opus5-6-thinking-high", Opus),
            ("ClaudeOpus56", Opus),
            ("5-6-opus", Opus),
            ("56-sonnet", Sonnet),
            ("anthropic/claude-5-6-opus", Opus),
            ("Sonnet5.6[1m]", Sonnet),
            ("anthropic/claude-3-5-haiku-20241022", Haiku),
            ("us.anthropic.claude-sonnet-4-5-v1:0", Sonnet),
            ("fable-5.2[1m]", Fable),
            ("openai/gpt-5.5", Gpt),
            ("gpt-5.6-sol", GptSol),
            ("gpt-6.1-sol", GptSol),
            ("gpt-5.3-codex-mini", GptMini),
            ("gpt-5.3-codex", GptCodex),
            ("cursor:gpt-4.1-nano", GptNano),
            ("gpt-6-astra", GptAstra),
            ("gpt-6-luna", GptLuna),
            ("gpt-5.6-terra", GptTerra),
            ("gpt-5-pro", GptPro),
        ] {
            assert_eq!(ModelFamily::of(id), Some(family), "{id}");
        }
        for id in ["not-opus", "octopus", "gptish", "claude-not-sonnet", "grok-4.7"] {
            assert_eq!(ModelFamily::of(id), None);
        }
    }

    #[test]
    fn mappings_reject_duplicates_unknown_services_and_unprotected_targets() {
        let mut rule = FamilyMapping {
            destination: LIFTGATE_DESTINATION.into(),
            family: ModelFamily::Fable,
            target: "latest:opus".into(),
        };
        let valid =
            |rule: &FamilyMapping| FamilyMapping::validate(std::slice::from_ref(rule), &[]).is_ok();
        assert!(valid(&rule));
        assert!(FamilyMapping::validate(&[rule.clone(), rule.clone()], &[]).is_err());
        for id in [
            "claude-opus",
            "claude-opus-0",
            "claude-opus-5-5/plugin",
            "claude-opus-5-5-high",
            "gpt-5.5",
            "http://invalid",
            "a b",
            "latest:gpt",
        ] {
            rule.target = id.into();
            assert!(!valid(&rule), "{id}");
        }
        rule.destination = "custom:missing".into();
        rule.target = "gpt-5.6-sol".into();
        assert!(!valid(&rule));
        rule.destination = "cursor".into();
        assert!(valid(&rule));
    }
}
