//! Credential-free policy for the dedicated Kiro review pool.
//!
//! Catalogs are complete snapshots from one account. Their union cannot
//! establish whether any one account has lost access to an entire family.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

/// Explicit model preference, strongest first. No implicit alias expansion.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    /// Ranked concrete model IDs. The operator may revise this list.
    pub models: Vec<String>,
}

/// Conservative family identification, including provider-qualified aliases.
pub fn is_claude(value: &str) -> bool {
    let value = value.to_ascii_lowercase();
    value.contains("claude") || value.contains("anthropic")
}

/// Operator preference for the first activation. Runtime selection still
/// requires positive, per-account evidence for each individual model.
impl Default for Policy {
    fn default() -> Self {
        Self {
            models: [
                "gpt-5.6-sol",
                "gpt-5.6-terra",
                "gpt-5.6-luna",
                "glm-5",
                "minimax-m2.5",
                "deepseek-3.2",
                "minimax-m2.1",
                "qwen3-coder-next",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        }
    }
}

/// A reviewer requires a complete nonempty catalog and live admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// No positive available balance above the configured floor.
    NoCredit,
    /// No complete catalog for this account and route scope.
    Unknown,
    /// At least one Claude model was present in the authoritative catalog.
    HasClaude,
    /// No approved and available review model was advertised.
    NoModel,
    /// All approved models are cooling down or require consent.
    Restricted,
    /// The listed models may be used subject to live admission.
    Eligible,
}

/// Model facts, independent of upstream authentication and pricing.
#[derive(Clone, Copy)]
pub struct Model<'a> {
    /// Exact model ID, never a gateway alias.
    pub id: &'a str,
    /// Permission and cooldown allow this model now.
    pub usable: bool,
}

/// The ordered subset of configured models that this account can use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Membership {
    /// Membership decision.
    pub state: State,
    /// Usable model IDs in operator priority order.
    pub models: Vec<String>,
}

impl Membership {
    /// Represent a non-member without synthetic models.
    pub fn excluded(state: State) -> Self {
        Self {
            state,
            models: Vec::new(),
        }
    }
}

/// Require a positive, finite balance and respect any larger operator floor.
pub fn funded(remaining: Option<f64>, floor: f64) -> bool {
    remaining.is_some_and(|amount| {
        amount.is_finite() && amount > 0.0 && floor.is_finite() && amount > floor
    })
}

impl Policy {
    /// Validate persisted or submitted preferences before using them.
    pub fn validate(&self) -> Result<(), &'static str> {
        if !(1..=24).contains(&self.models.len()) {
            return Err("review pool requires 1 to 24 ordered models");
        }
        let mut seen = HashSet::new();
        for name in &self.models {
            if name.is_empty()
                || name.len() > 128
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._:-/".contains(&b))
                || is_claude(name)
                || name.eq_ignore_ascii_case("auto")
                || name.eq_ignore_ascii_case("permission-classifier")
            {
                return Err("review pool requires explicit non-Claude model IDs");
            }
            if !seen.insert(name.to_ascii_lowercase()) {
                return Err("review pool model IDs must be distinct");
            }
        }
        Ok(())
    }

    /// Evaluate a complete catalog. A runtime rejection must never turn an
    /// account that listed Claude into a member of the review pool.
    pub fn classify(&self, listed_claude: bool, models: &[Model<'_>]) -> Membership {
        if listed_claude || models.iter().any(|model| is_claude(model.id)) {
            return Membership::excluded(State::HasClaude);
        }
        if models.is_empty() {
            return Membership::excluded(State::Unknown);
        }
        let mut matched = false;
        let available: Vec<_> = self
            .models
            .iter()
            .filter(|id| {
                let mut found = false;
                for model in models.iter().filter(|model| model.id == *id) {
                    matched = true;
                    if !model.usable {
                        return false;
                    }
                    found = true;
                }
                found
            })
            .cloned()
            .collect();
        let state = if !available.is_empty() {
            State::Eligible
        } else if matched {
            State::Restricted
        } else {
            State::NoModel
        };
        Membership {
            state,
            models: available,
        }
    }

    /// Choose globally by configured model priority, then let the shared
    /// account scheduler select among accounts that support this exact model.
    pub fn strongest<'a>(&'a self, members: &[Membership]) -> Option<&'a str> {
        self.models
            .iter()
            .find(|model| {
                members
                    .iter()
                    .any(|m| m.state == State::Eligible && m.models.contains(model))
            })
            .map(String::as_str)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(id: &str, usable: bool) -> Model<'_> {
        Model {
            id,
            usable,
        }
    }

    #[test]
    fn uncertain_catalogs_and_partial_claude_loss_never_admit() {
        let p = Policy::default();
        assert_eq!(p.classify(false, &[]).state, State::Unknown);
        assert_eq!(p.classify(true, &[item("gpt-5.6-sol", true)]).state, State::HasClaude);
        assert_eq!(
            p.classify(false, &[
                item("gpt-5.6-sol", true),
                item("us.Anthropic.Claude-haiku", false)
            ])
            .state,
            State::HasClaude
        );
        assert_eq!(p.classify(false, &[item("auto", true)]).state, State::NoModel);
        assert_eq!(p.classify(false, &[item("glm-5", false)]).state, State::Restricted);
        assert_eq!(
            p.classify(false, &[item("glm-5", true), item("glm-5", false)])
                .state,
            State::Restricted
        );
    }

    #[test]
    fn ranking_is_global_and_uses_only_available_exact_ids() {
        let p = Policy::default();
        let members = [
            p.classify(false, &[item("gpt-5.6-sol", false), item("glm-5", true)]),
            p.classify(false, &[item("gpt-5.6-luna", true), item("gpt-5.6-terra", true)]),
        ];
        assert_eq!(p.strongest(&members), Some("gpt-5.6-terra"));
        assert_eq!(members[0].models, ["glm-5"]);
        assert_eq!(p.strongest(&[]), None);
    }

    #[test]
    fn policy_and_balance_checks_are_fail_closed() {
        for invalid in ["*", "auto", "CLAUDE-Opus-5", "permission-classifier", "a\nb", ""] {
            assert!(Policy {
                models: vec![invalid.into()]
            }
            .validate()
            .is_err());
        }
        assert!(Policy::default().validate().is_ok());
        assert!(!funded(None, 0.0));
        assert!(!funded(Some(0.0), 0.0));
        assert!(!funded(Some(0.9), 1.0));
        assert!(!funded(Some(1.0), 1.0));
        assert!(!funded(Some(f64::NAN), 0.0));
        assert!(funded(Some(3.0), 1.0));
    }
}
