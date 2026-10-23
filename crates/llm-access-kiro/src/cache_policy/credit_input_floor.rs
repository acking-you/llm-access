//! Configurable credit-to-input lower bounds, applied after the key cache
//! split.

use std::collections::HashSet;

use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};

use crate::anthropic::converter::{get_context_window_size, model_effort_alias};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KiroCreditInputFloor {
    pub enabled: bool,
    pub reference: String,
    pub model_curves: Vec<KiroCreditInputFloorModel>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KiroCreditInputFloorModel {
    pub model: String,
    pub points: Vec<KiroCreditInputFloorPoint>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KiroCreditInputFloorPoint {
    pub credits: f64,
    pub input_tokens: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KiroCreditInputFloorOverride {
    pub enabled: Option<bool>,
    pub reference: Option<String>,
    pub model_curves: Option<Vec<KiroCreditInputFloorModel>>,
}

impl KiroCreditInputFloorOverride {
    pub fn apply(&self, base: &mut KiroCreditInputFloor) {
        if let Some(enabled) = self.enabled {
            base.enabled = enabled;
        }
        if let Some(reference) = &self.reference {
            base.reference.clone_from(reference);
        }
        if let Some(model_curves) = &self.model_curves {
            base.model_curves.clone_from(model_curves);
        }
    }
}

/// Raw provider counters are retained separately; these are billing estimates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct KiroCreditInputFloorAdjustment {
    pub before_input_uncached_tokens: i32,
    pub before_input_cached_tokens: i32,
    pub lookup_input_floor_tokens: i32,
    pub effective_input_floor_tokens: i32,
}

pub fn credit_input_floor_model_id(model: &str) -> String {
    let normalized = model.trim().to_ascii_lowercase();
    let base = model_effort_alias(&normalized).map_or(normalized.as_str(), |(base, _)| base);
    let base = base
        .strip_suffix("-thinking")
        .unwrap_or(base)
        .replace('.', "-");
    if base == "claude-4-6-opus" {
        "claude-opus-4-6".to_string()
    } else {
        base
    }
}

impl KiroCreditInputFloor {
    pub fn validate(&self) -> Result<()> {
        if self.reference.len() > 1024 || self.model_curves.len() > 128 {
            return Err(anyhow!("credit_input_floor reference or model list is too large"));
        }
        let mut model_curves = HashSet::new();
        for model in &self.model_curves {
            if model.model.trim().is_empty()
                || model.model.len() > 128
                || !model_curves.insert(credit_input_floor_model_id(&model.model))
            {
                return Err(anyhow!("credit_input_floor model_curves must be nonempty and unique"));
            }
            if !(2..=128).contains(&model.points.len()) {
                return Err(anyhow!("credit_input_floor model needs 2 to 128 points"));
            }
            let first = &model.points[0];
            if first.credits != 0.0 || first.input_tokens != 0 {
                return Err(anyhow!(
                    "credit_input_floor first point must be (0 credits, 0 tokens)"
                ));
            }
            for (index, point) in model.points.iter().enumerate() {
                if !point.credits.is_finite()
                    || point.credits < 0.0
                    || point.input_tokens > i32::MAX as u32
                {
                    return Err(anyhow!("credit_input_floor point is outside the supported range"));
                }
                if index > 0 {
                    let previous = &model.points[index - 1];
                    if point.credits <= previous.credits
                        || point.input_tokens < previous.input_tokens
                    {
                        return Err(anyhow!(
                            "credit_input_floor credits must increase and input tokens must not \
                             decrease"
                        ));
                    }
                }
            }
        }
        if self.enabled && self.model_curves.is_empty() {
            return Err(anyhow!("enabled credit_input_floor needs at least one model"));
        }
        Ok(())
    }

    pub fn lookup(&self, model: &str, credit_usage: Option<f64>) -> Option<i32> {
        if !self.enabled {
            return None;
        }
        let credits = credit_usage.filter(|credit| credit.is_finite() && *credit > 0.0)?;
        let id = credit_input_floor_model_id(model);
        let curve = self
            .model_curves
            .iter()
            .find(|curve| credit_input_floor_model_id(&curve.model) == id)?;
        for pair in curve.points.windows(2) {
            let (left, right) = (&pair[0], &pair[1]);
            if credits <= right.credits {
                let progress =
                    ((credits - left.credits) / (right.credits - left.credits)).clamp(0.0, 1.0);
                let floor = f64::from(left.input_tokens)
                    + f64::from(right.input_tokens - left.input_tokens) * progress;
                return Some(floor.ceil().clamp(0.0, f64::from(i32::MAX)) as i32);
            }
        }
        // No extrapolation beyond the measured range, and no cross-model guess.
        curve
            .points
            .last()
            .map(|point| point.input_tokens.min(i32::MAX as u32) as i32)
    }

    pub fn apply(
        &self,
        model: &str,
        credit_usage: Option<f64>,
        credit_usage_missing: bool,
        uncached: i32,
        cached: i32,
    ) -> Option<(i32, i32, KiroCreditInputFloorAdjustment)> {
        if credit_usage_missing {
            return None;
        }
        let uncached = uncached.max(0);
        let cached = cached.max(0);
        let total = i64::from(uncached) + i64::from(cached);
        // A zero-token response has no cache split to preserve (e.g. local work).
        if total == 0 {
            return None;
        }
        let lookup = self.lookup(model, credit_usage)?;
        let floor = lookup.min(get_context_window_size(model).max(0));
        if i64::from(floor) <= total {
            return None;
        }
        // Round cached upward so the existing hit rate never drops; discrepancy
        // from exact proportional scaling is strictly less than one token.
        let adjusted_cached = ((i64::from(cached) * i64::from(floor) + total - 1) / total) as i32;
        Some((floor - adjusted_cached, adjusted_cached, KiroCreditInputFloorAdjustment {
            before_input_uncached_tokens: uncached,
            before_input_cached_tokens: cached,
            lookup_input_floor_tokens: lookup,
            effective_input_floor_tokens: floor,
        }))
    }
}

// Reviewed reference coefficients from the 2026-10-22 UTC+8 successful native
// Kiro final attempts. Refit with scripts/calibrate_kiro_input_floor.py. Each
// knot is a >=30-sample credit-band P50, monotonized with weighted PAVA.
impl Default for KiroCreditInputFloor {
    fn default() -> Self {
        let curves: &[(&str, &[(f64, u32)])] = &[
            ("claude-opus-4-6", &[
                (0.0, 0),
                (0.032775, 46),
                (0.196286, 28390),
                (0.33777, 67712),
                (0.614653, 128149),
                (1.398266, 192729),
            ]),
            ("claude-opus-4-7", &[
                (0.0, 0),
                (0.172538, 14418),
                (0.347129, 61275),
                (0.71863, 61275),
            ]),
            ("claude-opus-4-8", &[
                (0.0, 0),
                (0.201877, 11598),
                (0.365425, 52476),
                (0.665605, 97340),
                (1.174595, 98145),
            ]),
            ("claude-opus-5", &[
                (0.0, 0),
                (0.047881, 45),
                (0.400692, 76228),
                (0.669687, 121857),
                (1.489636, 246117),
                (2.271544, 507371),
            ]),
            ("claude-opus-5-5", &[
                (0.0, 0),
                (0.034268, 265),
                (0.199519, 1058),
                (0.394345, 74452),
                (0.683086, 114773),
                (1.256736, 128716),
                (2.348463, 344455),
                (4.753466, 1000000),
            ]),
            ("claude-sonnet-5", &[
                (0.0, 0),
                (0.015621, 51),
                (0.196661, 61168),
                (0.296254, 84944),
                (1.147488, 115760),
            ]),
            ("claude-sonnet-5-5", &[
                (0.0, 0),
                (0.179775, 2788),
                (0.381301, 23732),
                (0.684016, 47870),
                (1.284901, 47870),
                (2.838562, 134314),
            ]),
        ];
        Self {
            enabled: true,
            reference: "2026-10-22 UTC+8; credit-band input P50; >=30 samples per knot".to_string(),
            model_curves: curves
                .iter()
                .map(|(model, points)| KiroCreditInputFloorModel {
                    model: (*model).to_string(),
                    points: points
                        .iter()
                        .map(|&(credits, input_tokens)| KiroCreditInputFloorPoint {
                            credits,
                            input_tokens,
                        })
                        .collect(),
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> KiroCreditInputFloor {
        KiroCreditInputFloor {
            enabled: true,
            reference: "test".to_string(),
            model_curves: vec![KiroCreditInputFloorModel {
                model: "claude-opus-5-5".to_string(),
                points: vec![
                    KiroCreditInputFloorPoint {
                        credits: 0.0,
                        input_tokens: 0,
                    },
                    KiroCreditInputFloorPoint {
                        credits: 1.0,
                        input_tokens: 100_000,
                    },
                    KiroCreditInputFloorPoint {
                        credits: 2.0,
                        input_tokens: 300_000,
                    },
                ],
            }],
        }
    }

    #[test]
    fn lookup_interpolates_aliases_without_cross_model_or_tail_extrapolation() {
        let policy = policy();
        policy.validate().expect("valid fixture");
        for alias in ["claude-opus-5.5", "claude-opus-5-5-thinking", "claude-opus-5.5-thinking-max"]
        {
            assert_eq!(policy.lookup(alias, Some(0.5)), Some(50_000));
            assert_eq!(policy.lookup(alias, Some(1.0)), Some(100_000));
            assert_eq!(policy.lookup(alias, Some(1.5)), Some(200_000));
            assert_eq!(policy.lookup(alias, Some(20.0)), Some(300_000));
        }
        assert_eq!(policy.lookup("claude-sonnet-5.5", Some(1.0)), None);
        for credit in [None, Some(0.0), Some(-1.0), Some(f64::NAN), Some(f64::INFINITY)] {
            assert_eq!(policy.lookup("claude-opus-5.5", credit), None);
        }
    }

    #[test]
    fn floor_preserves_each_request_cache_rate_and_never_reduces_input() {
        let policy = policy();
        for total in [1, 3, 100, 997, 99_999, 100_000, 200_000] {
            for cached in [0, total / 4, total / 2, total * 7 / 10, total - 1, total] {
                let result =
                    policy.apply("claude-opus-5.5", Some(1.0), false, total - cached, cached);
                if total >= 100_000 {
                    assert_eq!(result, None);
                    continue;
                }
                let (new_uncached, new_cached, _) = result.expect("floor applies");
                assert_eq!(new_uncached + new_cached, 100_000);
                assert!(new_uncached >= total - cached);
                assert!(new_cached >= cached);
                let error = i64::from(new_cached) * i64::from(total) - i64::from(cached) * 100_000;
                assert!(
                    error >= 0 && error < i64::from(total),
                    "less than one cached token rounding"
                );
                assert_eq!(
                    policy.apply("claude-opus-5.5", Some(1.0), false, new_uncached, new_cached),
                    None
                );
            }
        }
    }

    #[test]
    fn floor_honors_disable_missing_credit_zero_input_and_context_cap() {
        let mut policy = policy();
        assert_eq!(policy.apply("claude-opus-5.5", Some(1.0), true, 30, 70), None);
        assert_eq!(policy.apply("claude-opus-5.5", Some(1.0), false, 0, 0), None);
        policy.enabled = false;
        assert_eq!(policy.apply("claude-opus-5.5", Some(1.0), false, 30, 70), None);
        policy.enabled = true;
        policy.model_curves[0].points[2].input_tokens = i32::MAX as u32;
        let (uncached, cached, adjustment) = policy
            .apply("claude-opus-5.5", Some(2.0), false, 30, 70)
            .expect("capped floor");
        assert_eq!((uncached, cached), (300_000, 700_000));
        assert_eq!(adjustment.effective_input_floor_tokens, 1_000_000);
        assert_eq!(adjustment.lookup_input_floor_tokens, i32::MAX);
    }

    #[test]
    fn malformed_curves_are_rejected_and_default_is_valid() {
        KiroCreditInputFloor::default()
            .validate()
            .expect("valid reference curves");
        let mut invalid = policy();
        invalid.model_curves[0].points[1].credits = f64::NAN;
        assert!(invalid.validate().is_err());
        let mut invalid = policy();
        invalid.model_curves[0].points[2].credits = 1.0;
        assert!(invalid.validate().is_err());
        let mut invalid = policy();
        invalid.model_curves[0].points[2].input_tokens = 1;
        assert!(invalid.validate().is_err());
        let mut invalid = policy();
        invalid.model_curves.push(invalid.model_curves[0].clone());
        invalid.model_curves[1].model = "claude-opus-5.5-max".to_string();
        assert!(invalid.validate().is_err());
        let mut invalid = policy();
        invalid.model_curves.clear();
        assert!(invalid.validate().is_err());
        invalid.enabled = false;
        invalid.validate().expect("empty disabled table");
    }
}
