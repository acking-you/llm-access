//! Configurable credit-to-input lower bounds, applied after the key cache
//! split.

use std::collections::HashSet;

use anyhow::{anyhow, Result};
use llm_access_kiro_wire::model::{get_context_window_size, model_effort_alias};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KiroCreditInputFloor {
    pub enabled: bool,
    pub reference: String,
    /// Maximum additional growth relative to the completed per-key cache split.
    #[serde(default = "default_max_input_growth_multiplier")]
    pub max_input_growth_multiplier: f64,
    #[serde(default)]
    pub small_request_burst: KiroSmallRequestBurstPolicy,
    pub model_curves: Vec<KiroCreditInputFloorModel>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct KiroSmallRequestBurstPolicy {
    pub enabled: bool,
    pub max_input_tokens: u32,
    pub request_threshold: u32,
}

impl Default for KiroSmallRequestBurstPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            max_input_tokens: 3_000,
            request_threshold: 5,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KiroSmallRequestBurstOverride {
    pub enabled: Option<bool>,
    pub max_input_tokens: Option<u32>,
    pub request_threshold: Option<u32>,
}

fn default_max_input_growth_multiplier() -> f64 {
    3.0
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
    pub max_input_growth_multiplier: Option<f64>,
    pub small_request_burst: Option<KiroSmallRequestBurstOverride>,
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
        if let Some(multiplier) = self.max_input_growth_multiplier {
            base.max_input_growth_multiplier = multiplier;
        }
        if let Some(burst) = &self.small_request_burst {
            if let Some(enabled) = burst.enabled {
                base.small_request_burst.enabled = enabled;
            }
            if let Some(tokens) = burst.max_input_tokens {
                base.small_request_burst.max_input_tokens = tokens;
            }
            if let Some(count) = burst.request_threshold {
                base.small_request_burst.request_threshold = count;
            }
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
    pub growth_limit_input_tokens: i64,
    pub growth_limit_applied: bool,
    pub growth_limit_bypassed: bool,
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
        if !(1..=10).contains(&self.small_request_burst.request_threshold)
            || !(1..=1_000_000).contains(&self.small_request_burst.max_input_tokens)
        {
            return Err(anyhow!(
                "credit_input_floor.small_request_burst needs request_threshold between 1 and 10 \
                 and max_input_tokens between 1 and 1000000"
            ));
        }
        if !self.max_input_growth_multiplier.is_finite()
            || !(1.0..=10.0).contains(&self.max_input_growth_multiplier)
        {
            return Err(anyhow!(
                "credit_input_floor.max_input_growth_multiplier must be finite and between 1 and \
                 10"
            ));
        }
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
        self.apply_with_burst(model, credit_usage, credit_usage_missing, uncached, cached, false)
    }

    pub fn apply_with_burst(
        &self,
        model: &str,
        credit_usage: Option<f64>,
        credit_usage_missing: bool,
        uncached: i32,
        cached: i32,
        small_request_burst: bool,
    ) -> Option<(i32, i32, KiroCreditInputFloorAdjustment)> {
        if credit_usage_missing {
            return None;
        }
        let uncached = uncached.max(0);
        let cached = cached.max(0);
        let total = i64::from(uncached) + i64::from(cached);
        // A zero-token response has no cache split to preserve (e.g. local
        // work).
        if total == 0 {
            return None;
        }
        let lookup = self.lookup(model, credit_usage)?;
        let context_floor = lookup.min(get_context_window_size(model).max(0));
        // Round down: a fractional multiplier must never add a token beyond
        // the configured maximum. The pre-floor cache split is the baseline;
        // call this once per summary, never feed its output back as input.
        let growth_limit = (total as f64 * self.max_input_growth_multiplier).floor() as i64;
        let bypass = small_request_burst
            && self.small_request_burst.enabled
            && total <= i64::from(self.small_request_burst.max_input_tokens);
        let floor = if bypass {
            i64::from(context_floor)
        } else {
            i64::from(context_floor).min(growth_limit)
        };
        if floor <= total {
            return None;
        }
        let floor = floor as i32;
        // Round cached upward so the existing hit rate never drops; discrepancy
        // from exact proportional scaling is strictly less than one token.
        let adjusted_cached = ((i64::from(cached) * i64::from(floor) + total - 1) / total) as i32;
        Some((floor - adjusted_cached, adjusted_cached, KiroCreditInputFloorAdjustment {
            before_input_uncached_tokens: uncached,
            before_input_cached_tokens: cached,
            lookup_input_floor_tokens: lookup,
            growth_limit_input_tokens: growth_limit,
            growth_limit_applied: !bypass && i64::from(context_floor) > growth_limit,
            growth_limit_bypassed: bypass,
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
            max_input_growth_multiplier: default_max_input_growth_multiplier(),
            small_request_burst: KiroSmallRequestBurstPolicy::default(),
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
            max_input_growth_multiplier: 1.5,
            small_request_burst: KiroSmallRequestBurstPolicy::default(),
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
        let mut policy = policy();
        for multiplier in [1.0, 1.25, 1.5, 2.0, 10.0] {
            policy.max_input_growth_multiplier = multiplier;
            for total in [1, 3, 100, 997, 99_999, 100_000, 200_000] {
                for cached in [0, total / 4, total / 2, total * 7 / 10, total - 1, total] {
                    let limit = (f64::from(total) * multiplier).floor() as i64;
                    let expected = limit.min(100_000) as i32;
                    let result =
                        policy.apply("claude-opus-5.5", Some(1.0), false, total - cached, cached);
                    if total >= expected {
                        assert_eq!(result, None);
                        continue;
                    }
                    let (new_uncached, new_cached, adjustment) = result.expect("floor applies");
                    assert_eq!(new_uncached + new_cached, expected);
                    assert_eq!(adjustment.growth_limit_input_tokens, limit);
                    assert_eq!(adjustment.growth_limit_applied, limit < 100_000);
                    assert!(f64::from(expected) <= f64::from(total) * multiplier);
                    assert!(new_uncached >= total - cached);
                    assert!(new_cached >= cached);
                    let error = i64::from(new_cached) * i64::from(total)
                        - i64::from(cached) * i64::from(expected);
                    assert!(
                        error >= 0 && error < i64::from(total),
                        "less than one cached token rounding"
                    );
                }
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
            .apply("claude-opus-5.5", Some(2.0), false, 240_000, 560_000)
            .expect("capped floor");
        assert_eq!((uncached, cached), (300_000, 700_000));
        assert_eq!(adjustment.effective_input_floor_tokens, 1_000_000);
        assert_eq!(adjustment.lookup_input_floor_tokens, i32::MAX);
        assert!(!adjustment.growth_limit_applied);
        assert_eq!(adjustment.growth_limit_input_tokens, 1_200_000);
        assert_eq!(policy.apply("claude-opus-5.5", Some(2.0), false, i32::MAX, i32::MAX), None);
    }

    #[test]
    fn persisted_curves_receive_default_growth_limit() {
        let mut old = serde_json::to_value(policy()).expect("serialize");
        old.as_object_mut()
            .expect("object")
            .remove("max_input_growth_multiplier");
        let restored: KiroCreditInputFloor = serde_json::from_value(old).expect("old policy");
        assert_eq!(restored.max_input_growth_multiplier, 3.0);
        let (uncached, cached, adjustment) = restored
            .apply("claude-opus-5.5", Some(1.0), false, 30, 70)
            .expect("bounded floor");
        assert_eq!((uncached, cached), (90, 210));
        assert_eq!(adjustment.lookup_input_floor_tokens, 100_000);
        assert!(adjustment.growth_limit_applied);
    }

    #[test]
    fn burst_bypasses_only_the_multiplier_for_eligible_small_requests() {
        let mut policy = policy();
        let (uncached, cached, adjustment) = policy
            .apply_with_burst("claude-opus-5.5", Some(1.0), false, 30, 70, true)
            .expect("burst floor");
        assert_eq!((uncached, cached), (30_000, 70_000));
        assert!(adjustment.growth_limit_bypassed);
        assert!(!adjustment.growth_limit_applied);
        let (uncached, cached, adjustment) = policy
            .apply_with_burst("claude-opus-5.5", Some(1.0), false, 900, 2101, true)
            .expect("ordinary capped floor");
        assert_eq!(uncached + cached, 4501);
        assert!(!adjustment.growth_limit_bypassed);
        policy.small_request_burst.enabled = false;
        assert_eq!(
            policy
                .apply_with_burst("claude-opus-5.5", Some(1.0), false, 30, 70, true)
                .expect("ordinary capped floor")
                .2
                .effective_input_floor_tokens,
            150
        );
    }

    #[test]
    fn malformed_curves_are_rejected_and_default_is_valid() {
        KiroCreditInputFloor::default()
            .validate()
            .expect("valid reference curves");
        for threshold in [0, 11] {
            let mut invalid = policy();
            invalid.small_request_burst.request_threshold = threshold;
            assert!(invalid.validate().is_err());
        }
        for tokens in [0, 1_000_001] {
            let mut invalid = policy();
            invalid.small_request_burst.max_input_tokens = tokens;
            assert!(invalid.validate().is_err());
        }
        for multiplier in [0.0, 0.99, 10.01, f64::NAN, f64::INFINITY] {
            let mut invalid = policy();
            invalid.max_input_growth_multiplier = multiplier;
            assert!(invalid.validate().is_err());
        }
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
