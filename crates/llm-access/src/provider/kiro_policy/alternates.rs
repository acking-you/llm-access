//! Same-account Claude switches are scoped to one authenticated turn. The
//! ordinary provider graph still owns escalation to other accounts/upstreams.
use llm_access_core::store::ProviderKiroRoute;
use llm_access_kiro::wire::RefusalDetails;

use crate::provider::{
    kiro_capabilities::{consent_granted, live_models, model_available, AvailableModel},
    KiroPolicyFallbackPlan,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Release {
    family: u8,
    major: u8,
    minor: u8,
}

fn release(id: &str) -> Option<Release> {
    let (name, version) = id.strip_prefix("claude-")?.split_once('-')?;
    let family = match name {
        "opus" => 3,
        "sonnet" => 2,
        "haiku" => 1,
        _ => return None,
    };
    let (major, minor) = version.split_once(['.', '-']).unwrap_or((version, "0"));
    if ![major, minor]
        .iter()
        .all(|s| (1..=2).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    Some(Release {
        family,
        major: major.parse().ok()?,
        minor: minor.parse().ok()?,
    })
}

pub(in crate::provider) fn opus_version(id: &str) -> Option<(u8, u8)> {
    let key = release(id)?;
    (key.family == 3).then_some((key.major, key.minor))
}

pub(in crate::provider) fn same(a: &str, b: &str) -> bool {
    a == b
        || release(a).is_some_and(|key| Some(key) == release(b))
        || (a.starts_with("claude-fable-")
            && b.starts_with("claude-fable-")
            && a.replace('.', "-") == b.replace('.', "-"))
}

pub(in crate::provider) fn limit(model: &str) -> usize {
    if release(model).is_some() {
        2
    } else {
        1
    }
}

pub(in crate::provider) struct Choice {
    pub native: String,
    pub reason: &'static str,
    pub skipped: Option<&'static str>,
}

fn usable(
    item: &AvailableModel,
    models: &[AvailableModel],
    route: &ProviderKiroRoute,
    tried: &[String],
) -> Option<&'static str> {
    if tried.iter().any(|id| same(id, &item.model_id)) {
        return Some("already_tried");
    }
    if models
        .iter()
        .any(|other| same(&item.model_id, &other.model_id) && !consent_granted(other))
    {
        return Some("consent_required");
    }
    if model_available(route, &item.model_id) == Some(false) {
        return Some("cooldown");
    }
    None
}

pub(in crate::provider) fn choose(
    plan: &KiroPolicyFallbackPlan,
    route: &ProviderKiroRoute,
    configured: &str,
    refusal: &RefusalDetails,
) -> Result<Option<Choice>, String> {
    let origin = &plan.source_upstream_model;
    if plan.tried.len() >= limit(origin) {
        return Ok(None);
    }
    let mut tried = plan.tried.clone();
    tried.push(origin.clone());
    let default_choice = || {
        (!tried.iter().any(|id| same(configured, id))).then(|| Choice {
            native: configured.to_owned(),
            reason: "configured",
            skipped: None,
        })
    };
    let Some(source) = release(origin) else { return Ok(default_choice()) };
    let Some(models) = live_models(route) else { return Ok(default_choice()) };
    // Account-provided recommendations must match the account's own catalog.
    // Never use a diagnostic string as a free-form model destination.
    let last = plan.tried.last().unwrap_or(origin);
    let current = models.iter().find(|m| same(&m.model_id, last));
    let original_rate = models
        .iter()
        .find(|m| same(&m.model_id, origin))
        .and_then(|m| m.rate_multiplier);
    let mapping: std::collections::BTreeMap<String, String> =
        if route.model_name_map_json.trim().is_empty() {
            Default::default()
        } else {
            serde_json::from_str(&route.model_name_map_json)
                .map_err(|_| "invalid Kiro model mapping")?
        };
    let allowed = |id: &str| {
        [id, &id.replace('.', "-")].iter().all(|alias| {
            plan.model_registry.resolve(alias).is_none_or(|entry| {
                entry.enabled && (!entry.authoritative_target || same(&entry.target_model_id, id))
            }) && mapping.get(*alias).is_none_or(|target| same(target, id))
        })
    };
    let configured_skip = if tried.iter().any(|id| same(configured, id)) {
        "already_tried"
    } else if let Some(item) = models.iter().find(|m| same(&m.model_id, configured)) {
        if let Some(reason) = usable(item, &models, route, &tried) {
            reason
        } else if release(configured).is_none() {
            "prefer_claude"
        } else if !allowed(&item.model_id) {
            "disabled_or_remapped"
        } else {
            return Ok(Some(Choice {
                native: item.model_id.clone(),
                reason: "configured",
                skipped: None,
            }));
        }
    } else {
        "not_listed"
    };
    // Deterministic even if upstream pagination order changes. Unconfigured
    // choices cannot promote to a costlier tier or a higher published rate.
    let candidate = models
        .iter()
        .filter_map(|model| {
            let id = &model.model_id;
            let target = release(id)?;
            if target.family > source.family
                || original_rate
                    .zip(model.rate_multiplier)
                    .is_some_and(|(old, new)| new > old)
                || usable(model, &models, route, &tried).is_some()
                || !allowed(id)
            {
                return None;
            }
            let (rank, reason) = if refusal
                .recommended_model
                .as_ref()
                .is_some_and(|name| same(name, id))
            {
                (0, "recommended")
            } else if current.is_some_and(|m| {
                m.refusal_fallback_models
                    .iter()
                    .any(|alt| same(&alt.model_id, id))
            }) {
                (1, "catalog_recommendation")
            } else if source.family == target.family {
                (2, "same_family")
            } else {
                (3, "same_account_claude")
            };
            let score = (rank, std::cmp::Reverse((target.family, target.major, target.minor)), id);
            Some((score, reason))
        })
        .min_by_key(|(score, _)| *score);
    if let Some(((_, _, id), reason)) = candidate {
        return Ok(Some(Choice {
            native: id.clone(),
            reason,
            skipped: Some(configured_skip),
        }));
    }
    if configured_skip == "prefer_claude" {
        return Ok(default_choice());
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deduplicates_native_aliases_and_rejects_decorated_model_ids() {
        assert!(same("claude-opus-4.6", "claude-opus-4-6"));
        assert!(same("claude-opus-5.0", "claude-opus-5"));
        assert!(!same("claude-opus-5", "claude-sonnet-5"));
        for invalid in [
            "claude-opus-4.6-high",
            "third-party-claude-5",
            "claude-opus-5\n",
            "claude-sonnet-5-extra",
            "unknown",
        ] {
            assert!(release(invalid).is_none());
        }
    }
}
