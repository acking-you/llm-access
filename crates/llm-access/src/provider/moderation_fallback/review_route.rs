//! A reviewed denial may follow a separate, strictly smaller routing plan.
//! Never reopen the ordinary error chain or inherit a global destination.
use super::*;
use crate::provider::content_review::ModerationBlockSource;

impl ModerationFallbackConfig {
    /// A local veto (e.g. nested hop) must not resolve any destinations.
    pub(in crate::provider) fn for_block(
        config: Result<&AdminRuntimeConfig, &'static str>,
        key: &AuthenticatedKey,
        model: &str,
        source: ModerationBlockSource,
        diagnostics: &mut Option<Value>,
    ) -> Option<Self> {
        let origin = match source {
            ModerationBlockSource::Reviewed => "review",
            ModerationBlockSource::ConfirmedBan => "existing_review",
            ModerationBlockSource::ExistingBan => "unconfirmed_ban",
            ModerationBlockSource::RequestOnly => "request_only",
        };
        let data = diagnostics.get_or_insert_with(|| json!({}));
        let config = if source.allows_fallback() { config } else { Err(origin) };
        let plan = match config {
            Ok(config) => Self::for_review(config, key, model, ReviewTrigger::Content, data),
            Err(reason) => {
                data["review_fallback"] = json!({
                    "trigger":"content_review","original_model":model,"allowed":false,
                    "reason":reason, "eligible_nodes":[], "excluded_nodes":[],
                });
                None
            },
        };
        let audit = &mut data["review_fallback"];
        audit["source"] = json!(origin);
        audit["key_enabled"] = json!(key.moderation_fallback_enabled);
        audit["requires_approval"] = json!(["kiro", "liftgate"]);
        plan
    }

    /// Pinned managed destinations are the full allowlist for old keys.
    /// The global config supplies connection details only. In particular, an
    /// empty key plan cannot expand to the whole global endpoint list.
    pub(super) fn legacy_content_plan(
        config: &AdminRuntimeConfig,
        key: &AuthenticatedKey,
        report: &mut Value,
    ) -> Option<Self> {
        let mut targets = Vec::new();
        let mut eligible = Vec::new();
        let mut excluded = Vec::new();
        for t in &key.fallback.targets {
            let (base_url, api_key) =
                crate::fallback_service::managed_endpoint(config, &t.provider_type, &t.model);
            if t.provider_type == "cursor"
                && grok_build_model(&t.model)
                && !liftgate::reserved_url(base_url)
            {
                if !eligible.contains(&t.model) {
                    eligible.push(t.model.clone());
                    targets.push(ModerationFallbackTarget {
                        provider_type: t.provider_type.clone(),
                        model: t.model.clone(),
                        base_url: base_url.to_owned(),
                        api_key: api_key.to_owned(),
                    });
                }
            } else {
                excluded.push(t.model.clone());
            }
        }
        report["eligible_nodes"] = json!(eligible);
        report["excluded_nodes"] = json!(excluded);
        let mut targets = targets.into_iter();
        let Some(first) = targets.next() else {
            report["reason"] = json!("no_opted_in_node");
            return None;
        };
        let mut plan = Self::from(config);
        plan.content_denied = true;
        plan.provider_type = first.provider_type;
        plan.base_url = first.base_url;
        plan.api_key = first.api_key;
        plan.model = first.model;
        plan.additional_targets = targets.collect();
        report["reason"] = json!("legacy_grok");
        report["allowed"] = json!(true);
        Some(plan)
    }
}

// A qualified Cursor model or an arbitrary namespace ending in Grok is not
// a Build destination. The shared gateway accepts the explicit grok: prefix.
fn grok_build_model(model: &str) -> bool {
    let model = model.trim();
    let bare = model.strip_prefix("grok:").unwrap_or(model);
    !bare.contains([':', '/']) && is_grok(bare)
}

pub(super) fn wire_model<'a>(
    input: &ModerationFallbackInput,
    model: &'a str,
) -> std::borrow::Cow<'a, str> {
    if input.config.provider_type == "cursor"
        && !input.review_id.is_empty()
        && !model.starts_with("grok:")
        && grok_build_model(model)
        && input.config.content_denied
    {
        return format!("grok:{model}").into();
    }
    model.into()
}

pub(super) fn record_send(input: &mut ModerationFallbackInput, model: &str) {
    if !input.config.content_denied {
        return;
    }
    let receiver = if input.config.provider_type == "cursor" && grok_build_model(model) {
        "grok_build"
    } else {
        input.config.provider_type.as_str()
    };
    // This is an outbound gateway dispatch, not evidence of generation or
    // of a particular managed account consuming quota.
    let report = json!({"review_dispatch":{"receiver":receiver,"model":model,
        "node_id":input.config.node.as_ref().map(|n|&n.node_id),"started":true}});
    merge_routing_diagnostics_json(&mut input.usage_meta, &report.to_string());
}

#[cfg(test)]
mod tests {
    use super::{super::tests::test_key, *};

    #[test]
    fn legacy_review_never_inherits_additional_or_unconfigured_destinations() {
        let config = AdminRuntimeConfig {
            moderation_fallback_base_url: "http://127.0.0.1:32123".into(),
            moderation_fallback_api_key: "fixture-only".into(),
            moderation_fallback_additional_targets: vec![ModerationFallbackTarget {
                provider_type: "cursor".into(),
                model: "grok-4.6".into(),
                base_url: "http://127.0.0.1:32124".into(),
                api_key: "another-fixture".into(),
            }],
            ..Default::default()
        };
        let mut key = test_key();
        key.fallback.sol_pool_fallback = true;
        key.fallback.targets.clear();
        let plan = |key: &AuthenticatedKey, source| {
            let mut report = None;
            let plan = ModerationFallbackConfig::for_block(
                Ok(&config),
                key,
                "claude-opus-5.5",
                source,
                &mut report,
            );
            let data = report.expect("decision");
            assert!(!data.to_string().contains("fixture"));
            (plan, data)
        };
        assert!(plan(&key, ModerationBlockSource::Reviewed).0.is_none());
        for model in ["cursor:grok-4.7", "other/grok-4.7", "claude-opus-5.5", "other:grok-4.7"] {
            key.fallback.targets.push(
                serde_json::from_value(json!({"provider_type":"cursor","model":model}))
                    .expect("target"),
            );
        }
        assert!(plan(&key, ModerationBlockSource::ConfirmedBan).0.is_none());
        key.fallback.targets.push(
            serde_json::from_value(json!({"provider_type":"cursor","model":"grok-4.7"}))
                .expect("grok"),
        );
        for source in [ModerationBlockSource::Reviewed, ModerationBlockSource::ConfirmedBan] {
            let (resolved, data) = plan(&key, source);
            let resolved = resolved.expect("Grok route");
            assert_eq!(resolved.model, "grok-4.7");
            assert_eq!(resolved.base_url, config.moderation_fallback_base_url);
            assert!(resolved.additional_targets.is_empty());
            assert_eq!(data["review_fallback"]["eligible_nodes"], json!(["grok-4.7"]));
            assert_eq!(
                data["review_fallback"]["excluded_nodes"]
                    .as_array()
                    .expect("exclusions")
                    .len(),
                4
            );
        }
        for source in [ModerationBlockSource::ExistingBan, ModerationBlockSource::RequestOnly] {
            let (resolved, data) = plan(&key, source);
            assert!(resolved.is_none());
            assert_eq!(data["review_fallback"]["allowed"], false);
        }
        for veto in ["nested_hop", "sol_pool", "config_unavailable"] {
            let mut report = None;
            assert!(ModerationFallbackConfig::for_block(
                Err(veto),
                &key,
                "requested",
                ModerationBlockSource::ConfirmedBan,
                &mut report
            )
            .is_none());
            assert_eq!(report.expect("audit")["review_fallback"]["reason"], veto);
        }
        key.moderation_fallback_enabled = false;
        assert!(plan(&key, ModerationBlockSource::ConfirmedBan).0.is_none());
    }
}
