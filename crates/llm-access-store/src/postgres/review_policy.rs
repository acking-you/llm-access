//! Keep provider-wide fallbacks readable by pre-pool binaries. The separate
//! column contains no endpoints or secrets. A node changed by an old writer
//! cannot inherit permission from an earlier destination with the same ID.

use std::collections::BTreeMap;

use anyhow::Context;
use llm_access_core::store::{kiro_review::Policy, FallbackConfig, FallbackNode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReviewSettings {
    pool: Option<Policy>,
    nodes: BTreeMap<String, Permission>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Permission {
    endpoint: String,
    moderation: bool,
    thinking_guard: bool,
}

fn destination(node: &FallbackNode) -> anyhow::Result<String> {
    let bytes = serde_json::to_vec(&(
        &node.provider_type,
        &node.service_id,
        &node.models,
        &node.managed_routing,
    ))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

pub(super) fn take(config: &mut FallbackConfig) -> anyhow::Result<Option<String>> {
    let mut settings = ReviewSettings {
        pool: config.review_pool.take(),
        ..Default::default()
    };
    if let Some(graph) = config.graph.as_mut() {
        for node in graph.stages.iter_mut().flat_map(|stage| &mut stage.nodes) {
            let moderation = std::mem::take(&mut node.policy.allow_moderation_fallback);
            let thinking_guard = std::mem::take(&mut node.policy.allow_thinking_guard_fallback);
            if moderation || thinking_guard {
                settings.nodes.insert(node.id.clone(), Permission {
                    endpoint: destination(node)?,
                    moderation,
                    thinking_guard,
                });
            }
        }
    }
    if settings.pool.is_none() && settings.nodes.is_empty() {
        return Ok(None);
    }
    Ok(Some(serde_json::to_string(&settings)?))
}

pub(super) fn restore(config: &mut FallbackConfig, raw: Option<&str>) -> anyhow::Result<()> {
    let Some(raw) = raw else { return Ok(()) };
    let settings: ReviewSettings =
        serde_json::from_str(raw).context("decode Kiro review settings")?;
    if let Some(policy) = &settings.pool {
        policy.validate().map_err(anyhow::Error::msg)?;
    }
    config.review_pool = settings.pool;
    if let Some(graph) = config.graph.as_mut() {
        for node in graph.stages.iter_mut().flat_map(|stage| &mut stage.nodes) {
            let Some(permission) = settings.nodes.get(&node.id) else { continue };
            if node.provider_type != "kiro" && permission.endpoint == destination(node)? {
                node.policy.allow_moderation_fallback = permission.moderation;
                node.policy.allow_thinking_guard_fallback = permission.thinking_guard;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn old_readers_see_only_the_original_graph_and_reused_ids_default_closed() {
        let config:FallbackConfig=serde_json::from_value(serde_json::json!({
            "targets": [], "review_pool":{"models":["glm-5"]},
            "graph":{"entry":"a","stages":[{"name":"A","id":"a","nodes":[
                {"id":"b","provider_type":"cursor","models":[{"model":"*","upstream_model":"grok-4.7"}],
                 "policy":{"allow_thinking_guard_fallback":true}}
            ]}]}
        })).expect("policy");
        let mut old = config.clone();
        let settings = take(&mut old).expect("split");
        let json = serde_json::to_string(&old).expect("legacy");
        assert!(!json.contains("review_pool") && !json.contains("allow_thinking_guard_fallback"));
        let mut loaded = serde_json::from_str(&json).expect("stored fallback");
        restore(&mut loaded, settings.as_deref()).expect("restore");
        assert_eq!(loaded, config);
        old.graph.as_mut().expect("graph").stages[0].nodes[0].models[0].upstream_model =
            Some("changed".into());
        restore(&mut old, settings.as_deref()).expect("reload");
        assert!(
            !old.graph.expect("graph").stages[0].nodes[0]
                .policy
                .allow_thinking_guard_fallback
        );
        assert!(take(&mut FallbackConfig::default())
            .expect("empty")
            .is_none());
    }
}
