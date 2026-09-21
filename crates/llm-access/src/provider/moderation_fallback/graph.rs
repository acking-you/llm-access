//! Resolve a graph against the immutable caller model before any alias is
//! applied.
use std::{num::NonZeroUsize, sync::LazyLock};

use llm_access_core::store::{
    FallbackNodePolicy, FallbackRoutingStrategy, FallbackServiceProtocol,
};
use lru::LruCache;
use parking_lot::Mutex;

use super::*;

#[derive(Hash, PartialEq, Eq)]
struct RoundRobinKey {
    key_id: String,
    stage_id: String,
    priority: u16,
    model: String,
}

static ROUND_ROBIN: LazyLock<Mutex<LruCache<RoundRobinKey, u64>>> = LazyLock::new(|| {
    Mutex::new(LruCache::new(NonZeroUsize::new(4096).expect("positive capacity")))
});

#[derive(Clone)]
pub(super) struct NodeContext {
    pub stage_id: String,
    pub node_id: String,
    pub name: String,
    pub service_id: Option<String>,
    pub requested_model: String,
    pub priority: u16,
    pub strategy: FallbackRoutingStrategy,
    pub weight: u32,
    pub policy: FallbackNodePolicy,
    pub protocol: Option<FallbackServiceProtocol>,
    pub deadline: Option<tokio::time::Instant>,
}

#[derive(Clone)]
pub(super) struct ResolvedTarget {
    pub target: ModerationFallbackTarget,
    pub node: Option<NodeContext>,
}

pub(super) fn resolve(
    config: &AdminRuntimeConfig,
    key: &AuthenticatedKey,
    model: &str,
) -> Vec<ResolvedTarget> {
    let Some(graph) = &key.codex_fallback.graph else {
        return Vec::new();
    };
    let Ok(stages) = graph.ordered_stages() else {
        return Vec::new();
    };
    let mut result = Vec::new();
    for stage in stages {
        let mut candidates = Vec::new();
        for node in &stage.nodes {
            let Some(rule) = node.matching_model(model) else {
                continue;
            };
            let target_model = rule.upstream_model.as_deref().unwrap_or(model);
            let (base_url, api_key, protocol) = if node.provider_type == "custom" {
                match config
                    .fallback_services
                    .iter()
                    .find(|service| Some(&service.id) == node.service_id.as_ref())
                {
                    Some(service) => {
                        (service.base_url.clone(), service.api_key.clone(), Some(service.protocol))
                    },
                    None => {
                        (String::new(), String::new(), Some(FallbackServiceProtocol::Responses))
                    },
                }
            } else {
                let exact = config
                    .moderation_fallback_additional_targets
                    .iter()
                    .find(|endpoint| {
                        endpoint.provider_type == node.provider_type
                            && endpoint.model == target_model
                    });
                let primary_cursor = node.provider_type == "cursor"
                    && (config.moderation_fallback_model == target_model || exact.is_none());
                let endpoint = exact.or_else(|| {
                    config
                        .moderation_fallback_additional_targets
                        .iter()
                        .find(|endpoint| endpoint.provider_type == node.provider_type)
                });
                if primary_cursor {
                    (
                        config.moderation_fallback_base_url.clone(),
                        config.moderation_fallback_api_key.clone(),
                        None,
                    )
                } else {
                    (
                        endpoint.map(|e| e.base_url.clone()).unwrap_or_default(),
                        endpoint.map(|e| e.api_key.clone()).unwrap_or_default(),
                        None,
                    )
                }
            };
            candidates.push(ResolvedTarget {
                target: ModerationFallbackTarget {
                    provider_type: node.provider_type.clone(),
                    base_url,
                    api_key,
                    model: target_model.to_string(),
                },
                node: Some(NodeContext {
                    stage_id: stage.id.clone(),
                    node_id: node.id.clone(),
                    name: node.name.clone(),
                    service_id: node.service_id.clone(),
                    requested_model: model.to_string(),
                    priority: node.priority,
                    strategy: stage.strategy,
                    weight: rule.weight.unwrap_or(node.weight),
                    policy: node.policy.clone(),
                    protocol,
                    deadline: None,
                }),
            });
        }
        candidates.sort_by_key(|target| target.node.as_ref().expect("graph node").priority);
        result.extend(candidates);
    }
    result
}

/// Choose peers only when the chain reaches this priority group. Resolving an
/// unused fallback stage must not consume its round-robin turn.
pub(super) fn order_group(key_id: &str, targets: &mut [ResolvedTarget]) {
    let Some(first) = targets.first().and_then(|target| target.node.as_ref()) else {
        return;
    };
    match first.strategy {
        FallbackRoutingStrategy::Ordered => {},
        FallbackRoutingStrategy::RoundRobin => {
            let identity = RoundRobinKey {
                key_id: key_id.to_owned(),
                stage_id: first.stage_id.clone(),
                priority: first.priority,
                model: first.requested_model.clone(),
            };
            let offset = {
                let mut scheduler = ROUND_ROBIN.lock();
                let cursor = scheduler.get(&identity).copied().unwrap_or_default();
                scheduler.put(identity, cursor.wrapping_add(1));
                (cursor % targets.len() as u64) as usize
            };
            targets.rotate_left(offset);
        },
        FallbackRoutingStrategy::Weighted => {
            // Weighted sampling without replacement: failures visit each remaining
            // peer once, with no temporary vectors or shifts of selected entries.
            for start in 0..targets.len().saturating_sub(1) {
                let peers = &mut targets[start..];
                let total: u64 = peers
                    .iter()
                    .map(|p| u64::from(p.node.as_ref().expect("graph node").weight))
                    .sum();
                let mut ticket = rand::random_range(0..total);
                let index = peers
                    .iter()
                    .position(|p| {
                        let weight = u64::from(p.node.as_ref().expect("graph node").weight);
                        if ticket < weight {
                            true
                        } else {
                            ticket -= weight;
                            false
                        }
                    })
                    .expect("positive eligible weights");
                peers.swap(0, index);
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use llm_access_core::store::FallbackGraph;

    use super::*;

    #[test]
    fn aliases_never_change_later_model_eligibility_and_priority_precedes_weight() {
        let graph: FallbackGraph = serde_json::from_value(json!({"entry":"one","stages":[
            {"id":"two","name":"Second","nodes":[{"id":"c","provider_type":"cursor","models":[{"model":"M"}]}]},
            {"id":"one","name":"First","next":"two","strategy":"ordered","nodes":[
                {"id":"b","provider_type":"cursor","priority":1,"weight":1000,"models":[{"model":"M"}]},
                {"id":"a","provider_type":"cursor","weight":900,"models":[{"model":"M","upstream_model":"alias","weight":20}]},
                {"id":"excluded","provider_type":"cursor","models":[{"model":"alias"}]}
            ]}]})).expect("valid test fixture");
        graph.validate().expect("valid test fixture");
        let mut key = super::super::tests::test_key();
        key.codex_fallback.graph = Some(graph);
        key.codex_fallback.targets.clear();
        let plan = resolve(&AdminRuntimeConfig::default(), &key, "M");
        assert_eq!(
            plan.iter()
                .map(|p| p.node.as_ref().expect("graph node").node_id.as_str())
                .collect::<Vec<_>>(),
            ["a", "b", "c"]
        );
        assert_eq!(plan[0].target.model, "alias");
        assert_eq!(plan[0].node.as_ref().expect("graph node").weight, 20);
        assert_eq!(plan[1].target.model, "M");
        assert_eq!(plan[2].target.model, "M");
    }
}
