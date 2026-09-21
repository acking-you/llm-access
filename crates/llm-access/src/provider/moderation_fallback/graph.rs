//! Resolve a graph against the immutable caller model before any alias is
//! applied.
use std::{num::NonZeroUsize, sync::LazyLock};

use llm_access_core::store::{
    FallbackNodePolicy, FallbackRoutingStrategy, FallbackServiceProtocol,
};
use lru::LruCache;
use parking_lot::Mutex;

use super::*;

static ROUND_ROBIN: LazyLock<Mutex<LruCache<String, u64>>> = LazyLock::new(|| {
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
    pub weight: u32,
    pub policy: FallbackNodePolicy,
    pub protocol: Option<FallbackServiceProtocol>,
    pub deadline: Option<tokio::time::Instant>,
}

#[derive(Clone)]
pub(super) struct GraphTarget {
    pub target: ModerationFallbackTarget,
    pub node: NodeContext,
}

pub(super) fn resolve(
    config: &AdminRuntimeConfig,
    key: &AuthenticatedKey,
    model: &str,
) -> Vec<GraphTarget> {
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
            candidates.push(GraphTarget {
                target: ModerationFallbackTarget {
                    provider_type: node.provider_type.clone(),
                    base_url,
                    api_key,
                    model: target_model.to_string(),
                },
                node: NodeContext {
                    stage_id: stage.id.clone(),
                    node_id: node.id.clone(),
                    name: node.name.clone(),
                    service_id: node.service_id.clone(),
                    requested_model: model.to_string(),
                    priority: node.priority,
                    weight: rule.weight.unwrap_or(node.weight),
                    policy: node.policy.clone(),
                    protocol,
                    deadline: None,
                },
            });
        }
        candidates.sort_by_key(|target| target.node.priority);
        while !candidates.is_empty() {
            let count = candidates
                .iter()
                .take_while(|target| target.node.priority == candidates[0].node.priority)
                .count();
            let mut peers: Vec<_> = candidates.drain(..count).collect();
            match stage.strategy {
                FallbackRoutingStrategy::Ordered => result.extend(peers),
                FallbackRoutingStrategy::RoundRobin => {
                    let identity =
                        format!("{}:{}:{}:{}", key.key_id, stage.id, peers[0].node.priority, model);
                    let mut scheduler = ROUND_ROBIN.lock();
                    let cursor = scheduler.get(&identity).copied().unwrap_or_default();
                    scheduler.put(identity, cursor.wrapping_add(1));
                    let offset = (cursor % peers.len() as u64) as usize;
                    peers.rotate_left(offset);
                    result.extend(peers);
                },
                FallbackRoutingStrategy::Weighted => {
                    while !peers.is_empty() {
                        let total: u64 = peers.iter().map(|p| u64::from(p.node.weight)).sum();
                        let mut ticket = rand::random_range(0..total);
                        let index = peers
                            .iter()
                            .position(|p| {
                                let weight = u64::from(p.node.weight);
                                if ticket < weight {
                                    true
                                } else {
                                    ticket -= weight;
                                    false
                                }
                            })
                            .expect("positive eligible weights");
                        result.push(peers.remove(index));
                    }
                },
            }
        }
    }
    result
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
                .map(|p| p.node.node_id.as_str())
                .collect::<Vec<_>>(),
            ["a", "b", "c"]
        );
        assert_eq!(plan[0].target.model, "alias");
        assert_eq!(plan[0].node.weight, 20);
        assert_eq!(plan[1].target.model, "M");
        assert_eq!(plan[2].target.model, "M");
    }
}
