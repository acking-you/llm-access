//! Resolve a graph against the immutable caller model before any alias is
//! applied.
use std::{num::NonZeroUsize, sync::LazyLock};

use llm_access_core::store::{
    FallbackNodePolicy, FallbackRoutingStrategy, FallbackServiceProtocol, FamilyMapping,
    ModelFamily,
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
    node_id: Option<String>,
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
    pub mapped_family: Option<ModelFamily>,
    pub priority: u16,
    pub strategy: FallbackRoutingStrategy,
    pub weight: u32,
    pub policy: FallbackNodePolicy,
    pub protocol: Option<FallbackServiceProtocol>,
    pub deadline: Option<tokio::time::Instant>,
}

#[derive(Clone)]
pub(super) struct ManagedRoute {
    pub id: String,
    pub provider: String,
    pub weight: u32,
    pub target: ModerationFallbackTarget,
}

#[derive(Clone)]
pub(super) struct ResolvedTarget {
    pub managed_routes: Vec<ManagedRoute>,
    pub managed_strategy: FallbackRoutingStrategy,
    pub target: ModerationFallbackTarget,
    pub node: Option<NodeContext>,
}

pub(super) fn resolve(
    config: &AdminRuntimeConfig,
    key: &AuthenticatedKey,
    model: &str,
) -> Vec<ResolvedTarget> {
    let Some(graph) = &key.fallback.graph else {
        return Vec::new();
    };
    let Ok(stages) = graph.ordered_stages() else {
        return Vec::new();
    };
    let mut result = Vec::new();
    let family = ModelFamily::of(model);
    for stage in stages {
        let mut candidates = Vec::new();
        for node in &stage.nodes {
            let Some(rule) = node.matching_model(model) else {
                continue;
            };
            // Explicit aliases and weighted inner transport pins are authoritative.
            // Family rules never add a route or make a disabled node eligible.
            let mapped = family.and_then(|family| {
                if rule.upstream_model.is_some() || node.managed_routing.is_some() || node.provider_type == "kiro" {
                    return None;
                }
                let service;
                let destination = if let Some(id) = &node.service_id {
                    service = format!("custom:{id}");
                    &service
                } else {
                    &node.provider_type
                };
                FamilyMapping::find(&config.fallback_model_mappings, destination, family)
            });
            let target_model = rule.upstream_model.as_deref().or(mapped).unwrap_or(model);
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
                let (base, key) = crate::fallback_service::managed_endpoint(
                    config,
                    &node.provider_type,
                    target_model,
                );
                (base.to_owned(), key.to_owned(), None)
            };
            let managed_routes = node
                .managed_routing
                .as_ref()
                .map(|routing| {
                    routing
                        .routes
                        .iter()
                        .filter(|route| route.enabled && route.weight > 0)
                        .map(|route| {
                            let model = route.upstream_model();
                            let (base_url, api_key) = crate::fallback_service::managed_endpoint(
                                config,
                                &node.provider_type,
                                &model,
                            );
                            ManagedRoute {
                                id: route.id.clone(),
                                provider: route.provider.clone(),
                                weight: route.weight,
                                target: ModerationFallbackTarget {
                                    provider_type: node.provider_type.clone(),
                                    base_url: base_url.to_owned(),
                                    api_key: api_key.to_owned(),
                                    model,
                                },
                            }
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            if node.managed_routing.is_some() && managed_routes.is_empty() {
                continue;
            }
            candidates.push(ResolvedTarget {
                managed_routes,
                managed_strategy: node
                    .managed_routing
                    .as_ref()
                    .map_or(FallbackRoutingStrategy::Ordered, |routing| routing.strategy),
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
                    mapped_family: mapped.and(family),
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
    // Weighted/ordered routing needs no scheduler strings or cache entry.
    let identity = (first.strategy == FallbackRoutingStrategy::RoundRobin && targets.len() > 1)
        .then(|| RoundRobinKey {
            key_id: key_id.to_owned(),
            stage_id: first.stage_id.clone(),
            priority: first.priority,
            model: first.requested_model.clone(),
            node_id: None,
        });
    order_candidates(first.strategy, identity, targets, |target| {
        target.node.as_ref().expect("graph node").weight
    });
}

/// Separate scheduling domains prevent inner routes from changing outer node
/// probability, or from consuming turns before their node is actually reached.
pub(super) fn order_managed_routes(key_id: &str, target: &mut ResolvedTarget) {
    let Some(node) = &target.node else {
        return;
    };
    let identity = (target.managed_strategy == FallbackRoutingStrategy::RoundRobin
        && target.managed_routes.len() > 1)
        .then(|| RoundRobinKey {
            key_id: key_id.to_owned(),
            stage_id: node.stage_id.clone(),
            priority: node.priority,
            model: node.requested_model.clone(),
            node_id: Some(node.node_id.clone()),
        });
    order_candidates(target.managed_strategy, identity, &mut target.managed_routes, |route| {
        route.weight
    });
}

fn order_candidates<T>(
    strategy: FallbackRoutingStrategy,
    identity: Option<RoundRobinKey>,
    candidates: &mut [T],
    weight: impl Fn(&T) -> u32,
) {
    if candidates.len() < 2 {
        return;
    }
    match strategy {
        FallbackRoutingStrategy::Ordered => {},
        FallbackRoutingStrategy::RoundRobin => {
            let identity = identity.expect("multi-candidate round robin has an identity");
            let offset = {
                let mut scheduler = ROUND_ROBIN.lock();
                let cursor = scheduler.get(&identity).copied().unwrap_or_default();
                scheduler.put(identity, cursor.wrapping_add(1));
                (cursor % candidates.len() as u64) as usize
            };
            candidates.rotate_left(offset);
        },
        FallbackRoutingStrategy::Weighted => {
            // Sample without replacement; failures visit each remaining route once.
            for start in 0..candidates.len().saturating_sub(1) {
                let peers = &mut candidates[start..];
                let total: u64 = peers.iter().map(|peer| u64::from(weight(peer))).sum();
                let mut ticket = rand::random_range(0..total);
                let index = peers
                    .iter()
                    .position(|peer| {
                        let weight = u64::from(weight(peer));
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
    fn model_family_aliases_only_affect_matching_unpinned_nodes_at_the_selected_destination() {
        let mut key = super::super::tests::test_key();
        key.fallback.graph = Some(serde_json::from_value(json!({"entry":"one","stages":[
            {"id":"one","name":"First","nodes":[
                {"id":"pinned","provider_type":"cursor","models":[{"model":"*","upstream_model":"grok-4.7"}]},
                {"id":"managed","provider_type":"cursor","models":[{"model":"*"}]},
                {"id":"service","provider_type":"custom","service_id":"ext","models":[{"model":"gpt-5.6-sol"}]},
                {"id":"later","provider_type":"cursor","models":[{"model":"alias"}]}
            ]}]})).expect("graph"));
        key.fallback.targets.clear();
        let config = AdminRuntimeConfig {
            fallback_model_mappings: vec![
                FamilyMapping {
                    destination: "cursor".into(),
                    family: ModelFamily::GptSol,
                    target: "alias".into(),
                },
                FamilyMapping {
                    destination: "custom:ext".into(),
                    family: ModelFamily::GptSol,
                    target: "local".into(),
                },
            ],
            ..Default::default()
        };
        let targets = resolve(&config, &key, "gpt-5.6-sol");
        assert_eq!(
            targets
                .iter()
                .map(|t| t.target.model.as_str())
                .collect::<Vec<_>>(),
            ["grok-4.7", "alias", "local"]
        );
        assert_eq!(
            targets[1].node.as_ref().expect("node").mapped_family,
            Some(ModelFamily::GptSol)
        );
        assert_eq!(resolve(&config, &key, "gpt-5.6-luna")[1].target.model, "gpt-5.6-luna");
    }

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
        key.fallback.graph = Some(graph);
        key.fallback.targets.clear();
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

#[cfg(test)]
mod managed_tests {
    use super::*;
    fn plan(strategy: &str) -> Vec<ResolvedTarget> {
        let mut key = super::super::tests::test_key();
        key.fallback.graph = Some(serde_json::from_value(json!({"entry":"stage","stages":[{
            "id":"stage","name":"Stage","nodes":[{"id":"managed","provider_type":"cursor","weight":37,
                "models":[{"model":"M"}],"managed_routing":{"strategy":strategy,"routes":[
                    {"id":"build","provider":"grok","model":"grok-4.6","weight":1},
                    {"id":"cursor","provider":"cursor","model":"grok-4.6","weight":3},
                    {"id":"disabled","provider":"grok","model":"grok-4.20","weight":0}
                ]}}]}]})).expect("graph"));
        resolve(&AdminRuntimeConfig::default(), &key, "M")
    }
    #[test]
    fn managed_weights_are_independent_and_transport_is_pinned() {
        let mut targets = plan("weighted");
        assert_eq!(targets.len(), 1);
        let target = &mut targets[0];
        assert_eq!(target.node.as_ref().expect("node").weight, 37);
        assert_eq!(target.managed_routes.len(), 2);
        assert_eq!(target.managed_routes[0].target.model, "grok:grok-4.6");
        assert_eq!(target.managed_routes[1].target.model, "cursor:grok-4.6");
        let mut build = 0;
        for _ in 0..10_000 {
            order_managed_routes("inner-weight-test", target);
            build += usize::from(target.managed_routes[0].id == "build");
        }
        assert!((2000..3000).contains(&build), "1:3 weight distribution: {build}");
    }
    #[test]
    fn managed_round_robin_is_separate_from_outer_node_rotation() {
        let key = "inner-round-robin-test";
        let mut first = plan("round_robin");
        order_group(key, &mut first);
        order_managed_routes(key, &mut first[0]);
        let mut second = plan("round_robin");
        order_group(key, &mut second);
        order_managed_routes(key, &mut second[0]);
        assert_ne!(first[0].managed_routes[0].id, second[0].managed_routes[0].id);
        assert_eq!(second[0].node.as_ref().expect("node").requested_model, "M");
    }
}
