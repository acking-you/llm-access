//! Model-preserving per-key routing graphs and reusable upstream connections.
use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::KeyReasoningEffort;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Wire protocol exposed by an external service.
pub enum FallbackServiceProtocol {
    #[default]
    /// OpenAI Responses API.
    Responses,
    /// OpenAI Chat Completions API.
    ChatCompletions,
    /// Anthropic Messages API.
    AnthropicMessages,
}

/// Credentials are persisted explicitly, never through public serialization.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FallbackService {
    /// Stable identity, independent of display name.
    pub id: String,
    /// Operator-facing display name.
    pub name: String,
    /// HTTP(S) API base, optionally including a version or gateway path.
    pub base_url: String,
    /// Explicit upstream wire protocol.
    pub protocol: FallbackServiceProtocol,
    #[serde(skip_serializing)]
    /// Private upstream credential; omitted from API responses.
    pub api_key: String,
    /// Whether a credential is stored.
    pub has_api_key: bool,
}

impl std::fmt::Debug for FallbackService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FallbackService")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("base_url", &self.base_url)
            .field("protocol", &self.protocol)
            .field("has_api_key", &!self.api_key.is_empty())
            .finish()
    }
}

impl FallbackService {
    /// Serialize credentials for private durable storage only.
    pub fn storage_value(&self) -> serde_json::Value {
        let mut value = serde_json::to_value(self).expect("service serializes");
        value["api_key"] = self.api_key.clone().into();
        value
    }

    /// Normalize and validate a complete service connection.
    pub fn normalize(mut self) -> Result<Self, &'static str> {
        self.id = self.id.trim().to_string();
        self.name = self.name.trim().to_string();
        self.base_url = self.base_url.trim().trim_end_matches('/').to_string();
        self.api_key = self.api_key.trim().to_string();
        if !valid_id(&self.id) || self.name.is_empty() || self.name.len() > 200 {
            return Err("fallback service requires a stable id and name (up to 200 bytes)");
        }
        let url = url::Url::parse(&self.base_url)
            .map_err(|_| "fallback service base_url must be an HTTP(S) URL")?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(
                "fallback service URL must use HTTP(S), without credentials, query or fragment"
            );
        }
        if self.api_key.is_empty()
            || self.api_key.len() > 8192
            || !self
                .api_key
                .bytes()
                .all(|byte| (0x21..=0x7e).contains(&byte))
        {
            return Err("fallback service API key must be a nonempty HTTP credential");
        }
        self.has_api_key = true;
        Ok(self)
    }
}

/// Validate a catalog replacement, retaining omitted credentials by stable ID.
pub fn normalize_fallback_services(
    services: Vec<FallbackService>,
    previous: &[FallbackService],
) -> Result<Vec<FallbackService>, &'static str> {
    if services.len() > 128 {
        return Err("at most 128 fallback services are allowed");
    }
    let mut ids = BTreeSet::new();
    services
        .into_iter()
        .map(|mut service| {
            if service.api_key.trim().is_empty() {
                if let Some(old) = previous.iter().find(|old| old.id == service.id.trim()) {
                    service.api_key.clone_from(&old.api_key);
                }
            }
            let service = service.normalize()?;
            if !ids.insert(service.id.clone()) {
                return Err("fallback service ids must be unique");
            }
            Ok(service)
        })
        .collect()
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Selection order among eligible nodes at the same priority.
pub enum FallbackRoutingStrategy {
    #[default]
    /// Sample using model-specific effective weights, without replacement.
    Weighted,
    /// Follow the configured node order.
    Ordered,
    /// Rotate the first candidate between requests.
    RoundRobin,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
/// One accepted request model and its optional node-local alias.
pub struct FallbackModelRule {
    /// Original request model accepted by this rule.
    pub model: String,
    /// Optional alias applied only to this node.
    pub upstream_model: Option<String>,
    /// Overrides the node weight for this request model. Never a multiplier.
    pub weight: Option<u32>,
    /// Whether this entry participates in routing.
    pub enabled: bool,
}

impl Default for FallbackModelRule {
    fn default() -> Self {
        Self {
            model: String::new(),
            upstream_model: None,
            weight: None,
            enabled: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
/// Bounded execution policy for one node.
pub struct FallbackNodePolicy {
    /// Accept a new, completed content block when the Key allows it.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub allow_moderation_fallback: bool,
    /// Accept a completed Thinking Guard intervention before any public output.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub allow_thinking_guard_fallback: bool,
    /// Additional same-node attempts, excluding the first attempt.
    pub retries: u8,
    /// Initial retry delay in milliseconds.
    pub retry_delay_ms: u64,
    /// Double the delay per retry, capped at 60 seconds.
    pub exponential_backoff: bool,
    /// Optional deadline for upstream response headers.
    pub headers_timeout_seconds: Option<u64>,
    /// Maximum silence while reading an upstream body.
    pub body_idle_timeout_seconds: u64,
    /// Cumulative node time including retries, backoff and streamed body.
    pub total_timeout_seconds: Option<u64>,
    /// Node override. None preserves custom request parameters or managed key
    /// policy.
    pub reasoning_effort: Option<KeyReasoningEffort>,
    /// Retry statuses. Transport failures are represented as 502/504.
    pub retry_statuses: Vec<u16>,
    /// An empty list follows the current behavior: any failure can fall
    /// through.
    pub fallback_statuses: Vec<u16>,
}

impl Default for FallbackNodePolicy {
    fn default() -> Self {
        Self {
            allow_moderation_fallback: false,
            allow_thinking_guard_fallback: false,
            retries: 0,
            retry_delay_ms: 500,
            exponential_backoff: true,
            headers_timeout_seconds: None,
            body_idle_timeout_seconds: 300,
            total_timeout_seconds: None,
            reasoning_effort: None,
            retry_statuses: vec![429, 500, 502, 503, 504],
            fallback_statuses: Vec::new(),
        }
    }
}

/// A pinned transport and model inside one managed node. These weights are
/// independent of the node's competition with other nodes in its stage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FallbackManagedRoute {
    /// Stable route identity for diagnostics and editing.
    pub id: String,
    /// One concrete transport within the shared Cursor / Grok Build pool.
    pub provider: String,
    /// Model within this transport, optionally with its matching prefix.
    pub model: String,
    #[serde(default = "default_continue_stream")]
    /// Disabled routes do not participate.
    pub enabled: bool,
    /// Relative selection weight; zero disables selection.
    pub weight: u32,
}

impl FallbackManagedRoute {
    /// Pin the transport, including shared names such as grok-4.6. A prefixed
    /// model must belong to this route; validation rejects cross-channel pins.
    pub fn upstream_model(&self) -> String {
        let prefix = match self.provider.as_str() {
            "cursor" => "cursor:",
            "grok" => "grok:",
            _ => "",
        };
        if self.model.contains(':') || prefix.is_empty() {
            self.model.clone()
        } else {
            format!("{prefix}{}", self.model)
        }
    }
}

/// Optional inner routing. None preserves model passthrough/node aliases.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FallbackManagedRouting {
    #[serde(default)]
    /// Selection and failure order within this node.
    pub strategy: FallbackRoutingStrategy,
    /// Independently configured transport/model choices.
    pub routes: Vec<FallbackManagedRoute>,
}

impl FallbackManagedRouting {
    fn validate(&self, provider: &str) -> Result<(), &'static str> {
        if self.routes.is_empty() || self.routes.len() > 8 || provider == "custom" {
            return Err("managed routing requires 1 to 8 routes in a managed node");
        }
        let mut ids = BTreeSet::new();
        let mut models = BTreeSet::new();
        for route in &self.routes {
            let valid_provider = match provider {
                "cursor" => matches!(route.provider.as_str(), "cursor" | "grok"),
                _ => false,
            };
            let valid_prefix = match route.model.split_once(':') {
                None => true,
                Some((prefix, model)) => {
                    !model.is_empty()
                        && match route.provider.as_str() {
                            "cursor" => matches!(
                                prefix,
                                "cursor" | "cursor-agent" | "cursor-plan" | "cursor-ask"
                            ),
                            "grok" => prefix == "grok",
                            _ => false,
                        }
                },
            };
            if !valid_provider
                || !valid_prefix
                || !valid_id(&route.id)
                || !ids.insert(&route.id)
                || !valid_model(&route.model)
                || route.model == "*"
                || !models.insert((route.provider.as_str(), route.upstream_model()))
                || route.weight > 1_000_000
            {
                return Err("managed routes require unique ids/models, matching transports and \
                            weights 0 to 1000000");
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
/// One managed provider or external service in a horizontal stage.
pub struct FallbackNode {
    /// Stable identity, independent of display name.
    pub id: String,
    /// Operator-facing display name.
    pub name: String,
    /// Kiro account pool, managed Cursor / Grok Build pool, or custom service.
    pub provider_type: String,
    /// Reusable connection ID for custom nodes only.
    pub service_id: Option<String>,
    /// Whether this entry participates in routing.
    pub enabled: bool,
    /// Lower numbers are attempted first.
    pub priority: u16,
    /// Default routing weight when a model does not override it.
    pub weight: u32,
    /// Explicit request-model rules.
    pub models: Vec<FallbackModelRule>,
    /// Node retry and timeout policy.
    pub policy: FallbackNodePolicy,
    /// Optional independent model/transport routing inside a managed node.
    pub managed_routing: Option<FallbackManagedRouting>,
}

impl Default for FallbackNode {
    fn default() -> Self {
        Self {
            id: String::new(),
            name: String::new(),
            provider_type: "custom".into(),
            service_id: None,
            enabled: true,
            priority: 0,
            weight: 100,
            models: Vec::new(),
            policy: FallbackNodePolicy::default(),
            managed_routing: None,
        }
    }
}

impl FallbackNode {
    /// Match the original model, preferring an exact rule over managed
    /// wildcard.
    pub fn matching_model(&self, model: &str) -> Option<&FallbackModelRule> {
        if !self.enabled {
            return None;
        }
        // An explicitly disabled exact rule also excludes an otherwise wildcard match.
        self.models
            .iter()
            .find(|rule| rule.model == model)
            .or_else(|| self.models.iter().find(|rule| rule.model == "*"))
            .filter(|rule| rule.enabled && rule.weight.unwrap_or(self.weight) > 0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Horizontal peers with one explicit successor stage.
pub struct FallbackStage {
    /// Stable identity, independent of display name.
    pub id: String,
    /// Operator-facing display name.
    pub name: String,
    #[serde(default)]
    /// Successor after all eligible nodes in this stage fail.
    pub next: Option<String>,
    #[serde(default)]
    /// Selection policy within each priority group.
    pub strategy: FallbackRoutingStrategy,
    /// Horizontal candidate nodes.
    pub nodes: Vec<FallbackNode>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// A connected, acyclic chain of horizontal routing stages.
pub struct FallbackGraph {
    #[serde(default)]
    /// Start at `entry` without an implicit native attempt. Older graphs
    /// keep their original native-first behavior until explicitly converted.
    pub start_from_graph: bool,
    /// ID of the first fallback stage.
    pub entry: String,
    /// Stage definitions; explicit links determine execution order.
    pub stages: Vec<FallbackStage>,
    #[serde(default = "default_continue_stream")]
    /// Whether a failed stream may retry before any thinking, text, or tool
    /// output. Once output is sent, failure is always terminal regardless
    /// of this flag.
    pub continue_after_stream_failure: bool,
}

fn default_continue_stream() -> bool {
    true
}
fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 100
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}
fn valid_model(model: &str) -> bool {
    !model.is_empty() && model.len() <= 200 && model.bytes().all(|byte| byte.is_ascii_graphic())
}

impl FallbackGraph {
    /// Traverse explicit links and reject cycles, missing or unreachable
    /// stages.
    pub fn ordered_stages(&self) -> Result<Vec<&FallbackStage>, &'static str> {
        let mut ordered = Vec::new();
        let mut next = Some(self.entry.as_str());
        while let Some(id) = next {
            if ordered.iter().any(|stage: &&FallbackStage| stage.id == id) {
                return Err("fallback graph contains a cycle");
            }
            let stage = self
                .stages
                .iter()
                .find(|stage| stage.id == id)
                .ok_or("fallback graph references a missing stage")?;
            ordered.push(stage);
            next = stage.next.as_deref();
        }
        if ordered.len() != self.stages.len() {
            return Err("every fallback stage must be connected to the entry");
        }
        Ok(ordered)
    }

    /// Validate topology, model rules and bounded execution policies.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.stages.is_empty() || self.stages.len() > 17 {
            return Err("fallback graph must contain 1 to 16 external stages and optionally one \
                        native stage");
        }
        let mut stage_ids = BTreeSet::new();
        let mut node_ids = BTreeSet::new();
        let mut native_nodes = 0;
        for stage in &self.stages {
            if !valid_id(&stage.id) || !stage_ids.insert(&stage.id) || stage.name.len() > 200 {
                return Err(
                    "fallback stage ids must be valid and unique; names allow up to 200 bytes"
                );
            }
            if stage.nodes.is_empty() || stage.nodes.len() > 16 {
                return Err("each fallback stage must contain 1 to 16 nodes");
            }
            for node in &stage.nodes {
                if !valid_id(&node.id) || !node_ids.insert(&node.id) || node.name.len() > 200 {
                    return Err("fallback node ids must be valid and globally unique");
                }
                if !matches!(
                    node.provider_type.as_str(),
                    "kiro" | "cursor" | "custom"
                ) {
                    return Err(
                        "fallback provider must be kiro, cursor or custom"
                    );
                }
                if node.provider_type == "kiro" {
                    native_nodes += 1;
                    if !self.start_from_graph
                        || native_nodes > 1
                        || stage.nodes.len() != 1
                        || node.managed_routing.is_some()
                        || node.policy != FallbackNodePolicy::default()
                        || node.models
                            != vec![FallbackModelRule {
                                model: "*".into(),
                                ..Default::default()
                            }]
                        || node.weight != 100
                        || node.priority != 0
                    {
                        return Err("native pool must be a single, unique stage in an \
                                    explicit-entry graph, inheriting account-pool policy");
                    }
                }
                if node.provider_type == "custom" {
                    if !node.service_id.as_deref().is_some_and(valid_id) {
                        return Err("custom fallback nodes require a service id");
                    }
                } else if node.service_id.is_some() {
                    return Err("managed fallback nodes cannot specify custom service credentials");
                }
                if node.weight > 1_000_000 || node.models.is_empty() || node.models.len() > 256 {
                    return Err(
                        "fallback node requires 1 to 256 model rules and weight 0 to 1000000"
                    );
                }
                let mut models = BTreeSet::new();
                for rule in &node.models {
                    if !valid_model(&rule.model)
                        || !models.insert(&rule.model)
                        || (node.provider_type == "custom" && rule.model == "*")
                        || rule
                            .upstream_model
                            .as_deref()
                            .is_some_and(|alias| !valid_model(alias) || alias == "*")
                        || rule.weight.is_some_and(|weight| weight > 1_000_000)
                    {
                        return Err("model rules require unique exact model ids, valid aliases \
                                    and weights; custom nodes cannot use *");
                    }
                }
                if let Some(routing) = &node.managed_routing {
                    routing.validate(&node.provider_type)?;
                    if node.models.iter().any(|rule| rule.upstream_model.is_some()) {
                        return Err(
                            "managed inner routing supplies its own models; remove node aliases"
                        );
                    }
                }
                let policy = &node.policy;
                if policy.retries > 5
                    || policy.retry_delay_ms > 60_000
                    || policy
                        .headers_timeout_seconds
                        .is_some_and(|seconds| !(1..=600).contains(&seconds))
                    || !(1..=3600).contains(&policy.body_idle_timeout_seconds)
                    || policy
                        .total_timeout_seconds
                        .is_some_and(|seconds| !(1..=3600).contains(&seconds))
                    || policy.retry_statuses.len() > 64
                    || policy.fallback_statuses.len() > 64
                    || policy
                        .retry_statuses
                        .iter()
                        .chain(&policy.fallback_statuses)
                        .any(|status| !(400..=599).contains(status) || *status == 499)
                {
                    return Err("fallback node retry, timeout or status policy is outside its \
                                allowed range");
                }
            }
        }
        if self.stages.len() - native_nodes > 16 {
            return Err("at most 16 external fallback stages are allowed");
        }
        if node_ids.len() - native_nodes > 64 {
            return Err("at most 64 fallback nodes are allowed");
        }
        self.ordered_stages()?;
        Ok(())
    }

    /// Upper bound on node attempts, including configured retries.
    pub fn attempt_capacity(&self) -> usize {
        self.stages
            .iter()
            .flat_map(|stage| &stage.nodes)
            .map(|node| {
                (usize::from(node.policy.retries) + 1)
                    * node
                        .managed_routing
                        .as_ref()
                        .map_or(1, |routing| routing.routes.len())
            })
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn graph() -> FallbackGraph {
        serde_json::from_value(serde_json::json!({"entry":"a","stages":[{
            "id":"a","name":"First","nodes":[{"id":"n","service_id":"s",
            "models":[{"model":"M","weight":20,"upstream_model":"alias"}]}]}]}))
        .expect("valid test fixture")
    }

    #[test]
    fn weight_override_and_model_allowlist_are_exact() {
        let graph = graph();
        graph.validate().expect("valid test fixture");
        let node = &graph.stages[0].nodes[0];
        assert_eq!(
            node.matching_model("M")
                .expect("valid test fixture")
                .weight
                .unwrap_or(node.weight),
            20
        );
        assert!(node.matching_model("alias").is_none());
        assert!(node.matching_model("m").is_none());
    }

    #[test]
    fn malformed_graphs_are_rejected_before_dispatch() {
        let mut graph = graph();
        graph.stages[0].next = Some("a".into());
        assert!(graph.validate().is_err());
        graph.stages[0].next = Some("missing".into());
        assert!(graph.validate().is_err());
        graph.stages[0].next = None;
        let mut extra = graph.stages[0].clone();
        extra.id = "b".into();
        extra.nodes[0].id = "other".into();
        graph.stages.push(extra);
        assert!(graph.validate().is_err());
        graph.stages[0].next = Some("b".into());
        assert!(graph.validate().is_ok());
        graph.stages[1].nodes[0].models[0].model = "*".into();
        assert!(graph.validate().is_err());
    }

    #[test]
    fn explicit_entry_native_pool_is_unique_and_round_trips() {
        let mut graph = graph();
        assert!(!graph.start_from_graph, "old JSON retains implicit native entry");
        graph.start_from_graph = true;
        graph.stages[0].next = Some("native".into());
        graph.stages.push(serde_json::from_value(serde_json::json!({
            "id":"native","name":"Kiro","nodes":[{"id":"native-node","provider_type":"kiro","models":[{"model":"*"}]}]
        })).expect("native fixture"));
        graph.validate().expect("custom then native");
        let saved = serde_json::to_string(&graph).expect("serialize");
        assert_eq!(serde_json::from_str::<FallbackGraph>(&saved).expect("reload"), graph);
        for patch in [
            serde_json::json!({"weight":5}),
            serde_json::json!({"policy":{"retries":1}}),
            serde_json::json!({"models":[{"model":"M"}]}),
            serde_json::json!({"service_id":"s"}),
        ] {
            let mut value = serde_json::to_value(&graph).expect("value");
            value["stages"][1]["nodes"][0]
                .as_object_mut()
                .expect("node")
                .extend(patch.as_object().expect("patch").clone());
            assert!(serde_json::from_value::<FallbackGraph>(value)
                .expect("deserialize")
                .validate()
                .is_err());
        }
        let duplicate = graph.stages[1].nodes[0].clone();
        graph.stages[0].nodes.push(duplicate);
        assert!(graph.validate().is_err());
    }

    #[test]
    fn service_secret_is_redacted_but_durable_and_sparse_edits_keep_it() {
        let service = FallbackService {
            id: "s".into(),
            name: "Service".into(),
            base_url: "http://127.0.0.1:8080/v1".into(),
            api_key: "test-secret".into(),
            ..Default::default()
        }
        .normalize()
        .expect("valid test fixture");
        assert!(!format!("{service:?}").contains("test-secret"));
        assert!(!serde_json::to_string(&service)
            .expect("valid test fixture")
            .contains("test-secret"));
        let stored: FallbackService =
            serde_json::from_value(service.storage_value()).expect("valid test fixture");
        assert_eq!(stored, service);
        let mut edited = service.clone();
        edited.api_key.clear();
        edited.name = "Renamed".into();
        let saved =
            normalize_fallback_services(vec![edited], &[service]).expect("valid test fixture");
        assert_eq!(saved[0].api_key, "test-secret");
        assert_eq!(saved[0].name, "Renamed");
    }
}

#[cfg(test)]
mod managed_tests {
    use super::*;
    #[test]
    fn inner_routes_reject_cross_pool_models_and_ambiguous_aliases() {
        let mut graph = tests::graph();
        let node = &mut graph.stages[0].nodes[0];
        node.provider_type = "cursor".into();
        node.service_id = None;
        node.managed_routing = Some(FallbackManagedRouting {
            strategy: FallbackRoutingStrategy::Weighted,
            routes: vec![FallbackManagedRoute {
                id: "grok".into(),
                provider: "grok".into(),
                model: "grok-4.6".into(),
                enabled: true,
                weight: 100,
            }],
        });
        assert!(graph.validate().is_err(), "inner models cannot silently override an alias");
        graph.stages[0].nodes[0].models[0].upstream_model = None;
        graph.validate().expect("valid inner routing");
        let route = &mut graph.stages[0].nodes[0]
            .managed_routing
            .as_mut()
            .expect("routing")
            .routes[0];
        route.model = "cursor:grok-4.6".into();
        assert!(graph.validate().is_err(), "Grok Build cannot use a Cursor pin");
        graph.stages[0].nodes[0].provider_type = "custom".into();
        assert!(graph.validate().is_err(), "wrong pool");
    }
}
