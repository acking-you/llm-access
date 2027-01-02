//! Prefer only a destination observed on a completed request. Hints select
//! from the new authorized plan and never convey permits or review results.
use llm_access_handoff::Ledger;
use serde::{Deserialize, Serialize};

use super::*;
use crate::provider::{
    kiro_session_affinity::{scoped_hash, KiroSessionAffinity},
    liftgate,
    moderation_fallback::{
        priority::{Destination, Selection},
        ModerationFallbackConfig,
    },
};

const MAX_AGE_MS: i64 = 30 * 60 * 1000;

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Node {
    Kiro,
    Liftgate,
    External(Destination),
    Sol,
}

impl Node {
    fn label(&self) -> &'static str {
        match self {
            Self::Kiro => "kiro",
            Self::Liftgate => "liftgate",
            Self::External(node) if node.grok => "grok",
            Self::External(_) => "external",
            Self::Sol => "sol",
        }
    }

    fn final_node(detail: &Value) -> Option<Self> {
        if detail["chain_synthetic"] == true || detail["review_fallback"].is_object() {
            return None;
        }
        if detail["sol_pool_fallback"].is_object() {
            return (detail["sol_pool_fallback"]["sent"] == true).then_some(Self::Sol);
        }
        let fallback = &detail["moderation_fallback"];
        if fallback["target_provider"] == liftgate::PROVIDER {
            return (fallback["attempted"] == true && detail["liftgate_recovery"]["stage"] != "P3")
                .then_some(Self::Liftgate);
        }
        if fallback["attempted"] == true {
            return serde_json::from_value(
                detail["moderation_fallback_chain"]["destination"].clone(),
            )
            .ok()
            .map(Self::External);
        }
        Some(Self::Kiro)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Last {
    usage: String,
    node: Node,
    at: i64,
}

impl Last {
    fn parse(raw: &str) -> Option<Self> {
        let (_, value) = raw.split_once(' ')?;
        let result: Self = serde_json::from_str(value).ok()?;
        let age = chrono::Utc::now()
            .timestamp_millis()
            .checked_sub(result.at)?;
        ((0..MAX_AGE_MS).contains(&age)
            && result.usage.starts_with("llm-usage-")
            && result.usage.len() <= 96
            && result
                .usage
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-'))
        .then_some(result)
    }
}

#[derive(Clone)]
pub(in crate::provider) struct Hint {
    store: Arc<KiroSessionAffinity>,
    session: Option<String>,
    owner: String,
    previous: Option<Last>,
    report: Value,
}

fn issued(owner: &str, usage: &str) -> String {
    format!("node-issued:{}", scoped_hash(&[owner, usage]))
}

impl Hint {
    pub(super) async fn lookup(
        store: &Arc<KiroSessionAffinity>,
        ledger: &Ledger,
        key: &str,
        headers: &axum::http::HeaderMap,
        wire: &Value,
        usage: &str,
        continuation: Option<&liftgate::Continuation>,
    ) -> Self {
        let origin = ledger.routing_context(key, headers, wire).await;
        let owner = scoped_hash(&[key, wire["model"].as_str().unwrap_or_default()]);
        let session = origin
            .session
            .map(|scope| format!("node-session:{}", scoped_hash(&[&owner, &scope])));
        let mut hint = Self {
            store: store.clone(),
            session,
            owner,
            previous: None,
            report: json!({"priority":false, "reason":"no_session"}),
        };
        if let Some(link) = continuation {
            let previous = link.report();
            hint.report = json!({"priority":true,"node":"liftgate","reason":previous["reason"],
                "source_usage_id":previous["source_usage_id"],"age_ms":previous["age_ms"]});
            return hint;
        }
        let lookup = if origin.has_return {
            let Some(parent) = origin.parent.as_deref() else {
                hint.report["reason"] = json!("unverified_return");
                return hint;
            };
            issued(&hint.owner, parent)
        } else if let Some(session) = hint.session.as_ref() {
            session.clone()
        } else {
            return hint;
        };
        let (raw, degraded) = store.destination(&lookup).await;
        let previous = raw.as_deref().and_then(Last::parse).filter(|last| {
            usage != last.usage && origin.parent.as_ref().is_none_or(|p| p == &last.usage)
        });
        hint.report =
            json!({"priority":false,"reason":"no_recent_success","cache_degraded":degraded});
        if let Some(prev) = previous {
            let reason = if origin.has_return { "verified_origin" } else { "last_success" };
            let age = chrono::Utc::now()
                .timestamp_millis()
                .saturating_sub(prev.at);
            hint.report = json!({"priority":false, "reason":reason, "node":prev.node.label(),
                "source_usage_id":prev.usage, "age_ms":age,"cache_degraded":degraded});
            if origin.has_return && matches!(prev.node, Node::Liftgate) {
                // The native waiter needs its own one-shot, exact batch
                // proof. A general conversation hint cannot replace it.
                hint.report["reason"] = json!("waiter_not_verified");
            } else {
                hint.previous = Some(prev);
            }
        }
        hint
    }

    pub(super) fn prioritize(
        &mut self,
        config: &AdminRuntimeConfig,
        key: &AuthenticatedKey,
        model: &str,
        segments: &mut VecDeque<Segment>,
    ) -> bool {
        let Some(last) = &self.previous else { return false };
        let available = liftgate::priority_available();
        let first = match &last.node {
            Node::Kiro => {
                self.report["reason"] = json!("primary");
                return false;
            },
            Node::Sol => segments
                .iter()
                .position(|s| matches!(s, Segment::Sol))
                .and_then(|index| segments.remove(index))
                .map(|_| Segment::PreferredSol),
            Node::Liftgate
                if available
                    && segments.iter().any(|s| matches!(s, Segment::External(_)))
                    && ModerationFallbackConfig::for_key(config, key, model).includes_grok() =>
            {
                Some(Segment::Selected(key.fallback.graph.clone(), Selection::Protected))
            },
            Node::Liftgate => None,
            Node::External(target) => {
                let selected = segments.iter().enumerate().find_map(|(index, segment)| {
                    let Segment::External(graph) = segment else {
                        return None;
                    };
                    let mut scoped = key.clone();
                    scoped.fallback.graph = graph.clone();
                    let rest = ModerationFallbackConfig::for_key(config, &scoped, model)
                        .remaining(target, available)?;
                    Some((index, graph.clone(), rest))
                });
                selected.map(|(index, graph, rest)| {
                    segments.remove(index);
                    for selection in rest.into_iter().rev() {
                        segments.insert(index, Segment::Selected(graph.clone(), selection));
                    }
                    Segment::Selected(graph, Selection::Prefer(target.clone()))
                })
            },
        };
        if let Some(first) = first {
            self.report["priority"] = json!(true);
            segments.push_front(first);
            true
        } else {
            self.report["reason"] = json!(if matches!(last.node, Node::Liftgate) && !available {
                "window_closed"
            } else {
                "not_eligible"
            });
            false
        }
    }

    pub(super) fn complete(&mut self, last: &Value, usage: &str, has_tool: bool) {
        let Some(node) = Node::final_node(&last["routing_diagnostics_json"]) else {
            return;
        };
        self.report["completed_node"] = json!(node.label());
        if self.session.is_none() && !has_tool {
            return;
        }
        let now = chrono::Utc::now();
        let value = Last {
            usage: usage.to_owned(),
            node,
            at: now.timestamp_millis(),
        };
        let Ok(data) = serde_json::to_string(&value) else {
            return;
        };
        let value = format!("{:020} {data}", now.timestamp_micros());
        if has_tool {
            self.store
                .publish_destination(issued(&self.owner, usage), value.clone());
        }
        if let Some(session) = &self.session {
            self.store.publish_destination(session.clone(), value);
        }
    }

    pub(super) fn diagnostics(&self, attempts: &mut [Value]) -> Value {
        let mut report = self.report.clone();
        if report["priority"] == true {
            if let Some((first, remaining)) = attempts.split_first_mut() {
                report["status_code"] = first["status_code"].clone();
                report["resumed_chain"] = json!(!remaining.is_empty());
                report["excluded"] = json!(!remaining.is_empty());
                first["routing_diagnostics_json"]["session_priority"] = report.clone();
            }
        }
        report
    }
}
