//! Partition only the key's already-resolved graph. Stored hints contain
//! hashes, never URLs or credentials and cannot add a destination.
use serde::{Deserialize, Serialize};

use super::{graph::ResolvedTarget, protected::is_grok, *};
use crate::provider::kiro_session_affinity::scoped_hash;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::provider) struct Destination {
    node: String,
    route: String,
    pub(in crate::provider) grok: bool,
}

fn node_key(entry: &ResolvedTarget) -> String {
    match &entry.node {
        Some(n) => scoped_hash(&[
            "graph",
            &n.stage_id,
            &n.node_id,
            n.service_id.as_deref().unwrap_or(""),
            &entry.target.provider_type,
        ]),
        None => scoped_hash(&["legacy", &entry.target.provider_type, &entry.target.model]),
    }
}

pub(super) fn destination(entry: &ResolvedTarget, index: usize) -> Destination {
    let (route, target) = entry
        .managed_routes
        .get(index)
        .map_or(("", &entry.target), |managed| (managed.id.as_str(), &managed.target));
    Destination {
        node: node_key(entry),
        route: scoped_hash(&[route, &target.provider_type, &target.model]),
        grok: is_grok(&target.model),
    }
}

#[derive(Clone, Default)]
pub(in crate::provider) enum Selection {
    #[default]
    All,
    Prefer(Destination),
    Exclude(Destination),
    Before(Destination),
    After(Destination),
    Protected,
}

impl ModerationFallbackConfig {
    pub(super) fn take_targets(&mut self) -> Vec<ResolvedTarget> {
        self.graph.take().unwrap_or_else(|| {
            std::iter::once(ModerationFallbackTarget {
                provider_type: self.provider_type.clone(),
                base_url: self.base_url.clone(),
                api_key: self.api_key.clone(),
                model: self.model.clone(),
            })
            .chain(std::mem::take(&mut self.additional_targets))
            .map(|target| graph::ResolvedTarget {
                target,
                node: None,
                managed_routes: Vec::new(),
                managed_strategy: Default::default(),
            })
            .collect()
        })
    }

    // Keep the implicit protected node in place even if the only Grok
    // destination has been taken out of the chain for this turn.
    pub(in crate::provider) fn remaining(
        mut self,
        preferred: &Destination,
        protected: bool,
    ) -> Option<Vec<Selection>> {
        let targets = self.take_targets();
        let index = targets
            .iter()
            .position(|entry| matching(entry, preferred).is_some())?;
        let keep = |entry: &ResolvedTarget| node_key(entry) != preferred.node;
        let others = targets.iter().filter(|entry| keep(entry));
        let more_grok = others.clone().any(|entry| {
            (0..entry.managed_routes.len().max(1)).any(|i| destination(entry, i).grok)
        });
        let mut rest = Vec::new();
        if preferred.grok && protected && !more_grok {
            if targets[..index].iter().any(keep) {
                rest.push(Selection::Before(preferred.clone()));
            }
            rest.push(Selection::Protected);
            if targets[index + 1..].iter().any(keep) {
                rest.push(Selection::After(preferred.clone()));
            }
        } else if others.count() > 0 {
            rest.push(Selection::Exclude(preferred.clone()));
        }
        Some(rest)
    }

    pub(in crate::provider) fn select(&mut self, selection: &Selection) {
        let preferred = match selection {
            Selection::All | Selection::Protected => return,
            Selection::Before(p)
            | Selection::After(p)
            | Selection::Exclude(p)
            | Selection::Prefer(p) => p,
        };
        let mut targets = self.take_targets();
        let mut passed = false;
        targets.retain_mut(|entry| {
            if node_key(entry) != preferred.node {
                return match selection {
                    Selection::Before(_) => !passed,
                    Selection::After(_) => passed,
                    Selection::Exclude(_) => true,
                    _ => false,
                };
            }
            if passed || !matches!(selection, Selection::Prefer(_)) {
                passed = true;
                return false;
            }
            let Some(index) = matching(entry, preferred) else { return false };
            passed = true;
            if !entry.managed_routes.is_empty() {
                entry.managed_routes = vec![entry.managed_routes.swap_remove(index)];
            }
            if let Some(node) = &mut entry.node {
                node.policy.retries = 0;
            }
            true
        });
        self.graph = Some(targets);
    }
}

fn matching(entry: &ResolvedTarget, preferred: &Destination) -> Option<usize> {
    if node_key(entry) != preferred.node {
        return None;
    }
    (0..entry.managed_routes.len().max(1)).find(|i| &destination(entry, *i) == preferred)
}
