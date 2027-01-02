//! Split explicit graphs at the native pool boundary. External stages continue
//! using the graph scheduler; native account retries retain their existing
//! owner.
use std::collections::VecDeque;

use llm_access_core::store::{AuthenticatedKey, FallbackGraph};
use serde_json::{json, Value};

#[derive(Clone)]
pub(in crate::provider) enum Segment {
    Continuation(super::super::liftgate::Continuation),
    Native(Option<Value>),
    Sol,
    PreferredSol,
    External(Option<FallbackGraph>),
    Selected(Option<FallbackGraph>, super::super::moderation_fallback::priority::Selection),
}

impl Segment {
    pub(in crate::provider) fn is_native(&self) -> bool {
        matches!(self, Self::Native(_) | Self::Sol | Self::PreferredSol)
    }
}

pub(in crate::provider) fn plan(key: &AuthenticatedKey) -> Result<VecDeque<Segment>, &'static str> {
    let Some(graph) = key.fallback.graph.as_ref().filter(|g| g.start_from_graph) else {
        return Ok(VecDeque::from([
            Segment::Native(None),
            Segment::External(key.fallback.graph.clone()),
        ]));
    };
    graph.validate()?;
    let mut result = VecDeque::new();
    let mut stages = Vec::new();
    let flush = |stages: &mut Vec<llm_access_core::store::FallbackStage>,
                 result: &mut VecDeque<Segment>| {
        if stages.is_empty() {
            return;
        }
        stages.last_mut().expect("nonempty").next = None;
        result.push_back(Segment::External(Some(FallbackGraph {
            start_from_graph: true,
            entry: stages[0].id.clone(),
            stages: std::mem::take(stages),
            continue_after_stream_failure: graph.continue_after_stream_failure,
        })));
    };
    for stage in graph.ordered_stages()? {
        if let Some(node) = stage
            .nodes
            .iter()
            .find(|n| n.provider_type == key.provider_type)
        {
            flush(&mut stages, &mut result);
            if node.enabled {
                result.push_back(Segment::Native(Some(json!({
                    "stage_id": stage.id, "node_id": node.id, "node_name": node.name,
                    "provider_type": key.provider_type, "native_account_pool": true,
                }))));
            }
        } else {
            stages.push(stage.clone());
        }
    }
    flush(&mut stages, &mut result);
    Ok(result)
}
