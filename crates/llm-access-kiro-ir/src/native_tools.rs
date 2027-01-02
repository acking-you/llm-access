//! Request-local tool bindings shared by both Kiro transports.
//!
//! Bind only declared, schema-compatible client functions. Local execution,
//! hosted search, tool IDs, tool results and caller authorization are outside
//! this module. Unknown names never become Kiro capabilities.

mod binding;
mod claude;
mod client;
mod verified;
pub use claude::{ClaudeCatalog, ClaudeDeclaration};
pub use verified::{DeclarationIssue, Inspection, VerifiedCatalog};
mod rules;
mod stream;
#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, OnceLock,
    },
};

use llm_access_kiro_wire::wire::ToolUseEntry;
use serde_json::{json, Value};
pub use stream::ToolStream;

use self::binding::Binding;
use crate::{AssistantPart, Conversation, Turn};

#[derive(Default)]
struct Plan {
    claude: Option<claude::Policy>,
    declared: usize,
    compiled: usize,
    names: HashSet<String>,
    bindings: Vec<Binding>,
    client: Vec<client::ClientFunction>,
    client_restored: AtomicUsize,
    skipped: BTreeMap<&'static str, usize>,
    restored: AtomicUsize,
    rejected: OnceLock<&'static str>,
}

/// Shared only between attempts of this request. Custom schema validators
/// stay in memory and are never serialized into Usage.
#[derive(Clone, Default)]
pub struct ToolBridge(Option<Arc<Plan>>);

impl ToolBridge {
    /// True when the Claude business pool compiled every declaration.
    pub fn is_claude_catalog(&self) -> bool {
        self.0.as_ref().is_some_and(|p| p.claude.is_some())
    }

    /// Excludes hosted, forced-off, history-only and structured-output tools.
    pub fn has_claude_client_tools(&self) -> bool {
        self.0.as_ref().is_some_and(|plan| {
            plan.claude.is_some()
                && (plan.bindings.iter().any(|b| plan.names.contains(b.target))
                    || plan.client.iter().any(|t| plan.names.contains(t.target())))
        })
    }

    /// Resolve an exact original declaration, without accepting aliases
    /// inferred from a caller-provided namespace.
    pub fn alias(&self, client: &str) -> Option<&'static str> {
        let plan = self.0.as_ref()?;
        plan.bindings
            .iter()
            .find(|b| b.qualified == client)
            .map(|b| b.target)
            .or_else(|| plan.client.iter().find(|c| c.qualified == client)?.alias())
    }

    /// Bounded receipt. Only reviewed rule constants may appear by name.
    pub fn receipt(&self) -> Option<Value> {
        let data = self.0.as_ref()?;
        let mut receipt = json!({
            "version":1,"declared":data.declared,
            "mapped":data.bindings.len(),"bindings":data.bindings,
            "skipped":data.skipped,"restored":data.restored.load(Ordering::Relaxed),
            "failure":data.rejected.get()
        });
        if let Some(policy) = &data.claude {
            receipt["version"] = json!(2);
            receipt["policy"] = json!("claude_builtin_mcp");
            receipt["mcp"] = json!(data.client.len());
            receipt["mcp_restored"] = json!(data.client_restored.load(Ordering::Relaxed));
            receipt["excluded"] = json!(policy.excluded.len());
            receipt["history_only"] = json!(policy.history.len());
            receipt["hosted"] = json!(usize::from(policy.hosted));
            receipt["excluded_reasons"] = json!(policy.reasons);
        } else if !data.client.is_empty() {
            receipt["custom"] = json!(data.client.len());
            if data.client.iter().any(|c| c.alias().is_some()) {
                receipt["client_web_search"] = json!(true);
            }
            receipt["custom_restored"] = json!(data.client_restored.load(Ordering::Relaxed));
        }
        Some(receipt)
    }

    /// Apply the exact same plan on a second lowering of the same request
    /// (e.g. model policy fallback). Refuse an inconsistent tool catalog.
    pub fn apply_again(&self, conversation: &mut Conversation) -> Result<(), &'static str> {
        let Some(plan) = self.0.as_ref() else { return Ok(()) };
        if let Some(policy) = &plan.claude {
            policy.check_again(conversation)?;
        } else if plan.bindings.is_empty() && plan.client.is_empty() {
            return Ok(());
        }
        if plan.compiled != conversation.tools.len() {
            return Err("tool catalog changed");
        }
        for tool in &plan.client {
            tool.check_again(conversation)?;
        }
        for binding in &plan.bindings {
            let mut matches = conversation
                .tools
                .iter()
                .filter(|t| t.tool_specification.name == binding.wire);
            let Some(tool) = matches.next() else { return Err("missing tool binding") };
            let schema = &tool.tool_specification.input_schema.json;
            if matches.next().is_some()
                || !binding.same_contract(schema)
                || conversation.tools.iter().any(|t| {
                    t.tool_specification.name != binding.wire
                        && t.tool_specification.name.eq_ignore_ascii_case(binding.target)
                })
                || compatible_history(conversation, binding).is_none()
            {
                return Err("incompatible tool binding");
            }
        }
        self.apply(conversation);
        Ok(())
    }

    fn apply(&self, conversation: &mut Conversation) {
        let Some(plan) = &self.0 else { return };
        if let Some(policy) = &plan.claude {
            conversation
                .tools
                .retain(|tool| !policy.excluded.contains(&tool.tool_specification.name));
        }
        if plan.claude.is_some()
            || !plan.bindings.is_empty()
            || plan.client.iter().any(|c| c.wire_alias().is_some())
        {
            for tool in &mut conversation.tools {
                let spec = &mut tool.tool_specification;
                if let Some(binding) = plan.bindings.iter().find(|b| b.wire == spec.name) {
                    binding.schema(&mut spec.input_schema.json);
                    spec.name = String::from(binding.target);
                } else if let Some(alias) = plan.client.iter().find(|c| c.wire == spec.name).and_then(|c| c.wire_alias()) {
                    spec.name = alias.to_owned();
                } else if let Some(alias) = plan.claude.as_ref().and_then(|p| p.history.get(&spec.name)) {
                    spec.name.clone_from(alias);
                }
            }
            for turn in &mut conversation.history {
                if let Turn::Assistant(phase) = turn {
                    for part in &mut phase.parts {
                        if let AssistantPart::Call(call) = part {
                            self.to_upstream(call);
                        }
                    }
                }
            }
        }
        conversation.tool_bridge = self.clone();
    }

    pub(super) fn to_upstream(&self, call: &mut ToolUseEntry) {
        let Some(plan) = &self.0 else { return };
        let Some(b) = plan
            .bindings
            .iter()
            .find(|b| b.wire == call.name || b.qualified == call.name)
        else {
            if let Some(alias) = plan.client.iter().find(|c| c.wire == call.name || c.qualified == call.name)
                .and_then(|c| c.wire_alias()) {
                call.name = alias.to_owned();
            } else if let Some(alias) = plan.claude.as_ref().and_then(|p| p.history.get(&call.name)) {
                call.name.clone_from(alias);
            }
            return;
        };
        if let Some(obj) = call.input.as_object_mut().filter(|obj| b.accepts(obj)) {
            b.forward(obj);
            call.name = String::from(b.target);
        }
    }
}

fn compatible_history(conversation: &Conversation, binding: &Binding) -> Option<usize> {
    let mut count = 0;
    for turn in &conversation.history {
        let Turn::Assistant(phase) = turn else { continue };
        for part in &phase.parts {
            let AssistantPart::Call(call) = part else { continue };
            if binding.check_call(&call.name, &call.input).ok()? {
                count += 1;
            }
        }
    }
    Some(count)
}

impl Conversation {
    /// Run once after canonical lowering and before the cache key, budget
    /// and transport are selected. Explicit tool selection remains verbatim.
    #[cfg(test)]
    fn bind_client_tools(&mut self, family: &str, pinned: bool) -> ToolBridge {
        let names: Vec<_> = self
            .tools
            .iter()
            .map(|t| t.tool_specification.name.clone())
            .collect();
        let catalog: Vec<_> = names.iter().map(|n| (n.as_str(), n.as_str())).collect();
        self.bind_client_catalog(family, pinned, &catalog, None)
    }

    /// Bind the verified logical and qualified names in declaration order.
    /// The order is fixed by the lowering step, not by model output.
    pub fn bind_client_catalog(
        &mut self,
        family: &str,
        pinned: bool,
        catalog: &[(&str, &str)],
        structured: Option<&str>,
    ) -> ToolBridge {
        if self.tool_bridge.0.is_some()
            || catalog.is_empty()
            || catalog.len() > self.tools.len()
            || !matches!(family, "claude-code" | "codex" | "opencode" | "omp" | "pi" | "dsh")
        {
            return self.tool_bridge.clone();
        }
        let mut plan = Plan {
            declared: catalog.len(),
            compiled: self.tools.len(),
            ..Default::default()
        };
        if pinned || self.tools.len() > 1024 {
            plan.skipped
                .insert(if pinned { "pinned" } else { "budget" }, catalog.len());
        } else {
            let mut seen = BTreeMap::new();
            let mut conflicts = BTreeMap::new();
            let mut candidates = Vec::new();
            let mut wire_names = BTreeMap::new();
            for tool in &self.tools {
                *wire_names
                    .entry(tool.tool_specification.name.to_ascii_lowercase())
                    .or_insert(0usize) += 1;
            }
            for (tool, &(name, qualified)) in self.tools.iter().zip(catalog) {
                let spec = &tool.tool_specification;
                *seen.entry(name.to_ascii_lowercase()).or_insert(0usize) += 1;
                let schema = &spec.input_schema.json;
                let Some(props) = schema["properties"].as_object() else {
                    *plan.skipped.entry("schema").or_default() += 1;
                    continue;
                };
                let Some(rule) = rules::read_with_native_path(name, schema)
                    .or_else(|| rules::lookup(family, name, props))
                    .or_else(|| rules::direct_alias(name, props))
                else {
                    let reason = if rules::same_name(name) { "same_name" } else { "no_equivalent" };
                    *plan.skipped.entry(reason).or_default() += 1;
                    continue;
                };
                *conflicts.entry(rule.target).or_insert(0usize) += 1;
                candidates.push((rule, schema, spec.name.as_str(), qualified));
            }
            for (rule, schema, wire, qualified) in candidates {
                let candidate = if seen.contains_key(rule.target)
                    || wire_names.contains_key(rule.target)
                    || wire_names.get(&wire.to_ascii_lowercase()) != Some(&1)
                    || seen.get(&rule.source.to_ascii_lowercase()) != Some(&1)
                    || conflicts.get(rule.target) != Some(&1)
                {
                    Err("collision")
                } else {
                    Binding::new(rule, schema, wire, qualified).and_then(|mut b| {
                        b.history = compatible_history(self, &b).ok_or("history")?;
                        Ok(b)
                    })
                };
                match candidate {
                    Ok(b) => plan.bindings.push(b),
                    Err(reason) => *plan.skipped.entry(reason).or_default() += 1,
                }
            }
            if !plan.bindings.is_empty() {
                for tool in self.tools.iter().take(catalog.len()) {
                    let name = &tool.tool_specification.name;
                    let wire = plan
                        .bindings
                        .iter()
                        .find(|b| b.wire == *name)
                        .map_or(name.as_str(), |b| b.target);
                    plan.names.insert(wire.to_owned());
                }
                if let Some(name) = structured {
                    plan.names.insert(name.to_owned());
                }
            }
        }
        let bridge = ToolBridge(Some(Arc::new(plan)));
        bridge.apply(self);
        bridge
    }
}
