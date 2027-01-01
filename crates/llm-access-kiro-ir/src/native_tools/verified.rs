//! A small tool catalog can be reversible even when it cannot identify a
//! harness. Verify the entire request at ingress. The actual Kiro compiler
//! must reproduce those bindings before it can send any mapped tools.
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use serde_json::Value;

use super::{compatible_history, rules, Binding, Conversation, Plan, ToolBridge};

/// Stores reviewed rules and accepted parameter names/types only. The
/// admission check does not clone or retain any message, schema or argument.
#[derive(Clone)]
pub struct VerifiedCatalog(Arc<[Binding]>);

/// Try only exact, reviewed operations. Different families often have
/// identical declarations. Distinct successful rewrites are ambiguous.
fn unique_rule(name: &str, wire: &str, schema: &Value) -> Result<Binding, &'static str> {
    let props = schema["properties"].as_object().ok_or("schema")?;
    if let Some(rule) = rules::identity(name) {
        return Binding::new(rule, schema, wire, wire);
    }
    let mut rules = Vec::new();
    for family in ["claude-code", "codex", "opencode", "omp", "pi", "dsh"] {
        if let Some(rule) = rules::lookup(family, name, props) {
            if !rules.contains(&rule) {
                rules.push(rule);
            }
        }
    }
    let mut result: Option<Binding> = None;
    let mut reason = "no_equivalent";
    for rule in rules {
        match Binding::new(rule, schema, wire, wire) {
            Ok(binding) => {
                if let Some(previous) = &result {
                    if previous.target != binding.target || previous.arguments != binding.arguments
                    {
                        return Err("ambiguous");
                    }
                }
                result = Some(binding);
            },
            Err("collision") => return Err("collision"),
            Err(r) => reason = r,
        }
    }
    result.ok_or(reason)
}

// Stable, non-identifying categories only. Caller-supplied names, plugin
// namespaces, descriptions and arguments must not enter a rejection receipt.
fn operation(name: &str) -> &'static str {
    match name {
        "Read" | "read" | "read_file" | "view_image" => "read",
        "Write" | "write" | "fs_write" | "write_file" => "write",
        "Edit" | "edit" | "str_replace" | "MultiEdit" | "apply_patch" | "NotebookEdit" => "edit",
        "Bash" | "bash" | "run_command" | "exec_command" | "PowerShell" | "write_stdin" => "shell",
        "Glob" | "glob" | "Grep" | "grep" | "grep_search" | "file_search" | "LS" | "ls"
        | "list" | "list_directory" => "file_search",
        "WebSearch" | "websearch" | "web_search" => "web_search",
        "WebFetch" | "webfetch" | "web_fetch" => "web_fetch",
        "Agent" | "Task" | "SendMessage" | "TaskOutput" | "TaskStop" => "agent",
        "ToolSearch" | "Skill" | "ListMcpResourcesTool" | "ReadMcpResourceTool" => "discovery",
        "AskUserQuestion" | "EnterPlanMode" | "ExitPlanMode" => "interaction",
        "TodoWrite" | "TodoRead" | "TaskCreate" | "TaskGet" | "TaskList" | "TaskUpdate" => "tasks",
        "StructuredOutput" | "structured_output" => "structured",
        _ if name.starts_with("mcp__") => "mcp",
        _ => "other",
    }
}

impl VerifiedCatalog {
    /// Check the same borrowed Messages object that is forwarded after
    /// ingress. Only the authenticated adapter may supply a Responses map.
    pub fn verify(
        request: &Value,
        declared: usize,
        names: Option<&BTreeMap<String, String>>,
    ) -> Result<Self, &'static str> {
        Self::verify_with_blocker(request, declared, names, |_, _| {})
    }

    /// Report the first failed declaration without retaining even a borrowed
    /// schema. Positions are one-based in the original declaration order.
    /// Request-level failures (pinned selection, history) have no position.
    pub fn verify_with_blocker(
        request: &Value,
        declared: usize,
        names: Option<&BTreeMap<String, String>>,
        mut on_blocker: impl FnMut(usize, &'static str),
    ) -> Result<Self, &'static str> {
        let tools = request["tools"].as_array().ok_or("declarations")?;
        if declared == 0 || declared > 1024 || tools.len() != declared {
            return Err("declarations");
        }
        let choice = &request["tool_choice"];
        if !choice.is_null()
            && choice != "auto"
            && !(choice["type"] == "auto" && choice.get("name").is_none())
        {
            return Err("pinned");
        }
        let mut verified = Vec::<Binding>::new();
        for (index, tool) in tools.iter().enumerate() {
            let wire = tool["name"].as_str().ok_or("declarations")?;
            let name = match names {
                Some(names) => names.get(wire).ok_or("declarations")?.as_str(),
                None => wire,
            };
            let binding = unique_rule(name, wire, &tool["input_schema"])
                .inspect_err(|_| on_blocker(index + 1, operation(name)))?;
            if verified.iter().any(|other| {
                other.target == binding.target
                    || other.source.eq_ignore_ascii_case(binding.source)
                    || other.wire.eq_ignore_ascii_case(&binding.wire)
            }) {
                on_blocker(index + 1, operation(name));
                return Err("collision");
            }
            verified.push(binding);
        }
        for m in request["messages"].as_array().ok_or("history")? {
            if m["role"] != "assistant" {
                continue;
            }
            let Some(parts) = m["content"].as_array() else { continue };
            for call in parts.iter().filter(|part| part["type"] == "tool_use") {
                let name = call["name"].as_str().ok_or("history")?;
                let original = names
                    .and_then(|map| map.get(name))
                    .map_or(name, String::as_str);
                for binding in &verified {
                    if !binding.check_call(name, &call["input"])?
                        && original.eq_ignore_ascii_case(binding.target)
                    {
                        return Err("history");
                    }
                }
            }
        }
        Ok(Self(verified.into()))
    }

    /// A hidden output declaration and history-only placeholders follow
    /// the original tools. They cannot count towards a complete mapping.
    pub fn bind(
        &self,
        conversation: &mut Conversation,
        aliases: &HashMap<String, String>,
        structured: Option<&str>,
    ) -> Result<ToolBridge, &'static str> {
        if conversation.tool_bridge.0.is_some()
            || conversation.tools.len() < self.0.len()
            || conversation.tools.len() > 1024
        {
            return Err("declarations");
        }
        let mut plan = Plan {
            declared: self.0.len(),
            compiled: conversation.tools.len(),
            ..Plan::default()
        };
        for (index, (proof, tool)) in self.0.iter().zip(&conversation.tools).enumerate() {
            let spec = &tool.tool_specification;
            let qualified = aliases.get(&spec.name).unwrap_or(&spec.name);
            if qualified != &proof.qualified
                || conversation.tools.iter().enumerate().any(|(other, extra)| {
                    let name = &extra.tool_specification.name;
                    index != other
                        && (name.eq_ignore_ascii_case(proof.target)
                            || name.eq_ignore_ascii_case(&spec.name))
                })
            {
                return Err("declarations");
            }
            let mut binding = proof.rebind(&spec.input_schema.json)?;
            binding.wire.clone_from(&spec.name);
            binding.history = compatible_history(conversation, &binding).ok_or("history")?;
            plan.names.insert(binding.target.to_owned());
            plan.bindings.push(binding);
        }
        if let Some(name) = structured {
            plan.names.insert(name.to_owned());
        }
        let bridge = ToolBridge(Some(Arc::new(plan)));
        bridge.apply(conversation);
        Ok(bridge)
    }
}
