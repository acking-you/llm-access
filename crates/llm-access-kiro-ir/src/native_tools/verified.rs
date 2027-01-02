//! A small tool catalog can be reversible even when it cannot identify a
//! harness. Verify the entire request at ingress. The actual Kiro compiler
//! must reproduce those bindings before it can send any mapped tools.
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use serde_json::Value;

use super::{
    client::ClientFunction, compatible_history, rules, Binding, Conversation, Plan, ToolBridge,
};

/// The proof lives only for this request. No argument, prompt, user-defined
/// tool name or schema is included in its Usage receipt.
#[derive(Clone)]
pub struct VerifiedCatalog(Arc<[Declaration]>);

enum Declaration {
    Native(Binding),
    Client(ClientFunction),
}

impl Declaration {
    fn source(&self) -> &str {
        match self {
            Self::Native(b) => b.source,
            Self::Client(c) => &c.source,
        }
    }
    fn wire(&self) -> &str {
        match self {
            Self::Native(b) => &b.qualified,
            Self::Client(c) => &c.qualified,
        }
    }
    fn target(&self) -> &str {
        match self {
            Self::Native(b) => b.target,
            Self::Client(c) => c.target(),
        }
    }
    fn check_call(&self, name: &str, input: &Value) -> Result<bool, &'static str> {
        match self {
            Self::Native(b) => b.check_call(name, input),
            Self::Client(c) => c.check_call(name, input),
        }
    }
}

/// Try only exact, reviewed operations. Different families often have
/// identical declarations. Distinct successful rewrites are ambiguous.
pub(super) fn unique_rule(name: &str, wire: &str, schema: &Value) -> Result<Binding, &'static str> {
    let empty = serde_json::Map::new();
    let props = match schema.get("properties") {
        None if schema["type"] == "object" => &empty,
        Some(Value::Object(map)) => map,
        _ => return Err("schema"),
    };
    if let Some(rule) = rules::read_with_native_path(name, schema)
        .or_else(|| rules::identity(name))
        .or_else(|| rules::direct_alias(name, props))
    {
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
        "Read" | "read" | "readFile" | "read_file" | "view_image" => "read",
        "Write" | "write" | "writeFile" | "fsWrite" | "fs_write" | "write_file" => "write",
        "Edit" | "edit" | "strReplace" | "str_replace" | "MultiEdit" | "apply_patch" | "NotebookEdit" => "edit",
        "Bash" | "bash" | "shell" | "shell_command" | "runCommand" | "run_command" | "exec_command" | "PowerShell" | "write_stdin" => "shell",
        "Glob" | "glob" | "fileSearch" | "grepSearch" | "Grep" | "grep" | "grep_search" | "file_search" | "LS" | "ls"
        | "list" | "listDirectory" | "list_dir" | "list_directory" => "file_search",
        "WebSearch" | "websearch" | "web_search" => "web_search",
        "WebFetch" | "webfetch" | "webFetch" | "web_fetch" => "web_fetch",
        "Agent" | "Task" | "SendMessage" | "TaskOutput" | "TaskStop" => "agent",
        "ToolSearch" | "Skill" | "ListMcpResourcesTool" | "ReadMcpResourceTool" => "discovery",
        "AskUserQuestion" | "EnterPlanMode" | "ExitPlanMode" => "interaction",
        "TodoWrite" | "TodoRead" | "TaskCreate" | "TaskGet" | "TaskList" | "TaskUpdate" => "tasks",
        "StructuredOutput" | "structured_output" => "structured",
        "sessions_spawn" | "sessions_send" | "sessions_list" | "sessions_history"
        | "session_status" | "sessions_yield" => "session",
        "memory_get" | "memory_search" | "memory_store" => "memory",
        "process" | "job_kill" | "job_output" => "process",
        "exec" | "run_code" | "eval" | "js_repl" | "execute" => "runtime",
        "applyPatch" | "patch" | "replace_in_file" | "edit_file" => "edit",
        "read_image" | "read_many_files" | "read_multiple_files" => "read",
        "find" | "search_files" | "search_file_content" | "codebase_search" => "file_search",
        "fetch" | "fetch_url" => "web_fetch",
        "search" | "Search" | "search_web" => "search",
        "list_tools" | "tool_search" | "tool_use" | "use_mcp_tool" => "discovery",
        "update_plan" | "todo" | "todowrite" | "write_todos" => "tasks",
        "subagent" | "subagents" | "spawn_agent" | "delegate_task" => "agent",
        "request_user_input" | "ask_followup_question" | "question" => "interaction",
        "browser" | "computer" | "screenshot" => "computer",
        _ if name.starts_with("mcp__") => "mcp",
        _ => "other",
    }
}

/// Metadata for a rejected client catalog. This has no function name, field
/// name, description or value supplied by the caller.
#[derive(Debug)]
pub struct DeclarationIssue {
    /// One-based client declaration index.
    pub position: usize,
    /// Known operation group or the generic other category.
    pub category: &'static str,
    /// Declaration failure, distinguishing target and property collisions.
    pub reason: &'static str,
    /// Coarse parameter class, never used for admission.
    pub shape: &'static str,
}

/// Bounded summary of a catalog that failed eligibility checks.
#[derive(Debug, Default)]
pub struct Inspection {
    /// Size of the inspected prefix.
    pub checked: usize,
    /// Number of individually compatible declarations in that prefix.
    pub compatible: usize,
    /// The first six declaration failures at most.
    pub issues: Vec<DeclarationIssue>,
}

// These coarse classes are for operator feedback only. Never use a property
// name or a reported shape to infer permission to run a tool.
fn parameter_shape(schema: &Value) -> &'static str {
    let Some(props) = schema.get("properties").and_then(Value::as_object) else {
        return "unavailable";
    };
    let has = |names: &[&str]| names.iter().any(|k| props.contains_key(*k));
    if props.is_empty() {
        "empty"
    } else if ["path", "file_path", "filePath"]
        .iter()
        .filter(|k| props.contains_key(**k))
        .count()
        > 1
    {
        "multiple_paths"
    } else if has(&["sessionKey", "session_id", "sessionId"]) {
        "session"
    } else if has(&["command", "cmd", "argv"]) {
        "command"
    } else if has(&["code", "script", "source_code"]) {
        "code"
    } else if has(&["url", "uri", "urls"]) {
        "url"
    } else if has(&["old_string", "oldString", "oldStr", "oldText", "newStr", "edits", "patch"]) {
        "edit"
    } else if has(&["pattern", "query", "regex", "search", "keywords"]) {
        "query"
    } else if has(&["path", "file_path", "filePath", "paths", "directory", "filename"]) {
        if has(&["text", "content", "data"]) {
            "path_content"
        } else {
            "path"
        }
    } else if has(&["tool", "tool_name", "toolName", "server_name", "function"]) {
        "tool"
    } else if has(&["task", "agent", "agentId", "subagent_type", "objective"]) {
        "task"
    } else if has(&["prompt", "input", "message", "text", "question", "questions"]) {
        "text"
    } else if has(&["action", "method", "operation", "op"]) {
        "action"
    } else {
        "other"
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
        Self::verify_with_inspection(request, declared, names, |inspection| {
            if let Some(first) = inspection.issues.first() {
                on_blocker(first.position, first.category);
            }
        })
    }

    /// Reuse the validation pass and report a bounded preview on rejection.
    /// Never validate history or return a proof after a declaration fails.
    pub fn verify_with_inspection(
        request: &Value,
        declared: usize,
        names: Option<&BTreeMap<String, String>>,
        on_failure: impl FnOnce(Inspection),
    ) -> Result<Self, &'static str> {
        Self::inspect(request, declared, names, None, on_failure)
    }

    /// Permit direct client functions as their own Kiro tool specifications.
    /// A failed or ambiguous built-in mapping cannot fall through to this path.
    pub fn verify_with_client_functions(
        request: &Value,
        declared: usize,
        names: Option<&BTreeMap<String, String>>,
        lower: fn(Value) -> Value,
        on_failure: impl FnOnce(Inspection),
    ) -> Result<Self, &'static str> {
        Self::inspect(request, declared, names, Some(lower), on_failure)
    }

    /// Number of declarations kept as client-owned functions.
    pub fn custom_count(&self) -> usize {
        self.0
            .iter()
            .filter(|d| matches!(d, Declaration::Client(_)))
            .count()
    }

    fn inspect(
        request: &Value,
        declared: usize,
        names: Option<&BTreeMap<String, String>>,
        lower: Option<fn(Value) -> Value>,
        on_failure: impl FnOnce(Inspection),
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
        let mut verified = Vec::<Declaration>::new();
        // The transport adapter can change the shape of a declaration.
        // Enforce the aggregate budget again before compiling validators.
        let mut schema_budget = 2 * 1024 * 1024;
        let mut inspection = Inspection::default();
        let mut failure = None;
        for (index, tool) in tools.iter().enumerate() {
            // The success path always checks all declarations. After rejection
            // bound additional work without ever admitting a partial catalog.
            if failure.is_some() && index >= 32 {
                break;
            }
            let wire = tool["name"].as_str();
            let name = wire.and_then(|wire| match names {
                Some(names) => names.get(wire).map(String::as_str),
                None => Some(wire),
            });
            inspection.checked += 1;
            let schema = &tool["input_schema"];
            let direct = tool.get("format").is_none() && tool.get("type").is_none_or(|value| {
                matches!(value.as_str(), Some("function" | "custom" | "client"))
            });
            let binding = match (name, wire) {
                (Some("web_search"), Some(_)) if ["max_uses", "allowed_domains", "blocked_domains", "user_location"]
                    .iter().any(|field| tool.get(*field).is_some()) => Err("reserved"),
                (Some(name), Some(wire)) if direct => {
                    match (unique_rule(name, wire, schema), lower) {
                        (Err("no_equivalent"), Some(lower)) => {
                            ClientFunction::new(name, wire, schema, lower, &mut schema_budget)
                                .map(Declaration::Client)
                        },
                        (result, _) => result.map(Declaration::Native),
                    }
                },
                _ => Err("declarations"),
            };
            let (reason, kind) = match binding {
                Ok(binding)
                    if verified.iter().any(|other| {
                        other.target().eq_ignore_ascii_case(binding.target())
                            || other.source().eq_ignore_ascii_case(binding.source())
                            || other.wire().eq_ignore_ascii_case(binding.wire())
                            || other.wire().eq_ignore_ascii_case(binding.target())
                            || other.target().eq_ignore_ascii_case(binding.wire())
                    }) =>
                {
                    ("collision", "target_collision")
                },
                Ok(binding) => {
                    verified.push(binding);
                    continue;
                },
                Err("collision") => ("collision", "parameter_collision"),
                Err(other) => (other, other),
            };
            failure.get_or_insert(reason);
            if inspection.issues.len() < 6 {
                inspection.issues.push(DeclarationIssue {
                    position: index + 1,
                    category: name.map_or("other", operation),
                    reason: kind,
                    shape: parameter_shape(schema),
                });
            }
        }
        if let Some(reason) = failure {
            inspection.compatible = verified.len();
            on_failure(inspection);
            return Err(reason);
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
                        && (original.eq_ignore_ascii_case(binding.target())
                            || original.eq_ignore_ascii_case(binding.source()))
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
        let plan = self.plan(conversation, aliases, structured)?;
        let bridge = ToolBridge(Some(Arc::new(plan)));
        bridge.apply(conversation);
        Ok(bridge)
    }

    pub(super) fn plan(
        &self,
        conversation: &Conversation,
        aliases: &HashMap<String, String>,
        structured: Option<&str>,
    ) -> Result<Plan, &'static str> {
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
            if qualified != proof.wire()
                || conversation.tools.iter().enumerate().any(|(other, extra)| {
                    let name = &extra.tool_specification.name;
                    index != other
                        && (name.eq_ignore_ascii_case(proof.target())
                            || name.eq_ignore_ascii_case(&spec.name))
                })
            {
                return Err("declarations");
            }
            match proof {
                Declaration::Native(proof) => {
                    let mut binding = proof.rebind(&spec.input_schema.json)?;
                    binding.wire.clone_from(&spec.name);
                    binding.history = compatible_history(conversation, &binding).ok_or("history")?;
                    plan.names.insert(binding.target.to_owned());
                    plan.bindings.push(binding);
                }
                Declaration::Client(client) => {
                    let mut tool = client.clone();
                    tool.wire.clone_from(&spec.name);
                    tool.check_again(conversation)?;
                    plan.names.insert(tool.target().to_owned());
                    plan.client.push(tool);
                }
            }
        }
        if let Some(name) = structured {
            plan.names.insert(name.to_owned());
        }
        Ok(plan)
    }
}
