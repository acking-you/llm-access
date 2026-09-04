//! Client tool names, inputs, and pending exec adaptation for live runs.

use super::*;

/// grok-build dispatches exact `spawn_subagent`; Claude Code advertises
/// `Agent` or legacy `Task`. Never emit the lowercase `task` alias.
pub(super) fn advertised_client_task_name(allowed: Option<&BTreeSet<String>>) -> Option<String> {
    let allowed = allowed?;
    if allowed.contains("spawn_subagent") {
        return Some("spawn_subagent".to_string());
    }
    if allowed.contains("Agent") {
        return Some("Agent".to_string());
    }
    if allowed.contains("Task") {
        return Some("Task".to_string());
    }
    None
}

pub(super) fn lifecycle_client_only_name(
    mapped_name: &str,
    provider_identifier: &str,
    allowed: Option<&BTreeSet<String>>,
) -> Option<String> {
    let allowed = allowed?;
    let exact = normalize_grok_build_lifecycle_name(mapped_name)?;
    if !allowed.contains(exact) {
        return None;
    }
    if !provider_identifier.is_empty() && provider_identifier != CLAUDE_LOCAL_MCP_PROVIDER {
        return None;
    }
    Some(exact.to_string())
}

/// Resolve a tool recovered from Cursor's text/XML stream into a Claude Code
/// ClientOnly call.  Edit-family payloads use Claude's local contract and must
/// not be mapped to Cursor's overwrite/edit exec.  Require an exact advertised
/// name and a complete schema before exposing one; malformed XML is discarded
/// by the caller instead of being leaked as transcript text.
pub(super) fn xml_client_only_anthropic_name(
    mapped_name: &str,
    input: &serde_json::Map<String, serde_json::Value>,
    allowed: Option<&BTreeSet<String>>,
) -> Option<String> {
    if is_xml_client_only_native_tool_name(mapped_name) {
        let allowed = allowed.filter(|set| !set.is_empty())?;
        // Resolve Cursor's `StrReplace` spelling to whichever exact
        // Anthropic-defined name Claude Code advertised. Keep the allow-list
        // gate; never synthesize a client-side editor when the client omitted
        // it.
        let emit_name = resolve_advertised_name(mapped_name, Some(allowed))?;
        // Normalize known aliases below, but reject malformed selector types
        // before normalization. Claude Code's current contract uses a
        // non-empty string `cell_id`; the legacy `cell_number` selector is a
        // non-negative integer. In particular, a numeric `cell_id` must not
        // be silently converted into a different field and exposed as a
        // seemingly valid NotebookEdit call.
        if emit_name == "NotebookEdit" {
            if input
                .get("cell_id")
                .is_some_and(|value| value.as_str().is_none_or(|value| value.trim().is_empty()))
            {
                return None;
            }
            if input.get("cell_number").is_some_and(|value| {
                !(value.as_u64().is_some()
                    || value.as_i64().is_some_and(|value| value >= 0)
                    || value.as_f64().is_some_and(|value| {
                        value.is_finite() && value >= 0.0 && value.fract() == 0.0
                    }))
            }) {
                return None;
            }
        }
        // XML-oriented models frequently use Cursor-ish aliases (`path`,
        // `oldText`, `newText`, `source`, numeric cell selectors). Validate
        // the exact payload that will be handed to Claude Code rather than
        // rejecting those aliases before the shared adapter gets a chance to
        // canonicalize them.
        let normalized =
            adapt_client_tool_input(&emit_name, serde_json::Value::Object(input.clone()));
        let normalized = normalized.as_object()?;
        return valid_xml_native_tool_input(&emit_name, normalized).then_some(emit_name);
    }
    client_only_anthropic_name(mapped_name, "", allowed)
}

pub(super) fn valid_xml_native_tool_input(
    name: &str,
    input: &serde_json::Map<String, serde_json::Value>,
) -> bool {
    fn nonempty_string(input: &serde_json::Map<String, serde_json::Value>, key: &str) -> bool {
        input
            .get(key)
            .and_then(|value| value.as_str())
            .is_some_and(|value| !value.is_empty())
    }

    fn optional_bool(input: &serde_json::Map<String, serde_json::Value>, key: &str) -> bool {
        input.get(key).is_none_or(serde_json::Value::is_boolean)
    }

    fn optional_enum(
        input: &serde_json::Map<String, serde_json::Value>,
        key: &str,
        values: &[&str],
    ) -> bool {
        input
            .get(key)
            .is_none_or(|value| value.as_str().is_some_and(|value| values.contains(&value)))
    }

    fn integer_number(value: &serde_json::Value) -> bool {
        value.as_u64().is_some()
            || value.as_i64().is_some_and(|value| value >= 0)
            || value
                .as_f64()
                .is_some_and(|value| value.is_finite() && value >= 0.0 && value.fract() == 0.0)
    }

    match name {
        name if is_text_editor_tool_name(name) => {
            let Some(command) = input.get("command").and_then(|value| value.as_str()) else {
                return false;
            };
            if !nonempty_string(input, "path") {
                return false;
            }
            match command {
                "view" => {
                    input
                        .get("view_range")
                        .is_none_or(|value| value.as_array().is_some())
                        && input.get("max_characters").is_none_or(integer_number)
                },
                "create" => input
                    .get("file_text")
                    .is_some_and(serde_json::Value::is_string),
                "str_replace" => {
                    input
                        .get("old_str")
                        .is_some_and(serde_json::Value::is_string)
                        && input
                            .get("new_str")
                            .is_some_and(serde_json::Value::is_string)
                },
                "insert" => {
                    input.get("insert_line").is_some_and(integer_number)
                        && input
                            .get("insert_text")
                            .is_some_and(serde_json::Value::is_string)
                },
                _ => false,
            }
        },
        "Edit" => {
            nonempty_string(input, "file_path")
                && input
                    .get("old_string")
                    .is_some_and(serde_json::Value::is_string)
                && input
                    .get("new_string")
                    .is_some_and(serde_json::Value::is_string)
                && optional_bool(input, "replace_all")
        },
        "MultiEdit" => {
            if !nonempty_string(input, "file_path") || !optional_bool(input, "replace_all") {
                return false;
            }
            let Some(edits) = input.get("edits").and_then(|value| value.as_array()) else {
                return false;
            };
            !edits.is_empty()
                && edits.iter().all(|edit| {
                    let Some(edit) = edit.as_object() else {
                        return false;
                    };
                    edit.get("old_string")
                        .is_some_and(serde_json::Value::is_string)
                        && edit
                            .get("new_string")
                            .is_some_and(serde_json::Value::is_string)
                        && optional_bool(edit, "replace_all")
                })
        },
        "NotebookEdit" => {
            if !nonempty_string(input, "notebook_path")
                || !input
                    .get("new_source")
                    .is_some_and(serde_json::Value::is_string)
                || !optional_enum(input, "cell_type", &["code", "markdown"])
                || !optional_enum(input, "edit_mode", &["replace", "insert", "delete"])
            {
                return false;
            }
            // Claude Code 2.1.193 uses an optional string `cell_id`; older
            // clients used an integer `cell_number`.  Insert may omit either
            // selector, while replace/delete require one at runtime.
            let has_cell_id = input
                .get("cell_id")
                .is_some_and(|value| value.as_str().is_some_and(|value| !value.is_empty()));
            let has_cell_number = input.get("cell_number").is_some_and(integer_number);
            if input.get("cell_id").is_some() && !has_cell_id
                || input.get("cell_number").is_some() && !has_cell_number
            {
                return false;
            }
            let mode = input
                .get("edit_mode")
                .and_then(|value| value.as_str())
                .unwrap_or("replace");
            mode == "insert" || has_cell_id || has_cell_number
        },
        _ => false,
    }
}

pub(super) fn client_only_anthropic_name(
    mapped_name: &str,
    provider_identifier: &str,
    allowed: Option<&BTreeSet<String>>,
) -> Option<String> {
    let stripped = strip_mcp_provider_prefix(mapped_name);
    if stripped.is_empty() {
        return None;
    }
    // Every client-owned tool registered by this proxy uses the synthetic
    // `claude-local` provider.  A different non-empty provider id is therefore
    // a foreign namespace and must never satisfy a bare Claude built-in or one
    // of its aliases merely because the leaf matches.  Preserve only an
    // exact provider-aware name that the downstream advertised; this keeps
    // ordinary foreign MCP tools routable without letting `other + Workflow`
    // become the local Workflow implementation. Cursor normally sends
    // provider and tool as separate protobuf fields, so reconstruct the common
    // Anthropic `mcp__provider__tool` spelling when the wire name is bare.
    if !provider_identifier.is_empty() && provider_identifier != CLAUDE_LOCAL_MCP_PROVIDER {
        let set = allowed.filter(|set| !set.is_empty())?;
        if let Some(embedded_provider) = qualified_mcp_provider(mapped_name) {
            if embedded_provider != provider_identifier {
                return None;
            }
            return set
                .iter()
                .find(|candidate| {
                    qualified_mcp_provider(candidate) == Some(provider_identifier)
                        && (candidate.as_str() == mapped_name
                            || cursor_mcp_wire_name(candidate) == mapped_name)
                })
                .cloned();
        }

        // A bare wire tool name is meaningful only together with its protobuf
        // provider field. Never compare it directly with the allow-list: that
        // would let `provider=other, tool=Workflow` invoke the local Workflow.
        let reconstructed = format!("mcp__{provider_identifier}__{mapped_name}");
        let reconstructed_wire = cursor_mcp_wire_name(&reconstructed);
        return set
            .iter()
            .find(|candidate| {
                qualified_mcp_provider(candidate) == Some(provider_identifier)
                    && (candidate.as_str() == reconstructed
                        || cursor_mcp_wire_name(candidate) == reconstructed
                        || cursor_mcp_wire_name(candidate) == reconstructed_wire)
            })
            .cloned();
    }

    // Cursor can expose the same client-side editor under the legacy `Edit`
    // spelling even when Claude Code advertised the Anthropic 20250728
    // contract (`str_replace_based_edit_tool`).  This path handles MCP
    // `tool_call_started` frames, which do not go through
    // `resolve_advertised_name`; without the explicit preference below an
    // allow-list containing both names would select `Edit` via the exact hit
    // later in this function and Claude Code would report "Edit unavailable"
    // before falling back to StrReplace.  Restrict the shortcut to an
    // unqualified name or the explicit claude-local namespace so a foreign
    // `other/Edit` tool can never be reinterpreted as our editor.
    let local_editor_name = !is_foreign_qualified_mcp_name(mapped_name)
        && (stripped.eq_ignore_ascii_case("Edit") || is_text_editor_tool_name(mapped_name));
    if local_editor_name
        && let Some(set) = allowed.filter(|set| !set.is_empty())
        && let Some(preferred) = preferred_text_editor_name(set)
    {
        return Some(preferred);
    }
    if normalize_grok_build_lifecycle_name(mapped_name).is_some()
        || normalize_grok_build_lifecycle_name(stripped).is_some()
    {
        return lifecycle_client_only_name(mapped_name, provider_identifier, allowed);
    }
    // Bare Task/task must not become ClientOnly via this path: Cursor native
    // Task (which never carries an MCP provider) is translated only by the
    // dedicated native-Task branch. A claude-local-qualified exact `Task` is
    // different: it is the model invoking the advertised Claude Code task
    // tool. `Agent` has no Cursor-native counterpart, so accept its exact
    // advertised spelling in the same MCP path.
    if matches!(mapped_name, "Task" | "task" | "Agent")
        || matches!(stripped, "Task" | "task" | "Agent")
    {
        let claude_local_qualified = provider_identifier == CLAUDE_LOCAL_MCP_PROVIDER
            || (provider_identifier.is_empty() && is_claude_local_mcp_spelling(mapped_name));
        if matches!(stripped, "Task" | "Agent") && claude_local_qualified {
            // Preserve a provider-qualified spelling when that is the exact
            // tool name Claude Code advertised. This matters for older clients
            // that keep `mcp_claude-local_Agent` in their tool_result history.
            if let Some(set) = allowed.filter(|set| !set.is_empty()) {
                if set.contains(mapped_name) {
                    return Some(mapped_name.to_string());
                }
                if let Some(hit) = set
                    .iter()
                    .find(|candidate| cursor_mcp_wire_name(candidate) == mapped_name)
                {
                    return Some(hit.clone());
                }
            }
            return advertised_client_task_name(allowed);
        }
        if stripped == "Agent"
            && !claude_local_qualified
            && let Some(set) = allowed.filter(|set| !set.is_empty())
        {
            // XML fallback may omit the provider attribute. Agent is not a
            // Cursor native name, so an exact advertised Agent is still safe
            // to expose; bare Task remains reserved for Cursor's Task path.
            if let Some(agent) = set.get("Agent") {
                return Some(agent.clone());
            }
        }
        return None;
    }
    // A provider-qualified name from a foreign MCP server must not be
    // reduced to a Claude-local leaf (for example `other/Workflow` ->
    // `Workflow`). Keep exact/wire matches available for ordinary foreign
    // tools, but stop before the Claude alias and prefix-stripping paths.
    if is_foreign_qualified_mcp_name(mapped_name) {
        let set = allowed.filter(|set| !set.is_empty())?;
        if set.contains(mapped_name) {
            return Some(mapped_name.to_string());
        }
        return set
            .iter()
            .find(|candidate| cursor_mcp_wire_name(candidate) == mapped_name)
            .cloned();
    }
    let local = is_claude_local_tool_name(stripped)
        || (stripped != mapped_name && is_claude_local_tool_name(mapped_name));
    if !local {
        return None;
    }

    // Missing/empty tool lists must not invent Workflow/web_search/etc.
    // XML recovery and MCP both go through here.
    let set = allowed.filter(|set| !set.is_empty())?;
    if let Some(original) = set
        .iter()
        .find(|candidate| cursor_mcp_wire_name(candidate) == stripped)
    {
        return Some(original.clone());
    }
    // Prefix stripping is enough to match `claude-local/Workflow` to
    // advertised `Workflow`. Case folding is required for grok-cli
    // `workflow` vs Fable `Workflow`. Emit the exact advertised spelling
    // — grok dispatch is exact and rejects `Tool not found: Workflow`.
    set.get(stripped)
        .or_else(|| set.get(mapped_name))
        .cloned()
        .or_else(|| advertised_claude_alias_name(stripped, set))
        .or_else(|| advertised_workflow_or_skill_name(set, stripped, provider_identifier))
}

/// Resolve one of Claude Code's source-level aliases against the exact names
/// advertised by the client. Cursor's MCP catalog may emit either spelling
/// (and may qualify it with `claude-local/` or `mcp_claude-local_`); preserve
/// the client's spelling in the resulting Anthropic `tool_use` block.
pub(super) fn advertised_claude_alias_name(
    mapped_name: &str,
    allowed: &BTreeSet<String>,
) -> Option<String> {
    // Prefer a case-insensitive exact leaf first when both canonical and alias
    // spellings are present. This keeps `brief` -> `Brief` deterministic while
    // still allowing `RunWorkflow` -> `Workflow`.
    if let Some(hit) = allowed.iter().find(|candidate| {
        !is_foreign_qualified_mcp_name(candidate) && {
            let leaf = strip_mcp_provider_prefix(candidate);
            leaf.eq_ignore_ascii_case(mapped_name)
                && claude_tool_names_equivalent(mapped_name, leaf)
        }
    }) {
        return Some(hit.clone());
    }
    allowed
        .iter()
        .find(|candidate| {
            !is_foreign_qualified_mcp_name(candidate)
                && claude_tool_names_equivalent(mapped_name, strip_mcp_provider_prefix(candidate))
        })
        .cloned()
}

pub(super) fn qualified_mcp_provider(name: &str) -> Option<&str> {
    if let Some(rest) = name.strip_prefix("mcp__") {
        return rest
            .split_once("__")
            .filter(|(provider, tool)| !provider.is_empty() && !tool.is_empty())
            .map(|(provider, _)| provider);
    }
    name.split_once('/')
        .or_else(|| name.split_once(':'))
        .filter(|(provider, tool)| !provider.is_empty() && !tool.is_empty())
        .map(|(provider, _)| provider)
}

pub(super) fn advertised_workflow_or_skill_name(
    set: &BTreeSet<String>,
    name: &str,
    provider_identifier: &str,
) -> Option<String> {
    if !provider_identifier.is_empty() && provider_identifier != CLAUDE_LOCAL_MCP_PROVIDER {
        return None;
    }
    if !matches!(name, "Workflow" | "workflow" | "Skill" | "skill") {
        return None;
    }
    set.iter()
        .find(|advertised| {
            !is_foreign_qualified_mcp_name(advertised)
                && strip_mcp_provider_prefix(advertised).eq_ignore_ascii_case(name)
        })
        .cloned()
}

pub(super) fn mcp_client_only_pending_exec(mapped: &MappedClaudeTool) -> PendingCursorExec {
    let id = {
        let mut hash: u32 = 0;
        for b in mapped.tool_use_id.as_bytes() {
            hash = hash.wrapping_mul(31).wrapping_add(u32::from(*b));
        }
        hash.max(1)
    };
    PendingCursorExec {
        id,
        exec_id: Some(format!("mcp_{}", mapped.tool_use_id)),
        tool_use_id: mapped.tool_use_id.clone(),
        claude_name: mapped.name.clone(),
        claude_input: mapped.input.clone(),
        kind: CursorExecKind::ClientOnly,
    }
}

pub(super) fn advertised_ask_user_question(allowed: Option<&BTreeSet<String>>) -> Option<String> {
    advertised_hosted_client_name("AskUserQuestion", allowed)
}

/// Resolve a downstream-owned tool only when the client advertised it.
/// `allowed=None` means no tool list, so do not invent CreatePlan or
/// AskUserQuestion.
pub(super) fn advertised_hosted_client_name(
    mapped_name: &str,
    allowed: Option<&BTreeSet<String>>,
) -> Option<String> {
    let allowed = allowed.filter(|set| !set.is_empty())?;
    resolve_advertised_name(mapped_name, Some(allowed))
}

pub(super) fn create_plan_query_client_only_exec(
    query: &InteractionQuery,
    allowed: Option<&BTreeSet<String>>,
) -> Option<PendingCursorExec> {
    if let Some(plan) = query.create_plan_request_query.as_ref()
        && let Some(emit_name) = advertised_hosted_client_name("CreatePlan", allowed)
    {
        let tool_use_id = if plan.tool_call_id.is_empty() {
            "create_plan_query".to_string()
        } else {
            plan.tool_call_id.clone()
        };
        let input = plan.args.as_ref().map_or_else(
            || serde_json::json!({}),
            |args| {
                serde_json::json!({
                    "name": args.name,
                    "overview": args.overview,
                    "plan": args.plan,
                    "is_project": args.is_project,
                })
            },
        );
        return Some(query_client_only_pending_exec(query.id, tool_use_id, emit_name, input));
    }
    None
}

pub(super) fn query_client_only_pending_exec(
    _query_id: u32,
    tool_use_id: String,
    emit_name: String,
    input: serde_json::Value,
) -> PendingCursorExec {
    // Same id / exec_id as tool_call_started so a later InteractionQuery
    // does not emit a second tool_use for the same call.
    let mapped = MappedClaudeTool {
        tool_use_id,
        name: emit_name.clone(),
        input: input.clone(),
    };
    let mut exec = mcp_client_only_pending_exec(&mapped);
    exec.claude_name = emit_name.clone();
    exec.claude_input = adapt_client_tool_input(&emit_name, input);
    exec
}

pub(super) fn pending_has_client_only(
    pending: &PendingExecState,
    exec: &PendingCursorExec,
) -> bool {
    pending.all().any(|queued| {
        queued.claude_name == exec.claude_name
            || queued.tool_use_id == exec.tool_use_id
            || queued
                .tool_use_id
                .starts_with(&format!("{}__cursor_run_", exec.tool_use_id))
            || queued.exec_id == exec.exec_id
    })
}

pub(super) fn ask_user_question_pending_exec(
    query_id: u32,
    ask: &AskQuestionInteractionQuery,
    emit_name: String,
) -> PendingCursorExec {
    let tool_use_id = if ask.tool_call_id.is_empty() {
        format!("ask_question_{query_id}")
    } else {
        ask.tool_call_id.clone()
    };
    PendingCursorExec {
        id: query_id.max(1),
        exec_id: Some(format!("ask_{tool_use_id}")),
        tool_use_id,
        claude_name: emit_name,
        claude_input: ask_user_question_input(ask.args.as_ref()),
        kind: CursorExecKind::ClientOnly,
    }
}

pub(super) fn ask_user_question_input(args: Option<&AskQuestionArgs>) -> serde_json::Value {
    args.map_or_else(|| map_ask_question_args(&AskQuestionArgs::default()), map_ask_question_args)
}

pub(super) fn advertised_claude_code_workflow(allowed: Option<&BTreeSet<String>>) -> bool {
    allowed.is_some_and(|set| {
        set.iter()
            .any(|name| strip_mcp_provider_prefix(name) == "Workflow")
    })
}

pub(super) fn synthetic_workflow_from_prompt(prompt: &str) -> Option<(String, String)> {
    // `user_prompt` is normally the full multi-turn Cursor payload.  A prior
    // workflow invocation must not authorize synthesis for a later ordinary
    // turn, so scope the probe to the final serialized user block.  Unit and
    // recovery callers may pass an unwrapped prompt; keep that form supported.
    let candidate = prompt
        .rfind("</user>")
        .and_then(|end| {
            let before = &prompt[..end];
            let start = before.rfind("<user>")?;
            Some(&before[start + "<user>".len()..])
        })
        .unwrap_or(prompt)
        .trim();
    // A current user block can contain a normal text prefix/suffix around one
    // or more serialized tool results.  Looking for an invocation in the raw
    // block would then treat tool output (which may quote the original
    // Workflow instruction) as a fresh request and emit the same tool again.
    // Remove every tool-result range before probing for an invocation; only
    // text authored outside a result can authorize synthetic recovery.
    let candidate = strip_serialized_tool_results(candidate);
    parse_injected_workflow(&candidate)
}

/// Remove serialized `<tool_result>...</tool_result>` ranges from a Cursor
/// prompt.  The prompt is an internal XML-ish envelope rather than a general
/// XML document, so a small case-insensitive scanner is more tolerant of
/// escaped content and malformed/truncated result payloads than a full XML
/// parser.  An unclosed result consumes the remainder conservatively.
pub(super) fn strip_serialized_tool_results(prompt: &str) -> String {
    const TOOL_RESULT_OPENERS: [&str; 2] = ["<tool_result", "<web_search_tool_result"];
    let mut output = String::with_capacity(prompt.len());
    let mut cursor = 0;
    while cursor < prompt.len() {
        let Some((relative_start, opener)) = TOOL_RESULT_OPENERS
            .iter()
            .filter_map(|opener| {
                find_ignore_ascii_case_at(&prompt[cursor..], opener).map(|start| (start, *opener))
            })
            .min_by_key(|(start, _)| *start)
        else {
            output.push_str(&prompt[cursor..]);
            break;
        };
        let start = cursor + relative_start;
        output.push_str(&prompt[cursor..start]);

        // Ensure this is an opening tool_result tag, not a similarly named
        // element (for example `<tool_result_extra>`).
        let after_name = start + opener.len();
        let Some(tag_end_rel) = prompt[after_name..].find('>') else {
            break;
        };
        let tag_end = after_name + tag_end_rel;
        if prompt.as_bytes()[after_name..tag_end]
            .first()
            .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
        {
            // Not a tool_result tag; retain the '<' and continue searching.
            output.push('<');
            cursor = start + 1;
            continue;
        }

        if prompt[after_name..tag_end].trim_end().ends_with('/') {
            cursor = tag_end + 1;
            continue;
        }
        let body_start = tag_end + 1;
        let closing = format!("</{}>", &opener[1..]);
        if let Some(close_rel) = find_ignore_ascii_case_at(&prompt[body_start..], &closing) {
            cursor = body_start + close_rel + closing.len();
        } else {
            // A truncated result cannot contain a valid outside invocation.
            break;
        }
    }
    output
}

/// Parse Claude Code injected slash text:
/// `Invoke: Workflow({ name: "deep-research", args: "..." })`
/// or `Run the "deep-research" workflow.`
pub(super) fn parse_injected_workflow(prompt: &str) -> Option<(String, String)> {
    if let Some(rest) = find_ignore_ascii_case(prompt, "Invoke: Workflow(") {
        let name = jsonish_quoted_field(rest, "name")?;
        let args = jsonish_quoted_field(rest, "args").unwrap_or_default();
        return Some((name, args));
    }
    parse_run_the_workflow(prompt)
}

pub(super) fn parse_run_the_workflow(prompt: &str) -> Option<(String, String)> {
    let lower = prompt.to_ascii_lowercase();
    let marker = "run the \"";
    let start = lower.find(marker)?;
    let name_start = start + marker.len();
    let name_end = lower[name_start..].find('"')?;
    let name = prompt[name_start..name_start + name_end].trim().to_string();
    if name.is_empty() {
        return None;
    }
    let after = lower[name_start + name_end + 1..].trim_start();
    if !after.starts_with("workflow") {
        return None;
    }
    Some((name, String::new()))
}

pub(super) fn find_ignore_ascii_case<'a>(haystack: &'a str, needle: &str) -> Option<&'a str> {
    let index = find_ignore_ascii_case_at(haystack, needle)?;
    Some(&haystack[index + needle.len()..])
}

pub(super) fn find_ignore_ascii_case_at(haystack: &str, needle: &str) -> Option<usize> {
    let hay = haystack.as_bytes();
    let needle_bytes = needle.as_bytes();
    if needle_bytes.is_empty() || hay.len() < needle_bytes.len() {
        return None;
    }
    (0..=hay.len() - needle_bytes.len())
        .find(|&i| hay[i..i + needle_bytes.len()].eq_ignore_ascii_case(needle_bytes))
}

pub(super) fn jsonish_quoted_field(source: &str, key: &str) -> Option<String> {
    let mut search = 0;
    while let Some(rel) = source[search..].find(key) {
        let abs = search + rel;
        let after_key = source[abs + key.len()..].trim_start();
        if let Some(rest) = after_key.strip_prefix(':') {
            let rest = rest.trim_start();
            if let Some(quote) = rest.chars().next().filter(|c| *c == '"' || *c == '\'') {
                let body = &rest[quote.len_utf8()..];
                if let Some(end) = body.find(quote) {
                    return Some(body[..end].to_string());
                }
            }
        }
        search = abs + key.len();
        if search >= source.len() {
            break;
        }
    }
    None
}

pub(super) fn synthetic_workflow_pending_exec(name: &str, args: &str) -> PendingCursorExec {
    let tool_use_id = format!("empty_turn_workflow_{name}");
    let id = {
        let mut hash: u32 = 0;
        for b in tool_use_id.as_bytes() {
            hash = hash.wrapping_mul(31).wrapping_add(u32::from(*b));
        }
        hash.max(1)
    };
    PendingCursorExec {
        id,
        exec_id: Some(format!("client_only_{tool_use_id}")),
        tool_use_id,
        claude_name: "Workflow".into(),
        claude_input: serde_json::json!({ "name": name, "args": args }),
        kind: CursorExecKind::ClientOnly,
    }
}
