//! Canonical downstream tool identity and advertised-name resolution.
//!
//! Cursor native events, XML recovery, buffered SSE and live BiDi must all
//! choose the exact spelling registered by the downstream agent. Provider-
//! qualified MCP names remain exact identities; only the explicit Claude Code
//! alias table may cross spellings.

use std::collections::BTreeSet;

use super::{
    native_tools::advertised_name_fallbacks,
    request::{
        claude_tool_names_equivalent, cursor_mcp_wire_name, is_claude_local_mcp_spelling,
        is_text_editor_tool_name, preferred_text_editor_name, strip_mcp_provider_prefix,
    },
};

/// Resolve a mapped tool name for buffered/compatibility paths.
///
/// A missing catalog preserves the historical unfiltered behavior. An
/// explicitly empty catalog still suppresses every tool.
pub(crate) fn resolve_advertised_name(
    mapped_name: &str,
    allowed: Option<&BTreeSet<String>>,
) -> Option<String> {
    let Some(allowed) = allowed else {
        return Some(mapped_name.to_string());
    };
    resolve_from_catalog(mapped_name, allowed)
}

/// Resolve a name for live agent execution, where a non-empty advertised
/// catalog is mandatory before the proxy may expose a downstream tool call.
pub(crate) fn resolve_advertised_name_strict(
    mapped_name: &str,
    allowed: Option<&BTreeSet<String>>,
) -> Option<String> {
    resolve_from_catalog(mapped_name, allowed.filter(|catalog| !catalog.is_empty())?)
}

fn resolve_from_catalog(mapped_name: &str, allowed: &BTreeSet<String>) -> Option<String> {
    // PiEdit historically maps to Edit, while current Claude Code advertises
    // a schema-less string-replacement tool. Prefer that exact modern spelling
    // before accepting the legacy Edit entry.
    if (mapped_name.eq_ignore_ascii_case("Edit") || is_text_editor_tool_name(mapped_name))
        && let Some(name) = preferred_text_editor_name(allowed)
    {
        return Some(name);
    }
    if allowed.contains(mapped_name) {
        return Some(mapped_name.to_string());
    }
    // Write must never fall back to Claude Edit: their input schemas differ.
    for candidate in advertised_name_fallbacks(mapped_name) {
        if allowed.contains(*candidate) {
            return Some((*candidate).to_string());
        }
    }
    // Only explicitly known Claude aliases are eligible for case-insensitive
    // matching. Arbitrary MCP names remain provider- and case-exact.
    if let Some(hit) = allowed.iter().find(|candidate| {
        candidate.eq_ignore_ascii_case(mapped_name)
            && claude_tool_names_equivalent(mapped_name, candidate)
    }) {
        return Some(hit.clone());
    }
    if let Some(hit) = allowed
        .iter()
        .find(|candidate| claude_tool_names_equivalent(mapped_name, candidate))
    {
        return Some(hit.clone());
    }

    // Older Claude clients retain a synthetic claude-local provider prefix in
    // tool history. Compare recognized aliases by leaf while retaining the
    // exact spelling advertised by the client.
    if is_claude_local_mcp_spelling(mapped_name)
        || allowed
            .iter()
            .any(|candidate| is_claude_local_mcp_spelling(candidate))
    {
        let leaf = strip_mcp_provider_prefix(mapped_name);
        if let Some(hit) = allowed.iter().find(|candidate| {
            is_claude_local_mcp_spelling(candidate)
                && strip_mcp_provider_prefix(candidate).eq_ignore_ascii_case(leaf)
                && claude_tool_names_equivalent(leaf, strip_mcp_provider_prefix(candidate))
        }) {
            return Some(hit.clone());
        }
        if let Some(hit) = allowed.iter().find(|candidate| {
            is_claude_local_mcp_spelling(candidate)
                && claude_tool_names_equivalent(leaf, strip_mcp_provider_prefix(candidate))
        }) {
            return Some(hit.clone());
        }
        if is_claude_local_mcp_spelling(mapped_name)
            && let Some(hit) = allowed.iter().find(|candidate| {
                candidate.eq_ignore_ascii_case(leaf)
                    && claude_tool_names_equivalent(leaf, candidate)
            })
        {
            return Some(hit.clone());
        }
        if is_claude_local_mcp_spelling(mapped_name)
            && let Some(hit) = allowed
                .iter()
                .find(|candidate| claude_tool_names_equivalent(leaf, candidate))
        {
            return Some(hit.clone());
        }
    }

    if mapped_name.contains("__") {
        if let Some(hit) = allowed
            .iter()
            .find(|candidate| cursor_mcp_wire_name(candidate) == mapped_name)
        {
            return Some(hit.clone());
        }
        if let Some(hit) = allowed
            .iter()
            .find(|candidate| candidate.as_str() == mapped_name)
        {
            return Some(hit.clone());
        }
    }
    if mapped_name == "Bash" && allowed.iter().any(|name| name.eq_ignore_ascii_case("bash")) {
        return allowed
            .iter()
            .find(|name| name.eq_ignore_ascii_case("bash"))
            .cloned();
    }
    None
}
