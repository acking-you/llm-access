//! One ordered, bounded tool index per request. It carries no schemas,
//! arguments, tool results, user text or executable definitions. Decisions
//! must come from the plan actually compiled, not a second name matcher.
use std::collections::{BTreeMap, HashMap};

use serde_json::{json, Value};

use super::RequestUsage;

const MAX_ENTRIES: usize = 1024;
const MAX_NAME_BYTES: usize = 24 * 1024;

pub(super) struct Original {
    total: usize,
    names: Vec<Option<String>>,
    pub(super) deferred_placeholder: bool,
}

fn visible(name: &str) -> bool {
    if name.is_empty()
        || name.len() > 512
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_.:-/".contains(&c))
        || name.starts_with('/')
        || name.contains("..")
        || name.contains("//")
    {
        return false;
    }
    let lower = name.to_ascii_lowercase();
    ![
        "sf_emit_structured_output",
        "mcp__responses__",
        "bearer",
        "sk-",
        "ghp_",
        "github_pat_",
        "xoxb-",
        "xoxp-",
        "akia",
        "asia",
        "eyj",
    ]
    .iter()
    .any(|s| lower.starts_with(s))
        && !["__sk-", "__ghp_", "__github_pat_", "__eyj", "__bearer", "://"]
            .iter()
            .any(|s| lower.contains(s))
        && !name
            .split(['_', '-', '.', ':', '/'])
            .any(|word| word.len() >= 32 && word.bytes().any(|b| b.is_ascii_digit()))
}

impl Original {
    fn capture(tools: &[Value], aliases: Option<&BTreeMap<String, String>>) -> Self {
        let mut left = MAX_NAME_BYTES;
        let mut names = Vec::with_capacity(tools.len().min(MAX_ENTRIES));
        for tool in tools.iter().take(MAX_ENTRIES) {
            let name = tool
                .get("name")
                .and_then(Value::as_str)
                .map(|name| {
                    aliases
                        .and_then(|a| a.get(name))
                        .map_or(name, String::as_str)
                })
                .filter(|name| visible(name));
            let Some(remaining) = left.checked_sub(name.map_or(0, str::len)) else { break };
            left = remaining;
            names.push(name.map(str::to_owned));
        }
        // Only the original Claude Code marker is disposable. The lowered
        // Messages schema no longer contains the defer_loading flag.
        let deferred_placeholder = tools.len() <= MAX_ENTRIES
            && tools.iter().any(|t| t["name"] == "ToolSearch")
            && tools
                .iter()
                .filter(|t| t["name"] == "DeferredToolPlaceholder")
                .count()
                == 1
            && tools.iter().any(|t| {
                t["name"] == "DeferredToolPlaceholder"
                    && t["defer_loading"] == true
                    && t["description"]
                        == "Reserved placeholder that keeps deferred tool loading active; never \
                            call this tool."
                    && t["input_schema"] == json!({"type":"object","properties":{}})
            });
        Self {
            total: tools.len(),
            names,
            deferred_placeholder,
        }
    }
}

impl RequestUsage {
    pub(in crate::provider) fn record_tool_catalog(
        &self,
        request: &Value,
        aliases: Option<&BTreeMap<String, String>>,
    ) {
        if let Some(tools) = request["tools"].as_array().filter(|t| !t.is_empty()) {
            self.catalog
                .get_or_init(|| Original::capture(tools, aliases));
        }
    }

    pub(super) fn add_tool_catalog(&self, data: &mut Value) {
        let Some(original) = self.catalog.get() else { return };
        let native = self.native_tools.get();
        let bridge = native.map(|t| t.latest.lock().clone()).unwrap_or_default();
        let failure = native
            .and_then(|t| t.incompatible.get().copied())
            .filter(|_| !bridge.is_claude_catalog());
        let mut decisions = HashMap::new();
        if failure.is_none() {
            bridge.visit_catalog(|name, action, target| {
                decisions.insert(name, (action, target));
            });
        }
        let mut left = MAX_NAME_BYTES;
        let mut entries = Vec::with_capacity(original.names.len());
        for (i, name) in original.names.iter().enumerate() {
            if let Some((reason, Some(position))) = failure {
                if position == i + 1 {
                    entries.push(json!([name, "invalid", reason]));
                    continue;
                }
            }
            let (action, target) = name
                .as_deref()
                .and_then(|n| decisions.get(n))
                .copied()
                .unwrap_or(("uncompiled", None));
            let target = target.filter(|s| s.len() <= left && visible(s));
            left -= target.map_or(0, str::len);
            entries.push(json!([name, action, target]));
        }
        let mut catalog = json!({"version":1, "total":original.total, "entries":entries});
        if let Some((reason, position)) = failure {
            catalog["failure"] = json!({"reason":reason,"position":position});
        }
        data["kiro_tool_catalog"] = catalog;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_index_resolves_client_names_and_never_serializes_payloads() {
        let aliases =
            BTreeMap::from([("mcp__responses__internal".to_owned(), "FindFile".to_owned())]);
        let input = json!([
            {"name":"mcp__responses__internal", "input_schema":{"private_field":"private_value"}},
            {"name":"sk-test-do-not-log"}, {"name":"unsafe/../path"},
            {"name":"mcp__server__search"}, {"name":"sf_emit_structured_output_shadow"},
            {"name":"line\nbreak"}, {"name":"https://example.invalid"}, {}
        ]);
        let original = Original::capture(input.as_array().expect("array"), Some(&aliases));
        assert_eq!(original.names, [
            Some("FindFile".into()),
            None,
            None,
            Some("mcp__server__search".into()),
            None,
            None,
            None,
            None
        ]);
        let many = Original::capture(&vec![json!({"name":"a"}); 2048], None);
        assert_eq!(many.total, 2048);
        assert_eq!(many.names.len(), MAX_ENTRIES);
        let large = Original::capture(&vec![json!({"name":"a".repeat(512)}); 100], None);
        assert_eq!(large.names.len(), MAX_NAME_BYTES / 512);
    }
}
