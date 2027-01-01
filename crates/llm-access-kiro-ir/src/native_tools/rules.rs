//! Kiro IDE 1.7.54 and 1.7.76 names. An entry is an alias for
//! a declared client function, never a grant to run a local or hosted tool.
//! Keep the harness-specific contract for optional parameters and units.

use serde_json::{Map, Value};

type Fields = &'static [(&'static str, &'static str)];

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Rule {
    pub source: &'static str,
    pub target: &'static str,
    pub core: Fields,
    pub optional: Fields,
}

const PATH: Fields = &[("path", "path")];
const FILE: Fields = &[("file_path", "path")];
const WRITE: Fields = &[("path", "path"), ("content", "text")];
const WRITE_FILE: Fields = &[("file_path", "path"), ("content", "text")];
const EDIT: Fields = &[("file_path", "path"), ("old_string", "oldStr"), ("new_string", "newStr")];
const COMMAND: Fields = &[("command", "command")];
const QUERY: Fields = &[("pattern", "query")];
const URL: Fields = &[("url", "url")];

/// A literal match is useful in Usage, but grants no capabilities and
/// implies nothing about the semantics of a caller's own function.
pub(super) fn same_name(name: &str) -> bool {
    identity(name).is_some()
}

pub(super) fn lookup(family: &str, name: &str, properties: &Map<String, Value>) -> Option<Rule> {
    let rule = |source, target, core: Fields, optional: Fields| Rule {
        source,
        target,
        core,
        optional,
    };
    // Match the exact, unqualified public name. Never strip plugin namespaces.
    Some(match (family, name) {
        ("claude-code", "Read") => rule("Read", "read_file", FILE, &[]),
        ("claude-code", "Write") => rule("Write", "fs_write", WRITE_FILE, &[]),
        ("claude-code", "Edit") => rule("Edit", "str_replace", EDIT, &[]),
        ("claude-code", "Bash") => {
            rule("Bash", "run_command", COMMAND, &[("run_in_background", "start_in_background")])
        },
        ("claude-code", "Glob") => rule("Glob", "file_search", QUERY, &[]),
        ("claude-code", "Grep") => {
            rule("Grep", "grep_search", QUERY, &[("glob", "includePattern")])
        },
        ("claude-code", "WebFetch") => rule("WebFetch", "web_fetch", URL, &[]),
        ("codex", "exec_command") => {
            rule("exec_command", "run_command", &[("cmd", "command")], &[("workdir", "cwd")])
        },
        // Image-only tools cannot be broadened to arbitrary files.
        ("opencode", "read") if properties.contains_key("filePath") => {
            rule("read", "read_file", &[("filePath", "path")], &[])
        },
        ("opencode", "write") if properties.contains_key("filePath") => {
            rule("write", "fs_write", &[("filePath", "path"), ("content", "text")], &[])
        },
        ("opencode", "edit") => {
            let core: Fields = if properties.contains_key("filePath") {
                &[("filePath", "path"), ("oldString", "oldStr"), ("newString", "newStr")]
            } else {
                &[("path", "path"), ("oldString", "oldStr"), ("newString", "newStr")]
            };
            rule("edit", "str_replace", core, &[("replaceAll", "replace_all")])
        },
        ("opencode", "shell") => rule("shell", "run_command", COMMAND, &[
            ("workdir", "cwd"),
            ("background", "start_in_background"),
        ]),
        ("opencode", "webfetch") => rule("webfetch", "web_fetch", URL, &[]),
        ("opencode", "list") => rule("list", "list_directory", PATH, &[]),
        ("opencode" | "pi" | "omp", "read") => rule("read", "read_file", PATH, &[]),
        ("opencode" | "pi" | "omp", "write") => rule("write", "fs_write", WRITE, &[]),
        ("opencode" | "pi" | "omp" | "dsh", "glob") => rule("glob", "file_search", QUERY, &[]),
        ("opencode" | "pi" | "omp" | "dsh", "grep") => {
            rule("grep", "grep_search", QUERY, &[("include", "includePattern")])
        },
        ("opencode" | "pi" | "omp", "ls") => rule("ls", "list_directory", PATH, &[]),
        ("opencode" | "pi" | "omp" | "dsh", "bash") => rule("bash", "run_command", COMMAND, &[
            ("workdir", "cwd"),
            ("run_in_background", "start_in_background"),
        ]),
        ("pi", "edit") if !properties.contains_key("edits") => rule(
            "edit",
            "str_replace",
            &[("path", "path"), ("oldText", "oldStr"), ("newText", "newStr")],
            &[],
        ),
        ("dsh", "read") => rule("read", "read_file", FILE, &[]),
        ("dsh", "write") => rule("write", "fs_write", WRITE_FILE, &[]),
        ("dsh", "edit") => rule("edit", "str_replace", EDIT, &[]),
        // Web search, MCP, input continuations, patches, multi-edits and
        // delegation have different execution or authorization contracts.
        _ => return None,
    })
}

/// Validate already-native client functions too. The name alone never
/// identifies an operation or grants access to hosted tools.
pub(super) fn identity(name: &str) -> Option<Rule> {
    let (target, core): (_, Fields) = match name {
        "read_file" => ("read_file", PATH),
        "fs_write" => ("fs_write", &[("path", "path"), ("text", "text")]),
        "str_replace" => {
            ("str_replace", &[("path", "path"), ("oldStr", "oldStr"), ("newStr", "newStr")])
        },
        "run_command" => ("run_command", COMMAND),
        "file_search" => ("file_search", &[("query", "query")]),
        "grep_search" => ("grep_search", &[("query", "query")]),
        "list_directory" => ("list_directory", PATH),
        "web_fetch" => ("web_fetch", URL),
        _ => return None,
    };
    Some(Rule {
        source: target,
        target,
        core,
        optional: &[],
    })
}
