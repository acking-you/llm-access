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

/// Exact alternative spellings for direct client functions. This path does
/// not identify a harness, infer an operation from fields, or strip prefixes.
/// Bindings still have to validate the schema, history and entire catalog.
pub(super) fn direct_alias(name: &str, props: &Map<String, Value>) -> Option<Rule> {
    let path: Fields = if props.contains_key("filePath") {
        &[("filePath", "path")]
    } else if props.contains_key("file_path") {
        FILE
    } else {
        PATH
    };
    let write: Fields = if props.contains_key("filePath") {
        &[("filePath", "path"), ("content", "text")]
    } else if props.contains_key("file_path") {
        WRITE_FILE
    } else {
        WRITE
    };
    let native = |source, target| {
        identity(target).map(|rule| Rule {
            source,
            ..rule
        })
    };
    let (source, target, core) = match name {
        "readFile" => ("readFile", "read_file", path),
        "writeFile" => ("writeFile", "fs_write", write),
        "write_file" => ("write_file", "fs_write", write),
        "fsWrite" => return native("fsWrite", "fs_write"),
        "strReplace" => return native("strReplace", "str_replace"),
        "runCommand" => return native("runCommand", "run_command"),
        "shell_command" => ("shell_command", "run_command", COMMAND),
        "fileSearch" => return native("fileSearch", "file_search"),
        "grepSearch" => return native("grepSearch", "grep_search"),
        "listDirectory" => return native("listDirectory", "list_directory"),
        "list_dir" => ("list_dir", "list_directory", PATH),
        "webFetch" => return native("webFetch", "web_fetch"),
        _ => return None,
    };
    Some(Rule {
        source,
        target,
        core,
        optional: &[],
    })
}

/// Keep a required canonical path and one *optional* string alias as two
/// distinct client fields. No value is merged, guessed or overwritten. A
/// required noncanonical path cannot take this shortcut.
pub(super) fn read_with_native_path(name: &str, schema: &Value) -> Option<Rule> {
    let source = match name {
        "read" => "read",
        "Read" => "Read",
        "readFile" => "readFile",
        _ => return None,
    };
    let props = schema.get("properties")?.as_object()?;
    if !props.contains_key("path") {
        return None;
    }
    let field = match (props.get("filePath"), props.get("file_path")) {
        (Some(field), None) | (None, Some(field)) => field,
        _ => return None,
    };
    let required = schema.get("required")?.as_array()?;
    if required.len() > 64
        || field.get("type")?.as_str()? != "string"
        || !required.iter().any(|k| k == "path")
        || required.iter().any(|k| k == "filePath" || k == "file_path")
    {
        return None;
    }
    Some(Rule {
        source,
        target: "read_file",
        core: PATH,
        optional: &[],
    })
}
