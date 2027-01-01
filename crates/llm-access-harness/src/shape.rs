//! Corroborate tool names with top-level JSON Schema keys. The catalog has
//! already been bounded and deduplicated. Never inspect values, descriptions,
//! argument examples, instruction text or the self-reported application here.
use serde::Serialize;
use Family::{ClaudeCode, Codex, Dsh, Omp, OpenCode, Pi};

use super::detect::{DetectedHarness as Family, Tool};

/// Aggregate evidence only. Never persist a parameter name or sample.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct Evidence {
    candidate: &'static str,
    matched: usize,
    strong: usize,
    considered: usize,
    runner_up: usize,
}

pub(super) struct Assessment {
    pub decision: Result<Family, &'static str>,
    pub evidence: Option<Evidence>,
    pub confirmed: bool,
    pub conflicts: Vec<Conflict>,
}

/// Coarse built-in operation and count only, never a supplied name or schema.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Conflict {
    candidate: &'static str,
    operation: &'static str,
    missing: usize,
}

#[derive(Default)]
struct Score {
    hits: usize,
    strong: usize,
    distinct: bool,
    conflicts: Vec<Conflict>,
}

impl Score {
    fn conflict(&mut self, family: Family, name: &str, missing: usize) {
        let operation = match name {
            "read" | "Read" => "file_read",
            "write" | "Write" => "file_write",
            "edit" | "Edit" => "file_edit",
            "Bash" | "bash" | "exec_command" | "shell" | "eval" => "execution",
            "write_stdin" | "job_kill" | "job_output" => "process",
            "view_image" | "read_image" => "image",
            "glob" | "Glob" | "grep" => "local_search",
            "WebSearch" | "websearch" | "WebFetch" | "webfetch" => "network",
            "AskUserQuestion" | "request_user_input" | "request_user_input_async" | "question" => {
                "question"
            },
            "ToolSearch" | "Skill" => "capabilities",
            "subagent" | "Agent" => "delegation",
            _ => "planning",
        };
        self.conflicts.push(Conflict {
            candidate: family.id(),
            operation,
            missing,
        });
    }
}

struct Fields {
    required: &'static [&'static str],
    optional: &'static [&'static str],
    distinct: bool,
}

// A common operation (including a path-based read/write) can corroborate
// a family but cannot distinguish it from another client by itself.
fn fields(family: Family, name: &str) -> Option<Fields> {
    let distinctive = |required, optional| Fields {
        required,
        optional,
        distinct: true,
    };
    let common = |required, optional| Fields {
        required,
        optional,
        distinct: false,
    };
    Some(match (family, name) {
        (Codex, "exec_command") => distinctive(&["cmd"], &[
            "workdir",
            "yield_time_ms",
            "max_output_tokens",
            "tty",
            "shell",
            "login",
            "sandbox_permissions",
            "justification",
            "prefix_rule",
        ]),
        (Codex, "write_stdin") => {
            distinctive(&["session_id", "chars"], &["yield_time_ms", "max_output_tokens"])
        },
        (Codex, "view_image") => common(&["path"], &[]),
        (Codex, "update_plan") => distinctive(&["plan"], &["explanation"]),
        (Codex, "request_user_input" | "request_user_input_async") => {
            distinctive(&["questions"], &[])
        },
        (ClaudeCode, "Read") => {
            distinctive(&["file_path"], &["offset", "limit", "pages", "allow_large"])
        },
        (ClaudeCode, "Edit") => {
            distinctive(&["file_path", "old_string", "new_string"], &["replace_all"])
        },
        (ClaudeCode, "Write") => distinctive(&["file_path", "content"], &[]),
        (ClaudeCode, "Bash") => common(&["command"], &[
            "timeout",
            "description",
            "run_in_background",
            "dangerouslyDisableSandbox",
        ]),
        (ClaudeCode, "Glob") => common(&["pattern"], &["path"]),
        (ClaudeCode, "WebFetch") => common(&["url", "prompt"], &["offset"]),
        (ClaudeCode, "WebSearch") => common(&["query"], &["allowed_domains", "blocked_domains"]),
        (ClaudeCode, "Skill") => distinctive(&["skill"], &["args"]),
        (ClaudeCode, "Agent") => distinctive(&["prompt", "description"], &[
            "model",
            "subagent_type",
            "effort",
            "isolation",
        ]),
        (ClaudeCode, "ToolSearch") => distinctive(&["query"], &["max_results"]),
        (ClaudeCode, "TaskCreate") => {
            distinctive(&["subject", "description"], &["activeForm", "metadata"])
        },
        (ClaudeCode, "AskUserQuestion") => {
            distinctive(&["questions"], &["answers", "metadata", "annotations"])
        },
        (OpenCode, "edit") => distinctive(&["oldString", "newString"], &["path", "replaceAll"]),
        (OpenCode, "shell") => distinctive(&["command", "workdir"], &["background", "timeout"]),
        (OpenCode, "bash") => common(&["command", "workdir"], &["timeout"]),
        (OpenCode, "question") => common(&["questions"], &[]),
        (OpenCode, "webfetch") => distinctive(&["url"], &["format", "timeout"]),
        (OpenCode, "websearch") => common(&["query"], &[]),
        (OpenCode, "todowrite") => distinctive(&["todos"], &[]),
        (OpenCode, "subagent") => {
            distinctive(&["agent", "prompt"], &["description", "model", "sessionID"])
        },
        (OpenCode, "glob") => common(&["pattern", "path"], &["limit", "hidden"]),
        (OpenCode, "grep") => {
            common(&["pattern", "path", "include"], &["literal", "limit", "caseSensitive"])
        },
        (OpenCode | Pi, "read") => common(&["path"], &["offset", "limit"]),
        (OpenCode | Pi, "write") => common(&["path", "content"], &[]),
        (Pi, "edit") => distinctive(&["edits"], &["path"]),
        (Pi, "bash") => common(&["command"], &["timeout"]),
        (Omp, "read") => common(&["i", "path"], &[]),
        (Omp, "write") => common(&["i", "path", "content"], &[]),
        (Omp, "edit") => distinctive(&["i", "input"], &[]),
        (Omp, "task") => distinctive(&["tasks", "i"], &["context"]),
        (Omp, "todo") => distinctive(&["op", "items"], &["phase", "list", "task", "i"]),
        (Omp, "grep") => distinctive(&["pattern", "i", "path"], &["case", "gitignore", "skip"]),
        (Omp, "eval") => distinctive(&["code", "language"], &["title", "timeout", "reset"]),
        (Dsh, "read") => common(&["file_path"], &["offset", "limit"]),
        (Dsh, "write") => {
            distinctive(&["file_path", "content", "sandbox_permissions"], &["justification"])
        },
        (Dsh, "edit") => {
            distinctive(&["file_path", "old_string", "new_string", "sandbox_permissions"], &[
                "justification",
                "replace_all",
            ])
        },
        (Dsh, "job_output") => distinctive(&["job_id", "wait"], &["timeout_ms"]),
        (Dsh, "job_kill") => distinctive(&["job_id"], &["reason"]),
        (Dsh, "read_image") => common(&["file_path"], &[]),
        (Dsh, "create_goal") => distinctive(&["objective", "max_goal_rounds"], &[]),
        _ => return None,
    })
}

fn score(tool: &Tool<'_>, family: Family, tally: &mut Score) {
    let Some(props) = tool.properties.filter(|p| !p.is_empty()) else { return };
    if family == Pi && tool.name == "edit" {
        if let Some(edits) = props.get("edits") {
            if edits.get("type").is_some_and(|kind| kind != "array")
                || edits.get("items").is_some_and(|items| {
                    !items.is_object()
                        || items.get("type").is_some_and(|kind| kind != "object")
                        || items.get("properties").is_some_and(|fields| {
                            fields.get("oldText").is_none() || fields.get("newText").is_none()
                        })
                })
            {
                tally.conflict(family, &tool.name, 0);
                return;
            }
        }
    }
    // Older OpenCode file tools used a different path argument. Both
    // generations contribute to the same score, at most once per declaration.
    let pattern = match (family, tool.name.as_str()) {
        (OpenCode, "read") if props.contains_key("filePath") => Fields {
            required: &["filePath"],
            optional: &["limit", "offset"],
            distinct: true,
        },
        (OpenCode, "write") if props.contains_key("filePath") => Fields {
            required: &["filePath", "content"],
            optional: &[],
            distinct: true,
        },
        (OpenCode, "edit") if props.contains_key("filePath") => Fields {
            required: &["filePath", "oldString", "newString"],
            optional: &["replaceAll"],
            distinct: true,
        },
        _ => {
            let Some(pattern) = fields(family, &tool.name) else { return };
            pattern
        },
    };
    let missing = pattern
        .required
        .iter()
        .filter(|key| !props.contains_key(**key))
        .count();
    if missing > 0 {
        tally.conflict(family, &tool.name, missing);
        return;
    }
    let expected = pattern.required.len() + pattern.optional.len();
    let shared = pattern.required.len()
        + pattern
            .optional
            .iter()
            .filter(|key| props.contains_key(**key))
            .count();
    let union = expected + props.len() - shared;
    // Accept small optional-parameter changes, never a missing core field.
    if shared * 5 >= union * 4 {
        tally.hits += 1;
        tally.strong += usize::from(shared >= 3);
        tally.distinct |= pattern.distinct;
    }
}

pub(super) fn assess(tools: &[Tool<'_>], names: Result<Family, &'static str>) -> Assessment {
    let mut scores =
        [ClaudeCode, Codex, OpenCode, Omp, Pi, Dsh].map(|family| (family, Score::default()));
    let mut considered = 0;
    let mut foreign = false;
    for tool in tools {
        if !tool.direct || tool.name.starts_with("mcp__") {
            continue;
        }
        considered += 1;
        foreign |= matches!(tool.name.as_str(), "tool_use" | "codebase-search");
        if tool.properties.is_some() {
            for (family, tally) in &mut scores {
                score(tool, *family, tally);
            }
        }
    }
    let name_conflicts = scores
        .iter()
        .find(|(id, s)| names == Ok(*id) && !s.conflicts.is_empty())
        .map(|(_, score)| score.conflicts.clone());
    scores.sort_unstable_by_key(|(_, s)| std::cmp::Reverse(s.hits));
    let [(candidate, best), (_, next), ..] = &scores;
    let qualified =
        |s: &Score| s.distinct && s.hits >= 3 && (2 * s.hits >= considered || s.strong >= 4);
    let ambiguous = (best.hits == next.hits && best.hits >= 3 && (best.distinct || next.distinct))
        || scores.iter().filter(|(_, score)| qualified(score)).count() > 1;
    let selected = qualified(best) && best.hits > next.hits;
    let evidence = (best.hits >= 2 && best.hits > next.hits).then_some(Evidence {
        candidate: candidate.id(),
        matched: best.hits,
        strong: best.strong,
        considered,
        runner_up: next.hits,
    });
    let mut conflicts = Vec::new();
    let decision = if names == Err("mixed_signatures")
        || ambiguous
        || (selected && names.is_ok_and(|id| id != *candidate))
    {
        Err("mixed_signatures")
    } else if name_conflicts.is_some() || (selected && !best.conflicts.is_empty()) {
        conflicts = name_conflicts.unwrap_or_else(|| best.conflicts.clone());
        conflicts.sort_unstable();
        conflicts.dedup();
        conflicts.truncate(4);
        Err("schema_conflict")
    } else if selected && !(*candidate == Dsh && foreign) {
        Ok(*candidate)
    } else {
        names
    };
    Assessment {
        decision,
        evidence,
        conflicts,
        confirmed: selected && decision == Ok(*candidate),
    }
}
