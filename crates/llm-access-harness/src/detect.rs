//! Positive tool evidence only. Adapted under MIT from Liftgate 9e2626a9
//! (harness_prompt/detection.rs and session_key/codemode.rs). See
//! LIFTGATE-LICENSE-MIT. Borrow parsed schemas to preserve the gateway's
//! JSON map semantics and avoid parsing declarations a second time.
use serde_json::{Map, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DetectedHarness {
    Codex,
    ClaudeCode,
    OpenCode,
    Omp,
    Pi,
    Dsh,
}

impl DetectedHarness {
    pub(super) fn id(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::ClaudeCode => "claude-code",
            Self::OpenCode => "opencode",
            Self::Omp => "omp",
            Self::Pi => "pi",
            Self::Dsh => "dsh",
        }
    }
}

pub(super) struct Tool<'a> {
    pub name: String,
    pub description: Option<&'a str>,
    pub custom: bool,
    pub format: String,
    pub properties: Option<&'a Map<String, Value>>,
}

impl Tool<'_> {
    fn has(&self, name: &str) -> bool {
        self.properties.is_some_and(|p| p.contains_key(name))
    }
    fn description_has(&self, needles: &[&str]) -> bool {
        self.description
            .is_some_and(|d| needles.iter().any(|s| d.contains(s)))
    }
    fn shell(&self, kind: &str) -> bool {
        self.name == "shell"
            && self
                .properties
                .and_then(|p| p.get("command"))
                .and_then(|c| c.get("type"))
                .and_then(Value::as_str)
                == Some(kind)
    }
    fn codex_exec(&self) -> bool {
        (self.name == "exec" || self.name.ends_with(".exec"))
            && (self.custom
                || self.description_has(&[
                    "declare const tools",
                    "globalThis.tools",
                    "Tool TypeScript declarations:",
                    "// @exec:",
                ]))
    }
    fn opencode_patch(&self) -> bool {
        if self.name != "patch" {
            return false;
        }
        let v4a = self.description_has(&["*** Begin Patch"]);
        if self.custom {
            v4a || self.format.contains("*** Begin Patch")
        } else {
            self.has("patchText") || (v4a && self.has("patch"))
        }
    }
    fn opencode_execute(&self) -> bool {
        self.name == "execute"
            && (self.custom
                || self.description_has(&[
                    "Code Mode runtime",
                    "Code Mode catalog",
                    "Only Code Mode tools listed here",
                    "confined orchestration script",
                    "tools.$codemode.search",
                    "Bun.file",
                ])
                || self.properties.is_some_and(|p| {
                    p.contains_key("code")
                        && p.keys()
                            .all(|k| matches!(k.as_str(), "code" | "timeout" | "background"))
                }))
    }
    fn omp_tool(&self) -> bool {
        match self.name.as_str() {
            "edit" => {
                self.custom
                    || (self.has("input") && !self.has("oldString") && !self.has("old_string"))
            },
            "bash" => self.has("pty") && self.has("ready"),
            "todo" => self.has("op") && self.has("items"),
            "eval" => {
                self.description_has(&[
                    "<prelude>",
                    "await tool.",
                    "persistent kernels",
                    "top-level state persists",
                ]) || if self.custom {
                    self.format.contains("<prelude>")
                        || self.format.contains("persistent kernels")
                        || (self.format.contains("language") && self.format.contains("code"))
                } else {
                    self.has("language") && self.has("code")
                }
            },
            _ => false,
        }
    }
    fn pi_codemode(&self) -> bool {
        self.name == "codemode"
            && (self.custom
                || self.description_has(&[
                    "ALL_TOOLS",
                    "// @options:",
                    "searchTools(",
                    "describeTool(",
                    "QuickJS",
                    "Script completed",
                ])
                || self
                    .properties
                    .is_some_and(|p| p.len() == 1 && p.contains_key("code")))
    }
    fn dsh_run_code(&self) -> bool {
        if self.name != "run_code" {
            return false;
        }
        let desc = self.description_has(&[
            "await tools.",
            "erasable syntax",
            "erasable TypeScript",
            "TypeScript program against the available tools",
            "BODY of an async function",
            "ToolArgsMap",
            "ToolCallError",
            "inspect(",
            "TypeScript REPL statements",
        ]);
        if self.custom {
            desc || self.format.contains("tools.") || self.format.contains("inspect(")
        } else {
            desc && self.has("code")
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FileToolConvention {
    /// OpenCode's camelCase `filePath` / `oldString`.
    OpenCode,
    /// Pi (`@earendil-works/pi-coding-agent` /
    /// `@mariozechner/pi-coding-agent`): `path` plus `edits: [{ oldText,
    /// newText }]`.
    Pi,
    /// DeepSeek Harness (`@deepseek-ai/dsh`) or snake_case file tools:
    /// `file_path` / `old_string`.
    Dsh,
    /// An edit shape shared by callers with no positive harness identification.
    Foreign,
}

/// Classifies a lowercase file tool by its parameter names; `None` when the
/// tool is not a file tool or its schema carries no harness-specific naming
/// (such as a bare `path`).
#[must_use]
fn file_tool_convention(spec: &Tool<'_>) -> Option<FileToolConvention> {
    if !matches!(spec.name.as_str(), "read" | "write" | "edit") {
        return None;
    }
    let props = spec.properties?;
    if props.contains_key("filePath") || props.contains_key("oldString") {
        Some(FileToolConvention::OpenCode)
    } else if spec.name == "edit"
        && props
            .get("edits")
            .and_then(|edits| edits.pointer("/items/properties"))
            .and_then(serde_json::Value::as_object)
            .is_some_and(|fields| fields.contains_key("oldText") && fields.contains_key("newText"))
    {
        Some(FileToolConvention::Pi)
    } else if props.contains_key("file_path") || props.contains_key("old_string") {
        Some(FileToolConvention::Dsh)
    } else if props.contains_key("edits") || props.contains_key("oldText") {
        Some(FileToolConvention::Foreign)
    } else {
        None
    }
}

pub(super) fn identify(client_tools: &[Tool<'_>]) -> Result<DetectedHarness, &'static str> {
    let mut has_codex_strong_identity = false;
    let mut codex_companion_count: u32 = 0;
    let mut codex_score: u32 = 0;

    let mut has_claude_strong_identity = false;
    let mut claude_companion_count: u32 = 0;
    let mut claude_score: u32 = 0;

    let mut has_opencode_strong_identity = false;
    let mut has_opencode_v2_marker = false;
    let mut has_opencode_file_schema = false;
    let mut has_foreign_file_schema = false;
    let mut opencode_companion_count: u32 = 0;
    let mut opencode_score: u32 = 0;

    let mut has_omp_identity = false;
    let mut omp_primary_score: u32 = 0;
    let mut omp_secondary_score: u32 = 0;

    let mut has_pi_strong_identity = false;
    let mut has_pi_file_schema = false;
    let mut pi_score: u32 = 0;

    // WrongStack shares dsh's `plugin_manager` and its snake_case file tools.
    let has_wrongstack_tools = client_tools
        .iter()
        .any(|spec| matches!(spec.name.as_str(), "tool_use" | "codebase-search"));
    let mut has_dsh_strong_identity = false;
    let mut has_dsh_file_schema = false;
    let mut has_dsh_distinct_companion = false;
    let mut dsh_score: u32 = 0;

    for spec in client_tools {
        let name = spec.name.as_str();
        match file_tool_convention(spec) {
            Some(FileToolConvention::OpenCode) => has_opencode_file_schema = true,
            Some(FileToolConvention::Pi) => {
                has_pi_file_schema = true;
                has_pi_strong_identity = true;
                has_foreign_file_schema = true;
                pi_score = pi_score.saturating_add(5);
            },
            Some(FileToolConvention::Dsh) => {
                has_dsh_file_schema = true;
                has_foreign_file_schema = true;
                dsh_score = dsh_score.saturating_add(2);
            },
            Some(FileToolConvention::Foreign) => has_foreign_file_schema = true,
            None => {},
        }
        if spec.codex_exec()
            || matches!(
                name,
                "exec_command"
                    | "write_stdin"
                    | "__codex_local_shell"
                    | "__codex_tool_search"
                    | "request_user_input_async"
                    | "send_message_to_user_async"
                    | "get_context_remaining"
                    | "list_agent_models"
                    | "send_user_message_async"
                    | "js_repl"
                    | "js_repl_reset"
            )
            || name.starts_with("mcp__codex_apps__")
            || name.starts_with("mcp__codex_app.")
            || name.starts_with("mcp__codex_app__")
            || name.starts_with("codex_app.")
            || name.starts_with("mcp__codex_tui")
            || name.starts_with("mcp__node_repl")
            || name.starts_with("mcp__cua_repl")
            || name.starts_with("multi_agent_v1.")
            || name.starts_with("multi_agent_v2.")
            || name.starts_with("collaboration.")
            || (name == "apply_patch" && spec.custom)
            || spec
                .description
                .is_some_and(|d| d.contains("exec tool declaration:"))
        {
            has_codex_strong_identity = true;
            codex_score = codex_score.saturating_add(4);
        } else if spec.shell("array")
            || matches!(
                name,
                "shell_command"
                    | "apply_patch"
                    | "view_image"
                    | "update_plan"
                    | "request_user_input"
                    | "spawn_agent"
                    | "wait_agent"
                    | "close_agent"
                    | "resume_agent"
            )
            || name.starts_with("clock.")
        {
            codex_companion_count = codex_companion_count.saturating_add(1);
            codex_score = codex_score.saturating_add(2);
        }

        if matches!(
            name,
            "MultiEdit"
                | "NotebookEdit"
                | "TodoWrite"
                | "TaskCreate"
                | "TaskUpdate"
                | "TaskGet"
                | "TaskList"
                | "TaskOutput"
                | "TaskStop"
                | "BashOutput"
                | "KillShell"
                | "EnterPlanMode"
                | "ExitPlanMode"
                | "EnterWorktree"
                | "ExitWorktree"
                | "Workflow"
                | "AskUserQuestion"
                | "SlashCommand"
                | "ToolSearch"
                | "DeferredToolPlaceholder"
                | "ReportFindings"
                | "ListAgents"
                | "TeamCreate"
                | "TeamDelete"
                | "CronCreate"
                | "CronDelete"
                | "CronList"
                | "ScheduleWakeup"
                | "PushNotification"
                | "RemoteTrigger"
                | "ListMcpResourcesTool"
                | "ReadMcpResourceTool"
        ) || name.starts_with("mcp__claude_ai_")
            || name.starts_with("mcp__plugin_")
        {
            has_claude_strong_identity = true;
            claude_score = claude_score.saturating_add(4);
        } else if matches!(
            name,
            "Bash"
                | "PowerShell"
                | "REPL"
                | "Agent"
                | "Skill"
                | "SendMessage"
                | "Monitor"
                | "Read"
                | "Edit"
                | "Write"
                | "Glob"
                | "Grep"
                | "LS"
                | "LSP"
                | "WebFetch"
                | "WebSearch"
        ) {
            claude_companion_count = claude_companion_count.saturating_add(1);
            let weight = if matches!(name, "Bash" | "PowerShell" | "REPL" | "Agent" | "Skill") {
                4
            } else {
                2
            };
            claude_score = claude_score.saturating_add(weight);
        }

        if matches!(
            name,
            "webfetch" | "websearch" | "todowrite" | "todoread" | "codesearch" | "multiedit"
        ) || spec.opencode_patch()
            || spec.opencode_execute()
            || name.starts_with("opencode_")
            || name.starts_with("opencode.")
            || spec
                .description
                .is_some_and(|d| d.contains("Code Mode runtime") || d.contains("Code Mode catalog"))
        {
            has_opencode_strong_identity = true;
            opencode_score = opencode_score.saturating_add(4);
        } else if spec.shell("string")
            || matches!(name, "question" | "batch")
            || name.starts_with("automation_")
            || name.starts_with("machine_")
        {
            has_opencode_v2_marker = true;
            opencode_companion_count = opencode_companion_count.saturating_add(1);
            opencode_score = opencode_score.saturating_add(4);
        } else if matches!(
            name,
            "bash"
                | "read"
                | "edit"
                | "write"
                | "glob"
                | "grep"
                | "lsp"
                | "execute"
                | "skill"
                | "subagent"
        ) {
            opencode_companion_count = opencode_companion_count.saturating_add(1);
            opencode_score = opencode_score.saturating_add(2);
        }

        if spec.omp_tool()
            || matches!(
                name,
                "ast_edit"
                    | "ast_grep"
                    | "context_notes"
                    | "new_context"
                    | "manage_skill"
                    | "memory_edit"
            )
            || name.starts_with("hindsight_")
            || name.starts_with("mnemopi_")
            || spec.description.is_some_and(|d| {
                d.contains("help://")
                    || d.contains("omp://")
                    || d.contains("Copy `[FILENAME#TAG]`")
                    || d.contains("Copy [FILENAME#TAG]")
                    || d.contains("Put line ranges in `path`")
            })
        {
            has_omp_identity = true;
            omp_primary_score = omp_primary_score.saturating_add(5);
        } else if matches!(
            name,
            "checkpoint"
                | "rewind"
                | "security_scan"
                | "ask"
                | "web_search"
                | "retain"
                | "recall"
                | "reflect"
                | "learn"
                | "find"
                | "debug"
                | "yield"
                | "bash"
                | "read"
                | "edit"
                | "write"
                | "glob"
                | "grep"
                | "lsp"
                | "task"
                | "todo"
        ) || name.starts_with("irc_")
        {
            omp_secondary_score = omp_secondary_score.saturating_add(2);
        }

        if spec.pi_codemode()
            || spec.description.is_some_and(|d| {
                d.contains("PI_SESSION_ID")
                    || d.contains("PI_CODING_AGENT")
                    || d.contains("https://pi.dev/")
            })
        {
            has_pi_strong_identity = true;
            pi_score = pi_score.saturating_add(5);
        } else if matches!(
            name,
            "read"
                | "bash"
                | "powershell"
                | "edit"
                | "write"
                | "grep"
                | "find"
                | "ls"
                | "tool_search"
        ) {
            pi_score = pi_score.saturating_add(2);
        }

        if spec.dsh_run_code()
            || matches!(
                name,
                "cordis_inspect"
                    | "plugin_manager"
                    | "plugin_market"
                    | "list_subagent_models"
                    | "subagent_oar"
                    | "session_event_read"
                    | "session_event_search"
                    | "session_event_trace"
                    | "user_terminal_list"
                    | "user_terminal_read"
            )
        {
            has_dsh_strong_identity = true;
            dsh_score = dsh_score.saturating_add(5);
        } else if matches!(
            name,
            "pwsh"
                | "read_image"
                | "todo_write"
                | "ask_user_question"
                | "exit_plan_mode"
                | "job_list"
                | "job_output"
                | "job_kill"
                | "present"
                | "interrupt_agent"
                | "list_agents"
                | "create_goal"
                | "get_goal"
                | "update_goal"
                | "schedule_create"
                | "schedule_edit"
                | "schedule_list"
                | "schedule_view"
                | "team_task_create"
                | "team_task_get"
                | "team_task_list"
                | "team_task_update"
                | "terminal_open"
                | "terminal_read"
                | "terminal_send"
                | "terminal_close"
                | "terminal_list"
                | "terminal_signal"
                | "list_session"
                | "list_workspace"
                | "session_search"
                | "session_trace"
                | "session_send_message"
                | "enter_worktree"
                | "exit_worktree"
                | "document_convert"
                | "document_recalculate"
                | "document_render"
        ) || name.starts_with("stagehand_")
            || name.starts_with("im_")
        {
            has_dsh_distinct_companion = true;
            dsh_score = dsh_score.saturating_add(3);
        } else if matches!(
            name,
            "read"
                | "write"
                | "edit"
                | "apply_patch"
                | "glob"
                | "grep"
                | "bash"
                | "lsp"
                | "skill"
                | "subagent"
                | "send_message"
                | "wait_agent"
                | "web_search"
                | "web_fetch"
                | "workflow"
        ) {
            dsh_score = dsh_score.saturating_add(1);
        }
    }

    let omp_effective =
        if has_omp_identity { omp_primary_score.saturating_add(omp_secondary_score) } else { 0 };
    let pi_effective = if !has_omp_identity && !has_dsh_file_schema && has_pi_strong_identity {
        pi_score
    } else {
        0
    };
    let dsh_effective = if !has_omp_identity
        && !has_wrongstack_tools
        && !has_claude_strong_identity
        && (has_dsh_strong_identity
            || (has_dsh_file_schema && !has_pi_file_schema && has_dsh_distinct_companion))
    {
        dsh_score
    } else {
        0
    };
    let opencode_effective = if has_opencode_strong_identity
        || (!has_omp_identity
            && !has_foreign_file_schema
            && ((has_opencode_file_schema && opencode_companion_count >= 4)
                || (has_opencode_v2_marker && opencode_companion_count >= 3)))
    {
        opencode_score
    } else {
        0
    };
    let codex_effective =
        if has_codex_strong_identity || (codex_companion_count >= 2 && !has_foreign_file_schema) {
            codex_score
        } else {
            0
        };
    let claude_effective =
        if has_claude_strong_identity || claude_companion_count >= 2 { claude_score } else { 0 };

    let candidates = [
        (omp_effective, DetectedHarness::Omp),
        (pi_effective, DetectedHarness::Pi),
        (dsh_effective, DetectedHarness::Dsh),
        (opencode_effective, DetectedHarness::OpenCode),
        (codex_effective, DetectedHarness::Codex),
        (claude_effective, DetectedHarness::ClaudeCode),
    ];
    // Conflicting strong signatures and tied profiles are ambiguous.
    let strong = [
        (has_codex_strong_identity, DetectedHarness::Codex),
        (has_claude_strong_identity, DetectedHarness::ClaudeCode),
        (has_opencode_strong_identity, DetectedHarness::OpenCode),
        (has_omp_identity, DetectedHarness::Omp),
        (has_pi_strong_identity, DetectedHarness::Pi),
        (has_dsh_strong_identity, DetectedHarness::Dsh),
    ];
    let best = candidates
        .iter()
        .map(|(score, _)| *score)
        .max()
        .unwrap_or_default();
    let mut winners = candidates
        .into_iter()
        .filter(|(score, _)| *score == best && best > 0);
    let (_, winner) = winners.next().ok_or("no_match")?;
    if winners.next().is_some() || strong.iter().any(|&(present, id)| present && id != winner) {
        return Err("mixed_signatures");
    }
    Ok(winner)
}
