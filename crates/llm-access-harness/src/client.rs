//! A small, closed vocabulary for Usage. Like Magpie's AgentOf, distinguish
//! the application, its host, and a generic SDK. These labels are untrusted:
//! they never select an adapter, prompt, session, permission or route.
use serde::Serialize;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Source {
    UserAgent,
    AppTitle,
    CodexTurn,
    Library,
    Conflict,
}

/// Bounded labels only. No unrecognized names, versions, URLs, keys, machine
/// identifiers or free-form header values survive parsing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct ClientHint {
    source: Source,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    library: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    host: Option<&'static str>,
}

fn product(word: &str) -> Option<&'static str> {
    Some(match word {
        "codex"
        | "codex_cli_rs"
        | "codex-cli"
        | "codex_desktop"
        | "codex_vscode"
        | "acp-extension-codex"
        | "@agentclientprotocol/codex-acp" => "codex",
        "claude-cli" | "claude-code" | "claude code" => "claude-code",
        "claude-agent-sdk" | "claude agent sdk" | "claude_agent_sdk" => "claude-agent-sdk",
        "grok-build" | "grok build" | "grokbuild" => "grok-build",
        "traecode" | "trae-code" | "trae code" => "trae-code",
        "zcode" | "zcode-cli" => "zcode",
        "chatbox" | "chatbox-ai" => "chatbox",
        "claude-desktop" | "claude desktop" => "claude-desktop",
        "opencode" | "opencode-cli" | "opencode-desktop" => "opencode",
        "dsh" | "deepseek-harness" | "deepseek harness" => "dsh",
        "pi-coding-agent" | "pi-desktop" | "pi" => "pi",
        "oh-my-pi" | "oh my pi" | "omp" => "omp",
        "cursor" | "cursor-cli" | "cursor-agent" => "cursor",
        "cline" => "cline",
        "roo-code" | "roo code" | "roo-cline" => "roo-code",
        "kilocode" | "kilo-code" | "kilo code" => "kilo-code",
        "github-copilot" | "github copilot" | "copilot" | "copilot-cli" => "copilot",
        "geminicli" | "gemini-cli" | "gemini cli" => "gemini-cli",
        "cherrystudio" | "cherry-studio" | "cherry studio" => "cherry-studio",
        "hermes-agent" | "hermes agent" => "hermes",
        "openclaw" => "openclaw",
        "zed" => "zed",
        "goose" => "goose",
        "kimicli" | "kimi-code-cli" => "kimi-code",
        "qwencode" | "qwen-code" => "qwen-code",
        "factory-cli" | "droid" => "droid",
        "t3code" | "t3 code" => "t3-code",
        "orca_desktop" => "orca",
        "lobehub" | "lobehub-desktop" => "lobehub",
        "kettu" => "kettu",
        "magpie" => "magpie",
        _ => return None,
    })
}

fn library(name: &str) -> Option<&'static str> {
    Some(match name {
        "openai" | "asyncopenai" | "openai-python" | "openai-js" => "openai",
        "anthropic" | "asyncanthropic" => "anthropic",
        "google-genai-sdk" => "genai",
        "ai-sdk" | "ai-sdk-provider" => "ai-sdk",
        "python-urllib" | "urllib3" => "urllib",
        "python-httpx" | "httpx" => "httpx",
        "python-requests" | "requests" => "requests",
        "python" | "aiohttp" => "python",
        "go-http-client" | "go-resty" => "go",
        "curl" | "wget" | "httpie" => "cli",
        "node" | "node-fetch" | "bun" | "undici" | "axios" | "deno" => "js",
        "mozilla" => "browser",
        "reqwest" => "reqwest",
        "okhttp" => "okhttp",
        _ => return None,
    })
}

// Read products outside balanced comments. A link, an OS label in a comment,
// or a name merely containing an agent's name does not identify an app.
fn products(ua: &str) -> impl Iterator<Item = &str> {
    let mut depth = 0usize;
    let mut escaped = false;
    ua.split(move |c: char| {
        if escaped {
            escaped = false;
            return true;
        }
        match c {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            '\\' if depth != 0 => escaped = true,
            _ => return depth > 0 || c.is_ascii_whitespace() || c == ',',
        }
        true
    })
    .filter(|p| !p.is_empty())
    .map(|token| {
        if token == "@agentclientprotocol/codex-acp"
            || token.starts_with("@agentclientprotocol/codex-acp/")
        {
            "@agentclientprotocol/codex-acp"
        } else {
            token.split_once('/').map_or(token, |(name, _)| name)
        }
    })
}

fn host(value: &str) -> Option<&'static str> {
    let name = value.split_once('/').map_or(value, |(s, _)| s);
    product(name)
        .filter(|id| matches!(*id, "claude-code" | "t3-code" | "orca" | "lobehub" | "kettu"))
}

impl ClientHint {
    /// Examine a fixed set of optional public product headers. The callback
    /// must reject duplicate headers. All retained strings are static.
    pub fn read<'a>(header: impl Fn(&'static str) -> Option<&'a str>) -> Option<Self> {
        let get = |key| {
            header(key)
                .filter(|s| s.is_ascii() && s.len() <= 1024)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        };
        let ua = get("user-agent").unwrap_or_default().to_ascii_lowercase();
        let mut tokens = products(&ua);
        let first = tokens.next().unwrap_or_default();
        let library = library(first);
        let mut id = product(first);
        let mut source = Source::UserAgent;
        if get("x-codex-window-id").is_some() || get("x-codex-turn-metadata").is_some() {
            let origin = get("originator").unwrap_or_default().to_ascii_lowercase();
            if let Some(host) = host(&ua).or_else(|| host(&origin)) {
                return Some(Self {
                    source: Source::CodexTurn,
                    id: Some("codex"),
                    library,
                    host: Some(host),
                });
            }
        }
        let mut conflicting = false;
        if library.is_some() {
            for next in tokens.filter_map(product) {
                conflicting |= id.is_some_and(|prev| prev != next);
                id = Some(next);
            }
        }
        if id.is_none() && (first.is_empty() || library.is_some()) {
            for name in ["x-openrouter-title", "x-title"]
                .into_iter()
                .filter_map(get)
            {
                if let Some(next) = product(&name.to_ascii_lowercase().replace("%20", " ")) {
                    conflicting |= id.is_some_and(|prev| prev != next);
                    id = Some(next);
                    source = Source::AppTitle;
                }
            }
        }
        if conflicting {
            source = Source::Conflict;
            id = None;
        } else if id.is_none() {
            library?;
            source = Source::Library;
        }
        Some(Self {
            source,
            id,
            library,
            host: None,
        })
    }
}
