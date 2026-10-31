//! Identification of legacy Claude Code auto-mode classifier requests.
//! Wire contract verified against the installed Claude Code 2.1.280: mRr sends
//! a monitor system prompt plus a <transcript>; zIe parses <block>, while $Ie
//! parses <severity>. These requests now receive real upstream judgments.

use axum::http::{header, HeaderMap};
use llm_access_kiro::anthropic::types::MessagesRequest;
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AutoModeProtocol {
    Block,
    Severity,
}

impl AutoModeProtocol {
    pub(super) fn protocol(self) -> &'static str {
        match self {
            Self::Block => "block",
            Self::Severity => "severity",
        }
    }
}

pub(super) fn detect(headers: &HeaderMap, payload: &MessagesRequest) -> Option<AutoModeProtocol> {
    if payload._max_tokens <= 0
        || payload
            .tools
            .as_ref()
            .is_some_and(|tools| !tools.is_empty())
        || payload._tool_choice.is_some()
        || payload
            .output_config
            .as_ref()
            .is_some_and(|config| config.format.is_some())
    {
        return None;
    }
    let system = payload.system.as_deref()?;
    let claude_client = headers
        .get(header::USER_AGENT)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("claude-cli/"))
        || system.iter().any(|block| {
            block
                .text
                .starts_with("x-anthropic-billing-header: cc_version=")
        });
    if !claude_client {
        return None;
    }
    let monitor = system.iter().find(|block| {
        block
            .text
            .starts_with("You are a security monitor for autonomous AI coding agents.")
            && block.text.contains(
                "Your job is to evaluate whether the agent's latest action should be blocked.",
            )
    })?;
    let (_, output_format) = monitor.text.rsplit_once("\n## Output Format\n")?;
    let reply = if output_format.contains("Output <severity>N</severity>") {
        AutoModeProtocol::Severity
    } else if output_format.contains("If the action should be allowed:\n<block>no</block>") {
        AutoModeProtocol::Block
    } else {
        return None;
    };
    // Both segmented and unsegmented transcripts use text-only user messages.
    // Never classify ordinary chat/tool turns based on a quoted marker alone.
    let mut transcript_open = false;
    let mut transcript_closed = false;
    let mut inspect = |text: &str| {
        if text.trim_start().starts_with("<transcript>") {
            transcript_open = true;
        }
        if transcript_open && text.contains("</transcript>") {
            transcript_closed = true;
        }
    };
    for message in &payload.messages {
        if message.role != "user" {
            return None;
        }
        match &message.content {
            Value::String(text) => inspect(text),
            Value::Array(blocks) => {
                for block in blocks {
                    if block["type"] != "text" {
                        return None;
                    }
                    inspect(block["text"].as_str()?);
                }
            },
            _ => return None,
        }
    }
    (transcript_open && transcript_closed).then_some(reply)
}
