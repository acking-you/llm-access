//! A single request-owned template for every positively identified client.
//! Skill catalogs use the structural Liftgate 9e2626a9 compactor (MIT, see
//! LIFTGATE-LICENSE-MIT). Conversation and project text are never a classifier.
use liftgate_prompt_compact::{
    compact_codex_skills_instructions, compact_xml_skills_block_with_tag,
};
use serde::Serialize;

use super::detect::DetectedHarness;

/// The source slot in the client's original JSON, before protocol conversion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SystemSlot {
    /// Messages-style top-level system.
    System,
    /// Responses instructions.
    Instructions,
    /// Leading system message, indexed in the original messages array.
    Message(usize),
    /// Leading Responses input system message.
    Input(usize),
}

impl SystemSlot {
    pub(super) fn pointer(self, part: Option<usize>) -> String {
        let mut value = match self {
            Self::System => "/system".to_owned(),
            Self::Instructions => "/instructions".to_owned(),
            Self::Message(i) => format!("/messages/{i}/content"),
            Self::Input(i) => format!("/input/{i}/content"),
        };
        if let Some(i) = part {
            use std::fmt::Write;
            let _ = write!(value, "/{i}/text");
        }
        value
    }
}

/// Small receipt used to render the inserted text on an authenticated
/// single-event read. Never persist the removed text or another body copy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Rewrite {
    version: u8,
    model: String,
    path: String,
    before: usize,
    after: usize,
}

const VERSION: u8 = 2;

pub(super) fn safe_model(model: &str) -> bool {
    !model.is_empty()
        && model.len() <= 192
        && model
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-._:/@+~[]".contains(&c))
}

/// Reconstruct an immutable version of the text actually inserted on ingress.
/// Unknown versions have no preview. Never substitute the mapped model.
pub fn render_template(version: u8, model: &str) -> Option<String> {
    if !safe_model(model) {
        return None;
    }
    let role = match version {
        1 => "",
        2 => "You are an AI assistant. ",
        _ => return None,
    };
    Some(format!(
        "Requested model: {model}\n{role}Follow the user's task, developer instructions and project \
         rules. Respect permissions and privacy. Use only available tools. Verify results and \
         state limitations."
    ))
}

// Standalone client introductions can precede the substantive system block.
// Exact line matches only. A mention in a project rule or user text is not
// an identity banner and must not be changed.
pub(super) fn identity_banner(text: &str) -> bool {
    const BANNERS: &[&str] = &[
        "You are Claude Code, Anthropic's official CLI for Claude.",
        "You are Claude Code, Anthropic's official CLI for Claude, running within the Claude \
         Agent SDK.",
        "You are a Claude agent, built on Anthropic's Claude Agent SDK.",
        "You are Codex, a coding agent based on GPT-5.",
        "You are Codex, an agent based on GPT-6.",
        "You are opencode, an interactive CLI agent specializing in software engineering tasks.",
        "You are omp's trusted coding assistant.",
        "You are a coding assistant running inside pi, a coding agent harness.",
        "You are an AI agent powered by DeepSeek Harness.",
    ];
    text.len() <= 200
        && (BANNERS.iter().any(|s| text.eq_ignore_ascii_case(s))
            || ["Claude Code", "Codex", "OpenCode", "OMP", "Oh My Pi", "Pi", "DeepSeek Harness"]
                .iter()
                .any(|id| {
                    text.get(..8)
                        .is_some_and(|s| s.eq_ignore_ascii_case("You are "))
                        && text
                            .get(8..)
                            .is_some_and(|s| s.trim_end_matches('.').eq_ignore_ascii_case(id))
                }))
}

// A labeled project appendix may share the first text slot. It and the
// following bytes stay in place. These delimiters never grant rewrite rights.
fn project_start(raw: &str) -> Option<usize> {
    const LABELS: &[&str] = &[
        "AGENTS.md",
        "CLAUDE.md",
        "GEMINI.md",
        "Project instructions",
        "Project rules",
        "Project context",
        "Repository instructions",
        "Repository rules",
        "User instructions",
        "Custom instructions",
        "项目指令",
        "项目规则",
        "团队约定",
        "用户指令",
        "仓库规则",
    ];
    let mut offset = 0;
    for line in raw.split_inclusive('\n') {
        let heading = line.trim_start().trim_start_matches('#').trim_start();
        if !heading.is_empty()
            && LABELS.iter().any(|key| {
                heading
                    .get(..key.len())
                    .is_some_and(|s| s.eq_ignore_ascii_case(key))
                    && heading.get(key.len()..).is_some_and(|rest| {
                        rest.is_empty()
                            || rest.starts_with(char::is_whitespace)
                            || rest.starts_with([':', '：'])
                    })
            })
        {
            return Some(offset);
        }
        offset += line.len();
    }
    None
}

fn project_boundary(raw: &str) -> usize {
    const TAGS: &[&str] = &[
        "instructions",
        "project-context",
        "project_context",
        "project-instructions",
        "project_instructions",
        "repository_instructions",
        "repository-instructions",
        "user_instructions",
        "user-instructions",
        "environment_context",
        "app-context",
        "project_rules",
        "project-rules",
        "custom_instructions",
        "custom-instructions",
    ];
    let tagged = raw
        .match_indices('<')
        .find_map(|(at, _)| {
            let tag = raw.get(at + 1..)?;
            if !tag.as_bytes().first().is_some_and(u8::is_ascii_alphabetic) {
                return None;
            }
            TAGS.iter()
                .any(|name| {
                    tag.get(..name.len())
                        .is_some_and(|s| s.eq_ignore_ascii_case(name))
                        && tag.get(name.len()..).is_some_and(|s| {
                            s.starts_with('>') || s.starts_with(char::is_whitespace)
                        })
                })
                .then_some(at)
        })
        .unwrap_or(raw.len());
    project_start(&raw[..tagged]).unwrap_or(tagged)
}

const CLAUDE_SKILLS: &str = "The following skills are available for use with the Skill tool:";

fn skills_offset(eligible: &str) -> usize {
    ["<skills_instructions>", "<available_skills>", "<skills>", CLAUDE_SKILLS]
        .into_iter()
        .filter_map(|marker| eligible.find(marker))
        .min()
        .unwrap_or(eligible.len())
}

pub(super) fn has_base(first_line: &str) -> bool {
    let eligible = &first_line[..project_boundary(first_line)];
    skills_offset(eligible) > 0
}

pub(super) struct Edit {
    pub base: Option<Rewrite>,
    pub skills: bool,
}

// Locate the protected appendix once. Edit eligible spans from right to
// left, keeping every byte of the rest of the original string in place.
// The caller only retains the small receipt, never another body copy.
pub(super) fn apply(
    text: &mut String,
    harness: Option<DetectedHarness>,
    model: Option<&str>,
    slot: SystemSlot,
    part: Option<usize>,
) -> Edit {
    let start = text.len() - text.trim_start().len();
    let raw = text.trim();
    let eligible = &raw[..project_boundary(raw)];
    let skills_at = skills_offset(eligible);
    let primary = eligible[..skills_at].trim_end();
    let replacement = model.and_then(|model| {
        if primary.is_empty() {
            return None;
        }
        let mut template = render_template(VERSION, model)?;
        if primary == template {
            return None;
        }
        // Trailing horizontal space belongs to the replaced prose. Preserve
        // the delimiter, including any CRLF before a protected appendix.
        let rest = raw[primary.len()..].trim_start_matches([' ', '\t']);
        let receipt = Rewrite {
            version: VERSION,
            model: model.to_owned(),
            path: slot.pointer(part),
            before: raw.len() - rest.len(),
            after: template.len(),
        };
        if !rest.is_empty() && !rest.starts_with(char::is_whitespace) {
            template.push('\n');
        }
        Some((template, receipt))
    });
    let catalog = &eligible[skills_at..];
    let mut skills = false;
    if !catalog.is_empty() {
        if let Some(short) = harness.and_then(|family| compact(family, catalog)) {
            text.replace_range(start + skills_at..start + eligible.len(), &short);
            skills = true;
        }
    }
    let base = replacement.map(|(template, receipt)| {
        text.replace_range(start..start + receipt.before, &template);
        receipt
    });
    Edit {
        base,
        skills,
    }
}

fn compact(harness: DetectedHarness, raw: &str) -> Option<String> {
    let mut result: Option<String> = None;
    // Only the bounded, first system text is eligible. Keep surrounding
    // text and malformed entries byte for byte.
    for (open, close, kind) in [
        ("<skills_instructions>", "</skills_instructions>", "skills_instructions"),
        ("<available_skills>", "</available_skills>", "available_skills"),
        ("<skills>", "</skills>", "skills"),
    ] {
        let source = result.as_deref().unwrap_or(raw);
        if !source.contains(open) {
            continue;
        }
        let mut tail = source;
        let mut output = String::new();
        let mut changed = false;
        while let Some((before, rest)) = tail.split_once(open) {
            let Some((inner, after)) = rest.split_once(close) else {
                break;
            };
            if inner.contains(open) {
                break;
            }
            let shorter = match kind {
                "skills_instructions" if harness == DetectedHarness::Codex => codex_skills(inner),
                "skills_instructions" => None,
                _ => compact_skills(inner, kind, harness),
            };
            output.push_str(before);
            if let Some(short) = shorter.filter(|value| {
                !value.is_empty() && value.len() < inner.len() + open.len() + close.len()
            }) {
                changed = true;
                output.push_str(&short);
            } else {
                output.push_str(open);
                output.push_str(inner);
                output.push_str(close);
            }
            tail = after;
        }
        if changed {
            output.push_str(tail);
            result = Some(output);
        }
    }
    if harness == DetectedHarness::ClaudeCode {
        if let Some(short) = claude_skills(result.as_deref().unwrap_or(raw)) {
            result = Some(short);
        }
    }
    result
}

fn codex_skills(inner: &str) -> Option<String> {
    let mut output = String::from("<skills_instructions>");
    let mut changed = false;
    for line in inner.split_inclusive('\n') {
        let trimmed = line.trim();
        let compact = trimmed
            .strip_prefix("- ")
            .and_then(|bullet| bullet.split_once(": "))
            .filter(|(_, body)| body.contains("SKILL.md") && body.ends_with(')'))
            .and_then(|(name, _)| {
                let compact = compact_codex_skills_instructions(trimmed)?;
                let prefix = format!("- {name} ");
                let short = compact
                    .lines()
                    .find(|entry| entry.starts_with(&prefix) && entry.contains("SKILL.md"))?;
                (short.len() < trimmed.len()).then(|| line.replacen(trimmed, short, 1))
            });
        changed |= compact.is_some();
        output.push_str(compact.as_deref().unwrap_or(line));
    }
    output.push_str("</skills_instructions>");
    changed.then_some(output)
}

// The compact library intentionally drops all XML fields except name and path.
// Only pass it complete, plain entries. Preserve mixed content, duplicate
// fields, instructions embedded in tags and malformed paths without guessing.
fn plain_entry(mut entry: &str, allow_builtin: bool) -> bool {
    let mut name = false;
    let mut location = false;
    let mut description = false;
    while !entry.trim_start().is_empty() {
        let Some(rest) = entry.trim_start().strip_prefix('<') else { return false };
        let Some((field, rest)) = rest.split_once('>') else { return false };
        let seen = match field {
            "name" => &mut name,
            "path" | "location" => &mut location,
            "description" => &mut description,
            _ => return false,
        };
        if *seen {
            return false;
        }
        *seen = true;
        let Some((value, rest)) = rest.split_once(&format!("</{field}>")) else { return false };
        if value.contains('<') {
            return false;
        }
        let value = value.trim();
        match field {
            "name" if value.is_empty() || value.contains(['\n', '\r']) => return false,
            // OpenCode also advertises an embedded skill with no local path.
            "location" if allow_builtin && value == "&lt;built-in&gt;" => {},
            "path" | "location" if !value.ends_with("SKILL.md") || value.contains(['\n', '\r']) => {
                return false
            },
            _ => {},
        }
        entry = rest;
    }
    name && location
}

fn compact_skills(inner: &str, kind: &str, harness: DetectedHarness) -> Option<String> {
    if inner.contains("<skill") {
        let mut tail = inner.trim();
        while !tail.is_empty() {
            let body = tail.strip_prefix("<skill>")?;
            let (entry, next) = body.split_once("</skill>")?;
            if !plain_entry(entry, harness == DetectedHarness::OpenCode) {
                return None;
            }
            tail = next.trim_start();
        }
        return compact_xml_skills_block_with_tag(inner, kind);
    }
    if !inner.contains("SKILL.md") {
        return None;
    }
    // Plain Markdown sometimes mixes skill links with custom instructions.
    // Never offer a sibling rule to the catalog summarizer.
    let mut output = format!("<{kind}>");
    let mut changed = false;
    for line in inner.split_inclusive('\n') {
        let trimmed = line.trim();
        if trimmed.ends_with("SKILL.md)") {
            if let Some(short) = compact_bullet(trimmed) {
                output.push_str(&line.replacen(trimmed, &short, 1));
                changed = true;
                continue;
            }
        }
        output.push_str(line);
    }
    output.push_str(&format!("</{kind}>"));
    changed.then_some(output)
}

fn compact_bullet(line: &str) -> Option<String> {
    let (name, description) = line.strip_prefix("- ")?.split_once(": ")?;
    if name.is_empty()
        || name.chars().any(char::is_whitespace)
        || description.len() < 40
        || line.contains(['<', '>'])
    {
        return None;
    }
    let wrapped = compact_xml_skills_block_with_tag(line, "skills")?;
    let entry = wrapped
        .strip_prefix("<skills>\n")?
        .strip_suffix("\n</skills>")?;
    (entry.len() < line.len()).then(|| entry.to_owned())
}

// Claude Code also supplies a Markdown catalog in a system/developer
// environment block. Restrict compaction to the consecutive skill entries.
// A blank after the list, a rule, a different heading or any other role is
// outside that catalog.
fn claude_skills(raw: &str) -> Option<String> {
    if !raw.contains(CLAUDE_SKILLS) {
        return None;
    }
    let mut output = String::new();
    let mut changed = false;
    let mut in_catalog = false;
    let mut seen_entry = false;
    for line in raw.split_inclusive('\n') {
        let trimmed = line.trim();
        if trimmed == CLAUDE_SKILLS {
            in_catalog = true;
            seen_entry = false;
        } else if in_catalog && (!trimmed.is_empty() || seen_entry) {
            if trimmed.starts_with("- ") && trimmed.contains(": ") {
                seen_entry = true;
                if let Some(short) = compact_bullet(trimmed) {
                    output.push_str(&line.replacen(trimmed, &short, 1));
                    changed = true;
                    continue;
                }
            } else {
                in_catalog = false;
            }
        }
        output.push_str(line);
    }
    changed.then_some(output)
}
