//! Liftgate's tool-only classifier at the *original* wire boundary. No user
//! agent, model, provider, protocol or instruction text counts as identity.
#![forbid(unsafe_code)]

mod client;
mod declaration;
mod detect;
mod prompt;
mod shape;

use std::collections::BTreeSet;

pub use client::ClientHint;
use detect::{DetectedHarness, Tool};
pub use prompt::{render_template, Rewrite, SystemSlot};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
pub use shape::{Conflict, Evidence};

const MAX_TOOLS: usize = 1024;
const MAX_CATALOG_BYTES: usize = 2 * 1024 * 1024;
const MAX_INSTRUCTION_BYTES: usize = 512 * 1024;

/// Compact operator diagnostics. Never store tool names, schemas, paths or
/// prompts here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HarnessReport {
    /// Liftgate's stable ID, or a distinct non-match classification.
    pub id: &'static str,
    /// Evidence for the decision. Not a client-supplied label.
    pub reason: &'static str,
    /// Optional count-only corroboration or a partial match. An inconclusive
    /// candidate is never authorization to rewrite a prompt.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shape: Option<Evidence>,
    /// Bounded, fixed-vocabulary diagnostics for incompatible tool schemas.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub conflicts: Vec<Conflict>,
    /// Diagnostic-only correspondence with a public tool suite. It is
    /// neither a verified caller identity nor evidence of tool ownership.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog_hint: Option<&'static str>,
    /// Present only for an inspected, unknown catalog. A missing receipt on
    /// historical requests says nothing about the presence of a system prompt.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unknown_policy: Option<UnknownPolicy>,
    /// Optional, unauthenticated client or SDK evidence for operators only.
    /// Independent of the tool decision, filtering, and rewrite permission.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client: Option<ClientHint>,
    /// Version, original model and placement of an actual base replacement.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rewrite: Option<Rewrite>,
    /// Why a recognized client kept its original first system slot.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retained: Option<&'static str>,
    /// Number of declarations inspected, before any provider conversion.
    pub tool_count: usize,
    /// Truncated SHA-256 of the sorted tool surface, for grouping unknown
    /// clients.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    /// Original declarations are all direct client functions. Kept in process
    /// so a protocol adapter cannot downgrade hosted or namespaced tools.
    #[serde(skip)]
    pub direct_functions: bool,
    /// First system slots replaced (zero or one).
    pub base_blocks: usize,
    /// Standalone client introductions removed outside the template.
    #[serde(skip_serializing_if = "is_zero")]
    pub identity_blocks: usize,
    /// Legacy counter for auxiliary slots. Developer instructions stay intact.
    pub developer_blocks: usize,
    /// Changed slots containing skill catalogs (can overlap the other counts).
    pub skill_blocks: usize,
    /// Original size of changed instruction slots, in UTF-8 bytes.
    pub bytes_before: usize,
    /// Forwarded size of those slots, in UTF-8 bytes.
    pub bytes_after: usize,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

impl Default for HarnessReport {
    fn default() -> Self {
        Self {
            id: "unavailable",
            reason: "not_inspected",
            shape: None,
            conflicts: Vec::new(),
            catalog_hint: None,
            unknown_policy: None,
            client: None,
            rewrite: None,
            retained: None,
            tool_count: 0,
            direct_functions: false,
            signature: None,
            base_blocks: 0,
            identity_blocks: 0,
            developer_blocks: 0,
            skill_blocks: 0,
            bytes_before: 0,
            bytes_after: 0,
        }
    }
}

/// A compact, request-local decision. Never persist instruction text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UnknownPolicy {
    /// First nonempty system location on the original protocol, if any.
    pub source: Option<&'static str>,
    /// Set by the authenticated gateway only when it actually denies the
    /// request.
    pub blocked: bool,
    /// A constrained availability check can continue to normal evaluation.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub availability_probe: bool,
    /// Fixed admission outcome, independent of the actual Kiro wire receipt.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kiro_mapping: Option<&'static str>,
    /// Validated custom declarations. The remaining declarations have native
    /// mappings.
    #[serde(skip_serializing_if = "is_zero")]
    pub kiro_custom: usize,
    #[serde(skip)]
    pending: Option<Box<PendingTemplate>>,
    /// The first rejected declaration, with no user-defined fields.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kiro_blocker: Option<ToolBlocker>,
    /// Bounded declaration diagnostics. None on legacy records, success or
    /// request-level failures. A declaration match is not a tool execution.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kiro_checks: Option<Box<ToolChecks>>,
    /// Keep the original model for the terminal event without duplicating it
    /// in diagnostics or retaining the rejected body.
    #[serde(skip)]
    pub model: Option<String>,
}

/// Location of an incompatible tool, never a tool name or argument.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ToolBlocker {
    /// One-based position in the direct declaration list.
    pub position: usize,
    /// Fixed public operation category.
    pub category: &'static str,
}

/// Declaration checks performed before any upstream send.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ToolChecks {
    checked: usize,
    compatible: usize,
    issues: Vec<ToolIssue>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct ToolIssue {
    position: usize,
    category: &'static str,
    reason: &'static str,
    shape: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    contract: Option<declaration::Contract>,
}

impl UnknownPolicy {
    /// Record only fixed vocabulary from the Kiro verifier. Keep the first
    /// location separately for readers predating per-catalog checks.
    pub fn note_checks<'a>(
        &mut self,
        checked: usize,
        compatible: usize,
        failures: impl Iterator<Item = (usize, &'static str, &'static str, &'static str)>,
        declaration: impl Fn(usize) -> Option<(&'a str, &'a Value)>,
    ) {
        let issues: Vec<_> = failures
            .take(6)
            .map(|(position, category, reason, shape)| {
                let contract = position
                    .checked_sub(1)
                    .and_then(&declaration)
                    .and_then(|(name, schema)| declaration::inspect(name, schema));
                ToolIssue {
                    position,
                    category,
                    reason,
                    shape,
                    contract,
                }
            })
            .collect();
        if let Some(first) = issues.first() {
            self.kiro_blocker = Some(ToolBlocker {
                position: first.position,
                category: first.category,
            });
            self.kiro_checks = Some(Box::new(ToolChecks {
                checked,
                compatible,
                issues,
            }));
        }
    }
}

/// First eligible text boundary on the original protocol. The Responses
/// adapter can concatenate adjacent instructions. A digest and length let
/// us verify exactly the original prefix without retaining any of the text.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingTemplate {
    slot: SystemSlot,
    part: Option<usize>,
    bytes: usize,
    digest: [u8; 32],
}

impl Analysis {
    /// Record the presence of system instructions independently of identity.
    pub fn observe_unknown(
        &mut self,
        source: Option<&'static str>,
        model: Option<&str>,
        availability_probe: bool,
    ) {
        if self.report.id == "unknown" {
            self.report.unknown_policy = Some(UnknownPolicy {
                pending: self.pending.take(),
                kiro_custom: 0,
                source,
                blocked: false,
                availability_probe,
                kiro_mapping: None,
                kiro_blocker: None,
                kiro_checks: None,
                model: model.filter(|m| prompt::safe_model(m)).map(str::to_owned),
            });
        }
    }
}

impl HarnessReport {
    /// Only a request with a fully verified custom tool catalog can use
    /// this neutral first-block template. Never infer a client family or
    /// compact an unknown skill dialect. Do not touch developer or later
    /// system messages, even after a protocol adapter has joined them.
    pub fn apply_verified_client_template(
        &mut self,
        request: &mut Value,
        responses: bool,
    ) -> Result<(), &'static str> {
        let policy = self.unknown_policy.as_mut().ok_or("instructions")?;
        let model = policy.model.as_deref().ok_or("instructions")?;
        let pending = policy.pending.take().ok_or("instructions")?;
        let pointer = if responses {
            if !matches!(pending.slot, SystemSlot::Instructions | SystemSlot::Input(_)) {
                return Err("instructions");
            }
            "/system".to_owned()
        } else {
            pending.slot.pointer(pending.part)
        };
        let Some(Value::String(text)) = request.pointer_mut(&pointer) else {
            return Err("instructions");
        };
        let mut first = text.get(..pending.bytes).ok_or("instructions")?.to_owned();
        let digest: [u8; 32] = Sha256::digest(first.as_bytes()).into();
        if pending.digest != digest
            || (text.len() != pending.bytes
                && (!responses || text.as_bytes().get(pending.bytes) != Some(&b'\n')))
        {
            return Err("instructions");
        }
        let edit = prompt::apply(&mut first, None, Some(model), pending.slot, pending.part);
        if let Some(receipt) = edit.base {
            text.replace_range(..pending.bytes, &first);
            self.base_blocks = 1;
            self.rewrite = Some(receipt);
            self.bytes_before = pending.bytes;
            self.bytes_after = first.len();
        } else {
            self.retained = Some("preserved");
        }
        Ok(())
    }

    /// Enforce a policy only for the unknown category. A client hint never
    /// authorizes an exception and a policy miss does not bypass moderation.
    pub fn block_unknown_with_system(&mut self, enabled: bool) -> bool {
        if let Some(policy) = &mut self.unknown_policy {
            policy.blocked = enabled
                && self.id == "unknown"
                && policy.source.is_some()
                && !policy.availability_probe;
            return policy.blocked;
        }
        false
    }

    /// A trusted service-to-service hop does not identify a client.
    pub fn internal() -> Self {
        Self {
            id: "internal",
            reason: "gateway",
            ..Self::default()
        }
    }
}

/// A single normalized request. Never retain the client's tool catalog.
pub struct Analysis {
    /// Attribution plus accounting for instruction slots already visited.
    pub report: HarnessReport,
    known: Option<DetectedHarness>,
    pending: Option<Box<PendingTemplate>>,
    remaining: usize,
    primary_seen: bool,
    model: Option<String>,
}

impl Analysis {
    /// Identify the original client from declared tools only.
    pub fn inspect(request: &Value) -> Self {
        let mut result = Self {
            report: HarnessReport::default(),
            known: None,
            pending: None,
            remaining: MAX_INSTRUCTION_BYTES,
            primary_seen: false,
            model: None,
        };
        if !request.is_object() {
            return result;
        }
        let tools = match declarations(request) {
            Ok(tools) => tools,
            Err(reason) => {
                result.report.id = "unknown";
                result.report.reason = reason;
                return result;
            },
        };
        if tools.is_empty() {
            result.report.id = "no_tools";
            result.report.reason = "no_tools";
            return result;
        }
        result.report.id = "unknown";
        result.report.tool_count = tools.len();
        let mut catalog = Catalog::default();
        if let Err(reason) = catalog.collect(tools, None) {
            result.report.reason = reason;
            return result;
        }
        result.report.tool_count = catalog.specs.len();
        result.report.signature = Some(catalog.signature());
        result.report.direct_functions = catalog.specs.iter().all(|tool| tool.direct)
            && tools.iter().all(|tool| {
                tool.get("type").is_none_or(|t| {
                    t == "function"
                        || t == "client"
                        || (t == "custom"
                            && tool["input_schema"].is_object()
                            && tool.get("format").is_none())
                })
            });
        let assessment = shape::assess(&catalog.specs, detect::identify(&catalog.specs));
        result.report.shape = assessment.evidence;
        result.report.conflicts = assessment.conflicts;
        match assessment.decision {
            Ok(harness) => {
                result.known = Some(harness);
                result.report.id = harness.id();
                result.report.reason =
                    if assessment.confirmed { "tool_shape" } else { "tool_signature" };
                result.report.retained = Some("no_system");
                result.model = request.get("model").and_then(Value::as_str)
                    .filter(|m| prompt::safe_model(m)).map(str::to_owned);
            },
            Err(reason) => {
                result.report.reason = reason;
                if result.report.direct_functions && declaration::session_suite(&catalog.specs) {
                    result.report.catalog_hint=Some("openclaw_sessions");
                }
            },
        }
        result
    }

    /// Look ahead through standalone introductions only. If a project block
    /// comes next, the last introduction must carry the template itself.
    pub fn template_part<'a>(&self, parts: impl Iterator<Item = (usize, &'a str)>) -> usize {
        if self.primary_seen || self.model.is_none() {
            return 0;
        }
        let mut remaining = self.remaining;
        let mut owner = 0;
        for (at, text) in parts {
            let Some(left) = remaining.checked_sub(text.len()) else { break };
            remaining = left;
            let mut lines = text
                .lines()
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.starts_with("x-anthropic-billing-header:"));
            let Some(first) = lines.next() else { continue };
            if !prompt::has_base(first) {
                break;
            }
            owner = at;
            if !prompt::identity_banner(first) || lines.next().is_some() {
                break;
            }
        }
        owner
    }

    /// Remove only a known standalone introduction when a following part
    /// can own the template. Preserve the original index for Usage previews.
    pub fn remove_banner(
        &mut self,
        text: &mut String,
        slot: Option<SystemSlot>,
        following: bool,
    ) -> bool {
        if slot.is_none()
            || self.model.is_none()
            || text.len() > self.remaining
            || (!self.primary_seen && !following)
        {
            return false;
        }
        let trimmed = text.trim_start();
        let first = trimmed.lines().next().unwrap_or_default();
        if !prompt::identity_banner(first.trim()) {
            return false;
        }
        let whole = text.trim() == first.trim();
        if !whole && !self.primary_seen {
            return false;
        }
        let stop = if whole {
            text.len()
        } else {
            text.len() - trimmed.len() + trimmed.find('\n').map_or(trimmed.len(), |n| n + 1)
        };
        self.remaining -= text.len();
        self.report.identity_blocks += 1;
        self.report.bytes_before += stop;
        text.drain(..stop);
        whole
    }

    /// Visit text in wire order. Only a leading system slot is eligible for
    /// the fixed template. Never promote a developer slot, tool result or
    /// later system update into that position.
    pub fn rewrite(&mut self, text: &mut String, system: Option<SystemSlot>, part: Option<usize>) {
        let Some(slot) = system else { return };
        if self.primary_seen {
            return;
        }
        let Some(remaining) = self.remaining.checked_sub(text.len()) else {
            self.remaining = 0;
            self.primary_seen = true;
            self.report.retained = Some("budget");
            return;
        };
        self.remaining = remaining;
        let raw = text.trim();
        if raw.is_empty() {
            return;
        }
        self.primary_seen = true;
        let Some(known) = self.known else {
            if self.report.id == "unknown" && self.report.direct_functions {
                self.pending = Some(Box::new(PendingTemplate {
                    slot,
                    part,
                    bytes: text.len(),
                    digest: Sha256::digest(text.as_bytes()).into(),
                }));
            }
            return;
        };
        let before = raw.len();
        let outer_whitespace = text.len() - before;
        self.report.retained = Some(if self.model.is_some() { "preserved" } else { "no_model" });
        let edit = prompt::apply(text, Some(known), self.model.as_deref(), slot, part);
        if edit.base.is_none() && !edit.skills {
            return;
        }
        if edit.base.is_some() {
            self.report.retained = None;
            self.report.base_blocks = 1;
            self.report.rewrite = edit.base;
        }
        self.report.skill_blocks = usize::from(edit.skills);
        self.report.bytes_before += before;
        self.report.bytes_after += text.len() - outer_whitespace;
    }
}

// Responses Lite permits one developer declaration at the very beginning.
// Only accept exactly that envelope. A user turn, a result, or a change in
// visibility later in a conversation cannot supply an initial catalog.
fn declarations(request: &Value) -> Result<&[Value], &'static str> {
    let tools = match request.get("tools") {
        None | Some(Value::Null) => &[][..],
        Some(Value::Array(tools)) => tools.as_slice(),
        _ => return Err("invalid_catalog"),
    };
    let Some(input) = request.get("input").and_then(Value::as_array) else {
        return Ok(tools);
    };
    if input.len() > 16_384 {
        return Err("catalog_limit");
    }
    let mut declarations = input
        .iter()
        .enumerate()
        .filter(|(_, item)| item["type"] == "additional_tools");
    match declarations.next() {
        None => Ok(tools),
        Some((0, prefix))
            if tools.is_empty()
                && prefix["role"] == "developer"
                && declarations.next().is_none() =>
        {
            prefix["tools"]
                .as_array()
                .map(Vec::as_slice)
                .ok_or("invalid_catalog")
        },
        _ => Err("invalid_catalog"),
    }
}

#[derive(Default)]
struct Catalog<'a> {
    specs: Vec<Tool<'a>>,
    names: BTreeSet<String>,
    surface: Vec<[u8; 32]>,
    bytes: usize,
}

// Only caller tools can assert an arbitrary name. Hosted variants may
// carry their own versioned wire type, but a message, result or unrecognized
// type named after a client tool must never enable prompt rewriting.
fn valid_named_tool(kind: &str, name: &str) -> bool {
    if name.is_empty()
        || name.len() > 512
        || name.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return false;
    }
    match kind {
        "function" | "custom" | "client" | "namespace" => true,
        "apply_patch" | "tool_search" | "image_generation" | "file_search" | "code_interpreter"
        | "shell" | "local_shell" => name == kind,
        _ if kind.starts_with("text_editor_") => {
            matches!(name, "str_replace_editor" | "str_replace_based_edit_tool")
        },
        _ if matches!(
            name,
            "web_search"
                | "web_fetch"
                | "computer"
                | "code_execution"
                | "bash"
                | "memory"
                | "tool_search_tool_regex"
                | "tool_search_tool_bm25"
        ) =>
        {
            kind == name
                || kind
                    .strip_prefix(name)
                    .is_some_and(|suffix| suffix.starts_with('_'))
        },
        _ => false,
    }
}

impl<'a> Catalog<'a> {
    fn collect(&mut self, tools: &'a [Value], namespace: Option<&str>) -> Result<(), &'static str> {
        if tools.len() > MAX_TOOLS.saturating_sub(self.specs.len()) {
            return Err("catalog_limit");
        }
        for tool in tools {
            let kind = match tool.get("type") {
                None => "function",
                Some(Value::String(kind)) if !kind.is_empty() && kind.len() <= 128 => kind.as_str(),
                _ => return Err("invalid_catalog"),
            };
            let declaration = match kind {
                "function" | "custom" => match tool.get(kind) {
                    Some(_) if tool.get("name").is_some() => return Err("invalid_catalog"),
                    Some(nested) => nested,
                    None => tool,
                },
                _ => tool,
            };
            // Hosted Responses tools have no function envelope. Only map
            // defined aliases, never promote an arbitrary type to a tool name.
            let name = match (kind, declaration.get("name")) {
                ("local_shell", None) => "__codex_local_shell",
                (
                    "apply_patch"
                    | "tool_search"
                    | "image_generation"
                    | "file_search"
                    | "computer_use_preview"
                    | "computer"
                    | "code_interpreter"
                    | "shell",
                    None,
                ) => kind,
                (kind, None) if kind.starts_with("web_search") => kind,
                (_, Some(Value::String(name))) if valid_named_tool(kind, name) => name.as_str(),
                _ => return Err("invalid_catalog"),
            };
            if kind == "namespace" {
                let inner = tool
                    .get("tools")
                    .and_then(Value::as_array)
                    .filter(|tools| !tools.is_empty() && namespace.is_none())
                    .ok_or("invalid_catalog")?;
                self.collect(inner, Some(name))?;
                continue;
            }
            if self.specs.len() >= MAX_TOOLS {
                return Err("catalog_limit");
            }
            let name = namespace.map_or_else(|| name.to_string(), |ns| format!("{ns}.{name}"));
            if !self.names.insert(name.clone()) {
                return Err("duplicate_name");
            }
            let description = match declaration.get("description") {
                None | Some(Value::Null) => None,
                Some(Value::String(value)) => Some(value.as_str()),
                _ => return Err("invalid_catalog"),
            };
            self.charge(name.len() + description.map_or(0, str::len))?;
            let schema = match (declaration.get("input_schema"), declaration.get("parameters")) {
                (Some(_), Some(_)) => return Err("invalid_catalog"),
                (a, b) => a.or(b),
            };
            // Stable across wire dialects, catalog order and
            // description/version changes. Only named properties enter the
            // digest, never descriptions, samples or defaults.
            let mut hash = Sha256::new();
            let custom = matches!(kind, "custom" | "apply_patch");
            hash.update([u8::from(custom)]);
            hash_field(&mut hash, &name);
            let format = if let Some(format) = declaration.get("format").filter(|_| custom) {
                self.charge_value(format, 0)?;
                format.to_string()
            } else {
                String::new()
            };
            let properties = if let Some(schema) = schema.filter(|s| !s.is_null() && !custom) {
                if !schema.is_object() || schema.get("type").is_some_and(|v| v != "object") {
                    return Err("invalid_catalog");
                }
                self.charge_value(schema, 0)?;
                match schema.get("properties") {
                    Some(Value::Object(properties)) => Some(properties),
                    None => None,
                    _ => return Err("invalid_catalog"),
                }
            } else {
                None
            };
            if let Some(properties) = properties {
                let mut keys: Vec<_> = properties.keys().collect();
                keys.sort_unstable();
                for key in keys {
                    hash_field(&mut hash, key);
                }
            }
            self.surface.push(hash.finalize().into());
            // Hosted tool descriptions and schemas are provider data. Only
            // their defined aliases, e.g. local_shell, can identify a client.
            let client = matches!(kind, "client" | "function" | "custom");
            self.specs.push(Tool {
                name,
                direct: client && namespace.is_none(),
                description: description.filter(|_| client),
                custom,
                format,
                properties: properties.filter(|_| client),
            });
        }
        Ok(())
    }

    fn charge(&mut self, bytes: usize) -> Result<(), &'static str> {
        self.bytes += bytes;
        if self.bytes > MAX_CATALOG_BYTES {
            return Err("catalog_limit");
        }
        Ok(())
    }

    // Bound work even for deeply nested schemas and many tiny properties.
    // Do not serialize ordinary function schemas or retain a duplicate copy.
    fn charge_value(&mut self, value: &Value, depth: usize) -> Result<(), &'static str> {
        if depth > 64 {
            return Err("catalog_limit");
        }
        self.charge(8)?;
        match value {
            Value::String(s) => self.charge(s.len())?,
            Value::Object(fields) => {
                for (key, field) in fields {
                    self.charge(key.len())?;
                    self.charge_value(field, depth + 1)?;
                }
            },
            Value::Array(items) => {
                for item in items {
                    self.charge_value(item, depth + 1)?;
                }
            },
            _ => {},
        }
        Ok(())
    }

    fn signature(&mut self) -> String {
        self.surface.sort_unstable();
        let mut hash = Sha256::new();
        hash.update(b"llm-access/tool-surface/v1");
        for spec in &self.surface {
            hash.update(spec);
        }
        let mut digest = format!("{:x}", hash.finalize());
        digest.truncate(24);
        digest
    }
}

fn hash_field(hash: &mut Sha256, value: &str) {
    hash.update((value.len() as u64).to_le_bytes());
    hash.update(value.as_bytes());
}
