//! A bounded client conversation is lowered once into an immutable semantic
//! snapshot. Each selected model gets its own effective request. The transport
//! compilers share leaf types (tool schemas, media, sealed reasoning), never a
//! serialized message envelope. No HTTP, credentials, retries or global state.

use std::{fmt, ops::Deref, sync::Arc};

use bytes::Bytes;
use llm_access_kiro_wire::wire::{
    AssistantMessage, KiroDocument, KiroImage, ReasoningContent, Tool, ToolResult, ToolUseEntry,
};
use serde::Serialize;

pub mod generate;
pub mod native_tools;
pub mod responses;

const INSTRUCTION_ACK: &str = "I will follow these instructions.";

#[cfg(test)]
mod tests;

/// On-wire inference endpoint, frozen with the encoded bytes for every retry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    /// Kiro CreateResponse, with a server-sent event reply.
    Responses,
    /// Kiro GenerateAssistantResponse, with an AWS event stream reply.
    Generate,
}

impl Protocol {
    /// Select the endpoint from this account's resolved feature policy.
    pub fn select(create_response: bool) -> Self {
        if create_response {
            Self::Responses
        } else {
            Self::Generate
        }
    }

    /// Publicly safe, query-free upstream path for diagnostics.
    pub fn path(self) -> &'static str {
        match self {
            Self::Responses => "/v1/responses",
            Self::Generate => "/generateAssistantResponse",
        }
    }
}

/// Validated inline media. A tool's media remains associated with that tool.
#[derive(Clone)]
pub enum Media {
    /// Validated, resized image.
    Image(KiroImage),
    /// Validated document with a conversation-unique name.
    Document(KiroDocument),
}

/// Result of a completed client or hosted operation.
#[derive(Clone)]
pub struct Output {
    /// Paired invocation.
    pub id: String,
    /// The actual text, including the empty string for media-only output.
    pub text: String,
    /// Explicit tool error flag.
    pub failed: bool,
    /// Inline media owned by this result.
    pub media: Vec<Media>,
}

/// Ordered content of a user turn.
#[derive(Clone)]
pub enum UserPart {
    /// Actual user prose. Never synthesized for a tool call or attachment.
    Text(String),
    /// Standalone attachment.
    Media(Media),
    /// Tool response, including any nested media.
    Output(Output),
}

/// Ordered content of an assistant phase.
#[derive(Clone)]
pub enum AssistantPart {
    /// Actual assistant text.
    Text(String),
    /// Authenticated reasoning or a redacted thinking block.
    Reasoning(ReasoningContent),
    /// Local or hosted tool invocation.
    Call(ToolUseEntry),
}

/// A single phase, preserving the order of tools, prose and reasoning.
#[derive(Clone, Default)]
pub struct Assistant {
    /// Upstream message identity, when available.
    pub message_id: Option<String>,
    /// Content in source order.
    pub parts: Vec<AssistantPart>,
}

impl Assistant {
    /// Import one already-validated replay phase or a completed hosted turn.
    pub fn from_phase(phase: AssistantMessage) -> Self {
        let mut parts = Vec::new();
        if let Some(value) = phase.reasoning_content {
            parts.push(AssistantPart::Reasoning(value));
        }
        if !phase.content.is_empty()
            && (phase.tool_uses.is_none() || !phase.content.trim().is_empty())
        {
            parts.push(AssistantPart::Text(phase.content));
        }
        parts.extend(
            phase
                .tool_uses
                .into_iter()
                .flatten()
                .map(AssistantPart::Call),
        );
        Self {
            message_id: phase.message_id,
            parts,
        }
    }
}

/// A prior conversation turn. The current user turn is stored separately.
#[derive(Clone)]
pub enum Turn {
    /// A user turn or tool results.
    User(Vec<UserPart>),
    /// One assistant phase.
    Assistant(Assistant),
}

/// Session identity resolved before per-account preparation.
#[derive(Default, Clone)]
pub struct Session {
    /// Conversation identifier.
    pub conversation_id: String,
    /// Parent session identifier.
    pub root: Option<String>,
    /// Agent continuation.
    pub continuation: Option<String>,
    /// Whether the client requested a specification task.
    pub spec: bool,
}

/// Normalized, policy-checked conversation. No wire-specific padding or
/// synthetic instruction history belongs here.
#[derive(Clone, Default)]
pub struct Conversation {
    /// Provider model after mapping or policy fallback.
    pub model: String,
    /// Stable conversation identity.
    pub session: Session,
    /// System instructions, kept separate from the conversation history.
    pub instructions: Option<String>,
    /// Historical turns.
    pub history: Vec<Turn>,
    /// Final user turn, including tool results.
    pub current: Vec<UserPart>,
    /// Validated function schemas with names mapped for this request.
    pub tools: Vec<Tool>,
    /// Reversible aliases for client functions. Never serialized to the
    /// provider.
    pub tool_bridge: native_tools::ToolBridge,
}

impl fmt::Debug for Conversation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Conversation")
            .field("turns", &self.history.len())
            .field("tools", &self.tools.len())
            .finish_non_exhaustive()
    }
}

impl Conversation {
    /// One inference with no prior turns, e.g. an administrative model probe.
    pub fn single(model: &str, conversation_id: &str, text: String) -> Self {
        Self {
            model: model.into(),
            session: Session {
                conversation_id: conversation_id.into(),
                root: Some(conversation_id.into()),
                ..Session::default()
            },
            current: vec![UserPart::Text(text)],
            ..Self::default()
        }
    }

    /// Keep the existing classifier transcript identical on both transports.
    pub fn decision(model: &str, invocation: &str, instructions: String, input: String) -> Self {
        let mut request = Self::single(model, invocation, input);
        request.history = vec![
            Turn::User(vec![UserPart::Text(instructions)]),
            Turn::Assistant(Assistant {
                message_id: None,
                parts: vec![AssistantPart::Text("Understood.".into())],
            }),
        ];
        request
    }
}

/// A budget decision expressed against a stable, normalized tool call ID.
/// No payload is included in the serialized budget report.
#[derive(Clone)]
pub enum Edit {
    /// Clip the indicated result, retaining all associated media.
    Shorten(String, String),
    /// Remove the call and its paired output, retaining any media.
    Remove(String),
}

impl fmt::Debug for Edit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Shorten(..) => "Shorten",
            Self::Remove(_) => "Remove",
        })
    }
}

/// The location advertised by the selected model for its effort setting.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum EffortSchemaPath {
    /// Standard output configuration.
    #[default]
    OutputConfig,
    /// Model uses the reasoning namespace.
    Reasoning,
}

/// Approved inference controls. Each transport decides how to encode these
/// values, without reading back another compiler's JSON.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reasoning {
    /// Explicit mode when the model exposes a toggle.
    pub mode: Option<String>,
    /// Policy-resolved effort level accepted by this model.
    pub effort: Option<String>,
    /// Requested visibility, validated against the advertised schema.
    pub summary: Option<String>,
    /// Schema path negotiated during account selection.
    pub effort_path: EffortSchemaPath,
}

impl Reasoning {
    /// An empty controls object must be omitted from both wire formats.
    pub fn is_empty(&self) -> bool {
        self.mode.is_none() && self.effort.is_none() && self.summary.is_none()
    }
}

/// Per-attempt execution plan. Cloning shares the semantic tree until a
/// continuation, compaction or explicit replay edit changes it.
#[derive(Clone)]
pub struct EffectiveRequest {
    /// Selected transport.
    pub protocol: Protocol,
    /// Validated conversation before wire-specific encoding.
    pub conversation: Arc<Conversation>,
    /// Dedicated instruction field capability, independent of the transport.
    pub system_field: bool,
    /// Resolved model schema controls, including thinking and effort.
    pub controls: Reasoning,
    /// Legacy reasoning instruction, used only when the model lacks controls.
    pub thinking_prefix: Option<String>,
}

impl EffectiveRequest {
    /// Create an execution snapshot with no account-specific rewrites.
    pub fn new(conversation: Arc<Conversation>, protocol: Protocol) -> Self {
        Self {
            protocol,
            conversation,
            system_field: true,
            controls: Reasoning::default(),
            thinking_prefix: None,
        }
    }

    /// Apply verified tool budget operations to this attempt only.
    pub fn apply_budget(&mut self, edits: Vec<Edit>) {
        if edits.is_empty() {
            return;
        }
        use std::collections::HashMap;
        let changes: HashMap<_, _> = edits
            .into_iter()
            .map(|edit| match edit {
                Edit::Shorten(id, text) => (id, Some(text)),
                Edit::Remove(id) => (id, None),
            })
            .collect();
        let request = Arc::make_mut(&mut self.conversation);
        let update = |parts: &mut Vec<UserPart>| {
            let original = parts.len();
            let mut retained = Vec::with_capacity(original);
            for mut part in std::mem::take(parts) {
                if let UserPart::Output(result) = &mut part {
                    match changes.get(&result.id) {
                        Some(Some(text)) => result.text.clone_from(text),
                        Some(None) => {
                            retained.extend(result.media.drain(..).map(UserPart::Media));
                            continue;
                        },
                        None => {},
                    }
                }
                retained.push(part);
            }
            if retained.is_empty() && original > 0 {
                retained.push(UserPart::Text(
                    "[Earlier tool result omitted by gateway budget compaction.]".into(),
                ));
            }
            *parts = retained;
        };
        for turn in &mut request.history {
            match turn {
                Turn::User(parts) => update(parts),
                Turn::Assistant(phase) => {
                    let count = phase.parts.len();
                    phase.parts.retain(|part| !matches!(part, AssistantPart::Call(call) if changes.get(&call.tool_use_id) == Some(&None)));
                    if count > 0 && phase.parts.is_empty() {
                        phase.parts.push(AssistantPart::Text(
                            "[Earlier completed tool exchange omitted by gateway budget \
                             compaction.]"
                                .into(),
                        ));
                    }
                },
            }
        }
        update(&mut request.current);
    }

    /// A hosted search belongs to the same conversation. Advance the semantic
    /// tree instead of deserializing and patching an upstream request body.
    pub fn advance(
        &mut self,
        mut assistant: Vec<AssistantMessage>,
        results: Vec<ToolResult>,
        exhausted: bool,
    ) {
        let request = Arc::make_mut(&mut self.conversation);
        let mut previous = std::mem::take(&mut request.current);
        if let Some(prefix) = self.thinking_prefix.take() {
            previous.insert(0, UserPart::Text(prefix));
        }
        request.history.push(Turn::User(previous));
        for phase in &mut assistant {
            for call in phase.tool_uses.iter_mut().flatten() {
                request.tool_bridge.to_upstream(call);
            }
        }
        request.history.extend(
            assistant
                .into_iter()
                .map(|phase| Turn::Assistant(Assistant::from_phase(phase))),
        );
        if exhausted {
            request
                .tools
                .retain(|tool| tool.tool_specification.name != "web_search");
        }
        request.current = results
            .into_iter()
            .map(|result| {
                UserPart::Output(Output {
                    id: result.tool_use_id,
                    text: result
                        .content
                        .iter()
                        .filter_map(|item| item.get("text")?.as_str())
                        .collect::<Vec<_>>()
                        .join("\n"),
                    failed: result.is_error || result.status.as_deref() == Some("error"),
                    media: Vec::new(),
                })
            })
            .collect();
    }

    /// Compile one transport. Both the URL decision and bytes remain fixed
    /// until the caller explicitly prepares another attempt.
    pub fn compile(self, profile: Option<&str>) -> serde_json::Result<Compiled> {
        let body = self.encode(profile)?;
        Ok(Compiled {
            plan: self,
            profile: profile.map(String::from),
            body,
        })
    }

    fn encode(&self, profile: Option<&str>) -> serde_json::Result<Bytes> {
        match self.protocol {
            Protocol::Generate => generate::compile(self, profile),
            Protocol::Responses => responses::compile(self, profile),
        }
    }
}

/// Frozen upstream payload. Does not expose prompt or credentials in Debug.
#[derive(Clone)]
pub struct Compiled {
    plan: EffectiveRequest,
    profile: Option<String>,
    body: Bytes,
}

impl Deref for Compiled {
    type Target = [u8];
    fn deref(&self) -> &Self::Target {
        &self.body
    }
}

impl Compiled {
    /// Model, session and semantic content associated with this encoding.
    pub fn plan(&self) -> &EffectiveRequest {
        &self.plan
    }

    /// Reuse frozen bytes, recompiling only if a credential refresh changed
    /// the account profile. Do not deserialize provider-specific JSON.
    pub fn body_for_profile(&self, profile: Option<&str>) -> serde_json::Result<Bytes> {
        if profile == self.profile.as_deref() {
            Ok(self.body.clone())
        } else {
            self.plan.encode(profile)
        }
    }

    /// Preserve all user tool arguments when the upstream explicitly rejects
    /// a stale reasoning signature. Never recursively strip arbitrary keys.
    pub fn without_reasoning(&mut self) -> bool {
        if !self.plan.conversation.history.iter().any(|turn| matches!(turn, Turn::Assistant(a) if a.parts.iter().any(|p| matches!(p,AssistantPart::Reasoning(_))))) {
            return false;
        }
        let mut plan = self.plan.clone();
        for turn in &mut Arc::make_mut(&mut plan.conversation).history {
            if let Turn::Assistant(phase) = turn {
                phase
                    .parts
                    .retain(|part| !matches!(part, AssistantPart::Reasoning(_)));
            }
        }
        let Ok(compiled) = plan.compile(self.profile.as_deref()) else { return false };
        *self = compiled;
        true
    }
}
