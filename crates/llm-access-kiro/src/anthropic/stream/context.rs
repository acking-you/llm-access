//! Per-request streaming drivers.
//!
//! `StreamContext` converts Kiro upstream events into Anthropic-compatible SSE
//! events: it drives the block state machine, extracts inline thinking,
//! manages tool_use blocks, synthesizes thinking signatures, and counts
//! tokens. `BufferedStreamContext` collects everything for the Claude Code
//! endpoint and rewrites input_tokens from context-usage feedback before
//! flushing.

use std::collections::{BTreeMap, HashMap};

use serde_json::json;
use uuid::Uuid;

use super::{
    inline_thinking::{
        build_inline_thinking_content_blocks, find_real_thinking_end_tag,
        find_real_thinking_end_tag_at_buffer_end, find_real_thinking_start_tag,
        safe_prefix_before_thinking_tag, strip_inline_thinking_content,
    },
    signature::synthetic_thinking_signature,
    sse_event::SseEvent,
    state::SseStateManager,
    usage::{
        anthropic_usage_json, resolve_input_tokens_with_threshold,
        KIRO_CONTEXT_USAGE_MIN_REQUEST_TOKENS,
    },
};
use crate::{
    anthropic::converter::get_context_window_size,
    wire::{
        AssistantMessage, Event, ReasoningContent, ReasoningText, RefusalDetails,
        RuntimeErrorEvent, StopDetails, TokenUsage, ToolUseEntry,
    },
};

const MODEL_TEMPORARILY_UNAVAILABLE_REASON: &str = "MODEL_TEMPORARILY_UNAVAILABLE";

/// Stable semantic classification for Kiro Runtime failures.
///
/// AWS can encode the same failure either as a modeled event or as a generic
/// EventStream error/exception whose JSON payload carries the real reason.
/// Keeping the class next to wire normalization lets every consumer apply one
/// retry policy without matching provider messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KiroRuntimeFailureClass {
    ModelCapacity,
    ModelStream,
    ModelTimeout,
    ModelNotReady,
    QuotaExceeded,
    Throttling,
    ServiceUnavailable,
    InternalServer,
    Validation,
    Unknown,
}

impl KiroRuntimeFailureClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ModelCapacity => "model_capacity",
            Self::ModelStream => "model_stream",
            Self::ModelTimeout => "model_timeout",
            Self::ModelNotReady => "model_not_ready",
            Self::QuotaExceeded => "quota_exceeded",
            Self::Throttling => "throttling",
            Self::ServiceUnavailable => "service_unavailable",
            Self::InternalServer => "internal_server",
            Self::Validation => "validation",
            Self::Unknown => "unknown",
        }
    }

    pub fn retryable(self) -> bool {
        matches!(
            self,
            Self::ModelCapacity
                | Self::ModelStream
                | Self::ModelTimeout
                | Self::ModelNotReady
                | Self::QuotaExceeded
                | Self::Throttling
                | Self::ServiceUnavailable
                | Self::InternalServer
        )
    }

    fn from_runtime_kind_and_reason(
        kind: crate::wire::RuntimeErrorKind,
        reason: Option<&str>,
    ) -> Self {
        if reason.is_some_and(|reason| reason.eq_ignore_ascii_case("DAILY_REQUEST_COUNT")) {
            return Self::QuotaExceeded;
        }
        if reason
            .is_some_and(|reason| reason.eq_ignore_ascii_case(MODEL_TEMPORARILY_UNAVAILABLE_REASON))
        {
            return Self::ModelCapacity;
        }
        match kind {
            crate::wire::RuntimeErrorKind::InternalServer => Self::InternalServer,
            crate::wire::RuntimeErrorKind::Throttling => Self::Throttling,
            crate::wire::RuntimeErrorKind::Validation => Self::Validation,
            crate::wire::RuntimeErrorKind::ServiceUnavailable => Self::ServiceUnavailable,
        }
    }

    fn from_wire_code_and_reason(wire_code: &str, reason: Option<&str>) -> Self {
        if let Some(reason) = reason {
            if reason.eq_ignore_ascii_case(MODEL_TEMPORARILY_UNAVAILABLE_REASON) {
                return Self::ModelCapacity;
            }
            if reason.eq_ignore_ascii_case("MODEL_STREAM_ERROR") {
                return Self::ModelStream;
            }
            if reason.eq_ignore_ascii_case("MODEL_TIMEOUT") {
                return Self::ModelTimeout;
            }
            if reason.eq_ignore_ascii_case("MODEL_NOT_READY") {
                return Self::ModelNotReady;
            }
            if ["QUOTA_EXCEEDED", "SERVICE_QUOTA_EXCEEDED", "DAILY_REQUEST_COUNT"]
                .iter()
                .any(|candidate| reason.eq_ignore_ascii_case(candidate))
            {
                return Self::QuotaExceeded;
            }
            if ["RATE_LIMIT", "THROTTLED", "THROTTLING"]
                .iter()
                .any(|candidate| reason.eq_ignore_ascii_case(candidate))
            {
                return Self::Throttling;
            }
            if ["SERVICE_UNAVAILABLE", "OVERLOADED"]
                .iter()
                .any(|candidate| reason.eq_ignore_ascii_case(candidate))
            {
                return Self::ServiceUnavailable;
            }
            if reason.eq_ignore_ascii_case("INTERNAL_SERVER_ERROR") {
                return Self::InternalServer;
            }
        }
        if wire_code.eq_ignore_ascii_case("ThrottlingException")
            || wire_code.eq_ignore_ascii_case("ThrottlingError")
        {
            return Self::Throttling;
        }
        if wire_code.eq_ignore_ascii_case("ModelStreamErrorException")
            || wire_code.eq_ignore_ascii_case("ModelStreamError")
        {
            return Self::ModelStream;
        }
        if wire_code.eq_ignore_ascii_case("ModelTimeoutException")
            || wire_code.eq_ignore_ascii_case("ModelTimeoutError")
        {
            return Self::ModelTimeout;
        }
        if wire_code.eq_ignore_ascii_case("ModelNotReadyException")
            || wire_code.eq_ignore_ascii_case("ModelNotReadyError")
        {
            return Self::ModelNotReady;
        }
        if wire_code.eq_ignore_ascii_case("ServiceQuotaExceededException")
            || wire_code.eq_ignore_ascii_case("ServiceQuotaExceededError")
        {
            return Self::QuotaExceeded;
        }
        if wire_code.eq_ignore_ascii_case("ServiceUnavailableException")
            || wire_code.eq_ignore_ascii_case("ServiceUnavailableError")
        {
            return Self::ServiceUnavailable;
        }
        if wire_code.eq_ignore_ascii_case("InternalServerException")
            || wire_code.eq_ignore_ascii_case("InternalServerError")
        {
            return Self::InternalServer;
        }
        if wire_code.eq_ignore_ascii_case("ValidationException")
            || wire_code.eq_ignore_ascii_case("ValidationError")
        {
            return Self::Validation;
        }
        Self::Unknown
    }
}

#[derive(Debug, Clone)]
struct ToolUseAccumulator {
    start_order: usize,
    name: String,
    input_buffer: String,
}

fn canonicalize_structured_output_json(input: &str) -> String {
    let value = if input.is_empty() {
        json!({})
    } else {
        serde_json::from_str(input).unwrap_or_else(|_| json!({}))
    };
    serde_json::to_string(&value).unwrap_or_else(|_| "{}".to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KiroRuntimeFailure {
    pub source: KiroRuntimeFailureSource,
    pub class: KiroRuntimeFailureClass,
    pub code: String,
    pub message: String,
    pub retry_after_milliseconds: Option<u64>,
}

impl KiroRuntimeFailure {
    /// Converts any modeled or AWS EventStream failure into one normalized
    /// representation used by both streaming and buffered response paths.
    pub fn from_event(event: &Event) -> Option<Self> {
        match event {
            Event::RuntimeError {
                kind,
                error,
            } => {
                let class = KiroRuntimeFailureClass::from_runtime_kind_and_reason(
                    *kind,
                    error.reason.as_deref().map(str::trim),
                );
                let code = if class == KiroRuntimeFailureClass::ModelCapacity {
                    MODEL_TEMPORARILY_UNAVAILABLE_REASON
                } else {
                    kind.code()
                };
                Some(Self {
                    source: KiroRuntimeFailureSource::ModeledError,
                    class,
                    code: code.to_string(),
                    message: error.message.clone(),
                    retry_after_milliseconds: error.retry_after_milliseconds,
                })
            },
            Event::Error {
                error_code,
                error_message,
            } => Some(Self::from_unmodeled_event(
                KiroRuntimeFailureSource::EventStreamError,
                error_code,
                error_message,
            )),
            Event::Exception {
                exception_type,
                message,
            } => Some(Self::from_unmodeled_event(
                KiroRuntimeFailureSource::EventStreamException,
                exception_type,
                message,
            )),
            _ => None,
        }
    }

    /// Stable downstream code for failures where callers may safely retry the
    /// entire request. Unknown failures deliberately do not receive a code.
    pub fn downstream_retry_code(&self) -> Option<&'static str> {
        match self.class {
            KiroRuntimeFailureClass::ModelCapacity => Some("model_temporarily_unavailable"),
            KiroRuntimeFailureClass::ModelStream => Some("upstream_model_stream_error"),
            KiroRuntimeFailureClass::ModelTimeout => Some("upstream_model_timeout"),
            KiroRuntimeFailureClass::ModelNotReady => Some("upstream_model_not_ready"),
            KiroRuntimeFailureClass::QuotaExceeded => Some("upstream_quota_exceeded"),
            KiroRuntimeFailureClass::Throttling => Some("upstream_throttled"),
            KiroRuntimeFailureClass::ServiceUnavailable => Some("upstream_service_unavailable"),
            KiroRuntimeFailureClass::InternalServer => Some("upstream_internal_error"),
            KiroRuntimeFailureClass::Validation | KiroRuntimeFailureClass::Unknown => None,
        }
    }

    pub fn retryable(&self) -> bool {
        self.class.retryable()
    }

    fn from_unmodeled_event(
        source: KiroRuntimeFailureSource,
        wire_code: &str,
        raw_payload: &str,
    ) -> Self {
        // Some Bedrock EventStream exceptions use the generic `error` header
        // and put the actionable reason in a JSON payload. Parse only the
        // stable modeled shape and keep unknown payloads faithful to the wire.
        let payload = serde_json::from_str::<RuntimeErrorEvent>(raw_payload).ok();
        let retry_after_milliseconds = payload
            .as_ref()
            .and_then(|payload| payload.retry_after_milliseconds);
        let reason = payload
            .as_ref()
            .and_then(|payload| payload.reason.as_deref())
            .map(str::trim)
            .filter(|reason| !reason.is_empty());
        let model_temporarily_unavailable = reason.is_some_and(|reason| {
            reason.eq_ignore_ascii_case(MODEL_TEMPORARILY_UNAVAILABLE_REASON)
        });
        let class = KiroRuntimeFailureClass::from_wire_code_and_reason(wire_code, reason);
        let code = if model_temporarily_unavailable {
            MODEL_TEMPORARILY_UNAVAILABLE_REASON
        } else {
            wire_code
        };
        let message = payload
            .as_ref()
            .map(|payload| payload.message.trim())
            .filter(|message| !message.is_empty())
            .or(reason)
            .unwrap_or(raw_payload);

        Self {
            source,
            class,
            code: code.to_string(),
            message: message.to_string(),
            retry_after_milliseconds,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KiroRuntimeFailureSource {
    ClientToolBinding,
    ModeledError,
    EventStreamError,
    EventStreamException,
}

impl KiroRuntimeFailureSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ClientToolBinding => "client_tool_binding",
            Self::ModeledError => "modeled_error",
            Self::EventStreamError => "event_stream_error",
            Self::EventStreamException => "event_stream_exception",
        }
    }
}

/// Per-request streaming context that converts Kiro events into SSE events.
///
/// Handles thinking block extraction from inline `<thinking>` tags,
/// text/tool_use block management, and token counting.
pub struct StreamContext {
    pub state_manager: SseStateManager,
    pub model: String,
    pub message_id: String,
    pub input_tokens: i32,
    pub context_input_tokens: Option<i32>,
    context_usage_min_request_tokens: u64,
    pub output_tokens: i32,
    received_output_tokens: i32,
    estimated_native_reasoning_tokens: i32,
    pub credit_usage: f64,
    pub credit_usage_observed: bool,
    pub tool_block_indices: HashMap<String, i32>,
    pub tool_name_map: HashMap<String, String>,
    assistant_content: String,
    tool_use_accumulators: HashMap<String, ToolUseAccumulator>,
    native_tools: crate::canonical::native_tools::ToolStream,
    completed_tool_uses: Vec<(usize, ToolUseEntry)>,
    next_tool_use_order: usize,
    structured_output_tool_name: Option<String>,
    structured_output_text_buffer: String,
    structured_output_json_buffers: HashMap<String, String>,
    structured_output_emitted: bool,
    pub thinking_enabled: bool,
    pub thinking_buffer: String,
    pub in_thinking_block: bool,
    pub thinking_extracted: bool,
    reasoning_content_events_observed: bool,
    upstream_reasoning_event_count: usize,
    upstream_assistant_content_chars: usize,
    pub thinking_block_index: Option<i32>,
    pub text_block_index: Option<i32>,
    strip_thinking_leading_newline: bool,
    assistant_inline_thinking_extracted: bool,
    open_thinking_content: String,
    content_blocks: BTreeMap<i32, serde_json::Value>,
    upstream_reasoning_blocks: Vec<ReasoningContent>,
    completed_thinking_blocks: usize,
    replay: super::replay::Replay,
    upstream_token_usage: Option<TokenUsage>,
    upstream_stop_details: Option<StopDetails>,
    upstream_stop_reason_observed: bool,
    metering_event_observed: bool,
    code_reference_count: usize,
    upstream_failure: Option<KiroRuntimeFailure>,
    hidden_thinking_enabled: bool,
    system_prompt_token_offset: llm_access_core::store::KiroSystemPromptTokenOffset,
}

impl StreamContext {
    pub fn new_with_thinking(
        model: impl Into<String>,
        input_tokens: i32,
        thinking_enabled: bool,
        tool_name_map: HashMap<String, String>,
        structured_output_tool_name: Option<String>,
    ) -> Self {
        Self {
            state_manager: SseStateManager::new(),
            model: model.into(),
            message_id: format!("msg_{}", Uuid::new_v4().simple()),
            input_tokens,
            context_input_tokens: None,
            context_usage_min_request_tokens: KIRO_CONTEXT_USAGE_MIN_REQUEST_TOKENS,
            output_tokens: 0,
            received_output_tokens: 0,
            estimated_native_reasoning_tokens: 0,
            credit_usage: 0.0,
            credit_usage_observed: false,
            tool_block_indices: HashMap::new(),
            tool_name_map,
            assistant_content: String::new(),
            tool_use_accumulators: HashMap::new(),
            native_tools: Default::default(),
            completed_tool_uses: Vec::new(),
            next_tool_use_order: 0,
            structured_output_tool_name,
            structured_output_text_buffer: String::new(),
            structured_output_json_buffers: HashMap::new(),
            structured_output_emitted: false,
            thinking_enabled,
            thinking_buffer: String::new(),
            in_thinking_block: false,
            thinking_extracted: false,
            reasoning_content_events_observed: false,
            upstream_reasoning_event_count: 0,
            upstream_assistant_content_chars: 0,
            thinking_block_index: None,
            text_block_index: None,
            strip_thinking_leading_newline: false,
            assistant_inline_thinking_extracted: false,
            open_thinking_content: String::new(),
            content_blocks: BTreeMap::new(),
            upstream_reasoning_blocks: Vec::new(),
            completed_thinking_blocks: 0,
            replay: super::replay::Replay::default(),
            upstream_token_usage: None,
            upstream_stop_details: None,
            upstream_stop_reason_observed: false,
            metering_event_observed: false,
            code_reference_count: 0,
            upstream_failure: None,
            hidden_thinking_enabled: false,
            system_prompt_token_offset:
                llm_access_core::store::KiroSystemPromptTokenOffset::default(),
        }
    }

    pub fn new_with_thinking_visibility(
        model: impl Into<String>,
        input_tokens: i32,
        thinking_enabled: bool,
        hidden_thinking_enabled: bool,
        tool_name_map: HashMap<String, String>,
        structured_output_tool_name: Option<String>,
    ) -> Self {
        let mut context = Self::new_with_thinking(
            model,
            input_tokens,
            thinking_enabled,
            tool_name_map,
            structured_output_tool_name,
        );
        context.hidden_thinking_enabled = hidden_thinking_enabled;
        context
    }

    pub fn with_native_tools(
        mut self,
        bridge: &crate::canonical::native_tools::ToolBridge,
    ) -> Self {
        self.native_tools = crate::canonical::native_tools::ToolStream::new(bridge);
        self
    }

    /// Responses delivers every tool of a validated turn in the same batch.
    /// A local schema conflict in its last call must withhold the first too.
    pub fn begin_kiro_batch(&mut self, protocol: crate::canonical::Protocol, events: &[Event]) {
        if protocol == crate::canonical::Protocol::Responses && self.native_tools.active() {
            let count = events
                .iter()
                .filter(|e| matches!(e,Event::ToolUse(t) if t.stop))
                .count();
            self.native_tools.group_response_calls(count);
        }
    }

    /// A client contract failure can precede usage in the same decoded batch.
    /// Settle only receipts already in memory. Never poll for more data,
    /// replay an output event or change the failure into a success.
    pub fn settle_client_tool_failure(&mut self, tail: &[Event]) {
        if self
            .upstream_failure()
            .is_some_and(|f| f.source == KiroRuntimeFailureSource::ClientToolBinding)
        {
            for receipt in tail {
                if matches!(
                    receipt,
                    Event::Metadata(_) | Event::Metering(_) | Event::ContextUsage(_)
                ) {
                    let _ = self.process_kiro_event(receipt);
                }
            }
        }
    }

    fn native_tool_failure(&mut self, reason: &'static str) {
        self.upstream_failure = Some(KiroRuntimeFailure {
            source: KiroRuntimeFailureSource::ClientToolBinding,
            class: KiroRuntimeFailureClass::Validation,
            code: "InvalidClientToolArguments".to_owned(),
            message: format!("Could not restore the client's tool call ({reason})"),
            retry_after_milliseconds: None,
        });
    }

    /// A truncated upstream JSON object must never become an empty tool call.
    pub fn finish_native_tools(&mut self) {
        if self.upstream_failure.is_none() && self.refusal_details().is_none() {
            if let Err(reason) = self.native_tools.finish() {
                self.native_tool_failure(reason);
            }
        }
    }

    pub fn with_context_usage_min_request_tokens(mut self, threshold: u64) -> Self {
        self.context_usage_min_request_tokens = threshold;
        self
    }

    pub fn with_system_prompt_token_offset(
        mut self,
        offset: llm_access_core::store::KiroSystemPromptTokenOffset,
    ) -> Self {
        self.system_prompt_token_offset = offset;
        self
    }

    fn reported_input_tokens(&self, counted: i32) -> i32 {
        self.system_prompt_token_offset.apply_i32(counted)
    }

    fn structured_output_mode(&self) -> bool {
        self.structured_output_tool_name.is_some()
    }

    fn thinking_parser_enabled(&self) -> bool {
        self.thinking_enabled || self.hidden_thinking_enabled
    }

    fn final_assistant_text(&self) -> String {
        if self.hidden_thinking_enabled || self.assistant_inline_thinking_extracted {
            strip_inline_thinking_content(&self.assistant_content)
        } else {
            self.assistant_content.clone()
        }
    }

    pub fn final_usage(&self) -> (i32, i32) {
        if let Some(usage) = self.upstream_token_usage.filter(|usage| usage.observed()) {
            return (
                self.reported_input_tokens(clamp_token_count(usage.total_input_tokens())),
                clamp_token_count(usage.output_tokens),
            );
        }
        let (input_tokens, _) = resolve_input_tokens_with_threshold(
            self.input_tokens,
            self.context_input_tokens,
            self.context_usage_min_request_tokens,
        );
        (self.reported_input_tokens(input_tokens), self.output_tokens.max(1))
    }

    pub fn request_input_tokens(&self) -> i32 {
        self.input_tokens
    }

    pub fn context_input_tokens(&self) -> Option<i32> {
        self.context_input_tokens
    }

    pub fn final_credit_usage(&self) -> (Option<f64>, bool) {
        if self.credit_usage_observed {
            (Some(self.credit_usage.max(0.0)), false)
        } else {
            (None, true)
        }
    }

    pub fn upstream_token_usage(&self) -> Option<TokenUsage> {
        self.upstream_token_usage.filter(|usage| usage.observed())
    }

    pub fn refusal_details(&self) -> Option<&RefusalDetails> {
        self.upstream_stop_details
            .as_ref()
            .and_then(|details| details.refusal.as_ref())
    }

    pub fn upstream_stop_reason_observed(&self) -> bool {
        self.upstream_stop_reason_observed
    }

    pub fn terminal_response_observed(&self) -> bool {
        self.upstream_stop_reason_observed || self.metering_event_observed
    }

    pub fn code_reference_count(&self) -> usize {
        self.code_reference_count
    }

    pub fn upstream_assistant_content_chars(&self) -> usize {
        self.upstream_assistant_content_chars
    }

    pub fn upstream_tool_use_count(&self) -> usize {
        self.tool_block_indices.len() + self.native_tools.pending()
    }

    pub fn upstream_reasoning_event_count(&self) -> usize {
        self.upstream_reasoning_event_count
    }

    /// Locally estimated output tokens observed on the wire so far. Unlike
    /// final usage, this remains available when a stream stalls before Kiro's
    /// terminal metadata event.
    pub fn received_output_tokens(&self) -> i32 {
        self.received_output_tokens.max(0)
    }

    /// Local estimate of native reasoning text, independent of display policy.
    /// Kiro does not report an authoritative reasoning-token breakdown.
    pub fn estimated_native_reasoning_tokens(&self) -> i32 {
        self.estimated_native_reasoning_tokens
    }

    pub fn upstream_failure(&self) -> Option<&KiroRuntimeFailure> {
        self.upstream_failure.as_ref()
    }

    pub fn clear_upstream_failure(&mut self) {
        self.upstream_failure = None;
    }

    fn thinking_signature(&self, thinking: &str, upstream_signature: Option<&str>) -> String {
        upstream_signature
            .map(str::to_string)
            .unwrap_or_else(|| synthetic_thinking_signature(&self.model, thinking))
    }

    /// Discard an unsealed phase only when the gateway has committed no
    /// content.
    pub fn discard_open_reasoning(&mut self) {
        self.replay.discard_open_reasoning();
        self.thinking_buffer.clear();
        self.open_thinking_content.clear();
        self.reasoning_content_events_observed = false;
        self.upstream_reasoning_event_count = 0;
    }

    /// Ordered native history for hosted tool continuations, including hidden
    /// seals.
    pub fn final_assistant_messages(&self) -> Vec<AssistantMessage> {
        let messages = self.replay.messages(&self.completed_tool_uses);
        if messages
            .iter()
            .any(|message| message.reasoning_content.is_some())
        {
            messages
        } else {
            vec![self.final_assistant_message()]
        }
    }

    pub fn final_assistant_message(&self) -> AssistantMessage {
        let mut completed_tool_uses = self.completed_tool_uses.clone();
        completed_tool_uses.sort_by_key(|(start_order, _)| *start_order);
        let mut assistant = AssistantMessage::new(self.final_assistant_text());
        let tool_uses = completed_tool_uses
            .into_iter()
            .map(|(_, tool_use)| tool_use)
            .collect::<Vec<_>>();
        if !tool_uses.is_empty() {
            assistant = assistant.with_tool_uses(tool_uses);
        }
        // Kiro history has one signed reasoning field. Multiple independently
        // signed blocks cannot be merged or paired with another block's signature.
        // The Anthropic response retains every block in content_blocks.
        if self.completed_thinking_blocks == 1 {
            if let Some(reasoning) = self.upstream_reasoning_blocks.first() {
                assistant = assistant.with_reasoning_content(reasoning.clone());
            }
        }
        assistant
    }

    pub fn final_content_blocks(&self) -> Vec<serde_json::Value> {
        if !self.content_blocks.is_empty() {
            return self.content_blocks.values().cloned().collect();
        }
        build_inline_thinking_content_blocks(
            &self.final_assistant_text(),
            &self.model,
            self.thinking_enabled,
        )
    }

    pub fn create_message_start_event(&self) -> serde_json::Value {
        json!({
            "type":"message_start",
            "message":{
                "id":self.message_id,
                "type":"message",
                "role":"assistant",
                "content":[],
                "model":self.model,
                "stop_details":null,
                "stop_reason":null,
                "stop_sequence":null,
                "usage": anthropic_usage_json(self.reported_input_tokens(self.input_tokens), 1, 0)
            }
        })
    }

    /// Emits `message_start` and (if thinking is disabled) the initial text
    /// block start event.
    pub fn generate_initial_events(&mut self) -> Vec<SseEvent> {
        let mut events = Vec::new();
        if let Some(event) = self
            .state_manager
            .handle_message_start(self.create_message_start_event())
        {
            events.push(event);
        }
        if self.thinking_enabled || self.structured_output_mode() {
            return events;
        }
        let index = self.state_manager.next_block_index();
        self.text_block_index = Some(index);
        events.extend(self.state_manager.handle_content_block_start(
            index,
            "text",
            json!({"type":"content_block_start","index":index,"content_block":{"type":"text","text":""}}),
        ));
        events
    }

    /// Dispatches a single Kiro upstream event into zero or more SSE events.
    pub fn process_kiro_event(&mut self, event: &Event) -> Vec<SseEvent> {
        self.replay.observe(event);
        match event {
            Event::AssistantResponse(response) => {
                if !response.content.is_empty() {
                    self.received_output_tokens = self
                        .received_output_tokens
                        .saturating_add(estimate_tokens(&response.content));
                }
                self.upstream_assistant_content_chars = self
                    .upstream_assistant_content_chars
                    .saturating_add(response.content.chars().count());
                self.process_assistant_response(&response.content)
            },
            Event::ReasoningContent(reasoning) => {
                if let Some(text) = reasoning.text.as_deref().filter(|text| !text.is_empty()) {
                    self.received_output_tokens = self
                        .received_output_tokens
                        .saturating_add(estimate_tokens(text));
                }
                self.upstream_reasoning_event_count =
                    self.upstream_reasoning_event_count.saturating_add(1);
                self.process_reasoning_content(
                    reasoning.text.as_deref(),
                    reasoning.signature.as_deref(),
                    reasoning.redacted_content.as_deref(),
                )
            },
            Event::ToolUse(tool_use) => {
                // The tool name is itself model output even when the first
                // input fragment is empty, so it must advance the idle timer.
                // Kiro repeats the name on later input fragments, however, so
                // count it only when this tool-use id first appears.
                let first_fragment = !self.native_tools.seen(&tool_use.tool_use_id) && !self
                    .tool_use_accumulators
                    .contains_key(&tool_use.tool_use_id)
                    && !self
                        .structured_output_json_buffers
                        .contains_key(&tool_use.tool_use_id);
                let name_tokens = if first_fragment { estimate_tokens(&tool_use.name) } else { 0 };
                let input_tokens =
                    if tool_use.input.is_empty() { 0 } else { estimate_tokens(&tool_use.input) };
                let received = input_tokens.saturating_add(name_tokens);
                self.received_output_tokens = self.received_output_tokens.saturating_add(received);
                if !self.native_tools.active() {
                    return self.process_tool_use(tool_use);
                }
                match self.native_tools.push(tool_use) {
                    Ok(calls) => calls.iter().flat_map(|call| self.process_tool_use(call)).collect(),
                    Err(reason) => {
                        self.native_tool_failure(reason);
                        Vec::new()
                    },
                }
            },
            Event::ContextUsage(usage) => {
                let input_tokens = (usage.context_usage_percentage
                    * get_context_window_size(&self.model) as f64
                    / 100.0) as i32;
                self.context_input_tokens = Some(input_tokens);
                if usage.context_usage_percentage >= 100.0 {
                    self.state_manager
                        .set_stop_reason("model_context_window_exceeded");
                }
                Vec::new()
            },
            Event::Metering(metering) => {
                self.metering_event_observed = true;
                if let Some(usage) = metering.credit_usage() {
                    self.credit_usage += usage;
                    self.credit_usage_observed = true;
                }
                Vec::new()
            },
            Event::Metadata(metadata) => {
                if let Some(token_usage) = metadata.token_usage.filter(|usage| usage.observed()) {
                    self.upstream_token_usage = Some(token_usage);
                }
                if let Some(stop_reason) = metadata
                    .stop_reason
                    .as_deref()
                    .map(normalize_upstream_stop_reason)
                {
                    self.upstream_stop_reason_observed = true;
                    self.state_manager.set_stop_reason(stop_reason);
                }
                if let Some(details) = &metadata.stop_details {
                    self.upstream_stop_details = Some(details.clone());
                }
                if let Some(refusal) = metadata.refusal() {
                    self.upstream_stop_details
                        .get_or_insert_with(Default::default)
                        .refusal = Some(refusal);
                }
                Vec::new()
            },
            Event::CodeReference(code_reference) => {
                self.code_reference_count = self
                    .code_reference_count
                    .saturating_add(code_reference.references.len());
                Vec::new()
            },
            Event::DocumentCitation(_) | Event::ToolResult(_) => Vec::new(),
            Event::RuntimeError {
                ..
            }
            | Event::Error {
                ..
            }
            | Event::Exception {
                ..
            } => {
                let failure = KiroRuntimeFailure::from_event(event)
                    .expect("matched Kiro Runtime failure event");
                if failure.code == "ContentLengthExceededException" {
                    self.state_manager
                        .set_stop_reason("model_context_window_exceeded");
                }
                self.upstream_failure = Some(failure);
                Vec::new()
            },
            _ => Vec::new(),
        }
    }

    fn process_assistant_response(&mut self, content: &str) -> Vec<SseEvent> {
        if content.is_empty() {
            return Vec::new();
        }
        if self.structured_output_mode() {
            self.structured_output_text_buffer.push_str(content);
            if self.thinking_parser_enabled() && !self.reasoning_content_events_observed {
                return self.process_content_with_thinking(content);
            }
            return Vec::new();
        }
        self.assistant_content.push_str(content);
        self.output_tokens += estimate_tokens(content);
        if self.thinking_parser_enabled() {
            if self.reasoning_content_events_observed {
                let mut events = Vec::new();
                if self.thinking_enabled && self.in_thinking_block {
                    self.in_thinking_block = false;
                    self.thinking_extracted = true;
                    events.extend(self.finalize_open_thinking_block());
                }
                events.extend(self.create_text_delta_events(content));
                return events;
            }
            return self.process_content_with_thinking(content);
        }
        self.create_text_delta_events(content)
    }

    fn process_reasoning_content(
        &mut self,
        text: Option<&str>,
        signature: Option<&str>,
        redacted_content: Option<&str>,
    ) -> Vec<SseEvent> {
        // Count work received from upstream even when the caller hides it.
        // Authoritative upstream totals still take precedence in final_usage.
        if let Some(text) = text.filter(|value| !value.is_empty()) {
            let tokens = estimate_tokens(text);
            self.output_tokens = self.output_tokens.saturating_add(tokens);
            self.estimated_native_reasoning_tokens = self
                .estimated_native_reasoning_tokens
                .saturating_add(tokens);
        }
        if !self.thinking_parser_enabled() {
            return Vec::new();
        }

        self.reasoning_content_events_observed = true;
        if !self.thinking_enabled {
            return Vec::new();
        }
        let mut events = Vec::new();

        if let Some(data) = redacted_content.filter(|value| !value.is_empty()) {
            if let Some(index) = self.text_block_index.take() {
                if let Some(stop) = self.state_manager.handle_content_block_stop(index) {
                    events.push(stop);
                }
            }
            if self.in_thinking_block {
                self.in_thinking_block = false;
                self.thinking_extracted = true;
                events.extend(self.finalize_open_thinking_block_with_signature(signature));
            }
            let index = self.state_manager.next_block_index();
            events.extend(self.state_manager.handle_content_block_start(
                index,
                "redacted_thinking",
                json!({
                    "type": "content_block_start",
                    "index": index,
                    "content_block": {"type": "redacted_thinking", "data": data}
                }),
            ));
            if let Some(stop) = self.state_manager.handle_content_block_stop(index) {
                events.push(stop);
            }
            self.content_blocks
                .insert(index, json!({"type":"redacted_thinking","data":data}));
            self.upstream_reasoning_blocks
                .push(ReasoningContent::RedactedContent {
                    redacted_content: data.to_string(),
                });
            self.completed_thinking_blocks += 1;
            self.thinking_extracted = true;
            return events;
        }

        let text = text.filter(|value| !value.is_empty());
        if text.is_some() && !self.in_thinking_block {
            if let Some(index) = self.text_block_index.take() {
                if let Some(stop) = self.state_manager.handle_content_block_stop(index) {
                    events.push(stop);
                }
            }
            let index = self.state_manager.next_block_index();
            self.thinking_block_index = Some(index);
            self.in_thinking_block = true;
            events.extend(self.state_manager.handle_content_block_start(
                index,
                "thinking",
                json!({
                    "type":"content_block_start",
                    "index":index,
                    "content_block":{"type":"thinking","thinking":"","signature":""}
                }),
            ));
        }

        if let Some(text) = text {
            events.extend(self.create_thinking_delta_events(text));
        }

        if let Some(signature) = signature.filter(|value| !value.is_empty()) {
            self.in_thinking_block = false;
            self.thinking_extracted = true;
            events.extend(self.finalize_open_thinking_block_with_signature(Some(signature)));
        }

        events
    }

    // Parses `<thinking>...</thinking>` tags from the content buffer,
    // buffering thinking and emitting text_delta events as boundaries are found.
    // Buffers partial content when a tag boundary might span chunks.
    fn process_content_with_thinking(&mut self, content: &str) -> Vec<SseEvent> {
        self.thinking_buffer.push_str(content);
        let mut events = Vec::new();
        loop {
            if !self.in_thinking_block && !self.thinking_extracted {
                if let Some(start_pos) = find_real_thinking_start_tag(&self.thinking_buffer) {
                    let before = self.thinking_buffer[..start_pos].to_string();
                    if !before.trim().is_empty() {
                        events.extend(self.create_text_delta_events(&before));
                    }
                    self.in_thinking_block = true;
                    self.assistant_inline_thinking_extracted = true;
                    self.strip_thinking_leading_newline = true;
                    self.thinking_buffer =
                        self.thinking_buffer[start_pos + "<thinking>".len()..].to_string();
                    if self.thinking_enabled {
                        let index = self.state_manager.next_block_index();
                        self.thinking_block_index = Some(index);
                        events.extend(self.state_manager.handle_content_block_start(
                            index,
                            "thinking",
                            json!({
                                "type":"content_block_start",
                                "index":index,
                                "content_block":{"type":"thinking","thinking":"","signature":""}
                            }),
                        ));
                    }
                } else {
                    let safe_len = safe_prefix_before_thinking_tag(&self.thinking_buffer);
                    if safe_len > 0 {
                        let safe = self.thinking_buffer[..safe_len].to_string();
                        if !safe.trim().is_empty() {
                            events.extend(self.create_text_delta_events(&safe));
                            self.thinking_buffer = self.thinking_buffer[safe_len..].to_string();
                        }
                    }
                    break;
                }
            } else if self.in_thinking_block {
                if self.strip_thinking_leading_newline {
                    if self.thinking_buffer.starts_with('\n') {
                        self.thinking_buffer = self.thinking_buffer[1..].to_string();
                        self.strip_thinking_leading_newline = false;
                    } else if !self.thinking_buffer.is_empty() {
                        self.strip_thinking_leading_newline = false;
                    }
                }
                if let Some(end_pos) = find_real_thinking_end_tag(&self.thinking_buffer) {
                    let thinking = self.thinking_buffer[..end_pos].to_string();
                    if self.thinking_enabled && !thinking.is_empty() {
                        events.extend(self.create_thinking_delta_events(&thinking));
                    }
                    self.in_thinking_block = false;
                    self.thinking_extracted = true;
                    if self.thinking_enabled {
                        events.extend(self.finalize_open_thinking_block());
                    }
                    self.thinking_buffer =
                        self.thinking_buffer[end_pos + "</thinking>\n\n".len()..].to_string();
                } else {
                    let target_len = self
                        .thinking_buffer
                        .len()
                        .saturating_sub("</thinking>\n\n".len());
                    let safe_len = find_char_boundary(&self.thinking_buffer, target_len);
                    if safe_len > 0 {
                        let safe = self.thinking_buffer[..safe_len].to_string();
                        if self.thinking_enabled && !safe.is_empty() {
                            events.extend(self.create_thinking_delta_events(&safe));
                        }
                        self.thinking_buffer = self.thinking_buffer[safe_len..].to_string();
                    }
                    break;
                }
            } else {
                if !self.thinking_buffer.is_empty() {
                    let remaining = self.thinking_buffer.clone();
                    self.thinking_buffer.clear();
                    events.extend(self.create_text_delta_events(&remaining));
                }
                break;
            }
        }
        events
    }

    fn create_text_delta_events(&mut self, text: &str) -> Vec<SseEvent> {
        // Structured output may stream thinking while withholding ordinary text
        // until the schema tool or the buffered response has completed.
        if self.structured_output_mode() && !self.structured_output_emitted {
            return Vec::new();
        }
        let mut events = Vec::new();
        if let Some(index) = self.text_block_index {
            if !self.state_manager.is_block_open_of_type(index, "text") {
                self.text_block_index = None;
            }
        }
        let index = if let Some(index) = self.text_block_index {
            index
        } else {
            let index = self.state_manager.next_block_index();
            self.text_block_index = Some(index);
            events.extend(self.state_manager.handle_content_block_start(
                index,
                "text",
                json!({"type":"content_block_start","index":index,"content_block":{"type":"text","text":""}}),
            ));
            index
        };
        if let Some(event) = self.state_manager.handle_content_block_delta(
            index,
            json!({"type":"content_block_delta","index":index,"delta":{"type":"text_delta","text":text}}),
        ) {
            let block = self.content_blocks.entry(index)
                .or_insert_with(|| json!({"type":"text", "text":""}));
            if let serde_json::Value::String(content) = &mut block["text"] {
                content.push_str(text);
            }
            events.push(event);
        }
        events
    }

    fn create_thinking_delta_events(&mut self, thinking: &str) -> Vec<SseEvent> {
        if thinking.is_empty() {
            return Vec::new();
        }
        let Some(index) = self.thinking_block_index else {
            return Vec::new();
        };
        let event = self.state_manager.handle_content_block_delta(
            index,
            json!({"type":"content_block_delta","index":index,"delta":{"type":"thinking_delta","thinking":thinking}}),
        );
        if event.is_some() {
            self.open_thinking_content.push_str(thinking);
        }
        event.into_iter().collect()
    }

    fn finalize_open_thinking_block(&mut self) -> Vec<SseEvent> {
        self.finalize_open_thinking_block_with_signature(None)
    }

    fn finalize_open_thinking_block_with_signature(
        &mut self,
        signature_override: Option<&str>,
    ) -> Vec<SseEvent> {
        let mut events = Vec::new();
        let Some(index) = self.thinking_block_index.take() else {
            return events;
        };

        let thinking = std::mem::take(&mut self.open_thinking_content);
        let signature = self.thinking_signature(&thinking, signature_override);
        self.content_blocks
            .insert(index, json!({"type":"thinking", "thinking":thinking, "signature":signature}));
        self.completed_thinking_blocks += 1;
        if let Some(signature) = signature_override {
            self.upstream_reasoning_blocks
                .push(ReasoningContent::ReasoningText {
                    reasoning_text: ReasoningText {
                        text: thinking,
                        signature: signature.to_string(),
                    },
                });
        }
        if let Some(event) = self.state_manager.handle_content_block_delta(
            index,
            json!({
                "type": "content_block_delta",
                "index": index,
                "delta": {"type": "signature_delta", "signature": signature}
            }),
        ) {
            events.push(event);
        }
        if let Some(stop) = self.state_manager.handle_content_block_stop(index) {
            events.push(stop);
        }
        events
    }

    // Handles a tool_use event: closes any open thinking block, flushes
    // buffered text, then emits tool_use block start/delta/stop events.
    fn process_tool_use(&mut self, tool_use: &crate::wire::ToolUseEvent) -> Vec<SseEvent> {
        let mut events = Vec::new();
        if self.thinking_parser_enabled()
            && self.reasoning_content_events_observed
            && self.in_thinking_block
        {
            self.in_thinking_block = false;
            self.thinking_extracted = true;
            if self.thinking_enabled {
                events.extend(self.finalize_open_thinking_block());
            }
        }

        if self.thinking_parser_enabled() && self.in_thinking_block {
            if let Some(end_pos) = find_real_thinking_end_tag_at_buffer_end(&self.thinking_buffer) {
                let thinking = self.thinking_buffer[..end_pos].to_string();
                if self.thinking_enabled && !thinking.is_empty() {
                    events.extend(self.create_thinking_delta_events(&thinking));
                }

                self.in_thinking_block = false;
                self.thinking_extracted = true;

                if self.thinking_enabled {
                    events.extend(self.finalize_open_thinking_block());
                }

                let after_pos = end_pos + "</thinking>".len();
                let remaining = self.thinking_buffer[after_pos..].trim_start().to_string();
                self.thinking_buffer.clear();
                if !remaining.is_empty() {
                    events.extend(self.create_text_delta_events(&remaining));
                }
            }
        }

        if self.thinking_parser_enabled()
            && !self.in_thinking_block
            && !self.thinking_extracted
            && !self.thinking_buffer.is_empty()
        {
            let buffered = std::mem::take(&mut self.thinking_buffer);
            events.extend(self.create_text_delta_events(&buffered));
        }

        if self.structured_output_mode()
            && self.structured_output_tool_name.as_deref() == Some(&tool_use.name)
        {
            let buffer = self
                .structured_output_json_buffers
                .entry(tool_use.tool_use_id.clone())
                .or_default();
            buffer.push_str(&tool_use.input);
            if tool_use.stop {
                let json_text = canonicalize_structured_output_json(buffer);
                let preceding_text = std::mem::take(&mut self.structured_output_text_buffer);
                if !preceding_text.is_empty() {
                    self.output_tokens = self
                        .output_tokens
                        .saturating_add(estimate_tokens(&preceding_text));
                }
                self.assistant_content = json_text.clone();
                self.output_tokens = self
                    .output_tokens
                    .saturating_add(estimate_tokens(&json_text));
                self.structured_output_emitted = true;
                self.structured_output_json_buffers
                    .remove(&tool_use.tool_use_id);
                events.extend(self.create_text_delta_events(&json_text));
            }
            return events;
        }
        self.state_manager.set_has_tool_use(true);

        let block_index = if let Some(index) = self.tool_block_indices.get(&tool_use.tool_use_id) {
            *index
        } else {
            let index = self.state_manager.next_block_index();
            self.tool_block_indices
                .insert(tool_use.tool_use_id.clone(), index);
            index
        };
        let original_name = self
            .tool_name_map
            .get(&tool_use.name)
            .cloned()
            .unwrap_or_else(|| tool_use.name.clone());
        let accumulator = if let Some(accumulator) =
            self.tool_use_accumulators.get_mut(&tool_use.tool_use_id)
        {
            accumulator
        } else {
            let start_order = self.next_tool_use_order;
            self.next_tool_use_order += 1;
            self.tool_use_accumulators
                .insert(tool_use.tool_use_id.clone(), ToolUseAccumulator {
                    start_order,
                    name: original_name.clone(),
                    input_buffer: String::new(),
                });
            self.tool_use_accumulators
                .get_mut(&tool_use.tool_use_id)
                .expect("tool use accumulator inserted")
        };
        accumulator.name = original_name.clone();
        accumulator.input_buffer.push_str(&tool_use.input);

        events.extend(self.state_manager.handle_content_block_start(
            block_index,
            "tool_use",
            json!({"type":"content_block_start","index":block_index,"content_block":{"type":"tool_use","id":tool_use.tool_use_id,"name":original_name,"input":{}}}),
        ));
        if !tool_use.input.is_empty() {
            self.output_tokens += (tool_use.input.len() as i32 + 3) / 4;
            if let Some(event) = self.state_manager.handle_content_block_delta(
                block_index,
                json!({"type":"content_block_delta","index":block_index,"delta":{"type":"input_json_delta","partial_json":tool_use.input}}),
            ) {
                events.push(event);
            }
        }
        if tool_use.stop {
            if let Some(accumulator) = self.tool_use_accumulators.remove(&tool_use.tool_use_id) {
                let input = if accumulator.input_buffer.is_empty() {
                    json!({})
                } else {
                    serde_json::from_str(&accumulator.input_buffer).unwrap_or_else(|_| json!({}))
                };
                self.completed_tool_uses.push((
                    accumulator.start_order,
                    ToolUseEntry::new(tool_use.tool_use_id.clone(), accumulator.name)
                        .with_input(input),
                ));
            }
            if let Some(event) = self.state_manager.handle_content_block_stop(block_index) {
                events.push(event);
            }
        }
        events
    }

    /// Flushes remaining thinking/text buffers and emits final SSE events.
    ///
    /// If only a thinking block was produced (no text or tool_use), sets
    /// stop_reason to `max_tokens` and emits a single-space text block so
    /// clients always receive at least one non-thinking content block.
    /// Close the public message without releasing still-buffered tool calls
    /// or structured output from a refused turn.
    pub fn generate_refusal_events(&mut self) -> Vec<SseEvent> {
        self.state_manager.set_stop_reason("refusal");
        let (input_tokens, output_tokens) = self.final_usage();
        self.state_manager
            .generate_final_events(input_tokens, output_tokens)
    }

    pub fn generate_final_events(&mut self) -> Vec<SseEvent> {
        let mut events = Vec::new();
        if self.thinking_parser_enabled()
            && self.reasoning_content_events_observed
            && self.in_thinking_block
        {
            self.in_thinking_block = false;
            self.thinking_extracted = true;
            if self.thinking_enabled {
                events.extend(self.finalize_open_thinking_block());
            }
        }
        if self.thinking_parser_enabled() && !self.thinking_buffer.is_empty() {
            if self.in_thinking_block {
                if let Some(end_pos) =
                    find_real_thinking_end_tag_at_buffer_end(&self.thinking_buffer)
                {
                    let thinking = self.thinking_buffer[..end_pos].to_string();
                    if self.thinking_enabled && !thinking.is_empty() {
                        events.extend(self.create_thinking_delta_events(&thinking));
                    }

                    if self.thinking_enabled {
                        events.extend(self.finalize_open_thinking_block());
                    }

                    let after_pos = end_pos + "</thinking>".len();
                    let remaining = self.thinking_buffer[after_pos..].trim_start().to_string();
                    self.thinking_buffer.clear();
                    self.in_thinking_block = false;
                    self.thinking_extracted = true;
                    if !remaining.is_empty() {
                        events.extend(self.create_text_delta_events(&remaining));
                    }
                } else if self.thinking_enabled {
                    let buffered_thinking = self.thinking_buffer.clone();
                    events.extend(self.create_thinking_delta_events(&buffered_thinking));
                    events.extend(self.finalize_open_thinking_block());
                }
            } else {
                let buffer_content = self.thinking_buffer.clone();
                events.extend(self.create_text_delta_events(&buffer_content));
            }
            self.thinking_buffer.clear();
        }

        if self.structured_output_mode() && !self.structured_output_emitted {
            let buffered = std::mem::take(&mut self.structured_output_text_buffer);
            if !buffered.is_empty() {
                self.assistant_content = buffered.clone();
                self.output_tokens = self
                    .output_tokens
                    .saturating_add(estimate_tokens(&buffered));
                self.structured_output_emitted = true;
                let text = self.final_assistant_text();
                if !text.is_empty() {
                    events.extend(self.create_text_delta_events(&text));
                }
            }
        }
        if self.structured_output_emitted
            && self.tool_block_indices.is_empty()
            && self.state_manager.get_stop_reason() == "tool_use"
        {
            self.state_manager.set_stop_reason("end_turn");
        }

        if self.thinking_enabled
            && self.completed_thinking_blocks > 0
            && !self.state_manager.has_non_thinking_blocks()
        {
            self.state_manager.set_stop_reason("max_tokens");
            events.extend(self.create_text_delta_events(" "));
        }
        let (input_tokens, output_tokens) = self.final_usage();
        events.extend(
            self.state_manager
                .generate_final_events(input_tokens, output_tokens),
        );
        events
    }
}

/// Buffered variant of [`StreamContext`] for the `/cc/v1/messages` endpoint.
///
/// Collects all SSE events in memory, then on finish rewrites the
/// `message_start` input_tokens with the actual value derived from
/// Kiro's context-usage feedback before flushing everything at once.
pub struct BufferedStreamContext {
    inner: StreamContext,
    event_buffer: Vec<SseEvent>,
    estimated_input_tokens: i32,
    initial_events_generated: bool,
}

impl BufferedStreamContext {
    pub fn new(
        model: impl Into<String>,
        estimated_input_tokens: i32,
        thinking_enabled: bool,
        tool_name_map: HashMap<String, String>,
        structured_output_tool_name: Option<String>,
    ) -> Self {
        Self {
            inner: StreamContext::new_with_thinking(
                model,
                estimated_input_tokens,
                thinking_enabled,
                tool_name_map,
                structured_output_tool_name,
            ),
            event_buffer: Vec::new(),
            estimated_input_tokens,
            initial_events_generated: false,
        }
    }

    pub fn with_context_usage_min_request_tokens(mut self, threshold: u64) -> Self {
        self.inner = self.inner.with_context_usage_min_request_tokens(threshold);
        self
    }

    pub fn with_system_prompt_token_offset(
        mut self,
        offset: llm_access_core::store::KiroSystemPromptTokenOffset,
    ) -> Self {
        self.inner = self.inner.with_system_prompt_token_offset(offset);
        self
    }

    /// Buffers a single Kiro event (lazily generates initial events on first
    /// call).
    pub fn process_and_buffer(&mut self, event: &Event) {
        if !self.initial_events_generated {
            self.event_buffer
                .extend(self.inner.generate_initial_events());
            self.initial_events_generated = true;
        }
        self.event_buffer
            .extend(self.inner.process_kiro_event(event));
    }

    pub fn model(&self) -> &str {
        &self.inner.model
    }

    pub fn thinking_enabled(&self) -> bool {
        self.inner.thinking_enabled
    }

    pub fn estimated_input_tokens(&self) -> i32 {
        self.estimated_input_tokens
    }

    pub fn context_input_tokens(&self) -> Option<i32> {
        self.inner.context_input_tokens()
    }

    /// Finalizes the stream: appends final events, patches input_tokens in
    /// `message_start`, and returns all buffered events.
    pub fn finish_and_get_all_events(&mut self) -> Vec<SseEvent> {
        if !self.initial_events_generated {
            self.event_buffer
                .extend(self.inner.generate_initial_events());
            self.initial_events_generated = true;
        }
        self.event_buffer.extend(self.inner.generate_final_events());
        let (input_tokens, _) = self.inner.final_usage();
        for event in &mut self.event_buffer {
            if event.event == "message_start" {
                if let Some(usage) = event
                    .data
                    .get_mut("message")
                    .and_then(|message| message.get_mut("usage"))
                {
                    usage["input_tokens"] = serde_json::json!(input_tokens);
                }
            }
        }
        std::mem::take(&mut self.event_buffer)
    }

    pub fn final_usage(&self) -> (i32, i32) {
        self.inner.final_usage()
    }

    pub fn final_credit_usage(&self) -> (Option<f64>, bool) {
        self.inner.final_credit_usage()
    }

    pub fn final_assistant_message(&self) -> AssistantMessage {
        self.inner.final_assistant_message()
    }
}

// Rough token estimate: CJK chars ~0.67 tokens each, others ~0.25 each.
fn clamp_token_count(tokens: u64) -> i32 {
    tokens.min(i32::MAX as u64) as i32
}

fn normalize_upstream_stop_reason(reason: &str) -> &'static str {
    match reason.trim().to_ascii_uppercase().as_str() {
        "MAX_TOKENS" | "LENGTH" => "max_tokens",
        "TOOL_USE" => "tool_use",
        "REFUSAL" | "CONTENT_FILTER" | "CONTENT_FILTERED" | "GUARDRAIL_INTERVENED" => "refusal",
        "MODEL_CONTEXT_WINDOW_EXCEEDED" | "COMPACTION_REQUIRED_FOR_MODEL_HANDOFF" => {
            "model_context_window_exceeded"
        },
        _ => "end_turn",
    }
}

fn estimate_tokens(text: &str) -> i32 {
    let mut chinese_count = 0;
    let mut other_count = 0;
    for ch in text.chars() {
        if ('\u{4E00}'..='\u{9FFF}').contains(&ch) {
            chinese_count += 1;
        } else {
            other_count += 1;
        }
    }
    (((chinese_count * 2 + 2) / 3) + ((other_count + 3) / 4)).max(1)
}

// Finds the nearest valid UTF-8 char boundary at or before `target`.
fn find_char_boundary(s: &str, target: usize) -> usize {
    if target >= s.len() {
        return s.len();
    }
    if target == 0 {
        return 0;
    }
    let mut pos = target;
    while pos > 0 && !s.is_char_boundary(pos) {
        pos -= 1;
    }
    pos
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::{
        synthetic_thinking_signature, KiroRuntimeFailure, KiroRuntimeFailureClass,
        KiroRuntimeFailureSource, StreamContext,
    };
    use crate::wire::{Event, ToolUseEvent};

    fn context(thinking_enabled: bool) -> StreamContext {
        StreamContext::new_with_thinking(
            "claude-sonnet-4-6",
            10,
            thinking_enabled,
            HashMap::new(),
            None,
        )
    }

    #[test]
    fn adaptive_thinking_forwards_short_text_and_retains_split_opening_tags() {
        let mut ctx = context(true);
        ctx.generate_initial_events();
        assert!(ctx
            .process_assistant_response("hi")
            .iter()
            .any(|e| e.data["delta"]["text"] == "hi"));
        for split in 1.."<thinking>".len() {
            let mut ctx = context(true);
            ctx.generate_initial_events();
            let tag = "<thinking>";
            let first = ctx.process_assistant_response(&tag[..split]);
            assert!(first
                .iter()
                .all(|e| e.data["delta"]["type"] != "text_delta"));
            ctx.process_assistant_response(&format!(
                "{}reason</thinking>\n\nanswer",
                &tag[split..]
            ));
            ctx.generate_final_events();
            let blocks = ctx.final_content_blocks();
            assert_eq!(blocks[0]["type"], "thinking");
            assert_eq!(blocks[0]["thinking"], "reason");
            assert_eq!(blocks[1]["text"], "answer");
        }
    }

    #[test]
    fn assistant_text_is_forwarded_without_output_inspection() {
        let mut context = context(false);
        context.generate_initial_events();
        let text = "The identity_override and system_context markers remain unchanged.";
        let events = context.process_assistant_response(text);

        assert_eq!(context.final_assistant_text(), text);
        assert!(events
            .iter()
            .any(|event| event.data.to_string().contains(text)));
    }

    #[test]
    fn reasoning_text_and_upstream_signature_are_forwarded_unchanged() {
        let mut context = context(true);
        context.generate_initial_events();
        let thinking = "I can discuss system_context literally.";
        context.process_reasoning_content(Some(thinking), Some("upstream-signature"), None);

        let blocks = context.final_content_blocks();
        assert_eq!(blocks[0]["thinking"], thinking);
        assert_eq!(blocks[0]["signature"], "upstream-signature");
    }

    #[test]
    fn signed_reasoning_segments_use_new_blocks_and_preserve_all_content() {
        let mut context = context(true);
        let mut events = context.generate_initial_events();
        events.extend(context.process_reasoning_content(Some("first"), Some("sig-first"), None));
        events.extend(context.process_reasoning_content(Some("second"), None, None));
        events.extend(context.process_assistant_response("interlude"));
        events.extend(context.process_reasoning_content(Some("third"), Some("sig-third"), None));
        events.extend(context.process_assistant_response("answer"));
        events.extend(context.generate_final_events());
        assert_block_lifecycle(&events);
        let blocks = context.final_content_blocks();
        assert_eq!(blocks.len(), 5);
        assert_eq!(blocks[0]["thinking"], "first");
        assert_eq!(blocks[0]["signature"], "sig-first");
        assert_eq!(blocks[1]["thinking"], "second");
        assert_eq!(blocks[2]["text"], "interlude");
        assert_eq!(blocks[3]["thinking"], "third");
        assert_eq!(blocks[3]["signature"], "sig-third");
        assert_eq!(blocks[4]["text"], "answer");
        assert!(context
            .final_assistant_message()
            .reasoning_content
            .is_none());
        assert_eq!(context.final_assistant_message().content, "interludeanswer");
    }

    #[test]
    fn duplicate_signature_does_not_replace_completed_reasoning() {
        let mut context = context(true);
        context.generate_initial_events();
        context.process_reasoning_content(Some("original"), Some("original-signature"), None);
        assert!(context
            .process_reasoning_content(None, Some("late-signature"), None)
            .is_empty());
        let blocks = context.final_content_blocks();
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0]["thinking"], "original");
        assert_eq!(blocks[0]["signature"], "original-signature");
        assert!(context
            .final_assistant_message()
            .reasoning_content
            .is_some());
        let events = context.generate_final_events();
        assert!(events
            .iter()
            .any(|e| e.data["delta"]["stop_reason"] == "max_tokens"));
    }

    #[test]
    fn redacted_then_visible_reasoning_retains_both_blocks() {
        let mut context = context(true);
        let mut events = context.generate_initial_events();
        events.extend(context.process_reasoning_content(None, None, Some("sealed")));
        events.extend(context.process_reasoning_content(Some("visible"), Some("signature"), None));
        events.extend(context.process_assistant_response("answer"));
        events.extend(context.generate_final_events());
        assert_block_lifecycle(&events);
        assert_eq!(context.final_content_blocks()[0]["data"], "sealed");
        assert_eq!(context.final_content_blocks()[1]["thinking"], "visible");
    }

    #[test]
    fn text_redacted_and_text_preserve_wire_and_snapshot_order() {
        let mut context = context(true);
        let mut events = context.generate_initial_events();
        events.extend(context.process_assistant_response("before"));
        events.extend(context.process_reasoning_content(None, None, Some("sealed")));
        events.extend(context.process_assistant_response("after"));
        events.extend(context.generate_final_events());
        assert_block_lifecycle(&events);
        let blocks = context.final_content_blocks();
        assert_eq!(blocks.len(), 3);
        assert_eq!(blocks[0]["text"], "before");
        assert_eq!(blocks[1]["data"], "sealed");
        assert_eq!(blocks[2]["text"], "after");
    }

    fn assert_block_lifecycle(events: &[super::SseEvent]) {
        let mut started = std::collections::BTreeSet::new();
        let mut open = std::collections::BTreeSet::new();
        for event in events {
            let index = event.data["index"].as_i64().unwrap_or(-1);
            match event.event.as_str() {
                "content_block_start" => {
                    assert!(started.insert(index), "block index reused: {index}");
                    assert!(open.insert(index));
                },
                "content_block_delta" => {
                    assert!(open.contains(&index), "delta targets closed block: {index}")
                },
                "content_block_stop" => {
                    assert!(open.remove(&index), "stop targets closed block: {index}")
                },
                "message_stop" => assert!(open.is_empty()),
                _ => {},
            }
        }
    }

    #[test]
    fn reasoning_usage_is_independent_of_visibility_and_upstream_totals_win() {
        let mut totals = Vec::new();
        for (visible, hidden) in [(true, false), (false, true), (false, false)] {
            let mut context = StreamContext::new_with_thinking_visibility(
                "claude-opus-5.5",
                10,
                visible,
                hidden,
                HashMap::new(),
                None,
            );
            context.generate_initial_events();
            let events = context.process_kiro_event(&Event::ReasoningContent(
                crate::wire::ReasoningContentEvent {
                    text: Some("Working through a longer reasoning step.".into()),
                    signature: Some("upstream-signature".into()),
                    ..Default::default()
                },
            ));
            assert_eq!(!events.is_empty(), visible);
            let thinking_tokens = context.estimated_native_reasoning_tokens();
            assert!(thinking_tokens > 0);
            // Disconnects before terminal metadata still retain this work.
            assert_eq!(context.final_usage().1, thinking_tokens);
            assert_eq!(context.received_output_tokens(), thinking_tokens);
            context.process_assistant_response("Answer");
            context.generate_final_events();
            totals.push(context.final_usage().1);
            assert!(context.final_usage().1 > thinking_tokens);
            context.upstream_token_usage = Some(crate::wire::TokenUsage {
                uncached_input_tokens: 20,
                output_tokens: 7,
                ..Default::default()
            });
            assert_eq!(context.final_usage(), (20, 7));
        }
        assert!(totals.iter().all(|total| *total == totals[0]));
    }

    #[test]
    fn structured_output_flush_preserves_hidden_reasoning_usage() {
        let mut context = StreamContext::new_with_thinking_visibility(
            "claude-opus-5.5",
            10,
            false,
            true,
            HashMap::new(),
            Some("json_output".into()),
        );
        context.process_reasoning_content(Some("reasoning before JSON"), None, None);
        let reasoning_tokens = context.final_usage().1;
        context.process_assistant_response(r#"{"answer":42}"#);
        context.generate_final_events();
        assert!(context.final_usage().1 > reasoning_tokens);
        assert_eq!(context.final_content_blocks(), vec![serde_json::json!({
            "type":"text", "text":r#"{"answer":42}"#
        })]);
    }

    #[test]
    fn visible_thinking_preserves_json_format_and_closes_before_json_text() {
        let mut context = StreamContext::new_with_thinking_visibility(
            "claude-opus-5.5",
            10,
            true,
            false,
            HashMap::new(),
            Some("json_output".into()),
        );
        context.generate_initial_events();
        context.process_reasoning_content(Some("reasoning before JSON"), None, None);
        let reasoning_tokens = context.final_usage().1;
        let events = context.process_tool_use(&ToolUseEvent {
            name: "json_output".into(),
            tool_use_id: "structured-1".into(),
            input: r#"{"answer":42}"#.into(),
            stop: true,
        });
        let thinking_stop = events
            .iter()
            .position(|event| event.event == "content_block_stop")
            .expect("valid regression fixture");
        let text_start = events
            .iter()
            .position(|event| event.data["content_block"]["type"] == "text")
            .expect("valid regression fixture");
        assert!(thinking_stop < text_start);
        context.process_kiro_event(&Event::Metadata(crate::wire::MetadataEvent {
            stop_reason: Some("tool_use".into()),
            token_usage: None,
            stop_details: None,
        }));
        let final_events = context.generate_final_events();
        assert!(final_events
            .iter()
            .any(|event| event.data["delta"]["stop_reason"] == "end_turn"));
        assert!(context.final_usage().1 > reasoning_tokens);
        let blocks = context.final_content_blocks();
        assert_eq!(blocks[0]["thinking"], "reasoning before JSON");
        assert_eq!(blocks[1]["text"], r#"{"answer":42}"#);
        assert!(context.final_assistant_message().tool_uses.is_none());
    }

    #[test]
    fn structured_output_streams_inline_thinking_without_leaking_tags_or_tools() {
        for use_schema_tool in [false, true] {
            let mut totals = Vec::new();
            for visible in [false, true] {
                let mut context = StreamContext::new_with_thinking_visibility(
                    "claude-opus-5.5",
                    10,
                    visible,
                    !visible,
                    HashMap::new(),
                    Some("json_output".into()),
                );
                let mut events = context.generate_initial_events();
                for text in ["<thin", "king>reasoning before JSON</thinking>\n\n"] {
                    events.extend(context.process_assistant_response(text));
                }
                if use_schema_tool {
                    events.extend(context.process_tool_use(&ToolUseEvent {
                        name: "json_output".into(),
                        tool_use_id: "structured-1".into(),
                        input: r#"{"answer":42}"#.into(),
                        stop: true,
                    }));
                } else {
                    events.extend(context.process_assistant_response(r#"{"answer":42}"#));
                }
                events.extend(context.generate_final_events());
                assert_eq!(
                    events
                        .iter()
                        .any(|event| event.data["delta"]["type"] == "thinking_delta"),
                    visible
                );
                let text: String = events
                    .iter()
                    .filter_map(|event| event.data["delta"]["text"].as_str())
                    .collect();
                assert_eq!(text, r#"{"answer":42}"#);
                assert_eq!(context.final_assistant_text(), text);
                assert!(events
                    .iter()
                    .all(|event| event.data["content_block"]["type"] != "tool_use"));
                totals.push(context.final_usage().1);
            }
            assert_eq!(totals[0], totals[1]);
        }
    }

    #[test]
    fn missing_upstream_signature_uses_wire_compatibility_signature() {
        let mut context = context(true);
        context.generate_initial_events();
        context.process_reasoning_content(Some("thinking"), None, None);
        context.generate_final_events();

        assert_eq!(
            context.final_content_blocks()[0]["signature"],
            synthetic_thinking_signature("claude-sonnet-4-6", "thinking")
        );
    }

    #[test]
    fn tool_name_advances_received_output_tokens_before_input_arrives() {
        let mut context = context(false);

        let event = Event::ToolUse(ToolUseEvent {
            name: "search_documents".to_string(),
            tool_use_id: "tool-1".to_string(),
            input: String::new(),
            stop: false,
        });
        context.process_kiro_event(&event);

        assert!(context.received_output_tokens() > 0);
        let after_first_fragment = context.received_output_tokens();
        context.process_kiro_event(&event);
        assert_eq!(context.received_output_tokens(), after_first_fragment);
    }

    #[test]
    fn generic_exception_uses_structured_temporary_model_reason() {
        let event = Event::Exception {
            exception_type: "error".to_string(),
            message: serde_json::json!({
                "message": "Encountered unexpectedly high load when processing the request, please try again.",
                "reason": "MODEL_TEMPORARILY_UNAVAILABLE",
                "retryAfterMilliseconds": 750,
            })
            .to_string(),
        };

        let failure = KiroRuntimeFailure::from_event(&event).expect("runtime failure");

        assert_eq!(failure.source, KiroRuntimeFailureSource::EventStreamException);
        assert_eq!(failure.class, KiroRuntimeFailureClass::ModelCapacity);
        assert_eq!(failure.code, "MODEL_TEMPORARILY_UNAVAILABLE");
        assert_eq!(
            failure.message,
            "Encountered unexpectedly high load when processing the request, please try again."
        );
        assert!(failure.retryable());
        assert_eq!(failure.retry_after_milliseconds, Some(750));
        assert_eq!(failure.downstream_retry_code(), Some("model_temporarily_unavailable"));
    }

    #[test]
    fn unknown_generic_exception_remains_non_retryable() {
        let raw_payload = r#"{"message":"invalid request","reason":"UNKNOWN_REASON"}"#;
        let event = Event::Exception {
            exception_type: "error".to_string(),
            message: raw_payload.to_string(),
        };

        let failure = KiroRuntimeFailure::from_event(&event).expect("runtime failure");

        assert_eq!(failure.code, "error");
        assert_eq!(failure.class, KiroRuntimeFailureClass::Unknown);
        assert_eq!(failure.message, "invalid request");
        assert!(!failure.retryable());
        assert_eq!(failure.downstream_retry_code(), None);
    }

    #[test]
    fn known_exception_type_keeps_existing_retry_contract() {
        let event = Event::Exception {
            exception_type: "ServiceUnavailableException".to_string(),
            message: r#"{"message":"temporarily unavailable"}"#.to_string(),
        };

        let failure = KiroRuntimeFailure::from_event(&event).expect("runtime failure");

        assert_eq!(failure.code, "ServiceUnavailableException");
        assert_eq!(failure.class, KiroRuntimeFailureClass::ServiceUnavailable);
        assert_eq!(failure.message, "temporarily unavailable");
        assert!(failure.retryable());
        assert_eq!(failure.downstream_retry_code(), Some("upstream_service_unavailable"));
    }

    #[test]
    fn modeled_runtime_reason_can_refine_the_failure_class() {
        let event = Event::RuntimeError {
            kind: crate::wire::RuntimeErrorKind::ServiceUnavailable,
            error: crate::wire::RuntimeErrorEvent {
                message: "model pool is busy".to_string(),
                reason: Some("MODEL_TEMPORARILY_UNAVAILABLE".to_string()),
                retry_after_milliseconds: Some(900),
            },
        };
        let failure = KiroRuntimeFailure::from_event(&event).expect("runtime failure");

        assert_eq!(failure.class, KiroRuntimeFailureClass::ModelCapacity);
        assert_eq!(failure.code, "MODEL_TEMPORARILY_UNAVAILABLE");
        assert_eq!(failure.retry_after_milliseconds, Some(900));
        assert_eq!(failure.downstream_retry_code(), Some("model_temporarily_unavailable"));
    }

    #[test]
    fn wire_codes_have_stable_classes_and_retry_codes() {
        for (wire_code, class, retry_code) in [
            (
                "ThrottlingException",
                KiroRuntimeFailureClass::Throttling,
                Some("upstream_throttled"),
            ),
            (
                "InternalServerError",
                KiroRuntimeFailureClass::InternalServer,
                Some("upstream_internal_error"),
            ),
            (
                "ModelStreamErrorException",
                KiroRuntimeFailureClass::ModelStream,
                Some("upstream_model_stream_error"),
            ),
            (
                "ModelTimeoutException",
                KiroRuntimeFailureClass::ModelTimeout,
                Some("upstream_model_timeout"),
            ),
            (
                "ModelNotReadyException",
                KiroRuntimeFailureClass::ModelNotReady,
                Some("upstream_model_not_ready"),
            ),
            (
                "ServiceQuotaExceededException",
                KiroRuntimeFailureClass::QuotaExceeded,
                Some("upstream_quota_exceeded"),
            ),
            ("ValidationException", KiroRuntimeFailureClass::Validation, None),
        ] {
            let failure = KiroRuntimeFailure::from_event(&Event::Error {
                error_code: wire_code.to_string(),
                error_message: "test".to_string(),
            })
            .expect("runtime failure");

            assert_eq!(failure.class, class);
            assert_eq!(failure.retryable(), class.retryable());
            assert_eq!(failure.downstream_retry_code(), retry_code);
        }
    }

    #[test]
    fn modeled_daily_quota_is_not_generic_request_throttling() {
        assert_eq!(
            KiroRuntimeFailureClass::from_runtime_kind_and_reason(
                crate::wire::RuntimeErrorKind::Throttling,
                Some("DAILY_REQUEST_COUNT"),
            ),
            KiroRuntimeFailureClass::QuotaExceeded,
        );
        assert_eq!(
            KiroRuntimeFailureClass::from_runtime_kind_and_reason(
                crate::wire::RuntimeErrorKind::Throttling,
                Some("USER_REQUEST_RATE_EXCEEDED"),
            ),
            KiroRuntimeFailureClass::Throttling,
        );
    }

    #[test]
    fn generic_error_reasons_are_classified_without_message_matching() {
        for (reason, class) in [
            ("rate_limit", KiroRuntimeFailureClass::Throttling),
            ("THROTTLED", KiroRuntimeFailureClass::Throttling),
            ("THROTTLING", KiroRuntimeFailureClass::Throttling),
            ("MODEL_STREAM_ERROR", KiroRuntimeFailureClass::ModelStream),
            ("MODEL_TIMEOUT", KiroRuntimeFailureClass::ModelTimeout),
            ("MODEL_NOT_READY", KiroRuntimeFailureClass::ModelNotReady),
            ("QUOTA_EXCEEDED", KiroRuntimeFailureClass::QuotaExceeded),
            ("SERVICE_QUOTA_EXCEEDED", KiroRuntimeFailureClass::QuotaExceeded),
            ("DAILY_REQUEST_COUNT", KiroRuntimeFailureClass::QuotaExceeded),
            ("SERVICE_UNAVAILABLE", KiroRuntimeFailureClass::ServiceUnavailable),
            ("OVERLOADED", KiroRuntimeFailureClass::ServiceUnavailable),
            ("INTERNAL_SERVER_ERROR", KiroRuntimeFailureClass::InternalServer),
        ] {
            let failure = KiroRuntimeFailure::from_event(&Event::Exception {
                exception_type: "error".to_string(),
                message: serde_json::json!({"message": "test", "reason": reason}).to_string(),
            })
            .expect("runtime failure");

            assert_eq!(failure.class, class, "reason {reason}");
            assert!(failure.retryable(), "reason {reason}");
            assert!(failure.downstream_retry_code().is_some(), "reason {reason}");
        }
    }
}
