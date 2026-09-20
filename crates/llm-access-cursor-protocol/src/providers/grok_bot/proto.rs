//! Grok Bot host d31e22f InferenceService wire descriptors (2026-09-20).
//! Official bundle SHA256:
//! 6c973cc0eede053c93d378c1edf32eb2d1bd482e96ef35d0800d2b1d5c44414e.
use prost::Message;

#[derive(Clone, PartialEq, Message)]
pub struct StreamRequest {
    #[prost(message, repeated, tag = "1")]
    pub messages: Vec<CoreMessage>,
    #[prost(message, repeated, tag = "2")]
    pub tools: Vec<AgentTool>,
    #[prost(message, repeated, tag = "3")]
    pub provider_defined_tools: Vec<NamedProviderDefinedTool>,
    #[prost(message, optional, tag = "4")]
    pub model_config: Option<ModelConfig>,
    #[prost(string, optional, tag = "5")]
    pub model_id: Option<String>,
    #[prost(string, optional, tag = "6")]
    pub invocation_id: Option<String>,
    #[prost(message, optional, tag = "7")]
    pub requested_model: Option<RequestedModel>,
    #[prost(string, optional, tag = "8")]
    pub conversation_id: Option<String>,
    #[prost(string, repeated, tag = "9")]
    pub accepted_unadvertised_tool_names: Vec<String>,
    #[prost(string, optional, tag = "10")]
    pub automation_id: Option<String>,
    #[prost(int32, optional, tag = "11")]
    pub inference_reason: Option<i32>,
    #[prost(string, optional, tag = "12")]
    pub conversation_group_id: Option<String>,
    #[prost(string, optional, tag = "13")]
    pub parent_request_id: Option<String>,
    #[prost(string, optional, tag = "14")]
    pub root_parent_request_id: Option<String>,
    #[prost(string, optional, tag = "15")]
    pub parent_agent_tool_call_id: Option<String>,
    #[prost(string, optional, tag = "16")]
    pub subagent_type: Option<String>,
    #[prost(int32, optional, tag = "17")]
    pub compaction_epoch: Option<i32>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RequestedModel {
    #[prost(string, tag = "1")]
    pub model_id: String,
    #[prost(bool, tag = "2")]
    pub max_mode: bool,
    #[prost(message, repeated, tag = "3")]
    pub parameters: Vec<ModelParameterValue>,
    #[prost(bool, tag = "4")]
    pub built_in_model: bool,
    #[prost(bool, tag = "5")]
    pub is_variant_string_representation: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct ModelParameterValue {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub value: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct CoreMessage {
    #[prost(int32, tag = "1")]
    pub role: i32,
    #[prost(string, optional, tag = "2")]
    pub text: Option<String>,
    #[prost(message, optional, tag = "3")]
    pub parts: Option<ContentParts>,
    #[prost(message, optional, tag = "6")]
    pub tool_content: Option<ToolResultContent>,
    #[prost(message, repeated, tag = "4")]
    pub tool_calls: Vec<ToolCall>,
    #[prost(message, repeated, tag = "7")]
    pub reasoning_parts: Vec<ReasoningPart>,
    #[prost(string, optional, tag = "8")]
    pub model_provider_message_id: Option<String>,
    #[prost(string, optional, tag = "9")]
    pub openai_phase: Option<String>,
    #[prost(bool, optional, tag = "10")]
    pub openai_phase_null: Option<bool>,
    #[prost(string, optional, tag = "11")]
    pub cursor_inference_reason: Option<String>,
    #[prost(string, optional, tag = "12")]
    pub cursor_feature_type: Option<String>,
    #[prost(bool, optional, tag = "13")]
    pub cursor_is_summary: Option<bool>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ReasoningPart {
    #[prost(bool, tag = "1")]
    pub is_redacted: bool,
    #[prost(string, tag = "2")]
    pub text: String,
    #[prost(string, optional, tag = "3")]
    pub signature: Option<String>,
    #[prost(string, optional, tag = "4")]
    pub redacted_data: Option<String>,
    #[prost(string, optional, tag = "5")]
    pub model_name: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ContentParts {
    #[prost(message, repeated, tag = "1")]
    pub parts: Vec<ContentPart>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ContentPart {
    #[prost(message, optional, tag = "1")]
    pub text: Option<TextPart>,
    #[prost(message, optional, tag = "2")]
    pub image: Option<ImagePart>,
    #[prost(message, optional, tag = "3")]
    pub file: Option<FilePart>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TextPart {
    #[prost(string, tag = "1")]
    pub text: String,
    #[prost(message, optional, tag = "2")]
    pub provider_options: Option<ProviderOptions>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ImagePart {
    #[prost(string, tag = "1")]
    pub data: String,
    #[prost(string, optional, tag = "2")]
    pub mime_type: Option<String>,
    #[prost(message, optional, tag = "3")]
    pub provider_options: Option<ProviderOptions>,
}

#[derive(Clone, PartialEq, Message)]
pub struct FilePart {
    #[prost(string, tag = "1")]
    pub data: String,
    #[prost(string, tag = "2")]
    pub media_type: String,
    #[prost(string, optional, tag = "3")]
    pub filename: Option<String>,
    #[prost(message, optional, tag = "4")]
    pub provider_options: Option<ProviderOptions>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ToolCall {
    #[prost(string, tag = "1")]
    pub tool_call_id: String,
    #[prost(string, tag = "2")]
    pub tool_name: String,
    #[prost(message, optional, tag = "3")]
    pub args: Option<prost_types::Struct>,
    #[prost(string, optional, tag = "4")]
    pub raw_tool_call_args: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct AgentTool {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub description: String,
    #[prost(message, optional, tag = "3")]
    pub parameters: Option<prost_types::Struct>,
    #[prost(message, optional, tag = "4")]
    pub custom_tool_format: Option<CustomToolFormat>,
}

#[derive(Clone, PartialEq, Message)]
pub struct CustomToolFormat {
    #[prost(string, tag = "1")]
    pub r#type: String,
    #[prost(string, tag = "2")]
    pub definition: String,
    #[prost(string, tag = "3")]
    pub syntax: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct NamedProviderDefinedTool {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub id: String,
    #[prost(string, tag = "3")]
    pub r#type: String,
    #[prost(message, optional, tag = "4")]
    pub options: Option<prost_types::Struct>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ModelConfig {
    #[prost(int32, optional, tag = "1")]
    pub max_tokens: Option<i32>,
    #[prost(float, optional, tag = "2")]
    pub temperature: Option<f32>,
    #[prost(float, optional, tag = "3")]
    pub top_p: Option<f32>,
    #[prost(string, repeated, tag = "4")]
    pub stop_sequences: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct StreamResponse {
    #[prost(message, optional, tag = "1")]
    pub text_part: Option<TextStreamPart>,
    #[prost(message, optional, tag = "2")]
    pub tool_call_part: Option<ToolCallStreamPart>,
    #[prost(message, optional, tag = "3")]
    pub usage: Option<UsageInfo>,
    #[prost(message, optional, tag = "4")]
    pub response_info: Option<ResponseInfo>,
    #[prost(message, optional, tag = "5")]
    pub extended_usage: Option<ExtendedUsageInfo>,
    #[prost(message, optional, tag = "6")]
    pub provider_metadata: Option<ProviderMetadataInfo>,
    #[prost(message, optional, tag = "7")]
    pub invocation_id: Option<InvocationIdInfo>,
    #[prost(message, optional, tag = "8")]
    pub error: Option<StreamError>,
    #[prost(message, optional, tag = "9")]
    pub thinking_part: Option<ThinkingStreamPart>,
    #[prost(message, optional, tag = "10")]
    pub image_descriptions: Option<ImageDescriptionsInfo>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ImageDescriptionsInfo {
    #[prost(message, repeated, tag = "1")]
    pub descriptions: Vec<ImageDescription>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ImageDescription {
    #[prost(int32, tag = "1")]
    pub message_index: i32,
    #[prost(int32, tag = "2")]
    pub part_index: i32,
    #[prost(int32, optional, tag = "3")]
    pub exp_content_index: Option<i32>,
    #[prost(string, tag = "4")]
    pub description: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct TextStreamPart {
    #[prost(string, tag = "1")]
    pub text: String,
    #[prost(bool, tag = "2")]
    pub is_final: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct ThinkingStreamPart {
    #[prost(string, tag = "1")]
    pub text: String,
    #[prost(string, optional, tag = "2")]
    pub signature: Option<String>,
    #[prost(bool, tag = "3")]
    pub is_final: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct ToolCallStreamPart {
    #[prost(string, tag = "1")]
    pub tool_call_id: String,
    #[prost(string, tag = "2")]
    pub tool_name: String,
    #[prost(string, tag = "3")]
    pub args: String,
    #[prost(bool, tag = "4")]
    pub is_complete: bool,
    #[prost(int32, optional, tag = "5")]
    pub tool_index: Option<i32>,
}

#[derive(Clone, PartialEq, Message)]
pub struct UsageInfo {
    #[prost(int32, tag = "1")]
    pub prompt_tokens: i32,
    #[prost(int32, tag = "2")]
    pub completion_tokens: i32,
    #[prost(int32, optional, tag = "3")]
    pub total_tokens: Option<i32>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ExtendedUsageInfo {
    #[prost(int32, tag = "1")]
    pub input_tokens: i32,
    #[prost(int32, tag = "2")]
    pub output_tokens: i32,
    #[prost(int32, tag = "3")]
    pub cache_read_tokens: i32,
    #[prost(int32, tag = "4")]
    pub cache_write_tokens: i32,
    #[prost(int32, tag = "5")]
    pub max_tokens: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct ResponseInfo {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub model: String,
    #[prost(int64, tag = "3")]
    pub created_at: i64,
    #[prost(message, repeated, tag = "4")]
    pub messages: Vec<ResponseMessage>,
    #[prost(string, optional, tag = "5")]
    pub error_message: Option<String>,
    #[prost(message, optional, tag = "6")]
    pub inference_extra_data: Option<ExtraData>,
    #[prost(bool, optional, tag = "7")]
    pub supports_self_summary: Option<bool>,
    #[prost(int32, optional, tag = "8")]
    pub early_compaction_context_token_threshold: Option<i32>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ResponseMessage {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(int32, tag = "2")]
    pub role: i32,
    #[prost(string, optional, tag = "3")]
    pub content: Option<String>,
    #[prost(message, repeated, tag = "4")]
    pub tool_calls: Vec<ToolCall>,
    #[prost(message, optional, tag = "5")]
    pub tool_result: Option<ToolResultContent>,
    #[prost(message, repeated, tag = "6")]
    pub reasoning_parts: Vec<ReasoningPart>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ToolResultContent {
    #[prost(message, repeated, tag = "1")]
    pub parts: Vec<ToolResultPart>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ToolResultPart {
    #[prost(string, tag = "1")]
    pub tool_call_id: String,
    #[prost(string, tag = "2")]
    pub tool_name: String,
    #[prost(message, optional, tag = "3")]
    pub result: Option<prost_types::Value>,
    #[prost(bool, tag = "4")]
    pub is_error: bool,
    #[prost(message, repeated, tag = "5")]
    pub experimental_content: Vec<ContentPart>,
    #[prost(message, optional, tag = "6")]
    pub provider_options: Option<ProviderOptions>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ExtraData {
    #[prost(message, repeated, tag = "1")]
    pub token_logprobs: Vec<TokenLogprobs>,
    #[prost(message, repeated, tag = "2")]
    pub token_ids: Vec<TokenIds>,
    #[prost(message, repeated, tag = "3")]
    pub prompt_token_ids: Vec<TokenIds>,
    #[prost(message, repeated, tag = "4")]
    pub extra_tokens: Vec<TokenIds>,
    #[prost(message, repeated, tag = "5")]
    pub extra_logprobs: Vec<TokenLogprobs>,
    #[prost(message, repeated, tag = "6")]
    pub routing_matrix: Vec<RoutingRow>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TokenLogprobs {
    #[prost(double, repeated, tag = "1")]
    pub values: Vec<f64>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TokenIds {
    #[prost(int64, repeated, tag = "1")]
    pub values: Vec<i64>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RoutingRow {
    #[prost(string, repeated, tag = "1")]
    pub values: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ProviderMetadataInfo {
    #[prost(message, optional, tag = "1")]
    pub metadata: Option<prost_types::Struct>,
}

#[derive(Clone, PartialEq, Message)]
pub struct InvocationIdInfo {
    #[prost(string, tag = "1")]
    pub invocation_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct StreamError {
    #[prost(string, tag = "1")]
    pub message: String,
    #[prost(string, tag = "2")]
    pub code: String,
    #[prost(bool, tag = "3")]
    pub is_input_token_limit_error: bool,
    #[prost(bool, tag = "4")]
    pub is_output_token_limit_error: bool,
    #[prost(int32, tag = "5")]
    pub error_type: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct ProviderOptions {
    #[prost(message, optional, tag = "1")]
    pub anthropic: Option<AnthropicOptions>,
    #[prost(bytes = "vec", optional, tag = "2")]
    pub cursor: Option<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
pub struct AnthropicOptions {
    #[prost(message, optional, tag = "1")]
    pub cache_control: Option<CacheControl>,
}

#[derive(Clone, PartialEq, Message)]
pub struct CacheControl {
    #[prost(string, tag = "1")]
    pub r#type: String,
}
