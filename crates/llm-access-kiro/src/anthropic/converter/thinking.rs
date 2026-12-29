//! Thinking-mode prefix generation and injection into the current turn.

// Generates the legacy XML thinking-mode prefix for budget-driven requests.
// Adaptive effort uses Kiro Runtime's first-class
// `additionalModelRequestFields` and therefore must not be duplicated in the
// prompt. Budget-driven thinking has no equivalent runtime field yet and stays
// on the current turn so it cannot poison the stable history prefix.
//
// For adaptive thinking, preserve the caller's exact effort label instead of
// normalizing it. Local verification against Kiro showed that `low`,
// `medium`, `high`, `xhigh`, and `max` are not interchangeable:
// `low`/`medium` can stay minimal, `high` produces short hidden rationale, and
// `xhigh`/`max` produce materially deeper hidden reasoning in both buffered and
// streaming paths.
pub use crate::canonical::EffortSchemaPath;
use crate::{
    anthropic::types::{MessagesRequest, Thinking},
    wire::UserInputMessage,
};

pub fn additional_model_request_fields(
    req: &MessagesRequest,
    schema_path: Option<EffortSchemaPath>,
) -> Option<serde_json::Value> {
    let thinking = req.thinking.as_ref()?;
    if thinking.thinking_type != "adaptive" {
        return None;
    }
    let effort = req
        .output_config
        .as_ref()
        .map(|config| config.effective_effort())
        .unwrap_or(crate::anthropic::DEFAULT_KIRO_REASONING_EFFORT.as_str());
    Some(additional_model_request_fields_for_effort(effort, schema_path?))
}

pub fn additional_model_request_fields_for_effort(
    effort: &str,
    schema_path: EffortSchemaPath,
) -> serde_json::Value {
    match schema_path {
        EffortSchemaPath::OutputConfig => {
            serde_json::json!({"output_config": {"effort": effort}})
        },
        EffortSchemaPath::Reasoning => serde_json::json!({"reasoning": {"effort": effort}}),
    }
}

pub fn has_thinking_tags(content: &str) -> bool {
    content.contains("<thinking_mode>")
        || content.contains("<max_thinking_length>")
        || content.contains("<thinking_effort>")
}

pub fn apply_legacy_budget_thinking_prefix(
    thinking: Option<&Thinking>,
    user_input: &mut UserInputMessage,
) {
    if let Some(prefix) = budget_prefix(thinking) {
        apply_prefix(user_input, prefix);
    }
}

fn budget_prefix(thinking: Option<&Thinking>) -> Option<String> {
    let thinking = thinking.filter(|thinking| thinking.thinking_type == "enabled")?;
    Some(format!(
        "<thinking_mode>enabled</thinking_mode><max_thinking_length>{}</max_thinking_length>",
        thinking.budget_tokens
    ))
}

/// Return a semantic instruction for models without a structured effort field.
pub fn legacy_thinking_prefix(req: &MessagesRequest) -> Option<String> {
    if req.thinking.as_ref()?.thinking_type != "adaptive" {
        return budget_prefix(req.thinking.as_ref());
    }
    let effort = req
        .output_config
        .as_ref()
        .map(|config| config.effective_effort())
        .unwrap_or(crate::anthropic::DEFAULT_KIRO_REASONING_EFFORT.as_str());
    Some(format!(
        "<thinking_mode>adaptive</thinking_mode><thinking_effort>{effort}</thinking_effort>"
    ))
}

fn apply_prefix(user_input: &mut UserInputMessage, prefix: String) {
    if has_thinking_tags(&user_input.content) {
        return;
    }
    user_input.content = if user_input.content.is_empty() {
        prefix
    } else {
        format!("{prefix}\n{}", user_input.content)
    };
}
