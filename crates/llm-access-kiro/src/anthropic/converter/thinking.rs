//! Thinking-mode prefix generation and injection into the current turn.

use crate::{anthropic::types::MessagesRequest, wire::UserInputMessage};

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
fn generate_budget_thinking_prefix(req: &MessagesRequest) -> Option<String> {
    if let Some(thinking) = &req.thinking {
        if thinking.thinking_type == "enabled" {
            return Some(format!(
                "<thinking_mode>enabled</thinking_mode><max_thinking_length>{}</\
                 max_thinking_length>",
                thinking.budget_tokens
            ));
        }
    }
    None
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffortSchemaPath {
    OutputConfig,
    Reasoning,
}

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

fn has_thinking_tags(content: &str) -> bool {
    content.contains("<thinking_mode>")
        || content.contains("<max_thinking_length>")
        || content.contains("<thinking_effort>")
}

pub fn apply_thinking_prefix_to_current_turn(
    req: &MessagesRequest,
    user_input: &mut UserInputMessage,
) {
    let Some(prefix) = generate_budget_thinking_prefix(req) else {
        return;
    };
    if has_thinking_tags(&user_input.content) {
        return;
    }
    user_input.content = if user_input.content.is_empty() {
        prefix
    } else {
        format!("{prefix}\n{}", user_input.content)
    };
}

/// Fall back to the legacy current-turn XML only when the selected model does
/// not advertise a first-class effort field in `List-Available-Models`.
pub fn apply_legacy_adaptive_thinking_prefix(
    req: &MessagesRequest,
    user_input: &mut UserInputMessage,
) {
    if req
        .thinking
        .as_ref()
        .is_none_or(|thinking| thinking.thinking_type != "adaptive")
    {
        return;
    }
    if has_thinking_tags(&user_input.content) {
        return;
    }
    let effort = req
        .output_config
        .as_ref()
        .map(|config| config.effective_effort())
        .unwrap_or(crate::anthropic::DEFAULT_KIRO_REASONING_EFFORT.as_str());
    let prefix = format!(
        "<thinking_mode>adaptive</thinking_mode><thinking_effort>{effort}</thinking_effort>"
    );
    user_input.content = if user_input.content.is_empty() {
        prefix
    } else {
        format!("{prefix}\n{}", user_input.content)
    };
}
