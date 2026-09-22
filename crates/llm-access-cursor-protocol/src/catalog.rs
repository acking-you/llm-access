//! Cursor/Grok model discovery metadata.
use serde_json::{Value, json};
pub fn catalog_model(id: &str, owned_by: &str) -> Value {
    // grok-build's official Grok path is OpenAI Responses (`/v1/responses`).
    // Custom `[model.*]` blocks default to Chat Completions if this field is
    // omitted; advertising `messages` forced Anthropic onto grok-build.
    let api_backend = "responses";
    let context_window = if id.contains("[1m]") || id.contains("fable") {
        1_000_000
    } else if owned_by == "grok" {
        500_000
    } else {
        256_000
    };
    let supports_reasoning_effort = match owned_by {
        "grok" => true,
        "cursor" if cursor_honors_effort(id) => true,
        _ => false,
    };
    let (reasoning_effort, reasoning_efforts, supports_backend_search) = match (owned_by, id) {
        ("grok", "grok-4.6" | "grok:grok-4.6" | "grok-4.7" | "grok:grok-4.7") => {
            ("high", grok_reasoning_efforts(), true)
        },
        ("cursor", id) if id.contains("grok-4.6") || id.contains("grok-4.7") => {
            ("high", grok_reasoning_efforts(), true)
        },
        ("grok", "grok-4.5") => ("high", grok45_reasoning_efforts(), false),
        ("grok", _) => ("high", generic_reasoning_efforts(), false),
        ("cursor", _) if supports_reasoning_effort => ("high", cursor_reasoning_efforts(), true),
        ("cursor" | "grok_bot", _) => ("high", json!([]), true),
        _ if supports_reasoning_effort => ("high", generic_reasoning_efforts(), false),
        _ => ("high", json!([]), false),
    };
    let mut model = json!({
        "id": id,
        "model": id,
        "object": "model",
        "created": 0,
        "owned_by": owned_by,
        "api_backend": api_backend,
        "context_window": context_window,
        "supports_reasoning_effort": supports_reasoning_effort,
        "supports_tool_use": matches!(owned_by, "cursor" | "grok" | "grok_bot"),
        "supports_backend_search": supports_backend_search,
    });
    if owned_by == "grok_bot" {
        model["context_window"] = json!(crate::providers::grok_bot::models::context_window(
            crate::providers::grok_bot::models::resolve_model(id)
        ));
        model["catalog_source"] = json!(if matches!(
            id.strip_prefix("grok-bot:").unwrap_or(id),
            "grok-4.6" | "grok-4.7"
        ) {
            "configured_shared_alias"
        } else {
            "inference_verified_2026_09_20"
        });
        let raw = crate::providers::grok_bot::models::resolve_model(id);
        if let Some(parameter) = crate::providers::grok_bot::models::effort_parameter(raw) {
            model["supports_reasoning_effort"] = json!(true);
            model["reasoning_efforts"] = json!(
                crate::providers::grok_bot::models::parameter_values(raw, parameter)
                    .iter()
                    .map(|value| json!({"value":value,"label":value}))
                    .collect::<Vec<_>>()
            );
        }
    }
    if supports_reasoning_effort {
        model["reasoning_effort"] = json!(reasoning_effort);
        model["reasoning_efforts"] = reasoning_efforts;
    }
    model
}

fn grok_reasoning_efforts() -> Value {
    json!([
        {
            "value": "xhigh",
            "label": "Extra High Effort",
            "description": "Highest effort and reasoning level"
        },
        {
            "value": "high",
            "label": "High Effort",
            "description": "Higher implementation quality with extensive reasoning",
            "default": true
        },
        {
            "value": "medium",
            "label": "Medium Effort",
            "description": "Balanced effort with standard implementation and testing"
        },
        {
            "value": "low",
            "label": "Low Effort",
            "description": "Quick, fast implementations"
        }
    ])
}

fn grok45_reasoning_efforts() -> Value {
    json!([
        {
            "value": "high",
            "label": "High Effort",
            "description": "Highest implementation quality with extensive reasoning",
            "default": true
        },
        {
            "value": "medium",
            "label": "Medium Effort",
            "description": "Balanced effort with standard implementation and testing"
        },
        {
            "value": "low",
            "label": "Low Effort",
            "description": "Quick, fast implementations"
        }
    ])
}

fn cursor_reasoning_efforts() -> Value {
    json!([
        {
            "value": "max",
            "label": "Max Effort",
            "description": "Highest implementation quality"
        },
        {
            "value": "high",
            "label": "High Effort",
            "description": "Higher implementation quality",
            "default": true
        },
        {
            "value": "medium",
            "label": "Medium Effort",
            "description": "Balanced effort"
        },
        {
            "value": "low",
            "label": "Low Effort",
            "description": "Quick, fast implementations"
        }
    ])
}

fn cursor_honors_effort(id: &str) -> bool {
    let lower = id.to_ascii_lowercase();
    if lower.contains("grok-4.6") || lower.contains("grok-4.7") {
        return true;
    }
    if lower.contains("grok") || lower == "auto" {
        return false;
    }
    lower.contains("fable")
        || lower.contains("composer")
        || lower == "cursor"
        || lower == "cursor-agent"
        || lower == "cursor-plan"
        || lower == "cursor-ask"
        || lower.starts_with("cursor-composer")
}

fn generic_reasoning_efforts() -> Value {
    json!([
        {
            "value": "high",
            "label": "High Effort",
            "default": true
        },
        { "value": "medium", "label": "Medium Effort" },
        {
            "value": "low",
            "label": "Low Effort",
            "description": "Quick, fast implementations"
        }
    ])
}
