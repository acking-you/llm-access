//! Up-front validation of incoming Anthropic message requests.

use super::{document::normalize_document_block_payload, invalid_request, ConversionError};
use crate::anthropic::types::MessagesRequest;

pub fn validate_messages_request(req: &MessagesRequest) -> Result<(), ConversionError> {
    for (message_index, message) in req.messages.iter().enumerate() {
        match message.role.as_str() {
            "user" => validate_user_message_content(&message.content, message_index)?,
            "assistant" => validate_assistant_message_content(&message.content, message_index)?,
            other => {
                return Err(invalid_request(format!(
                    "message {message_index} has unsupported role `{other}`"
                )));
            },
        }
    }
    Ok(())
}

fn validate_user_message_content(
    content: &serde_json::Value,
    message_index: usize,
) -> Result<(), ConversionError> {
    match content {
        serde_json::Value::String(text) => {
            if text.trim().is_empty() {
                return Err(invalid_request(format!(
                    "message {message_index} content must not be empty"
                )));
            }
            Ok(())
        },
        serde_json::Value::Array(items) => {
            if items.is_empty() {
                return Err(invalid_request(format!(
                    "message {message_index} content blocks must not be empty"
                )));
            }
            let mut has_supported_content = false;
            for (block_index, item) in items.iter().enumerate() {
                let Some(obj) = item.as_object() else {
                    return Err(invalid_request(format!(
                        "message {message_index} content block {block_index} must be an object"
                    )));
                };
                let Some(block_type) = obj
                    .get("type")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                else {
                    return Err(invalid_request(format!(
                        "message {message_index} content block {block_index} is missing type"
                    )));
                };
                match block_type {
                    "text" => {
                        if obj
                            .get("text")
                            .and_then(serde_json::Value::as_str)
                            .map(str::trim)
                            .is_some_and(|value| !value.is_empty())
                        {
                            has_supported_content = true;
                        }
                    },
                    "image" => {
                        let Some(source) = obj.get("source").and_then(serde_json::Value::as_object)
                        else {
                            return Err(invalid_request(format!(
                                "message {message_index} image block {block_index} is missing \
                                 source"
                            )));
                        };
                        let Some(source_type) = source
                            .get("type")
                            .and_then(serde_json::Value::as_str)
                            .map(str::trim)
                            .filter(|value| !value.is_empty())
                        else {
                            return Err(invalid_request(format!(
                                "message {message_index} image block {block_index} is missing \
                                 source.type"
                            )));
                        };
                        if source_type != "base64" {
                            return Err(invalid_request(format!(
                                "message {message_index} image block {block_index} must use \
                                 source.type=`base64`"
                            )));
                        }
                        if source
                            .get("media_type")
                            .and_then(serde_json::Value::as_str)
                            .map(str::trim)
                            .is_none_or(|value| value.is_empty())
                        {
                            return Err(invalid_request(format!(
                                "message {message_index} image block {block_index} is missing \
                                 source.media_type"
                            )));
                        }
                        if source
                            .get("data")
                            .and_then(serde_json::Value::as_str)
                            .map(str::trim)
                            .is_none_or(|value| value.is_empty())
                        {
                            return Err(invalid_request(format!(
                                "message {message_index} image block {block_index} is missing \
                                 source.data"
                            )));
                        }
                        has_supported_content = true;
                    },
                    "document" => {
                        let _ = normalize_document_block_payload(obj, message_index, block_index)?;
                        has_supported_content = true;
                    },
                    "tool_result" => {
                        if obj
                            .get("tool_use_id")
                            .and_then(serde_json::Value::as_str)
                            .map(str::trim)
                            .is_none_or(|value| value.is_empty())
                        {
                            return Err(invalid_request(format!(
                                "message {message_index} tool_result block {block_index} is \
                                 missing tool_use_id"
                            )));
                        }
                        has_supported_content = true;
                    },
                    other => {
                        return Err(invalid_request(format!(
                            "message {message_index} content block {block_index} has unsupported \
                             type `{other}` for role `user`"
                        )));
                    },
                }
            }
            if !has_supported_content {
                return Err(invalid_request(format!(
                    "message {message_index} has no supported content blocks"
                )));
            }
            Ok(())
        },
        _ => Err(invalid_request(format!(
            "message {message_index} content must be a string or array"
        ))),
    }
}

fn validate_assistant_message_content(
    content: &serde_json::Value,
    message_index: usize,
) -> Result<(), ConversionError> {
    match content {
        serde_json::Value::String(text) => {
            if text.trim().is_empty() {
                return Err(invalid_request(format!(
                    "message {message_index} content must not be empty"
                )));
            }
            Ok(())
        },
        serde_json::Value::Array(items) => {
            if items.is_empty() {
                return Err(invalid_request(format!(
                    "message {message_index} content blocks must not be empty"
                )));
            }
            let mut has_supported_content = false;
            for (block_index, item) in items.iter().enumerate() {
                let Some(obj) = item.as_object() else {
                    return Err(invalid_request(format!(
                        "message {message_index} content block {block_index} must be an object"
                    )));
                };
                let Some(block_type) = obj
                    .get("type")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                else {
                    return Err(invalid_request(format!(
                        "message {message_index} content block {block_index} is missing type"
                    )));
                };
                match block_type {
                    "text" => {
                        if obj
                            .get("text")
                            .and_then(serde_json::Value::as_str)
                            .map(str::trim)
                            .is_some_and(|value| !value.is_empty())
                        {
                            has_supported_content = true;
                        }
                    },
                    "thinking" => {
                        if obj
                            .get("thinking")
                            .and_then(serde_json::Value::as_str)
                            .map(str::trim)
                            .is_some_and(|value| !value.is_empty())
                        {
                            has_supported_content = true;
                        }
                    },
                    "redacted_thinking" => {
                        if obj
                            .get("data")
                            .and_then(serde_json::Value::as_str)
                            .is_none_or(|value| value.trim().is_empty())
                        {
                            return Err(invalid_request(format!(
                                "message {message_index} redacted_thinking block {block_index} \
                                 must contain non-empty string data"
                            )));
                        }
                        has_supported_content = true;
                    },
                    "tool_use" => {
                        if obj
                            .get("id")
                            .and_then(serde_json::Value::as_str)
                            .map(str::trim)
                            .is_none_or(|value| value.is_empty())
                        {
                            return Err(invalid_request(format!(
                                "message {message_index} tool_use block {block_index} is missing \
                                 id"
                            )));
                        }
                        if obj
                            .get("name")
                            .and_then(serde_json::Value::as_str)
                            .map(str::trim)
                            .is_none_or(|value| value.is_empty())
                        {
                            return Err(invalid_request(format!(
                                "message {message_index} tool_use block {block_index} is missing \
                                 name"
                            )));
                        }
                        has_supported_content = true;
                    },
                    other => {
                        return Err(invalid_request(format!(
                            "message {message_index} content block {block_index} has unsupported \
                             type `{other}` for role `assistant`"
                        )));
                    },
                }
            }
            if !has_supported_content {
                return Err(invalid_request(format!(
                    "message {message_index} has no supported content blocks"
                )));
            }
            Ok(())
        },
        _ => Err(invalid_request(format!(
            "message {message_index} content must be a string or array"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::*;
    use crate::anthropic::converter::convert::convert_request;

    fn request(role: &str, content: Value) -> MessagesRequest {
        serde_json::from_value(json!({
            "model": "claude-opus-5",
            "max_tokens": 128,
            "messages": [
                {"role": "user", "content": "Check the result."},
                {"role": role, "content": content},
                {"role": "user", "content": "Continue."}
            ]
        }))
        .expect("request")
    }

    #[test]
    fn redacted_thinking_survives_validated_history_conversion() {
        let data = "opaque-encrypted-reasoning+/=";
        for companion in [None, Some(json!({"type": "text", "text": "Done."}))] {
            let mut content = vec![json!({"type": "redacted_thinking", "data": data})];
            content.extend(companion);
            let req = request("assistant", json!(content));
            validate_messages_request(&req).expect("valid redacted thinking");
            let converted = convert_request(&req).expect("validated conversion");
            let native = serde_json::to_value(converted.conversation_state).expect("native JSON");
            assert_eq!(
                native["history"][1]["assistantResponseMessage"]["reasoningContent"],
                json!({"redactedContent": data})
            );
        }
    }

    #[test]
    fn redacted_thinking_survives_tool_result_continuation() {
        let data = "opaque-tool-reasoning+/=";
        let mut req = request(
            "assistant",
            json!([
                {"type": "redacted_thinking", "data": data},
                {"type": "tool_use", "id": "call_1", "name": "lookup", "input": {"id": 1}}
            ]),
        );
        req.messages[2].content = json!([
            {"type": "tool_result", "tool_use_id": "call_1", "content": "Found."}
        ]);
        let converted = convert_request(&req).expect("tool continuation with redacted thinking");
        let native = serde_json::to_value(converted.conversation_state).expect("native JSON");
        let assistant = &native["history"][1]["assistantResponseMessage"];
        assert_eq!(assistant["reasoningContent"], json!({"redactedContent": data}));
        assert_eq!(assistant["toolUses"][0]["toolUseId"], "call_1");
        assert_eq!(
            native["currentMessage"]["userInputMessage"]["userInputMessageContext"]["toolResults"]
                [0]["toolUseId"],
            "call_1"
        );
    }

    #[test]
    fn redacted_thinking_requires_nonempty_string_data_even_with_text() {
        for data in [
            None,
            Some(Value::Null),
            Some(json!(42)),
            Some(json!([])),
            Some(json!("")),
            Some(json!(" \n")),
        ] {
            let mut block = json!({"type": "redacted_thinking"});
            if let Some(data) = data {
                block["data"] = data;
            }
            let req = request("assistant", json!([block, {"type": "text", "text": "Done."}]));
            let error = validate_messages_request(&req).expect_err("invalid data must fail");
            assert!(error
                .to_string()
                .contains("redacted_thinking block 0 must contain non-empty string data"));
        }
    }

    #[test]
    fn redacted_thinking_is_not_valid_user_content() {
        let req = request(
            "user",
            json!([
                {"type": "redacted_thinking", "data": "opaque"}
            ]),
        );
        let error = validate_messages_request(&req).expect_err("assistant-only block");
        assert!(error
            .to_string()
            .contains("unsupported type `redacted_thinking` for role `user`"));
    }
}
