//! Kiro Runtime MCP operation contracts.

use serde::{Deserialize, Serialize};

use crate::parser::{
    error::{ParseError, ParseResult},
    frame::Frame,
};

pub const MCP_INVOKE_PATH: &str = "/mcp";
pub const MCP_STREAM_PATH: &str = "/mcp/stream";

/// JSON body for Kiro Runtime's streaming MCP operation. `profileArn` is an
/// HTTP header in the Smithy contract and therefore intentionally absent here.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct InvokeMcpStreamRequest {
    pub id: serde_json::Value,
    pub jsonrpc: String,
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct McpStreamMessage {
    pub jsonrpc: String,
    #[serde(default)]
    pub method: Option<String>,
    #[serde(default)]
    pub params: Option<serde_json::Value>,
    #[serde(default)]
    pub id: Option<serde_json::Value>,
    #[serde(default)]
    pub result: Option<serde_json::Value>,
    #[serde(default)]
    pub error: Option<McpStreamError>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct McpStreamError {
    #[serde(default)]
    pub code: Option<i64>,
    pub message: String,
    #[serde(default)]
    pub data: Option<serde_json::Value>,
}

/// One decoded item from the `InvokeMCPStream` AWS event stream.
#[derive(Debug, Clone, PartialEq)]
pub enum McpStreamEvent {
    Message(McpStreamMessage),
    Error { code: String, message: String },
    Exception { exception_type: String, message: String },
    Unknown { event_type: String },
}

impl McpStreamEvent {
    pub fn from_frame(frame: Frame) -> ParseResult<Self> {
        match frame.message_type().unwrap_or("event") {
            "event" if frame.event_type() == Some("message") => {
                Ok(Self::Message(frame.payload_as_json()?))
            },
            "event" => Ok(Self::Unknown {
                event_type: frame.event_type().unwrap_or("unknown").to_string(),
            }),
            "error" => Ok(Self::Error {
                code: frame
                    .headers
                    .error_code()
                    .unwrap_or("UnknownError")
                    .to_string(),
                message: frame.payload_as_str(),
            }),
            "exception" => Ok(Self::Exception {
                exception_type: frame
                    .headers
                    .exception_type()
                    .unwrap_or("UnknownException")
                    .to_string(),
                message: frame.payload_as_str(),
            }),
            other => Err(ParseError::InvalidMessageType(other.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{InvokeMcpStreamRequest, McpStreamEvent, MCP_STREAM_PATH};
    use crate::parser::{
        frame::Frame,
        header::{HeaderValue, Headers},
    };

    #[test]
    fn stream_request_matches_runtime_http_body_contract() {
        assert_eq!(MCP_STREAM_PATH, "/mcp/stream");
        let request = InvokeMcpStreamRequest {
            id: serde_json::json!("request-1"),
            jsonrpc: "2.0".to_string(),
            method: "tools/call".to_string(),
            params: Some(serde_json::json!({"name":"web_search"})),
        };
        let value = serde_json::to_value(request).expect("stream request should serialize");
        assert_eq!(value["jsonrpc"], "2.0");
        assert_eq!(value["method"], "tools/call");
        assert!(value.get("profileArn").is_none());
    }

    #[test]
    fn message_event_decodes_json_rpc_payload() {
        let mut headers = Headers::new();
        headers.insert(":message-type".to_string(), HeaderValue::String("event".to_string()));
        headers.insert(":event-type".to_string(), HeaderValue::String("message".to_string()));
        let frame = Frame {
            headers,
            payload: br#"{"jsonrpc":"2.0","id":"request-1","result":{"ok":true}}"#.to_vec(),
        };

        let McpStreamEvent::Message(message) =
            McpStreamEvent::from_frame(frame).expect("MCP message should parse")
        else {
            panic!("expected MCP message event");
        };
        assert_eq!(message.id, Some(serde_json::json!("request-1")));
        assert_eq!(message.result, Some(serde_json::json!({"ok":true})));
    }
}
