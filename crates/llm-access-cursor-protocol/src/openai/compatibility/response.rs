use std::collections::BTreeMap;

use anyhow::{Result, bail};
use axum::{body::Body, http::StatusCode, response::Response};
use bytes::Bytes;
use futures_util::StreamExt;
use llm_access_support::sse::{SseDecoder, encode_sse};
use serde_json::{Value, json};

use super::{ResponsesCompatibility, ToolKind, required_string_allow_empty, tools::ToolBinding};
use crate::monitor::MonitorHandle;

const MAX_BYTES: usize = 8 * 1024 * 1024;

impl ResponsesCompatibility {
    /// Restore JSON or SSE tool output to the original client contract.
    pub async fn restore_response(
        self,
        response: Response,
        monitor: Option<MonitorHandle>,
        request_id: String,
    ) -> Response {
        if !response.status().is_success() {
            return response;
        }
        let (mut parts, body) = response.into_parts();
        if self.omitted_encrypted_parts != 0 {
            parts
                .headers
                .insert("x-llm-access-context-incomplete", "true".parse().expect("literal"));
        }
        if !self.tools.needs_restore() {
            return Response::from_parts(parts, body);
        }
        parts.headers.remove(http::header::CONTENT_LENGTH);
        let is_stream = parts
            .headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains("text/event-stream"));
        if !is_stream {
            let result = async {
                let bytes = axum::body::to_bytes(body, MAX_BYTES).await?;
                let mut value: Value = serde_json::from_slice(&bytes)?;
                self.restore_json(&mut value)?;
                Ok::<_, anyhow::Error>(serde_json::to_vec(&value)?)
            }
            .await;
            return match result {
                Ok(bytes) => Response::from_parts(parts, Body::from(bytes)),
                Err(error) => crate::anthropic::json_error(
                    StatusCode::BAD_GATEWAY,
                    "api_error",
                    format!("invalid Responses tool output: {error}"),
                ),
            };
        }
        let stream = futures_util::stream::unfold(
            (body.into_data_stream(), SseDecoder::new(MAX_BYTES), ResponseEvents::new(self), false),
            move |(mut body, mut decoder, mut events, finished)| {
                let monitor = monitor.clone();
                let request_id = request_id.clone();
                async move {
                    if finished {
                        return None;
                    }
                    loop {
                        let next = body.next().await;
                        let mut output = Vec::new();
                        let result = match next {
                            Some(Ok(bytes)) => decoder.push(&bytes).and_then(|frames| {
                                for frame in frames {
                                    if frame.data == "[DONE]" {
                                        if !events.terminal {
                                            bail!(
                                                "Responses stream ended without a terminal \
                                                 response"
                                            );
                                        }
                                        output.extend_from_slice(&encode_sse(None, "[DONE]"));
                                    } else {
                                        let value = serde_json::from_str(&frame.data)?;
                                        for event in events.event(value)? {
                                            output.extend_from_slice(&encode_sse(
                                                event["type"].as_str(),
                                                &event.to_string(),
                                            ));
                                        }
                                    }
                                }
                                Ok(Some(Bytes::from(std::mem::take(&mut output))))
                            }),
                            Some(Err(error)) => Err(error.into()),
                            None => decoder.finish().and_then(|()| {
                                if !events.terminal {
                                    bail!("Responses stream ended without a terminal response");
                                }
                                Ok(None)
                            }),
                        };
                        match result {
                            Ok(Some(bytes)) if bytes.is_empty() => continue,
                            Ok(Some(bytes)) => {
                                return Some((
                                    Ok::<_, std::io::Error>(bytes),
                                    (body, decoder, events, false),
                                ));
                            },
                            Ok(None) => return None,
                            Err(error) => {
                                let message = format!("invalid Responses tool output: {error}");
                                if let Some(monitor) = &monitor {
                                    monitor.request_failed(&request_id, Some(502), message.clone());
                                }
                                let mut failed = json!({"type":"response.failed", "response":{
                                    "id":events.response_id, "object":"response", "status":"failed",
                                    "error":{"code":"invalid_tool_output", "message":message}}});
                                events.number(&mut failed);
                                output.extend_from_slice(&encode_sse(
                                    Some("response.failed"),
                                    &failed.to_string(),
                                ));
                                let bytes = Bytes::from(output);
                                return Some((Ok(bytes), (body, decoder, events, true)));
                            },
                        }
                    }
                }
            },
        );
        Response::from_parts(parts, Body::from_stream(stream))
    }

    pub(super) fn restore_json(&self, value: &mut Value) -> Result<()> {
        // Responses echo the request's tool catalog and selection as well as
        // calls. Do not expose transport-only aliases or custom input wrappers
        // through those fields after restoring the output items.
        if value.get("tools").is_some() {
            value["tools"] = self.client_tools.clone().unwrap_or_else(|| json!([]));
        }
        if value.get("tool_choice").is_some() {
            value["tool_choice"] = self
                .client_tool_choice
                .clone()
                .unwrap_or_else(|| json!("auto"));
        }
        if let Some(output) = value.get_mut("output").and_then(Value::as_array_mut) {
            for item in output {
                self.restore_item(item, false)?;
            }
        }
        Ok(())
    }

    fn binding(&self, item: &Value) -> Option<ToolBinding> {
        (item["type"] == "function_call")
            .then(|| self.tools.bindings.get(item["name"].as_str()?).cloned())
            .flatten()
    }

    fn restore_item(&self, item: &mut Value, initial: bool) -> Result<()> {
        let Some(binding) = self.binding(item) else {
            return Ok(());
        };
        match binding.kind {
            ToolKind::Function => {
                item["name"] = json!(binding.name);
                if let Some(namespace) = binding.namespace {
                    item["namespace"] = json!(namespace);
                }
            },
            ToolKind::Custom => {
                let input = if initial {
                    String::new()
                } else {
                    custom_input(required_string_allow_empty(item, "arguments")?)?
                };
                item["type"] = json!("custom_tool_call");
                item["name"] = json!(binding.name);
                item["input"] = json!(input);
                item.as_object_mut().expect("call").remove("arguments");
                if let Some(namespace) = binding.namespace {
                    item["namespace"] = json!(namespace);
                }
            },
            ToolKind::Search => {
                let arguments = if initial {
                    json!({})
                } else {
                    let args: Value =
                        serde_json::from_str(required_string_allow_empty(item, "arguments")?)?;
                    if !args.is_object() {
                        bail!("tool_search arguments must be an object");
                    }
                    args
                };
                item["type"] = json!("tool_search_call");
                item["execution"] = json!("client");
                item["arguments"] = arguments;
                item.as_object_mut().expect("call").remove("name");
                item.as_object_mut().expect("call").remove("namespace");
            },
        }
        Ok(())
    }
}

fn custom_input(arguments: &str) -> Result<String> {
    let value: Value = serde_json::from_str(arguments)?;
    Ok(required_string_allow_empty(&value, "input")?.to_string())
}

pub(super) struct ResponseEvents {
    adapter: ResponsesCompatibility,
    items: BTreeMap<String, (ToolBinding, bool)>,
    sequence: u64,
    terminal: bool,
    response_id: Value,
}

impl ResponseEvents {
    pub(super) fn new(adapter: ResponsesCompatibility) -> Self {
        Self {
            adapter,
            items: BTreeMap::new(),
            sequence: 0,
            terminal: false,
            response_id: Value::Null,
        }
    }

    fn number(&mut self, event: &mut Value) {
        event["sequence_number"] = json!(self.sequence);
        self.sequence += 1;
    }

    pub(super) fn event(&mut self, mut event: Value) -> Result<Vec<Value>> {
        let mut output = Vec::new();
        match event["type"].as_str().unwrap_or_default() {
            "response.output_item.added" | "response.output_item.done" => {
                let initial = event["type"] == "response.output_item.added";
                if let Some(binding) = self.adapter.binding(&event["item"]) {
                    let id = super::required_string(&event["item"], "id")?.to_string();
                    let state = self.items.entry(id.clone()).or_insert((binding, false));
                    if !initial && state.0.kind == ToolKind::Custom && !state.1 {
                        output.extend(custom_events(
                            &id,
                            &event["output_index"],
                            required_string_allow_empty(&event["item"], "arguments")?,
                        )?);
                        state.1 = true;
                    }
                    self.adapter.restore_item(&mut event["item"], initial)?;
                }
                output.push(event);
            },
            "response.function_call_arguments.delta" | "response.function_call_arguments.done" => {
                let id = super::required_string(&event, "item_id")?;
                if let Some((binding, emitted)) = self.items.get_mut(id) {
                    match binding.kind {
                        ToolKind::Function => output.push(event),
                        ToolKind::Custom
                            if event["type"] == "response.function_call_arguments.done"
                                && !*emitted =>
                        {
                            output.extend(custom_events(
                                id,
                                &event["output_index"],
                                required_string_allow_empty(&event, "arguments")?,
                            )?);
                            *emitted = true;
                        },
                        _ => {},
                    }
                } else {
                    bail!("function arguments received before output_item.added");
                }
            },
            _ => {
                if let Some(response) = event.get_mut("response") {
                    if let Some(id) = response.get("id") {
                        self.response_id = id.clone();
                    }
                    self.adapter.restore_json(response)?;
                }
                if matches!(
                    event["type"].as_str(),
                    Some("response.completed" | "response.failed" | "response.incomplete")
                ) {
                    self.terminal = true;
                }
                output.push(event);
            },
        }
        for event in &mut output {
            self.number(event);
        }
        Ok(output)
    }
}

fn custom_events(id: &str, output_index: &Value, arguments: &str) -> Result<Vec<Value>> {
    let input = custom_input(arguments)?;
    Ok(vec![
        json!({"type":"response.custom_tool_call_input.delta", "item_id":id, "output_index":output_index, "delta":input}),
        json!({"type":"response.custom_tool_call_input.done", "item_id":id, "output_index":output_index, "input":input}),
    ])
}
