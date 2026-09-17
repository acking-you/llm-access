use std::collections::BTreeMap;

use anyhow::{Result, bail};
use axum::{body::Body, http::StatusCode, response::Response};
use bytes::Bytes;
use futures_util::StreamExt;
use llm_access_support::sse::{SseDecoder, encode_sse};
use serde_json::{Value, json};

use super::{
    ResponsesCompatibility, ToolKind,
    recovery::{CustomToolRecovery, add_response_usage},
    required_string_allow_empty,
    tools::ToolBinding,
};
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
        self.restore_response_with_recovery(response, monitor, request_id, None)
            .await
    }

    pub(crate) async fn restore_response_with_recovery(
        self,
        response: Response,
        monitor: Option<MonitorHandle>,
        request_id: String,
        recovery: Option<Box<dyn CustomToolRecovery>>,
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
        if !self.compaction && !self.tools.needs_restore() {
            return Response::from_parts(parts, body);
        }
        parts.headers.remove(http::header::CONTENT_LENGTH);
        let is_stream = parts
            .headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains("text/event-stream"));
        if !is_stream {
            let mut events = ResponseEvents::new(self);
            events.recovery = recovery;
            let result = async {
                let bytes = axum::body::to_bytes(body, MAX_BYTES).await?;
                let mut value: Value = serde_json::from_slice(&bytes)?;
                events.repair_response(&mut value).await?;
                events.adapter.restore_json(&mut value)?;
                Ok::<_, anyhow::Error>(serde_json::to_vec(&value)?)
            }
            .await;
            return match result {
                Ok(bytes) => Response::from_parts(parts, Body::from(bytes)),
                Err(error) => crate::anthropic::json_error(
                    StatusCode::BAD_GATEWAY,
                    "api_error",
                    format!(
                        "invalid Responses {} output: {error}",
                        if events.adapter.compaction { "compaction" } else { "tool" }
                    ),
                ),
            };
        }
        let keep_alive = recovery.is_some();
        let mut events = ResponseEvents::new(self);
        events.recovery = recovery;
        let stream = futures_util::stream::unfold(
            (body.into_data_stream(), SseDecoder::new(MAX_BYTES), events, false),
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
                            Some(Ok(bytes)) => {
                                async {
                                    let frames = decoder.push(&bytes)?;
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
                                            for event in events.process_event(value).await? {
                                                output.extend_from_slice(&encode_sse(
                                                    event["type"].as_str(),
                                                    &event.to_string(),
                                                ));
                                            }
                                        }
                                    }
                                    Ok(Some(Bytes::from(std::mem::take(&mut output))))
                                }
                                .await
                            },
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
                                let message = format!(
                                    "invalid Responses {} output: {error}",
                                    if events.adapter.compaction { "compaction" } else { "tool" }
                                );
                                if let Some(monitor) = &monitor {
                                    monitor.request_failed(&request_id, Some(502), message.clone());
                                }
                                let mut failed = json!({"type":"response.failed", "response":{
                                    "id":events.response_id, "object":"response", "status":"failed",
                                    "error":{"code":if events.adapter.compaction { "compaction_failed" } else { "invalid_tool_output" }, "message":message}}});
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
        let body = Body::from_stream(stream);
        Response::from_parts(parts, if keep_alive { with_keepalive(body) } else { body })
    }

    pub(super) fn restore_json(&self, value: &mut Value) -> Result<()> {
        if self.compaction {
            return super::compaction::restore_json(value);
        }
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

/// Polling a keepalive never drops the in-flight restoration future. Dropping
/// the downstream body still cancels that future and its correction request.
fn with_keepalive(body: Body) -> Body {
    let period = std::time::Duration::from_secs(10);
    let timer = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    Body::from_stream(futures_util::stream::unfold(
        (body.into_data_stream(), timer),
        |(mut body, mut timer)| async move {
            tokio::select! {
                next = body.next() => next.map(|next| (next, (body, timer))),
                _ = timer.tick() => Some((Ok(Bytes::from_static(b": keepalive\n\n")), (body, timer))),
            }
        },
    ))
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
    recovery: Option<Box<dyn CustomToolRecovery>>,
    pending_custom: BTreeMap<String, Value>,
    custom_calls: BTreeMap<String, Value>,
    custom_arguments: BTreeMap<String, String>,
    repaired_arguments: BTreeMap<String, String>,
    visible_messages: Vec<Value>,
}

impl ResponseEvents {
    pub(super) fn new(adapter: ResponsesCompatibility) -> Self {
        Self {
            adapter,
            items: BTreeMap::new(),
            sequence: 0,
            terminal: false,
            response_id: Value::Null,
            recovery: None,
            pending_custom: BTreeMap::new(),
            custom_calls: BTreeMap::new(),
            custom_arguments: BTreeMap::new(),
            repaired_arguments: BTreeMap::new(),
            visible_messages: Vec::new(),
        }
    }

    fn number(&mut self, event: &mut Value) {
        event["sequence_number"] = json!(self.sequence);
        self.sequence += 1;
    }

    async fn repair_call(&mut self, call: &mut Value) -> Result<()> {
        if !self
            .adapter
            .binding(call)
            .is_some_and(|binding| binding.kind == ToolKind::Custom)
        {
            return Ok(());
        }
        let id = call["id"]
            .as_str()
            .or_else(|| call["call_id"].as_str())
            .map(str::to_string);
        if let Some(arguments) = id.as_ref().and_then(|id| self.repaired_arguments.get(id)) {
            call["arguments"] = json!(arguments);
            return Ok(());
        }
        // The terminal full arguments are authoritative. Only use the deltas
        // when a provider omits the complete field entirely.
        if call.get("arguments").is_none()
            && let Some(arguments) = id.as_ref().and_then(|id| self.custom_arguments.get(id))
        {
            call["arguments"] = json!(arguments);
        }
        loop {
            let result = required_string_allow_empty(call, "arguments").and_then(custom_input);
            let Err(error) = result else {
                if let Some(id) = id {
                    self.repaired_arguments.insert(
                        id,
                        call["arguments"]
                            .as_str()
                            .expect("validated arguments")
                            .to_string(),
                    );
                }
                return Ok(());
            };
            let Some(recovery) = &mut self.recovery else {
                return Err(error);
            };
            let arguments = recovery
                .regenerate(call, &self.visible_messages, &error.to_string())
                .await?;
            call["arguments"] = json!(&arguments);
        }
    }

    async fn repair_response(&mut self, response: &mut Value) -> Result<()> {
        if let Some(output) = response.get_mut("output").and_then(Value::as_array_mut) {
            for item in output {
                self.repair_call(item).await?;
                if item["type"] == "message" && !self.visible_messages.contains(item) {
                    self.visible_messages.push(item.clone());
                }
            }
        }
        if let Some(recovery) = &self.recovery {
            for usage in recovery.usage() {
                add_response_usage(&mut response["usage"], usage);
            }
        }
        Ok(())
    }

    async fn process_event(&mut self, mut event: Value) -> Result<Vec<Value>> {
        if self.adapter.compaction {
            let mut output = self.transform_event(event)?;
            for event in &mut output {
                self.number(event);
            }
            return Ok(output);
        }
        let kind = event["type"].as_str().unwrap_or_default().to_string();
        if kind == "response.output_item.added"
            && self
                .adapter
                .binding(&event["item"])
                .is_some_and(|binding| binding.kind == ToolKind::Custom)
        {
            let id = super::required_string(&event["item"], "id")?.to_string();
            self.custom_calls.insert(id.clone(), event["item"].clone());
            let mut output = self.transform_event(event)?;
            // Even the initial empty custom item stays internal until its
            // complete input is valid. No client can execute a rejected call.
            self.pending_custom.insert(id, output.remove(0));
            return Ok(Vec::new());
        }
        if kind == "response.function_call_arguments.delta" {
            let id = event["item_id"].as_str().unwrap_or_default();
            if self.custom_calls.contains_key(id) {
                let delta = required_string_allow_empty(&event, "delta")?;
                let arguments = self.custom_arguments.entry(id.to_string()).or_default();
                if arguments.len().saturating_add(delta.len()) > MAX_BYTES {
                    bail!("custom-tool arguments exceed size limit");
                }
                arguments.push_str(delta);
            }
        }
        let mut ready_id = None;
        if kind == "response.function_call_arguments.done" {
            let id = event["item_id"].as_str().unwrap_or_default().to_string();
            if let Some(mut call) = self.custom_calls.get(&id).cloned() {
                call.as_object_mut().expect("call").remove("arguments");
                if let Some(arguments) = event.get("arguments") {
                    call["arguments"] = arguments.clone();
                }
                self.repair_call(&mut call).await?;
                event["arguments"] = call["arguments"].clone();
                ready_id = Some(id);
            }
        } else if kind == "response.output_item.done" {
            self.repair_call(&mut event["item"]).await?;
            if event["item"]["type"] == "message" {
                self.visible_messages.push(event["item"].clone());
            }
            ready_id = event["item"]["id"].as_str().map(str::to_string);
        }
        if let Some(response) = event.get_mut("response") {
            self.repair_response(response).await?;
        }
        let mut output = Vec::new();
        if let Some(added) = ready_id.and_then(|id| self.pending_custom.remove(&id)) {
            output.push(added);
        }
        output.extend(self.transform_event(event)?);
        for event in &mut output {
            self.number(event);
        }
        Ok(output)
    }

    #[cfg(test)]
    pub(super) fn event(&mut self, event: Value) -> Result<Vec<Value>> {
        let mut output = self.transform_event(event)?;
        for event in &mut output {
            self.number(event);
        }
        Ok(output)
    }

    fn transform_event(&mut self, mut event: Value) -> Result<Vec<Value>> {
        if self.adapter.compaction {
            if let Some(id) = event.pointer("/response/id") {
                self.response_id = id.clone();
            }
            let terminal = matches!(
                event["type"].as_str(),
                Some("response.completed" | "response.failed" | "response.incomplete")
            );
            let output = super::compaction::restore_event(event)?;
            self.terminal |= terminal;
            return Ok(output);
        }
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
