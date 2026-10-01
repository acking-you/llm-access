use std::{collections::HashMap, fmt};

use serde_json::Value;

use super::stream::SseDecoder;

const MAX_TOOL_ARGUMENT_BYTES: usize = 1024 * 1024;
const MAX_INCOMPLETE_TOOL_CALLS: usize = 128;

/// Details carried by a terminal error event from the Grok Responses stream.
///
/// Keeping this as a typed error lets the live translator preserve the
/// upstream error code/message while still using `anyhow` for parser and
/// ordering failures elsewhere in the reducer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamStreamError {
    pub code: String,
    pub message: String,
}

impl fmt::Display for UpstreamStreamError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for UpstreamStreamError {}

/// Extract the stable error fields from either a Responses `response.failed`
/// event or an API `error` event. Grok has emitted both shapes in practice.
pub fn upstream_error_details(value: &Value) -> UpstreamStreamError {
    let error = value
        .pointer("/response/error")
        .or_else(|| value.pointer("/error"))
        .or(Some(value));
    let code = error
        .and_then(|error| {
            error
                .get("code")
                .or_else(|| error.get("type"))
                .and_then(Value::as_str)
        })
        .filter(|code| !code.trim().is_empty())
        .unwrap_or("server_error")
        .to_owned();
    let message = error
        .and_then(|error| {
            error
                .as_str()
                .or_else(|| error.get("message").and_then(Value::as_str))
        })
        .filter(|message| !message.trim().is_empty())
        .unwrap_or("Upstream error")
        .to_owned();
    UpstreamStreamError {
        code,
        message,
    }
}

#[derive(Debug, Clone)]
pub enum ReducerEvent {
    ThinkingStart(usize),
    ThinkingDelta(usize, String),
    ThinkingSignature(usize, String),
    ThinkingStop(usize),
    TextStart(usize),
    TextDelta(usize, String),
    TextStop(usize),
    CompactionStart(usize),
    CompactionDelta(usize, String),
    CompactionStop(usize),
    ToolStart(usize, String, String),
    ToolDelta(usize, String),
    ToolStop(usize),
    HostedSearchStart {
        index: usize,
        id: String,
    },
    HostedSearchInput {
        index: usize,
        query: String,
    },
    HostedSearchResult {
        index: usize,
        id: String,
        content: Value,
    },
    Citation(usize, Value),
    Finish {
        stop_reason: String,
        input_tokens: u64,
        cache_read_tokens: u64,
        output_tokens: u64,
        web_search_requests: u64,
        x_search_requests: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HostedSearchKind {
    Web,
    X,
}

#[derive(Debug)]
struct HostedSearchState {
    kind: HostedSearchKind,
    index: Option<usize>,
    input: String,
    input_closed: bool,
}

#[derive(Default)]
pub struct Reducer {
    next_index: usize,
    active: Option<(String, usize)>,
    calls: HashMap<String, (usize, String)>,
    item_calls: HashMap<String, String>,
    tool_args: HashMap<String, String>,
    completed_arguments: HashMap<String, bool>,
    hosted_calls: HashMap<String, HostedSearchState>,
    web_search_requests: u64,
    x_search_requests: u64,
    saw_tool: bool,
    completed: bool,
}

impl Reducer {
    pub fn push(&mut self, value: Value) -> anyhow::Result<Vec<ReducerEvent>> {
        if self.completed {
            anyhow::bail!("event after terminal completion");
        }
        let typ = value
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow::anyhow!("event lacks type"))?;
        match typ {
            "response.created" | "response.in_progress" => Ok(vec![]),
            "response.reasoning_summary_part.added"
            | "response.reasoning_summary_part.done"
            | "response.content_part.added" => Ok(vec![]),
            "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => self
                .delta(
                    "thinking",
                    value
                        .get("delta")
                        .and_then(Value::as_str)
                        .ok_or_else(|| anyhow::anyhow!("reasoning delta is invalid"))?,
                ),
            "response.compaction.delta" | "response.compaction_text.delta" => self.delta(
                "compaction",
                value
                    .get("delta")
                    .or_else(|| value.get("content"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("compaction delta is invalid"))?,
            ),
            "response.compaction.done" | "response.compaction_text.done" => {
                self.close_kind("compaction")
            },
            "response.custom_tool_call_input.delta" => {
                let id = value
                    .get("item_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("custom tool delta lacks item id"))?;
                let delta = value
                    .get("delta")
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("custom tool delta is invalid"))?;
                let Some(state) = self.hosted_calls.get_mut(id) else {
                    return Ok(vec![]);
                };
                if state.kind != HostedSearchKind::X {
                    anyhow::bail!("custom tool delta targets a non-X hosted call");
                }
                if state.input.len().saturating_add(delta.len()) > MAX_TOOL_ARGUMENT_BYTES {
                    anyhow::bail!("custom tool input exceeds the size limit");
                }
                state.input.push_str(delta);
                Ok(vec![])
            },
            "response.custom_tool_call_input.done" => {
                let id = value
                    .get("item_id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| anyhow::anyhow!("custom tool completion lacks item id"))?;
                if !self.hosted_calls.contains_key(id) {
                    return Ok(vec![]);
                }
                self.reconcile_hosted_input(id, value.get("input").and_then(Value::as_str))?;
                let query = self.hosted_query(id)?;
                let mut out = self.start_hosted_search(id, HostedSearchKind::X)?;
                out.extend(self.close_hosted_search_input(id, &query)?);
                Ok(out)
            },
            "response.web_search_call.in_progress"
            | "response.web_search_call.searching"
            | "response.web_search_call.completed" => {
                let id = value
                    .get("item_id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| anyhow::anyhow!("web search lifecycle event lacks item id"))?;
                self.start_hosted_search(id, HostedSearchKind::Web)
            },
            "response.output_text.annotation.added" => {
                let Some((kind, index)) = self.active.as_ref() else {
                    return Ok(vec![]);
                };
                let Some(annotation) = value.get("annotation") else {
                    return Ok(vec![]);
                };
                if kind == "text"
                    && annotation.get("type").and_then(Value::as_str) == Some("url_citation")
                {
                    Ok(vec![ReducerEvent::Citation(*index, annotation.clone())])
                } else {
                    Ok(vec![])
                }
            },
            "response.output_text.delta" => self.delta(
                "text",
                value
                    .get("delta")
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("text delta is invalid"))?,
            ),
            "response.output_item.added" => {
                let item = value
                    .get("item")
                    .and_then(Value::as_object)
                    .ok_or_else(|| anyhow::anyhow!("output item is invalid"))?;
                if item.get("type").and_then(Value::as_str) == Some("compaction") {
                    let mut out = self.close_open_hosted_search_inputs(None)?;
                    out.extend(self.close_active()?);
                    let index = self.next_index;
                    self.next_index += 1;
                    self.active = Some(("compaction".into(), index));
                    out.push(ReducerEvent::CompactionStart(index));
                    if let Some(content) = item.get("content").and_then(Value::as_str) {
                        if !content.is_empty() {
                            out.push(ReducerEvent::CompactionDelta(index, content.into()));
                        }
                    }
                    Ok(out)
                } else if item.get("type").and_then(Value::as_str) == Some("custom_tool_call") {
                    let id = item
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|id| !id.is_empty())
                        .ok_or_else(|| anyhow::anyhow!("custom tool call id is invalid"))?;
                    let name = item
                        .get("name")
                        .and_then(Value::as_str)
                        .filter(|name| !name.is_empty())
                        .unwrap_or("x_search");
                    if !name.starts_with("x_") {
                        return Ok(vec![]);
                    }
                    self.register_hosted_search(id, HostedSearchKind::X)?;
                    self.reconcile_hosted_input(id, item.get("input").and_then(Value::as_str))?;
                    Ok(vec![])
                } else if item.get("type").and_then(Value::as_str) == Some("web_search_call") {
                    let id = item
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|id| !id.is_empty())
                        .ok_or_else(|| anyhow::anyhow!("web search call id is invalid"))?;
                    self.register_hosted_search(id, HostedSearchKind::Web)?;
                    Ok(vec![])
                } else if item.get("type").and_then(Value::as_str) == Some("function_call") {
                    let id = item
                        .get("call_id")
                        .and_then(Value::as_str)
                        .filter(|v| !v.is_empty())
                        .ok_or_else(|| anyhow::anyhow!("function call id is invalid"))?;
                    let name = item
                        .get("name")
                        .and_then(Value::as_str)
                        .filter(|v| !v.is_empty())
                        .ok_or_else(|| anyhow::anyhow!("function call name is invalid"))?;
                    if self.calls.contains_key(id) {
                        anyhow::bail!("duplicate function call id");
                    }
                    if self.calls.len() >= MAX_INCOMPLETE_TOOL_CALLS {
                        anyhow::bail!("too many incomplete function calls");
                    }
                    let mut out = self.close_open_hosted_search_inputs(None)?;
                    out.extend(self.close_active()?);
                    let index = self.next_index;
                    self.next_index += 1;
                    self.calls.insert(id.into(), (index, name.into()));
                    if let Some(item_id) = item.get("id").and_then(Value::as_str) {
                        self.item_calls.insert(item_id.into(), id.into());
                    }
                    let arguments = item.get("arguments").and_then(Value::as_str).unwrap_or("");
                    if arguments.len() > MAX_TOOL_ARGUMENT_BYTES {
                        anyhow::bail!("function arguments exceed the size limit");
                    }
                    self.tool_args.insert(id.into(), arguments.to_owned());
                    self.completed_arguments.insert(id.into(), false);
                    self.saw_tool = true;
                    out.push(ReducerEvent::ToolStart(index, id.into(), name.into()));
                    if !arguments.is_empty() {
                        out.push(ReducerEvent::ToolDelta(index, arguments.into()));
                    }
                    Ok(out)
                } else {
                    Ok(vec![])
                }
            },
            "response.function_call_arguments.delta" => {
                let id = value
                    .get("call_id")
                    .and_then(Value::as_str)
                    .or_else(|| {
                        value
                            .get("item_id")
                            .and_then(Value::as_str)
                            .and_then(|item_id| self.item_calls.get(item_id).map(String::as_str))
                    })
                    .ok_or_else(|| anyhow::anyhow!("function delta lacks call id"))?;
                let delta = value
                    .get("delta")
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("function delta is invalid"))?;
                let (index, _) = self
                    .calls
                    .get(id)
                    .ok_or_else(|| anyhow::anyhow!("function delta is out of order"))?
                    .clone();
                let args = self
                    .tool_args
                    .get_mut(id)
                    .ok_or_else(|| anyhow::anyhow!("function delta is out of order"))?;
                if args.len().saturating_add(delta.len()) > MAX_TOOL_ARGUMENT_BYTES {
                    anyhow::bail!("function arguments exceed the size limit");
                }
                args.push_str(delta);
                Ok(vec![ReducerEvent::ToolDelta(index, delta.into())])
            },
            "response.function_call_arguments.done" => {
                let id = value
                    .get("call_id")
                    .and_then(Value::as_str)
                    .or_else(|| {
                        value
                            .get("item_id")
                            .and_then(Value::as_str)
                            .and_then(|item_id| self.item_calls.get(item_id).map(String::as_str))
                    })
                    .ok_or_else(|| anyhow::anyhow!("function completion lacks call id"))?;
                let id = id.to_owned();
                let output = self.reconcile_function_arguments(
                    &id,
                    value.get("arguments").and_then(Value::as_str),
                )?;
                self.completed_arguments.insert(id, true);
                Ok(output)
            },
            "response.output_text.done" => self.close_kind("text"),
            // The native item (including encrypted replay content) arrives
            // at output_item.done; keep this block open for its signature.
            "response.reasoning_summary_text.done" | "response.reasoning_text.done" => Ok(vec![]),
            "response.content_part.done" => Ok(vec![]),
            "response.output_item.done" => {
                let item = value
                    .get("item")
                    .and_then(Value::as_object)
                    .ok_or_else(|| anyhow::anyhow!("completed output item is invalid"))?;
                match item.get("type").and_then(Value::as_str) {
                    Some("reasoning") => {
                        let mut out = Vec::new();
                        if item
                            .get("id")
                            .and_then(Value::as_str)
                            .is_some_and(|id| !id.is_empty())
                        {
                            let index = if let Some((kind, index)) = &self.active
                                && kind == "thinking"
                            {
                                *index
                            } else {
                                out.extend(self.close_active()?);
                                let index = self.next_index;
                                self.next_index += 1;
                                self.active = Some(("thinking".into(), index));
                                out.push(ReducerEvent::ThinkingStart(index));
                                index
                            };
                            let signature = super::reasoning::encode(&Value::Object(item.clone()))?;
                            out.push(ReducerEvent::ThinkingSignature(index, signature));
                        }
                        out.extend(self.close_kind("thinking")?);
                        Ok(out)
                    },
                    Some("compaction") => self.close_kind("compaction"),
                    Some("web_search_call") => {
                        let id = item
                            .get("id")
                            .and_then(Value::as_str)
                            .filter(|id| !id.is_empty())
                            .ok_or_else(|| anyhow::anyhow!("completed web search lacks id"))?;
                        let query = web_search_query(item);
                        let result = hosted_search_result(item);
                        self.complete_hosted_search(id, HostedSearchKind::Web, &query, result)
                    },
                    Some("custom_tool_call") => {
                        let id = item
                            .get("id")
                            .and_then(Value::as_str)
                            .filter(|id| !id.is_empty())
                            .ok_or_else(|| anyhow::anyhow!("completed custom tool lacks id"))?;
                        let name = item
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("x_search");
                        if !name.starts_with("x_") && !self.hosted_calls.contains_key(id) {
                            return Ok(vec![]);
                        }
                        self.register_hosted_search(id, HostedSearchKind::X)?;
                        self.reconcile_hosted_input(id, item.get("input").and_then(Value::as_str))?;
                        let query = self.hosted_query(id)?;
                        let result = hosted_search_result(item);
                        self.complete_hosted_search(id, HostedSearchKind::X, &query, result)
                    },
                    Some("function_call") => {
                        let id = item.get("call_id").and_then(Value::as_str).ok_or_else(|| {
                            anyhow::anyhow!("completed function call lacks call id")
                        })?;
                        let mut out = self.reconcile_function_arguments(
                            id,
                            item.get("arguments").and_then(Value::as_str),
                        )?;
                        let (index, _) = self
                            .calls
                            .remove(id)
                            .ok_or_else(|| anyhow::anyhow!("completed function call is unknown"))?;
                        let args = self.tool_args.remove(id).unwrap_or_default();
                        self.completed_arguments.remove(id);
                        self.item_calls.retain(|_, call_id| call_id != id);
                        serde_json::from_str::<Value>(&args)
                            .map_err(|_| anyhow::anyhow!("function arguments are incomplete"))?;
                        out.push(ReducerEvent::ToolStop(index));
                        Ok(out)
                    },
                    _ => Ok(vec![]),
                }
            },
            "response.completed" | "response.incomplete" => {
                if !self.calls.is_empty() {
                    anyhow::bail!("function call is incomplete");
                }
                let mut out = self.close_open_hosted_search_inputs(None)?;
                out.extend(self.close_active()?);
                if !self.saw_tool {
                    out.extend(self.close_pending_hosted_searches()?);
                }
                let response = value.get("response").unwrap_or(&value);
                let usage = response.get("usage").unwrap_or(&Value::Null);
                let input_total = usage
                    .get("input_tokens")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let output = usage
                    .get("output_tokens")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let cache_read = usage
                    .pointer("/input_tokens_details/cached_tokens")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                // OpenAI Responses reports cached tokens as part of input_tokens,
                // while Anthropic exposes uncached and cached input separately.
                let input = input_total.saturating_sub(cache_read);
                let stop = if typ == "response.incomplete" {
                    match response
                        .pointer("/incomplete_details/reason")
                        .and_then(Value::as_str)
                    {
                        Some("max_output_tokens" | "max_tokens") => "max_tokens",
                        _ => anyhow::bail!(
                            "Grok response is incomplete without a supported completion reason"
                        ),
                    }
                } else if self.saw_tool {
                    "tool_use"
                } else {
                    "end_turn"
                };
                self.completed = true;
                out.push(ReducerEvent::Finish {
                    stop_reason: stop.into(),
                    input_tokens: input,
                    cache_read_tokens: cache_read,
                    output_tokens: output,
                    web_search_requests: self.web_search_requests,
                    x_search_requests: self.x_search_requests,
                });
                Ok(out)
            },
            "error" | "response.failed" => Err(anyhow::Error::new(upstream_error_details(&value))),
            _ => Ok(vec![]),
        }
    }

    fn reconcile_function_arguments(
        &mut self,
        id: &str,
        complete: Option<&str>,
    ) -> anyhow::Result<Vec<ReducerEvent>> {
        let accumulated = self
            .tool_args
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("function completion is out of order"))?;
        let Some(complete) = complete else {
            return Ok(vec![]);
        };
        if complete.len() > MAX_TOOL_ARGUMENT_BYTES {
            anyhow::bail!("function arguments exceed the size limit");
        }
        let suffix = complete
            .strip_prefix(accumulated.as_str())
            .ok_or_else(|| anyhow::anyhow!("function completion arguments disagree with deltas"))?;
        let output = if suffix.is_empty() {
            vec![]
        } else {
            let index = self
                .calls
                .get(id)
                .ok_or_else(|| anyhow::anyhow!("function completion is out of order"))?
                .0;
            vec![ReducerEvent::ToolDelta(index, suffix.to_owned())]
        };
        accumulated.clear();
        accumulated.push_str(complete);
        Ok(output)
    }

    fn register_hosted_search(&mut self, id: &str, kind: HostedSearchKind) -> anyhow::Result<()> {
        if let Some(existing) = self.hosted_calls.get(id) {
            if existing.kind != kind {
                anyhow::bail!("hosted search id changed kind");
            }
            return Ok(());
        }
        if self.hosted_calls.len() >= MAX_INCOMPLETE_TOOL_CALLS {
            anyhow::bail!("too many incomplete hosted searches");
        }
        self.hosted_calls.insert(id.to_string(), HostedSearchState {
            kind,
            index: None,
            input: String::new(),
            input_closed: false,
        });
        Ok(())
    }

    fn reconcile_hosted_input(&mut self, id: &str, complete: Option<&str>) -> anyhow::Result<()> {
        let Some(complete) = complete.filter(|input| !input.is_empty()) else {
            return Ok(());
        };
        let state = self
            .hosted_calls
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("hosted search input is out of order"))?;
        if complete.len() > MAX_TOOL_ARGUMENT_BYTES {
            anyhow::bail!("custom tool input exceeds the size limit");
        }
        if state.input.is_empty() {
            state.input.push_str(complete);
        } else if state.input != complete {
            anyhow::bail!("custom tool input completion disagrees with deltas");
        }
        Ok(())
    }

    fn hosted_query(&self, id: &str) -> anyhow::Result<String> {
        let state = self
            .hosted_calls
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("hosted search is unknown"))?;
        Ok(serde_json::from_str::<Value>(&state.input)
            .ok()
            .and_then(|input| {
                input
                    .get("query")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .unwrap_or_default())
    }

    fn start_hosted_search(
        &mut self,
        id: &str,
        kind: HostedSearchKind,
    ) -> anyhow::Result<Vec<ReducerEvent>> {
        self.register_hosted_search(id, kind)?;
        if self
            .hosted_calls
            .get(id)
            .is_some_and(|state| state.index.is_some())
        {
            return Ok(vec![]);
        }
        let mut out = self.close_open_hosted_search_inputs(Some(id))?;
        out.extend(self.close_active()?);
        let index = self.next_index;
        self.next_index += 1;
        self.hosted_calls.get_mut(id).unwrap().index = Some(index);
        match kind {
            HostedSearchKind::Web => {
                self.web_search_requests = self.web_search_requests.saturating_add(1)
            },
            HostedSearchKind::X => {
                self.x_search_requests = self.x_search_requests.saturating_add(1)
            },
        }
        out.push(ReducerEvent::HostedSearchStart {
            index,
            id: hosted_tool_use_id(id),
        });
        Ok(out)
    }

    fn close_hosted_search_input(
        &mut self,
        id: &str,
        query: &str,
    ) -> anyhow::Result<Vec<ReducerEvent>> {
        let state = self
            .hosted_calls
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("hosted search is unknown"))?;
        if state.input_closed {
            return Ok(vec![]);
        }
        let index = state
            .index
            .ok_or_else(|| anyhow::anyhow!("hosted search input precedes its start"))?;
        state.input_closed = true;
        Ok(vec![ReducerEvent::HostedSearchInput {
            index,
            query: query.to_string(),
        }])
    }

    fn complete_hosted_search(
        &mut self,
        id: &str,
        kind: HostedSearchKind,
        query: &str,
        content: Value,
    ) -> anyhow::Result<Vec<ReducerEvent>> {
        let mut out = self.start_hosted_search(id, kind)?;
        out.extend(self.close_hosted_search_input(id, query)?);
        let result_index = self.next_index;
        self.next_index += 1;
        self.hosted_calls.remove(id);
        out.push(ReducerEvent::HostedSearchResult {
            index: result_index,
            id: hosted_tool_use_id(id),
            content,
        });
        Ok(out)
    }

    fn close_pending_hosted_searches(&mut self) -> anyhow::Result<Vec<ReducerEvent>> {
        let mut ids = self.hosted_calls.keys().cloned().collect::<Vec<_>>();
        ids.sort_by(|left, right| {
            let left_index = self
                .hosted_calls
                .get(left)
                .and_then(|state| state.index)
                .unwrap_or(usize::MAX);
            let right_index = self
                .hosted_calls
                .get(right)
                .and_then(|state| state.index)
                .unwrap_or(usize::MAX);
            left_index.cmp(&right_index).then_with(|| left.cmp(right))
        });
        let mut out = Vec::new();
        for id in ids {
            let kind = self.hosted_calls.get(&id).unwrap().kind;
            let query = self.hosted_query(&id)?;
            out.extend(self.complete_hosted_search(
                &id,
                kind,
                &query,
                hosted_search_unavailable_result(),
            )?);
        }
        Ok(out)
    }

    fn close_open_hosted_search_inputs(
        &mut self,
        except_id: Option<&str>,
    ) -> anyhow::Result<Vec<ReducerEvent>> {
        let mut ids = self
            .hosted_calls
            .iter()
            .filter(|(id, state)| {
                Some(id.as_str()) != except_id && state.index.is_some() && !state.input_closed
            })
            .map(|(id, state)| (state.index.unwrap(), id.clone()))
            .collect::<Vec<_>>();
        ids.sort_by_key(|(index, _)| *index);
        let mut out = Vec::new();
        for (_, id) in ids {
            let query = self.hosted_query(&id)?;
            out.extend(self.close_hosted_search_input(&id, &query)?);
        }
        Ok(out)
    }

    fn delta(&mut self, kind: &str, delta: &str) -> anyhow::Result<Vec<ReducerEvent>> {
        let mut out = Vec::new();
        if self
            .active
            .as_ref()
            .is_none_or(|(active, _)| active != kind)
        {
            out.extend(self.close_open_hosted_search_inputs(None)?);
            out.extend(self.close_active()?);
            let index = self.next_index;
            self.next_index += 1;
            self.active = Some((kind.into(), index));
            out.push(match kind {
                "thinking" => ReducerEvent::ThinkingStart(index),
                "compaction" => ReducerEvent::CompactionStart(index),
                _ => ReducerEvent::TextStart(index),
            });
        }
        let index = self.active.as_ref().unwrap().1;
        out.push(match kind {
            "thinking" => ReducerEvent::ThinkingDelta(index, delta.into()),
            "compaction" => ReducerEvent::CompactionDelta(index, delta.into()),
            _ => ReducerEvent::TextDelta(index, delta.into()),
        });
        Ok(out)
    }
    fn close_active(&mut self) -> anyhow::Result<Vec<ReducerEvent>> {
        Ok(match self.active.take() {
            Some((kind, index)) if kind == "thinking" => vec![ReducerEvent::ThinkingStop(index)],
            Some((kind, index)) if kind == "compaction" => {
                vec![ReducerEvent::CompactionStop(index)]
            },
            Some((_, index)) => vec![ReducerEvent::TextStop(index)],
            None => vec![],
        })
    }
    fn close_kind(&mut self, kind: &str) -> anyhow::Result<Vec<ReducerEvent>> {
        if self
            .active
            .as_ref()
            .is_some_and(|(active, _)| active == kind)
        {
            self.close_active()
        } else {
            Ok(vec![])
        }
    }
    pub fn finished(&self) -> bool {
        self.completed
    }
}

fn hosted_tool_use_id(raw_id: &str) -> String {
    if raw_id.starts_with("srvtoolu_") { raw_id.to_string() } else { format!("srvtoolu_{raw_id}") }
}

fn web_search_query(item: &serde_json::Map<String, Value>) -> String {
    item.get("action")
        .and_then(|action| action.get("query"))
        .or_else(|| item.get("query"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn hosted_search_result(item: &serde_json::Map<String, Value>) -> Value {
    if matches!(item.get("status").and_then(Value::as_str), Some("failed" | "incomplete")) {
        return hosted_search_unavailable_result();
    }
    let sources = item
        .get("action")
        .and_then(|action| action.get("sources"))
        .or_else(|| item.get("sources"))
        .or_else(|| item.get("results"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|source| {
            let url = source
                .get("url")
                .and_then(Value::as_str)
                .filter(|url| !url.trim().is_empty())?;
            let title = source
                .get("title")
                .and_then(Value::as_str)
                .filter(|title| !title.is_empty())
                .unwrap_or(url);
            Some(serde_json::json!({
                "type": "web_search_result",
                "url": url,
                "title": title
            }))
        })
        .collect();
    Value::Array(sources)
}

fn hosted_search_unavailable_result() -> Value {
    serde_json::json!({
        "type": "web_search_tool_result_error",
        "error_code": "unavailable"
    })
}

pub fn reduce_upstream_bytes(bytes: &[u8]) -> anyhow::Result<Vec<ReducerEvent>> {
    let mut reducer = Reducer::default();
    let mut out = Vec::new();
    let mut decoder = SseDecoder::default();
    for event in decoder.push(bytes)? {
        let value: Value = serde_json::from_str(&event.data)
            .map_err(|_| anyhow::anyhow!("malformed Grok SSE event"))?;
        out.extend(reducer.push(value)?);
    }
    decoder.finish()?;
    if !reducer.finished() {
        anyhow::bail!("Grok stream ended without completion");
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_function_pause_does_not_invent_a_failed_hosted_search() {
        let mut reducer = Reducer::default();
        for event in [
            serde_json::json!({"type":"response.output_item.added","item":{"type":"web_search_call","id":"ws_pending"}}),
            serde_json::json!({"type":"response.web_search_call.in_progress","item_id":"ws_pending"}),
            serde_json::json!({"type":"response.output_item.added","item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"Read"}}),
            serde_json::json!({"type":"response.function_call_arguments.done","item_id":"fc_1","arguments":"{}"}),
            serde_json::json!({"type":"response.output_item.done","item":{"type":"function_call","call_id":"call_1"}}),
        ] {
            reducer.push(event).unwrap();
        }
        let events = reducer
            .push(serde_json::json!({"type":"response.completed","response":{"usage":{}}}))
            .unwrap();
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, ReducerEvent::HostedSearchResult { .. }))
        );
        assert!(
            matches!(events.last(), Some(ReducerEvent::Finish {stop_reason,..}) if stop_reason == "tool_use")
        );
    }

    #[test]
    fn incomplete_response_limit_maps_to_messages_max_tokens() {
        let mut reducer = Reducer::default();
        reducer
            .push(serde_json::json!({"type":"response.output_text.delta","delta":"partial"}))
            .unwrap();
        let events = reducer.push(serde_json::json!({"type":"response.incomplete","response":{"incomplete_details":{"reason":"max_output_tokens"},"usage":{"input_tokens":2,"output_tokens":3}}})).unwrap();
        assert!(
            matches!(events.last(), Some(ReducerEvent::Finish {stop_reason,..}) if stop_reason == "max_tokens")
        );
        assert!(reducer.finished());
    }

    #[test]
    fn incomplete_search_is_not_reported_as_success_and_blank_links_are_omitted() {
        let incomplete = serde_json::json!({"status":"incomplete","action":{"sources":[]}});
        assert_eq!(
            hosted_search_result(incomplete.as_object().unwrap())["type"],
            "web_search_tool_result_error"
        );
        let complete = serde_json::json!({"status":"completed","action":{"sources":[{"url":""},{"url":"https://doc.rust-lang.org/"}]}});
        assert_eq!(
            hosted_search_result(complete.as_object().unwrap())
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn grok_reducer_handles_text_tool_and_completion() {
        let input = b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_1\",\"name\":\"lookup\"}}\n\ndata: {\"type\":\"response.function_call_arguments.delta\",\"call_id\":\"call_1\",\"delta\":\"{}\"}\n\ndata: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_1\"}}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":3,\"output_tokens\":2}}}\n\n";
        let events = reduce_upstream_bytes(input).unwrap();
        assert!(
            matches!(events.last(), Some(ReducerEvent::Finish { stop_reason, .. }) if stop_reason == "tool_use")
        );
    }

    #[test]
    fn grok_reducer_maps_item_id_argument_events() {
        let input = b"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"id\":\"item_1\",\"call_id\":\"call_1\",\"name\":\"Bash\"}}\n\ndata: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"item_1\",\"delta\":\"{}\"}\n\ndata: {\"type\":\"response.function_call_arguments.done\",\"item_id\":\"item_1\",\"arguments\":\"{}\"}\n\ndata: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_1\"}}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{}}}\n\n";
        let events = reduce_upstream_bytes(input).unwrap();
        assert!(
            events
                .iter()
                .any(|event| matches!(event, ReducerEvent::ToolDelta(_, delta) if delta == "{}"))
        );
        assert!(matches!(events.last(), Some(ReducerEvent::Finish { .. })));
    }

    #[test]
    fn grok_reducer_accepts_live_reasoning_text_events() {
        let input = b"data: {\"type\":\"response.reasoning_text.delta\",\"delta\":\"think\"}\n\ndata: {\"type\":\"response.reasoning_text.done\"}\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"answer\"}\n\ndata: {\"type\":\"response.output_text.done\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":4,\"output_tokens\":2}}}\n\n";
        let events = reduce_upstream_bytes(input).unwrap();
        assert!(matches!(events[0], ReducerEvent::ThinkingStart(0)));
        assert!(matches!(
            &events[1],
            ReducerEvent::ThinkingDelta(0, delta) if delta == "think"
        ));
        assert!(matches!(events.last(), Some(ReducerEvent::Finish { .. })));
    }

    #[test]
    fn grok_reducer_accepts_hosted_search_lifecycle() {
        let input = b"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"custom_tool_call\",\"name\":\"x_keyword_search\",\"id\":\"search_1\"}}\n\ndata: {\"type\":\"response.custom_tool_call_input.delta\",\"item_id\":\"search_1\",\"delta\":\"{\\\"query\\\":\\\"test\\\"}\"}\n\ndata: {\"type\":\"response.custom_tool_call_input.done\",\"item_id\":\"search_1\"}\n\ndata: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"custom_tool_call\",\"name\":\"x_keyword_search\",\"id\":\"search_1\"}}\n\ndata: {\"type\":\"response.output_text.annotation.added\",\"annotation\":{\"type\":\"url_citation\"}}\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"result\"}\n\ndata: {\"type\":\"response.output_text.done\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{}}}\n\n";
        let events = reduce_upstream_bytes(input).unwrap();
        assert!(events.iter().any(|event| matches!(
            event,
            ReducerEvent::HostedSearchStart { id, .. } if id == "srvtoolu_search_1"
        )));
        assert!(events.iter().any(|event| matches!(
            event,
            ReducerEvent::HostedSearchInput { query, .. } if query == "test"
        )));
        assert!(events.iter().any(|event| matches!(
            event,
            ReducerEvent::HostedSearchResult { id, .. } if id == "srvtoolu_search_1"
        )));
        assert!(matches!(
            events.last(),
            Some(ReducerEvent::Finish {
                x_search_requests: 1,
                ..
            })
        ));
    }

    #[test]
    fn grok_reducer_accepts_reasoning_summary_part_completion() {
        let input = b"data: {\"type\":\"response.reasoning_summary_part.added\"}\n\ndata: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"think\"}\n\ndata: {\"type\":\"response.reasoning_summary_text.done\"}\n\ndata: {\"type\":\"response.reasoning_summary_part.done\",\"part\":{\"type\":\"summary_text\",\"text\":\"think\"}}\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"answer\"}\n\ndata: {\"type\":\"response.output_text.done\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{}}}\n\n";
        let events = reduce_upstream_bytes(input).unwrap();
        assert!(matches!(events.last(), Some(ReducerEvent::Finish { .. })));
    }

    #[test]
    fn grok_reducer_accepts_complete_observed_lifecycle() {
        let input = b"data: {\"type\":\"response.created\"}\n\ndata: {\"type\":\"response.in_progress\"}\n\ndata: {\"type\":\"response.reasoning_summary_part.added\"}\n\ndata: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"think\"}\n\ndata: {\"type\":\"response.reasoning_summary_text.done\"}\n\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"message\"}}\n\ndata: {\"type\":\"response.content_part.added\"}\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"answer\"}\n\ndata: {\"type\":\"response.output_text.done\"}\n\ndata: {\"type\":\"response.content_part.done\"}\n\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_1\",\"name\":\"lookup\"}}\n\ndata: {\"type\":\"response.function_call_arguments.delta\",\"call_id\":\"call_1\",\"delta\":\"{}\"}\n\ndata: {\"type\":\"response.function_call_arguments.done\",\"call_id\":\"call_1\",\"arguments\":\"{}\"}\n\ndata: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_1\"}}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":4,\"input_tokens_details\":{\"cached_tokens\":3},\"output_tokens\":2}}}\n\n";
        let events = reduce_upstream_bytes(input).unwrap();
        assert!(matches!(
            events.last(),
            Some(ReducerEvent::Finish {
                input_tokens: 1,
                cache_read_tokens: 3,
                output_tokens: 2,
                ..
            })
        ));
    }

    #[test]
    fn grok_reducer_preserves_response_failed_details() {
        let input = b"data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"prompt is too long for the context window\"}}}\n\n";
        let error = reduce_upstream_bytes(input).expect_err("failed event must stop reduction");
        let error = error
            .downcast_ref::<UpstreamStreamError>()
            .expect("failed event should retain typed upstream details");
        assert_eq!(error.code, "context_length_exceeded");
        assert_eq!(error.message, "prompt is too long for the context window");
    }

    #[test]
    fn grok_reducer_maps_compaction_output_to_anthropic_block_events() {
        let input = b"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"compaction\",\"content\":\"first\"}}\n\ndata: {\"type\":\"response.compaction.delta\",\"delta\":\" second\"}\n\ndata: {\"type\":\"response.compaction.done\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{}}}\n\n";
        let events = reduce_upstream_bytes(input).unwrap();
        assert!(matches!(events[0], ReducerEvent::CompactionStart(0)));
        assert!(matches!(
            events[1],
            ReducerEvent::CompactionDelta(0, ref text) if text == "first"
        ));
        assert!(matches!(
            events[2],
            ReducerEvent::CompactionDelta(0, ref text) if text == " second"
        ));
        assert!(matches!(events[3], ReducerEvent::CompactionStop(0)));
        assert!(matches!(events.last(), Some(ReducerEvent::Finish { .. })));
    }
}
