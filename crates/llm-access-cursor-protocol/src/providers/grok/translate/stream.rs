use llm_access_support::sse::SseEvent as UpstreamSseEvent;

/// Grok's eventsource framing accepts a leading UTF-8 BOM and a [DONE]
/// sentinel. Neither replaces the required Responses terminal event.
pub struct SseDecoder {
    inner: llm_access_support::sse::SseDecoder,
    done: bool,
}

impl Default for SseDecoder {
    fn default() -> Self {
        Self::new(MAX_SSE_FRAME_BYTES)
    }
}

impl SseDecoder {
    pub fn new(limit: usize) -> Self {
        Self {
            inner: llm_access_support::sse::SseDecoder::new(limit),
            done: false,
        }
    }

    pub fn push(&mut self, input: &[u8]) -> anyhow::Result<Vec<UpstreamSseEvent>> {
        if self.done {
            return Ok(Vec::new());
        }
        let mut events = self.inner.push(input)?;
        if let Some(end) = events.iter().position(|event| event.data == "[DONE]") {
            self.done = true;
            events.truncate(end);
        }
        Ok(events)
    }

    pub fn finish(&self) -> anyhow::Result<()> {
        if self.done {
            return Ok(());
        }
        self.inner.finish()
    }
}

use super::reducer::{Reducer, ReducerEvent};
#[cfg(test)]
use crate::anthropic::sse::SseEvent;
use crate::anthropic::sse::encode_sse_event;

pub const MAX_SSE_FRAME_BYTES: usize = 1024 * 1024;

pub struct StreamTranslator {
    message_id: String,
    model: String,
    started: bool,
    finished: bool,
}

pub struct LiveStreamTranslator {
    decoder: SseDecoder,
    reducer: Reducer,
    renderer: StreamTranslator,
}

impl LiveStreamTranslator {
    pub fn new(message_id: String, model: String) -> Self {
        Self {
            decoder: SseDecoder::default(),
            reducer: Reducer::default(),
            renderer: StreamTranslator::new(message_id, model),
        }
    }

    pub fn push(&mut self, chunk: &[u8]) -> anyhow::Result<Vec<u8>> {
        let mut out = Vec::new();
        for event in self.decoder.push(chunk)? {
            let value = serde_json::from_str(&event.data)
                .map_err(|_| anyhow::anyhow!("malformed Grok SSE event"))?;
            out.extend(self.renderer.render(self.reducer.push(value)?)?);
        }
        Ok(out)
    }

    pub fn finish(self) -> anyhow::Result<()> {
        self.decoder.finish()?;
        if !self.reducer.finished() {
            anyhow::bail!("Grok stream ended without completion");
        }
        Ok(())
    }
}

impl StreamTranslator {
    pub fn new(message_id: String, model: String) -> Self {
        Self {
            message_id,
            model,
            started: false,
            finished: false,
        }
    }

    pub fn render(&mut self, events: Vec<ReducerEvent>) -> anyhow::Result<Vec<u8>> {
        if self.finished && !events.is_empty() {
            anyhow::bail!("event after terminal completion");
        }
        let mut out = Vec::new();
        for event in events {
            if !self.started
                && matches!(
                    event,
                    ReducerEvent::ThinkingStart(_)
                        | ReducerEvent::TextStart(_)
                        | ReducerEvent::CompactionStart(_)
                        | ReducerEvent::ToolStart(_, _, _)
                        | ReducerEvent::HostedSearchStart { .. }
                        | ReducerEvent::Finish { .. }
                )
            {
                self.started = true;
                emit(
                    &mut out,
                    "message_start",
                    serde_json::json!({"type":"message_start","message":{"id":self.message_id,"type":"message","role":"assistant","model":self.model,"content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":0,"output_tokens":0}}}),
                );
            }
            if matches!(event, ReducerEvent::Finish { .. }) {
                self.finished = true;
            }
            render(&mut out, event);
        }
        Ok(out)
    }
}

pub fn translate_stream_bytes(
    upstream: &[u8],
    message_id: &str,
    model: &str,
) -> anyhow::Result<Vec<u8>> {
    let mut decoder = SseDecoder::default();
    let mut reducer = Reducer::default();
    let mut translator = StreamTranslator::new(message_id.into(), model.into());
    let mut out = Vec::new();
    for event in decoder.push(upstream)? {
        let value = serde_json::from_str(&event.data)
            .map_err(|_| anyhow::anyhow!("malformed Grok SSE event"))?;
        out.extend(translator.render(reducer.push(value)?)?);
    }
    decoder.finish()?;
    if !reducer.finished() {
        anyhow::bail!("Grok stream ended without completion");
    }
    Ok(out)
}

pub fn stream_error() -> Vec<u8> {
    stream_error_with_details("api_error", "Grok stream is invalid")
}

pub fn stream_error_with_details(code: &str, message: &str) -> Vec<u8> {
    let code = code
        .trim()
        .chars()
        .take(128)
        .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'))
        .collect::<String>();
    let code = if crate::providers::grok::client::is_context_window_overflow(message)
        || crate::providers::grok::client::is_context_window_overflow(&code)
    {
        "request_too_large"
    } else {
        match code.as_str() {
            "authentication_error"
            | "permission_error"
            | "rate_limit_error"
            | "request_too_large"
            | "invalid_request_error"
            | "api_error" => &code,
            _ => "api_error",
        }
    };
    let status = match code {
        "rate_limit_error" => http::StatusCode::TOO_MANY_REQUESTS,
        "authentication_error" => http::StatusCode::UNAUTHORIZED,
        "permission_error" => http::StatusCode::FORBIDDEN,
        "request_too_large" => http::StatusCode::PAYLOAD_TOO_LARGE,
        _ => http::StatusCode::BAD_GATEWAY,
    };
    let message = crate::providers::public_upstream_error_message(status, message);
    let data = serde_json::json!({
        "type":"error",
        "error":{"type":"api_error","code":code,"message":message}
    });
    encode_sse_event(Some("error"), &data.to_string())
}

fn emit(out: &mut Vec<u8>, event: &str, data: serde_json::Value) {
    out.extend(encode_sse_event(Some(event), &data.to_string()));
}

fn render(out: &mut Vec<u8>, event: ReducerEvent) {
    match event {
        ReducerEvent::ThinkingStart(i) => emit(
            out,
            "content_block_start",
            serde_json::json!({"type":"content_block_start","index":i,"content_block":{"type":"thinking","thinking":"","signature":""}}),
        ),
        ReducerEvent::ThinkingDelta(i, t) => emit(
            out,
            "content_block_delta",
            serde_json::json!({"type":"content_block_delta","index":i,"delta":{"type":"thinking_delta","thinking":t}}),
        ),
        ReducerEvent::ThinkingSignature(i, signature) => emit(
            out,
            "content_block_delta",
            serde_json::json!({"type":"content_block_delta","index":i,"delta":{"type":"signature_delta","signature":signature}}),
        ),
        ReducerEvent::ThinkingStop(i)
        | ReducerEvent::TextStop(i)
        | ReducerEvent::CompactionStop(i)
        | ReducerEvent::ToolStop(i) => emit(
            out,
            "content_block_stop",
            serde_json::json!({"type":"content_block_stop","index":i}),
        ),
        ReducerEvent::TextStart(i) => emit(
            out,
            "content_block_start",
            serde_json::json!({"type":"content_block_start","index":i,"content_block":{"type":"text","text":""}}),
        ),
        ReducerEvent::TextDelta(i, t) => emit(
            out,
            "content_block_delta",
            serde_json::json!({"type":"content_block_delta","index":i,"delta":{"type":"text_delta","text":t}}),
        ),
        ReducerEvent::CompactionStart(i) => emit(
            out,
            "content_block_start",
            serde_json::json!({"type":"content_block_start","index":i,"content_block":{"type":"compaction","content":""}}),
        ),
        ReducerEvent::CompactionDelta(i, t) => emit(
            out,
            "content_block_delta",
            serde_json::json!({"type":"content_block_delta","index":i,"delta":{"type":"compaction_delta","content":t}}),
        ),
        ReducerEvent::ToolStart(i, id, name) => emit(
            out,
            "content_block_start",
            serde_json::json!({"type":"content_block_start","index":i,"content_block":{"type":"tool_use","id":id,"name":name,"input":{}}}),
        ),
        ReducerEvent::ToolDelta(i, t) => emit(
            out,
            "content_block_delta",
            serde_json::json!({"type":"content_block_delta","index":i,"delta":{"type":"input_json_delta","partial_json":t}}),
        ),
        ReducerEvent::HostedSearchStart {
            index,
            id,
        } => {
            emit(
                out,
                "content_block_start",
                serde_json::json!({"type":"content_block_start","index":index,"content_block":{"type":"server_tool_use","id":id,"name":"web_search","input":{}}}),
            );
        },
        ReducerEvent::HostedSearchInput {
            index,
            query,
        } => {
            emit(
                out,
                "content_block_delta",
                serde_json::json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":serde_json::json!({"query":query}).to_string()}}),
            );
            emit(
                out,
                "content_block_stop",
                serde_json::json!({"type":"content_block_stop","index":index}),
            );
        },
        ReducerEvent::HostedSearchResult {
            index,
            id,
            content,
        } => {
            emit(
                out,
                "content_block_start",
                serde_json::json!({"type":"content_block_start","index":index,"content_block":{"type":"web_search_tool_result","tool_use_id":id,"content":content}}),
            );
            emit(
                out,
                "content_block_stop",
                serde_json::json!({"type":"content_block_stop","index":index}),
            );
        },
        ReducerEvent::Citation(i, annotation) => {
            let citation = serde_json::json!({
                "type":"web_search_result_location",
                "url":annotation.get("url").and_then(serde_json::Value::as_str).unwrap_or_default(),
                "title":annotation.get("title").and_then(serde_json::Value::as_str).unwrap_or_default(),
                "cited_text":annotation.get("text").and_then(serde_json::Value::as_str).unwrap_or_default()
            });
            emit(
                out,
                "content_block_delta",
                serde_json::json!({"type":"content_block_delta","index":i,"delta":{"type":"citations_delta","citation":citation}}),
            );
        },
        ReducerEvent::Finish {
            stop_reason,
            input_tokens,
            cache_read_tokens,
            output_tokens,
            web_search_requests,
            x_search_requests,
            ..
        } => {
            let hosted_search_requests = web_search_requests + x_search_requests;
            emit(
                out,
                "message_delta",
                serde_json::json!({"type":"message_delta","delta":{"stop_reason":stop_reason,"stop_sequence":null},"usage":{"input_tokens":input_tokens,"cache_read_input_tokens":cache_read_tokens,"output_tokens":output_tokens,"server_tool_use":{"web_search_requests":hosted_search_requests,"x_search_requests":x_search_requests}}}),
            );
            emit(out, "message_stop", serde_json::json!({"type":"message_stop"}));
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decoder_accepts_every_boundary_and_line_ending() {
        let input = b": note\r\nevent: ignored\r\ndata: first\r\ndata: second\r\n\r\n";
        let expected = vec![SseEvent {
            event: Some("ignored".into()),
            data: "first\nsecond".into(),
        }];
        for split in 0..=input.len() {
            let mut decoder = SseDecoder::new(MAX_SSE_FRAME_BYTES);
            let mut events = decoder.push(&input[..split]).unwrap();
            events.extend(decoder.push(&input[split..]).unwrap());
            decoder.finish().unwrap();
            assert_eq!(events, expected);
        }
    }

    #[test]
    fn decoder_requires_terminated_valid_frames_and_bounds_them() {
        assert!(SseDecoder::default().push(b"data: \xff\n\n").is_err());
        let mut decoder = SseDecoder::new(MAX_SSE_FRAME_BYTES);
        decoder.push(b"data: incomplete").unwrap();
        assert!(decoder.finish().is_err());
        let mut decoder = SseDecoder::new(MAX_SSE_FRAME_BYTES);
        let exact = vec![b'x'; MAX_SSE_FRAME_BYTES - b"data: \n".len()];
        assert!(decoder.push(b"data: ").is_ok());
        assert!(decoder.push(&exact).is_ok());
        let events = decoder.push(b"\n\n").unwrap();
        assert_eq!(events[0].data.len(), exact.len());
        decoder.finish().unwrap();
        let mut decoder = SseDecoder::new(MAX_SSE_FRAME_BYTES);
        assert!(decoder.push(b"data: ").is_ok());
        assert!(decoder.push(&vec![b'x'; exact.len() + 1]).is_ok());
        assert!(decoder.push(b"\n").is_err());
    }

    #[test]
    fn stream_translates_hosted_web_search_and_citations() {
        let input = b"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"web_search_call\",\"id\":\"ws_1\"}}\n\ndata: {\"type\":\"response.web_search_call.in_progress\",\"item_id\":\"ws_1\"}\n\ndata: {\"type\":\"response.web_search_call.searching\",\"item_id\":\"ws_1\"}\n\ndata: {\"type\":\"response.web_search_call.completed\",\"item_id\":\"ws_1\"}\n\ndata: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"web_search_call\",\"id\":\"ws_1\",\"status\":\"completed\",\"action\":{\"type\":\"search\",\"query\":\"rust news\",\"sources\":[{\"type\":\"url\",\"url\":\"https://rust-lang.org\",\"title\":\"Rust\"}]}}}\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"Result\"}\n\ndata: {\"type\":\"response.output_text.annotation.added\",\"annotation\":{\"type\":\"url_citation\",\"url\":\"https://example.com\",\"title\":\"Example\"}}\n\ndata: {\"type\":\"response.output_text.done\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":3,\"output_tokens\":2}}}\n\n";
        let output =
            String::from_utf8(translate_stream_bytes(input, "msg_1", "grok-4.5").unwrap()).unwrap();
        assert!(output.contains("server_tool_use"));
        assert!(output.contains("web_search_tool_result"));
        assert!(output.contains("citations_delta"));
        assert!(output.contains("https://example.com"));
        assert!(output.contains("https://rust-lang.org"));
        assert!(output.contains("\"web_search_requests\":1"));
    }

    #[test]
    fn stream_translates_hosted_x_search_usage_and_citations() {
        let input = b"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"custom_tool_call\",\"name\":\"x_search\",\"id\":\"xs_1\"}}\n\ndata: {\"type\":\"response.custom_tool_call_input.delta\",\"item_id\":\"xs_1\",\"delta\":\"{\\\"query\\\":\\\"llm-access-cursor\\\"}\"}\n\ndata: {\"type\":\"response.custom_tool_call_input.done\",\"item_id\":\"xs_1\"}\n\ndata: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"custom_tool_call\",\"name\":\"x_search\",\"id\":\"xs_1\"}}\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"Recent post\"}\n\ndata: {\"type\":\"response.output_text.annotation.added\",\"annotation\":{\"type\":\"url_citation\",\"url\":\"https://x.com/example/status/1\",\"title\":\"Example post\"}}\n\ndata: {\"type\":\"response.output_text.done\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":4,\"output_tokens\":3}}}\n\n";
        let output =
            String::from_utf8(translate_stream_bytes(input, "msg_1", "grok-4.5").unwrap()).unwrap();
        assert!(output.contains("\"name\":\"web_search\""));
        assert!(output.contains("web_search_tool_result"));
        assert!(!output.contains("x_search_tool_result"));
        assert!(output.contains("https://x.com/example/status/1"));
        assert!(output.contains("\"web_search_requests\":1"));
        assert!(output.contains("\"x_search_requests\":1"));
        assert!(!output.contains("\"name\":\"Bash\""));
    }

    #[test]
    fn live_translator_exposes_web_search_before_grok_finishes_it() {
        let mut translator = LiveStreamTranslator::new("msg_1".into(), "grok-4.6".into());
        let added = translator
            .push(b"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"web_search_call\",\"id\":\"ws_live\"}}\n\n")
            .unwrap();
        assert!(added.is_empty());

        let started = translator
            .push(b"data: {\"type\":\"response.web_search_call.in_progress\",\"item_id\":\"ws_live\"}\n\n")
            .unwrap();
        let started = String::from_utf8(started).unwrap();
        assert!(started.contains("server_tool_use"));
        assert!(started.contains("srvtoolu_ws_live"));
        assert!(!started.contains("web_search_tool_result"));

        let duplicate = translator
            .push(b"data: {\"type\":\"response.web_search_call.searching\",\"item_id\":\"ws_live\"}\n\n")
            .unwrap();
        assert!(duplicate.is_empty());

        let completed = translator
            .push(b"data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"web_search_call\",\"id\":\"ws_live\",\"status\":\"completed\",\"action\":{\"type\":\"search\",\"query\":\"rust async\",\"sources\":[{\"type\":\"url\",\"url\":\"https://tokio.rs\"}]}}}\n\n")
            .unwrap();
        let completed = String::from_utf8(completed).unwrap();
        assert!(completed.contains("rust async"));
        assert!(completed.contains("web_search_tool_result"));
        assert!(completed.contains("https://tokio.rs"));

        translator
            .push(b"data: {\"type\":\"response.completed\",\"response\":{\"usage\":{}}}\n\n")
            .unwrap();
        translator.finish().unwrap();
    }

    #[test]
    fn live_translator_exposes_x_search_before_its_result() {
        let mut translator = LiveStreamTranslator::new("msg_1".into(), "grok-4.6".into());
        let prefix = translator
            .push(b"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"custom_tool_call\",\"name\":\"x_keyword_search\",\"id\":\"xs_live\"}}\n\ndata: {\"type\":\"response.custom_tool_call_input.delta\",\"item_id\":\"xs_live\",\"delta\":\"{\\\"query\\\":\\\"rust on x\\\"}\"}\n\n")
            .unwrap();
        assert!(prefix.is_empty());

        let started = translator
            .push(b"data: {\"type\":\"response.custom_tool_call_input.done\",\"item_id\":\"xs_live\",\"input\":\"{\\\"query\\\":\\\"rust on x\\\"}\"}\n\n")
            .unwrap();
        let started = String::from_utf8(started).unwrap();
        assert!(started.contains("server_tool_use"));
        assert!(started.contains("\"name\":\"web_search\""));
        assert!(started.contains("rust on x"));
        assert!(!started.contains("web_search_tool_result"));

        let completed = translator
            .push(b"data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"custom_tool_call\",\"name\":\"x_keyword_search\",\"id\":\"xs_live\",\"input\":\"{\\\"query\\\":\\\"rust on x\\\"}\"}}\n\n")
            .unwrap();
        assert!(
            String::from_utf8(completed)
                .unwrap()
                .contains("web_search_tool_result")
        );

        translator
            .push(b"data: {\"type\":\"response.completed\",\"response\":{\"usage\":{}}}\n\n")
            .unwrap();
        translator.finish().unwrap();
    }

    #[test]
    fn grok_web_search_has_a_live_responses_lifecycle() {
        let mut messages = LiveStreamTranslator::new("msg_1".into(), "grok-4.6".into());
        let mut responses =
            crate::openai::AnthropicToResponses::new("resp_1".into(), "grok-4.6".into());

        let added = messages
            .push(b"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"web_search_call\",\"id\":\"ws_responses\"}}\n\n")
            .unwrap();
        assert!(responses.push(&added).is_empty());

        let started = messages
            .push(b"data: {\"type\":\"response.web_search_call.in_progress\",\"item_id\":\"ws_responses\"}\n\n")
            .unwrap();
        let started = String::from_utf8(responses.push(&started)).unwrap();
        assert!(started.contains("response.web_search_call.in_progress"));
        assert!(started.contains("response.web_search_call.searching"));
        assert!(!started.contains("response.web_search_call.completed"));

        let completed = messages
            .push(b"data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"web_search_call\",\"id\":\"ws_responses\",\"status\":\"completed\",\"action\":{\"type\":\"search\",\"query\":\"rust async\",\"sources\":[{\"type\":\"url\",\"url\":\"https://tokio.rs\"}]}}}\n\n")
            .unwrap();
        let completed = String::from_utf8(responses.push(&completed)).unwrap();
        assert!(completed.contains("response.web_search_call.completed"));
        assert!(completed.contains("rust async"));
        assert!(completed.contains("https://tokio.rs"));

        let finished = messages
            .push(b"data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":2,\"output_tokens\":1}}}\n\n")
            .unwrap();
        let mut terminal = responses.push(&finished);
        terminal.extend(responses.finish());
        assert!(
            String::from_utf8(terminal)
                .unwrap()
                .contains("response.completed")
        );
        messages.finish().unwrap();
    }

    #[test]
    fn grok_x_search_completes_a_standard_responses_lifecycle() {
        let mut messages = LiveStreamTranslator::new("msg_1".into(), "grok-4.6".into());
        let mut responses =
            crate::openai::AnthropicToResponses::new("resp_1".into(), "grok-4.6".into());
        let prefix = messages
            .push(b"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"custom_tool_call\",\"name\":\"x_semantic_search\",\"id\":\"xs_responses\"}}\n\ndata: {\"type\":\"response.custom_tool_call_input.delta\",\"item_id\":\"xs_responses\",\"delta\":\"{\\\"query\\\":\\\"agent news\\\"}\"}\n\n")
            .unwrap();
        assert!(responses.push(&prefix).is_empty());

        let started = messages
            .push(b"data: {\"type\":\"response.custom_tool_call_input.done\",\"item_id\":\"xs_responses\",\"input\":\"{\\\"query\\\":\\\"agent news\\\"}\"}\n\n")
            .unwrap();
        let started = String::from_utf8(responses.push(&started)).unwrap();
        assert!(started.contains("response.web_search_call.in_progress"));
        assert!(!started.contains("response.web_search_call.completed"));

        let completed = messages
            .push(b"data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"custom_tool_call\",\"name\":\"x_semantic_search\",\"id\":\"xs_responses\",\"input\":\"{\\\"query\\\":\\\"agent news\\\"}\"}}\n\n")
            .unwrap();
        let completed = String::from_utf8(responses.push(&completed)).unwrap();
        assert!(completed.contains("response.web_search_call.completed"));
        assert!(completed.contains("agent news"));

        let finished = messages
            .push(b"data: {\"type\":\"response.completed\",\"response\":{\"usage\":{}}}\n\n")
            .unwrap();
        let _ = responses.push(&finished);
        let _ = responses.finish();
        messages.finish().unwrap();
    }

    #[test]
    fn incomplete_grok_search_closes_with_an_explicit_error_result() {
        let input = b"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"web_search_call\",\"id\":\"ws_incomplete\"}}\n\ndata: {\"type\":\"response.web_search_call.in_progress\",\"item_id\":\"ws_incomplete\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{}}}\n\n";
        let output =
            String::from_utf8(translate_stream_bytes(input, "msg_1", "grok-4.6").unwrap()).unwrap();
        assert!(output.contains("srvtoolu_ws_incomplete"));
        assert!(output.contains("web_search_tool_result_error"));
        assert!(output.contains("unavailable"));
        assert!(output.contains("\"web_search_requests\":1"));
    }

    #[test]
    fn live_translator_emits_first_event_before_upstream_completion() {
        let mut translator = LiveStreamTranslator::new("msg_1".into(), "grok-4.5".into());
        let output = translator
            .push(b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"first\"}\n\n")
            .unwrap();
        assert!(String::from_utf8(output).unwrap().contains("first"));
    }

    #[test]
    fn stream_translates_compaction_block_and_delta() {
        let input = b"data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"compaction\",\"content\":\"summary\"}}\n\ndata: {\"type\":\"response.compaction.done\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{}}}\n\n";
        let output =
            String::from_utf8(translate_stream_bytes(input, "msg_compact", "grok-4.6").unwrap())
                .unwrap();
        assert!(output.contains("\"type\":\"compaction\""), "{output}");
        assert!(output.contains("\"content\":\"summary\""), "{output}");
        assert!(output.contains("message_stop"), "{output}");
    }
}
