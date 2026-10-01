//! Native Responses egress: preserve provider provenance on JSON and SSE.
use std::io;

use axum::{body::Body, response::Response};
use bytes::Bytes;
use futures_util::{StreamExt, stream::BoxStream};
use llm_access_support::{
    provider_replay::{self, Source},
    sse::{SseDecoder, encode_sse},
};
use serde_json::Value;

use crate::monitor::{MonitorHandle, OpenAiResponsesUsageTracker};

const MAX_JSON_BYTES: usize = 8 * 1024 * 1024;
const MAX_FRAME_BYTES: usize = 1024 * 1024;

pub(super) fn forward(
    upstream: reqwest::Response,
    monitor: Option<MonitorHandle>,
    request_id: String,
    model: String,
) -> Response {
    let is_sse = upstream
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/event-stream"))
        });
    let mut builder = Response::builder().status(upstream.status());
    if let Some(content_type) = upstream.headers().get(http::header::CONTENT_TYPE) {
        builder = builder.header(http::header::CONTENT_TYPE, content_type);
    }
    if is_sse {
        builder = builder.header(http::header::CACHE_CONTROL, "no-cache");
    }
    for name in super::PASSTHROUGH_RESPONSE_HEADERS {
        if let Some(value) = upstream.headers().get(*name) {
            builder = builder.header(*name, value);
        }
    }
    let state = Forward {
        upstream: upstream.bytes_stream().boxed(),
        monitor,
        request_id,
        model,
        is_sse,
        decoder: SseDecoder::new(MAX_FRAME_BYTES),
        usage: Default::default(),
        json: Vec::new(),
        terminal: false,
    };
    let body = futures_util::stream::unfold(state, |mut state| async move {
        state.next().await.map(|chunk| (chunk, state))
    });
    builder
        .body(Body::from_stream(body))
        .expect("validated upstream response headers")
}

struct Forward {
    upstream: BoxStream<'static, Result<Bytes, reqwest::Error>>,
    monitor: Option<MonitorHandle>,
    request_id: String,
    model: String,
    is_sse: bool,
    decoder: SseDecoder,
    usage: OpenAiResponsesUsageTracker,
    json: Vec<u8>,
    terminal: bool,
}

impl Forward {
    fn observe(&mut self, bytes: &[u8]) {
        let (input, cache, output) = self.usage.push(bytes);
        if let Some(monitor) = &self.monitor {
            if let Some(details) = self.usage.provider_usage_details() {
                monitor.provider_usage_details_updated(&self.request_id, details);
            }
            monitor.stream_progress_with_cache(
                &self.request_id,
                bytes.len() as u64,
                1,
                input,
                cache,
                None,
                output,
            );
        }
    }

    fn fail(&mut self, message: &str) -> Result<Bytes, io::Error> {
        self.terminal = true;
        if let Some(monitor) = &self.monitor {
            monitor.provider_attempt_failed(&self.request_id, Some(502), message);
        }
        if self.is_sse {
            Ok(super::grok_passthrough_failed_sse(&self.model))
        } else {
            Err(io::Error::other(message.to_owned()))
        }
    }

    fn events(&mut self, bytes: &[u8]) -> anyhow::Result<Bytes> {
        let mut out = Vec::new();
        for event in self.decoder.push(bytes)? {
            if event.data == "[DONE]" {
                anyhow::ensure!(self.terminal, "Grok stream ended without completion");
                out.extend_from_slice(&encode_sse(event.event.as_deref(), "[DONE]"));
                continue;
            }
            // Like the CLI, completion is final even if a trailer is malformed.
            if self.terminal {
                continue;
            }
            let mut value: Value = serde_json::from_str(&event.data)?;
            provider_replay::tag_response(&mut value, Source::Grok)?;
            let encoded = encode_sse(event.event.as_deref(), &serde_json::to_string(&value)?);
            anyhow::ensure!(encoded.len() <= MAX_FRAME_BYTES, "Grok replay frame exceeds 1 MiB");
            out.extend_from_slice(&encoded);
            self.terminal = matches!(
                value["type"].as_str(),
                Some("response.completed" | "response.incomplete" | "response.failed" | "error")
            );
        }
        Ok(Bytes::from(out))
    }

    async fn next(&mut self) -> Option<Result<Bytes, io::Error>> {
        if self.terminal {
            return None;
        }
        loop {
            match self.upstream.next().await {
                Some(Ok(bytes)) => {
                    self.observe(&bytes);
                    if self.is_sse {
                        return Some(match self.events(&bytes) {
                            Ok(bytes) => Ok(bytes),
                            Err(error) => self.fail(&error.to_string()),
                        });
                    }
                    if self.json.len().saturating_add(bytes.len()) > MAX_JSON_BYTES {
                        return Some(self.fail("Grok response exceeds 8 MiB"));
                    }
                    self.json.extend_from_slice(&bytes);
                },
                Some(Err(_)) => return Some(self.fail("Grok upstream body transport failed")),
                None if self.is_sse => {
                    return Some(self.fail("Grok stream ended without completion"));
                },
                None => {
                    self.terminal = true;
                    let result = (|| -> anyhow::Result<Bytes> {
                        let mut value: Value = serde_json::from_slice(&self.json)?;
                        provider_replay::tag_response(&mut value, Source::Grok)?;
                        let bytes = serde_json::to_vec(&value)?;
                        anyhow::ensure!(
                            bytes.len() <= MAX_JSON_BYTES,
                            "Grok replay response exceeds 8 MiB"
                        );
                        Ok(Bytes::from(bytes))
                    })();
                    return Some(match result {
                        Ok(bytes) => Ok(bytes),
                        Err(error) => self.fail(&error.to_string()),
                    });
                },
            }
        }
    }
}
