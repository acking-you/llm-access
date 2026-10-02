//! Retry trusted fallback/Antigravity accounts only before downstream output.
//! Uses the same bounded parser and commit boundary as the API fallback.
use futures_util::StreamExt;

use super::*;
use crate::server::stream_relay::{Attempt, encode_event};

pub(super) async fn pump(
    tx: &mpsc::Sender<Result<Bytes, std::io::Error>>,
    mut body: Body,
    mut state: Dispatch,
) {
    let mut heartbeat =
        tokio::time::interval_at(tokio::time::Instant::now() + HEARTBEAT, HEARTBEAT);
    loop {
        let mut chunks = body.into_data_stream();
        let mut attempt = Attempt::new(state.error_policy);
        let (status, message) = loop {
            let chunk = tokio::select! {
                chunk = chunks.next() => chunk,
                _ = heartbeat.tick() => {
                    // Only complete SSE events are forwarded, so heartbeats
                    // never split a partially received upstream JSON frame.
                    if tx.send(Ok(Bytes::from_static(b": keepalive\n\n"))).await.is_err() { return; }
                    continue;
                }
            };
            let chunk = match chunk {
                Some(Ok(chunk)) => chunk,
                Some(Err(error)) => {
                    break (502, format!("Upstream response stream failed: {error}"));
                },
                None if attempt.completed() => {
                    state.commit();
                    return;
                },
                None => break (502, "Upstream stream ended without completion".to_string()),
            };
            let (events, failure) = attempt.push(&chunk);
            for event in events {
                if let SsePreludeDecision::Commit = classify_sse_prelude(&event, state.error_policy)
                    && let Some(monitor) = &state.context.monitor
                    && let Ok(value) = serde_json::from_str::<Value>(&event.data)
                    && !matches!(
                        value["type"].as_str(),
                        Some("response.completed" | "message_stop")
                    )
                {
                    monitor.first_visible_output(&state.context.req_id);
                }
                if tx.send(Ok(encode_event(event))).await.is_err() {
                    return;
                }
            }
            if let Some(failure) = failure {
                break failure;
            }
            if attempt.completed() {
                // The terminal event finishes the protocol. Do not wait for a
                // keep-alive connection to close or retry after client success.
                state.commit();
                return;
            }
        };
        // Release the failed response before selecting another account lease.
        drop(chunks);
        if attempt.committed() {
            if let Some(monitor) = &state.context.monitor {
                monitor.provider_attempt_failed(&state.context.req_id, Some(status), &message);
            }
            state.commit();
            let frame = attempt
                .take_failure_event()
                .map(encode_event)
                .unwrap_or_else(|| state.request.error_event(status, &message));
            let _ = tx.send(Ok(frame)).await;
            return;
        }
        let Some(mut next) = state.switch(status, &message) else {
            fail(tx, &state, status, &message).await;
            return;
        };
        loop {
            let response = {
                let call = state.call(next);
                tokio::pin!(call);
                loop {
                    tokio::select! {
                        response = &mut call => break response,
                        _ = heartbeat.tick() => {
                            if tx.send(Ok(Bytes::from_static(b": keepalive\n\n"))).await.is_err() { return; }
                        }
                    }
                }
            };
            if response.status().is_success() && is_sse(&response) {
                body = response.into_body();
                break;
            }
            let (_, status, message) = inspect_error(response).await;
            let (status, message) = if (200..300).contains(&status) {
                (502, "Streaming account returned a non-streaming response".into())
            } else {
                (status, message)
            };
            if let Some(retry) = state.switch(status, &message) {
                next = retry;
                continue;
            }
            fail(tx, &state, status, &message).await;
            return;
        }
    }
}

async fn fail(
    tx: &mpsc::Sender<Result<Bytes, std::io::Error>>,
    state: &Dispatch,
    status: u16,
    message: &str,
) {
    if let Some(monitor) = &state.context.monitor {
        monitor.provider_attempt_failed(&state.context.req_id, Some(status), message);
    }
    state.commit();
    let _ = tx
        .send(Ok(state.request.error_event(status, message)))
        .await;
}
