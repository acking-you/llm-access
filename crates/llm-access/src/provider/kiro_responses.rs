//! Account-gated CreateResponse transport; downstream stays on the native
//! pipeline.

use axum::{
    body::Bytes,
    http::{header, Response},
};
use futures_util::StreamExt;
use llm_access_kiro::responses::Decoder;

pub(super) async fn adapt(response: reqwest::Response) -> anyhow::Result<reqwest::Response> {
    let status = response.status();
    let mut headers = response.headers().clone();
    headers.remove(header::CONTENT_LENGTH);
    headers.remove(header::CONTENT_ENCODING);
    headers.remove(header::TRANSFER_ENCODING);
    let body = if status.is_success() {
        headers.insert(
            header::CONTENT_TYPE,
            header::HeaderValue::from_static("application/vnd.amazon.eventstream"),
        );
        let mut upstream = response.bytes_stream();
        let converted = async_stream::try_stream! {
            let mut decoder = Decoder::default();
            while let Some(chunk) = upstream.next().await {
                let frames = decoder.push(&chunk?)?;
                if !frames.is_empty() { yield Bytes::from(frames); }
            }
            let frames = decoder.finish()?;
            if !frames.is_empty() { yield Bytes::from(frames); }
        };
        // Explicit error type preserves a Send stream without losing decoder causes.
        let converted = converted.map(|item: Result<Bytes, anyhow::Error>| item);
        reqwest::Body::wrap_stream(converted)
    } else {
        headers.insert(header::CONTENT_TYPE, header::HeaderValue::from_static("application/json"));
        let bytes = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let mut stream = response.bytes_stream();
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                let remaining = (1024 * 1024usize).saturating_sub(bytes.len());
                bytes.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
                if bytes.len() >= 1024 * 1024 {
                    break;
                }
            }
            Ok::<_, reqwest::Error>(bytes)
        })
        .await??;
        let original = serde_json::from_slice::<serde_json::Value>(&bytes)
            .unwrap_or_else(|_| serde_json::json!({"message":String::from_utf8_lossy(&bytes)}));
        let (_, normalized) =
            llm_access_kiro::responses::normalized_error(status.as_u16(), &original);
        reqwest::Body::from(serde_json::to_vec(&normalized)?)
    };
    let mut adapted = Response::builder().status(status).body(body)?;
    *adapted.headers_mut() = headers;
    Ok(reqwest::Response::from(adapted))
}

#[cfg(test)]
mod tests {
    use llm_access_kiro::{parser::decoder::EventStreamDecoder, wire::Event};

    use super::*;
    #[tokio::test]
    async fn adapter_preserves_request_id_usage_and_normalizes_http_errors() {
        let upstream = reqwest::Response::from(
            Response::builder()
                .header("x-amzn-requestid", "req-1")
                .body(reqwest::Body::from(format!("data: {}\n\ndata: {}\n\n",
                    serde_json::json!({"type":"response.output_text.delta","delta":"hi"}),
                    serde_json::json!({"type":"response.completed","response":{"usage":{"kiro:credits":{"value":0.5}}}}))))
                .expect("valid fixture"),
        );
        let response = adapt(upstream).await.expect("valid fixture");
        assert_eq!(response.headers()["x-amzn-requestid"], "req-1");
        let mut decoder = EventStreamDecoder::new();
        decoder
            .feed(&response.bytes().await.expect("valid fixture"))
            .expect("valid fixture");
        assert!(decoder.decode_iter().any(|f| matches!(Event::from_frame(f.expect("valid fixture")).expect("valid fixture"),Event::Metering(m) if m.usage == Some(0.5))));
        let upstream = reqwest::Response::from(
            Response::builder()
                .status(429)
                .header("retry-after", "3")
                .body(reqwest::Body::from(
                    r#"{"error":{"code":"rate_limit_exceeded","message":"slow down"}}"#,
                ))
                .expect("valid fixture"),
        );
        let response = adapt(upstream).await.expect("valid fixture");
        assert_eq!(response.status().as_u16(), 429);
        assert_eq!(response.headers()["retry-after"], "3");
        let error: serde_json::Value = response.json().await.expect("valid fixture");
        assert_eq!(error["reason"], "USER_REQUEST_RATE_EXCEEDED");
        assert_eq!(error["message"], "slow down");
    }
}
