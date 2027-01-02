//! Compact, request-bound evidence for a fallback that starts during SSE
//! polling. Never retain a request body, a lease or a review verdict in this
//! scope.
use std::{
    borrow::Cow,
    sync::{Arc, OnceLock},
};

use axum::http::{HeaderMap, HeaderValue};
use llm_access_core::client_instructions::HarnessReport;
use llm_access_handoff::{ImageHistory, Link};
use llm_access_kiro::anthropic::image_pruning::ImagePruningReport;

use super::{CURRENT, REVIEW_RECEIPTS};

const CONVERSATION_HEADER: &str = "x-kiro-conversation-id";

#[derive(Clone, Debug, Default)]
pub(in crate::provider) struct RefusalShape {
    pub(in crate::provider) tool_signature: Option<String>,
    pub(in crate::provider) tool_count: Option<usize>,
    pub(in crate::provider) input_images: Option<usize>,
    retained_images: Option<usize>,
}

pub(super) struct Evidence {
    owner: String,
    client_conversation: Option<HeaderValue>,
    history: OnceLock<ImageHistory>,
    shape: OnceLock<RefusalShape>,
}
tokio::task_local! { pub(super) static STREAM: Arc<Evidence>; }

impl Evidence {
    pub(super) fn new(owner: String, headers: Option<&HeaderMap>) -> Self {
        Self {
            owner,
            client_conversation: headers.and_then(|h| h.get(CONVERSATION_HEADER)).cloned(),
            history: OnceLock::new(),
            shape: OnceLock::new(),
        }
    }

    pub(super) fn record_shape(
        &self,
        harness: &HarnessReport,
        pruning: Option<&ImagePruningReport>,
    ) {
        let _ = self.shape.set(RefusalShape {
            tool_signature: harness
                .signature
                .as_ref()
                .filter(|s| s.len() == 24 && s.bytes().all(|c| c.is_ascii_hexdigit()))
                .cloned(),
            tool_count: Some(harness.tool_count),
            input_images: pruning.map(|p| p.input_images),
            retained_images: pruning.map(|p| p.retained_images),
        });
    }

    fn current() -> Option<Arc<Self>> {
        CURRENT
            .try_with(|ctx| ctx.handoff.clone())
            .ok()
            .or_else(|| {
                let stream = STREAM.try_with(Arc::clone).ok()?;
                REVIEW_RECEIPTS
                    .try_with(|r| r.owner == stream.owner)
                    .ok()?
                    .then_some(stream)
            })
    }

    fn proof(&self, usage: &str) -> Option<(&ImageHistory, usize, usize)> {
        if usage != self.owner {
            return None;
        }
        let shape = self.shape.get()?;
        Some((self.history.get()?, shape.input_images?, shape.retained_images?))
    }
}

/// Kiro adds a routing ID after authenticating the client. Use the same
/// client-provided header for issuance, approval lookup and delivery.
/// The outgoing request, project and other identity fields stay intact.
pub(in crate::provider) fn handoff_headers(headers: &HeaderMap) -> std::borrow::Cow<'_, HeaderMap> {
    let Some(ctx) = Evidence::current() else {
        return Cow::Borrowed(headers);
    };
    let original = ctx.client_conversation.clone();
    if headers.get(CONVERSATION_HEADER) == original.as_ref() {
        return Cow::Borrowed(headers);
    }
    let mut copy = headers.clone();
    if let Some(value) = original {
        copy.insert(CONVERSATION_HEADER, value);
    } else {
        copy.remove(CONVERSATION_HEADER);
    }
    Cow::Owned(copy)
}

pub(in crate::provider) fn refusal_shape() -> RefusalShape {
    Evidence::current()
        .and_then(|ctx| ctx.shape.get().cloned())
        .unwrap_or_default()
}

pub(in crate::provider) fn remember_image_history(history: ImageHistory) {
    let _ = CURRENT.try_with(|ctx| {
        let _ = ctx.handoff.history.set(history);
    });
}

/// For private ownership and refusal-prefix checks only.
pub(in crate::provider) fn original_prefix(total: usize, len: usize) -> Option<[u8; 32]> {
    Evidence::current()?.history.get()?.prefix(total, len)
}

/// Never apply an ingress digest to a different chain or a nested attempt.
pub(in crate::provider) fn handoff_header(usage: &str, link: &Link) -> Option<HeaderValue> {
    let ctx = Evidence::current();
    link.header_with_history(ctx.as_ref().and_then(|ctx| ctx.proof(usage)))
}

#[cfg(test)]
mod tests {
    use axum::{
        body::{to_bytes, Body, Bytes},
        http::{header, Request},
        response::Response,
    };
    use llm_access_handoff::Ledger;
    use serde_json::{json, Value};

    use super::{
        super::{Receipts, RequestUsage},
        *,
    };

    // The native attempt can refuse only after the handler returns. Check
    // the same poll boundary used by delayed fallback, including Pending.
    async fn delayed(client: &'static str, count: usize) -> Body {
        let request = Request::builder()
            .method("POST")
            .uri("/v1/messages")
            .header(CONVERSATION_HEADER, client)
            .body(Body::empty())
            .expect("request");
        let ctx = RequestUsage::from_request(&request);
        let mut body = json!({"messages":[{
            "role":"user","content":(0..count).map(|i|json!({
                "type":"image","source":{"type":"base64","media_type":"image/png","data":i.to_string()}
            })).collect::<Vec<_>>()
        }]});
        let owner = ctx.id.clone();
        let link = Ledger::default()
            .link("k", request.headers(), &body, &owner, "claude-opus-5-6")
            .await;
        let expected = CURRENT
            .scope(ctx.clone(), async {
                let report = llm_access_kiro::anthropic::image_pruning::prune_with_original(
                    &mut body,
                    1024,
                    16384,
                    |m| remember_image_history(ImageHistory::capture(m).expect("capture")),
                );
                ctx.set_instruction_normalization(
                    Bytes::from_static(b"private"),
                    Default::default(),
                    Some(report),
                    0,
                );
                original_prefix(1, 1).expect("image prefix")
            })
            .await;
        let data = futures_util::stream::once(async move {
            tokio::task::yield_now().await;
            assert!(CURRENT.try_with(|_| ()).is_err());
            let mut routed = HeaderMap::new();
            routed.insert(CONVERSATION_HEADER, HeaderValue::from_static("internal"));
            assert_eq!(handoff_headers(&routed)[CONVERSATION_HEADER], client);
            assert_eq!(refusal_shape().input_images, Some(count));
            let header = |usage| {
                let h = handoff_header(usage, &link).expect("authorized outbound link");
                serde_json::from_slice::<Value>(h.as_bytes()).expect("json")
            };
            assert_eq!(header(&owner)["image_history"]["input"], count);
            assert_eq!(header(&owner)["image_history"]["retained"], 10);
            assert!(header("unrelated")["image_history"].is_null());
            REVIEW_RECEIPTS
                .scope(Arc::new(Receipts::new("nested".into())), async {
                    assert!(header(&owner)["image_history"].is_null());
                    assert!(original_prefix(1, 1).is_none());
                })
                .await;
            tokio::task::yield_now().await;
            assert_eq!(original_prefix(1, 1), Some(expected));
            Ok::<_, std::io::Error>(Bytes::from_static(b"data: [DONE]\\n\\n"))
        });
        let response = Response::builder()
            .header(header::CONTENT_TYPE, "text/event-stream")
            .body(Body::from_stream(data))
            .expect("response");
        let weak = Arc::downgrade(&ctx);
        let result = ctx.attach_response(response).await.into_body();
        assert!(weak.upgrade().is_none(), "do not retain the message body or lease");
        result
    }

    #[tokio::test]
    async fn streaming_fallback_binds_pruning_to_each_owner() {
        let (a, b) = tokio::join!(delayed("one", 11), delayed("two", 12));
        let (a, b) = tokio::join!(to_bytes(a, 1024), to_bytes(b, 1024));
        assert!(a.is_ok() && b.is_ok());
        assert!(Evidence::current().is_none());
        assert!(original_prefix(1, 1).is_none());
    }
}
