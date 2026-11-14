use super::*;

// Valid 2050 x 1025, 1-bit grayscale PNG with zlib-compressed zero scanlines.
const LARGE_PNG: &str = "iVBORw0KGgoAAAANSUhEUgAACAIAAAQBAQAAAACS1YdxAAABFklEQVR42u3BAQEAAACCIP+vbkhAAQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAALwbCT4AAejTCC0AAAAASUVORK5CYII=";

fn image_block() -> serde_json::Value {
    json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":LARGE_PNG}})
}

fn assert_sized_png(data: &str) {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(data)
        .expect("image base64");
    assert_eq!(&bytes[..8], b"\x89PNG\r\n\x1a\n");
    let width = u32::from_be_bytes(bytes[16..20].try_into().expect("PNG width"));
    let height = u32::from_be_bytes(bytes[20..24].try_into().expect("PNG height"));
    assert_eq!((width, height), (1568, 784));
}

#[tokio::test]
async fn per_key_image_pruning_runs_before_size_limits_and_bounds_real_upstream_images() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);
    let store = Arc::new(RecordingControlStore::default());
    let state = super::super::ProviderState::new(store.clone(), static_kiro_route_store());
    let mut messages = Vec::new();
    for index in 0..22 {
        let mut image = image_block();
        if index == 0 {
            // This old image must be discarded before codec work or the
            // native 32 MiB ingress check. The kept images remain valid PNGs.
            image["source"]["data"] = json!("A".repeat(33 * 1024 * 1024));
        }
        messages.push(json!({"role":"user","content":[image,{"type":"text","text":format!("Keep history {index}")}]}));
        if index < 21 {
            messages.push(json!({"role":"assistant","content":"ok"}));
        }
    }
    for stream in [false, true] {
        let body = Bytes::from(json!({"model":"claude-sonnet-4-6","max_tokens":128,"stream":stream,"messages":messages}).to_string());
        for enabled in [false, true] {
            store
                .kiro_image_pruning_enabled
                .store(enabled, Ordering::SeqCst);
            let response = super::super::provider_entry(
                state.clone(),
                Request::builder()
                    .method("POST")
                    .uri("/api/kiro-gateway/v1/messages")
                    .header("x-api-key", "valid-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::CONTENT_LENGTH, body.len())
                    .body(Body::from(body.clone()))
                    .expect("request"),
            )
            .await;
            assert_eq!(
                response.status(),
                if enabled { StatusCode::OK } else { StatusCode::PAYLOAD_TOO_LARGE }
            );
            to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("response body");
        }
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    wait_for_usage_event_count(&store, 4).await;
    let requests = captured.requests.lock().expect("requests");
    assert_eq!(requests.len(), 2, "disabled oversized requests never reach upstream");
    for request in requests.iter() {
        let state = &request.body["conversationState"];
        let history = state["history"].as_array().expect("history");
        let history_images: usize = history
            .iter()
            .map(|message| {
                message["userInputMessage"]["images"]
                    .as_array()
                    .map_or(0, Vec::len)
            })
            .sum();
        let current_images = state["currentMessage"]["userInputMessage"]["images"]
            .as_array()
            .map_or(0, Vec::len);
        assert_eq!(history_images + current_images, 10);
        assert!(history
            .iter()
            .any(|message| message["userInputMessage"]["content"]
                .as_str()
                .is_some_and(|text| text.contains("Keep history 0"))));
    }
    let events = store.usage_events.lock().expect("usage");
    for event in events.iter().filter(|event| event.status_code == 200) {
        let diagnostics: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("JSON");
        assert_eq!(diagnostics["kiro_image_pruning"]["input_images"], 22);
        assert_eq!(diagnostics["kiro_image_pruning"]["retained_images"], 10);
        assert_eq!(diagnostics["kiro_image_pruning"]["removed_images"], 12);
        assert_eq!(diagnostics["kiro_image_pruning"]["within_budget"], true);
        assert!(event
            .request_body_bytes
            .is_some_and(|bytes| bytes > 32 * 1024 * 1024));
    }
}

#[tokio::test]
async fn kiro_upstream_gets_sized_history_and_tool_images_and_usage_keeps_diagnostics() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);
    let store = Arc::new(RecordingControlStore::default());
    let state = super::super::ProviderState::new(store.clone(), static_kiro_route_store());
    let mut messages = Vec::new();
    for index in 0..20 {
        messages.push(json!({"role":"user","content":[image_block()]}));
        let content = if index == 19 {
            json!([{"type":"tool_use","id":"toolu_screen","name":"screenshot","input":{}}])
        } else {
            json!("ok")
        };
        messages.push(json!({"role":"assistant","content":content}));
    }
    messages.push(json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_screen","content":[image_block()]},{"type":"text","text":"Inspect these screenshots."}]}));
    let mut statuses = Vec::new();
    for stream in [false, true] {
        let response = super::super::provider_entry(state.clone(), Request::builder()
            .method("POST").uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key","valid-secret").header(header::CONTENT_TYPE,"application/json")
            .body(Body::from(json!({"model":"claude-sonnet-4-6","max_tokens":128,"messages":messages,"stream":stream,
                "tools":[{"name":"screenshot","description":"Screenshot","input_schema":{"type":"object","properties":{}}}]}).to_string())).expect("request")).await;
        statuses.push(response.status());
        let _body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body");
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    assert_eq!(statuses, vec![StatusCode::OK, StatusCode::OK]);
    wait_for_usage_event_count(&store, 2).await;
    let requests = captured.requests.lock().expect("requests");
    assert_eq!(requests.len(), 2);
    for request in requests.iter() {
        let state = &request.body["conversationState"];
        let mut images = Vec::new();
        for message in state["history"].as_array().expect("history") {
            if let Some(history_images) = message["userInputMessage"]["images"].as_array() {
                images.extend(history_images);
            }
        }
        images.extend(
            state["currentMessage"]["userInputMessage"]["images"]
                .as_array()
                .expect("current images"),
        );
        assert_eq!(images.len(), 21);
        for image in images {
            assert_sized_png(image["source"]["bytes"].as_str().expect("wire image"));
        }
    }
    let events = store.usage_events.lock().expect("events");
    for event in events.iter() {
        let diag: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("JSON");
        assert_eq!(diag["kiro_image_preprocessing"]["image_count"], 21);
        assert_eq!(diag["kiro_image_preprocessing"]["resized_count"], 21);
        assert_eq!(diag["kiro_image_preprocessing"]["input_max_dimension"], 2050);
        assert_eq!(diag["kiro_image_preprocessing"]["output_max_dimension"], 1568);
    }
}

struct LargeImageFetcher;

#[async_trait]
impl super::super::KiroRemoteMediaFetcher for LargeImageFetcher {
    async fn fetch(
        &self,
        _request: super::super::KiroRemoteMediaRequest<'_>,
    ) -> Result<super::super::ResolvedKiroRemoteMedia, super::super::KiroRemoteMediaResolutionError>
    {
        Ok(super::super::ResolvedKiroRemoteMedia {
            media_type: Some("image/png".into()),
            bytes: Bytes::from(
                base64::engine::general_purpose::STANDARD
                    .decode(LARGE_PNG)
                    .expect("fixture"),
            ),
        })
    }
}

#[tokio::test]
async fn resolved_url_image_uses_the_same_preprocessing_as_inline_images() {
    let mut request = serde_json::from_value::<llm_access_kiro::anthropic::types::MessagesRequest>(json!({"model":"claude-opus-4-6","max_tokens":32,"messages":[{"role":"user","content":[{"type":"image","source":{"type":"url","url":"https://example.test/asset.png"}}]}]})).expect("request");
    super::super::resolve_kiro_remote_media_sources_with_fetcher(&mut request, &LargeImageFetcher)
        .await
        .expect("resolve image");
    let normalized = llm_access_kiro::anthropic::image_preprocessing::normalize_kiro_request_async(
        &request,
        "claude-opus-4.6",
    )
    .await
    .expect("preprocess URL image");
    assert_eq!(normalized.image_preprocessing.resized_count, 1);
    assert_sized_png(
        normalized.request.messages[0].content[0]["source"]["data"]
            .as_str()
            .expect("data"),
    );
    let mut inline = request;
    inline.messages[0].content = json!([image_block()]);
    let normalized_inline =
        llm_access_kiro::anthropic::image_preprocessing::normalize_kiro_request_async(
            &inline,
            "claude-opus-4.6",
        )
        .await
        .expect("inline");
    assert_eq!(
        normalized.request.messages[0].content,
        normalized_inline.request.messages[0].content
    );
}
