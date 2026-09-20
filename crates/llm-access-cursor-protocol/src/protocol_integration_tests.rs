//! Provider integrations with the shared wire protocol.
use crate::{
    catalog::catalog_model,
    monitor::{EndpointKind, MonitorHandle},
    openai::{request::*, *},
    server::models::parse_advertised_models,
};
async fn wrap_anthropic_as_responses(
    mut response: axum::response::Response,
    model: &str,
) -> axum::response::Response {
    response
        .extensions_mut()
        .insert(llm_access_managed_protocol::error_policy::ErrorPolicy(
            crate::retry::classify_proxy_error_status,
        ));
    crate::server::responses::wrap_anthropic_as_responses_with_functions(
        response,
        model,
        Default::default(),
    )
    .await
}
use axum::http::StatusCode;
use serde_json::{Value, json};

use crate::server::telemetry::{RequestMonitorGuard, monitor_response_body};
fn advertised_surface_model(id: &str, provider: &str) -> String {
    use llm_access_managed_protocol::registry::ProviderRegistry;
    crate::Registry::new().advertised_surface_model(provider, id)
}
#[test]
fn catalog_marks_cursor_as_responses() {
    let model = catalog_model("cursor-grok-4.6-xhigh-fast", "cursor");
    assert_eq!(
        model["api_backend"], "responses",
        "grok-build official wire is /v1/responses, not Anthropic Messages"
    );
    let fable = catalog_model("claude-fable-5[1m]", "cursor");
    assert_eq!(fable["api_backend"], "responses");
    for id in ["cursor-grok-4.6-high", "claude-fable-5-1-high[1m]", "gpt-6-astra"] {
        let model = catalog_model(id, "cursor");
        assert_eq!(model["supports_backend_search"], true);
        assert_eq!(model["supports_tool_use"], true);
        let request = responses_to_messages(&json!({
            "model": id,
            "input": "search",
            "tools": [{"type": "web_search"}]
        }))
        .unwrap();
        assert_eq!(
            crate::providers::cursor::request::cursor_request_context(&request).web_search_enabled,
            Some(true)
        );
    }
    assert_eq!(catalog_model("grok-4.5", "grok")["supports_backend_search"], false);
    assert_eq!(catalog_model("unknown", "configured")["supports_backend_search"], false);
}

#[test]
fn catalog_marks_grok_as_responses() {
    let model = catalog_model("grok-4.6", "grok");
    assert_eq!(model["api_backend"], "responses");
    assert_eq!(model["context_window"], 500_000);
    assert_eq!(model["model"], "grok-4.6");
    assert_eq!(model["supports_reasoning_effort"], true);
    assert_eq!(model["supports_backend_search"], true);
    assert!(
        model["reasoning_efforts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["value"] == "low")
    );
}

#[test]
fn responses_custom_web_search_function_remains_client_owned() {
    let request = responses_to_messages(&json!({"input":"search","tools":[
        {"type":"function","name":"WebSearch","parameters":{"type":"object","required":["query"]}}
    ]}))
    .unwrap();
    assert!(request.extra["tools"][0].get("type").is_none());
    assert_eq!(request.extra["tools"][0]["name"], "WebSearch");
    assert_eq!(
        crate::providers::cursor::request::cursor_request_context(&request).web_search_enabled,
        Some(false)
    );
    let hosted = responses_to_messages(&json!({"input":"search","tools":[{"type":"web_search"}], "tool_choice":{"type":"web_search"}})).unwrap();
    let context = crate::providers::cursor::request::cursor_request_context(&hosted);
    assert_eq!(context.web_search_enabled, Some(true));
    assert_eq!(context.web_fetch_enabled, Some(true));
    assert!(
        crate::providers::cursor::tool_bridge::advertised_tool_names(&hosted)
            .unwrap()
            .is_empty()
    );
    assert_eq!(hosted.extra["tool_choice"], json!({"type":"tool","name":"web_search"}));
}

#[tokio::test]
async fn cursor_tool_handoff_preserves_usage_provenance_in_responses_sse_and_json() {
    use axum::{Json, response::IntoResponse};

    use crate::providers::cursor::{
        live::{LiveNativeTool, LiveRunEvent, live_sse_response},
        response::{AnthropicJsonAcc, CursorStreamEvent},
        usage::{CursorUsageEstimate, UsageProvenanceHandle},
    };

    for counters in [None, Some((0, 0, 0, 0)), Some((100, 7, 80, 15)), Some((10, 2, 10, 0))] {
        let (monitor, mut completions) = MonitorHandle::with_completion_channel();
        monitor.request_started(
            monitor
                .try_reserve_completion()
                .expect("completion capacity"),
            "usage-tool",
            Some("session".into()),
            EndpointKind::Responses,
        );
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let estimate = CursorUsageEstimate {
            input_tokens: 999_999,
            cache_hit_rate_bps: 7500,
        };
        let mut acc = AnthropicJsonAcc::new(estimate);
        let mut usage = estimate.provenance();
        if let Some((input, output, read, write)) = counters {
            let event = CursorStreamEvent::Usage {
                input_tokens: Some(input),
                output_tokens: Some(output),
                cache_read_tokens: Some(read),
                cache_write_tokens: Some(write),
                reasoning_tokens: Some(0),
            };
            acc.push(&event);
            usage.record(Some(input), Some(output), Some(read), Some(write), Some(0));
            tx.send(Ok(LiveRunEvent::Cursor(event))).await.unwrap();
        }
        let input = json!({"cmd":"fixture-only; never executed"});
        usage.estimated_output_tokens = (input.to_string().len() as u64).div_ceil(4);
        acc.push_native_tool("call_fixture".into(), "exec_command".into(), input.clone());
        tx.send(Ok(LiveRunEvent::NativeToolBatch(vec![LiveNativeTool {
            tool_use_id: "call_fixture".into(),
            name: "exec_command".into(),
            input,
        }])))
        .await
        .unwrap();
        drop(tx);
        let response = live_sse_response(
            rx,
            "msg_fixture".into(),
            "claude-fixture".into(),
            estimate,
            Some((monitor.clone(), "usage-tool".into())),
            false,
        );
        let response = wrap_anthropic_as_responses(response, "claude-fixture").await;
        assert_eq!(response.status(), StatusCode::OK);
        let response = monitor_response_body(
            response,
            RequestMonitorGuard::new(Some(monitor), "usage-tool".into()),
        );
        let bytes = axum::body::to_bytes(response.into_body(), 1_000_000)
            .await
            .unwrap();
        let terminal = String::from_utf8_lossy(&bytes)
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .filter_map(|data| serde_json::from_str::<serde_json::Value>(data).ok())
            .find(|event| event["type"] == "response.completed")
            .unwrap()["response"]
            .clone();
        assert_eq!(terminal["status"], "completed");
        assert_eq!(terminal["usage"], usage.responses_usage());
        assert_eq!(terminal["output"][0]["type"], "function_call");
        assert_eq!(terminal["output"][0]["name"], "exec_command");
        let completion = completions.try_recv().unwrap();
        assert_eq!(completion.input_tokens, usage.uncached_input());
        assert_eq!(completion.cache_read_tokens, usage.cache_read_tokens);
        assert_eq!(completion.cache_write_tokens, usage.cache_write_tokens);
        assert_eq!(completion.usage_provenance.as_ref().unwrap().complete(), counters.is_some());

        let message = acc.into_message_json("msg_fixture", "claude-fixture");
        if counters.is_none() {
            assert_eq!(message["usage"]["cache_read_input_tokens"], 749_999);
            assert_eq!(message["usage"]["input_tokens"], 250_000);
            assert_eq!(terminal["usage"]["estimation"]["input_tokens"], true);
        }
        let handle = UsageProvenanceHandle::default();
        handle.set(usage.clone());
        let mut response = Json(message).into_response();
        response.extensions_mut().insert(handle);
        let response = wrap_anthropic_as_responses(response, "claude-fixture").await;
        let bytes = axum::body::to_bytes(response.into_body(), 1_000_000)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["usage"], terminal["usage"]);
        assert_eq!(json["output"][0]["name"], "exec_command");
    }
}

#[test]
fn configured_advertised_models_are_trimmed_and_deduplicated() {
    assert_eq!(
        parse_advertised_models(" claude-opus-4-7,claude-opus-4-8,claude-opus-4-7, claude-opus-5 ",),
        Some(vec![
            "claude-opus-4-7".to_string(),
            "claude-opus-4-8".to_string(),
            "claude-opus-5".to_string(),
        ])
    );
    assert_eq!(parse_advertised_models(" , , "), None);
    assert_eq!(advertised_surface_model("fable", "cursor"), "claude-fable-5-1[1m]");
    assert_eq!(advertised_surface_model("gpt-5.6-sol", "codex"), "gpt-5.6-sol");
}

#[test]
fn cursor_functions_use_exact_mcp_schemas_and_preserve_public_names_and_call_ids() {
    use crate::{
        openai,
        providers::cursor::{request::claude_local_mcp_tools, tool_bridge::advertised_tool_names},
    };
    let body = json!({"model":"grok-4.6","tool_choice":{"type":"function","name":"read"},
        "tools":[{"type":"function","name":"read","parameters":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}}],
        "input":[{"type":"function_call","call_id":"c1","name":"read","arguments":"{\"path\":\"fixture\"}"},
            {"type":"function_call_output","call_id":"c1","output":"done"}]
    });
    let mut request = openai::responses_to_messages(&body).unwrap();
    let names = prepare_client_functions(&mut request, body.get("tool_choice"));
    assert_eq!(names["mcp__responses__read"], "read");
    assert_eq!(request.extra["tools"][0]["input_schema"], body["tools"][0]["parameters"]);
    assert_eq!(request.extra["tool_choice"]["name"], "mcp__responses__read");
    assert_eq!(request.messages[0].content[0]["name"], "mcp__responses__read");
    assert_eq!(request.messages[0].content[0]["id"], "c1");
    assert_eq!(request.messages[1].content[0]["tool_use_id"], "c1");
    let catalog = claude_local_mcp_tools(&request).unwrap();
    assert_eq!(catalog.tools.len(), 1);
    assert_eq!(catalog.tools[0].name, "mcp__responses__read");
    let allowed = advertised_tool_names(&request).unwrap();
    assert!(!allowed.contains("Read"));
    assert!(!allowed.contains("read"));

    let response = openai::messages_json_to_responses_with_functions(
        &json!({"content":[
            {"type":"tool_use","id":"new_call","name":"mcp__responses__read","input":{"path":"fixture"}}
        ],"stop_reason":"tool_use"}),
        "response",
        "grok-4.6",
        names,
    );
    assert_eq!(response["output"][0]["name"], "read");
    assert_eq!(response["output"][0]["call_id"], "new_call");
    assert_eq!(
        serde_json::from_str::<Value>(response["output"][0]["arguments"].as_str().unwrap())
            .unwrap(),
        json!({"path":"fixture"})
    );
}


mod routing_entitlements {
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use async_trait::async_trait;
    use llm_access_core::{store::ManagedAccountProvider, usage::ModerationFallbackTrace};

    use crate::provider::*;
    struct Lease(Arc<AtomicUsize>);
    impl Drop for Lease {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    struct Pool {
        catalogs: HashMap<String, Arc<[String]>>,
        active_leases: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl ManagedAccountPool for Pool {
        fn candidates(&self, upstream: ManagedAccountProvider) -> Vec<ManagedCredential> {
            let name = match upstream {
                ManagedAccountProvider::Cursor => "cursor-a",
                ManagedAccountProvider::Grok => "grok-a",
                ManagedAccountProvider::GrokBot => "grok-bot-a",
                _ => return Vec::new(),
            };
            vec![ManagedCredential {
                selected_team_id: None,
                upstream,
                account_name: name.into(),
                access_token: "fixture".into(),
                refresh_token: None,
                api_key: None,
                grok_bot_inference_renewal_credential: None,
                expires_at_ms: None,
                issuer: None,
                client_id: None,
                proxy: None,
            }]
        }
        fn model_catalog(&self, name: &str) -> Option<Arc<[String]>> {
            self.catalogs.get(name).cloned()
        }
        fn try_acquire(
            &self,
            _: &str,
        ) -> Result<Arc<dyn ManagedRequestLease>, ManagedAccountPoolError> {
            assert_eq!(
                self.active_leases.fetch_add(1, Ordering::SeqCst),
                0,
                "previous account permit must be released"
            );
            Ok(Arc::new(Lease(Arc::clone(&self.active_leases))))
        }
        async fn refresh(
            &self,
            _: &str,
            _: &str,
        ) -> Result<Option<ManagedCredential>, ManagedAccountPoolError> {
            panic!("test dispatch does not refresh credentials")
        }
    }

    fn managed(catalogs: &[(&str, &[&str])]) -> (ManagedRequestContext, Arc<AtomicUsize>) {
        let active_leases = Arc::new(AtomicUsize::new(0));
        let pool = Pool {
            catalogs: catalogs
                .iter()
                .map(|(account, ids)| {
                    (
                        account.to_string(),
                        ids.iter()
                            .map(|id| id.to_string())
                            .collect::<Vec<_>>()
                            .into(),
                    )
                })
                .collect(),
            active_leases: Arc::clone(&active_leases),
        };
        let context = ManagedRequestContext::new(
            ManagedRouteMetadata {
                key_id: "fallback-key".into(),
                key_name: "fixture".into(),
                account_group_id_at_event: Some("authorized-group".into()),
                route_strategy_at_event: "auto".into(),
                moderation_enabled: false,
            },
            ManagedRequestMetadata {
                moderation_fallback: Some(ModerationFallbackTrace {
                    request_chain: None,
                    trigger: "moderation".into(),
                    invocation_id: "invoke".into(),
                    source_usage_event_id: "source-usage".into(),
                    cursor_usage_event_id: "inner-usage".into(),
                    review_id: "review-id".into(),
                    source_key_id: "source-key".into(),
                    source_provider: "codex".into(),
                }),
                ..Default::default()
            },
            Arc::new(pool),
            Arc::new(()),
        )
        .with_registry(Arc::new(crate::Registry::new()))
        .with_model("grok-4.6", None);
        (context, active_leases)
    }

    fn both() -> (ManagedRequestContext, Arc<AtomicUsize>) {
        managed(&[("cursor-a", &["cursor-grok-4.6-high"]), ("grok-a", &["grok-4.6"])])
    }

    #[test]
    fn availability_uses_account_catalog_and_resolved_effort_not_provider_label() {
        let registry = crate::registry::Registry::new();
        let (ctx, _) = both();
        assert!(
            registry
                .failover_provider("grok-4.6", "cursor", &ctx)
                .is_some()
        );
        assert!(
            registry
                .failover_provider("grok-4.6", "grok", &ctx)
                .is_some()
        );
        assert!(
            registry
                .failover_provider("cursor:grok-4.6", "cursor", &ctx)
                .is_none()
        );
        assert!(
            registry
                .failover_provider("grok:grok-4.6", "grok", &ctx)
                .is_none()
        );
        let (ctx, _) = managed(&[("cursor-a", &["claude-sonnet-5"]), ("grok-a", &["grok-4.6"])]);
        assert!(ctx.candidates(ManagedAccountProvider::Cursor).is_empty());
        assert!(
            registry
                .failover_provider("grok-4.6", "grok", &ctx)
                .is_none()
        );
        let (ctx, _) = managed(&[]);
        assert!(
            registry
                .failover_provider("grok-4.6", "grok", &ctx)
                .is_none(),
            "unknown catalog is not a cross-transport entitlement"
        );
        let (ctx, _) = managed(&[("cursor-a", &["cursor-grok-4.6-low"])]);
        assert!(ctx.candidates(ManagedAccountProvider::Cursor).is_empty());
        let ctx = ctx.with_model("grok-4.6", Some("low".into()));
        assert!(
            registry
                .failover_provider("grok-4.6", "grok", &ctx)
                .is_some()
        );
    }
}

mod error_policy_wire_tests {
    use std::time::Duration;

    use axum::{body::Body, http::Response};

    use super::*;
    use crate::anthropic::json_error;
    #[tokio::test]
    async fn wrap_anthropic_json_502_unpaid_invoice_becomes_429() {
        let response = json_error(
            StatusCode::BAD_GATEWAY,
            "api_error",
            "Connect error 429: ERROR_RATE_LIMITED: You have an unpaid invoice — pay your \
             invoice. [resource_exhausted]",
        );
        let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
        assert_eq!(wrapped.status(), StatusCode::TOO_MANY_REQUESTS);
        let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["type"], "rate_limit_error");
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("unpaid invoice"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn wrap_anthropic_rate_limit_sse_becomes_http_429() {
        let sse = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"model\":",
            "\"cursor-grok-4.5-high-fast\"}}\n\n",
            "event: error\n",
            "data: {\"type\":\"error\",\"error\":{\"type\":\"rate_limit_error\",\"message\":\"\
             Connect error 429: ERROR_RATE_LIMITED: You have an unpaid invoice — pay your \
             invoice. [resource_exhausted]\"}}\n\n",
        );
        let response = Response::builder()
            .status(StatusCode::OK)
            .header(http::header::CONTENT_TYPE, "text/event-stream")
            .body(Body::from(sse))
            .unwrap();
        let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
        assert_eq!(
            wrapped.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "grok-build treats streamed server_error as HTTP 500 'our side'"
        );
        let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["type"], "rate_limit_error");
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("unpaid invoice"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn wrap_anthropic_json_502_geo_block_becomes_403() {
        let response = json_error(
            StatusCode::BAD_GATEWAY,
            "api_error",
            "Connect error 502: ERROR_OPENAI: This model is not available in your country or \
             region [internal]",
        );
        let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
        assert_eq!(wrapped.status(), StatusCode::FORBIDDEN);
        let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["type"], "permission_error");
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("country or region"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn wrap_anthropic_json_502_unsupported_region_zh_becomes_403() {
        let response = json_error(
            StatusCode::BAD_GATEWAY,
            "api_error",
            "Connect error 502: 不支持的国家/区域 [internal]",
        );
        let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
        assert_eq!(wrapped.status(), StatusCode::FORBIDDEN);
        let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["type"], "permission_error");
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("不支持的国家/区域"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn wrap_anthropic_geo_sse_becomes_http_403() {
        let sse = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"model\":",
            "\"cursor-grok-4.5-high-fast\"}}\n\n",
            "event: error\n",
            "data: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"Connect \
             error 502: This model is not available in your country or region [internal]\"}}\n\n",
        );
        let response = Response::builder()
            .status(StatusCode::OK)
            .header(http::header::CONTENT_TYPE, "text/event-stream")
            .body(Body::from(sse))
            .unwrap();
        let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
        assert_eq!(wrapped.status(), StatusCode::FORBIDDEN);
        let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["type"], "permission_error");
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("country or region"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn wrap_anthropic_delayed_geo_sse_becomes_http_403() {
        let first = "event: message_start\ndata: \
                     {\"type\":\"message_start\",\"message\":{\"model\":\"cursor-grok-4.\
                     5-high-fast\"}}\n\n";
        let second = "event: error\ndata: \
                      {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"Connect \
                      error 502: This model is not available in your country or region \
                      [internal]\"}}\n\n";
        let (tx, rx) = tokio::sync::mpsc::channel::<bytes::Bytes>(2);
        tokio::spawn(async move {
            let _ = tx.send(bytes::Bytes::from(first)).await;
            tokio::time::sleep(Duration::from_millis(400)).await;
            let _ = tx.send(bytes::Bytes::from(second)).await;
        });
        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv()
                .await
                .map(|chunk| (Ok::<_, std::convert::Infallible>(chunk), rx))
        });
        let response = Response::builder()
            .status(StatusCode::OK)
            .header(http::header::CONTENT_TYPE, "text/event-stream")
            .body(Body::from_stream(stream))
            .unwrap();
        let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
        assert_eq!(
            wrapped.status(),
            StatusCode::FORBIDDEN,
            "pre-output geo errors after message_start must still become HTTP 403, not streamed \
             200"
        );
        let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["type"], "permission_error");
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("country or region"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn rewrite_preserves_retry_after_when_status_stays_429() {
        let response = Response::builder()
            .status(StatusCode::TOO_MANY_REQUESTS)
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::RETRY_AFTER, "7")
            .body(Body::from(
                r#"{"type":"error","error":{"type":"rate_limit_error","message":"You have an unpaid invoice"}}"#,
            ))
            .unwrap();
        let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
        assert_eq!(wrapped.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            wrapped
                .headers()
                .get(http::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()),
            Some("7"),
            "grok-build honors Retry-After on 429"
        );
    }

    #[tokio::test]
    async fn rewrite_preserves_retry_after_when_502_invoice_becomes_429() {
        let response = Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::RETRY_AFTER, "5")
            .body(Body::from(
                r#"{"type":"error","error":{"type":"api_error","message":"Connect error 429: You have an unpaid invoice"}}"#,
            ))
            .unwrap();
        let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
        assert_eq!(wrapped.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            wrapped
                .headers()
                .get(http::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()),
            Some("5")
        );
    }

    #[tokio::test]
    async fn rewrite_classifies_detail_only_cursor_error() {
        let response = Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"type":"error","error":{"type":"api_error","message":"Cursor upstream HTTP 502","detail":"Cursor error 429: ERROR_RESOURCE_EXHAUSTED: provider unavailable [resource_exhausted]"}}"#,
            ))
            .unwrap();
        let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
        assert_eq!(
            wrapped.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "detail-only Cursor status must not remain a generic 502"
        );
        let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("ERROR_RESOURCE_EXHAUSTED"),
            "detail text must be preserved: {body}"
        );
    }

    #[tokio::test]
    async fn rewrite_classifies_detail_only_ambiguous_error_as_conflict() {
        let response = Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"type":"error","error":{"type":"api_error","message":"Cursor upstream HTTP 502","detail":"Cursor stream produced no useful progress; upstream transport remained live, so completion is ambiguous"}}"#,
            ))
            .unwrap();
        let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
        assert_eq!(
            wrapped.status(),
            StatusCode::CONFLICT,
            "detail-only acceptance ambiguity must become HTTP 409"
        );
    }

    #[tokio::test]
    async fn wrap_anthropic_live_open_timeout_sse_becomes_http_409() {
        let sse = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"model\":",
            "\"cursor-grok-4.5-high-fast\"}}\n\n",
            "event: error\n",
            "data: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"Cursor \
             error 504: Cursor live open timed out after 20s\"}}\n\n",
        );
        let response = Response::builder()
            .status(StatusCode::OK)
            .header(http::header::CONTENT_TYPE, "text/event-stream")
            .body(Body::from(sse))
            .unwrap();
        let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
        assert_eq!(
            wrapped.status(),
            StatusCode::CONFLICT,
            "ambiguous live open must be JSON 409 before SSE 200, not grok 500"
        );
        let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["type"], "invalid_request_error");
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("timed out after 20s"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn wrap_anthropic_late_ambiguous_completion_is_non_retryable_after_http_200() {
        let first = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"model\":\"cursor-grok-4.\
             6-xhigh-fast\"}}\n\n",
            "event: ping\n",
            "data: {\"type\":\"ping\"}\n\n",
        );
        let second = concat!(
            "event: error\n",
            "data: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"Cursor \
             stream produced no useful progress; upstream transport remained live, so completion \
             is ambiguous\"}}\n\n",
        );
        let (tx, rx) = tokio::sync::mpsc::channel::<bytes::Bytes>(2);
        tokio::spawn(async move {
            let _ = tx.send(bytes::Bytes::from(first)).await;
            tokio::time::sleep(Duration::from_millis(25)).await;
            let _ = tx.send(bytes::Bytes::from(second)).await;
        });
        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv()
                .await
                .map(|chunk| (Ok::<_, std::convert::Infallible>(chunk), rx))
        });
        let response = Response::builder()
            .status(StatusCode::OK)
            .header(http::header::CONTENT_TYPE, "text/event-stream")
            .body(Body::from_stream(stream))
            .unwrap();

        let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.6-xhigh-fast").await;
        assert_eq!(
            wrapped.status(),
            StatusCode::OK,
            "HTTP status is immutable once keepalive streaming has begun"
        );
        let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8(bytes.to_vec()).unwrap();
        assert!(text.contains("\"type\":\"response.failed\""), "{text}");
        assert!(text.contains("\"code\":\"invalid_request\""), "{text}");
        assert!(
            !text.contains("\"code\":\"server_error\""),
            "late ambiguity must not enter grok-build's retryable HTTP-500 path: {text}"
        );
    }
}

#[test]
fn anthropic_to_responses_geo_block_is_not_server_error() {
    let mut translator =
        AnthropicToResponses::new("resp_geo".into(), "cursor-grok-4.5-high-fast".into())
            .with_error_policy(llm_access_managed_protocol::error_policy::ErrorPolicy(
                crate::retry::classify_proxy_error_status,
            ));
    let bytes = translator.push(
            br#"event: message_start
data: {"type":"message_start","message":{"model":"cursor-grok-4.5-high-fast"}}

event: error
data: {"type":"error","error":{"type":"api_error","message":"Connect error 502: This model is not available in your country or region [internal]"}}

"#,
        );
    let text = String::from_utf8(bytes).unwrap();
    assert!(text.contains("country or region"), "geo text must reach grok-build: {text}");
    assert!(
        !text.contains("\"code\":\"server_error\"") && !text.contains("\"code\": \"server_error\""),
        "geo blocks must not become Responses server_error (HTTP 500): {text}"
    );
    assert_eq!(
        translator.http_error_status(),
        Some(403),
        "pre-output geo 502 must surface as HTTP 403, not 500"
    );
}

#[test]
fn anthropic_to_responses_ambiguous_live_open_is_http_409() {
    let mut translator =
        AnthropicToResponses::new("resp_open".into(), "cursor-grok-4.5-high-fast".into())
            .with_error_policy(llm_access_managed_protocol::error_policy::ErrorPolicy(
                crate::retry::classify_proxy_error_status,
            ));
    translator.push(
            br#"event: message_start
data: {"type":"message_start","message":{"model":"cursor-grok-4.5-high-fast"}}

event: error
data: {"type":"error","error":{"type":"api_error","message":"Cursor error 504: Cursor live open timed out after 20s"}}

"#,
        );
    assert_eq!(
        translator.http_error_status(),
        Some(409),
        "pre-output live-open timeout must be JSON 409, not streamed 500: {:?}",
        translator.http_error_status()
    );
}

#[test]
fn anthropic_to_responses_ambiguous_live_completion_is_http_409() {
    let mut translator =
        AnthropicToResponses::new("resp_stall".into(), "cursor-grok-4.6-xhigh-fast".into())
            .with_error_policy(llm_access_managed_protocol::error_policy::ErrorPolicy(
                crate::retry::classify_proxy_error_status,
            ));
    translator.push(
            br#"event: message_start
data: {"type":"message_start","message":{"model":"cursor-grok-4.6-xhigh-fast"}}

event: error
data: {"type":"error","error":{"type":"api_error","message":"Cursor stream produced no useful progress; upstream transport remained live, so completion is ambiguous"}}

"#,
        );
    assert_eq!(
        translator.http_error_status(),
        Some(409),
        "pre-output ambiguous completion must be JSON 409 on its first response"
    );
}
