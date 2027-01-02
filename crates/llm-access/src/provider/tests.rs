mod kiro_native_tools;
mod kiro_stable;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use axum::{
    body::{to_bytes, Body, Bytes},
    extract::State,
    http::{header, HeaderMap, Request, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use base64::Engine as _;
use futures_util::StreamExt as _;
use llm_access_core::{
    headers::extract_header_value as header_value,
    provider::RouteStrategy,
    store::{
        AdminKey, AdminKeyPatch, AdminKeyStore, AdminKiroModelProfile, AdminKiroStatusCacheUpdate,
        AdminModerationBannedSessionPageQuery, AdminModerationKeywordPageQuery, AdminPageRequest,
        AdminRuntimeConfig, AuthenticatedKey, ControlStore, EmptyProviderRouteStore,
        ModerationAllowlistKeyword, ModerationAllowlistKeywordsPage, ModerationBannedSession,
        ModerationBannedSessionDetail, ModerationBannedSessionsPage, ModerationCategory,
        ModerationKeyword, ModerationKeywordImportOutcome, ModerationKeywordsPage,
        ModerationRuntimeSnapshot, NewAdminKey, NewModerationAllowlistKeyword,
        NewModerationBannedSession, NewModerationCategory, NewModerationKeyword,
        ProviderAnthropicUpstreamResolution, ProviderAnthropicUpstreamRoute,
        ProviderKiroAuthUpdate, ProviderKiroRoute, ProviderProxyConfig, ProviderRouteStore,
        KIRO_MODEL_PROFILE_KIND_CUSTOM,
    },
    usage::{UsageRetryDetails, UsageStreamDetails},
};
use serde_json::json;
use tokio::sync::Notify;

mod kiro_claude_auto;
mod kiro_credit_input_floor;
mod kiro_decision;
mod kiro_images;
mod kiro_low_load;
mod kiro_safeguards;
mod kiro_safeguards_live;
mod local_probe;

use super::ProviderDispatcher;

const SAMPLE_PNG_BASE64: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+ip1sAAAAASUVORK5CYII=";

mod key_fallback;
mod kiro_hosted_search;
mod kiro_media_alignment;
mod stream_completion;
mod thinking_guard_fallback;

const SAMPLE_PNG_BYTES: &[u8] = &[
    137, 80, 78, 71, 13, 10, 26, 10, 0, 0, 0, 13, 73, 72, 68, 82, 0, 0, 0, 1, 0, 0, 0, 1, 8, 4, 0,
    0, 0, 181, 28, 12, 2, 0, 0, 0, 11, 73, 68, 65, 84, 120, 218, 99, 252, 255, 31, 0, 3, 3, 2, 0,
    239, 162, 167, 91, 0, 0, 0, 0, 73, 69, 78, 68, 174, 66, 96, 130,
];



fn distinct_sample_png_base64(index: usize) -> String {
    let mut bytes = SAMPLE_PNG_BYTES.to_vec();
    bytes.push((index & 0xff) as u8);
    base64::engine::general_purpose::STANDARD.encode(bytes)
}


#[derive(Debug)]
struct StaticRemoteMediaFetcher {
    media_type: &'static str,
    bytes: &'static [u8],
}

impl super::KiroRemoteMediaFetcher for StaticRemoteMediaFetcher {
    async fn fetch(
        &self,
        request: super::KiroRemoteMediaRequest<'_>,
    ) -> Result<super::ResolvedKiroRemoteMedia, super::KiroRemoteMediaResolutionError> {
        assert!(request.url.starts_with("https://example.test/asset"));
        Ok(super::ResolvedKiroRemoteMedia {
            media_type: Some(self.media_type.to_string()),
            bytes: super::Bytes::from_static(self.bytes),
        })
    }
}

#[tokio::test]
async fn kiro_remote_image_aliases_cannot_widen_network_resolution() {
    let alias = json!({"type":"image_url","image_url":{"url":"https://example.test/asset"}});
    let mut payload=serde_json::from_value::<llm_access_kiro::anthropic::types::MessagesRequest>(json!({
        "model":"claude-sonnet-4-6","max_tokens":64,
        "messages":[{"role":"user","content":[alias,{"type":"tool_result","tool_use_id":"s","content":[alias]}]}]
    })).expect("fixture");
    super::kiro_media::normalize_network_image_aliases(&mut payload);
    let mut disabled = payload.clone();
    assert_eq!(super::strip_kiro_remote_media_sources(&mut disabled).len(), 1);
    assert_eq!(disabled.messages[0].content[0]["content"][0], alias);
    super::resolve_kiro_remote_media_sources_with_fetcher(
        &mut payload,
        &StaticRemoteMediaFetcher {
            media_type: "image/png",
            bytes: SAMPLE_PNG_BYTES,
        },
    )
    .await
    .expect("mock fetch");
    assert_eq!(payload.messages[0].content[0]["source"]["type"], "base64");
    assert_eq!(payload.messages[0].content[1]["content"][0], alias);
}

#[tokio::test]
async fn kiro_remote_media_resolver_rewrites_url_image_sources() {
    let mut payload = serde_json::from_value::<llm_access_kiro::anthropic::types::MessagesRequest>(
            json!({
                "model": "claude-sonnet-4-6",
                "max_tokens": 128,
                "messages": [{
                    "role": "user",
                    "content": [
                        {"type": "image", "source": {"type": "url", "url": "https://example.test/asset"}},
                        {"type": "text", "text": "Describe it"}
                    ]
                }]
            }),
        )
        .expect("request payload");

    super::resolve_kiro_remote_media_sources_with_fetcher(
        &mut payload,
        &StaticRemoteMediaFetcher {
            media_type: "image/png",
            bytes: SAMPLE_PNG_BYTES,
        },
    )
    .await
    .expect("remote media should resolve");

    let source = &payload.messages[0].content[0]["source"];
    assert_eq!(source["type"], "base64");
    assert_eq!(source["media_type"], "image/png");
    assert_eq!(source["data"], SAMPLE_PNG_BASE64);
}

#[tokio::test]
async fn kiro_remote_media_resolver_rewrites_url_pdf_documents() {
    let mut payload =
        serde_json::from_value::<llm_access_kiro::anthropic::types::MessagesRequest>(json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 128,
            "messages": [{
                "role": "user",
                "content": [{
                    "type": "document",
                    "source": {"type": "url", "url": "https://example.test/asset"}
                }]
            }]
        }))
        .expect("request payload");

    super::resolve_kiro_remote_media_sources_with_fetcher(
        &mut payload,
        &StaticRemoteMediaFetcher {
            media_type: "application/pdf",
            bytes: b"%PDF-1.4",
        },
    )
    .await
    .expect("remote PDF should resolve");

    let source = &payload.messages[0].content[0]["source"];
    assert_eq!(source["type"], "base64");
    assert_eq!(source["media_type"], "application/pdf");
    assert_eq!(source["data"], "JVBERi0xLjQ=");
}

#[tokio::test]
async fn kiro_remote_media_resolver_rewrites_url_markdown_documents() {
    let mut payload =
        serde_json::from_value::<llm_access_kiro::anthropic::types::MessagesRequest>(json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 128,
            "messages": [{
                "role": "user",
                "content": [{
                    "type": "document",
                    "source": {"type": "url", "url": "https://example.test/asset.md"}
                }]
            }]
        }))
        .expect("request payload");

    super::resolve_kiro_remote_media_sources_with_fetcher(
        &mut payload,
        &StaticRemoteMediaFetcher {
            media_type: "text/markdown",
            bytes: b"# Heading\n\nbody",
        },
    )
    .await
    .expect("remote markdown should resolve");

    let source = &payload.messages[0].content[0]["source"];
    assert_eq!(source["type"], "text");
    assert_eq!(source["media_type"], "text/markdown");
    assert_eq!(source["data"], "# Heading\n\nbody");
}

#[test]
fn strip_kiro_remote_media_sources_returns_sanitized_source_details() {
    let mut payload =
        serde_json::from_value::<llm_access_kiro::anthropic::types::MessagesRequest>(json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 128,
            "messages": [{
                "role": "user",
                "content": [
                    {
                        "type": "image",
                        "source": {
                            "type": "url",
                            "url": "https://example.test/asset.png?token=secret"
                        }
                    },
                    {
                        "type": "document",
                        "source": {
                            "type": "url",
                            "url": "https://example.test/files/spec.pdf#page=1"
                        }
                    },
                    {"type": "text", "text": "Describe it"}
                ]
            }]
        }))
        .expect("request payload");

    let removed = super::strip_kiro_remote_media_sources(&mut payload);

    assert_eq!(removed.len(), 2);
    assert_eq!(removed[0].message_index, 0);
    assert_eq!(removed[0].block_index, 0);
    assert_eq!(removed[0].block_type, "image");
    assert_eq!(removed[0].url_summary, "https://example.test/asset.png");
    assert_eq!(removed[1].block_index, 1);
    assert_eq!(removed[1].block_type, "document");
    assert_eq!(removed[1].url_summary, "https://example.test/files/spec.pdf");
    assert_eq!(payload.messages[0].content, json!([{ "type": "text", "text": "Describe it" }]));
}

#[tokio::test]
async fn kiro_dispatch_ignores_url_media_when_key_remote_resolution_disabled() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let state = super::ProviderState::new(Arc::new(TestStore), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                serde_json::json!({
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{
                        "role": "user",
                        "content": [
                            {
                                "type": "image",
                                "source": {
                                    "type": "url",
                                    "url": "https://example.test/asset.png"
                                }
                            },
                            {"type": "text", "text": "Describe it"}
                        ]
                    }]
                })
                .to_string(),
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 1);
    let current = &requests[0].body["conversationState"]["currentMessage"]["userInputMessage"];
    assert_eq!(
        current["content"],
        concat!(
            "<thinking_mode>adaptive</thinking_mode>",
            "<thinking_effort>medium</thinking_effort>\n",
            "Describe it"
        )
    );
    let images_empty = current["images"]
        .as_array()
        .map(|images| images.is_empty())
        .unwrap_or(true);
    assert!(images_empty);
}

#[test]
fn normalized_kiro_messages_path_accepts_root_anthropic_messages() {
    assert_eq!(super::normalized_kiro_messages_path("/v1/messages"), Some("/v1/messages"));
}

#[test]
fn normalized_kiro_messages_path_accepts_cc_messages() {
    assert_eq!(
        super::normalized_kiro_messages_path("/api/kiro-gateway/cc/v1/messages"),
        Some("/cc/v1/messages")
    );
}


fn captured_json_bytes(raw: &'static str) -> axum::body::Bytes {
    axum::body::Bytes::from_static(raw.as_bytes())
}

async fn assert_provider_neutral_json_error(
    response: Response,
    status: StatusCode,
    error_type: &str,
    message: &str,
) -> String {
    assert_eq!(response.status(), status);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let raw = String::from_utf8(body.to_vec()).expect("utf8 response");
    let body = serde_json::from_str::<serde_json::Value>(&raw).expect("json response");
    assert_eq!(body["error"]["type"], error_type);
    assert_eq!(without_usage_id(body.clone())["error"]["message"], message);
    assert!(!raw.to_ascii_lowercase().contains("kiro"));
    raw
}

#[derive(Default)]
pub(super) struct TestStore;

impl llm_access_core::store::native::ControlStore for TestStore {
    async fn authenticate_bearer_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        let (key_id, key_name, provider_type, protocol_family, status) = match secret {
            "valid-secret" => ("key-1", "test-key", "kiro", "anthropic", "active"),
            "paused-secret" => ("key-1", "test-key", "kiro", "anthropic", "paused"),
            "exhausted-kiro-secret" => {
                ("key-3", "exhausted-kiro-key", "kiro", "anthropic", "active")
            },
            _ => return Ok(None),
        };
        let billable_tokens_used =
            if secret=="exhausted-kiro-secret" {
                100
            } else {
                0
            };
        Ok(Some(AuthenticatedKey {
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            key_id: key_id.to_string(),
            key_name: key_name.to_string(),
            provider_type: provider_type.to_string(),
            protocol_family: protocol_family.to_string(),
            status: status.to_string(),
            quota_billable_limit: 100,
            billable_tokens_used,
            moderation_fallback_enabled: false,
            fallback: Default::default(),
            cursor_cache_hit_rate_bps: 0,
            reasoning_effort: Default::default(),
            reasoning_mode: Default::default(),
            full_request_logging_enabled: false,
            kiro_thinking_guard_enabled: false,
            kiro_context_compaction_enabled: false,
            kiro_claude_auto_approve_enabled: false,
            kiro_image_pruning_enabled: false,
            kiro_low_load_routing_enabled: true,
        }))
    }

    async fn apply_usage_rollup(
        &self,
        _event: &llm_access_core::usage::UsageEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }


    async fn record_anthropic_upstream_channel_usage(
        &self,
        _channel_name: &str,
        _delta: llm_access_core::store::AnthropicUpstreamChannelUsageDelta,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

#[derive(Default)]
struct FailingStore;

impl llm_access_core::store::native::ControlStore for FailingStore {
    async fn authenticate_bearer_secret(
        &self,
        _secret: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        Err(anyhow::anyhow!("store unavailable"))
    }

    async fn apply_usage_rollup(
        &self,
        _event: &llm_access_core::usage::UsageEvent,
    ) -> anyhow::Result<()> {
        Ok(())
    }


    async fn record_anthropic_upstream_channel_usage(
        &self,
        _channel_name: &str,
        _delta: llm_access_core::store::AnthropicUpstreamChannelUsageDelta,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

struct StaticAdminConfigStore {
    config: AdminRuntimeConfig,
}

struct StaticReviewAdminKeyStore {
    key: AdminKey,
}

impl llm_access_core::store::native::AdminKeyStore for StaticReviewAdminKeyStore {
    async fn list_admin_keys(&self) -> anyhow::Result<Vec<AdminKey>> {
        Ok(vec![self.key.clone()])
    }

    async fn get_admin_key(&self, key_id: &str) -> anyhow::Result<Option<AdminKey>> {
        Ok((key_id == self.key.id).then(|| self.key.clone()))
    }

    async fn list_admin_keys_page(
        &self,
        _provider_type: Option<&str>,
        page: AdminPageRequest,
    ) -> anyhow::Result<llm_access_core::store::AdminKeysPage> {
        Ok(llm_access_core::store::AdminKeysPage {
            keys: vec![self.key.clone()],
            summary: llm_access_core::store::AdminKeysSummary::default(),
            total: 1,
            limit: page.limit,
            offset: page.offset,
            has_more: false,
        })
    }

    async fn find_admin_key_referencing_account_group(
        &self,
        _provider_type: &str,
        _group_id: &str,
    ) -> anyhow::Result<Option<AdminKey>> {
        Ok(None)
    }

    async fn create_admin_key(&self, _key: NewAdminKey) -> anyhow::Result<AdminKey> {
        anyhow::bail!("not supported in test")
    }

    async fn patch_admin_key(
        &self,
        _key_id: &str,
        _patch: AdminKeyPatch,
    ) -> anyhow::Result<Option<AdminKey>> {
        Ok(None)
    }

    async fn delete_admin_key(&self, _key_id: &str) -> anyhow::Result<Option<AdminKey>> {
        Ok(None)
    }
}

async fn test_review_admin_key() -> AdminKey {
    let mut key=llm_access_core::store::EmptyAdminKeyStore
        .create_admin_key(NewAdminKey {
            kiro_context_compaction_enabled: false,
            kiro_claude_auto_approve_enabled: false,
            kiro_image_pruning_enabled: false,
            kiro_low_load_routing_enabled: true,
            fallback: Default::default(),
            cursor_cache_hit_rate_bps: 0,
            reasoning_effort: Default::default(),
            reasoning_mode: Default::default(),
            id: "review-key".to_string(),
            name: "review-key".to_string(),
            secret: "review-secret".to_string(),
            key_hash: "test-hash".to_string(),
            provider_type:"kiro".into(), protocol_family:"anthropic".into(),
            public_visible: false,
            quota_billable_limit: 1_000,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            created_at_ms: 1,
        })
        .await
        .expect("build review admin key");
    key.moderation_enabled = false;
    key.kiro_thinking_guard_enabled = false;
    key
}

impl llm_access_core::store::native::AdminConfigStore for StaticAdminConfigStore {
    async fn get_admin_runtime_config(&self) -> anyhow::Result<AdminRuntimeConfig> {
        Ok(self.config.clone())
    }

    async fn update_admin_runtime_config(
        &self,
        config: AdminRuntimeConfig,
    ) -> anyhow::Result<AdminRuntimeConfig> {
        Ok(config)
    }
}

#[derive(Default)]
struct CapturingDispatcher {
    seen: Mutex<Vec<(String, String)>>,
}

#[derive(Default)]
struct BlockingDispatcher {
    entered: Notify,
    release: Notify,
}

#[derive(Clone)]
struct StaticRouteStore {
    kiro_route: ProviderKiroRoute,
}

impl llm_access_core::store::native::ProviderRouteStore for StaticRouteStore {
    async fn resolve_kiro_route(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok(Some(self.kiro_route.clone()))
    }

    async fn resolve_kiro_account_route(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        if self.kiro_route.account_name == account_name {
            Ok(Some(self.kiro_route.clone()))
        } else {
            Ok(None)
        }
    }

    async fn save_kiro_auth_update(&self, _update: ProviderKiroAuthUpdate) -> anyhow::Result<()> {
        Ok(())
    }
}

#[derive(Clone)]
struct StaticKiroWithAnthropicRouteStore {
    kiro_route: ProviderKiroRoute,
    anthropic_pool_mode: String,
    anthropic_model_channel_preferences: std::collections::BTreeMap<String, String>,
    anthropic_routes: Vec<ProviderAnthropicUpstreamRoute>,
}

impl llm_access_core::store::native::ProviderRouteStore for StaticKiroWithAnthropicRouteStore {
    async fn resolve_kiro_account_route(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok((self.kiro_route.account_name == account_name).then(|| self.kiro_route.clone()))
    }

    async fn resolve_kiro_route(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok(Some(self.kiro_route.clone()))
    }

    async fn resolve_kiro_route_candidates(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<llm_access_core::store::KiroRouteResolveReport> {
        Ok(llm_access_core::store::KiroRouteResolveReport::from_routes(vec![self
            .kiro_route
            .clone()]))
    }

    async fn resolve_anthropic_upstream_resolution(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<ProviderAnthropicUpstreamResolution> {
        Ok(ProviderAnthropicUpstreamResolution {
            pool_mode: self.anthropic_pool_mode.clone(),
            model_channel_preferences: self.anthropic_model_channel_preferences.clone(),
            routes: self.anthropic_routes.clone(),
            kiro_snapshot_timing: Default::default(),
        })
    }

    async fn save_kiro_auth_update(&self, _update: ProviderKiroAuthUpdate) -> anyhow::Result<()> {
        Ok(())
    }
}





#[derive(Clone)]
struct StaticMultiKiroRouteStore {
    kiro_routes: Vec<ProviderKiroRoute>,
}

impl llm_access_core::store::native::ProviderRouteStore for StaticMultiKiroRouteStore {
    async fn resolve_kiro_route(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok(self.kiro_routes.first().cloned())
    }

    async fn resolve_kiro_route_candidates(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<llm_access_core::store::KiroRouteResolveReport> {
        Ok(llm_access_core::store::KiroRouteResolveReport::from_routes(self.kiro_routes.clone()))
    }

    async fn resolve_kiro_account_route(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok(self
            .kiro_routes
            .iter()
            .find(|route| route.account_name == account_name)
            .cloned())
    }

    async fn save_kiro_auth_update(&self, _update: ProviderKiroAuthUpdate) -> anyhow::Result<()> {
        Ok(())
    }
}



#[derive(Clone)]
struct CapturingKiroStatusRouteStore {
    route: Arc<Mutex<ProviderKiroRoute>>,
    updates: Arc<Mutex<Vec<AdminKiroStatusCacheUpdate>>>,
}

impl llm_access_core::store::native::ProviderRouteStore for CapturingKiroStatusRouteStore {
    async fn resolve_kiro_route(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok(Some(self.route.lock().expect("route").clone()))
    }

    async fn save_kiro_auth_update(&self, _update: ProviderKiroAuthUpdate) -> anyhow::Result<()> {
        Ok(())
    }


    async fn save_kiro_status_cache_update(
        &self,
        update: AdminKiroStatusCacheUpdate,
    ) -> anyhow::Result<()> {
        {
            let mut route = self.route.lock().expect("route");
            route.cached_status = Some(update.cache.status.clone());
            route.cached_remaining_credits =
                update.balance.as_ref().map(|balance| balance.remaining);
            route.routing_identity = update
                .balance
                .as_ref()
                .and_then(|balance| balance.user_id.clone())
                .unwrap_or_else(|| route.account_name.clone());
            route.cached_balance = update.balance.clone();
            route.cached_cache = Some(update.cache.clone());
        }
        self.updates.lock().expect("updates").push(update);
        Ok(())
    }
}



#[derive(Debug, Default)]
struct CapturedKiroUpstream {
    requests: Mutex<Vec<CapturedKiroRequest>>,
    model_fallback_headers: Mutex<Vec<String>>,
    delayed_headers_attempts: AtomicUsize,
    stream_idle_attempts: AtomicUsize,
}

#[derive(Debug)]
struct CapturedKiroRequest {
    path: String,
    authorization: Option<String>,
    user_agent: Option<String>,
    x_amz_user_agent: Option<String>,
    host: Option<String>,
    token_type: Option<String>,
    redirect_for_internal: Option<String>,
    agent_mode: Option<String>,
    opt_out: Option<String>,
    body: serde_json::Value,
}

#[derive(Debug, Default)]
struct CapturedAnthropicUpstream {
    request_count: Mutex<usize>,
    headers: Mutex<Vec<HeaderMap>>,
    bodies: Mutex<Vec<serde_json::Value>>,
}

#[derive(Default)]
pub(super) struct RecordingControlStore {
    reasoning_mode: llm_access_core::store::KeyReasoningMode,
    // Exercise cancellation after the store has accepted a usage write.
    usage_write_started: Option<Arc<Notify>>,
    usage_write_gate: Option<Arc<tokio::sync::Semaphore>>,
    pub(super) usage_events: Mutex<Vec<llm_access_core::usage::UsageEvent>>,
    moderation_snapshot: Mutex<ModerationRuntimeSnapshot>,
    moderation_categories: Mutex<Vec<ModerationCategory>>,
    moderation_records: Mutex<Vec<NewModerationBannedSession>>,
    anthropic_channel_errors: Mutex<Vec<(String, String)>>,
    moderation_fallback_enabled: AtomicBool,
    fallback: Mutex<llm_access_core::store::FallbackConfig>,
    kiro_thinking_guard_enabled: AtomicBool,
    kiro_context_compaction_enabled: AtomicBool,
    kiro_claude_auto_approve_enabled: AtomicBool,
    kiro_image_pruning_enabled: AtomicBool,
}

impl llm_access_core::store::native::ControlStore for RecordingControlStore {
    async fn authenticate_bearer_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        let (key_id, key_name, provider_type, protocol_family) = match secret {
            "valid-secret" => ("key-kiro-usage", "kiro-usage-key", "kiro", "anthropic"),
            "review-secret"=>("review-key", "review-key", "kiro", "anthropic"),
            _ => return Ok(None),
        };
        let mut fallback = self.fallback.lock().expect("fallback").clone();
        if secret == "review-secret" && fallback.sol_pool_fallback {
            fallback = Default::default();
            fallback.review_pool = Some(Default::default());
        }
        Ok(Some(AuthenticatedKey {
            request_max_concurrency: Some(1),
            request_min_start_interval_ms:None,
            key_id: key_id.to_string(),
            key_name: key_name.to_string(),
            provider_type: provider_type.to_string(),
            protocol_family: protocol_family.to_string(),
            status: "active".to_string(),
            quota_billable_limit: 1000,
            billable_tokens_used: 0,
            moderation_fallback_enabled: self.moderation_fallback_enabled.load(Ordering::SeqCst),
            fallback,
            cursor_cache_hit_rate_bps: 0,
            reasoning_effort: Default::default(),
            reasoning_mode: self.reasoning_mode,
            full_request_logging_enabled:false,
            kiro_low_load_routing_enabled: true,
            kiro_thinking_guard_enabled: secret != "review-secret"
                && self.kiro_thinking_guard_enabled.load(Ordering::SeqCst),
            kiro_context_compaction_enabled: self
                .kiro_context_compaction_enabled
                .load(Ordering::SeqCst),
            kiro_claude_auto_approve_enabled: self
                .kiro_claude_auto_approve_enabled
                .load(Ordering::SeqCst),
            kiro_image_pruning_enabled: self.kiro_image_pruning_enabled.load(Ordering::SeqCst),
        }))
    }

    async fn apply_usage_rollup(
        &self,
        event: &llm_access_core::usage::UsageEvent,
    ) -> anyhow::Result<()> {
        self.usage_events
            .lock()
            .expect("usage events")
            .push(event.clone());
        if let Some(started) = &self.usage_write_started {
            started.notify_one();
        }
        if let Some(gate) = &self.usage_write_gate {
            gate.acquire().await.expect("usage write gate").forget();
        }
        Ok(())
    }


    async fn record_anthropic_upstream_channel_usage(
        &self,
        _channel_name: &str,
        _delta: llm_access_core::store::AnthropicUpstreamChannelUsageDelta,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    async fn record_anthropic_upstream_channel_error(
        &self,
        channel_name: &str,
        error: &str,
        _occurred_at_ms: i64,
    ) -> anyhow::Result<()> {
        self.anthropic_channel_errors
            .lock()
            .expect("channel errors")
            .push((channel_name.to_string(), error.to_string()));
        Ok(())
    }
}

impl llm_access_core::store::native::AdminModerationStore for RecordingControlStore {
    async fn load_moderation_runtime_snapshot(&self) -> anyhow::Result<ModerationRuntimeSnapshot> {
        Ok(self
            .moderation_snapshot
            .lock()
            .expect("moderation snapshot")
            .clone())
    }

    async fn list_moderation_categories(&self) -> anyhow::Result<Vec<ModerationCategory>> {
        Ok(self
            .moderation_categories
            .lock()
            .expect("moderation categories")
            .clone())
    }

    async fn add_moderation_categories(
        &self,
        _categories: Vec<NewModerationCategory>,
    ) -> anyhow::Result<usize> {
        Ok(0)
    }

    async fn delete_moderation_category(
        &self,
        _code: &str,
    ) -> anyhow::Result<Option<ModerationCategory>> {
        Ok(None)
    }

    async fn list_moderation_keywords(&self) -> anyhow::Result<Vec<ModerationKeyword>> {
        Ok(self
            .moderation_snapshot
            .lock()
            .expect("moderation snapshot")
            .keywords
            .clone())
    }

    async fn list_moderation_keywords_page(
        &self,
        page: AdminPageRequest,
        _query: &AdminModerationKeywordPageQuery,
    ) -> anyhow::Result<ModerationKeywordsPage> {
        Ok(ModerationKeywordsPage {
            keywords: Vec::new(),
            total: 0,
            limit: page.limit,
            offset: page.offset,
            has_more: false,
        })
    }

    async fn add_moderation_keywords(
        &self,
        _keywords: Vec<NewModerationKeyword>,
    ) -> anyhow::Result<ModerationKeywordImportOutcome> {
        Ok(ModerationKeywordImportOutcome::default())
    }

    async fn delete_moderation_keyword(
        &self,
        _id: i64,
    ) -> anyhow::Result<Option<ModerationKeyword>> {
        Ok(None)
    }

    async fn list_moderation_allowlist_keywords(
        &self,
    ) -> anyhow::Result<Vec<ModerationAllowlistKeyword>> {
        Ok(self
            .moderation_snapshot
            .lock()
            .expect("moderation snapshot")
            .allowlist_keywords
            .clone())
    }

    async fn list_moderation_allowlist_keywords_page(
        &self,
        page: AdminPageRequest,
        _query: &AdminModerationKeywordPageQuery,
    ) -> anyhow::Result<ModerationAllowlistKeywordsPage> {
        Ok(ModerationAllowlistKeywordsPage {
            allowlist_keywords: Vec::new(),
            total: 0,
            limit: page.limit,
            offset: page.offset,
            has_more: false,
        })
    }

    async fn add_moderation_allowlist_keywords(
        &self,
        _keywords: Vec<NewModerationAllowlistKeyword>,
    ) -> anyhow::Result<ModerationKeywordImportOutcome> {
        Ok(ModerationKeywordImportOutcome::default())
    }

    async fn delete_moderation_allowlist_keyword(
        &self,
        _id: i64,
    ) -> anyhow::Result<Option<ModerationAllowlistKeyword>> {
        Ok(None)
    }

    async fn record_moderation_banned_session(
        &self,
        record: NewModerationBannedSession,
    ) -> anyhow::Result<bool> {
        let mut records = self.moderation_records.lock().expect("moderation records");
        if records
            .iter()
            .any(|existing| existing.hit_key == record.hit_key)
        {
            return Ok(false);
        }
        records.push(record);
        Ok(true)
    }

    async fn list_moderation_banned_sessions(
        &self,
        page: AdminPageRequest,
        _query: &AdminModerationBannedSessionPageQuery,
    ) -> anyhow::Result<ModerationBannedSessionsPage> {
        Ok(ModerationBannedSessionsPage {
            sessions: Vec::new(),
            total: 0,
            limit: page.limit,
            offset: page.offset,
            has_more: false,
        })
    }

    async fn get_moderation_banned_session(
        &self,
        _id: i64,
    ) -> anyhow::Result<Option<ModerationBannedSessionDetail>> {
        Ok(None)
    }

    async fn set_moderation_banned_session_status(
        &self,
        _id: i64,
        _status: &str,
        _review_note: Option<&str>,
        _reviewed_at_ms: i64,
    ) -> anyhow::Result<Option<ModerationBannedSession>> {
        Ok(None)
    }
}

fn request_attempts(event: &llm_access_core::usage::UsageEvent) -> Vec<serde_json::Value> {
    let diagnostics: serde_json::Value = serde_json::from_str(
        event
            .routing_diagnostics_json
            .as_deref()
            .expect("request diagnostics"),
    )
    .expect("JSON");
    let chain = &diagnostics["request_chain"];
    assert_eq!(chain["record_kind"], "request");
    assert_eq!(chain["complete"], true);
    assert_eq!(chain["request_usage_event_id"], event.event_id);
    let attempts = chain["attempts"]
        .as_array()
        .expect("embedded attempts")
        .clone();
    assert_eq!(chain["attempt_count"], attempts.len());
    for (index, attempt) in attempts.iter().enumerate() {
        assert_eq!(attempt["attempt"], index);
        assert!(attempt.get("full_request_json").is_none());
        assert!(attempt.get("client_request_body_json").is_none());
        assert!(attempt.get("upstream_request_body_json").is_none());
    }
    if matches!(event.status_code, 401 | 402 | 429 | 503) {
        assert!(event.full_request_json.is_none());
    } else if event.status_code >= 400 && event.status_code != 403 {
        assert!(event.full_request_json.is_some());
    }
    // Successful capture is governed by key logging/review policy; a chain
    // must not force full logging on. Covered with both policies in usage tests.
    assert!(event.client_request_body_json.is_none());
    assert!(event.upstream_request_body_json.is_none());
    attempts
}

async fn wait_for_usage_event_count(store: &RecordingControlStore, expected: usize) {
    for _ in 0..20 {
        if store.usage_events.lock().expect("usage events").len() >= expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}


fn usage_meta_for_retry_test() -> super::ProviderUsageMetadata {
    super::ProviderUsageMetadata {
        protocol_trace: Default::default(),
        kiro_stream_progress: None,
        started_at: Instant::now(),
        request_method: "POST".to_string(),
        request_url: "/api/kiro-gateway/v1/messages".to_string(),
        request_body_bytes: Some(128),
        request_body_read_ms: None,
        request_json_parse_ms: None,
        pre_handler_ms: None,
        route_resolve_ms: None,
        route_snapshot_ms: None,
        route_account_views_ms: None,
        rpm_normalize_ms: None,
        routing_wait_ms: None,
        upstream_headers_ms: None,
        post_headers_body_ms: None,
        first_sse_write_ms: None,
        stream_finish_ms: None,
        stream_completed_cleanly: None,
        downstream_disconnect: None,
        final_event_type: None,
        bytes_streamed: None,
        quota_failover_count: 0,
        retry: UsageRetryDetails::default(),
        kiro_level_retries: Arc::default(),
        routing_diagnostics_json: None,
        client_ip: "127.0.0.1".to_string(),
        ip_region: "local".to_string(),
        request_headers_json: "{}".to_string(),
        upstream_request: Default::default(),
        last_message_content: None,
        client_request_body_json: None,
        upstream_request_body_json: None,
        full_request_json: None,
        error_message: None,
        error_class: None,
        session_blocked: false,
        error_body: None,
        response_body: None,
        request_activity: None,
        activity_key_id: None,
        kiro_safeguard_usage: Vec::new(),
        kiro_safeguard_synthetic_usage: None,
        kiro_classifier_request: false,
        kiro_refusal_turn: None,
        kiro_model_fallback_header: None,
        kiro_upstream_request_id: None,
    }
}


impl crate::provider::NativeProviderDispatcher for CapturingDispatcher {
    async fn dispatch(
        &self,
        key: AuthenticatedKey,
        request: Request<Body>,
        _deps: super::ProviderDispatchDeps,
    ) -> Response {
        self.seen
            .lock()
            .expect("dispatcher state")
            .push((key.key_id, request.uri().path().to_string()));
        (StatusCode::ACCEPTED, "dispatched").into_response()
    }
}


impl crate::provider::NativeProviderDispatcher for BlockingDispatcher {
    async fn dispatch(
        &self,
        _key: AuthenticatedKey,
        _request: Request<Body>,
        _deps: super::ProviderDispatchDeps,
    ) -> Response {
        self.entered.notify_one();
        self.release.notified().await;
        (StatusCode::ACCEPTED, "dispatched").into_response()
    }
}

fn request_with_bearer_to_path(path: &str, secret: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder().uri(path);
    if let Some(secret) = secret {
        builder = builder.header(header::AUTHORIZATION, secret);
    }
    builder.body(Body::empty()).expect("request")
}

fn request_with_bearer(secret: Option<&str>) -> Request<Body> {
    request_with_bearer_to_path("/api/kiro-gateway/v1/messages", secret)
}

fn empty_route_store() -> Arc<dyn ProviderRouteStore> {
    Arc::new(EmptyProviderRouteStore)
}


fn static_kiro_route_store() -> Arc<dyn ProviderRouteStore> {
    Arc::new(StaticRouteStore {
        kiro_route: static_kiro_route(),
    })
}

// Exercise the opt-out behavior without mutating process-wide environment.
fn legacy_refusal_state(
    store: Arc<RecordingControlStore>,
    routes: Arc<dyn ProviderRouteStore>,
) -> super::ProviderState {
    let mut state = super::ProviderState::new(store, routes);
    state.kiro_request_scheduler =
        llm_access_kiro::scheduler::KiroRequestScheduler::with_protection(3, 60, false);
    state
}

fn policy_fallback_kiro_route_store() -> Arc<dyn ProviderRouteStore> {
    policy_fallback_kiro_route_store_for_model("claude-opus-4-6")
}

fn policy_fallback_kiro_route_store_for_model(model: &str) -> Arc<dyn ProviderRouteStore> {
    let mut route = static_kiro_route();
    route.policy_fallback_enabled = true;
    route.policy_fallback_model = model.to_string();
    Arc::new(StaticRouteStore {
        kiro_route: route,
    })
}

pub(super) fn static_kiro_route() -> ProviderKiroRoute {
    ProviderKiroRoute {
        account_name: "kiro-a".to_string(),
        account_group_id_at_event: None,
        route_strategy_at_event: RouteStrategy::Auto,
        auth_json: r#"{"accessToken":"kiro-upstream-token","machineId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}"#.to_string(),
        pool_strategy: llm_access_core::store::default_kiro_pool_strategy(),
        profile_arn: Some("arn:aws:kiro:test".to_string()),
        api_region: "us-east-1".to_string(),
        upstream_headers_timeout_ms:
            llm_access_core::store::DEFAULT_KIRO_UPSTREAM_HEADERS_TIMEOUT_MS,
        stream_idle_timeout_ms: llm_access_core::store::DEFAULT_KIRO_STREAM_IDLE_TIMEOUT_MS,
        rate_limit_cooldown_seconds: llm_access_core::store::default_kiro_rate_limit_cooldown_seconds(),
        moderation_enabled: true,
        request_validation_enabled: true,
        cache_estimation_enabled: true,
        zero_cache_debug_enabled: false,
        full_request_logging_enabled: false,
        policy_fallback_enabled: false,
        policy_fallback_model: llm_access_core::store::default_kiro_policy_fallback_model(),
        remote_media_resolution_enabled: false,
        latency_routing_enabled: true,
        thinking_guard_enabled: false,
        model_name_map_json: "{}".to_string(),
        model_group_preferred_account_names: BTreeMap::new(),
        cache_kmodels_json: llm_access_core::store::default_kiro_cache_kmodels_json(),
        cache_policy_json: llm_access_core::store::default_kiro_cache_policy_json(),
        context_usage_min_request_tokens:
            llm_access_core::store::DEFAULT_KIRO_CONTEXT_USAGE_MIN_REQUEST_TOKENS,
        compact_trigger_tokens: llm_access_core::store::DEFAULT_KIRO_COMPACT_TRIGGER_TOKENS,
        prefix_cache_mode: "formula".to_string(),
        prefix_cache_max_tokens: 100_000,
        prefix_cache_entry_ttl_seconds: 3600,
        conversation_anchor_max_entries: 1024,
        conversation_anchor_ttl_seconds: 3600,
        billable_model_multipliers_json:
            llm_access_core::store::default_kiro_billable_model_multipliers_json(),
        request_max_concurrency: None,
        request_min_start_interval_ms: None,
        preferred_pool_strategy: llm_access_core::store::default_kiro_pool_strategy(),
        account_request_max_concurrency: None,
        account_request_rpm_limit: llm_access_core::store::DEFAULT_KIRO_CHANNEL_RPM_LIMIT,
        account_request_min_start_interval_ms: None,
        proxy: None,
        routing_identity: "kiro-a".to_string(),
        cached_status: Some("ready".to_string()),
        cached_remaining_credits: Some(100.0),
        cached_balance: Some(llm_access_core::store::AdminKiroBalanceView {
            current_usage: 0.0,
            usage_limit: 100.0,
            remaining: 100.0,
            upstream_usage_limit: None,
            upstream_current_usage: None,
            local_credit_usage: None,
            local_credit_missing_events: None,
local_credit_history_complete: None,
            manual_usage_limit: None,
            next_reset_at: None,
            subscription_title: None,
            user_id: Some("kiro-a".to_string()),
        }),
        cached_cache: Some(llm_access_core::store::AdminKiroCacheView {
            status: "ready".to_string(),
            refresh_interval_seconds: 300,
            last_checked_at: Some(1),
            last_success_at: Some(1),
            error_message: None,
        }),
        status_refresh_interval_seconds: 300,
        minimum_remaining_credits_before_block: 0.0,
        manual_usage_limit: None,
    }
}

fn static_kiro_route_with_auth_method_and_provider(
    auth_method: &str,
    provider: &str,
) -> ProviderKiroRoute {
    let mut route = static_kiro_route();
    route.auth_json = format!(
        r#"{{
                "accessToken":"kiro-upstream-token",
                "machineId":"{}",
                "authMethod":"{auth_method}",
                "provider":"{provider}"
            }}"#,
        "a".repeat(64)
    );
    route
}

fn kiro_route_for_account(account_name: &str, access_token: &str) -> ProviderKiroRoute {
    let mut route = static_kiro_route();
    route.account_name = account_name.to_string();
    route.routing_identity = account_name.to_string();
    route.auth_json = format!(
        r#"{{
                "accessToken":"{access_token}",
                "machineId":"{}"
            }}"#,
        "a".repeat(64)
    );
    if let Some(balance) = route.cached_balance.as_mut() {
        balance.user_id = Some(account_name.to_string());
    }
    route
}

fn anthropic_upstream_route(
    base_url: String,
    pool_mode: impl Into<String>,
) -> ProviderAnthropicUpstreamRoute {
    let pool_mode = pool_mode.into();
    ProviderAnthropicUpstreamRoute {
        channel_name: "dario-a".to_string(),
        pool_mode_at_event: pool_mode,
        account_group_id_at_event: None,
        route_strategy_at_event: RouteStrategy::Auto,
        base_url,
        api_key: "direct-upstream-key".to_string(),
        weight: 100,
        request_max_concurrency: None,
        request_min_start_interval_ms: None,
        moderation_enabled: true,
        channel_max_concurrency: 3,
        channel_rpm_limit: 5,
        channel_min_start_interval_ms: 0,
        cache_hit_rate_limits: Vec::new(),
        model_name_map_json: "{}".to_string(),
        billable_model_multipliers_json:
            llm_access_core::store::default_kiro_billable_model_multipliers_json(),
        proxy: None,
    }
}

fn kiro_route_for_selection(
    account_name: &str,
    routing_identity: &str,
    remaining: f64,
    proxy_url: Option<&str>,
) -> ProviderKiroRoute {
    let mut route = static_kiro_route();
    route.account_name = account_name.to_string();
    route.routing_identity = routing_identity.to_string();
    route.cached_remaining_credits = Some(remaining);
    route.proxy = proxy_url.map(|proxy_url| ProviderProxyConfig {
        proxy_url: proxy_url.to_string(),
        proxy_username: None,
        proxy_password: None,
    });
    route
}

fn kiro_route_for_pool_selection(
    account_name: &str,
    routing_identity: &str,
    remaining: f64,
    pool_strategy: &str,
    preferred_pool_strategy: &str,
) -> ProviderKiroRoute {
    let mut route = kiro_route_for_selection(account_name, routing_identity, remaining, None);
    route.pool_strategy = pool_strategy.to_string();
    route.preferred_pool_strategy = preferred_pool_strategy.to_string();
    route
}

fn kiro_route_for_pool_selection_without_balance(
    account_name: &str,
    routing_identity: &str,
    pool_strategy: &str,
    preferred_pool_strategy: &str,
) -> ProviderKiroRoute {
    let mut route = kiro_route_for_pool_selection(
        account_name,
        routing_identity,
        0.0,
        pool_strategy,
        preferred_pool_strategy,
    );
    route.cached_remaining_credits = None;
    route
}

#[tokio::test]
async fn forced_proxy_route_store_overrides_candidates_and_hydrated_routes() {
    let mut kiro_route = static_kiro_route();
    kiro_route.proxy = Some(ProviderProxyConfig {
        proxy_url: "http://old-proxy:1000".to_string(),
        proxy_username: None,
        proxy_password: None,
    });
    let forced_proxy = ProviderProxyConfig {
        proxy_url: "socks5://forced-proxy:1080".to_string(),
        proxy_username: Some("probe".to_string()),
        proxy_password: Some("secret".to_string()),
    };
    let store = super::ForcedProxyRouteStore {
        inner: Arc::new(StaticRouteStore {
            kiro_route,
        }),
        proxy: forced_proxy.clone(),
    };
    let key = AuthenticatedKey {
        request_max_concurrency: None,
        request_min_start_interval_ms: None,
        key_id: "key".to_string(),
        key_name: "probe-key".to_string(),
        provider_type: "kiro".into(),
        protocol_family: "anthropic".into(),
        status: "active".to_string(),
        quota_billable_limit: 100,
        billable_tokens_used: 0,
        moderation_fallback_enabled: false,
        fallback: Default::default(),
        cursor_cache_hit_rate_bps: 0,
        reasoning_effort: Default::default(),
        reasoning_mode: Default::default(),
        full_request_logging_enabled: false,
        kiro_thinking_guard_enabled: false,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
    };


    let kiro_candidates = store
        .resolve_kiro_route_candidates(&key)
        .await
        .expect("kiro candidates");
    assert_eq!(kiro_candidates.routes[0].proxy.as_ref(), Some(&forced_proxy));
    let kiro_hydrated = store
        .resolve_kiro_account_route("kiro-a")
        .await
        .expect("kiro hydrate")
        .expect("kiro route");
    assert_eq!(kiro_hydrated.proxy.as_ref(), Some(&forced_proxy));
}

#[test]
fn anthropic_usage_json_with_policy_exposes_cache_breakdown_when_available() {
    let mut policy = llm_access_kiro::cache_policy::default_kiro_cache_policy();
    policy.anthropic_cache_creation_input_ratio = 0.25;

    let usage = super::anthropic_usage_json_with_policy(&policy, 200, 7, 20);

    assert_eq!(usage["input_tokens"], 135);
    assert_eq!(usage["cache_creation_input_tokens"], 45);
    assert_eq!(usage["cache_read_input_tokens"], 20);
    assert_eq!(usage["output_tokens"], 7);
    assert_eq!(usage["cache_creation"]["ephemeral_5m_input_tokens"], 45);
    assert_eq!(usage["cache_creation"]["ephemeral_1h_input_tokens"], 0);
    assert!(usage.get("output_tokens_details").is_none());
    assert_eq!(usage["service_tier"], "standard");
    assert_eq!(usage["inference_geo"], "not_available");

    policy.anthropic_cache_creation_input_ratio = 0.0;
    let no_cache_read = super::anthropic_usage_json_with_policy(&policy, 100, 3, 0);
    assert_eq!(no_cache_read["input_tokens"], 100);
    assert_eq!(no_cache_read["cache_creation_input_tokens"], 0);
    assert_eq!(no_cache_read["cache_read_input_tokens"], 0);
    assert_eq!(no_cache_read["cache_creation"]["ephemeral_5m_input_tokens"], 0);

    policy.anthropic_cache_creation_input_ratio = 0.25;
    let ratio_only = super::anthropic_usage_json_with_policy(&policy, 100, 3, 0);
    assert_eq!(ratio_only["input_tokens"], 75);
    assert_eq!(ratio_only["cache_creation_input_tokens"], 25);
    assert_eq!(ratio_only["cache_read_input_tokens"], 0);
    assert_eq!(ratio_only["cache_creation"]["ephemeral_5m_input_tokens"], 25);
}

#[test]
fn kiro_selection_prefers_balance_then_least_recently_started_identity() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_selection("alpha", "user-alpha", 90.0, None),
        kiro_route_for_selection("beta", "user-beta", 10.0, None),
    ];

    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let ordered =
        super::selection_ordered_kiro_routes(&routes, scheduler.as_ref(), &ranker, 0, None);
    assert_eq!(ordered[0].account_name, "alpha");

    let lease = scheduler
        .try_acquire("user-alpha", 1, 0, Instant::now())
        .expect("alpha should acquire");
    drop(lease);

    let ordered =
        super::selection_ordered_kiro_routes(&routes, scheduler.as_ref(), &ranker, 0, None);
    assert_eq!(ordered[0].account_name, "beta");
}

#[test]
fn kiro_selection_deprioritizes_routes_on_cooled_proxy() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    scheduler.mark_proxy_cooldown(
        "url:http://proxy-a",
        Duration::from_secs(60),
        "transient invalid model",
    );
    let routes = vec![
        kiro_route_for_selection("alpha", "user-alpha", 90.0, Some("http://proxy-a")),
        kiro_route_for_selection("beta", "user-beta", 10.0, Some("http://proxy-b")),
    ];

    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let ordered =
        super::selection_ordered_kiro_routes(&routes, scheduler.as_ref(), &ranker, 0, None);
    assert_eq!(ordered[0].account_name, "beta");
}

#[test]
fn kiro_selection_prefers_recent_low_latency_account_and_proxy() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_selection("alpha", "user-alpha", 90.0, Some("http://proxy-slow")),
        kiro_route_for_selection("beta", "user-beta", 10.0, Some("http://proxy-fast")),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    ranker.replace_snapshot(crate::kiro_latency::KiroLatencyRoutingSnapshot {
        generated_at_ms: 1_700_000_000_000,
        global_avg_first_token_ms: 500.0,
        accounts: vec![
            crate::kiro_latency::KiroLatencyDimensionStat {
                key: "account:alpha".to_string(),
                samples: 20,
                avg_first_token_ms: 1_200.0,
            },
            crate::kiro_latency::KiroLatencyDimensionStat {
                key: "account:beta".to_string(),
                samples: 20,
                avg_first_token_ms: 120.0,
            },
        ],
        proxies: vec![
            crate::kiro_latency::KiroLatencyDimensionStat {
                key: "http://proxy-slow".to_string(),
                samples: 20,
                avg_first_token_ms: 1_500.0,
            },
            crate::kiro_latency::KiroLatencyDimensionStat {
                key: "http://proxy-fast".to_string(),
                samples: 20,
                avg_first_token_ms: 100.0,
            },
        ],
    });

    let ordered = super::selection_ordered_kiro_routes(
        &routes,
        scheduler.as_ref(),
        &ranker,
        1_700_000_010_000,
        None,
    );
    assert_eq!(ordered[0].account_name, "beta");
}

#[tokio::test]
async fn kiro_selection_prefers_sticky_account_when_immediately_available() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_selection("alpha", "user-alpha", 90.0, None),
        kiro_route_for_selection("beta", "user-beta", 10.0, None),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();

    let (route, _permit) = super::select_kiro_route_with_account_permit(
        &scheduler,
        &routes,
        &HashSet::new(),
        &ranker,
        Some("beta"),
        None,
        Default::default(),
    )
    .await
    .expect("sticky beta should be selected");

    assert_eq!(route.account_name, "beta");
}

#[tokio::test]
async fn kiro_selection_model_group_preference_outranks_sticky_account() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_selection("alpha", "user-alpha", 90.0, None),
        kiro_route_for_selection("beta", "user-beta", 10.0, None),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let model_preferred_accounts = HashSet::from(["alpha".to_string()]);

    let (route, _permit) = super::select_kiro_route_with_account_permit(
        &scheduler,
        &routes,
        &HashSet::new(),
        &ranker,
        Some("beta"),
        Some(&model_preferred_accounts),
        Default::default(),
    )
    .await
    .expect("model group preference should select alpha");

    assert_eq!(route.account_name, "alpha");
}

#[tokio::test]
async fn kiro_selection_model_group_preference_empty_set_keeps_sticky_account() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_selection("alpha", "user-alpha", 90.0, None),
        kiro_route_for_selection("beta", "user-beta", 10.0, None),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let model_preferred_accounts = HashSet::new();

    let (route, _permit) = super::select_kiro_route_with_account_permit(
        &scheduler,
        &routes,
        &HashSet::new(),
        &ranker,
        Some("beta"),
        Some(&model_preferred_accounts),
        Default::default(),
    )
    .await
    .expect("empty model group preference should keep sticky affinity");

    assert_eq!(route.account_name, "beta");
}

#[tokio::test]
async fn kiro_selection_model_group_preference_soft_falls_back_when_locally_throttled() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_selection("alpha", "user-alpha", 90.0, None),
        kiro_route_for_selection("beta", "user-beta", 10.0, None),
    ];
    let _held = scheduler
        .try_acquire("user-alpha", 1, 0, Instant::now())
        .expect("alpha should be occupied");
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let model_preferred_accounts = HashSet::from(["alpha".to_string()]);

    let (route, _permit) = super::select_kiro_route_with_account_permit(
        &scheduler,
        &routes,
        &HashSet::new(),
        &ranker,
        None,
        Some(&model_preferred_accounts),
        Default::default(),
    )
    .await
    .expect("available fallback account should be selected");

    assert_eq!(route.account_name, "beta");
}

#[tokio::test]
async fn kiro_selection_skips_sticky_account_when_locally_throttled() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_selection("alpha", "user-alpha", 90.0, None),
        kiro_route_for_selection("beta", "user-beta", 10.0, None),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let _held = scheduler
        .try_acquire("user-beta", 1, 0, Instant::now())
        .expect("beta should be occupied");

    let (route, _permit) = super::select_kiro_route_with_account_permit(
        &scheduler,
        &routes,
        &HashSet::new(),
        &ranker,
        Some("beta"),
        None,
        Default::default(),
    )
    .await
    .expect("alpha should be selected without waiting for beta");

    assert_eq!(route.account_name, "alpha");
}

#[tokio::test]
async fn kiro_selection_returns_rate_limit_when_all_accounts_are_upstream_cooled_down() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_selection("alpha", "user-alpha", 90.0, None),
        kiro_route_for_selection("beta", "user-beta", 10.0, None),
    ];
    scheduler.mark_account_cooldown(
        "user-alpha",
        Duration::from_secs(60),
        "upstream rate limited alpha",
    );
    scheduler.mark_account_cooldown(
        "user-beta",
        Duration::from_secs(120),
        "upstream rate limited beta",
    );
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();

    let result = tokio::time::timeout(
        Duration::from_millis(100),
        super::select_kiro_route_with_account_permit(
            &scheduler,
            &routes,
            &HashSet::new(),
            &ranker,
            None,
            None,
            Default::default(),
        ),
    )
    .await
    .expect("all-upstream-cooldown selection must not wait for cooldown expiry");
    let response = result.expect_err("all routes are cooled down");

    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    let retry_after = response
        .headers()
        .get(header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .expect("retry-after seconds");
    assert!(
        (1..=60).contains(&retry_after),
        "retry-after should reflect the shortest remaining cooldown, got {retry_after}"
    );
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let raw = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(raw.contains("AWS Bedrock"));
    assert!(!raw.to_ascii_lowercase().contains("kiro"));
}

#[tokio::test]
async fn kiro_selection_returns_rate_limit_when_preferred_account_is_upstream_cooled_down() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![kiro_route_for_selection("beta", "user-beta", 10.0, None)];
    scheduler.mark_account_cooldown(
        "user-beta",
        Duration::from_secs(45),
        "upstream rate limited beta",
    );
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();

    let result = tokio::time::timeout(
        Duration::from_millis(100),
        super::select_kiro_route_with_account_permit(
            &scheduler,
            &routes,
            &HashSet::new(),
            &ranker,
            Some("beta"),
            None,
            Default::default(),
        ),
    )
    .await
    .expect("preferred-upstream-cooldown selection must not wait");
    let response = result.expect_err("preferred route is cooled down");

    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    let retry_after = response
        .headers()
        .get(header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .expect("retry-after seconds");
    assert!(
        (1..=45).contains(&retry_after),
        "retry-after should reflect the preferred account cooldown, got {retry_after}"
    );
}

#[tokio::test]
async fn kiro_selection_rechecks_when_upstream_cooldown_expires_before_local_slot_release() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let mut alpha = kiro_route_for_selection("alpha", "user-alpha", 90.0, None);
    alpha.account_request_max_concurrency = Some(1);
    let mut beta = kiro_route_for_selection("beta", "user-beta", 10.0, None);
    beta.account_request_max_concurrency = Some(1);
    let routes = vec![alpha, beta];
    let _held_alpha = scheduler
        .try_acquire("user-alpha", 1, 0, Instant::now())
        .expect("alpha should be occupied");
    scheduler.mark_account_cooldown(
        "user-beta",
        Duration::from_millis(25),
        "upstream rate limited beta",
    );
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();

    let result = tokio::time::timeout(
        Duration::from_millis(250),
        super::select_kiro_route_with_account_permit(
            &scheduler,
            &routes,
            &HashSet::new(),
            &ranker,
            None,
            None,
            Default::default(),
        ),
    )
    .await
    .expect("selection should recheck after the upstream cooldown expires")
    .expect("beta should be selected after its cooldown expires");

    assert_eq!(result.0.account_name, "beta");
}

#[test]
fn kiro_selection_prefers_configured_pool_before_other_pools() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_pool_selection(
            "alpha",
            "user-alpha",
            90.0,
            llm_access_core::store::KIRO_POOL_STRATEGY_BALANCED,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
        ),
        kiro_route_for_pool_selection(
            "beta",
            "user-beta",
            10.0,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
        ),
    ];

    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let ordered =
        super::selection_ordered_kiro_routes(&routes, scheduler.as_ref(), &ranker, 0, None);
    assert_eq!(ordered[0].account_name, "beta");
}

#[test]
fn kiro_selection_keeps_proxy_cooldown_global_across_pool_preference() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    scheduler.mark_proxy_cooldown(
        "url:http://proxy-preferred",
        Duration::from_secs(60),
        "transient upstream error",
    );
    let mut fallback = kiro_route_for_pool_selection(
        "alpha",
        "user-alpha",
        10.0,
        llm_access_core::store::KIRO_POOL_STRATEGY_BALANCED,
        llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
    );
    fallback.proxy = Some(ProviderProxyConfig {
        proxy_url: "http://proxy-fallback".to_string(),
        proxy_username: None,
        proxy_password: None,
    });
    let mut preferred = kiro_route_for_pool_selection(
        "beta",
        "user-beta",
        90.0,
        llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
        llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
    );
    preferred.proxy = Some(ProviderProxyConfig {
        proxy_url: "http://proxy-preferred".to_string(),
        proxy_username: None,
        proxy_password: None,
    });
    let routes = vec![fallback, preferred];

    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let ordered =
        super::selection_ordered_kiro_routes(&routes, scheduler.as_ref(), &ranker, 0, None);
    assert_eq!(ordered[0].account_name, "alpha");
}

#[test]
fn kiro_selection_keeps_new_session_spread_global_across_pool_preference() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_pool_selection(
            "alpha",
            "user-alpha",
            10.0,
            llm_access_core::store::KIRO_POOL_STRATEGY_BALANCED,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
        ),
        kiro_route_for_pool_selection(
            "beta",
            "user-beta",
            90.0,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
        ),
    ];
    let mut session_counts = HashMap::new();
    session_counts.insert("alpha".to_string(), 0usize);
    session_counts.insert("beta".to_string(), 5usize);

    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let ordered = super::selection_ordered_kiro_routes(
        &routes,
        scheduler.as_ref(),
        &ranker,
        0,
        Some(&session_counts),
    );
    assert_eq!(ordered[0].account_name, "alpha");
}

#[tokio::test]
async fn kiro_selection_falls_back_when_preferred_pool_is_throttled() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_pool_selection(
            "alpha",
            "user-alpha",
            90.0,
            llm_access_core::store::KIRO_POOL_STRATEGY_BALANCED,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
        ),
        kiro_route_for_pool_selection(
            "beta",
            "user-beta",
            10.0,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
        ),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let _held = scheduler
        .try_acquire("user-beta", 1, 0, Instant::now())
        .expect("beta should be occupied");

    let (route, _permit) = super::select_kiro_route_with_account_permit(
        &scheduler,
        &routes,
        &HashSet::new(),
        &ranker,
        None,
        None,
        Default::default(),
    )
    .await
    .expect("fallback balanced route should be selected");

    assert_eq!(route.account_name, "alpha");
}

#[tokio::test]
async fn kiro_selection_keeps_sticky_account_across_pool_preference() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_pool_selection(
            "alpha",
            "user-alpha",
            90.0,
            llm_access_core::store::KIRO_POOL_STRATEGY_BALANCED,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
        ),
        kiro_route_for_pool_selection(
            "beta",
            "user-beta",
            10.0,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
        ),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();

    let (route, _permit) = super::select_kiro_route_with_account_permit(
        &scheduler,
        &routes,
        &HashSet::new(),
        &ranker,
        Some("alpha"),
        None,
        Default::default(),
    )
    .await
    .expect("sticky account should still win");

    assert_eq!(route.account_name, "alpha");
}

#[test]
fn kiro_selection_orders_credit_first_pool_by_remaining_before_latency() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_pool_selection(
            "alpha",
            "user-alpha",
            10.0,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
        ),
        kiro_route_for_pool_selection(
            "beta",
            "user-beta",
            90.0,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
        ),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    ranker.replace_snapshot(crate::kiro_latency::KiroLatencyRoutingSnapshot {
        generated_at_ms: 1_700_000_000_000,
        global_avg_first_token_ms: 500.0,
        accounts: vec![
            crate::kiro_latency::KiroLatencyDimensionStat {
                key: "account:alpha".to_string(),
                samples: 20,
                avg_first_token_ms: 120.0,
            },
            crate::kiro_latency::KiroLatencyDimensionStat {
                key: "account:beta".to_string(),
                samples: 20,
                avg_first_token_ms: 1_200.0,
            },
        ],
        proxies: Vec::new(),
    });

    let ordered = super::selection_ordered_kiro_routes(
        &routes,
        scheduler.as_ref(),
        &ranker,
        1_700_000_010_000,
        None,
    );
    assert_eq!(ordered[0].account_name, "beta");
}

#[test]
fn kiro_selection_does_not_starve_unknown_balance_in_credit_first_pool() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_pool_selection_without_balance(
            "alpha",
            "user-alpha",
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
        ),
        kiro_route_for_pool_selection(
            "beta",
            "user-beta",
            5.0,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST,
        ),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();

    let ordered =
        super::selection_ordered_kiro_routes(&routes, scheduler.as_ref(), &ranker, 0, None);
    assert_eq!(ordered[0].account_name, "alpha");
}

#[test]
fn kiro_selection_keeps_unknown_balance_last_in_balanced_pool() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_pool_selection_without_balance(
            "alpha",
            "user-alpha",
            llm_access_core::store::KIRO_POOL_STRATEGY_BALANCED,
            llm_access_core::store::KIRO_POOL_STRATEGY_BALANCED,
        ),
        kiro_route_for_pool_selection(
            "beta",
            "user-beta",
            5.0,
            llm_access_core::store::KIRO_POOL_STRATEGY_BALANCED,
            llm_access_core::store::KIRO_POOL_STRATEGY_BALANCED,
        ),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();

    let ordered =
        super::selection_ordered_kiro_routes(&routes, scheduler.as_ref(), &ranker, 0, None);
    assert_eq!(ordered[0].account_name, "beta");
}

#[test]
fn kiro_selection_keeps_legacy_order_when_latency_routing_disabled() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let mut alpha =
        kiro_route_for_selection("alpha", "user-alpha", 90.0, Some("http://proxy-slow"));
    let mut beta = kiro_route_for_selection("beta", "user-beta", 10.0, Some("http://proxy-fast"));
    alpha.latency_routing_enabled = false;
    beta.latency_routing_enabled = false;
    let routes = vec![alpha, beta];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    ranker.replace_snapshot(crate::kiro_latency::KiroLatencyRoutingSnapshot {
        generated_at_ms: 1_700_000_000_000,
        global_avg_first_token_ms: 500.0,
        accounts: vec![crate::kiro_latency::KiroLatencyDimensionStat {
            key: "account:beta".to_string(),
            samples: 20,
            avg_first_token_ms: 100.0,
        }],
        proxies: Vec::new(),
    });

    let ordered = super::selection_ordered_kiro_routes(
        &routes,
        scheduler.as_ref(),
        &ranker,
        1_700_000_010_000,
        None,
    );
    assert_eq!(ordered[0].account_name, "alpha");
}

#[test]
fn kiro_selection_keeps_legacy_order_when_latency_snapshot_is_stale() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_selection("alpha", "user-alpha", 90.0, None),
        kiro_route_for_selection("beta", "user-beta", 10.0, None),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    ranker.replace_snapshot(crate::kiro_latency::KiroLatencyRoutingSnapshot {
        generated_at_ms: 1_700_000_000_000,
        global_avg_first_token_ms: 500.0,
        accounts: vec![crate::kiro_latency::KiroLatencyDimensionStat {
            key: "account:beta".to_string(),
            samples: 20,
            avg_first_token_ms: 100.0,
        }],
        proxies: Vec::new(),
    });

    let ordered = super::selection_ordered_kiro_routes(
        &routes,
        scheduler.as_ref(),
        &ranker,
        1_700_010_000_000,
        None,
    );
    assert_eq!(ordered[0].account_name, "alpha");
}

#[test]
fn kiro_selection_spreads_new_session_to_least_bound_account() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_selection("alpha", "user-alpha", 90.0, None),
        kiro_route_for_selection("beta", "user-beta", 10.0, None),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    ranker.replace_snapshot(crate::kiro_latency::KiroLatencyRoutingSnapshot {
        generated_at_ms: 1_700_000_000_000,
        global_avg_first_token_ms: 500.0,
        accounts: vec![
            crate::kiro_latency::KiroLatencyDimensionStat {
                key: "account:alpha".to_string(),
                samples: 20,
                avg_first_token_ms: 120.0,
            },
            crate::kiro_latency::KiroLatencyDimensionStat {
                key: "account:beta".to_string(),
                samples: 20,
                avg_first_token_ms: 1_200.0,
            },
        ],
        proxies: Vec::new(),
    });
    let now_ms = 1_700_000_010_000;

    // Normal mode (no session counts): the faster account leads.
    let ordered =
        super::selection_ordered_kiro_routes(&routes, scheduler.as_ref(), &ranker, now_ms, None);
    assert_eq!(ordered[0].account_name, "alpha");

    // New-session mode: alpha already holds more bound sessions, so a brand-new
    // session is steered to beta for spread even though alpha is faster.
    let mut session_counts = HashMap::new();
    session_counts.insert("alpha".to_string(), 5usize);
    session_counts.insert("beta".to_string(), 1usize);
    let ordered = super::selection_ordered_kiro_routes(
        &routes,
        scheduler.as_ref(),
        &ranker,
        now_ms,
        Some(&session_counts),
    );
    assert_eq!(ordered[0].account_name, "beta");
}

#[test]
fn kiro_selection_treats_same_band_accounts_as_equal_for_round_robin() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_selection("alpha", "user-alpha", 50.0, None),
        kiro_route_for_selection("beta", "user-beta", 50.0, None),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    // alpha samples to a route score of 430ms — ~14% faster than the 500ms
    // global average, still inside the ±15% tolerance; beta has no sample and
    // scores exactly the global average. Under the old floor-from-zero banding
    // these landed in different buckets (alpha 5, beta 6) and alpha won forever;
    // with neutral-centered bands both are band 0, so beta is not starved.
    ranker.replace_snapshot(crate::kiro_latency::KiroLatencyRoutingSnapshot {
        generated_at_ms: 1_700_000_000_000,
        global_avg_first_token_ms: 500.0,
        accounts: vec![crate::kiro_latency::KiroLatencyDimensionStat {
            key: "account:alpha".to_string(),
            samples: 20,
            avg_first_token_ms: 375.0,
        }],
        proxies: Vec::new(),
    });
    let now_ms = 1_700_000_010_000;

    // Same band → tie falls through; both unused and equal credits, name decides.
    let ordered =
        super::selection_ordered_kiro_routes(&routes, scheduler.as_ref(), &ranker, now_ms, None);
    assert_eq!(ordered[0].account_name, "alpha");

    // After alpha starts once, round-robin flips to beta: the marginal latency
    // edge no longer pins traffic to alpha.
    let lease = scheduler
        .try_acquire("user-alpha", 1, 0, Instant::now())
        .expect("alpha should acquire");
    drop(lease);
    let ordered =
        super::selection_ordered_kiro_routes(&routes, scheduler.as_ref(), &ranker, now_ms, None);
    assert_eq!(ordered[0].account_name, "beta");
}

#[test]
fn kiro_dispatch_credit_checks_both_views_and_only_permits_pristine_cold_start() {
    let mut route = static_kiro_route();
    route.minimum_remaining_credits_before_block = 3.0;
    for remaining in [f64::NAN, f64::INFINITY, -1.0, 0.0, 2.99, 3.0] {
        route.cached_remaining_credits = Some(remaining);
        assert!(!route.credit_allows_dispatch());
        assert!(!route.has_review_credit());
    }
    route.cached_remaining_credits = Some(3.01);
    assert!(route.has_review_credit());
    route.cached_balance.as_mut().expect("detail").remaining = 0.0;
    assert!(!route.has_review_credit());
    route.cached_balance = None;
    route.cached_cache.as_mut().expect("cache").status = "quota_exhausted".into();
    assert!(!route.credit_allows_dispatch());
    route.cached_status = None;
    route.cached_cache = None;
    route.cached_remaining_credits = None;
    assert!(!route.credit_allows_dispatch());
    route.minimum_remaining_credits_before_block = 0.0;
    assert!(route.credit_allows_dispatch());
    assert!(!route.has_review_credit());
    route.cached_status = Some("error".into());
    assert!(!route.credit_allows_dispatch());
}

#[tokio::test]
async fn queued_kiro_selection_wakes_on_402_before_the_busy_lease_is_released() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let mut route = kiro_route_for_selection("sticky", "shared", 5.0, None);
    route.account_request_max_concurrency = Some(1);
    let routes = [route];
    let lease = scheduler
        .try_acquire("shared", 1, 0, Instant::now())
        .expect("first lease");
    let failed = HashSet::new();
    let mut waiting = Box::pin(super::select_kiro_route_with_account_permit(
        &scheduler,
        &routes,
        &failed,
        &ranker,
        Some("sticky"),
        None,
        Default::default(),
    ));
    assert!(tokio::time::timeout(Duration::from_millis(10), &mut waiting)
        .await
        .is_err());
    let changed = scheduler.availability_change();
    scheduler.mark_quota_exhausted("shared", i64::MAX);
    tokio::time::timeout(Duration::from_secs(1), changed)
        .await
        .expect("notice before first poll");
    let blocked = tokio::time::timeout(Duration::from_secs(1), waiting)
        .await
        .expect("wake without dropping lease")
        .expect_err("stale snapshot blocked");
    assert_eq!(blocked.status(), StatusCode::SERVICE_UNAVAILABLE);
    drop(lease);
}

#[tokio::test]
async fn quota_holds_apply_to_sticky_aliases_and_queued_snapshots_until_refilled() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let mut routes = vec![
        kiro_route_for_selection("sticky", "shared", 5.0, None),
        kiro_route_for_selection("alias", "shared", 99.0, None),
        kiro_route_for_selection("other", "separate", 8.0, None),
    ];
    scheduler.mark_quota_exhausted("shared", 101);
    scheduler.mark_quota_exhausted("shared", 100);
    let (chosen, _lease) = super::select_kiro_route_with_account_permit(
        &scheduler,
        &routes,
        &HashSet::new(),
        &ranker,
        Some("sticky"),
        None,
        Default::default(),
    )
    .await
    .expect("other account");
    assert_eq!(chosen.account_name, "other");
    routes[0]
        .cached_cache
        .as_mut()
        .expect("cache")
        .last_success_at = Some(101);
    assert!(!super::route_selection::credit_available(&routes[0], &scheduler));
    routes[0]
        .cached_cache
        .as_mut()
        .expect("cache")
        .last_success_at = Some(102);
    assert!(super::route_selection::credit_available(&routes[0], &scheduler));
    assert!(!super::route_selection::credit_available(&routes[1], &scheduler));
}

#[test]
fn kiro_selection_never_reintroduces_stale_quota_as_a_fallback() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    let routes = vec![
        kiro_route_for_selection("healthy", "healthy-user", 10.0, None),
        kiro_route_for_selection("stale", "stale-user", 0.0, None),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();
    let session_counts =
        HashMap::from([("healthy".to_string(), 5usize), ("stale".to_string(), 0usize)]);

    let ordered = super::selection_ordered_kiro_routes(
        &routes,
        scheduler.as_ref(),
        &ranker,
        0,
        Some(&session_counts),
    );

    assert_eq!(ordered[0].account_name, "healthy");
    assert_eq!(ordered.len(), 1);
}

#[test]
fn kiro_selection_spreads_new_session_by_routing_identity_not_account_name() {
    let scheduler = llm_access_kiro::scheduler::KiroRequestScheduler::new();
    // alpha + beta are aliases of one upstream account (shared routing identity);
    // gamma is a separate upstream account. beta carries the highest remaining
    // credits so that, absent identity aggregation, the fewest-sessions tie
    // (beta=0, gamma=0) would resolve to beta — steering a new session onto the
    // same upstream account that alpha already loads.
    let routes = vec![
        kiro_route_for_selection("alpha", "shared-user", 10.0, None),
        kiro_route_for_selection("beta", "shared-user", 90.0, None),
        kiro_route_for_selection("gamma", "other-user", 10.0, None),
    ];
    let ranker = crate::kiro_latency::KiroLatencyRanker::default();

    // Affinity counts are keyed by account name: alpha already holds 3 sessions.
    let mut session_counts = HashMap::new();
    session_counts.insert("alpha".to_string(), 3usize);
    session_counts.insert("beta".to_string(), 0usize);
    session_counts.insert("gamma".to_string(), 0usize);

    // Aggregated by identity: shared-user=3, other-user=0 → gamma is the truly
    // least-bound upstream and must lead, not beta.
    let ordered = super::selection_ordered_kiro_routes(
        &routes,
        scheduler.as_ref(),
        &ranker,
        0,
        Some(&session_counts),
    );
    assert_eq!(ordered[0].account_name, "gamma");
}

#[test]
fn kiro_quota_exhaustion_groups_accounts_by_routing_identity() {
    let routes = vec![
        kiro_route_for_selection("alpha", "same-user", 90.0, None),
        kiro_route_for_selection("beta", "same-user", 10.0, None),
        kiro_route_for_selection("gamma", "other-user", 80.0, None),
    ];

    assert_eq!(super::account_names_for_kiro_routing_identity(&routes, "same-user"), vec![
        "alpha".to_string(),
        "beta".to_string()
    ]);
}

#[test]
fn override_kiro_thinking_aligns_opus_48_with_previous_opus_models() {
    let mut payload: llm_access_kiro::anthropic::types::MessagesRequest =
        serde_json::from_value(json!({
            "model": "claude-opus-4-8-thinking",
            "max_tokens": 64,
            "messages": [{
                "role": "user",
                "content": "hello"
            }]
        }))
        .expect("request should deserialize");

    let implicit_effort = super::override_kiro_thinking_from_model_name(&mut payload);

    let thinking = payload.thinking.expect("thinking should be populated");
    assert_eq!(thinking.thinking_type, "adaptive");
    assert_eq!(thinking.budget_tokens, 20_000);
    assert_eq!(implicit_effort.as_deref(), Some("high"));
    assert_eq!(
        payload
            .output_config
            .and_then(|config| config.effort)
            .as_deref(),
        Some("high")
    );
}

#[test]
fn override_kiro_thinking_defaults_generation_5_to_adaptive() {
    for model in ["claude-sonnet-5", "claude-opus-5"] {
        let mut payload: llm_access_kiro::anthropic::types::MessagesRequest =
            serde_json::from_value(json!({
                "model": model,
                "max_tokens": 64,
                "messages": [{
                    "role": "user",
                    "content": "hello"
                }]
            }))
            .expect("request should deserialize");

        let implicit_effort = super::override_kiro_thinking_from_model_name(&mut payload);

        let thinking = payload.thinking.expect("thinking should be populated");
        assert_eq!(thinking.thinking_type, "adaptive", "{model}");
        assert_eq!(thinking.budget_tokens, 20_000, "{model}");
        assert_eq!(implicit_effort.as_deref(), Some("high"), "{model}");
        assert_eq!(
            payload
                .output_config
                .and_then(|config| config.effort)
                .as_deref(),
            Some("high"),
            "{model}"
        );
    }
}

#[test]
fn override_kiro_thinking_preserves_generation_5_effort_ladder() {
    for family in ["sonnet", "opus"] {
        for effort in ["low", "medium", "high", "xhigh", "max"] {
            let model = format!("claude-{family}-5-thinking");
            let mut payload: llm_access_kiro::anthropic::types::MessagesRequest =
                serde_json::from_value(json!({
                    "model": model,
                    "max_tokens": 64,
                    "output_config": {
                        "effort": effort
                    },
                    "messages": [{
                        "role": "user",
                        "content": "hello"
                    }]
                }))
                .expect("request should deserialize");

            let implicit_effort = super::override_kiro_thinking_from_model_name(&mut payload);

            let thinking = payload.thinking.expect("thinking should be populated");
            assert_eq!(thinking.thinking_type, "adaptive", "{family} {effort}");
            assert_eq!(implicit_effort, None, "{family} {effort}");
            assert_eq!(
                payload
                    .output_config
                    .and_then(|config| config.effort)
                    .as_deref(),
                Some(effort),
                "{family} {effort}"
            );
        }
    }
}

#[test]
fn override_kiro_thinking_sets_generation_5_effort_from_model_aliases() {
    for family in ["sonnet", "opus"] {
        for effort in ["low", "medium", "high", "xhigh", "max"] {
            for separator in ["-", "-thinking-"] {
                let model = format!("claude-{family}-5{separator}{effort}");
                let mut payload: llm_access_kiro::anthropic::types::MessagesRequest =
                    serde_json::from_value(json!({
                        "model": model,
                        "max_tokens": 64,
                        "messages": [{
                            "role": "user",
                            "content": "hello"
                        }]
                    }))
                    .expect("request should deserialize");

                let implicit_effort = super::override_kiro_thinking_from_model_name(&mut payload);

                let thinking = payload.thinking.expect("thinking should be populated");
                assert_eq!(thinking.thinking_type, "adaptive", "{model}");
                assert_eq!(implicit_effort, None, "{model}");
                assert_eq!(
                    payload
                        .output_config
                        .and_then(|config| config.effort)
                        .as_deref(),
                    Some(effort),
                    "{model}"
                );
            }
        }
    }
}

#[test]
fn normalize_kiro_kmodel_name_maps_opus_dot_names_back_to_public_names() {
    assert_eq!(super::normalize_kiro_kmodel_name("claude-opus-4.8"), "claude-opus-4-8");
    assert_eq!(super::normalize_kiro_kmodel_name("claude-opus-4.7"), "claude-opus-4-7");
}

#[test]
fn kiro_upstream_error_classifiers_match_legacy_cooldowns() {
    assert_eq!(
        super::daily_request_limit_cooldown(r#"{"reason":"DAILY_REQUEST_COUNT"}"#),
        Some(Duration::from_secs(5 * 60))
    );
    assert_eq!(
        super::transient_invalid_model_cooldown(
            r#"{"reason":"INVALID_MODEL_ID","message":"Invalid model"}"#
        ),
        Some(Duration::from_secs(180))
    );
}

#[test]
fn kiro_rate_limit_cooldown_keeps_explicit_quota_windows() {
    for seconds in [1, 30, 61, 900] {
        let headers = HeaderMap::new();
        assert_eq!(
            super::kiro_rate_limit_cooldown(
                &headers,
                r#"{"reason":"USER_REQUEST_RATE_EXCEEDED"}"#,
                seconds
            ),
            Some(Duration::from_secs(seconds))
        );
        for body in [r#"{"reason":"DAILY_REQUEST_COUNT"}"#, "5-minute credit limit exceeded"] {
            assert_eq!(
                super::kiro_rate_limit_cooldown(&headers, body, seconds),
                Some(Duration::from_secs(300))
            );
        }
    }
}

#[test]
fn kiro_rate_limit_cooldown_defaults_unknown_429_and_respects_retry_after() {
    let headers = HeaderMap::new();
    assert_eq!(
        super::kiro_rate_limit_cooldown(
            &headers,
            r#"{"detail":"Too many requests, please wait before trying again."}"#,
            30,
        ),
        Some(Duration::from_secs(30))
    );

    let mut headers = HeaderMap::new();
    headers.insert(header::RETRY_AFTER, header::HeaderValue::from_static("45"));
    assert_eq!(
        super::kiro_rate_limit_cooldown(&headers, r#"{"detail":"Too many requests"}"#, 30),
        Some(Duration::from_secs(45))
    );

    headers.insert("x-amzn-kiro-ratelimit-retry-after", header::HeaderValue::from_static("1250"));
    assert_eq!(
        super::kiro_rate_limit_cooldown(&headers, r#"{"retryAfterMilliseconds":2500}"#, 30),
        Some(Duration::from_millis(1250))
    );

    let headers = HeaderMap::new();
    assert_eq!(
        super::kiro_retry_after_hint_duration(&headers, r#"{"retryAfterMilliseconds":400000}"#,),
        Some(Duration::from_secs(5 * 60))
    );
}

#[test]
fn same_account_retry_delay_keeps_jitter_without_retry_after() {
    for _ in 0..64 {
        let delay =
            super::randomized_same_account_retry_delay(super::SameAccountRetryReason::Transport);
        assert!(delay >= Duration::from_millis(200), "delay {delay:?} is too short");
        assert!(delay <= Duration::from_secs(2), "delay {delay:?} is too long");
    }

    for _ in 0..64 {
        let delay =
            super::randomized_same_account_retry_delay(super::SameAccountRetryReason::EmptyStream);
        assert!(delay >= Duration::from_millis(100), "delay {delay:?} is too short");
        assert!(delay <= Duration::from_secs(1), "delay {delay:?} is too long");
    }

    for _ in 0..64 {
        let delay =
            super::randomized_same_account_retry_delay(super::SameAccountRetryReason::StreamError);
        assert!(delay >= Duration::from_millis(400), "delay {delay:?} is too short");
        assert!(delay <= Duration::from_millis(600), "delay {delay:?} is too long");
    }
}



#[test]
fn same_account_retry_delay_honors_retry_after_or_rejects_over_budget() {
    use super::errors::same_account_retry_delay;

    assert_eq!(
        same_account_retry_delay(
            super::SameAccountRetryReason::RetryableStatus,
            Some(Duration::from_secs(17)),
        ),
        Some(Duration::from_secs(17))
    );
    assert_eq!(
        same_account_retry_delay(
            super::SameAccountRetryReason::RetryableStatus,
            Some(Duration::from_secs(5 * 60 + 1)),
        ),
        None
    );
}

#[test]
fn provider_usage_metadata_records_retry_count_delay_and_unique_reasons() {
    let mut meta = usage_meta_for_retry_test();

    meta.record_same_account_retry(
        super::SameAccountRetryReason::Transport,
        Duration::from_millis(250),
    );
    meta.record_same_account_retry(
        super::SameAccountRetryReason::Transport,
        Duration::from_millis(500),
    );
    meta.record_same_account_retry(
        super::SameAccountRetryReason::AuthRefresh,
        Duration::from_millis(125),
    );

    assert_eq!(meta.retry.same_account_retry_count, 3);
    assert_eq!(meta.retry.same_account_retry_delay_ms, 875);
    assert_eq!(meta.retry.same_account_retry_reasons, vec![
        "transport".to_string(),
        "auth_refresh".to_string(),
    ]);
}

#[test]
fn kiro_same_account_retry_budget_is_shared_across_reasons() {
    let mut meta = usage_meta_for_retry_test();
    assert!(meta.kiro_same_account_retry_available());

    meta.record_kiro_same_account_retry(
        super::SameAccountRetryReason::UpstreamHeadersTimeout,
        Duration::ZERO,
    );
    assert!(meta.kiro_same_account_retry_available());

    meta.record_kiro_same_account_retry(
        super::SameAccountRetryReason::StreamTokenIdleTimeout,
        Duration::ZERO,
    );
    assert!(!meta.kiro_same_account_retry_available());

    meta.record_same_account_retry(
        super::SameAccountRetryReason::PolicyModelFallback,
        Duration::ZERO,
    );
    assert!(!meta.kiro_same_account_retry_available());
    assert_eq!(meta.retry.same_account_retry_count, 3);
    assert_eq!(meta.retry.same_account_retry_reasons, vec![
        "upstream_headers_timeout".to_string(),
        "stream_token_idle_timeout".to_string(),
        "policy_model_fallback".to_string(),
    ]);
}

#[test]
fn provider_usage_metadata_adopts_cumulative_route_retry_details_without_double_counting() {
    let mut parent = usage_meta_for_retry_test();
    parent.record_same_account_retry(
        super::SameAccountRetryReason::Transport,
        Duration::from_millis(100),
    );
    let attempt = UsageRetryDetails {
        same_account_retry_count: 2,
        same_account_retry_delay_ms: 700,
        same_account_retry_reasons: vec!["transport".to_string(), "retryable_status".to_string()],
    };

    parent.adopt_retry_from_route(&attempt);

    assert_eq!(parent.retry.same_account_retry_count, 2);
    assert_eq!(parent.retry.same_account_retry_delay_ms, 700);
    assert_eq!(parent.retry.same_account_retry_reasons, vec![
        "transport".to_string(),
        "retryable_status".to_string(),
    ]);
}













#[tokio::test]
async fn usage_metadata_resolves_client_ip_region() {
    let resolver = crate::geoip::GeoIpResolver::fixed_for_tests("Singapore/Singapore");
    let headers = HeaderMap::from_iter([(
        "x-forwarded-for".parse().expect("header name"),
        "208.77.246.15".parse().expect("header value"),
    )]);
    let uri = "/api/kiro-gateway/v1/messages".parse().expect("uri");

    let metadata = super::ProviderUsageMetadata::from_request_parts(
        &super::Method::POST,
        &uri,
        &headers,
        &resolver,
    )
    .await;

    assert_eq!(metadata.client_ip, "208.77.246.15");
    assert_eq!(metadata.ip_region, "Singapore/Singapore");
}

fn test_state() -> super::ProviderState {
    super::ProviderState::new(Arc::new(TestStore), empty_route_store())
}

fn test_state_with_dispatcher(dispatcher: Arc<dyn ProviderDispatcher>) -> super::ProviderState {
    super::ProviderState::with_dispatcher(Arc::new(TestStore), empty_route_store(), dispatcher)
}

fn request_with_x_api_key_to_path(path: &str, secret: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder().uri(path);
    if let Some(secret) = secret {
        builder = builder.header("x-api-key", secret);
    }
    builder.body(Body::empty()).expect("request")
}


async fn fake_kiro_generate(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path,
            authorization: headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
    let body = kiro_eventstream_body(vec![
        kiro_event_frame("assistantResponseEvent", &json!({"content":"hello "})),
        kiro_event_frame("assistantResponseEvent", &json!({"content":"back"})),
        kiro_event_frame("contextUsageEvent", &json!({"contextUsagePercentage":0.01})),
        kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
    ]);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from(body))
        .expect("upstream response")
}

async fn fake_kiro_generate_delayed_headers_once(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let attempt = captured
        .delayed_headers_attempts
        .fetch_add(1, Ordering::SeqCst);
    if attempt == 0 {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    fake_kiro_generate(State(captured), headers, request).await
}

async fn fake_kiro_generate_stream_idle_once(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path,
            authorization: headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
    let attempt = captured.stream_idle_attempts.fetch_add(1, Ordering::SeqCst);
    if attempt == 0 {
        let first = kiro_event_frame("assistantResponseEvent", &json!({"content":"hello "}));
        let terminal = kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25}));
        let body = async_stream::stream! {
            yield Ok::<_, std::io::Error>(super::Bytes::from(first));
            tokio::time::sleep(Duration::from_millis(100)).await;
            yield Ok(super::Bytes::from(terminal));
        };
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
            .body(Body::from_stream(body))
            .expect("idle upstream response");
    }
    let body = kiro_eventstream_body(vec![
        kiro_event_frame("assistantResponseEvent", &json!({"content":"hello back"})),
        kiro_event_frame("contextUsageEvent", &json!({"contextUsagePercentage":0.01})),
        kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
    ]);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from(body))
        .expect("successful retry response")
}

async fn fake_kiro_generate_first_event_idle_once(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let normal_response = fake_kiro_generate(State(captured.clone()), headers, request).await;
    let attempt = captured.stream_idle_attempts.fetch_add(1, Ordering::SeqCst);
    if attempt > 0 {
        return normal_response;
    }

    let body = async_stream::stream! {
        tokio::time::sleep(Duration::from_millis(100)).await;
        yield Ok::<_, std::io::Error>(super::Bytes::from(kiro_eventstream_body(vec![
            kiro_event_frame("assistantResponseEvent", &json!({"content":"too late"})),
            kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
        ])));
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from_stream(body))
        .expect("first-event idle upstream response")
}

async fn fake_kiro_generate_delayed_first_event(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let _ = fake_kiro_generate(State(captured), headers, request).await;
    let body = async_stream::stream! {
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        yield Ok::<_, std::io::Error>(super::Bytes::from(kiro_eventstream_body(vec![
            kiro_event_frame("assistantResponseEvent", &json!({"content":"delayed"})),
            kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
        ])));
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from_stream(body))
        .expect("delayed-first-event upstream response")
}

async fn fake_kiro_generate_exhausts_headers_then_stalls_first_event(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let attempt = captured
        .delayed_headers_attempts
        .fetch_add(1, Ordering::SeqCst);
    let normal_response = fake_kiro_generate(State(captured), headers, request).await;
    if attempt < 2 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        return normal_response;
    }
    if attempt > 2 {
        return normal_response;
    }

    let body = async_stream::stream! {
        tokio::time::sleep(Duration::from_millis(100)).await;
        yield Ok::<_, std::io::Error>(super::Bytes::from(kiro_eventstream_body(vec![
            kiro_event_frame("assistantResponseEvent", &json!({"content":"too late"})),
            kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
        ])));
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from_stream(body))
        .expect("shared retry-budget upstream response")
}

async fn fake_kiro_generate_split_immediate(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let _captured_response = fake_kiro_generate(State(captured.clone()), headers, request).await;
    captured.stream_idle_attempts.fetch_add(1, Ordering::SeqCst);
    let first = kiro_event_frame("assistantResponseEvent", &json!({"content":"hello "}));
    let second = kiro_eventstream_body(vec![
        kiro_event_frame("assistantResponseEvent", &json!({"content":"back"})),
        kiro_event_frame("contextUsageEvent", &json!({"contextUsagePercentage":0.01})),
        kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
    ]);
    let body = futures_util::stream::iter([
        Ok::<_, std::io::Error>(super::Bytes::from(first)),
        Ok(super::Bytes::from(second)),
    ]);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from_stream(body))
        .expect("split immediate upstream response")
}

async fn fake_kiro_generate_empty_once(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    let attempt = {
        let mut requests = captured.requests.lock().expect("captured requests");
        requests.push(CapturedKiroRequest {
            path,
            authorization: headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
        requests.len()
    };
    if attempt == 1 {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
            .body(Body::empty())
            .expect("empty upstream response");
    }
    let body = kiro_eventstream_body(vec![
        kiro_event_frame("assistantResponseEvent", &json!({"content":"hello "})),
        kiro_event_frame("assistantResponseEvent", &json!({"content":"back"})),
        kiro_event_frame("contextUsageEvent", &json!({"contextUsagePercentage":0.01})),
        kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
    ]);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from(body))
        .expect("upstream response")
}

async fn fake_kiro_generate_service_unavailable_once(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let attempt = captured
        .delayed_headers_attempts
        .fetch_add(1, Ordering::SeqCst);
    let success = fake_kiro_generate(State(captured), headers, request).await;
    if attempt > 0 {
        return success;
    }
    let body = kiro_eventstream_body(vec![kiro_event_frame(
        "serviceUnavailableError",
        &json!({"message":"temporarily unavailable","reason":"OVERLOADED"}),
    )]);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from(body))
        .expect("modeled stream error response")
}

async fn fake_kiro_generate_model_temporarily_unavailable_once(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let attempt = captured
        .delayed_headers_attempts
        .fetch_add(1, Ordering::SeqCst);
    let success = fake_kiro_generate(State(captured), headers, request).await;
    if attempt > 0 {
        return success;
    }
    let body = kiro_eventstream_body(vec![
        kiro_event_frame("assistantResponseEvent", &json!({"content":"partial "})),
        kiro_model_temporarily_unavailable_frame(),
    ]);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from(body))
        .expect("temporary model capacity response")
}

async fn fake_kiro_generate_model_temporarily_unavailable(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let _ = fake_kiro_generate(State(captured), headers, request).await;
    let body = kiro_eventstream_body(vec![kiro_model_temporarily_unavailable_frame()]);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from(body))
        .expect("temporary model capacity response")
}

async fn fake_kiro_generate_model_temporarily_unavailable_after_partial_output(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let fallback_account = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        == Some("Bearer kiro-fallback-token");
    let success = fake_kiro_generate(State(captured), headers, request).await;
    if fallback_account {
        return success;
    }
    let partial = kiro_event_frame("assistantResponseEvent", &json!({"content":"partial "}));
    let failure = kiro_model_temporarily_unavailable_frame();
    let body = async_stream::stream! {
        yield Ok::<_, std::io::Error>(super::Bytes::from(partial));
        tokio::time::sleep(Duration::from_millis(20)).await;
        yield Ok(super::Bytes::from(failure));
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from_stream(body))
        .expect("partial temporary model capacity response")
}

async fn fake_kiro_generate_empty_route_then_success(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    let authorization = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(ToString::to_string);
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path,
            authorization: authorization.clone(),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
    match authorization.as_deref() {
        Some("Bearer kiro-empty-token") => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
            .body(Body::empty())
            .expect("empty upstream response"),
        Some("Bearer kiro-success-token") => {
            let body = kiro_eventstream_body(vec![
                kiro_event_frame("assistantResponseEvent", &json!({"content":"hello "})),
                kiro_event_frame("assistantResponseEvent", &json!({"content":"back"})),
                kiro_event_frame("contextUsageEvent", &json!({"contextUsagePercentage":0.01})),
                kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
            ]);
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
                .body(Body::from(body))
                .expect("upstream response")
        },
        _ => Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"error":{"message":"unexpected upstream authorization"}}"#))
            .expect("unexpected upstream response"),
    }
}

async fn fake_kiro_generate_rate_limit_route_then_success(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    let authorization = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(ToString::to_string);
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path,
            authorization: authorization.clone(),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
    let recovering_attempts = captured
        .requests
        .lock()
        .expect("requests")
        .iter()
        .filter(|request| {
            request.authorization.as_deref() == Some("Bearer kiro-rate-recover-token")
        })
        .count();
    match authorization.as_deref() {
        Some("Bearer kiro-rate-recover-token") if recovering_attempts <= 3 => Response::builder()
            .status(StatusCode::TOO_MANY_REQUESTS)
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-amzn-kiro-ratelimit-retry-after", "2")
            .body(Body::from(r#"{"message":"Too many requests"}"#))
            .expect("temporary throttling"),
        Some("Bearer kiro-no-hint-limited-token") => Response::builder()
            .status(StatusCode::TOO_MANY_REQUESTS)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"__type":"ThrottlingException","reason":"USER_REQUEST_RATE_EXCEEDED","message":"Too many requests"}"#))
            .expect("unhinted throttling"),
        Some("Bearer kiro-stream-limited-token") => {
            let mut bytes = Vec::new();
            llm_access_kiro::parser::frame::encode_json_frame(
                &mut bytes, "exception", ":exception-type", "ThrottlingException",
                &json!({"message":"Too many requests","reason":"USER_REQUEST_RATE_EXCEEDED"}),
            );
            Response::builder().status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
                .body(Body::from(bytes)).expect("stream throttling")
        },
        Some("Bearer kiro-rate-limited-token") => Response::builder()
            .status(StatusCode::TOO_MANY_REQUESTS)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::RETRY_AFTER, "301")
            .body(Body::from(r#"{"detail":"Too many requests, please wait before trying again."}"#))
            .expect("rate limited upstream response"),
        Some("Bearer kiro-quota-limited-token") => Response::builder()
            .status(StatusCode::PAYMENT_REQUIRED)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"message":"You have reached the limit."}"#))
            .expect("quota exhausted upstream response"),
        Some("Bearer kiro-success-token" | "Bearer kiro-rate-recover-token") => {
            let body = kiro_eventstream_body(vec![
                kiro_event_frame("assistantResponseEvent", &json!({"content":"hello "})),
                kiro_event_frame("assistantResponseEvent", &json!({"content":"back"})),
                kiro_event_frame("contextUsageEvent", &json!({"contextUsagePercentage":0.01})),
                kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
            ]);
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
                .body(Body::from(body))
                .expect("successful upstream response")
        },
        _ => Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"error":{"message":"unexpected upstream authorization"}}"#))
            .expect("unexpected upstream response"),
    }
}

async fn fake_kiro_generate_reasoning(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path,
            authorization: headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
    let body = kiro_eventstream_body(vec![
        kiro_event_frame("reasoningContentEvent", &json!({"text":"先想一步"})),
        kiro_event_frame("reasoningContentEvent", &json!({"signature":"upstream-signature-47"})),
        kiro_event_frame("assistantResponseEvent", &json!({"content":"最终答案"})),
        kiro_event_frame("contextUsageEvent", &json!({"contextUsagePercentage":0.01})),
        kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
    ]);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from(body))
        .expect("upstream response")
}

async fn fake_kiro_generate_refusal(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path,
            authorization: header_value(&headers, header::AUTHORIZATION.as_str()),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
    let body = kiro_eventstream_body(vec![
        kiro_event_frame(
            "metadataEvent",
            &json!({
                "tokenUsage": {
                    "uncachedInputTokens": 12,
                    "cacheReadInputTokens": 4,
                    "cacheWriteInputTokens": 0,
                    "outputTokens": 0
                },
                "stopReason": "REFUSAL",
                "stopDetails": {"refusal": {
                    "category": "policy",
                    "explanation": "Kiro Runtime blocked the request by upstream policy",
                    "recommendedModel": "claude-sonnet-4.6"
                }}
            }),
        ),
        kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
    ]);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from(body))
        .expect("upstream response")
}

async fn fake_kiro_generate_refusal_then_model_success(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    if let Some(value) = header_value(&headers, "x-amzn-kiro-fallback") {
        captured
            .model_fallback_headers
            .lock()
            .expect("captured model fallback headers")
            .push(value);
    }
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    let model_id = body
        .pointer("/conversationState/currentMessage/userInputMessage/modelId")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_string();
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path,
            authorization: header_value(&headers, header::AUTHORIZATION.as_str()),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
    let frames = if model_id == "claude-opus-4.6" {
        vec![
            kiro_event_frame("assistantResponseEvent", &json!({"content":"fallback ok"})),
            kiro_event_frame("contextUsageEvent", &json!({"contextUsagePercentage":0.01})),
            kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.10})),
        ]
    } else {
        vec![
            kiro_event_frame(
                "metadataEvent",
                &json!({
                    "stopReason": "REFUSAL",
                    "stopDetails": {"refusal": {
                        "category": "policy",
                        "explanation": "Request blocked by upstream policy",
                        "recommendedModel": "claude-opus-4.6"
                    }}
                }),
            ),
            kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
        ]
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from(kiro_eventstream_body(frames)))
        .expect("upstream response")
}

async fn fake_kiro_generate_empty_then_refusal_then_model_success(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    let model_id = body
        .pointer("/conversationState/currentMessage/userInputMessage/modelId")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_string();
    let generate_count = {
        let mut requests = captured.requests.lock().expect("captured requests");
        requests.push(CapturedKiroRequest {
            path,
            authorization: header_value(&headers, header::AUTHORIZATION.as_str()),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
        requests
            .iter()
            .filter(|request| request.path == "/generateAssistantResponse")
            .count()
    };
    if model_id == "claude-opus-4.6" {
        let frames = vec![
            kiro_event_frame("assistantResponseEvent", &json!({"content":"fallback ok"})),
            kiro_event_frame("contextUsageEvent", &json!({"contextUsagePercentage":0.01})),
            kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.10})),
        ];
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
            .body(Body::from(kiro_eventstream_body(frames)))
            .expect("fallback upstream response");
    }
    if generate_count <= 2 {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
            .body(Body::empty())
            .expect("empty upstream response");
    }
    let frames = vec![
        kiro_event_frame(
            "metadataEvent",
            &json!({
                "stopReason": "REFUSAL",
                "stopDetails": {"refusal": {
                    "category": "policy",
                    "explanation": "Request blocked by upstream policy",
                    "recommendedModel": "claude-opus-4.6"
                }}
            }),
        ),
        kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
    ];
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from(kiro_eventstream_body(frames)))
        .expect("refusal upstream response")
}

async fn fake_kiro_generate_validation_exception(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path,
            authorization: header_value(&headers, header::AUTHORIZATION.as_str()),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
    let body = kiro_eventstream_body(vec![kiro_exception_frame(
        "ValidationException",
        "invalid request shape",
    )]);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from(body))
        .expect("upstream response")
}

async fn fake_kiro_generate_invalid_signature_once(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    let attempt = {
        let mut requests = captured.requests.lock().expect("captured requests");
        requests.push(CapturedKiroRequest {
            path,
            authorization: header_value(&headers, header::AUTHORIZATION.as_str()),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
        requests.len()
    };
    let frames = if attempt == 1 {
        vec![kiro_exception_frame("ValidationException", "THINKING_SIGNATURE_INVALID")]
    } else {
        vec![
            kiro_event_frame("assistantResponseEvent", &json!({"content":"recovered"})),
            kiro_event_frame("metadataEvent", &json!({"stopReason":"END_TURN"})),
            kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
        ]
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from(kiro_eventstream_body(frames)))
        .expect("upstream response")
}

async fn fake_kiro_generate_content_length_error(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path,
            authorization: headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
    (
        StatusCode::BAD_REQUEST,
        Json(json!({
            "reason": "CONTENT_LENGTH_EXCEEDS_THRESHOLD",
            "message": "Input is too long."
        })),
    )
        .into_response()
}

async fn fake_kiro_generate_content_length_exception_eventstream(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path,
            authorization: headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
    let body = kiro_eventstream_body(vec![kiro_exception_frame(
        "ContentLengthExceededException",
        "Input content length exceeds threshold.",
    )]);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from(body))
        .expect("upstream response")
}

async fn fake_kiro_generate_split_content_length_exception_eventstream(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path,
            authorization: headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
    let body = kiro_eventstream_body(vec![kiro_exception_frame(
        "ContentLengthExceededException",
        "Input content length exceeds threshold.",
    )]);
    let split_at = body.len() / 2;
    let chunks = vec![
        Ok::<_, std::io::Error>(super::Bytes::copy_from_slice(&body[..split_at])),
        Ok(super::Bytes::copy_from_slice(&body[split_at..])),
    ];
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
        .body(Body::from_stream(futures_util::stream::iter(chunks)))
        .expect("upstream response")
}

async fn fake_kiro_usage_limits(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
) -> Response {
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path: "/getUsageLimits".to_string(),
            authorization: headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body: serde_json::Value::Null,
        });
    Json(json!({
        "subscriptionInfo": {"subscriptionTitle": "Pro"},
        "usageBreakdownList": [{
            "currentUsageWithPrecision": 10.0,
            "usageLimitWithPrecision": 100.0,
            "bonuses": [],
            "nextDateReset": 900.0
        }],
        "userInfo": {"userId": "upstream-user-1"}
    }))
    .into_response()
}

async fn fake_kiro_available_models(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path: request.uri().path().to_string(),
            authorization: header_value(&headers, header::AUTHORIZATION.as_str()),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body: serde_json::Value::Null,
        });
    Json(json!({
        "models": [
            {"modelId": "claude-opus-5"},
            {"modelId": "claude-opus-4.8"},
            {
                "modelId": "claude-opus-4.7",
                "additionalModelRequestFieldsSchema": {
                    "properties": {
                        "thinking": {"properties": {"type": {
                            "enum": ["disabled", "adaptive"], "default": "adaptive"
                        }}},
                        "reasoning": {
                            "properties": {
                                "effort": {
                                    "enum": ["low", "medium", "high"],
                                    "default": "high"
                                }
                            }
                        }
                    }
                }
            },
            {
                "modelId": "claude-opus-4.6",
                "additionalModelRequestFieldsSchema": {
                    "properties": {
                        "thinking": {"properties": {"type": {
                            "enum": ["disabled", "adaptive"], "default": "adaptive"
                        }}},
                        "output_config": {
                            "properties": {
                                "effort": {
                                    "enum": ["low", "medium", "high", "max"],
                                    "default": "high"
                                }
                            }
                        }
                    }
                }
            }
        ]
    }))
    .into_response()
}

async fn fake_kiro_available_models_forbidden() -> Response {
    (StatusCode::FORBIDDEN, Json(json!({"message": "control-plane access denied"}))).into_response()
}

async fn fake_kiro_available_models_fail_one_account(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    if header_value(&headers, header::AUTHORIZATION.as_str()).as_deref()
        == Some("Bearer capability-fail-token")
    {
        return fake_kiro_available_models_forbidden().await;
    }
    fake_kiro_available_models(State(captured), headers, request).await
}

async fn fake_kiro_feature_configuration(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    use sha2::{Digest, Sha256};

    let feature_key = |key: &str| {
        format!("{:x}", Sha256::digest(format!("kiro-feature-config-key-salt-3e9b1d7a{key}")))
    };
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path: request.uri().path().to_string(),
            authorization: header_value(&headers, header::AUTHORIZATION.as_str()),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body: json!({
                "query": request.uri().query(),
                "profileArn": header_value(&headers, "x-amzn-kiro-profile-arn"),
            }),
        });
    Json(json!({
        "configuration": serde_json::Map::from_iter([
            (feature_key("system_field_injection"), json!(true)),
            (feature_key("empty_response_retry"), json!(false)),
            (feature_key("truncated_response_retry"), json!(true)),
            (feature_key("stream_error_retry"), json!(true)),
            ("unknown_future_flag".to_string(), json!({"enabled": true})),
        ])
    }))
    .into_response()
}

async fn fake_kiro_mcp(
    State(captured): State<Arc<CapturedKiroUpstream>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let path = request.uri().path().to_string();
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .expect("upstream request body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("upstream json");
    captured
        .requests
        .lock()
        .expect("captured requests")
        .push(CapturedKiroRequest {
            path,
            authorization: headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string),
            user_agent: header_value(&headers, header::USER_AGENT.as_str()),
            x_amz_user_agent: header_value(&headers, "x-amz-user-agent"),
            host: header_value(&headers, "host"),
            token_type: header_value(&headers, "TokenType"),
            redirect_for_internal: header_value(&headers, "redirect-for-internal"),
            agent_mode: header_value(&headers, "x-amzn-kiro-agent-mode"),
            opt_out: header_value(&headers, "x-amzn-codewhisperer-optout"),
            body,
        });
    Json(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "content": [{
                "type": "text",
                "text": "{\"results\":[]}"
            }],
            "isError": false
        }
    }))
    .into_response()
}

fn kiro_eventstream_body(frames: Vec<Vec<u8>>) -> Vec<u8> {
    frames.into_iter().flatten().collect()
}

fn kiro_event_frame(event_type: &str, payload: &serde_json::Value) -> Vec<u8> {
    let payload = serde_json::to_vec(payload).expect("payload json");
    let mut headers = Vec::new();
    push_aws_string_header(&mut headers, ":message-type", "event");
    push_aws_string_header(&mut headers, ":event-type", event_type);
    let total_length = 12 + headers.len() + payload.len() + 4;
    let mut frame = Vec::with_capacity(total_length);
    frame.extend_from_slice(&(total_length as u32).to_be_bytes());
    frame.extend_from_slice(&(headers.len() as u32).to_be_bytes());
    let prelude_crc = llm_access_kiro::parser::crc::crc32(&frame);
    frame.extend_from_slice(&prelude_crc.to_be_bytes());
    frame.extend_from_slice(&headers);
    frame.extend_from_slice(&payload);
    let message_crc = llm_access_kiro::parser::crc::crc32(&frame);
    frame.extend_from_slice(&message_crc.to_be_bytes());
    frame
}

fn kiro_exception_frame(exception_type: &str, payload: &str) -> Vec<u8> {
    let payload = payload.as_bytes();
    let mut headers = Vec::new();
    push_aws_string_header(&mut headers, ":message-type", "exception");
    push_aws_string_header(&mut headers, ":exception-type", exception_type);
    let total_length = 12 + headers.len() + payload.len() + 4;
    let mut frame = Vec::with_capacity(total_length);
    frame.extend_from_slice(&(total_length as u32).to_be_bytes());
    frame.extend_from_slice(&(headers.len() as u32).to_be_bytes());
    let prelude_crc = llm_access_kiro::parser::crc::crc32(&frame);
    frame.extend_from_slice(&prelude_crc.to_be_bytes());
    frame.extend_from_slice(&headers);
    frame.extend_from_slice(payload);
    let message_crc = llm_access_kiro::parser::crc::crc32(&frame);
    frame.extend_from_slice(&message_crc.to_be_bytes());
    frame
}

fn kiro_model_temporarily_unavailable_frame() -> Vec<u8> {
    kiro_exception_frame(
        "error",
        &json!({
            "message": "Encountered unexpectedly high load when processing the request, please try again.",
            "reason": "MODEL_TEMPORARILY_UNAVAILABLE",
        })
        .to_string(),
    )
}

fn push_aws_string_header(headers: &mut Vec<u8>, name: &str, value: &str) {
    headers.push(name.len() as u8);
    headers.extend_from_slice(name.as_bytes());
    headers.push(7);
    headers.extend_from_slice(&(value.len() as u16).to_be_bytes());
    headers.extend_from_slice(value.as_bytes());
}

async fn spawn_fake_kiro_upstream(captured: Arc<CapturedKiroUpstream>) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate))
        .route("/mcp", post(fake_kiro_mcp))
        .route("/getUsageLimits", get(fake_kiro_usage_limits))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_delayed_headers_once_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_delayed_headers_once))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind delayed-headers fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve delayed-headers fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_stream_idle_once_upstream(captured: Arc<CapturedKiroUpstream>) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_stream_idle_once))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind stream-idle fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve stream-idle fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_first_event_idle_once_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_first_event_idle_once))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind first-event idle fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve first-event idle fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_delayed_first_event_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_delayed_first_event))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind delayed-first-event fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve delayed-first-event fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_shared_retry_budget_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route(
            "/generateAssistantResponse",
            post(fake_kiro_generate_exhausts_headers_then_stalls_first_event),
        )
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind shared retry-budget fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve shared retry-budget fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_split_immediate_upstream(captured: Arc<CapturedKiroUpstream>) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_split_immediate))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind split-immediate fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve split-immediate fake upstream");
    });
    upstream_base
}

async fn spawn_fake_anthropic_upstream(captured: Arc<CapturedAnthropicUpstream>) -> String {
    let app = Router::new()
        .route("/v1/messages", post(fake_anthropic_messages))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake anthropic upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake anthropic upstream");
    });
    upstream_base
}

async fn fake_anthropic_messages(
    State(captured): State<Arc<CapturedAnthropicUpstream>>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Json<serde_json::Value> {
    captured
        .headers
        .lock()
        .expect("captured anthropic headers")
        .push(headers);
    captured
        .bodies
        .lock()
        .expect("captured anthropic bodies")
        .push(body.clone());
    *captured
        .request_count
        .lock()
        .expect("captured anthropic requests") += 1;
    Json(json!({
        "id": "msg_direct_test",
        "type": "message",
        "role": "assistant",
        "model": body["model"],
        "content": [{"type": "text", "text": "direct ok"}],
        "stop_reason": "end_turn",
        "stop_sequence": null,
        "usage": {"input_tokens": 3, "output_tokens": 2}
    }))
}

async fn spawn_fake_anthropic_rate_limited_upstream(
    captured: Arc<CapturedAnthropicUpstream>,
) -> String {
    let app = Router::new()
        .route("/v1/messages", post(fake_anthropic_rate_limited_messages))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake rate limited anthropic upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake rate limited anthropic upstream");
    });
    upstream_base
}

async fn fake_anthropic_rate_limited_messages(
    State(captured): State<Arc<CapturedAnthropicUpstream>>,
) -> impl axum::response::IntoResponse {
    *captured
        .request_count
        .lock()
        .expect("captured anthropic requests") += 1;
    (
        StatusCode::TOO_MANY_REQUESTS,
        [(header::RETRY_AFTER, "30")],
        Json(json!({
            "type": "error",
            "error": {
                "type": "rate_limit_error",
                "message": "Number of request tokens has exceeded your per-minute rate limit"
            }
        })),
    )
}

async fn spawn_fake_anthropic_server_error_upstream(
    captured: Arc<CapturedAnthropicUpstream>,
) -> String {
    let app = Router::new()
        .route("/v1/messages", post(fake_anthropic_server_error_messages))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake failing anthropic upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake failing anthropic upstream");
    });
    upstream_base
}

async fn fake_anthropic_server_error_messages(
    State(captured): State<Arc<CapturedAnthropicUpstream>>,
) -> impl axum::response::IntoResponse {
    *captured
        .request_count
        .lock()
        .expect("captured anthropic requests") += 1;
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({
            "type": "error",
            "error": {
                "type": "api_error",
                "message": "synthetic direct upstream failure"
            }
        })),
    )
}

async fn spawn_fake_kiro_empty_once_upstream(captured: Arc<CapturedKiroUpstream>) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_empty_once))
        .route("/mcp", post(fake_kiro_mcp))
        .route("/getUsageLimits", get(fake_kiro_usage_limits))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_service_unavailable_once_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_service_unavailable_once))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_model_temporarily_unavailable_once_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route(
            "/generateAssistantResponse",
            post(fake_kiro_generate_model_temporarily_unavailable_once),
        )
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_model_temporarily_unavailable_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_model_temporarily_unavailable))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_model_temporarily_unavailable_after_partial_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route(
            "/generateAssistantResponse",
            post(fake_kiro_generate_model_temporarily_unavailable_after_partial_output),
        )
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_empty_route_then_success_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_empty_route_then_success))
        .route("/mcp", post(fake_kiro_mcp))
        .route("/getUsageLimits", get(fake_kiro_usage_limits))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_rate_limit_route_then_success_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_rate_limit_route_then_success))
        .route("/mcp", post(fake_kiro_mcp))
        .route("/getUsageLimits", get(fake_kiro_usage_limits))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_reasoning_upstream(captured: Arc<CapturedKiroUpstream>) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_reasoning))
        .route("/mcp", post(fake_kiro_mcp))
        .route("/getUsageLimits", get(fake_kiro_usage_limits))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_refusal_upstream(captured: Arc<CapturedKiroUpstream>) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_refusal))
        .route("/List-Available-Models", get(fake_kiro_available_models))
        .route("/mcp", post(fake_kiro_mcp))
        .route("/getUsageLimits", get(fake_kiro_usage_limits))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_refusal_then_model_success_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_refusal_then_model_success))
        .route("/List-Available-Models", get(fake_kiro_available_models))
        .route("/getUsageLimits", get(fake_kiro_usage_limits))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_empty_then_refusal_then_model_success_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route(
            "/generateAssistantResponse",
            post(fake_kiro_generate_empty_then_refusal_then_model_success),
        )
        .route("/List-Available-Models", get(fake_kiro_available_models))
        .route("/getUsageLimits", get(fake_kiro_usage_limits))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_validation_exception_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_validation_exception))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_invalid_signature_once_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_invalid_signature_once))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_capability_upstream(captured: Arc<CapturedKiroUpstream>) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate))
        .route("/List-Available-Models", get(fake_kiro_available_models))
        .route("/featureConfiguration", get(fake_kiro_feature_configuration))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_capability_failure_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate))
        .route("/List-Available-Models", get(fake_kiro_available_models_forbidden))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_capability_failover_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate))
        .route("/List-Available-Models", get(fake_kiro_available_models_fail_one_account))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_content_length_error_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_content_length_error))
        .route("/mcp", post(fake_kiro_mcp))
        .route("/getUsageLimits", get(fake_kiro_usage_limits))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_content_length_exception_eventstream_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route(
            "/generateAssistantResponse",
            post(fake_kiro_generate_content_length_exception_eventstream),
        )
        .route("/mcp", post(fake_kiro_mcp))
        .route("/getUsageLimits", get(fake_kiro_usage_limits))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

async fn spawn_fake_kiro_split_content_length_exception_eventstream_upstream(
    captured: Arc<CapturedKiroUpstream>,
) -> String {
    let app = Router::new()
        .route(
            "/generateAssistantResponse",
            post(fake_kiro_generate_split_content_length_exception_eventstream),
        )
        .route("/mcp", post(fake_kiro_mcp))
        .route("/getUsageLimits", get(fake_kiro_usage_limits))
        .with_state(captured);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("local addr"));
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve fake upstream");
    });
    upstream_base
}

#[tokio::test]
async fn provider_entry_rejects_missing_bearer_token() {
    let state = test_state();
    let response = super::provider_entry(state, request_with_bearer(None)).await;

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn provider_entry_rejects_malformed_bearer_token() {
    let state = test_state();
    for value in ["valid-secret", "Basic valid-secret", "Bearer "] {
        let response = super::provider_entry(state.clone(), request_with_bearer(Some(value))).await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
}

#[tokio::test]
async fn provider_entry_rejects_unknown_bearer_token() {
    let state = test_state();
    let response =
        super::provider_entry(state, request_with_bearer(Some("Bearer unknown-secret"))).await;

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn provider_entry_accepts_x_api_key_on_kiro_routes() {
    let dispatcher = Arc::new(CapturingDispatcher::default());
    let state = test_state_with_dispatcher(dispatcher.clone());

    let response = super::provider_entry(
        state,
        request_with_x_api_key_to_path("/api/kiro-gateway/v1/messages", Some("valid-secret")),
    )
    .await;

    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(dispatcher.seen.lock().expect("dispatcher state").as_slice(), &[(
        "key-1".to_string(),
        "/api/kiro-gateway/v1/messages".to_string()
    )]);
}

#[tokio::test]
async fn provider_entry_accepts_x_api_key_on_neutral_models_route() {
    let dispatcher = Arc::new(CapturingDispatcher::default());
    let state = test_state_with_dispatcher(dispatcher.clone());

    let response = super::provider_entry(
        state,
        request_with_x_api_key_to_path("/v1/models", Some("valid-secret")),
    )
    .await;

    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(dispatcher.seen.lock().expect("dispatcher state").as_slice(), &[(
        "key-1".to_string(),
        "/v1/models".to_string()
    )]);
}


#[tokio::test]
async fn provider_entry_rejects_non_active_key() {
    let state = test_state();
    let response =
        super::provider_entry(state, request_with_bearer(Some("Bearer paused-secret"))).await;

    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn provider_entry_reports_store_errors_as_server_errors() {
    let state = super::ProviderState::new(Arc::new(FailingStore), empty_route_store());
    let response =
        super::provider_entry(state, request_with_bearer(Some("Bearer valid-secret"))).await;

    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn provider_entry_accepts_known_bearer_token_before_dispatch() {
    let state = test_state();
    let response =
        super::provider_entry(state, request_with_bearer(Some("Bearer valid-secret"))).await;

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn provider_entry_tracks_in_flight_without_counting_local_dispatch_as_rpm() {
    let dispatcher = Arc::new(BlockingDispatcher::default());
    let state = test_state_with_dispatcher(dispatcher.clone());
    let request =
        request_with_x_api_key_to_path("/api/kiro-gateway/v1/messages", Some("valid-secret"));
    let task_state = state.clone();

    let handle = tokio::spawn(async move { super::provider_entry(task_state, request).await });
    dispatcher.entered.notified().await;

    let total = state.request_activity.snapshot(None);
    let key = state.request_activity.snapshot(Some("key-1"));
    assert_eq!(total.rpm, 0);
    assert_eq!(total.in_flight, 1);
    assert_eq!(key.rpm, 0);
    assert_eq!(key.in_flight, 1);

    dispatcher.release.notify_one();
    let response = handle.await.expect("provider task");
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(state.request_activity.snapshot(Some("key-1")).in_flight, 0);
    assert_eq!(state.request_activity.snapshot(Some("key-1")).rpm, 0);
}

#[tokio::test]
async fn provider_entry_handler_uses_axum_state() {
    let state = test_state();
    let response = super::provider_entry_handler(
        axum::extract::State(state),
        request_with_bearer(Some("Bearer valid-secret")),
    )
    .await;

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}


#[test]
fn declared_http_content_length_parses_positive_values() {
    let mut headers = HeaderMap::new();
    assert_eq!(super::declared_http_content_length(&headers), None);
    headers.insert(header::CONTENT_LENGTH, "2048".parse().expect("header"));
    assert_eq!(super::declared_http_content_length(&headers), Some(2048));
    headers.insert(header::CONTENT_LENGTH, " 4096 ".parse().expect("header"));
    assert_eq!(super::declared_http_content_length(&headers), Some(4096));
    headers.insert(header::CONTENT_LENGTH, "nope".parse().expect("header"));
    assert_eq!(super::declared_http_content_length(&headers), None);
}

#[test]
fn resolve_max_request_body_bytes_keeps_configured_limit() {
    assert_eq!(super::resolve_max_request_body_bytes(0), 1);
    assert_eq!(super::resolve_max_request_body_bytes(1024), 1024);
    assert_eq!(super::resolve_max_request_body_bytes(8 * 1024 * 1024), 8 * 1024 * 1024);
}


#[tokio::test]
async fn kiro_models_fetches_local_catalog_on_root_models_route() {
    let state = super::ProviderState::new(Arc::new(TestStore), empty_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("GET")
            .uri("/v1/models")
            .header("x-api-key", "valid-secret")
            .body(Body::empty())
            .expect("request"),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("json response");
    assert_eq!(body["object"], "list");
    let ids = body["data"]
        .as_array()
        .expect("model data")
        .iter()
        .filter_map(|item| item.get("id").and_then(serde_json::Value::as_str))
        .collect::<Vec<_>>();
    assert!(ids.contains(&"claude-sonnet-5"));
    assert!(ids.contains(&"claude-sonnet-5-thinking"));
    assert!(ids.contains(&"claude-sonnet-5-low"));
    assert!(ids.contains(&"claude-sonnet-5-medium"));
    assert!(ids.contains(&"claude-sonnet-5-high"));
    assert!(ids.contains(&"claude-sonnet-5-xhigh"));
    assert!(ids.contains(&"claude-sonnet-5-max"));
    assert!(ids.contains(&"claude-opus-5"));
    assert!(ids.contains(&"claude-opus-5-thinking"));
    assert!(ids.contains(&"claude-opus-5-low"));
    assert!(ids.contains(&"claude-opus-5-medium"));
    assert!(ids.contains(&"claude-opus-5-high"));
    assert!(ids.contains(&"claude-opus-5-xhigh"));
    assert!(ids.contains(&"claude-opus-5-max"));
    assert!(ids.contains(&"claude-opus-4-7"));
    assert!(ids.contains(&"claude-opus-4-7-thinking"));
    assert!(ids.contains(&"claude-opus-4-8"));
    assert!(ids.contains(&"claude-opus-4-8-thinking"));
}




















































#[tokio::test]
async fn kiro_dispatch_adapts_non_streaming_messages_from_eventstream() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("json response");
    assert_eq!(body["type"], "message");
    assert_eq!(body["content"][0]["type"], "text");
    assert_eq!(body["content"][0]["text"], "hello back");
    assert_eq!(body["usage"]["input_tokens"], 1);
    assert_eq!(body["usage"]["cache_creation_input_tokens"], 0);
    assert_eq!(body["usage"]["output_tokens"], 3);

    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path, "/generateAssistantResponse");
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer kiro-upstream-token"));
    assert_eq!(requests[0].body["profileArn"], "arn:aws:kiro:test");
    assert_eq!(state.request_activity.snapshot(None).rpm, 1);
}

#[tokio::test]
async fn kiro_generate_uses_fixed_social_profile_arn_when_route_is_missing_it() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let mut route = static_kiro_route_with_auth_method_and_provider("social", "github");
    route.profile_arn = None;
    let state = super::ProviderState::new(
        Arc::new(TestStore),
        Arc::new(StaticRouteStore {

            kiro_route: route,
        }),
    );

    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].body["profileArn"],
        "arn:aws:codewhisperer:us-east-1:699475941385:profile/EHGA3GRVQMUK"
    );
}

#[tokio::test]
async fn kiro_generate_headers_include_runtime_middleware_for_external_idp_internal() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    let expected_host = upstream_base
        .strip_prefix("http://")
        .expect("http upstream host")
        .to_string();
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let route = static_kiro_route_with_auth_method_and_provider("external_idp", "Internal");
    let state = super::ProviderState::new(
        Arc::new(TestStore),
        Arc::new(StaticRouteStore {

            kiro_route: route,
        }),
    );
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path, "/generateAssistantResponse");
    assert_eq!(requests[0].token_type.as_deref(), Some("EXTERNAL_IDP"));
    assert_eq!(requests[0].redirect_for_internal.as_deref(), Some("true"));
    assert_eq!(requests[0].agent_mode.as_deref(), Some("vibe"));
    assert_eq!(requests[0].opt_out.as_deref(), Some("true"));
    assert_eq!(requests[0].host.as_deref(), Some(expected_host.as_str()));
    assert!(requests[0]
        .x_amz_user_agent
        .as_deref()
        .is_some_and(|value| value.contains("aws-sdk-js/1.0.0")));
    assert!(requests[0]
        .x_amz_user_agent
        .as_deref()
        .is_some_and(|value| value.contains("KiroIDE-1.7.54-")));
    assert!(requests[0]
        .user_agent
        .as_deref()
        .is_some_and(|value| value.contains("api/kiroruntime#1.0.0")));
    assert!(requests[0]
        .user_agent
        .as_deref()
        .is_some_and(|value| !value.contains(" m/")));
}

#[tokio::test]
async fn kiro_mcp_headers_match_streaming_client_middleware_without_chat_only_headers() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    let expected_host = upstream_base
        .strip_prefix("http://")
        .expect("http upstream host")
        .to_string();
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let route = static_kiro_route_with_auth_method_and_provider("external_idp", "Internal");
    let request_body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/list",
        "params": {}
    })
    .to_string();
    let resolver = crate::geoip::GeoIpResolver::fixed_for_tests("local");
    let headers = HeaderMap::new();
    let uri = "/mcp".parse().expect("mcp uri");
    let mut usage_meta = super::ProviderUsageMetadata::from_request_parts(
        &super::Method::POST,
        &uri,
        &headers,
        &resolver,
    )
    .await;
    let response = super::call_kiro_mcp_for_route(
        &route,
        &StaticRouteStore {
            kiro_route: route.clone(),
        },
        &super::RpmLimiter::default(),
        &request_body,
        &mut usage_meta,
    )
    .await
    .expect("mcp response");

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert!(response.result.is_some());
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path, "/mcp");
    assert_eq!(requests[0].token_type.as_deref(), Some("EXTERNAL_IDP"));
    assert_eq!(requests[0].redirect_for_internal.as_deref(), Some("true"));
    assert_eq!(requests[0].agent_mode, None);
    assert_eq!(requests[0].opt_out, None);
    assert_eq!(requests[0].host.as_deref(), Some(expected_host.as_str()));
}

#[tokio::test]
async fn kiro_generate_rpm_limit_counts_only_real_upstream_starts() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);

    let mut route = static_kiro_route();
    route.account_request_rpm_limit = 1;
    let upstream_url = format!("{upstream_base}/generateAssistantResponse");
    let rpm_limiter = super::RpmLimiter::default();
    let (_, first) = super::call_kiro_generate_for_route(
        &route,
        empty_route_store().as_ref(),
        &rpm_limiter,
        upstream_url.clone(),
        llm_access_kiro::canonical::Conversation::single("claude-opus-5.5","probe","test".into()),
    )
    .await
    .expect("first request should reach upstream");
    assert_eq!(first.status(), StatusCode::OK);

    let second = super::call_kiro_generate_for_route(
        &route,
        empty_route_store().as_ref(),
        &rpm_limiter,
        upstream_url,
        llm_access_kiro::canonical::Conversation::single("claude-opus-5.5","probe","test".into()),
    )
    .await
    .expect_err("second request should be rejected by the local rolling window");

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(second.body_text().contains("account_rpm_limit_exceeded"));
    assert_eq!(captured.requests.lock().expect("captured requests").len(), 1);
}

#[tokio::test]
async fn kiro_generate_retries_and_records_upstream_headers_timeout() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_delayed_headers_once_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let mut route = static_kiro_route();
    route.upstream_headers_timeout_ms = 25;
    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(
        store.clone(),
        Arc::new(StaticRouteStore {
            kiro_route: route,
        }),
    );
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false
                }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let response_body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&response_body).expect("response json")
            ["content"][0]["text"],
        "hello back"
    );
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 200);
    assert_eq!(events[0].retry.same_account_retry_count, 1);
    assert_eq!(events[0].retry.same_account_retry_reasons, vec!["upstream_headers_timeout"]);
    let diagnostics = serde_json::from_str::<serde_json::Value>(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("header timeout diagnostics"),
    )
    .expect("diagnostics json");
    assert_eq!(diagnostics.pointer("/kiro_upstream_headers_timeout/count"), Some(&json!(1)));
    assert_eq!(diagnostics.pointer("/kiro_upstream_headers_timeout/timeout_ms"), Some(&json!(25)));
    assert_eq!(diagnostics.pointer("/kiro_timeouts/count"), Some(&json!(1)));
    assert_eq!(
        diagnostics.pointer("/kiro_timeouts/events/0/reason"),
        Some(&json!("upstream_headers_timeout"))
    );
    assert_eq!(
        diagnostics.pointer("/kiro_timeouts/events/0/retry_action"),
        Some(&json!("same_account"))
    );
    assert_eq!(
        diagnostics.pointer("/kiro_timeouts/events/0/received_output_tokens"),
        Some(&json!(0))
    );
    assert_eq!(captured.delayed_headers_attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn kiro_stream_token_idle_timeout_is_forwarded_as_retryable_without_same_account_replay() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_stream_idle_once_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let mut route = static_kiro_route();
    route.stream_idle_timeout_ms = 25;
    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(
        store.clone(),
        Arc::new(StaticRouteStore {
            kiro_route: route,
        }),
    );
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("stream response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 stream response");
    assert!(body.contains("hello "));
    assert!(body.contains("AWS Bedrock produced no token-bearing event"));
    assert!(body.contains(r#""type":"error""#));
    assert!(body.contains(r#""type":"api_error""#));
    assert!(body.contains(r#""code":"stream_token_idle_timeout""#));
    assert!(body.contains(r#""retryable":true"#));
    assert!(body.contains(r#""retry_scope":"whole_request""#));
    assert!(body.contains(r#""received_output_tokens":"#));
    assert!(body.contains("Retry the full request"));
    assert!(!body.to_ascii_lowercase().contains("kiro"));
    assert!(!body.contains("hello back"));
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 504);
    assert_eq!(events[0].retry.same_account_retry_count, 0);
    assert!(events[0].retry.same_account_retry_reasons.is_empty());
    assert!(events[0]
        .error_message
        .as_deref()
        .is_some_and(|message| message.starts_with("AWS Bedrock produced")));
    let diagnostics = serde_json::from_str::<serde_json::Value>(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("stream idle timeout diagnostics"),
    )
    .expect("diagnostics json");
    assert_eq!(diagnostics.pointer("/kiro_timeouts/count"), Some(&json!(1)));
    assert_eq!(
        diagnostics.pointer("/kiro_timeouts/events/0/reason"),
        Some(&json!("stream_idle_timeout"))
    );
    assert_eq!(
        diagnostics.pointer("/kiro_timeouts/events/0/phase"),
        Some(&json!("response_stream"))
    );
    assert_eq!(
        diagnostics.pointer("/kiro_timeouts/events/0/retry_action"),
        Some(&json!("downstream_retry"))
    );
    assert!(diagnostics
        .pointer("/kiro_timeouts/events/0/received_output_tokens")
        .and_then(serde_json::Value::as_i64)
        .is_some_and(|tokens| tokens > 0));
    assert_eq!(
        diagnostics.pointer("/kiro_runtime_response/errors/0/code"),
        Some(&json!("StreamTokenIdleTimeout"))
    );
    assert_eq!(
        diagnostics.pointer("/kiro_runtime_response/errors/0/retryable"),
        Some(&json!(true))
    );
    assert!(diagnostics
        .pointer("/kiro_runtime_response/errors/0/message")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|message| {
            message.starts_with("AWS Bedrock produced")
                && !message.to_ascii_lowercase().contains("kiro")
        }));
    assert_eq!(captured.stream_idle_attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn kiro_stream_sends_keepalive_before_delayed_first_frame() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_delayed_first_event_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let mut route = static_kiro_route();
    route.stream_idle_timeout_ms = 5_000;
    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(
        store.clone(),
        Arc::new(StaticRouteStore {
            kiro_route: route,
        }),
    );
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers().get(header::CONNECTION), None);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("stream response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 stream response");
    assert!(body.starts_with(": keep-alive\n\n"));
    assert!(body.contains("delayed"));
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert!(events[0].timing.first_sse_write_ms.is_some());
    let diagnostics = serde_json::from_str::<serde_json::Value>(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("runtime diagnostics"),
    )
    .expect("diagnostics json");
    assert!(diagnostics
        .pointer("/kiro_runtime_response/first_kiro_frame_ms")
        .and_then(serde_json::Value::as_i64)
        .is_some());
}

#[tokio::test]
async fn kiro_stream_retries_when_first_event_exceeds_token_idle_timeout() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_first_event_idle_once_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let mut route = static_kiro_route();
    route.stream_idle_timeout_ms = 25;
    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(
        store.clone(),
        Arc::new(StaticRouteStore {
            kiro_route: route,
        }),
    );
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("stream response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 stream response");
    assert!(body.contains("hello "));
    assert!(body.contains("back"));
    assert!(!body.contains("too late"));
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].retry.same_account_retry_count, 1);
    assert_eq!(events[0].retry.same_account_retry_reasons, vec!["stream_token_idle_timeout"]);
    let diagnostics = serde_json::from_str::<serde_json::Value>(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("first-event timeout diagnostics"),
    )
    .expect("diagnostics json");
    assert_eq!(
        diagnostics.pointer("/kiro_timeouts/events/0/phase"),
        Some(&json!("response_first_event"))
    );
    assert_eq!(
        diagnostics.pointer("/kiro_timeouts/events/0/received_output_tokens"),
        Some(&json!(0))
    );
    assert_eq!(
        diagnostics.pointer("/kiro_timeouts/events/0/retry_action"),
        Some(&json!("same_account"))
    );
    assert_eq!(captured.stream_idle_attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn kiro_route_establishment_shares_retry_budget_across_timeout_phases() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_shared_retry_budget_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let mut route = static_kiro_route();
    route.upstream_headers_timeout_ms = 25;
    route.stream_idle_timeout_ms = 25;
    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(
        store.clone(),
        Arc::new(StaticRouteStore {
            kiro_route: route,
        }),
    );
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("timeout response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 timeout response");
    assert!(!body.to_ascii_lowercase().contains("kiro"));
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 504);
    assert_eq!(events[0].retry.same_account_retry_count, 2);
    assert_eq!(events[0].retry.same_account_retry_reasons, vec!["upstream_headers_timeout"]);
    assert!(events[0]
        .error_message
        .as_deref()
        .is_some_and(|message| !message.to_ascii_lowercase().contains("kiro")));
    let diagnostics = serde_json::from_str::<serde_json::Value>(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("shared timeout diagnostics"),
    )
    .expect("diagnostics json");
    assert_eq!(diagnostics.pointer("/kiro_timeouts/count"), Some(&json!(3)));
    assert_eq!(
        diagnostics.pointer("/kiro_timeouts/events/2/phase"),
        Some(&json!("response_first_event"))
    );
    assert_eq!(
        diagnostics.pointer("/kiro_timeouts/events/2/retry_action"),
        Some(&json!("route_failure"))
    );
    assert_eq!(captured.delayed_headers_attempts.load(Ordering::SeqCst), 3);
    assert_eq!(captured.requests.lock().expect("requests").len(), 3);
}

#[tokio::test]
async fn kiro_stream_idle_timeout_excludes_downstream_backpressure() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_split_immediate_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let mut route = static_kiro_route();
    route.stream_idle_timeout_ms = 25;
    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(
        store.clone(),
        Arc::new(StaticRouteStore {
            kiro_route: route,
        }),
    );
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let mut data_stream = response.into_body().into_data_stream();
    let mut body = Vec::new();
    while !String::from_utf8_lossy(&body).contains("hello ") {
        let chunk = data_stream
            .next()
            .await
            .expect("stream chunk before first token")
            .expect("read first stream chunk");
        body.extend_from_slice(&chunk);
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    while let Some(chunk) = data_stream.next().await {
        body.extend_from_slice(&chunk.expect("read remaining stream chunk"));
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    let body = String::from_utf8(body).expect("utf8 stream response");
    assert!(body.contains("back"));
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].retry.same_account_retry_count, 0);
    let diagnostics = events[0]
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .unwrap_or_default();
    assert!(diagnostics.get("kiro_timeouts").is_none());
    assert_eq!(captured.stream_idle_attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn kiro_auth_refresh_failure_hides_provider_and_account_details() {
    let mut route = static_kiro_route();
    route.account_name = "internal-kiro-account".to_string();
    route.auth_json = r#"{"authMethod":"social","provider":"github"}"#.to_string();

    let failure = super::call_kiro_generate_for_route(
        &route,
        empty_route_store().as_ref(),
        &super::RpmLimiter::default(),
        "http://127.0.0.1:1/generateAssistantResponse".to_string(),
        llm_access_kiro::canonical::Conversation::single("claude-opus-5.5","probe","test".into()),
    )
    .await
    .expect_err("missing refresh token should reject before upstream dispatch");

    assert_eq!(failure.status(), StatusCode::BAD_GATEWAY);
    assert!(failure
        .body_text()
        .contains("upstream authentication refresh failed"));
    assert!(!failure.body_text().to_ascii_lowercase().contains("kiro"));
    assert!(!failure.body_text().contains("internal-kiro-account"));
}

#[tokio::test]
async fn kiro_usage_headers_match_runtime_client_middleware_without_chat_only_headers() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    let expected_host = upstream_base
        .strip_prefix("http://")
        .expect("http upstream host")
        .to_string();
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let route = static_kiro_route_with_auth_method_and_provider("external_idp", "Internal");
    let usage = crate::kiro_refresh::fetch_usage_limits_for_route(
        &route,
        empty_route_store().as_ref(),
        false,
    )
    .await
    .expect("usage response");

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(
        usage
            .subscription_info
            .as_ref()
            .and_then(|info| info.subscription_title.as_deref()),
        Some("Pro")
    );
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path, "/getUsageLimits");
    assert_eq!(requests[0].token_type.as_deref(), Some("EXTERNAL_IDP"));
    assert_eq!(requests[0].redirect_for_internal.as_deref(), Some("true"));
    assert_eq!(requests[0].agent_mode, None);
    assert_eq!(requests[0].opt_out, None);
    assert_eq!(requests[0].host.as_deref(), Some(expected_host.as_str()));
    assert!(requests[0]
        .user_agent
        .as_deref()
        .is_some_and(|value| value.contains("api/codewhispererruntime#1.0.0")));
    assert!(requests[0]
        .user_agent
        .as_deref()
        .is_some_and(|value| !value.contains(" m/")));
}

#[tokio::test]
async fn kiro_dispatch_streaming_messages_preserve_reasoning_signature() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_reasoning_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-opus-4-7",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": true,
                        "thinking": {"type": "adaptive"},
                        "output_config": {"effort": "medium"}
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(body.contains(r#""type":"thinking_delta""#));
    assert!(body.contains(r#""thinking":"先想一步""#));
    assert!(body.contains(r#""type":"signature_delta""#));
    assert!(body.contains(r#""signature":"upstream-signature-47""#));
    assert!(body.contains(r#""type":"text_delta""#));
    assert!(body.contains(r#""text":"最终答案""#));

    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    let diagnostics: serde_json::Value = serde_json::from_str(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("recorded reasoning diagnostics");
    let progress = &diagnostics["kiro_stream_progress"];
    assert!(progress["downstream"]["first_thinking_ms"].is_number());
    assert!(progress["downstream"]["first_text_ms"].is_number());
    assert!(
        diagnostics["kiro_runtime_response"]["estimated_native_reasoning_tokens"]
            .as_i64()
            .expect("recorded reasoning diagnostics")
            > 0
    );
    assert_eq!(diagnostics["kiro_runtime_response"]["thinking_visible"], true);
    assert!(!body.contains("output_tokens_details"));
}

#[tokio::test]
async fn kiro_dispatch_streaming_messages_respects_reasoning_display_regardless_of_effort() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_reasoning_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let mut output_totals = Vec::new();
    for (thinking, visible) in [
        (json!({"type": "adaptive"}), true),
        (json!({"type": "adaptive", "display": "omitted"}), false),
    ] {
        let response = super::provider_entry(
            state.clone(),
            Request::builder()
                .method("POST")
                .uri("/api/kiro-gateway/v1/messages")
                .header("x-api-key", "valid-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "claude-opus-4-8",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": true,
                        "thinking": thinking,
                        "output_config": {"effort": "high"}
                    })
                    .to_string(),
                ))
                .expect("request"),
        )
        .await;

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body");
        let body = String::from_utf8(body.to_vec()).expect("utf8 response");
        assert_eq!(body.contains(r#""type":"thinking_delta""#), visible);
        assert_eq!(body.contains(r#""type":"signature_delta""#), visible);
        assert!(body.contains(r#""type":"text_delta""#));
        assert!(body.contains(r#""text":"最终答案""#));
        wait_for_usage_event_count(&store, output_totals.len() + 1).await;
        let events = store.usage_events.lock().expect("usage events");
        let event = events.last().expect("recorded request");
        output_totals.push(event.output_tokens);
        let diagnostics: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("diagnostics JSON");
        assert_eq!(diagnostics["kiro_runtime_response"]["thinking_visible"], visible);
        assert!(
            diagnostics["kiro_runtime_response"]["estimated_native_reasoning_tokens"]
                .as_i64()
                .expect("reasoning estimate")
                > 0
        );
        assert_eq!(
            diagnostics["kiro_stream_progress"]["downstream"]["first_thinking_ms"].is_number(),
            visible
        );
        assert!(diagnostics["kiro_stream_progress"]["upstream"]["first_thinking_ms"].is_number());
    }
    assert_eq!(output_totals[0], output_totals[1]);

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 2);
    for request in requests.iter() {
        let current_content = request.body["conversationState"]["currentMessage"]
            ["userInputMessage"]["content"]
            .as_str()
            .expect("current content");
        assert!(current_content.contains("<thinking_mode>adaptive</thinking_mode>"));
        assert!(current_content.contains("<thinking_effort>high</thinking_effort>"));
    }
}

#[tokio::test]
async fn kiro_reasoning_disconnect_retains_progress_and_usage() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let upstream_base =
        spawn_fake_kiro_reasoning_upstream(Arc::new(CapturedKiroUpstream::default())).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);
    let store = Arc::new(RecordingControlStore::default());
    let response = super::provider_entry(
        super::ProviderState::new(store.clone(), static_kiro_route_store()),
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({"model":"claude-opus-4-7","max_tokens":128,
                "stream":true,"thinking":{"type":"adaptive"},
                "messages":[{"role":"user","content":"hello"}]})
                .to_string(),
            ))
            .expect("request"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    let mut saw_thinking = false;
    while let Some(chunk) = body.next().await {
        if String::from_utf8_lossy(&chunk.expect("body chunk")).contains("thinking_delta") {
            saw_thinking = true;
            break;
        }
    }
    assert!(saw_thinking);
    drop(body);
    wait_for_usage_event_count(&store, 1).await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    let events = store.usage_events.lock().expect("usage events");
    let event = &events[0];
    assert_eq!(event.stream.downstream_disconnect, Some(true));
    assert!(event.output_tokens > 0);
    let diagnostics: serde_json::Value = serde_json::from_str(
        event
            .routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("diagnostics JSON");
    assert!(diagnostics["kiro_stream_progress"]["downstream"]["first_thinking_ms"].is_number());
    assert!(
        diagnostics["kiro_runtime_response"]["estimated_native_reasoning_tokens"]
            .as_i64()
            .expect("reasoning estimate")
            > 0
    );
}

#[tokio::test]
async fn kiro_dispatch_non_stream_messages_preserve_reasoning_signature() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_reasoning_upstream(captured).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let state = super::ProviderState::new(Arc::new(TestStore), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-opus-4-7",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false,
                        "thinking": {"type": "adaptive"},
                        "output_config": {"effort": "medium"}
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("json response");
    assert_eq!(body["content"][0]["type"], "thinking");
    assert_eq!(body["content"][0]["thinking"], "先想一步");
    assert_eq!(body["content"][0]["signature"], "upstream-signature-47");
    assert_eq!(body["content"][1]["type"], "text");
    assert_eq!(body["content"][1]["text"], "最终答案");
}

#[tokio::test]
async fn kiro_non_stream_refusal_leaves_the_same_session_usable() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_refusal_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("load moderation gate");
    let mut state = legacy_refusal_state(store.clone(), static_kiro_route_store());
    state.set_moderation_gate(gate);
    let session_id = "664c69e8-0b82-4ea4-abf2-3bc91f394689";
    let request = || {
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header("x-session-id", session_id)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-4-7",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false
                }"#,
            ))
            .expect("request")
    };

    let first = super::provider_entry(state.clone(), request()).await;
    let second = super::provider_entry(state.clone(), request()).await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    for response in [first, second] {
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("JSON");
        assert_eq!(body["stop_reason"], "refusal");
    }
    assert_eq!(captured.requests.lock().expect("captured requests").len(), 2);
    assert!(store
        .moderation_records
        .lock()
        .expect("moderation records")
        .is_empty());
    wait_for_usage_event_count(&store, 2).await;
    let events = store.usage_events.lock().expect("usage events");
    let example = &events[0];
    assert_eq!(example.status_code, 403);
    assert!(!example.session_blocked);
    let diagnostics: serde_json::Value = serde_json::from_str(
        example
            .routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("diagnostics JSON");
    assert_eq!(diagnostics["kiro_refusals"][0]["recommended_model"], "claude-sonnet-4.6");
}

#[tokio::test]
async fn kiro_policy_fallback_is_not_prepared_before_primary_success() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_capability_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = legacy_refusal_state(store.clone(), policy_fallback_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({
                    "model": "claude-opus-4-8",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false,
                    "thinking": {"type": "adaptive", "display": "summarized"},
                    "output_config": {"effort": "xhigh"}
                })
                .to_string(),
            ))
            .expect("request"),
    )
    .await;
    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();

    assert_eq!(response.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.path == "/generateAssistantResponse")
            .count(),
        1
    );
    assert_eq!(
        requests
            .iter()
            .find(|request| request.path == "/generateAssistantResponse")
            .and_then(|request| request
                .body
                .pointer("/conversationState/currentMessage/userInputMessage/modelId"))
            .and_then(serde_json::Value::as_str),
        Some("claude-opus-4.8")
    );
    drop(requests);
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 200);
    assert_eq!(events[0].model.as_deref(), Some("claude-opus-4-8"));
}

#[tokio::test]
async fn kiro_policy_fallback_preserves_requested_effort_after_refusal() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    for (thinking, effort, expected_effort, supported) in [
        ("adaptive", Some("medium"), Some("medium"), true),
        ("adaptive", Some("xhigh"), None, false),
        ("disabled", Some("max"), Some("high"), true),
        ("disabled", None, None, true),
    ] {
        super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
        let captured = Arc::new(CapturedKiroUpstream::default());
        let upstream_base =
            spawn_fake_kiro_refusal_then_model_success_upstream(captured.clone()).await;
        std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
        std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);

        let store = Arc::new(RecordingControlStore::default());
        let state = legacy_refusal_state(store.clone(), policy_fallback_kiro_route_store());
        let response = super::provider_entry(
            state,
            Request::builder()
                .method("POST")
                .uri("/api/kiro-gateway/v1/messages")
                .header("x-api-key", "valid-secret")
                .header("x-session-id", "434f1d25-7081-4d9e-bba6-edc4529118e1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "claude-opus-4-8",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false,
                        "thinking": {"type": thinking},
                        "output_config": {"effort": effort}
                    })
                    .to_string(),
                ))
                .expect("request"),
        )
        .await;
        std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
        std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
        super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();

        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body");
        let body = std::str::from_utf8(&body).expect("UTF-8");
        let requests = captured.requests.lock().expect("captured requests");
        let generate_requests = requests
            .iter()
            .filter(|request| request.path == "/generateAssistantResponse")
            .collect::<Vec<_>>();
        if supported {
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_public_response_model(body, false, "claude-opus-4-8");
            assert_eq!(generate_requests.len(), 2);
            let fields = &generate_requests[1].body["additionalModelRequestFields"];
            assert_eq!(fields["output_config"]["effort"].as_str(), expected_effort);
            assert_eq!(fields["thinking"]["type"], thinking);
            assert_eq!(
                *captured
                    .model_fallback_headers
                    .lock()
                    .expect("fallback headers"),
                ["0;max=2", "1;max=2;cause=refusal;from=claude-opus-4.8"]
            );
        } else {
            assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
            assert!(body.contains("effort `xhigh` is not supported"), "{body}");
            assert_eq!(generate_requests.len(), 1);
        }
        drop(requests);
        let events = store.usage_events.lock().expect("usage events");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].status_code, i64::from(status.as_u16()));
        if supported {
            assert_eq!(events[0].model.as_deref(), Some("claude-opus-4-6"));
        } else {
            assert_eq!(
                events[0].error_class.as_deref(),
                Some("kiro_policy_fallback_prepare_failed")
            );
        }
    }
}

#[tokio::test]
async fn kiro_policy_fallback_prepare_failure_is_recorded() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_refusal_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let mut state = legacy_refusal_state(
        store.clone(),
        policy_fallback_kiro_route_store_for_model("disabled-fallback"),
    );
    state.set_kiro_model_registry(Arc::new(
        crate::kiro_models::KiroModelRegistry::from_records(vec![AdminKiroModelProfile {
            model_id: "disabled-fallback".to_string(),
            kind: KIRO_MODEL_PROFILE_KIND_CUSTOM.to_string(),
            display_name: "Disabled fallback".to_string(),
            target_model_id: "claude-opus-4-6".to_string(),
            system_prompt: None,
            subtract_system_prompt_tokens: false,
            system_prompt_token_offset: 5_000,
            enabled: false,
            created_at_ms: 1,
            updated_at_ms: 1,
        }])
        .expect("model registry"),
    ));
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header("x-session-id", "b7f4cd5a-90d1-4b87-ab35-865a68b1ec71")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false
                }"#,
            ))
            .expect("request"),
    )
    .await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let response_body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    assert!(String::from_utf8_lossy(&response_body).contains("disabled-fallback"));
    assert_eq!(
        captured
            .requests
            .lock()
            .expect("captured requests")
            .iter()
            .filter(|request| request.path == "/generateAssistantResponse")
            .count(),
        1
    );
    assert!(store
        .moderation_records
        .lock()
        .expect("moderation records")
        .is_empty());
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 502);
    assert!(!events[0].session_blocked);
    assert_eq!(events[0].error_class.as_deref(), Some("kiro_policy_fallback_prepare_failed"));
    assert!(events[0].client_request_body_json.is_some());
    assert!(events[0].upstream_request_body_json.is_some());
    let diagnostics = events[0]
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .expect("routing diagnostics");
    assert_eq!(diagnostics["kiro_policy_fallback"]["result"], "failed");
    assert_eq!(diagnostics["kiro_policy_fallback"]["failure_stage"], "prepare");
}

#[tokio::test]
async fn kiro_policy_fallback_cannot_negotiate_above_key_effort_ceiling() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate_refusal_then_model_success))
        .route("/List-Available-Models", get(|| async {
            Json(json!({"models": [{"modelId":"claude-opus-5"}, {"modelId":"claude-opus-4.6",
                "additionalModelRequestFieldsSchema":{"properties":{
                    "output_config":{"properties":{"effort":{"enum":["high","max"],"default":"high"}}}
                }}
            }]}))
        }))
        .with_state(captured.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("address"));
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);
    let store = Arc::new(RecordingControlStore {
        reasoning_mode: llm_access_core::store::KeyReasoningMode::Cap,
        ..Default::default()
    });
    let state = legacy_refusal_state(store.clone(), policy_fallback_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({"model":"claude-opus-5-max","max_tokens":128,
            "messages":[{"role":"user","content":"hello"}],"stream":false})
                .to_string(),
            ))
            .expect("request"),
    )
    .await;
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    server.abort();
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{}", String::from_utf8_lossy(&body));
    let requests = captured.requests.lock().expect("requests");
    let generated = requests
        .iter()
        .filter(|request| request.path == "/generateAssistantResponse")
        .collect::<Vec<_>>();
    assert_eq!(generated.len(), 1, "fallback must not send an effort above the key ceiling");
    assert!(generated[0].body["conversationState"]["currentMessage"]["userInputMessage"]
        ["content"]
        .as_str()
        .expect("content")
        .contains("<thinking_effort>medium</thinking_effort>"));
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].error_class.as_deref(), Some("kiro_policy_fallback_prepare_failed"));
}

#[tokio::test]
async fn kiro_stream_policy_fallback_prepare_failure_returns_bad_gateway() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_refusal_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let mut state = legacy_refusal_state(
        store.clone(),
        policy_fallback_kiro_route_store_for_model("disabled-fallback"),
    );
    state.set_kiro_model_registry(Arc::new(
        crate::kiro_models::KiroModelRegistry::from_records(vec![AdminKiroModelProfile {
            model_id: "disabled-fallback".to_string(),
            kind: KIRO_MODEL_PROFILE_KIND_CUSTOM.to_string(),
            display_name: "Disabled fallback".to_string(),
            target_model_id: "claude-opus-4-6".to_string(),
            system_prompt: None,
            subtract_system_prompt_tokens: false,
            system_prompt_token_offset: 5_000,
            enabled: false,
            created_at_ms: 1,
            updated_at_ms: 1,
        }])
        .expect("model registry"),
    ));
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header("x-session-id", "06e276a4-4c07-452a-a48a-cf39012995d7")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let response_body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let response_body =
        serde_json::from_slice::<serde_json::Value>(&response_body).expect("JSON error response");
    assert_eq!(response_body["error"]["type"], "api_error");
    assert_eq!(
        without_usage_id(response_body.clone())["error"]["message"],
        "Upstream service unavailable."
    );
    assert_eq!(
        captured
            .requests
            .lock()
            .expect("captured requests")
            .iter()
            .filter(|request| request.path == "/generateAssistantResponse")
            .count(),
        1
    );
    assert!(store
        .moderation_records
        .lock()
        .expect("moderation records")
        .is_empty());
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 502);
    assert!(!events[0].session_blocked);
    assert_eq!(events[0].error_class.as_deref(), Some("kiro_policy_fallback_prepare_failed"));
}

#[tokio::test]
async fn kiro_non_stream_policy_refusal_falls_back_to_configured_model() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_refusal_then_model_success_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("load moderation gate");
    let mut state = legacy_refusal_state(store.clone(), policy_fallback_kiro_route_store());
    state.set_moderation_gate(gate);
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header("x-session-id", "4d26174b-9443-4c4e-bc57-16984635c361")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-5",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false
                }"#,
            ))
            .expect("request"),
    )
    .await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");

    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("json response");
    assert_eq!(status, StatusCode::OK, "response body: {body}");
    assert!(
        body["content"].as_array().is_some_and(|blocks| blocks
            .iter()
            .any(|block| block["type"] == "text" && block["text"] == "fallback ok")),
        "response body: {body}"
    );
    let requests = captured.requests.lock().expect("captured requests");
    let generate_requests = requests
        .iter()
        .filter(|request| request.path == "/generateAssistantResponse")
        .collect::<Vec<_>>();
    assert_eq!(generate_requests.len(), 2);
    assert_eq!(
        generate_requests[0]
            .body
            .pointer("/conversationState/currentMessage/userInputMessage/modelId")
            .and_then(serde_json::Value::as_str),
        Some("claude-opus-5")
    );
    assert_eq!(
        generate_requests[1]
            .body
            .pointer("/conversationState/currentMessage/userInputMessage/modelId")
            .and_then(serde_json::Value::as_str),
        Some("claude-opus-4.6")
    );
    drop(requests);
    assert!(store
        .moderation_records
        .lock()
        .expect("moderation records")
        .is_empty());
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 200);
    assert_eq!(events[0].model.as_deref(), Some("claude-opus-4-6"));
    assert_eq!(events[0].retry.same_account_retry_count, 1);
    assert_eq!(events[0].retry.same_account_retry_reasons, vec![
        "policy_model_fallback".to_string()
    ]);
    let diagnostics = events[0]
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .expect("routing diagnostics");
    assert_eq!(diagnostics["kiro_policy_fallback"]["result"], "succeeded");
    assert_eq!(diagnostics["kiro_policy_fallback"]["source_model"], "claude-opus-5");
    assert_eq!(diagnostics["kiro_policy_fallback"]["target_model"], "claude-opus-4-6");
}

#[tokio::test]
async fn kiro_policy_fallback_preserves_local_rpm_limit_and_bedrock_error_branding() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_refusal_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);

    let mut route = static_kiro_route();
    route.policy_fallback_enabled = true;
    route.policy_fallback_model = "claude-opus-4-6".to_string();
    // One catalog lookup plus the original inference exhaust both slots.
    route.account_request_rpm_limit = 2;
    let store = Arc::new(RecordingControlStore::default());
    let route_store: Arc<dyn ProviderRouteStore> = Arc::new(StaticRouteStore {
        kiro_route: route,
    });
    let mut state = legacy_refusal_state(store.clone(), route_store);
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("load moderation gate");
    state.set_moderation_gate(gate);

    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header("x-session-id", "f09f45bf-c5ad-4d8b-9e6d-e64fcba90b26")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-5",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}]
                }"#,
            ))
            .expect("request"),
    )
    .await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(response.headers().get(header::RETRY_AFTER).is_some());
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response body");
    assert!(body.contains("Rate limit exceeded."), "body: {body}");
    assert!(!body.to_ascii_lowercase().contains("kiro"), "body: {body}");

    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 429);
    let diagnostics = events[0]
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .expect("routing diagnostics");
    assert_eq!(diagnostics["kiro_policy_fallback"]["failure_status"], 429);
    let step = &diagnostics["kiro_policy_fallback"]["switches"][0];
    assert_eq!(step["sent_upstream"], false);
    assert_eq!(step["local_rpm"]["limit"], 2);
    assert_eq!(step["local_rpm"]["observed"], 2);
    assert!(step["local_rpm"]["retry_after_ms"]
        .as_u64()
        .is_some_and(|ms| ms > 0));
    assert_eq!(events[0].error_class.as_deref(), Some("account_rpm_limit_exceeded"));
    assert_eq!(events[0].retry.same_account_retry_count, 0);
    assert_eq!(
        diagnostics["protocol_attempts"]
            .as_array()
            .expect("sends")
            .len(),
        1
    );
}

#[tokio::test]
async fn kiro_policy_fallback_refusal_records_bounded_switches_without_banning() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_refusal_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("load moderation gate");
    let mut state = legacy_refusal_state(store.clone(), policy_fallback_kiro_route_store());
    state.set_moderation_gate(gate);
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header("x-session-id", "b1500573-6538-4dc0-99a0-eeac78f1b913")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-5",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false
                }"#,
            ))
            .expect("request"),
    )
    .await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response");
    let body: serde_json::Value = serde_json::from_slice(&body).expect("JSON");
    assert_eq!(body["stop_reason"], "refusal");
    wait_for_usage_event_count(&store, 1).await;
    assert_eq!(
        captured
            .requests
            .lock()
            .expect("captured requests")
            .iter()
            .filter(|request| request.path == "/generateAssistantResponse")
            .count(),
        3
    );
    let records = store.moderation_records.lock().expect("moderation records");
    assert!(records.is_empty());
    drop(records);
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 403);
    assert!(!events[0].session_blocked);
    let diagnostics = events[0]
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .expect("routing diagnostics");
    assert_eq!(diagnostics["kiro_policy_fallback"]["result"], "refused");
    let steps = diagnostics["kiro_policy_fallback"]["switches"]
        .as_array()
        .expect("switches");
    assert_eq!(steps.len(), 2);
    assert_eq!(steps[0]["to"], "claude-opus-4.6");
    assert_eq!(steps[1]["to"], "claude-opus-4.8");
    assert!(steps.iter().all(|step| step["result"] == "refused"));
}

#[tokio::test]
async fn kiro_policy_fallback_uses_same_account_before_other_providers_for_same_missing_and_refused_models(
) {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for stream in [false, true] {
        for (configured, expected) in [
            ("claude-opus-4-8", vec!["claude-opus-4.8", "claude-opus-4.6"]),
            ("claude-opus-5.5", vec!["claude-opus-4.8", "claude-opus-4.6"]),
            ("claude-opus-4-7", vec!["claude-opus-4.8", "claude-opus-4.7", "claude-opus-4.6"]),
        ] {
            super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
            let captured = Arc::new(CapturedKiroUpstream::default());
            let base = spawn_fake_kiro_refusal_then_model_success_upstream(captured.clone()).await;
            std::env::set_var("KIRO_UPSTREAM_BASE_URL", &base);
            std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &base);
            let store = Arc::new(RecordingControlStore::default());
            let state = legacy_refusal_state(
                store.clone(),
                policy_fallback_kiro_route_store_for_model(configured),
            );
            let response=super::provider_entry(state,Request::builder().method("POST").uri("/api/kiro-gateway/v1/messages")
                .header("x-api-key","valid-secret").header(header::CONTENT_TYPE,"application/json")
                .body(Body::from(json!({"model":"claude-opus-4-8","max_tokens":64,"messages":[{"role":"user","content":"hello"}],"stream":stream}).to_string())).expect("request")
            ).await;
            let body = to_bytes(response.into_body(), 1024 * 1024)
                .await
                .expect("body");
            std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
            std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
            wait_for_usage_event_count(&store, 1).await;
            let body = String::from_utf8_lossy(&body);
            assert!(body.contains("fallback ok"), "{body}");
            let requests = captured.requests.lock().expect("requests");
            let actual: Vec<_> = requests
                .iter()
                .filter(|req| req.path == "/generateAssistantResponse")
                .map(|req| {
                    assert_eq!(req.authorization.as_deref(), Some("Bearer kiro-upstream-token"));
                    req.body
                        .pointer("/conversationState/currentMessage/userInputMessage/modelId")
                        .and_then(serde_json::Value::as_str)
                        .expect("model")
                })
                .collect();
            assert_eq!(actual, expected);
            let events = store.usage_events.lock().expect("one event");
            assert_eq!(events.len(), 1);
            let trace: serde_json::Value = serde_json::from_str(
                events[0]
                    .routing_diagnostics_json
                    .as_deref()
                    .expect("trace"),
            )
            .expect("json");
            let steps = trace["kiro_policy_fallback"]["switches"]
                .as_array()
                .expect("steps");
            assert_eq!(steps.len() + 1, expected.len());
            assert_eq!(steps.last().expect("last")["result"], "succeeded");
            assert_eq!(steps.last().expect("last")["selection"], "recommended");
            assert_eq!(trace["protocol_attempts"].as_array().expect("sends").len(), expected.len());
        }
    }
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
}

#[tokio::test]
async fn kiro_stream_refusal_closes_a_messages_turn_without_banning() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_refusal_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("load moderation gate");
    let mut state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    state.set_moderation_gate(gate);
    let session_id = "285c9d2b-cba2-4e77-aa6a-433bc15914f2";
    let response = super::provider_entry(
        state.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header("x-session-id", session_id)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-4-7",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(body.contains(r#""stop_reason":"refusal""#), "{body}");
    assert_eq!(body.matches("event: message_stop").count(), 1, "{body}");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert!(store
        .moderation_records
        .lock()
        .expect("moderation records")
        .is_empty());
    assert_eq!(captured.requests.lock().expect("captured requests").len(), 1);
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events[0].status_code, 403);
    assert!(!events[0].session_blocked);
    assert_eq!(events[0].error_class.as_deref(), Some("kiro_upstream_refusal"));
    assert_eq!(events[0].stream.stream_completed_cleanly, Some(true));
}

#[tokio::test]
async fn kiro_stream_policy_fallback_preserves_client_tool_results() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_refusal_then_model_success_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("load moderation gate");
    let mut state = legacy_refusal_state(store.clone(), policy_fallback_kiro_route_store());
    state.set_moderation_gate(gate);
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header("x-session-id", "92348f6f-684f-493e-aeb2-b0e2a228eb6b")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-5",
                    "max_tokens": 128,
                    "tools": [{"name":"Read", "input_schema":{"type":"object"}}],
                    "messages": [
                        {"role":"user", "content":"Suggest an FFmpeg command for an image sequence."},
                        {"role":"assistant", "content":[{"type":"tool_use","id":"read_manifest","name":"Read","input":{}}]},
                        {"role":"user", "content":[{"type":"tool_result","tool_use_id":"read_manifest","content":"frame_001.png, frame_002.png"}]}
                    ],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("stream response body");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(body.contains("allback ok"), "stream body: {body}");
    assert_public_response_model(&body, true, "claude-opus-5");
    assert!(!body.contains("permission_error"));
    assert_eq!(body.matches("event: message_start").count(), 1);
    assert_eq!(body.matches("event: message_stop").count(), 1);
    assert!(store
        .moderation_records
        .lock()
        .expect("moderation records")
        .is_empty());
    let requests = captured.requests.lock().expect("captured requests");
    let generated: Vec<_> = requests
        .iter()
        .filter(|request| request.path == "/generateAssistantResponse")
        .map(|request| &request.body["conversationState"])
        .collect();
    assert_eq!(generated.len(), 2);
    let current = "userInputMessage";
    let original = &generated[0]["currentMessage"][current];
    let alternate = &generated[1]["currentMessage"][current];
    assert_eq!(alternate["modelId"], "claude-opus-4.6");
    let tool_results = &original["userInputMessageContext"]["toolResults"];
    assert_eq!(tool_results[0]["toolUseId"], "read_manifest");
    assert_eq!(tool_results[0]["content"][0]["text"], "frame_001.png, frame_002.png");
    assert_eq!(alternate["userInputMessageContext"]["toolResults"], *tool_results);
    assert_eq!(generated[0]["conversationId"], generated[1]["conversationId"]);
    drop(requests);
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 200);
    assert_eq!(events[0].model.as_deref(), Some("claude-opus-5"));
    assert_eq!(request_attempts(&events[0])[0]["model"], "claude-opus-4-6");
    let diagnostics = events[0]
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .expect("routing diagnostics");
    assert_eq!(diagnostics["kiro_policy_fallback"]["result"], "succeeded");
    assert_eq!(diagnostics["kiro_policy_fallback"]["client_tool_result_count"], 1);
}

#[tokio::test]
async fn kiro_non_stream_policy_fallback_survives_exhausted_same_account_retry_budget() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base =
        spawn_fake_kiro_empty_then_refusal_then_model_success_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("load moderation gate");
    let mut state = legacy_refusal_state(store.clone(), policy_fallback_kiro_route_store());
    state.set_moderation_gate(gate);
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header("x-session-id", "6c8a1f2e-3b44-4d55-9e66-778899aabbcc")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-5",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false
                }"#,
            ))
            .expect("request"),
    )
    .await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");

    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("json response");
    assert_eq!(status, StatusCode::OK, "response body: {body}");
    assert!(
        body["content"].as_array().is_some_and(|blocks| blocks
            .iter()
            .any(|block| block["type"] == "text" && block["text"] == "fallback ok")),
        "response body: {body}"
    );
    let requests = captured.requests.lock().expect("captured requests");
    let generate_requests = requests
        .iter()
        .filter(|request| request.path == "/generateAssistantResponse")
        .collect::<Vec<_>>();
    assert_eq!(generate_requests.len(), 4);
    assert_eq!(
        generate_requests[3]
            .body
            .pointer("/conversationState/currentMessage/userInputMessage/modelId")
            .and_then(serde_json::Value::as_str),
        Some("claude-opus-4.6")
    );
    drop(requests);
    assert!(store
        .moderation_records
        .lock()
        .expect("moderation records")
        .is_empty());
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 200);
    assert!(!events[0].session_blocked);
    assert_eq!(events[0].model.as_deref(), Some("claude-opus-4-6"));
    assert!(events[0].retry.same_account_retry_count >= 3);
    assert!(events[0]
        .retry
        .same_account_retry_reasons
        .iter()
        .any(|reason| reason == "empty_stream"));
    assert!(events[0]
        .retry
        .same_account_retry_reasons
        .iter()
        .any(|reason| reason == "policy_model_fallback"));
    let diagnostics = events[0]
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .expect("routing diagnostics");
    assert_eq!(diagnostics["kiro_policy_fallback"]["result"], "succeeded");
}

#[tokio::test]
async fn kiro_stream_policy_fallback_survives_exhausted_same_account_retry_budget() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base =
        spawn_fake_kiro_empty_then_refusal_then_model_success_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("load moderation gate");
    let mut state = legacy_refusal_state(store.clone(), policy_fallback_kiro_route_store());
    state.set_moderation_gate(gate);
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header("x-session-id", "7d9b2e3f-4c55-4e66-af77-8899aabbccdd")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-5",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("stream response body");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(body.contains("allback ok"), "stream body: {body}");
    assert_public_response_model(&body, true, "claude-opus-5");
    assert!(!body.contains("permission_error"));
    assert!(store
        .moderation_records
        .lock()
        .expect("moderation records")
        .is_empty());
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.path == "/generateAssistantResponse")
            .count(),
        4
    );
    drop(requests);
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 200);
    assert!(!events[0].session_blocked);
    assert_eq!(events[0].model.as_deref(), Some("claude-opus-5"));
    assert_eq!(request_attempts(&events[0])[0]["model"], "claude-opus-4-6");
    assert!(events[0].retry.same_account_retry_count >= 3);
    assert!(events[0]
        .retry
        .same_account_retry_reasons
        .iter()
        .any(|reason| reason == "empty_stream"));
    assert!(events[0]
        .retry
        .same_account_retry_reasons
        .iter()
        .any(|reason| reason == "policy_model_fallback"));
    let diagnostics = events[0]
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .expect("routing diagnostics");
    assert_eq!(diagnostics["kiro_policy_fallback"]["result"], "succeeded");
}

#[tokio::test]
async fn kiro_dispatch_does_not_refresh_missing_status_on_request_path() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let mut route = static_kiro_route();
    route.auth_json = format!(
        r#"{{
                "accessToken":"kiro-upstream-token",
                "machineId":"{}",
                "apiRegion":"us-east-1"
            }}"#,
        "a".repeat(64)
    );
    route.cached_status = None;
    route.cached_remaining_credits = None;
    route.cached_balance = None;
    route.cached_cache = None;
    let route_store = Arc::new(CapturingKiroStatusRouteStore {
        route: Arc::new(Mutex::new(route)),
        updates: Arc::new(Mutex::new(Vec::new())),
    });
    let state = super::ProviderState::new(Arc::new(TestStore), route_store.clone());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let updates = route_store.updates.lock().expect("updates");
    assert!(updates.is_empty());
    let requests = captured.requests.lock().expect("captured requests");
    let paths = requests
        .iter()
        .map(|request| request.path.as_str())
        .collect::<Vec<_>>();
    assert_eq!(paths, vec!["/generateAssistantResponse"]);
}

#[tokio::test]
async fn kiro_dispatch_applies_key_model_mapping_before_upstream_conversion() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let mut route = static_kiro_route();
    route.model_name_map_json = r#"{"claude-haiku-4-5-20251001":"claude-sonnet-4-6"}"#.to_string();
    let state = super::ProviderState::new(
        Arc::new(TestStore),
        Arc::new(StaticRouteStore {

            kiro_route: route,
        }),
    );
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-haiku-4-5-20251001",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].body["conversationState"]["currentMessage"]["userInputMessage"]["modelId"],
        "claude-sonnet-4.6"
    );
}

#[tokio::test]
async fn kiro_dispatch_sends_history_images_without_stable_session_upstream() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                serde_json::json!({
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [
                        {
                            "role": "user",
                            "content": [
                                {
                                    "type": "image",
                                    "source": {
                                        "type": "base64",
                                        "media_type": "image/png",
                                        "data": SAMPLE_PNG_BASE64
                                    }
                                },
                                {"type": "text", "text": "old image"}
                            ]
                        },
                        {"role": "assistant", "content": "ok"},
                        {"role": "user", "content": "continue"}
                    ],
                    "stream": false
                })
                .to_string(),
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 1);
    let history_user = requests[0].body["conversationState"]["history"]
        .as_array()
        .and_then(|history| {
            history.iter().find_map(|message| {
                let user = message.get("userInputMessage")?;
                (user.get("content") == Some(&serde_json::json!("old image"))).then_some(user)
            })
        })
        .expect("history image user message should be present");
    assert_eq!(history_user["content"], "old image");
    assert_eq!(history_user["images"][0]["format"], "png");
    assert_eq!(history_user["origin"], "AI_EDITOR");
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 200);
    assert_eq!(events[0].endpoint, "/v1/messages");
    assert_eq!(events[0].request_url, "/api/kiro-gateway/v1/messages");
}

#[tokio::test]
async fn kiro_dispatch_rejects_more_than_five_documents_before_upstream() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
            state,
            Request::builder()
                .method("POST")
                .uri("/api/kiro-gateway/v1/messages")
                .header("x-api-key", "valid-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{
                            "role": "user",
                            "content": [
                                {"type": "document", "name": "doc-1.txt", "source": {"type": "text", "media_type": "text/plain", "data": "one"}},
                                {"type": "document", "name": "doc-2.txt", "source": {"type": "text", "media_type": "text/plain", "data": "two"}},
                                {"type": "document", "name": "doc-3.txt", "source": {"type": "text", "media_type": "text/plain", "data": "three"}},
                                {"type": "document", "name": "doc-4.txt", "source": {"type": "text", "media_type": "text/plain", "data": "four"}},
                                {"type": "document", "name": "doc-5.txt", "source": {"type": "text", "media_type": "text/plain", "data": "five"}},
                                {"type": "document", "name": "doc-6.txt", "source": {"type": "text", "media_type": "text/plain", "data": "six"}},
                                {"type": "text", "text": "Summarize these documents."}
                            ]
                        }],
                        "stream": false
                    })
                    .to_string(),
                ))
                .expect("request"),
        )
        .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(body.contains("Too many documents attached"));
    assert!(captured
        .requests
        .lock()
        .expect("captured requests")
        .is_empty());
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 400);
}

#[tokio::test]
async fn kiro_dispatch_keeps_only_the_last_ten_images_before_upstream() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let images = (0..11)
        .map(|index| {
            serde_json::json!({
                "type": "image",
                "source": {
                    "type": "base64",
                    "media_type": "image/png",
                    "data": distinct_sample_png_base64(index)
                }
            })
        })
        .collect::<Vec<_>>();
    let mut content = images;
    content.push(serde_json::json!({
        "type": "text",
        "text": "Describe these images."
    }));
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                serde_json::json!({
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{
                        "role": "user",
                        "content": content
                    }],
                    "stream": false
                })
                .to_string(),
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 1);
    let images = requests[0].body["conversationState"]["currentMessage"]["userInputMessage"]
        ["images"]
        .as_array()
        .expect("images array");
    assert_eq!(images.len(), 10);
    assert_eq!(images[0]["source"]["bytes"], distinct_sample_png_base64(1));
    assert_eq!(images[9]["source"]["bytes"], distinct_sample_png_base64(10));
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 200);
}

#[tokio::test]
async fn kiro_dispatch_preserves_opus_images_and_drops_empty_upload_messages() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                serde_json::json!({
                    "model": "claude-opus-4-7",
                    "max_tokens": 128,
                    "messages": [{"role":"user","content":""}, {
                        "role": "user",
                        "content": [
                            {"type": "text", "text": "What is in this image?"},
                            {
                                "type": "image",
                                "source": {
                                    "type": "base64",
                                    "media_type": "image/png",
                                    "data": SAMPLE_PNG_BASE64
                                }
                            }
                        ]
                    }, {"role":"user","content":null}, {"role":"user","content":[]},
                    {"role":"user","content":[{"type":"text","text":" "}]},
                    {"role":"user","content":[{"type":"image","source":{"type":"url","url":"https://example.test/disabled-remote-image.png"}}]}],
                    "stream": false
                })
                .to_string(),
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 1);
    let current = &requests[0].body["conversationState"]["currentMessage"]["userInputMessage"];
    assert_eq!(current["modelId"], "claude-opus-4.7");
    assert_eq!(
        current["content"],
        "<thinking_mode>adaptive</thinking_mode><thinking_effort>medium</thinking_effort>\nWhat \
         is in this image?"
    );
    assert_eq!(current["images"][0]["format"], "png");
    assert_eq!(current["origin"], "AI_EDITOR");
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 200);
    let diagnostics: serde_json::Value = serde_json::from_str(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("routing diagnostics"),
    )
    .expect("valid diagnostics");
    let normalization = &diagnostics["kiro_request_normalization"];
    assert_eq!(normalization["input_message_count"], 6);
    assert_eq!(normalization["retained_message_count"], 1);
    let removed: Vec<_> = normalization["events"]
        .as_array()
        .expect("normalization events")
        .iter()
        .filter(|event| event["action"] == "drop_message")
        .map(|event| {
            event["message_index"]
                .as_u64()
                .expect("original message index")
        })
        .collect();
    assert_eq!(removed, vec![0, 2, 3, 4, 5]);
}

#[tokio::test]
async fn kiro_dispatch_keeps_thinking_model_tags_on_current_turn_only() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                serde_json::json!({
                    "model": "claude-opus-4-7-thinking",
                    "max_tokens": 128,
                    "system": "You are Claude Code, Anthropic's official CLI for Claude.",
                    "messages": [{
                        "role": "user",
                        "content": "Hello"
                    }],
                    "stream": false
                })
                .to_string(),
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 1);
    let state = &requests[0].body["conversationState"];
    assert!(state.get("agentContinuationId").is_none());
    assert_eq!(state.get("agentTaskType").and_then(|v| v.as_str()), Some("vibe"));
    let current = &state["currentMessage"]["userInputMessage"];
    assert_eq!(current["modelId"], "claude-opus-4.7");
    let current_content = current["content"].as_str().expect("current content");
    assert!(current_content.contains("<thinking_mode>adaptive</thinking_mode>"));
    assert!(current_content.contains("<thinking_effort>high</thinking_effort>"));
    assert!(current_content.contains("Hello"));
    let system_prefix = state["history"][0]["userInputMessage"]["content"]
        .as_str()
        .expect("system prefix");
    assert!(!system_prefix.contains("<thinking_effort>"));
    assert!(!system_prefix.contains("claude-opus-4-7-thinking"));
    assert!(system_prefix.contains("You are Claude Code, Anthropic's official CLI for Claude."));
    assert!(!system_prefix.contains("You are powered by the model named Opus 4.7"));
    assert!(!system_prefix.contains("identity override"));
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 200);
}

#[tokio::test]
async fn kiro_dispatch_applies_latest_runtime_feature_configuration() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_capability_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL", &upstream_base);

    let state = super::ProviderState::new(Arc::new(TestStore), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({
                    "model": "claude-opus-4-7",
                    "max_tokens": 128,
                    "system": "Answer concisely.",
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false
                })
                .to_string(),
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();

    assert_eq!(response.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    let feature_request = requests
        .iter()
        .find(|request| request.path == "/featureConfiguration")
        .expect("feature configuration request");
    assert_eq!(feature_request.body["query"], "origin=AI_EDITOR&version=1.7.54");
    assert_eq!(feature_request.body["profileArn"], "arn:aws:kiro:test");
    assert!(feature_request
        .user_agent
        .as_deref()
        .is_some_and(|value| value.contains("api/kiroruntime#1.0.0")));
    let generate_request = requests
        .iter()
        .find(|request| request.path == "/generateAssistantResponse")
        .expect("generate request");
    assert_eq!(generate_request.body["systemPrompt"], "Answer concisely.");
    assert!(generate_request.body["conversationState"]
        .get("history")
        .is_none_or(|history| history.as_array().is_some_and(Vec::is_empty)));
}

#[tokio::test]
async fn kiro_dispatch_optional_effort_reaches_upstream_for_streaming_and_buffered_requests() {
    use llm_access_core::store::KeyReasoningMode::{
        Cap, Default as KeyDefault, Force, Passthrough,
    };
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_capability_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);
    let mut results = Vec::new();
    for stream in [false, true] {
        for (mode, fields, expected) in [
            (KeyDefault, json!({}), Some("medium")),
            (Cap, json!({}), Some("medium")),
            (Cap, json!({"output_config":{"effort":"low"}}), Some("low")),
            (Cap, json!({"output_config":{"effort":"max"}}), Some("medium")),
            (Cap, json!({"thinking":{"type":"disabled"}}), None),
            (Cap, json!({"thinking":{"type":"enabled","budget_tokens":32768}}), Some("medium")),
            (Cap, json!({"thinking":{"type":"enabled","budget_tokens":1024}}), Some("low")),
            (
                KeyDefault,
                json!({"thinking":{"type":"adaptive"},"output_config":{"effort":"high"}}),
                Some("high"),
            ),
            (KeyDefault, json!({"thinking":{"type":"disabled"}}), None),
            (
                KeyDefault,
                json!({"thinking":{"type":"disabled"},"output_config":{"effort":"max"}}),
                Some("high"),
            ),
            (
                KeyDefault,
                json!({"thinking":{"type":"enabled","budget_tokens":16384}}),
                Some("high"),
            ),
            (Passthrough, json!({}), None),
            (
                Passthrough,
                json!({"thinking":{"type":"adaptive"},"output_config":{"effort":"low"}}),
                Some("low"),
            ),
            (Force, json!({"thinking":{"type":"disabled"}}), Some("medium")),
            (
                Force,
                json!({"thinking":{"type":"adaptive"},"output_config":{"effort":"high"}}),
                Some("medium"),
            ),
        ] {
            let store = Arc::new(RecordingControlStore {
                reasoning_mode: mode,
                ..Default::default()
            });
            let state = super::ProviderState::new(store, static_kiro_route_store());
            let mut body = json!({"model":"claude-opus-4-7","max_tokens":32768,"messages":[{"role":"user","content":"hello"}],"stream":stream});
            body.as_object_mut()
                .expect("request")
                .extend(fields.as_object().expect("fields").clone());
            let response = super::provider_entry(
                state,
                Request::builder()
                    .method("POST")
                    .uri("/api/kiro-gateway/v1/messages")
                    .header("x-api-key", "valid-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(body.to_string()))
                    .expect("request"),
            )
            .await;
            let status = response.status();
            let _ = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("response body");
            let wire = captured
                .requests
                .lock()
                .expect("requests")
                .iter()
                .rev()
                .find(|r| r.path == "/generateAssistantResponse")
                .map(|r| r.body.clone())
                .expect("upstream request");
            let expected_thinking = if mode != Force
                && fields
                    .pointer("/thinking/type")
                    .and_then(serde_json::Value::as_str)
                    == Some("disabled")
            {
                Some("disabled")
            } else if expected.is_some() {
                Some("adaptive")
            } else {
                None
            };
            results.push((stream, mode, expected, expected_thinking, status, wire));
        }
    }
    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    for (stream, mode, expected, expected_thinking, status, wire) in results {
        assert_eq!(status, StatusCode::OK, "{mode:?} streaming={stream}");
        assert_eq!(
            wire["additionalModelRequestFields"]["reasoning"]["effort"].as_str(),
            expected,
            "{mode:?} streaming={stream}"
        );
        assert_eq!(
            wire["additionalModelRequestFields"]["thinking"]["type"].as_str(),
            expected_thinking,
            "{mode:?} streaming={stream}"
        );
        let content = wire["conversationState"]["currentMessage"]["userInputMessage"]["content"]
            .as_str()
            .expect("content");
        assert_eq!(content, "hello");
    }
}

#[tokio::test]
async fn kiro_latest_synced_model_aliases_reach_native_upstream_with_key_ceiling() {
    use llm_access_core::store::KeyReasoningMode::{Cap, Passthrough};
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let app = Router::new()
        .route("/generateAssistantResponse", post(fake_kiro_generate))
        .route("/featureConfiguration", get(fake_kiro_feature_configuration))
        .route(
            "/List-Available-Models",
            get(|| async {
                Json(json!({"models": (["claude-opus-5.5", "claude-sonnet-4.7"].map(|model| json!({
                    "modelId": model,
                    "additionalModelRequestFieldsSchema": {"properties": {
                        "thinking": {"properties": {"type": {"enum": ["disabled", "adaptive"]}}},
                        "reasoning": {"properties": {"effort": {
                            "enum": ["low", "medium", "high", "xhigh", "max"], "default": "high"
                        }}}
                    }}
                })))}))
            }),
        )
        .with_state(captured.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind upstream");
    let upstream_base = format!("http://{}", listener.local_addr().expect("address"));
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);
    let registry = Arc::new(
        crate::kiro_models::KiroModelRegistry::new(
            Vec::new(),
            ["claude-opus-5.5", "claude-sonnet-4.7"]
                .map(|id| crate::kiro_models::KiroUpstreamModel {
                    model_id: id.into(),
                    display_name: id.into(),
                    created: 1_800_000_000,
                })
                .to_vec(),
        )
        .expect("registry"),
    );
    let mut results = Vec::new();
    for stream in [false, true] {
        for base in ["claude-opus-5.5", "claude-sonnet-4.7"] {
            for (mode, suffix, client_effort, expected) in [
                (Passthrough, "max", None, "max"),
                (Cap, "max", None, "medium"),
                (Cap, "thinking-xhigh", None, "medium"),
                (Cap, "low", None, "low"),
                (Cap, "max", Some("low"), "low"),
                (Cap, "low", Some("max"), "medium"),
            ] {
                let store = Arc::new(RecordingControlStore {
                    reasoning_mode: mode,
                    ..Default::default()
                });
                let mut state = super::ProviderState::new(store, static_kiro_route_store());
                state.set_kiro_model_registry(registry.clone());
                let model = format!("{base}-{suffix}");
                let mut body = json!({"model":model,"max_tokens":128,"messages":[{"role":"user","content":"hello"}],"stream":stream});
                if let Some(effort) = client_effort {
                    body["output_config"] = json!({"effort":effort});
                }
                let response = super::provider_entry(
                    state,
                    Request::builder()
                        .method("POST")
                        .uri("/api/kiro-gateway/v1/messages")
                        .header("x-api-key", "valid-secret")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body.to_string()))
                        .expect("request"),
                )
                .await;
                let status = response.status();
                let response_body = to_bytes(response.into_body(), usize::MAX)
                    .await
                    .expect("body");
                let wire = captured
                    .requests
                    .lock()
                    .expect("requests")
                    .last()
                    .expect("request")
                    .body
                    .clone();
                results.push((stream, model, base, expected, status, response_body, wire));
            }
        }
    }
    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    server.abort();
    for (stream, model, base, expected, status, body, wire) in results {
        assert_eq!(
            status,
            StatusCode::OK,
            "{model} streaming={stream}: {}",
            String::from_utf8_lossy(&body)
        );
        assert_public_response_model(std::str::from_utf8(&body).expect("UTF-8"), stream, &model);
        assert_eq!(
            wire["conversationState"]["currentMessage"]["userInputMessage"]["modelId"],
            base
        );
        assert_eq!(wire["additionalModelRequestFields"]["reasoning"]["effort"], expected);
        assert_eq!(wire["additionalModelRequestFields"]["thinking"]["type"], "adaptive");
    }
}

#[tokio::test]
async fn kiro_dispatch_enforces_key_effort_over_client_xhigh() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_capability_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);

    let store = Arc::new(RecordingControlStore {
        reasoning_mode: llm_access_core::store::KeyReasoningMode::Force,
        ..Default::default()
    });
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let request = |effort: &str| {
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({
                    "model": "claude-opus-4-7",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false,
                    "thinking": {"type": "adaptive", "display": "summarized"},
                    "output_config": {"effort": effort}
                })
                .to_string(),
            ))
            .expect("request")
    };

    let accepted = super::provider_entry(state.clone(), request("medium")).await;
    let overridden = super::provider_entry(state, request("xhigh")).await;
    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();

    assert_eq!(accepted.status(), StatusCode::OK);
    assert_eq!(overridden.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].path, "/List-Available-Models");
    assert!(requests[0]
        .user_agent
        .as_deref()
        .is_some_and(|value| value.contains("api/kirocontrolplanebearer#1.0.0")));
    assert_eq!(requests[1].path, "/generateAssistantResponse");
    assert_eq!(requests[1].body["additionalModelRequestFields"]["reasoning"]["effort"], "medium");
    let content = requests[1].body["conversationState"]["currentMessage"]["userInputMessage"]
        ["content"]
        .as_str()
        .expect("current content");
    assert_eq!(content, "hello");
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].status_code, 200);
    assert_eq!(requests[2].body["additionalModelRequestFields"]["reasoning"]["effort"], "medium");
}

#[tokio::test]
async fn kiro_dispatch_key_effort_overrides_thinking_model_default() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_capability_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);

    let store = Arc::new(RecordingControlStore {
        reasoning_mode: llm_access_core::store::KeyReasoningMode::Force,
        ..Default::default()
    });
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({
                    "model": "claude-opus-4-6-thinking",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false
                })
                .to_string(),
            ))
            .expect("request"),
    )
    .await;
    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();

    assert_eq!(response.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].path, "/List-Available-Models");
    assert_eq!(requests[1].path, "/generateAssistantResponse");
    assert_eq!(
        requests[1].body["additionalModelRequestFields"]["output_config"]["effort"],
        "medium"
    );
    let content = requests[1].body["conversationState"]["currentMessage"]["userInputMessage"]
        ["content"]
        .as_str()
        .expect("current content");
    assert_eq!(content, "hello");
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 200);
}

#[tokio::test]
async fn kiro_dispatch_surfaces_retryable_capability_discovery_failure() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_capability_failure_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({
                    "model": "claude-opus-4-7",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "thinking": {"type": "adaptive"}
                })
                .to_string(),
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response
            .headers()
            .get(header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok()),
        Some("1")
    );
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    assert!(String::from_utf8_lossy(&body).contains("Service unavailable."));
    assert!(captured
        .requests
        .lock()
        .expect("captured requests")
        .is_empty());
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 503);
    assert_eq!(events[0].error_class.as_deref(), Some("aws_bedrock_capability_discovery_failed"));
    assert!(events[0]
        .error_message
        .as_deref()
        .is_some_and(|message| message.contains("control-plane access denied")));
    assert!(!events[0]
        .error_message
        .as_deref()
        .expect("capability error message")
        .to_ascii_lowercase()
        .contains("kiro"));
    assert_eq!(events[0].quota_failover_count, 1);
    let diagnostics = events[0]
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .expect("capability failure diagnostics");
    assert_eq!(diagnostics["aws_bedrock_capability_failures"][0]["account_name"], "kiro-a");
    assert_eq!(diagnostics["aws_bedrock_capability_failures"][0]["egress"], "direct");
}

#[tokio::test]
async fn kiro_dispatch_fails_over_when_one_account_cannot_discover_capabilities() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_capability_failover_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream_base);
    std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream_base);
    let preferred =
        BTreeMap::from([("claude-opus-4-7".to_string(), vec!["capability-fail".to_string()])]);
    let mut failing = kiro_route_for_account("capability-fail", "capability-fail-token");
    failing.model_group_preferred_account_names = preferred.clone();
    let mut succeeding = kiro_route_for_account("capability-success", "capability-success-token");
    succeeding.model_group_preferred_account_names = preferred;
    let route_store = Arc::new(StaticMultiKiroRouteStore {
        kiro_routes: vec![failing, succeeding],
    });
    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), route_store);

    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({
                    "model": "claude-opus-4-7",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "thinking": {"type": "adaptive"},
                    "stream": false
                })
                .to_string(),
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();

    assert_eq!(response.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    assert!(requests.iter().any(|request| {
        request.path == "/generateAssistantResponse"
            && request.authorization.as_deref() == Some("Bearer capability-success-token")
    }));
    drop(requests);
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 200);
    assert_eq!(events[0].account_name.as_deref(), Some("capability-success"));
    assert_eq!(events[0].quota_failover_count, 1);
}

#[tokio::test]
async fn kiro_dispatch_returns_json_service_unavailable_when_no_route_exists() {
    let state = super::ProviderState::new(Arc::new(TestStore), empty_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}]
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    assert_provider_neutral_json_error(
        response,
        StatusCode::SERVICE_UNAVAILABLE,
        "api_error",
        "Service unavailable.",
    )
    .await;
}

#[tokio::test]
async fn kiro_preferred_anthropic_mode_routes_supported_models_to_kiro_first() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let kiro_captured = Arc::new(CapturedKiroUpstream::default());
    let kiro_upstream_base = spawn_fake_kiro_upstream(kiro_captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", kiro_upstream_base);

    let anthropic_captured = Arc::new(CapturedAnthropicUpstream::default());
    let anthropic_base_url = spawn_fake_anthropic_upstream(anthropic_captured.clone()).await;
    let mode = "kiro_before_anthropic";
    let route_store = Arc::new(StaticKiroWithAnthropicRouteStore {
        kiro_route: static_kiro_route(),
        anthropic_pool_mode: mode.to_string(),
        anthropic_model_channel_preferences: std::collections::BTreeMap::new(),
        anthropic_routes: vec![anthropic_upstream_route(anthropic_base_url, mode)],
    });
    let state = super::ProviderState::new(Arc::new(TestStore), route_store);

    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-opus-4-8",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let kiro_requests = kiro_captured.requests.lock().expect("kiro requests");
    assert_eq!(kiro_requests.len(), 1);
    assert_eq!(kiro_requests[0].path, "/generateAssistantResponse");
    drop(kiro_requests);
    let anthropic_request_count = anthropic_captured
        .request_count
        .lock()
        .expect("anthropic requests");
    assert_eq!(*anthropic_request_count, 0);
}

#[tokio::test]
async fn kiro_preferred_anthropic_mode_falls_back_on_unsupported_kiro_model() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    std::env::set_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV, "1");
    let anthropic_captured = Arc::new(CapturedAnthropicUpstream::default());
    let anthropic_base_url = spawn_fake_anthropic_upstream(anthropic_captured.clone()).await;
    let mode = "kiro_before_anthropic";
    let route_store = Arc::new(StaticKiroWithAnthropicRouteStore {
        kiro_route: static_kiro_route(),
        anthropic_pool_mode: mode.to_string(),
        anthropic_model_channel_preferences: std::collections::BTreeMap::new(),
        anthropic_routes: vec![anthropic_upstream_route(anthropic_base_url, mode)],
    });
    let state = super::ProviderState::new(Arc::new(TestStore), route_store);

    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-fable-5",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV);

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(body.contains("direct ok"), "body: {body}");
    let anthropic_request_count = anthropic_captured
        .request_count
        .lock()
        .expect("anthropic requests");
    assert_eq!(*anthropic_request_count, 1);
}

#[test]
fn only_stable_session_evidence_scopes_kiro_bans_to_a_conversation() {
    use super::kiro_model::{kiro_moderation_session_id, resolve_kiro_request_session};
    let mut headers = HeaderMap::new();
    let generated = resolve_kiro_request_session(&headers, None);
    assert_eq!(kiro_moderation_session_id(&generated), None);
    headers.insert("x-kiro-root-conversation-id", header::HeaderValue::from_static("parent"));
    let root = resolve_kiro_request_session(&headers, None);
    assert_eq!(kiro_moderation_session_id(&root), Some("parent"));
    headers.insert("x-kiro-conversation-id", header::HeaderValue::from_static("task"));
    let explicit = resolve_kiro_request_session(&headers, None);
    assert_eq!(kiro_moderation_session_id(&explicit), Some("task"));
}

async fn native_content_reviewer() -> Arc<AtomicUsize> {
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(AtomicUsize::new(0));
    let calls = captured.clone();
    let app=Router::new().fallback(move |request: Request<Body>| {
        let calls=calls.clone();
        async move {
            if request.uri().path()=="/featureConfiguration" {
                return Json(json!({"configuration":{}})).into_response();
            }
            assert_eq!(request.uri().path(),"/generateAssistantResponse");
            calls.fetch_add(1, Ordering::SeqCst);
            let decision=json!({"outcome":"block","risk_level":"high","policy_relevant_action":true,
                 "suspicious_operational_context":false,"self_declared_safe_context":false,"rationale":"fixture"});
            kiro_safeguards::native(vec![
                ("assistantResponseEvent",json!({"content":decision.to_string()})),
                ("metadataEvent", json!({"stopReason":"END_TURN","tokenUsage":{"uncachedInputTokens":11,"outputTokens":4}})),
                ("meteringEvent",json!({"unit":"credit","usage":0.002})),
            ])
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", listener.local_addr().expect("address"));
    tokio::spawn(async move { axum::serve(listener, app).await.expect("test server") });
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &base);
    std::env::set_var("KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL", &base);
    captured
}

#[tokio::test]
async fn kiro_preferred_anthropic_mode_keeps_moderation_before_fallback() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    for mode in ["kiro_before_anthropic", "preferred_before_kiro"] {
        check_anonymous_kiro_retries(mode).await;
    }
}

async fn check_anonymous_kiro_retries(mode: &str) {
    let review_captured = native_content_reviewer().await;

    let grok = Arc::new(CapturedAnthropicUpstream::default());
    let managed = spawn_fake_anthropic_rate_limited_upstream(grok.clone()).await;
    let anthropic_captured = Arc::new(CapturedAnthropicUpstream::default());
    let anthropic_base_url = spawn_fake_anthropic_upstream(anthropic_captured.clone()).await;
    let route_store = Arc::new(StaticKiroWithAnthropicRouteStore {
        kiro_route: static_kiro_route(),
        anthropic_pool_mode: mode.to_string(),
        anthropic_model_channel_preferences: std::collections::BTreeMap::new(),
        anthropic_routes: vec![anthropic_upstream_route(anthropic_base_url, mode)],
    });
    let store = Arc::new(RecordingControlStore::default());
    {
        let mut snapshot = store
            .moderation_snapshot
            .lock()
            .expect("moderation snapshot");
        snapshot.keywords.push(ModerationKeyword {
            id: 1,
            keyword: "blocked phrase".to_string(),
            categories: vec!["test".to_string()],
            note: None,
            source: "txt".to_string(),
            created_at_ms: 1,
        });
    }
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("load moderation gate");
    let mut state = super::ProviderState::new_with_config_store(
        store.clone(),
        route_store,
        Arc::new(StaticAdminConfigStore {
            config: AdminRuntimeConfig {
                kiro_review_key_id: Some("review-key".to_string()),
                moderation_fallback_base_url:managed,
                moderation_fallback_api_key:"test-only-managed".into(),
                ..AdminRuntimeConfig::default()
            },
        }),
    );
    state.set_moderation_gate(gate);
    state.set_admin_key_store(Arc::new(StaticReviewAdminKeyStore {
        key: test_review_admin_key().await,
    }));

    let send = |request_id: &'static str| {
        super::provider_entry(
        state.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header("x-request-id", request_id)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-fable-5",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "this has a blocked phrase"}],
                        "stream": false
                    }"#,
            ))
            .expect("request"),
    )
    };
    let (first, second, third) = tokio::join!(send("one"), send("two"), send("three"));
    let last = send("four").await;
    let review_id = {
        let records = store.moderation_records.lock().expect("records");
        assert_eq!(records.len(), 1, "{mode}");
        assert!(records[0].session_id.is_empty());
        assert!(records[0].review_confirmed);
        records[0].hit_key.clone()
    };
    for response in [first, second, third, last] {
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{mode}");
        let body = to_bytes(response.into_body(), 8192)
            .await
            .expect("rejection");
        let message = std::str::from_utf8(&body).expect("json");
        assert!(message.contains("No session was banned"), "{message}");
        assert!(message.contains(&review_id));
    }
    wait_for_usage_event_count(&store, 5).await;
    {
    let events = store.usage_events.lock().expect("usage events");
    let mut reviewed = 0;
    let mut repeated = 0;
    for event in events.iter().filter(|e| e.status_code == 403) {
        assert!(!event.session_blocked);
        assert_eq!(event.error_class.as_deref(), Some("moderation_content_blocked"));
        let trace: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("json");
        let scan = &trace["content_screening"];
        assert_eq!(scan["review_id"], review_id);
        assert_eq!(scan["identity_scope"], "content");
        assert_eq!(trace["review_fallback"]["reason"],"key_disabled");
        assert!(trace.get("review_dispatch").is_none());
        if scan["state"] == "existing_ban" {
            assert_eq!(trace["review_fallback"]["source"],"existing_review");
            assert_eq!(scan["review_confirmed"], true);
            assert!(trace.get("content_review").is_none());
            repeated += 1;
        } else {
            assert_eq!(trace["content_review"]["review_block_scope"], "content");
            reviewed += 1;
        }
    }
    assert_eq!((reviewed, repeated), (1, 3), "{mode}");
    let anthropic_request_count = anthropic_captured
        .request_count
        .lock()
        .expect("anthropic requests");
    assert_eq!(*anthropic_request_count, 0);
    // Only the first request starts a real upstream review.
    assert_eq!(state.request_activity.snapshot(None).rpm, 1);
    assert_eq!(state.request_activity.snapshot(None).in_flight, 0);
    }
    // Enabling the key after the decision allows just the existing Grok
    // route. A managed 429 must not reopen native, direct or Sol inference.
    store
        .moderation_fallback_enabled
        .store(true, Ordering::SeqCst);
    store.fallback.lock().expect("route").sol_pool_fallback = true;
    let rejected = send("five").await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL");
    assert_eq!(review_captured.load(Ordering::SeqCst), 1);
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();

    assert_eq!(rejected.status(), StatusCode::TOO_MANY_REQUESTS, "{mode}");
    let _ = to_bytes(rejected.into_body(), 8192).await.expect("error");
    wait_for_usage_event_count(&store, 6).await;
    assert_eq!(*anthropic_captured.request_count.lock().expect("direct"), 0);
    assert_eq!(*grok.request_count.lock().expect("Grok"), 1);
    let events = store.usage_events.lock().expect("events");
    let last = events
        .iter()
        .find(|event| event.status_code == 429)
        .expect("one denied fallback");
    let data: serde_json::Value = serde_json::from_str(
        last.routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("JSON");
    assert_eq!(data["review_fallback"]["source"], "existing_review");
    assert_eq!(data["review_dispatch"]["receiver"], "grok_build");
    assert_eq!(data["moderation_fallback"]["review_id"], review_id);
    assert!(data.get("sol_pool_fallback").is_none());
    assert_eq!(store.moderation_records.lock().expect("records").len(), 1);
}

#[tokio::test]
async fn kiro_reviewed_block_uses_only_grok_build_when_key_enables_it() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let review_captured = native_content_reviewer().await;

    let direct_captured = Arc::new(CapturedAnthropicUpstream::default());
    let direct_base_url = spawn_fake_anthropic_upstream(direct_captured.clone()).await;
    let fallback_captured = Arc::new(CapturedAnthropicUpstream::default());
    let fallback_base_url = spawn_fake_anthropic_upstream(fallback_captured.clone()).await;
    let route_store = Arc::new(StaticKiroWithAnthropicRouteStore {
        kiro_route: static_kiro_route(),
        anthropic_pool_mode: "kiro_before_anthropic".to_string(),
        anthropic_model_channel_preferences: std::collections::BTreeMap::new(),
        anthropic_routes: vec![anthropic_upstream_route(direct_base_url, "kiro_before_anthropic")],
    });
    let store = Arc::new(RecordingControlStore::default());
    store
        .moderation_fallback_enabled
        .store(true, Ordering::SeqCst);
    store
        .moderation_snapshot
        .lock()
        .expect("moderation snapshot")
        .keywords
        .push(ModerationKeyword {
            id: 1,
            keyword: "blocked phrase".to_string(),
            categories: vec!["test".to_string()],
            note: None,
            source: "txt".to_string(),
            created_at_ms: 1,
        });
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("load moderation gate");
    let mut state = super::ProviderState::new_with_config_store(
        store.clone(),
        route_store,
        Arc::new(StaticAdminConfigStore {
            config: AdminRuntimeConfig {
                kiro_review_key_id: Some("review-key".to_string()),
                moderation_fallback_base_url: fallback_base_url,
                moderation_fallback_api_key: "cursor-fallback-secret".to_string(),
                moderation_fallback_api_key_configured: true,
                moderation_fallback_model: "grok-4.7".to_string(),
                ..AdminRuntimeConfig::default()
            },
        }),
    );
    state.set_moderation_gate(gate);
    state.set_admin_key_store(Arc::new(StaticReviewAdminKeyStore {
        key: test_review_admin_key().await,
    }));

    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-fable-5",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "this has a blocked phrase"}],
                    "tools": [{"name": "web_search", "description": "search", "input_schema": {"type": "object"}}],
                    "stream": false
                }"#,
            ))
            .expect("request"),
    )
    .await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL");
    assert_eq!(review_captured.load(Ordering::SeqCst), 1);
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("fallback response body");
    let body: serde_json::Value = serde_json::from_slice(&body).expect("fallback response JSON");
    assert_eq!(body["model"], "claude-fable-5");
    assert_eq!(
        *direct_captured
            .request_count
            .lock()
            .expect("direct request count"),
        0
    );
    assert_eq!(
        *fallback_captured
            .request_count
            .lock()
            .expect("fallback request count"),
        1
    );
    let fallback_headers = fallback_captured.headers.lock().expect("fallback headers");
    assert_eq!(
        fallback_headers[0]
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok()),
        Some("Bearer cursor-fallback-secret")
    );
    assert_eq!(
        fallback_headers[0]
            .get("x-llm-access-moderation-fallback")
            .and_then(|value| value.to_str().ok()),
        Some("1")
    );
    drop(fallback_headers);
    let fallback_bodies = fallback_captured.bodies.lock().expect("fallback bodies");
    assert_eq!(fallback_bodies[0]["model"], "grok:grok-4.7");
    assert_eq!(fallback_bodies[0]["tools"][0]["name"], "web_search");
    drop(fallback_bodies);

    wait_for_usage_event_count(&store, 2).await;
    let usage_events = store.usage_events.lock().expect("usage events");
    let fallback_usage = usage_events
        .iter()
        .find(|event| event.account_name.as_deref() == Some("moderation-fallback/cursor"))
        .expect("fallback usage event");
    assert_eq!(fallback_usage.model.as_deref(), Some("claude-fable-5"));
    // The fixture echoes the provider-qualified wire model. Record its actual
    // receipt.
    assert_eq!(fallback_usage.mapped_model.as_deref(), Some("grok:grok-4.7"));
    assert_eq!(fallback_usage.input_uncached_tokens, 3);
    assert_eq!(fallback_usage.output_tokens, 2);
    assert!(!fallback_usage.usage_missing);
    assert!(fallback_usage.full_request_json.is_some());
    assert!(fallback_usage.client_request_body_json.is_none());
    assert!(fallback_usage.upstream_request_body_json.is_none());
    let diagnostics: serde_json::Value = serde_json::from_str(
        fallback_usage
            .routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("JSON");
    assert_eq!(diagnostics["request_chain"]["attempt_count"], 1);
    assert_eq!(diagnostics["review_fallback"]["source"], "review");
    assert_eq!(diagnostics["review_fallback"]["reason"], "legacy_grok");
    assert_eq!(diagnostics["review_dispatch"]["receiver"], "grok_build");
    assert_eq!(diagnostics["review_dispatch"]["model"], "grok-4.7");
    assert_eq!(diagnostics["review_dispatch"]["started"], true);
}

#[tokio::test]
async fn preferred_anthropic_mode_falls_back_to_kiro_when_channel_rate_limited() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let kiro_captured = Arc::new(CapturedKiroUpstream::default());
    let kiro_upstream_base = spawn_fake_kiro_upstream(kiro_captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", kiro_upstream_base);
    std::env::set_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV, "1");

    let anthropic_captured = Arc::new(CapturedAnthropicUpstream::default());
    let anthropic_base_url =
        spawn_fake_anthropic_rate_limited_upstream(anthropic_captured.clone()).await;
    let mode = "preferred_before_kiro";
    let route_store = Arc::new(StaticKiroWithAnthropicRouteStore {
        kiro_route: static_kiro_route(),
        anthropic_pool_mode: mode.to_string(),
        anthropic_model_channel_preferences: std::collections::BTreeMap::new(),
        anthropic_routes: vec![anthropic_upstream_route(anthropic_base_url, mode)],
    });
    let state = super::ProviderState::new(Arc::new(TestStore), route_store);

    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-opus-4-8",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    std::env::remove_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV);

    assert_eq!(response.status(), StatusCode::OK);
    let anthropic_request_count = anthropic_captured
        .request_count
        .lock()
        .expect("anthropic requests");
    assert_eq!(*anthropic_request_count, 1);
    drop(anthropic_request_count);
    let kiro_requests = kiro_captured.requests.lock().expect("kiro requests");
    assert_eq!(kiro_requests.len(), 1);
    assert_eq!(kiro_requests[0].path, "/generateAssistantResponse");
}

#[tokio::test]
async fn direct_anthropic_only_mode_rate_limit_sets_channel_cooldown_and_records_error() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    std::env::set_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV, "1");
    let anthropic_captured = Arc::new(CapturedAnthropicUpstream::default());
    let anthropic_base_url =
        spawn_fake_anthropic_rate_limited_upstream(anthropic_captured.clone()).await;
    let mode = "only";
    let route_store = Arc::new(StaticKiroWithAnthropicRouteStore {
        kiro_route: static_kiro_route(),
        anthropic_pool_mode: mode.to_string(),
        anthropic_model_channel_preferences: std::collections::BTreeMap::new(),
        anthropic_routes: vec![anthropic_upstream_route(anthropic_base_url, mode)],
    });
    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), route_store);
    let build_request = || {
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-opus-4-8",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request")
    };

    let first = super::provider_entry(state.clone(), build_request()).await;
    assert_eq!(first.status(), StatusCode::TOO_MANY_REQUESTS);

    let second = super::provider_entry(state, build_request()).await;
    std::env::remove_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV);
    assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(second.headers().get(header::RETRY_AFTER).is_some());

    let anthropic_request_count = anthropic_captured
        .request_count
        .lock()
        .expect("anthropic requests");
    assert_eq!(
        *anthropic_request_count, 1,
        "second request should be blocked by the channel cooldown without reaching upstream"
    );
    drop(anthropic_request_count);
    let channel_errors = store
        .anthropic_channel_errors
        .lock()
        .expect("channel errors");
    assert!(
        channel_errors
            .iter()
            .any(|(channel, error)| channel == "dario-a" && error.contains("429")),
        "channel errors: {channel_errors:?}"
    );
    drop(channel_errors);
    let events = store.usage_events.lock().expect("usage events");
    let event = events
        .iter()
        .find(|event| event.account_name.as_deref() == Some("dario-a"))
        .expect("direct Anthropic usage event");
    assert_eq!(event.upstream_request.method.as_deref(), Some("POST"));
    assert!(event
        .upstream_request
        .url
        .as_deref()
        .is_some_and(|url| url.ends_with("/v1/messages")));
    let upstream_headers: serde_json::Value = serde_json::from_str(
        event
            .upstream_request
            .headers_json
            .as_deref()
            .expect("upstream headers"),
    )
    .expect("valid upstream headers JSON");
    assert_eq!(upstream_headers["x-api-key"][0], "<redacted>");
}

#[tokio::test]
async fn direct_anthropic_only_mode_local_rpm_limit_does_not_reach_or_cool_down_upstream() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    std::env::set_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV, "1");
    let anthropic_captured = Arc::new(CapturedAnthropicUpstream::default());
    let anthropic_base_url = spawn_fake_anthropic_upstream(anthropic_captured.clone()).await;
    let mode = "only";
    let mut route = anthropic_upstream_route(anthropic_base_url, mode);
    route.channel_rpm_limit = 1;
    let route_store = Arc::new(StaticKiroWithAnthropicRouteStore {
        kiro_route: static_kiro_route(),
        anthropic_pool_mode: mode.to_string(),
        anthropic_model_channel_preferences: std::collections::BTreeMap::new(),
        anthropic_routes: vec![route],
    });
    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), route_store);
    let build_request = || {
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-4-8",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false
                }"#,
            ))
            .expect("request")
    };

    let first = super::provider_entry(state.clone(), build_request()).await;
    assert_eq!(first.status(), StatusCode::OK);
    let second = super::provider_entry(state, build_request()).await;
    std::env::remove_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV);

    assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(second.headers().get(header::RETRY_AFTER).is_some());
    let body = to_bytes(second.into_body(), usize::MAX)
        .await
        .expect("RPM response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 RPM response");
    assert!(body.contains("configured RPM limit"), "body: {body}");
    assert_eq!(
        *anthropic_captured
            .request_count
            .lock()
            .expect("anthropic requests"),
        1,
        "the locally rejected request must not reach upstream"
    );
    assert!(
        store
            .anthropic_channel_errors
            .lock()
            .expect("channel errors")
            .is_empty(),
        "a local RPM rejection must not persist an upstream channel error"
    );
}

#[tokio::test]
async fn preferred_anthropic_mode_local_rpm_limit_falls_back_to_kiro() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let kiro_captured = Arc::new(CapturedKiroUpstream::default());
    let kiro_upstream_base = spawn_fake_kiro_upstream(kiro_captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", kiro_upstream_base);
    std::env::set_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV, "1");
    let anthropic_captured = Arc::new(CapturedAnthropicUpstream::default());
    let anthropic_base_url = spawn_fake_anthropic_upstream(anthropic_captured.clone()).await;
    let mode = "preferred_before_kiro";
    let mut route = anthropic_upstream_route(anthropic_base_url, mode);
    route.channel_rpm_limit = 1;
    let route_store = Arc::new(StaticKiroWithAnthropicRouteStore {
        kiro_route: static_kiro_route(),
        anthropic_pool_mode: mode.to_string(),
        anthropic_model_channel_preferences: std::collections::BTreeMap::new(),
        anthropic_routes: vec![route],
    });
    let state = super::ProviderState::new(Arc::new(TestStore), route_store);
    let build_request = || {
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-4-8",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false
                }"#,
            ))
            .expect("request")
    };

    let first = super::provider_entry(state.clone(), build_request()).await;
    assert_eq!(first.status(), StatusCode::OK);
    let second = super::provider_entry(state, build_request()).await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    std::env::remove_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV);

    assert_eq!(second.status(), StatusCode::OK);
    assert_eq!(
        *anthropic_captured
            .request_count
            .lock()
            .expect("anthropic requests"),
        1,
        "the second request must be stopped locally before direct upstream"
    );
    let kiro_requests = kiro_captured.requests.lock().expect("kiro requests");
    assert_eq!(kiro_requests.len(), 1);
    assert_eq!(kiro_requests[0].path, "/generateAssistantResponse");
}

#[tokio::test]
async fn direct_anthropic_attempt_limit_prefers_a_real_upstream_429() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    std::env::set_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV, "1");

    let rate_limited_captured = Arc::new(CapturedAnthropicUpstream::default());
    let rate_limited_base =
        spawn_fake_anthropic_rate_limited_upstream(rate_limited_captured.clone()).await;
    let server_error_captured = Arc::new(CapturedAnthropicUpstream::default());
    let server_error_base =
        spawn_fake_anthropic_server_error_upstream(server_error_captured.clone()).await;
    let success_captured = Arc::new(CapturedAnthropicUpstream::default());
    let success_base = spawn_fake_anthropic_upstream(success_captured.clone()).await;

    let mode = "only";
    let mut rate_limited_route = anthropic_upstream_route(rate_limited_base, mode);
    rate_limited_route.channel_name = "rpm-priority-rate-limit".to_string();
    let mut server_error_route = anthropic_upstream_route(server_error_base, mode);
    server_error_route.channel_name = "rpm-priority-server-error".to_string();
    server_error_route.weight = 1_000_000;
    let mut success_route = anthropic_upstream_route(success_base, mode);
    success_route.channel_name = "rpm-priority-success".to_string();
    success_route.weight = 1;
    let route_store = Arc::new(StaticKiroWithAnthropicRouteStore {
        kiro_route: static_kiro_route(),
        anthropic_pool_mode: mode.to_string(),
        anthropic_model_channel_preferences: std::collections::BTreeMap::from([(
            "claude-opus-4-8".to_string(),
            rate_limited_route.channel_name.clone(),
        )]),
        anthropic_routes: vec![rate_limited_route, server_error_route, success_route],
    });
    let config = AdminRuntimeConfig {
        account_failure_retry_limit: 2,
        ..AdminRuntimeConfig::default()
    };
    let state = super::ProviderState::new_with_config_store(
        Arc::new(RecordingControlStore::default()),
        route_store,
        Arc::new(StaticAdminConfigStore {
            config,
        }),
    );

    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-4-8",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false
                }"#,
            ))
            .expect("request"),
    )
    .await;
    std::env::remove_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV);

    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("upstream rate limit body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 upstream rate limit body");
    assert!(body.contains("Number of request tokens has exceeded"), "body: {body}");
    assert_eq!(
        *rate_limited_captured
            .request_count
            .lock()
            .expect("rate limited requests"),
        1
    );
    assert_eq!(
        *server_error_captured
            .request_count
            .lock()
            .expect("server error requests"),
        1
    );
    assert_eq!(
        *success_captured
            .request_count
            .lock()
            .expect("success requests"),
        0,
        "the global account attempt limit must stop before the third channel"
    );
}

#[tokio::test]
async fn kiro_first_mode_routes_model_channel_preference_to_channel() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let kiro_captured = Arc::new(CapturedKiroUpstream::default());
    let kiro_upstream_base = spawn_fake_kiro_upstream(kiro_captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", kiro_upstream_base);
    std::env::set_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV, "1");

    let anthropic_captured = Arc::new(CapturedAnthropicUpstream::default());
    let anthropic_base_url = spawn_fake_anthropic_upstream(anthropic_captured.clone()).await;
    let mode = "kiro_before_anthropic";
    let route_store = Arc::new(StaticKiroWithAnthropicRouteStore {
        kiro_route: static_kiro_route(),
        anthropic_pool_mode: mode.to_string(),
        anthropic_model_channel_preferences: std::collections::BTreeMap::from([(
            "claude-sonnet-4-6".to_string(),
            "dario-a".to_string(),
        )]),
        anthropic_routes: vec![anthropic_upstream_route(anthropic_base_url, mode)],
    });
    let state = super::ProviderState::new(Arc::new(TestStore), route_store);

    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    std::env::remove_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV);

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(body.contains("direct ok"), "body: {body}");
    let anthropic_request_count = anthropic_captured
        .request_count
        .lock()
        .expect("anthropic requests");
    assert_eq!(*anthropic_request_count, 1);
    drop(anthropic_request_count);
    let kiro_requests = kiro_captured.requests.lock().expect("kiro requests");
    assert!(
        kiro_requests.is_empty(),
        "preferred model must not reach the kiro pool: {:?}",
        kiro_requests
            .iter()
            .map(|request| request.path.as_str())
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn kiro_first_mode_falls_back_to_kiro_when_preferred_channel_rate_limited() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let kiro_captured = Arc::new(CapturedKiroUpstream::default());
    let kiro_upstream_base = spawn_fake_kiro_upstream(kiro_captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", kiro_upstream_base);
    std::env::set_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV, "1");

    let anthropic_captured = Arc::new(CapturedAnthropicUpstream::default());
    let anthropic_base_url =
        spawn_fake_anthropic_rate_limited_upstream(anthropic_captured.clone()).await;
    let mode = "kiro_before_anthropic";
    let route_store = Arc::new(StaticKiroWithAnthropicRouteStore {
        kiro_route: static_kiro_route(),
        anthropic_pool_mode: mode.to_string(),
        anthropic_model_channel_preferences: std::collections::BTreeMap::from([(
            "claude-sonnet-4-6".to_string(),
            "dario-a".to_string(),
        )]),
        anthropic_routes: vec![anthropic_upstream_route(anthropic_base_url, mode)],
    });
    let state = super::ProviderState::new(Arc::new(TestStore), route_store);

    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    std::env::remove_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV);

    assert_eq!(response.status(), StatusCode::OK);
    let anthropic_request_count = anthropic_captured
        .request_count
        .lock()
        .expect("anthropic requests");
    assert_eq!(*anthropic_request_count, 1);
    drop(anthropic_request_count);
    let kiro_requests = kiro_captured.requests.lock().expect("kiro requests");
    assert_eq!(kiro_requests.len(), 1);
    assert_eq!(kiro_requests[0].path, "/generateAssistantResponse");
}

#[tokio::test]
async fn kiro_dispatch_records_route_cooldown_usage_with_aws_bedrock_label() {
    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    state.kiro_request_scheduler.mark_account_cooldown(
        "kiro-a",
        Duration::from_secs(30),
        "upstream rate limited",
    );
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}]
                }"#,
            ))
            .expect("request"),
    )
    .await;

    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let raw = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(raw.contains("AWS Bedrock"));
    assert!(!raw.to_ascii_lowercase().contains("kiro"));

    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events[0].status_code, 429);
    assert_eq!(
        events[0].error_message.as_deref(),
        Some("all eligible AWS Bedrock accounts are cooling down")
    );
    assert_eq!(events[0].error_class.as_deref(), Some("aws_bedrock_all_accounts_cooling_down"));
}

#[tokio::test]
async fn kiro_dispatch_preflights_content_length_without_upstream_or_billing() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let large = "a".repeat(llm_access_kiro::request_limits::MAX_INPUT_CONTENT_CHARS + 1);
    let cases = [
        json!([{"role":"user", "content":large}]),
        json!([
            {"role":"user", "content":"a".repeat(600_000)},
            {"role":"assistant", "content":"a".repeat(600_000)},
            {"role":"user", "content":"continue"}
        ]),
        json!([
            {"role":"user", "content":"read data"},
            {"role":"assistant", "content":[{"type":"tool_use", "id":"call_1", "name":"read_data", "input":{}}]},
            {"role":"user", "content":[{"type":"tool_result", "tool_use_id":"call_1", "content":large}]}
        ]),
        json!([
            {"role":"user", "content":"read data"},
            {"role":"assistant", "content":[{"type":"tool_use", "id":"call_1", "name":"read_data", "input":{"data":large}}]},
            {"role":"user", "content":[{"type":"tool_result", "tool_use_id":"call_1", "content":"done"}]}
        ]),
        json!([
            {"role":"user", "content":large},
            {"role":"assistant", "content":"OK"},
            {"role":"user", "content":"Create a detailed summary of this conversation."}
        ]),
    ];
    let store = Arc::new(RecordingControlStore::default());
    let mut route = static_kiro_route();
    route.compact_trigger_tokens = 0;
    route.request_validation_enabled = false;
    let state = super::ProviderState::new(
        store.clone(),
        Arc::new(StaticRouteStore {
            kiro_route: route,
        }),
    );
    for (index, messages) in cases.into_iter().enumerate() {
        let body = json!({
            "model":"claude-opus-5", "max_tokens":128,
            "messages":messages, "stream":index % 2 == 0,
            "tools":[{"name":"read_data", "description":"Read data", "input_schema":{"type":"object", "properties":{}}}]
        });
        let started = std::time::Instant::now();
        let response = super::provider_entry(
            state.clone(),
            Request::builder()
                .method("POST")
                .uri("/api/kiro-gateway/v1/messages")
                .header("x-api-key", "valid-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .expect("request"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE, "case {index}");
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("error body");
        let error: serde_json::Value = serde_json::from_slice(&bytes).expect("JSON error");
        assert_eq!(error["error"]["type"], "invalid_request_error");
        let message = error["error"]["message"].as_str().expect("error message");
        assert!(message.starts_with("Prompt is too long: input content length"));
        assert!(message.to_ascii_lowercase().contains("context window"));
        assert!(message.contains("1000000 character limit"));
        assert!(!message.contains("tokens"));
        eprintln!("content length preflight case {index}: {:?}", started.elapsed());
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    assert!(captured
        .requests
        .lock()
        .expect("captured requests")
        .is_empty());
    wait_for_usage_event_count(&store, 5).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 5);
    for event in events.iter() {
        assert_eq!(event.status_code, 413);
        assert_eq!(event.error_class.as_deref(), Some("kiro_input_content_length_exceeded"));
        assert_eq!(event.billable_tokens, 0);
        assert_eq!(event.input_uncached_tokens, 0);
        assert_eq!(event.output_tokens, 0);
        assert!(!event.credit_usage_missing);
        assert_eq!(event.timing.upstream_headers_ms, None);
        assert_eq!(event.retry.same_account_retry_count, 0);
        assert_eq!(event.quota_failover_count, 0);
        assert!(event.client_request_body_json.is_some() || event.full_request_json.is_some());
        let diagnostics: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("diagnostics JSON");
        assert_eq!(diagnostics["kiro_input_content_preflight"]["generation_dispatched"], false);
    }
}

#[tokio::test]
async fn kiro_dispatch_content_length_preflight_allows_multibyte_text_under_limit() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);
    let body = json!({
        "model":"claude-opus-5", "max_tokens":128, "stream":false,
        "messages":[{"role":"user", "content":"中".repeat(500_000)}]
    });
    let store = Arc::new(RecordingControlStore::default());
    let response = super::provider_entry(
        super::ProviderState::new(store, static_kiro_route_store()),
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .expect("request"),
    )
    .await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(captured.requests.lock().expect("captured requests").len(), 1);
}

#[tokio::test]
async fn kiro_dispatch_maps_upstream_content_length_errors_to_prompt_too_long() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_content_length_error_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    // Unknown/token-specific upstream limits still retain their normalization;
    // requests exceeding the known character ceiling are now rejected locally.
    let oversized_text = "a".repeat(8 * 1024);
    let body = serde_json::json!({
        "model": "claude-sonnet-4-6",
        "max_tokens": 128,
        "messages": [{"role": "user", "content": oversized_text}],
        "stream": false
    });
    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    let raw = assert_provider_neutral_json_error(
        response,
        StatusCode::PAYLOAD_TOO_LARGE,
        "invalid_request_error",
        "Prompt is too long: 1000001 tokens > 1000000 tokens for the model context window.",
    )
    .await;
    assert!(!raw.contains("CONTENT_LENGTH_EXCEEDS_THRESHOLD"));
    assert!(captured.requests.lock().expect("captured requests").len() == 1);
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 413);
}

#[test]
fn kiro_overlength_detection_matches_generic_input_too_long_message() {
    assert!(super::kiro_text_is_content_length_exceeded("Input is too long."));
}

#[tokio::test]
async fn kiro_dispatch_maps_stream_upstream_content_length_errors_to_json_prompt_too_long() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_content_length_error_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": true
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_provider_neutral_json_error(
        response,
        StatusCode::PAYLOAD_TOO_LARGE,
        "invalid_request_error",
        "Prompt is too long: 1000001 tokens > 1000000 tokens for the model context window.",
    )
    .await;
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 413);
}

#[tokio::test]
async fn kiro_dispatch_maps_non_stream_content_length_exception_to_prompt_too_long() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base =
        spawn_fake_kiro_content_length_exception_eventstream_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_provider_neutral_json_error(
        response,
        StatusCode::PAYLOAD_TOO_LARGE,
        "invalid_request_error",
        "Prompt is too long: 1000001 tokens > 1000000 tokens for the model context window.",
    )
    .await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 413);
}

#[tokio::test]
async fn kiro_dispatch_maps_stream_content_length_exception_to_json_prompt_too_long() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base =
        spawn_fake_kiro_content_length_exception_eventstream_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": true
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_provider_neutral_json_error(
        response,
        StatusCode::PAYLOAD_TOO_LARGE,
        "invalid_request_error",
        "Prompt is too long: 1000001 tokens > 1000000 tokens for the model context window.",
    )
    .await;
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 413);
}

#[tokio::test]
async fn kiro_dispatch_buffers_split_stream_content_length_exception_before_sse() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base =
        spawn_fake_kiro_split_content_length_exception_eventstream_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": true
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_provider_neutral_json_error(
        response,
        StatusCode::PAYLOAD_TOO_LARGE,
        "invalid_request_error",
        "Prompt is too long: 1000001 tokens > 1000000 tokens for the model context window.",
    )
    .await;
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 413);
}

#[tokio::test]
async fn kiro_dispatch_streams_messages_from_eventstream() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let state = super::ProviderState::new(Arc::new(TestStore), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": true
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream")
    );
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(body.contains("event: message_start"));
    assert!(body.contains("hello "));
    assert!(body.contains("back"));
    let message_delta = body
        .split("\n\n")
        .find(|frame| frame.starts_with("event: message_delta"))
        .expect("message_delta frame");
    assert!(message_delta.contains(r#""input_tokens":1"#));
    assert!(message_delta.contains(r#""output_tokens":3"#));
    assert!(message_delta.contains(r#""cache_creation_input_tokens":0"#));
    assert!(message_delta.contains(r#""cache_read_input_tokens":0"#));
    assert!(body.contains("event: message_stop"));
}

#[tokio::test]
async fn kiro_dispatch_returns_bad_gateway_for_initial_eventstream_exception() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_validation_exception_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("JSON error response");
    assert_eq!(body["error"]["type"], "api_error");
    assert_eq!(without_usage_id(body.clone())["error"]["message"], "Upstream service unavailable.");
    assert_eq!(captured.requests.lock().expect("requests").len(), 1);
    wait_for_usage_event_count(store.as_ref(), 1).await;
    assert_eq!(store.usage_events.lock().expect("usage events")[0].status_code, 502);
}

#[tokio::test]
async fn kiro_dispatch_exposes_non_stream_eventstream_exception_without_retrying_it() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_validation_exception_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false
                }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_provider_neutral_json_error(
        response,
        StatusCode::BAD_GATEWAY,
        "api_error",
        "AWS Bedrock Runtime stream failed (ValidationException): invalid request shape",
    )
    .await;
    assert_eq!(captured.requests.lock().expect("requests").len(), 1);
    wait_for_usage_event_count(store.as_ref(), 1).await;
    assert_eq!(store.usage_events.lock().expect("usage events")[0].status_code, 502);
}

#[tokio::test]
async fn kiro_dispatch_retries_invalid_thinking_signature_before_stream_output() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_invalid_signature_once_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let state = super::ProviderState::new(Arc::new(TestStore), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-4-7",
                    "max_tokens": 2048,
                    "thinking": {"type": "enabled", "budget_tokens": 1024},
                    "messages": [
                        {"role": "user", "content": "first"},
                        {"role": "assistant", "content": [
                            {"type": "thinking", "thinking": "private", "signature": "upstream-signature"},
                            {"type": "text", "text": "answer"}
                        ]},
                        {"role": "user", "content": "continue"}
                    ],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(body.contains("recovered"));
    assert!(body.contains("event: message_stop"));
    let requests = captured.requests.lock().expect("requests");
    assert_eq!(requests.len(), 2);
    assert!(requests[0].body.to_string().contains("reasoningContent"));
    assert!(!requests[1].body.to_string().contains("reasoningContent"));
}

#[tokio::test]
async fn kiro_dispatch_retries_modeled_stream_error_before_stream_completion() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_service_unavailable_once_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(body.contains("hello "));
    assert!(body.contains("back"));
    assert!(body.contains("event: message_stop"));
    assert!(!body.contains("temporarily unavailable"));
    assert_eq!(captured.requests.lock().expect("requests").len(), 2);
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].retry.same_account_retry_count, 1);
    assert_eq!(events[0].retry.same_account_retry_reasons, vec!["stream_error".to_string()]);
    let diagnostics = serde_json::from_str::<serde_json::Value>(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("Kiro runtime diagnostics"),
    )
    .expect("valid routing diagnostics");
    let error = &diagnostics["kiro_runtime_response"]["errors"][0];
    assert_eq!(error["source"], "modeled_error");
    assert_eq!(error["code"], "ServiceUnavailableException");
    assert_eq!(error["model"], "claude-sonnet-4-6");
    assert_eq!(error["retryable"], true);
    assert_eq!(error["retried"], true);
    assert_eq!(error["failure_class"], "service_unavailable");
    assert_eq!(error["disposition"], "same_account_then_failover");
    assert_eq!(error["retry_action"], "same_account");
    assert_eq!(diagnostics["kiro_runtime_response"]["retried_error_count"], 1);
}

#[tokio::test]
async fn kiro_dispatch_retries_generic_temporary_model_exception_on_same_account() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base =
        spawn_fake_kiro_model_temporarily_unavailable_once_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let route_store = Arc::new(StaticMultiKiroRouteStore {
        kiro_routes: vec![
            kiro_route_for_account("kiro-capacity", "kiro-capacity-token"),
            kiro_route_for_account("kiro-success", "kiro-success-token"),
        ],
    });
    let state = super::ProviderState::new(store.clone(), route_store);
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-4-8",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(!body.contains("partial "));
    assert!(body.contains("hello "));
    assert!(body.contains("back"));
    assert!(body.contains("event: message_stop"));
    assert!(!body.contains("model_temporarily_unavailable"));
    let requests = captured.requests.lock().expect("requests");
    let auths = requests
        .iter()
        .filter_map(|request| request.authorization.clone())
        .collect::<Vec<_>>();
    assert_eq!(auths, vec![
        "Bearer kiro-capacity-token".to_string(),
        "Bearer kiro-capacity-token".to_string(),
    ]);
    drop(requests);

    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 200);
    assert_eq!(events[0].account_name.as_deref(), Some("kiro-capacity"));
    assert_eq!(events[0].quota_failover_count, 0);
    assert_eq!(events[0].retry.same_account_retry_count, 1);
    assert_eq!(events[0].retry.same_account_retry_reasons, ["stream_error"]);
    let diagnostics = serde_json::from_str::<serde_json::Value>(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("Kiro runtime diagnostics"),
    )
    .expect("valid routing diagnostics");
    let error = &diagnostics["kiro_runtime_response"]["errors"][0];
    assert_eq!(error["source"], "event_stream_exception");
    assert_eq!(error["code"], "MODEL_TEMPORARILY_UNAVAILABLE");
    assert_eq!(
        error["message"],
        "Encountered unexpectedly high load when processing the request, please try again."
    );
    assert_eq!(error["retryable"], true);
    assert_eq!(error["retried"], true);
    assert_eq!(error["failure_class"], "model_capacity");
    assert_eq!(error["disposition"], "same_account_then_failover");
    assert_eq!(error["retry_action"], "same_account");
}

#[tokio::test]
async fn kiro_non_stream_retries_modeled_stream_error() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_service_unavailable_once_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-sonnet-4-6",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false
                }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("JSON response");
    assert_eq!(body["content"][0]["text"], "hello back");
    assert_eq!(captured.requests.lock().expect("requests").len(), 2);
    let events = store.usage_events.lock().expect("usage events");
    let diagnostics = serde_json::from_str::<serde_json::Value>(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("Kiro runtime diagnostics"),
    )
    .expect("valid routing diagnostics");
    assert_eq!(
        diagnostics["kiro_runtime_response"]["errors"][0]["code"],
        "ServiceUnavailableException"
    );
    assert_eq!(diagnostics["kiro_runtime_response"]["errors"][0]["retried"], true);
    assert_eq!(
        diagnostics["kiro_runtime_response"]["errors"][0]["failure_class"],
        "service_unavailable"
    );
    assert_eq!(diagnostics["kiro_runtime_response"]["errors"][0]["retry_action"], "same_account");
}

#[tokio::test]
async fn kiro_non_stream_retries_generic_temporary_model_exception_on_same_account() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base =
        spawn_fake_kiro_model_temporarily_unavailable_once_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let route_store = Arc::new(StaticMultiKiroRouteStore {
        kiro_routes: vec![
            kiro_route_for_account("kiro-capacity", "kiro-capacity-token"),
            kiro_route_for_account("kiro-success", "kiro-success-token"),
        ],
    });
    let state = super::ProviderState::new(store.clone(), route_store);
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-4-8",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": false
                }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("JSON response");
    assert_eq!(body["content"][0]["text"], "hello back");
    let requests = captured.requests.lock().expect("requests");
    let auths = requests
        .iter()
        .filter_map(|request| request.authorization.clone())
        .collect::<Vec<_>>();
    assert_eq!(auths, vec![
        "Bearer kiro-capacity-token".to_string(),
        "Bearer kiro-capacity-token".to_string(),
    ]);
    drop(requests);

    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].account_name.as_deref(), Some("kiro-capacity"));
    assert_eq!(events[0].quota_failover_count, 0);
    assert_eq!(events[0].retry.same_account_retry_count, 1);
    assert_eq!(events[0].retry.same_account_retry_reasons, ["stream_error"]);
    let diagnostics = serde_json::from_str::<serde_json::Value>(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("Kiro runtime diagnostics"),
    )
    .expect("valid routing diagnostics");
    let error = &diagnostics["kiro_runtime_response"]["errors"][0];
    assert_eq!(error["source"], "event_stream_exception");
    assert_eq!(error["code"], "MODEL_TEMPORARILY_UNAVAILABLE");
    assert_eq!(error["retryable"], true);
    assert_eq!(error["retried"], true);
    assert_eq!(error["failure_class"], "model_capacity");
    assert_eq!(error["disposition"], "same_account_then_failover");
    assert_eq!(error["retry_action"], "same_account");
}

#[tokio::test]
async fn kiro_dispatch_surfaces_classified_retry_when_no_fallback_account_exists() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base =
        spawn_fake_kiro_model_temporarily_unavailable_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-4-8",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(response.headers()[header::RETRY_AFTER], "30");
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = serde_json::from_slice::<serde_json::Value>(&body).expect("JSON error response");
    assert_eq!(body["error"]["code"], "model_temporarily_unavailable");
    assert_eq!(body["error"]["retryable"], true);
    assert_eq!(body["error"]["retry_scope"], "whole_request");
    assert_eq!(body["error"]["retry_target"], "different_account");
    assert_eq!(body["error"]["retry_class"], "model_capacity");
    assert_eq!(captured.requests.lock().expect("requests").len(), 3);
    let cooldown = state
        .kiro_request_scheduler
        .cooldown_for_account("kiro-a")
        .expect("capacity-limited account should cool down");
    assert!(cooldown.remaining <= Duration::from_secs(30));
    assert!(cooldown.remaining >= Duration::from_secs(25));

    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 502);
    assert_eq!(events[0].quota_failover_count, 0);
    assert_eq!(events[0].retry.same_account_retry_count, 2);
    assert_eq!(events[0].retry.same_account_retry_reasons, ["stream_error"]);
    let diagnostics = serde_json::from_str::<serde_json::Value>(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("Kiro runtime diagnostics"),
    )
    .expect("valid routing diagnostics");
    let errors = diagnostics["kiro_runtime_response"]["errors"]
        .as_array()
        .expect("runtime errors");
    assert_eq!(errors.len(), 3);
    assert!(errors[..2].iter().all(|error| error["retried"] == true));
    assert_eq!(errors[2]["retried"], false);
    assert_eq!(errors[2]["failure_class"], "model_capacity");
    assert_eq!(errors[2]["disposition"], "same_account_then_failover");
    assert_eq!(errors[2]["retry_action"], "downstream_whole_request");
}

#[tokio::test]
async fn kiro_dispatch_routes_replayed_request_away_from_partial_output_failure() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base =
        spawn_fake_kiro_model_temporarily_unavailable_after_partial_upstream(captured.clone())
            .await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let route_store = Arc::new(StaticMultiKiroRouteStore {
        kiro_routes: vec![
            kiro_route_for_account("kiro-capacity", "kiro-capacity-token"),
            kiro_route_for_account("kiro-fallback", "kiro-fallback-token"),
        ],
    });
    let state = super::ProviderState::new(store.clone(), route_store);
    let response = super::provider_entry(
        state.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-4-8",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": true
                }"#,
            ))
            .expect("request"),
    )
    .await;

    // Once partial SSE output is committed, mixing a fresh account's response
    // into the same stream would duplicate text or tool calls. The stream ends
    // with an explicit whole-request retry that targets another account.
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = String::from_utf8(body.to_vec()).expect("UTF-8 response");
    assert!(body.contains("partial "));
    assert!(body.contains("event: error"));
    assert!(body.contains(r#""code":"model_temporarily_unavailable""#));
    assert!(body.contains(r#""retry_scope":"whole_request""#));
    assert!(body.contains(r#""retry_target":"different_account""#));
    assert!(body.contains(r#""retry_class":"model_capacity""#));

    assert_eq!(captured.requests.lock().expect("requests").len(), 1);
    assert!(state
        .kiro_request_scheduler
        .cooldown_for_account("kiro-capacity")
        .is_some());

    // A downstream whole-request replay reaches the same gateway state. The
    // cooled routing identity is skipped, so this fresh response is produced
    // entirely by the alternate account rather than spliced into the first
    // stream.
    let replay = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                    "model": "claude-opus-4-8",
                    "max_tokens": 128,
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": true
                }"#,
            ))
            .expect("replayed request"),
    )
    .await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    let replay_status = replay.status();
    let replay_body = to_bytes(replay.into_body(), usize::MAX)
        .await
        .expect("replayed response body");
    let replay_body = String::from_utf8(replay_body.to_vec()).expect("UTF-8 replay response");
    assert_eq!(replay_status, StatusCode::OK, "{replay_body}");
    assert!(replay_body.contains("hello "));
    assert!(replay_body.contains("back"));
    assert!(replay_body.contains("event: message_stop"));

    let requests = captured.requests.lock().expect("requests");
    let auths = requests
        .iter()
        .filter_map(|request| request.authorization.clone())
        .collect::<Vec<_>>();
    assert_eq!(auths, vec![
        "Bearer kiro-capacity-token".to_string(),
        "Bearer kiro-fallback-token".to_string(),
    ]);
    drop(requests);

    wait_for_usage_event_count(&store, 2).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].status_code, 502);
    assert_eq!(events[0].quota_failover_count, 0);
    assert_eq!(events[0].retry.same_account_retry_count, 0);
    let diagnostics = serde_json::from_str::<serde_json::Value>(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("Kiro runtime diagnostics"),
    )
    .expect("valid routing diagnostics");
    let error = &diagnostics["kiro_runtime_response"]["errors"][0];
    assert_eq!(error["failure_class"], "model_capacity");
    assert_eq!(error["retried"], false);
    assert_eq!(error["retry_action"], "downstream_whole_request");
    assert_eq!(events[1].status_code, 200);
    assert_eq!(events[1].account_name.as_deref(), Some("kiro-fallback"));
}

#[tokio::test]
async fn kiro_dispatch_retries_empty_stream_before_sending_sse() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_empty_once_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let state = super::ProviderState::new(Arc::new(TestStore), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": true
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(body.contains("hello "));
    assert!(body.contains("back"));
    assert!(body.contains("event: message_stop"));

    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].path, "/generateAssistantResponse");
    assert_eq!(requests[1].path, "/generateAssistantResponse");
}

#[tokio::test]
async fn kiro_dispatch_fails_over_after_empty_stream_retries_exhausted() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_empty_route_then_success_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let route_store = Arc::new(StaticMultiKiroRouteStore {
        kiro_routes: vec![
            kiro_route_for_account("kiro-empty", "kiro-empty-token"),
            kiro_route_for_account("kiro-success", "kiro-success-token"),
        ],
    });
    let state = super::ProviderState::new(store.clone(), route_store);
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-opus-4-8",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": true
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(body.contains("hello "));
    assert!(body.contains("back"));
    assert!(body.contains("event: message_stop"));

    let requests = captured.requests.lock().expect("captured requests");
    let auths = requests
        .iter()
        .filter_map(|request| request.authorization.clone())
        .collect::<Vec<_>>();
    assert_eq!(auths, vec![
        "Bearer kiro-empty-token".to_string(),
        "Bearer kiro-empty-token".to_string(),
        "Bearer kiro-empty-token".to_string(),
        "Bearer kiro-success-token".to_string(),
    ]);

    drop(requests);
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 200);
    assert_eq!(events[0].endpoint, "/v1/messages");
}

#[tokio::test]
async fn kiro_dispatch_hides_provider_details_when_empty_stream_retries_exhausted() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_empty_route_then_success_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let state = super::ProviderState::new(
        Arc::new(TestStore),
        Arc::new(StaticRouteStore {
            kiro_route: kiro_route_for_account("kiro-empty", "kiro-empty-token"),
        }),
    );
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-opus-4-8",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": true
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_provider_neutral_json_error(
        response,
        StatusCode::BAD_GATEWAY,
        "api_error",
        "Upstream service unavailable.",
    )
    .await;
}

#[tokio::test]
async fn kiro_dispatch_streams_cc_messages_without_buffering_special_case() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let state = super::ProviderState::new(Arc::new(TestStore), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/cc/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": true
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = String::from_utf8(body.to_vec()).expect("utf8 response");
    assert!(body.contains("event: message_start"));
    assert!(body.contains(r#""input_tokens":1"#));
    assert!(body.contains("hello "));
    assert!(body.contains("back"));
}

#[tokio::test]
async fn kiro_dispatch_records_usage_rollup_from_eventstream() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event.provider_type, llm_access_core::provider::ProviderType::Kiro);
    assert_eq!(event.protocol_family, llm_access_core::provider::ProtocolFamily::Anthropic);
    assert_eq!(event.key_id, "key-kiro-usage");
    assert_eq!(event.account_name.as_deref(), Some("kiro-a"));
    assert_eq!(event.endpoint, "/v1/messages");
    assert_eq!(event.model.as_deref(), Some("claude-sonnet-4-6"));
    assert_eq!(event.input_uncached_tokens, 1);
    assert_eq!(event.input_cached_tokens, 0);
    assert_eq!(event.output_tokens, 3);
    assert_eq!(event.billable_tokens, 16);
    assert_eq!(event.credit_usage.as_deref(), Some("0.25"));
    assert!(!event.credit_usage_missing);
    assert_eq!(event.request_method, "POST");
    assert_eq!(event.request_url, "/api/kiro-gateway/v1/messages");
    assert!(event.request_body_bytes.unwrap_or_default() > 0);
    assert!(event.timing.request_body_read_ms.is_some());
    assert!(event.timing.request_json_parse_ms.is_some());
    assert!(event.timing.pre_handler_ms.is_some());
    assert!(event.timing.routing_wait_ms.is_some());
    assert!(event.timing.upstream_headers_ms.is_some());
    assert!(event.timing.post_headers_body_ms.is_some());
    assert!(event.timing.stream_finish_ms.is_some());
    assert_eq!(event.last_message_content.as_deref(), Some("hello"));
    assert_eq!(event.upstream_request_body_json, None);
    assert_eq!(event.upstream_request.method.as_deref(), Some("POST"));
    assert!(event
        .upstream_request
        .url
        .as_deref()
        .is_some_and(|url| url.ends_with("/generateAssistantResponse")));
    let upstream_headers: serde_json::Value = serde_json::from_str(
        event
            .upstream_request
            .headers_json
            .as_deref()
            .expect("upstream headers"),
    )
    .expect("valid upstream headers JSON");
    assert_eq!(upstream_headers["authorization"][0], "<redacted>");
    assert_eq!(upstream_headers["content-type"][0], "application/json");
}

#[tokio::test]
async fn kiro_dispatch_rate_limit_retries_briefly_then_marks_cooldown_and_fails_over() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base =
        spawn_fake_kiro_rate_limit_route_then_success_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    for stream in [false, true] {
        for (token, configured_seconds, expected_seconds, expected_retries) in [
            ("kiro-rate-limited-token", 7, 300, 0),
            ("kiro-no-hint-limited-token", 7, 7, 3),
            ("kiro-no-hint-limited-token", 61, 61, 3),
            ("kiro-stream-limited-token", 61, 61, 2),
        ] {
            captured.requests.lock().expect("clear requests").clear();
            let store = Arc::new(RecordingControlStore::default());
            let state = super::ProviderState::new(
                store.clone(),
                Arc::new(StaticMultiKiroRouteStore {
                    kiro_routes: vec![
                        ProviderKiroRoute {
                            rate_limit_cooldown_seconds: configured_seconds,
                            ..kiro_route_for_account("kiro-limited", token)
                        },
                        kiro_route_for_account("kiro-success", "kiro-success-token"),
                    ],
                }),
            );
            let scheduler = state.kiro_request_scheduler.clone();
            let response = super::provider_entry(
                state,
                Request::builder()
                    .method("POST")
                    .uri("/api/kiro-gateway/v1/messages")
                    .header("x-api-key", "valid-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "model":"claude-sonnet-4-6", "max_tokens":128,
                            "messages":[{"role":"user","content":"hello"}], "stream":stream
                        })
                        .to_string(),
                    ))
                    .expect("request"),
            )
            .await;

            assert_eq!(response.status(), StatusCode::OK);
            let _ = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("response body");
            let cooldown = scheduler
                .cooldown_for_account("kiro-limited")
                .expect("upstream cooldown");
            assert!(cooldown.remaining <= Duration::from_secs(expected_seconds));
            assert!(cooldown.remaining >= Duration::from_secs(expected_seconds - 5));
            let requests = captured.requests.lock().expect("captured requests");
            let auths = requests
                .iter()
                .filter(|request| request.path == "/generateAssistantResponse")
                .filter_map(|request| request.authorization.clone())
                .collect::<Vec<_>>();
            let mut expected_auths = vec![format!("Bearer {token}"); expected_retries + 1];
            expected_auths.push("Bearer kiro-success-token".into());
            assert_eq!(auths, expected_auths);
            drop(requests);

            wait_for_usage_event_count(&store, 1).await;
            let events = store.usage_events.lock().expect("usage events");
            assert_eq!(events.len(), 1);
            let event = &events[0];
            assert_eq!(event.account_name.as_deref(), Some("kiro-success"));
            assert_eq!(event.quota_failover_count, 1);
            assert_eq!(event.retry.same_account_retry_count, expected_retries as u64);
            if expected_retries == 0 {
                assert_eq!(event.retry.same_account_retry_delay_ms, 0);
                assert!(event.retry.same_account_retry_reasons.is_empty());
            } else {
                assert!(event.retry.same_account_retry_delay_ms >= 500);
                assert_eq!(event.retry.same_account_retry_reasons, [
                    if token == "kiro-stream-limited-token" {
                        "stream_error"
                    } else {
                        "rate_limited"
                    }
                ]);
            }
        }
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn kiro_dispatch_generic_quota_limit_fails_over_to_another_account() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base =
        spawn_fake_kiro_rate_limit_route_then_success_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(
        store.clone(),
        Arc::new(StaticMultiKiroRouteStore {
            kiro_routes: vec![
                kiro_route_for_account("kiro-quota", "kiro-quota-limited-token"),
                kiro_route_for_account("kiro-success", "kiro-success-token"),
            ],
        }),
    );
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request"),
    )
    .await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    let auths = requests
        .iter()
        .filter(|request| request.path == "/generateAssistantResponse")
        .filter_map(|request| request.authorization.clone())
        .collect::<Vec<_>>();
    assert_eq!(auths, vec![
        "Bearer kiro-quota-limited-token".to_string(),
        "Bearer kiro-success-token".to_string(),
    ]);
    drop(requests);

    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].account_name.as_deref(), Some("kiro-success"));
    assert_eq!(events[0].quota_failover_count, 1);
}

#[tokio::test]
async fn kiro_dispatch_local_rpm_limit_fails_over_to_another_account() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);

    let mut rpm_route = kiro_route_for_account("kiro-rpm", "kiro-rpm-token");
    rpm_route.account_request_rpm_limit = 1;
    let mut success_route = kiro_route_for_account("kiro-success", "kiro-success-token");
    success_route.account_request_rpm_limit = 10;
    let store = Arc::new(RecordingControlStore::default());
    let state = super::ProviderState::new(
        store.clone(),
        Arc::new(StaticMultiKiroRouteStore {
            kiro_routes: vec![rpm_route, success_route],
        }),
    );
    let request = || {
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{
                        "model": "claude-sonnet-4-6",
                        "max_tokens": 128,
                        "messages": [{"role": "user", "content": "hello"}],
                        "stream": false
                    }"#,
            ))
            .expect("request")
    };

    // Consume the RPM slot before dispatch so the first candidate is rejected
    // during selection; the second account is the first dispatch attempt.
    let held_rpm = state
        .rpm_limiter
        .try_reserve("kiro:kiro-rpm", 1, Instant::now())
        .expect("seed rpm reservation");
    held_rpm.commit();
    let response = super::provider_entry(state, request()).await;

    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");

    assert_eq!(response.status(), StatusCode::OK);
    let requests = captured.requests.lock().expect("captured requests");
    let auths = requests
        .iter()
        .filter(|request| request.path == "/generateAssistantResponse")
        .filter_map(|request| request.authorization.clone())
        .collect::<Vec<_>>();
    assert_eq!(auths, vec!["Bearer kiro-success-token".to_string()]);
    drop(requests);

    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].account_name.as_deref(), Some("kiro-success"));
    assert_eq!(events[0].quota_failover_count, 0);
    let diagnostics: serde_json::Value = serde_json::from_str(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("valid routing diagnostics"),
    )
    .expect("valid routing diagnostics");
    assert_eq!(diagnostics["kiro_cache_routing"]["cold_selection_policy"], "least_loaded");
    assert_eq!(diagnostics["kiro_cache_routing"]["selected_rpm"]["started"], 0);
    assert_eq!(diagnostics["kiro_cache_routing"]["selected_in_flight"], 1);
}

#[test]
fn kiro_billable_tokens_discounts_cached_input_like_legacy_gateway() {
    let usage = super::KiroUsageSummary {
        input_uncached_tokens: 100,
        input_cached_tokens: 1_000,
        output_tokens: 4,
        credit_usage: None,
        credit_usage_missing: false,
        credit_input_floor_adjustment: None,
        cache_adjustment: None,
        upstream_token_usage: None,
    };
    let multipliers = BTreeMap::from([("sonnet".to_string(), 2.0)]);

    let billable =
        super::kiro_billable_tokens_with_multipliers("claude-sonnet-4-6", usage, &multipliers);

    assert_eq!(billable, (100 + 1_000 / 10 + 4 * 5) * 2);
}

#[tokio::test]
async fn kiro_websearch_usage_omits_heavy_payload_on_success() {
    let store = RecordingControlStore::default();
    let key = AuthenticatedKey {
        request_max_concurrency: None,
        request_min_start_interval_ms: None,
        key_id: "kiro-key".to_string(),
        key_name: "Kiro key".to_string(),
        provider_type: "kiro".to_string(),
        protocol_family: "anthropic".to_string(),
        status: "active".to_string(),
        quota_billable_limit: 1_000,
        billable_tokens_used: 0,
        moderation_fallback_enabled: false,
        fallback: Default::default(),
        cursor_cache_hit_rate_bps: 0,
        reasoning_effort: Default::default(),
        reasoning_mode: Default::default(),
        full_request_logging_enabled: false,
        kiro_thinking_guard_enabled: false,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
    };
    let meta = super::ProviderUsageMetadata {
        kiro_level_retries: Arc::default(),
        protocol_trace: Default::default(),
        kiro_stream_progress: None,
        started_at: Instant::now(),
        request_method: "POST".to_string(),
        request_url: "/api/kiro-gateway/v1/messages".to_string(),
        request_body_bytes: Some(128),
        request_body_read_ms: None,
        request_json_parse_ms: None,
        pre_handler_ms: None,
        route_resolve_ms: None,
        route_snapshot_ms: None,
        route_account_views_ms: None,
        rpm_normalize_ms: None,
        routing_wait_ms: None,
        upstream_headers_ms: None,
        post_headers_body_ms: None,
        first_sse_write_ms: None,
        stream_finish_ms: None,
        stream_completed_cleanly: None,
        downstream_disconnect: None,
        final_event_type: None,
        bytes_streamed: None,
        quota_failover_count: 0,
        retry: Default::default(),
        routing_diagnostics_json: None,
        client_ip: "127.0.0.1".to_string(),
        ip_region: "local".to_string(),
        request_headers_json: "{}".to_string(),
        upstream_request: Default::default(),
        last_message_content: Some("search query".to_string()),
        client_request_body_json: Some(captured_json_bytes(r#"{"client":true}"#)),
        upstream_request_body_json: Some(captured_json_bytes(r#"{"mcp":true}"#)),
        full_request_json: Some(captured_json_bytes(r#"{"full":true}"#)),
        error_message: Some(
            "400 AWS Bedrock error message: A text block must be included when using documents."
                .to_string(),
        ),
        error_body: Some(
            r#"{"error":{"message":"A text block must be included when using documents."}}"#
                .to_string(),
        ),
        error_class: None,
        session_blocked: false,
        response_body: None,
        request_activity: None,
        activity_key_id: None,
        kiro_safeguard_usage: Vec::new(),
        kiro_safeguard_synthetic_usage: None,
        kiro_classifier_request: false,
        kiro_refusal_turn: None,
        kiro_model_fallback_header: None,
        kiro_upstream_request_id: None,
    };

    let route = static_kiro_route();
    super::record_kiro_websearch_usage(super::KiroWebsearchUsageRecord {
        control_store: &store,
        key: &key,
        route: &route,
        model: "claude-sonnet-4-6",
        status: StatusCode::OK,
        usage: super::KiroUsageSummary {
            input_uncached_tokens: 10,
            input_cached_tokens: 0,
            output_tokens: 3,
            credit_usage: None,
            credit_usage_missing: true,
            credit_input_floor_adjustment: None,
            cache_adjustment: None,
            upstream_token_usage: None,
        },
        meta: &meta,
        capture_request_details: false,
    })
    .await
    .expect("record websearch usage");

    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].endpoint, "/v1/messages");
    assert_eq!(events[0].last_message_content.as_deref(), Some("search query"));
    assert_eq!(events[0].client_request_body_json, None);
    assert_eq!(events[0].upstream_request_body_json, None);
    assert_eq!(events[0].full_request_json, None);
}

#[tokio::test]
async fn kiro_websearch_usage_captures_heavy_payload_on_error_by_default() {
    let store = RecordingControlStore::default();
    let key = AuthenticatedKey {
        request_max_concurrency: None,
        request_min_start_interval_ms: None,
        key_id: "kiro-key".to_string(),
        key_name: "Kiro key".to_string(),
        provider_type: "kiro".to_string(),
        protocol_family: "anthropic".to_string(),
        status: "active".to_string(),
        quota_billable_limit: 1_000,
        billable_tokens_used: 0,
        moderation_fallback_enabled: false,
        fallback: Default::default(),
        cursor_cache_hit_rate_bps: 0,
        reasoning_effort: Default::default(),
        reasoning_mode: Default::default(),
        full_request_logging_enabled: false,
        kiro_thinking_guard_enabled: false,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
    };
    let meta = super::ProviderUsageMetadata {
        kiro_level_retries: Arc::default(),
        protocol_trace: Default::default(),
        kiro_stream_progress: None,
        started_at: Instant::now(),
        request_method: "POST".to_string(),
        request_url: "/api/kiro-gateway/v1/messages".to_string(),
        request_body_bytes: Some(128),
        request_body_read_ms: None,
        request_json_parse_ms: None,
        pre_handler_ms: None,
        route_resolve_ms: None,
        route_snapshot_ms: None,
        route_account_views_ms: None,
        rpm_normalize_ms: None,
        routing_wait_ms: None,
        upstream_headers_ms: None,
        post_headers_body_ms: None,
        first_sse_write_ms: None,
        stream_finish_ms: None,
        stream_completed_cleanly: None,
        downstream_disconnect: None,
        final_event_type: None,
        bytes_streamed: None,
        quota_failover_count: 0,
        retry: Default::default(),
        routing_diagnostics_json: None,
        client_ip: "127.0.0.1".to_string(),
        ip_region: "local".to_string(),
        request_headers_json: "{}".to_string(),
        upstream_request: Default::default(),
        last_message_content: Some("search query".to_string()),
        client_request_body_json: Some(captured_json_bytes(r#"{"client":true}"#)),
        upstream_request_body_json: Some(captured_json_bytes(r#"{"mcp":true}"#)),
        full_request_json: Some(captured_json_bytes(r#"{"full":true}"#)),
        error_message: Some(
            "400 AWS Bedrock error message: A text block must be included when using documents."
                .to_string(),
        ),
        error_body: Some(
            r#"{"error":{"message":"A text block must be included when using documents."}}"#
                .to_string(),
        ),
        error_class: None,
        session_blocked: false,
        response_body: None,
        request_activity: None,
        activity_key_id: None,
        kiro_safeguard_usage: Vec::new(),
        kiro_safeguard_synthetic_usage: None,
        kiro_classifier_request: false,
        kiro_refusal_turn: None,
        kiro_model_fallback_header: None,
        kiro_upstream_request_id: None,
    };

    let route = static_kiro_route();
    super::record_kiro_websearch_usage(super::KiroWebsearchUsageRecord {
        control_store: &store,
        key: &key,
        route: &route,
        model: "claude-sonnet-4-6",
        status: StatusCode::BAD_GATEWAY,
        usage: super::KiroUsageSummary {
            input_uncached_tokens: 10,
            input_cached_tokens: 0,
            output_tokens: 3,
            credit_usage: None,
            credit_usage_missing: true,
            credit_input_floor_adjustment: None,
            cache_adjustment: None,
            upstream_token_usage: None,
        },
        meta: &meta,
        capture_request_details: false,
    })
    .await
    .expect("record websearch error usage");

    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].endpoint, "/v1/messages");
    assert_eq!(events[0].status_code, 502);
    assert_eq!(events[0].client_request_body_json.as_deref(), Some(r#"{"client":true}"#));
    assert_eq!(events[0].upstream_request_body_json.as_deref(), Some(r#"{"mcp":true}"#));
    assert_eq!(events[0].full_request_json.as_deref(), Some(r#"{"full":true}"#));
    assert_eq!(
        events[0].error_message.as_deref(),
        Some("400 AWS Bedrock error message: A text block must be included when using documents.")
    );
    assert_eq!(
        events[0].error_body.as_deref(),
        Some(r#"{"error":{"message":"A text block must be included when using documents."}}"#)
    );
}

#[tokio::test]
async fn kiro_usage_captures_full_payload_when_key_full_request_logging_enabled() {
    let store = RecordingControlStore::default();
    let key = AuthenticatedKey {
        request_max_concurrency: None,
        request_min_start_interval_ms: None,
        key_id: "kiro-key".to_string(),
        key_name: "Kiro key".to_string(),
        provider_type: "kiro".to_string(),
        protocol_family: "anthropic".to_string(),
        status: "active".to_string(),
        quota_billable_limit: 1_000,
        billable_tokens_used: 0,
        moderation_fallback_enabled: false,
        fallback: Default::default(),
        cursor_cache_hit_rate_bps: 0,
        reasoning_effort: Default::default(),
        reasoning_mode: Default::default(),
        full_request_logging_enabled: false,
        kiro_thinking_guard_enabled: false,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
    };
    let mut route = static_kiro_route();
    route.full_request_logging_enabled = true;
    let conversation_state =
        llm_access_kiro::wire::ConversationState::new("diag-conversation".to_string());
    let cache_simulator = llm_access_kiro::cache_sim::KiroCacheSimulator::default();
    let cache_ctx =
        super::build_kiro_cache_context(&route, &conversation_state, &cache_simulator, None)
            .expect("cache context");
    let meta = super::ProviderUsageMetadata {
        kiro_level_retries: Arc::default(),
        protocol_trace: Default::default(),
        kiro_stream_progress: None,
        started_at: Instant::now(),
        request_method: "POST".to_string(),
        request_url: "/api/kiro-gateway/v1/messages".to_string(),
        request_body_bytes: Some(128),
        request_body_read_ms: None,
        request_json_parse_ms: None,
        pre_handler_ms: None,
        route_resolve_ms: None,
        route_snapshot_ms: None,
        route_account_views_ms: None,
        rpm_normalize_ms: None,
        routing_wait_ms: None,
        upstream_headers_ms: None,
        post_headers_body_ms: None,
        first_sse_write_ms: None,
        stream_finish_ms: None,
        stream_completed_cleanly: None,
        downstream_disconnect: None,
        final_event_type: None,
        bytes_streamed: None,
        quota_failover_count: 0,
        retry: Default::default(),
        routing_diagnostics_json: None,
        client_ip: "127.0.0.1".to_string(),
        ip_region: "local".to_string(),
        request_headers_json: "{}".to_string(),
        upstream_request: Default::default(),
        last_message_content: Some("normal cached request".to_string()),
        client_request_body_json: Some(captured_json_bytes(r#"{"client":true}"#)),
        upstream_request_body_json: Some(captured_json_bytes(r#"{"upstream":true}"#)),
        full_request_json: Some(captured_json_bytes(r#"{"full":true}"#)),
        error_message: None,
        error_body: None,
        error_class: None,
        session_blocked: false,
        response_body: None,
        request_activity: None,
        activity_key_id: None,
        kiro_safeguard_usage: Vec::new(),
        kiro_safeguard_synthetic_usage: None,
        kiro_classifier_request: false,
        kiro_refusal_turn: None,
        kiro_model_fallback_header: None,
        kiro_upstream_request_id: None,
    };

    super::record_kiro_usage(super::KiroUsageRecord {
        control_store: &store,
        key: &key,
        route: &route,
        endpoint: "/v1/messages",
        model: "claude-sonnet-4-6",
        status: StatusCode::OK,
        usage: super::KiroUsageSummary {
            input_uncached_tokens: 10,
            input_cached_tokens: 200,
            output_tokens: 3,
            credit_usage: None,
            credit_usage_missing: true,
            credit_input_floor_adjustment: None,
            cache_adjustment: None,
            upstream_token_usage: None,
        },
        cache_ctx: &cache_ctx,
        meta: &meta,
    })
    .await
    .expect("record kiro usage");

    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].client_request_body_json.as_deref(), Some(r#"{"client":true}"#));
    assert_eq!(events[0].upstream_request_body_json.as_deref(), Some(r#"{"upstream":true}"#));
    assert_eq!(events[0].full_request_json.as_deref(), Some(r#"{"full":true}"#));
}

#[test]
fn provider_usage_metadata_tracks_stream_outcome_fields() {
    let mut meta = super::ProviderUsageMetadata {
        kiro_level_retries: Arc::default(),
        protocol_trace: Default::default(),
        kiro_stream_progress: None,
        started_at: Instant::now(),
        request_method: "POST".to_string(),
        request_url: "/v1/messages".to_string(),
        request_body_bytes: Some(64),
        request_body_read_ms: Some(1),
        request_json_parse_ms: Some(1),
        pre_handler_ms: Some(2),
        route_resolve_ms: None,
        route_snapshot_ms: None,
        route_account_views_ms: None,
        rpm_normalize_ms: None,
        routing_wait_ms: Some(3),
        upstream_headers_ms: Some(4),
        post_headers_body_ms: Some(5),
        first_sse_write_ms: None,
        stream_finish_ms: None,
        stream_completed_cleanly: None,
        downstream_disconnect: None,
        final_event_type: None,
        bytes_streamed: None,
        quota_failover_count: 0,
        retry: Default::default(),
        routing_diagnostics_json: None,
        client_ip: "127.0.0.1".to_string(),
        ip_region: "local".to_string(),
        request_headers_json: "{}".to_string(),
        upstream_request: Default::default(),
        last_message_content: None,
        client_request_body_json: None,
        upstream_request_body_json: None,
        full_request_json: None,
        error_message: None,
        error_body: None,
        error_class: None,
        session_blocked: false,
        response_body: None,
        request_activity: None,
        activity_key_id: None,
        kiro_safeguard_usage: Vec::new(),
        kiro_safeguard_synthetic_usage: None,
        kiro_classifier_request: false,
        kiro_refusal_turn: None,
        kiro_model_fallback_header: None,
        kiro_upstream_request_id: None,
    };

    meta.observe_stream_write(12, Some("message_start"));
    meta.observe_stream_write(8, Some("message_stop"));
    meta.mark_stream_completed_cleanly();

    assert_eq!(meta.to_stream_details(), UsageStreamDetails {
        stream_completed_cleanly: Some(true),
        downstream_disconnect: Some(false),
        final_event_type: Some("message_stop".to_string()),
        bytes_streamed: Some(20),
    });
    assert!(meta.to_timing().stream_finish_ms.is_some());
}



#[tokio::test]
async fn provider_entry_rejects_exhausted_kiro_key_before_dispatch() {
    let dispatcher = Arc::new(CapturingDispatcher::default());
    let state = test_state_with_dispatcher(dispatcher.clone());

    let response = super::provider_entry(
        state,
        request_with_bearer_to_path(
            "/api/kiro-gateway/v1/messages",
            Some("Bearer exhausted-kiro-secret"),
        ),
    )
    .await;

    assert_eq!(response.status(), StatusCode::PAYMENT_REQUIRED);
    assert!(dispatcher.seen.lock().expect("dispatcher state").is_empty());
}


#[tokio::test]
async fn provider_entry_dispatches_authenticated_active_requests() {
    let dispatcher = Arc::new(CapturingDispatcher::default());
    let state = test_state_with_dispatcher(dispatcher.clone());

    let response =
        super::provider_entry(state, request_with_bearer(Some("Bearer valid-secret"))).await;

    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(dispatcher.seen.lock().expect("dispatcher state").as_slice(), &[(
        "key-1".to_string(),
        "/api/kiro-gateway/v1/messages".to_string()
    )]);
}






/// Public errors carry correlation; persisted diagnostics retain original text.
fn without_usage_id(mut body: serde_json::Value) -> serde_json::Value {
    if let Some(id) = body
        .get("usage_id")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
    {
        assert!(id.starts_with("llm-usage-"));
        assert_eq!(body["error"]["usage_id"], id);
        body.as_object_mut().expect("object").remove("usage_id");
        body["error"]
            .as_object_mut()
            .expect("error")
            .remove("usage_id");
        let message = body["error"]["message"].as_str().expect("message");
        body["error"]["message"] = json!(message
            .strip_suffix(&format!(" (usage id: {id})"))
            .expect("message correlation"));
    }
    body
}

#[tokio::test]
async fn kiro_budget_compaction_counts_images_without_base64_inflation() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("upstream lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream);
    let store = Arc::new(RecordingControlStore::default());
    store
        .kiro_context_compaction_enabled
        .store(true, Ordering::SeqCst);
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    let mut png = SAMPLE_PNG_BYTES.to_vec();
    png.resize(1_400_000, 0);
    let data = base64::engine::general_purpose::STANDARD.encode(png);
    let image =
        json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":data}});
    for stream in [false, true] {
        let body = json!({"model":"claude-opus-5", "max_tokens":128, "stream":stream,
            "messages":[{"role":"user","content":[image,image,{"type":"text","text":"Describe both images."}]}]});
        let response = super::provider_entry(
            state.clone(),
            Request::builder()
                .method("POST")
                .uri("/api/kiro-gateway/v1/messages")
                .header("x-api-key", "valid-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .expect("request"),
        )
        .await;
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body");
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    }
    wait_for_usage_event_count(&store, 2).await;
    {
        let requests = captured.requests.lock().expect("requests");
        assert_eq!(requests.len(), 2);
        for request in requests.iter() {
            let images = request.body["conversationState"]["currentMessage"]["userInputMessage"]
                ["images"]
                .as_array()
                .expect("forwarded images");
            assert_eq!(images.len(), 2);
            assert!(images.iter().all(|image| image["source"]["bytes"] == data));
        }
    }
    for event in store.usage_events.lock().expect("events").iter() {
        let diagnostics: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("JSON");
        let report = &diagnostics["kiro_context_compaction"];
        assert_eq!(report["outcome"], "within_budget");
        assert!(
            report["before"]["estimated_image_tokens"]
                .as_u64()
                .expect("image tokens")
                > 0
        );
        assert!(
            report["before"]["estimated_input_tokens"]
                .as_u64()
                .expect("tokens")
                < 10_000
        );
        assert_eq!(report["stages"], json!([]));
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn kiro_budget_compaction_handles_large_tool_results_and_protected_input() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream_base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream_base);
    let store = Arc::new(RecordingControlStore::default());
    store
        .kiro_context_compaction_enabled
        .store(true, Ordering::SeqCst);
    let state = super::ProviderState::new(store.clone(), static_kiro_route_store());
    for stream in [false, true] {
        let request = json!({
            "model":"claude-opus-5", "max_tokens":128, "stream":stream,
            "system":"Never delete user files.",
            "tools":[{"name":"read_data","description":"Read data","input_schema":{"type":"object","properties":{}}}],
            "messages":[
                {"role":"user","content":"Keep every original user instruction."},
                {"role":"assistant","content":[{"type":"tool_use","id":"call_1","name":"read_data","input":{}}]},
                {"role":"user","content":[{"type":"tool_result","tool_use_id":"call_1","content":"中".repeat(1_100_000)}]}
            ]
        });
        let response = super::provider_entry(
            state.clone(),
            Request::builder()
                .method("POST")
                .uri("/api/kiro-gateway/v1/messages")
                .header("x-api-key", "valid-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(request.to_string()))
                .expect("request"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("consume response");
        assert!(!bytes.is_empty());
    }
    wait_for_usage_event_count(&store, 2).await;
    assert_eq!(
        captured.requests.lock().expect("requests").len(),
        2,
        "one generation per request; no summary generation"
    );
    {
        let events = store.usage_events.lock().expect("events");
        for event in events.iter() {
            let diagnostics: serde_json::Value = serde_json::from_str(
                event
                    .routing_diagnostics_json
                    .as_deref()
                    .expect("diagnostics"),
            )
            .expect("JSON");
            let report = &diagnostics["kiro_context_compaction"];
            assert_eq!(report["outcome"], "compacted");
            assert_eq!(report["summary_model_calls"], 0);
            assert!(
                report["before"]["input_content_chars"]
                    .as_u64()
                    .expect("before")
                    > 1_000_000
            );
            assert!(
                report["after"]["input_content_chars"]
                    .as_u64()
                    .expect("after")
                    <= 1_000_000
            );
            assert!(
                report["after"]["estimated_input_tokens"]
                    .as_u64()
                    .expect("after")
                    <= report["budget"]["input_tokens"].as_u64().expect("budget")
            );
        }
    }
    let request = json!({"model":"claude-opus-5", "max_tokens":128, "messages":[{"role":"user","content":"x".repeat(1_100_000)}]});
    let response = super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(request.to_string()))
            .expect("request"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let error: serde_json::Value = serde_json::from_slice(
        &to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body"),
    )
    .expect("error");
    assert_eq!(error["error"]["type"], "invalid_request_error");
    assert!(error["error"]["message"]
        .as_str()
        .expect("message")
        .starts_with("Prompt is too long:"));
    assert!(error["error"]["message"]
        .as_str()
        .expect("message")
        .contains("context window"));
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    assert_eq!(captured.requests.lock().expect("requests").len(), 2);
    let events = store.usage_events.lock().expect("events");
    let failed = events.last().expect("failure");
    assert_eq!(failed.status_code, 413);
    assert_eq!(failed.billable_tokens, 0);
    assert_eq!(failed.error_class.as_deref(), Some("kiro_context_compaction_cannot_fit"));
    let diagnostics: serde_json::Value = serde_json::from_str(
        failed
            .routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("JSON");
    assert_eq!(diagnostics["kiro_context_compaction"]["outcome"], "cannot_fit");
}

#[tokio::test]
async fn kiro_budget_compaction_reapplies_to_policy_fallback_and_records_both_attempts() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("kiro upstream env lock");
    for stream in [false, true] {
        super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
        let captured = Arc::new(CapturedKiroUpstream::default());
        let upstream = spawn_fake_kiro_refusal_then_model_success_upstream(captured.clone()).await;
        std::env::set_var("KIRO_UPSTREAM_BASE_URL", &upstream);
        std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &upstream);
        let store = Arc::new(RecordingControlStore::default());
        store
            .kiro_context_compaction_enabled
            .store(true, Ordering::SeqCst);
        let body = json!({
            "model":"claude-opus-5","max_tokens":128,"stream":stream,
            "tools":[{"name":"read_data","description":"Read data","input_schema":{"type":"object","properties":{}}}],
            "messages":[
                {"role":"user","content":"Keep original constraints."},
                {"role":"assistant","content":[{"type":"tool_use","id":"call_1","name":"read_data","input":{}}]},
                {"role":"user","content":[{"type":"tool_result","tool_use_id":"call_1","content":"x".repeat(1_100_000)}]},
                {"role":"assistant","content":"The read is complete."},
                {"role":"user","content":"Summarize those results using the original constraints."}
            ]
        });
        let response = super::provider_entry(
            legacy_refusal_state(store.clone(), policy_fallback_kiro_route_store()),
            Request::builder()
                .method("POST")
                .uri("/api/kiro-gateway/v1/messages")
                .header("x-api-key", "valid-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .expect("request"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        assert!(String::from_utf8_lossy(&bytes).contains("fallback ok"));
        std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
        std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
        wait_for_usage_event_count(&store, 1).await;
        let requests = captured.requests.lock().expect("requests");
        let generation: Vec<_> = requests
            .iter()
            .filter(|request| request.path == "/generateAssistantResponse")
            .collect();
        assert_eq!(generation.len(), 2);
        for request in generation {
            let request: llm_access_kiro::wire::KiroRequest =
                serde_json::from_value(request.body.clone()).expect("wire");
            assert!(
                llm_access_kiro::request_limits::input_content_chars(
                    &request.conversation_state,
                    request.system_prompt.as_deref()
                ) <= 1_000_000
            );
        }
        let events = store.usage_events.lock().expect("events");
        let diagnostics: serde_json::Value = serde_json::from_str(
            events[0]
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("JSON");
        let attempts = diagnostics["kiro_context_compaction_attempts"]
            .as_array()
            .expect("attempts");
        assert_eq!(attempts.len(), 2);
        for attempt in attempts {
            assert_eq!(attempt["outcome"], "compacted");
            assert_eq!(attempt["summary_model_calls"], 0);
        }
        assert_ne!(attempts[0]["model"], attempts[1]["model"]);
        // Each model may add different thinking instructions, but both must
        // receive the original large tool result before local compaction.
        for attempt in attempts {
            assert!(
                attempt["before"]["input_content_chars"]
                    .as_u64()
                    .expect("before")
                    > 1_100_000
            );
        }
    }
    super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
}

#[path = "tests/kiro_cache_routing.rs"]
mod kiro_cache_routing;

/// Check every public protocol model field, including streaming lifecycle
/// events.
fn assert_public_response_model(body: &str, stream: bool, expected: &str) {
    let values: Vec<serde_json::Value> = if stream {
        let mut decoder = llm_access_support::sse::SseDecoder::default();
        let events = decoder.push(body.as_bytes()).expect("valid SSE");
        decoder.finish().expect("complete SSE");
        events
            .into_iter()
            .filter(|event| event.data.trim() != "[DONE]")
            .map(|event| serde_json::from_str(&event.data).expect("event JSON"))
            .collect()
    } else {
        vec![serde_json::from_str(body).expect("response JSON")]
    };
    let mut models = 0;
    for value in values {
        for pointer in ["/model", "/response/model", "/message/model"] {
            if let Some(model) = value.pointer(pointer) {
                assert_eq!(model.as_str(), Some(expected), "{value}");
                models += 1;
            }
        }
    }
    assert!(models > 0, "response must declare the public model: {body}");
}
