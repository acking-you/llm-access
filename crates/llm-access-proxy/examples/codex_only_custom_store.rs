//! Codex-only host: custom in-memory control store + embedded Axum router.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::http::StatusCode;
use llm_access_core::{
    provider::{ProtocolFamily, ProviderType, RouteStrategy},
    store::{
        AuthenticatedKey, Authenticator, CodexControlStore, CodexRouteSource,
        ProviderCodexAuthUpdate, ProviderCodexRoute, UsageEventSink, UsageRollupStore,
        DEFAULT_CODEX_ACCOUNT_RPM_LIMIT, KEY_STATUS_ACTIVE,
    },
    usage::UsageEvent,
};
use llm_access_proxy::ProxyStack;
use sha2::{Digest, Sha256};

const DEMO_SECRET: &str = "sk-demo-codex";
const DEMO_KEY_ID: &str = "key-demo";
const DEMO_ACCOUNT: &str = "codex-demo";

#[derive(Default)]
struct MemoryCodexStore {
    billable_used: Mutex<i64>,
    events: Mutex<Vec<UsageEvent>>,
    auth_json: Mutex<String>,
}

impl MemoryCodexStore {
    fn new() -> Self {
        Self {
            billable_used: Mutex::new(0),
            events: Mutex::new(Vec::new()),
            auth_json: Mutex::new(r#"{"access_token":"demo"}"#.to_string()),
        }
    }

    fn secret_hash(secret: &str) -> String {
        format!("{:x}", Sha256::digest(secret.as_bytes()))
    }
}

#[async_trait]
impl Authenticator for MemoryCodexStore {
    async fn authenticate_bearer_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        if Self::secret_hash(secret) != Self::secret_hash(DEMO_SECRET) {
            return Ok(None);
        }
        let used = *self.billable_used.lock().expect("billable lock");
        Ok(Some(AuthenticatedKey {
            key_id: DEMO_KEY_ID.to_string(),
            key_name: "demo".to_string(),
            provider_type: ProviderType::Codex.as_storage_str().to_string(),
            protocol_family: ProtocolFamily::OpenAi.as_storage_str().to_string(),
            status: KEY_STATUS_ACTIVE.to_string(),
            quota_billable_limit: 1_000_000,
            billable_tokens_used: used,
            codex_responses_lite_enabled: true,
            codex_full_request_logging_enabled: false,
            kiro_thinking_guard_enabled: false,
        }))
    }
}

#[async_trait]
impl UsageRollupStore for MemoryCodexStore {
    async fn apply_usage_rollup(&self, event: &UsageEvent) -> anyhow::Result<()> {
        *self.billable_used.lock().expect("billable lock") += event.billable_tokens.max(0);
        Ok(())
    }
}

#[async_trait]
impl CodexRouteSource for MemoryCodexStore {
    async fn resolve_codex_route(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderCodexRoute>> {
        Ok(Some(ProviderCodexRoute {
            account_name: DEMO_ACCOUNT.to_string(),
            installation_id: "install-demo".to_string(),
            rpm_identity: DEMO_ACCOUNT.to_string(),
            account_group_id_at_event: None,
            route_strategy_at_event: RouteStrategy::Auto,
            auth_json: self.auth_json.lock().expect("auth lock").clone(),
            map_gpt53_codex_to_spark: false,
            auth_refresh_enabled: false,
            moderation_enabled: false,
            codex_fast_enabled: true,
            codex_strict_session_rejection_enabled: false,
            codex_image_generation_enabled: false,
            codex_image_direct_generation_enabled: false,
            request_max_concurrency: Some(4),
            request_min_start_interval_ms: None,
            account_request_max_concurrency: Some(4),
            account_request_min_start_interval_ms: None,
            account_request_rpm_limit: DEFAULT_CODEX_ACCOUNT_RPM_LIMIT,
            account_codex_image_generation_enabled: false,
            account_codex_image_generation_max_concurrency: 1,
            cached_error_message: None,
            proxy: None,
        }))
    }

    async fn resolve_codex_account_route(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<ProviderCodexRoute>> {
        if account_name != DEMO_ACCOUNT {
            return Ok(None);
        }
        self.resolve_codex_route(&AuthenticatedKey {
            key_id: DEMO_KEY_ID.to_string(),
            key_name: "demo".to_string(),
            provider_type: ProviderType::Codex.as_storage_str().to_string(),
            protocol_family: ProtocolFamily::OpenAi.as_storage_str().to_string(),
            status: KEY_STATUS_ACTIVE.to_string(),
            quota_billable_limit: 1_000_000,
            billable_tokens_used: 0,
            codex_responses_lite_enabled: true,
            codex_full_request_logging_enabled: false,
            kiro_thinking_guard_enabled: false,
        })
        .await
    }

    async fn save_codex_auth_update(&self, update: ProviderCodexAuthUpdate) -> anyhow::Result<()> {
        *self.auth_json.lock().expect("auth lock") = update.auth_json;
        Ok(())
    }
}

#[async_trait]
impl UsageEventSink for MemoryCodexStore {
    async fn append_usage_events(&self, events: &[UsageEvent]) -> anyhow::Result<()> {
        self.events
            .lock()
            .expect("events lock")
            .extend(events.iter().cloned());
        Ok(())
    }
}

fn assert_codex_control<T: CodexControlStore>() {}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    assert_codex_control::<MemoryCodexStore>();
    let store = Arc::new(MemoryCodexStore::new());
    let app = ProxyStack::builder()
        .store_with_usage(Arc::clone(&store), store)
        .build()?
        .into_router()
        .route("/healthz", axum::routing::get(|| async { StatusCode::OK }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    println!("codex-only custom store listening on {}", listener.local_addr()?);
    axum::serve(listener, app).await?;
    Ok(())
}
