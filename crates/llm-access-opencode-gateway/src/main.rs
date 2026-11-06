//! Managed OpenCode decision gateway backed by the shared control plane.

use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use anyhow::Context;
use axum::{
    extract::{rejection::JsonRejection, Extension, Json, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Router,
};
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use llm_access::managed_data_plane::{config::ServeConfig, AppState};
use llm_access_core::store::{
    AdminConfigStore, AdminKeyStore, ManagedAccountProvider, ProviderProxyConfig,
};
use llm_access_managed_protocol::{
    monitor::EndpointKind,
    provider::{ManagedRequestContext, Provider},
    registry::ProviderRegistry,
};
use llm_access_opencode::{
    direct::DirectClient, ClientError, DecisionInput, DecisionQuestion, DecisionRequest, ModelRef,
};
use serde::Deserialize;
use serde_json::json;
use tokio_util::task::TaskTracker;

const MODEL: &str = "jev-1.13-free";
const PUBLIC_ERROR: &str = "The request could not be processed. Please try again later.";
const MAX_UPSTREAM_ATTEMPTS: usize = 10;
const SAME_ACCOUNT_ATTEMPTS: usize = 3;
static ROUTE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Parser)]
#[command(name = "llm-access-opencode-gateway")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    Serve(ServeConfig),
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _guards = llm_access_support::runtime_logging::init_runtime_logging(
        "llm-access-opencode-gateway",
        "warn,llm_access_opencode_gateway=info",
    )?;
    let matches = Cli::command()
        .mut_subcommand("serve", |command| {
            command.mut_arg("bind", |arg| arg.default_value("127.0.0.1:19085"))
        })
        .get_matches();
    match Cli::from_arg_matches(&matches)?.command {
        Command::Serve(config) => serve(config).await,
    }
}

async fn serve(config: ServeConfig) -> anyhow::Result<()> {
    let (state, repository, refresh_interval) =
        llm_access::managed_data_plane::service::initialize(
            &config,
            llm_access::AccountScope::Opencode,
            "opencode",
        )
        .await?;
    let dispatch = state.dispatch.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(refresh_interval).await;
            if let Err(error) = dispatch.refresh_now().await {
                tracing::warn!(%error, "OpenCode dispatch refresh failed");
            }
        }
    });
    let tasks = TaskTracker::new();
    let app_state = GatewayState {
        managed: state.clone(),
        keys: repository.clone() as Arc<dyn AdminKeyStore>,
        config: repository as Arc<dyn AdminConfigStore>,
        tasks: tasks.clone(),
    };
    let protocol = Router::new()
        .route("/healthz", get(|| async { StatusCode::NO_CONTENT }))
        .route("/v1/models", get(models))
        .route("/v1/decisions", post(decisions))
        .with_state(app_state);
    let admin = llm_access::opencode_admin_router(state.admin.clone()).route(
        "/version",
        get(|| async {
            Json(json!({"service":"llm-access-opencode-gateway",
                "version":env!("CARGO_PKG_VERSION"),
                "revision":option_env!("LLM_ACCESS_BUILD_REVISION")}))
        }),
    );
    let usage = state.usage.clone();
    let router = llm_access::managed_data_plane::http::router_with_protocol(
        state,
        admin,
        Arc::new(Registry),
        protocol,
    )
    .layer(middleware::from_fn(redact_public_errors));
    let listener = tokio::net::TcpListener::bind(config.bind)
        .await
        .context("bind OpenCode gateway")?;
    axum::serve(listener, router.into_make_service_with_connect_info::<std::net::SocketAddr>())
        .with_graceful_shutdown(llm_access::shutdown_signal())
        .await
        .context("serve OpenCode gateway")?;
    tasks.close();
    tasks.wait().await;
    usage.shutdown().await;
    Ok(())
}

struct Registry;
impl ProviderRegistry for Registry {
    fn provider(&self, _: &str) -> Option<Arc<dyn Provider>> {
        None
    }
    fn all_supported_models(&self) -> Vec<(String, String)> {
        vec![("opencode".into(), MODEL.into())]
    }
    fn provider_for_model(&self, _: &str) -> Option<Arc<dyn Provider>> {
        None
    }
}

#[derive(Clone)]
struct GatewayState {
    managed: AppState,
    keys: Arc<dyn AdminKeyStore>,
    config: Arc<dyn AdminConfigStore>,
    tasks: TaskTracker,
}

async fn models() -> Json<serde_json::Value> {
    Json(
        json!({"object":"list","data":[{"id":MODEL,"object":"model","owned_by":"opencode","capability":"decisions"}]}),
    )
}

async fn redact_public_errors(request: axum::extract::Request, next: Next) -> Response {
    let public = request.uri().path().starts_with("/v1/");
    let response = next.run(request).await;
    if !public || response.status().is_success() {
        return response;
    }
    let mut clean = error(response.status());
    for name in [axum::http::header::RETRY_AFTER, axum::http::HeaderName::from_static("x-usage-id")]
    {
        if let Some(value) = response.headers().get(&name) {
            clean.headers_mut().insert(name, value.clone());
        }
    }
    clean
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DecisionWireRequest {
    model: String,
    input: Vec<DecisionInput>,
    questions: Vec<DecisionQuestion>,
}

struct ClientCancellation(Arc<AtomicBool>);

impl Drop for ClientCancellation {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

async fn decisions(
    State(state): State<GatewayState>,
    Extension(context): Extension<ManagedRequestContext>,
    headers: HeaderMap,
    request: Result<Json<DecisionWireRequest>, JsonRejection>,
) -> Response {
    let review_link = trusted_review_link(&state, &context, &headers).await;
    let id = review_link
        .as_ref()
        .and_then(|_| header(&headers, "x-llm-review-usage-id"))
        .filter(|id| {
            id.strip_prefix("llm-usage-")
                .and_then(|part| uuid::Uuid::parse_str(part).ok())
                .is_some_and(|uuid| id == &format!("llm-usage-{uuid}"))
        })
        .unwrap_or_else(|| format!("llm-usage-{}", uuid::Uuid::new_v4()));
    let monitor = state.managed.monitor.clone();
    monitor.request_started(&id, None, EndpointKind::Decisions);
    monitor.managed_context_resolved(&id, &context);
    let Ok(Json(request)) = request else {
        monitor.provider_selected(&id, "opencode", "", None);
        monitor.request_failed(&id, Some(400), "invalid_request");
        return error(StatusCode::BAD_REQUEST);
    };
    monitor.provider_selected(&id, "opencode", &request.model, None);
    // The detached task finishes upstream usage accounting after client
    // cancellation.
    let disconnected = Arc::new(AtomicBool::new(false));
    let _client_cancellation = ClientCancellation(disconnected.clone());
    let task = state.tasks.spawn(run_decision(
        state.clone(),
        context,
        id.clone(),
        request,
        review_link,
        disconnected,
    ));
    let mut response = match task.await {
        Ok(response) => response,
        Err(_) => {
            monitor.request_failed(&id, Some(503), "task_failed");
            error(StatusCode::SERVICE_UNAVAILABLE)
        },
    };
    if let Ok(value) = id.parse() {
        response.headers_mut().insert("x-usage-id", value);
    }
    response
}

async fn trusted_review_link(
    state: &GatewayState,
    context: &ManagedRequestContext,
    headers: &HeaderMap,
) -> Option<(String, String)> {
    let key_id = header(headers, "x-llm-review-key-id")?;
    let review_id = header(headers, "x-llm-review-id")?;
    let config = state.config.get_admin_runtime_config().await.ok()?;
    if config.kiro_thinking_guard_codex_key_id.as_deref() != Some(&key_id) {
        return None;
    }
    let key = state.keys.get_admin_key(&key_id).await.ok().flatten()?;
    let provider_key = state
        .keys
        .get_admin_key(&context.route.key_id)
        .await
        .ok()
        .flatten()?;
    (key.provider_type == "codex"
        && key.status == "active"
        && key.codex_fallback.review_opencode_key_id.as_deref() == Some(&context.route.key_id)
        && provider_key.provider_type == "opencode"
        && provider_key.status == "active"
        && !provider_key.public_visible
        && !provider_key.moderation_enabled
        && !provider_key.codex_full_request_logging_enabled
        && !provider_key.kiro_full_request_logging_enabled)
        .then_some((review_id, key_id))
}

fn header(headers: &HeaderMap, name: &str) -> Option<String> {
    let value = headers.get(name)?.to_str().ok()?.trim();
    (!value.is_empty()
        && value.len() <= 200
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_')))
    .then(|| value.to_owned())
}

async fn run_decision(
    state: GatewayState,
    context: ManagedRequestContext,
    id: String,
    request: DecisionWireRequest,
    review_link: Option<(String, String)>,
    disconnected: Arc<AtomicBool>,
) -> Response {
    let monitor = &state.managed.monitor;
    if let Some((review_id, review_key_id)) = review_link {
        monitor.account_route_decision(
            &id,
            json!({"kind":"review_link","review_id":review_id,"review_key_id":review_key_id}),
        );
    }
    if request.model != MODEL {
        monitor.request_failed(&id, Some(400), "unsupported_model");
        return error(StatusCode::BAD_REQUEST);
    }
    let mut candidates = context.candidates(ManagedAccountProvider::Opencode);
    if !candidates.is_empty() {
        let len = candidates.len();
        candidates.rotate_left(ROUTE_SEQUENCE.fetch_add(1, Ordering::Relaxed) as usize % len);
    }
    let mut selected = false;
    let max_swaps = candidates.len().saturating_sub(1).min(9) as u32;
    let mut last_status = StatusCode::SERVICE_UNAVAILABLE;
    let mut last_error = "no_available_account";
    let mut retry_after_ms = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(25);
    let mut total_attempts = 0;
    'accounts: for candidate in candidates.into_iter().take(MAX_UPSTREAM_ATTEMPTS) {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            last_status = StatusCode::GATEWAY_TIMEOUT;
            last_error = "upstream_timeout";
            retry_after_ms = None;
            break;
        }
        let candidate_name = candidate.account_name.clone();
        let selection = if selected {
            context.select_failover(candidate, max_swaps)
        } else {
            context.select_initial(candidate).map(Some)
        };
        let selection = match selection {
            Ok(Some(selection)) => selection,
            Ok(None) => continue,
            Err(rejection) => {
                last_status = StatusCode::from_u16(rejection.status)
                    .unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
                last_error = "account_admission_rejected";
                retry_after_ms = rejection
                    .retry_after_secs
                    .map(|seconds| seconds.saturating_mul(1_000));
                monitor.account_route_decision(&id, json!({"kind":"account_admission","account_name":candidate_name,"status_code":last_status.as_u16(),"reason":last_error,"retry_after_ms":retry_after_ms}));
                continue;
            },
        };
        selected = true;
        let account = &selection.credential.account_name;
        monitor.account_selected(&id, account);
        let proxy = match account_proxy(selection.credential.proxy.as_ref()) {
            Ok(proxy) => proxy,
            Err(_) => {
                last_status = StatusCode::SERVICE_UNAVAILABLE;
                last_error = "invalid_proxy";
                retry_after_ms = None;
                monitor.account_route_decision(
                    &id,
                    json!({"account_name":account,"status_code":503,"reason":"invalid_proxy"}),
                );
                continue;
            },
        };
        let origin =
            std::env::var("OPENCODE_API_ORIGIN").unwrap_or_else(|_| "https://opencode.ai".into());
        let client = match DirectClient::with_proxy(
            &origin,
            selection.credential.access_token.clone(),
            remaining,
            proxy,
        ) {
            Ok(client) => client,
            Err(_) => {
                last_status = StatusCode::SERVICE_UNAVAILABLE;
                last_error = "client_configuration_failed";
                retry_after_ms = None;
                monitor.account_route_decision(
                    &id,
                    json!({"account_name":account,"status_code":503,"reason":last_error}),
                );
                continue;
            },
        };
        let input = DecisionRequest {
            model: ModelRef {
                provider_id: "opencode".into(),
                id: request.model.clone(),
                variant: None,
            },
            input: request.input.clone(),
            questions: request.questions.clone(),
        };
        for account_attempt in 1..=SAME_ACCOUNT_ATTEMPTS {
            if total_attempts >= MAX_UPSTREAM_ATTEMPTS {
                break 'accounts;
            }
            total_attempts += 1;
            let started = std::time::Instant::now();
            let result = tokio::time::timeout_at(deadline, client.decide(&input))
                .await
                .unwrap_or(Err(ClientError::Timeout));
            match result {
                Ok(result) => {
                    monitor.account_route_decision(&id, json!({"kind":"upstream_attempt","account_name":account,"account_attempt":account_attempt,"total_attempt":total_attempts,"status_code":200,"latency_ms":started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64}));
                    let input_tokens = result
                        .tokens
                        .as_ref()
                        .and_then(|usage| token_count(usage.input));
                    let output_tokens = result
                        .tokens
                        .as_ref()
                        .and_then(|usage| token_count(usage.output));
                    monitor.provider_usage_details_updated(&id, json!({"input_tokens":input_tokens,"output_tokens":output_tokens,"cost":result.cost,"native":result.native}));
                    if disconnected.load(Ordering::Acquire) {
                        monitor.usage_updated(&id, input_tokens, output_tokens);
                        monitor.request_abandoned(&id, "downstream_disconnected");
                    } else {
                        monitor.request_completed(&id, 200, input_tokens, output_tokens);
                    }
                    return Json(json!({"data":result})).into_response();
                },
                Err(err) => {
                    last_status = status_for_error(&err);
                    last_error = match last_status.as_u16() {
                        400 => "invalid_request",
                        401 | 403 => "upstream_auth_or_permission",
                        429 => "upstream_rate_limit",
                        504 => "upstream_timeout",
                        _ => "upstream_error",
                    };
                    retry_after_ms = match err {
                        ClientError::Server {
                            retry_after_ms, ..
                        } => retry_after_ms,
                        _ => None,
                    };
                    monitor.account_route_decision(&id, json!({"kind":"upstream_attempt","account_name":account,"account_attempt":account_attempt,"total_attempt":total_attempts,"status_code":last_status.as_u16(),"reason":last_error,"latency_ms":started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,"retry_after_ms":retry_after_ms}));
                    if !matches!(last_status.as_u16(), 401 | 403 | 429 | 500..=599) {
                        break 'accounts;
                    }
                    // Retrying an invalid credential cannot help. Respect long
                    // Retry-After values by moving to another account instead of
                    // repeatedly sending requests before the upstream permits it.
                    let delay_ms = match last_status.as_u16() {
                        500..=599 => Some(100 * account_attempt as u64),
                        429 if retry_after_ms.unwrap_or(0) <= 1_000 => {
                            Some(retry_after_ms.unwrap_or(100))
                        },
                        _ => None,
                    };
                    if account_attempt < SAME_ACCOUNT_ATTEMPTS
                        && total_attempts < MAX_UPSTREAM_ATTEMPTS
                    {
                        if let Some(delay_ms) = delay_ms {
                            let delay = Duration::from_millis(delay_ms);
                            if tokio::time::Instant::now() + delay < deadline {
                                monitor.same_account_retry_with_delay(
                                    &id,
                                    last_error,
                                    i64::try_from(delay_ms).unwrap_or(i64::MAX),
                                );
                                tokio::time::sleep(delay).await;
                                continue;
                            }
                        }
                    }
                    break;
                },
            }
        }
    }
    if disconnected.load(Ordering::Acquire) {
        monitor.request_abandoned(&id, "downstream_disconnected");
    } else {
        monitor.request_failed(&id, Some(last_status.as_u16()), last_error);
    }
    let mut response = error(last_status);
    if last_status == StatusCode::TOO_MANY_REQUESTS {
        if let Some(header) = retry_after_ms
            .and_then(|ms| ms.checked_add(999))
            .map(|ms| ms / 1000)
            .and_then(|value| value.to_string().parse().ok())
        {
            response
                .headers_mut()
                .insert(axum::http::header::RETRY_AFTER, header);
        }
    }
    response
}

fn account_proxy(
    proxy: Option<&ProviderProxyConfig>,
) -> Result<Option<reqwest::Proxy>, reqwest::Error> {
    proxy
        .map(|value| {
            let mut proxy = reqwest::Proxy::all(&value.proxy_url)?;
            if let (Some(user), Some(password)) = (&value.proxy_username, &value.proxy_password) {
                proxy = proxy.basic_auth(user, password);
            }
            Ok(proxy)
        })
        .transpose()
}

fn token_count(value: Option<f64>) -> Option<u64> {
    value
        .filter(|n| n.is_finite() && *n >= 0.0 && n.fract() == 0.0 && *n < u64::MAX as f64)
        .map(|n| n as u64)
}

fn status_for_error(error: &ClientError) -> StatusCode {
    match error {
        ClientError::InvalidRequest => StatusCode::BAD_REQUEST,
        ClientError::Timeout => StatusCode::GATEWAY_TIMEOUT,
        ClientError::Server {
            status, ..
        } => StatusCode::from_u16(*status).unwrap_or(StatusCode::BAD_GATEWAY),
        _ => StatusCode::BAD_GATEWAY,
    }
}

fn error(status: StatusCode) -> Response {
    (status, Json(json!({"error":{"type":"api_error","message":PUBLIC_ERROR}}))).into_response()
}
