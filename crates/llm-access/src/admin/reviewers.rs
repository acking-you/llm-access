//! Bounded, credential-free selections for the shared classifier and its
//! optional OpenCode reviewer. Never serialize an inventory row here.

use super::*;

#[derive(Default, Deserialize)]
pub(crate) struct ReviewQuery {
    provider: Option<String>,
    id: Option<String>,
    q: Option<String>,
    offset: Option<usize>,
}

#[derive(Serialize)]
struct Reviewer {
    id: String,
    name: String,
    review_opencode_key_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    review_pool: Option<core_store::kiro_review::Policy>,
}

impl From<core_store::AdminKey> for Reviewer {
    fn from(key: core_store::AdminKey) -> Self {
        Self {
            id: key.id,
            name: key.name,
            review_opencode_key_id: key.fallback.review_opencode_key_id,
            review_pool: key.fallback.review_pool,
        }
    }
}

#[derive(Serialize)]
struct ReviewPage {
    selected: Option<Reviewer>,
    choices: Vec<Reviewer>,
    next_offset: Option<usize>,
}

pub(crate) async fn review_keys(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Query(query): Query<ReviewQuery>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match load_reviewers(&state, query).await {
        Ok(page) => ([(header::CACHE_CONTROL, "no-store")], Json(page)).into_response(),
        Err(error) => error.into_response(),
    }
}

async fn load_reviewers(
    state: &HttpState,
    query: ReviewQuery,
) -> Result<ReviewPage, AdminHttpError> {
    let provider = query.provider.as_deref().unwrap_or(PROVIDER_KIRO);
    let eligible = match provider {
        PROVIDER_KIRO => core_store::AdminKey::is_kiro_reviewer,
        core_store::PROVIDER_OPENCODE => core_store::AdminKey::is_opencode_reviewer,
        _ => return Err(bad_request("Unsupported review provider")),
    };
    let selected_id = if query.provider.is_some() {
        query.id
    } else {
        state
            .admin_config_store
            .get_admin_runtime_config()
            .await
            .map_err(|_| internal_error("Failed to load shared reviewer"))?
            .kiro_review_key_id
    };
    let selected = match selected_id.as_deref().filter(|id| !id.is_empty()) {
        Some(id) => {
            let key = if provider == PROVIDER_KIRO {
                state.admin_key_store.configured_kiro_reviewer(id).await
            } else {
                state.admin_key_store.get_admin_key(id).await
            };
            key.map_err(|_| internal_error("Failed to load reviewer"))?
                .filter(eligible)
                .map(Reviewer::from)
        },
        None => None,
    };
    let mut result = ReviewPage {
        selected,
        choices: Vec::new(),
        next_offset: None,
    };
    // The key editor usually needs only the current review chain.
    if query.provider.is_none() {
        return Ok(result);
    }
    let filter = core_store::AdminKeyPageQuery {
        search: query.q,
        active_only: true,
        ..Default::default()
    };
    let request = admin_page_request(AdminListQuery {
        limit: Some(100),
        offset: query.offset,
    });
    let page = state
        .admin_key_store
        .list_admin_keys_filtered_page(Some(provider), &filter, request)
        .await
        .map_err(|_| internal_error("Failed to list review choices"))?;
    if page.has_more && !page.keys.is_empty() {
        result.next_offset = page.offset.checked_add(page.keys.len());
    }
    result.choices = page
        .keys
        .into_iter()
        .filter(eligible)
        .map(Reviewer::from)
        .collect();
    Ok(result)
}

#[derive(Default, Deserialize)]
pub(crate) struct RefreshPage {
    #[serde(default)]
    offset: usize,
}

pub(crate) async fn review_pool(State(state): State<HttpState>, headers: HeaderMap) -> Response {
    read_pool(state, headers, None).await
}

pub(crate) async fn refresh_review_pool(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Query(page): Query<RefreshPage>,
) -> Response {
    read_pool(state, headers, Some(page.offset)).await
}

async fn read_pool(state: HttpState, headers: HeaderMap, offset: Option<usize>) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match crate::provider::review_pool::overview(&state.provider_state, offset).await {
        Ok(view) => ([(header::CACHE_CONTROL, "no-store")], Json(view)).into_response(),
        Err(reason) => bad_request(reason).into_response(),
    }
}

pub(crate) async fn sample_review_pool(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Json(sample): Json<crate::provider::review_pool::Sample>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match crate::provider::review_pool::sample(&state.provider_state, sample).await {
        Ok(result) => ([(header::CACHE_CONTROL, "no-store")], Json(result)).into_response(),
        Err(reason) => bad_request(reason).into_response(),
    }
}

/// Only the pool policy can be changed here. The operator never needs to
/// read or send the reviewer credential or replace its routing graph.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PoolUpdate {
    reviewer_id: String,
    expected: Option<core_store::kiro_review::Policy>,
    enabled: bool,
    policy: core_store::kiro_review::Policy,
}

pub(crate) async fn update_review_pool(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Json(update): Json<PoolUpdate>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    if let Err(message) = update.policy.validate() {
        return bad_request(message).into_response();
    }
    let Ok(config) = state.admin_config_store.get_admin_runtime_config().await else {
        return internal_error("Failed to read the review configuration").into_response();
    };
    let Some(id) = config.kiro_review_key_id.as_deref() else {
        return bad_request("Configure a private Kiro reviewer first").into_response();
    };
    let Ok(Some(key)) = state.admin_key_store.configured_kiro_reviewer(id).await else {
        return bad_request("Configured reviewer unavailable").into_response();
    };
    if !key.is_kiro_reviewer()
        || key.id != update.reviewer_id
        || key.fallback.review_pool != update.expected
    {
        return (StatusCode::CONFLICT, "Reviewer or policy changed. Reload before saving.")
            .into_response();
    }
    let mut fallback = key.fallback;
    fallback.review_pool = update.enabled.then_some(update.policy);
    let patch = core_store::AdminKeyPatch {
        fallback: Some(fallback.clone()),
        updated_at_ms: now_ms(),
        ..Default::default()
    };
    match state.admin_key_store.patch_admin_key(&key.id, patch).await {
        Ok(Some(saved)) if saved.is_kiro_reviewer() && saved.fallback == fallback => (
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({
                "reviewer_id": saved.id, "policy": saved.fallback.review_pool,
            })),
        )
            .into_response(),
        _ => internal_error("Failed to confirm the review pool policy").into_response(),
    }
}
