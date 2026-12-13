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
}

impl From<core_store::AdminKey> for Reviewer {
    fn from(key: core_store::AdminKey) -> Self {
        Self {
            id: key.id,
            name: key.name,
            review_opencode_key_id: key.fallback.review_opencode_key_id,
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
