//! Key issuance and sponsorship review.

use super::*;

fn review_queue_action(request: ReviewQueueActionRequest) -> AdminReviewQueueAction {
    AdminReviewQueueAction {
        admin_note: normalize_optional_string_option(request.admin_note.as_deref()),
        updated_at_ms: now_ms(),
    }
}

pub(crate) async fn list_llm_gateway_token_requests(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Query(request): Query<ListReviewQueueRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let query = normalize_review_queue_query(request);
    match state
        .admin_review_queue_store
        .list_admin_token_requests(query)
        .await
    {
        Ok(page) => Json(AdminTokenRequestsResponse {
            total: page.total,
            offset: page.offset,
            limit: page.limit,
            has_more: page.has_more,
            requests: page.requests,
            generated_at: now_ms(),
        })
        .into_response(),
        Err(_) => internal_error("Failed to list llm gateway token requests").into_response(),
    }
}


pub(crate) async fn list_llm_gateway_sponsor_requests(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Query(request): Query<ListReviewQueueRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let query = normalize_review_queue_query(request);
    match state
        .admin_review_queue_store
        .list_admin_sponsor_requests(query)
        .await
    {
        Ok(page) => Json(AdminSponsorRequestsResponse {
            total: page.total,
            offset: page.offset,
            limit: page.limit,
            has_more: page.has_more,
            requests: page.requests,
            generated_at: now_ms(),
        })
        .into_response(),
        Err(_) => internal_error("Failed to list llm gateway sponsor requests").into_response(),
    }
}

pub(crate) async fn approve_and_issue_llm_gateway_token_request(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(request_id): Path<String>,
    Json(request): Json<ReviewQueueActionRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let current = match state
        .admin_review_queue_store
        .get_admin_token_request(&request_id)
        .await
    {
        Ok(Some(request)) => request,
        Ok(None) => return not_found("LLM gateway token request not found").into_response(),
        Err(_) => {
            return internal_error("Failed to load llm gateway token request").into_response();
        },
    };
    if matches!(current.status.as_str(), "issued" | "rejected") {
        return conflict("LLM gateway token request is finalized").into_response();
    }
    let Some(notifier) = state.email_notifier.clone() else {
        return internal_error(
            "Failed to send llm gateway token email: email notifier is not configured",
        )
        .into_response();
    };
    if current.issued_key_id.is_some() {
        return conflict("LLM gateway token request already has an issued key").into_response();
    }
    let secret = generate_secret();
    let key = NewAdminKey {
            kiro_context_compaction_enabled: false,
            kiro_claude_auto_approve_enabled: false,
            kiro_image_pruning_enabled: false,
            kiro_low_load_routing_enabled: true,
            fallback: Default::default(),
            cursor_cache_hit_rate_bps: 0,
            reasoning_effort: Default::default(),
            reasoning_mode: Default::default(),
            id: generate_id("llm-key"),
            name: normalize_name(&format!("wish-{}", current.request_id))
                .unwrap_or_else(|_| format!("wish-{}", current.request_id)),
            key_hash: sha256_hex(secret.as_bytes()),
            secret,
            provider_type: PROVIDER_KIRO.to_string(),
            protocol_family: PROTOCOL_ANTHROPIC.to_string(),
            public_visible: false,
            quota_billable_limit: current.requested_quota_billable_limit,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            created_at_ms: now_ms(),
    };
    match state
        .admin_review_queue_store
        .issue_admin_token_request(&request_id, &key, review_queue_action(request))
        .await
    {
        Ok(Some(request)) => {
            if notifier
                .send_user_llm_token_issued_notification(&request, &key)
                .await
                .is_err()
            {
                return internal_error("Key issued but email delivery failed. Check the issued request before retrying delivery.").into_response();
            }
            Json(request).into_response()
        },
        Ok(None) => conflict("LLM gateway token request was already processed").into_response(),
        Err(_) => internal_error("Failed to issue llm gateway token request").into_response(),
    }
}

pub(crate) async fn reject_llm_gateway_token_request(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(request_id): Path<String>,
    Json(request): Json<ReviewQueueActionRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let current = match state
        .admin_review_queue_store
        .get_admin_token_request(&request_id)
        .await
    {
        Ok(Some(request)) => request,
        Ok(None) => return not_found("LLM gateway token request not found").into_response(),
        Err(_) => {
            return internal_error("Failed to load llm gateway token request").into_response();
        },
    };
    if current.status == "issued" {
        return conflict("Issued LLM gateway token request cannot be rejected").into_response();
    }
    if current.status == "rejected" {
        return conflict("LLM gateway token request is already rejected").into_response();
    }
    match state
        .admin_review_queue_store
        .reject_admin_token_request(&request_id, review_queue_action(request))
        .await
    {
        Ok(Some(request)) => Json(request).into_response(),
        Ok(None) => conflict("LLM gateway token request was already processed").into_response(),
        Err(_) => internal_error("Failed to reject llm gateway token request").into_response(),
    }
}


pub(crate) async fn approve_llm_gateway_sponsor_request(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(request_id): Path<String>,
    Json(request): Json<ReviewQueueActionRequest>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let current = match state
        .admin_review_queue_store
        .get_admin_sponsor_request(&request_id)
        .await
    {
        Ok(Some(request)) => request,
        Ok(None) => return not_found("LLM gateway sponsor request not found").into_response(),
        Err(_) => {
            return internal_error("Failed to load llm gateway sponsor request").into_response();
        },
    };
    if current.status == "approved" {
        return conflict("LLM gateway sponsor request is already approved").into_response();
    }
    match state
        .admin_review_queue_store
        .approve_admin_sponsor_request(&request_id, review_queue_action(request))
        .await
    {
        Ok(Some(request)) => Json(request).into_response(),
        Ok(None) => conflict("LLM gateway sponsor request was already processed").into_response(),
        Err(_) => internal_error("Failed to approve llm gateway sponsor request").into_response(),
    }
}

pub(crate) async fn delete_llm_gateway_sponsor_request(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Path(request_id): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    match state
        .admin_review_queue_store
        .delete_admin_sponsor_request(&request_id)
        .await
    {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => not_found("LLM gateway sponsor request not found").into_response(),
        Err(_) => internal_error("Failed to delete llm gateway sponsor request").into_response(),
    }
}
