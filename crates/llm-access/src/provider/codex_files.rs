//! Commit file ownership before returning a successful upload reservation.

use axum::http::StatusCode;
use llm_access_codex::error::CodexGatewayError;
use llm_access_core::store::{CodexFileOwner, ProviderRouteStore};
use reqwest::ResponseBuilderExt;
use serde_json::Value;

pub(super) async fn record_upload(
    mut response: reqwest::Response,
    store: &dyn ProviderRouteStore,
    key_id: &str,
    owner: &CodexFileOwner,
) -> Result<reqwest::Response, CodexGatewayError> {
    let mut builder = axum::http::Response::builder()
        .status(response.status())
        .version(response.version())
        .url(response.url().clone());
    *builder.headers_mut().expect("response builder") = response.headers().clone();
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| {
        CodexGatewayError::new(StatusCode::BAD_GATEWAY, "file upload reservation read failed")
    })? {
        if bytes.len().saturating_add(chunk.len()) > 1024 * 1024 {
            return Err(CodexGatewayError::new(
                StatusCode::BAD_GATEWAY,
                "file upload reservation exceeds response limit",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    let body: Value = serde_json::from_slice(&bytes).map_err(|_| {
        CodexGatewayError::new(StatusCode::BAD_GATEWAY, "invalid file upload reservation")
    })?;
    let file_id = body
        .get("file_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty() && id.len() <= 512)
        .ok_or_else(|| {
            CodexGatewayError::new(
                StatusCode::BAD_GATEWAY,
                "file upload reservation missing file_id",
            )
        })?;
    if owner.account_id.is_none() && owner.principal_id.is_none() {
        return Err(CodexGatewayError::new(
            StatusCode::BAD_GATEWAY,
            "file upload account identity unavailable",
        ));
    }
    store
        .save_codex_file_owner(key_id, file_id, owner)
        .await
        .map_err(|_| {
            CodexGatewayError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "file ownership could not be persisted",
            )
        })?;
    Ok(reqwest::Response::from(builder.body(bytes).expect("buffered upload reservation")))
}
