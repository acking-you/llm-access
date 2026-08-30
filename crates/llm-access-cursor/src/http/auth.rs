//! Front-door bearer / admin-token checks.

use axum::http::{header, HeaderMap};

use crate::{error::CursorGatewayError, AppState};

/// Authenticate `x-api-key`, `Authorization: Bearer`, or `x-admin-token`.
pub fn authorize(state: &AppState, headers: &HeaderMap) -> Result<String, CursorGatewayError> {
    let expected = state
        .config
        .auth_token()
        .map_err(|error| CursorGatewayError::authentication(error.to_string()))?;
    let provided = header_token(headers, "x-api-key")
        .or_else(|| {
            headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.strip_prefix("Bearer "))
                .map(str::trim)
                .filter(|value| !value.is_empty())
        })
        .or_else(|| header_token(headers, "x-admin-token"))
        .unwrap_or("");
    if provided != expected {
        return Err(CursorGatewayError::authentication("invalid bearer token"));
    }
    Ok(crate::config::auth_fingerprint(provided))
}

fn header_token<'a>(headers: &'a HeaderMap, name: &'a str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
}
