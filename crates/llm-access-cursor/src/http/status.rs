//! Operator resource visualization.

use axum::{extract::State, Json};

use crate::{observe, AppState};

/// `GET /status` and `GET /admin/cursor-gateway/status`.
pub async fn status(State(state): State<AppState>) -> Json<observe::StatusSnapshot> {
    Json(observe::snapshot(&state))
}
