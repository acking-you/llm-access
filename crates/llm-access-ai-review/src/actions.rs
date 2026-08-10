//! Existing admin API actions used to apply AI review decisions and to proxy
//! moderation management (blocklist, allowlist, categories) for the local
//! console.

use std::{error::Error, fmt};

use anyhow::Context;
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Result of a keyword import action.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct KeywordImportResult {
    /// Newly inserted keywords.
    pub inserted: usize,
    /// Duplicate keywords skipped by the admin API.
    pub duplicates: usize,
}

/// HTTP failure returned by the upstream admin API.
#[derive(Debug)]
pub struct AdminHttpError {
    status: StatusCode,
    body: String,
}

impl AdminHttpError {
    fn new(status: StatusCode, body: String) -> Self {
        Self {
            status,
            body,
        }
    }

    /// HTTP status code.
    pub fn status(&self) -> StatusCode {
        self.status
    }
}

impl fmt::Display for AdminHttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "admin moderation request failed ({})", self.status)?;
        if !self.body.is_empty() {
            write!(f, ": {}", self.body)?;
        }
        Ok(())
    }
}

impl Error for AdminHttpError {}

/// Whether an admin request failed because the target endpoint is absent.
pub fn is_admin_not_found_error(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<AdminHttpError>())
        .any(|cause| cause.status() == StatusCode::NOT_FOUND)
}

/// Thin client for the existing `llm-access` moderation admin endpoints.
#[derive(Debug, Clone)]
pub struct AdminClient {
    base_url: String,
    token: Option<String>,
    http: reqwest::Client,
}

#[derive(Debug, Serialize)]
struct ReviewRequest<'a> {
    banned: bool,
    review_note: Option<&'a str>,
}

#[derive(Debug, Serialize)]
struct ReviewGroupRequest<'a> {
    content_group_key: &'a str,
    banned: bool,
    review_note: Option<&'a str>,
    exclude_session_id: Option<i64>,
}

#[derive(Debug, Serialize)]
struct AddKeywordsRequest<'a> {
    content: &'a str,
    format: &'a str,
    note: Option<&'a str>,
    categories: &'a [String],
}

#[derive(Debug, Serialize)]
struct AddAllowlistKeywordsRequest<'a> {
    content: &'a str,
    format: &'a str,
    note: Option<&'a str>,
}

impl AdminClient {
    /// Create a client for an existing admin base URL.
    pub fn new(base_url: String, token: Option<String>) -> anyhow::Result<Self> {
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            token: token
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty()),
            http: reqwest::Client::builder().build()?,
        })
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base_url)
    }

    /// Mark a moderation hit as banned or unbanned through the admin API.
    pub async fn review_session(
        &self,
        id: i64,
        banned: bool,
        note: Option<&str>,
    ) -> anyhow::Result<()> {
        let response = self
            .with_admin_token(self.http.post(
                self.url(&format!("/admin/llm-gateway/moderation/banned-sessions/{id}/review")),
            ))
            .json(&ReviewRequest {
                banned,
                review_note: note,
            })
            .send()
            .await
            .context("send moderation review admin request")?;
        ensure_success(response).await
    }

    /// Review every currently-banned session in one content group at once
    /// through the admin API (which reloads the gate once).
    /// `exclude_session_id` leaves one member untouched (the worker's
    /// individually-actioned representative). Returns the admin response
    /// verbatim (`updated` / `banned`).
    pub async fn review_content_group(
        &self,
        content_group_key: &str,
        banned: bool,
        note: Option<&str>,
        exclude_session_id: Option<i64>,
    ) -> anyhow::Result<Value> {
        self.send_json(
            self.with_admin_token(
                self.http
                    .post(self.url("/admin/llm-gateway/moderation/content-groups/review")),
            )
            .json(&ReviewGroupRequest {
                content_group_key,
                banned,
                review_note: note,
                exclude_session_id,
            }),
        )
        .await
        .context("send moderation content group review request")
    }

    /// Import raw keyword content (`txt` or `json`) through the admin API,
    /// returning the admin response verbatim (`inserted` / `duplicates` /
    /// `parsed`).
    pub async fn import_keywords(
        &self,
        content: &str,
        format: &str,
        note: Option<&str>,
        categories: &[String],
    ) -> anyhow::Result<Value> {
        self.send_json(
            self.with_admin_token(
                self.http
                    .post(self.url("/admin/llm-gateway/moderation/keywords")),
            )
            .json(&AddKeywordsRequest {
                content,
                format,
                note,
                categories,
            }),
        )
        .await
        .context("send moderation keyword import request")
    }

    /// Import a list of already-normalized keywords (used by AI review).
    pub async fn add_keywords(
        &self,
        keywords: &[String],
        categories: &[String],
        note: Option<&str>,
    ) -> anyhow::Result<KeywordImportResult> {
        let content = serde_json::to_string(keywords).context("serialize keyword import JSON")?;
        let value = self
            .import_keywords(&content, "json", note, categories)
            .await?;
        Ok(KeywordImportResult {
            inserted: json_usize(&value, "inserted"),
            duplicates: json_usize(&value, "duplicates"),
        })
    }

    /// List moderation keywords (paginated + searchable); returns the admin
    /// response verbatim (keywords + gate stats).
    pub async fn list_keywords(
        &self,
        limit: usize,
        offset: usize,
        search: &str,
    ) -> anyhow::Result<Value> {
        self.send_json(
            self.with_admin_token(
                self.http
                    .get(self.url("/admin/llm-gateway/moderation/keywords")),
            )
            .query(&[
                ("limit", limit.to_string()),
                ("offset", offset.to_string()),
                ("q", search.to_string()),
            ]),
        )
        .await
        .context("list moderation keywords")
    }

    /// Delete a moderation keyword by id.
    pub async fn delete_keyword(&self, id: i64) -> anyhow::Result<()> {
        let response = self
            .with_admin_token(
                self.http
                    .delete(self.url(&format!("/admin/llm-gateway/moderation/keywords/{id}"))),
            )
            .send()
            .await
            .context("delete moderation keyword")?;
        ensure_success(response).await
    }

    /// Import raw allowlist content (`txt` or `json`) through the admin API.
    pub async fn import_allowlist_keywords(
        &self,
        content: &str,
        format: &str,
        note: Option<&str>,
    ) -> anyhow::Result<Value> {
        self.send_json(
            self.with_admin_token(
                self.http
                    .post(self.url("/admin/llm-gateway/moderation/allowlist")),
            )
            .json(&AddAllowlistKeywordsRequest {
                content,
                format,
                note,
            }),
        )
        .await
        .context("send moderation allowlist import request")
    }

    /// List moderation allowlist phrases (paginated + searchable).
    pub async fn list_allowlist_keywords(
        &self,
        limit: usize,
        offset: usize,
        search: &str,
    ) -> anyhow::Result<Value> {
        self.send_json(
            self.with_admin_token(
                self.http
                    .get(self.url("/admin/llm-gateway/moderation/allowlist")),
            )
            .query(&[
                ("limit", limit.to_string()),
                ("offset", offset.to_string()),
                ("q", search.to_string()),
            ]),
        )
        .await
        .context("list moderation allowlist keywords")
    }

    /// Delete a moderation allowlist phrase by id.
    pub async fn delete_allowlist_keyword(&self, id: i64) -> anyhow::Result<()> {
        let response = self
            .with_admin_token(
                self.http
                    .delete(self.url(&format!("/admin/llm-gateway/moderation/allowlist/{id}"))),
            )
            .send()
            .await
            .context("delete moderation allowlist keyword")?;
        ensure_success(response).await
    }

    /// List moderation categories; returns the admin response verbatim.
    pub async fn list_categories(&self) -> anyhow::Result<Value> {
        self.send_json(
            self.with_admin_token(
                self.http
                    .get(self.url("/admin/llm-gateway/moderation/categories")),
            ),
        )
        .await
        .context("list moderation categories")
    }

    /// Add moderation categories from a `{ "categories": [...] }` payload.
    pub async fn add_categories(&self, body: &Value) -> anyhow::Result<Value> {
        self.send_json(
            self.with_admin_token(
                self.http
                    .post(self.url("/admin/llm-gateway/moderation/categories")),
            )
            .json(body),
        )
        .await
        .context("add moderation categories")
    }

    /// Delete a moderation category by code.
    pub async fn delete_category(&self, code: &str) -> anyhow::Result<()> {
        let response = self
            .with_admin_token(
                self.http
                    .delete(self.url(&format!("/admin/llm-gateway/moderation/categories/{code}"))),
            )
            .send()
            .await
            .context("delete moderation category")?;
        ensure_success(response).await
    }

    async fn send_json(&self, builder: reqwest::RequestBuilder) -> anyhow::Result<Value> {
        let response = builder.send().await.context("send admin request")?;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(AdminHttpError::new(status, body).into());
        }
        if body.trim().is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_str(&body).context("parse admin JSON response")
    }

    fn with_admin_token(&self, builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.token {
            Some(token) => builder.header("x-admin-token", token),
            None => builder,
        }
    }
}

fn json_usize(value: &Value, key: &str) -> usize {
    value.get(key).and_then(Value::as_u64).unwrap_or(0) as usize
}

async fn ensure_success(response: reqwest::Response) -> anyhow::Result<()> {
    let status = response.status();
    if status == StatusCode::NO_CONTENT || status.is_success() {
        return Ok(());
    }
    let body = response.text().await.unwrap_or_default();
    Err(AdminHttpError::new(status, body).into())
}
