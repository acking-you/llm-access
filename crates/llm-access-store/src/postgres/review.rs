//! Key issuance and sponsorship review transactions.

use anyhow::Context;
use llm_access_core::store::{
    native::AdminReviewQueueStore, AdminReviewQueueAction, AdminReviewQueueQuery,
    AdminSponsorRequest, AdminSponsorRequestsPage, AdminTokenRequest, AdminTokenRequestsPage,
    NewAdminKey,
};

use super::{
    decode::{decode_admin_sponsor_request_row, decode_admin_token_request_row},
    PostgresControlRepository,
};

impl AdminReviewQueueStore for PostgresControlRepository {
    async fn get_admin_token_request(
        &self,
        request_id: &str,
    ) -> anyhow::Result<Option<AdminTokenRequest>> {
        self.get_admin_token_request_row(request_id).await
    }

    async fn list_admin_token_requests(
        &self,
        query: AdminReviewQueueQuery,
    ) -> anyhow::Result<AdminTokenRequestsPage> {
        let total = self
            .count_rows(
                "SELECT COUNT(*) FROM llm_token_requests",
                "SELECT COUNT(*) FROM llm_token_requests WHERE status = $1",
                query.status.as_deref(),
            )
            .await?;
        if total == 0 || query.offset >= total {
            return Ok(AdminTokenRequestsPage {
                total,
                offset: query.offset,
                limit: query.limit,
                has_more: false,
                requests: Vec::new(),
            });
        }
        let rows = if let Some(status) = query.status.as_deref() {
            self.client
                .query(
                    "SELECT
                        request_id, requester_email, requested_quota_billable_limit,
                        request_reason, frontend_page_url, status, client_ip, ip_region,
                        admin_note, failure_reason, issued_key_id, issued_key_name,
                        created_at_ms, updated_at_ms, processed_at_ms
                     FROM llm_token_requests
                     WHERE status = $1
                     ORDER BY created_at_ms DESC, request_id DESC
                     LIMIT $2 OFFSET $3",
                    &[&status, &(query.limit as i64), &(query.offset as i64)],
                )
                .await
                .context("list admin token requests by status")?
        } else {
            self.client
                .query(
                    "SELECT
                        request_id, requester_email, requested_quota_billable_limit,
                        request_reason, frontend_page_url, status, client_ip, ip_region,
                        admin_note, failure_reason, issued_key_id, issued_key_name,
                        created_at_ms, updated_at_ms, processed_at_ms
                     FROM llm_token_requests
                     ORDER BY created_at_ms DESC, request_id DESC
                     LIMIT $1 OFFSET $2",
                    &[&(query.limit as i64), &(query.offset as i64)],
                )
                .await
                .context("list admin token requests")?
        };
        let requests = rows
            .into_iter()
            .map(decode_admin_token_request_row)
            .collect::<Vec<_>>();
        Ok(AdminTokenRequestsPage {
            total,
            offset: query.offset,
            limit: query.limit,
            has_more: query.offset.saturating_add(requests.len()) < total,
            requests,
        })
    }



    async fn get_admin_sponsor_request(
        &self,
        request_id: &str,
    ) -> anyhow::Result<Option<AdminSponsorRequest>> {
        self.get_admin_sponsor_request_row(request_id).await
    }

    async fn list_admin_sponsor_requests(
        &self,
        query: AdminReviewQueueQuery,
    ) -> anyhow::Result<AdminSponsorRequestsPage> {
        let total = self
            .count_rows(
                "SELECT COUNT(*) FROM llm_sponsor_requests",
                "SELECT COUNT(*) FROM llm_sponsor_requests WHERE status = $1",
                query.status.as_deref(),
            )
            .await?;
        if total == 0 || query.offset >= total {
            return Ok(AdminSponsorRequestsPage {
                total,
                offset: query.offset,
                limit: query.limit,
                has_more: false,
                requests: Vec::new(),
            });
        }
        let rows = if let Some(status) = query.status.as_deref() {
            self.client
                .query(
                    "SELECT
                        request_id, requester_email, sponsor_message, display_name, github_id,
                        frontend_page_url, status, client_ip, ip_region, admin_note,
                        failure_reason, payment_email_sent_at_ms, created_at_ms, updated_at_ms,
                        processed_at_ms
                     FROM llm_sponsor_requests
                     WHERE status = $1
                     ORDER BY created_at_ms DESC, request_id DESC
                     LIMIT $2 OFFSET $3",
                    &[&status, &(query.limit as i64), &(query.offset as i64)],
                )
                .await
                .context("list admin sponsor requests by status")?
        } else {
            self.client
                .query(
                    "SELECT
                        request_id, requester_email, sponsor_message, display_name, github_id,
                        frontend_page_url, status, client_ip, ip_region, admin_note,
                        failure_reason, payment_email_sent_at_ms, created_at_ms, updated_at_ms,
                        processed_at_ms
                     FROM llm_sponsor_requests
                     ORDER BY created_at_ms DESC, request_id DESC
                     LIMIT $1 OFFSET $2",
                    &[&(query.limit as i64), &(query.offset as i64)],
                )
                .await
                .context("list admin sponsor requests")?
        };
        let requests = rows
            .into_iter()
            .map(decode_admin_sponsor_request_row)
            .collect::<Vec<_>>();
        Ok(AdminSponsorRequestsPage {
            total,
            offset: query.offset,
            limit: query.limit,
            has_more: query.offset.saturating_add(requests.len()) < total,
            requests,
        })
    }

    async fn issue_admin_token_request(
        &self,
        request_id: &str,
        key: &NewAdminKey,
        action: AdminReviewQueueAction,
    ) -> anyhow::Result<Option<AdminTokenRequest>> {
        // PostgreSQL rechecks the predicate after waiting for a concurrent
        // reviewer. Only the winner can create a key or notify the applicant.
        let mut tx = self
            .client
            .pool
            .begin()
            .await
            .context("begin token issuance")?;
        let claim = sqlx_core::query::query(
            "UPDATE llm_token_requests SET status='issued', admin_note=$2, failure_reason=NULL,
             issued_key_id=$3, issued_key_name=$4, updated_at_ms=$5, processed_at_ms=$5
             WHERE request_id=$1 AND status='pending' AND issued_key_id IS NULL",
        )
        .bind(request_id)
        .bind(&action.admin_note)
        .bind(&key.id)
        .bind(&key.name)
        .bind(action.updated_at_ms)
        .execute(&mut *tx)
        .await
        .context("claim token request")?;
        if claim.rows_affected() == 0 {
            return Ok(None);
        }
        Self::insert_new_key(&mut tx, key).await?;
        tx.commit().await.context("commit token issuance")?;
        self.publish_created_key(&key.id).await?;
        self.get_admin_token_request_row(request_id).await
    }

    async fn reject_admin_token_request(
        &self,
        request_id: &str,
        action: AdminReviewQueueAction,
    ) -> anyhow::Result<Option<AdminTokenRequest>> {
        let mut tx = self
            .client
            .pool
            .begin()
            .await
            .context("begin token rejection")?;
        let claimed = sqlx_core::query_scalar::query_scalar::<_, Option<String>>(
            "UPDATE llm_token_requests SET status='rejected', admin_note=$2, failure_reason=NULL,
             updated_at_ms=$3, processed_at_ms=$3 WHERE request_id=$1 AND status='pending'
             RETURNING issued_key_id",
        )
        .bind(request_id)
        .bind(&action.admin_note)
        .bind(action.updated_at_ms)
        .fetch_optional(&mut *tx)
        .await
        .context("reject token request")?;
        let Some(partial_id) = claimed else { return Ok(None) };
        if let Some(id) = &partial_id {
            sqlx_core::query::query(
                "UPDATE llm_keys SET status=$2, updated_at_ms=$3 WHERE key_id=$1",
            )
            .bind(id)
            .bind(llm_access_core::store::KEY_STATUS_DISABLED)
            .bind(action.updated_at_ms)
            .execute(&mut *tx)
            .await
            .context("disable partially issued key")?;
        }
        tx.commit().await.context("commit token rejection")?;
        if let Some(id) = partial_id {
            if let Some(bundle) = self.load_key_bundle_by_id(&id).await? {
                self.publish_key_change(&bundle).await;
            }
        }
        self.get_admin_token_request_row(request_id).await
    }

    async fn approve_admin_sponsor_request(
        &self,
        request_id: &str,
        action: AdminReviewQueueAction,
    ) -> anyhow::Result<Option<AdminSponsorRequest>> {
        self.ensure_connection_alive()?;
        let rows_affected = self
            .client
            .execute(
                "UPDATE llm_sponsor_requests
                 SET status = 'approved',
                     admin_note = $2,
                     failure_reason = NULL,
                     updated_at_ms = $3,
                     processed_at_ms = $3
                 WHERE request_id = $1 AND status <> 'approved'",
                &[&request_id, &action.admin_note, &action.updated_at_ms],
            )
            .await
            .context("approve postgres sponsor request")?;
        if rows_affected == 0 {
            return Ok(None);
        }
        self.get_admin_sponsor_request_row(request_id).await
    }

    async fn delete_admin_sponsor_request(&self, request_id: &str) -> anyhow::Result<bool> {
        self.ensure_connection_alive()?;
        let changed = self
            .client
            .execute("DELETE FROM llm_sponsor_requests WHERE request_id = $1", &[&request_id])
            .await
            .context("delete postgres sponsor request")?;
        Ok(changed > 0)
    }
}
