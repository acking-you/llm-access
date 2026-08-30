//! Cursor ACP session map and runtime knobs.

use anyhow::Context;
use llm_access_core::store::{
    CursorAcpParkedCallSummary, CursorAcpRuntimeConfig, CursorAcpSessionRecord,
    CursorAcpSessionState,
};

use super::PostgresControlRepository;

impl PostgresControlRepository {
    /// Load the single-row Cursor ACP runtime config, or defaults if absent.
    pub async fn load_cursor_acp_runtime(&self) -> anyhow::Result<CursorAcpRuntimeConfig> {
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_opt(
                "SELECT
                    prompt_max_concurrency,
                    rpm,
                    live_session_max,
                    mapped_session_max,
                    session_ttl_seconds,
                    parked_call_timeout_ms,
                    rpc_timeout_ms,
                    hung_prompt_timeout_ms,
                    child_restart_hang_threshold
                 FROM llm_cursor_acp_runtime
                 WHERE id = 1",
                &[],
            )
            .await
            .context("load cursor ACP runtime config")?;
        let Some(row) = row else {
            return Ok(CursorAcpRuntimeConfig::default().clamped());
        };
        Ok(CursorAcpRuntimeConfig {
            prompt_max_concurrency: row.get::<_, i64>("prompt_max_concurrency") as u64,
            rpm: row.get::<_, i64>("rpm") as u64,
            live_session_max: row.get::<_, i64>("live_session_max") as u64,
            mapped_session_max: row.get::<_, i64>("mapped_session_max") as u64,
            session_ttl_seconds: row.get::<_, i64>("session_ttl_seconds") as u64,
            parked_call_timeout_ms: row.get::<_, i64>("parked_call_timeout_ms") as u64,
            rpc_timeout_ms: row.get::<_, i64>("rpc_timeout_ms") as u64,
            hung_prompt_timeout_ms: row.get::<_, i64>("hung_prompt_timeout_ms") as u64,
            child_restart_hang_threshold: row.get::<_, i64>("child_restart_hang_threshold") as u64,
        }
        .clamped())
    }

    /// Fetch one mapped Claude Code → ACP session row.
    pub async fn get_cursor_acp_session(
        &self,
        cc_session_id: &str,
    ) -> anyhow::Result<Option<CursorAcpSessionRecord>> {
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_opt(
                "SELECT
                    cc_session_id,
                    acp_session_id,
                    auth_fingerprint,
                    model,
                    state,
                    parked_count,
                    created_at_ms,
                    last_active_at_ms,
                    parked_summary_json::text AS parked_summary_json
                 FROM llm_cursor_acp_sessions
                 WHERE cc_session_id = $1",
                &[&cc_session_id],
            )
            .await
            .context("load cursor ACP session")?;
        row.map(decode_session_row).transpose()
    }

    /// Insert or replace a mapped Cursor ACP session.
    pub async fn upsert_cursor_acp_session(
        &self,
        record: &CursorAcpSessionRecord,
    ) -> anyhow::Result<()> {
        self.ensure_connection_alive()?;
        let parked_json = serde_json::to_value(&record.parked_summary)
            .context("encode cursor ACP parked summary")?;
        let parked_json_text = parked_json.to_string();
        self.client
            .execute(
                "INSERT INTO llm_cursor_acp_sessions (
                    cc_session_id,
                    acp_session_id,
                    auth_fingerprint,
                    model,
                    state,
                    parked_count,
                    created_at_ms,
                    last_active_at_ms,
                    parked_summary_json
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb)
                 ON CONFLICT (cc_session_id) DO UPDATE SET
                    acp_session_id = EXCLUDED.acp_session_id,
                    auth_fingerprint = EXCLUDED.auth_fingerprint,
                    model = EXCLUDED.model,
                    state = EXCLUDED.state,
                    parked_count = EXCLUDED.parked_count,
                    last_active_at_ms = EXCLUDED.last_active_at_ms,
                    parked_summary_json = EXCLUDED.parked_summary_json",
                &[
                    &record.cc_session_id,
                    &record.acp_session_id,
                    &record.auth_fingerprint,
                    &record.model,
                    &record.state.as_storage_str(),
                    &record.parked_count,
                    &record.created_at_ms,
                    &record.last_active_at_ms,
                    &parked_json_text,
                ],
            )
            .await
            .context("upsert cursor ACP session")?;
        Ok(())
    }

    /// Mark every mapped ACP session stale after a child restart.
    pub async fn mark_cursor_acp_sessions_stale(&self) -> anyhow::Result<u64> {
        self.ensure_connection_alive()?;
        self.client
            .execute(
                "UPDATE llm_cursor_acp_sessions SET state = 'stale', parked_count = 0,
                    parked_summary_json = '[]'::jsonb
                 WHERE state <> 'stale'",
                &[],
            )
            .await
            .context("mark cursor ACP sessions stale")
    }

    /// Count mapped (non-stale) sessions.
    pub async fn count_cursor_acp_sessions(&self) -> anyhow::Result<i64> {
        self.ensure_connection_alive()?;
        let row = self
            .client
            .query_one(
                "SELECT COUNT(*)::bigint AS n FROM llm_cursor_acp_sessions WHERE state <> 'stale'",
                &[],
            )
            .await
            .context("count cursor ACP sessions")?;
        Ok(row.get("n"))
    }

    /// Delete idle/stale mapped sessions older than `min_last_active_ms`.
    pub async fn evict_idle_cursor_acp_sessions(
        &self,
        min_last_active_ms: i64,
    ) -> anyhow::Result<u64> {
        self.ensure_connection_alive()?;
        self.client
            .execute(
                "DELETE FROM llm_cursor_acp_sessions
                 WHERE state IN ('idle', 'stale')
                   AND last_active_at_ms < $1",
                &[&min_last_active_ms],
            )
            .await
            .context("evict idle cursor ACP sessions")
    }
}

fn decode_session_row(row: super::PgRow) -> anyhow::Result<CursorAcpSessionRecord> {
    let state_raw: String = row.get("state");
    let state = CursorAcpSessionState::from_storage_str(&state_raw)
        .ok_or_else(|| anyhow::anyhow!("unknown cursor ACP session state `{state_raw}`"))?;
    let parked_raw: String = row.get("parked_summary_json");
    let parked_summary: Vec<CursorAcpParkedCallSummary> =
        serde_json::from_str(&parked_raw).unwrap_or_default();
    Ok(CursorAcpSessionRecord {
        cc_session_id: row.get("cc_session_id"),
        acp_session_id: row.get("acp_session_id"),
        auth_fingerprint: row.get("auth_fingerprint"),
        model: row.get("model"),
        state,
        parked_count: row.get("parked_count"),
        created_at_ms: row.get("created_at_ms"),
        last_active_at_ms: row.get("last_active_at_ms"),
        parked_summary,
    })
}
