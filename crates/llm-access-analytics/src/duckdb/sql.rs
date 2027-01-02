//! DuckDB SQL builders: insert/compact/select-expr/filter SQL for the
//! usage-event fact and detail tables.

use std::collections::HashSet;

use anyhow::Context;
use duckdb::OptionalExt;

use super::{
    util::duckdb_string_literal, DuckDbUsageConnectionConfig,
    DUCKDB_COMPACT_MAX_TEMP_DIRECTORY_SIZE,
};

#[cfg(feature = "duckdb-runtime")]
pub fn insert_usage_event_detail_sql() -> &'static str {
    "INSERT INTO usage_event_details (
        event_id, request_headers_json, routing_diagnostics_json,
        last_message_content, client_request_body_json,
        upstream_request_body_json, full_request_json, error_message,
        error_body, response_body
     ) SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10
     WHERE NOT EXISTS (SELECT 1 FROM usage_event_details WHERE event_id = ?1)"
}
#[cfg(feature = "duckdb-runtime")]
pub fn duckdb_compact_connection_sql(
    connection_config: DuckDbUsageConnectionConfig,
    temp_dir: &str,
) -> String {
    format!(
        "
        SET memory_limit={};
        SET threads=1;
        SET preserve_insertion_order=false;
        SET TimeZone='UTC';
        SET temp_directory={};
        SET max_temp_directory_size={};
        ",
        duckdb_string_literal(&format!("{}MB", connection_config.memory_limit_mib.max(1))),
        duckdb_string_literal(temp_dir),
        duckdb_string_literal(DUCKDB_COMPACT_MAX_TEMP_DIRECTORY_SIZE),
    )
}
#[cfg(feature = "duckdb-runtime")]
pub fn compact_copy_usage_events_sql(columns: &HashSet<String>) -> String {
    let select = vec![
        compact_source_required_expr("source_seq"),
        compact_source_required_expr("source_event_id"),
        compact_source_required_expr("event_id"),
        compact_source_required_expr("created_at_ms"),
        compact_source_required_expr("created_at"),
        compact_source_required_expr("created_date"),
        compact_source_required_expr("created_hour"),
        compact_source_required_expr("provider_type"),
        compact_source_required_expr("protocol_family"),
        compact_source_required_expr("key_id"),
        compact_source_required_expr("key_name"),
        compact_source_required_expr("key_status_at_event"),
        compact_source_column_expr(columns, "account_name", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "account_group_id_at_event", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "route_strategy_at_event", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "request_method", "'POST'"),
        compact_source_column_expr(columns, "request_url", "''"),
        compact_source_required_expr("endpoint"),
        compact_source_column_expr(columns, "model", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "mapped_model", "CAST(NULL AS VARCHAR)"),
        compact_source_required_expr("status_code"),
        compact_source_column_expr(columns, "latency_ms", "CAST(NULL AS INTEGER)"),
        compact_source_column_expr(columns, "routing_wait_ms", "CAST(NULL AS INTEGER)"),
        compact_source_column_expr(columns, "upstream_headers_ms", "CAST(NULL AS INTEGER)"),
        compact_source_column_expr(columns, "post_headers_body_ms", "CAST(NULL AS INTEGER)"),
        compact_source_column_expr(columns, "request_body_read_ms", "CAST(NULL AS INTEGER)"),
        compact_source_column_expr(columns, "request_json_parse_ms", "CAST(NULL AS INTEGER)"),
        compact_source_column_expr(columns, "pre_handler_ms", "CAST(NULL AS INTEGER)"),
        compact_source_column_expr(columns, "first_sse_write_ms", "CAST(NULL AS INTEGER)"),
        compact_source_column_expr(columns, "stream_finish_ms", "CAST(NULL AS INTEGER)"),
        compact_source_column_expr(columns, "stream_completed_cleanly", "CAST(NULL AS BOOLEAN)"),
        compact_source_column_expr(columns, "downstream_disconnect", "CAST(NULL AS BOOLEAN)"),
        compact_source_column_expr(columns, "final_event_type", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "bytes_streamed", "CAST(NULL AS BIGINT)"),
        compact_source_column_expr(columns, "request_body_bytes", "CAST(NULL AS BIGINT)"),
        compact_source_column_expr(columns, "quota_failover_count", "CAST(0 AS BIGINT)"),
        compact_source_column_expr(columns, "same_account_retry_count", "CAST(0 AS BIGINT)"),
        compact_source_column_expr(columns, "same_account_retry_delay_ms", "CAST(0 AS BIGINT)"),
        compact_source_column_expr(columns, "same_account_retry_reasons_json", "'[]'"),
        compact_source_required_expr("input_uncached_tokens"),
        compact_source_required_expr("input_cached_tokens"),
        compact_source_required_expr("output_tokens"),
        compact_source_required_expr("billable_tokens"),
        compact_source_expr(
            columns,
            "credit_usage",
            "CAST(e.credit_usage AS VARCHAR)",
            "CAST(NULL AS VARCHAR)",
        ),
        compact_source_column_expr(columns, "usage_missing", "false"),
        compact_source_column_expr(columns, "credit_usage_missing", "true"),
        compact_source_column_expr(columns, "client_ip", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "ip_region", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "request_headers_json", "'{}'"),
        compact_source_column_expr(columns, "routing_diagnostics_json", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "last_message_content", "CAST(NULL AS VARCHAR)"),
        compact_detail_object_payload_present_expr(columns),
        compact_source_column_expr(columns, "detail_object_path", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "detail_object_offset", "CAST(NULL AS BIGINT)"),
        compact_source_column_expr(columns, "detail_object_length", "CAST(NULL AS BIGINT)"),
        compact_source_column_expr(columns, "detail_object_sha256", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "proxy_source_at_event", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "proxy_config_id_at_event", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "proxy_config_name_at_event", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "proxy_url_at_event", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "error_class", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "session_blocked", "false"),
        compact_source_column_expr(columns, "error_message", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "response_image_count", "CAST(NULL AS BIGINT)"),
        compact_source_column_expr(columns, "upstream_request_method", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns, "upstream_request_url", "CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(
            columns,
            "upstream_request_headers_json",
            "CAST(NULL AS VARCHAR)",
        ),
        compact_source_column_expr(columns, "route_resolve_ms", "CAST(NULL AS INTEGER)"),
        compact_source_column_expr(columns, "route_snapshot_ms", "CAST(NULL AS INTEGER)"),
        compact_source_column_expr(columns, "route_account_views_ms", "CAST(NULL AS INTEGER)"),
        compact_source_column_expr(columns, "rpm_normalize_ms", "CAST(NULL AS INTEGER)"),
        compact_source_column_expr(columns,"harness_id","CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns,"harness_signature","CAST(NULL AS VARCHAR)"),
        compact_source_column_expr(columns,"harness_tool_count","CAST(NULL AS BIGINT)"),
    ]
    .join(",\n        ");

    format!(
        "INSERT INTO usage_events (
        source_seq, source_event_id, event_id, created_at_ms, created_at,
        created_date, created_hour, provider_type, protocol_family, key_id,
        key_name, key_status_at_event, account_name, account_group_id_at_event,
        route_strategy_at_event, request_method, request_url, endpoint, model,
        mapped_model, status_code, latency_ms, routing_wait_ms,
        upstream_headers_ms, post_headers_body_ms, request_body_read_ms,
        request_json_parse_ms, pre_handler_ms, first_sse_write_ms,
        stream_finish_ms, stream_completed_cleanly, downstream_disconnect,
        final_event_type, bytes_streamed, request_body_bytes,
        quota_failover_count, same_account_retry_count,
        same_account_retry_delay_ms, same_account_retry_reasons_json,
        input_uncached_tokens, input_cached_tokens, output_tokens,
        billable_tokens, credit_usage, usage_missing, credit_usage_missing,
        client_ip, ip_region, request_headers_json, routing_diagnostics_json,
        last_message_content, detail_object_payload_present, detail_object_path,
        detail_object_offset, detail_object_length, detail_object_sha256,
        proxy_source_at_event, proxy_config_id_at_event, proxy_config_name_at_event,
        proxy_url_at_event, error_class, session_blocked, error_message,
        response_image_count, upstream_request_method, upstream_request_url,
        upstream_request_headers_json, route_resolve_ms, route_snapshot_ms,
        route_account_views_ms, rpm_normalize_ms,
        harness_id, harness_signature, harness_tool_count
    )
    SELECT
        {select}
    FROM pending_segment.usage_events e;"
    )
}
#[cfg(feature = "duckdb-runtime")]
fn compact_detail_object_payload_present_expr(columns: &HashSet<String>) -> String {
    if columns.contains("detail_object_payload_present") {
        return "COALESCE(e.detail_object_payload_present, false) AS detail_object_payload_present"
            .to_string();
    }
    let mut payload_checks = Vec::new();
    for column in ["client_request_body_json", "upstream_request_body_json", "full_request_json"] {
        if columns.contains(column) {
            payload_checks
                .push(format!("length(trim(COALESCE(CAST(e.{column} AS VARCHAR), ''))) > 0"));
        }
    }
    if payload_checks.is_empty() {
        "CAST(false AS BOOLEAN) AS detail_object_payload_present".to_string()
    } else {
        format!("({}) AS detail_object_payload_present", payload_checks.join(" OR "))
    }
}
#[cfg(feature = "duckdb-runtime")]
fn compact_source_required_expr(column: &'static str) -> String {
    format!("e.{column} AS {column}")
}
#[cfg(feature = "duckdb-runtime")]
fn compact_source_column_expr(
    columns: &HashSet<String>,
    column: &'static str,
    missing_sql: &'static str,
) -> String {
    compact_source_expr(columns, column, &format!("e.{column}"), missing_sql)
}
#[cfg(feature = "duckdb-runtime")]
fn compact_source_expr(
    columns: &HashSet<String>,
    column: &'static str,
    present_sql: &str,
    missing_sql: &'static str,
) -> String {
    let sql = if columns.contains(column) { present_sql } else { missing_sql };
    format!("{sql} AS {column}")
}
#[cfg(feature = "duckdb-runtime")]
pub fn usage_event_filter_column_sql(
    columns: &HashSet<String>,
    table_alias: &str,
    column: &'static str,
    missing_sql: &'static str,
) -> String {
    if columns.contains(column) {
        format!("{table_alias}.{column}")
    } else {
        missing_sql.to_string()
    }
}
#[cfg(feature = "duckdb-runtime")]
pub(super) fn harness_predicate(columns: &HashSet<String>, table_alias: &str) -> String {
    let id =
        usage_event_filter_column_sql(columns, table_alias, "harness_id", "CAST(NULL AS VARCHAR)");
    let signature = usage_event_filter_column_sql(
        columns,
        table_alias,
        "harness_signature",
        "CAST(NULL AS VARCHAR)",
    );
    format!(
        "(?10 IS NULL OR COALESCE({id},'legacy') = ?10)
      AND (?11 IS NULL OR {signature} = ?11)"
    )
}

fn usage_event_filter_where_sql(columns: &HashSet<String>, table_alias: &str) -> String {
    let harness = harness_predicate(columns, table_alias);
    let model_sql =
        usage_event_filter_column_sql(columns, table_alias, "model", "CAST(NULL AS VARCHAR)");
    let account_name_sql = usage_event_filter_column_sql(
        columns,
        table_alias,
        "account_name",
        "CAST(NULL AS VARCHAR)",
    );
    let endpoint_sql =
        usage_event_filter_column_sql(columns, table_alias, "endpoint", "CAST(NULL AS VARCHAR)");
    let status_code_sql =
        usage_event_filter_column_sql(columns, table_alias, "status_code", "CAST(NULL AS INTEGER)");
    format!(
        "WHERE (?1 IS NULL OR {table_alias}.key_id = ?1)
      AND (?2 IS NULL OR {table_alias}.provider_type = ?2)
      AND (?3 IS NULL OR {table_alias}.created_at_ms >= ?3)
      AND (?4 IS NULL OR {table_alias}.created_at_ms < ?4)
      AND (?5 IS NULL OR {model_sql} = ?5)
      AND (?6 IS NULL OR {account_name_sql} = ?6)
      AND (?7 IS NULL OR {endpoint_sql} = ?7)
      AND (?8 IS NULL OR {status_code_sql} = ?8)
      AND (?9 IS NULL
           OR (?9 = 'ok' AND {status_code_sql} = 200)
           OR (?9 = 'non_ok' AND {status_code_sql} <> 200))
      AND {harness}"
    )
}
#[cfg(feature = "duckdb-runtime")]
fn usage_source_sql(columns: &HashSet<String>, review_routes: bool) -> String {
    let predicates = usage_event_filter_where_sql(columns, "e");
    if !review_routes {
        return format!("usage_events e {predicates}");
    }
    // Only the explicit drill-down reads diagnostic JSON. Extract the
    // allowlisted fields in one pass, after applying normal page filters.
    // Old records may contain just the session bit or a review receipt.
    let column = |name, missing| usage_event_filter_column_sql(columns, "e", name, missing);
    let diag = column("routing_diagnostics_json", "CAST(NULL AS VARCHAR)");
    let blocked = column("session_blocked", "false");
    let error = column("error_class", "CAST(NULL AS VARCHAR)");
    let clean = column("stream_completed_cleanly", "true");
    let disconnected = column("downstream_disconnect", "false");
    let status = column("status_code", "CAST(NULL AS INTEGER)");
    format!(
        r#"(SELECT e.*,
        coalesce(e.review_fields[2] = 'existing_review' OR
          (e.review_fields[9] = 'existing_ban' AND e.review_fields[10] = 'true'),false) AS review_reused,
        coalesce(e.review_fields[3] = 'true',false) AS review_sent,
        coalesce(e.review_fields[4] = 'grok_build' OR e.review_fields[8]='true',false) AS review_grok,
        coalesce(e.review_fields[2] IS NOT NULL OR e.review_fields[5]='false',false) AS review_known,
        coalesce({error} IN ('key_concurrency','grok_balance_skipped') OR {status}=429,false) AS review_limit,
        ({status} BETWEEN 200 AND 299 AND coalesce({clean},true)
          AND NOT coalesce({disconnected},false) AND coalesce({error},'')='') AS review_success
      FROM (
        SELECT e.*, CASE WHEN strlen({diag}) <= 262144 AND
             (contains({diag},'"review_fallback"') OR ({status}=403 AND
                (contains({diag},'"content_review"') OR contains({diag},'"existing_ban"'))))
           THEN json_extract_string(try_cast({diag} AS JSON),[
             '$.review_fallback.trigger', '$.review_fallback.source',
             '$.review_dispatch.started', '$.review_dispatch.receiver',
             '$.review_fallback.allowed', '$.content_review.review_action',
             '$.special_request_type', '$.review_dispatch.grok_build',
             '$.content_screening.state', '$.content_screening.review_confirmed'])
           END AS review_fields
        FROM usage_events e {predicates}
      ) e
      WHERE e.review_fields[1]='content_review'
         OR ({status}=403 AND (coalesce({blocked},false)
            OR {error}='moderation_content_blocked'
            OR (e.review_fields[6]='block' AND coalesce(e.review_fields[7],'') <> 'content_review')))
    ) e"#
    )
}

#[cfg(feature = "duckdb-runtime")]
pub fn list_usage_event_summaries_sql(
    conn: &duckdb::Connection,
    review_routes: bool,
) -> anyhow::Result<String> {
    let columns = duckdb_table_columns(conn, "usage_events")?;
    let select = usage_event_summary_select_exprs(&columns).join(",\n        ");
    let relation = usage_source_sql(&columns, review_routes);
    Ok(format!(
        "SELECT {select}
    FROM {relation}
    LIMIT ?12 OFFSET ?13"
    ))
}
#[cfg(feature = "duckdb-runtime")]
pub fn usage_event_totals_sql(
    conn: &duckdb::Connection,
    breakdown: bool,
    review_routes: bool,
) -> anyhow::Result<String> {
    let columns = duckdb_table_columns(conn, "usage_events")?;
    let relation = usage_source_sql(&columns, review_routes);
    // Reuse the totals scan. Old archives without these columns never
    // contribute to an unknown-client query. Do not read their payloads.
    let (mut extra, group, source) = if breakdown {
        let signature = usage_event_filter_column_sql(
            &columns,
            "e",
            "harness_signature",
            "CAST(NULL AS VARCHAR)",
        );
        let count = usage_event_filter_column_sql(
            &columns,
            "e",
            "harness_tool_count",
            "CAST(NULL AS BIGINT)",
        );
        // Only read the bounded inline summary for terminal local denials
        // in this filtered view. Do not open detail packs or mistake a
        // moderation 403 for a rejected catalog. Imported and older rows
        // with missing or malformed summaries keep the denial count.
        let error = usage_event_filter_column_sql(&columns, "e", "error_class", "NULL");
        let summary =
            usage_event_filter_column_sql(&columns, "e", "routing_diagnostics_json", "NULL");
        let source = format!(
            "(SELECT e.*, CASE WHEN e.status_code = 403 AND {error} = \
             'unknown_harness_with_system'
                THEN coalesce(CASE WHEN strlen({summary}) <= 16384
                    THEN json_extract_string(try_cast({summary} AS JSON), \
             '$.harness.unknown_policy.kiro_mapping')
                    END, 'unrecorded') END AS harness_denial
              FROM {relation}) e"
        );
        (
            format!(
                ", {signature} AS surface, MAX(e.created_at_ms) AS last_seen,
            arg_max(e.event_id,(e.created_at_ms,e.event_id)),
            coalesce(arg_max({count},(e.created_at_ms,e.event_id)),0),
            count(harness_denial),
            count(*) FILTER (WHERE harness_denial = 'no_equivalent'),
            count(*) FILTER (WHERE harness_denial = 'collision'),
            count(*) FILTER (WHERE harness_denial = 'schema')"
            ),
            "GROUP BY surface ORDER BY last_seen DESC, surface",
            source,
        )
    } else {
        (String::new(), "", relation)
    };
    if review_routes {
        extra.push_str(
            ", count(*) FILTER (WHERE review_reused),
            count(*) FILTER (WHERE review_sent),
            count(*) FILTER (WHERE review_sent AND review_grok),
            count(*) FILTER (WHERE review_sent AND review_success),
            count(*) FILTER (WHERE NOT review_sent AND review_known),
            count(*) FILTER (WHERE NOT review_sent AND review_known AND review_limit),
            count(*) FILTER (WHERE NOT review_sent AND NOT review_known)",
        );
    }
    // Older segments predate the credit columns; count every row in them as
    // credit-missing instead of failing the query.
    let credit_total_expr = if columns.contains("credit_usage") {
        "COALESCE(sum(COALESCE(try_cast(e.credit_usage AS DOUBLE), 0)), 0)"
    } else {
        "CAST(0 AS DOUBLE)"
    };
    let credit_missing_expr = if columns.contains("credit_usage_missing") {
        "COALESCE(sum(CASE WHEN COALESCE(e.credit_usage_missing, TRUE) THEN 1 ELSE 0 END), 0)"
    } else {
        "count(*)"
    };
    Ok(format!(
        "SELECT
            count(*) AS event_count,
            COALESCE(sum(e.input_uncached_tokens), 0) AS input_uncached_tokens,
            COALESCE(sum(e.input_cached_tokens), 0) AS input_cached_tokens,
            COALESCE(sum(e.output_tokens), 0) AS output_tokens,
            COALESCE(sum(e.billable_tokens), 0) AS billable_tokens,
            {credit_total_expr} AS credit_total,
            {credit_missing_expr} AS credit_missing_events{extra}
         FROM {source} {group}"
    ))
}
#[cfg(feature = "duckdb-runtime")]
pub fn get_usage_event_detail_sql(conn: &duckdb::Connection) -> anyhow::Result<String> {
    let columns = duckdb_table_columns(conn, "usage_events")?;
    let detail_table_exists = duckdb_relation_exists(conn, "usage_event_details");
    let detail_columns = detail_table_exists
        .then(|| duckdb_table_columns(conn, "usage_event_details"))
        .transpose()?;
    let select =
        usage_event_detail_select_exprs(&columns, detail_columns.as_ref()).join(",\n        ");
    let from_sql = if detail_table_exists {
        "FROM usage_events e
    LEFT JOIN usage_event_details d ON d.event_id = e.event_id"
    } else {
        "FROM usage_events e"
    };
    Ok(format!("SELECT {select}\n    {from_sql}\n    WHERE e.event_id = ?1"))
}
#[cfg(feature = "duckdb-runtime")]
pub fn duckdb_table_columns(
    conn: &duckdb::Connection,
    table_name: &str,
) -> anyhow::Result<HashSet<String>> {
    let mut stmt = conn
        .prepare(&format!("PRAGMA table_info({})", duckdb_string_literal(table_name)))
        .with_context(|| format!("prepare {table_name} schema lookup"))?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(1))
        .with_context(|| format!("query {table_name} schema"))?;
    let mut columns = HashSet::new();
    for row in rows {
        columns.insert(row.with_context(|| format!("read {table_name} schema row"))?);
    }
    Ok(columns)
}
#[cfg(feature = "duckdb-runtime")]
pub fn duckdb_relation_exists(conn: &duckdb::Connection, relation_name: &str) -> bool {
    let sql = format!("SELECT 1 FROM {relation_name} LIMIT 0");
    conn.prepare(&sql)
        .and_then(|mut stmt| stmt.exists([]))
        .is_ok()
}
#[cfg(feature = "duckdb-runtime")]
pub fn duckdb_relation_has_rows(conn: &duckdb::Connection, relation_name: &str) -> bool {
    let sql = format!("SELECT 1 FROM {relation_name} LIMIT 1");
    conn.query_row(&sql, [], |_row| Ok(()))
        .optional()
        .map(|row| row.is_some())
        .unwrap_or(false)
}
#[cfg(feature = "duckdb-runtime")]
fn usage_event_summary_select_exprs(columns: &HashSet<String>) -> Vec<String> {
    let mut exprs = usage_event_base_select_exprs(columns, false, None);
    exprs.push("CAST(NULL AS VARCHAR) AS last_message_content".to_string());
    exprs.push(usage_event_column_expr(columns, "error_message", "CAST(NULL AS VARCHAR)"));
    exprs.push(usage_event_column_expr(columns, "response_image_count", "CAST(NULL AS BIGINT)"));
    exprs.push(usage_event_column_expr(columns, "route_resolve_ms", "CAST(NULL AS INTEGER)"));
    exprs.push(usage_event_column_expr(columns, "route_snapshot_ms", "CAST(NULL AS INTEGER)"));
    exprs.push(usage_event_column_expr(columns, "route_account_views_ms", "CAST(NULL AS INTEGER)"));
    exprs.push(usage_event_column_expr(columns, "rpm_normalize_ms", "CAST(NULL AS INTEGER)"));
    exprs
}
#[cfg(feature = "duckdb-runtime")]
fn usage_event_detail_select_exprs(
    columns: &HashSet<String>,
    detail_columns: Option<&HashSet<String>>,
) -> Vec<String> {
    let mut exprs = usage_event_base_select_exprs(columns, true, detail_columns);
    exprs.push(usage_event_detail_payload_expr(
        columns,
        detail_columns,
        "last_message_content",
        "CAST(NULL AS VARCHAR)",
    ));
    exprs.push(usage_event_detail_payload_expr(
        columns,
        detail_columns,
        "request_headers_json",
        "'{}'",
    ));
    exprs.push(usage_event_detail_payload_expr(
        columns,
        detail_columns,
        "client_request_body_json",
        "CAST(NULL AS VARCHAR)",
    ));
    exprs.push(usage_event_detail_payload_expr(
        columns,
        detail_columns,
        "upstream_request_body_json",
        "CAST(NULL AS VARCHAR)",
    ));
    exprs.push(usage_event_detail_payload_expr(
        columns,
        detail_columns,
        "full_request_json",
        "CAST(NULL AS VARCHAR)",
    ));
    exprs.push(usage_event_detail_payload_expr(
        columns,
        detail_columns,
        "error_message",
        "CAST(NULL AS VARCHAR)",
    ));
    exprs.push(usage_event_detail_payload_expr(
        columns,
        detail_columns,
        "error_body",
        "CAST(NULL AS VARCHAR)",
    ));
    exprs.push(usage_event_detail_payload_expr(
        columns,
        detail_columns,
        "response_body",
        "CAST(NULL AS VARCHAR)",
    ));
    exprs.push(usage_event_column_expr(columns, "detail_object_path", "CAST(NULL AS VARCHAR)"));
    exprs.push(usage_event_column_expr(columns, "detail_object_offset", "CAST(NULL AS BIGINT)"));
    exprs.push(usage_event_column_expr(columns, "detail_object_length", "CAST(NULL AS BIGINT)"));
    exprs.push(usage_event_column_expr(columns, "detail_object_sha256", "CAST(NULL AS VARCHAR)"));
    exprs.push(usage_event_column_expr(
        columns,
        "upstream_request_method",
        "CAST(NULL AS VARCHAR)",
    ));
    exprs.push(usage_event_column_expr(columns, "upstream_request_url", "CAST(NULL AS VARCHAR)"));
    exprs.push(usage_event_column_expr(
        columns,
        "upstream_request_headers_json",
        "CAST(NULL AS VARCHAR)",
    ));
    exprs.push(usage_event_column_expr(columns, "response_image_count", "CAST(NULL AS BIGINT)"));
    exprs.push(usage_event_column_expr(columns, "route_resolve_ms", "CAST(NULL AS INTEGER)"));
    exprs.push(usage_event_column_expr(columns, "route_snapshot_ms", "CAST(NULL AS INTEGER)"));
    exprs.push(usage_event_column_expr(columns, "route_account_views_ms", "CAST(NULL AS INTEGER)"));
    exprs.push(usage_event_column_expr(columns, "rpm_normalize_ms", "CAST(NULL AS INTEGER)"));
    exprs
}
#[cfg(feature = "duckdb-runtime")]
fn usage_event_base_select_exprs(
    columns: &HashSet<String>,
    include_detail_payload: bool,
    detail_columns: Option<&HashSet<String>>,
) -> Vec<String> {
    vec![
        usage_event_required_expr("event_id"),
        usage_event_required_expr("created_at_ms"),
        usage_event_required_expr("provider_type"),
        usage_event_required_expr("protocol_family"),
        usage_event_required_expr("key_id"),
        usage_event_column_expr(columns, "key_name", "e.key_id"),
        usage_event_column_expr(columns, "account_name", "CAST(NULL AS VARCHAR)"),
        usage_event_column_expr(columns, "account_group_id_at_event", "CAST(NULL AS VARCHAR)"),
        usage_event_column_expr(columns, "route_strategy_at_event", "CAST(NULL AS VARCHAR)"),
        usage_event_column_expr(columns, "request_method", "'POST'"),
        usage_event_column_expr(columns, "request_url", "''"),
        usage_event_required_expr("endpoint"),
        usage_event_column_expr(columns, "model", "CAST(NULL AS VARCHAR)"),
        usage_event_column_expr(columns, "mapped_model", "CAST(NULL AS VARCHAR)"),
        usage_event_required_expr("status_code"),
        usage_event_column_expr(columns, "request_body_bytes", "CAST(NULL AS BIGINT)"),
        usage_event_column_expr(columns, "quota_failover_count", "CAST(0 AS BIGINT)"),
        usage_event_column_expr(columns, "same_account_retry_count", "CAST(0 AS BIGINT)"),
        usage_event_column_expr(columns, "same_account_retry_delay_ms", "CAST(0 AS BIGINT)"),
        usage_event_column_expr(columns, "same_account_retry_reasons_json", "'[]'"),
        if include_detail_payload {
            usage_event_detail_payload_expr(
                columns,
                detail_columns,
                "routing_diagnostics_json",
                "CAST(NULL AS VARCHAR)",
            )
        } else {
            usage_event_column_expr(columns, "routing_diagnostics_json", "CAST(NULL AS VARCHAR)")
        },
        usage_event_required_expr("input_uncached_tokens"),
        usage_event_required_expr("input_cached_tokens"),
        usage_event_required_expr("output_tokens"),
        usage_event_required_expr("billable_tokens"),
        usage_event_expr(
            columns,
            "credit_usage",
            "CAST(credit_usage AS VARCHAR)",
            "CAST(NULL AS VARCHAR)",
        ),
        usage_event_column_expr(columns, "usage_missing", "false"),
        usage_event_column_expr(columns, "credit_usage_missing", "true"),
        usage_event_column_expr(columns, "latency_ms", "CAST(NULL AS INTEGER)"),
        usage_event_column_expr(columns, "routing_wait_ms", "CAST(NULL AS INTEGER)"),
        usage_event_column_expr(columns, "upstream_headers_ms", "CAST(NULL AS INTEGER)"),
        usage_event_column_expr(columns, "post_headers_body_ms", "CAST(NULL AS INTEGER)"),
        usage_event_column_expr(columns, "request_body_read_ms", "CAST(NULL AS INTEGER)"),
        usage_event_column_expr(columns, "request_json_parse_ms", "CAST(NULL AS INTEGER)"),
        usage_event_column_expr(columns, "pre_handler_ms", "CAST(NULL AS INTEGER)"),
        usage_event_column_expr(columns, "first_sse_write_ms", "CAST(NULL AS INTEGER)"),
        usage_event_column_expr(columns, "stream_finish_ms", "CAST(NULL AS INTEGER)"),
        usage_event_column_expr(columns, "stream_completed_cleanly", "CAST(NULL AS BOOLEAN)"),
        usage_event_column_expr(columns, "downstream_disconnect", "CAST(NULL AS BOOLEAN)"),
        usage_event_column_expr(columns, "final_event_type", "CAST(NULL AS VARCHAR)"),
        usage_event_column_expr(columns, "bytes_streamed", "CAST(NULL AS BIGINT)"),
        usage_event_column_expr(columns, "client_ip", "CAST(NULL AS VARCHAR)"),
        usage_event_column_expr(columns, "ip_region", "CAST(NULL AS VARCHAR)"),
        usage_event_column_expr(columns, "error_class", "CAST(NULL AS VARCHAR)"),
        usage_event_column_expr(columns, "session_blocked", "false"),
    ]
}
#[cfg(feature = "duckdb-runtime")]
fn usage_event_required_expr(column: &'static str) -> String {
    format!("e.{column} AS {column}")
}
#[cfg(feature = "duckdb-runtime")]
pub fn usage_event_column_expr(
    columns: &HashSet<String>,
    column: &'static str,
    missing_sql: &'static str,
) -> String {
    usage_event_expr(columns, column, &format!("e.{column}"), missing_sql)
}
#[cfg(feature = "duckdb-runtime")]
pub fn usage_event_expr(
    columns: &HashSet<String>,
    column: &'static str,
    present_sql: &str,
    missing_sql: &'static str,
) -> String {
    let sql = if columns.contains(column) { present_sql } else { missing_sql };
    format!("{sql} AS {column}")
}
#[cfg(feature = "duckdb-runtime")]
fn usage_event_detail_payload_expr(
    event_columns: &HashSet<String>,
    detail_columns: Option<&HashSet<String>>,
    column: &'static str,
    missing_sql: &'static str,
) -> String {
    let detail_has_column = detail_columns.is_some_and(|columns| columns.contains(column));
    let sql = match (detail_has_column, event_columns.contains(column)) {
        (true, true) => format!("COALESCE(d.{column}, e.{column})"),
        (true, false) => format!("d.{column}"),
        (false, true) => format!("e.{column}"),
        (false, false) => missing_sql.to_string(),
    };
    format!("{sql} AS {column}")
}
