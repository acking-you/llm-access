//! Usage queries, journal inspection, and usage-worker proxying.

use super::*;

pub(crate) async fn list_llm_gateway_usage_events(
    State(state): State<HttpState>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    // Live views use a separate bounded response gate. They never take the
    // archive worker's sole permit, even during a long historical query.
    let recent = &state.provider_state.recent_usage;
    if let Some(gate) = recent.gate(&uri) {
        let permit = match acquire_admin_usage_query_permit_from_gate(gate).await {
            Ok(permit) => permit,
            Err(response) => return response.into_response(),
        };
        return hold_usage_query_permit(recent.page(&uri), permit);
    }
    let _permit = match acquire_admin_usage_query_permit(&state).await {
        Ok(permit) => permit,
        Err(response) => return response.into_response(),
    };
    hold_usage_query_permit(proxy_usage_list_query(&state, &uri).await, _permit)
}

pub(crate) async fn get_llm_gateway_usage_filter_options(
    State(state): State<HttpState>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let _permit = match acquire_admin_usage_query_permit(&state).await {
        Ok(permit) => permit,
        Err(response) => return response.into_response(),
    };
    hold_usage_query_permit(proxy_usage_query(&state, &uri).await, _permit)
}

pub(crate) async fn get_llm_gateway_usage_metrics(
    State(state): State<HttpState>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let _permit = match acquire_admin_usage_query_permit(&state).await {
        Ok(permit) => permit,
        Err(response) => return response.into_response(),
    };
    hold_usage_query_permit(proxy_usage_query(&state, &uri).await, _permit)
}

pub(crate) async fn get_llm_gateway_proxy_traffic(
    State(state): State<HttpState>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let _permit = match acquire_admin_usage_query_permit(&state).await {
        Ok(permit) => permit,
        Err(response) => return response.into_response(),
    };
    hold_usage_query_permit(proxy_usage_query(&state, &uri).await, _permit)
}

pub(crate) async fn get_llm_gateway_usage_event(
    State(state): State<HttpState>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
    Path(event_id): Path<String>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let _permit = match acquire_admin_usage_query_permit(&state).await {
        Ok(permit) => permit,
        Err(response) => return response.into_response(),
    };
    let mut response = proxy_usage_query(&state, &uri).await;
    // Only an exact inspector miss may use a private terminal snapshot. Full
    // payloads, authorization failures and query errors stay authoritative.
    if response.status() == StatusCode::NOT_FOUND && uri.query() == Some("view=inspect") {
        if let Some(bytes) = state.provider_state.recent_usage.read(&event_id) {
            response = (
                [
                    (header::CONTENT_TYPE, "application/json"),
                    (header::CACHE_CONTROL, "private, no-store"),
                ],
                bytes,
            )
                .into_response();
        }
    }
    hold_usage_query_permit(response, _permit)
}

pub(crate) async fn get_usage_journal_status(
    State(state): State<HttpState>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let config = match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => return internal_error("Failed to load llm gateway config").into_response(),
    };
    let mut journal = match producer_journal_status(&state).await {
        Ok(status) => status,
        Err(err) => {
            tracing::warn!("failed to load usage journal producer status: {err:#}");
            return internal_error("Failed to load usage journal status").into_response();
        },
    };
    journal.journal_enabled = config.usage_journal_enabled;
    if journal.journal_root.is_empty() {
        journal.journal_root = state
            .usage_journal_dir
            .as_ref()
            .map(|path| path.display().to_string())
            .unwrap_or_default();
    }
    let activity = state.request_activity.snapshot(None);
    let now = now_ms();
    let files = match journal_file_lists(&state).await {
        Ok(files) => files,
        Err(err) => {
            tracing::warn!("failed to load usage journal file lists: {err:#}");
            return internal_error("Failed to load usage journal file lists").into_response();
        },
    };
    let worker = usage_worker_status(&config.usage_query_base_url, now).await;
    let partitioned = partition_usage_journal_files(&journal, &files, &worker);
    let cluster = match state.cluster_state.as_ref() {
        Some(cluster_state) => {
            let snapshot = cluster_state.snapshot().await;
            Some(AdminClusterNodeStatusView {
                node_id: snapshot.node.node_id,
                node_class: snapshot.node.node_class,
                runtime_role: snapshot.runtime_role,
                primary_node_id: snapshot
                    .primary
                    .as_ref()
                    .map(|primary| primary.node_id.clone()),
                usage_query_mode: snapshot.usage_query_mode,
                primary_worker_base_url: snapshot
                    .primary
                    .as_ref()
                    .and_then(|primary| primary.worker_base_url.clone()),
            })
        },
        None => None,
    };
    Json(AdminUsageJournalStatusResponse {
        cluster,
        journal_enabled: journal.journal_enabled,
        journal_root: journal.journal_root,
        current_rpm: activity.rpm,
        current_in_flight: activity.in_flight,
        active_file_sequence: journal.active_file_sequence,
        active_file_bytes: journal.active_file_bytes,
        sealed_file_count: journal.sealed_file_count,
        sealed_bytes: journal.sealed_bytes,
        oldest_sealed_age_ms: journal.oldest_sealed_age_ms,
        dropped_files_total: journal.dropped_files_total,
        dropped_unconsumed_files_total: journal.dropped_unconsumed_files_total,
        write_failures_total: journal.write_failures_total,
        usage_query_base_url: config.usage_query_base_url,
        producer_current_file: partitioned.producer_current_file,
        orphan_active_files: partitioned.orphan_active_files,
        current_consuming_file: partitioned.current_consuming_file,
        orphan_consuming_files: partitioned.orphan_consuming_files,
        active_files: files.active.into_iter().map(journal_file_view).collect(),
        sealed_files: files.sealed.into_iter().map(journal_file_view).collect(),
        consuming_files: files.consuming.into_iter().map(journal_file_view).collect(),
        bad_files: files.bad.into_iter().map(journal_file_view).collect(),
        worker,
        generated_at: now,
    })
    .into_response()
}

pub(crate) async fn get_usage_journal_preview(
    State(state): State<HttpState>,
    headers: HeaderMap,
    Query(query): Query<AdminUsageJournalPreviewQuery>,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let _permit = match acquire_admin_usage_query_permit(&state).await {
        Ok(permit) => permit,
        Err(response) => return response.into_response(),
    };
    let config = match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => return internal_error("Failed to load llm gateway config").into_response(),
    };
    let mut journal = match producer_journal_status(&state).await {
        Ok(status) => status,
        Err(err) => {
            tracing::warn!("failed to load usage journal producer status: {err:#}");
            return internal_error("Failed to load usage journal status").into_response();
        },
    };
    journal.journal_enabled = config.usage_journal_enabled;
    if journal.journal_root.is_empty() {
        journal.journal_root = state
            .usage_journal_dir
            .as_ref()
            .map(|path| path.display().to_string())
            .unwrap_or_default();
    }
    let files = match journal_file_lists(&state).await {
        Ok(files) => files,
        Err(err) => {
            tracing::warn!("failed to load usage journal file lists: {err:#}");
            return internal_error("Failed to load usage journal file lists").into_response();
        },
    };
    let producer_current_file = producer_current_journal_file(&journal, &files.active);
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let offset = query.offset.unwrap_or(0);
    let preview = if let Some(file) = producer_current_file.as_ref() {
        let path = file.path.clone();
        let result = tokio::task::spawn_blocking(move || {
            JournalPreviewReader::open(FsPath::new(&path))
                .and_then(|reader| reader.read_recent_events_page(limit, offset))
                .map(admin_usage_journal_preview_view)
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
        match result {
            Ok(preview) => Some(preview),
            Err(err) => {
                tracing::warn!(
                    path = %file.path,
                    "failed to preview producer usage journal file: {err:#}"
                );
                return internal_error("Failed to preview usage journal producer file")
                    .into_response();
            },
        }
    } else {
        None
    };
    let total = preview.as_ref().map(|view| view.total_events).unwrap_or(0);
    let has_more = total > offset.saturating_add(limit);
    Json(AdminUsageJournalPreviewResponse {
        journal_root: journal.journal_root,
        producer_current_file,
        preview,
        limit,
        offset,
        total,
        has_more,
        generated_at: now_ms(),
    })
    .into_response()
}


pub(crate) async fn list_admin_kiro_usage_events(
    State(state): State<HttpState>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
) -> Response {
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let _permit = match acquire_admin_usage_query_permit(&state).await {
        Ok(permit) => permit,
        Err(response) => return response.into_response(),
    };
    hold_usage_query_permit(proxy_usage_list_query(&state, &uri).await, _permit)
}

pub(crate) async fn get_admin_kiro_usage_event(
    State(state): State<HttpState>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
    Path(event_id): Path<String>,
) -> Response {
    let _ = event_id;
    if let Err(response) = ensure_admin_access(&headers) {
        return response.into_response();
    }
    let _permit = match acquire_admin_usage_query_permit(&state).await {
        Ok(permit) => permit,
        Err(response) => return response.into_response(),
    };
    hold_usage_query_permit(proxy_usage_query(&state, &uri).await, _permit)
}


fn hold_usage_query_permit(response: Response, permit: OwnedSemaphorePermit) -> Response {
    use futures_util::StreamExt;
    let (parts, body) = response.into_parts();
    let stream = futures_util::stream::unfold(
        (body.into_data_stream(), permit),
        |(mut body, permit)| async move { body.next().await.map(|chunk| (chunk, (body, permit))) },
    );
    Response::from_parts(parts, Body::from_stream(stream))
}

pub(crate) async fn acquire_admin_usage_query_permit(
    state: &HttpState,
) -> Result<OwnedSemaphorePermit, AdminHttpError> {
    acquire_admin_usage_query_permit_from_gate(&state.admin_usage_query_gate).await
}

pub(crate) async fn acquire_admin_usage_query_permit_from_gate(
    gate: &std::sync::Arc<Semaphore>,
) -> Result<OwnedSemaphorePermit, AdminHttpError> {
    tokio::time::timeout(ADMIN_USAGE_QUERY_GATE_WAIT, std::sync::Arc::clone(gate).acquire_owned())
        .await
        .map_err(|_| too_many_requests("Another admin usage query is already running"))?
        .map_err(|_| internal_error("Admin usage query gate is closed"))
}

pub(crate) async fn append_admin_anthropic_probe_usage_event(
    state: &HttpState,
    event: llm_access_core::usage::UsageEvent,
) {
    #[cfg(feature = "duckdb-runtime")]
    {
        if let Some(sink) = &state.usage_journal_sink {
            if let Err(err) = sink.append_usage_event(&event).await {
                tracing::warn!(
                    event_id = %event.event_id,
                    error = %err,
                    "failed to write admin Anthropic upstream test usage event"
                );
            }
            return;
        }
        tracing::warn!(
            event_id = %event.event_id,
            "usage journal sink is not configured; admin Anthropic upstream test usage event was not recorded"
        );
    }
    #[cfg(not(feature = "duckdb-runtime"))]
    {
        let _ = (state, event);
    }
}

pub(crate) async fn producer_journal_status(
    state: &HttpState,
) -> anyhow::Result<JournalStatusSnapshot> {
    #[cfg(feature = "duckdb-runtime")]
    if let Some(sink) = &state.usage_journal_sink {
        let sink = std::sync::Arc::clone(sink);
        return tokio::task::spawn_blocking(move || sink.status_snapshot()).await?;
    }
    let root = state.usage_journal_dir.clone();
    tokio::task::spawn_blocking(move || inspect_journal_dir(root.as_deref())).await?
}

pub(crate) async fn journal_file_lists(
    state: &HttpState,
) -> anyhow::Result<JournalFileListsSnapshot> {
    let Some(root) = state.usage_journal_dir.clone() else {
        return Ok(JournalFileListsSnapshot::default());
    };
    tokio::task::spawn_blocking(move || collect_journal_file_lists(&root)).await?
}

pub(crate) fn inspect_journal_dir(root: Option<&FsPath>) -> anyhow::Result<JournalStatusSnapshot> {
    let Some(root) = root else {
        return Ok(JournalStatusSnapshot::default());
    };
    let active = active_journal_stats(&root.join("active"))?;
    let sealed = sealed_journal_stats(&root.join("sealed"))?;
    Ok(JournalStatusSnapshot {
        journal_enabled: true,
        journal_root: root.display().to_string(),
        active_file_sequence: active.file_sequence,
        active_file_bytes: active.bytes,
        sealed_file_count: sealed.file_count,
        sealed_bytes: sealed.bytes,
        oldest_sealed_age_ms: sealed.oldest_age_ms,
        dropped_files_total: 0,
        dropped_unconsumed_files_total: 0,
        write_failures_total: 0,
    })
}

#[derive(Default)]
pub(crate) struct ActiveJournalStats {
    file_sequence: Option<u64>,
    bytes: u64,
}

#[derive(Default)]
pub(crate) struct JournalDirStats {
    file_count: u64,
    bytes: u64,
    oldest_age_ms: Option<i64>,
}

pub(crate) fn active_journal_stats(dir: &FsPath) -> anyhow::Result<ActiveJournalStats> {
    if !dir.exists() {
        return Ok(ActiveJournalStats::default());
    }
    let mut stats = ActiveJournalStats::default();
    for entry in fs::read_dir(dir)
        .with_context(|| format!("failed to read active journal dir `{}`", dir.display()))?
    {
        let entry = entry?;
        let metadata = entry.metadata()?;
        if !metadata.is_file() {
            continue;
        }
        let Some(sequence) = journal_file_sequence(&entry.path()) else {
            continue;
        };
        if stats
            .file_sequence
            .is_none_or(|current| sequence >= current)
        {
            stats.file_sequence = Some(sequence);
            stats.bytes = metadata.len();
        }
    }
    Ok(stats)
}

pub(crate) fn sealed_journal_stats(dir: &FsPath) -> anyhow::Result<JournalDirStats> {
    if !dir.exists() {
        return Ok(JournalDirStats::default());
    }
    let mut stats = JournalDirStats::default();
    for entry in fs::read_dir(dir)
        .with_context(|| format!("failed to read sealed journal dir `{}`", dir.display()))?
    {
        let entry = entry?;
        let metadata = entry.metadata()?;
        if !metadata.is_file() {
            continue;
        }
        stats.file_count = stats.file_count.saturating_add(1);
        stats.bytes = stats.bytes.saturating_add(metadata.len());
        if let Some(age_ms) = file_age_ms(&metadata) {
            stats.oldest_age_ms = Some(
                stats
                    .oldest_age_ms
                    .map_or(age_ms, |current| current.max(age_ms)),
            );
        }
    }
    Ok(stats)
}

pub(crate) fn journal_file_sequence(path: &FsPath) -> Option<u64> {
    let file_name = path.file_name()?.to_string_lossy();
    let suffix = file_name.strip_prefix("usage-")?;
    let digits = suffix
        .chars()
        .take_while(|ch| ch.is_ascii_digit())
        .collect::<String>();
    digits.parse().ok()
}

pub(crate) fn journal_file_view(file: JournalFileSnapshot) -> AdminUsageJournalFileView {
    AdminUsageJournalFileView {
        file_name: file.file_name,
        path: file.path,
        sequence: file.sequence,
        bytes: file.bytes,
        age_ms: file.age_ms,
    }
}

pub(crate) fn admin_usage_journal_preview_view(
    report: JournalPreviewReport,
) -> AdminUsageJournalPreviewFileView {
    AdminUsageJournalPreviewFileView {
        path: report.path.display().to_string(),
        file_sequence: report.file_sequence,
        bytes_scanned: report.bytes_scanned,
        complete_blocks: report.complete_blocks,
        truncated_tail: report.truncated_tail,
        total_events: report.total_events,
        events: report
            .events
            .into_iter()
            .map(|event| AdminUsageJournalPreviewEventView {
                event_id: event.event_id,
                created_at_ms: event.created_at_ms,
                provider_type: event.provider_type,
                protocol_family: event.protocol_family,
                key_id: event.key_id,
                key_name: event.key_name,
                account_name: event.account_name,
                request_method: event.request_method,
                endpoint: event.endpoint,
                model: event.model,
                mapped_model: event.mapped_model,
                status_code: event.status_code,
                input_uncached_tokens: event.input_uncached_tokens,
                input_cached_tokens: event.input_cached_tokens,
                output_tokens: event.output_tokens,
                billable_tokens: event.billable_tokens,
                usage_missing: event.usage_missing,
                credit_usage_missing: event.credit_usage_missing,
                last_message_content: event.last_message_content,
                final_event_type: event.stream.final_event_type,
                stream_completed_cleanly: event.stream.stream_completed_cleanly,
                downstream_disconnect: event.stream.downstream_disconnect,
                bytes_streamed: event.stream.bytes_streamed,
                latency_ms: event.timing.latency_ms,
                first_sse_write_ms: event.timing.first_sse_write_ms,
            })
            .collect(),
    }
}

pub(crate) fn partition_usage_journal_files(
    journal: &JournalStatusSnapshot,
    files: &JournalFileListsSnapshot,
    worker: &AdminUsageWorkerProgressView,
) -> PartitionedUsageJournalFiles {
    let producer_current_file = producer_current_journal_file(journal, &files.active);
    let orphan_active_files = files
        .active
        .iter()
        .filter(|file| file.sequence != journal.active_file_sequence)
        .cloned()
        .map(journal_file_view)
        .collect();
    let current_consuming_file = worker_current_journal_file(worker, &files.consuming);
    let orphan_consuming_files = files
        .consuming
        .iter()
        .filter(|file| {
            !matches_worker_current_file(
                file,
                worker.current_file_sequence,
                worker.current_file_path.as_deref(),
            )
        })
        .cloned()
        .map(journal_file_view)
        .collect();
    PartitionedUsageJournalFiles {
        producer_current_file,
        orphan_active_files,
        current_consuming_file,
        orphan_consuming_files,
    }
}

pub(crate) fn producer_current_journal_file(
    journal: &JournalStatusSnapshot,
    active_files: &[JournalFileSnapshot],
) -> Option<AdminUsageJournalFileView> {
    let sequence = journal.active_file_sequence?;
    if let Some(file) = active_files
        .iter()
        .find(|file| file.sequence == Some(sequence))
    {
        return Some(journal_file_view(file.clone()));
    }
    Some(AdminUsageJournalFileView {
        file_name: format!("usage-{sequence:012}.open"),
        path: FsPath::new(&journal.journal_root)
            .join("active")
            .join(format!("usage-{sequence:012}.open"))
            .display()
            .to_string(),
        sequence: Some(sequence),
        bytes: journal.active_file_bytes,
        age_ms: None,
    })
}

pub(crate) fn worker_current_journal_file(
    worker: &AdminUsageWorkerProgressView,
    consuming_files: &[JournalFileSnapshot],
) -> Option<AdminUsageJournalFileView> {
    let matched = consuming_files
        .iter()
        .find(|file| {
            matches_worker_current_file(
                file,
                worker.current_file_sequence,
                worker.current_file_path.as_deref(),
            )
        })
        .cloned();
    match matched {
        Some(file) => Some(journal_file_view(file)),
        None if worker.current_file_sequence.is_some() || worker.current_file_path.is_some() => {
            let sequence = worker.current_file_sequence;
            let file_name = worker
                .current_file_path
                .as_deref()
                .and_then(|path| FsPath::new(path).file_name())
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_else(|| {
                    sequence
                        .map(|seq| format!("usage-{seq:012}.journal"))
                        .unwrap_or_else(|| "current-consuming-file".to_string())
                });
            Some(AdminUsageJournalFileView {
                file_name,
                path: worker.current_file_path.clone().unwrap_or_default(),
                sequence,
                bytes: worker.total_compressed_bytes,
                age_ms: None,
            })
        },
        None => None,
    }
}

pub(crate) fn matches_worker_current_file(
    file: &JournalFileSnapshot,
    current_sequence: Option<u64>,
    current_path: Option<&str>,
) -> bool {
    file.sequence == current_sequence || current_path.is_some_and(|path| file.path == path)
}

pub(crate) fn file_age_ms(metadata: &fs::Metadata) -> Option<i64> {
    let modified = metadata.modified().ok()?;
    let modified_ms = modified
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_millis()
        .min(i64::MAX as u128) as i64;
    Some(now_ms().saturating_sub(modified_ms))
}

pub(crate) async fn usage_worker_status(base_url: &str, now: i64) -> AdminUsageWorkerProgressView {
    let url = format!("{}/admin/llm-access/usage-worker/status", base_url.trim_end_matches('/'));
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
    {
        Ok(client) => client,
        Err(err) => return unreachable_worker_view(now, err.to_string()),
    };
    let response = match client.get(&url).send().await {
        Ok(response) => response,
        Err(err) => return unreachable_worker_view(now, err.to_string()),
    };
    if !response.status().is_success() {
        return unreachable_worker_view(now, format!("worker returned {}", response.status()));
    }
    match response.json::<WorkerStatusSnapshot>().await {
        Ok(status) => worker_progress_view(status.progress, status.process_memory, now),
        Err(err) => unreachable_worker_view(now, err.to_string()),
    }
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct WorkerStatusSnapshot {
    #[serde(flatten)]
    progress: WorkerProgressSnapshot,
    #[serde(default)]
    process_memory: ProcessMemoryStats,
}

pub(crate) fn worker_progress_view(
    progress: WorkerProgressSnapshot,
    process_memory: ProcessMemoryStats,
    now: i64,
) -> AdminUsageWorkerProgressView {
    AdminUsageWorkerProgressView {
        state: progress.state,
        current_file_path: progress.current_file_path,
        current_file_sequence: progress.current_file_sequence,
        processed_blocks: progress.processed_blocks,
        total_blocks: progress.total_blocks,
        processed_events: progress.processed_events,
        total_events: progress.total_events,
        processed_compressed_bytes: progress.processed_compressed_bytes,
        total_compressed_bytes: progress.total_compressed_bytes,
        progress_percent: progress.progress_percent,
        import_rate_events_per_second: progress.import_rate_events_per_second,
        heartbeat_age_ms: progress
            .heartbeat_at_ms
            .map(|heartbeat| now.saturating_sub(heartbeat)),
        last_successful_file_sequence: progress.last_successful_file_sequence,
        last_successful_import_at_ms: progress.last_successful_import_at_ms,
        last_error: progress.last_error,
        last_error_at_ms: progress.last_error_at_ms,
        process_memory,
    }
}

pub(crate) fn unreachable_worker_view(now: i64, error: String) -> AdminUsageWorkerProgressView {
    worker_progress_view(
        WorkerProgressSnapshot {
            state: "unreachable".to_string(),
            last_error: Some(error),
            last_error_at_ms: Some(now),
            ..WorkerProgressSnapshot::default()
        },
        ProcessMemoryStats::default(),
        now,
    )
}

pub(crate) async fn proxy_usage_list_query(state: &HttpState, uri: &Uri) -> Response {
    let activity_key_id = usage_activity_key_id_from_uri(uri);
    let activity = state.request_activity.snapshot(activity_key_id.as_deref());
    proxy_usage_query_with_activity(state, uri, Some(activity)).await
}

pub(crate) async fn proxy_usage_query(state: &HttpState, uri: &Uri) -> Response {
    proxy_usage_query_with_activity(state, uri, None).await
}

pub(crate) async fn proxy_usage_query_with_activity(
    state: &HttpState,
    uri: &Uri,
    activity: Option<RequestActivitySnapshot>,
) -> Response {
    let config = match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => return internal_error("Failed to load llm gateway config").into_response(),
    };
    let base = config.usage_query_base_url.trim_end_matches('/');
    let path_and_query = uri
        .path_and_query()
        .map(|value| value.as_str())
        .unwrap_or(uri.path());
    let url = format!("{base}{path_and_query}");
    let response = match state
        .admin_usage_http_client
        .get(&url)
        .timeout(USAGE_WORKER_QUERY_TIMEOUT)
        .send()
        .await
    {
        Ok(response) => response,
        Err(err) => {
            tracing::warn!(url = %url, "usage worker query proxy failed: {err:#}");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(ErrorResponse {
                    error: "Usage worker is unavailable".to_string(),
                    code: StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                }),
            )
                .into_response();
        },
    };
    let overlay = if let Some(snapshot) = activity {
        Some(UsageOverlay::Page(snapshot, state.provider_state.liftgate_limiter()))
    } else if small_inspection(uri, &response) {
        Some(UsageOverlay::Inspection(state.provider_state.liftgate_limiter()))
    } else {
        None
    };
    usage_worker_response(response, overlay, &url).await
}

enum UsageOverlay<'a> {
    Page(RequestActivitySnapshot, &'a crate::global_request_limiter::GlobalRequestLimiter),
    Inspection(&'a crate::global_request_limiter::GlobalRequestLimiter),
}

// Direct links do not have the list row. Only the worker's bounded
// projection with a known length is eligible, never a full request body.
fn small_inspection(uri: &Uri, response: &reqwest::Response) -> bool {
    response.content_length().is_some_and(|n| n <= 512 * 1024)
        && uri.path().contains("/usage/")
        && uri.query().is_some_and(|query| {
            url::form_urlencoded::parse(query.as_bytes())
                .any(|(k, v)| k == "view" && v == "inspect")
        })
}

async fn usage_worker_response(
    response: reqwest::Response,
    overlay: Option<UsageOverlay<'_>>,
    url: &str,
) -> Response {
    let status = StatusCode::from_u16(response.status().as_u16())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let body = match overlay.filter(|_| status == StatusCode::OK) {
        Some(mode) => {
            let bytes = match response.bytes().await {
                Ok(bytes) => bytes,
                Err(err) => {
                    tracing::warn!(url = %url, "failed to read usage worker response: {err:#}");
                    return internal_error("Failed to read usage worker response").into_response();
                },
            };
            let projected = match mode {
                UsageOverlay::Page(activity, limiter) => {
                    let mut value = overlay_usage_activity_response_body(bytes.as_ref(), activity);
                    if let Some(rows) = value.as_mut().and_then(|page| page["events"].as_array_mut()) {
                        crate::provider::liftgate::project_usage(rows, limiter).await;
                    }
                    value
                },
                UsageOverlay::Inspection(limiter) => {
                    let mut value = serde_json::from_slice::<serde_json::Value>(&bytes).ok();
                    if let Some(row) = value.as_mut() {
                        crate::provider::liftgate::project_usage(std::slice::from_mut(row), limiter).await;
                    }
                    value.filter(|v| v.get("liftgate_usage").is_some())
                }
            };
            projected.and_then(|v| serde_json::to_vec(&v).ok()).map(Body::from).unwrap_or_else(||Body::from(bytes))
        },
        // Detail payloads can contain complete multi-megabyte requests. Let
        // downstream backpressure drive the worker stream instead of retaining
        // a second full copy in the API proxy.
        None => Body::from_stream(response.bytes_stream()),
    };
    let mut builder = Response::builder().status(status);
    if let Some(content_type) = content_type {
        builder = builder.header(header::CONTENT_TYPE, content_type);
    }
    if status == StatusCode::ACCEPTED {
        builder = builder.header(header::CACHE_CONTROL, "private, no-store");
    }
    builder
        .body(body)
        .unwrap_or_else(|_| internal_error("Failed to build usage worker response").into_response())
}

pub(crate) fn usage_activity_key_id_from_uri(uri: &Uri) -> Option<String> {
    url::form_urlencoded::parse(uri.query()?.as_bytes()).find_map(|(name, value)| {
        (name == "key_id")
            .then(|| normalize_optional_string(&value))
            .flatten()
    })
}

pub(crate) fn overlay_usage_activity_response_body(
    body: &[u8],
    activity: RequestActivitySnapshot,
) -> Option<serde_json::Value> {
    let mut value = serde_json::from_slice::<serde_json::Value>(body).ok()?;
    let object = value.as_object_mut()?;
    if !object.contains_key("events") || !object.contains_key("total") {
        return None;
    }
    object.insert("current_rpm".to_string(), serde_json::Value::from(activity.rpm));
    object.insert("current_in_flight".to_string(), serde_json::Value::from(activity.in_flight));
    Some(value)
}

pub(crate) fn proxy_traffic_refresh_window_days(retention_days: u64) -> u64 {
    retention_days.clamp(1, PROXY_TRAFFIC_REFRESH_MAX_WINDOW_DAYS)
}

pub(crate) fn proxy_traffic_refresh_query(
    proxy_id: &str,
    retention_days: u64,
    now_ms: i64,
) -> core_store::ProxyTrafficQuery {
    let window_days = proxy_traffic_refresh_window_days(retention_days);
    let end_ms = align_up_ms(now_ms.max(0), HOUR_MS);
    core_store::ProxyTrafficQuery {
        proxy_config_id: Some(proxy_id.to_string()),
        provider_type: None,
        source: core_store::UsageEventSource::All,
        start_ms: end_ms.saturating_sub(
            i64::try_from(window_days)
                .unwrap_or(PROXY_TRAFFIC_REFRESH_MAX_WINDOW_DAYS as i64)
                .saturating_mul(PROXY_TRAFFIC_REFRESH_BUCKET_MS),
        ),
        end_ms,
        bucket_ms: PROXY_TRAFFIC_REFRESH_BUCKET_MS,
    }
}

pub(crate) fn align_up_ms(value: i64, step_ms: i64) -> i64 {
    value
        .saturating_add(step_ms.saturating_sub(1))
        .div_euclid(step_ms)
        .saturating_mul(step_ms)
}

pub(crate) async fn fetch_usage_worker_proxy_traffic_snapshot(
    client: &reqwest::Client,
    usage_query_base_url: &str,
    query: &core_store::ProxyTrafficQuery,
) -> Result<core_store::ProxyTrafficSnapshot, AdminHttpError> {
    let base = usage_query_base_url.trim_end_matches('/');
    let query_string = {
        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        if let Some(proxy_config_id) = query.proxy_config_id.as_deref() {
            serializer.append_pair("proxy_config_id", proxy_config_id);
        }
        serializer.append_pair("source", "all");
        serializer.append_pair("start_ms", &query.start_ms.to_string());
        serializer.append_pair("end_ms", &query.end_ms.to_string());
        serializer.append_pair("bucket_ms", &query.bucket_ms.to_string());
        serializer.finish()
    };
    let url = format!("{base}/admin/llm-gateway/usage/proxy-traffic?{}", query_string);
    let response = client
        .get(&url)
        .timeout(USAGE_WORKER_QUERY_TIMEOUT)
        .send()
        .await
        .map_err(|err| {
            tracing::warn!(url = %url, "usage worker proxy traffic refresh failed: {err:#}");
            AdminHttpError {
                status: StatusCode::SERVICE_UNAVAILABLE,
                message: "Usage worker is unavailable".to_string(),
            }
        })?;
    let status = response.status();
    if !status.is_success() {
        let message = response.text().await.unwrap_or_default();
        return Err(AdminHttpError {
            status: StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY),
            message: format!("Failed to refresh proxy traffic snapshot: {message}"),
        });
    }
    response.json().await.map_err(|err| AdminHttpError {
        status: StatusCode::BAD_GATEWAY,
        message: format!("Failed to parse usage worker proxy traffic response: {err}"),
    })
}

#[cfg(test)]
mod streaming_tests {
    use futures_util::{stream, StreamExt};

    use super::*;

    #[tokio::test]
    async fn usage_detail_streams_before_completion_and_keeps_query_permit() {
        let inspect = Uri::from_static("/admin/llm-gateway/usage/fixture?view=inspect");
        let full = Uri::from_static("/admin/llm-gateway/usage/fixture");
        let bounded = |size: usize| -> reqwest::Response {
            axum::http::Response::new(reqwest::Body::from(vec![0_u8; size])).into()
        };
        assert!(small_inspection(&inspect, &bounded(512 * 1024)));
        assert!(!small_inspection(&inspect, &bounded(512 * 1024 + 1)));
        assert!(!small_inspection(&full, &bounded(16)));
        let (finish, wait) = tokio::sync::oneshot::channel::<()>();
        let stream = stream::once(async { Ok::<_, std::io::Error>("first") }).chain(stream::once(
            async move {
                wait.await.expect("release remainder");
                Ok("last")
            },
        ));
        let upstream: reqwest::Response = axum::http::Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header(header::CONTENT_TYPE, "application/json")
            .body(reqwest::Body::wrap_stream(stream))
            .expect("upstream response")
            .into();
        assert!(!small_inspection(&inspect, &upstream));
        let response = tokio::time::timeout(
            Duration::from_millis(100),
            usage_worker_response(upstream, None, "test usage worker"),
        )
        .await
        .expect("proxy must not wait for the complete detail");
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let gate = std::sync::Arc::new(Semaphore::new(1));
        let permit = gate.clone().acquire_owned().await.expect("query permit");
        let mut body = hold_usage_query_permit(response, permit)
            .into_body()
            .into_data_stream();
        assert_eq!(body.next().await.expect("first chunk").expect("body"), "first");
        assert_eq!(gate.available_permits(), 0);
        finish.send(()).expect("release remainder");
        assert_eq!(body.next().await.expect("last chunk").expect("body"), "last");
        assert!(body.next().await.is_none());
        assert_eq!(gate.available_permits(), 1);
    }

    #[tokio::test]
    async fn archive_progress_is_not_a_usage_page_and_is_never_cached() {
        let payload = r#"{"archive_scan":{"completed":1,"segments":3}}"#;
        let upstream: reqwest::Response = axum::http::Response::builder()
            .status(StatusCode::ACCEPTED)
            .header(header::CONTENT_TYPE, "application/json")
            .body(reqwest::Body::from(payload))
            .expect("progress")
            .into();
        let response = usage_worker_response(upstream, None, "worker").await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "private, no-store");
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 1024)
                .await
                .expect("payload"),
            payload
        );
    }

    #[tokio::test]
    async fn disconnected_usage_detail_releases_query_permit() {
        let gate = std::sync::Arc::new(Semaphore::new(1));
        let permit = gate.clone().acquire_owned().await.expect("query permit");
        let response = hold_usage_query_permit(Body::empty().into_response(), permit);
        assert_eq!(gate.available_permits(), 0);
        drop(response);
        assert_eq!(gate.available_permits(), 1);
    }
}
