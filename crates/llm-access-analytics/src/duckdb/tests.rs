#[cfg(feature = "duckdb-runtime")]
use llm_access_core::{
    provider::{ProtocolFamily, ProviderType, RouteStrategy},
    store::{
        native::UsageAnalyticsStore, native::UsageEventSink, KiroLatencyRankingQuery,
        ProxyTrafficQuery, UsageEventQuery, UsageEventSource, UsageEventStatusKind,
        UsageFilterOptions, UsageMetricsQuery,
    },
    usage::{UsageEvent, UsageRetryDetails, UsageStreamDetails, UsageTiming, UsageUpstreamRequest},
};

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn receipts_can_precede_their_owner_without_becoming_requests() {
    use llm_access_core::usage::record::{pack, unpack};
    use serde_json::json;
    let root = std::env::temp_dir().join(format!(
        "llm-receipt-{}-{}",
        std::process::id(),
        super::util::now_ms()
    ));
    std::fs::create_dir_all(&root).expect("create temporary database");
    let config = || super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: Some(root.join("details")),
    };
    let repo = super::DuckDbUsageRepository::open_tiered(config()).expect("tiered repository");
    let mut child = test_usage_event();
    child.event_id = "receipt".into();
    child.routing_diagnostics_json=Some(json!({"special_request_type":"content_review","request_owner_id":"owner","review_id":"test","review_completed":true}).to_string());
    repo.append_usage_events(&[child.clone(), child.clone()])
        .await
        .expect("child before request");
    wait_for_tiered_usage_event(&repo, "receipt").await;
    let mut source = test_usage_event();
    source.event_id = "owner".into();
    source.created_at_ms += 1000;
    let sample = json!({"events":["no-prompt".repeat(4096)]});
    let diagnostics = json!({"harness":{"id":"codex","tool_count":8},"review_receipts":[{"id":"receipt"}],"kiro_request_normalization":sample,
        "request_chain":{"record_kind":"request","request_usage_event_id":"owner","attempt_count":2,
            "attempts":[{"attempt":0,"status_code":429,"routing_diagnostics_json":{"kiro_request_normalization":sample}},
                        {"attempt":1,"status_code":200,"routing_diagnostics_json":{"kiro_request_normalization":sample}}]}});
    let mut compact = diagnostics.to_string();
    pack(&mut compact);
    source.routing_diagnostics_json = Some(compact);
    repo.append_usage_event(&source).await.expect("parent");
    wait_for_archived_duckdb_file_count(&root.join("archive"), 2).await;
    wait_for_tiered_usage_event(&repo, "owner").await;
    let credits = serde_json::to_value(
        repo.kiro_credit_day(source.created_at_ms, 0)
            .expect("archived credits"),
    )
    .expect("archived day");
    assert_eq!(credits["totals"]["credits"], 1.0, "include the receipt-only segment once");
    drop(repo);
    let repo = super::DuckDbUsageRepository::open_tiered(config()).expect("reopen receipts");
    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: None,
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 1,
            offset: 0,
        })
        .await
        .expect("one source event");
    assert_eq!(page.total, 1);
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].event_id, "owner");
    assert!(!page.events[0]
        .routing_diagnostics_json
        .as_deref()
        .expect("valid test data")
        .contains("no-prompt"));
    assert!(page.events[0]
        .routing_diagnostics_json
        .as_deref()
        .expect("summary")
        .contains("codex"));
    let detail = repo
        .get_usage_event("owner")
        .await
        .expect("lookup")
        .expect("stored event");
    let mut link = detail.routing_diagnostics_json.expect("valid test data");
    unpack(&mut link);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&link).expect("valid test data"),
        diagnostics
    );
    let receipt = repo
        .get_usage_event("receipt")
        .await
        .expect("lookup")
        .expect("stored event");
    assert_eq!(receipt.billable_tokens, child.billable_tokens);
    assert_eq!(receipt.routing_diagnostics_json, child.routing_diagnostics_json);
    assert!(receipt.full_request_json.is_none() && receipt.client_request_body_json.is_none());
    drop(repo);
    std::fs::remove_dir_all(&root).expect("clean receipts");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn content_denial_routes_count_requests_across_pages_and_archives() {
    use llm_access_core::store::{UsageHarnessFilter, UsageReviewRoutes};
    use serde_json::{json, Value};
    let root = std::env::temp_dir().join(format!(
        "llm-routes-{}-{}",
        std::process::id(),
        super::util::now_ms()
    ));
    let config = |rollover_bytes| super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes,
        details_dir: Some(root.join("details")),
    };
    let event = |n: i64, status: i64, mut diag: Value| {
        let mut e = test_usage_event();
        e.event_id = format!("review-{n}");
        e.created_at_ms += n * 1000;
        e.status_code = status;
        diag["harness"] =
            json!({"id":"unknown","tool_count":4,"signature":"abcde1234567890123456789"});
        e.routing_diagnostics_json = Some(diag.to_string());
        e
    };
    let sent = |source: &str| {
        json!({
            "review_fallback":{"trigger":"content_review","source":source,"allowed":true},
            "review_dispatch":{"receiver":"grok_build","started":true},
            "request_chain":{"attempt_count":3}
        })
    };
    let repo = super::DuckDbUsageRepository::open_tiered(config(1)).expect("archive");
    let mut failed = event(3, 200, sent("existing_review"));
    failed.stream.stream_completed_cleanly = Some(false);
    repo.append_usage_events(&[
        event(1, 200, sent("review")),
        event(2, 403, json!({"review_fallback":{"trigger":"thinking_guard"}})),
        failed,
    ])
    .await
    .expect("first batch");
    wait_for_archived_duckdb_file_count(&root.join("archive"), 1).await;
    wait_for_tiered_usage_event(&repo, "review-1").await;
    drop(repo);
    let repo = super::DuckDbUsageRepository::open_tiered(config(u64::MAX)).expect("hot");
    let mut old = event(4, 403, json!({}));
    old.session_blocked = true;
    let mut limited = event(
        5,
        402,
        json!({"review_fallback":{"trigger":"content_review","source":"existing_review","allowed":true}}),
    );
    limited.error_class = Some("grok_balance_skipped".into());
    let mut other = event(6, 200, sent("review"));
    other.key_id = "other".into();
    let mut bad = event(7, 403, json!({}));
    bad.routing_diagnostics_json = Some("{invalid".into());
    repo.append_usage_events(&[
        old,
        limited,
        other,
        bad,
        event(8, 403, json!({"review_fallback":{"trigger":"content_review","allowed":false}})),
        event(
            9,
            403,
            json!({"special_request_type":"content_review","content_review":{"review_action":"block"}}),
        ),
        event(10, 403, json!({"content_review":{"review_action":"allow"}})),
        event(11, 503, sent("existing_review")),
    ])
    .await
    .expect("second batch");
    wait_for_tiered_usage_event(&repo, "review-11").await;
    let mut query = UsageEventQuery {
        review_routes: true,
        harness: None,
        key_id: Some("key-duckdb".into()),
        provider_type: None,
        model: None,
        account_name: None,
        endpoint: None,
        status_code: None,
        status_kind: None,
        source: UsageEventSource::All,
        start_ms: None,
        end_ms: None,
        limit: 1,
        offset: 1,
    };
    let page = repo
        .list_usage_events(query.clone())
        .await
        .expect("second page");
    assert_eq!((page.total, page.events.len()), (6, 1));
    assert_eq!(
        page.review_routes,
        Some(UsageReviewRoutes {
            reused: 3,
            dispatched: 3,
            grok_build: 3,
            succeeded: 1,
            stopped: 2,
            limited: 1,
            unverified: 1,
        })
    );
    query.harness = UsageHarnessFilter::parse(Some("unknown"), None).expect("filter");
    query.offset = 100;
    let grouped = repo
        .list_usage_events(query.clone())
        .await
        .expect("combined");
    assert_eq!(grouped.review_routes, page.review_routes);
    assert_eq!(grouped.unknown_harnesses[0].request_count, 6);
    assert!(grouped.events.is_empty());
    query.source = UsageEventSource::Archive;
    query.harness = None;
    query.status_code = Some(200);
    let archived = repo
        .list_usage_events(query.clone())
        .await
        .expect("archive only");
    assert_eq!(archived.total, 2);
    assert_eq!(archived.review_routes.expect("denials").succeeded, 1);
    query.review_routes = false;
    query.source = UsageEventSource::All;
    query.status_code = None;
    let plain = repo.list_usage_events(query).await.expect("ordinary usage");
    assert_eq!(plain.total, 10);
    assert_eq!(plain.review_routes, None);
    drop(repo);
    std::fs::remove_dir_all(&root).expect("clean route fixture");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn interactive_archive_aggregates_resume_without_caching_hot_rows() -> anyhow::Result<()> {
    use std::time::Duration;

    use llm_access_core::store::{UsageEventScan, UsageHarnessFilter};

    let root = std::env::temp_dir().join(format!(
        "llm-archive-scan-{}-{}",
        std::process::id(),
        super::util::now_ms()
    ));
    let config = |rollover_bytes| super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes,
        details_dir: Some(details_store_dir(&root)),
    };
    let diagnostics = serde_json::json!({
        "harness": {"id": "unknown", "signature": "0123456789abcdef01234567", "tool_count": 3},
        "review_fallback": {"trigger": "content_review", "allowed": false}
    })
    .to_string();
    let event = |n: i64| {
        let mut event = test_usage_event();
        event.event_id = format!("scan-{n}");
        event.status_code = 403;
        event.created_at_ms += 1000 * n;
        event.routing_diagnostics_json = Some(diagnostics.clone());
        event
    };
    let repo = super::DuckDbUsageRepository::open_tiered(config(1))?;
    for n in 0..3 {
        repo.append_usage_events(&[event(2 * n), event(2 * n + 1)])
            .await?;
        wait_for_archived_duckdb_file_count(&root.join("archive"), n as usize + 1).await;
    }
    drop(repo);
    let repo = super::DuckDbUsageRepository::open_tiered(config(u64::MAX))?;
    let mut q = UsageEventQuery {
        review_routes: true,
        harness: UsageHarnessFilter::parse(Some("unknown"), None).expect("known filter"),
        key_id: None,
        provider_type: None,
        model: None,
        account_name: None,
        endpoint: None,
        status_code: None,
        status_kind: None,
        source: UsageEventSource::All,
        start_ms: None,
        end_ms: None,
        limit: 1,
        offset: 0,
    };
    let slice = Some(Duration::ZERO);
    for completed in 1..3 {
        assert_eq!(repo.read_page(q.clone(), slice).await?, UsageEventScan::Pending {
            completed,
            segments: 3
        });
    }
    repo.append_usage_event(&event(6)).await?;
    wait_for_tiered_usage_event(&repo, "scan-6").await;
    let UsageEventScan::Ready(page) = repo.read_page(q.clone(), slice).await? else {
        panic!("warm archive")
    };
    assert_eq!(page.total, 7);
    assert_eq!(page.unknown_harnesses[0].request_count, 7);
    assert_eq!(page.review_routes.expect("routes").stopped, 7);
    assert_eq!(page.events[0].event_id, "scan-6");
    repo.append_usage_event(&event(7)).await?;
    wait_for_tiered_usage_event(&repo, "scan-7").await;
    q.offset = 2;
    q.limit = 2;
    q.start_ms = Some(event(0).created_at_ms);
    let UsageEventScan::Ready(page) = repo.read_page(q.clone(), slice).await? else {
        panic!("pagination must reuse complete files")
    };
    assert_eq!(page.total, 8);
    assert_eq!(page.unknown_harnesses[0].request_count, 8);
    assert_eq!(page.events[0].event_id, "scan-5");
    assert_eq!(page.events[1].event_id, "scan-4");
    q.source = UsageEventSource::Archive;
    q.start_ms = Some(event(1).created_at_ms);
    q.end_ms = Some(event(5).created_at_ms);
    let page = repo.list_usage_events(q.clone()).await?;
    assert_eq!(page.total, 4);
    assert_eq!(page.unknown_harnesses[0].request_count, 4);
    q.key_id = Some("unrelated".into());
    assert_eq!(repo.list_usage_events(q.clone()).await?.total, 0);
    q.key_id = None;
    q.review_routes = false;
    let other = repo.scan_usage_events(q.clone()).await?;
    let UsageEventScan::Ready(page) = other else { panic!("small files") };
    assert_eq!(page.total, 4);
    assert!(page.review_routes.is_none());

    // A replaced file is not allowed to inherit the previous generation's
    // summary even if the catalog has the same row count and timestamp bounds.
    q.review_routes = true;
    q.start_ms = None;
    q.end_ms = None;
    q.offset = 0;
    q.limit = 0;
    assert_eq!(repo.list_usage_events(q.clone()).await?.total, 6);
    let mut files = Vec::new();
    super::collect_files_recursive(&root.join("archive"), &mut files)?;
    let path = files
        .into_iter()
        .find(|file| file.extension().is_some_and(|ext| ext == "duckdb"))
        .expect("archived segment");
    std::fs::rename(&path, root.join("saved"))?;
    // A hole must be removed from page planning as well as cached reviews.
    // The catalog's unfiltered row count cannot stand in for audit evidence.
    let mut visible = q.clone();
    visible.limit = 10;
    visible.source = UsageEventSource::All;
    let UsageEventScan::Ready(page) = repo.scan_usage_events(visible.clone()).await? else {
        panic!("known archives should remain warm")
    };
    let gap = page.archive_gap.expect("missing archive");
    assert_eq!((gap.segments, gap.catalog_rows), (1, 2));
    assert!(gap.start_ms.is_some() && gap.end_ms.is_some());
    assert_eq!((page.events.len(), page.total), (6, 6));
    assert_eq!(page.totals.event_count, 6);
    assert_eq!(page.review_routes.expect("routes").stopped, 6);
    assert_eq!(page.unknown_harnesses[0].request_count, 6);
    visible.review_routes = false;
    visible.harness = None;
    visible.offset = 3;
    let plain = repo.list_usage_events(visible.clone()).await?;
    assert_eq!(plain.archive_gap, Some(gap));
    assert_eq!((plain.total, plain.events.len()), (6, 3));
    assert!(!plain.has_more);
    assert_eq!(plain.events[0].event_id, page.events[3].event_id);
    visible.source = UsageEventSource::Hot;
    let hot = repo.list_usage_events(visible).await?;
    assert_eq!(hot.total, 2);
    assert!(hot.archive_gap.is_none());

    // Only a confirmed absence is a gap. An existing corrupt file must
    // surface its error. Repairing the path must immediately clear the gap.
    std::fs::write(&path, b"invalid duckdb file")?;
    assert!(repo.list_usage_events(q.clone()).await.is_err());
    std::fs::remove_file(&path)?;
    {
        let conn = duckdb::Connection::open(&path)?;
        crate::initialize_duckdb_target(&conn)?;
        let mut writer = super::DuckDbUsageWriter::new(conn)?;
        writer.insert_usage_events(&[super::UsageEventRow::from_usage_event(&event(0))])?;
    }
    let replaced = repo.list_usage_events(q).await?;
    assert!(replaced.archive_gap.is_none());
    assert_eq!(replaced.total, 5);
    assert_eq!(replaced.review_routes.expect("routes").stopped, 5);
    assert_eq!(replaced.unknown_harnesses[0].request_count, 5);
    drop(repo);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn unknown_harness_groups_span_pages_active_and_archived_rows() {
    use llm_access_core::store::UsageHarnessFilter;
    use serde_json::json;
    let root = std::env::temp_dir().join(format!(
        "llm-harness-{}-{}",
        std::process::id(),
        super::util::now_ms()
    ));
    let config = |rollover_bytes| super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes,
        details_dir: Some(root.join("details")),
    };
    let make = |number: i64, id: &str, signature: Option<&str>| {
        let mut event = test_usage_event();
        event.event_id = format!("surface-{number}");
        event.created_at_ms += number * 1000;
        event.routing_diagnostics_json =
            Some(json!({"harness":{"id":id,"tool_count":3,"signature":signature}}).to_string());
        event
    };
    let first = "0123456789abcdef01234567";
    let other = "000000000000000000000001";
    let repo = super::DuckDbUsageRepository::open_tiered(config(1)).expect("archive");
    let denied = |number, reason: &str| {
        let mut event = make(number, "unknown", Some(first));
        event.status_code = 403;
        event.error_class = Some("unknown_harness_with_system".into());
        event.routing_diagnostics_json = Some(
            json!({"harness":{"id":"unknown",
            "signature":first,"tool_count":3,
            "unknown_policy":{"blocked":true,"kiro_mapping":reason}}})
            .to_string(),
        );
        event
    };
    let archived = denied(1, "no_equivalent");
    let known = make(2, "codex", None);
    repo.append_usage_events(&[archived, known])
        .await
        .expect("archive batch");
    wait_for_archived_duckdb_file_count(&root.join("archive"), 1).await;
    wait_for_tiered_usage_event(&repo, "surface-1").await;
    drop(repo);
    let repo = super::DuckDbUsageRepository::open_tiered(config(u64::MAX)).expect("hot");
    let mut filtered_out = make(6, "unknown", Some(first));
    filtered_out.key_id = "other-key".into();
    let mut legacy = make(7, "unknown", None);
    // Legacy events must not change categories during archival.
    legacy.routing_diagnostics_json =
        Some(json!({"special_request_type":"content_review"}).to_string());
    let mut another = make(4, "unknown", Some(other));
    another.model = Some("different".into());
    another.status_code = 403;
    another.error_class = Some("content_policy".into());
    repo.append_usage_events(&[
        make(3, "no_tools", None),
        another,
        denied(5, "collision"),
        filtered_out,
        legacy,
        make(8, "internal", None),
        make(9, "unavailable", None),
    ])
    .await
    .expect("hot batch");
    wait_for_tiered_usage_event(&repo, "surface-9").await;
    let mut query = UsageEventQuery {
        review_routes: false,
        harness: UsageHarnessFilter::parse(Some("unknown"), None).expect("filter"),
        key_id: Some("key-duckdb".into()),
        provider_type: None,
        model: None,
        account_name: None,
        endpoint: None,
        status_code: None,
        status_kind: None,
        source: UsageEventSource::All,
        start_ms: None,
        end_ms: None,
        limit: 1,
        offset: 1,
    };
    let page = repo
        .list_usage_events(query.clone())
        .await
        .expect("second page");
    assert_eq!(page.total, 3);
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.unknown_harnesses.len(), 2);
    let group = &page.unknown_harnesses[0];
    assert_eq!(group.signature.as_deref(), Some(first));
    assert_eq!(group.request_count, 2);
    assert_eq!(group.example_event_id, "surface-5");
    assert_eq!(
        (group.blocked_count, group.no_equivalent_count, group.collision_count, group.schema_count),
        (2, 1, 1, 0)
    );
    assert_eq!(page.unknown_harnesses[1].blocked_count, 0);
    assert_eq!(group.tool_count, 3);
    assert_eq!(group.last_seen_ms, test_usage_event().created_at_ms + 5000);
    query.harness =
        UsageHarnessFilter::parse(Some("unknown"), Some(first.into())).expect("fingerprint");
    let page = repo
        .list_usage_events(query.clone())
        .await
        .expect("drill down");
    assert_eq!(page.total, 2);
    assert_eq!(page.events[0].event_id, "surface-1");
    assert!(page.unknown_harnesses.is_empty());
    let options = repo
        .list_usage_filter_options(query.clone())
        .await
        .expect("scoped models");
    assert!(!options.models.iter().any(|model| model == "different"));
    query.limit = 0;
    for id in ["codex", "no_tools", "internal", "unavailable", "legacy"] {
        query.harness = UsageHarnessFilter::parse(Some(id), None).expect("harness");
        let page = repo.list_usage_events(query.clone()).await.expect("filter");
        assert_eq!(page.total, 1, "{id}");
        assert!(page.unknown_harnesses.is_empty());
    }
    // A flood of novel surfaces cannot grow the overview or make it
    // undercount retained signatures when the later archive is read.
    let mut burst: Vec<_> = (10..80)
        .map(|n| make(n, "unknown", Some(&format!("{n:024x}"))))
        .collect();
    burst.push(make(80, "unknown", Some(first)));
    burst.push(make(81, "unknown", Some("invalid fingerprint")));
    repo.append_usage_events(&burst).await.expect("burst");
    wait_for_tiered_usage_event(&repo, "surface-81").await;
    query.harness = UsageHarnessFilter::parse(Some("unknown"), None).expect("filter");
    let overview = repo
        .list_usage_events(query.clone())
        .await
        .expect("overview");
    assert_eq!(overview.total, 75);
    assert_eq!(overview.unknown_harnesses.len(), 64);
    let top = &overview.unknown_harnesses[0];
    assert_eq!(top.signature.as_deref(), Some(first));
    assert_eq!(top.request_count, 3);
    assert_eq!(top.example_event_id, "surface-80");
    assert!(overview
        .unknown_harnesses
        .iter()
        .any(|group| { group.signature.is_none() && group.example_event_id == "surface-81" }));
    drop(repo);
    let path = root.join("old.duckdb");
    create_legacy_usage_archive_without_stream_columns(&path);
    query.key_id = None;
    for (id, expected) in [("legacy", 1), ("unknown", 0)] {
        query.harness = UsageHarnessFilter::parse(Some(id), None).expect("legacy filter");
        let page =
            super::query::list_usage_events_from_path(&path, &query).expect("read old columns");
        assert_eq!(page.total, expected);
    }
    std::fs::remove_dir_all(&root).expect("remove fixture");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn projection_is_not_committed_when_writing_detail_fails() {
    let root = std::env::temp_dir().join(format!(
        "llm-usage-write-{}-{}",
        std::process::id(),
        super::util::now_ms()
    ));
    let details = root.join("details");
    std::fs::create_dir_all(&details).expect("test directory");
    std::fs::write(details.join("packs"), b"obstruction").expect("block writes");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: u64::MAX,
        details_dir: Some(details.clone()),
    })
    .expect("repository");
    let event = test_usage_event();
    assert!(repo.append_usage_event(&event).await.is_err());
    assert!(repo
        .get_usage_event(&event.event_id)
        .await
        .expect("lookup")
        .is_none());
    std::fs::remove_file(details.join("packs")).expect("enable writes");
    repo.append_usage_event(&event).await.expect("retry");
    let stored = repo
        .get_usage_event(&event.event_id)
        .await
        .expect("read")
        .expect("event");
    assert_eq!(stored.routing_diagnostics_json, event.routing_diagnostics_json);
    drop(repo);
    std::fs::remove_dir_all(&root).expect("cleanup");
}

#[cfg(feature = "duckdb-runtime")]
fn test_usage_event() -> UsageEvent {
    UsageEvent {
        event_id: "duckdb-test-event".to_string(),
        created_at_ms: 1_700_000_000_000,
        provider_type: ProviderType::Kiro,
        protocol_family: ProtocolFamily::Anthropic,
        key_id: "key-duckdb".to_string(),
        key_name: "DuckDB Key".to_string(),
        account_name: Some("kiro-account".to_string()),
        account_group_id_at_event: Some("group-duckdb".to_string()),
        route_strategy_at_event: Some(RouteStrategy::Auto),
        request_method: "POST".to_string(),
        request_url: "https://example.test/api/kiro-gateway/cc/v1/messages".to_string(),
        endpoint: "/cc/v1/messages".to_string(),
        model: Some("claude-sonnet-4-5".to_string()),
        mapped_model: Some("claude-sonnet-4-5".to_string()),
        status_code: 200,
        request_body_bytes: Some(1234),
        quota_failover_count: 2,
        retry: UsageRetryDetails {
            same_account_retry_count: 2,
            same_account_retry_delay_ms: 12_345,
            same_account_retry_reasons: vec!["transport".to_string(), "server_error".to_string()],
        },
        routing_diagnostics_json: Some(r#"{"route":"auto"}"#.to_string()),
        input_uncached_tokens: 10,
        input_cached_tokens: 20,
        output_tokens: 30,
        billable_tokens: 40,
        credit_usage: Some("0.5".to_string()),
        usage_missing: false,
        credit_usage_missing: false,
        client_ip: "127.0.0.1".to_string(),
        ip_region: "local".to_string(),
        request_headers_json: r#"{"host":["example.test"]}"#.to_string(),
        upstream_request: UsageUpstreamRequest {
            method: Some("POST".to_string()),
            url: Some("https://upstream.example.test/v1/messages".to_string()),
            headers_json: Some(r#"{"authorization":["<redacted>"]}"#.to_string()),
        },
        last_message_content: Some("hello".to_string()),
        client_request_body_json: Some(r#"{"model":"claude-sonnet-4-5"}"#.to_string().into()),
        upstream_request_body_json: Some(r#"{"conversationState":{}}"#.to_string().into()),
        full_request_json: Some(r#"{"model":"claude-sonnet-4-5"}"#.to_string().into()),
        error_message: None,
        error_body: None,
        error_class: None,
        session_blocked: false,
        response_image_count: None,
        response_body: None,
        timing: UsageTiming {
            latency_ms: Some(55),
            routing_wait_ms: Some(5),
            upstream_headers_ms: Some(11),
            post_headers_body_ms: Some(22),
            request_body_read_ms: Some(3),
            request_json_parse_ms: Some(4),
            pre_handler_ms: Some(7),
            route_resolve_ms: Some(50),
            route_snapshot_ms: Some(8),
            route_account_views_ms: Some(41),
            rpm_normalize_ms: Some(1),
            first_sse_write_ms: Some(33),
            stream_finish_ms: Some(44),
        },
        stream: UsageStreamDetails {
            stream_completed_cleanly: Some(true),
            downstream_disconnect: Some(false),
            final_event_type: Some("message_stop".to_string()),
            bytes_streamed: Some(2048),
        },
    }
}

#[cfg(feature = "duckdb-runtime")]
fn assert_usage_event_round_trips(actual: &UsageEvent, expected: &UsageEvent) {
    let actual_credit = actual
        .credit_usage
        .as_deref()
        .and_then(|value| value.parse::<f64>().ok());
    let expected_credit = expected
        .credit_usage
        .as_deref()
        .and_then(|value| value.parse::<f64>().ok());
    assert_eq!(actual_credit, expected_credit);

    let mut actual_without_decimal_format = actual.clone();
    actual_without_decimal_format.credit_usage = expected.credit_usage.clone();
    assert_eq!(actual_without_decimal_format, expected.clone());
}

#[cfg(feature = "duckdb-runtime")]
fn assert_usage_event_summary_round_trips(actual: &UsageEvent, expected: &UsageEvent) {
    let mut expected_summary = expected.clone();
    expected_summary.request_headers_json = "{}".to_string();
    expected_summary.upstream_request = UsageUpstreamRequest::default();
    expected_summary.last_message_content = None;
    expected_summary.client_request_body_json = None;
    expected_summary.upstream_request_body_json = None;
    expected_summary.full_request_json = None;
    expected_summary.error_body = None;
    assert_usage_event_round_trips(actual, &expected_summary);
}

#[cfg(feature = "duckdb-runtime")]
fn assert_usage_event_light_detail_round_trips(actual: &UsageEvent, expected: &UsageEvent) {
    let mut expected_summary = expected.clone();
    expected_summary.client_request_body_json = None;
    expected_summary.upstream_request_body_json = None;
    expected_summary.full_request_json = None;
    expected_summary.error_body = None;
    assert_usage_event_round_trips(actual, &expected_summary);
}

#[cfg(feature = "duckdb-runtime")]
fn assert_usage_event_detail_payloads(actual: &UsageEvent, expected: &UsageEvent) {
    assert_eq!(actual.request_headers_json, expected.request_headers_json);
    assert_eq!(actual.routing_diagnostics_json, expected.routing_diagnostics_json);
    assert_eq!(actual.last_message_content, expected.last_message_content);
    assert_eq!(actual.client_request_body_json, expected.client_request_body_json);
    assert_eq!(actual.upstream_request_body_json, expected.upstream_request_body_json);
    assert_eq!(actual.full_request_json, expected.full_request_json);
    assert_eq!(actual.error_message, expected.error_message);
    assert_eq!(actual.error_body, expected.error_body);
}

#[cfg(feature = "duckdb-runtime")]
fn details_store_dir(root: &std::path::Path) -> std::path::PathBuf {
    root.join("usage-details")
}

#[cfg(feature = "duckdb-runtime")]
fn legacy_details_store_object_path(
    root: &std::path::Path,
    event: &UsageEvent,
) -> std::path::PathBuf {
    let ts = chrono::DateTime::from_timestamp_millis(event.created_at_ms)
        .expect("valid usage event timestamp");
    details_store_dir(root)
        .join(event.provider_type.as_storage_str())
        .join(ts.format("%Y").to_string())
        .join(ts.format("%m").to_string())
        .join(ts.format("%d").to_string())
        .join(format!("{}.json.gz", event.event_id))
}

#[cfg(feature = "duckdb-runtime")]
fn archived_segment_path_for_timestamp(
    config: &super::TieredDuckDbUsageConfig,
    segment_id: &str,
    timestamp_ms: i64,
) -> std::path::PathBuf {
    super::archive_segment_path_for_timestamp(config, segment_id, timestamp_ms)
}

#[cfg(feature = "duckdb-runtime")]
fn test_catalog_backend(
    config: &super::TieredDuckDbUsageConfig,
) -> super::TieredUsageCatalogBackend {
    super::TieredUsageCatalogBackend::Test(std::sync::Arc::new(
        super::TestTieredUsageCatalog::open(super::test_catalog_state_path(config))
            .expect("open test usage catalog"),
    ))
}

#[cfg(feature = "duckdb-runtime")]
fn create_legacy_usage_archive_without_stream_columns(path: &std::path::Path) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("create legacy archive parent directory");
    }
    let conn = duckdb::Connection::open(path).expect("open legacy archive");
    conn.execute_batch(
        r#"
        CREATE TABLE usage_events (
            source_seq BIGINT NOT NULL,
            source_event_id VARCHAR NOT NULL,
            event_id VARCHAR PRIMARY KEY,
            created_at_ms BIGINT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            created_date DATE NOT NULL,
            created_hour TIMESTAMP NOT NULL,
            provider_type VARCHAR NOT NULL,
            protocol_family VARCHAR NOT NULL,
            key_id VARCHAR NOT NULL,
            key_name VARCHAR NOT NULL,
            key_status_at_event VARCHAR NOT NULL,
            account_name VARCHAR,
            account_group_id_at_event VARCHAR,
            route_strategy_at_event VARCHAR,
            request_method VARCHAR NOT NULL DEFAULT 'POST',
            request_url VARCHAR NOT NULL DEFAULT '',
            endpoint VARCHAR NOT NULL,
            model VARCHAR,
            mapped_model VARCHAR,
            status_code INTEGER NOT NULL,
            latency_ms INTEGER,
            routing_wait_ms INTEGER,
            upstream_headers_ms INTEGER,
            post_headers_body_ms INTEGER,
            request_body_read_ms INTEGER,
            request_json_parse_ms INTEGER,
            pre_handler_ms INTEGER,
            first_sse_write_ms INTEGER,
            stream_finish_ms INTEGER,
            request_body_bytes BIGINT,
            quota_failover_count BIGINT NOT NULL DEFAULT 0,
            routing_diagnostics_json VARCHAR,
            input_uncached_tokens BIGINT NOT NULL,
            input_cached_tokens BIGINT NOT NULL,
            output_tokens BIGINT NOT NULL,
            billable_tokens BIGINT NOT NULL,
            credit_usage DECIMAL(24, 12),
            usage_missing BOOLEAN NOT NULL,
            credit_usage_missing BOOLEAN NOT NULL,
            client_ip VARCHAR,
            ip_region VARCHAR,
            request_headers_json VARCHAR NOT NULL DEFAULT '{}',
            last_message_content VARCHAR,
            client_request_body_json VARCHAR,
            upstream_request_body_json VARCHAR,
            full_request_json VARCHAR
        );
        INSERT INTO usage_events (
            source_seq, source_event_id, event_id, created_at_ms, created_at,
            created_date, created_hour, provider_type, protocol_family, key_id,
            key_name, key_status_at_event, account_name, account_group_id_at_event,
            route_strategy_at_event, request_method, request_url, endpoint, model,
            mapped_model, status_code, latency_ms, routing_wait_ms,
            upstream_headers_ms, post_headers_body_ms, request_body_read_ms,
            request_json_parse_ms, pre_handler_ms, first_sse_write_ms,
            stream_finish_ms, request_body_bytes, quota_failover_count,
            routing_diagnostics_json, input_uncached_tokens, input_cached_tokens,
            output_tokens, billable_tokens, credit_usage, usage_missing,
            credit_usage_missing, client_ip, ip_region, request_headers_json,
            last_message_content, client_request_body_json, upstream_request_body_json,
            full_request_json
        ) VALUES (
            0, 'legacy-source-event', 'legacy-archive-event', 1700000000000,
            to_timestamp(1700000000), CAST(to_timestamp(1700000000) AS DATE),
            date_trunc('hour', to_timestamp(1700000000)), 'kiro', 'anthropic',
            'key-duckdb', 'DuckDB Key', 'active', 'kiro-account', 'group-duckdb',
            'auto', 'POST', 'https://example.test/api/kiro-gateway/cc/v1/messages',
            '/cc/v1/messages', 'claude-sonnet-4-5', 'claude-sonnet-4-5',
            200, 55, 5, 11, 22, 3, 4, 7, 33, 44, 1234, 2,
            '{"route":"legacy"}', 10, 20, 30, 40, 0.5, false, false,
            '127.0.0.1', 'local', '{"host":["example.test"]}', 'hello',
            '{"model":"claude-sonnet-4-5"}', '{"conversationState":{}}',
            '{"model":"claude-sonnet-4-5"}'
        );
        CHECKPOINT;
        "#,
    )
    .expect("create legacy archive schema");
}

#[cfg(feature = "duckdb-runtime")]
#[test]
fn harness_batch_stays_atomic_and_idempotent_with_a_small_memory_budget() -> anyhow::Result<()> {
    use super::{DuckDbUsageWriter, UsageEventRow};

    let db = duckdb::Connection::open_in_memory()?;
    db.execute_batch("SET memory_limit='192MB'; SET threads=1;")?;
    let mut writer = DuckDbUsageWriter::new(db)?;
    let mut source = test_usage_event();
    source.routing_diagnostics_json = Some(
        r#"{"harness":{"id":"unknown","signature":"0123456789abcdef01234567","tool_count":7}}"#
            .into(),
    );
    let mut rows = (0..256)
        .map(|i| {
            source.event_id = format!("request-{i}");
            UsageEventRow::from_usage_event(&source)
        })
        .collect::<Vec<_>>();
    source.event_id = "request-0".into();
    source.routing_diagnostics_json = Some(r#"{"harness":{"id":"codex"}}"#.into());
    rows.push(UsageEventRow::from_usage_event(&source));
    source.event_id = "review".into();
    source.routing_diagnostics_json = Some(
        serde_json::json!({
            "special_request_type":"content_review", "request_owner_id":"request-0",
            "review_id":"test", "review_completed":true,
        })
        .to_string(),
    );
    rows.push(UsageEventRow::from_usage_event(&source));
    rows.push(UsageEventRow::from_usage_event(&source));

    let counts = |writer: &DuckDbUsageWriter| {
        writer.conn.query_row(
            "SELECT (SELECT count(*) FROM usage_events),
                    (SELECT count(*) FROM usage_event_details),
                    (SELECT count(*) FROM usage_receipts),
                    (SELECT coalesce(sum(request_count),0)::BIGINT FROM \
             proxy_traffic_rollups_hourly)",
            [],
            |r| Ok([r.get::<_, i64>(0)?, r.get(1)?, r.get(2)?, r.get(3)?]),
        )
    };
    let mut invalid = UsageEventRow::from_usage_event(&test_usage_event());
    invalid.credit_usage = Some("bad-credit".into());
    rows.push(invalid);
    let error = writer
        .insert_usage_events(&rows)
        .expect_err("last row must fail");
    assert!(error.to_string().contains("bad-credit"), "{error}");
    assert_eq!(counts(&writer)?, [0, 0, 0, 0]);
    rows.pop();

    assert_eq!(writer.insert_usage_event_summaries_only(&rows)?, 257);
    assert_eq!(counts(&writer)?, [256, 0, 1, 257]);
    assert_eq!(writer.insert_usage_events(&rows)?, 0);
    assert_eq!(writer.insert_usage_events(&rows)?, 0);
    assert_eq!(counts(&writer)?, [256, 256, 1, 257]);
    let unknown: i64 = writer.conn.query_row(
        "SELECT count(*) FROM usage_events WHERE harness_id='unknown'
         AND harness_signature='0123456789abcdef01234567' AND harness_tool_count=7",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(unknown, 256);
    Ok(())
}

#[test]
fn usage_insert_sql_targets_all_fact_columns_without_runtime_joins() {
    let sql = super::insert_usage_event_sql();
    let lower = sql.to_ascii_lowercase();

    assert!(sql.starts_with("INSERT INTO usage_events"));
    for column in [
        "source_seq",
        "source_event_id",
        "event_id",
        "created_at_ms",
        "provider_type",
        "protocol_family",
        "key_id",
        "key_name",
        "key_status_at_event",
        "account_name",
        "account_group_id_at_event",
        "route_strategy_at_event",
        "endpoint",
        "status_code",
        "upstream_headers_ms",
        "post_headers_body_ms",
        "first_sse_write_ms",
        "stream_finish_ms",
        "stream_completed_cleanly",
        "downstream_disconnect",
        "final_event_type",
        "bytes_streamed",
        "quota_failover_count",
        "same_account_retry_count",
        "same_account_retry_delay_ms",
        "same_account_retry_reasons_json",
        "input_uncached_tokens",
        "input_cached_tokens",
        "output_tokens",
        "billable_tokens",
        "credit_usage",
        "usage_missing",
        "credit_usage_missing",
        "route_resolve_ms",
        "route_snapshot_ms",
        "route_account_views_ms",
        "rpm_normalize_ms",
        "harness_id",
        "harness_signature",
        "harness_tool_count",
    ] {
        assert!(sql.contains(column), "missing column {column}");
    }
    assert!(!lower.contains(" join "));
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_repository_persists_usage_events_with_default_feature() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-duckdb-repository", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let db_path = root.join("usage.duckdb");
    let repo = super::DuckDbUsageRepository::open_path(&db_path).expect("open duckdb usage db");
    let mut event = test_usage_event();
    event.routing_diagnostics_json = Some(r#"{"route":"diagnostic"}"#.to_string());
    event.last_message_content = Some("x".repeat(4096));

    repo.append_usage_event(&event)
        .await
        .expect("append duckdb usage event");

    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some(event.key_id.clone()),
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 10,
            offset: 0,
        })
        .await
        .expect("list duckdb usage events");
    assert_eq!(page.total, 1);
    assert_eq!(page.events.len(), 1);
    assert_usage_event_summary_round_trips(&page.events[0], &event);
    assert_eq!(page.events[0].request_headers_json, "{}");
    assert_eq!(
        page.events[0].routing_diagnostics_json,
        Some(r#"{"route":"diagnostic"}"#.to_string())
    );
    assert_eq!(page.events[0].last_message_content, None);
    assert_eq!(page.events[0].client_request_body_json, None);
    assert_eq!(page.events[0].upstream_request_body_json, None);
    assert_eq!(page.events[0].full_request_json, None);

    let detail = repo
        .get_usage_event(&event.event_id)
        .await
        .expect("get duckdb usage event")
        .expect("duckdb usage event exists");
    assert_usage_event_round_trips(&detail, &event);

    let chart = repo
        .usage_chart_points(&event.key_id, event.created_at_ms, 60_000, 1)
        .await
        .expect("query duckdb usage chart");
    assert_eq!(chart.len(), 1);
    assert_eq!(chart[0].bucket_start_ms, event.created_at_ms);
    assert_eq!(chart[0].tokens, 40);

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_single_repository_keeps_writer_open_between_appends() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-duckdb-single-writer", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let db_path = root.join("usage.duckdb");
    let repo = super::DuckDbUsageRepository::open_path(&db_path).expect("open duckdb usage db");

    let mut first = test_usage_event();
    first.event_id = "single-writer-first".to_string();
    first.created_at_ms = 1_700_000_000_000;
    repo.append_usage_event(&first)
        .await
        .expect("append first usage event");

    let wal_path = match repo.inner.as_ref() {
        super::DuckDbUsageRepositoryInner::Single {
            state, ..
        } => {
            let state = state.lock().expect("lock single duckdb state");
            assert!(
                state.writer.is_some(),
                "single-file repository should keep the writer open after append"
            );
            super::duckdb_wal_path(&state.path)
        },
        _ => panic!("expected single repository"),
    };
    assert!(wal_path.exists(), "single-file WAL should remain present while the writer stays open");

    let mut second = test_usage_event();
    second.event_id = "single-writer-second".to_string();
    second.created_at_ms = 1_700_000_060_000;
    repo.append_usage_event(&second)
        .await
        .expect("append second usage event");

    match repo.inner.as_ref() {
        super::DuckDbUsageRepositoryInner::Single {
            state, ..
        } => {
            let state = state.lock().expect("lock single duckdb state");
            assert!(
                state.writer.is_some(),
                "single-file repository should reuse the persistent writer"
            );
        },
        _ => panic!("expected single repository"),
    }
    assert!(wal_path.exists(), "single-file WAL should still be present after the second append");

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[test]
fn duckdb_usage_connection_config_formats_runtime_limits() {
    let config = super::DuckDbUsageConnectionConfig {
        memory_limit_mib: 1024,
        checkpoint_threshold_mib: 32,
    };
    let sql = super::duckdb_usage_connection_sql(&config, "/tmp/staticflow-duckdb");

    assert!(sql.contains("SET memory_limit='1024MB'"));
    assert!(sql.contains("SET checkpoint_threshold='32MB'"));
    assert!(sql.contains("SET TimeZone='UTC'"));
}

#[cfg(feature = "duckdb-runtime")]
#[test]
fn duckdb_compact_connection_config_uses_runtime_memory_limit() {
    let sql = super::duckdb_compact_connection_sql(
        super::DuckDbUsageConnectionConfig {
            memory_limit_mib: 2048,
            checkpoint_threshold_mib: 16,
        },
        "/tmp/staticflow-duckdb-compact",
    );

    assert!(sql.contains("SET memory_limit='2048MB'"));
    assert!(sql.contains("SET max_temp_directory_size='8GB'"));
    assert!(sql.contains("SET TimeZone='UTC'"));
}

#[cfg(feature = "duckdb-runtime")]
#[test]
fn tiered_active_writer_uses_runtime_checkpoint_threshold_directly() {
    let config = super::DuckDbUsageConnectionConfig {
        memory_limit_mib: 1024,
        checkpoint_threshold_mib: 8,
    };
    assert_eq!(config.memory_limit_mib, 1024);
    assert_eq!(config.checkpoint_threshold_mib, 8);
}

#[cfg(feature = "duckdb-runtime")]
#[test]
fn tiered_usage_detail_store_rejects_non_file_backends() {
    let err = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: std::env::temp_dir().join("llm-access-active-reject-remote"),
        archive_dir: std::env::temp_dir().join("llm-access-archive-reject-remote"),
        rollover_bytes: u64::MAX,
        details_dir: Some(std::path::PathBuf::from("s3://should-not-work")),
    })
    .expect_err("non-local details dir must fail");

    assert!(err.to_string().contains("local filesystem path"));
}

#[cfg(feature = "duckdb-runtime")]
#[test]
fn tiered_usage_detail_prune_removes_only_expired_day_buckets() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-detail-retention-buckets", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create detail retention test directory");
    let config = super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: u64::MAX,
        details_dir: Some(details_store_dir(&root)),
    };
    let now_ms = 1_700_864_000_000;
    let day_ms = 86_400_000;
    let expired_day = details_store_dir(&root)
        .join("packs/kiro")
        .join(super::archive_segment_bucket_dir(now_ms - 8 * day_ms));
    let retained_day = details_store_dir(&root)
        .join("packs/kiro")
        .join(super::archive_segment_bucket_dir(now_ms - 2 * day_ms));
    std::fs::create_dir_all(&expired_day).expect("create expired detail day");
    std::fs::create_dir_all(&retained_day).expect("create retained detail day");
    std::fs::write(expired_day.join("expired.detailpack-v1"), b"expired")
        .expect("write expired detail pack");
    std::fs::write(retained_day.join("retained.detailpack-v1"), b"retained")
        .expect("write retained detail pack");

    let (deleted_files, deleted_dirs) = super::prune_expired_detail_day_buckets(
        &config,
        super::usage_analytics_retention_cutoff_ms(now_ms, 7),
    )
    .expect("prune detail day buckets");

    assert_eq!(deleted_files, 1);
    assert!(deleted_dirs >= 1);
    assert!(!expired_day.exists());
    assert!(retained_day.exists());

    std::fs::remove_dir_all(&root).expect("cleanup detail retention test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_repository_persists_usage_event_batches() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-duckdb-batch-repository", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let db_path = root.join("usage.duckdb");
    let repo = super::DuckDbUsageRepository::open_path(&db_path).expect("open duckdb usage db");
    let mut first = test_usage_event();
    first.event_id = "batch-first".to_string();
    let mut second = test_usage_event();
    second.event_id = "batch-second".to_string();
    second.created_at_ms = second.created_at_ms.saturating_add(1);

    repo.append_usage_events(&[first.clone(), second.clone()])
        .await
        .expect("append duckdb usage event batch");

    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some(first.key_id.clone()),
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 10,
            offset: 0,
        })
        .await
        .expect("list duckdb usage events");
    assert_eq!(page.total, 2);
    assert_eq!(page.events.len(), 2);
    assert_usage_event_summary_round_trips(&page.events[0], &second);
    assert_usage_event_summary_round_trips(&page.events[1], &first);

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_repository_append_usage_events_ignores_segment_local_duplicates() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-dedup-batch-repository", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let db_path = root.join("usage.duckdb");
    let repo = super::DuckDbUsageRepository::open_path(&db_path).expect("open duckdb usage db");

    let mut existing = test_usage_event();
    existing.event_id = "dedup-existing".to_string();
    repo.append_usage_event(&existing)
        .await
        .expect("append existing event");

    let mut first_new = test_usage_event();
    first_new.event_id = "dedup-new-first".to_string();
    first_new.created_at_ms = first_new.created_at_ms.saturating_add(1);
    let mut second_new = test_usage_event();
    second_new.event_id = "dedup-new-second".to_string();
    second_new.created_at_ms = second_new.created_at_ms.saturating_add(2);

    repo.append_usage_events(&[
        existing.clone(),
        first_new.clone(),
        first_new.clone(),
        second_new.clone(),
    ])
    .await
    .expect("append deduplicated batch");

    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some(existing.key_id.clone()),
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 10,
            offset: 0,
        })
        .await
        .expect("list deduplicated page");
    assert_eq!(page.total, 3);

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_repository_separates_detail_payloads_from_usage_fact_rows() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-detail-split", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: u64::MAX,
        details_dir: Some(details_store_dir(&root)),
    })
    .expect("open tiered duckdb usage db");
    let mut event = test_usage_event();
    event.client_request_body_json = None;
    event.upstream_request_body_json = None;
    event.full_request_json = None;

    repo.append_usage_event(&event)
        .await
        .expect("append duckdb usage event");

    let db_path = match repo.inner.as_ref() {
        super::DuckDbUsageRepositoryInner::Tiered {
            state, ..
        } => state.lock().expect("lock tiered state").active_path.clone(),
        _ => panic!("expected tiered repository"),
    };

    let conn =
        super::DuckDbUsageRepository::open_read_only_conn(&db_path).expect("open read-only db");
    let fact_row = conn
        .query_row(
            "SELECT request_headers_json, routing_diagnostics_json, last_message_content,
                    detail_object_payload_present, upstream_request_method,
                    upstream_request_url, upstream_request_headers_json
             FROM usage_events WHERE event_id = ?1",
            [&event.event_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, bool>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, Option<String>>(6)?,
                ))
            },
        )
        .expect("read fact row");
    assert_eq!(fact_row.0, event.request_headers_json);
    assert_eq!(fact_row.1, event.routing_diagnostics_json);
    assert_eq!(fact_row.2, event.last_message_content);
    assert!(!fact_row.3);
    assert_eq!(fact_row.4, event.upstream_request.method);
    assert_eq!(fact_row.5, event.upstream_request.url);
    assert_eq!(fact_row.6, event.upstream_request.headers_json);
    assert!(!legacy_details_store_object_path(&root, &event).exists());

    let detail = repo
        .get_usage_event(&event.event_id)
        .await
        .expect("get usage event detail")
        .expect("usage event exists");
    assert_usage_event_light_detail_round_trips(&detail, &event);

    let mut heavy = event.clone();
    heavy.event_id = "duckdb-test-event-heavy".to_string();
    heavy.client_request_body_json = Some(r#"{"client":true}"#.to_string().into());
    heavy.upstream_request_body_json = Some(r#"{"upstream":true}"#.to_string().into());
    heavy.full_request_json = Some(r#"{"full":true}"#.to_string().into());
    repo.append_usage_event(&heavy)
        .await
        .expect("append heavy duckdb usage event");
    let conn =
        super::DuckDbUsageRepository::open_read_only_conn(&db_path).expect("reopen read-only db");
    let detail_pack_path = conn
        .query_row(
            "SELECT detail_object_path FROM usage_events WHERE event_id = ?1",
            [&heavy.event_id],
            |row| row.get::<_, Option<String>>(0),
        )
        .expect("read heavy detail pack path")
        .expect("heavy event detail pack path");
    assert!(root.join("usage-details").join(detail_pack_path).exists());
    assert!(!legacy_details_store_object_path(&root, &heavy).exists());

    let small = repo
        .inspect_usage_event(&heavy.event_id)
        .await
        .expect("inspect short event")
        .expect("short event");
    assert!(!small.payload_deferred);
    assert_usage_event_detail_payloads(&small.event, &heavy);

    let mut large = heavy.clone();
    large.event_id = "inspect-active".into();
    large.full_request_json = Some("payload ☁".repeat(65_536).into());
    repo.append_usage_event(&large)
        .await
        .expect("write large active record");
    let trace = repo
        .inspect_usage_event(&large.event_id)
        .await
        .expect("inspect active record")
        .expect("active event");
    assert!(trace.payload_deferred);
    assert_eq!(trace.event.routing_diagnostics_json, large.routing_diagnostics_json);
    assert!(trace.event.client_request_body_json.is_none());
    assert!(trace.event.upstream_request_body_json.is_none());
    assert!(trace.event.full_request_json.is_none());
    assert!(trace.event.response_body.is_none());
    let complete = repo
        .get_usage_event(&large.event_id)
        .await
        .expect("load")
        .expect("stored");
    assert_usage_event_detail_payloads(&complete, &large);

    let heavy_detail = repo
        .get_usage_event(&heavy.event_id)
        .await
        .expect("get heavy usage event detail")
        .expect("heavy usage event exists");
    assert_usage_event_round_trips(&heavy_detail, &heavy);
    assert_usage_event_detail_payloads(&heavy_detail, &heavy);

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_repository_writes_heavy_detail_payloads_into_shared_pack() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-detail-pack", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: u64::MAX,
        details_dir: Some(details_store_dir(&root)),
    })
    .expect("open tiered duckdb usage db");

    let mut first = test_usage_event();
    first.event_id = "duckdb-test-pack-first".to_string();
    first.client_request_body_json = Some(r#"{"client":1}"#.to_string().into());
    first.upstream_request_body_json = Some(r#"{"upstream":1}"#.to_string().into());
    first.full_request_json = Some(r#"{"full":1}"#.to_string().into());
    let mut second = test_usage_event();
    second.event_id = "duckdb-test-pack-second".to_string();
    second.client_request_body_json = Some(r#"{"client":2}"#.to_string().into());
    second.upstream_request_body_json = Some(r#"{"upstream":2}"#.to_string().into());
    second.full_request_json = Some(r#"{"full":2}"#.to_string().into());

    repo.append_usage_events(&[first.clone(), second.clone()])
        .await
        .expect("append packed detail events");

    let db_path = match repo.inner.as_ref() {
        super::DuckDbUsageRepositoryInner::Tiered {
            state, ..
        } => state.lock().expect("lock tiered state").active_path.clone(),
        _ => panic!("expected tiered repository"),
    };
    let conn =
        super::DuckDbUsageRepository::open_read_only_conn(&db_path).expect("open read-only db");
    let detail_refs = conn
        .prepare(
            "SELECT detail_object_path, detail_object_offset, detail_object_length,
                    detail_object_sha256
             FROM usage_events
             WHERE event_id IN (?1, ?2)
             ORDER BY event_id",
        )
        .expect("prepare detail refs")
        .query_map([&first.event_id, &second.event_id], |row| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, Option<i64>>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, Option<String>>(3)?,
            ))
        })
        .expect("query detail refs")
        .collect::<Result<Vec<_>, _>>()
        .expect("collect detail refs");
    assert_eq!(detail_refs.len(), 2);
    let first_ref = &detail_refs[0];
    let second_ref = &detail_refs[1];
    assert_eq!(first_ref.0, second_ref.0);
    assert_ne!(first_ref.1, second_ref.1);
    assert!(first_ref.2.expect("first length") > 0);
    assert!(second_ref.2.expect("second length") > 0);
    assert!(first_ref
        .3
        .as_deref()
        .is_some_and(|value| !value.is_empty()));
    assert!(second_ref
        .3
        .as_deref()
        .is_some_and(|value| !value.is_empty()));
    let pack_path = root
        .join("usage-details")
        .join(first_ref.0.as_deref().expect("detail pack path"));
    assert!(pack_path.exists(), "detail pack should exist at {}", pack_path.display());
    assert!(!legacy_details_store_object_path(&root, &first).exists());
    assert!(!legacy_details_store_object_path(&root, &second).exists());

    let first_detail = repo
        .get_usage_event(&first.event_id)
        .await
        .expect("get first detail")
        .expect("first event exists");
    let second_detail = repo
        .get_usage_event(&second.event_id)
        .await
        .expect("get second detail")
        .expect("second event exists");
    assert_usage_event_detail_payloads(&first_detail, &first);
    assert_usage_event_detail_payloads(&second_detail, &second);

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_repository_returns_empty_payloads_when_external_detail_pack_is_missing() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-missing-detail-pack", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: u64::MAX,
        details_dir: Some(details_store_dir(&root)),
    })
    .expect("open tiered duckdb usage db");
    let mut event = test_usage_event();
    event.event_id = "duckdb-test-missing-pack".to_string();
    event.client_request_body_json = Some(r#"{"client":true}"#.to_string().into());
    event.upstream_request_body_json = Some(r#"{"upstream":true}"#.to_string().into());
    event.full_request_json = Some(r#"{"full":true}"#.to_string().into());

    repo.append_usage_event(&event)
        .await
        .expect("append packed detail event");
    std::fs::remove_dir_all(root.join("usage-details")).expect("remove detail pack directory");

    let detail = repo
        .get_usage_event(&event.event_id)
        .await
        .expect("get detail after pack deletion")
        .expect("event exists");
    assert_usage_event_light_detail_round_trips(&detail, &event);

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_repository_uses_detail_ref_even_when_payload_present_flag_is_false() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-false-detail-flag", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: u64::MAX,
        details_dir: Some(details_store_dir(&root)),
    })
    .expect("open tiered duckdb usage db");
    let mut event = test_usage_event();
    event.event_id = "duckdb-test-false-detail-flag".to_string();
    event.client_request_body_json = Some(r#"{"client":true}"#.to_string().into());
    event.upstream_request_body_json = Some(r#"{"upstream":true}"#.to_string().into());
    event.full_request_json = Some(r#"{"full":true}"#.to_string().into());

    repo.append_usage_event(&event)
        .await
        .expect("append packed detail event");

    let db_path = match repo.inner.as_ref() {
        super::DuckDbUsageRepositoryInner::Tiered {
            state, ..
        } => state.lock().expect("lock tiered state").active_path.clone(),
        _ => panic!("expected tiered repository"),
    };
    let conn =
        duckdb::Connection::open(&db_path).expect("open active duckdb for detail flag update");
    conn.execute(
        "UPDATE usage_events
         SET detail_object_payload_present = false
         WHERE event_id = ?1",
        [&event.event_id],
    )
    .expect("force false detail payload flag");
    conn.execute_batch("CHECKPOINT;")
        .expect("checkpoint active duckdb after detail flag update");

    let detail = repo
        .get_usage_event(&event.event_id)
        .await
        .expect("get detail after false detail payload flag")
        .expect("event exists");
    assert_usage_event_detail_payloads(&detail, &event);

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_repository_round_trips_error_payloads_in_usage_detail() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-error-detail", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: u64::MAX,
        details_dir: Some(details_store_dir(&root)),
    })
    .expect("open tiered duckdb usage db");
    let mut event = test_usage_event();
    event.client_request_body_json = None;
    event.upstream_request_body_json = None;
    event.full_request_json = None;
    event.error_message = Some(
        "400 Bedrock error message: A text block must be included when using documents."
            .to_string(),
    );
    event.error_class = Some("cyber_policy".to_string());
    event.session_blocked = true;
    event.response_image_count = Some(3);
    event.error_body = Some(
        r#"{"error":{"message":"A text block must be included when using documents."}}"#
            .to_string(),
    );

    repo.append_usage_event(&event)
        .await
        .expect("append duckdb usage event");

    let detail = repo
        .get_usage_event(&event.event_id)
        .await
        .expect("get usage event detail")
        .expect("usage event detail exists");
    assert_usage_event_detail_payloads(&detail, &event);
    assert_eq!(detail.error_class.as_deref(), Some("cyber_policy"));
    assert!(detail.session_blocked);
    assert_eq!(detail.response_image_count, Some(3));

    // The classification and inline error message must also be readable from
    // the lightweight summary/list query without opening the detail view.
    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some(event.key_id.clone()),
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 10,
            offset: 0,
        })
        .await
        .expect("list usage events");
    let listed = page
        .events
        .iter()
        .find(|candidate| candidate.event_id == event.event_id)
        .expect("inserted event present in usage list");
    assert_eq!(listed.error_message.as_deref(), event.error_message.as_deref());
    assert_eq!(listed.error_class.as_deref(), Some("cyber_policy"));
    assert!(listed.session_blocked);
    assert_eq!(listed.response_image_count, Some(3));

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[test]
fn usage_detail_store_recomputes_payload_present_from_payloads() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-detail-pack-flag-recompute", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create detail pack flag recompute directory");
    let detail_store = super::UsageEventDetailStore::from_dir(&details_store_dir(&root))
        .expect("open detail store")
        .expect("detail store configured");
    let mut event = test_usage_event();
    event.event_id = "duckdb-test-detail-pack-flag-recompute".to_string();
    event.client_request_body_json = Some(r#"{"client":true}"#.to_string().into());
    event.upstream_request_body_json = Some(r#"{"upstream":true}"#.to_string().into());
    event.full_request_json = Some(r#"{"full":true}"#.to_string().into());
    let mut row = super::UsageEventRow::from_usage_event(&event);
    row.detail_object_payload_present = false;

    let pack = detail_store
        .prepare_pack(std::slice::from_mut(&mut row))
        .expect("prepare detail pack")
        .expect("detail pack should be written");

    assert!(row.detail_object_payload_present);
    assert_eq!(row.detail_object_path.as_deref(), Some(pack.relative_path.as_str()));
    assert!(row.detail_object_offset.is_some());
    assert!(row.detail_object_length.is_some());
    assert!(row
        .detail_object_sha256
        .as_deref()
        .is_some_and(|value| !value.is_empty()));

    std::fs::remove_dir_all(&root).expect("cleanup detail pack flag recompute directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_repository_summarizes_key_usage_rollups() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-key-rollups", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let db_path = root.join("usage.duckdb");
    let repo = super::DuckDbUsageRepository::open_path(&db_path).expect("open duckdb usage db");
    let mut first = test_usage_event();
    first.event_id = "rollup-first".to_string();
    first.created_at_ms = 1_700_000_000_000;
    first.credit_usage = Some("0.5".to_string());
    let mut second = test_usage_event();
    second.event_id = "rollup-second".to_string();
    second.created_at_ms = 1_700_000_060_000;
    second.credit_usage = Some("0.25".to_string());
    second.credit_usage_missing = true;

    repo.append_usage_events(&[first.clone(), second.clone()])
        .await
        .expect("append duckdb usage event batch");

    let rollups = repo
        .key_usage_rollups()
        .await
        .expect("summarize key usage rollups");

    assert_eq!(rollups.len(), 1);
    assert_eq!(rollups[0].key_id, first.key_id);
    assert_eq!(rollups[0].input_uncached_tokens, 20);
    assert_eq!(rollups[0].input_cached_tokens, 40);
    assert_eq!(rollups[0].output_tokens, 60);
    assert_eq!(rollups[0].billable_tokens, 80);
    assert_eq!(rollups[0].credit_total, "0.75");
    assert_eq!(rollups[0].credit_missing_events, 1);
    assert_eq!(rollups[0].last_used_at_ms, Some(second.created_at_ms));

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_repository_lists_usage_events_newest_first_from_append_order() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-append-order", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let db_path = root.join("usage.duckdb");
    let repo = super::DuckDbUsageRepository::open_path(&db_path).expect("open duckdb usage db");
    let mut first = test_usage_event();
    first.event_id = "append-first".to_string();
    first.created_at_ms = 1_700_000_000_000;
    let mut second = test_usage_event();
    second.event_id = "append-second".to_string();
    second.created_at_ms = 1_700_000_060_000;

    repo.append_usage_event(&first)
        .await
        .expect("append first duckdb usage event");
    repo.append_usage_event(&second)
        .await
        .expect("append second duckdb usage event");

    let first_page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some(first.key_id.clone()),
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 1,
            offset: 0,
        })
        .await
        .expect("list first page");
    assert_eq!(first_page.total, 2);
    assert_eq!(first_page.offset, 0);
    assert_eq!(first_page.limit, 1);
    assert!(first_page.has_more);
    assert_eq!(first_page.events[0].event_id, second.event_id);

    let second_page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some(first.key_id.clone()),
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 1,
            offset: 1,
        })
        .await
        .expect("list second page");
    assert_eq!(second_page.total, 2);
    assert_eq!(second_page.offset, 1);
    assert_eq!(second_page.limit, 1);
    assert!(!second_page.has_more);
    assert_eq!(second_page.events[0].event_id, first.event_id);

    let time_filtered_page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some(first.key_id.clone()),
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: Some(second.created_at_ms),
            end_ms: Some(second.created_at_ms.saturating_add(1)),
            limit: 10,
            offset: 0,
        })
        .await
        .expect("list time-filtered page");
    assert_eq!(time_filtered_page.total, 1);
    assert_eq!(time_filtered_page.events.len(), 1);
    assert_eq!(time_filtered_page.events[0].event_id, second.event_id);

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_repository_clamps_online_usage_event_pages() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-online-page-clamp", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let db_path = root.join("usage.duckdb");
    let repo = super::DuckDbUsageRepository::open_path(&db_path).expect("open duckdb usage db");

    for index in 0..25 {
        let mut event = test_usage_event();
        event.event_id = format!("online-clamp-{index:02}");
        event.created_at_ms = 1_700_000_000_000 + i64::from(index);
        repo.append_usage_event(&event)
            .await
            .expect("append duckdb usage event");
    }

    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: None,
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 500,
            offset: 1_000,
        })
        .await
        .expect("list clamped page");

    assert_eq!(page.limit, super::USAGE_EVENT_PAGE_MAX_LIMIT);
    assert_eq!(page.offset, 1_000);
    assert_eq!(page.total, 25);
    assert!(page.events.is_empty());
    assert!(!page.has_more);

    let first_page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: None,
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 500,
            offset: 0,
        })
        .await
        .expect("list first clamped page");
    assert_eq!(first_page.limit, super::USAGE_EVENT_PAGE_MAX_LIMIT);
    assert_eq!(first_page.total, 25);
    assert_eq!(first_page.events.len(), 25);
    assert!(!first_page.has_more);
    assert_eq!(first_page.events[0].event_id, "online-clamp-24");

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn list_usage_events_supports_offsets_beyond_two_hundred() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-usage-online-offset", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let db_path = root.join("usage.duckdb");
    let repo = super::DuckDbUsageRepository::open_path(&db_path).expect("open duckdb usage db");

    for index in 0..260 {
        let mut event = test_usage_event();
        event.event_id = format!("offset-page-{index:03}");
        event.created_at_ms = 1_700_100_000_000 + i64::from(index);
        repo.append_usage_event(&event)
            .await
            .expect("append duckdb usage event");
    }

    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: None,
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 20,
            offset: 220,
        })
        .await
        .expect("list usage page after offset two hundred");

    assert_eq!(page.total, 260);
    assert_eq!(page.offset, 220);
    assert_eq!(page.limit, 20);
    assert_eq!(page.events.len(), 20);
    assert!(page.has_more);
    assert_eq!(page.events[0].event_id, "offset-page-039");
    assert_eq!(page.events[19].event_id, "offset-page-020");

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn list_usage_events_returns_full_totals_for_filtered_result_set() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-usage-filtered-totals", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let db_path = root.join("usage.duckdb");
    let repo = super::DuckDbUsageRepository::open_path(&db_path).expect("open duckdb usage db");

    let mut first = test_usage_event();
    first.event_id = "filtered-totals-1".to_string();
    first.created_at_ms = 1_700_200_000_000;
    first.provider_type = ProviderType::Codex;
    first.protocol_family = ProtocolFamily::OpenAi;
    first.key_id = "key-filtered".to_string();
    first.account_name = Some("account-a".to_string());
    first.endpoint = "/v1/responses".to_string();
    first.model = Some("gpt-5.4".to_string());
    first.status_code = 200;
    first.input_uncached_tokens = 11;
    first.input_cached_tokens = 7;
    first.output_tokens = 5;
    first.billable_tokens = 16;
    repo.append_usage_event(&first)
        .await
        .expect("append first filtered event");

    let mut second = first.clone();
    second.event_id = "filtered-totals-2".to_string();
    second.created_at_ms += 1_000;
    second.input_uncached_tokens = 19;
    second.input_cached_tokens = 13;
    second.output_tokens = 17;
    second.billable_tokens = 36;
    repo.append_usage_event(&second)
        .await
        .expect("append second filtered event");

    let mut non_matching = first.clone();
    non_matching.event_id = "filtered-totals-3".to_string();
    non_matching.created_at_ms += 2_000;
    non_matching.account_name = Some("account-b".to_string());
    non_matching.endpoint = "/v1/chat/completions".to_string();
    non_matching.model = Some("gpt-5.5".to_string());
    non_matching.status_code = 524;
    non_matching.input_uncached_tokens = 100;
    non_matching.input_cached_tokens = 100;
    non_matching.output_tokens = 100;
    non_matching.billable_tokens = 200;
    repo.append_usage_event(&non_matching)
        .await
        .expect("append non matching event");

    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some("key-filtered".to_string()),
            provider_type: Some("codex".to_string()),
            model: Some("gpt-5.4".to_string()),
            account_name: Some("account-a".to_string()),
            endpoint: Some("/v1/responses".to_string()),
            status_code: Some(200),
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 1,
            offset: 0,
        })
        .await
        .expect("list filtered usage page");

    assert_eq!(page.total, 2);
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].event_id, second.event_id);
    assert_eq!(page.totals.event_count, 2);
    assert_eq!(
        page.totals.input_uncached_tokens,
        (first.input_uncached_tokens + second.input_uncached_tokens) as u64
    );
    assert_eq!(
        page.totals.input_cached_tokens,
        (first.input_cached_tokens + second.input_cached_tokens) as u64
    );
    assert_eq!(page.totals.output_tokens, (first.output_tokens + second.output_tokens) as u64);
    assert_eq!(
        page.totals.billable_tokens,
        (first.billable_tokens + second.billable_tokens) as u64
    );

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn list_usage_events_supports_status_kind_buckets() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-usage-status-kind", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let db_path = root.join("usage.duckdb");
    let repo = super::DuckDbUsageRepository::open_path(&db_path).expect("open duckdb usage db");

    let mut ok_event = test_usage_event();
    ok_event.event_id = "status-kind-ok".to_string();
    ok_event.created_at_ms = 1_700_300_000_000;
    ok_event.key_id = "status-kind-key".to_string();
    ok_event.status_code = 200;
    ok_event.billable_tokens = 10;
    repo.append_usage_event(&ok_event)
        .await
        .expect("append ok usage event");

    let mut error_event = ok_event.clone();
    error_event.event_id = "status-kind-error".to_string();
    error_event.created_at_ms += 1_000;
    error_event.status_code = 524;
    error_event.billable_tokens = 25;
    repo.append_usage_event(&error_event)
        .await
        .expect("append non-ok usage event");

    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some("status-kind-key".to_string()),
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: Some(UsageEventStatusKind::NonOk),
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 10,
            offset: 0,
        })
        .await
        .expect("list usage events filtered by status kind");

    assert_eq!(page.total, 1);
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].event_id, error_event.event_id);
    assert_eq!(page.events[0].status_code, 524);
    assert_eq!(page.totals.event_count, 1);
    assert_eq!(page.totals.billable_tokens, error_event.billable_tokens as u64);

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn list_usage_filter_options_respects_scope_but_not_self_filter() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-usage-filter-options-scope", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let db_path = root.join("usage.duckdb");
    let repo = super::DuckDbUsageRepository::open_path(&db_path).expect("open duckdb usage db");

    let mut first = test_usage_event();
    first.event_id = "filter-options-first".to_string();
    first.created_at_ms = 1_700_400_000_000;
    first.key_id = "filter-options-key".to_string();
    first.model = Some("gpt-5.4".to_string());
    first.account_name = Some("account-a".to_string());
    first.endpoint = "/v1/responses".to_string();
    first.status_code = 200;
    repo.append_usage_event(&first)
        .await
        .expect("append first filter-options event");

    let mut second = first.clone();
    second.event_id = "filter-options-second".to_string();
    second.created_at_ms += 1_000;
    second.model = Some("gpt-5.5".to_string());
    second.account_name = Some("account-b".to_string());
    second.endpoint = "/v1/chat/completions".to_string();
    second.status_code = 524;
    repo.append_usage_event(&second)
        .await
        .expect("append second filter-options event");

    let options = repo
        .list_usage_filter_options(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some("filter-options-key".to_string()),
            provider_type: None,
            model: Some("gpt-5.4".to_string()),
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 20,
            offset: 0,
        })
        .await
        .expect("list usage filter options");

    assert_eq!(options.models, vec!["gpt-5.4".to_string(), "gpt-5.5".to_string()]);
    assert_eq!(options.accounts, vec!["account-a".to_string()]);
    assert_eq!(options.endpoints, vec!["/v1/responses".to_string()]);

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[test]
fn tiered_usage_page_plan_skips_whole_sources_and_fetches_only_page_rows() {
    let plan = super::plan_tiered_usage_page_fetches([50, 80, 80], 55, 20);

    assert_eq!(plan, vec![super::TieredUsagePageFetch {
        partition_index: 1,
        local_newest_offset: 5,
        limit: 20,
    }]);

    let cross_partition_plan = super::plan_tiered_usage_page_fetches([5, 10], 3, 10);
    assert_eq!(cross_partition_plan, vec![
        super::TieredUsagePageFetch {
            partition_index: 0,
            local_newest_offset: 3,
            limit: 2,
        },
        super::TieredUsagePageFetch {
            partition_index: 1,
            local_newest_offset: 0,
            limit: 8,
        },
    ]);
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_tiered_repository_rolls_over_without_blocking_active_appends() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-tiered-rollover", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create tiered duckdb test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: Some(details_store_dir(&root)),
    })
    .expect("open tiered duckdb usage db");
    let mut first = test_usage_event();
    first.event_id = "tiered-archived-first".to_string();
    first.created_at_ms = 1_700_000_000_000;
    first.last_message_content = Some("archived detail".repeat(128));
    first.client_request_body_json = None;
    first.upstream_request_body_json = None;
    first.full_request_json = None;
    first.error_message = Some("session permanently blocked by cyber policy".to_string());
    first.error_class = Some("cyber_policy".to_string());
    first.session_blocked = true;
    let mut second = test_usage_event();
    second.event_id = "tiered-active-second".to_string();
    second.created_at_ms = 1_700_000_060_000;

    repo.append_usage_event(&first)
        .await
        .expect("append first tiered usage event");
    repo.append_usage_event(&second)
        .await
        .expect("append second tiered usage event after rollover");

    wait_for_archived_duckdb_file_count(&root.join("archive"), 2).await;

    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some(first.key_id.clone()),
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 10,
            offset: 0,
        })
        .await
        .expect("list tiered usage events");
    assert_eq!(page.total, 2);
    assert_eq!(page.events.len(), 2);
    assert_eq!(page.events[0].event_id, second.event_id);
    assert_eq!(page.events[1].event_id, first.event_id);

    let second_page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some(first.key_id.clone()),
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 1,
            offset: 1,
        })
        .await
        .expect("list second tiered usage page");
    assert_eq!(second_page.total, 2);
    assert_eq!(second_page.events.len(), 1);
    assert_eq!(second_page.events[0].event_id, first.event_id);
    assert_eq!(second_page.events[0].error_message.as_deref(), first.error_message.as_deref());
    assert_eq!(second_page.events[0].error_class.as_deref(), first.error_class.as_deref());
    assert!(second_page.events[0].session_blocked);
    assert!(!second_page.has_more);

    let archived_detail = repo
        .get_usage_event(&first.event_id)
        .await
        .expect("get archived tiered usage event")
        .expect("archived tiered event exists");
    assert_usage_event_light_detail_round_trips(&archived_detail, &first);
    assert!(!legacy_details_store_object_path(&root, &first).exists());

    std::fs::remove_dir_all(&root).expect("cleanup tiered duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_tiered_repository_preserves_heavy_detail_payloads_after_rollover() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-tiered-heavy-rollover", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create tiered duckdb test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: Some(details_store_dir(&root)),
    })
    .expect("open tiered duckdb usage db");

    let mut first = test_usage_event();
    first.event_id = "tiered-heavy-archived-first".to_string();
    first.created_at_ms = 1_700_000_000_000;
    first.client_request_body_json = Some(r#"{"client":1}"#.to_string().into());
    first.upstream_request_body_json = Some(r#"{"upstream":1}"#.to_string().into());
    first.full_request_json = Some(r#"{"full":1}"#.repeat(8192).into());

    let mut second = test_usage_event();
    second.event_id = "tiered-heavy-active-second".to_string();
    second.created_at_ms = 1_700_000_060_000;
    second.client_request_body_json = None;
    second.upstream_request_body_json = None;
    second.full_request_json = None;

    repo.append_usage_event(&first)
        .await
        .expect("append first tiered heavy usage event");
    repo.append_usage_event(&second)
        .await
        .expect("append second tiered usage event after rollover");

    wait_for_archived_duckdb_file_count(&root.join("archive"), 2).await;

    let trace = repo
        .inspect_usage_event(&first.event_id)
        .await
        .expect("inspect archived record")
        .expect("stored archived event");
    assert!(trace.payload_deferred);
    assert!(trace.event.full_request_json.is_none());
    assert_eq!(trace.event.routing_diagnostics_json, first.routing_diagnostics_json);
    let archived_detail = repo
        .get_usage_event(&first.event_id)
        .await
        .expect("get archived tiered heavy usage event")
        .expect("archived tiered heavy event exists");
    assert_usage_event_round_trips(&archived_detail, &first);
    assert_usage_event_detail_payloads(&archived_detail, &first);

    std::fs::remove_dir_all(&root).expect("cleanup tiered duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_tiered_repository_reads_legacy_archives_without_stream_columns() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-legacy-archive-schema", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("archive")).expect("create archive dir");
    let config = super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: Some(details_store_dir(&root)),
    };
    std::fs::create_dir_all(&config.active_dir).expect("create active dir");
    super::initialize_tiered_catalog(&config).expect("initialize tiered catalog");
    let archive_path = archived_segment_path_for_timestamp(
        &config,
        "usage-legacy-archive-000001",
        1_700_000_000_000,
    );
    create_legacy_usage_archive_without_stream_columns(&archive_path);
    let stats = super::collect_segment_stats(&archive_path).expect("collect legacy stats");
    let size_bytes = std::fs::metadata(&archive_path)
        .expect("legacy archive metadata")
        .len();
    let catalog_backend = test_catalog_backend(&config);
    super::publish_segment_catalog(
        &catalog_backend,
        "usage-legacy-archive-000001",
        &archive_path,
        &stats,
        size_bytes,
    )
    .expect("publish legacy catalog");

    let repo =
        super::DuckDbUsageRepository::open_tiered(config).expect("open tiered duckdb usage db");
    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some("key-duckdb".to_string()),
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 10,
            offset: 0,
        })
        .await
        .expect("list legacy archive usage events");

    assert_eq!(page.total, 1);
    assert_eq!(page.events[0].event_id, "legacy-archive-event");
    assert_eq!(page.events[0].stream.stream_completed_cleanly, None);
    assert_eq!(page.events[0].stream.downstream_disconnect, None);
    assert_eq!(page.events[0].stream.final_event_type, None);
    assert_eq!(page.events[0].stream.bytes_streamed, None);

    let detail = repo
        .get_usage_event("legacy-archive-event")
        .await
        .expect("get legacy archive detail")
        .expect("legacy archive event exists");
    assert_eq!(detail.stream.stream_completed_cleanly, None);
    assert_eq!(detail.stream.downstream_disconnect, None);
    assert_eq!(detail.stream.final_event_type, None);
    assert_eq!(detail.stream.bytes_streamed, None);

    std::fs::remove_dir_all(&root).expect("cleanup legacy archive test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn tiered_usage_filter_options_include_archived_segments() {
    let root = std::env::temp_dir().join(format!(
        "llm-access-duckdb-test-{}-tiered-filter-options-archive",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create tiered duckdb test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: Some(details_store_dir(&root)),
    })
    .expect("open tiered duckdb usage db");

    let mut first = test_usage_event();
    first.event_id = "tiered-filter-options-first".to_string();
    first.created_at_ms = 1_700_500_000_000;
    first.key_id = "tiered-filter-options-key".to_string();
    first.model = Some("gpt-5.4".to_string());
    first.account_name = Some("archived-account-a".to_string());
    first.endpoint = "/v1/responses".to_string();
    repo.append_usage_event(&first)
        .await
        .expect("append first archived candidate");

    let mut second = first.clone();
    second.event_id = "tiered-filter-options-second".to_string();
    second.created_at_ms += 1_000;
    second.model = Some("gpt-5.5".to_string());
    second.account_name = Some("archived-account-b".to_string());
    second.endpoint = "/v1/chat/completions".to_string();
    repo.append_usage_event(&second)
        .await
        .expect("append second archived candidate");

    wait_for_archived_duckdb_file_count(&root.join("archive"), 2).await;
    let options = wait_for_usage_filter_options(
        &repo,
        UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some("tiered-filter-options-key".to_string()),
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::Archive,
            start_ms: None,
            end_ms: None,
            limit: 20,
            offset: 0,
        },
        |options| {
            options.models.len() >= 2 && options.accounts.len() >= 2 && options.endpoints.len() >= 2
        },
    )
    .await;

    assert_eq!(options.models, vec!["gpt-5.4".to_string(), "gpt-5.5".to_string()]);
    assert_eq!(options.accounts, vec![
        "archived-account-a".to_string(),
        "archived-account-b".to_string()
    ]);
    assert_eq!(options.endpoints, vec![
        "/v1/chat/completions".to_string(),
        "/v1/responses".to_string()
    ]);

    std::fs::remove_dir_all(&root).expect("cleanup tiered duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_tiered_repository_reads_legacy_embedded_detail_rows_without_detail_packs() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-legacy-embedded-detail", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("archive")).expect("create archive dir");
    let config = super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: None,
    };
    std::fs::create_dir_all(&config.active_dir).expect("create active dir");
    super::initialize_tiered_catalog(&config).expect("initialize tiered catalog");
    let archive_path = archived_segment_path_for_timestamp(
        &config,
        "usage-legacy-detail-000001",
        1_700_000_000_000,
    );
    create_legacy_usage_archive_without_stream_columns(&archive_path);
    let stats = super::collect_segment_stats(&archive_path).expect("collect legacy stats");
    let size_bytes = std::fs::metadata(&archive_path)
        .expect("legacy archive metadata")
        .len();
    let catalog_backend = test_catalog_backend(&config);
    super::publish_segment_catalog(
        &catalog_backend,
        "usage-legacy-detail-000001",
        &archive_path,
        &stats,
        size_bytes,
    )
    .expect("publish legacy catalog");

    let repo =
        super::DuckDbUsageRepository::open_tiered(config).expect("open tiered duckdb usage db");
    let detail = repo
        .get_usage_event("legacy-archive-event")
        .await
        .expect("get legacy archive detail")
        .expect("legacy archive event exists");
    assert_eq!(detail.request_headers_json, r#"{"host":["example.test"]}"#);
    assert_eq!(detail.routing_diagnostics_json.as_deref(), Some(r#"{"route":"legacy"}"#));
    assert_eq!(detail.last_message_content.as_deref(), Some("hello"));
    assert_eq!(
        detail.client_request_body_json.as_deref(),
        Some(r#"{"model":"claude-sonnet-4-5"}"#)
    );
    assert_eq!(detail.upstream_request_body_json.as_deref(), Some(r#"{"conversationState":{}}"#));
    assert_eq!(detail.full_request_json.as_deref(), Some(r#"{"model":"claude-sonnet-4-5"}"#));

    std::fs::remove_dir_all(&root).expect("cleanup legacy embedded detail test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_tiered_repository_skips_nonmatching_archives_before_partial_time_counts() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-skip-nonmatching-archives", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("archive")).expect("create archive dir");
    let config = super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: None,
    };
    std::fs::create_dir_all(&config.active_dir).expect("create active dir");
    super::initialize_tiered_catalog(&config).expect("initialize tiered catalog");
    let catalog_backend = test_catalog_backend(&config);
    catalog_backend
        .publish_segment(
            &crate::usage_catalog::UsageCatalogSegmentRecord {
                segment_id: "usage-nonmatching-000001".to_string(),
                archive_path: config.archive_dir.join("missing-nonmatching.duckdb"),
                start_ms: Some(1_700_000_000_000_i64),
                end_ms: Some(1_700_000_100_000_i64),
                row_count: 1,
                input_uncached_tokens: 1,
                input_cached_tokens: 0,
                output_tokens: 1,
                billable_tokens: 2,
                size_bytes: 1,
                sealed_at_ms: 1_700_000_100_000_i64,
            },
            &[crate::usage_catalog::UsageCatalogKeyRollupRecord {
                key_id: "other-key".to_string(),
                provider_type: "kiro".to_string(),
                row_count: 1,
                input_uncached_tokens: 1,
                input_cached_tokens: 0,
                output_tokens: 1,
                billable_tokens: 2,
                credit_total: "0".to_string(),
                credit_missing_events: 0,
                first_used_at_ms: Some(1_700_000_050_000_i64),
                last_used_at_ms: Some(1_700_000_050_000_i64),
            }],
            &[],
            &[],
        )
        .expect("insert nonmatching test catalog segment");

    let repo =
        super::DuckDbUsageRepository::open_tiered(config).expect("open tiered duckdb usage db");
    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some("key-duckdb".to_string()),
            provider_type: Some("kiro".to_string()),
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::Archive,
            start_ms: Some(1_700_000_010_000),
            end_ms: Some(1_700_000_020_000),
            limit: 10,
            offset: 0,
        })
        .await
        .expect("list should skip nonmatching archive");

    assert_eq!(page.total, 0);
    assert!(page.events.is_empty());

    std::fs::remove_dir_all(&root).expect("cleanup skip nonmatching archive test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn tiered_archive_totals_limit_zero_can_come_from_catalog_without_opening_segments() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-tiered-catalog-only-totals", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create tiered catalog-only totals test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: None,
    })
    .expect("open tiered duckdb usage db");

    let mut first = test_usage_event();
    first.event_id = "tiered-catalog-only-first".to_string();
    first.created_at_ms = 1_700_600_000_000;
    first.model = Some("gpt-5.4".to_string());
    repo.append_usage_event(&first)
        .await
        .expect("append first archived event");

    let mut second = first.clone();
    second.event_id = "tiered-catalog-only-second".to_string();
    second.created_at_ms += 1_000;
    second.model = Some("gpt-5.5".to_string());
    repo.append_usage_event(&second)
        .await
        .expect("append second archived event");

    wait_for_archived_duckdb_file_count(&root.join("archive"), 2).await;
    remove_archived_duckdb_files(&root.join("archive"));

    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: None,
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::Archive,
            start_ms: None,
            end_ms: None,
            limit: 0,
            offset: 0,
        })
        .await
        .expect("list catalog-only archive totals");

    assert_eq!(page.total, 2);
    assert_eq!(page.totals.event_count, 2);
    assert_eq!(page.totals.input_uncached_tokens, 20);
    assert_eq!(page.totals.input_cached_tokens, 40);
    assert_eq!(page.totals.output_tokens, 60);
    assert_eq!(page.totals.billable_tokens, 80);
    assert!(page.events.is_empty());

    std::fs::remove_dir_all(&root).expect("cleanup tiered catalog-only totals test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn tiered_archive_model_filter_limit_zero_can_come_from_catalog_without_opening_segments() {
    let root = std::env::temp_dir().join(format!(
        "llm-access-duckdb-test-{}-tiered-catalog-only-model-filter",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create tiered catalog-only model-filter test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: None,
    })
    .expect("open tiered duckdb usage db");

    let mut first = test_usage_event();
    first.event_id = "tiered-catalog-model-first".to_string();
    first.created_at_ms = 1_700_610_000_000;
    first.key_id = "tiered-catalog-model-key".to_string();
    first.model = Some("gpt-5.4".to_string());
    repo.append_usage_event(&first)
        .await
        .expect("append first archived model-filter event");

    let mut second = first.clone();
    second.event_id = "tiered-catalog-model-second".to_string();
    second.created_at_ms += 1_000;
    second.model = Some("gpt-5.5".to_string());
    repo.append_usage_event(&second)
        .await
        .expect("append second archived model-filter event");

    wait_for_archived_duckdb_file_count(&root.join("archive"), 2).await;
    remove_archived_duckdb_files(&root.join("archive"));

    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some("tiered-catalog-model-key".to_string()),
            provider_type: Some("kiro".to_string()),
            model: Some("gpt-5.4".to_string()),
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::Archive,
            start_ms: None,
            end_ms: None,
            limit: 0,
            offset: 0,
        })
        .await
        .expect("list catalog-only archive model-filter totals");

    assert_eq!(page.total, 1);
    assert_eq!(page.totals.event_count, 1);
    assert_eq!(page.totals.input_uncached_tokens, 10);
    assert_eq!(page.totals.input_cached_tokens, 20);
    assert_eq!(page.totals.output_tokens, 30);
    assert_eq!(page.totals.billable_tokens, 40);
    assert!(page.events.is_empty());

    std::fs::remove_dir_all(&root)
        .expect("cleanup tiered catalog-only model-filter test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn tiered_usage_filter_options_can_come_from_catalog_without_opening_archives() {
    let root = std::env::temp_dir().join(format!(
        "llm-access-duckdb-test-{}-tiered-catalog-only-filter-options",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root)
        .expect("create tiered catalog-only filter-options test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: None,
    })
    .expect("open tiered duckdb usage db");

    let mut first = test_usage_event();
    first.event_id = "tiered-catalog-filter-options-first".to_string();
    first.created_at_ms = 1_700_620_000_000;
    first.key_id = "tiered-catalog-filter-options-key".to_string();
    first.model = Some("gpt-5.4".to_string());
    first.account_name = Some("catalog-account-a".to_string());
    first.endpoint = "/v1/responses".to_string();
    repo.append_usage_event(&first)
        .await
        .expect("append first catalog filter-options event");

    let mut second = first.clone();
    second.event_id = "tiered-catalog-filter-options-second".to_string();
    second.created_at_ms += 1_000;
    second.model = Some("gpt-5.5".to_string());
    second.account_name = Some("catalog-account-b".to_string());
    second.endpoint = "/v1/chat/completions".to_string();
    repo.append_usage_event(&second)
        .await
        .expect("append second catalog filter-options event");

    wait_for_archived_duckdb_file_count(&root.join("archive"), 2).await;
    remove_archived_duckdb_files(&root.join("archive"));

    let options = repo
        .list_usage_filter_options(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some("tiered-catalog-filter-options-key".to_string()),
            provider_type: Some("kiro".to_string()),
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::Archive,
            start_ms: None,
            end_ms: None,
            limit: 20,
            offset: 0,
        })
        .await
        .expect("list catalog-only filter options");

    assert_eq!(options.models, vec!["gpt-5.4".to_string(), "gpt-5.5".to_string()]);
    assert_eq!(options.accounts, vec![
        "catalog-account-a".to_string(),
        "catalog-account-b".to_string()
    ]);
    assert_eq!(options.endpoints, vec![
        "/v1/chat/completions".to_string(),
        "/v1/responses".to_string()
    ]);

    std::fs::remove_dir_all(&root)
        .expect("cleanup tiered catalog-only filter-options test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn tiered_open_refreshes_missing_catalog_field_rollups() {
    let root = std::env::temp_dir().join(format!(
        "llm-access-duckdb-test-{}-tiered-catalog-refresh-rollups",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("archive")).expect("create archive dir");
    let config = super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: Some(details_store_dir(&root)),
    };
    std::fs::create_dir_all(&config.active_dir).expect("create active dir");
    super::initialize_tiered_catalog(&config).expect("initialize tiered catalog");

    let archive_path = archived_segment_path_for_timestamp(
        &config,
        "usage-legacy-refresh-000001",
        1_700_000_000_000,
    );
    create_legacy_usage_archive_without_stream_columns(&archive_path);
    let stats = super::collect_segment_stats(&archive_path).expect("collect legacy stats");
    let event_ids =
        super::collect_segment_event_ids(&archive_path).expect("collect legacy event ids");
    let size_bytes = std::fs::metadata(&archive_path)
        .expect("legacy archive metadata")
        .len();
    let catalog_backend = test_catalog_backend(&config);
    catalog_backend
        .publish_segment(
            &crate::usage_catalog::UsageCatalogSegmentRecord {
                segment_id: "usage-legacy-refresh-000001".to_string(),
                archive_path: archive_path.clone(),
                start_ms: stats.start_ms,
                end_ms: stats.end_ms,
                row_count: stats.row_count,
                input_uncached_tokens: stats.input_uncached_tokens,
                input_cached_tokens: stats.input_cached_tokens,
                output_tokens: stats.output_tokens,
                billable_tokens: stats.billable_tokens,
                size_bytes,
                sealed_at_ms: 1_700_000_000_000,
            },
            &stats
                .rollups
                .iter()
                .map(|rollup| crate::usage_catalog::UsageCatalogKeyRollupRecord {
                    key_id: rollup.key_id.clone(),
                    provider_type: rollup.provider_type.clone(),
                    row_count: rollup.row_count,
                    input_uncached_tokens: rollup.input_uncached_tokens,
                    input_cached_tokens: rollup.input_cached_tokens,
                    output_tokens: rollup.output_tokens,
                    billable_tokens: rollup.billable_tokens,
                    credit_total: rollup.credit_total.clone(),
                    credit_missing_events: rollup.credit_missing_events,
                    first_used_at_ms: rollup.first_used_at_ms,
                    last_used_at_ms: rollup.last_used_at_ms,
                })
                .collect::<Vec<_>>(),
            &[],
            &event_ids,
        )
        .expect("publish legacy catalog without field rollups");

    let repo = super::DuckDbUsageRepository::open_tiered(config.clone())
        .expect("open tiered duckdb usage db");
    std::fs::remove_file(&archive_path).expect("remove archive after refresh");

    let options = repo
        .list_usage_filter_options(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: None,
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::Archive,
            start_ms: Some(1_699_999_000_000),
            end_ms: Some(1_700_001_000_000),
            limit: 20,
            offset: 0,
        })
        .await
        .expect("list filter options after catalog refresh");

    assert_eq!(options.models, vec!["claude-sonnet-4-5".to_string()]);
    assert_eq!(options.accounts, vec!["kiro-account".to_string()]);
    assert_eq!(options.endpoints, vec!["/cc/v1/messages".to_string()]);

    std::fs::remove_dir_all(&root).expect("cleanup tiered catalog refresh test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_tiered_repository_append_usage_events_allows_archived_duplicates() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-tiered-dedup-archived", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create tiered duckdb test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: None,
    })
    .expect("open tiered duckdb usage db");

    let mut archived = test_usage_event();
    archived.event_id = "tiered-dedup-archived".to_string();
    archived.created_at_ms = 1_700_000_000_000;
    repo.append_usage_event(&archived)
        .await
        .expect("append archived event");

    let mut active = test_usage_event();
    active.event_id = "tiered-dedup-active".to_string();
    active.created_at_ms = 1_700_000_060_000;
    repo.append_usage_event(&active)
        .await
        .expect("append active event");

    wait_for_archived_duckdb_file_count(&root.join("archive"), 2).await;
    wait_for_tiered_usage_event(&repo, &archived.event_id).await;
    wait_for_tiered_usage_event(&repo, &active.event_id).await;

    let mut fresh = test_usage_event();
    fresh.event_id = "tiered-dedup-fresh".to_string();
    fresh.created_at_ms = 1_700_000_120_000;
    repo.append_usage_events(&[archived.clone(), active.clone(), fresh.clone(), fresh.clone()])
        .await
        .expect("append deduplicated tiered batch");
    wait_for_tiered_usage_event(&repo, &fresh.event_id).await;

    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some(archived.key_id.clone()),
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 10,
            offset: 0,
        })
        .await
        .expect("list tiered deduplicated page");
    assert_eq!(page.total, 5);

    std::fs::remove_dir_all(&root).expect("cleanup tiered duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_tiered_retention_prunes_expired_archived_segments() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-retention-prune", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create tiered retention test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: None,
    })
    .expect("open tiered duckdb usage db");
    let now_ms = 1_700_864_000_000;
    let day_ms = 86_400_000;
    let mut expired = test_usage_event();
    expired.event_id = "expired-retention-event".to_string();
    expired.created_at_ms = now_ms - 8 * day_ms;
    let mut retained = test_usage_event();
    retained.event_id = "retained-retention-event".to_string();
    retained.created_at_ms = now_ms - 2 * day_ms;

    repo.append_usage_event(&expired)
        .await
        .expect("append expired event");
    repo.append_usage_event(&retained)
        .await
        .expect("append retained event");
    wait_for_archived_duckdb_file_count(&root.join("archive"), 2).await;
    wait_for_usage_event_present(&repo, &retained.event_id).await;

    let report = repo
        .prune_usage_analytics(now_ms, 7)
        .await
        .expect("prune expired usage analytics");

    assert_eq!(report.deleted_segments, 1);
    assert_eq!(report.deleted_files, 1);
    assert!(repo
        .get_usage_event(&expired.event_id)
        .await
        .expect("lookup expired event")
        .is_none());
    assert!(repo
        .get_usage_event(&retained.event_id)
        .await
        .expect("lookup retained event")
        .is_some());
    wait_for_archived_duckdb_file_count(&root.join("archive"), 1).await;

    std::fs::remove_dir_all(&root).expect("cleanup tiered retention test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_tiered_retention_discards_expired_active_segment() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-retention-active-prune", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create active retention test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: u64::MAX,
        details_dir: None,
    })
    .expect("open tiered duckdb usage db");
    let now_ms = 1_700_864_000_000;
    let day_ms = 86_400_000;
    let mut expired = test_usage_event();
    expired.event_id = "expired-active-retention-event".to_string();
    expired.created_at_ms = now_ms - 8 * day_ms;

    repo.append_usage_event(&expired)
        .await
        .expect("append expired active event");
    assert!(repo
        .get_usage_event(&expired.event_id)
        .await
        .expect("lookup expired active event before prune")
        .is_some());
    assert_eq!(duckdb_file_count(&root.join("active")), 1);

    let report = repo
        .prune_usage_analytics(now_ms, 7)
        .await
        .expect("prune expired active usage analytics");

    assert_eq!(report.deleted_segments, 0);
    assert_eq!(report.deleted_files, 1);
    assert!(repo
        .get_usage_event(&expired.event_id)
        .await
        .expect("lookup expired active event after prune")
        .is_none());
    assert_eq!(duckdb_file_count(&root.join("active")), 1);
    assert_eq!(duckdb_file_count(&root.join("archive")), 0);

    std::fs::remove_dir_all(&root).expect("cleanup active retention test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_tiered_rolls_over_existing_oversized_active_before_append() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-tiered-pre-rollover", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create tiered pre-rollover test directory");
    let config = super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: u64::MAX,
        details_dir: None,
    };
    let repo = super::DuckDbUsageRepository::open_tiered(config.clone())
        .expect("open tiered duckdb usage db");
    let mut first = test_usage_event();
    first.event_id = "tiered-existing-active-first".to_string();
    first.created_at_ms = 1_700_000_000_000;
    repo.append_usage_event(&first)
        .await
        .expect("append existing active event");
    drop(repo);

    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        rollover_bytes: 1,
        ..config
    })
    .expect("reopen tiered duckdb usage db with smaller rollover threshold");
    let mut second = test_usage_event();
    second.event_id = "tiered-new-active-second".to_string();
    second.created_at_ms = 1_700_000_060_000;
    repo.append_usage_event(&second)
        .await
        .expect("append should pre-rollover existing active segment");

    wait_for_archived_duckdb_file_count(&root.join("archive"), 2).await;
    let archived = duckdb_file_count(&root.join("archive"));
    assert_eq!(
        archived, 2,
        "pre-rollover should archive the existing active separately from the new append"
    );

    let page = repo
        .list_usage_events(UsageEventQuery {
            review_routes: false,
            harness: None,
            key_id: Some(first.key_id.clone()),
            provider_type: None,
            model: None,
            account_name: None,
            endpoint: None,
            status_code: None,
            status_kind: None,
            source: UsageEventSource::All,
            start_ms: None,
            end_ms: None,
            limit: 10,
            offset: 0,
        })
        .await
        .expect("list tiered usage events");
    assert_eq!(page.total, 2);
    assert_eq!(page.events.len(), 2);
    assert_eq!(page.events[0].event_id, second.event_id);
    assert_eq!(page.events[1].event_id, first.event_id);

    std::fs::remove_dir_all(&root).expect("cleanup tiered pre-rollover test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_tiered_repository_keeps_active_writer_open_between_appends() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-tiered-active-writer-open", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create tiered active writer test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: u64::MAX,
        details_dir: None,
    })
    .expect("open tiered duckdb usage db");

    let mut first = test_usage_event();
    first.event_id = "tiered-active-writer-first".to_string();
    first.created_at_ms = 1_700_000_000_000;
    repo.append_usage_event(&first)
        .await
        .expect("append first tiered usage event");

    let (active_path, wal_path) = match repo.inner.as_ref() {
        super::DuckDbUsageRepositoryInner::Tiered {
            state, ..
        } => {
            let state = state.lock().expect("lock tiered duckdb state");
            assert!(
                state.active_writer.is_some(),
                "tiered repository should keep the active writer open after append"
            );
            let active_path = state.active_path.clone();
            let wal_path = super::duckdb_wal_path(&active_path);
            (active_path, wal_path)
        },
        _ => panic!("expected tiered repository"),
    };
    assert!(
        wal_path.exists(),
        "active WAL should remain present while the active writer stays open"
    );

    let mut second = test_usage_event();
    second.event_id = "tiered-active-writer-second".to_string();
    second.created_at_ms = 1_700_000_060_000;
    repo.append_usage_event(&second)
        .await
        .expect("append second tiered usage event");

    match repo.inner.as_ref() {
        super::DuckDbUsageRepositoryInner::Tiered {
            state, ..
        } => {
            let state = state.lock().expect("lock tiered duckdb state");
            assert_eq!(state.active_path, active_path);
            assert!(
                state.active_writer.is_some(),
                "tiered repository should still hold the same active writer after reuse"
            );
        },
        _ => panic!("expected tiered repository"),
    }
    assert!(wal_path.exists(), "active WAL should still be present after the second append");

    std::fs::remove_dir_all(&root).expect("cleanup tiered active writer test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_tiered_repository_rollover_leaves_fresh_active_without_writer() {
    let root = std::env::temp_dir().join(format!(
        "llm-access-duckdb-test-{}-tiered-rollover-drops-writer",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create tiered rollover writer test directory");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: None,
    })
    .expect("open tiered duckdb usage db");

    let mut first = test_usage_event();
    first.event_id = "tiered-rollover-drops-writer-first".to_string();
    first.created_at_ms = 1_700_000_000_000;
    repo.append_usage_event(&first)
        .await
        .expect("append first tiered usage event");

    let first_active_path = match repo.inner.as_ref() {
        super::DuckDbUsageRepositoryInner::Tiered {
            state, ..
        } => {
            let state = state.lock().expect("lock tiered duckdb state");
            assert!(
                state.active_writer.is_none(),
                "rollover should drop the active writer after checkpointing the old segment"
            );
            state.active_path.clone()
        },
        _ => panic!("expected tiered repository"),
    };

    let mut second = test_usage_event();
    second.event_id = "tiered-rollover-drops-writer-second".to_string();
    second.created_at_ms = 1_700_000_060_000;
    repo.append_usage_event(&second)
        .await
        .expect("append second tiered usage event");

    match repo.inner.as_ref() {
        super::DuckDbUsageRepositoryInner::Tiered {
            state, ..
        } => {
            let state = state.lock().expect("lock tiered duckdb state");
            assert_ne!(
                state.active_path, first_active_path,
                "rollover should switch the repository to a fresh active path"
            );
            assert!(
                state.active_writer.is_none(),
                "fresh active path should not retain the rolled-over writer handle"
            );
        },
        _ => panic!("expected tiered repository"),
    }

    // Rollover detaches the archive writers. Ensure both publications have
    // committed before removing their temporary directories.
    wait_for_archived_duckdb_file_count(&root.join("archive"), 2).await;
    wait_for_tiered_usage_event(&repo, &first.event_id).await;
    wait_for_tiered_usage_event(&repo, &second.event_id).await;
    drop(repo);
    std::fs::remove_dir_all(&root).expect("cleanup tiered rollover writer test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_tiered_publish_rewrites_segment_with_current_schema() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-compact-publish", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create compact publish test directory");
    let config = super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: None,
    };
    super::initialize_tiered_catalog(&config).expect("initialize tiered catalog");

    let pending_path = root.join("pending-source.duckdb");
    {
        let conn = duckdb::Connection::open(&pending_path).expect("open pending source");
        crate::initialize_duckdb_target(&conn).expect("initialize pending source");
        let mut writer = super::DuckDbUsageWriter::new(conn).expect("open pending writer");
        let mut event = test_usage_event();
        event.event_id = "compact-publish-event".to_string();
        event.created_at_ms = 1_700_000_000_000;
        writer
            .insert_usage_events(&[super::UsageEventRow::from_usage_event(&event)])
            .expect("insert pending event");
    }
    {
        let conn = duckdb::Connection::open(&pending_path).expect("reopen pending source");
        conn.execute_batch(
            "
            CREATE INDEX IF NOT EXISTS idx_usage_events_created_date
                ON usage_events(created_at_ms);
            CHECKPOINT;
            ",
        )
        .expect("create legacy source index");
    }

    let catalog_backend = test_catalog_backend(&config);
    super::publish_pending_segment_async(
        &config,
        &catalog_backend,
        &pending_path,
        "usage-compact-test-000001",
        super::DuckDbUsageConnectionConfig::default(),
    )
    .await
    .expect("publish compacted segment");

    let archive_path = archived_segment_path_for_timestamp(
        &config,
        "usage-compact-test-000001",
        1_700_000_000_000,
    );
    assert!(archive_path.exists(), "archived compact segment should exist");
    assert!(
        !pending_path.exists(),
        "pending segment should be removed only after catalog publication"
    );
    assert!(
        !super::compacting_segment_path(&config, "usage-compact-test-000001").exists(),
        "local compact temp file should be removed after publication"
    );
    assert!(
        !super::uploading_archive_segment_path_from_archive_path(&archive_path).exists(),
        "uploading archive temp file should not remain after publication"
    );
    let stale_compact_path = super::compacting_segment_path(&config, "usage-compact-test-000001");
    std::fs::write(&stale_compact_path, b"stale compact retry")
        .expect("write stale compact retry file");
    super::publish_pending_segment_async(
        &config,
        &catalog_backend,
        &pending_path,
        "usage-compact-test-000001",
        super::DuckDbUsageConnectionConfig::default(),
    )
    .await
    .expect("published segment finalization is idempotent");
    assert!(
        !stale_compact_path.exists(),
        "idempotent finalization should remove stale compact retry files"
    );

    let archived = super::DuckDbUsageRepository::open_read_only_conn(&archive_path)
        .expect("open archived compact segment");
    let indexes = archived
        .prepare("SELECT index_name FROM duckdb_indexes() ORDER BY index_name")
        .expect("prepare index query")
        .query_map([], |row| row.get::<_, String>(0))
        .expect("query indexes")
        .collect::<Result<Vec<_>, _>>()
        .expect("read indexes");
    assert!(
        indexes.is_empty(),
        "archive should be rewritten with current schema and no legacy explicit indexes: \
         {indexes:?}"
    );

    let count: i64 = archived
        .query_row("SELECT CAST(count(*) AS BIGINT) FROM usage_events", [], |row| row.get(0))
        .expect("count archived rows");
    assert_eq!(count, 1);

    std::fs::remove_dir_all(&root).expect("cleanup compact publish test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_tiered_publish_handles_reordered_pending_usage_event_columns() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-compact-reordered", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create reordered compact test directory");
    let config = super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: None,
    };
    super::initialize_tiered_catalog(&config).expect("initialize tiered catalog");

    let pending_path = root.join("pending-reordered.duckdb");
    {
        let conn = duckdb::Connection::open(&pending_path).expect("open pending source");
        crate::initialize_duckdb_target(&conn).expect("initialize pending source");
        let mut writer = super::DuckDbUsageWriter::new(conn).expect("open pending writer");
        let mut event = test_usage_event();
        event.event_id = "compact-reordered-event".to_string();
        event.client_ip = "unknown".to_string();
        event.response_image_count = Some(3);
        writer
            .insert_usage_events(&[super::UsageEventRow::from_usage_event(&event)])
            .expect("insert pending event");
    }
    {
        let conn = duckdb::Connection::open(&pending_path).expect("reopen pending source");
        conn.execute_batch(
            "
            CREATE TABLE usage_events_reordered AS
            SELECT
                source_seq, source_event_id, event_id, created_at_ms, created_at,
                created_date, created_hour, provider_type, protocol_family, key_id,
                key_name, key_status_at_event, account_name, account_group_id_at_event,
                route_strategy_at_event, request_method, request_url, endpoint, model,
                mapped_model, status_code, latency_ms, routing_wait_ms,
                upstream_headers_ms, post_headers_body_ms, request_body_read_ms,
                request_json_parse_ms, pre_handler_ms, first_sse_write_ms,
                stream_finish_ms, stream_completed_cleanly, downstream_disconnect,
                final_event_type, client_ip, bytes_streamed, request_body_bytes,
                quota_failover_count, routing_diagnostics_json,
                input_uncached_tokens, input_cached_tokens, output_tokens,
                billable_tokens, credit_usage, usage_missing, credit_usage_missing,
                ip_region, request_headers_json, last_message_content,
                detail_object_payload_present, response_image_count
            FROM usage_events;
            DROP TABLE usage_events;
            ALTER TABLE usage_events_reordered RENAME TO usage_events;
            CHECKPOINT;
            ",
        )
        .expect("reorder pending source usage_events columns");
    }

    let catalog_backend = test_catalog_backend(&config);
    super::publish_pending_segment_async(
        &config,
        &catalog_backend,
        &pending_path,
        "usage-reordered-test-000001",
        super::DuckDbUsageConnectionConfig::default(),
    )
    .await
    .expect("publish compacted segment with reordered usage_events");

    let archive_path = archived_segment_path_for_timestamp(
        &config,
        "usage-reordered-test-000001",
        1_700_000_000_000,
    );
    let archived = super::DuckDbUsageRepository::open_read_only_conn(&archive_path)
        .expect("open archived reordered segment");
    let row = archived
        .query_row(
            "SELECT client_ip, request_body_bytes, response_image_count
             FROM usage_events
             WHERE event_id = ?1",
            ["compact-reordered-event"],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                ))
            },
        )
        .expect("read archived reordered event");
    assert_eq!(row.0.as_deref(), Some("unknown"));
    assert_eq!(row.1, Some(1234));
    assert_eq!(row.2, Some(3));

    std::fs::remove_dir_all(&root).expect("cleanup reordered compact publish test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn duckdb_tiered_publish_drops_legacy_wide_detail_payloads_without_pack_index() {
    let root = std::env::temp_dir().join(format!(
        "llm-access-duckdb-test-{}-legacy-pending-detail-backfill",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create legacy pending compact test directory");
    let config = super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: root.join("archive"),
        rollover_bytes: 1,
        details_dir: Some(details_store_dir(&root)),
    };
    super::initialize_tiered_catalog(&config).expect("initialize tiered catalog");

    let pending_path = root.join("pending-legacy-wide.duckdb");
    create_legacy_usage_archive_without_stream_columns(&pending_path);

    let catalog_backend = test_catalog_backend(&config);
    super::publish_pending_segment_async(
        &config,
        &catalog_backend,
        &pending_path,
        "usage-legacy-pending-000001",
        super::DuckDbUsageConnectionConfig::default(),
    )
    .await
    .expect("publish compacted legacy pending segment");

    let archive_path = archived_segment_path_for_timestamp(
        &config,
        "usage-legacy-pending-000001",
        1_700_000_000_000,
    );
    let archived = super::DuckDbUsageRepository::open_read_only_conn(&archive_path)
        .expect("open archived legacy pending segment");
    let fact_row = archived
        .query_row(
            "SELECT request_headers_json, routing_diagnostics_json, last_message_content,
                    detail_object_payload_present
             FROM usage_events WHERE event_id = 'legacy-archive-event'",
            [],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, bool>(3)?,
                ))
            },
        )
        .expect("read archived fact row");
    assert_eq!(fact_row.0, r#"{"host":["example.test"]}"#);
    assert_eq!(fact_row.1, Some(r#"{"route":"legacy"}"#.to_string()));
    assert_eq!(fact_row.2, Some("hello".to_string()));
    assert!(fact_row.3);

    let repo = super::DuckDbUsageRepository::open_tiered(config.clone())
        .expect("open tiered duckdb usage db");
    let detail = repo
        .get_usage_event("legacy-archive-event")
        .await
        .expect("get legacy event detail")
        .expect("legacy event exists");
    assert_eq!(detail.request_headers_json, r#"{"host":["example.test"]}"#);
    assert_eq!(detail.routing_diagnostics_json.as_deref(), Some(r#"{"route":"legacy"}"#));
    assert_eq!(detail.last_message_content.as_deref(), Some("hello"));
    assert_eq!(detail.client_request_body_json, None);
    assert_eq!(detail.upstream_request_body_json, None);
    assert_eq!(detail.full_request_json, None);

    std::fs::remove_dir_all(&root).expect("cleanup legacy pending compact test directory");
}

#[cfg(feature = "duckdb-runtime")]
async fn wait_for_archived_duckdb_file_count(archive_dir: &std::path::Path, expected: usize) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let archived = duckdb_file_count(archive_dir);
        let catalog_segments = test_catalog_segment_count(archive_dir);
        if archived >= expected && catalog_segments >= expected {
            return;
        }
        if std::time::Instant::now() >= deadline {
            panic!("timed out waiting for archived duckdb segment");
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

#[cfg(feature = "duckdb-runtime")]
async fn wait_for_usage_event_present(repo: &super::DuckDbUsageRepository, event_id: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let event = repo
            .get_usage_event(event_id)
            .await
            .expect("query usage event while waiting");
        if event.is_some() {
            return;
        }
        if std::time::Instant::now() >= deadline {
            panic!("timed out waiting for usage event `{event_id}`");
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

#[cfg(feature = "duckdb-runtime")]
async fn wait_for_usage_filter_options<F>(
    repo: &super::DuckDbUsageRepository,
    query: UsageEventQuery,
    predicate: F,
) -> UsageFilterOptions
where
    F: Fn(&UsageFilterOptions) -> bool,
{
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let options = repo
            .list_usage_filter_options(query.clone())
            .await
            .expect("query usage filter options while waiting");
        if predicate(&options) {
            return options;
        }
        if std::time::Instant::now() >= deadline {
            panic!("timed out waiting for usage filter options to converge");
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

#[cfg(feature = "duckdb-runtime")]
fn duckdb_file_count(dir: &std::path::Path) -> usize {
    let mut files = Vec::new();
    super::collect_files_recursive(dir, &mut files)
        .expect("collect recursive duckdb files for test count");
    files
        .into_iter()
        .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("duckdb"))
        .count()
}

#[cfg(feature = "duckdb-runtime")]
fn test_catalog_segment_count(archive_dir: &std::path::Path) -> usize {
    let state_path = archive_dir.join(".test-usage-catalog.json");
    let Ok(bytes) = std::fs::read(&state_path) else {
        return 0;
    };
    serde_json::from_slice::<super::TestTieredUsageCatalogState>(&bytes)
        .map(|state| state.segments.len())
        .unwrap_or(0)
}

#[cfg(feature = "duckdb-runtime")]
fn remove_archived_duckdb_files(archive_dir: &std::path::Path) {
    let mut files = Vec::new();
    super::collect_files_recursive(archive_dir, &mut files)
        .expect("collect archived duckdb files for removal");
    for path in files {
        if path.extension().and_then(|ext| ext.to_str()) == Some("duckdb") {
            std::fs::remove_file(&path).unwrap_or_else(|err| {
                panic!("remove archived duckdb file {}: {err}", path.display())
            });
        }
    }
}

#[cfg(feature = "duckdb-runtime")]
async fn wait_for_tiered_usage_event(repo: &super::DuckDbUsageRepository, event_id: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        if repo
            .get_usage_event(event_id)
            .await
            .expect("query tiered usage event while waiting")
            .is_some()
        {
            return;
        }
        if std::time::Instant::now() >= deadline {
            panic!("timed out waiting for tiered usage event {event_id}");
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn usage_metrics_snapshot_tracks_proxy_and_error_hotspots() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-metrics-snapshot", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create metrics test directory");
    let db_path = root.join("usage.duckdb");
    let repo = super::DuckDbUsageRepository::open_path(&db_path).expect("open usage repo");

    let mut ok_event = test_usage_event();
    ok_event.event_id = "metrics-ok".to_string();
    ok_event.account_name = Some("acct-fast".to_string());
    ok_event.created_at_ms = 1_700_000_100_000;
    ok_event.timing.first_sse_write_ms = Some(120);
    ok_event.quota_failover_count = 0;

    let mut slow_error_event = test_usage_event();
    slow_error_event.event_id = "metrics-error".to_string();
    slow_error_event.account_name = Some("acct-slow".to_string());
    slow_error_event.created_at_ms = 1_700_000_101_000;
    slow_error_event.status_code = 524;
    slow_error_event.timing.first_sse_write_ms = Some(980);
    slow_error_event.timing.routing_wait_ms = Some(240);
    slow_error_event.quota_failover_count = 3;
    slow_error_event.stream.downstream_disconnect = Some(true);
    slow_error_event.routing_diagnostics_json = Some(
        r#"{
            "codex_route_rejections":["account_rpm_limit","account_cooldown"],
            "codex_route_rejection_events":[
                {"reason":"account_cooldown"},
                {"reason":"account_cooldown"}
            ],
            "codex_cooldown_events":[
                {"reason":"server_overloaded","scope":"account"},
                {"reason":"server_overloaded","scope":"account"}
            ],
            "codex_retry_events":[
                {"reason":"codex_server_overloaded"},
                {"reason":"codex_server_overloaded"}
            ],
            "codex_cooldown_selection":{
                "account_cooldown_count":2,
                "model_limit_cooldown_count":0
            }
        }"#
        .to_string(),
    );
    slow_error_event.retry.same_account_retry_reasons = vec!["codex_server_overloaded".to_string()];

    let ok_row = super::UsageEventRow::from_usage_event(&ok_event).with_proxy_attribution(Some(
        &llm_access_store_model::UsageProxyAttribution {
            provider_type: "kiro".to_string(),
            account_name: "acct-fast".to_string(),
            proxy_source: "fixed".to_string(),
            proxy_config_id: Some("proxy-sg-fast".to_string()),
            proxy_config_name: Some("sg-fast".to_string()),
            proxy_url: Some("http://127.0.0.1:11129".to_string()),
        },
    ));
    let slow_error_row = super::UsageEventRow::from_usage_event(&slow_error_event)
        .with_proxy_attribution(Some(&llm_access_store_model::UsageProxyAttribution {
            provider_type: "kiro".to_string(),
            account_name: "acct-slow".to_string(),
            proxy_source: "binding".to_string(),
            proxy_config_id: Some("proxy-us-slow".to_string()),
            proxy_config_name: Some("us-slow".to_string()),
            proxy_url: Some("http://127.0.0.1:11118".to_string()),
        }));

    repo.append_usage_event_rows_owned(vec![ok_row, slow_error_row])
        .await
        .expect("append usage rows");

    let snapshot = repo
        .usage_metrics_snapshot(UsageMetricsQuery {
            provider_type: Some("kiro".to_string()),
            source: UsageEventSource::Hot,
            start_ms: 1_700_000_000_000,
            end_ms: 1_700_000_200_000,
            top_limit: 10,
        })
        .await
        .expect("fetch usage metrics snapshot");

    assert_eq!(snapshot.summary.total_requests, 2);
    assert_eq!(snapshot.summary.non_ok_requests, 1);
    assert_eq!(snapshot.summary.failover_request_count, 1);
    assert_eq!(snapshot.summary.total_quota_failovers, 3);
    assert_eq!(snapshot.summary.cooldown_request_count, 1);
    assert_eq!(snapshot.summary.cooldown_event_count, 2);
    let account_rpm_limit = snapshot
        .summary
        .route_rejection_reasons
        .iter()
        .find(|row| row.reason == "account_rpm_limit")
        .expect("account RPM rejection metric");
    assert_eq!(account_rpm_limit.event_count, 1);
    assert_eq!(account_rpm_limit.request_count, 1);
    let account_cooldown_route = snapshot
        .summary
        .route_rejection_reasons
        .iter()
        .find(|row| row.reason == "account_cooldown")
        .expect("account cooldown route rejection metric");
    assert_eq!(account_cooldown_route.event_count, 2);
    assert_eq!(account_cooldown_route.request_count, 1);
    let server_overloaded = snapshot
        .summary
        .cooldown_reasons
        .iter()
        .find(|row| row.reason == "server_overloaded")
        .expect("server overload cooldown metric");
    assert_eq!(server_overloaded.event_count, 2);
    assert_eq!(server_overloaded.request_count, 1);
    assert_eq!(snapshot.summary.retry_reasons[0].reason, "codex_server_overloaded");
    assert_eq!(snapshot.summary.retry_reasons[0].event_count, 2);
    assert_eq!(snapshot.summary.retry_reasons[0].request_count, 1);
    assert_eq!(snapshot.summary.downstream_disconnect_count, 1);
    assert_eq!(
        snapshot
            .top_first_token_accounts
            .first()
            .map(|row| row.label.as_str()),
        Some("acct-slow")
    );
    assert_eq!(
        snapshot
            .top_non_ok_accounts
            .first()
            .map(|row| row.label.as_str()),
        Some("acct-slow")
    );
    assert_eq!(
        snapshot
            .top_first_token_proxies
            .first()
            .and_then(|row| row.proxy_config_name.as_deref()),
        Some("us-slow")
    );
    assert_eq!(
        snapshot
            .non_ok_status_codes
            .first()
            .map(|row| row.status_code),
        Some(524)
    );
    let ranking = repo
        .kiro_latency_ranking_snapshot(KiroLatencyRankingQuery {
            source: UsageEventSource::Hot,
            start_ms: 1_700_000_000_000,
            end_ms: 1_700_000_200_000,
        })
        .await
        .expect("fetch kiro latency ranking snapshot");
    assert_eq!(ranking.first_token_samples, 2);
    assert_eq!(ranking.accounts.len(), 2);
    assert_eq!(ranking.proxies.len(), 2);
    assert_eq!(
        ranking
            .accounts
            .first()
            .and_then(|row| row.account_name.as_deref()),
        Some("acct-fast")
    );

    std::fs::remove_dir_all(&root).expect("cleanup metrics test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn proxy_traffic_snapshot_groups_request_and_response_bytes_by_proxy() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-proxy-traffic", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create proxy traffic test directory");
    let db_path = root.join("usage.duckdb");
    let repo = super::DuckDbUsageRepository::open_path(&db_path).expect("open usage repo");

    let mut first = test_usage_event();
    first.event_id = "proxy-traffic-first".to_string();
    first.created_at_ms = 1_700_000_000_000;
    first.request_body_bytes = Some(1_024);
    first.stream.bytes_streamed = Some(4_096);

    let mut second = test_usage_event();
    second.event_id = "proxy-traffic-second".to_string();
    second.created_at_ms = 1_700_000_060_000;
    second.request_body_bytes = Some(512);
    second.stream.bytes_streamed = Some(2_048);

    let mut other_proxy = test_usage_event();
    other_proxy.event_id = "proxy-traffic-other".to_string();
    other_proxy.created_at_ms = 1_700_000_090_000;
    other_proxy.request_body_bytes = Some(10_000);
    other_proxy.stream.bytes_streamed = Some(10_000);

    let proxy = llm_access_store_model::UsageProxyAttribution {
        provider_type: "kiro".to_string(),
        account_name: "kiro-account".to_string(),
        proxy_source: "fixed".to_string(),
        proxy_config_id: Some("proxy-main".to_string()),
        proxy_config_name: Some("Proxy Main".to_string()),
        proxy_url: Some("http://127.0.0.1:18080".to_string()),
    };
    let other = llm_access_store_model::UsageProxyAttribution {
        provider_type: "kiro".to_string(),
        account_name: "kiro-account".to_string(),
        proxy_source: "fixed".to_string(),
        proxy_config_id: Some("proxy-other".to_string()),
        proxy_config_name: Some("Proxy Other".to_string()),
        proxy_url: Some("http://127.0.0.1:18081".to_string()),
    };

    repo.append_usage_event_rows_owned(vec![
        super::UsageEventRow::from_usage_event(&first).with_proxy_attribution(Some(&proxy)),
        super::UsageEventRow::from_usage_event(&second).with_proxy_attribution(Some(&proxy)),
        super::UsageEventRow::from_usage_event(&other_proxy).with_proxy_attribution(Some(&other)),
    ])
    .await
    .expect("append usage rows");

    let snapshot = repo
        .proxy_traffic_snapshot(ProxyTrafficQuery {
            proxy_config_id: Some("proxy-main".to_string()),
            provider_type: Some("kiro".to_string()),
            source: UsageEventSource::Hot,
            start_ms: 1_700_000_000_000,
            end_ms: 1_700_000_120_000,
            bucket_ms: 60_000,
        })
        .await
        .expect("fetch proxy traffic snapshot");

    assert_eq!(snapshot.totals.event_count, 2);
    assert_eq!(snapshot.totals.request_bytes, 1_536);
    assert_eq!(snapshot.totals.response_bytes, 6_144);
    assert_eq!(snapshot.totals.total_bytes, 7_680);
    assert_eq!(snapshot.points.len(), 2);
    assert_eq!(snapshot.points[0].bucket_start_ms, 1_700_000_000_000);
    assert_eq!(snapshot.points[0].total_bytes, 5_120);
    assert_eq!(snapshot.points[1].bucket_start_ms, 1_700_000_060_000);
    assert_eq!(snapshot.points[1].total_bytes, 2_560);
    assert_eq!(snapshot.proxies.len(), 1);
    assert_eq!(snapshot.proxies[0].proxy_config_id.as_deref(), Some("proxy-main"));
    assert_eq!(snapshot.proxies[0].totals.total_bytes, 7_680);

    std::fs::remove_dir_all(&root).expect("cleanup proxy traffic test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn proxy_traffic_rollup_does_not_double_count_replayed_events() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-proxy-traffic-dedupe", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create proxy traffic dedupe test directory");
    let db_path = root.join("usage.duckdb");
    let repo = super::DuckDbUsageRepository::open_path(&db_path).expect("open usage repo");

    let mut event = test_usage_event();
    event.event_id = "proxy-traffic-replayed".to_string();
    event.created_at_ms = 1_700_000_000_000;
    event.request_body_bytes = Some(256);
    event.stream.bytes_streamed = Some(768);
    let proxy = llm_access_store_model::UsageProxyAttribution {
        provider_type: "kiro".to_string(),
        account_name: "kiro-account".to_string(),
        proxy_source: "fixed".to_string(),
        proxy_config_id: Some("proxy-dedupe".to_string()),
        proxy_config_name: Some("Proxy Dedupe".to_string()),
        proxy_url: Some("http://127.0.0.1:18082".to_string()),
    };
    let row = super::UsageEventRow::from_usage_event(&event).with_proxy_attribution(Some(&proxy));

    repo.append_usage_event_rows_owned(vec![row.clone()])
        .await
        .expect("append usage row once");
    repo.append_usage_event_rows_owned(vec![row])
        .await
        .expect("replay usage row");

    let snapshot = repo
        .proxy_traffic_snapshot(ProxyTrafficQuery {
            proxy_config_id: Some("proxy-dedupe".to_string()),
            provider_type: None,
            source: UsageEventSource::Hot,
            start_ms: 1_700_000_000_000,
            end_ms: 1_700_000_060_000,
            bucket_ms: 60_000,
        })
        .await
        .expect("fetch proxy traffic snapshot");

    assert_eq!(snapshot.totals.event_count, 1);
    assert_eq!(snapshot.totals.request_bytes, 256);
    assert_eq!(snapshot.totals.response_bytes, 768);
    assert_eq!(snapshot.totals.total_bytes, 1_024);

    std::fs::remove_dir_all(&root).expect("cleanup proxy traffic dedupe test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[test]
fn proxy_traffic_migration_backfill_collapses_metadata_drift() {
    let root = std::env::temp_dir().join(format!(
        "llm-access-duckdb-test-{}-proxy-traffic-backfill-drift",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create proxy traffic backfill test directory");
    let db_path = root.join("usage.duckdb");
    let conn = duckdb::Connection::open(&db_path).expect("open duckdb");
    let migrations = llm_access_migrations::duckdb_migrations();
    conn.execute_batch(migrations[0].sql)
        .expect("initialize v1 schema");
    conn.execute_batch(
        r#"
        INSERT INTO usage_events (
            source_seq,
            source_event_id,
            event_id,
            created_at_ms,
            created_at,
            created_date,
            created_hour,
            provider_type,
            protocol_family,
            key_id,
            key_name,
            key_status_at_event,
            endpoint,
            status_code,
            request_body_bytes,
            bytes_streamed,
            input_uncached_tokens,
            input_cached_tokens,
            output_tokens,
            billable_tokens,
            usage_missing,
            credit_usage_missing,
            proxy_source_at_event,
            proxy_config_id_at_event,
            proxy_config_name_at_event,
            proxy_url_at_event
        ) VALUES
            (
                1,
                'source-proxy-drift-1',
                'proxy-drift-1',
                1700000000000,
                to_timestamp(1700000000),
                CAST(to_timestamp(1700000000) AS DATE),
                date_trunc('hour', to_timestamp(1700000000)),
                'kiro',
                'anthropic',
                'key-1',
                'Key 1',
                'active',
                '/cc/v1/messages',
                200,
                100,
                400,
                0,
                0,
                0,
                0,
                false,
                false,
                'fixed',
                'proxy-drift',
                'Proxy Old',
                'http://127.0.0.1:18080'
            ),
            (
                2,
                'source-proxy-drift-2',
                'proxy-drift-2',
                1700000600000,
                to_timestamp(1700000600),
                CAST(to_timestamp(1700000600) AS DATE),
                date_trunc('hour', to_timestamp(1700000600)),
                'kiro',
                'anthropic',
                'key-1',
                'Key 1',
                'active',
                '/cc/v1/messages',
                200,
                200,
                800,
                0,
                0,
                0,
                0,
                false,
                false,
                'binding',
                'proxy-drift',
                'Proxy New',
                'http://127.0.0.1:18081'
            );
        "#,
    )
    .expect("insert drifted usage events");

    conn.execute_batch(migrations[2].sql)
        .expect("backfill proxy traffic rollups with drifted metadata");

    let row = conn
        .query_row(
            "SELECT
                count(*),
                max(request_count),
                max(request_bytes),
                max(response_bytes),
                max(total_bytes),
                max(proxy_source),
                max(proxy_config_name),
                max(proxy_url)
             FROM proxy_traffic_rollups_hourly",
            [],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, String>(7)?,
                ))
            },
        )
        .expect("query backfilled proxy traffic rollup");

    assert_eq!(row.0, 1);
    assert_eq!(row.1, 2);
    assert_eq!(row.2, 300);
    assert_eq!(row.3, 1_200);
    assert_eq!(row.4, 1_500);
    assert_eq!(row.5, "binding");
    assert_eq!(row.6, "Proxy New");
    assert_eq!(row.7, "http://127.0.0.1:18081");

    std::fs::remove_dir_all(&root).expect("cleanup proxy traffic backfill test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[test]
fn duckdb_initialization_drops_legacy_usage_art_indexes() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-drop-indexes", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create duckdb test directory");
    let db_path = root.join("usage.duckdb");
    let conn = duckdb::Connection::open(&db_path).expect("open duckdb");

    crate::initialize_duckdb_target(&conn).expect("initialize duckdb");
    conn.execute_batch(
        "
        CREATE UNIQUE INDEX IF NOT EXISTS idx_usage_events_source_event_id
            ON usage_events(source_event_id);
        CREATE INDEX IF NOT EXISTS idx_usage_events_source_seq
            ON usage_events(source_seq);
        CREATE INDEX IF NOT EXISTS idx_usage_events_created_date
            ON usage_events(created_date);
        CREATE INDEX IF NOT EXISTS idx_usage_events_key_date
            ON usage_events(key_id, created_date);
        CREATE INDEX IF NOT EXISTS idx_usage_events_provider_date
            ON usage_events(provider_type, created_date);
        ",
    )
    .expect("create legacy indexes");

    crate::initialize_duckdb_target(&conn).expect("reinitialize duckdb");
    let mut stmt = conn
        .prepare("SELECT index_name FROM duckdb_indexes() ORDER BY index_name")
        .expect("prepare index query");
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .expect("query indexes");
    let indexes = rows.collect::<Result<Vec<_>, _>>().expect("read indexes");

    assert!(
        indexes.is_empty(),
        "only implicit primary key constraints should remain, found explicit indexes: {indexes:?}"
    );

    std::fs::remove_dir_all(&root).expect("cleanup duckdb test directory");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duckdb_tiered_append_serializes_retention_via_write_gate() {
    let root = std::env::temp_dir()
        .join(format!("llm-access-duckdb-test-{}-tiered-write-gate", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create tiered duckdb test directory");
    // Large rollover threshold so the append's own size-based rollover never
    // fires — this test only exercises append-vs-retention serialization.
    let repo = std::sync::Arc::new(
        super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
            active_dir: root.join("active"),
            archive_dir: root.join("archive"),
            rollover_bytes: 1 << 30,
            details_dir: Some(details_store_dir(&root)),
        })
        .expect("open tiered duckdb usage db"),
    );

    // Install the seam so the spawned append parks — still holding the write
    // gate — right after acquiring it.
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
    let (proceed_tx, proceed_rx) = tokio::sync::oneshot::channel::<()>();
    match repo.inner.as_ref() {
        super::DuckDbUsageRepositoryInner::Tiered {
            state, ..
        } => {
            let mut state = state.lock().expect("lock tiered state");
            state.append_seam = Some(super::AppendSeam {
                reached: reached_tx,
                proceed: proceed_rx,
            });
        },
        _ => panic!("expected tiered repository"),
    }

    let append_repo = std::sync::Arc::clone(&repo);
    let append_task = tokio::spawn(async move {
        let mut event = test_usage_event();
        event.event_id = "write-gate-inflight".to_string();
        append_repo
            .append_usage_event(&event)
            .await
            .expect("append parks at seam then completes");
    });

    // Wait until the append is parked while holding the gate.
    reached_rx.await.expect("append reached the seam");

    // Retention must block on the write gate while the append holds it.
    let blocked = tokio::time::timeout(
        std::time::Duration::from_millis(300),
        repo.prune_usage_analytics(1_700_000_000_000, 30),
    )
    .await;
    assert!(blocked.is_err(), "retention must block on the write gate while an append holds it");

    // Release the parked append; it finishes and drops the gate.
    proceed_tx.send(()).expect("signal append to proceed");
    append_task.await.expect("append task joined");

    // With the gate released, retention must no longer block.
    let unblocked = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        repo.prune_usage_analytics(1_700_000_000_000, 30),
    )
    .await;
    assert!(unblocked.is_ok(), "retention must proceed once the append releases the gate");

    std::fs::remove_dir_all(&root).expect("cleanup tiered duckdb test directory");
}

#[tokio::test]
async fn missing_credit_archive_returns_other_files_and_marks_affected_hours() {
    let root = std::env::temp_dir().join(format!(
        "kiro-credit-missing-{}-{}",
        std::process::id(),
        super::util::now_ms()
    ));
    let archive = root.join("archive");
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: archive.clone(),
        rollover_bytes: 1,
        details_dir: None,
    })
    .expect("open test store");
    let mut e = test_usage_event();
    let now = e.created_at_ms + 7_200_000;
    e.credit_usage = Some("3".into());
    repo.append_usage_event(&e).await.expect("write first");
    wait_for_tiered_usage_event(&repo, &e.event_id).await;
    let mut paths = Vec::new();
    super::segment::collect_files_recursive(&archive, &mut paths).expect("files");
    let file = paths
        .into_iter()
        .find(|p| p.extension().is_some_and(|s| s == "duckdb"))
        .expect("archive");
    let hour = ((e.created_at_ms + 28_800_000).rem_euclid(86_400_000) / 3_600_000) as usize;
    e.event_id = "second".into();
    e.created_at_ms += 3_600_000;
    e.credit_usage = Some("4".into());
    repo.append_usage_event(&e).await.expect("write second");
    wait_for_tiered_usage_event(&repo, &e.event_id).await;
    let saved = root.join("test-saved");
    let closed = || {
        serde_json::to_value(
            repo.kiro_credit_day(now + 86_400_000, 1)
                .expect("closed report"),
        )
        .expect("day")
    };
    let hits = || match repo.inner.as_ref() {
        super::DuckDbUsageRepositoryInner::Tiered {
            state, ..
        } => state.lock().expect("tiered state").credit_days.hits,
        _ => unreachable!(),
    };
    assert_eq!(closed()["totals"]["credits"], 7.);
    assert_eq!(closed()["totals"]["credits"], 7.);
    assert_eq!(hits(), 1);
    std::fs::rename(&file, &saved).expect("simulate gap");
    let gap = closed();
    assert_eq!(gap["totals"]["credits"], 4.);
    assert_eq!(gap["archive"]["unavailable_segments"], 1);
    assert_eq!(hits(), 1);
    let view = || serde_json::to_value(repo.kiro_credit_day(now, 0).expect("report")).expect("day");
    let partial = view();
    assert_eq!(partial["totals"]["credits"], 4.);
    assert_eq!(partial["archive"]["unavailable_segments"], 1);
    assert_eq!(partial["archive"]["incomplete_hours"][hour], true);
    assert_eq!(partial["archive"]["incomplete_hours"][hour + 1], false);
    std::fs::rename(&saved, &file).expect("restore");
    let repaired = view();
    assert_eq!(repaired["totals"]["credits"], 7.);
    assert_eq!(repaired["archive"]["unavailable_segments"], 0);
    assert_eq!(view()["totals"]["credits"], 7.);
    assert_eq!(hits(), 1, "never cache the current day");
    assert_eq!(closed()["totals"]["credits"], 7.);
    assert_eq!(hits(), 1, "a missing file evicted the earlier snapshot");
    assert_eq!(closed()["totals"]["credits"], 7.);
    assert_eq!(hits(), 2);
    // Same path and catalog bounds, different file generation.
    std::fs::rename(&file, saved).expect("move original");
    {
        let conn = duckdb::Connection::open(&file).expect("replacement archive");
        crate::initialize_duckdb_target(&conn).expect("initialize generation");
        let mut writer = super::DuckDbUsageWriter::new(conn).expect("writer");
        let mut replacement = test_usage_event();
        replacement.credit_usage = Some("7".into());
        writer
            .insert_usage_events(&[super::UsageEventRow::from_usage_event(&replacement)])
            .expect("write");
    }
    assert_eq!(closed()["totals"]["credits"], 11.);
    assert_eq!(hits(), 2);
    drop(repo);
    let repo = super::DuckDbUsageRepository::open_tiered(super::TieredDuckDbUsageConfig {
        active_dir: root.join("active"),
        archive_dir: archive,
        rollover_bytes: u64::MAX,
        details_dir: None,
    })
    .expect("reopen without automatic rollover");
    let report = |t| {
        serde_json::to_value(repo.kiro_credit_day(t, 1).expect("reopened report")).expect("day")
    };
    let later = now + 86_400_000;
    assert_eq!(report(later)["totals"]["credits"], 11.);
    assert_eq!(report(later + 1)["as_of_ms"], later + 1);
    e.event_id = "late-charge".into();
    e.credit_usage = Some("2".into());
    repo.append_usage_event(&e)
        .await
        .expect("late active charge");
    assert_eq!(report(later)["totals"]["credits"], 13.);
    assert_eq!(report(later)["totals"]["requests"], 3);
    drop(repo);
    std::fs::remove_dir_all(root).expect("test cleanup");
}

#[cfg(feature = "duckdb-runtime")]
#[tokio::test]
async fn kiro_credit_day_observes_beijing_day_and_counts_each_receipt_once() {
    let root = std::env::temp_dir().join(format!(
        "kiro-credit-{}-{}",
        std::process::id(),
        super::util::now_ms()
    ));
    std::fs::create_dir_all(&root).expect("temp");
    let repo = super::DuckDbUsageRepository::open_path(root.join("today.duckdb")).expect("db");
    let start = 1_700_006_400_000_i64;
    let start = (start + 28_800_000).div_euclid(86_400_000) * 86_400_000 - 28_800_000;
    let midnight = start + 86_400_000;
    let mut events = Vec::new();
    for (id, at, amount) in [
        ("previous", start - 1, Some("99")),
        ("first", start, Some("0.175")),
        ("last", midnight - 1, Some("1.25")),
        ("tomorrow", midnight, Some("77")),
        ("missing", start + 1, None),
        ("bad", start + 1, Some("-2")),
        ("foreign", start + 2, Some("70")),
        ("partial", start + 3, Some("0.01")),
        ("unmetered", start + 4, Some("0")),
    ] {
        let mut e = test_usage_event();
        e.event_id = id.into();
        e.created_at_ms = at;
        e.credit_usage = amount.map(String::from);
        e.credit_usage_missing = id == "partial";
        if id == "foreign" {
            e.provider_type = ProviderType::Cursor;
        }
        if id == "last" {
            e.key_name = "renamed".into();
        }
        events.push(e);
    }
    for i in 0..70 {
        let mut event = test_usage_event();
        event.event_id = format!("child-{i}");
        event.created_at_ms = start + 3_600_000;
        event.endpoint = "/internal/kiro-review".into();
        event.key_id = "dedicated".into();
        event.key_name = "Audit key".into();
        event.credit_usage = Some("0.001".into());
        event.routing_diagnostics_json =
            Some(r#"{"special_request_type":"content_review","request_owner_id":"first"}"#.into());
        events.push(event);
    }
    repo.append_usage_events(&events).await.expect("write");
    repo.append_usage_events(&events).await.expect("replay");
    let day = serde_json::to_value(repo.kiro_credit_day(midnight, 1).expect("yesterday"))
        .expect("serialized yesterday");
    assert_eq!(day["start_ms"], start);
    assert_eq!(day["end_ms"], midnight);
    assert_eq!(day["totals"]["requests"], 6);
    assert_eq!(day["totals"]["reviews"], 70);
    assert_eq!(day["totals"]["missing"], 3);
    assert_eq!(day["totals"]["metered"], 74, "include explicit zero and partial credits");
    assert_eq!(day["totals"]["metered_reviews"], 70);
    assert!((day["totals"]["credits"].as_f64().expect("credit number") - 1.505).abs() < 1e-8);
    assert_eq!(day["keys"][0]["key_name"], "renamed");
    assert_eq!(day["keys"][1]["key_id"], "dedicated");
    assert_eq!(day["hourly"][23]["credits"], 1.25);
    assert_eq!(day["hourly"][1]["reviews"], 70);
    assert!(!day.to_string().contains("special_request_type"));
    assert!(!day.to_string().contains("client_ip"));
    assert!(repo.kiro_credit_day(midnight, 7).is_err());
    let today = serde_json::to_value(repo.kiro_credit_day(midnight, 0).expect("today"))
        .expect("serialized today");
    assert_eq!(today["totals"]["credits"], 77.0);
    drop(repo);
    std::fs::remove_dir_all(root).expect("clean up");
}
