use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use axum::{http::HeaderMap, routing::post, Json, Router};
use llm_access_core::store::AdminRuntimeConfig;

use super::*;

struct Config;
impl llm_access_core::store::native::AdminConfigStore for Config {
    async fn get_admin_runtime_config(&self) -> anyhow::Result<AdminRuntimeConfig> {
        Ok(AdminRuntimeConfig::default())
    }
    async fn update_admin_runtime_config(
        &self,
        _: AdminRuntimeConfig,
    ) -> anyhow::Result<AdminRuntimeConfig> {
        anyhow::bail!("read-only fixture")
    }
}

#[tokio::test]
async fn late_counters_require_both_ids_and_never_change_accounting() {
    let id = "a".repeat(32);
    let usage = "llm-usage-277c5517-dafd-4831-a70c-55eec756512a";
    let pair = (id.clone(), usage.to_owned());
    let sample = json!([id, usage, true, 2, 104, 25, 17]);
    for invalid in [
        json!([sample, sample]),
        json!([[id, usage, false, 0, 0, 0, 0]]),
        json!([[id, format!("{usage}-1"), true, 2, 104, 25, 17]]),
        json!([[id, usage, true, 1_u64 << 53, 104, 25, 17]]),
    ] {
        assert!(decode(invalid.to_string().as_bytes(), std::slice::from_ref(&pair)).is_none());
    }
    let diagnostics = json!({"liftgate_recovery":{"receipt_verified":true,"status":"waiting","stage":"P0",
        "id":id,"usage_id":usage},"moderation_fallback":{"target_provider":PROVIDER},
        "request_chain":{"attempts":[{"id":format!("{usage}-2"),"routing_diagnostics_json":{}}]}});
    let row = json!({"id":usage,"status_code":200,"input_uncached_tokens":0,"input_cached_tokens":0,
        "output_tokens":0,"billable_tokens":0,"routing_diagnostics_json":diagnostics.to_string()});
    let mut later = diagnostics.clone();
    later["request_chain"]["attempts"][0]["routing_diagnostics_json"]["moderation_fallback"] =
        json!({"target_provider":"other"});
    let mut other = row.clone();
    other["routing_diagnostics_json"] = json!(later.to_string());
    let mut positive = row.clone();
    positive["output_tokens"] = json!(37);
    let mut unverified = row.clone();
    let mut unsigned = diagnostics.clone();
    unsigned["liftgate_recovery"]["receipt_verified"] = json!(false);
    unverified["routing_diagnostics_json"] = json!(unsigned.to_string());
    let mut rows = [row.clone(), other, positive, unverified];
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let app = Router::new().route(
        "/api/recovery/usage",
        post(move |headers: HeaderMap, Json(keys): Json<Vec<Key>>| async move {
            assert_eq!(headers["authorization"], "Bearer fixture-service-token");
            assert_eq!(keys, [pair]);
            count.fetch_add(1, Ordering::SeqCst);
            Json(json!([sample]))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listen");
    let origin = format!("http://{}", listener.local_addr().expect("address"));
    let serve = tokio::spawn(async move { axum::serve(listener, app).await.expect("serve") });
    let limiter = GlobalRequestLimiter::local(Arc::new(Config));
    super::super::with_fixture(&origin, async {
        for _ in 0..2 {
            project_usage(&mut rows, &limiter).await;
            let projected = rows[0]
                .as_object_mut()
                .expect("object")
                .remove("liftgate_usage")
                .expect("shared receipt");
            assert_eq!(projected["native_usage"]["outputTokens"], 17);
            assert_eq!(projected["native_usage"]["cachedReadTokens"], 104);
            assert_eq!(projected["usage_shared"], true);
            assert_eq!(rows[0], row);
            assert!(rows.iter().all(|item| item.get("liftgate_usage").is_none()));
        }
    })
    .await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    serve.abort();
}

#[test]
fn short_page_bursts_preserve_the_long_term_budget_and_expire_misses() {
    let mut state = State::default();
    let now = Instant::now();
    for _ in 0..READ_BURST {
        assert!(state.reserve(now));
    }
    assert!(!state.reserve(now));
    assert!(!state.reserve(now + READ_INTERVAL - Duration::from_millis(1)));
    assert!(state.reserve(now + READ_INTERVAL));
    assert!(!state.reserve(now + READ_INTERVAL));
    let key = ("k".to_owned(), "v".to_owned());
    state.remember(vec![key.clone()], HashMap::new(), now);
    assert!(matches!(state.lookup(&key, now), Some(Reading::Missing)));
    assert!(state.lookup(&key, now + READ_INTERVAL).is_none());
    assert!(state.reserve(now + READ_INTERVAL * 20));
}

#[tokio::test]
async fn a_missing_receipt_does_not_starve_the_next_page_or_race_its_detail() {
    let usage = "llm-usage-277c5517-dafd-4831-a70c-55eec756512a";
    let row = |digit: char| {
        let id = digit.to_string().repeat(32);
        let usage = format!("{}{digit}", &usage[..usage.len() - 1]);
        let info = json!({"liftgate_recovery":{"receipt_verified":true, "status":"waiting",
            "stage":"P0", "id":id,"usage_id":usage},"moderation_fallback":{"target_provider":PROVIDER}});
        json!({"id":usage,"status_code":200,"input_uncached_tokens":0,"input_cached_tokens":0,
            "output_tokens":0,"billable_tokens":0,"routing_diagnostics_json":info.to_string()})
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let app = Router::new().route(
        "/api/recovery/usage",
        post(move |Json(keys): Json<Vec<Key>>| {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                assert_eq!(keys.len(), 1);
                let (id, usage) = &keys[0];
                if id.starts_with('a') {
                    return Json(json!([]));
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
                Json(json!([[id, usage, true, 3, 4, 5, 6]]))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listen");
    let origin = format!("http://{}", listener.local_addr().expect("address"));
    let serve = tokio::spawn(async move { axum::serve(listener, app).await.expect("serve") });
    let limiter = GlobalRequestLimiter::local(Arc::new(Config));
    super::super::with_fixture(&origin, async {
        let mut first = [row('a')];
        project_usage(&mut first, &limiter).await;
        assert_eq!(first, [row('a')]);
        let mut page = [row('a'), row('b'), row('b')];
        let mut detail = [row('b')];
        tokio::join!(project_usage(&mut page, &limiter), project_usage(&mut detail, &limiter));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(page[0], row('a'));
        assert_eq!(page[1], page[2]);
        assert_eq!(detail[0], page[1]);
        assert_eq!(detail[0]["liftgate_usage"]["native_usage"]["outputTokens"], 6);
        for digit in ['c', 'd'] {
            let mut next = [row(digit)];
            project_usage(&mut next, &limiter).await;
            assert_eq!(next[0]["liftgate_usage"]["usage_shared"], true);
        }
        let mut deferred = [row('e'), row('b')];
        project_usage(&mut deferred, &limiter).await;
        assert_eq!(deferred[0]["liftgate_usage"]["state"], "pending");
        assert_eq!(deferred[1], detail[0]);
        assert_eq!(calls.load(Ordering::SeqCst), READ_BURST as usize);
    })
    .await;
    serve.abort();
}
