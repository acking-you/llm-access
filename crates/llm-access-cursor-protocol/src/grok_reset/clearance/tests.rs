use std::sync::atomic::{AtomicUsize, Ordering};

use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};

use super::*;

fn solution(cookie: &str) -> serde_json::Value {
    serde_json::json!({"status":"ok","solution":{"status":200,"userAgent":"Mozilla/5.0 test-browser","cookies":[{"name":"cf_clearance","value":cookie,"domain":".grok.com","expiry":4102444800.0}]}})
}

async fn solver(
    State(count): State<Arc<AtomicUsize>>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Json<serde_json::Value> {
    assert!(headers.get("authorization").is_none());
    assert!(headers.get("cookie").is_none());
    assert_eq!(
        body,
        serde_json::json!({"cmd":"request.get","url":"https://grok.com/","maxTimeout":60000,"returnOnlyCookies":true,"proxy":{"url":"http://127.0.0.1:8888/","username":"proxy-user","password":"proxy-pass"}})
    );
    Json(solution(&format!("cookie-{}", count.fetch_add(1, Ordering::SeqCst))))
}

async fn start(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (base, task)
}

pub(in crate::grok_reset) async fn provider()
-> (ClearanceProvider, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let (base, task) = start(
        Router::new()
            .route("/health", get(|| async { Json(serde_json::json!({"status":"ok"})) }))
            .route("/v1", post(solver))
            .with_state(calls.clone()),
    )
    .await;
    let proxy = ProviderProxyConfig {
        proxy_url: "http://127.0.0.1:8888".into(),
        proxy_username: Some("proxy-user".into()),
        proxy_password: Some("proxy-pass".into()),
    };
    let mut provider =
        ClearanceProvider::new(format!("{base}/v1"), "https://grok.com/".into(), Some(proxy))
            .unwrap();
    provider.cache = Default::default();
    provider.availability = Arc::new(super::super::availability::ResetAvailability::new(
        true,
        Some(format!("{base}/v1")),
    ));
    (provider, calls, task)
}

#[tokio::test]
async fn acquisition_is_single_flight_renews_and_ignores_stale_invalidation() {
    let (provider, calls, task) = provider().await;
    let (first, second) = tokio::join!(provider.get(), provider.get());
    let first = first.unwrap();
    assert_eq!(first.cf_clearance, second.unwrap().cf_clearance);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    provider
        .cache
        .lock()
        .await
        .get_mut(&provider.key)
        .unwrap()
        .valid_until = Instant::now();
    let renewed = provider.get().await.unwrap();
    assert_ne!(renewed.cf_clearance, first.cf_clearance);
    provider.invalidate(&first).await;
    assert_eq!(provider.get().await.unwrap().cf_clearance, renewed.cf_clearance);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    provider.invalidate(&renewed).await;
    assert_ne!(provider.get().await.unwrap().cf_clearance, renewed.cf_clearance);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    task.abort();
}

#[tokio::test]
async fn verification_failure_latches_across_accounts_without_submitting_a_redemption() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let (base, task) = start(
        Router::new()
            .route("/health", get(|| async { Json(serde_json::json!({"status":"ok"})) }))
            .route(
                "/v1",
                post(move || {
                    let counter = counter.clone();
                    async move {
                        counter.fetch_add(1, Ordering::SeqCst);
                        StatusCode::BAD_GATEWAY
                    }
                }),
            ),
    )
    .await;
    let mut provider =
        ClearanceProvider::new(format!("{base}/v1"), "https://grok.com/".into(), None).unwrap();
    provider.cache = Default::default();
    provider.availability = Arc::new(super::super::availability::ResetAvailability::new(
        true,
        Some(format!("{base}/v1")),
    ));
    assert!(provider.get().await.unwrap_err().definitely_rejected());
    // A newly constructed account client and a different egress must not
    // bypass a service-wide failure latch or start another browser.
    let mut other = ClearanceProvider::new(
        format!("{base}/v1"),
        "https://grok.com/".into(),
        Some(ProviderProxyConfig {
            proxy_url: "http://127.0.0.1:8889".into(),
            proxy_username: None,
            proxy_password: None,
        }),
    )
    .unwrap();
    other.availability = provider.availability.clone();
    other.cache = provider.cache.clone();
    for _ in 0..3 {
        assert!(provider.get().await.unwrap_err().definitely_rejected());
        assert!(other.get().await.unwrap_err().definitely_rejected());
    }
    assert_eq!(
        provider.availability.status().await,
        crate::grok_reset::GrokResetStatus::Unavailable
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    task.abort();
}

#[tokio::test]
async fn absent_service_never_starts_browser_or_billing_and_stays_unavailable() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let (base, task) = start(Router::new().fallback(move || {
        counter.fetch_add(1, Ordering::SeqCst);
        async { StatusCode::NOT_FOUND }
    }))
    .await;
    let mut provider =
        ClearanceProvider::new(format!("{base}/v1"), "https://grok.com/".into(), None).unwrap();
    provider.availability = Arc::new(super::super::availability::ResetAvailability::new(
        true,
        Some(format!("{base}/v1")),
    ));
    provider.cache = Default::default();
    let client = crate::grok_reset::GrokResetClient {
        client: reqwest::Client::new(),
        base,
        clearance: Some(provider),
    };
    for _ in 0..3 {
        assert!(
            client
                .inventory("secret")
                .await
                .unwrap_err()
                .definitely_rejected()
        );
        assert!(
            client
                .redeem("secret", "card")
                .await
                .unwrap_err()
                .definitely_rejected()
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1); // Only the first GET /health.
    task.abort();
}

#[test]
fn rejects_expired_missing_and_wrong_domain_clearance_and_bounds_lifetime() {
    let now = std::time::UNIX_EPOCH + Duration::from_secs(2_000_000_000);
    let decode = |value| serde_json::from_value::<SolverResponse>(value).unwrap();
    assert_eq!(
        parse_response(decode(solution("valid")), "https://grok.com/", now)
            .unwrap()
            .1,
        REFRESH_AFTER
    );
    for change in ["expired", "missing", "domain"] {
        let mut value = solution("valid");
        match change {
            "expired" => value["solution"]["cookies"][0]["expiry"] = 100.into(),
            "missing" => value["solution"]["cookies"] = serde_json::json!([]),
            _ => value["solution"]["cookies"][0]["domain"] = "evil-grok.com".into(),
        }
        assert!(parse_response(decode(value), "https://grok.com/", now).is_err());
    }
}

#[test]
fn proxy_credentials_are_separated_and_percent_decoded() {
    let proxy = ProviderProxyConfig {
        proxy_url: "http://user%40name:p%2B+word@127.0.0.1:8080".into(),
        proxy_username: None,
        proxy_password: None,
    };
    assert_eq!(
        solver_proxy(Some(&proxy)).unwrap(),
        Some(
            serde_json::json!({"url":"http://127.0.0.1:8080/","username":"user@name","password":"p++word"})
        )
    );
}

#[tokio::test]
async fn inventory_renews_after_challenge_but_redemption_is_never_retried() {
    let (provider, solves, solver_task) = provider().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let (base, rpc_task) = start(
        Router::new()
            .route(
                "/prod_mc_billing.ConsumerUiSvc/GetRemainingResets",
                post(move |headers: HeaderMap| {
                    let counter = counter.clone();
                    async move {
                        assert_eq!(headers["authorization"], "Bearer account-secret");
                        assert_eq!(headers["user-agent"], "Mozilla/5.0 test-browser");
                        let index = counter.fetch_add(1, Ordering::SeqCst);
                        if index == 0 {
                            (StatusCode::FORBIDDEN, [("cf-mitigated", "challenge")], Vec::new())
                        } else {
                            assert_eq!(headers["cookie"], "cf_clearance=cookie-1");
                            (StatusCode::OK, [("grpc-status", "0")], vec![0, 0, 0, 0, 0])
                        }
                    }
                }),
            )
            .route(
                "/prod_mc_billing.ConsumerUiSvc/RedeemReset",
                post({
                    let counter = calls.clone();
                    move || {
                        let counter = counter.clone();
                        async move {
                            counter.fetch_add(1, Ordering::SeqCst);
                            (StatusCode::FORBIDDEN, [("cf-mitigated", "challenge")])
                        }
                    }
                }),
            ),
    )
    .await;
    let client = crate::grok_reset::GrokResetClient {
        client: reqwest::Client::new(),
        base,
        clearance: Some(provider),
    };
    assert!(
        client
            .inventory("account-secret")
            .await
            .unwrap()
            .credits
            .is_empty()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(solves.load(Ordering::SeqCst), 2);
    assert!(
        client
            .redeem("account-secret", "card")
            .await
            .unwrap_err()
            .definitely_rejected()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(solves.load(Ordering::SeqCst), 2);
    solver_task.abort();
    rpc_task.abort();
}
