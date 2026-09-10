use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use axum::{Json, Router, http::StatusCode, routing::get};

use super::*;

#[tokio::test]
async fn disabled_never_probes_even_with_an_endpoint() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let service = ResetAvailability::new(
        false,
        Some(format!("http://{}/v1", listener.local_addr().unwrap())),
    );
    for _ in 0..3 {
        assert_eq!(service.status().await, GrokResetStatus::Disabled);
        let error = service.require_available().await.unwrap_err();
        assert!(error.definitely_rejected());
        assert!(!error.is_authentication());
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn missing_and_invalid_configuration_latch_unavailable() {
    for endpoint in [None, Some("invalid".into()), Some("file:///tmp/v1".into())] {
        let service = ResetAvailability::new(true, endpoint);
        assert_eq!(service.status().await, GrokResetStatus::Unavailable);
        assert_eq!(service.status().await, GrokResetStatus::Unavailable);
    }
}

#[tokio::test]
async fn health_is_single_flight_and_failure_is_not_revived_by_recovery() {
    for initially_healthy in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let healthy = Arc::new(AtomicBool::new(initially_healthy));
        let router = Router::new().route(
            "/solver/health",
            get({
                let calls = calls.clone();
                let healthy = healthy.clone();
                move || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let healthy = healthy.load(Ordering::SeqCst);
                    async move {
                        (
                            if healthy { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE },
                            Json(serde_json::json!({"status":"ok"})),
                        )
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/solver/v1/", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let service = ResetAvailability::new(true, Some(endpoint.clone()));
        let expected = if initially_healthy {
            GrokResetStatus::Available
        } else {
            GrokResetStatus::Unavailable
        };
        let (a, b, c) = tokio::join!(service.status(), service.status(), service.status());
        assert_eq!((a, b, c), (expected, expected, expected));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        service.fail().await;
        healthy.store(true, Ordering::SeqCst);
        assert_eq!(service.status().await, GrokResetStatus::Unavailable);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // A fresh process state is the only way to recheck after recovery.
        assert_eq!(
            ResetAvailability::new(true, Some(endpoint)).status().await,
            GrokResetStatus::Available
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        task.abort();
    }
}

#[tokio::test]
async fn wrong_service_is_not_accepted_as_a_healthy_solver() {
    for body in
        ["<html>ok</html>".to_owned(), "{\"status\":\"error\"}".to_owned(), "x".repeat(4097)]
    {
        let router = Router::new().route(
            "/health",
            get(move || {
                let body = body.clone();
                async move { body }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let service = ResetAvailability::new(
            true,
            Some(format!("http://{}/v1", listener.local_addr().unwrap())),
        );
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        assert_eq!(service.status().await, GrokResetStatus::Unavailable);
        task.abort();
    }
}
