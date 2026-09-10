use super::*;

fn frame(flag: u8, payload: &[u8]) -> Vec<u8> {
    let mut frame = vec![flag];
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}
fn success(payload: &[u8]) -> Vec<u8> {
    [frame(0, payload), frame(128, b"grpc-status: 0\r\n")].concat()
}

#[test]
fn validates_unary_frames_and_authoritative_grpc_status() {
    assert_eq!(decode_grpc_web(&success(&[0x52, 0]), None).unwrap(), vec![0x52, 0]);
    assert_eq!(decode_grpc_web(&frame(0, &[]), Some("0")).unwrap(), Vec::<u8>::new());
    for body in [
        vec![0],
        vec![0, 0, 0, 0, 2, 1],
        frame(1, &[]),
        [frame(0, &[]), frame(0, &[])].concat(),
        [success(&[]), frame(0, &[])].concat(),
        frame(0, &[]),
    ] {
        assert!(decode_grpc_web(&body, None).is_err());
    }
    assert!(decode_grpc_web(&success(&[]), Some("16")).is_err());
    let error = decode_grpc_web(&frame(128, b"grpc-status: 16\r\ngrpc-message: secret\r\n"), None)
        .unwrap_err();
    assert!(error.is_authentication());
    assert!(error.definitely_rejected());
    assert!(!error.to_string().contains("secret"));
    assert!(!GrokResetError::protocol("timeout").definitely_rejected());
}

#[tokio::test]
async fn inventory_and_redeem_use_verified_wire_fields_and_headers() {
    use axum::{Router, body::Bytes, http::HeaderMap, routing::post};
    let app = Router::new()
        .route(
            "/prod_mc_billing.ConsumerUiSvc/GetRemainingResets",
            post(|headers: HeaderMap, body: Bytes| async move {
                assert_eq!(headers["authorization"], "Bearer fixture");
                assert_eq!(headers["x-xai-token-auth"], "xai-grok-cli");
                assert_eq!(headers["content-type"], "application/grpc-web+proto");
                assert_eq!(body.as_ref(), &[0; 5]);
                // Literal wire bytes: repeated token=10, token_id=10,
                // grant timestamp=20, expiry timestamp=30.
                success(&[
                    0x52, 16, 0x52, 4, b'c', b'a', b'r', b'd', 0xa2, 1, 2, 8, 1, 0xf2, 1, 2, 8, 2,
                ])
            }),
        )
        .route(
            "/prod_mc_billing.ConsumerUiSvc/RedeemReset",
            post(|body: Bytes| async move {
                assert_eq!(body.as_ref(), &[0, 0, 0, 0, 6, 0x52, 4, b'c', b'a', b'r', b'd']);
                success(&[])
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (provider, _, solver_task) = clearance::tests::provider().await;
    let client = GrokResetClient {
        client: reqwest::Client::new(),
        base,
        clearance: Some(provider),
    };
    let credits = client.inventory("fixture").await.unwrap();
    assert_eq!(credits.credits[0], GrokResetCredit {
        id: "card".into(),
        granted_at_ms: Some(1000),
        expires_at_ms: Some(2000)
    });
    client.redeem("fixture", "card").await.unwrap();
    solver_task.abort();
    task.abort();
}

#[tokio::test]
async fn no_solver_means_no_direct_inventory_or_redemption_fallback() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = GrokResetClient {
        client: reqwest::Client::new(),
        base: format!("http://{}", listener.local_addr().unwrap()),
        clearance: None,
    };
    assert!(
        client
            .inventory("fixture")
            .await
            .unwrap_err()
            .definitely_rejected()
    );
    assert!(
        client
            .redeem("fixture", "card")
            .await
            .unwrap_err()
            .definitely_rejected()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err()
    );
}

#[test]
fn invalid_timestamps_do_not_create_spendable_cards() {
    assert_eq!(
        timestamp_ms(Some(prost_types::Timestamp {
            seconds: i64::MAX,
            nanos: 0
        })),
        None
    );
    assert_eq!(
        timestamp_ms(Some(prost_types::Timestamp {
            seconds: 1,
            nanos: -1
        })),
        None
    );
    assert!(
        !GrokResetCredit {
            id: "x".into(),
            granted_at_ms: None,
            expires_at_ms: None
        }
        .is_available(0)
    );
}

#[test]
fn browser_clearance_is_bounded_and_debug_redacted() {
    let valid = GrokResetBrowserCredentials {
        cf_clearance: "secret-cookie".into(),
        user_agent: "Mozilla/5.0".into(),
    };
    valid.validate().unwrap();
    assert!(!format!("{valid:?}").contains("secret-cookie"));
    for cookie in ["", "cookie; sso=other", "cookie\r\nInjected: value"] {
        let mut invalid = valid.clone();
        invalid.cf_clearance = cookie.into();
        assert!(invalid.validate().is_err());
    }
}
