//! Full HTTP boundary against a disposable Postgres control plane.

use std::sync::Arc;

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request},
};
use llm_access::oauth::{OAuthAdminPlane, router};
use llm_access_core::store::{
    AdminCodexAccountStore, AdminCursorAccountPatch, AdminCursorAccountStore,
    CodexDefaultEnvironment, CodexRateLimitStatus, CursorUpstream, NewAdminCodexAccount,
    NewAdminCursorAccount, OAuthProvider, PublicStatusStore,
};
use llm_access_oauth::server::{GatewayClient, ServerConfig, application};
use llm_access_store::postgres::PostgresControlRepository;
use serde_json::{Value, json};
use tower::ServiceExt;

async fn assert_console_handoff_survives_manager_restart(
    base: &str,
    app: &Router,
    old_cookie: &str,
) {
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("client");
    let endpoint = format!("{base}/admin/llm-gateway/oauth/browser-session");
    let request = json!({"audience": "http://127.0.0.1:19194"});
    let denied = client
        .post(&endpoint)
        .header("host", "public.example")
        .header("x-forwarded-for", "203.0.113.42")
        .json(&request)
        .send()
        .await
        .expect("unauthorized issue");
    assert_eq!(denied.status().as_u16(), 403);
    let response = client
        .post(&endpoint)
        .json(&request)
        .send()
        .await
        .expect("issue");
    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let grant: Value = response.json().await.expect("grant");
    assert_eq!(grant["expires_in"], 60);
    let denied = client
        .post(format!("{endpoint}/consume"))
        .header("host", "public.example")
        .header("x-forwarded-for", "203.0.113.42")
        .json(&json!({"ticket": grant["ticket"], "audience": request["audience"]}))
        .send()
        .await
        .expect("unauthorized consume");
    assert_eq!(denied.status().as_u16(), 403);
    let (status, _, cookie) =
        call(app, Method::POST, "/api/console-session", None, json!({"ticket": grant["ticket"]}))
            .await;
    assert_eq!(status, 200, "fresh browser enters without a startup key");
    assert!(cookie.expect("session cookie").contains("HttpOnly"));

    let (restarted, _) = application(
        ServerConfig::new(
            "127.0.0.1:19194".parse().expect("bind"),
            None,
            "http://127.0.0.1:19191".into(),
        )
        .expect("config"),
        GatewayClient::new(base, base, None).expect("client"),
    )
    .expect("restart");
    let (status, _, _) =
        call(&restarted, Method::GET, "/api/sessions", Some(old_cookie), json!({})).await;
    assert_eq!(status, 401, "restart invalidates the old browser cookie");
    let grant: Value = client
        .post(&endpoint)
        .json(&request)
        .send()
        .await
        .expect("new grant")
        .json()
        .await
        .expect("JSON");
    let (status, _, cookie) = call(
        &restarted,
        Method::POST,
        "/api/console-session",
        Some(old_cookie),
        json!({"ticket": grant["ticket"]}),
    )
    .await;
    assert_eq!(status, 200, "console handoff replaces the stale cookie");
    let cookie = cookie.expect("renewed cookie");
    assert_ne!(cookie, old_cookie);
    let (status, inventory, _) =
        call(&restarted, Method::GET, "/api/sessions", Some(&cookie), json!({})).await;
    assert_eq!(status, 200);
    assert_eq!(inventory["errors"], json!([]));
    let (status, _, _) = call(
        &restarted,
        Method::POST,
        "/api/console-session",
        None,
        json!({"ticket": grant["ticket"]}),
    )
    .await;
    assert_eq!(status, 401, "a copied handoff ticket cannot be replayed");

    let grant: Value = client
        .post(&endpoint)
        .json(&json!({"audience": "http://localhost:19194"}))
        .send()
        .await
        .expect("alias grant")
        .json()
        .await
        .expect("JSON");
    let response = restarted
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/console-session")
                .header("host", "localhost:19194")
                .header("origin", "http://localhost:19194")
                .header("x-oauth-ui", "1")
                .header("content-type", "application/json")
                .body(Body::from(json!({"ticket": grant["ticket"]}).to_string()))
                .expect("alias request"),
        )
        .await
        .expect("alias response");
    assert_eq!(
        response.status().as_u16(),
        200,
        "configured loopback aliases keep their own audience"
    );
}

async fn call(
    app: &Router,
    method: Method,
    path: &str,
    cookie: Option<&str>,
    body: Value,
) -> (u16, Value, Option<String>) {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("host", "127.0.0.1:19194")
        .header("origin", "http://127.0.0.1:19194")
        .header("x-oauth-ui", "1")
        .header("content-type", "application/json");
    if let Some(cookie) = cookie {
        request = request.header("cookie", cookie);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body.to_string())).expect("request"))
        .await
        .expect("response");
    let status = response.status().as_u16();
    let cookie = response
        .headers()
        .get("set-cookie")
        .map(|v| v.to_str().expect("cookie").to_owned());
    let bytes = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    assert!(
        !String::from_utf8_lossy(&bytes).contains("secret-refresh"),
        "credential reached the browser"
    );
    (status, serde_json::from_slice(&bytes).expect("JSON"), cookie)
}

#[tokio::test]
async fn standalone_manager_lists_replaces_and_logs_out_via_the_real_gateway_api() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping gateway E2E: TEST_POSTGRES_URL is not set");
        return;
    };
    let repo = Arc::new(
        PostgresControlRepository::connect(&url, None)
            .await
            .expect("isolated control database"),
    );
    let name = format!("oauth-http-test-{}", uuid::Uuid::new_v4());
    repo.create_admin_cursor_account(NewAdminCursorAccount {
        name: name.clone(),
        upstream_provider: CursorUpstream::Grok,
        label: Some("preserved label".into()),
        email: Some("old@example.test".into()),
        user_id: Some("old-user".into()),
        source: "oauth-test".into(),
        auth_json: json!({"access_token":"old-access", "refresh_token":"old-secret-refresh"})
            .to_string(),
        request_max_concurrency: Some(3),
        request_min_start_interval_ms: Some(100),
        request_rpm_limit: 17,
        proxy_mode: "none".into(),
        proxy_config_id: None,
        created_at_ms: 1,
    })
    .await
    .expect("seed account");
    let old = repo
        .oauth_account_binding(&name, false)
        .await
        .expect("lookup")
        .expect("registered")
        .id;
    let gateway = router(repo.clone(), OAuthAdminPlane::Codex)
        .merge(router(repo.clone(), OAuthAdminPlane::Cursor));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("gateway listener");
    let base = format!("http://{}", listener.local_addr().expect("address"));
    let task = tokio::spawn(async move {
        axum::serve(listener, gateway)
            .await
            .expect("gateway server");
    });
    let (app, launch) = application(
        ServerConfig::new(
            "127.0.0.1:19194".parse().expect("bind"),
            None,
            "http://127.0.0.1:19191".into(),
        )
        .expect("config"),
        GatewayClient::new(&base, &base, None).expect("client"),
    )
    .expect("application");
    let key = url::Url::parse(&launch)
        .expect("launch URL")
        .fragment()
        .expect("fragment")
        .strip_prefix("key=")
        .expect("prefix")
        .to_owned();
    let (status, _, cookie) =
        call(&app, Method::POST, "/api/session", None, json!({"key":key})).await;
    assert_eq!(status, 200);
    let cookie = cookie.expect("authenticated UI cookie");
    assert_console_handoff_survives_manager_restart(&base, &app, &cookie).await;
    assert_cached_codex_quota(&repo, &app, &cookie).await;
    // A completed provider exchange is written only by the server-side client.
    let new_id = uuid::Uuid::new_v4().to_string();
    let response = reqwest::Client::builder().no_proxy().build().expect("client")
        .post(format!("{base}/admin/cursor-gateway/oauth/sessions"))
        .json(&json!({"id":new_id, "provider":"grok", "auth_json":{"access_token":"new-access", "refresh_token":"new-secret-refresh"}}))
        .send().await.expect("completed login");
    assert_eq!(response.status().as_u16(), 200);
    let (_, inventory, _) =
        call(&app, Method::GET, "/api/sessions", Some(&cookie), json!({})).await;
    assert_eq!(inventory["errors"], json!([]));
    let sessions = inventory["sessions"].as_array().expect("sessions");
    assert!(
        sessions
            .iter()
            .any(|s| s["id"] == old && s["binding"]["account_name"] == name)
    );
    assert!(
        sessions
            .iter()
            .any(|s| s["id"] == new_id && s["binding"].is_null())
    );
    assert_eq!(
        sessions
            .iter()
            .find(|s| s["id"] == old)
            .expect("bound OAuth")["metadata"]["availability"]["state"],
        "available"
    );
    assert_eq!(
        sessions
            .iter()
            .find(|s| s["id"] == new_id)
            .expect("unbound OAuth")["metadata"]["availability"]["state"],
        "unknown"
    );
    // Existing llm-access account updates become visible through GET alone;
    // the manager neither changes the OAuth login nor runs a provider probe.
    for (status, error, snapshot_error, expected) in [
        ("unavailable", None, None, "unavailable"),
        ("disabled", None, None, "disabled"),
        ("active", Some("runtime secret-refresh"), None, "unknown"),
        ("active", None, Some("snapshot secret-refresh"), "unknown"),
        ("active", None, None, "available"),
    ] {
        repo.patch_admin_cursor_account(&name, AdminCursorAccountPatch {
            status: Some(status.into()),
            last_error: Some(error.map(str::to_owned)),
            upstream_snapshot_error: Some(snapshot_error.map(str::to_owned)),
            updated_at_ms: 40,
            ..Default::default()
        })
        .await
        .expect("llm-access updates account state")
        .expect("account exists");
        let (status, inventory, _) =
            call(&app, Method::GET, "/api/sessions", Some(&cookie), json!({})).await;
        assert_eq!(status, 200);
        let observed = inventory["sessions"]
            .as_array()
            .expect("inventory")
            .iter()
            .find(|s| s["id"] == old)
            .expect("same OAuth ID");
        assert_eq!(observed["metadata"]["availability"]["state"], expected);
        assert_eq!(observed["metadata"]["availability"]["updated_at_ms"], 40);
        assert_eq!(observed["status"], "active", "login and availability are separate");
    }
    // A direct provider check must affect the bound login, even if its routing
    // account still says active. Later native snapshots supersede the failure.
    let credential = repo.oauth_credential(&old).await.expect("bound credential");
    for (error, expected) in [
        ("authentication_rejected", "unavailable"),
        ("quota_limited", "unknown"),
        ("transport_error", "unknown"),
    ] {
        repo.save_oauth_observation(
            &credential,
            &credential.auth_json,
            &credential.session.metadata,
            Some(error),
            50,
        )
        .await
        .expect("provider observation");
        let (_, inventory, _) =
            call(&app, Method::GET, "/api/sessions", Some(&cookie), json!({})).await;
        let observed = inventory["sessions"]
            .as_array()
            .expect("sessions")
            .iter()
            .find(|session| session["id"] == old)
            .expect("bound OAuth");
        assert_eq!(observed["metadata"]["availability"]["state"], expected);
        assert_eq!(observed["last_error"], error);
    }
    repo.patch_admin_cursor_account(&name, AdminCursorAccountPatch {
        upstream_snapshot_at_ms: Some(Some(60)),
        updated_at_ms: 60,
        ..Default::default()
    })
    .await
    .expect("native snapshot");
    let (_, inventory, _) =
        call(&app, Method::GET, "/api/sessions", Some(&cookie), json!({})).await;
    let observed = inventory["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .find(|session| session["id"] == old)
        .expect("bound OAuth");
    assert_eq!(observed["metadata"]["availability"]["state"], "available");

    let (status, _, _) = call(
        &app,
        Method::POST,
        &format!("/api/sessions/{old}/replace"),
        Some(&cookie),
        json!({"provider":"grok", "new_oauth_id":new_id}),
    )
    .await;
    assert_eq!(status, 200);
    let account = repo
        .get_admin_cursor_account(&name)
        .await
        .expect("account")
        .expect("present");
    assert_eq!(account.label.as_deref(), Some("preserved label"));
    assert_eq!(account.request_rpm_limit, 17);
    assert_eq!(account.request_max_concurrency, Some(3));
    assert!(
        repo.oauth_credential(&old)
            .await
            .expect("old login")
            .session
            .binding
            .is_none()
    );
    let (status, outcome, _) = call(
        &app,
        Method::POST,
        &format!("/api/sessions/{new_id}/logout"),
        Some(&cookie),
        json!({"provider":"grok"}),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(outcome["revocation"], "local_only");
    let account = repo
        .get_admin_cursor_account(&name)
        .await
        .expect("account")
        .expect("preserved");
    assert_eq!(account.status, "disabled");
    let current = repo
        .oauth_credential(&new_id)
        .await
        .expect("signed-out login");
    assert_eq!(current.auth_json, "{}");
    assert_eq!(
        current
            .session
            .binding
            .expect("binding retained")
            .account_name,
        name
    );
    let (status, _, _) = call(
        &app,
        Method::POST,
        &format!("/api/sessions/{new_id}/replace"),
        Some(&cookie),
        json!({"provider":"grok", "new_oauth_id":old}),
    )
    .await;
    assert_eq!(status, 200, "a displaced unbound login can be switched back");
    assert_eq!(
        repo.get_admin_cursor_account(&name)
            .await
            .expect("account")
            .expect("reactivated")
            .status,
        "active"
    );
    call(
        &app,
        Method::POST,
        &format!("/api/sessions/{old}/logout"),
        Some(&cookie),
        json!({"provider":"grok"}),
    )
    .await;
    repo.delete_admin_cursor_account(&name)
        .await
        .expect("delete test account");
    task.abort();
}

async fn assert_cached_codex_quota(repo: &PostgresControlRepository, app: &Router, cookie: &str) {
    let name = format!("oauth-cached-quota-{}", uuid::Uuid::new_v4());
    let previous = repo
        .codex_rate_limit_status()
        .await
        .expect("previous cache");
    repo.create_admin_codex_account(NewAdminCodexAccount {
        name: name.clone(),
        installation_id: uuid::Uuid::new_v4().to_string(),
        account_id: Some("cached-quota-account".into()),
        auth_json: json!({"access_token":"cached-access", "refresh_token":"cached-secret-refresh"})
            .to_string(),
        map_gpt53_codex_to_spark: false,
        auto_refresh_enabled: true,
        route_weight_tier: None,
        default_environment: CodexDefaultEnvironment::virtual_workspace("oauth-test", "UTC")
            .expect("environment"),
        created_at_ms: 1,
    })
    .await
    .expect("create cached-quota account");
    let old = repo
        .oauth_account_binding(&name, true)
        .await
        .expect("binding")
        .expect("registered")
        .id;
    let snapshot: CodexRateLimitStatus = serde_json::from_value(json!({
        "status":"ready", "refresh_interval_seconds":300, "last_checked_at":10,
        "last_success_at":10, "source_url":"https://chatgpt.com/backend-api/wham/usage",
        "error_message":null, "buckets":[], "accounts":[{
            "name":name, "status":"active", "plan_type":"Plus",
            "primary_remaining_percent":75.0, "secondary_remaining_percent":25.0,
            "rate_limit_reset_credits_available":3, "last_usage_checked_at":10,
            "last_usage_success_at":10, "usage_error_message":null
        }]
    }))
    .expect("native cached quota");
    repo.save_codex_rate_limit_status(snapshot.clone())
        .await
        .expect("save native quota");

    for rejected in [false, true] {
        if rejected {
            let observed = repo
                .oauth_credential(&old)
                .await
                .expect("current credential");
            repo.save_oauth_observation(
                &observed,
                &observed.auth_json,
                &json!({}),
                Some("authentication_rejected"),
                20,
            )
            .await
            .expect("record later provider failure");
        }
        let (status, inventory, _) =
            call(app, Method::GET, "/api/sessions", Some(cookie), json!({})).await;
        assert_eq!(status, 200);
        let session = inventory["sessions"]
            .as_array()
            .expect("sessions")
            .iter()
            .find(|session| session["id"] == old)
            .expect("cached-quota OAuth");
        assert_eq!(session["metadata"]["quota"]["primary_remaining_percent"], 75.0);
        assert_eq!(session["metadata"]["quota"]["secondary_remaining_percent"], 25.0);
        assert_eq!(session["metadata"]["quota"]["reset_credits_available"], 3);
        assert_eq!(session["checked_at_ms"], 10);
        assert_eq!(
            session["metadata"]["availability"]["state"],
            if rejected { "unavailable" } else { "available" }
        );
        assert_eq!(
            repo.oauth_credential(&old)
                .await
                .expect("read-only observation")
                .session
                .checked_at_ms,
            None
        );
    }

    let replacement = uuid::Uuid::new_v4().to_string();
    repo.create_oauth_session(
        &replacement,
        OAuthProvider::Codex,
        &json!({"access_token":"replacement-access", "refresh_token":"replacement-secret-refresh"})
            .to_string(),
        &json!({}),
        5,
    )
    .await
    .expect("unbound replacement");
    let (status, _, _) = call(
        app,
        Method::POST,
        &format!("/api/sessions/{old}/replace"),
        Some(cookie),
        json!({"provider":"codex", "new_oauth_id":replacement}),
    )
    .await;
    assert_eq!(status, 200);
    let (_, inventory, _) = call(app, Method::GET, "/api/sessions", Some(cookie), json!({})).await;
    let session = inventory["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .find(|session| session["id"] == replacement)
        .expect("replacement OAuth");
    assert!(
        session["metadata"]["quota"].is_null(),
        "replacement must not inherit displaced OAuth quota"
    );
    // A reader can still hold the prior account-name cache while a replacement
    // invalidation propagates. Its allowance predates this binding even though
    // this OAuth was created before the displaced login's last usage check.
    repo.save_codex_rate_limit_status(snapshot)
        .await
        .expect("simulate stale cached account snapshot");
    let (_, inventory, _) = call(app, Method::GET, "/api/sessions", Some(cookie), json!({})).await;
    let session = inventory["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .find(|session| session["id"] == replacement)
        .expect("replacement before its first check");
    assert!(
        session["metadata"]["quota"].is_null(),
        "a new binding rejects displaced quota before any OAuth check"
    );
    let observed = repo
        .oauth_credential(&replacement)
        .await
        .expect("replacement");
    let bound_at = observed.session.metadata["bound_at_ms"]
        .as_i64()
        .expect("binding time");
    repo.save_oauth_observation(&observed, &observed.auth_json, &json!({}), None, bound_at + 1)
        .await
        .expect("successful metadata updates preserve binding time");
    assert_eq!(
        repo.oauth_credential(&replacement)
            .await
            .expect("observed")
            .session
            .metadata["bound_at_ms"],
        bound_at
    );
    let (_, inventory, _) = call(app, Method::GET, "/api/sessions", Some(cookie), json!({})).await;
    let session = inventory["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .find(|session| session["id"] == replacement)
        .expect("replacement OAuth");
    assert!(
        session["metadata"]["quota"].is_null(),
        "stale native quota belongs to the previous binding"
    );
    repo.delete_admin_codex_account(&name)
        .await
        .expect("delete quota fixture");
    repo.save_codex_rate_limit_status(previous)
        .await
        .expect("restore native cache");
}
