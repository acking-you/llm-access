use llm_access_core::{
    store::{
        AdminKiroAccountPatch, AdminKiroBalanceView, AdminKiroCacheView, AdminKiroStatusCacheUpdate,
    },
    usage::UsageEvent,
};

use super::{super::PostgresControlRepository, *};

pub(super) fn status(name: &str) -> AdminKiroStatusCacheUpdate {
    AdminKiroStatusCacheUpdate {
        account_name: name.into(),
        balance: Some(AdminKiroBalanceView {
            current_usage: 50.0,
            usage_limit: 550.0,
            remaining: 500.0,
            upstream_usage_limit: None,
            manual_usage_limit: None,
            upstream_current_usage: None,
            local_credit_usage: None,
            local_credit_missing_events: None,
            local_credit_history_complete: None,
            next_reset_at: None,
            subscription_title: Some("KIRO FREE".into()),
            user_id: Some(name.into()),
        }),
        cache: AdminKiroCacheView {
            status: "ready".into(),
            ..AdminKiroCacheView::default()
        },
        refreshed_at_ms: 100,
        expires_at_ms: 1_000_000,
        last_error: None,
    }
}

#[tokio::test]
async fn manual_budget_survives_refresh_replay_and_clear_with_per_account_credits() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url)
        .await
        .expect("isolated credit accounting fixture");
    seed_test_key_bundle(&url)
        .await
        .expect("isolated credit accounting fixture");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("isolated credit accounting fixture");
    let client = SqlxClient::connect(&url)
        .await
        .expect("isolated credit accounting fixture");
    client.batch_execute(r#"INSERT INTO llm_kiro_accounts
        (account_name, auth_method, status, auth_json, created_at_ms, updated_at_ms)
        VALUES ('manual-credit', 'social', 'active',
            '{"accessToken":"test","refreshToken":"test","provider":"Google","manualUsageLimit":20000}'::jsonb, 1, 1),
            ('ordinary-credit', 'social', 'active',
            '{"accessToken":"test","refreshToken":"test","provider":"Google"}'::jsonb, 1, 1)"#).await.expect("isolated credit accounting fixture");
    for name in ["manual-credit", "ordinary-credit"] {
        repo.save_admin_kiro_status_cache(status(name))
            .await
            .expect("isolated credit accounting fixture");
    }
    let cache = crate::local_dispatch_cache::LocalDispatchCache::empty();
    repo.attach_local_dispatch(std::sync::Arc::clone(&cache));
    repo.apply_local_kiro_account("manual-credit").await;
    repo.apply_local_kiro_account("ordinary-credit").await;
    let events = [
        UsageEvent {
            event_id: "manual-charge".into(),
            key_id: "key-1".into(),
            provider_type: ProviderType::Kiro,
            account_name: Some("manual-credit".into()),
            model: Some("claude-opus-5.5".into()),
            credit_usage: Some("12.5".into()),
            input_uncached_tokens: 100,
            created_at_ms: 200,
            ..UsageEvent::default()
        },
        UsageEvent {
            event_id: "other-charge".into(),
            key_id: "key-1".into(),
            provider_type: ProviderType::Kiro,
            account_name: Some("ordinary-credit".into()),
            model: Some("claude-opus-5.5".into()),
            credit_usage: Some("23.5".into()),
            input_uncached_tokens: 100,
            created_at_ms: 200,
            ..UsageEvent::default()
        },
        UsageEvent {
            event_id: "missing-charge".into(),
            key_id: "key-1".into(),
            provider_type: ProviderType::Kiro,
            account_name: Some("manual-credit".into()),
            model: Some("claude-sonnet-5.5".into()),
            credit_usage_missing: true,
            created_at_ms: 201,
            ..UsageEvent::default()
        },
    ];
    let batch = UsageRollupBatch::from_usage_events("credit-batch".into(), None, 300, &events)
        .expect("isolated credit accounting fixture");
    repo.apply_usage_rollup_batches(std::slice::from_ref(&batch))
        .await
        .expect("isolated credit accounting fixture");
    let balance = repo
        .get_admin_kiro_balance("manual-credit")
        .await
        .expect("isolated credit accounting fixture")
        .expect("isolated credit accounting fixture");
    assert_eq!(balance.current_usage, 12.5);
    assert_eq!(balance.remaining, 19_987.5);
    assert_eq!(balance.upstream_current_usage, Some(50.0));
    assert_eq!(balance.local_credit_missing_events, Some(1));
    let ordinary = repo
        .get_admin_kiro_balance("ordinary-credit")
        .await
        .expect("isolated credit accounting fixture")
        .expect("isolated credit accounting fixture");
    assert_eq!(ordinary.current_usage, 50.0);
    assert_eq!(ordinary.remaining, 500.0);
    let usage = repo
        .get_admin_account_usage(ProviderType::Kiro, "manual-credit")
        .await
        .expect("isolated credit accounting fixture")
        .expect("isolated credit accounting fixture");
    assert_eq!(usage.credit_total, 12.5);
    assert_eq!(usage.credit_missing_events, 1);

    let latest = repo
        .latest_account_usage(ProviderType::Kiro, &["manual-credit".into(), "missing".into()])
        .await
        .expect("latest usage");
    assert_eq!(latest.len(), 1);
    assert_eq!(latest["manual-credit"].last_used_at_ms, 201);
    assert_eq!(latest["manual-credit"].model, "claude-sonnet-5.5");
    assert!(repo
        .latest_account_usage(ProviderType::Cursor, &["manual-credit".into()])
        .await
        .expect("provider scope")
        .is_empty());

    // Concurrent replay and a stale/frozen upstream snapshot cannot increase
    // remaining, reset local usage, or debit the batch a second time.
    let (replay, refresh) = tokio::join!(
        repo.apply_usage_rollup_batches(std::slice::from_ref(&batch)),
        repo.save_admin_kiro_status_cache(status("manual-credit"))
    );
    assert_eq!(
        replay
            .expect("isolated credit accounting fixture")
            .already_applied_batch_count,
        1
    );
    refresh.expect("isolated credit accounting fixture");
    assert_eq!(
        repo.get_admin_kiro_balance("manual-credit")
            .await
            .expect("isolated credit accounting fixture")
            .expect("isolated credit accounting fixture")
            .remaining,
        19_987.5
    );
    // A delayed publisher reloads the committed value rather than pushing an
    // earlier snapshot back into the live dispatch cache.
    repo.publish_current_kiro_status("manual-credit")
        .await
        .expect("publish committed balance");
    assert_eq!(
        cache
            .direct_kiro_route("manual-credit")
            .expect("local route")
            .cached_balance
            .expect("local balance")
            .remaining,
        19_987.5
    );
    let mut changed = batch.clone();
    changed.account_model_deltas[0].credit_total += 1.0;
    assert!(repo.apply_usage_rollup_batches(&[changed]).await.is_err());

    repo.patch_admin_kiro_account("manual-credit", AdminKiroAccountPatch {
        manual_usage_limit: Some(None),
        updated_at_ms: 400,
        ..AdminKiroAccountPatch::default()
    })
    .await
    .expect("isolated credit accounting fixture");
    let cleared = repo
        .get_admin_kiro_balance("manual-credit")
        .await
        .expect("isolated credit accounting fixture")
        .expect("isolated credit accounting fixture");
    assert_eq!(cleared.current_usage, 50.0);
    assert_eq!(cleared.remaining, 500.0);
    assert_eq!(
        cache
            .direct_kiro_route("manual-credit")
            .expect("local route")
            .cached_balance
            .expect("local balance")
            .remaining,
        500.0
    );

    // Account suspension is a conditional status update, independent of the
    // credit ledger. A delayed refresh cannot turn it back on.
    let snapshot = repo
        .get_kiro_account_row("manual-credit")
        .await
        .expect("read snapshot")
        .expect("account");
    assert!(!repo
        .suspend_kiro_account("manual-credit", "{}", 500)
        .await
        .expect("stale snapshot"));
    assert!(repo
        .suspend_kiro_account("manual-credit", &snapshot.auth_json, 501)
        .await
        .expect("suspend"));
    assert!(!repo
        .suspend_kiro_account("manual-credit", &snapshot.auth_json, 502)
        .await
        .expect("duplicate denial"));
    assert!(cache.direct_kiro_route("manual-credit").is_none());
    let stale = llm_access_core::store::ProviderKiroAuthUpdate {
        account_name: snapshot.account_name,
        auth_json: snapshot.auth_json,
        auth_method: snapshot.auth_method,
        account_id: snapshot.account_id,
        profile_arn: snapshot.profile_arn,
        user_id: snapshot.user_id,
        status: "active".into(),
        last_error: None,
        refreshed_at_ms: 503,
    };
    assert!(repo.save_kiro_auth_update(stale).await.is_err());
    let row = repo
        .get_kiro_account_row("manual-credit")
        .await
        .expect("read account")
        .expect("account");
    assert_eq!(row.status, "disabled");
    let value: serde_json::Value = serde_json::from_str(&row.auth_json).expect("auth");
    assert_eq!(value["disabled"], true);
    assert_eq!(value["disabledReason"], "TEMPORARILY_SUSPENDED");
    assert_eq!(value["provider"], "Google");
    assert!(cache.direct_kiro_route("ordinary-credit").is_some());

    // Changing limits on every account must preserve a suspension and
    // immediately update the active dispatch cache.
    let limits = AdminKiroAccountPatch {
        max_concurrency: Some(5),
        rpm_limit: Some(10),
        updated_at_ms: 504,
        ..Default::default()
    };
    for name in ["manual-credit", "ordinary-credit"] {
        repo.patch_admin_kiro_account(name, limits.clone())
            .await
            .expect("update only limits")
            .expect("existing account");
        let updated = repo
            .get_kiro_account_row(name)
            .await
            .expect("query")
            .expect("account");
        assert_eq!(updated.max_concurrency, Some(5));
        assert_eq!(updated.rpm_limit, 10);
        let auth: serde_json::Value = serde_json::from_str(&updated.auth_json).expect("auth");
        assert_eq!(auth["kiroChannelMaxConcurrency"], 5);
        if name == "manual-credit" {
            assert_eq!(updated.status, "disabled");
            assert_eq!(updated.last_error, row.last_error);
            let mut expected = value.clone();
            expected["kiroChannelMaxConcurrency"] = 5.into();
            assert_eq!(auth, expected);
            assert!(cache.direct_kiro_route(name).is_none());
        }
    }
    let route = cache
        .direct_kiro_route("ordinary-credit")
        .expect("active account");
    assert_eq!(route.account_request_max_concurrency, Some(5));
    assert_eq!(route.account_request_rpm_limit, 10);
    let rate = AdminKiroAccountPatch {
        rpm_limit: Some(8),
        updated_at_ms: 506,
        ..Default::default()
    };
    let parallel = AdminKiroAccountPatch {
        max_concurrency: Some(4),
        updated_at_ms: 505,
        ..Default::default()
    };
    let (a, b) = tokio::join!(
        repo.patch_admin_kiro_account("ordinary-credit", rate),
        repo.patch_admin_kiro_account("ordinary-credit", parallel),
    );
    a.expect("rate update").expect("account");
    b.expect("concurrency update").expect("account");
    let row = repo
        .get_kiro_account_row("ordinary-credit")
        .await
        .expect("read")
        .expect("account");
    assert_eq!((row.max_concurrency, row.rpm_limit, row.updated_at_ms), (Some(4), 8, 506));
    assert!(repo
        .patch_admin_kiro_account("missing", limits)
        .await
        .expect("no resurrection")
        .is_none());
}
