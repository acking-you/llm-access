use super::*;

fn claim(user: &str, credit: &str) -> GrokResetClaim {
    GrokResetClaim {
        allow_new: true,
        account_name: "grok-test".into(),
        user_id: user.into(),
        credit_id: credit.into(),
        idempotency_key: uuid::Uuid::new_v4().to_string(),
        actor: "test".into(),
        usage: GrokResetUsage {
            observed_at_ms: 1,
            used_percent: 100.0,
            period_start: "1970-01-01T00:00:00Z".into(),
            period_end: "1970-01-02T00:00:00Z".into(),
        },
    }
}

#[tokio::test]
async fn durable_reset_serializes_aliases_replays_and_waits_for_fresh_restored_allowance() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = crate::postgres::tests::test_db_guard().await;
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("reset storage operation succeeds");
    let user = uuid::Uuid::new_v4().to_string();
    let first = claim(&user, "card-1");
    let mut alias = first.clone();
    alias.account_name = "alias".into();
    alias.idempotency_key = uuid::Uuid::new_v4().to_string();
    let (left, right) = tokio::join!(repo.claim_grok_reset(&first), repo.claim_grok_reset(&alias));
    let outcomes = [
        left.expect("reset storage operation succeeds"),
        right.expect("reset storage operation succeeds"),
    ];
    assert_eq!(
        outcomes
            .iter()
            .filter(|r| **r == GrokResetClaimResult::Claimed)
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|r| **r == GrokResetClaimResult::Busy)
            .count(),
        1
    );
    repo.finish_grok_reset(&user, "card-1", GrokResetOutcome::Completed, "accepted")
        .await
        .expect("reset storage operation succeeds");
    assert!(matches!(
        repo.claim_grok_reset(&first)
            .await
            .expect("reset storage operation succeeds"),
        GrokResetClaimResult::Replay {
            outcome: GrokResetOutcome::Completed,
            ..
        }
    ));
    let second = claim(&user, "card-2");
    assert_eq!(
        repo.claim_grok_reset(&second)
            .await
            .expect("reset storage operation succeeds"),
        GrokResetClaimResult::Busy
    );
    let mut restored = first.usage.clone();
    restored.used_percent = 0.0;
    repo.observe_grok_reset_usage(&user, &restored)
        .await
        .expect("reset storage operation succeeds");
    assert_eq!(
        repo.claim_grok_reset(&second)
            .await
            .expect("reset storage operation succeeds"),
        GrokResetClaimResult::Busy,
        "old read must not release barrier"
    );
    // The barrier uses the database's finish time. Derive the fresh test
    // observation from that clock so a remote Neon clock offset cannot make
    // this fixture accidentally stale.
    restored.observed_at_ms = repo
        .client
        .query_one(
            "SELECT (extract(epoch FROM finished_at) * 1000)::bigint FROM \
             llm_grok_reset_credit_attempts WHERE user_id = $1 AND credit_id = 'card-1'",
            &[&user],
        )
        .await
        .expect("read persisted finish time")
        .get::<_, i64>(0)
        + 1;
    repo.observe_grok_reset_usage(&user, &restored)
        .await
        .expect("reset storage operation succeeds");
    assert_eq!(
        repo.claim_grok_reset(&second)
            .await
            .expect("reset storage operation succeeds"),
        GrokResetClaimResult::Claimed
    );
    repo.finish_grok_reset(&user, "card-2", GrokResetOutcome::Uncertain, "timeout")
        .await
        .expect("reset storage operation succeeds");
    assert_eq!(
        repo.claim_grok_reset(&claim(&user, "card-3"))
            .await
            .expect("reset storage operation succeeds"),
        GrokResetClaimResult::Busy
    );
    let mut conflict = claim(&uuid::Uuid::new_v4().to_string(), "card-9");
    conflict.idempotency_key = second.idempotency_key;
    assert_eq!(
        repo.claim_grok_reset(&conflict)
            .await
            .expect("reset storage operation succeeds"),
        GrokResetClaimResult::Conflict
    );
}

#[tokio::test]
async fn definite_rejection_can_retry_with_a_new_key_but_same_key_replays() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = crate::postgres::tests::test_db_guard().await;
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("reset storage operation succeeds");
    let first = claim(&uuid::Uuid::new_v4().to_string(), "card");
    assert_eq!(
        repo.claim_grok_reset(&first)
            .await
            .expect("reset storage operation succeeds"),
        GrokResetClaimResult::Claimed
    );
    repo.finish_grok_reset(&first.user_id, &first.credit_id, GrokResetOutcome::Failed, "401")
        .await
        .expect("reset storage operation succeeds");
    assert!(matches!(
        repo.claim_grok_reset(&first)
            .await
            .expect("reset storage operation succeeds"),
        GrokResetClaimResult::Replay {
            outcome: GrokResetOutcome::Failed,
            ..
        }
    ));
    let mut retry = first.clone();
    retry.idempotency_key = uuid::Uuid::new_v4().to_string();
    retry.allow_new = false;
    assert_eq!(
        repo.claim_grok_reset(&retry)
            .await
            .expect("reset storage operation succeeds"),
        GrokResetClaimResult::Unavailable
    );
    retry.allow_new = true;
    assert_eq!(
        repo.claim_grok_reset(&retry)
            .await
            .expect("reset storage operation succeeds"),
        GrokResetClaimResult::Claimed
    );
}

#[tokio::test]
async fn grok_auto_reset_settings_default_off_and_survive_credential_reimport() {
    use llm_access_core::store::{
        AdminCursorAccountPatch, AdminCursorAccountStore, CursorUpstream, NewAdminCursorAccount,
    };
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = crate::postgres::tests::test_db_guard().await;
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("reset storage operation succeeds");
    let name = format!("reset-test-{}", uuid::Uuid::new_v4());
    let input = NewAdminCursorAccount {
        name: name.clone(),
        upstream_provider: CursorUpstream::Grok,
        label: None,
        email: None,
        user_id: None,
        source: "test".into(),
        auth_json: r#"{"access":"fixture"}"#.into(),
        request_max_concurrency: None,
        request_min_start_interval_ms: None,
        request_rpm_limit: 30,
        proxy_mode: "none".into(),
        proxy_config_id: None,
        created_at_ms: 1,
    };
    let account = repo
        .create_admin_cursor_account(input.clone())
        .await
        .expect("reset storage operation succeeds");
    assert!(!account.auto_reset_rate_limit_enabled);
    assert_eq!(account.auto_reset_rate_limit_threshold_percent, 3);
    let patch = AdminCursorAccountPatch {
        auto_reset_rate_limit_enabled: Some(true),
        auto_reset_rate_limit_threshold_percent: Some(1),
        updated_at_ms: 2,
        ..Default::default()
    };
    repo.patch_admin_cursor_account(&name, patch)
        .await
        .expect("reset storage operation succeeds")
        .expect("reset storage operation succeeds");
    let reimported = repo
        .create_admin_cursor_account(input)
        .await
        .expect("reset storage operation succeeds");
    assert!(reimported.auto_reset_rate_limit_enabled);
    assert_eq!(reimported.auto_reset_rate_limit_threshold_percent, 1);
    assert!(
        repo.patch_admin_cursor_account(&name, AdminCursorAccountPatch {
            auto_reset_rate_limit_threshold_percent: Some(0),
            ..Default::default()
        })
        .await
        .is_err()
    );
    repo.delete_admin_cursor_account(&name)
        .await
        .expect("reset storage operation succeeds");
}
