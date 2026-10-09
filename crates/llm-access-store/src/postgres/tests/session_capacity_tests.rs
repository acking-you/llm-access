use super::{super::PostgresControlRepository, *};

#[tokio::test]
async fn identity_ledger_is_atomic_across_connections_and_survives_snapshot_cleanup() {
    use llm_access_core::store::{CodexIdentityAlias, ControlStore};
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    let first = PostgresControlRepository::connect(&url, None)
        .await
        .expect("first connection");
    let second = PostgresControlRepository::connect(&url, None)
        .await
        .expect("second connection");
    let proposals = |suffix| {
        vec![
            CodexIdentityAlias {
                fingerprint: "a".repeat(64),
                id: format!("01900000-0000-7000-8000-{suffix:012}"),
            },
            CodexIdentityAlias {
                fingerprint: "b".repeat(64),
                id: format!("01900000-0000-7000-8001-{suffix:012}"),
            },
        ]
    };
    let a = proposals(1);
    let mut b = proposals(2);
    b.reverse();
    let (left, right) = tokio::join!(
        first.resolve_codex_identity_aliases(&a),
        second.resolve_codex_identity_aliases(&b)
    );
    let canonical = left.expect("first allocation");
    assert_eq!(canonical, right.expect("concurrent allocation uses same UUIDs"));
    assert_eq!(canonical.len(), 2);
    first
        .save_codex_session_snapshots(&[])
        .await
        .expect("expire routing snapshots");
    drop(first);
    drop(second);
    let restarted = PostgresControlRepository::connect(&url, None)
        .await
        .expect("reconnect");
    assert_eq!(
        restarted
            .resolve_codex_identity_aliases(&b)
            .await
            .expect("durable lookup"),
        canonical
    );
    let invalid = vec![CodexIdentityAlias {
        fingerprint: "invalid".into(),
        id: a[0].id.clone(),
    }];
    assert!(restarted
        .resolve_codex_identity_aliases(&invalid)
        .await
        .is_err());
    assert_eq!(
        restarted
            .resolve_codex_identity_aliases(&a)
            .await
            .expect("valid rows survive"),
        canonical
    );
}

#[tokio::test]
async fn codex_session_capacity_migration_enables_old_defaults_once_and_preserves_custom_policies()
{
    use llm_access_core::store::{AdminCodexAccountPatch, CodexSessionCapacityConfig};

    let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&database_url)
        .await
        .expect("isolated database");
    seed_test_codex_account_page_fixture(&database_url)
        .await
        .expect("seed accounts");
    let client = SqlxClient::connect(&database_url)
        .await
        .expect("test database");
    client.batch_execute(r#"
        DELETE FROM llm_access_schema_migrations WHERE version IN (83, 96, 97);
        UPDATE llm_codex_accounts SET settings_json = jsonb_set(settings_json, '{session_capacity}',
            '{"max_root_sessions":0,"window_seconds":600,"subagent_fallback_enabled":false,"max_children_per_root":8,"max_new_children_per_window":32}'::jsonb)
            WHERE account_name = 'codex-mid';
        UPDATE llm_codex_accounts SET settings_json = jsonb_set(settings_json, '{session_capacity}',
            '{"max_root_sessions":9,"window_seconds":120,"subagent_fallback_enabled":false,"max_children_per_root":3,"max_new_children_per_window":7}'::jsonb)
            WHERE account_name = 'codex-old';
        INSERT INTO llm_codex_accounts (account_name, account_id, status, auth_json, settings_json, created_at_ms, updated_at_ms)
        VALUES ('custom-disabled', 'acct-custom-disabled', 'active', '{"access_token":"fixture"}'::jsonb,
            '{"session_capacity":{"max_root_sessions":0,"window_seconds":120,"subagent_fallback_enabled":false,"max_children_per_root":3,"max_new_children_per_window":7}}'::jsonb, 1, 1);
    "#).await.expect("simulate version-82 accounts");

    let repo = PostgresControlRepository::connect(&database_url, None)
        .await
        .expect("run migration");
    for name in ["codex-new", "codex-mid"] {
        let account = repo
            .get_admin_codex_account(name)
            .await
            .expect("read migrated account")
            .expect("account");
        assert_eq!(account.session_capacity, CodexSessionCapacityConfig::default());
    }
    let custom = CodexSessionCapacityConfig {
        max_root_sessions: 9,
        window_seconds: 120,
        subagent_fallback_enabled: false,
        max_children_per_root: 3,
        ..llm_access_core::store::CodexSessionCapacityConfig::default()
    };
    assert_eq!(
        repo.get_admin_codex_account("codex-old")
            .await
            .expect("custom account")
            .expect("account")
            .session_capacity,
        custom
    );
    assert_eq!(
        repo.get_admin_codex_account("custom-disabled")
            .await
            .expect("disabled account")
            .expect("account")
            .session_capacity,
        CodexSessionCapacityConfig {
            max_root_sessions: 0,
            ..custom
        }
    );

    let disabled = CodexSessionCapacityConfig {
        max_root_sessions: 0,
        subagent_fallback_enabled: false,
        ..Default::default()
    };
    repo.patch_admin_codex_account("codex-new", AdminCodexAccountPatch {
        session_capacity: Some(disabled),
        updated_at_ms: 2000,
        ..Default::default()
    })
    .await
    .expect("explicit opt out");
    let restarted = PostgresControlRepository::connect(&database_url, None)
        .await
        .expect("reconnect");
    assert_eq!(
        restarted
            .get_admin_codex_account("codex-new")
            .await
            .expect("read opt out")
            .expect("account")
            .session_capacity,
        disabled
    );
}

#[tokio::test]
async fn codex_session_capacity_round_trips_through_patch_inventory_and_dispatch() {
    let Ok(database_url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping postgres integration test: TEST_POSTGRES_URL is not set");
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&database_url)
        .await
        .expect("isolated database");
    seed_test_codex_account_page_fixture(&database_url)
        .await
        .expect("seed accounts");
    let repo = PostgresControlRepository::connect(&database_url, None)
        .await
        .expect("capacity test fixture");
    let policy = llm_access_core::store::CodexSessionCapacityConfig {
        max_root_sessions: 7,
        window_seconds: 300,
        subagent_fallback_enabled: true,
        max_children_per_root: 3,
        ..llm_access_core::store::CodexSessionCapacityConfig::default()
    };
    let patched = repo
        .patch_admin_codex_account("codex-new", llm_access_core::store::AdminCodexAccountPatch {
            session_capacity: Some(policy),
            updated_at_ms: 1000,
            ..Default::default()
        })
        .await
        .expect("capacity test fixture")
        .expect("capacity test fixture");
    assert_eq!(patched.session_capacity, policy);
    assert_eq!(
        repo.get_admin_codex_account("codex-new")
            .await
            .expect("capacity test fixture")
            .expect("capacity test fixture")
            .session_capacity,
        policy
    );
    assert_eq!(
        repo.list_admin_codex_accounts()
            .await
            .expect("capacity test fixture")
            .into_iter()
            .find(|account| account.name == "codex-new")
            .expect("capacity test fixture")
            .session_capacity,
        policy
    );
    assert_eq!(
        repo.list_admin_codex_accounts_page(llm_access_core::store::AdminPageRequest {
            limit: 100,
            offset: 0
        })
        .await
        .expect("capacity test fixture")
        .accounts
        .into_iter()
        .find(|account| account.name == "codex-new")
        .expect("capacity test fixture")
        .session_capacity,
        policy
    );
    assert_eq!(
        repo.list_admin_codex_accounts_filtered_page(
            &llm_access_core::store::AdminCodexAccountPageQuery {
                search: Some("codex-new".into()),
                ..Default::default()
            },
            llm_access_core::store::AdminPageRequest {
                limit: 10,
                offset: 0
            }
        )
        .await
        .expect("capacity test fixture")
        .accounts[0]
            .session_capacity,
        policy
    );
    assert_eq!(
        repo.resolve_admin_codex_account_route("codex-new")
            .await
            .expect("capacity test fixture")
            .expect("capacity test fixture")
            .session_capacity,
        policy
    );
    assert_eq!(
        repo.get_admin_codex_account("codex-old")
            .await
            .expect("capacity test fixture")
            .expect("capacity test fixture")
            .session_capacity
            .max_root_sessions,
        5
    );
    repo.patch_admin_codex_account("codex-new", llm_access_core::store::AdminCodexAccountPatch {
        request_rpm_limit: Some(17),
        updated_at_ms: 1001,
        ..Default::default()
    })
    .await
    .expect("capacity test fixture");
    assert_eq!(
        repo.get_admin_codex_account("codex-new")
            .await
            .expect("capacity test fixture")
            .expect("capacity test fixture")
            .session_capacity,
        policy
    );
    let invalid = llm_access_core::store::CodexSessionCapacityConfig {
        window_seconds: 0,
        ..policy
    };
    assert!(repo
        .patch_admin_codex_account("codex-new", llm_access_core::store::AdminCodexAccountPatch {
            session_capacity: Some(invalid),
            updated_at_ms: 1002,
            ..Default::default()
        })
        .await
        .is_err());
}

#[tokio::test]
async fn codex_session_snapshots_replace_atomically_and_survive_reconnect() {
    use llm_access_core::store::{CodexSessionSnapshot, CodexSessionSnapshotKind, ControlStore};
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        return;
    };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await.expect("isolated database");
    let repo = PostgresControlRepository::connect(&url, None)
        .await
        .expect("repository");
    let snapshot = CodexSessionSnapshot {
        kind: Default::default(),
        account_identity: "account-a".into(),
        state: serde_json::json!({"version":1,"bindings":[{"thread":"a"}],"last_rotation_started_ms":42}),
        updated_at_ms: 123,
    };
    repo.save_codex_session_snapshots(std::slice::from_ref(&snapshot))
        .await
        .expect("save");
    let other = PostgresControlRepository::connect(&url, None)
        .await
        .expect("reconnect");
    assert_eq!(other.load_codex_session_snapshots().await.expect("load"), vec![snapshot.clone()]);
    assert!(
        repo.save_codex_session_snapshots(&[snapshot.clone(), snapshot.clone()])
            .await
            .is_err(),
        "duplicate identity violates primary key"
    );
    assert_eq!(
        other
            .load_codex_session_snapshots()
            .await
            .expect("old snapshot survives failed transaction"),
        vec![snapshot]
    );
    let identity_cache = CodexSessionSnapshot {
        kind: CodexSessionSnapshotKind::IdentityCache,
        account_identity: String::new(),
        state: serde_json::json!({"version":1,"rows":[]}),
        updated_at_ms: 124,
    };
    // Empty upstream account names cannot collide with the typed cache namespace.
    let empty_account = CodexSessionSnapshot {
        kind: CodexSessionSnapshotKind::Account,
        ..identity_cache.clone()
    };
    repo.save_codex_session_snapshots(&[identity_cache.clone(), empty_account.clone()])
        .await
        .expect("typed snapshots");
    let loaded = other
        .load_codex_session_snapshots()
        .await
        .expect("load typed snapshots");
    assert_eq!(loaded.len(), 2);
    assert!(loaded.contains(&identity_cache) && loaded.contains(&empty_account));
    let invalid = CodexSessionSnapshot {
        account_identity: "invalid-cache-account".into(),
        ..identity_cache
    };
    assert!(repo.save_codex_session_snapshots(&[invalid]).await.is_err());
    assert_eq!(
        other
            .load_codex_session_snapshots()
            .await
            .expect("atomic rollback"),
        loaded
    );
    repo.save_codex_session_snapshots(&[])
        .await
        .expect("empty snapshot deletes expired state");
    assert!(other
        .load_codex_session_snapshots()
        .await
        .expect("empty")
        .is_empty());
}
