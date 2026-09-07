use super::{super::PostgresControlRepository, *};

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
        max_new_children_per_window: 11,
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
        0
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
