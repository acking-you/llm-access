use llm_access_core::store::{
    KiroCatalogObservation, KiroCatalogOrigin, KiroClaudeDenial, KiroClaudeUpdate,
    KiroSecurityFilter, KiroSecurityKind,
};

use super::{super::PostgresControlRepository, *};

const START: i64 = 1_798_732_800_000;
const DAY: i64 = 86_400_000;
const NAME: &str = "kiro-credit";

fn page(day_start_ms: i64) -> KiroSecurityFilter {
    KiroSecurityFilter {
        day_start_ms,
        kind: None,
        through_id: None,
        page: AdminPageRequest {
            limit: 100,
            offset: 0,
        },
    }
}

#[tokio::test]
async fn kiro_security_records_whole_directories_in_order_across_midnight_and_restart(
) -> anyhow::Result<()> {
    use KiroCatalogOrigin::{Manual, Nightly, Request};
    use KiroSecurityKind::{ClaudeFirstMissing, ClaudeLost, ClaudeRecovered, ClaudeRestricted};
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else { return Ok(()) };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await?;
    seed_test_kiro_account_page_fixture(&url).await?;
    let repo = PostgresControlRepository::connect(&url, None).await?;
    let digest = "1".repeat(64);
    let scope = "2".repeat(64);
    let update = |at, consent: Option<bool>, source| {
        KiroClaudeUpdate::Catalog(KiroCatalogObservation {
            at_ms: START + at,
            model_count: 2,
            listed: vec![
                "demo".into(),
                if consent.is_some() { "claude" } else { "another" }.into(),
            ],
            claude: consent
                .map(|allowed| [("claude".into(), allowed)].into())
                .unwrap_or_default(),
            scope_digest: Some(scope.clone()),
            observed_via: Some(source),
            ..Default::default()
        })
    };
    let write = |value| repo.update_claude_history(NAME, &digest, value);
    write(update(-1, Some(true), Request)).await?;
    write(KiroClaudeUpdate::ClaimNight(START)).await?;
    write(KiroClaudeUpdate::Denial(KiroClaudeDenial {
        at_ms: START,
        model: "claude".into(),
    }))
    .await?;
    write(KiroClaudeUpdate::ModelRejected {
        scope_digest: scope.clone(),
        model: "claude".into(),
        at_ms: START,
    })
    .await?;
    assert_eq!(repo.kiro_security_brief(page(START)).await?.total, 0);
    write(update(0, None, Nightly)).await?;
    write(update(1, None, Nightly)).await?;
    write(update(30, Some(true), Request)).await?;
    write(update(20, None, Request)).await?;
    write(update(40, Some(false), Manual)).await?;
    let first = repo.kiro_security_brief(page(START)).await?;
    assert_eq!(first.total, 3);
    let kinds = first
        .events
        .iter()
        .map(|e| (e.kind, e.source.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(kinds, [
        (ClaudeRestricted, "manual"),
        (ClaudeRecovered, "request"),
        (ClaudeLost, "nightly")
    ]);
    assert_eq!(first.events[2].previous_at_ms, Some(START - 1));
    assert_eq!(first.events[1].previous_at_ms, Some(START + 1));
    write(update(60, None, Request)).await?;
    write(update(DAY, Some(true), Manual)).await?;
    // A new identity or region has no previous directory to compare against.
    repo.update_claude_history(NAME, &"a".repeat(64), update(70, None, Manual))
        .await?;
    let KiroClaudeUpdate::Catalog(mut changed) = update(DAY + 10, None, Manual) else {
        unreachable!()
    };
    changed.scope_digest = Some("f".repeat(64));
    write(KiroClaudeUpdate::Catalog(changed)).await?;
    let reopened = PostgresControlRepository::connect(&url, None).await?;
    let summary = reopened.kiro_security_brief(page(START)).await?;
    assert_eq!(summary.total, 5);
    assert_eq!(summary.events[0].kind, ClaudeFirstMissing);
    let losses = summary
        .counts
        .iter()
        .find(|r| r.kind == Some(ClaudeLost))
        .expect("losses");
    assert_eq!((losses.accounts, losses.changes), (1, 2));
    let mut slice = page(START);
    slice.through_id = Some(first.through_id);
    slice.page = AdminPageRequest {
        limit: 1,
        offset: 1,
    };
    let old = reopened.kiro_security_brief(slice).await?;
    assert_eq!(old.total, 3);
    assert_eq!(old.events.len(), 1);
    assert_eq!(old.events[0].id, first.events[1].id);
    let mut filtered = page(START);
    filtered.kind = Some(ClaudeLost);
    assert_eq!(reopened.kiro_security_brief(filtered).await?.total, 2);
    let next = reopened.kiro_security_brief(page(START + DAY)).await?;
    assert_eq!(next.total, 1);
    assert_eq!(next.events[0].kind, ClaudeRecovered);
    assert!(next
        .counts
        .iter()
        .any(|r| r.day_start_ms == START && r.kind.is_none() && r.changes == 5));
    Ok(())
}

#[tokio::test]
async fn kiro_security_separates_reauthentication_suspension_and_transient_status(
) -> anyhow::Result<()> {
    use KiroSecurityKind::{AuthInvalid, AuthRecovered, AuthWarning, Suspended};
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else { return Ok(()) };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await?;
    seed_test_kiro_account_page_fixture(&url).await?;
    let repo = PostgresControlRepository::connect(&url, None).await?;
    let run = async |sql: String| repo.client.batch_execute(&sql).await;
    let disable = |reason: &str, at| {
        format!(
            "UPDATE llm_kiro_accounts SET status='disabled',
        auth_json=jsonb_build_object('disabledReason','{reason}'), updated_at_ms={}
        WHERE account_name='{NAME}'",
            START + at
        )
    };
    let enable = |at| {
        format!(
            "UPDATE llm_kiro_accounts SET status='active', auth_json='{{}}'::jsonb,
        updated_at_ms={} WHERE account_name='{NAME}'",
            START + at
        )
    };
    run(disable("manual", 1)).await?;
    run(enable(2)).await?;
    let status = |at, error: Option<&str>| {
        let mut record = kiro_credit_usage_tests::status(NAME);
        record.refreshed_at_ms = START + at;
        record.expires_at_ms = START + DAY;
        record.cache.last_checked_at = Some(START + at);
        record.cache.last_success_at = error.is_none().then_some(START + at);
        record.last_error = error.map(str::to_owned);
        if error.is_some() {
            record.cache.status = "degraded".into();
        }
        record
    };
    for (at, error) in [(3, Some("402")), (4, Some("timeout 4012ms")), (5, None)] {
        repo.save_admin_kiro_status_cache(status(at, error)).await?;
    }
    assert_eq!(repo.kiro_security_brief(page(START)).await?.total, 0);
    repo.save_admin_kiro_status_cache(status(6, Some("401 Unauthorized private-data")))
        .await?;
    repo.save_admin_kiro_status_cache(status(7, Some("401 Unauthorized")))
        .await?;
    run(disable("invalid_refresh_token", 8)).await?;
    run(disable("invalid_refresh_token", 9)).await?;
    repo.save_admin_kiro_status_cache(status(10, None)).await?;
    run(enable(11)).await?;
    // A response started before the manual re-enable can arrive late.
    repo.save_admin_kiro_status_cache(status(10, None)).await?;
    let open = repo.kiro_security_brief(page(START)).await?;
    assert_eq!(open.total, 2);
    assert_eq!(open.events[0].kind, AuthInvalid);
    assert_eq!(open.events[1].kind, AuthWarning);
    repo.save_admin_kiro_status_cache(status(12, None)).await?;
    repo.save_admin_kiro_status_cache(status(13, None)).await?;
    run(disable("TEMPORARILY_SUSPENDED", 14)).await?;
    let brief = repo.kiro_security_brief(page(START)).await?;
    assert_eq!(brief.total, 4);
    assert_eq!(brief.events[0].kind, Suspended);
    assert_eq!(brief.events[1].kind, AuthRecovered);
    assert_eq!(brief.events[1].observed_at_ms, START + 12);
    let safe = serde_json::to_string(&brief)?;
    for field in ["identity_digest", "private-data", "last_error", "auth_json", "user-credit"] {
        assert!(!safe.contains(field));
    }
    run(enable(15)).await?;
    run(format!(
        "UPDATE llm_kiro_accounts SET last_refresh_at_ms={0},
        updated_at_ms={0}, last_error=NULL WHERE account_name='{NAME}'",
        START + 16
    ))
    .await?;
    repo.save_admin_kiro_status_cache(status(17, Some("401")))
        .await?;
    run(disable("invalid_refresh_token", 17)).await?;
    let latest = repo.kiro_security_brief(page(START)).await?;
    assert_eq!(latest.total, 7);
    assert_eq!(latest.events[0].kind, AuthInvalid);
    assert_eq!(latest.events[1].kind, AuthWarning);
    assert_eq!(latest.events[2].kind, AuthRecovered);
    assert_eq!(latest.events[2].source, "refresh");
    Ok(())
}

#[tokio::test]
async fn kiro_security_upgrade_keeps_prior_issues_as_baseline_only() -> anyhow::Result<()> {
    use sqlx_core::{query_scalar::query_scalar, raw_sql::raw_sql};

    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else { return Ok(()) };
    let _guard = test_db_guard().await;
    reset_test_db(&url).await?;
    let client = SqlxClient::connect(&url).await?;
    let mut tx = client.pool.begin().await?;
    // Isolate the three pre-upgrade tables, including a populated cache, in a
    // transactional schema. No triggers or functions follow CREATE LIKE.
    raw_sql(r#"
        CREATE SCHEMA kiro_brief_upgrade;
        CREATE TABLE kiro_brief_upgrade.llm_kiro_accounts (LIKE llm_kiro_accounts INCLUDING ALL);
        CREATE TABLE kiro_brief_upgrade.llm_kiro_status_cache (LIKE llm_kiro_status_cache INCLUDING ALL);
        CREATE TABLE kiro_brief_upgrade.llm_kiro_claude_history (LIKE llm_kiro_claude_history INCLUDING ALL);
        SET LOCAL search_path TO kiro_brief_upgrade;
        INSERT INTO llm_kiro_accounts
          (account_name,auth_method,status,auth_json,created_at_ms,updated_at_ms)
        VALUES ('expired','social','disabled','{"disabled_reason":"invalid_refresh_token"}',1,10),
               ('off','social','disabled','{}',1,12),
               ('check','social','active','{}',1,14);
        INSERT INTO llm_kiro_status_cache
          (account_name,status,balance_json,cache_json,refreshed_at_ms,expires_at_ms)
        VALUES ('check','degraded','{}','{"error_message":"401 Unauthorized"}',15,20);
        INSERT INTO llm_kiro_claude_history (account_name,identity_digest,latest)
        VALUES ('check',repeat('c',64),'{"at_ms":7,"model_count":1,"claude":{}}');
    "#).execute(&mut *tx).await?;
    let migration = llm_access_migrations::postgres_migrations()
        .iter()
        .find(|item| item.version == 133)
        .expect("security brief migration");
    raw_sql(migration.sql).execute(&mut *tx).await?;
    let baselines =
        query_scalar::<_, i64>("SELECT count(*) FROM llm_kiro_security_events WHERE baseline")
            .fetch_one(&mut *tx)
            .await?;
    assert_eq!(baselines, 2);
    raw_sql(
        r#"
        UPDATE llm_kiro_accounts SET status='active',auth_json='{}',updated_at_ms=40
        WHERE account_name='expired';
        UPDATE llm_kiro_accounts SET last_refresh_at_ms=50,updated_at_ms=50
        WHERE account_name='expired';
        UPDATE llm_kiro_claude_history SET latest=
            '{"at_ms":60,"model_count":2,"claude":{"claude":true}}' WHERE account_name='check';
    "#,
    )
    .execute(&mut *tx)
    .await?;
    let changes = query_scalar::<_, String>(
        "SELECT kind FROM llm_kiro_security_events
        WHERE NOT baseline ORDER BY id",
    )
    .fetch_all(&mut *tx)
    .await?;
    assert_eq!(changes, ["auth_recovered", "claude_recovered"]);
    raw_sql("DELETE FROM llm_kiro_accounts WHERE account_name='expired'")
        .execute(&mut *tx)
        .await?;
    let n = query_scalar::<_, i64>(
        "SELECT count(*) FROM llm_kiro_security_events WHERE account_name='expired'",
    )
    .fetch_one(&mut *tx)
    .await?;
    assert_eq!(n, 0);
    tx.rollback().await?;
    Ok(())
}
