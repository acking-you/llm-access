use llm_access_core::store::{
    AdminCodexAccountStore, AdminProxyStore, ManagedAccountPatch, NewAdminProxyConfig,
    ProviderCodexAuthUpdate, ProviderRouteStore,
};

use super::*;

async fn repository() -> Option<PostgresControlRepository> {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("skipping OAuth Postgres integration test: TEST_POSTGRES_URL is not set");
        return None;
    };
    super::super::tests::ensure_test_db_schema(&url)
        .await
        .expect("initialize isolated schema");
    Some(
        PostgresControlRepository::connect(&url, None)
            .await
            .expect("isolated test database"),
    )
}

async fn seed(
    repo: &PostgresControlRepository,
    provider: OAuthProvider,
) -> (String, String, String) {
    let name = format!("oauth-test-{}", uuid::Uuid::new_v4());
    let auth = json!({"access_token": "old-access", "refresh_token": "old-refresh", "account_id": "old-upstream"}).to_string();
    if provider == OAuthProvider::Codex {
        query(
            "INSERT INTO llm_codex_accounts (account_name, installation_id, status, auth_json, \
             settings_json,
            created_at_ms, updated_at_ms) VALUES ($1, $2::uuid, 'active', $3::jsonb,
            '{\"request_rpm_limit\":17,\"auth_refresh_enabled\":false}'::jsonb, 1, 1)",
        )
        .bind(&name)
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(&auth)
        .execute(&repo.client.pool)
        .await
        .expect("seed Codex");
    } else {
        query(
            "INSERT INTO llm_managed_accounts (account_id, upstream_provider, label, status, \
             auth_json,
            request_rpm_limit, created_at_ms, updated_at_ms) VALUES ($1, $2, 'keep-label', \
             'active', $3::jsonb, 17, 1, 1)",
        )
        .bind(&name)
        .bind(provider.as_str())
        .bind(&auth)
        .execute(&repo.client.pool)
        .await
        .expect("seed Cursor/Grok");
    }
    let session = repo
        .oauth_account_binding(&name, provider == OAuthProvider::Codex)
        .await
        .expect("binding query")
        .expect("insert trigger registered OAuth");
    (name, session.id, auth)
}

async fn new_login(
    repo: &PostgresControlRepository,
    provider: OAuthProvider,
    suffix: &str,
) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let auth = json!({"access_token": format!("new-access-{suffix}"), "refresh_token": format!("new-refresh-{suffix}"), "account_id": suffix}).to_string();
    repo.create_oauth_session(
        &id,
        provider,
        &auth,
        &json!({"email": "new@example.test", "subject": suffix, "account_id": suffix}),
        10,
    )
    .await
    .expect("new unbound login");
    id
}

async fn clean(
    repo: &PostgresControlRepository,
    provider: OAuthProvider,
    account: &str,
    ids: &[String],
) {
    if provider == OAuthProvider::Codex {
        query("DELETE FROM llm_codex_accounts WHERE account_name = $1")
            .bind(account)
            .execute(&repo.client.pool)
            .await
            .expect("delete test account");
    } else {
        query("DELETE FROM llm_managed_accounts WHERE account_id = $1")
            .bind(account)
            .execute(&repo.client.pool)
            .await
            .expect("delete test account");
    }
    for id in ids {
        query("DELETE FROM llm_oauth_sessions WHERE id = $1::uuid")
            .bind(id)
            .execute(&repo.client.pool)
            .await
            .expect("delete test OAuth");
    }
}

fn account_for_login(name: String, credential: &OAuthCredential) -> NewManagedAccount {
    NewManagedAccount {
        name,
        upstream_provider: match credential.session.provider {
            OAuthProvider::Cursor => llm_access_core::store::ManagedAccountProvider::Cursor,
            OAuthProvider::Grok => llm_access_core::store::ManagedAccountProvider::Grok,
            OAuthProvider::GrokBot => llm_access_core::store::ManagedAccountProvider::GrokBot,
            OAuthProvider::Antigravity => {
                llm_access_core::store::ManagedAccountProvider::Antigravity
            },
            OAuthProvider::Codex => unreachable!(),
        },
        label: Some("OAuth account".into()),
        email: Some("new@example.test".into()),
        user_id: None,
        source: "admin".into(),
        auth_json: credential.auth_json.clone(),
        request_max_concurrency: Some(6),
        request_min_start_interval_ms: None,
        request_rpm_limit: 30,
        proxy_mode: "inherit".into(),
        proxy_config_id: None,
        created_at_ms: 20,
    }
}

#[tokio::test]
async fn unbound_oauth_account_creation_keeps_id_and_serializes_competing_bindings() {
    let _guard = super::super::tests::test_db_guard().await;
    let Some(repo) = repository().await else {
        return;
    };
    for provider in [
        OAuthProvider::Cursor,
        OAuthProvider::Grok,
        OAuthProvider::GrokBot,
        OAuthProvider::Antigravity,
    ] {
        let id = new_login(&repo, provider, "create-account").await;
        let credential = repo.oauth_credential(&id).await.expect("credential");
        let first = format!("oauth-create-{}", uuid::Uuid::new_v4());
        let second = format!("oauth-create-{}", uuid::Uuid::new_v4());
        let (a, b) = tokio::join!(
            repo.create_managed_account_from_oauth(
                &credential,
                account_for_login(first.clone(), &credential)
            ),
            repo.create_managed_account_from_oauth(
                &credential,
                account_for_login(second.clone(), &credential)
            ),
        );
        assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
        let (created, absent) = if a.is_ok() { (first, second) } else { (second, first) };
        assert!(repo
            .get_managed_account(&absent)
            .await
            .expect("account lookup")
            .is_none());
        let binding = repo
            .oauth_account_binding(&created, false)
            .await
            .expect("binding")
            .expect("bound");
        assert_eq!(binding.id, id);
        let account = repo
            .get_managed_account(&created)
            .await
            .expect("account")
            .expect("present");
        assert_eq!(account.request_max_concurrency, Some(6));
        assert_eq!(account.request_rpm_limit, 30);
        let auth = repo.oauth_credential(&id).await.expect("bound auth");
        assert_eq!(
            serde_json::from_str::<Value>(&auth.auth_json).expect("json"),
            serde_json::from_str::<Value>(&credential.auth_json).expect("json")
        );
        let row = query(
            "SELECT count(*), bool_and(auth_json = '{}'::jsonb) FROM llm_oauth_sessions WHERE id \
             = $1::uuid OR last_account_name = $2",
        )
        .bind(&id)
        .bind(&created)
        .fetch_one(&repo.client.pool)
        .await
        .expect("single owner");
        assert_eq!(row.get::<i64, _>(0), 1);
        assert!(row.get::<bool, _>(1));
        clean(&repo, provider, &created, &[id]).await;
    }
}

#[tokio::test]
async fn unbound_oauth_account_creation_rejects_name_collision_and_stale_credentials() {
    let _guard = super::super::tests::test_db_guard().await;
    let Some(repo) = repository().await else {
        return;
    };
    let provider = OAuthProvider::GrokBot;
    let (name, old_id, old_auth) = seed(&repo, provider).await;
    let id = new_login(&repo, provider, "collision").await;
    let credential = repo.oauth_credential(&id).await.expect("credential");
    assert!(repo
        .create_managed_account_from_oauth(
            &credential,
            account_for_login(name.clone(), &credential)
        )
        .await
        .is_err());
    assert!(repo
        .oauth_credential(&id)
        .await
        .expect("unbound")
        .session
        .binding
        .is_none());
    assert_eq!(
        serde_json::from_str::<Value>(
            &repo
                .oauth_credential(&old_id)
                .await
                .expect("unchanged")
                .auth_json
        )
        .expect("json"),
        serde_json::from_str::<Value>(&old_auth).expect("json")
    );
    repo.save_oauth_observation(
        &credential,
        r#"{"access_token":"rotated-access"}"#,
        &credential.session.metadata,
        None,
        30,
    )
    .await
    .expect("rotate");
    let fresh_name = format!("oauth-create-{}", uuid::Uuid::new_v4());
    assert!(repo
        .create_managed_account_from_oauth(
            &credential,
            account_for_login(fresh_name.clone(), &credential)
        )
        .await
        .is_err());
    assert!(repo
        .get_managed_account(&fresh_name)
        .await
        .expect("not created")
        .is_none());
    clean(&repo, provider, &name, &[id, old_id]).await;
}

#[tokio::test]
async fn codex_oauth_keeps_fixed_proxy_when_account_is_disabled_or_unavailable() {
    let _guard = super::super::tests::test_db_guard().await;
    let Some(repo) = repository().await else {
        return;
    };
    let (name, id, _) = seed(&repo, OAuthProvider::Codex).await;
    let proxy_id = uuid::Uuid::new_v4().to_string();
    repo.create_admin_proxy_config(NewAdminProxyConfig {
        id: proxy_id.clone(),
        name: format!("oauth-proxy-{proxy_id}"),
        proxy_url: "http://127.0.0.1:25481".into(),
        proxy_username: None,
        proxy_password: None,
        created_at_ms: 1,
    })
    .await
    .expect("proxy");
    for status in ["active", "disabled", "unavailable"] {
        query(
            "UPDATE llm_codex_accounts SET status = $2, settings_json = settings_json || \
             $3::jsonb WHERE account_name = $1",
        )
        .bind(&name)
        .bind(status)
        .bind(json!({"proxy_mode":"fixed", "proxy_config_id":proxy_id}))
        .execute(&repo.client.pool)
        .await
        .expect("account proxy and status");
        let credential = repo.oauth_credential(&id).await.expect("credential");
        assert_eq!(credential.proxy.expect("fixed proxy").proxy_url, "http://127.0.0.1:25481");
        if status != "active" {
            assert!(repo
                .resolve_admin_codex_account_route(&name)
                .await
                .expect("route")
                .is_none());
        }
    }
    let logged_out = repo.logout_oauth_session(&id, 20).await.expect("logout");
    assert_eq!(logged_out.proxy.expect("revocation proxy").proxy_url, "http://127.0.0.1:25481");
    clean(&repo, OAuthProvider::Codex, &name, &[id]).await;
    repo.delete_admin_proxy_config(&proxy_id)
        .await
        .expect("delete test proxy");
}

#[tokio::test]
async fn all_providers_preserve_policy_archive_displaced_auth_and_reject_stale_refresh() {
    let _guard = super::super::tests::test_db_guard().await;
    let Some(repo) = repository().await else {
        return;
    };
    let cache = crate::local_dispatch_cache::LocalDispatchCache::empty();
    repo.attach_local_dispatch(cache.clone());
    for provider in [
        OAuthProvider::Codex,
        OAuthProvider::Cursor,
        OAuthProvider::Grok,
        OAuthProvider::GrokBot,
        OAuthProvider::Antigravity,
    ] {
        let (name, original_id, original_auth) = seed(&repo, provider).await;
        if provider == OAuthProvider::Codex {
            repo.apply_local_codex_account(&name).await;
            assert!(cache
                .direct_codex_route(&name)
                .expect("initial cached route")
                .auth_json
                .contains("old-access"));
        }
        let next_id = new_login(&repo, provider, "new-upstream").await;
        assert!(repo
            .oauth_credential(&next_id)
            .await
            .expect("credential")
            .session
            .binding
            .is_none());
        repo.replace_oauth_session(&original_id, &next_id, 20)
            .await
            .expect("replace");
        let old = repo
            .oauth_credential(&original_id)
            .await
            .expect("old OAuth");
        let new = repo.oauth_credential(&next_id).await.expect("new OAuth");
        assert!(old.session.binding.is_none());
        assert_eq!(
            serde_json::from_str::<Value>(&old.auth_json).expect("old JSON"),
            serde_json::from_str::<Value>(&original_auth).expect("fixture JSON")
        );
        assert_eq!(new.session.binding.as_ref().expect("bound").account_name, name);
        assert!(new.auth_json.contains("new-access-new-upstream"));
        if provider == OAuthProvider::Codex {
            assert!(cache
                .direct_codex_route(&name)
                .expect("replaced cached route")
                .auth_json
                .contains("new-access-new-upstream"));
        }
        let stored_new: Value =
            query("SELECT auth_json FROM llm_oauth_sessions WHERE id = $1::uuid")
                .bind(&next_id)
                .fetch_one(&repo.client.pool)
                .await
                .expect("registry row")
                .get(0);
        assert_eq!(stored_new, json!({}), "bound refresh tokens have exactly one owner");

        if provider == OAuthProvider::Codex {
            assert!(repo
                .save_codex_auth_update(ProviderCodexAuthUpdate {
                    account_name: name.clone(),
                    expected_auth_json: original_auth.clone(),
                    auth_json: original_auth.clone(),
                    account_id: Some("old-upstream".into()),
                    status: "active".into(),
                    last_error: None,
                    refreshed_at_ms: 21
                })
                .await
                .is_err());
            let account = repo
                .get_admin_codex_account(&name)
                .await
                .expect("account")
                .expect("present");
            assert_eq!(account.request_rpm_limit, 17);
            assert!(!account.auto_refresh_enabled);
            assert_eq!(account.account_id.as_deref(), Some("new-upstream"));
        } else {
            assert!(repo
                .patch_managed_account(&name, ManagedAccountPatch {
                    expected_auth_json: Some(original_auth.clone()),
                    auth_json: Some(original_auth.clone()),
                    updated_at_ms: 21,
                    ..Default::default()
                })
                .await
                .expect("CAS operation")
                .is_none());
            let account = repo
                .get_managed_account(&name)
                .await
                .expect("account")
                .expect("present");
            assert_eq!(account.request_rpm_limit, 17);
            assert_eq!(account.label.as_deref(), Some("keep-label"));
            assert_eq!(account.user_id.as_deref(), Some("new-upstream"));
        }

        repo.logout_oauth_session(&original_id, 22)
            .await
            .expect("logout unbound old OAuth");
        assert!(repo
            .oauth_credential(&next_id)
            .await
            .expect("bound credential")
            .auth_json
            .contains("new-access"));
        repo.logout_oauth_session(&next_id, 23)
            .await
            .expect("logout bound OAuth");
        let signed_out = repo
            .oauth_credential(&next_id)
            .await
            .expect("signed-out OAuth");
        assert_eq!(signed_out.auth_json, "{}");
        assert_eq!(signed_out.session.status, "signed_out");
        if provider == OAuthProvider::Codex {
            assert!(cache.direct_codex_route(&name).is_none(), "logout removes the live route");
        }
        assert!(signed_out.session.binding.is_some(), "the account survives logout");
        if provider == OAuthProvider::Codex {
            assert!(repo
                .save_codex_auth_update(ProviderCodexAuthUpdate {
                    account_name: name.clone(),
                    expected_auth_json: new.auth_json.clone(),
                    auth_json: new.auth_json.clone(),
                    account_id: Some("new-upstream".into()),
                    status: "active".into(),
                    last_error: None,
                    refreshed_at_ms: 24
                })
                .await
                .is_err());
            assert_eq!(
                repo.get_admin_codex_account(&name)
                    .await
                    .expect("account")
                    .expect("present")
                    .status,
                "disabled"
            );
        } else {
            assert!(repo
                .patch_managed_account(&name, ManagedAccountPatch {
                    expected_auth_json: Some(new.auth_json.clone()),
                    auth_json: Some(new.auth_json.clone()),
                    updated_at_ms: 24,
                    ..Default::default()
                })
                .await
                .expect("CAS after logout")
                .is_none());
        }
        let resumed = new_login(&repo, provider, "resumed").await;
        repo.replace_oauth_session(&next_id, &resumed, 25)
            .await
            .expect("replace signed-out OAuth");
        assert_eq!(
            repo.oauth_credential(&resumed)
                .await
                .expect("resumed OAuth")
                .session
                .binding
                .as_ref()
                .expect("bound")
                .account_name,
            name
        );
        clean(&repo, provider, &name, &[original_id, next_id, resumed]).await;
    }
}

#[tokio::test]
async fn concurrent_replacements_have_one_winner_and_provider_mismatch_is_atomic() {
    let _guard = super::super::tests::test_db_guard().await;
    let Some(repo) = repository().await else {
        return;
    };
    let (name, original, _) = seed(&repo, OAuthProvider::Cursor).await;
    let wrong = new_login(&repo, OAuthProvider::Grok, "wrong-provider").await;
    assert!(repo
        .replace_oauth_session(&original, &wrong, 20)
        .await
        .is_err());
    assert!(repo
        .oauth_credential(&wrong)
        .await
        .expect("wrong-provider OAuth")
        .session
        .binding
        .is_none());
    let first = new_login(&repo, OAuthProvider::Cursor, "first").await;
    let second = new_login(&repo, OAuthProvider::Cursor, "second").await;
    let (a, b) = tokio::join!(
        repo.replace_oauth_session(&original, &first, 30),
        repo.replace_oauth_session(&original, &second, 30)
    );
    assert_ne!(a.is_ok(), b.is_ok(), "exactly one replacement may claim a binding");
    let current = repo
        .oauth_account_binding(&name, false)
        .await
        .expect("binding")
        .expect("bound");
    assert!(current.id == first || current.id == second);
    assert!(repo
        .oauth_credential(&original)
        .await
        .expect("displaced")
        .session
        .binding
        .is_none());
    clean(&repo, OAuthProvider::Cursor, &name, &[original, wrong, first, second]).await;
}

#[tokio::test]
async fn deleting_routing_account_preserves_unbound_login_and_views_do_not_leak_tokens() {
    let _guard = super::super::tests::test_db_guard().await;
    let Some(repo) = repository().await else {
        return;
    };
    let (name, id, _) = seed(&repo, OAuthProvider::Cursor).await;
    query("DELETE FROM llm_managed_accounts WHERE account_id = $1")
        .bind(&name)
        .execute(&repo.client.pool)
        .await
        .expect("external account deletion");
    let credential = repo
        .oauth_credential(&id)
        .await
        .expect("unbound OAuth survives");
    assert!(credential.session.binding.is_none());
    assert!(credential.auth_json.contains("old-refresh"));
    let view = serde_json::to_string(&credential.session).expect("public view");
    assert!(!view.contains("old-refresh"));
    assert!(!format!("{credential:?}").contains("old-refresh"));
    clean(&repo, OAuthProvider::Cursor, &name, &[id]).await;
}

#[tokio::test]
async fn refresh_keeps_identity_and_manual_disable_while_receipt_retries_are_idempotent() {
    let _guard = super::super::tests::test_db_guard().await;
    let Some(repo) = repository().await else {
        return;
    };
    for provider in [
        OAuthProvider::Codex,
        OAuthProvider::Cursor,
        OAuthProvider::Grok,
        OAuthProvider::GrokBot,
        OAuthProvider::Antigravity,
    ] {
        let (name, old, _) = seed(&repo, provider).await;
        let next = new_login(&repo, provider, "identity").await;
        repo.replace_oauth_session(&old, &next, 20)
            .await
            .expect("bind login");
        let observed = repo.oauth_credential(&next).await.expect("read current");
        let mut rotated: Value = serde_json::from_str(&observed.auth_json).expect("auth");
        rotated["access_token"] = json!("rotated-access");
        repo.save_oauth_observation(
            &observed,
            &rotated.to_string(),
            &json!({}),
            Some("allowance unavailable"),
            21,
        )
        .await
        .expect("preserve successful rotation after allowance failure");
        assert!(repo
            .save_oauth_observation(&observed, &observed.auth_json, &json!({}), None, 22)
            .await
            .is_err());
        if provider == OAuthProvider::Codex {
            let account = repo
                .get_admin_codex_account(&name)
                .await
                .expect("account")
                .expect("exists");
            assert_eq!(account.account_id.as_deref(), Some("identity"));
            assert_eq!(account.email.as_deref(), Some("new@example.test"));
            query("UPDATE llm_codex_accounts SET status = 'disabled' WHERE account_name = $1")
                .bind(&name)
                .execute(&repo.client.pool)
                .await
                .expect("manual disable");
        } else {
            let account = repo
                .get_managed_account(&name)
                .await
                .expect("account")
                .expect("exists");
            assert_eq!(account.user_id.as_deref(), Some("identity"));
            assert_eq!(account.email.as_deref(), Some("new@example.test"));
            query("UPDATE llm_managed_accounts SET status = 'disabled' WHERE account_id = $1")
                .bind(&name)
                .execute(&repo.client.pool)
                .await
                .expect("manual disable");
        }
        repo.logout_oauth_session(&next, 30)
            .await
            .expect("logout disabled account");
        let resumed = new_login(&repo, provider, "resumed").await;
        let retry_auth = repo
            .oauth_credential(&resumed)
            .await
            .expect("receipt auth")
            .auth_json;
        let receipt = repo
            .create_oauth_session(&resumed, provider, &retry_auth, &json!({}), 31)
            .await
            .expect("same login retry");
        assert_eq!(receipt.id, resumed);
        assert!(repo
            .create_oauth_session(
                &resumed,
                provider,
                r#"{"access_token":"different"}"#,
                &json!({}),
                31
            )
            .await
            .is_err());
        repo.replace_oauth_session(&next, &resumed, 32)
            .await
            .expect("replace disabled account");
        let status = if provider == OAuthProvider::Codex {
            repo.get_admin_codex_account(&name)
                .await
                .expect("account")
                .expect("exists")
                .status
        } else {
            repo.get_managed_account(&name)
                .await
                .expect("account")
                .expect("exists")
                .status
        };
        assert_eq!(
            status, "disabled",
            "OAuth replacement must preserve an operator's prior disable"
        );
        clean(&repo, provider, &name, &[old, next, resumed]).await;
    }
}

#[tokio::test]
async fn existing_import_and_manual_edit_paths_keep_the_registry_consistent() {
    let _guard = super::super::tests::test_db_guard().await;
    let Some(repo) = repository().await else {
        return;
    };
    for provider in [
        OAuthProvider::Codex,
        OAuthProvider::Cursor,
        OAuthProvider::Grok,
        OAuthProvider::GrokBot,
        OAuthProvider::Antigravity,
    ] {
        let (name, original, original_auth) = seed(&repo, provider).await;
        let replacement =
            json!({"access_token":"imported-access","refresh_token":"imported-refresh"})
                .to_string();
        if provider == OAuthProvider::Codex {
            let mut record = repo
                .get_codex_account_row(&name)
                .await
                .expect("account")
                .expect("present");
            record.auth_json = replacement.clone();
            record.updated_at_ms = 30;
            repo.upsert_codex_account(&record)
                .await
                .expect("existing import UPSERT");
            repo.upsert_codex_account(&record)
                .await
                .expect("idempotent import retry");
        } else {
            use llm_access_core::store::{ManagedAccountProvider, NewManagedAccount};
            repo.create_managed_account(NewManagedAccount {
                name: name.clone(),
                upstream_provider: ManagedAccountProvider::from_storage_str(provider.as_str())
                    .expect("managed provider"),
                label: None,
                email: None,
                user_id: None,
                source: "import-test".into(),
                auth_json: replacement.clone(),
                request_max_concurrency: None,
                request_min_start_interval_ms: None,
                request_rpm_limit: 17,
                proxy_mode: "none".into(),
                proxy_config_id: None,
                created_at_ms: 30,
            })
            .await
            .expect("existing import UPSERT");
        }
        let imported = repo
            .oauth_account_binding(&name, provider == OAuthProvider::Codex)
            .await
            .expect("binding")
            .expect("new login");
        assert_ne!(imported.id, original);
        let archived = repo
            .oauth_credential(&original)
            .await
            .expect("archived login");
        assert!(archived.session.binding.is_none());
        assert_eq!(
            serde_json::from_str::<Value>(&archived.auth_json).expect("auth"),
            serde_json::from_str::<Value>(&original_auth).expect("old auth")
        );
        repo.logout_oauth_session(&imported.id, 40)
            .await
            .expect("logout imported login");
        if provider == OAuthProvider::Codex {
            let mut record = repo
                .get_codex_account_row(&name)
                .await
                .expect("account")
                .expect("present");
            record.auth_json = replacement.clone();
            record.updated_at_ms = 50;
            record.status = "active".into();
            repo.upsert_codex_account(&record)
                .await
                .expect("reimport after logout");
        } else {
            repo.patch_managed_account(&name, ManagedAccountPatch {
                auth_json: Some(replacement),
                status: Some("active".into()),
                updated_at_ms: 50,
                ..Default::default()
            })
            .await
            .expect("manual credential edit after logout");
        }
        let current = repo
            .oauth_account_binding(&name, provider == OAuthProvider::Codex)
            .await
            .expect("binding")
            .expect("bound");
        assert_ne!(current.id, imported.id);
        assert_eq!(current.status, "active");
        assert_eq!(
            repo.oauth_credential(&imported.id)
                .await
                .expect("old receipt")
                .session
                .status,
            "signed_out"
        );
        clean(&repo, provider, &name, &[original, imported.id, current.id]).await;
    }
}

#[tokio::test]
async fn native_import_and_manager_replacement_serialize_without_deadlock() {
    let _guard = super::super::tests::test_db_guard().await;
    let Some(repo) = repository().await else { return };
    for provider in [
        OAuthProvider::Codex,
        OAuthProvider::Cursor,
        OAuthProvider::Grok,
        OAuthProvider::GrokBot,
        OAuthProvider::Antigravity,
    ] {
        let (name, original, _) = seed(&repo, provider).await;
        let candidate = new_login(&repo, provider, "candidate").await;
        let mut import_tx = repo.client.pool.begin().await.expect("import transaction");
        query("SET LOCAL lock_timeout = '2s'")
            .execute(&mut *import_tx)
            .await
            .expect("bounded regression failure");
        let importer: i32 = query("SELECT pg_backend_pid()")
            .fetch_one(&mut *import_tx)
            .await
            .expect("import PID")
            .get(0);
        lock_bound_auth(&mut import_tx, &OAuthBinding {
            provider,
            account_name: name.clone(),
        })
        .await
        .expect("native import holds its account row");
        let imported_auth = json!({"access_token":"concurrently-imported"}).to_string();
        let import = async {
            // Let the real manager transaction reach the account locked by the
            // native import. The import must then be able to archive its OAuth
            // without waiting for an OAuth lock held by that blocked manager.
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    let blocked: bool = query(
                        "SELECT EXISTS(SELECT 1 FROM pg_stat_activity
                        WHERE $1 = ANY(pg_blocking_pids(pid)))",
                    )
                    .bind(importer)
                    .fetch_one(&repo.client.pool)
                    .await
                    .expect("lock wait")
                    .get(0);
                    if blocked {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("manager waits for the account");
            let sql = if provider == OAuthProvider::Codex {
                "UPDATE llm_codex_accounts SET auth_json = llm_capture_account_oauth(
                    $2, account_name, auth_json, $3::jsonb, 40) WHERE account_name = $1"
            } else {
                "UPDATE llm_managed_accounts SET auth_json = llm_capture_account_oauth(
                    $2, account_id, auth_json, $3::jsonb, 40) WHERE account_id = $1"
            };
            query(sql)
                .bind(&name)
                .bind(provider.as_str())
                .bind(&imported_auth)
                .execute(&mut *import_tx)
                .await
                .expect("native import must not deadlock");
            import_tx.commit().await.expect("native import commits");
        };
        let (_, replacement) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(import, repo.replace_oauth_session(&original, &candidate, 50))
        })
        .await
        .expect("concurrent operations terminate");
        let error = replacement.expect_err("manager rejects the displaced binding");
        assert!(error.to_string().contains("binding changed"), "{error}");
        let bound = repo
            .oauth_account_binding(&name, provider == OAuthProvider::Codex)
            .await
            .expect("binding")
            .expect("native import is bound");
        assert_ne!(bound.id, original);
        assert_ne!(bound.id, candidate);
        let current = repo
            .oauth_credential(&bound.id)
            .await
            .expect("current auth");
        assert_eq!(
            serde_json::from_str::<Value>(&current.auth_json).expect("auth"),
            serde_json::from_str::<Value>(&imported_auth).expect("imported")
        );
        assert!(repo
            .oauth_credential(&candidate)
            .await
            .expect("candidate")
            .session
            .binding
            .is_none());
        clean(&repo, provider, &name, &[original, candidate, bound.id]).await;
    }
}

#[tokio::test]
async fn scoped_managed_accounts_and_oauth_reject_cross_provider_reads_and_writes() {
    let _guard = super::super::tests::test_db_guard().await;
    let Some(repo) = repository().await else {
        return;
    };
    let cursor = repository()
        .await
        .expect("isolated repository")
        .with_managed_account_scope(llm_access_core::store::AccountScope::Cursor);
    let ag = repository()
        .await
        .expect("isolated repository")
        .with_managed_account_scope(llm_access_core::store::AccountScope::Antigravity);
    let (name, id, auth) = seed(&repo, OAuthProvider::Antigravity).await;
    assert!(cursor
        .get_managed_account(&name)
        .await
        .expect("scoped get")
        .is_none());
    assert!(cursor
        .get_managed_account_credential(&name)
        .await
        .expect("scoped credential")
        .is_none());
    assert!(cursor
        .list_managed_accounts()
        .await
        .expect("scoped list")
        .iter()
        .all(
            |a| a.upstream_provider != llm_access_core::store::ManagedAccountProvider::Antigravity
        ));
    assert!(cursor.oauth_credential(&id).await.is_err());
    assert!(cursor
        .list_oauth_credentials()
        .await
        .expect("scoped OAuth")
        .iter()
        .all(|a| a.session.provider != OAuthProvider::Antigravity));
    assert!(cursor
        .oauth_account_binding(&name, false)
        .await
        .expect("binding")
        .is_none());
    assert!(cursor.logout_oauth_session(&id, 2).await.is_err());
    assert!(cursor
        .patch_managed_account(&name, ManagedAccountPatch {
            auth_json: Some(json!({"access_token":"wrong"}).to_string()),
            ..Default::default()
        })
        .await
        .expect("scoped patch")
        .is_none());
    assert!(cursor
        .delete_managed_account(&name)
        .await
        .expect("scoped delete")
        .is_none());
    let credential = ag.oauth_credential(&id).await.expect("AG login");
    assert!(cursor
        .create_managed_account(account_for_login(name.clone(), &credential))
        .await
        .is_err());
    assert_eq!(
        serde_json::from_str::<Value>(
            &ag.get_managed_account_credential(&name)
                .await
                .expect("credential")
                .expect("account")
                .auth_json
        )
        .expect("stored auth"),
        serde_json::from_str::<Value>(&auth).expect("auth")
    );
    let wrong = new_login(&repo, OAuthProvider::Cursor, "scope").await;
    assert!(ag.replace_oauth_session(&id, &wrong, 3).await.is_err());
    clean(&repo, OAuthProvider::Antigravity, &name, &[id, wrong]).await;
}

#[tokio::test]
async fn atomic_login_binding_retries_keep_one_owner_and_rollback_account_collisions() {
    let _guard = super::super::tests::test_db_guard().await;
    let Some(repo) = repository().await else {
        return;
    };
    let repo = repo.with_managed_account_scope(llm_access_core::store::AccountScope::Antigravity);
    let id = uuid::Uuid::new_v4().to_string();
    let auth =
        json!({"access_token":"fixture-access","refresh_token":"fixture-refresh"}).to_string();
    let unbound = new_login(&repo, OAuthProvider::Antigravity, "atomic").await;
    let observed = repo.oauth_credential(&unbound).await.expect("login");
    let name = format!("atomic-{}", uuid::Uuid::new_v4());
    let mut account = account_for_login(name.clone(), &observed);
    account.auth_json = auth.clone();
    let metadata = json!({"email":"fixture@example.test"});
    let first = repo
        .create_oauth_session_with_account(
            &id,
            OAuthProvider::Antigravity,
            &auth,
            &metadata,
            10,
            Some(&account),
        )
        .await
        .expect("atomic save");
    assert_eq!(first.binding.expect("binding").account_name, name);
    let repeated = repo
        .create_oauth_session_with_account(
            &id,
            OAuthProvider::Antigravity,
            &auth,
            &metadata,
            11,
            Some(&account),
        )
        .await
        .expect("lost receipt retry");
    assert_eq!(repeated.id, id);
    let count: i64 = query("SELECT count(*) FROM llm_oauth_sessions WHERE managed_account_name=$1")
        .bind(&name)
        .fetch_one(&repo.client.pool)
        .await
        .expect("owners")
        .get(0);
    assert_eq!(count, 1);
    let collision = uuid::Uuid::new_v4().to_string();
    let failed = repo
        .create_oauth_session_with_account(
            &collision,
            OAuthProvider::Antigravity,
            &auth,
            &metadata,
            12,
            Some(&account),
        )
        .await
        .expect("durable retryable login");
    assert!(failed.binding.is_none());
    assert_eq!(failed.metadata["account_save"]["state"], "failed");
    assert_eq!(
        serde_json::from_str::<Value>(
            &repo
                .oauth_credential(&collision)
                .await
                .expect("retained login")
                .auth_json
        )
        .expect("retained auth"),
        serde_json::from_str::<Value>(&auth).expect("auth")
    );
    let retry_name = format!("retry-{}", uuid::Uuid::new_v4());
    account.name = retry_name.clone();
    let retried = repo
        .create_oauth_session_with_account(
            &collision,
            OAuthProvider::Antigravity,
            &auth,
            &metadata,
            13,
            Some(&account),
        )
        .await
        .expect("retry without login");
    assert_eq!(retried.binding.expect("retry binding").account_name, retry_name);
    clean(&repo, OAuthProvider::Antigravity, &retry_name, &[collision]).await;
    account.name = name.clone();
    assert!(repo
        .create_oauth_session_with_account(
            &id,
            OAuthProvider::Antigravity,
            "{\"access_token\":\"changed\"}",
            &metadata,
            13,
            Some(&account)
        )
        .await
        .is_err());
    assert_eq!(
        serde_json::from_str::<Value>(
            &repo
                .oauth_credential(&id)
                .await
                .expect("unchanged login")
                .auth_json
        )
        .expect("stored auth"),
        serde_json::from_str::<Value>(&auth).expect("auth")
    );
    clean(&repo, OAuthProvider::Antigravity, &name, &[id, unbound]).await;
}

#[tokio::test]
async fn managed_account_migration_preserves_payloads_bindings_and_extension_foreign_keys() {
    let _guard = super::super::tests::test_db_guard().await;
    let Some(repo) = repository().await else {
        return;
    };
    let mut tx = repo
        .client
        .pool
        .begin()
        .await
        .expect("migration transaction");
    sqlx_core::raw_sql::raw_sql(
        "CREATE SCHEMA migration_fixture; SET LOCAL search_path TO migration_fixture, public;
        CREATE TABLE llm_cursor_accounts (LIKE public.llm_managed_accounts INCLUDING ALL);
        CREATE TABLE fixture_proxies(id text PRIMARY KEY);
        INSERT INTO fixture_proxies VALUES ('proxy-fixture');
        ALTER TABLE llm_cursor_accounts ADD CONSTRAINT fixture_proxy FOREIGN KEY(proxy_config_id) \
         REFERENCES fixture_proxies(id);
        CREATE TABLE llm_oauth_sessions (LIKE public.llm_oauth_sessions INCLUDING ALL);
        ALTER TABLE llm_oauth_sessions RENAME COLUMN managed_account_name TO cursor_account_name;
        ALTER TABLE llm_oauth_sessions ADD CONSTRAINT fixture_binding FOREIGN \
         KEY(cursor_account_name) REFERENCES llm_cursor_accounts(account_id);
        CREATE TABLE fixture_usage(account_id text REFERENCES llm_cursor_accounts(account_id));
        INSERT INTO \
         llm_cursor_accounts(account_id,upstream_provider,auth_json,status,source,\
         request_rpm_limit,proxy_mode,created_at_ms,updated_at_ms)
        VALUES \
         ('fixture-ag','antigravity','{\"access_token\":\"preserved\",\"refresh_token\":\"\
         preserved-refresh\"}','active','oauth',30,'inherit',1,1);
        INSERT INTO \
         llm_oauth_sessions(provider,cursor_account_name,last_account_name,created_at_ms,\
         updated_at_ms) VALUES ('antigravity','fixture-ag','fixture-ag',1,1);
        INSERT INTO fixture_usage VALUES ('fixture-ag');
        UPDATE llm_cursor_accounts SET proxy_mode='fixed',proxy_config_id='proxy-fixture';
        CREATE TEMP TABLE account_before AS SELECT * FROM llm_cursor_accounts;
        CREATE TEMP TABLE binding_before AS SELECT id,cursor_account_name FROM llm_oauth_sessions;",
    )
    .execute(&mut *tx)
    .await
    .expect("legacy fixture");
    let migration = llm_access_migrations::postgres_migrations()
        .iter()
        .find(|m| m.version == 91)
        .expect("migration 91");
    sqlx_core::raw_sql::raw_sql(migration.sql)
        .execute(&mut *tx)
        .await
        .expect("migrate with live fixture");
    let equal: bool = query(
        "SELECT NOT EXISTS ((SELECT * FROM account_before EXCEPT ALL SELECT * FROM \
         llm_managed_accounts) UNION ALL (SELECT * FROM llm_managed_accounts EXCEPT ALL SELECT * \
         FROM account_before))",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("all fields preserved")
    .get(0);
    assert!(equal);
    let equal: bool = query(
        "SELECT NOT EXISTS (SELECT id,cursor_account_name FROM binding_before EXCEPT ALL SELECT \
         id,managed_account_name FROM llm_oauth_sessions)",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("bindings")
    .get(0);
    assert!(equal);
    let references: i64 = query(
        "SELECT count(*) FROM pg_constraint WHERE confrelid='llm_managed_accounts'::regclass AND \
         contype='f'",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("FKs")
    .get(0);
    assert_eq!(references, 2);
    query("SAVEPOINT verify_outgoing_fk")
        .execute(&mut *tx)
        .await
        .expect("savepoint");
    assert!(
        query("DELETE FROM fixture_proxies")
            .execute(&mut *tx)
            .await
            .is_err(),
        "referenced proxy must remain protected"
    );
    query("ROLLBACK TO SAVEPOINT verify_outgoing_fk")
        .execute(&mut *tx)
        .await
        .expect("rollback FK rejection");
    query("DELETE FROM fixture_usage")
        .execute(&mut *tx)
        .await
        .expect("remove usage");
    query("DELETE FROM llm_managed_accounts WHERE account_id='fixture-ag'")
        .execute(&mut *tx)
        .await
        .expect("delete preserves OAuth");
    let archived: bool = query(
        "SELECT managed_account_name IS NULL AND auth_json->>'access_token'='preserved' FROM \
         llm_oauth_sessions",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("archive")
    .get(0);
    assert!(archived);
    tx.rollback().await.expect("remove fixture schema");
}
