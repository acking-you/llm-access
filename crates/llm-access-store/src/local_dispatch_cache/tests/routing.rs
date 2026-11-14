use super::*;

#[test]
fn resolve_filters_exhausted_and_disabled() {
    let cache = ready_cache_with_kiro(&["ok", "empty", "dead"], 10.0);
    cache.rcu_for_test(|replica| {
        if let Some(account) = replica.routing.kiro_accounts.get_mut("empty") {
            if let Some(balance) = account.cached_balance.as_mut() {
                balance.remaining = 0.0;
            }
        }
        if let Some(account) = replica.routing.kiro_accounts.get_mut("dead") {
            account.disabled = true;
        }
    });
    let key = cache.authenticate("hash-1").expect("key");
    let names: Vec<_> = cache
        .resolve_kiro(&key)
        .routes
        .into_iter()
        .map(|route| route.account_name)
        .collect();
    assert_eq!(names, vec!["ok".to_string(), "empty".to_string()]);
}

#[test]
fn invalid_kiro_routing_config_is_fail_closed_and_observable() {
    let cache = ready_cache_with_kiro(&["bad-proxy"], 10.0);
    cache.rcu_for_test(|replica| {
        replica
            .routing
            .kiro_accounts
            .get_mut("bad-proxy")
            .expect("account")
            .routing_error = Some("proxy configuration invalid".to_string());
    });

    let key = cache.authenticate("hash-1").expect("key");
    assert!(cache.resolve_kiro(&key).routes.is_empty());
    assert!(cache.direct_kiro_route("bad-proxy").is_none());
    assert_eq!(cache.stats().kiro_routing_errors, 1);
}

#[test]
fn two_hundred_eighty_three_name_filter() {
    let names: Vec<String> = (0..283).map(|i| format!("acc-{i}")).collect();
    let mut replica = DispatchReplica::default();
    replica.routing.hydrated_at_ms = 1;
    for (i, name) in names.iter().enumerate() {
        let remaining = if i < 229 { 5.0 } else { 0.0 };
        replica
            .routing
            .kiro_accounts
            .insert(name.clone(), kiro_account(name, remaining));
    }
    let mut key = kiro_key("key-1", "hash-1", names.iter().map(String::as_str).collect());
    key.selected_account_names = names;
    replica
        .routing
        .keys_by_hash
        .insert(key.key_hash.clone(), key.key_id.clone());
    replica.routing.keys_by_id.insert(key.key_id.clone(), key);
    let cache = LocalDispatchCache::from_ready_replica(replica);
    let key = cache.authenticate("hash-1").expect("key");
    let report = cache.resolve_kiro(&key);
    assert_eq!(report.timing.account_view_selected_count, 283);
    assert_eq!(report.timing.candidate_count, 229);
    assert!(report.timing.filter_build_ms < 5);
}

#[test]
fn terminal_codex_error_skips_account() {
    let mut replica = DispatchReplica::default();
    replica.routing.hydrated_at_ms = 1;
    replica
        .routing
        .codex_accounts
        .insert("bad".to_string(), CodexRoutingEntry {
            account_name: "bad".to_string(),
            last_error: Some("refresh_token_reused".to_string()),
            ..CodexRoutingEntry::default()
        });
    let key = KeyDispatchEntry {
        key_id: "ck".to_string(),
        key_hash: "ch".to_string(),
        key_name: "ck".to_string(),
        provider_type: PROVIDER_CODEX.to_string(),
        protocol_family: "openai".to_string(),
        status: KEY_STATUS_ACTIVE.to_string(),
        quota_billable_limit: 1,
        billable_tokens_used: 0,
        codex_responses_lite_enabled: true,
        codex_strip_encrypted_content: false,
        codex_full_request_logging_enabled: false,
        codex_account_rpm_exempt: false,
        kiro_thinking_guard_enabled: false,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
        route_strategy: "auto".to_string(),
        account_group_id: None,
        selected_account_names: vec!["bad".to_string()],
        uses_default_account_pool: false,
        key_updated_at_ms: 1,
        apply_seq: 0,
        policy: super::KeyRoutePolicy::default(),
    };
    replica
        .routing
        .keys_by_hash
        .insert(key.key_hash.clone(), key.key_id.clone());
    replica.routing.keys_by_id.insert(key.key_id.clone(), key);
    let cache = LocalDispatchCache::from_ready_replica(replica);
    let key = cache.authenticate("ch").expect("key");
    assert!(cache.resolve_codex(&key, None).routes.is_empty());
}

#[test]
fn invalid_codex_routing_config_is_fail_closed_and_observable() {
    let mut replica = DispatchReplica::default();
    replica.routing.hydrated_at_ms = 1;
    replica
        .routing
        .codex_accounts
        .insert("bad-proxy".to_string(), CodexRoutingEntry {
            account_name: "bad-proxy".to_string(),
            routing_error: Some("proxy configuration invalid".to_string()),
            ..CodexRoutingEntry::default()
        });
    replica
        .tokens
        .codex_auth
        .insert("bad-proxy".to_string(), TokenEntry {
            auth_json: "token".into(),
            updated_at_ms: 1,
            apply_seq: 0,
        });
    let key = KeyDispatchEntry {
        key_id: "ck".to_string(),
        key_hash: "ch".to_string(),
        key_name: "ck".to_string(),
        provider_type: PROVIDER_CODEX.to_string(),
        protocol_family: "openai".to_string(),
        status: KEY_STATUS_ACTIVE.to_string(),
        quota_billable_limit: 1,
        billable_tokens_used: 0,
        codex_responses_lite_enabled: true,
        codex_strip_encrypted_content: false,
        codex_full_request_logging_enabled: false,
        codex_account_rpm_exempt: false,
        kiro_thinking_guard_enabled: false,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
        route_strategy: "auto".to_string(),
        account_group_id: None,
        selected_account_names: vec!["bad-proxy".to_string()],
        uses_default_account_pool: false,
        key_updated_at_ms: 1,
        apply_seq: 0,
        policy: super::KeyRoutePolicy::default(),
    };
    replica
        .routing
        .keys_by_hash
        .insert(key.key_hash.clone(), key.key_id.clone());
    replica.routing.keys_by_id.insert(key.key_id.clone(), key);
    let cache = LocalDispatchCache::from_ready_replica(replica);

    let key = cache.authenticate("ch").expect("key");
    assert!(cache.resolve_codex(&key, None).routes.is_empty());
    assert!(cache.direct_codex_route("bad-proxy").is_none());
    assert_eq!(cache.stats().codex_routing_errors, 1);
}

#[test]
fn apply_key_upsert_is_visible_before_hydrate() {
    let cache = ready_cache_with_kiro(&["a"], 10.0);
    let mut key = kiro_key("key-2", "hash-2", vec!["a"]);
    key.uses_default_account_pool = true;
    cache.apply_key_upsert(key);
    let created = cache.authenticate("hash-2").expect("created key");
    assert_eq!(created.key_id, "key-2");
}

#[test]
fn group_upsert_fans_out_selected_names() {
    let cache = ready_cache_with_kiro(&["a", "b"], 10.0);
    cache.apply_group_upsert("g1".to_string(), vec!["b".to_string()], 10);
    cache.rcu_for_test(|replica| {
        if let Some(key) = replica.routing.keys_by_id.get_mut("key-1") {
            key.account_group_id = Some("g1".to_string());
            key.uses_default_account_pool = false;
            key.policy
                .model_group_preference_group_ids
                .insert("model-a".to_string(), "g1".to_string());
        }
    });
    cache.apply_group_upsert("g1".to_string(), vec!["a".to_string()], 11);
    let key = cache.authenticate("hash-1").expect("key");
    let names: Vec<_> = cache
        .resolve_kiro(&key)
        .routes
        .into_iter()
        .map(|route| route.account_name)
        .collect();
    assert_eq!(names, vec!["a".to_string()]);
    assert_eq!(
        cache.replica.load().routing.keys_by_id["key-1"]
            .policy
            .model_group_preferred_account_names["model-a"],
        vec!["a".to_string()]
    );
}


#[test]
fn default_pool_expansion_is_deterministic() {
    let mut replica = DispatchReplica::default();
    for name in ["z", "a", "m"] {
        replica
            .routing
            .kiro_accounts
            .insert(name.to_string(), kiro_account(name, 1.0));
    }
    let cache = LocalDispatchCache::from_ready_replica(replica);

    assert_eq!(
        cache.expand_selected_account_names_for(PROVIDER_KIRO, "auto", None, None, &[]),
        vec!["a".to_string(), "m".to_string(), "z".to_string()]
    );
}

#[test]
fn codex_limit_id_changes_local_candidate_order() {
    let mut replica = DispatchReplica::default();
    for name in ["generic", "special"] {
        replica
            .routing
            .codex_accounts
            .insert(name.to_string(), CodexRoutingEntry {
                account_name: name.to_string(),
                session_capacity: llm_access_core::store::CodexSessionCapacityConfig {
                    max_root_sessions: 7,
                    ..Default::default()
                },
                ..CodexRoutingEntry::default()
            });
        replica
            .tokens
            .codex_auth
            .insert(name.to_string(), TokenEntry {
                auth_json: "{}".into(),
                updated_at_ms: 1,
                apply_seq: 0,
            });
    }
    let key = KeyDispatchEntry {
        key_id: "codex-key".to_string(),
        key_hash: "codex-hash".to_string(),
        key_name: "codex-key".to_string(),
        provider_type: PROVIDER_CODEX.to_string(),
        protocol_family: "openai".to_string(),
        status: KEY_STATUS_ACTIVE.to_string(),
        quota_billable_limit: 1,
        billable_tokens_used: 0,
        codex_responses_lite_enabled: true,
        codex_strip_encrypted_content: false,
        codex_full_request_logging_enabled: false,
        codex_account_rpm_exempt: false,
        kiro_thinking_guard_enabled: false,
        kiro_context_compaction_enabled: false,
        kiro_claude_auto_approve_enabled: false,
        kiro_image_pruning_enabled: false,
        kiro_low_load_routing_enabled: true,
        route_strategy: "auto".to_string(),
        account_group_id: None,
        selected_account_names: vec!["generic".to_string(), "special".to_string()],
        uses_default_account_pool: false,
        key_updated_at_ms: 1,
        apply_seq: 0,
        policy: super::KeyRoutePolicy::default(),
    };
    replica
        .routing
        .keys_by_hash
        .insert(key.key_hash.clone(), key.key_id.clone());
    replica.routing.keys_by_id.insert(key.key_id.clone(), key);
    replica.routing.codex_rate_limit = Some(CodexRateLimitStatus {
        status: KEY_STATUS_ACTIVE.to_string(),
        refresh_interval_seconds: 300,
        last_checked_at: Some(1),
        last_success_at: Some(1),
        source_url: String::new(),
        error_message: None,
        accounts: vec![
            codex_account_status("generic", 90.0),
            codex_account_status("special", 10.0),
        ],
        buckets: vec![codex_bucket("generic", 0.0), codex_bucket("special", 50.0)],
    });
    let cache = LocalDispatchCache::from_ready_replica(replica);
    let key = cache.authenticate("codex-hash").expect("key");

    assert_eq!(cache.resolve_codex(&key, None).routes[0].account_name, "generic");
    assert_eq!(
        cache.resolve_codex(&key, None).routes[0]
            .session_capacity
            .max_root_sessions,
        7
    );
    assert_eq!(cache.resolve_codex(&key, Some("model-special")).routes[0].account_name, "special");
}
