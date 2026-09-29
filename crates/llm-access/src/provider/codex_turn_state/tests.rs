use std::sync::Arc;

use axum::{body::Bytes, http::Method};
use llm_access_core::store::{TurnStateFallback, TurnStateRefreshMode};

use super::{state::Ticket, *};

pub(super) fn ticket(at: i64, blocks: u32, salt: u8) -> Ticket {
    let mut bytes = vec![salt; 57 + 16 * blocks as usize];
    bytes[0] = 0x80;
    bytes[1..9].copy_from_slice(&((at / 1000) as u64).to_be_bytes());
    Ticket::parse(&URL_SAFE_NO_PAD.encode(bytes)).expect("valid test fixture")
}

#[test]
fn observations_align_with_ccodex_lengths_and_rejections_never_fill_the_pool() {
    let now = chrono::Utc::now().timestamp_millis();
    let personal = ticket(now, 10, 1);
    let padded = format!("{}==", personal.value);
    for (value, length) in [(&personal.value, 290), (&padded, 292)] {
        let observed = TicketObservation::new(value, 10);
        assert_eq!(observed.value, *value);
        assert_eq!(observed.observed_length, length);
        assert_eq!(observed.canonical_length, Some(292));
        assert_eq!(observed.expected_length, 292);
        assert_eq!(observed.decoded_bytes, Some(217));
        assert!(observed.length_matches && observed.format_valid);
    }
    let team = TicketObservation::new(&ticket(now, 12, 1).value, 12);
    assert_eq!(team.expected_length, 332);
    assert!(team.length_matches);
    let malformed = TicketObservation::new("not-a-ticket", 10);
    assert_eq!(malformed.value, "not-a-ticket");
    assert!(!malformed.format_valid);
    let mismatch = TicketObservation::new(&ticket(now, 11, 1).value, 10);
    assert_eq!(mismatch.canonical_length, Some(312));
    assert!(mismatch.format_valid && !mismatch.length_matches);

    let config = CodexTurnStateConfig::default();
    let mut slots = Slots::default();
    for index in 0..12 {
        assert!(!slots
            .offer(ticket(now, 11, index), egress(), 10, &config, now, TicketSource::Background)
            .accepted());
        assert_eq!(slots.len(), 0);
    }
    for index in 0..5 {
        assert!(slots
            .offer(ticket(now, 10, index), egress(), 10, &config, now, TicketSource::Background)
            .accepted());
        assert_eq!(slots.len(), index as usize + 1);
    }
    assert!(!slots
        .offer(ticket(now, 11, 99), egress(), 10, &config, now, TicketSource::Background)
        .accepted());
    assert_eq!(slots.len(), 5);
    assert!(slots
        .tickets_status(10, &config, now)
        .iter()
        .all(|ticket| ticket.usable && ticket.ticket.length_matches));
    let expired = now + 3_600_000;
    assert!(!slots
        .offer(ticket(now, 10, 99), egress(), 10, &config, expired, TicketSource::Background)
        .accepted());
    assert_eq!(slots.len(), 0);
}
fn egress() -> Egress {
    Egress {
        id: None,
        name: None,
        proxy: None,
    }
}
pub(super) fn key(id: &str) -> AuthenticatedKey {
    AuthenticatedKey {
        request_max_concurrency: None,
        request_min_start_interval_ms: None,
        key_id: id.into(),
        key_name: id.into(),
        provider_type: "codex".into(),
        protocol_family: "openai".into(),
        status: "active".into(),
        quota_billable_limit: 0,
        billable_tokens_used: 0,
        codex_responses_lite_enabled: true,
        codex_turn_state_enabled: true,
        codex_strip_encrypted_content: false,
        codex_full_request_logging_enabled: false,
        codex_account_rpm_exempt: false,
        kiro_thinking_guard_enabled: false,
        kiro_context_compaction_enabled: false,
        moderation_fallback_enabled: false,
        codex_fallback: Default::default(),
        cursor_cache_hit_rate_bps: 8000,
        reasoning_effort: Default::default(),
        reasoning_mode: Default::default(),
    }
}
pub(super) fn auth(token: &str) -> CodexAuthSnapshot {
    CodexAuthSnapshot {
        access_token: token.into(),
        account_id: Some("account-id".into()),
        installation_id: "installation".into(),
        is_fedramp_account: false,
    }
}
pub(super) fn request(model: &str) -> PreparedGatewayRequest {
    llm_access_codex::request::prepare_gateway_request_from_bytes_for_client_version(
        "/v1/responses",
        "",
        Method::POST,
        &HeaderMap::new(),
        Bytes::from(json!({"model":model,"input":"Hello","stream":true}).to_string()),
        1 << 20,
        "0.153.4",
    )
    .expect("valid test fixture")
}
fn offer(runtime: &TurnStateRuntime, injection: &Injection, value: Ticket) {
    let mut state = runtime.inner.lock();
    let config = state.config.clone();
    let mut p = state
        .partitions
        .get_mut(injection.partition.as_ref().expect("valid test fixture"))
        .expect("valid test fixture");
    assert!(p
        .slots
        .offer(
            value,
            egress(),
            10,
            &config,
            chrono::Utc::now().timestamp_millis(),
            TicketSource::Background
        )
        .accepted());
}

#[test]
fn account_pool_survives_token_rotation_but_never_crosses_accounts() {
    let runtime = TurnStateRuntime::default();
    let config = AdminRuntimeConfig::default();
    let route = super::super::tests::codex_route_for_account("a", "token-a");
    let now = chrono::Utc::now().timestamp_millis();
    let first = runtime
        .select(
            &key("key-a"),
            &route,
            &auth("token-a"),
            &request("gpt-5.5"),
            &HeaderMap::new(),
            &config,
        )
        .expect("valid test fixture");
    assert!(first.value().is_none());
    let value = ticket(now, 10, 1);
    offer(&runtime, &first, value.clone());
    let shared = runtime
        .select(
            &key("key-b"),
            &route,
            &auth("token-a"),
            &request("gpt-6-astra"),
            &HeaderMap::new(),
            &config,
        )
        .expect("valid test fixture");
    assert_eq!(shared.value(), Some(value.value.as_str()));
    assert_eq!(runtime.inner.lock().partitions.len(), 1);
    let other = super::super::tests::codex_route_for_account("b", "token-b");
    assert!(runtime
        .select(
            &key("key-b"),
            &other,
            &auth("token-b"),
            &request("gpt-6-astra"),
            &HeaderMap::new(),
            &config
        )
        .expect("valid test fixture")
        .value()
        .is_none());
    assert!(runtime
        .select(
            &key("key-b"),
            &route,
            &auth("rotated-token"),
            &request("gpt-6-astra"),
            &HeaderMap::new(),
            &config
        )
        .expect("valid test fixture")
        .value()
        .is_some());
}

#[test]
fn collection_and_key_injection_switches_are_independent() {
    let runtime = TurnStateRuntime::default();
    let mut config = AdminRuntimeConfig::default();
    config.codex_turn_state.collection_enabled = true;
    let route = super::super::tests::codex_route_for_account("a", "token");
    let mut key = key("key");
    key.codex_turn_state_enabled = false;
    let selected = runtime
        .select(&key, &route, &auth("token"), &request("gpt-5.5"), &HeaderMap::new(), &config)
        .expect("valid test fixture");
    assert_eq!(
        runtime.inner.lock().partitions.len(),
        1,
        "disabled keys still register an account for global collection"
    );
    offer(&runtime, &selected, ticket(chrono::Utc::now().timestamp_millis(), 10, 1));
    assert!(runtime
        .select(&key, &route, &auth("token"), &request("gpt-5.5"), &HeaderMap::new(), &config)
        .expect("valid test fixture")
        .value()
        .is_none());
    config.codex_turn_state.collection_enabled = false;
    key.codex_turn_state_enabled = true;
    let injection = runtime
        .select(&key, &route, &auth("token"), &request("gpt-5.5"), &HeaderMap::new(), &config)
        .expect("valid test fixture");
    assert!(injection.value().is_some(), "stopping collection preserves usable tickets");
    let serialized = runtime.status(&config).to_string();
    assert!(
        serialized.contains(injection.value().expect("valid test fixture")),
        "admin status includes the complete opaque ticket"
    );
}

#[test]
fn invalid_response_keeps_every_unexpired_ticket_and_active_selection() {
    let now = 1_800_000_000_000;
    let config = CodexTurnStateConfig::default();
    let mut slots = Slots::default();
    slots.offer(ticket(now, 10, 1), egress(), 10, &config, now, TicketSource::Background);
    let old = slots.acquire(10, &config, now).expect("valid test fixture");
    slots.offer(
        ticket(now + 1_000, 10, 2),
        egress(),
        10,
        &config,
        now + 1_000,
        TicketSource::Background,
    );
    assert_eq!(slots.len(), 2);
    let promoted = slots
        .acquire(10, &config, now + 2_401_000)
        .expect("valid test fixture");
    assert_eq!(old.version, promoted.version);
    assert!(slots.response_rejected(Some("invalid"), 10, &config, now + 2_402_000));
    assert_eq!(
        slots
            .acquire(10, &config, now + 2_402_000)
            .expect("valid test fixture")
            .version,
        promoted.version
    );
    assert!(slots.response_rejected(Some("invalid"), 10, &config, now + 2_402_000));
    assert_eq!(slots.len(), 2);
    assert_eq!(
        slots
            .acquire(10, &config, now + 2_402_000)
            .expect("healthy ticket")
            .version,
        promoted.version
    );
}

#[test]
fn on_demand_holds_active_until_expiry() {
    let now = 1_800_000_000_000;
    let config = CodexTurnStateConfig {
        refresh_mode: TurnStateRefreshMode::OnDemand,
        ..Default::default()
    };
    let mut slots = Slots::default();
    slots.offer(ticket(now, 10, 1), egress(), 10, &config, now, TicketSource::Background);
    let old = slots.acquire(10, &config, now).expect("valid test fixture");
    slots.offer(
        ticket(now + 2_000_000, 10, 2),
        egress(),
        10,
        &config,
        now + 2_000_000,
        TicketSource::Background,
    );
    assert_eq!(
        slots
            .acquire(10, &config, now + 2_500_000)
            .expect("valid test fixture")
            .version,
        old.version
    );
    assert_ne!(
        slots
            .acquire(10, &config, now + 3_580_000)
            .expect("valid test fixture")
            .version,
        old.version
    );
}

#[test]
fn date_skew_and_envelope_bounds_are_checked_without_decrypting() {
    let now = 1_800_000_000_000;
    let config = CodexTurnStateConfig::default();
    let mut slots = Slots::default();
    assert!(!slots
        .offer(
            ticket(now - 10_000_000, 10, 1),
            egress(),
            10,
            &config,
            now,
            TicketSource::Background
        )
        .accepted());
    let upstream = chrono::DateTime::from_timestamp_millis(now - 10_000_000)
        .expect("valid test fixture")
        .to_rfc2822();
    let mut headers = HeaderMap::new();
    headers.insert("date", upstream.parse().expect("valid test fixture"));
    slots.observe_time(&headers, now);
    assert!(slots
        .offer(
            ticket(now - 10_000_000, 10, 1),
            egress(),
            10,
            &config,
            now,
            TicketSource::Background
        )
        .accepted());
    assert!(!slots
        .offer(ticket(now, 12, 1), egress(), 10, &config, now, TicketSource::Background)
        .accepted());
    assert!(Ticket::parse("malformed").is_err());
    assert!(Ticket::parse(&format!("{}===", ticket(now, 10, 1).value)).is_err());
}

#[test]
fn explicit_unavailable_proxy_group_never_uses_account_egress() {
    let state = RuntimeState {
        config: CodexTurnStateConfig {
            proxy_group_id: Some("pool".into()),
            ..Default::default()
        },
        groups: vec![ProxyGroup {
            proxy_weights: Default::default(),
            id: "pool".into(),
            name: "pool".into(),
            enabled: false,
            proxy_config_ids: vec!["proxy".into()],
        }],
        ..Default::default()
    };
    assert!(collection_egresses(&state, &egress()).is_empty());
}

#[test]
fn wire_injection_is_header_only_for_http_and_metadata_for_websocket() {
    let value = ticket(1_800_000_000_000, 10, 1);
    let injection = Injection {
        key_id: "key".into(),
        partition: None,
        credential: None,
        expected_blocks: 10,
        snapshot: Some(Snapshot {
            metrics: Arc::default(),
            suspected_invalid_at_ms: None,
            ticket: value.clone(),
            egress: egress(),
            version: 1,
            source: TicketSource::Background,
        }),
        egress: Some(None),
        diagnostic: json!({}),
        response_egress: egress(),
        epoch: 0,
        generation: 0,
    };
    let request = injection
        .apply_http(reqwest::Client::new().post("http://127.0.0.1/responses"))
        .build()
        .expect("valid test fixture");
    assert_eq!(request.headers()[HEADER], value.value);
    let mut body = json!({"client_metadata":{"x-codex-turn-state":"old","other":"preserve"}});
    injection.apply_body(&mut body, false);
    assert!(body["client_metadata"].get(HEADER).is_none());
    injection.apply_body(&mut body, true);
    assert_eq!(body["client_metadata"][HEADER], value.value);
    assert_eq!(body["client_metadata"]["other"], "preserve");
}

#[test]
fn strict_mode_applies_to_compaction_while_disabled_key_passes() {
    let runtime = TurnStateRuntime::default();
    let mut config = AdminRuntimeConfig::default();
    config.codex_turn_state.state_fallback = TurnStateFallback::Strict;
    let route = super::super::tests::codex_route_for_account("a", "token");
    assert!(matches!(
        runtime.select(
            &key("key"),
            &route,
            &auth("token"),
            &request("gpt-5.5"),
            &HeaderMap::new(),
            &config
        ),
        Err("state_unavailable")
    ));
    let mut disabled = key("key");
    disabled.codex_turn_state_enabled = false;
    assert!(runtime
        .select(&disabled, &route, &auth("token"), &request("gpt-5.5"), &HeaderMap::new(), &config)
        .is_ok());
    let mut request = request("gpt-5.5");
    request.upstream_path = "/v1/responses/compact".into();
    assert!(matches!(
        runtime.select(&key("key"), &route, &auth("token"), &request, &HeaderMap::new(), &config),
        Err("state_unavailable")
    ));
}

#[test]
fn admin_usage_and_counters_record_actual_injection_and_ticket() {
    let runtime = TurnStateRuntime::default();
    let config = AdminRuntimeConfig::default();
    let key = key("usage-key");
    let route = super::super::tests::codex_route_for_account("account", "token");
    let request = request("gpt-6-astra");
    let selected = runtime
        .select(&key, &route, &auth("token"), &request, &HeaderMap::new(), &config)
        .expect("register account");
    let value = ticket(chrono::Utc::now().timestamp_millis(), 10, 1);
    offer(&runtime, &selected, value.clone());
    let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
    let mut injection = runtime
        .select(&key, &route, &auth("token"), &request, &HeaderMap::new(), &config)
        .expect("select ticket");
    injection.capture(&runtime, &mut meta);
    let diagnostics: Value = serde_json::from_str(
        meta.routing_diagnostics_json
            .as_deref()
            .expect("usage diagnostics"),
    )
    .expect("JSON");
    assert_eq!(diagnostics["codex_turn_state"]["injected"], true);
    assert_eq!(diagnostics["codex_turn_state"]["fingerprint"], value.fingerprint);
    assert_eq!(diagnostics["codex_turn_state"]["ticket"]["value"], value.value);
    assert_eq!(diagnostics["codex_turn_state"]["ticket"]["expected_length"], 292);
    assert_eq!(runtime.status(&config)["keys"][0]["injected_requests"], 1);
    let other_proxy = Some(ProviderProxyConfig {
        proxy_url: "http://127.0.0.1:12345".into(),
        proxy_username: None,
        proxy_password: None,
    });
    injection
        .bind_websocket_egress(&other_proxy)
        .expect("passthrough on pinned connection");
    injection.capture(&runtime, &mut meta);
    let status = runtime.status(&config);
    assert_eq!(status["keys"][0]["injected_requests"], 2);
    assert_eq!(status["keys"][0]["missed_requests"], 0);
    assert!(injection.value().is_some());
    assert_eq!(injection.diagnostic["actual_proxy"]["endpoint"], "http://127.0.0.1:12345");
}

#[test]
fn websocket_observations_follow_native_metadata_header_contract() {
    for kind in ["response.metadata", "codex.response.metadata"] {
        let event = json!({"type":kind,"headers":{"X-Codex-Turn-State":["ticket", "later"],"Date":"Sun, 20 Sep 2026 00:00:00 GMT"}});
        let headers = websocket_state_headers(&event.to_string()).expect("native metadata headers");
        assert_eq!(headers[HEADER], "ticket");
        assert!(headers.contains_key("date"));
    }
    assert!(websocket_state_headers(
        r#"{"type":"response.completed","headers":{"x-codex-turn-state":"ignored"}}"#
    )
    .is_none());
}

#[test]
fn pool_is_bounded_and_replaces_earliest_expiry_including_active() {
    let now = 1_800_000_000_000;
    let config = CodexTurnStateConfig::default();
    let mut slots = Slots::default();
    let first = ticket(now, 10, 1);
    for index in 0..5 {
        assert!(slots
            .offer(
                ticket(now + index * 1000, 10, index as u8 + 1),
                egress(),
                10,
                &config,
                now + 5000,
                TicketSource::Background
            )
            .accepted());
    }
    assert_eq!(slots.len(), MAX_TICKETS);
    assert!(!slots.needs_collection(10, &config, now + 5000));
    assert_eq!(
        slots
            .offer(first.clone(), egress(), 10, &config, now + 5000, TicketSource::Business)
            .outcome,
        "duplicate"
    );
    assert_eq!(
        slots
            .offer(
                ticket(now - 1000, 10, 8),
                egress(),
                10,
                &config,
                now + 5000,
                TicketSource::Business
            )
            .outcome,
        "not_newer"
    );
    let result = slots.offer(
        ticket(now + 6000, 10, 9),
        egress(),
        10,
        &config,
        now + 6000,
        TicketSource::Business,
    );
    assert!(result.accepted());
    assert_eq!(result.replaced_fingerprint, Some(first.fingerprint));
    assert_eq!(slots.len(), MAX_TICKETS);
    assert!(slots.needs_collection(10, &config, now + 2_402_000));
    let statuses = slots.tickets_status(10, &config, now + 2_402_000);
    assert!(statuses
        .windows(2)
        .all(|w| w[0].expires_at_ms <= w[1].expires_at_ms));
    assert!(slots.acquire(10, &config, now + 3_610_000).is_none());
    assert_eq!(slots.len(), 0);
}

#[test]
fn business_feedback_waits_for_success_and_replenishes_with_collection_disabled() {
    let runtime = Arc::new(TurnStateRuntime::default());
    let mut config = AdminRuntimeConfig::default();
    config.codex_turn_state.collection_enabled = false;
    let route = super::super::tests::codex_route_for_account("a", "token");
    let mut disabled_key = key("disabled");
    disabled_key.codex_turn_state_enabled = false;
    let selected = runtime
        .select(
            &disabled_key,
            &route,
            &auth("token"),
            &request("gpt-6-astra"),
            &HeaderMap::new(),
            &config,
        )
        .expect("selection");
    let value = ticket(chrono::Utc::now().timestamp_millis(), 10, 1);
    let mut headers = HeaderMap::new();
    headers.insert(HEADER, value.value.parse().expect("header"));
    for (complete, failed) in [(false, false), (true, true), (true, false)] {
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
        runtime.observe(&selected, &headers, 200, &mut meta);
        assert_eq!(runtime.status(&config)["sessions"][0]["ticket_count"], 0);
        if complete {
            observe_completion(&meta, r#"{"type":"response.completed"}"#);
        }
        if failed {
            meta.mark_stream_internal_incomplete();
        }
        let feedback = meta.codex_turn_state_feedback.as_ref().expect("feedback");
        let diagnostics = feedback.routing_diagnostics(axum::http::StatusCode::OK, &meta);
        let diagnostics: Value = serde_json::from_str(&diagnostics).expect("JSON");
        assert_eq!(diagnostics["codex_turn_state_collection"]["accepted"], complete && !failed);
        assert_eq!(diagnostics["codex_turn_state_collection"]["ticket"]["value"], value.value);
        assert!(!format!("{meta:?}").contains(&value.value));
        feedback.routing_diagnostics(axum::http::StatusCode::OK, &meta);
    }
    let status = runtime.status(&config);
    assert_eq!(status["sessions"][0]["ticket_count"], 1);
    assert_eq!(status["totals"]["business_accepted"], 1, "duplicate finalization is idempotent");
    assert_eq!(status["totals"]["probes"], 0);
    assert_eq!(status["sessions"][0]["active"]["source"], "business");
    let shared = runtime
        .select(
            &key("other-key"),
            &route,
            &auth("token"),
            &request("gpt-5.6-sol"),
            &HeaderMap::new(),
            &config,
        )
        .expect("shared ticket");
    assert_eq!(shared.value(), Some(value.value.as_str()));
}

#[test]
fn business_feedback_does_not_publish_into_replaced_credentials_or_proxy_epoch() {
    for rotate_credentials in [false, true] {
        let runtime = Arc::new(TurnStateRuntime::default());
        let mut config = AdminRuntimeConfig::default();
        config.codex_turn_state.bind_ticket_to_proxy = true;
        let route = super::super::tests::codex_route_for_account("a", "token");
        let selected = runtime
            .select(
                &key("key"),
                &route,
                &auth("token"),
                &request("gpt-6-astra"),
                &HeaderMap::new(),
                &config,
            )
            .expect("selection");
        let mut headers = HeaderMap::new();
        headers.insert(
            HEADER,
            ticket(chrono::Utc::now().timestamp_millis(), 10, 1)
                .value
                .parse()
                .expect("header"),
        );
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
        runtime.observe(&selected, &headers, 200, &mut meta);
        observe_completion(&meta, r#"{"type":"response.completed"}"#);
        if rotate_credentials {
            runtime
                .select(
                    &key("key"),
                    &route,
                    &auth("new-token"),
                    &request("gpt-6-astra"),
                    &HeaderMap::new(),
                    &config,
                )
                .expect("new credential");
        } else {
            runtime.invalidate_proxies();
        }
        meta.codex_turn_state_feedback
            .as_ref()
            .expect("feedback")
            .routing_diagnostics(axum::http::StatusCode::OK, &meta);
        assert_eq!(runtime.status(&config)["sessions"][0]["ticket_count"], 0);
    }
}

#[test]
fn compact_v1_v2_and_guardian_are_injected_and_classified() {
    let runtime = TurnStateRuntime::default();
    let config = AdminRuntimeConfig::default();
    let route = super::super::tests::codex_route_for_account("a", "token");
    let first = runtime
        .select(
            &key("key"),
            &route,
            &auth("token"),
            &request("gpt-6-astra"),
            &HeaderMap::new(),
            &config,
        )
        .expect("selection");
    let value = ticket(chrono::Utc::now().timestamp_millis(), 10, 1);
    offer(&runtime, &first, value.clone());
    for variant in ["v1", "v2", "metadata", "ordinary"] {
        let mut prepared = request("gpt-6-astra");
        let mut headers = HeaderMap::new();
        match variant {
            "v1" => prepared.upstream_path = "/v1/responses/compact".into(),
            "v2" => {
                prepared.request_body = Bytes::from(
                    json!({"model":"gpt-6-astra","input":[{"type":"compaction_trigger"}]})
                        .to_string(),
                )
            },
            "metadata" => {
                headers.insert(
                    "x-codex-turn-metadata",
                    r#"{"request_kind":"compaction"}"#.parse().expect("metadata"),
                );
            },
            _ => {},
        }
        let injection = runtime
            .select(&key("key"), &route, &auth("token"), &prepared, &headers, &config)
            .expect("all requests use pool");
        assert_eq!(injection.value(), Some(value.value.as_str()));
        assert_eq!(injection.diagnostic["is_compact"], variant != "ordinary");
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
        injection.capture(&runtime, &mut meta);
    }
    let mut headers = HeaderMap::new();
    headers.insert("x-codex-guardian", "reviewer".parse().expect("guardian role"));
    let guardian =
        llm_access_codex::request::prepare_gateway_request_from_bytes_for_client_version(
            "/v1/responses",
            "",
            Method::POST,
            &headers,
            Bytes::from(r#"{"model":"gpt-6-astra","input":"review","stream":true}"#),
            1 << 20,
            "0.155.1",
        )
        .expect("guardian request");
    assert!(guardian.guardian_role.is_some());
    let injection = runtime
        .select(&key("key"), &route, &auth("token"), &guardian, &headers, &config)
        .expect("guardian injection");
    assert_eq!(injection.value(), Some(value.value.as_str()));
    assert_eq!(injection.diagnostic["request_kind"], "guardian");
    assert_eq!(runtime.status(&config)["keys"][0]["compact_requests"], 3);
    assert_eq!(runtime.status(&config)["keys"][0]["compact_injected_requests"], 3);
}

#[test]
fn http_replaces_client_ticket_header() {
    let runtime = TurnStateRuntime::default();
    let config = AdminRuntimeConfig::default();
    let route = super::super::tests::codex_route_for_account("a", "token");
    let prepared = request("gpt-6-astra");
    let mut headers = HeaderMap::new();
    headers.insert(HEADER, "client-ticket".parse().expect("valid test fixture"));
    let first = runtime
        .select(&key("key"), &route, &auth("token"), &prepared, &headers, &config)
        .expect("valid test fixture");
    offer(&runtime, &first, ticket(chrono::Utc::now().timestamp_millis(), 10, 1));
    let injection = runtime
        .select(&key("key"), &route, &auth("token"), &prepared, &headers, &config)
        .expect("valid test fixture");
    let wire = llm_access_codex::request::prepare_codex_http_request_body(&prepared)
        .expect("valid test fixture");
    let builder = super::super::codex_auth::add_codex_upstream_headers(
        reqwest::Client::new().post("http://127.0.0.1/responses"),
        &headers,
        &prepared,
        &wire,
        &auth("token"),
        "0.155.1",
    );
    let sent = injection
        .apply_http(builder)
        .build()
        .expect("valid test fixture");
    assert_eq!(
        sent.headers().get_all(HEADER).iter().count(),
        1,
        "the injected header must replace the incoming value"
    );
    assert_eq!(sent.headers()[HEADER], injection.value().expect("valid test fixture"));
}


#[test]
fn proxy_binding_is_opt_in_and_account_rebind_preserves_tickets() {
    let runtime = Arc::new(TurnStateRuntime::default());
    let mut config = AdminRuntimeConfig::default();
    assert!(!config.codex_turn_state.bind_ticket_to_proxy);
    let mut route = super::super::tests::codex_route_for_account("a", "token");
    let proxy = |port| {
        Some(ProviderProxyConfig {
            proxy_url: format!("http://user:secret@127.0.0.1:{port}/private?token=secret"),
            proxy_username: Some("separate-user".into()),
            proxy_password: Some("password".into()),
        })
    };
    route.proxy = proxy(10001);
    let first = runtime
        .select(
            &key("key"),
            &route,
            &auth("token"),
            &request("gpt-6-astra"),
            &HeaderMap::new(),
            &config,
        )
        .expect("valid test fixture");
    let value = ticket(chrono::Utc::now().timestamp_millis(), 10, 1);
    let mut headers = HeaderMap::new();
    headers.insert(HEADER, value.value.parse().expect("valid test fixture"));
    let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
    runtime.observe(&first, &headers, 200, &mut meta);
    observe_completion(&meta, r#"{"type":"response.completed"}"#);
    // An in-flight business response from A still replenishes the account pool
    // after its ordinary proxy is changed to B.
    route.proxy = proxy(10002);
    runtime
        .select(
            &key("key"),
            &route,
            &auth("token"),
            &request("gpt-6-astra"),
            &HeaderMap::new(),
            &config,
        )
        .expect("valid test fixture");
    let feedback = meta
        .codex_turn_state_feedback
        .as_ref()
        .expect("valid test fixture");
    let result: Value =
        serde_json::from_str(&feedback.routing_diagnostics(axum::http::StatusCode::OK, &meta))
            .expect("valid test fixture");
    assert_eq!(result["codex_turn_state_collection"]["accepted"], true);
    for bound in [false, true, false] {
        config.codex_turn_state.bind_ticket_to_proxy = bound;
        let selected = runtime
            .select(
                &key("key"),
                &route,
                &auth("token"),
                &request("gpt-6-astra"),
                &HeaderMap::new(),
                &config,
            )
            .expect("valid test fixture");
        assert_eq!(selected.value(), Some(value.value.as_str()));
        assert_eq!(selected.egress, bound.then(|| proxy(10001)));
        assert_eq!(
            selected.diagnostic["actual_proxy"]["endpoint"],
            if bound { "http://127.0.0.1:10001" } else { "http://127.0.0.1:10002" }
        );
        assert_eq!(selected.diagnostic["collection_proxy"]["endpoint"], "http://127.0.0.1:10001");
        assert_eq!(selected.diagnostic["proxy_binding_applied"], bound);
        let diagnostic = selected.diagnostic.to_string();
        for secret in ["secret", "password", "separate-user", "private"] {
            assert!(!diagnostic.contains(secret));
        }
    }
    // Editing the collection proxy catalog also preserves account-only tickets.
    runtime.invalidate_proxies();
    assert_eq!(runtime.status(&config)["sessions"][0]["ticket_count"], 1);
}

async fn advance_gc(seconds: u64) {
    tokio::time::advance(Duration::from_secs(seconds)).await;
    for _ in 0..256 {
        tokio::task::yield_now().await;
    }
}

fn select_gc_account(runtime: &TurnStateRuntime, config: &AdminRuntimeConfig) -> Injection {
    runtime
        .select(
            &key("gc-key"),
            &super::super::tests::codex_route_for_account("gc-account", "token"),
            &auth("token"),
            &request("gpt-6-astra"),
            &HeaderMap::new(),
            config,
        )
        .expect("selection")
}

#[tokio::test(start_paused = true)]
async fn idle_pool_survives_thirty_minutes_and_only_business_requests_renew_it() {
    let runtime = TurnStateRuntime::default();
    let mut config = AdminRuntimeConfig::default();
    config.codex_turn_state.collection_enabled = false;
    let first = select_gc_account(&runtime, &config);
    offer(&runtime, &first, ticket(chrono::Utc::now().timestamp_millis(), 10, 1));
    advance_gc(1801).await;
    assert_eq!(
        runtime.status(&config)["sessions"]
            .as_array()
            .expect("sessions")
            .len(),
        1
    );
    assert_eq!(runtime.status(&config)["sessions"][0]["gc_remaining_seconds"], 1799);
    let renewed = select_gc_account(&runtime, &config);
    assert!(renewed.value().is_some());
    assert_eq!(first.generation, renewed.generation);
    advance_gc(1799).await;
    assert_eq!(runtime.status(&config)["sessions"][0]["gc_remaining_seconds"], 1801);
    // A response and admin polling do not extend the business lease.
    offer(&runtime, &renewed, ticket(chrono::Utc::now().timestamp_millis() + 1000, 10, 2));
    advance_gc(1801).await;
    let status = runtime.status(&config);
    assert_eq!(status["sessions"], json!([]));
    assert_eq!(status["keys"], json!([]));
    assert_eq!(status["gc"]["accounts_reclaimed"], 1);
    assert_eq!(status["gc"]["keys_reclaimed"], 1);
    let recreated = select_gc_account(&runtime, &config);
    assert_ne!(recreated.generation, first.generation);
    assert!(recreated.value().is_none());
}

#[tokio::test(start_paused = true)]
async fn policy_edits_recompute_from_business_activity_and_old_cleanup_cannot_remove_new_pool() {
    let runtime = TurnStateRuntime::default();
    let mut config = AdminRuntimeConfig::default();
    config.codex_turn_state.state_ttl_seconds = 120;
    config.codex_turn_state.refresh_before_seconds = 30;
    config.codex_turn_state.idle_lifetime_seconds = 120;
    select_gc_account(&runtime, &config);
    advance_gc(60).await;
    config.codex_turn_state.idle_lifetime_seconds = 240;
    assert_eq!(runtime.status(&config)["sessions"][0]["gc_remaining_seconds"], 180);
    advance_gc(60).await;
    assert_eq!(runtime.status(&config)["sessions"][0]["gc_remaining_seconds"], 120);
    advance_gc(60).await;
    // Shortening cannot remove already queued Arcs; old slots drain naturally.
    config.codex_turn_state.idle_lifetime_seconds = 120;
    runtime.configure(&config);
    assert_eq!(runtime.status(&config)["sessions"][0]["gc_remaining_seconds"], 60);
    advance_gc(60).await;
    assert_eq!(runtime.status(&config)["sessions"], json!([]));
    let fresh = select_gc_account(&runtime, &config);
    advance_gc(60).await;
    assert_eq!(runtime.status(&config)["sessions"][0]["gc_remaining_seconds"], 60);
    assert!(runtime
        .inner
        .lock()
        .partitions
        .get(fresh.partition.as_ref().expect("id"))
        .is_some());
    advance_gc(60).await;
    assert_eq!(runtime.status(&config)["sessions"], json!([]));
}

#[tokio::test(start_paused = true)]
async fn old_business_response_cannot_populate_recreated_idle_pool() {
    let runtime = Arc::new(TurnStateRuntime::default());
    let config = AdminRuntimeConfig::default();
    let selected = select_gc_account(&runtime, &config);
    let mut headers = HeaderMap::new();
    headers.insert(
        HEADER,
        ticket(chrono::Utc::now().timestamp_millis(), 10, 1)
            .value
            .parse()
            .expect("header"),
    );
    let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
    runtime.observe(&selected, &headers, 200, &mut meta);
    observe_completion(&meta, r#"{"type":"response.completed"}"#);
    advance_gc(3600).await;
    select_gc_account(&runtime, &config);
    let result = meta
        .codex_turn_state_feedback
        .as_ref()
        .expect("feedback")
        .routing_diagnostics(axum::http::StatusCode::OK, &meta);
    let result: Value = serde_json::from_str(&result).expect("feedback JSON");
    assert_eq!(result["codex_turn_state_collection"]["outcome"], "account_changed");
    assert_eq!(runtime.status(&config)["sessions"][0]["ticket_count"], 0);
}

#[test]
fn invalid_business_tickets_do_not_evict_any_of_five_healthy_tickets() {
    let runtime = Arc::new(TurnStateRuntime::default());
    let config = AdminRuntimeConfig::default();
    let route = super::super::tests::codex_route_for_account("a", "token");
    let prepared = request("gpt-5.5");
    let selected = runtime
        .select(&key("k"), &route, &auth("token"), &prepared, &HeaderMap::new(), &config)
        .expect("enroll");
    let now = chrono::Utc::now().timestamp_millis();
    for salt in 0..5 {
        offer(&runtime, &selected, ticket(now - 60_000 + i64::from(salt) * 1000, 10, salt));
    }
    let before = runtime.status(&config)["sessions"][0]["tickets"].clone();
    for value in
        ["invalid".to_owned(), ticket(now, 12, 90).value, ticket(now - 3_600_000, 10, 91).value]
    {
        let injection = runtime
            .select(&key("k"), &route, &auth("token"), &prepared, &HeaderMap::new(), &config)
            .expect("select");
        let mut headers = HeaderMap::new();
        headers.insert(HEADER, value.parse().expect("header"));
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
        runtime.observe(&injection, &headers, 200, &mut meta);
        observe_completion(&meta, r#"{"type":"response.completed"}"#);
        let result = meta
            .codex_turn_state_feedback
            .as_ref()
            .expect("feedback")
            .routing_diagnostics(axum::http::StatusCode::OK, &meta);
        assert_eq!(
            serde_json::from_str::<Value>(&result).expect("JSON")["codex_turn_state_collection"]
                ["accepted"],
            false
        );
        let after = runtime.status(&config);
        assert_eq!(after["sessions"][0]["ticket_count"], 5);
        for index in 0..5 {
            assert_eq!(
                after["sessions"][0]["tickets"][index]["fingerprint"],
                before[index]["fingerprint"]
            );
        }
    }
    offer(&runtime, &selected, ticket(now, 10, 99));
    let after = runtime.status(&config);
    assert_eq!(after["sessions"][0]["ticket_count"], 5);
    assert_eq!(after["sessions"][0]["tickets"][0]["fingerprint"], before[1]["fingerprint"]);
    assert_eq!(after["sessions"][0]["tickets"][4]["fingerprint"], ticket(now, 10, 99).fingerprint);
}


#[test]
fn earliest_expiry_is_reused_in_both_modes_even_when_arrivals_are_out_of_order() {
    let now = 1_800_000_000_000;
    for refresh_mode in [TurnStateRefreshMode::Standby, TurnStateRefreshMode::OnDemand] {
        let config = CodexTurnStateConfig {
            refresh_mode,
            ..Default::default()
        };
        let mut slots = Slots::default();
        for (age, salt) in [(0, 1), (-10_000, 2), (-20_000, 3)] {
            slots.offer(
                ticket(now + age, 10, salt),
                egress(),
                10,
                &config,
                now,
                TicketSource::Background,
            );
        }
        let oldest = ticket(now - 20_000, 10, 3);
        for elapsed in [0, 1000, 2_500_000, 3_549_000] {
            let selected = slots.acquire(10, &config, now + elapsed).expect("usable");
            assert_eq!(selected.ticket.fingerprint, oldest.fingerprint);
        }
        assert_eq!(
            slots
                .acquire(10, &config, now + 3_550_000)
                .expect("next")
                .ticket
                .fingerprint,
            ticket(now - 10_000, 10, 2).fingerprint
        );
    }
}

#[test]
fn suspect_tickets_are_retained_skipped_and_replaced_before_older_healthy_tickets() {
    let now = 1_800_000_000_000;
    for count in [2, 5] {
        let config = CodexTurnStateConfig {
            refresh_mode: TurnStateRefreshMode::OnDemand,
            ..Default::default()
        };
        let mut slots = Slots::default();
        for salt in 0..count {
            slots.offer(
                ticket(now + i64::from(salt) * 1000, 10, salt),
                egress(),
                10,
                &config,
                now,
                TicketSource::Background,
            );
        }
        let oldest = slots.acquire(10, &config, now).expect("oldest");
        let newest = slots
            .tickets_status(10, &config, now)
            .last()
            .expect("newest")
            .version;
        // Mark the newest to prove replacement priority is suspicion first.
        let mut marked = oldest.clone();
        marked.version = newest;
        marked.ticket = ticket(now + i64::from(count - 1) * 1000, 10, count - 1);
        assert!(slots.mark_suspected_invalid(&marked, now));
        assert!(!slots.mark_suspected_invalid(&marked, now), "duplicate suspicion coalesces");
        assert_eq!(slots.routing_priority(10, &config, now, |_| true), 0);
        assert_eq!(slots.routing_priority(10, &config, now, |_| false), 2);
        assert_eq!(slots.len(), usize::from(count));
        for _ in 0..count * 2 {
            let selected = slots.acquire(10, &config, now).expect("healthy first");
            assert_eq!(selected.version, oldest.version);
            assert!(selected.suspected_invalid_at_ms.is_none());
        }
        assert!(slots.needs_collection(10, &config, now));
        for invalid in [ticket(now, 11, 99), ticket(now - 3_700_000, 10, 98)] {
            assert!(!slots
                .offer(invalid, egress(), 10, &config, now, TicketSource::Background)
                .accepted());
            assert_eq!(slots.len(), usize::from(count));
        }
        let added = slots.offer(
            ticket(now + 10_000, 10, 90),
            egress(),
            10,
            &config,
            now,
            TicketSource::Background,
        );
        assert!(added.accepted());
        assert_eq!(added.replaced_fingerprint, Some(marked.ticket.fingerprint.clone()));
        assert_eq!(slots.len(), usize::from(count));
        assert!(
            !slots.mark_suspected_invalid(&marked, now),
            "late response cannot mark replacement"
        );
        assert!(!slots.has_suspected_invalid());
        // All retained suspects rotate only as the final fallback.
        for item in slots.tickets_status(10, &config, now) {
            let mut item_snapshot = oldest.clone();
            item_snapshot.version = item.version;
            item_snapshot.ticket = Ticket::parse(&item.ticket.value).expect("ticket");
            assert!(slots.mark_suspected_invalid(&item_snapshot, now));
        }
        assert_eq!(slots.routing_priority(10, &config, now, |_| true), 1);
        assert_eq!(slots.routing_priority(10, &config, now + 3_700_000, |_| true), 2);
        let mut versions: Vec<_> = slots
            .tickets_status(10, &config, now)
            .into_iter()
            .map(|s| s.version)
            .collect();
        versions.sort_unstable();
        for expected in versions.iter().cycle().take(versions.len() * 2) {
            slots.maintain(10, &config, now);
            slots.needs_collection(10, &config, now);
            assert_eq!(slots.acquire(10, &config, now).expect("fallback").version, *expected);
        }
        // A new healthy ticket immediately takes priority over every suspect.
        assert!(slots
            .offer(ticket(now + 20_000, 10, 91), egress(), 10, &config, now, TicketSource::Business)
            .accepted());
        for _ in 0..count * 2 {
            let selected = slots.acquire(10, &config, now).expect("healthy restored");
            assert!(selected.suspected_invalid_at_ms.is_none());
            assert_eq!(selected.ticket.fingerprint, ticket(now + 20_000, 10, 91).fingerprint);
        }
        assert!(slots.acquire(10, &config, now + 3_700_000).is_none());
    }
}

#[test]
fn all_marked_selection_uses_metrics_and_never_outranks_a_healthy_ticket() {
    let now = 1_800_000_000_000;
    let config = CodexTurnStateConfig::default();
    let mut slots = Slots::default();
    let mut snapshots = Vec::new();
    for salt in 0..3 {
        slots.offer(
            ticket(now + i64::from(salt) * 1000, 10, salt),
            egress(),
            10,
            &config,
            now,
            TicketSource::Background,
        );
    }
    for _ in 0..3 {
        let snapshot = slots.acquire(10, &config, now).expect("unexpired ticket");
        slots.mark_suspected_invalid(&snapshot, now);
        snapshots.push(snapshot);
    }
    snapshots[0].metrics.lock().record(false, None);
    for _ in 0..3 {
        snapshots[1].metrics.lock().record(true, Some(100));
    }
    snapshots[2].metrics.lock().record(true, Some(10));
    assert_eq!(
        slots
            .acquire(10, &config, now)
            .expect("unexpired ticket")
            .version,
        snapshots[1].version
    );
    for _ in 0..2 {
        snapshots[2].metrics.lock().record(true, Some(10));
    }
    assert_eq!(
        slots
            .acquire(10, &config, now)
            .expect("unexpired ticket")
            .version,
        snapshots[2].version
    );
    for _ in 0..8 {
        snapshots[2].metrics.lock().record(false, None);
    }
    assert_eq!(
        slots
            .acquire(10, &config, now)
            .expect("unexpired ticket")
            .version,
        snapshots[1].version
    );
    // Inventory/collection checks do not consume a selection or change metrics.
    slots.needs_collection(10, &config, now);
    let status = slots.tickets_status(10, &config, now);
    assert_eq!(status[1].metrics.successes, 3);
    assert_eq!(status[2].metrics.failures, 8);
    slots.offer(ticket(now + 10_000, 10, 4), egress(), 10, &config, now, TicketSource::Business);
    let healthy = slots.acquire(10, &config, now).expect("unexpired ticket");
    assert!(healthy.suspected_invalid_at_ms.is_none());
    assert_eq!(healthy.metrics.lock().view().successes, 0);
    snapshots[0].metrics.lock().record(true, Some(1));
    assert_eq!(
        healthy.metrics.lock().view().successes,
        0,
        "late feedback stays with the replaced ticket"
    );
    assert!(slots.acquire(10, &config, now + 3_700_000).is_none());
}

#[test]
fn restoring_tickets_does_not_restore_process_local_request_metrics() {
    let now = 1_800_000_000_000;
    let config = CodexTurnStateConfig::default();
    let mut slots = Slots::default();
    slots.offer(ticket(now, 10, 1), egress(), 10, &config, now, TicketSource::Background);
    let used = slots.acquire(10, &config, now).expect("unexpired ticket");
    used.metrics.lock().record(true, Some(25));
    slots.mark_suspected_invalid(&used, now);
    let json = serde_json::to_string(&slots.disk_snapshot()).expect("serialize ticket snapshot");
    assert!(!json.contains("metrics") && !json.contains("successes"));
    let mut restored = Slots::restore(
        serde_json::from_str(&json).expect("deserialize ticket snapshot"),
        10,
        &config,
        now,
        &HashMap::new(),
    );
    let recovered = restored.acquire(10, &config, now).expect("restored ticket");
    assert!(recovered.suspected_invalid_at_ms.is_some());
    assert_eq!(recovered.metrics.lock().view().successes, 0);
    assert!(!Arc::ptr_eq(&used.metrics, &recovered.metrics));
}

#[tokio::test]
async fn response_312_marks_and_wakes_before_completion_even_on_failed_response() {
    let runtime = Arc::new(TurnStateRuntime::default());
    let config = AdminRuntimeConfig::default();
    let route = super::super::tests::codex_route_for_account("a", "token");
    let select = || {
        runtime
            .select(
                &key("k"),
                &route,
                &auth("token"),
                &request("gpt-5.5"),
                &HeaderMap::new(),
                &config,
            )
            .expect("select")
    };
    let initial = select();
    let now = chrono::Utc::now().timestamp_millis();
    for salt in 0..5 {
        offer(&runtime, &initial, ticket(now - 60_000 + i64::from(salt) * 1000, 10, salt));
    }
    let used = select();
    let waker = Arc::new(tokio::sync::Notify::new());
    runtime.refresh_waker.set(waker.clone()).expect("waker");
    runtime
        .inner
        .lock()
        .partitions
        .get_mut(initial.partition.as_ref().expect("id"))
        .expect("pool")
        .next_probe_ms = now + 600_000;
    let mut headers = HeaderMap::new();
    headers.insert(HEADER, ticket(now, 11, 99).value.parse().expect("312"));
    let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
    runtime.observe(&used, &headers, 503, &mut meta);
    tokio::time::timeout(Duration::from_millis(100), waker.notified())
        .await
        .expect("immediate wake");
    let status = runtime.status(&config);
    assert_eq!(status["sessions"][0]["ticket_count"], 5);
    assert_eq!(status["sessions"][0]["refill_requested"], true);
    let due = status["sessions"][0]["next_probe_at_ms"]
        .as_i64()
        .expect("deadline");
    assert!((now..=chrono::Utc::now().timestamp_millis()).contains(&due));
    assert_eq!(status["recent_events"][0]["result"], "suspected_invalid");
    assert_eq!(
        status["recent_events"][0]["refresh_trigger_fingerprint"],
        used.snapshot.as_ref().expect("used").ticket.fingerprint
    );
    let result = meta
        .codex_turn_state_feedback
        .as_ref()
        .expect("feedback")
        .routing_diagnostics(axum::http::StatusCode::SERVICE_UNAVAILABLE, &meta);
    let result: Value = serde_json::from_str(&result).expect("json");
    assert_eq!(result["codex_turn_state_collection"]["refill_requested"], true);
    assert_eq!(result["codex_turn_state_collection"]["outcome"], "suspected_invalid");
    assert_ne!(select().value(), used.value());
    let mut duplicate = ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
    runtime.observe(&used, &headers, 200, &mut duplicate);
    assert_eq!(runtime.status(&config)["sessions"][0]["ticket_count"], 5);
    assert_eq!(runtime.status(&config)["totals"]["business_responses"], 1);
    assert!(tokio::time::timeout(Duration::from_millis(10), waker.notified())
        .await
        .is_err());
}
