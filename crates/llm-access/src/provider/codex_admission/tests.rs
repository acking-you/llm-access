use super::*;

struct Fixture {
    limiter: Arc<RequestLimiter>,
    rpm: RpmLimiter,
    cooldowns: Arc<CodexAccountCooldowns>,
    routes: Vec<ProviderCodexRoute>,
    failed: HashSet<String>,
    limits: HashMap<String, String>,
}

impl Fixture {
    fn new() -> Self {
        let mut route = super::super::tests::codex_route_for_account("a", "token");
        route.account_request_max_concurrency = Some(1);
        route.account_request_rpm_limit = 1;
        Self {
            limiter: Arc::default(),
            rpm: RpmLimiter::default(),
            cooldowns: Arc::default(),
            routes: vec![route],
            failed: HashSet::new(),
            limits: HashMap::new(),
        }
    }

    fn request(&self) -> AdmissionRequest<'_> {
        AdmissionRequest {
            limiter: &self.limiter,
            rpm: &self.rpm,
            rpm_exempt: false,
            cooldowns: &self.cooldowns,
            routes: &self.routes,
            failed: &self.failed,
            preferred: Some("a"),
            ticket_priorities: None,
            session_counts: None,
            selection: CodexRouteSelectionContext {
                endpoint: "/v1/responses",
                requested_model: Some("gpt-5.5"),
                limit_ids_by_account: &self.limits,
            },
        }
    }

    fn meta() -> ProviderUsageMetadata {
        ProviderUsageMetadata::synthetic_request("POST", "/v1/responses")
    }

    fn occupied(&self) -> LimitPermit {
        self.limiter
            .try_acquire("account:codex:a".into(), Some(1), None)
            .expect("valid Codex regression fixture")
    }
}

#[tokio::test]
async fn wakes_when_a_concurrency_permit_is_released_and_reserves_rpm_once() {
    let fixture = Fixture::new();
    let held = fixture.occupied();
    let mut meta = Fixture::meta();
    let release = async {
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(fixture.limiter.codex_queue.depth(), 1);
        drop(held);
    };
    let (result, ()) = tokio::join!(admit(fixture.request(), &mut meta), release);
    let (route, permit, _) = result.expect("valid Codex regression fixture");
    assert_eq!(route.account_name, "a");
    assert_eq!(fixture.rpm.snapshot("codex:a", 1, Instant::now()).observed, 1);
    assert!(fixture.limiter.codex_queue.is_empty());
    drop(permit);
    assert_eq!(fixture.rpm.snapshot("codex:a", 1, Instant::now()).observed, 0);
    assert!(meta
        .routing_diagnostics_json
        .as_deref()
        .expect("valid Codex regression fixture")
        .contains("\"queued\":true"));
}

#[tokio::test]
async fn waits_for_a_short_cooldown_but_not_one_outside_the_remaining_budget() {
    let fixture = Fixture::new();
    fixture
        .cooldowns
        .mark_model_overload_cooldown("a", "gpt-5.5", Duration::from_millis(40));
    let mut meta = Fixture::meta();
    let before = Instant::now();
    let (_, permit, _) = admit(fixture.request(), &mut meta)
        .await
        .expect("valid Codex regression fixture");
    assert!(before.elapsed() >= Duration::from_millis(30));
    drop(permit);
    fixture
        .cooldowns
        .mark_model_overload_cooldown("a", "gpt-5.5", Duration::from_secs(60));
    let before = Instant::now();
    let response = admit(fixture.request(), &mut meta)
        .await
        .err()
        .expect("valid Codex regression fixture");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(meta.error_class.as_deref(), Some("server_overloaded"));
    assert!(before.elapsed() < Duration::from_secs(1));
    assert!(fixture.limiter.codex_queue.is_empty());
}

#[tokio::test]
async fn cooldown_detours_immediately_and_failed_accounts_are_never_revisited() {
    let mut fixture = Fixture::new();
    fixture
        .routes
        .push(super::super::tests::codex_route_for_account("b", "token-b"));
    fixture
        .cooldowns
        .mark_model_overload_cooldown("a", "gpt-5.5", Duration::from_secs(60));
    let mut meta = Fixture::meta();
    let before = Instant::now();
    let (route, permit, _) = admit(fixture.request(), &mut meta)
        .await
        .expect("valid Codex regression fixture");
    assert_eq!(route.account_name, "b");
    assert!(before.elapsed() < Duration::from_secs(1));
    drop(permit);
    fixture.failed.insert("b".into());
    let response = admit(fixture.request(), &mut meta)
        .await
        .err()
        .expect("valid Codex regression fixture");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn cancellation_removes_the_waiter_without_spending_rpm() {
    let fixture = Fixture::new();
    let held = fixture.occupied();
    let mut meta = Fixture::meta();
    let result =
        tokio::time::timeout(Duration::from_millis(30), admit(fixture.request(), &mut meta)).await;
    assert!(result.is_err());
    assert!(fixture.limiter.codex_queue.is_empty());
    assert_eq!(fixture.rpm.snapshot("codex:a", 1, Instant::now()).observed, 0);
    drop(held);
}

#[tokio::test]
async fn retries_share_the_original_deadline_and_timeout_has_its_own_error_class() {
    let fixture = Fixture::new();
    let _held = fixture.occupied();
    let mut meta = Fixture::meta();
    meta.started_at = Instant::now() - MAX_WAIT + Duration::from_millis(40);
    let before = Instant::now();
    let response = admit(fixture.request(), &mut meta)
        .await
        .err()
        .expect("valid Codex regression fixture");
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(meta.error_class.as_deref(), Some("codex_admission_timeout"));
    assert!(before.elapsed() < Duration::from_secs(1));
    assert!(fixture.limiter.codex_queue.is_empty());
    let diagnostics: serde_json::Value = serde_json::from_str(
        meta.routing_diagnostics_json
            .as_deref()
            .expect("valid Codex regression fixture"),
    )
    .expect("valid Codex regression fixture");
    assert_eq!(diagnostics["codex_admission"]["queued"], true);
    assert!(
        diagnostics["codex_admission"]["wait_ms"]
            .as_u64()
            .expect("valid Codex regression fixture")
            >= 20
    );
    assert_eq!(diagnostics["codex_admission"]["error_code"], "codex_admission_timeout");
}

#[tokio::test]
async fn full_queue_refuses_without_allocating_another_waiter() {
    let fixture = Fixture::new();
    let _held = fixture.occupied();
    let policy = CodexAdmissionPolicy {
        max_wait: MAX_WAIT,
        max_depth: MAX_DEPTH,
        affinity_grace: AFFINITY_GRACE,
    };
    let tickets: Vec<_> = (0..MAX_DEPTH)
        .map(|_| {
            fixture
                .limiter
                .codex_queue
                .enqueue(None, vec!["a".into()], policy, Instant::now())
                .expect("valid Codex regression fixture")
        })
        .collect();
    let mut meta = Fixture::meta();
    let response = admit(fixture.request(), &mut meta)
        .await
        .err()
        .expect("valid Codex regression fixture");
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(meta.error_class.as_deref(), Some("codex_admission_queue_full"));
    assert_eq!(fixture.limiter.codex_queue.depth(), MAX_DEPTH);
    drop(tickets);
    assert!(fixture.limiter.codex_queue.is_empty());
}

#[tokio::test]
async fn rpm_is_reserved_atomically_and_exempt_keys_can_bypass_a_full_window() {
    let fixture = Fixture::new();
    fixture
        .rpm
        .try_reserve("codex:a", 1, Instant::now())
        .expect("valid Codex regression fixture")
        .commit();
    let mut meta = Fixture::meta();
    let response = admit(fixture.request(), &mut meta)
        .await
        .err()
        .expect("valid Codex regression fixture");
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(meta.error_class.as_deref(), Some("account_rpm_limit"));
    let mut request = fixture.request();
    request.rpm_exempt = true;
    let (_, permit, _) = admit(request, &mut meta)
        .await
        .expect("valid Codex regression fixture");
    assert!(permit.codex_rpm.is_none());
    assert_eq!(fixture.rpm.snapshot("codex:a", 1, Instant::now()).observed, 1);
}

#[tokio::test]
async fn automatic_admission_detours_busy_affinity_and_preserves_older_waiters() {
    for with_queue in [false, true] {
        let mut fixture = Fixture::new();
        fixture
            .routes
            .push(super::super::tests::codex_route_for_account("b", "token-b"));
        let _held = fixture.occupied();
        let _ticket = with_queue.then(|| {
            fixture
                .limiter
                .codex_queue
                .enqueue(
                    Some("a"),
                    vec!["a".into(), "b".into()],
                    CodexAdmissionPolicy {
                        max_wait: MAX_WAIT,
                        max_depth: MAX_DEPTH,
                        affinity_grace: AFFINITY_GRACE,
                    },
                    Instant::now(),
                )
                .expect("older waiter")
        });
        let mut meta = Fixture::meta();
        meta.routing_diagnostics_json = Some(json!({"codex_request_chain":{}}).to_string());
        let (route, permit, _) =
            tokio::time::timeout(Duration::from_millis(100), admit(fixture.request(), &mut meta))
                .await
                .expect("immediate selection")
                .expect("free alternative");
        assert_eq!(route.account_name, "b");
        assert_eq!(fixture.rpm.snapshot("codex:a", 1, Instant::now()).observed, 0);
        drop(permit);
        assert_eq!(fixture.rpm.snapshot("codex:b", 1, Instant::now()).observed, 0);
    }
}

#[tokio::test]
async fn automatic_admission_skips_rpm_full_and_reports_capacity_without_queue_timeout() {
    let mut fixture = Fixture::new();
    fixture
        .routes
        .push(super::super::tests::codex_route_for_account("b", "token-b"));
    fixture
        .rpm
        .try_reserve("codex:a", 1, Instant::now())
        .expect("RPM")
        .commit();
    let mut meta = Fixture::meta();
    meta.routing_diagnostics_json = Some(json!({"codex_request_chain":{}}).to_string());
    let (route, permit, _) = admit(fixture.request(), &mut meta)
        .await
        .expect("second account");
    assert_eq!(route.account_name, "b");
    drop(permit);
    fixture.failed.insert("b".into());
    assert!(admit(fixture.request(), &mut meta).await.is_err());
    assert_eq!(meta.error_class.as_deref(), Some("account_rpm_limit"));
    assert!(fixture.limiter.codex_queue.is_empty());
}

#[tokio::test]
async fn healthy_ticket_precedes_suspected_affinity_but_capacity_still_applies() {
    let mut fixture = Fixture::new();
    let mut second = super::super::tests::codex_route_for_account("b", "token-b");
    second.account_request_max_concurrency = Some(1);
    fixture.routes.push(second);
    let priorities = HashMap::from([("a".into(), 1), ("b".into(), 0)]);
    let mut request = fixture.request();
    request.ticket_priorities = Some(&priorities);
    let (route, healthy_permit, _) = admit(request, &mut Fixture::meta())
        .await
        .expect("healthy account");
    assert_eq!(route.account_name, "b", "health takes precedence over affinity");
    let mut request = fixture.request();
    request.ticket_priorities = Some(&priorities);
    let (route, suspect_permit, _) = admit(request, &mut Fixture::meta())
        .await
        .expect("suspected account");
    assert_eq!(
        route.account_name, "a",
        "busy healthy account cannot block eligible suspected account"
    );
    drop((healthy_permit, suspect_permit));
}
