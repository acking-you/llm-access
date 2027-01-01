use std::time::Duration;

use super::*;

fn account() -> ManagedAccount {
    serde_json::from_value(json!({
        "name":"grok-a", "upstream_provider":"grok", "status":"active", "source":"test", "has_access_token":true,
        "request_rpm_limit":2, "proxy_mode":"inherit", "created_at_ms":1, "updated_at_ms":8,
        "upstream_snapshot_error":"private-provider-failure",
        "upstream_snapshot_at_ms":7,
        "upstream_snapshot":{"identity":{"email":"a@example.test","user_id":"private-identity"},
            "models":[], "model_billed_usage":[],
            "usage":{"credit_usage_percent":100.0,"period_type":"USAGE_PERIOD_TYPE_WEEKLY","period_end":"2027-01-03T17:33:23Z"},
            "warnings":["private-billing-reason"]
        }
    })).expect("fixture account")
}

#[test]
fn the_inventory_is_a_grok_only_allowlist_and_preserves_stale_windows() {
    let mut cursor = account();
    cursor.upstream_provider = Provider::Cursor;
    cursor.name = "private-cursor".into();
    let active: OAuthSession = serde_json::from_value(json!({
        "id":"login-a","provider":"grok","status":"active",
        "metadata":{"email":"login@example.test","subject":"private-user","other":"private-secret"},
        "last_error":"private-error","created_at_ms":1,"updated_at_ms":2
    }))
    .expect("login");
    let mut other = active.clone();
    other.provider = OAuthProvider::Cursor;
    other.id = "private-other".into();
    let mut logged_out = active.clone();
    logged_out.status = "signed_out".into();
    let rows = inventory_view(&[cursor, account()], &[other, active, logged_out]);
    assert!(!rows.to_string().contains("private-"));
    assert_eq!(rows["accounts"].as_array().expect("rows").len(), 1);
    let row = &rows["accounts"][0];
    assert_eq!(row["email"], "a@example.test");
    assert_eq!(row["observed_at"], 7);
    assert_eq!(row["sync_failed"], true);
    assert_eq!(row["billing"]["used_percent"], 100.0);
    assert_eq!(row["billing"]["end"], "2027-01-03T17:33:23Z");
    assert_eq!(rows["logins"].as_array().expect("logins").len(), 1);
    assert_eq!(rows["logins"][0]["needs_attention"], true);
    let mut empty = account();
    empty.upstream_snapshot = None;
    assert!(account_view(&empty)["billing"].is_null());
    assert_eq!(private(rows).headers()["cache-control"], "private, no-store");
}

#[test]
fn policy_passes_publish_depletion_restoration_and_changed_reset_deadlines_only() {
    let mut latest = account();
    let mut published = llm_access_core::store::ManagedAccountModelQuota {
        remaining_fraction: Some(0.5),
        reset_at: Some("2027-01-03T17:33:23Z".into()),
    };
    assert!(!eligibility_changed(Some(&published), &latest));
    latest.upstream_snapshot_error = None;
    assert!(eligibility_changed(Some(&published), &latest));
    published.remaining_fraction = Some(0.0);
    assert!(!eligibility_changed(Some(&published), &latest));
    latest
        .upstream_snapshot
        .as_mut()
        .expect("snapshot")
        .usage
        .as_mut()
        .expect("usage")
        .credit_usage_percent = Some(1.0);
    assert!(eligibility_changed(Some(&published), &latest));
    published.remaining_fraction = Some(0.98);
    assert!(!eligibility_changed(Some(&published), &latest));
    published.reset_at = None;
    assert!(eligibility_changed(Some(&published), &latest));
}

#[test]
fn policy_requires_current_version_login_and_nonzero_limits() {
    let mut current = account();
    let accepted = |v: Value, a: &ManagedAccount| {
        serde_json::from_value::<Policy>(v).is_ok_and(|p| p.validate(a).is_ok())
    };
    assert!(accepted(json!({"expected_updated_at":8,"rpm_limit":5}), &current));
    for invalid in [
        json!({"rpm_limit":10}),
        json!({"expected_updated_at":8}),
        json!({"expected_updated_at":7,"rpm_limit":10}),
        json!({"expected_updated_at":8,"rpm_limit":0}),
        json!({"expected_updated_at":8,"status":" active"}),
        json!({"expected_updated_at":8,"status":"invalid"}),
        json!({"expected_updated_at":8,"auth_json":{},"rpm_limit":7}),
        json!({"expected_updated_at":8,"rpm_limit":u64::MAX}),
    ] {
        assert!(!accepted(invalid, &current));
    }
    current.has_access_token = false;
    assert!(!accepted(json!({"expected_updated_at":8,"status":"active"}), &current));
    assert!(accepted(json!({"expected_updated_at":8,"status":"disabled"}), &current));
}

#[test]
fn activity_shares_the_start_ledger_and_reports_active_streams_separately() {
    let rpm = RpmLimiter::default();
    let requests = Arc::new(RequestLimiter::default());
    let limits = limits(&[account()], std::iter::empty());
    let scope = format!("{ACCOUNT_SCOPE}grok-a");
    let sample = |time| samples(&limits, &rpm, &requests, time).remove(0);
    let now = Instant::now();
    let pending = rpm.try_reserve(&scope, 2, now).expect("pending");
    assert_eq!(sample(now)["pending"], 1);
    assert_eq!(sample(now)["started"], 0);
    drop(pending);
    let running = requests
        .try_acquire(scope.clone(), Some(2), None)
        .expect("permit");
    for _ in 0..2 {
        rpm.try_reserve(&scope, 2, Instant::now())
            .expect("slot")
            .commit();
    }
    let sent = Instant::now();
    for _ in 0..3 {
        let view = sample(sent);
        assert_eq!(view["started"], 2);
        assert_eq!(view["in_flight"], 1);
        assert_eq!(view["pending"], 0);
        assert!(view["retry_after_ms"]
            .as_u64()
            .is_some_and(|delay| delay > 0));
    }
    assert!(rpm.try_reserve(&scope, 2, sent).is_err());
    let later = sent + Duration::from_secs(60);
    assert_eq!(sample(later)["started"], 0);
    assert_eq!(sample(later)["in_flight"], 1);
    drop(running);
    assert_eq!(sample(later)["in_flight"], 0);
}

#[tokio::test(start_paused = true)]
async fn schedule_tracks_actual_passes_and_disables_dead_policy_tasks() {
    let schedule = RefreshSchedule::new(Duration::from_secs(1800));
    assert_eq!(schedule.snapshot().next_inventory_ms, None);
    assert!(!schedule.snapshot().policy_running);
    let guard = schedule.policy_lifetime();
    assert!(schedule.snapshot().policy_running);
    let copy = schedule.clone();
    let before = now_ms();
    let inventory = tokio::spawn(async move {
        copy.wait_inventory().await;
    });
    let copy = schedule.clone();
    let policy = tokio::spawn(async move {
        copy.wait_policy().await;
    });
    tokio::task::yield_now().await;
    let view = schedule.snapshot();
    assert_eq!(view.inventory_interval_secs, 1800);
    assert!(view
        .next_inventory_ms
        .is_some_and(|v| v >= before + 1_800_000));
    assert!(view.next_policy_ms.is_some_and(|v| v >= before + 60_000));
    assert!(!view.policy_running);
    policy.await.expect("policy");
    assert!(schedule.snapshot().policy_running);
    drop(guard);
    assert_eq!(schedule.snapshot().next_policy_ms, None);
    assert!(!schedule.snapshot().policy_running);
    inventory.await.expect("inventory");
    assert_eq!(schedule.snapshot().next_inventory_ms, None);
}
