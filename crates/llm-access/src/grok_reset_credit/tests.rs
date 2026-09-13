use super::*;

fn account() -> ManagedAccount {
    serde_json::from_value(serde_json::json!({
        "name":"grok-test", "upstream_provider":"grok", "status":"active", "source":"test", "has_access_token":true,
        "request_rpm_limit":30, "proxy_mode":"inherit", "created_at_ms":1, "updated_at_ms":1,
        "auto_reset_rate_limit_enabled":true, "auto_reset_rate_limit_threshold_percent":1,
        "upstream_snapshot": { "identity":{"user_id":"upstream-user"}, "models":[], "model_billed_usage":[],
            "usage":{"credit_usage_percent":99.1,"period_start":"1970-01-01T00:00:00Z","period_end":"1970-01-02T00:00:00Z"},
            "reset_credits":{"credits":[
                {"id":"later","expires_at_ms":300}, {"id":"expired","expires_at_ms":100},
                {"id":"earliest","expires_at_ms":200}, {"id":"unknown"}
            ]}
        }
    })).expect("valid reset test fixture")
}

#[test]
fn automatic_reset_is_strictly_below_remaining_threshold_and_earliest_expiry() {
    let mut account = account();
    assert_eq!(
        automatic_credit(&account, 100)
            .expect("valid reset test fixture")
            .id,
        "earliest"
    );
    account
        .upstream_snapshot
        .as_mut()
        .expect("valid reset test fixture")
        .usage
        .as_mut()
        .expect("valid reset test fixture")
        .credit_usage_percent = Some(99.0);
    assert!(automatic_credit(&account, 100).is_none());
    account
        .upstream_snapshot
        .as_mut()
        .expect("valid reset test fixture")
        .usage
        .as_mut()
        .expect("valid reset test fixture")
        .credit_usage_percent = Some(100.0);
    assert_eq!(
        automatic_credit(&account, 100)
            .expect("valid reset test fixture")
            .id,
        "earliest"
    );
    assert!(automatic_credit(&account, 300).is_none());
}

#[test]
fn missing_stale_disabled_wrong_provider_and_invalid_usage_never_reset() {
    let fixture = account();
    let mut cases = vec![];
    let mut a = fixture.clone();
    a.status = "disabled".into();
    cases.push(a);
    let mut a = fixture.clone();
    a.auto_reset_rate_limit_enabled = false;
    cases.push(a);
    let mut a = fixture.clone();
    a.upstream_provider = ManagedAccountProvider::GrokBot;
    cases.push(a);
    let mut a = fixture.clone();
    a.upstream_snapshot_error = Some("failed".into());
    cases.push(a);
    let mut a = fixture.clone();
    a.upstream_snapshot
        .as_mut()
        .expect("valid reset test fixture")
        .reset_credits = None;
    cases.push(a);
    for value in [None, Some(f64::NAN), Some(-1.0), Some(101.0), Some(0.0)] {
        let mut a = fixture.clone();
        a.upstream_snapshot
            .as_mut()
            .expect("valid reset test fixture")
            .usage
            .as_mut()
            .expect("valid reset test fixture")
            .credit_usage_percent = value;
        cases.push(a);
    }
    let mut a = fixture.clone();
    a.upstream_snapshot
        .as_mut()
        .expect("valid reset test fixture")
        .usage
        .as_mut()
        .expect("valid reset test fixture")
        .period_end = None;
    cases.push(a);
    for a in cases {
        assert!(automatic_credit(&a, 100).is_none());
    }
}
