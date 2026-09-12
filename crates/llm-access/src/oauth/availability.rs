//! Project existing llm-access observations; listing never probes an upstream.

use llm_access_core::store::{OAuthProvider, OAuthSession, is_terminal_codex_auth_error};
use serde_json::{Value, json};

pub(super) fn view(session: &OAuthSession, account: Option<&Value>, now: i64) -> Value {
    let (state, reason) = classify(session, account, now);
    let current_error = current_check_error(session, account);
    let updated_at_ms = if session.status == "signed_out" || current_error.is_some() {
        Some(session.updated_at_ms)
    } else if let Some(account) = account {
        ["updated_at_ms", "last_refresh", "last_usage_checked_at", "upstream_snapshot_at_ms"]
            .into_iter()
            .filter_map(|field| account[field].as_i64())
            .max()
    } else {
        session.checked_at_ms
    };
    json!({
        "state": state, "reason": reason, "updated_at_ms": updated_at_ms,
        "source": if session.binding.is_some() && current_error.is_none() { "llm_access_account" } else { "llm_access_oauth" },
    })
}

fn classify(
    session: &OAuthSession,
    account: Option<&Value>,
    now: i64,
) -> (&'static str, &'static str) {
    if session.status == "signed_out" {
        return ("unavailable", "signed_out");
    }
    if session.metadata["has_access_token"] != true {
        return ("unavailable", "credentials_missing");
    }
    if let Some(account) = account {
        if session.provider == OAuthProvider::Codex
            && account["auth_refresh_error_message"]
                .as_str()
                .is_some_and(is_terminal_codex_auth_error)
        {
            return ("unavailable", "credentials_rejected");
        }
        match account["status"].as_str() {
            Some("disabled") => return ("disabled", "account_disabled"),
            Some("unavailable") => return ("unavailable", "account_unavailable"),
            Some("active") => {},
            _ => return ("unknown", "account_state_unknown"),
        }
        if let Some(error) = current_check_error(session, Some(account)) {
            return check_error_state(error);
        }
        // A transport/snapshot failure is not proof of a revoked credential.
        // Keep the distinction, and do not relay raw upstream errors containing
        // possible credential material to the browser.
        if ["auth_refresh_error_message", "last_error"]
            .into_iter()
            .any(|field| nonempty_error(account, field))
        {
            return ("unknown", "account_refresh_error");
        }
        if ["usage_error_message", "upstream_snapshot_error"]
            .into_iter()
            .any(|field| nonempty_error(account, field))
        {
            return ("unknown", "account_check_error");
        }
    } else if session.binding.is_some() {
        return ("unknown", "account_missing");
    } else if let Some(error) = session.last_error.as_deref() {
        return check_error_state(error);
    }
    if session.metadata["expires_at_ms"]
        .as_i64()
        .is_some_and(|expiry| expiry <= now)
    {
        let refresh_enabled =
            account.is_none_or(|account| account["auto_refresh_enabled"] != false);
        return if session.metadata["has_refresh_token"] == true && refresh_enabled {
            ("unknown", "refresh_pending")
        } else {
            ("unavailable", "credentials_expired")
        };
    }
    if account.is_some() {
        // Account state is the gateway's current eligibility decision. A quota
        // value alone does not redefine it: model buckets and overage differ.
        if session.provider == OAuthProvider::GrokBot
            && session.metadata["has_inference_renewal_credential"] != true
        {
            ("unknown", "inference_credentials_missing")
        } else {
            ("available", "account_active")
        }
    } else if session.checked_at_ms.is_some() {
        if session.provider == OAuthProvider::GrokBot
            && session.metadata["has_inference_renewal_credential"] != true
        {
            ("unknown", "inference_credentials_missing")
        } else {
            ("available", "oauth_check_succeeded")
        }
    } else {
        ("unknown", "not_checked")
    }
}

fn current_check_error<'a>(session: &'a OAuthSession, account: Option<&Value>) -> Option<&'a str> {
    // Policy edits are not health observations. Only a subsequent gateway
    // refresh/check can supersede a provider failure from this OAuth check.
    let account_checked_at = account.and_then(|account| {
        ["last_refresh", "last_usage_checked_at", "upstream_snapshot_at_ms"]
            .into_iter()
            .filter_map(|field| account[field].as_i64())
            .max()
    });
    session
        .last_error
        .as_deref()
        .filter(|_| account_checked_at.is_none_or(|stamp| session.updated_at_ms >= stamp))
}

fn check_error_state(error: &str) -> (&'static str, &'static str) {
    match error {
        "authentication_rejected" => ("unavailable", "credentials_rejected"),
        "quota_limited" => ("unknown", "oauth_quota_limited"),
        "transport_error" => ("unknown", "oauth_transport_error"),
        _ => ("unknown", "oauth_check_error"),
    }
}

fn nonempty_error(account: &Value, field: &str) -> bool {
    account[field]
        .as_str()
        .is_some_and(|error| !error.trim().is_empty())
}

#[cfg(test)]
mod tests {
    use llm_access_core::store::OAuthBinding;

    use super::*;

    fn session() -> OAuthSession {
        OAuthSession {
            id: "test-oauth".into(),
            provider: OAuthProvider::Codex,
            binding: Some(OAuthBinding {
                provider: OAuthProvider::Codex,
                account_name: "account".into(),
            }),
            last_account_name: None,
            status: "active".into(),
            metadata: json!({"has_access_token":true,"has_refresh_token":true,"expires_at_ms":1000}),
            checked_at_ms: None,
            last_error: None,
            revocation: None,
            created_at_ms: 1,
            updated_at_ms: 1,
        }
    }

    #[test]
    fn bot_oauth_success_does_not_claim_inference_is_configured() {
        let mut session = session();
        session.provider = OAuthProvider::GrokBot;
        let account = json!({"status":"active"});
        assert_eq!(view(&session, Some(&account), 20)["reason"], "inference_credentials_missing");
        session.metadata["has_inference_renewal_credential"] = json!(true);
        assert_eq!(view(&session, Some(&account), 20)["reason"], "account_active");
    }

    #[test]
    fn projects_account_updates_without_conflating_login_and_health() {
        let mut session = session();
        for provider in [OAuthProvider::Codex, OAuthProvider::Cursor, OAuthProvider::Grok] {
            session.provider = provider;
            for (account, state, reason) in [
                (json!({"status":"active"}), "available", "account_active"),
                (json!({"status":"disabled"}), "disabled", "account_disabled"),
                (json!({"status":"unavailable"}), "unavailable", "account_unavailable"),
                (
                    json!({"status":"active","last_error":"transport secret-refresh"}),
                    "unknown",
                    "account_refresh_error",
                ),
                (
                    json!({"status":"active","upstream_snapshot_error":"timeout secret-refresh"}),
                    "unknown",
                    "account_check_error",
                ),
                (json!({"status":"future-state"}), "unknown", "account_state_unknown"),
            ] {
                let result = view(&session, Some(&account), 20);
                assert_eq!(result["state"], state);
                assert_eq!(result["reason"], reason);
                assert!(!result.to_string().contains("secret-refresh"));
            }
        }
        session.provider = OAuthProvider::Codex;
        let rejected = json!({"status":"disabled","auth_refresh_error_message":"refresh_token_invalidated secret-refresh","last_refresh":30});
        let result = view(&session, Some(&rejected), 40);
        assert_eq!(result["state"], "unavailable");
        assert_eq!(result["reason"], "credentials_rejected");
        assert_eq!(result["updated_at_ms"], 30);
        // A successful gateway update supersedes a manager's older failed read.
        session.last_error = Some("old allowance failure".into());
        assert_eq!(
            view(&session, Some(&json!({"status":"active","last_usage_checked_at":50})), 60)
                ["state"],
            "available"
        );
    }

    #[test]
    fn unbound_login_needs_an_observation_and_expiry_does_not_imply_logout() {
        let mut session = session();
        assert_eq!(view(&session, None, 20)["reason"], "account_missing");
        session.binding = None;
        assert_eq!(view(&session, None, 20)["state"], "unknown");
        session.checked_at_ms = Some(25);
        assert_eq!(view(&session, None, 30)["state"], "available");
        session.last_error = Some("network error".into());
        assert_eq!(view(&session, None, 30)["state"], "unknown");
        session.last_error = None;
        assert_eq!(view(&session, None, 1001)["reason"], "refresh_pending");
        session.metadata["has_refresh_token"] = json!(false);
        assert_eq!(view(&session, None, 1001)["state"], "unavailable");
        session.status = "signed_out".into();
        assert_eq!(view(&session, None, 30)["reason"], "signed_out");
    }

    #[test]
    fn latest_oauth_failure_applies_to_bound_health_until_a_new_gateway_check() {
        for provider in [OAuthProvider::Codex, OAuthProvider::Cursor, OAuthProvider::Grok] {
            let mut session = session();
            session.provider = provider;
            session.updated_at_ms = 50;
            let account =
                json!({"status":"active", "last_usage_checked_at":40, "updated_at_ms":60});
            for (error, expected) in [
                ("authentication_rejected", "unavailable"),
                ("quota_limited", "unknown"),
                ("transport_error", "unknown"),
                ("provider_check_failed", "unknown"),
            ] {
                session.last_error = Some(error.into());
                let result = view(&session, Some(&account), 70);
                assert_eq!(result["state"], expected);
                assert_eq!(result["updated_at_ms"], 50);
                assert_eq!(result["source"], "llm_access_oauth");
            }
            session.last_error = Some("authentication_rejected".into());
            let recovered = json!({"status":"active", "upstream_snapshot_at_ms":80});
            assert_eq!(view(&session, Some(&recovered), 90)["state"], "available");
            session.binding = None;
            assert_eq!(view(&session, None, 2000)["state"], "unavailable");
        }
    }
}
