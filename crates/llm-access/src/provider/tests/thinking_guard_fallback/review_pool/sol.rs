//! End-to-end terminal segment tests use local catalogs and native Kiro
//! peers. The private review key and the original inference key are distinct.
use super::*;

#[derive(Debug, Clone, Copy)]
enum Entry {
    Grok,
    KiroOnly,
    Legacy,
}

async fn business(peers: &Peers, entry: Entry, hit: bool) -> Setup {
    let mut setup = peers.configure_with_rpm(12).await;
    setup
        .store
        .kiro_thinking_guard_enabled
        .store(false, Ordering::SeqCst);
    {
        let mut policy = setup.store.fallback.lock().expect("business policy");
        policy.review_pool = None;
        policy.sol_pool_fallback = true;
        policy.targets.clear();
        let node = match entry {
            Entry::KiroOnly => {
                json!({"id":"native","provider_type":"kiro","models":[{"model":"*"}]})
            },
            Entry::Grok | Entry::Legacy => {
                json!({"id":"grok","provider_type":"cursor","models":[{"model":"*","upstream_model":"grok-4.7"}]})
            },
        };
        if matches!(entry, Entry::Legacy) {
            policy.targets =
                serde_json::from_value(json!([{"provider_type":"cursor","model":"grok-4.7"}]))
                    .expect("legacy");
            policy.enabled = false;
        } else {
            policy.graph = Some(
                serde_json::from_value(json!({
                    "entry":"first","start_from_graph":true,
                    "stages":[{"id":"first","name":"First","nodes":[node]}]
                }))
                .expect("graph"),
            );
        }
        policy.clone().normalize().expect("valid fallback");
    }
    setup
        .store
        .moderation_categories
        .lock()
        .expect("categories")
        .push(ModerationCategory {
            code: "test".into(),
            label: "test".into(),
            description: "fixture".into(),
            severity: "high".into(),
            created_at_ms: 1,
        });
    setup
        .store
        .moderation_snapshot
        .lock()
        .expect("rules")
        .keywords
        .push(ModerationKeyword {
            id: 1,
            keyword: if hit { "system prompt" } else { "unmatched term" }.into(),
            categories: vec!["test".into()],
            note: None,
            source: "txt".into(),
            created_at_ms: 1,
        });
    let gate = crate::moderation::ModerationGate::new(setup.store.clone());
    gate.reload().await.expect("snapshot");
    setup.state.set_moderation_gate(gate);
    overview(&setup.state, Some(0))
        .await
        .expect("warm daily inventory");
    setup
}

async fn execute(setup: &Setup, stream: bool) -> (StatusCode, String) {
    tokio::time::timeout(Duration::from_secs(8), async {
        let response = invoke_with_stream(setup, stream).await;
        let status = response.status();
        let body = to_bytes(response.into_body(), 128 * 1024)
            .await
            .expect("body");
        (status, String::from_utf8(body.to_vec()).expect("utf8"))
    })
    .await
    .expect("finite chain")
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn sol_pool_is_terminal_preserves_admission_and_links_original_usage() {
    let _lock = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (entry, stream, responses, hit) in [
        (Entry::Grok, false, false, false),
        (Entry::Grok, true, true, false),
        (Entry::KiroOnly, false, true, false),
        (Entry::KiroOnly, true, false, true),
        (Entry::Legacy, false, false, true),
        (Entry::Legacy, true, true, false),
    ] {
        let peers = Peers::start(responses, false, Verdict::RateLimit).await;
        let setup = business(&peers, entry, hit).await;
        let (status, body) = execute(&setup, stream).await;
        let calls = peers.calls.lock().expect("calls").clone();
        let context = format!(
            "{entry:?} responses={responses} hit={hit} stream={stream} {status} {calls:?} {body}"
        );
        assert!(status.is_success() && body.contains("Sol fixture answer"), "{context}");
        assert!(body.contains("claude-opus-4-8"), "{context}");
        let mut expected = vec![];
        if hit {
            expected.push("gpt-5.6-sol");
        }
        if !matches!(entry, Entry::KiroOnly) {
            expected.push("grok-4.7");
        }
        expected.push("gpt-5.6-sol");
        assert_eq!(calls, expected, "{context}");
        let owner = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let root = setup
                    .store
                    .usage_events
                    .lock()
                    .expect("events")
                    .iter()
                    .find(|e| {
                        e.key_id == "key-kiro-usage"
                            && e.routing_diagnostics_json
                                .as_ref()
                                .is_some_and(|s| s.contains("\"record_kind\":\"request\""))
                    })
                    .cloned();
                if let Some(root) = root {
                    break root;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("root usage");
        let attempts = request_attempts(&owner);
        assert_eq!(owner.model.as_deref(), Some("claude-opus-4-8"));
        assert_eq!(
            attempts.len(),
            if matches!(entry, Entry::Legacy) { 3 } else { 2 },
            "{attempts:?}"
        );
        let last = attempts.last().expect("terminal");
        let info = &last["routing_diagnostics_json"];
        assert_eq!(info["sol_pool_fallback"]["pool"]["ready"], 1, "{last}");
        assert_eq!(info["sol_pool_fallback"]["terminal"], true);
        assert_eq!(info["sol_pool_fallback"]["sent"], true);
        assert_eq!(owner.mapped_model.as_deref(), Some("gpt-5.6-sol"));
        assert_eq!(last["mapped_model"], "gpt-5.6-sol");
        assert_eq!(last["account_name"], "kiro-a");
        if !matches!(entry, Entry::KiroOnly) {
            assert_eq!(info["sol_pool_fallback"]["previous_status"], 429, "{last}");
        }
        if hit {
            assert_eq!(info["content_review"]["reused_for_attempt"], true, "{last}");
            assert_eq!(
                setup
                    .store
                    .usage_events
                    .lock()
                    .expect("events")
                    .iter()
                    .filter(|e| e.key_id == "review-key")
                    .count(),
                1
            );
        }
        assert_eq!(
            info["protocol_attempts"][0]["protocol"],
            if responses { "kiro_responses" } else { "kiro_generate" },
            "{last}"
        );
        assert_eq!(info["protocol_attempts"][0]["model"], "gpt-5.6-sol");
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn sol_pool_never_bypasses_output_review_account_permissions_or_limits() {
    let _lock = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (verdict, claude, busy) in [
        (Verdict::RateLimit, true, false),
        (Verdict::RateLimit, false, true),
        (Verdict::Partial, false, false),
        (Verdict::Policy, false, false),
        (Verdict::Deny, false, false),
        (Verdict::Allow, false, false),
    ] {
        let peers = Peers::start(true, claude, verdict).await;
        let setup = business(&peers, Entry::Grok, matches!(verdict, Verdict::Deny)).await;
        let _slots = if busy {
            let acquire = || {
                setup
                    .state
                    .kiro_request_scheduler
                    .try_acquire("kiro-a", 2, 0, std::time::Instant::now())
                    .expect("slot")
            };
            Some((acquire(), acquire()))
        } else {
            None
        };
        let (status, body) = execute(&setup, matches!(verdict, Verdict::Partial)).await;
        let calls = peers.calls.lock().expect("calls").clone();
        let context = format!("{verdict:?} {status} {calls:?} {body}");
        assert!(!body.contains("Sol fixture answer"), "{context}");
        if matches!(verdict, Verdict::Partial) {
            assert!(body.contains("already visible"), "{context}");
        }
        if matches!(verdict, Verdict::Deny) {
            assert_eq!(calls, ["gpt-5.6-sol"], "{context}");
            assert!(status.is_client_error(), "{context}");
        } else {
            assert_eq!(calls, ["grok-4.7"], "{context}");
        }
    }
}
