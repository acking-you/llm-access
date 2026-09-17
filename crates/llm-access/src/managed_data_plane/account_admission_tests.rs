use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use llm_access_core::store::ManagedAccountProvider;
use llm_access_managed_protocol::provider::*;

struct BusyPool {
    attempts: Mutex<Vec<String>>,
}
#[async_trait]
impl ManagedAccountPool for BusyPool {
    fn model_catalog(&self, _: &str) -> Option<Arc<[String]>> {
        None
    }
    fn candidates(&self, upstream: ManagedAccountProvider) -> Vec<ManagedCredential> {
        (0..5)
            .map(|i| ManagedCredential {
                upstream,
                account_name: format!("account-{i}"),
                access_token: "expired".into(),
                refresh_token: None,
                api_key: None,
                grok_bot_inference_renewal_credential: None,
                expires_at_ms: Some(0),
                issuer: None,
                client_id: None,
                proxy: None,
                selected_team_id: None,
            })
            .collect()
    }
    fn try_acquire(
        &self,
        name: &str,
    ) -> Result<Arc<dyn ManagedRequestLease>, ManagedAccountPoolError> {
        let mut attempts = self.attempts.lock().expect("test fixture");
        assert!(!attempts.iter().any(|attempt| attempt == name), "do not revisit a busy account");
        attempts.push(name.into());
        if attempts.len() < 5 {
            Err(ManagedAccountPoolError {
                status: 429,
                message: "account concurrency full".into(),
                retry_after_secs: Some(1),
            })
        } else {
            Ok(Arc::new(()))
        }
    }
    async fn refresh(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Option<ManagedCredential>, ManagedAccountPoolError> {
        // Prove the fifth account was admitted without making a real API call.
        Ok(None)
    }
}

#[tokio::test]
async fn busy_accounts_do_not_hide_the_next_available_account_in_either_channel() {
    let providers: Vec<(Box<dyn Provider>, &str)> = vec![
        (Box::new(llm_access_cursor_protocol::providers::grok::GrokProvider::new()), "grok-4.6"),
        (
            Box::new(llm_access_antigravity_protocol::AntigravityProvider::new()),
            "gemini-3.8-flash-tiered",
        ),
    ];
    for (provider, model) in providers {
        let pool = Arc::new(BusyPool {
            attempts: Mutex::new(Vec::new()),
        });
        let managed = ManagedRequestContext::new(
            ManagedRouteMetadata {
                key_id: "test".into(),
                key_name: "test".into(),
                account_group_id_at_event: None,
                route_strategy_at_event: "auto".into(),
                moderation_enabled: false,
            },
            ManagedRequestMetadata::default(),
            pool.clone(),
            Arc::new(()),
        );
        let context = RequestContext {
            req_id: "test".into(),
            client_request_id: None,
            stainless_helper: None,
            session_id: None,
            provider: provider.name().into(),
            monitor: None,
            managed_context: Some(managed.clone()),
            claude_code: Default::default(),
            hold_http_until_live_open: true,
        };
        let body = serde_json::from_value(serde_json::json!({"model":model,"max_tokens":1,"messages":[{"role":"user","content":"test"}]})).expect("test fixture");
        let response = provider.handle_messages(body, context).await;
        assert_eq!(
            pool.attempts.lock().expect("test fixture").len(),
            5,
            "{} stopped at a busy account",
            provider.name()
        );
        assert!(managed.current_selection().is_some(), "fifth account should be admitted");
        assert_eq!(
            response.status(),
            axum::http::StatusCode::UNAUTHORIZED,
            "expired test credential"
        );
    }
}
