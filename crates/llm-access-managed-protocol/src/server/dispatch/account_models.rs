//! Exhaust each model's eligible account pool before advancing the model chain.
use std::collections::{BTreeSet, VecDeque};

use llm_access_core::store::ManagedAccountProvider;
use serde_json::json;

use crate::provider::{
    ManagedCredential, ManagedRequestContext, RequestContext, model_quota_exhausted,
};

pub(super) struct Route {
    pub credential: ManagedCredential,
    pub model: String,
    pub round: usize,
}

pub(super) struct Plan {
    requested_model: String,
    quota_decisions: Vec<serde_json::Value>,
    routes: VecDeque<Route>,
    blocked_accounts: BTreeSet<String>,
    pub last_rejection: Option<(u16, String)>,
    selected_pairs: usize,
    selected_accounts: BTreeSet<String>,
    skipped_current_model: bool,
}

impl Plan {
    pub fn new(context: &ManagedRequestContext, model: &str, rotation: usize) -> Self {
        let mut models = vec![context.antigravity_model_id(model)];
        for model in &context.request_metadata.account_model_fallbacks {
            let model = context.antigravity_model_id(model);
            if !models.contains(&model) {
                models.push(model);
            }
        }
        let pools: Vec<_> = models
            .iter()
            .map(|model| {
                context
                    .clone()
                    .with_model(model, None)
                    .model_candidates(ManagedAccountProvider::Antigravity)
            })
            .collect();
        let mut accounts = Vec::new();
        for pool in &pools {
            for account in pool {
                if !accounts.iter().any(|name| name == &account.account_name) {
                    accounts.push(account.account_name.clone());
                }
            }
        }
        if !accounts.is_empty() {
            let len = accounts.len();
            accounts.rotate_left(rotation % len);
        }
        let mut quota_decisions = Vec::new();
        let mut routes = VecDeque::new();
        // A chain layer is a model's complete eligible account pool. Never
        // advance an early account to another model ahead of funded peers.
        for (round, (model, pool)) in models.iter().zip(&pools).enumerate() {
            for account in &accounts {
                let Some(credential) = pool
                    .iter()
                    .find(|candidate| &candidate.account_name == account)
                else {
                    continue;
                };
                let quota = context.model_quota(account, model);
                if model_quota_exhausted(quota.as_ref()) {
                    quota_decisions.push(json!({"account_name":account,"model":model,"reason":"model_allowance_exhausted","quota":quota}));
                    continue;
                }
                routes.push_back(Route {
                    credential: credential.clone(),
                    model: model.clone(),
                    round,
                });
            }
        }
        Self {
            requested_model: context.antigravity_model_id(model),
            quota_decisions,
            routes,
            blocked_accounts: BTreeSet::new(),
            last_rejection: None,
            selected_pairs: 0,
            selected_accounts: BTreeSet::new(),
            skipped_current_model: false,
        }
    }

    pub fn skip_model(&mut self, model: &str, status: u16, ctx: &RequestContext) {
        let before = self.routes.len();
        self.routes.retain(|route| route.model != model);
        self.skipped_current_model = true;
        if let Some(monitor) = &ctx.monitor {
            monitor.account_route_decision(&ctx.req_id, json!({
                "reason":"non_retryable_account_error", "retry_scope":"next_model",
                "model":model, "status_code":status, "skipped_account_routes":before-self.routes.len(),
            }));
        }
    }

    pub fn select_next(&mut self, ctx: &RequestContext) -> Option<(ManagedRequestContext, String)> {
        let context = ctx.managed_context.as_ref()?;
        for decision in self.quota_decisions.drain(..) {
            if let Some(monitor) = &ctx.monitor {
                monitor.account_route_decision(&ctx.req_id, decision);
            }
        }
        while let Some(route) = self.routes.pop_front() {
            let account = &route.credential.account_name;
            if self.blocked_accounts.contains(account) {
                continue;
            }
            let next = context.for_account_model(account, &route.model);
            match next.select_initial(route.credential.clone()) {
                Ok(_) => {
                    self.selected_pairs += 1;
                    self.selected_accounts.insert(account.clone());
                    if let Some(monitor) = &ctx.monitor {
                        monitor.account_route_decision(&ctx.req_id, json!({"account_name":account,"requested_model":self.requested_model,"model":route.model,"round":route.round,"reason":if self.skipped_current_model { "non_retryable_model_fallback" } else if route.round > 0 { "account_pool_exhausted_model_fallback" } else if route.model != self.requested_model { "model_allowance_fallback" } else { "first_available_model_allowance" },"quota":context.model_quota(account, &route.model)}));
                    }
                    self.skipped_current_model = false;
                    return Some((next, route.model));
                },
                Err(error) => {
                    // Concurrency/RPM is account-wide: another model on this
                    // same account cannot make the rejected admission valid.
                    self.blocked_accounts.insert(account.clone());
                    if let Some(monitor) = &ctx.monitor {
                        monitor.account_route_decision(&ctx.req_id, json!({"account_name":account,"model":route.model,"reason":"account_admission_rejected","status_code":error.status,"error":error.message}));
                    }
                    self.last_rejection = Some((error.status, error.message));
                },
            }
        }
        if let Some(monitor) = &ctx.monitor {
            monitor.account_route_decision(&ctx.req_id, json!({
                "reason": "account_model_pool_exhausted", "selected_pairs": self.selected_pairs,
                "selected_accounts": self.selected_accounts, "admission_rejected_accounts": self.blocked_accounts,
            }));
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use async_trait::async_trait;
    use axum::{
        Json,
        response::{IntoResponse, Response},
    };
    use llm_access_core::store::ManagedAccountModelQuota;

    use super::*;
    use crate::{anthropic::schema::MessagesRequest, provider::*};

    struct Lease(Arc<AtomicUsize>);
    impl Drop for Lease {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }
    struct Pool {
        quotas: HashMap<(String, String), ManagedAccountModelQuota>,
        busy: Option<String>,
        admissions: Mutex<Vec<String>>,
        leases: Arc<AtomicUsize>,
    }
    #[async_trait]
    impl ManagedAccountPool for Pool {
        fn candidates(&self, upstream: ManagedAccountProvider) -> Vec<ManagedCredential> {
            ["a", "b"]
                .into_iter()
                .map(|name| ManagedCredential {
                    upstream,
                    account_name: name.into(),
                    selected_team_id: None,
                    access_token: "test".into(),
                    refresh_token: None,
                    api_key: None,
                    grok_bot_inference_renewal_credential: None,
                    expires_at_ms: None,
                    issuer: None,
                    client_id: None,
                    proxy: None,
                })
                .collect()
        }
        fn model_catalog(&self, _: &str) -> Option<Arc<[String]>> {
            Some(vec!["gemini".into(), "claude".into()].into())
        }
        fn model_quota(&self, account: &str, model: &str) -> Option<ManagedAccountModelQuota> {
            self.quotas.get(&(account.into(), model.into())).cloned()
        }
        fn try_acquire(
            &self,
            account: &str,
        ) -> Result<Arc<dyn ManagedRequestLease>, ManagedAccountPoolError> {
            self.admissions.lock().unwrap().push(account.into());
            assert_eq!(
                self.leases.load(Ordering::SeqCst),
                0,
                "release previous account before admission"
            );
            if self.busy.as_deref() == Some(account) {
                return Err(ManagedAccountPoolError {
                    status: 429,
                    message: "concurrency full".into(),
                    retry_after_secs: None,
                });
            }
            self.leases.fetch_add(1, Ordering::SeqCst);
            Ok(Arc::new(Lease(self.leases.clone())))
        }
        async fn refresh(
            &self,
            _: &str,
            _: &str,
        ) -> Result<Option<ManagedCredential>, ManagedAccountPoolError> {
            unreachable!()
        }
    }
    #[test]
    fn available_allowances_preserve_session_order() {
        for quotas in
            [vec![("a", "gemini", Some(0.2), None), ("b", "gemini", Some(0.8), None)], vec![(
                "b",
                "gemini",
                Some(0.8),
                None,
            )]]
        {
            let (ctx, _) = setup(&quotas, None);
            let context = ctx.managed_context.as_ref().expect("valid test fixture");
            for (rotation, expected) in [(0, ["a", "b"]), (1, ["b", "a"])] {
                let plan = Plan::new(context, "gemini", rotation);
                for (route, account) in plan.routes.iter().zip(expected) {
                    assert_eq!(route.credential.account_name, account);
                    assert_eq!(route.model, "gemini");
                    assert_eq!(route.round, 0);
                }
            }
        }
        let (ctx, _) = setup(
            &[
                ("a", "gemini", Some(0.0), None),
                ("a", "claude", Some(0.9), None),
                ("b", "gemini", Some(0.5), None),
            ],
            None,
        );
        let plan =
            Plan::new(ctx.managed_context.as_ref().expect("valid test fixture"), "gemini", 1);
        assert_eq!(plan.routes[0].credential.account_name, "b");
        assert_eq!(plan.routes[0].model, "gemini");
        assert_eq!(plan.routes[1].credential.account_name, "b");
        assert_eq!(plan.routes[1].model, "claude");
        assert_eq!(plan.routes[2].credential.account_name, "a");
        assert_eq!(plan.routes[2].model, "claude");
    }

    fn setup(
        quotas: &[(&str, &str, Option<f64>, Option<&str>)],
        busy: Option<&str>,
    ) -> (RequestContext, Arc<Pool>) {
        let pool = Arc::new(Pool {
            quotas: quotas
                .iter()
                .map(|(account, model, fraction, reset)| {
                    ((account.to_string(), model.to_string()), ManagedAccountModelQuota {
                        remaining_fraction: *fraction,
                        reset_at: reset.map(str::to_owned),
                    })
                })
                .collect(),
            busy: busy.map(str::to_owned),
            admissions: Mutex::new(Vec::new()),
            leases: Arc::new(AtomicUsize::new(0)),
        });
        let managed = ManagedRequestContext::new(
            ManagedRouteMetadata {
                key_id: "key".into(),
                key_name: "key".into(),
                account_group_id_at_event: None,
                route_strategy_at_event: "auto".into(),
                moderation_enabled: false,
            },
            ManagedRequestMetadata {
                account_model_fallbacks: vec!["claude".into()],
                ..Default::default()
            },
            pool.clone(),
            Arc::new(()),
        )
        .with_model("gemini", None);
        (
            RequestContext {
                req_id: "test".into(),
                client_request_id: None,
                stainless_helper: None,
                session_id: None,
                provider: "antigravity".into(),
                monitor: None,
                managed_context: Some(managed),
                claude_code: Default::default(),
                hold_http_until_live_open: true,
            },
            pool,
        )
    }
    fn exhaust(mut ctx: RequestContext) -> Vec<(String, String)> {
        let mut plan = Plan::new(ctx.managed_context.as_ref().unwrap(), "gemini", 0);
        let mut seen = Vec::new();
        while let Some((next, model)) = plan.select_next(&ctx) {
            seen.push((next.current_selection().unwrap().credential.account_name, model));
            ctx.managed_context = Some(next);
        }
        seen
    }
    #[test]
    fn exhausted_gemini_waits_for_other_accounts_before_the_claude_layer() {
        let (ctx, pool) =
            setup(&[("a", "gemini", Some(0.0), None), ("a", "claude", Some(1.0), None)], None);
        assert_eq!(exhaust(ctx), vec![
            ("b".into(), "gemini".into()),
            ("a".into(), "claude".into()),
            ("b".into(), "claude".into())
        ]);
        assert_eq!(pool.leases.load(Ordering::SeqCst), 0);
    }
    #[test]
    fn try_every_account_before_second_model_and_never_duplicate_pairs() {
        let (ctx, _) = setup(&[], None);
        assert_eq!(exhaust(ctx), vec![
            ("a".into(), "gemini".into()),
            ("b".into(), "gemini".into()),
            ("a".into(), "claude".into()),
            ("b".into(), "claude".into())
        ]);
    }

    #[test]
    fn equivalent_model_prefixes_do_not_repeat_account_model_attempts() {
        let (mut ctx, _) = setup(&[], None);
        ctx.managed_context
            .as_mut()
            .unwrap()
            .request_metadata
            .account_model_fallbacks =
            vec!["antigravity:models/gemini".into(), "antigravity:claude".into(), "claude".into()];
        assert_eq!(exhaust(ctx), vec![
            ("a".into(), "gemini".into()),
            ("b".into(), "gemini".into()),
            ("a".into(), "claude".into()),
            ("b".into(), "claude".into())
        ]);
    }
    #[test]
    fn busy_account_is_not_retried_using_its_other_model_quota() {
        let (ctx, pool) = setup(&[], Some("a"));
        assert_eq!(exhaust(ctx), vec![
            ("b".into(), "gemini".into()),
            ("b".into(), "claude".into())
        ]);
        assert_eq!(*pool.admissions.lock().unwrap(), vec!["a", "b", "b"]);
    }
    #[test]
    fn unknown_and_reset_quotas_remain_eligible_but_all_empty_account_is_skipped() {
        let (ctx, _) = setup(
            &[
                ("a", "gemini", Some(0.0), Some("2999-01-01T00:00:00Z")),
                ("a", "claude", Some(0.0), None),
                ("b", "gemini", Some(0.0), Some("2000-01-01T00:00:00Z")),
                ("b", "claude", None, None),
            ],
            None,
        );
        assert_eq!(exhaust(ctx), vec![
            ("b".into(), "gemini".into()),
            ("b".into(), "claude".into())
        ]);
    }

    struct ModelProbe(Arc<Mutex<Vec<String>>>);
    #[async_trait]
    impl Provider for ModelProbe {
        fn name(&self) -> &'static str {
            "antigravity"
        }
        fn supported_models(&self) -> Vec<String> {
            vec!["gemini".into(), "claude".into()]
        }
        async fn handle_messages(&self, body: MessagesRequest, ctx: RequestContext) -> Response {
            let model = body.model.unwrap();
            let managed = ctx.managed_context.unwrap();
            let selected = managed.current_selection().unwrap();
            let candidates = managed.candidates(ManagedAccountProvider::Antigravity);
            assert_eq!(candidates.len(), 1, "provider must stay on the planned account");
            assert_eq!(candidates[0].account_name, selected.credential.account_name);
            self.0.lock().unwrap().push(model.clone());
            Json(json!({"id":"test","type":"message","role":"assistant","model":model,"content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":1}})).into_response()
        }
        async fn handle_count_tokens(&self, _: MessagesRequest, _: RequestContext) -> Response {
            unreachable!()
        }
    }
    #[tokio::test]
    async fn both_wire_protocols_convert_using_the_funded_model_and_release_its_lease() {
        for responses in [false, true] {
            let (ctx, pool) =
                setup(&[("a", "gemini", Some(0.0), None), ("b", "gemini", Some(0.0), None)], None);
            let calls = Arc::new(Mutex::new(Vec::new()));
            let request = if responses {
                super::super::ProviderRequest::Responses {
                    body: json!({"model":"gemini","input":"test","stream":false}),
                    headers: Default::default(),
                }
            } else {
                super::super::ProviderRequest::Messages(
                    serde_json::from_value(
                        json!({"model":"gemini","messages":[{"role":"user","content":"test"}]}),
                    )
                    .unwrap(),
                )
            };
            let response = super::super::dispatch(
                Arc::new(ModelProbe(calls.clone())),
                vec![],
                "gemini".into(),
                ctx,
                request,
            )
            .await;
            assert_eq!(response.status(), 200);
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["model"], "claude");
            assert_eq!(*calls.lock().unwrap(), vec!["claude"]);
            assert_eq!(pool.leases.load(Ordering::SeqCst), 0);
        }
    }

    struct BalanceProbe(Arc<Mutex<Vec<(String, String)>>>, u16);
    #[async_trait]
    impl Provider for BalanceProbe {
        fn name(&self) -> &'static str {
            "antigravity"
        }
        fn supported_models(&self) -> Vec<String> {
            vec!["gemini".into(), "claude".into()]
        }
        fn account_retryable_error(&self, status: u16, message: &str) -> bool {
            crate::error_policy::account_retryable_status(status)
                || (status == 403 && message == "fixture account verification required")
        }
        async fn handle_messages(&self, body: MessagesRequest, ctx: RequestContext) -> Response {
            let model = body.model.unwrap();
            let account = ctx
                .managed_context
                .unwrap()
                .current_selection()
                .unwrap()
                .credential
                .account_name;
            self.0
                .lock()
                .unwrap()
                .push((account.clone(), model.clone()));
            let success = if self.1 == 403 {
                account == "b"
            } else {
                model == "claude" && (account == "b" || self.1 == 400)
            };
            let message = if self.1 == 403 {
                "fixture account verification required"
            } else {
                "fixture upstream rejection"
            };
            let error_kind = match self.1 {
                400 => "invalid_request_error",
                403 => "permission_error",
                429 => "rate_limit_error",
                503 => "overloaded_error",
                _ => "api_error",
            };
            if !body.stream {
                if !success {
                    return crate::anthropic::json_error(
                        http::StatusCode::from_u16(self.1).unwrap(),
                        error_kind,
                        message,
                    );
                }
                return Json(json!({"id":"success","type":"message","role":"assistant","model":model,"content":[{"type":"text","text":"BALANCE_OK"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":1}})).into_response();
            }
            let events = if success {
                vec![
                    json!({"type":"message_start","message":{"id":"success","type":"message","role":"assistant","model":model,"content":[],"usage":{"input_tokens":5,"output_tokens":0}}}),
                    json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
                    json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"BALANCE_OK"}}),
                    json!({"type":"content_block_stop","index":0}),
                    json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}),
                    json!({"type":"message_stop"}),
                ]
            } else {
                vec![
                    json!({"type":"message_start","message":{"id":"discarded-account","type":"message","role":"assistant","model":model,"content":[],"usage":{"input_tokens":0,"output_tokens":0}}}),
                    json!({"type":"error","error":{"type":error_kind,"message":message}}),
                ]
            };
            Response::builder()
                .header("content-type", "text/event-stream")
                .body(axum::body::Body::from(
                    events
                        .iter()
                        .map(|event| {
                            format!("event: {}\ndata: {event}\n\n", event["type"].as_str().unwrap())
                        })
                        .collect::<String>(),
                ))
                .unwrap()
        }
        async fn handle_count_tokens(&self, _: MessagesRequest, _: RequestContext) -> Response {
            unreachable!()
        }
    }
    #[tokio::test]
    async fn http_and_sse_failures_exhaust_model_pool_before_model_fallback() {
        for responses in [false, true] {
            for streaming in [false, true] {
                let (ctx, pool) = setup(&[("a", "gemini", Some(0.0), None)], None);
                let calls = Arc::new(Mutex::new(Vec::new()));
                let request = if responses {
                    super::super::ProviderRequest::Responses {
                        body: json!({"model":"gemini","input":"test","stream":streaming}),
                        headers: Default::default(),
                    }
                } else {
                    super::super::ProviderRequest::Messages(serde_json::from_value(json!({"model":"gemini","stream":streaming,"messages":[{"role":"user","content":"test"}]})).unwrap())
                };
                let response = super::super::dispatch(
                    Arc::new(BalanceProbe(calls.clone(), 429)),
                    vec![],
                    "gemini".into(),
                    ctx,
                    request,
                )
                .await;
                assert_eq!(response.status(), 200);
                let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                let text = String::from_utf8_lossy(&bytes);
                assert!(text.contains("BALANCE_OK"), "{text}");
                assert!(!text.contains("discarded-account"), "{text}");
                let calls = calls.lock().unwrap();
                assert_eq!(calls[0], ("b".into(), "gemini".into()));
                assert_eq!(calls.last().unwrap(), &("b".into(), "claude".into()));
                assert!(calls[1..].iter().all(|(_, model)| model == "claude"));
                assert!((2..=3).contains(&calls.len()));
                assert_eq!(pool.leases.load(Ordering::SeqCst), 0);
            }
        }
    }

    #[tokio::test]
    async fn request_errors_skip_the_current_model_pool_for_http_and_sse() {
        for responses in [false, true] {
            for streaming in [false, true] {
                for status in [400, 429, 502, 503] {
                    let (ctx, pool) = setup(&[], None);
                    let calls = Arc::new(Mutex::new(Vec::new()));
                    let request = if responses {
                        super::super::ProviderRequest::Responses {
                            body: json!({"model":"gemini","input":"test","stream":streaming}),
                            headers: Default::default(),
                        }
                    } else {
                        super::super::ProviderRequest::Messages(serde_json::from_value(json!({"model":"gemini","stream":streaming,"messages":[{"role":"user","content":"test"}]})).unwrap())
                    };
                    let response = super::super::dispatch(
                        Arc::new(BalanceProbe(calls.clone(), status)),
                        vec![],
                        "gemini".into(),
                        ctx,
                        request,
                    )
                    .await;
                    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                        .await
                        .unwrap();
                    let calls = calls.lock().unwrap();
                    assert_eq!(
                        calls.iter().filter(|(_, model)| model == "gemini").count(),
                        if status == 400 { 1 } else { 2 }
                    );
                    let claude_attempts =
                        calls.iter().filter(|(_, model)| model == "claude").count();
                    if status == 400 {
                        assert_eq!(claude_attempts, 1);
                    } else {
                        assert!((1..=2).contains(&claude_attempts));
                    }
                    assert!(String::from_utf8_lossy(&body).contains("BALANCE_OK"));
                    assert_eq!(pool.leases.load(Ordering::SeqCst), 0);
                }
            }
        }
    }

    #[tokio::test]
    async fn provider_account_permission_errors_keep_the_requested_model_for_http_and_sse() {
        for responses in [false, true] {
            for streaming in [false, true] {
                let (ctx, pool) = setup(&[], None);
                let calls = Arc::new(Mutex::new(Vec::new()));
                let request = if responses {
                    super::super::ProviderRequest::Responses {
                        body: json!({"model":"gemini", "input":"test", "stream":streaming}),
                        headers: Default::default(),
                    }
                } else {
                    super::super::ProviderRequest::Messages(
                        serde_json::from_value(json!({
                            "model":"gemini", "stream":streaming,
                            "messages":[{"role":"user", "content":"test"}]
                        }))
                        .unwrap(),
                    )
                };
                let response = super::super::dispatch(
                    Arc::new(BalanceProbe(calls.clone(), 403)),
                    vec![],
                    "gemini".into(),
                    ctx,
                    request,
                )
                .await;
                assert_eq!(response.status(), 200);
                let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                let text = String::from_utf8_lossy(&body);
                assert!(text.contains("BALANCE_OK"), "{text}");
                assert!(!text.contains("discarded-account"), "{text}");
                let calls = calls.lock().unwrap();
                assert!(calls.iter().all(|(_, model)| model == "gemini"), "{calls:?}");
                assert_eq!(calls.last().unwrap().0, "b");
                assert!((1..=2).contains(&calls.len()));
                assert_eq!(pool.leases.load(Ordering::SeqCst), 0);
            }
        }
    }
}
