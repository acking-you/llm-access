//! Account-first routing across separately funded models of one channel.
use std::collections::{BTreeSet, VecDeque};

use llm_access_core::store::ManagedAccountProvider;
use serde_json::json;

use crate::provider::{ManagedCredential, ManagedRequestContext, RequestContext};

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
                    .candidates(ManagedAccountProvider::Antigravity)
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
        let now = time::OffsetDateTime::now_utc();
        let mut quota_decisions = Vec::new();
        let choices: Vec<Vec<_>> = accounts
            .iter()
            .map(|account| {
                models
                    .iter()
                    .zip(&pools)
                    .filter_map(|(model, pool)| {
                        let credential = pool
                            .iter()
                            .find(|candidate| &candidate.account_name == account)?;
                        let quota = context.model_quota(account, model);
                        let exhausted = quota.as_ref().is_some_and(|quota| {
                            quota.remaining_fraction == Some(0.0)
                                && !quota
                                    .reset_at
                                    .as_deref()
                                    .and_then(|reset| {
                                        time::OffsetDateTime::parse(
                                            reset,
                                            &time::format_description::well_known::Rfc3339,
                                        )
                                        .ok()
                                    })
                                    .is_some_and(|reset| reset <= now)
                        });
                        if exhausted { quota_decisions.push(json!({"account_name":account,"model":model,"reason":"model_allowance_exhausted","quota":quota})); }
                        (!exhausted).then(|| (credential.clone(), model.clone()))
                    })
                    .collect()
            })
            .collect();
        let mut routes = VecDeque::new();
        // A Gemini-empty account starts with its Claude allowance. Exhaust
        // every account's first funded choice before any second choice.
        for round in 0..models.len() {
            let mut round_choices: Vec<_> = choices
                .iter()
                .filter_map(|choice| choice.get(round))
                .collect();
            round_choices.sort_by_cached_key(|(account, model)| {
                std::cmp::Reverse(context.allowance_rank(&account.account_name, model))
            });
            for (credential, model) in round_choices {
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
                    if let Some(monitor) = &ctx.monitor {
                        monitor.account_route_decision(&ctx.req_id, json!({"account_name":account,"requested_model":self.requested_model,"model":route.model,"round":route.round,"reason":if route.round > 0 { "account_pool_exhausted_model_fallback" } else if route.model != self.requested_model { "model_allowance_fallback" } else { "first_available_model_allowance" },"quota":context.model_quota(account, &route.model)}));
                    }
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
    fn descending_available_allowance_wins_before_unknown_accounts() {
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
            let plan = Plan::new(context, "gemini", 0);
            assert_eq!(plan.routes[0].credential.account_name, "b");
            assert_eq!(plan.routes[0].model, "gemini");
            assert_eq!(plan.routes[1].credential.account_name, "a");
            assert_eq!(plan.routes[1].round, 0);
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
        assert_eq!(plan.routes[0].credential.account_name, "a");
        assert_eq!(plan.routes[0].model, "claude");
        assert_eq!(plan.routes[1].model, "gemini");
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
    fn exhausted_gemini_selects_same_account_claude_before_another_accounts_gemini() {
        let (ctx, pool) =
            setup(&[("a", "gemini", Some(0.0), None), ("a", "claude", Some(1.0), None)], None);
        assert_eq!(exhaust(ctx), vec![
            ("a".into(), "claude".into()),
            ("b".into(), "gemini".into()),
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
                None,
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

    struct BalanceProbe(Arc<Mutex<Vec<(String, String)>>>);
    #[async_trait]
    impl Provider for BalanceProbe {
        fn name(&self) -> &'static str {
            "antigravity"
        }
        fn supported_models(&self) -> Vec<String> {
            vec!["gemini".into(), "claude".into()]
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
            let success = account == "b" && model == "claude";
            if !body.stream {
                if !success {
                    return crate::anthropic::json_error(
                        http::StatusCode::TOO_MANY_REQUESTS,
                        "rate_limit_error",
                        "account upstream exhausted",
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
                    json!({"type":"error","error":{"type":"rate_limit_error","message":"account upstream exhausted"}}),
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
    async fn http_and_sse_failures_exhaust_first_account_choices_before_model_fallback() {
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
                    Arc::new(BalanceProbe(calls.clone())),
                    None,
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
                assert_eq!(calls.len(), 3);
                assert!(calls[..2].contains(&("a".into(), "claude".into())));
                assert!(calls[..2].contains(&("b".into(), "gemini".into())));
                assert_eq!(calls[2], ("b".into(), "claude".into()));
                assert_eq!(pool.leases.load(Ordering::SeqCst), 0);
            }
        }
    }
}
