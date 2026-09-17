//! Antigravity-only model routing.
use std::sync::Arc;

use llm_access_core::store::ManagedAccountProvider;
use llm_access_managed_protocol::{
    provider::Provider,
    registry::{ProviderRegistry, normalize_incoming_model},
};
/// Registry containing only the Cloud Code provider.
pub struct Registry {
    provider: Arc<dyn Provider>,
}

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}
impl Registry {
    pub fn new() -> Self {
        Self {
            provider: Arc::new(crate::AntigravityProvider::new()),
        }
    }
}
impl ProviderRegistry for Registry {
    fn default_model(&self) -> Option<&'static str> {
        Some(crate::provider::DEFAULT_MODEL)
    }
    fn provider(&self, name: &str) -> Option<Arc<dyn Provider>> {
        (name == "antigravity").then(|| self.provider.clone())
    }
    fn all_supported_models(&self) -> Vec<(String, String)> {
        self.provider
            .supported_models()
            .into_iter()
            .map(|id| (id, "antigravity".into()))
            .collect()
    }
    fn provider_for_model(&self, model: &str) -> Option<Arc<dyn Provider>> {
        let model = crate::provider::normalize_model(&normalize_incoming_model(model));
        model.starts_with("gemini-").then(|| self.provider.clone())
    }
    fn provider_for_request(
        &self,
        model: &str,
        managed: Option<&llm_access_managed_protocol::provider::ManagedRequestContext>,
        _session: &str,
    ) -> Option<Arc<dyn Provider>> {
        self.provider_for_model(model).or_else(|| {
            managed
                .filter(|ctx| {
                    ctx.has_advertised_model(ManagedAccountProvider::Antigravity)
                        || ctx
                            .request_metadata
                            .account_model_fallbacks
                            .iter()
                            .any(|model| {
                                (*ctx)
                                    .clone()
                                    .with_model(model, None)
                                    .has_advertised_model(ManagedAccountProvider::Antigravity)
                            })
                })
                .map(|_| self.provider.clone())
        })
    }
    fn wire_model(&self, _provider: &str, model: &str) -> String {
        crate::provider::normalize_model(model)
    }
    fn catalog_model_id(
        &self,
        upstream: ManagedAccountProvider,
        model: &str,
        _effort: Option<&str>,
    ) -> Option<String> {
        (upstream == ManagedAccountProvider::Antigravity)
            .then(|| self.wire_model("antigravity", &normalize_incoming_model(model)))
    }
    fn catalog_model(&self, id: &str, provider: &str) -> serde_json::Value {
        serde_json::json!({"id":id,"model":id,"object":"model","created":0,"owned_by":provider,"api_backend":"responses","supports_tool_use":true,"supports_backend_search":true,"is_default":id == crate::provider::DEFAULT_MODEL})
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use axum::{
        Json,
        response::{IntoResponse, Response},
    };
    use llm_access_managed_protocol::{
        anthropic::schema::MessagesRequest, provider::RequestContext,
    };
    use serde_json::{Value, json};

    use super::*;
    use crate::provider::DEFAULT_MODEL;

    struct CatalogPool;
    #[async_trait]
    impl llm_access_managed_protocol::provider::ManagedAccountPool for CatalogPool {
        fn candidates(
            &self,
            upstream: ManagedAccountProvider,
        ) -> Vec<llm_access_managed_protocol::provider::ManagedCredential> {
            vec![llm_access_managed_protocol::provider::ManagedCredential {
                upstream,
                account_name: "a".into(),
                selected_team_id: None,
                access_token: "fixture".into(),
                refresh_token: None,
                api_key: None,
                grok_bot_inference_renewal_credential: None,
                expires_at_ms: None,
                issuer: None,
                client_id: None,
                proxy: None,
            }]
        }
        fn model_catalog(&self, _: &str) -> Option<Arc<[String]>> {
            Some(vec!["claude-sonnet-4-6".into()].into())
        }
        fn try_acquire(
            &self,
            _: &str,
        ) -> Result<
            Arc<dyn llm_access_managed_protocol::provider::ManagedRequestLease>,
            llm_access_managed_protocol::provider::ManagedAccountPoolError,
        > {
            unreachable!()
        }
        async fn refresh(
            &self,
            _: &str,
            _: &str,
        ) -> Result<
            Option<llm_access_managed_protocol::provider::ManagedCredential>,
            llm_access_managed_protocol::provider::ManagedAccountPoolError,
        > {
            unreachable!()
        }
    }

    #[test]
    fn unavailable_first_model_does_not_hide_an_authorized_available_alternative() {
        use llm_access_managed_protocol::provider::{
            ManagedRequestContext, ManagedRequestMetadata, ManagedRouteMetadata,
        };
        let registry = Registry::new();
        let mut context = ManagedRequestContext::new(
            ManagedRouteMetadata {
                key_id: "key".into(),
                key_name: "key".into(),
                account_group_id_at_event: None,
                route_strategy_at_event: "auto".into(),
                moderation_enabled: false,
            },
            ManagedRequestMetadata::default(),
            Arc::new(CatalogPool),
            Arc::new(()),
        )
        .with_model("claude-unavailable", None);
        assert!(
            registry
                .provider_for_request("claude-unavailable", Some(&context), "")
                .is_none()
        );
        context.request_metadata.account_model_fallbacks = vec!["claude-sonnet-4-6".into()];
        assert!(
            registry
                .provider_for_request("claude-unavailable", Some(&context), "")
                .is_some()
        );
    }

    struct EchoProvider;

    #[async_trait]
    impl Provider for EchoProvider {
        fn name(&self) -> &'static str {
            "antigravity"
        }
        fn supported_models(&self) -> Vec<String> {
            crate::AntigravityProvider::new().supported_models()
        }
        async fn handle_messages(&self, body: MessagesRequest, _ctx: RequestContext) -> Response {
            Json(json!({"model":body.model})).into_response()
        }
        async fn handle_count_tokens(
            &self,
            body: MessagesRequest,
            ctx: RequestContext,
        ) -> Response {
            self.handle_messages(body, ctx).await
        }
        async fn handle_responses(
            &self,
            _body: Value,
            model: String,
            _ctx: RequestContext,
            _headers: axum::http::HeaderMap,
        ) -> Response {
            Json(json!({"model":model})).into_response()
        }
    }

    #[tokio::test]
    async fn default_model_applies_to_all_protocols_and_preserves_explicit_choices() {
        let registry = Registry {
            provider: Arc::new(EchoProvider),
        };
        for alias in ["", "default", "antigravity:default", "models/default"] {
            assert_eq!(
                registry
                    .catalog_model_id(ManagedAccountProvider::Antigravity, alias, None)
                    .as_deref(),
                Some(DEFAULT_MODEL)
            );
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, llm_access_managed_protocol::server::app(Arc::new(registry)))
                .await
                .unwrap();
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        for path in ["/v1/messages", "/v1/messages/count_tokens", "/v1/responses"] {
            for invalid in [json!(null), json!(42), json!([]), json!("request")] {
                let response = client
                    .post(format!("{base}{path}"))
                    .json(&invalid)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
            }
            for model in [
                None,
                Some(""),
                Some("default"),
                Some("antigravity:default"),
                Some("gemini-3-flash"),
            ] {
                let mut request = if path == "/v1/responses" {
                    json!({"input":"hello","stream":false})
                } else {
                    json!({"messages":[{"role":"user","content":"hello"}],"max_tokens":32})
                };
                if let Some(model) = model {
                    request["model"] = json!(model);
                }
                let response = client
                    .post(format!("{base}{path}"))
                    .json(&request)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.status(), axum::http::StatusCode::OK, "{path}: {model:?}");
                let response: Value = response.json().await.unwrap();
                let expected =
                    if model == Some("gemini-3-flash") { "gemini-3-flash" } else { DEFAULT_MODEL };
                assert_eq!(response["model"], expected, "{path}: {model:?}");
            }
            for invalid in [json!(42), json!(false), json!([]), json!({})] {
                let request = json!({"model":invalid,"input":"hello","messages":[{"role":"user","content":"hello"}],"max_tokens":32});
                let response = client
                    .post(format!("{base}{path}"))
                    .json(&request)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
            }
        }
        let catalog: Value = client
            .get(format!("{base}/v1/models"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(catalog["default_model"], DEFAULT_MODEL);
        assert_eq!(catalog["data"][0]["id"], DEFAULT_MODEL);
        assert_eq!(catalog["data"][0]["is_default"], true);
        assert_eq!(
            catalog["data"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|m| m["is_default"] == true)
                .count(),
            1
        );
        task.abort();
    }
}
