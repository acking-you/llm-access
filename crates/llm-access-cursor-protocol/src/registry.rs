//! Model routing for the two protocol implementations retained by this crate.

use std::{collections::BTreeMap, sync::Arc};

use llm_access_core::store::ManagedAccountProvider;

use crate::provider::{ManagedRequestContext, Provider};

/// Anthropic-style aliases served by Cursor.
pub const ANTHROPIC_STYLE_ALIASES: &[&str] = &[
    "haiku",
    "claude-haiku-4-5",
    "claude-haiku-4-5-20251001",
    "sonnet",
    "claude-sonnet-4-6",
    "claude-sonnet-5",
    "opus",
    "claude-opus-5",
    "claude-opus-5-thinking-high",
    "claude-opus-4-7",
    "claude-opus-4-8",
    "fable",
    "claude-fable-5",
];

/// Explicit prefixes that force the Cursor transport.
pub const CURSOR_PREFIXES: &[&str] = &["cursor:", "cursor-agent:", "cursor-plan:", "cursor-ask:"];

/// Grok models implemented by the xAI transport.
pub(crate) const GROK_MODELS: &[&str] =
    &["grok-composer-2.5-fast", "grok-4.5", "grok-4.6", "grok-4.7"];

/// Explicitly opt into provider-selected models across the managed Grok pool.
/// Named model requests keep their existing model-selection contract.
pub const GROK_POOL_AUTO: &str = "grok-pool:auto";
const AUTO_GROK_UPSTREAMS: [ManagedAccountProvider; 3] =
    [ManagedAccountProvider::Cursor, ManagedAccountProvider::Grok, ManagedAccountProvider::GrokBot];

fn automatic_pool_model(provider: &str) -> &'static str {
    if provider == "grok_bot" { "grok-bot:default" } else { "grok-4.7" }
}

/// Provider registry used by the HTTP protocol surface.
pub struct Registry {
    models: BTreeMap<String, Vec<String>>,
    handlers: BTreeMap<String, Arc<dyn Provider>>,
}

impl Registry {
    #[cfg(test)]
    pub(crate) fn register_test_provider(&mut self, provider: Arc<dyn Provider>) {
        self.handlers.insert(provider.name().to_string(), provider);
    }
    /// Register Cursor Agent, Grok Build and Grok Bot transports.
    pub fn new() -> Self {
        let mut models = BTreeMap::new();
        models.insert("cursor".into(), build_cursor_models());
        models.insert(
            "grok".into(),
            GROK_MODELS
                .iter()
                .map(|model| (*model).to_string())
                .collect(),
        );

        models.insert(
            "grok_bot".into(),
            crate::providers::grok_bot::models::SUPPORTED_MODELS
                .iter()
                .map(|id| format!("grok-bot:{id}"))
                .collect(),
        );
        let mut handlers = BTreeMap::new();
        handlers.insert(
            "grok_bot".into(),
            Arc::new(crate::providers::grok_bot::GrokBotProvider::default()) as Arc<dyn Provider>,
        );
        handlers.insert(
            "cursor".into(),
            Arc::new(crate::providers::cursor::CursorProvider::new()) as Arc<dyn Provider>,
        );
        handlers.insert(
            "grok".into(),
            Arc::new(crate::providers::grok::GrokProvider::new()) as Arc<dyn Provider>,
        );
        Self {
            models,
            handlers,
        }
    }

    /// Return registered provider names.
    pub fn list_provider_names(&self) -> Vec<String> {
        self.handlers.keys().cloned().collect()
    }

    /// Look up one provider by canonical name.
    pub fn provider(&self, name: &str) -> Option<Arc<dyn Provider>> {
        self.handlers.get(name).cloned()
    }

    /// Return models exposed for one provider.
    pub fn supported_models_for(&self, provider: &str) -> Vec<String> {
        let mut models = self.models.get(provider).cloned().unwrap_or_default();
        if provider == "grok" {
            models.extend(GROK_MODELS.iter().map(|model| format!("grok:{model}")));
        }
        if provider == "cursor" {
            models.push(GROK_POOL_AUTO.to_string());
            models.push("cursor:grok-4.6".to_string());
            models.push("cursor:grok-4.7".to_string());
            for alias in ANTHROPIC_STYLE_ALIASES {
                if !models.iter().any(|value| value == alias) {
                    models.push((*alias).to_string());
                }
            }
        }
        models.sort_unstable();
        models
    }

    /// Return every advertised model with its provider owner.
    pub fn all_supported_models(&self) -> Vec<(String, String)> {
        self.handlers
            .keys()
            .flat_map(|provider| {
                self.supported_models_for(provider)
                    .into_iter()
                    .map(|model| (model, provider.clone()))
            })
            .collect()
    }

    /// Return models grouped by provider.
    pub fn grouped_models(&self) -> BTreeMap<String, Vec<String>> {
        self.handlers
            .keys()
            .map(|provider| (provider.clone(), self.supported_models_for(provider)))
            .collect()
    }

    /// Resolve an explicit transport or the default for catalog discovery.
    /// Managed requests use `provider_for_request` for shared model aliases.
    pub fn provider_for_model(&self, raw_model: &str) -> Option<Arc<dyn Provider>> {
        let normalized = normalize_incoming_model(raw_model);
        if normalized == GROK_POOL_AUTO {
            return self.provider("grok");
        }
        if let Some(model) = normalized.strip_prefix("grok-bot:") {
            return crate::providers::grok_bot::models::supported(model)
                .then(|| self.provider("grok_bot"))
                .flatten();
        }
        if let Some(model) = normalized.strip_prefix("grok:") {
            return GROK_MODELS
                .contains(&model)
                .then(|| self.provider("grok"))
                .flatten();
        }
        if self
            .models
            .get("grok")
            .is_some_and(|models| models.iter().any(|candidate| candidate == &normalized))
        {
            return self.handlers.get("grok").cloned();
        }
        if self.handlers.contains_key("cursor")
            && (is_anthropic_alias(&normalized)
                || is_cursor_model(&normalized)
                || is_unclaimed_cursor_catalog_id(&normalized))
        {
            return self.handlers.get("cursor").cloned();
        }
        None
    }

    /// Resolve the shared Grok aliases using only the key-admitted accounts.
    /// Prefer higher allowance bands, with stable key/session affinity inside
    /// each band across Cursor and Grok Build accounts. Grok Bot has no model
    /// selector. The shared dispatcher may switch after a replay-safe
    /// failure; normal turns remain stable while account eligibility and
    /// allowance bands agree. Explicit prefixes pin the transport, never
    /// bypass key/account policy.
    pub fn provider_for_request(
        &self,
        raw_model: &str,
        managed: Option<&ManagedRequestContext>,
        session_id: &str,
    ) -> Option<Arc<dyn Provider>> {
        if normalize_incoming_model(raw_model) == GROK_POOL_AUTO {
            return managed
                .and_then(|managed| {
                    self.automatic_pool_providers(managed, Some(session_id))
                        .into_iter()
                        .next()
                })
                .or_else(|| self.provider_for_model(raw_model));
        }
        if matches!(normalize_incoming_model(raw_model).as_str(), "grok-4.6" | "grok-4.7")
            && let Some(managed) = managed
        {
            let candidates =
                managed.quota_ordered_candidates(&SHARED_GROK_UPSTREAMS, Some(session_id), 0);
            if let Some(candidate) = candidates.first() {
                return self.provider(candidate.upstream.as_storage_str());
            }
            return self.provider_for_model(raw_model);
        }
        self.provider_for_model(raw_model)
    }

    /// Explicit transport prefixes remain a pin. Otherwise a failover may
    /// only use an implemented transport with a positively advertised model
    /// in this key's authorized account pool.
    pub fn failover_provider(
        &self,
        model: &str,
        current: &str,
        managed: &ManagedRequestContext,
    ) -> Option<Arc<dyn Provider>> {
        self.same_model_failovers(model, current, managed)
            .into_iter()
            .next()
    }

    fn same_model_failovers(
        &self,
        model: &str,
        current: &str,
        managed: &ManagedRequestContext,
    ) -> Vec<Arc<dyn Provider>> {
        if model.contains(':') {
            return Vec::new();
        }
        let upstreams: &[ManagedAccountProvider] = match normalize_incoming_model(model).as_str() {
            "grok-4.6" | "grok-4.7" => &SHARED_GROK_UPSTREAMS,
            model if current == "cursor" && GROK_MODELS.contains(&model) => {
                &[ManagedAccountProvider::Grok]
            },
            _ if current == "grok" => &[ManagedAccountProvider::Cursor],
            _ => return Vec::new(),
        };
        let mut providers = Vec::new();
        for candidate in managed.quota_ordered_candidates(upstreams, None, 0) {
            let name = candidate.upstream.as_storage_str();
            if name != current
                && !providers
                    .iter()
                    .any(|provider: &Arc<dyn Provider>| provider.name() == name)
                && managed.has_advertised_model(candidate.upstream)
                && let Some(provider) = self.provider(name)
            {
                providers.push(provider);
            }
        }
        providers
    }

    fn automatic_pool_providers(
        &self,
        managed: &ManagedRequestContext,
        session: Option<&str>,
    ) -> Vec<Arc<dyn Provider>> {
        let eligible: Vec<_> = AUTO_GROK_UPSTREAMS
            .into_iter()
            .filter(|upstream| {
                *upstream != ManagedAccountProvider::GrokBot
                    || !matches!(
                        managed.request_metadata.key_reasoning_mode,
                        llm_access_core::store::KeyReasoningMode::Force
                            | llm_access_core::store::KeyReasoningMode::Cap
                    )
            })
            .filter(|upstream| managed.has_advertised_model(*upstream))
            .collect();
        let mut providers = Vec::<Arc<dyn Provider>>::new();
        for candidate in managed.quota_ordered_candidates(&eligible, session, 0) {
            let name = candidate.upstream.as_storage_str();
            if !providers.iter().any(|provider| provider.name() == name)
                && let Some(provider) = self.provider(name)
            {
                providers.push(provider);
            }
        }
        providers
    }

    /// Human-readable unknown-model diagnostic.
    pub fn unknown_model_message(&self) -> String {
        let parts = self
            .grouped_models()
            .into_iter()
            .map(|(provider, models)| format!("{provider}: {}", models.join(", ")))
            .collect::<Vec<_>>();
        format!("Supported: {}.", parts.join("; "))
    }
}


const SHARED_GROK_UPSTREAMS: [ManagedAccountProvider; 2] =
    [ManagedAccountProvider::Cursor, ManagedAccountProvider::Grok];

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

/// Strip the model-list-only one-million-token suffix.
pub fn normalize_incoming_model(model: &str) -> String {
    let suffix = "[1m]";
    if model.len() >= suffix.len() && model.to_ascii_lowercase().ends_with(suffix) {
        return model[..model.len() - suffix.len()].to_string();
    }
    model.to_string()
}

/// Return whether `model` is an Anthropic compatibility alias.
pub fn is_anthropic_alias(model: &str) -> bool {
    ANTHROPIC_STYLE_ALIASES.contains(&model)
}

/// Return whether `model` explicitly belongs to Cursor.
pub fn is_cursor_model(model: &str) -> bool {
    crate::providers::cursor::model::CURSOR_LEGACY_MODELS.contains(&model)
        || CURSOR_PREFIXES
            .iter()
            .any(|prefix| model.starts_with(prefix))
}

fn is_unclaimed_cursor_catalog_id(model: &str) -> bool {
    if let Some(live) = crate::providers::cursor::model::cached_live_usable_models()
        && live.iter().any(|id| id == model)
    {
        return true;
    }
    crate::providers::cursor::model::resolve_cursor_model(model).is_ok()
}

fn build_cursor_models() -> Vec<String> {
    let mut models = crate::providers::cursor::model::CURSOR_LEGACY_MODELS
        .iter()
        .map(|model| (*model).to_string())
        .collect::<Vec<_>>();
    models.sort_unstable();
    models
}

impl llm_access_managed_protocol::registry::ProviderRegistry for Registry {
    fn provider(&self, name: &str) -> Option<Arc<dyn Provider>> {
        self.provider(name)
    }
    fn all_supported_models(&self) -> Vec<(String, String)> {
        let mut models = self.all_supported_models();
        models.push(("claude-fable-5-1".into(), "cursor".into()));
        models
    }
    fn provider_for_model(&self, model: &str) -> Option<Arc<dyn Provider>> {
        self.provider_for_model(model)
    }
    fn provider_for_request(
        &self,
        model: &str,
        managed: Option<&ManagedRequestContext>,
        session: &str,
    ) -> Option<Arc<dyn Provider>> {
        self.provider_for_request(model, managed, session)
    }
    fn fallback_routes(
        &self,
        model: &str,
        current: &str,
        managed: &ManagedRequestContext,
    ) -> Vec<llm_access_managed_protocol::registry::FallbackRoute> {
        use llm_access_managed_protocol::registry::FallbackRoute;
        if normalize_incoming_model(model) == GROK_POOL_AUTO {
            return self
                .automatic_pool_providers(managed, None)
                .into_iter()
                .filter(|provider| provider.name() != current)
                .map(|provider| FallbackRoute {
                    model: self.wire_model(provider.name(), model),
                    provider,
                })
                .collect();
        }
        self.same_model_failovers(model, current, managed)
            .into_iter()
            .map(|provider| FallbackRoute {
                model: model.to_string(),
                provider,
            })
            .collect()
    }
    fn catalog_model_id(
        &self,
        upstream: ManagedAccountProvider,
        model: &str,
        effort: Option<&str>,
    ) -> Option<String> {
        let mut model = normalize_incoming_model(model);
        if model == GROK_POOL_AUTO {
            model = automatic_pool_model(upstream.as_storage_str()).to_string();
        }
        match upstream {
            ManagedAccountProvider::Cursor => {
                let model =
                    crate::providers::cursor::model::apply_effort_to_cursor_model(&model, effort);
                crate::providers::cursor::model::resolve_cursor_model(&model)
                    .ok()
                    .map(|model| model.model_id)
            },
            ManagedAccountProvider::Grok => {
                Some(crate::providers::grok::translate::model_allowlist::resolve_model(&model))
            },
            ManagedAccountProvider::GrokBot => {
                crate::providers::grok_bot::models::supported(&model).then(|| "default".into())
            },
            _ => None,
        }
    }
    fn wire_model(&self, provider: &str, model: &str) -> String {
        let model = if model == GROK_POOL_AUTO { automatic_pool_model(provider) } else { model };
        match provider {
            "grok" => crate::providers::grok::translate::model_allowlist::resolve_model(model),
            "grok_bot" => crate::providers::grok_bot::models::resolve_model(model).to_string(),
            _ => model.to_string(),
        }
    }
    fn advertised_surface_model(&self, provider: &str, model: &str) -> String {
        if provider == "cursor" {
            crate::providers::cursor::model::anthropic_list_model_id(model)
        } else if provider == "grok_bot" {
            format!("grok-bot:{}", model.strip_prefix("grok-bot:").unwrap_or(model))
        } else {
            model.to_string()
        }
    }
    fn advertise_model(&self, provider: &str, model: &str) -> bool {
        provider != "grok_bot" || crate::providers::grok_bot::models::supported(model)
    }
    fn catalog_model(&self, id: &str, provider: &str) -> serde_json::Value {
        crate::catalog::catalog_model(id, provider)
    }
    fn client_type(&self, provider: &str, model: &str) -> Option<String> {
        (provider == "cursor").then(|| crate::config::cursor_client_type_for_model(model))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_grok_aliases_use_matching_catalog_and_wire_models() {
        use llm_access_managed_protocol::registry::ProviderRegistry;
        let registry = Registry::new();
        for alias in ["grok-4.6", "grok-4.7"] {
            for (provider, upstream, prefix, expected) in [
                ("grok", ManagedAccountProvider::Grok, "grok:", "grok-4.7"),
                ("cursor", ManagedAccountProvider::Cursor, "cursor:", "grok-4.7-high"),
            ] {
                let input = format!("{prefix}{alias}");
                assert_eq!(registry.provider_for_model(&input).unwrap().name(), provider);
                assert_eq!(
                    registry.catalog_model_id(upstream, &input, None).as_deref(),
                    Some(expected)
                );
                let wire = registry.wire_model(provider, &input);
                if provider == "cursor" {
                    assert_eq!(
                        crate::providers::cursor::model::resolve_cursor_model(&wire)
                            .unwrap()
                            .model_id,
                        expected
                    );
                } else {
                    assert_eq!(wire, expected);
                }
            }
        }
        assert_eq!(registry.wire_model("grok", "grok:grok-4.5"), "grok-4.5");
        assert_eq!(registry.wire_model("grok_bot", "grok-bot:gemini-3-flash"), "gemini-3-flash");
        assert_eq!(registry.wire_model("grok_bot", "grok-bot:default"), "default");
    }

    struct Pool {
        credentials: Vec<crate::provider::ManagedCredential>,
        quotas: BTreeMap<String, llm_access_core::store::ManagedAccountModelQuota>,
    }

    #[async_trait::async_trait]
    impl crate::provider::ManagedAccountPool for Pool {
        fn model_catalog(&self, account: &str) -> Option<Arc<[String]>> {
            let upstream = self
                .credentials
                .iter()
                .find(|candidate| candidate.account_name == account)
                .map(|candidate| candidate.upstream)?;
            let model = match upstream {
                ManagedAccountProvider::Cursor => "grok-4.7-high",
                ManagedAccountProvider::Grok => "grok-4.7",
                ManagedAccountProvider::GrokBot => "default",
                _ => return None,
            };
            Some(Arc::from([model.to_string()]))
        }
        fn model_quota(
            &self,
            account: &str,
            model: &str,
        ) -> Option<llm_access_core::store::ManagedAccountModelQuota> {
            // Quotas, like live catalogs, use each provider's concrete model id.
            if !self.model_catalog(account)?.iter().any(|id| id == model) {
                return None;
            }
            self.quotas.get(account).cloned()
        }
        fn candidates(
            &self,
            upstream: ManagedAccountProvider,
        ) -> Vec<crate::provider::ManagedCredential> {
            self.credentials
                .iter()
                .filter(|c| c.upstream == upstream)
                .cloned()
                .collect()
        }

        fn try_acquire(
            &self,
            _: &str,
        ) -> Result<
            Arc<dyn crate::provider::ManagedRequestLease>,
            crate::provider::ManagedAccountPoolError,
        > {
            panic!("transport resolution must not bypass provider admission or consume a permit")
        }

        async fn refresh(
            &self,
            _: &str,
            _: &str,
        ) -> Result<
            Option<crate::provider::ManagedCredential>,
            crate::provider::ManagedAccountPoolError,
        > {
            panic!("routing must not refresh credentials")
        }
    }

    fn managed(upstreams: &[ManagedAccountProvider]) -> ManagedRequestContext {
        managed_with_quotas(upstreams, &[])
    }

    fn managed_with_quotas(
        upstreams: &[ManagedAccountProvider],
        remaining: &[f64],
    ) -> ManagedRequestContext {
        use crate::provider::{ManagedCredential, ManagedRequestMetadata, ManagedRouteMetadata};
        let candidates = upstreams
            .iter()
            .enumerate()
            .map(|(i, upstream)| ManagedCredential {
                selected_team_id: None,
                upstream: *upstream,
                account_name: format!("account-{i}"),
                access_token: "fixture".into(),
                refresh_token: None,
                api_key: None,
                grok_bot_inference_renewal_credential: None,
                expires_at_ms: None,
                issuer: None,
                client_id: None,
                proxy: None,
            })
            .collect();
        ManagedRequestContext::new(
            ManagedRouteMetadata {
                key_id: "key-only-eligible-group-members".into(),
                key_name: "fixture".into(),
                account_group_id_at_event: Some("group".into()),
                route_strategy_at_event: "auto".into(),
                moderation_enabled: false,
            },
            ManagedRequestMetadata::default(),
            Arc::new(Pool {
                credentials: candidates,
                quotas: remaining
                    .iter()
                    .enumerate()
                    .map(|(i, fraction)| {
                        (format!("account-{i}"), llm_access_core::store::ManagedAccountModelQuota {
                            remaining_fraction: Some(*fraction),
                            reset_at: None,
                        })
                    })
                    .collect(),
            }),
            Arc::new(()),
        )
        .with_registry(Arc::new(Registry::new()))
    }

    #[test]
    fn shared_grok_alias_uses_only_key_eligible_transports() {
        let registry = Registry::new();
        for (upstream, expected) in
            [(ManagedAccountProvider::Cursor, "cursor"), (ManagedAccountProvider::Grok, "grok")]
        {
            let managed = managed(&[upstream]);
            for session in ["first", "second"] {
                assert_eq!(
                    registry
                        .provider_for_request("grok-4.6", Some(&managed), session)
                        .unwrap()
                        .name(),
                    expected
                );
            }
        }
    }

    #[test]
    fn mixed_grok_routes_are_session_stable_and_both_transports_are_reachable() {
        let registry = Registry::new();
        let managed = managed(&[ManagedAccountProvider::Cursor, ManagedAccountProvider::Grok]);
        let mut seen = std::collections::BTreeSet::new();
        for i in 0..64 {
            let session = format!("session-{i}");
            let route = registry
                .provider_for_request("grok-4.6", Some(&managed), &session)
                .unwrap();
            seen.insert(route.name());
            assert_eq!(
                route.name(),
                registry
                    .provider_for_request("grok-4.6", Some(&managed), &session)
                    .unwrap()
                    .name()
            );
        }
        assert_eq!(seen, std::collections::BTreeSet::from(["cursor", "grok"]));
    }

    #[test]
    fn explicit_transport_aliases_do_not_switch_even_when_the_key_lacks_that_upstream() {
        let registry = Registry::new();
        for upstream in [ManagedAccountProvider::Cursor, ManagedAccountProvider::Grok] {
            let managed = managed(&[upstream]);
            for (model, expected) in [
                ("cursor:grok-4.6", "cursor"),
                ("cursor-agent:grok-4.6", "cursor"),
                ("cursor-grok-4.6-xhigh-fast", "cursor"),
                ("grok:grok-4.6", "grok"),
            ] {
                assert_eq!(
                    registry
                        .provider_for_request(model, Some(&managed), "session")
                        .unwrap()
                        .name(),
                    expected
                );
            }
        }
        assert!(registry.provider_for_model("grok:unknown").is_none());
    }

    #[test]
    fn exhausted_transport_never_wins_session_affinity_or_failover() {
        let registry = Registry::new();
        let upstreams = [ManagedAccountProvider::Cursor, ManagedAccountProvider::Grok];
        for (remaining, expected) in [([0.8, 0.0], "cursor"), ([0.0, 0.8], "grok")] {
            let context = managed_with_quotas(&upstreams, &remaining).with_model("grok-4.6", None);
            for i in 0..64 {
                assert_eq!(
                    registry
                        .provider_for_request("grok-4.6", Some(&context), &format!("session-{i}"))
                        .unwrap()
                        .name(),
                    expected
                );
            }
            assert!(
                registry
                    .failover_provider("grok-4.6", expected, &context)
                    .is_none()
            );
        }
        let context = managed_with_quotas(&upstreams, &[0.0, 0.0]).with_model("grok-4.6", None);
        for upstream in upstreams {
            assert!(context.candidates(upstream).is_empty());
        }
        for model in ["grok-4.6", "cursor:grok-4.6", "cursor-grok-4.6-high"] {
            let context = managed_with_quotas(&[ManagedAccountProvider::Cursor], &[0.0])
                .with_model(model, Some("high".into()));
            assert!(
                context
                    .candidates(ManagedAccountProvider::Cursor)
                    .is_empty(),
                "{model}"
            );
        }
    }

    #[test]
    fn normalize_model_trims_hint() {
        assert_eq!(normalize_incoming_model("gpt-5.4-fast[1m]"), "gpt-5.4-fast");
        assert_eq!(normalize_incoming_model("gpt-5.4-fast"), "gpt-5.4-fast");
    }

    #[test]
    fn bot_requires_explicit_default_and_never_receives_named_model_fallbacks() {
        use llm_access_managed_protocol::registry::ProviderRegistry;
        let registry = Registry::new();
        let context = managed(&[
            ManagedAccountProvider::Cursor,
            ManagedAccountProvider::Grok,
            ManagedAccountProvider::GrokBot,
        ])
        .with_model("grok-4.7", None);
        for model in ["grok-4.6", "grok-4.7", "claude-sonnet-5"] {
            assert_ne!(
                registry
                    .provider_for_request(model, Some(&context), "session")
                    .unwrap()
                    .name(),
                "grok_bot"
            );
            assert!(
                registry
                    .fallback_routes(model, "cursor", &context)
                    .iter()
                    .all(|r| r.provider.name() != "grok_bot")
            );
            assert!(
                registry
                    .provider_for_model(&format!("grok-bot:{model}"))
                    .is_none()
            );
        }
        assert_eq!(
            registry
                .provider_for_model("grok-bot:default")
                .unwrap()
                .name(),
            "grok_bot"
        );
        assert!(
            registry
                .catalog_model_id(ManagedAccountProvider::GrokBot, "grok-4.7", None)
                .is_none()
        );
    }

    #[test]
    fn named_grok_pool_keeps_quota_priority_and_session_affinity() {
        let registry = Registry::new();
        let context =
            managed_with_quotas(&SHARED_GROK_UPSTREAMS, &[0.12, 0.94]).with_model("grok-4.7", None);
        for i in 0..32 {
            assert_eq!(
                registry
                    .provider_for_request("grok-4.7", Some(&context), &format!("session-{i}"))
                    .unwrap()
                    .name(),
                "grok"
            );
        }
        let equal =
            managed_with_quotas(&SHARED_GROK_UPSTREAMS, &[0.94, 0.92]).with_model("grok-4.7", None);
        let seen: std::collections::BTreeSet<_> = (0..64)
            .map(|i| {
                let session = format!("session-{i}");
                let first = registry
                    .provider_for_request("grok-4.7", Some(&equal), &session)
                    .unwrap()
                    .name();
                assert_eq!(
                    first,
                    registry
                        .provider_for_request("grok-4.7", Some(&equal), &session)
                        .unwrap()
                        .name()
                );
                first
            })
            .collect();
        assert_eq!(seen, ["cursor", "grok"].into());
    }

    #[test]
    fn automatic_grok_pool_uses_quota_affinity_and_provider_specific_models() {
        use llm_access_managed_protocol::registry::ProviderRegistry;
        let registry = Registry::new();
        for (quota, expected) in [
            ([0.95, 0.2, 0.1], "cursor"),
            ([0.1, 0.95, 0.2], "grok"),
            ([0.0, 0.0, 0.95], "grok_bot"),
        ] {
            let context =
                managed_with_quotas(&AUTO_GROK_UPSTREAMS, &quota).with_model(GROK_POOL_AUTO, None);
            for session in ["one", "two"] {
                assert_eq!(
                    registry
                        .provider_for_request(GROK_POOL_AUTO, Some(&context), session)
                        .unwrap()
                        .name(),
                    expected
                );
            }
        }
        let context = managed_with_quotas(&AUTO_GROK_UPSTREAMS, &[0.35, 0.65, 0.95])
            .with_model(GROK_POOL_AUTO, None);
        let fallbacks = registry.fallback_routes(GROK_POOL_AUTO, "grok_bot", &context);
        assert_eq!(
            fallbacks
                .iter()
                .map(|route| route.provider.name())
                .collect::<Vec<_>>(),
            ["grok", "cursor"]
        );
        assert!(fallbacks.iter().all(|route| route.model == "grok-4.7"));
        assert_eq!(registry.wire_model("grok_bot", GROK_POOL_AUTO), "default");
        assert_eq!(
            registry
                .catalog_model_id(ManagedAccountProvider::GrokBot, GROK_POOL_AUTO, None)
                .as_deref(),
            Some("default")
        );
        let explicit_effort = context
            .clone()
            .with_model(GROK_POOL_AUTO, Some("high".into()));
        assert_eq!(
            registry
                .provider_for_request(GROK_POOL_AUTO, Some(&explicit_effort), "one")
                .unwrap()
                .name(),
            "grok_bot"
        );
        let routes = registry.fallback_routes(GROK_POOL_AUTO, "grok", &explicit_effort);
        assert_eq!(routes[0].provider.name(), "grok_bot");
        assert_eq!(routes[0].model, "default");
        let mut forced = explicit_effort.clone();
        forced.request_metadata.key_reasoning_mode =
            llm_access_core::store::KeyReasoningMode::Force;
        assert_eq!(
            registry
                .provider_for_request(GROK_POOL_AUTO, Some(&forced), "one")
                .unwrap()
                .name(),
            "grok"
        );
        assert!(
            registry
                .fallback_routes(GROK_POOL_AUTO, "grok", &forced)
                .iter()
                .all(|route| route.provider.name() != "grok_bot")
        );
        let only_bot = managed_with_quotas(&[ManagedAccountProvider::GrokBot], &[0.95])
            .with_model(GROK_POOL_AUTO, None);
        assert_eq!(
            registry
                .provider_for_request(GROK_POOL_AUTO, Some(&only_bot), "one")
                .unwrap()
                .name(),
            "grok_bot"
        );
        assert!(
            registry
                .fallback_routes(GROK_POOL_AUTO, "grok_bot", &only_bot)
                .is_empty()
        );
        let peers = managed_with_quotas(&AUTO_GROK_UPSTREAMS, &[0.94, 0.92, 0.93])
            .with_model(GROK_POOL_AUTO, None);
        let mut seen = std::collections::BTreeSet::new();
        for index in 0..64 {
            let session = format!("session-{index}");
            let first = registry
                .provider_for_request(GROK_POOL_AUTO, Some(&peers), &session)
                .unwrap()
                .name();
            assert_eq!(
                first,
                registry
                    .provider_for_request(GROK_POOL_AUTO, Some(&peers), &session)
                    .unwrap()
                    .name()
            );
            seen.insert(first);
        }
        assert_eq!(seen, ["cursor", "grok", "grok_bot"].into());
    }

    #[test]
    fn registry_contains_cursor_grok_and_grok_bot() {
        let registry = Registry::new();
        assert_eq!(registry.list_provider_names(), vec![
            "cursor".to_string(),
            "grok".to_string(),
            "grok_bot".to_string()
        ]);
        assert!(registry.provider("unknown").is_none());
    }

    #[test]
    fn discovered_bot_models_keep_the_bot_transport_prefix() {
        use llm_access_managed_protocol::registry::ProviderRegistry;
        let registry = Registry::new();
        for id in ["default", "grok-bot:default"] {
            let surface = registry.advertised_surface_model("grok_bot", id);
            assert_eq!(surface, "grok-bot:default");
            assert_eq!(registry.provider_for_model(&surface).unwrap().name(), "grok_bot");
            assert_eq!(registry.wire_model("grok_bot", &surface), "default");
        }
    }

    #[test]
    fn aliases_and_catalog_models_route_to_cursor() {
        let registry = Registry::new();
        for model in
            ["claude-sonnet-5", "claude-fable-5-thinking-high[1m]", "cursor:gpt-5.5", "gpt-5.5"]
        {
            assert_eq!(registry.provider_for_model(model).expect(model).name(), "cursor");
        }
    }

    #[test]
    fn grok_models_route_to_grok() {
        let registry = Registry::new();
        assert_eq!(
            registry
                .provider_for_model("grok-composer-2.5-fast")
                .expect("grok model")
                .name(),
            "grok"
        );
    }
}
