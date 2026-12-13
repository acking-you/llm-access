//! Canonical route surface owned by the standalone LLM access service.

use crate::provider::{ProtocolFamily, ProviderType};

/// HTTP route declaration used by compatibility tests and router wiring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteSpec {
    /// HTTP method or `ANY` for wildcard proxy routes.
    pub method: &'static str,
    /// Axum-compatible route pattern.
    pub path: &'static str,
}

/// Provider and wire-protocol required by a provider-facing route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderRouteRequirement {
    /// Required backend provider family.
    pub provider_type: ProviderType,
    /// Required client-facing protocol family.
    pub protocol_family: ProtocolFamily,
}

const KIRO_RESPONSES_ROUTE: ProviderRouteRequirement = ProviderRouteRequirement {
    provider_type: ProviderType::Kiro,
    protocol_family: ProtocolFamily::OpenAi,
};

const KIRO_ANTHROPIC_ROUTE: ProviderRouteRequirement = ProviderRouteRequirement {
    provider_type: ProviderType::Kiro,
    protocol_family: ProtocolFamily::Anthropic,
};

/// Alternate mounts of the complete Kiro v1 API, including the base sent in key
/// emails.
pub const KIRO_API_PREFIXES: [&str; 3] =
    ["/api/kiro-gateway", "/api/llm-gateway", "/api/llm-access"];

/// Strip exactly one supported mount. Keep Claude Code's narrower path contract
/// intact.
pub fn canonical_kiro_path(path: &str) -> &str {
    if let Some(relative) = KIRO_API_PREFIXES
        .iter()
        .find_map(|prefix| path.strip_prefix(prefix))
    {
        if relative.starts_with("/v1/") || path.starts_with("/api/kiro-gateway/cc/v1/") {
            return relative;
        }
    }
    path
}

/// Public/provider routes that must be handled by `llm-access`.
pub const PUBLIC_PROVIDER_ROUTES: &[RouteSpec] = &[
    RouteSpec {
        method: "GET",
        path: "/v1/models",
    },
    RouteSpec {
        method: "POST",
        path: "/v1/messages",
    },
    RouteSpec {
        method: "POST",
        path: "/v1/messages/count_tokens",
    },
    RouteSpec {
        method: "POST",
        path: "/v1/responses",
    },
    RouteSpec {
        method: "GET",
        path: "/api/kiro-gateway/v1/models",
    },
    RouteSpec {
        method: "POST",
        path: "/api/kiro-gateway/v1/messages",
    },
    RouteSpec {
        method: "POST",
        path: "/api/kiro-gateway/v1/messages/count_tokens",
    },
    RouteSpec {
        method: "POST",
        path: "/api/kiro-gateway/v1/responses",
    },
    RouteSpec {
        method: "GET",
        path: "/api/llm-gateway/v1/models",
    },
    RouteSpec {
        method: "POST",
        path: "/api/llm-gateway/v1/messages",
    },
    RouteSpec {
        method: "POST",
        path: "/api/llm-gateway/v1/messages/count_tokens",
    },
    RouteSpec {
        method: "POST",
        path: "/api/llm-gateway/v1/responses",
    },
    RouteSpec {
        method: "GET",
        path: "/api/llm-access/v1/models",
    },
    RouteSpec {
        method: "POST",
        path: "/api/llm-access/v1/messages",
    },
    RouteSpec {
        method: "POST",
        path: "/api/llm-access/v1/messages/count_tokens",
    },
    RouteSpec {
        method: "POST",
        path: "/api/llm-access/v1/responses",
    },
    RouteSpec {
        method: "GET",
        path: "/api/llm-gateway/access",
    },
    RouteSpec {
        method: "POST",
        path: "/api/llm-gateway/public-usage/query",
    },
    RouteSpec {
        method: "GET",
        path: "/api/llm-gateway/support-config",
    },
    RouteSpec {
        method: "GET",
        path: "/api/llm-gateway/support-assets/{file_name}",
    },
    RouteSpec {
        method: "GET",
        path: "/api/llm-gateway/public-page",
    },
    RouteSpec {
        method: "GET",
        path: "/api/llm-gateway/sponsors",
    },
    RouteSpec {
        method: "POST",
        path: "/api/llm-gateway/token-requests/submit",
    },
    RouteSpec {
        method: "POST",
        path: "/api/llm-gateway/sponsor-requests/submit",
    },
    RouteSpec {
        method: "GET",
        path: "/api/kiro-gateway/access",
    },
    RouteSpec {
        method: "POST",
        path: "/cc/v1/messages",
    },
    RouteSpec {
        method: "POST",
        path: "/cc/v1/messages/count_tokens",
    },
    RouteSpec {
        method: "POST",
        path: "/api/kiro-gateway/cc/v1/messages",
    },
    RouteSpec {
        method: "POST",
        path: "/api/kiro-gateway/cc/v1/messages/count_tokens",
    },
];

/// Admin routes that must keep working for the current frontend.
pub const ADMIN_ROUTES: &[RouteSpec] = &[
    RouteSpec {
        method: "GET|POST",
        path: "/admin/llm-gateway/config",
    },
    RouteSpec {
        method: "GET|POST",
        path: "/admin/llm-gateway/proxy-configs",
    },
    RouteSpec {
        method: "POST",
        path: "/admin/llm-gateway/proxy-configs/import-legacy-kiro",
    },
    RouteSpec {
        method: "PATCH|DELETE",
        path: "/admin/llm-gateway/proxy-configs/{proxy_id}",
    },
    RouteSpec {
        method: "POST",
        path: "/admin/llm-gateway/proxy-configs/{proxy_id}/check/{provider_type}",
    },
    RouteSpec {
        method: "GET",
        path: "/admin/llm-gateway/proxy-bindings",
    },
    RouteSpec {
        method: "POST",
        path: "/admin/llm-gateway/proxy-bindings/{provider_type}",
    },
    RouteSpec {
        method: "GET",
        path: "/admin/llm-gateway/usage",
    },
    RouteSpec {
        method: "GET",
        path: "/admin/llm-gateway/usage/{event_id}",
    },
    RouteSpec {
        method: "GET",
        path: "/admin/llm-gateway/token-requests",
    },
    RouteSpec {
        method: "POST",
        path: "/admin/llm-gateway/token-requests/{request_id}/approve-and-issue",
    },
    RouteSpec {
        method: "POST",
        path: "/admin/llm-gateway/token-requests/{request_id}/reject",
    },
    RouteSpec {
        method: "GET",
        path: "/admin/llm-gateway/review-keys",
    },
    RouteSpec {
        method: "GET",
        path: "/admin/llm-gateway/sponsor-requests",
    },
    RouteSpec {
        method: "POST",
        path: "/admin/llm-gateway/sponsor-requests/{request_id}/approve",
    },
    RouteSpec {
        method: "DELETE",
        path: "/admin/llm-gateway/sponsor-requests/{request_id}",
    },
    RouteSpec {
        method: "GET",
        path: "/admin/llm-access/usage-journal/status",
    },
    RouteSpec {
        method: "GET|POST",
        path: "/admin/kiro-gateway/account-groups",
    },
    RouteSpec {
        method: "PATCH|DELETE",
        path: "/admin/kiro-gateway/account-groups/{group_id}",
    },
    RouteSpec {
        method: "GET|POST",
        path: "/admin/kiro-gateway/keys",
    },
    RouteSpec {
        method: "PATCH|DELETE",
        path: "/admin/kiro-gateway/keys/{key_id}",
    },
    RouteSpec {
        method: "GET",
        path: "/admin/kiro-gateway/usage",
    },
    RouteSpec {
        method: "GET",
        path: "/admin/kiro-gateway/usage/{event_id}",
    },
    RouteSpec {
        method: "GET",
        path: "/admin/kiro-gateway/accounts/statuses",
    },
    RouteSpec {
        method: "GET|POST",
        path: "/admin/kiro-gateway/accounts",
    },
    RouteSpec {
        method: "POST",
        path: "/admin/kiro-gateway/accounts/import-local",
    },
    RouteSpec {
        method: "POST",
        path: "/admin/kiro-gateway/accounts/import-auth",
    },
    RouteSpec {
        method: "PATCH|DELETE",
        path: "/admin/kiro-gateway/accounts/{name}",
    },
    RouteSpec {
        method: "GET|POST",
        path: "/admin/kiro-gateway/accounts/{name}/balance",
    },
    RouteSpec {
        method: "POST",
        path: "/admin/kiro-gateway/accounts/{name}/probe-model",
    },
];

/// Return whether a path is owned by `llm-access`.
pub fn is_llm_access_path(path: &str) -> bool {
    path == "/healthz"
        || path == "/version"
        || path.starts_with("/v1/")
        || path.starts_with("/cc/v1/")
        || path.starts_with("/api/llm-gateway/")
        || path.starts_with("/api/kiro-gateway/")
        || path.starts_with("/api/llm-access/")
        || path.starts_with("/admin/llm-access/")
        || path.starts_with("/admin/llm-gateway/")
        || path.starts_with("/admin/kiro-gateway/")
}

/// Return the provider/protocol contract for provider data-plane routes.
pub fn provider_route_requirement(path: &str) -> Option<ProviderRouteRequirement> {
    match canonical_kiro_path(path) {
        "/v1/messages" | "/v1/messages/count_tokens" | "/v1/models"
        | "/cc/v1/messages" | "/cc/v1/messages/count_tokens" => Some(KIRO_ANTHROPIC_ROUTE),
        "/v1/responses" => Some(KIRO_RESPONSES_ROUTE),
        _ => None,
    }
}

/// Whether this request uses the Kiro Responses wire format.
pub fn is_responses_path(path: &str) -> bool {
    canonical_kiro_path(path) == "/v1/responses"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn advertised_inference_paths_are_scoped_to_kiro_and_match_the_wire_format() {
        for route in PUBLIC_PROVIDER_ROUTES
            .iter()
            .filter(|route| route.path.contains("/v1/"))
        {
            let contract =
                provider_route_requirement(route.path).expect("declared data-plane route");
            assert_eq!(contract.provider_type, ProviderType::Kiro);
            assert_eq!(
                contract.protocol_family == ProtocolFamily::OpenAi,
                route.path.ends_with("/responses")
            );
        }
        for path in [
            "/api/llm-gateway/status",
            "/v1/responses/compact",
            "/v1/unknown",
            "/api/llm-gateway/cc/v1/messages",
            "/api/llm-access/api/kiro-gateway/v1/responses",
        ] {
            assert_eq!(provider_route_requirement(path), None);
        }
    }
}
