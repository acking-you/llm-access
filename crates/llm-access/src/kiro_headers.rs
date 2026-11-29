use anyhow::anyhow;
use llm_access_kiro::{
    auth_file::{
        KiroAuthRecord, DEFAULT_KAS_VERSION, DEFAULT_KIRO_VERSION, DEFAULT_NODE_VERSION,
        DEFAULT_SYSTEM_VERSION,
    },
    machine_id,
};

#[derive(Clone, Copy)]
pub(crate) enum KiroAwsService {
    Runtime,
    ControlPlane,
    CodeWhispererRuntime,
}

impl KiroAwsService {
    fn api_name(self) -> &'static str {
        match self {
            Self::Runtime => "kiroruntime",
            Self::ControlPlane => "kirocontrolplanebearer",
            Self::CodeWhispererRuntime => "codewhispererruntime",
        }
    }
}

pub(crate) struct KiroHeaderConfig<'a> {
    pub upstream_host: &'a str,
    pub access_token: &'a str,
    pub service: KiroAwsService,
    pub client_version: &'a str,
    pub sdk_request: &'a str,
    pub content_type: Option<&'a str>,
    pub accept: Option<&'a str>,
    pub connection_close: bool,
    pub agent_mode: Option<&'a str>,
    pub include_opt_out: bool,
    pub runtime: Option<&'a KiroRuntimeHeaders>,
}

/// Per-command protocol state; all transport retries share the invocation ID.
pub(crate) struct KiroRuntimeHeaders {
    pub invocation_id: String,
    pub create_response: bool,
    pub attempt: usize,
    pub max_attempts: usize,
    pub refactored_user_agent: bool,
    pub client_attribution: String,
    pub agent_mode: &'static str,
    pub mode_identifier: Option<&'static str>,
}

struct KiroUserAgents {
    x_amz_user_agent: String,
    user_agent: String,
}

pub(crate) fn add_kiro_headers(
    mut request: reqwest::RequestBuilder,
    auth: &KiroAuthRecord,
    config: KiroHeaderConfig<'_>,
) -> anyhow::Result<reqwest::RequestBuilder> {
    let machine_id = machine_id::generate_from_auth(auth)
        .ok_or_else(|| anyhow!("failed to derive kiro machine id"))?;
    let user_agents = kiro_user_agents(
        config.service,
        config.client_version,
        &machine_id,
        config
            .runtime
            .is_some_and(|runtime| runtime.refactored_user_agent),
    );

    if let Some(content_type) = config.content_type {
        request = request.header(reqwest::header::CONTENT_TYPE, content_type);
    }
    if let Some(accept) = config.accept {
        request = request.header(reqwest::header::ACCEPT, accept);
    }
    if config.connection_close {
        request = request.header(reqwest::header::CONNECTION, "close");
    }
    if let Some(agent_mode) = config.agent_mode {
        request = request.header("x-amzn-kiro-agent-mode", agent_mode);
    }
    if config.include_opt_out {
        request = request.header("x-amzn-codewhisperer-optout", "true");
    }
    let token_type = match auth.auth_method() {
        "external_idp" => Some("EXTERNAL_IDP"),
        "idc" | "IdC" => Some("SSO_OIDC"),
        "machine_token" => Some("KIRO_MACHINE_TOKEN"),
        "api_key" => Some("API_KEY"),
        _ => None,
    };
    if let Some(token_type) = token_type {
        request = request.header("TokenType", token_type);
    }
    if auth
        .provider
        .as_deref()
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("internal"))
    {
        request = request.header("redirect-for-internal", "true");
    }

    let invocation_id;
    if let Some(runtime) = config.runtime {
        invocation_id = runtime.invocation_id.clone();
        request = request
            .header("x-kiro-attempt", format!("{};max={}", runtime.attempt, runtime.max_attempts))
            .header("x-amzn-kiro-client-attribution", &runtime.client_attribution);
    } else {
        invocation_id = uuid::Uuid::new_v4().to_string();
    }
    Ok(request
        .header("x-amz-user-agent", user_agents.x_amz_user_agent)
        .header(reqwest::header::USER_AGENT, user_agents.user_agent)
        .header("host", config.upstream_host)
        .header("amz-sdk-invocation-id", invocation_id)
        .header("amz-sdk-request", config.sdk_request)
        .header("authorization", format!("Bearer {}", config.access_token)))
}

fn kiro_user_agents(
    service: KiroAwsService,
    client_version: &str,
    machine_id: &str,
    refactored: bool,
) -> KiroUserAgents {
    // Match the IDE's SDK escapeUserAgent output. The desktop usage/profile
    // client receives "KiroIDE <version> <machine>" directly. The agent appends
    // KAS before SDK escaping; only the refactored form splits into UA tuples.
    let custom = if matches!(service, KiroAwsService::CodeWhispererRuntime) {
        format!("KiroIDE-{DEFAULT_KIRO_VERSION}-{machine_id}")
    } else if refactored {
        format!(
            "KiroIDE/{DEFAULT_KIRO_VERSION} KAS/{DEFAULT_KAS_VERSION} os/linux \
             md/appVersion-{DEFAULT_KIRO_VERSION}"
        )
    } else {
        format!("KiroIDE-{DEFAULT_KIRO_VERSION}-{machine_id}-KAS/{DEFAULT_KAS_VERSION}")
    };
    KiroUserAgents {
        x_amz_user_agent: format!("aws-sdk-js/{client_version} {custom}"),
        user_agent: format!(
            "aws-sdk-js/{client_version} ua/2.1 os/{DEFAULT_SYSTEM_VERSION} lang/js \
             md/nodejs#{DEFAULT_NODE_VERSION} api/{}#{client_version} {custom}",
            service.api_name(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use llm_access_kiro::auth_file::KiroAuthRecord;

    #[test]
    fn legacy_and_refactored_user_agents_match_kiro_1_5_49() {
        for service in [super::KiroAwsService::Runtime, super::KiroAwsService::ControlPlane] {
            for (refactored, custom) in [
                (false, "KiroIDE-1.5.49-test-machine-KAS/0.66.123-hotfix.2"),
                (true, "KiroIDE/1.5.49 KAS/0.66.123-hotfix.2 os/linux md/appVersion-1.5.49"),
            ] {
                let agents = super::kiro_user_agents(service, "1.0.0", "test-machine", refactored);
                assert_eq!(agents.x_amz_user_agent, format!("aws-sdk-js/1.0.0 {custom}"));
                assert!(agents.user_agent.contains("md/nodejs#24.22.3"));
                assert!(agents.user_agent.ends_with(custom));
                assert_eq!(agents.user_agent.matches("KAS/").count(), 1);
            }
        }
        let agents = super::kiro_user_agents(
            super::KiroAwsService::CodeWhispererRuntime,
            "1.0.0",
            "test-machine",
            false,
        );
        assert_eq!(agents.x_amz_user_agent, "aws-sdk-js/1.0.0 KiroIDE-1.5.49-test-machine");
        assert!(!agents.user_agent.contains("KAS/"));
    }

    #[test]
    fn external_idp_internal_headers_are_detected_from_auth_record() {
        let mut auth = KiroAuthRecord {
            auth_method: Some("external_idp".to_string()),
            provider: Some("Internal".to_string()),
            machine_id: Some("a".repeat(64)),
            ..Default::default()
        };
        auth = auth.canonicalize();

        let request = super::add_kiro_headers(
            reqwest::Client::new().get("http://127.0.0.1:19090/test"),
            &auth,
            super::KiroHeaderConfig {
                upstream_host: "127.0.0.1:19090",
                access_token: "token",
                service: super::KiroAwsService::Runtime,
                client_version: "1.0.0",
                sdk_request: "attempt=1; max=1",
                content_type: None,
                accept: None,
                connection_close: false,
                agent_mode: None,
                include_opt_out: false,
                runtime: None,
            },
        )
        .expect("headers");
        let built = request.build().expect("request");

        assert_eq!(
            built
                .headers()
                .get("TokenType")
                .and_then(|v| v.to_str().ok()),
            Some("EXTERNAL_IDP")
        );
        assert_eq!(
            built
                .headers()
                .get("redirect-for-internal")
                .and_then(|v| v.to_str().ok()),
            Some("true")
        );
    }
}
