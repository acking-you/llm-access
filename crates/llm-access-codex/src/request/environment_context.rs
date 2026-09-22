//! Account-owned fallback environment injection for Codex Responses requests.

use std::time::SystemTime;

use axum::body::Bytes;
use llm_access_core::store::CodexDefaultEnvironment;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::native_responses::validate_responses_context_window;
use crate::{
    error::{bad_request, internal_error, CodexGatewayResult},
    models::codex_model_transport_profile,
    types::PreparedGatewayRequest,
};

const ENVIRONMENT_CONTEXT_OPEN_TAG: &str = "<environment_context>";
const ENVIRONMENT_CONTEXT_CLOSE_TAG: &str = "</environment_context>";

/// Result of checking or applying the account's fallback Codex environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodexEnvironmentContextOutcome {
    /// The request is not a normal Responses turn, for example compaction.
    NotApplicable,
    /// The client already supplied a complete native environment fragment.
    ClientProvided,
    /// A WebSocket continuation inherits context through
    /// `previous_response_id`.
    InheritedContinuation,
    /// The request had no context and the selected account had no fallback.
    MissingAccountDefault,
    /// The selected account's fallback was added to the upstream request.
    AccountDefaultInjected {
        /// Version of the applied account setting.
        version: u32,
        /// Stable SHA-256 fingerprint of the setting; raw paths are never
        /// logged.
        profile_hash: String,
    },
}

impl CodexEnvironmentContextOutcome {
    /// Stable diagnostic label for the source of the effective context.
    pub const fn source(&self) -> &'static str {
        match self {
            Self::NotApplicable => "not_applicable",
            Self::ClientProvided => "client",
            Self::InheritedContinuation => "inherited_continuation",
            Self::MissingAccountDefault => "missing_account_default",
            Self::AccountDefaultInjected {
                ..
            } => "account_default",
        }
    }

    /// Account setting version when a fallback was injected.
    pub const fn profile_version(&self) -> Option<u32> {
        match self {
            Self::AccountDefaultInjected {
                version, ..
            } => Some(*version),
            _ => None,
        }
    }

    /// Account setting fingerprint when a fallback was injected.
    pub fn profile_hash(&self) -> Option<&str> {
        match self {
            Self::AccountDefaultInjected {
                profile_hash, ..
            } => Some(profile_hash),
            _ => None,
        }
    }
}

/// Add a selected account's fallback environment when the request has no
/// native Codex environment context.
///
/// The injected item is a separate user message, matching Codex's world-state
/// role and exact XML renderer. Client context and Responses WebSocket
/// continuation state always take precedence.
pub fn apply_account_default_environment(
    prepared: &mut PreparedGatewayRequest,
    environment: Option<&CodexDefaultEnvironment>,
    max_request_body_bytes: usize,
    now: SystemTime,
) -> CodexGatewayResult<CodexEnvironmentContextOutcome> {
    if prepared.upstream_path.split('?').next() != Some("/v1/responses") {
        return Ok(CodexEnvironmentContextOutcome::NotApplicable);
    }

    let mut value = serde_json::from_slice::<Value>(&prepared.request_body)
        .map_err(|err| internal_error("failed to decode normalized Codex request", err))?;
    let root = value.as_object_mut().ok_or_else(|| {
        internal_error("normalized Codex request is not an object", "invalid shape")
    })?;

    if has_environment_context(root.get("input")) {
        return Ok(CodexEnvironmentContextOutcome::ClientProvided);
    }
    if root
        .get("previous_response_id")
        .and_then(Value::as_str)
        .is_some_and(|value| !value.trim().is_empty())
    {
        return Ok(CodexEnvironmentContextOutcome::InheritedContinuation);
    }
    let Some(environment) = environment else {
        return Ok(CodexEnvironmentContextOutcome::MissingAccountDefault);
    };
    environment
        .validate()
        .map_err(|err| internal_error("invalid account default Codex environment", err))?;

    let rendered = render_environment_context(environment, now)?;
    let input = root
        .get_mut("input")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| {
            internal_error("normalized Codex request input is not an array", "invalid shape")
        })?;
    let insertion_index = input
        .iter()
        .take_while(|item| is_leading_developer_item(item))
        .count();
    input.insert(
        insertion_index,
        json!({
            "type": "message",
            "role": "user",
            "content": [{
                "type": "input_text",
                "text": rendered,
            }],
        }),
    );

    let profile = prepared
        .model
        .as_deref()
        .map(codex_model_transport_profile)
        .transpose()
        .map_err(|err| internal_error("failed to load Codex model profile", err))?
        .flatten();
    validate_responses_context_window(root, profile.as_deref())?;
    let request_body = serde_json::to_vec(&value)
        .map_err(|err| internal_error("failed to encode Codex environment context", err))?;
    if request_body.len() > max_request_body_bytes {
        return Err(bad_request(&format!(
            "Codex request exceeds the {max_request_body_bytes}-byte limit after applying the \
             account default environment"
        )));
    }
    prepared.request_body = Bytes::from(request_body);

    Ok(CodexEnvironmentContextOutcome::AccountDefaultInjected {
        version: environment.version,
        profile_hash: environment_profile_hash(environment)?,
    })
}

fn has_environment_context(input: Option<&Value>) -> bool {
    match input {
        Some(Value::String(text)) => matches_environment_context(text),
        Some(Value::Array(items)) => items.iter().any(|item| {
            item.get("role").and_then(Value::as_str) == Some("user")
                && message_content_has_environment_context(item.get("content"))
        }),
        _ => false,
    }
}

fn message_content_has_environment_context(content: Option<&Value>) -> bool {
    match content {
        Some(Value::String(text)) => matches_environment_context(text),
        Some(Value::Array(parts)) => parts.iter().any(input_text_has_environment_context),
        Some(part @ Value::Object(_)) => input_text_has_environment_context(part),
        _ => false,
    }
}

fn input_text_has_environment_context(part: &Value) -> bool {
    part.get("type").and_then(Value::as_str) == Some("input_text")
        && part
            .get("text")
            .and_then(Value::as_str)
            .is_some_and(matches_environment_context)
}

/// Keep this recognition behavior aligned with Codex's
/// `context_fragments::matches_marked_text`: trim outer whitespace and compare
/// only the complete, case-insensitive start/end markers.
fn matches_environment_context(text: &str) -> bool {
    let trimmed = text.trim_start();
    let starts_with_marker = trimmed
        .get(..ENVIRONMENT_CONTEXT_OPEN_TAG.len())
        .is_some_and(|candidate| candidate.eq_ignore_ascii_case(ENVIRONMENT_CONTEXT_OPEN_TAG));
    let trimmed = trimmed.trim_end();
    let ends_with_marker = trimmed
        .get(
            trimmed
                .len()
                .saturating_sub(ENVIRONMENT_CONTEXT_CLOSE_TAG.len())..,
        )
        .is_some_and(|candidate| candidate.eq_ignore_ascii_case(ENVIRONMENT_CONTEXT_CLOSE_TAG));
    starts_with_marker && ends_with_marker
}

fn is_leading_developer_item(item: &Value) -> bool {
    item.get("type").and_then(Value::as_str) == Some("additional_tools")
        || item.get("role").and_then(Value::as_str) == Some("developer")
}

fn render_environment_context(
    environment: &CodexDefaultEnvironment,
    now: SystemTime,
) -> CodexGatewayResult<String> {
    let current_date = environment
        .current_date_at(now)
        .map_err(|err| internal_error("failed to resolve account environment date", err))?;
    let mut rendered = String::from("<environment_context>\n");
    push_text_element(&mut rendered, "cwd", &environment.cwd, "  ");
    push_text_element(&mut rendered, "shell", &environment.shell, "  ");
    push_text_element(&mut rendered, "current_date", &current_date, "  ");
    push_text_element(&mut rendered, "timezone", &environment.timezone, "  ");
    rendered.push_str("  <filesystem><workspace_roots>");
    for root in &environment.workspace_roots {
        rendered.push_str("<root>");
        push_xml_escaped_text(&mut rendered, root);
        rendered.push_str("</root>");
    }
    rendered.push_str(
        "</workspace_roots><permission_profile type=\"external\"><file_system type=\"external\" \
         /></permission_profile></filesystem>\n",
    );
    rendered.push_str(ENVIRONMENT_CONTEXT_CLOSE_TAG);
    Ok(rendered)
}

fn push_text_element(rendered: &mut String, name: &str, value: &str, indent: &str) {
    rendered.push_str(indent);
    rendered.push('<');
    rendered.push_str(name);
    rendered.push('>');
    push_xml_escaped_text(rendered, value);
    rendered.push_str("</");
    rendered.push_str(name);
    rendered.push_str(">\n");
}

fn push_xml_escaped_text(rendered: &mut String, value: &str) {
    for ch in value.chars() {
        match ch {
            '&' => rendered.push_str("&amp;"),
            '<' => rendered.push_str("&lt;"),
            '>' => rendered.push_str("&gt;"),
            '"' => rendered.push_str("&quot;"),
            '\'' => rendered.push_str("&apos;"),
            _ => rendered.push(ch),
        }
    }
}

fn environment_profile_hash(environment: &CodexDefaultEnvironment) -> CodexGatewayResult<String> {
    let bytes = serde_json::to_vec(environment)
        .map_err(|err| internal_error("failed to fingerprint account environment", err))?;
    let digest = Sha256::digest(bytes);
    Ok(digest.iter().map(|byte| format!("{byte:02x}")).collect())
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use axum::{
        body::Bytes,
        http::{Method, StatusCode},
    };
    use llm_access_core::store::CodexDefaultEnvironment;
    use serde_json::{json, Value};

    use super::{apply_account_default_environment, CodexEnvironmentContextOutcome};
    use crate::types::{GatewayResponseAdapter, PreparedGatewayRequest};

    fn environment() -> CodexDefaultEnvironment {
        CodexDefaultEnvironment::virtual_workspace("ws-a1b2c3", "Asia/Singapore")
            .expect("fixture environment should be valid")
    }

    fn prepared(body: Value) -> PreparedGatewayRequest {
        PreparedGatewayRequest {
            original_path: "/v1/responses".to_string(),
            upstream_path: "/v1/responses".to_string(),
            method: Method::POST,
            client_request_body: None,
            request_body: Bytes::from(serde_json::to_vec(&body).expect("serialize fixture")),
            model: Some("gpt-5.5".to_string()),
            client_visible_model: None,
            wants_stream: true,
            force_upstream_stream: false,
            content_type: "application/json".to_string(),
            response_adapter: GatewayResponseAdapter::Responses,
            use_responses_lite: false,
            thread_anchor: None,
            resolved_session_id: None,
            resolved_session_source: None,
            upstream_session_id: None,
            upstream_identity_headers: None,
            strip_account_bound_turn_state: false,
            account_identity_restore_map: Default::default(),
            forked_from_thread_id: None,
            affinity_thread_id: None,
            affinity_parent_thread_id: None,
            tool_name_restore_map: Default::default(),
            billable_multiplier: 1,
            last_message_content: None,
            guardian_role: None,
        }
    }

    fn input_texts(prepared: &PreparedGatewayRequest) -> Vec<String> {
        let body: Value = serde_json::from_slice(&prepared.request_body).expect("request JSON");
        body["input"]
            .as_array()
            .expect("input array")
            .iter()
            .filter_map(|item| {
                item.get("content")?
                    .as_array()?
                    .first()?
                    .get("text")?
                    .as_str()
                    .map(ToString::to_string)
            })
            .collect()
    }

    #[test]
    fn injects_native_environment_after_lite_prefix() {
        let mut request = prepared(json!({
            "model": "gpt-5.5",
            "input": [
                {"type": "additional_tools", "role": "developer", "tools": []},
                {"type": "message", "role": "developer", "content": [{"type": "input_text", "text": "managed"}]},
                {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "hello"}]}
            ]
        }));
        let now = UNIX_EPOCH + Duration::from_secs(1_704_067_200);

        let outcome =
            apply_account_default_environment(&mut request, Some(&environment()), 1024 * 1024, now)
                .expect("environment injection");

        assert!(matches!(outcome, CodexEnvironmentContextOutcome::AccountDefaultInjected {
            version: 1,
            ..
        }));
        let body: Value = serde_json::from_slice(&request.request_body).expect("request JSON");
        assert_eq!(body["input"][0]["type"], "additional_tools");
        assert_eq!(body["input"][1]["role"], "developer");
        assert_eq!(body["input"][2]["role"], "user");
        assert_eq!(body["input"][3]["content"][0]["text"], "hello");
        assert_eq!(
            input_texts(&request)[1],
            "<environment_context>\n  <cwd>/workspace/ws-a1b2c3</cwd>\n  <shell>bash</shell>\n  \
             <current_date>2024-01-01</current_date>\n  <timezone>Asia/Singapore</timezone>\n  \
             <filesystem><workspace_roots><root>/workspace/ws-a1b2c3</root></\
             workspace_roots><permission_profile type=\"external\"><file_system type=\"external\" \
             /></permission_profile></filesystem>\n</environment_context>"
        );
    }

    #[test]
    fn complete_client_fragment_wins_case_insensitively() {
        let mut request = prepared(json!({
            "model": "gpt-5.5",
            "input": [{
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "  <ENVIRONMENT_CONTEXT>\n<x />\n</ENVIRONMENT_CONTEXT>  "}]
            }]
        }));

        let outcome = apply_account_default_environment(
            &mut request,
            Some(&environment()),
            1024 * 1024,
            SystemTime::now(),
        )
        .expect("context detection");

        assert_eq!(outcome, CodexEnvironmentContextOutcome::ClientProvided);
        assert_eq!(input_texts(&request).len(), 1);
    }

    #[test]
    fn mere_marker_mention_does_not_suppress_injection() {
        let mut request = prepared(json!({
            "model": "gpt-5.5",
            "input": [{
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "Explain <environment_context> please"}]
            }]
        }));

        let outcome = apply_account_default_environment(
            &mut request,
            Some(&environment()),
            1024 * 1024,
            SystemTime::now(),
        )
        .expect("environment injection");

        assert_eq!(outcome.source(), "account_default");
        assert_eq!(input_texts(&request).len(), 2);
    }

    #[test]
    fn websocket_continuation_inherits_context() {
        let mut request = prepared(json!({
            "model": "gpt-5.5",
            "previous_response_id": "resp_123",
            "input": [{
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "next"}]
            }]
        }));

        let outcome = apply_account_default_environment(
            &mut request,
            Some(&environment()),
            1024 * 1024,
            SystemTime::now(),
        )
        .expect("continuation handling");

        assert_eq!(outcome, CodexEnvironmentContextOutcome::InheritedContinuation);
        assert_eq!(input_texts(&request).len(), 1);
    }

    #[test]
    fn reports_missing_account_default_without_mutating_request() {
        let mut request = prepared(json!({
            "model": "gpt-5.5",
            "input": [{
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "hello"}]
            }]
        }));
        let original = request.request_body.clone();

        let outcome =
            apply_account_default_environment(&mut request, None, 1024 * 1024, SystemTime::now())
                .expect("missing default handling");

        assert_eq!(outcome, CodexEnvironmentContextOutcome::MissingAccountDefault);
        assert_eq!(request.request_body, original);
    }

    #[test]
    fn compact_requests_are_not_modified() {
        let mut request = prepared(json!({"model": "gpt-5.5", "input": []}));
        request.upstream_path = "/v1/responses/compact".to_string();
        let original = request.request_body.clone();

        let outcome = apply_account_default_environment(
            &mut request,
            Some(&environment()),
            1024 * 1024,
            SystemTime::now(),
        )
        .expect("compact handling");

        assert_eq!(outcome, CodexEnvironmentContextOutcome::NotApplicable);
        assert_eq!(request.request_body, original);
    }

    #[test]
    fn escapes_xml_text_from_custom_virtual_paths() {
        let custom = CodexDefaultEnvironment {
            version: 1,
            cwd: "/workspace/ws-&<>".to_string(),
            workspace_roots: vec!["/workspace/ws-&<>".to_string()],
            shell: "bash".to_string(),
            timezone: "UTC".to_string(),
        }
        .normalized()
        .expect("custom virtual path");
        let mut request = prepared(json!({
            "model": "gpt-5.5",
            "input": [{"role": "user", "content": [{"type": "input_text", "text": "hello"}]}]
        }));

        apply_account_default_environment(
            &mut request,
            Some(&custom),
            1024 * 1024,
            SystemTime::now(),
        )
        .expect("escaped environment injection");

        let rendered = &input_texts(&request)[0];
        assert!(rendered.contains("<cwd>/workspace/ws-&amp;&lt;&gt;</cwd>"));
        assert!(rendered.contains("<root>/workspace/ws-&amp;&lt;&gt;</root>"));
    }

    #[test]
    fn revalidates_body_limit_after_injection_without_mutating_on_error() {
        let mut request = prepared(json!({
            "model": "gpt-5.5",
            "input": [{"role": "user", "content": [{"type": "input_text", "text": "hello"}]}]
        }));
        let original = request.request_body.clone();

        let error = apply_account_default_environment(
            &mut request,
            Some(&environment()),
            original.len() + 1,
            SystemTime::now(),
        )
        .expect_err("injected request should exceed the limit");

        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(request.request_body, original);
    }
}
