//! A gateway liveness check has no provider, capability claim or model cost.
//! Match the original wire body, before any system or tool fields can be lost.
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::Response,
};
use llm_access_core::{
    store::AuthenticatedKey,
    usage::{UsageBody, UsageEvent},
};
use llm_access_kiro::anthropic::types::MessagesRequest;
use serde_json::{json, Value};

use super::{
    kiro_protocol::normalized_kiro_messages_path,
    limiter::{kiro_key_limit_response, try_acquire_key_permit},
    usage_meta::{capture_error_message, merge_routing_diagnostics_json},
    ProviderDispatchDeps, ProviderUsageMetadata,
};
use crate::moderation::{
    moderation_blocked_message, screen_key_moderation, ModerationRequest, ModerationScreening,
    MODERATION_PROVIDER_KIRO,
};

const MAX_BYTES: usize = 8192;

fn text(value: &Value, responses: bool) -> Option<&str> {
    if let Some(s) = value.as_str() {
        return Some(s);
    }
    let [part] = value.as_array()?.as_slice() else { return None };
    if part.as_object()?.len() != 2 || part["type"] != if responses { "input_text" } else { "text" }
    {
        return None;
    }
    part["text"].as_str()
}

fn message(value: &Value, responses: bool) -> Option<&str> {
    if responses && value.is_string() {
        return value.as_str();
    }
    let [item] = value.as_array()?.as_slice() else { return None };
    if item["role"] != "user"
        || !item.as_object()?.keys().all(|key| {
            matches!(key.as_str(), "role" | "content")
                || (responses && key == "type" && item[key] == "message")
        })
    {
        return None;
    }
    text(&item["content"], responses)
}

fn matches_probe(body: &[u8], responses: bool) -> bool {
    if body.is_empty() || body.len() > MAX_BYTES {
        return false;
    }
    let Ok(Value::Object(fields)) = serde_json::from_slice(body) else { return false };
    let input = if responses { "input" } else { "messages" };
    if !fields
        .get(input)
        .and_then(|v| message(v, responses))
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("ping"))
        || !fields.contains_key("model")
    {
        return false;
    }
    fields.iter().all(|(k, v)| match k.as_str() {
        "model" => v.as_str().is_some_and(|s| {
            s.len() <= 256 && !s.trim().is_empty() && !s.chars().any(char::is_control)
        }),
        key if key == input => true,
        "stream" => v.is_boolean(),
        "max_tokens" => matches!(v.as_i64(), Some(1..=2_147_483_647)),
        "max_output_tokens" if responses => matches!(v.as_i64(), Some(1..=2_147_483_647)),
        "temperature" => v.as_f64().is_some_and(|f| (0.0..=2.0).contains(&f)),
        "top_p" => v.as_f64().is_some_and(|f| (0.0..=1.0).contains(&f)),
        "top_k" if !responses => v.as_u64().is_some(),
        "store" if responses => v == false,
        "tools" | "stop_sequences" => v.as_array().is_some_and(Vec::is_empty),
        "system" | "instructions" => {
            v.as_str().is_some_and(|s| s.trim().is_empty())
                || v.as_array().is_some_and(Vec::is_empty)
        },
        "metadata" => v.as_object().is_some_and(|m| {
            m.iter().all(|(name, val)| {
                matches!(name.as_str(), "user_id" | "session_id" | "conversation_id")
                    && val.is_string()
            })
        }),
        _ => false,
    })
}

pub(super) struct Probe {
    body: Bytes,
    payload: MessagesRequest,
}

impl Probe {
    pub(super) fn parse(original: Option<&Bytes>, messages: &Bytes, limit: usize) -> Option<Self> {
        if messages.len() > limit.min(MAX_BYTES)
            || !matches_probe(original.unwrap_or(messages), original.is_some())
        {
            return None;
        }
        let mut payload: MessagesRequest = serde_json::from_slice(messages).ok()?;
        super::kiro_model::apply_kiro_session_envelope(&mut payload, messages);
        Some(Self {
            body: messages.clone(),
            payload,
        })
    }

    /// None hands policy-sensitive requests back to the normal dispatcher.
    pub(super) async fn answer(
        self,
        key: &AuthenticatedKey,
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
        deps: &ProviderDispatchDeps,
    ) -> Option<Response> {
        let endpoint = normalized_kiro_messages_path(uri.path())?;
        if deps
            .kiro_model_registry
            .resolve(&self.payload.model)
            .is_some_and(|m| !m.enabled)
        {
            return None;
        }
        let mut meta = ProviderUsageMetadata::from_request_parts(method, uri, headers, &deps.geoip)
            .await
            .with_request_activity(deps.request_activity.clone(), &key.key_id)
            .with_request_body(&self.body, 0);
        let session = super::kiro_model::resolve_kiro_request_session(
            headers,
            self.payload.metadata.as_ref(),
        );
        let screening = screen_key_moderation(
            true,
            &deps.moderation_gate,
            ModerationRequest {
                provider: MODERATION_PROVIDER_KIRO,
                key,
                session_id: Some(&session.conversation_id),
                endpoint,
                model: &self.payload.model,
                headers,
                body: &self.body,
                client_ip: &meta.client_ip,
            },
            || "ping".to_owned(),
        );
        let denied = match screening {
            ModerationScreening::Allow | ModerationScreening::Clear(_) => None,
            ModerationScreening::ExistingBlock {
                review_id,
            } => Some(moderation_blocked_message(&review_id)),
            ModerationScreening::Review(_) => return None,
        };
        let _permit = match try_acquire_key_permit(
            &deps.request_limiter,
            key,
            key.request_max_concurrency,
            key.request_min_start_interval_ms,
        ) {
            Ok(p) => p,
            Err(rejection) => return Some(kiro_key_limit_response(&rejection)),
        };
        let stream = self.payload.stream;
        let model = self.payload.model;
        meta.last_message_content = Some("ping".into());
        let response = if let Some(reason) = denied {
            meta.mark_session_blocked();
            capture_error_message(&mut meta, &reason);
            super::kiro_error::kiro_json_error(StatusCode::FORBIDDEN, "permission_error", &reason)
        } else {
            super::kiro_claude_auto::local_text_response(
                "ping",
                "pong",
                &model,
                stream,
                json!({
                    "input_tokens":0, "output_tokens":0, "cache_read_input_tokens":0, "cache_creation_input_tokens":0,
                }),
            )
        };
        let ok = response.status().is_success();
        merge_routing_diagnostics_json(&mut meta,&json!({
            "special_request_type":"local_ping",
            "local_ping":{"synthetic_response":ok,"upstream_called":false,"stream":stream,"usage_source":"local_zero"},
            "protocol_attempts":[],
        }).to_string());
        let event = UsageEvent {
            credit_usage: Some("0".into()),
            usage_missing: false,
            credit_usage_missing: false,
            client_request_body_json: (key.full_request_logging_enabled || !ok)
                .then(|| UsageBody::from_bytes(self.body)),
            response_body: (ok && key.full_request_logging_enabled).then(|| "pong".to_owned()),
            ..super::kiro_usage::kiro_usage_event_from_meta(
                key,
                None,
                endpoint,
                Some(model),
                response.status(),
                &meta,
            )
        };
        if let Err(error) = deps.control_store.apply_usage_rollup_owned(event).await {
            tracing::warn!(%error, "failed to persist local ping usage");
        }
        Some(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_standalone_liveness_check_matches() {
        let bare =
            json!({"model":"test","messages":[{"role":"user","content":"ping"}],"max_tokens":5});
        let matches = |v: &Value| {
            matches_probe(&serde_json::to_vec(v).expect("probe fixture encodes"), false)
        };
        assert!(matches(&bare));
        for (key, value) in [
            ("system", json!("Reply using a cipher")),
            ("instructions", json!("One word")),
            ("tools", json!([{"name":"ping"}])),
            ("tool_choice", json!({"type":"auto"})),
            ("thinking", json!({"type":"adaptive"})),
            ("stop_sequences", json!(["p"])),
            ("max_tokens", json!(0)),
            ("metadata", json!({"task":"probe"})),
            ("previous_response_id", json!("resp_previous")),
            ("stream", json!("true")),
            ("output_config", json!({"format":{"type":"json_schema"}})),
        ] {
            let mut input = bare.clone();
            input[key] = value;
            assert!(!matches(&input), "{key}");
        }
        for content in [
            json!("pong"),
            json!("ping server"),
            json!("ping?"),
            json!("ping\ncontinue"),
            json!([{"type":"text","text":"ping"},{"type":"image","source":{}}]),
            json!([{"type":"tool_result","content":"ping"}]),
        ] {
            let mut input = bare.clone();
            input["messages"][0]["content"] = content;
            assert!(!matches(&input));
        }
        let mut history = bare.clone();
        history["messages"]
            .as_array_mut()
            .expect("fixture history array")
            .insert(0, json!({"role":"assistant","content":"previous"}));
        assert!(!matches(&history));
        assert!(!matches_probe(
            br#"{"model":"m","input":"ping","previous_response_id":"resp_1"}"#,
            true
        ));
        assert!(!matches_probe(br#"{"model":"m","input":"ping","instructions":"a"}"#, true));
        assert!(!matches_probe(
            br#"{"model":"m","input":[{"type":"function_call_output","output":"ping"}]}"#,
            true
        ));
    }
}
