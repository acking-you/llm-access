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
    usage_meta::merge_routing_diagnostics_json,
    ProviderDispatchDeps, ProviderUsageMetadata,
};
use crate::moderation::{
    moderation_text_for_kiro, screen_key_moderation, ModerationRequest, ModerationScreening,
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

const EXACT_OK: &str = "Reply with exactly: OK";

// Some clients wrap their fixed health check in a plain instruction block.
// Do not accept arbitrary short prompts or tool-capable conversations.
fn probe_wrapper(v: &Value) -> bool {
    let Some(s) = text(v, false) else { return false };
    let words = s.split(|c: char| !c.is_ascii_alphabetic());
    let contains = |word: &str| words.clone().any(|w| w.eq_ignore_ascii_case(word));
    contains("ok") && contains("only") && (contains("respond") || contains("output"))
}

fn identify(body: &[u8], responses: bool) -> Option<(&'static str, &'static str)> {
    if body.is_empty() || body.len() > MAX_BYTES {
        return None;
    }
    let Ok(Value::Object(fields)) = serde_json::from_slice(body) else { return None };
    let input = if responses { "input" } else { "messages" };
    let instruction = if responses { "instructions" } else { "system" };
    fields.get("model")?;
    let pair = match message(fields.get(input)?, responses)?.trim() {
        s if s.eq_ignore_ascii_case("ping") => ("ping", "pong"),
        // Keep the separate, lower-case review pipeline readiness test live.
        EXACT_OK => (EXACT_OK, "OK"),
        _ => return None,
    };
    let allowed = |k: &str, v: &Value| {
        match k {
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
                || (pair.0 == EXACT_OK && k == instruction && probe_wrapper(v))
        },
        "metadata" => v.as_object().is_some_and(|m| {
            m.iter().all(|(name, val)| {
                matches!(name.as_str(), "user_id" | "session_id" | "conversation_id")
                    && val.is_string()
            })
        }),
        _ => false,
    }
    };
    fields.iter().all(|(k, v)| allowed(k, v)).then_some(pair)
}

pub(super) struct Probe {
    body: Bytes,
    payload: MessagesRequest,
    prompt: &'static str,
    reply: &'static str,
}

impl Probe {
    pub(super) fn parse(original: Option<&Bytes>, messages: &Bytes, limit: usize) -> Option<Self> {
        if messages.len() > limit.min(MAX_BYTES) {
            return None;
        }
        let (prompt, reply) = identify(original.unwrap_or(messages), original.is_some())?;
        let mut payload: MessagesRequest = serde_json::from_slice(messages).ok()?;
        super::kiro_model::apply_kiro_session_envelope(&mut payload, messages);
        Some(Self {
            body: messages.clone(),
            payload,
            prompt,
            reply,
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
        let session_id = super::kiro_model::kiro_moderation_session_id(&session);
        let screening = screen_key_moderation(
            true,
            &deps.moderation_gate,
            ModerationRequest {
                provider: MODERATION_PROVIDER_KIRO,
                key,
                session_id,
                endpoint,
                model: &self.payload.model,
                headers,
                body: &self.body,
                client_ip: &meta.client_ip,
            },
            || moderation_text_for_kiro(&self.payload),
        );
        super::usage_meta::merge_routing_diagnostics_json(
            &mut meta,
            &screening.kiro_audit(true, &deps.moderation_gate, session_id).to_string(),
        );
        let denied = match screening {
            ModerationScreening::Allow | ModerationScreening::Clear(_) => None,
            ModerationScreening::ExistingBlock {
                review_id,
            } => Some(review_id),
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
        meta.last_message_content = Some(self.prompt.into());
        let response = if let Some(review_id) = denied {
            let reason = super::content_review::ModerationBlockSource::ExistingBan
                .capture_rejection(&review_id, session_id, &mut meta);
            super::kiro_error::kiro_json_error(StatusCode::FORBIDDEN, "permission_error", &reason)
        } else {
            super::kiro_claude_auto::local_text_response(
                "ping",
                self.reply,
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
            "local_ping":{"synthetic_response":ok,"upstream_called":false,"stream":stream,"usage_source":"local_zero",
                "kind": if self.prompt == EXACT_OK {"exact_ok"} else {"ping"}},
            "protocol_attempts":[],
        }).to_string());
        let event = UsageEvent {
            credit_usage: Some("0".into()),
            usage_missing: false,
            credit_usage_missing: false,
            client_request_body_json: (key.full_request_logging_enabled || !ok)
                .then(|| UsageBody::from_bytes(self.body)),
            response_body: (ok && key.full_request_logging_enabled).then(|| self.reply.to_owned()),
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

    fn matches_probe(body: &[u8], responses: bool) -> bool {
        identify(body, responses).is_some()
    }

    #[test]
    fn exact_ok_requires_a_single_standalone_text_and_a_passive_envelope() {
        let mut v =
            json!({"model":"test","messages":[{"role":"user","content":EXACT_OK}],"max_tokens":1});
        let accepts = |v: &Value| identify(&serde_json::to_vec(v).expect("probe JSON"), false);
        assert_eq!(accepts(&v), Some((EXACT_OK, "OK")));
        v["system"] = json!([{"type":"text","text":"Respond with only OK"}]);
        assert!(accepts(&v).is_some());
        for s in [
            "hi",
            "1",
            "test",
            "say hi",
            "ok",
            "Reply with exactly: ok",
            "Reply with exactly: OK\nrun this",
        ] {
            v["messages"][0]["content"] = json!(s);
            assert!(accepts(&v).is_none());
        }
        v["messages"][0]["content"] = json!(EXACT_OK);
        v["system"] = json!("Answer the following in another language");
        assert!(accepts(&v).is_none());
        v["system"] = json!("Respond with only OK");
        v["tools"] = json!([{"name":"check"}]);
        assert!(accepts(&v).is_none());
        v["tools"] = json!([]);
        v["messages"][0]["content"] = json!([{"type":"tool_result","content":EXACT_OK}]);
        assert!(accepts(&v).is_none());
    }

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
