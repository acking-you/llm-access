//! A native CreateResponse size rejection can occur well below the token
//! budget. No local size threshold is inferred from this response.
use std::sync::Arc;

use llm_access_kiro::{
    budget_compaction::measure,
    cache_sim::KiroCacheSimulator,
    canonical::{generate, Compiled, Conversation, Media, Protocol, Turn, UserPart},
    request_limits::MAX_INPUT_CONTENT_CHARS,
};
use serde::Deserialize;
use serde_json::json;

use super::{
    super::KiroCacheContext, build_kiro_cache_context, merge_routing_diagnostics_json,
    KiroRouteFailure, KiroRouteFailureKind, ProviderKiroRoute, ProviderUsageMetadata,
    SameAccountRetryReason, StatusCode,
};

const MESSAGE: &str =
    "The inference request is too large. Reduce the input or conversation history.";
const OMITTED: &str = "[Older image omitted by key policy.]";

/// Match the normalized, pre-generation validation error only. Ambiguous
/// errors, any receipt, a named parameter, and accepted streams never qualify.
pub(super) fn rejected(failure: &KiroRouteFailure, request: &Compiled) -> bool {
    request.plan().protocol == Protocol::Responses
        && failure.status == StatusCode::BAD_REQUEST
        && matches!(failure.kind, KiroRouteFailureKind::Fatal)
        && !failure.auth_refresh_failure
        && failure.runtime_failure.is_none()
        && exact_rejection(&failure.body)
}

fn exact_rejection(bytes: &[u8]) -> bool {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Envelope<'a> {
        #[serde(rename = "__type")]
        kind: &'a str,
        message: &'a str,
        #[serde(rename = "createResponseError", borrow)]
        error: Detail<'a>,
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Detail<'a> {
        #[serde(rename = "type")]
        kind: &'a str,
        message: &'a str,
        code: Option<()>,
        param: Option<()>,
    }

    bytes.len() <= 2048
        && matches!(
            serde_json::from_slice::<Envelope<'_>>(bytes),
            Ok(Envelope {
                kind: "ValidationException",
                message: MESSAGE,
                error: Detail {
                    kind: "invalid_request",
                    message: MESSAGE,
                    code: None,
                    param: None
                }
            })
        )
}

#[derive(Default)]
struct Images {
    count: usize,
    encoded_bytes: usize,
}

fn images<'a>(parts: impl IntoIterator<Item = &'a UserPart>) -> Images {
    let mut totals = Images::default();
    for part in parts {
        let attachments: &[Media] = match part {
            UserPart::Media(m) => std::slice::from_ref(m),
            UserPart::Output(o) => &o.media,
            UserPart::Text(_) => continue,
        };
        for media in attachments {
            if let Media::Image(img) = media {
                totals.count += 1;
                totals.encoded_bytes += img.source.bytes.len();
            }
        }
    }
    totals
}

fn historical_images(c: &Conversation) -> Images {
    images(
        c.history
            .iter()
            .filter_map(|turn| match turn {
                Turn::User(parts) => Some(parts),
                Turn::Assistant(_) => None,
            })
            .flatten(),
    )
}

/// Trim the image payload from history only, oldest first. Keep the
/// user's latest turn (including all parallel results) completely intact.
fn reduce(c: &mut Conversation, mut remaining: usize) -> usize {
    let mut removed = 0;
    let mut omit = |m: &Media| {
        let Media::Image(img) = m else { return false };
        if remaining == 0 || img.source.bytes.is_empty() {
            return false;
        }
        remaining = remaining.saturating_sub(img.source.bytes.len());
        removed += 1;
        true
    };
    for turn in &mut c.history {
        let Turn::User(parts) = turn else { continue };
        for part in parts {
            match part {
                UserPart::Media(m) if omit(m) => *part = UserPart::Text(OMITTED.into()),
                UserPart::Output(o) => {
                    let before = o.media.len();
                    o.media.retain(|m| !omit(m));
                    if o.media.len() < before {
                        if !o.text.is_empty() {
                            o.text.push('\n');
                        }
                        o.text.push_str(OMITTED);
                    }
                },
                _ => {},
            }
        }
    }
    removed
}

pub(super) struct Retry {
    pub body: Compiled,
    pub cache: KiroCacheContext,
    pub tokens: i32,
}

pub(super) fn recover(
    enabled: bool,
    usage: &mut ProviderUsageMetadata,
    route: &ProviderKiroRoute,
    simulator: &KiroCacheSimulator,
    original: &Compiled,
    cache: &KiroCacheContext,
) -> Option<Retry> {
    let reason = SameAccountRetryReason::HistoryImages;
    if usage
        .retry
        .same_account_retry_reasons
        .iter()
        .any(|s| s == reason.as_str())
    {
        return None;
    }
    let mut detail = json!({"before_bytes": original.len(), "reason":"inference_too_large"});
    let prepared = if !enabled || usage.kiro_classifier_request {
        Err("disabled")
    } else if !usage.kiro_same_account_retry_available() {
        Err("limit")
    } else {
        prepare(route, simulator, original, cache, &mut detail)
    };
    detail["action"] = json!(match &prepared {
        Ok(_) => "retry",
        Err(reason) => reason,
    });
    merge_routing_diagnostics_json(usage, &json!({"kiro_size_recovery": detail}).to_string());
    let retry = prepared.ok()?;
    usage.record_kiro_same_account_retry(reason, std::time::Duration::ZERO);
    Some(retry)
}

fn prepare(
    route: &ProviderKiroRoute,
    simulator: &KiroCacheSimulator,
    original: &Compiled,
    cache: &KiroCacheContext,
    detail: &mut serde_json::Value,
) -> Result<Retry, &'static str> {
    let mut plan = original.plan().clone();
    let history = historical_images(&plan.conversation);
    let current = images(&plan.conversation.current);
    detail["history_images"] = json!(history.count);
    detail["current_images"] = json!(current.count);
    detail["history_image_encoded_bytes"] = json!(history.encoded_bytes);
    detail["current_image_encoded_bytes"] = json!(current.encoded_bytes);
    if history.encoded_bytes == 0 {
        return Err("no_history_images");
    }
    // We only get one retry. Halving just the old images barely changes the
    // payload when the latest parallel tool results dominate it. Aim for
    // half the combined image bytes without touching any current results.
    let target = (history.encoded_bytes + current.encoded_bytes)
        .div_ceil(2)
        .min(history.encoded_bytes);
    let removed = reduce(Arc::make_mut(&mut plan.conversation), target);
    let state =
        generate::project(&plan.conversation, plan.system_field, plan.thinking_prefix.as_deref());
    let system = plan
        .system_field
        .then_some(plan.conversation.instructions.as_deref())
        .flatten();
    let size = measure(&state, system, &plan.conversation.model).map_err(|_| "measurement")?;
    if size.input_content_chars > MAX_INPUT_CONTENT_CHARS {
        return Err("protected_content");
    }
    let mut next =
        build_kiro_cache_context(route, &state, simulator, system).map_err(|_| "projection")?;
    next.system_prompt_token_offset = cache.system_prompt_token_offset;
    next.credit_floor_burst = cache.credit_floor_burst.clone();
    let body = plan
        .compile(route.profile_arn.as_deref())
        .map_err(|_| "encode")?;
    if removed == 0 || body.len() >= original.len() {
        return Err("not_smaller");
    }
    detail["after_bytes"] = json!(body.len());
    detail["removed_images"] = json!(removed);
    detail["estimated_input_tokens"] = json!(size.estimated_input_tokens);
    Ok(Retry {
        body,
        cache: next,
        tokens: i32::try_from(size.estimated_input_tokens).unwrap_or(i32::MAX),
    })
}

#[cfg(test)]
mod tests {
    use llm_access_kiro::{
        canonical::Output,
        wire::{KiroDocument, KiroImage},
    };

    use super::*;

    #[test]
    fn size_retry_requires_specific_validation_without_a_receipt() {
        let valid = json!({"__type":"ValidationException","message":MESSAGE,
            "createResponseError":{"message":MESSAGE,"type":"invalid_request","code":null,"param":null}});
        let checked =
            |v: &serde_json::Value| exact_rejection(&serde_json::to_vec(v).expect("test fixture"));
        assert!(checked(&valid));
        for (path, value) in [
            ("/createResponseError/param", json!("tools")),
            ("/createResponseError/type", json!("permission")),
            ("/createResponseError/code", json!("bad_image")),
            ("/createResponseError/message", json!("bad input")),
            ("/message", json!("reduce input")),
            ("/__type", json!("InternalServerException")),
        ] {
            let mut invalid = valid.clone();
            *invalid.pointer_mut(path).expect("test fixture") = value;
            assert!(!checked(&invalid));
        }
        for path in ["", "/createResponseError"] {
            let mut invalid = valid.clone();
            invalid.pointer_mut(path).expect("test fixture")["usage"] = json!({"input_tokens":1});
            assert!(!checked(&invalid));
        }
        assert!(!exact_rejection(MESSAGE.as_bytes()));
        assert!(!exact_rejection(&[b' '; 2049]));
    }

    #[test]
    fn keeps_recent_images_documents_and_paired_parallel_outputs_in_place() {
        let media = |s: &str| Media::Image(KiroImage::from_base64("png", s));
        let result = |id: &str| {
            UserPart::Output(Output {
                id: id.into(),
                text: "tool response".into(),
                failed: true,
                media: vec![
                    Media::Document(KiroDocument::from_base64("report", "pdf", "data")),
                    media("1234"),
                ],
            })
        };
        let mut c = Conversation {
            history: vec![Turn::User(vec![
                UserPart::Media(media("01234567")),
                result("old"),
                UserPart::Media(media("0123456789")),
            ])],
            current: vec![result("pending-1"), result("pending-2")],
            ..Default::default()
        };
        assert_eq!(historical_images(&c).encoded_bytes, 22);
        assert_eq!(images(&c.current).encoded_bytes, 8);
        assert_eq!(reduce(&mut c, 11), 2);
        let Turn::User(history) = &c.history[0] else { panic!() };
        assert!(matches!(&history[0], UserPart::Text(t) if t==OMITTED));
        let UserPart::Output(o) = &history[1] else { panic!() };
        assert_eq!(o.id, "old");
        assert!(o.failed && o.text.starts_with("tool response") && o.text.ends_with(OMITTED));
        assert!(matches!(o.media.as_slice(), [Media::Document(_)]));
        assert_eq!(historical_images(&c).encoded_bytes, 10);
        for (i, v) in c.current.iter().enumerate() {
            let UserPart::Output(o) = v else { panic!() };
            assert_eq!(o.id, format!("pending-{}", i + 1));
            assert!(o.failed && o.text == "tool response" && o.media.len() == 2);
        }
    }
}
