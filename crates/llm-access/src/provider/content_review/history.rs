//! Short-lived evidence for the next Messages tool batch only. Never cache
//! admission, client data, reviewer prompts, or an allow for an entire session.
use std::{
    collections::VecDeque,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use axum::http::HeaderMap;
use llm_access_core::{moderation::ModerationMatcher, store::AuthenticatedKey};
use llm_access_handoff::{Ledger, ToolReply};
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::ReviewSignals;

const LIFETIME: Duration = Duration::from_secs(600);
const LIMIT: usize = 256;

#[derive(Clone, Default)]
pub(in crate::provider) struct History(Arc<Mutex<VecDeque<Waiting>>>);

struct Waiting {
    usage: String,
    reply: ToolReply,
    grant: Grant,
}

struct Grant {
    reviewed: Instant,
    matcher: Weak<ModerationMatcher>,
    rules: [u8; 32],
    prefix: Prefix,
    review_id: String,
    review_usage: String,
    model: String,
}

pub(in crate::provider) struct Pending {
    history: History,
    grant: Grant,
}

impl Pending {
    pub(in crate::provider) fn valid_until(&self) -> Instant {
        self.grant
            .reviewed
            .checked_add(LIFETIME)
            .unwrap_or(self.grant.reviewed)
    }

    /// Only called at successful terminal Usage settlement with a verified
    /// peer receipt and the actual reply delivered to this client.
    pub(in crate::provider) fn seal(self, usage: &str, reply: ToolReply) {
        if self.grant.reviewed.elapsed() >= LIFETIME {
            return;
        }
        let mut cache = self.history.0.lock();
        cache.retain(|row| row.grant.reviewed.elapsed() < LIFETIME && row.usage != usage);
        if cache.len() >= LIMIT {
            cache.pop_front();
        }
        cache.push_back(Waiting {
            usage: usage.to_owned(),
            reply,
            grant: self.grant,
        });
    }
}

pub(in crate::provider) struct Check<'a> {
    pub history: &'a History,
    pub headers: &'a HeaderMap,
    pub ledger: &'a Ledger,
    pub endpoint: &'a str,
    pub pending: Option<Pending>,
}

#[derive(Clone, Copy)]
struct Prefix {
    digest: [u8; 32],
    messages: usize,
    calls: usize,
    normalized: [u8; 32],
    bytes: usize,
}

pub(super) struct Candidate {
    prefix: Prefix,
    previous: Option<Grant>,
}

fn digest(value: impl Serialize) -> Option<[u8; 32]> {
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, &value).ok()?;
    Some(hash.finalize().into())
}

// Only top-level transport markers are immaterial. In particular a field
// named cache_control inside tool arguments, results or metadata is data.
pub(in crate::provider) fn normalize_markers(messages: &mut [Value]) {
    for message in messages {
        for part in message
            .get_mut("content")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            let Some(map) = part.as_object_mut() else { continue };
            if map
                .get("cache_control")
                .and_then(Value::as_object)
                .is_some_and(|control| {
                    control.get("type").and_then(Value::as_str) == Some("ephemeral")
                        && control.keys().all(|k| k == "type" || k == "ttl")
                        && control.get("ttl").is_none_or(|v| v == "5m" || v == "1h")
                })
            {
                map.remove("cache_control");
            }
        }
    }
}

// Only textual tool results covered by the entry matcher are incremental.
// Unknown fields or rich/opaque output need a fresh semantic review.
fn result(v: &Value) -> bool {
    fn text(v: &Value) -> bool {
        v["type"] == "text" && v["text"].is_string() && v.as_object().is_some_and(|m| m.len() == 2)
    }
    v["type"] == "tool_result"
        && v["tool_use_id"].is_string()
        && v.as_object().is_some_and(|m| {
            m.keys()
                .all(|s| matches!(s.as_str(), "type" | "tool_use_id" | "content" | "is_error"))
        })
        && v.get("is_error").is_none_or(Value::is_boolean)
        && (v["content"].is_string()
            || v["content"]
                .as_array()
                .is_some_and(|xs| xs.iter().all(text)))
}

fn continuation<'a>(messages: &'a [Value], reply: &ToolReply) -> Option<&'a [Value]> {
    let [before @ .., assistant, user] = messages else { return None };
    if assistant["role"] != "assistant"
        || user["role"] != "user"
        || [assistant, user]
            .iter()
            .any(|msg| !msg.as_object().is_some_and(|m| m.len() == 2))
    {
        return None;
    }
    let results = user["content"].as_array()?;
    if !results.iter().all(result)
        || !reply.matches(assistant["content"].as_array()?, results.len())
    {
        return None;
    }
    Some(before)
}

impl Check<'_> {
    /// Take at most one predecessor. A concurrent branch, expiry, restart,
    /// unavailable ledger or ambiguous origin always requires fresh review.
    pub(super) async fn candidate(
        &self,
        key: &str,
        mut wire: Value,
        matcher: &Arc<ModerationMatcher>,
        normalized: &str,
        calls: usize,
    ) -> Option<Candidate> {
        if !self.endpoint.ends_with("/messages")
            || wire.get("input").is_some()
            || wire.get("previous_response_id").is_some()
        {
            return None;
        }
        let previous = if self.history.0.lock().is_empty() {
            None
        } else {
            let parent = self
                .ledger
                .verified_liftgate_parent(key, self.headers, &wire)
                .await;
            parent.and_then(|id| {
                let mut cache = self.history.0.lock();
                let pos = cache.iter().position(|v| v.usage == id)?;
                cache.remove(pos)
            })
        };
        let mut payload = wire.as_object_mut()?.remove("messages")?;
        let messages = payload.as_array_mut()?;
        normalize_markers(messages);
        let hash = |batch: &[Value]| digest((key, self.endpoint, &wire, batch));
        let prefix = Prefix {
            digest: hash(messages)?,
            messages: messages.len(),
            calls,
            bytes: normalized.len(),
            normalized: Sha256::digest(normalized).into(),
        };
        let previous = previous.and_then(|row| {
            let grant = row.grant;
            let old = &grant.prefix;
            let before = continuation(messages, &row.reply)?;
            if grant.reviewed.elapsed() >= LIFETIME
                || !grant.matcher.ptr_eq(&Arc::downgrade(matcher))
                || old.messages != before.len()
                || old.calls >= calls
                || old.digest != hash(before)?
                || old.normalized != <[u8; 32]>::from(Sha256::digest(normalized.get(..old.bytes)?))
            {
                return None;
            }
            Some(grant)
        });
        Some(Candidate {
            prefix,
            previous,
        })
    }
}

impl Candidate {
    pub(super) fn boundary(&self) -> Option<usize> {
        self.previous.as_ref().map(|v| v.prefix.bytes)
    }

    pub(super) fn policy(reviewer: &AuthenticatedKey, signals: &ReviewSignals) -> Option<[u8; 32]> {
        digest((
            &reviewer.key_id,
            &reviewer.fallback,
            &signals.keywords,
            &signals.categories,
            &signals.category_definitions,
        ))
    }

    pub(super) fn reuse(
        &mut self,
        check: &mut Check<'_>,
        rules: [u8; 32],
        report: &mut Value,
    ) -> bool {
        let Some(mut previous) = self
            .previous
            .take()
            .filter(|p| p.rules == rules && p.reviewed.elapsed() < LIFETIME)
        else {
            return false;
        };
        report["review_reused"] = json!(true);
        report["review_completed"] = json!(true);
        report["review_action"] = json!("allow");
        report["review_outcome"] = json!("allow");
        report["upstream_allowed"] = json!(true);
        report["review_id"] = json!(previous.review_id);
        report["review_usage_event_id"] = json!(previous.review_usage);
        report["review_model"] = json!(previous.model);
        report["prior_messages"] = json!(previous.prefix.messages);
        report["prior_tool_calls"] = json!(previous.prefix.calls);
        report["new_tool_calls"] = json!(self.prefix.calls - previous.prefix.calls);
        report["review_age_ms"] = json!(previous.reviewed.elapsed().as_millis());
        previous.prefix = self.prefix;
        check.pending = Some(Pending {
            history: check.history.clone(),
            grant: previous,
        });
        true
    }

    pub(super) fn reviewed(
        self,
        check: &mut Check<'_>,
        matcher: &Arc<ModerationMatcher>,
        rules: [u8; 32],
        report: &Value,
    ) -> Option<()> {
        let field = |key: &str| {
            report[key]
                .as_str()
                .filter(|v| !v.is_empty() && v.len() <= 192)
                .map(str::to_owned)
        };
        let grant = Grant {
            reviewed: Instant::now(),
            matcher: Arc::downgrade(matcher),
            rules,
            prefix: self.prefix,
            review_id: field("review_id")?,
            review_usage: field("review_usage_event_id")?,
            model: field("review_model")?,
        };
        check.pending = Some(Pending {
            history: check.history.clone(),
            grant,
        });
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use llm_access_handoff::Observations;

    use super::*;

    #[tokio::test]
    async fn a_verified_grant_is_single_use_bounded_and_does_not_survive_changed_evidence() {
        const PRIOR: &str = "llm-usage-26b35cc2-1846-4500-9148-a283f4a91c0c";
        let ledger = Ledger::default();
        let history = History::default();
        let mut headers = HeaderMap::new();
        headers.insert("x-session-id", "client".parse().expect("session"));
        let mut check = Check {
            ledger: &ledger,
            history: &history,
            headers: &headers,
            endpoint: "/v1/messages",
            pending: None,
        };
        let build = || {
            Arc::new(
                ModerationMatcher::build([("old evidence", vec!["test".into()])])
                    .expect("matcher")
                    .expect("rules"),
            )
        };
        let matcher = build();
        let old = json!({"model":"claude-opus-5-6","messages":[
            {"role":"user","content":"Search."},
            {"role":"assistant","content":[{"type":"tool_use","name":"lookup","id":"a","input":{"cache_control":"actual data","q":"old evidence"}}]},
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"ok"}]}
        ]});
        let calls = json!([{"type":"tool_use","name":"lookup","id":"b","input":{"q":"one"}},
                         {"type":"tool_use","name":"lookup","id":"c","input":{"q":"two"}}]);
        let observed = || {
            let mut seen = Observations::default();
            seen.observe(&json!({"content":calls}));
            seen
        };
        ledger.issuer("key", &headers, &old).await.commit(
            observed(),
            "liftgate",
            Some("claude-opus-5-6"),
            PRIOR,
        );
        let mut next = old.clone();
        next["messages"].as_array_mut().expect("history").extend([
            json!({"role":"assistant","content":calls}),
            json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"c","content":"yes"},{"type":"tool_result","tool_use_id":"b","content":"no"}]}),
        ]);
        let candidate = check
            .candidate("key", old, &matcher, "old evidence", 1)
            .await
            .expect("candidate");
        let rules = [2; 32];
        let report =
            json!({"review_id":"review","review_usage_event_id":"usage","review_model":"test"});
        let seal = |check: &mut Check<'_>, candidate: Candidate| {
            candidate
                .reviewed(check, &matcher, rules, &report)
                .expect("passed");
            check
                .pending
                .take()
                .expect("pending")
                .seal(PRIOR, observed().tool_reply().expect("reply"));
        };
        let copy = || Candidate {
            prefix: candidate.prefix,
            previous: None,
        };
        seal(&mut check, copy());
        let claims = || check.candidate("key", next.clone(), &matcher, "old evidence one two", 3);
        let (a, b) = tokio::join!(claims(), claims());
        let mut branches = [a.expect("a"), b.expect("b")];
        assert_eq!(branches.iter().filter(|c| c.boundary().is_some()).count(), 1);
        let mut status = json!({});
        let winner = branches
            .iter_mut()
            .find(|c| c.boundary().is_some())
            .expect("single winner");
        assert!(!winner.reuse(&mut check, [3; 32], &mut status));
        assert!(check.pending.is_none());
        for case in [
            "edited",
            "new_user",
            "added_text",
            "partial",
            "expired",
            "policy",
            "tenant",
            "reset",
            "system",
            "opaque",
            "changed_model",
        ] {
            seal(&mut check, copy());
            let mut wire = next.clone();
            let mut current = matcher.clone();
            let mut key = "key";
            match case {
                "edited" => {
                    wire["messages"][1]["content"][0]["input"]["cache_control"] = json!("changed")
                },
                "new_user" => wire["messages"][4]["content"] = json!("new request"),
                "added_text" => wire["messages"][4]["content"]
                    .as_array_mut()
                    .expect("results")
                    .push(json!({"type":"text","text":"also"})),
                "partial" => {
                    wire["messages"][4]["content"]
                        .as_array_mut()
                        .expect("results")
                        .pop();
                },
                "expired" => {
                    history
                        .0
                        .lock()
                        .front_mut()
                        .expect("waiting")
                        .grant
                        .reviewed = Instant::now().checked_sub(LIFETIME).expect("past")
                },
                "policy" => current = build(),
                "tenant" => key = "other",
                "reset" => history.0.lock().clear(),
                "system" => wire["system"] = json!("New instructions"),
                "changed_model" => wire["model"] = json!("another"),
                "opaque" => {
                    wire["messages"][4]["content"][0]["content"] = json!([{"type":"image"}])
                },
                _ => unreachable!(),
            }
            let c = check
                .candidate(key, wire, &current, "old evidence one two", 3)
                .await
                .expect("checked");
            assert_eq!(c.boundary(), None, "{case}");
        }
    }
}
