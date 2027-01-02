//! Key, conversation and project binding is derived locally. Clients cannot
//! set a provider identity, assert approval or choose a recovery ID.
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};

pub(crate) mod directory;
mod shared;

use http::HeaderMap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use shared::Shared;

use crate::{
    digest,
    observe::{call_id, identifier, response, signature, tool, BATCH},
    safe_name, usage_id, Observations,
};

const TTL: Duration = Duration::from_secs(24 * 60 * 60);
const LIMIT: usize = 32_768;
const IO_TIMEOUT: Duration = Duration::from_millis(300);

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Proof {
    principal: String,
    scope: String,
    source: String,
    model: Option<String>,
    usage: String,
    args: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    directory: Option<String>,
    conflict: bool,
}
impl Proof {
    fn valid(&self) -> bool {
        crate::hex(&self.principal, 64)
            && crate::hex(&self.scope, 64)
            && matches!(self.source.as_str(), "grok" | "kiro" | "liftgate" | "other")
            && self.model.as_deref().is_none_or(safe_name)
            && usage_id(&self.usage)
            && self.directory.as_deref().is_none_or(|id| crate::hex(id, 64))
            && self.args.as_deref().is_none_or(|id| crate::hex(id, 64))
    }
}
#[derive(Default)]
struct Book {
    data: HashMap<String, Proof>,
    order: VecDeque<(Instant, String)>,
}

impl Book {
    fn prune(&mut self, additional: usize) {
        while self.order.front().is_some_and(|(at, _)| {
            at.elapsed() >= TTL || self.data.len().saturating_add(additional) > LIMIT
        }) {
            if let Some((_, key)) = self.order.pop_front() {
                self.data.remove(&key);
            }
        }
    }
    fn add(&mut self, k: String, proof: Proof) -> Proof {
        if let Some(value) = self.data.get_mut(&k) {
            if *value != proof {
                value.conflict = true;
            }
            return value.clone();
        }
        self.order.push_back((Instant::now(), k.clone()));
        self.data.insert(k, proof.clone());
        proof
    }
}

#[derive(Default)]
struct Registry {
    local: Mutex<Book>,
    echoes: Mutex<directory::Book>,
    cache: Option<Shared>,
}

/// Service-owned observer cache. A configured request cache also connects
/// consecutive gateway processes. Every record has a finite retention period.
#[derive(Clone, Default)]
pub struct Ledger(Arc<Registry>);

impl std::fmt::Debug for Ledger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ledger").finish_non_exhaustive()
    }
}

struct Context {
    principal: String,
    scope: String,
    explicit_session: bool,
    previous: Option<String>,
    ids: Vec<String>,
    signatures: BTreeMap<String, String>,
    echoes: Vec<directory::Echo>,
    invalid: bool,
}
fn header<'a>(headers: &'a HeaderMap, names: &[&str]) -> &'a str {
    names
        .iter()
        .find_map(|k| {
            headers
                .get(*k)?
                .to_str()
                .ok()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("")
}

impl Context {
    fn make(key: &str, headers: &HeaderMap, root: &Value) -> Self {
        let metadata = &root["metadata"];
        let session = header(headers, &[
            "x-kiro-conversation-id",
            "x-kiro-session-id",
            "x-opencode-session-id",
            "x-opencode-session",
            "x-session-affinity",
            "x-claude-code-session-id",
            "x-codex-session-id",
            "x-openclaw-session-id",
            "conversation_id",
            "conversation-id",
            "session_id",
            "session-id",
            "x-session-id",
        ]);
        let project = header(headers, &[
            "x-project-id",
            "x-workspace-id",
            "x-codex-project-id",
            "x-claude-project-id",
        ]);
        let conversation = metadata
            .get("conversation_id")
            .or_else(|| metadata.get("session_id"))
            .or_else(|| root.get("conversation"))
            .and_then(|v| v.as_str().or_else(|| v["id"].as_str()))
            .unwrap_or("");
        let user = metadata["user_id"].as_str().unwrap_or("");
        let principal = digest(&[
            "kiro",
            key,
            session,
            conversation,
            user,
            project,
            metadata["project_id"].as_str().unwrap_or(""),
            metadata["workspace_id"].as_str().unwrap_or(""),
            metadata["root_conversation_id"].as_str().unwrap_or(""),
        ]);
        let explicit = ![session, conversation, user].iter().all(|v| v.is_empty());
        // A bare user ID can span many independent conversations. Claude
        // Code sends its private session in one of two metadata envelopes.
        let embedded_session = user.len() <= 2048
            && (user
                .rsplit_once("_session_")
                .is_some_and(|(_, id)| !id.trim().is_empty())
                || user.starts_with('{')
                    && serde_json::from_str::<Value>(user)
                        .ok()
                        .is_some_and(|value| identifier(&value["session_id"]).is_some()));
        let mut this = Self {
            principal,
            scope: String::new(),
            explicit_session: !session.is_empty() || !conversation.trim().is_empty() || embedded_session,
            previous: identifier(&root["previous_response_id"]).map(response),
            signatures: BTreeMap::new(),
            echoes: Vec::new(),
            ids: Vec::new(),
            invalid: false,
        };
        let mut anchor = None;
        if let Some(text) = root["input"].as_str() {
            anchor = Some(digest(&["text", text]));
        }
        if let Some(messages) = root["messages"]
            .as_array()
            .or_else(|| root["input"].as_array())
        {
            for item in messages {
                if item["role"] == "assistant" && !this.ids.is_empty() {
                    this.signatures.clear();
                    this.ids.clear();
                }
                if item["role"] == "user" && anchor.is_none() {
                    let content = &item["content"];
                    let text = content.as_str().or_else(|| {
                        content.as_array()?.iter().find_map(|p| {
                            if matches!(p["type"].as_str(), Some("text" | "input_text")) {
                                p["text"].as_str()
                            } else {
                                None
                            }
                        })
                    });
                    if let Some(text) = text.filter(|v| !v.trim().is_empty()) {
                        anchor = Some(digest(&["text", text]));
                    }
                }
                this.part(item);
                if let Some(parts) = item["content"].as_array() {
                    for part in parts {
                        this.part(part);
                    }
                }
            }
        }
        let anchor = if explicit { "" } else { anchor.as_deref().unwrap_or("") };
        this.scope = digest(&["scope", &this.principal, anchor]);
        this
    }
    fn part(&mut self, p: &Value) {
        let Some(id) = call_id(p) else {
            if matches!(p["type"].as_str(), Some("function_call_output" | "custom_tool_call_output" | "tool_result")) {
                self.invalid = true;
            }
            return;
        };
        let key = tool(id);
        match p["type"].as_str() {
            Some("function_call" | "custom_tool_call" | "tool_use") => {
                if !self.ids.is_empty() {
                    self.ids.clear();
                    self.signatures.clear();
                }
                if self.signatures.len() >= BATCH {
                    self.invalid = true;
                    return;
                }
                if let Some(proof) = signature(p) {
                    if self.signatures.insert(key, proof).is_some() {
                        self.invalid = true;
                    }
                } else {
                    self.invalid = true;
                }
            },
            Some("function_call_output" | "custom_tool_call_output" | "tool_result") => {
                if self.ids.len() >= BATCH || self.ids.contains(&key) {
                    self.invalid = true;
                } else {
                    self.ids.push(key);
                }
            },
            _ => {},
        }
    }
}

/// A hint about a previous successful reply. It is never a moderation receipt.
pub struct RoutingContext {
    /// Hash of a specific conversation scoped to the authenticated key and
    /// project.
    pub session: Option<String>,
    /// Never fall back to session affinity if a tool issuer cannot be verified.
    pub has_return: bool,
    /// Verified parent Usage ID for a complete tool batch or previous response.
    pub parent: Option<String>,
}

/// Issuer of the final client reply. Only successful client-visible turns
/// are recorded, after the terminal stream status is known.
pub struct Issuer {
    ledger: Ledger,
    directory: Option<String>,
    principal: String,
    scope: String,
}
impl Issuer {
    /// Associate observed output IDs with the actual last provider. No
    /// asynchronously retained input or response body is required.
    pub fn commit(self, seen: Observations, provider: &str, model: Option<&str>, usage: &str) {
        if !seen.is_valid() || !usage_id(usage) {
            return;
        }
        let source = match provider {
            "kiro" | "grok" | "liftgate" => provider,
            _ => "other",
        }
        .to_owned();
        let model = model.filter(|m| safe_name(m)).map(str::to_owned);
        let mut entries = Vec::with_capacity(seen.issued.len());
        {
            let mut local = self.ledger.0.local.lock();
            local.prune(seen.issued.len());
            for (id, args) in seen.issued {
                let proof = Proof {
                    principal: self.principal.clone(),
                    scope: self.scope.clone(),
                    source: source.clone(),
                    model: model.clone(),
                    usage: usage.to_owned(),
                    directory: if provider == "liftgate" && args.is_some() {
                        self.directory.clone()
                    } else {
                        None
                    },
                    args,
                    conflict: false,
                };
                let proof = local.add(id.clone(), proof);
                if self.ledger.0.cache.is_some() {
                    entries.push((id, proof));
                }
            }
        }
        if let Some(cache) = self.ledger.0.cache.clone() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = tokio::time::timeout(IO_TIMEOUT, cache.bind(entries)).await;
                });
            }
        }
    }
}

impl Ledger {
    /// Use the configured Valkey request namespace without exposing its URL.
    pub fn new(config: Option<crate::RequestCacheConfig>) -> anyhow::Result<Self> {
        let cache = config.map(Shared::new).transpose()?;
        Ok(Self(Arc::new(Registry {
            local: Mutex::default(),
            echoes: Mutex::default(),
            cache,
        })))
    }

    async fn lookup(&self, ids: &[String]) -> Result<BTreeMap<String, Proof>, &'static str> {
        let mut found: BTreeMap<_, _> = {
            let mut book = self.0.local.lock();
            book.prune(0);
            ids.iter()
                .filter_map(|id| Some((id.clone(), book.data.get(id)?.clone())))
                .collect()
        };
        if let Some(cache) = self.0.cache.as_ref().filter(|_| !ids.is_empty()) {
            // The other generation may have detected a collision since this
            // process last observed the id. A local hit alone cannot clear it.
            let records = tokio::time::timeout(IO_TIMEOUT, cache.load(ids))
                .await
                .map_err(|_| "ledger_unavailable")?
                .map_err(|_| "ledger_unavailable")?;
            for (key, value) in ids.iter().zip(records) {
                let Some(raw) = value else {
                    continue;
                };
                if raw.len() > 1024 || raw == "!" {
                    return Err("issuer_conflict");
                }
                let record: Proof = serde_json::from_str(&raw).map_err(|_| "ledger_unavailable")?;
                if !record.valid() || found.get(key).is_some_and(|p| p != &record) {
                    return Err("issuer_conflict");
                }
                found.insert(key.clone(), record);
            }
        }
        Ok(found)
    }

    /// Prepare a downstream issuer, using a previous response only within
    /// the authenticated key and the same project and conversation.
    pub async fn issuer(&self, key: &str, headers: &HeaderMap, body: &Value) -> Issuer {
        let mut c = Context::make(key, headers, body);
        if let Some(previous) = &c.previous {
            if let Ok(found) = self.lookup(std::slice::from_ref(previous)).await {
                if let Some(p) = found
                    .get(previous)
                    .filter(|p| !p.conflict && p.principal == c.principal)
                {
                    c.scope.clone_from(&p.scope);
                }
            }
        }
        Issuer {
            ledger: self.clone(),
            directory: if c.explicit_session { directory::stamp(body) } else { None },
            principal: c.principal,
            scope: c.scope,
        }
    }

    async fn resolve(&self, c: &mut Context, body: &Value) -> Result<Option<Proof>, &'static str> {
        if c.invalid {
            return Err("invalid_batch_shape");
        }
        let mut ids = c.ids.clone();
        if let Some(previous) = &c.previous {
            ids.push(previous.clone());
        }
        let found = self.lookup(&ids).await?;
        let validate = |record: &Proof| {
            if record.conflict {
                Err("issuer_conflict")
            } else if record.principal != c.principal {
                Err("principal_mismatch")
            } else {
                Ok(())
            }
        };
        let mut source = c.previous.as_ref().and_then(|id| found.get(id));
        if let Some(prior) = source {
            validate(prior)?;
            c.scope.clone_from(&prior.scope);
        }
        let mut unknown = false;
        let mut batch = None;
        for id in &c.ids {
            let Some(record) = found.get(id) else {
                unknown = true;
                continue;
            };
            validate(record)?;
            if record.scope != c.scope {
                return Err("anchor_changed");
            }
            match c.signatures.get(id) {
                None if c.previous.is_none() && record.args.is_some() => {
                    return Err("missing_call")
                },
                Some(sig) if Some(sig) != record.args.as_ref() => {
                    if !c.explicit_session
                        || c.previous.is_some()
                        || c.signatures.len() != c.ids.len()
                    {
                        return Err("arguments_changed");
                    }
                    if batch.is_none() {
                        batch = directory::Batch::extract(body);
                    }
                    let verified = batch
                        .as_ref()
                        .and_then(|b| b.verify(id, sig, record))
                        .ok_or("arguments_changed")?;
                    c.echoes.push(verified);
                },
                _ => {},
            }
            if source.is_some_and(|prev| {
                prev.usage != record.usage
                    || prev.source != record.source
                    || prev.model != record.model
            }) {
                return Err("mixed_batch");
            }
            source = Some(record);
        }
        if unknown && source.is_some() {
            return Err("mixed_batch");
        }
        Ok(source.cloned())
    }

    /// Check signed-off observations, not a provider named in client metadata.
    /// The destination still has to exist in the current authorized route.
    pub async fn routing_context(
        &self,
        key: &str,
        headers: &HeaderMap,
        body: &Value,
    ) -> RoutingContext {
        let mut c = Context::make(key, headers, body);
        let has_return =
            c.invalid || !c.ids.is_empty() || body.get("previous_response_id").is_some();
        let session = c.explicit_session.then(|| c.scope.clone());
        let complete = c.previous.is_some()
            || (!c.ids.is_empty()
                && c.ids.len() == c.signatures.len()
                && c.ids.iter().all(|id| c.signatures.contains_key(id)));
        let parent = if has_return && complete {
            self.resolve(&mut c, body)
                .await
                .ok()
                .flatten()
                .map(|proof| proof.usage)
        } else {
            None
        };
        RoutingContext {
            session,
            has_return,
            parent,
        }
    }

    /// A previous model response is eligible for an incremental content
    /// check only when the entire set of result IDs has matching, observed
    /// arguments and a single Liftgate issuer. Never infer it from a header.
    pub async fn verified_liftgate_parent(
        &self,
        key: &str,
        headers: &HeaderMap,
        body: &Value,
    ) -> Option<String> {
        let (usage, exact) = self.liftgate_parent(key, headers, body).await?;
        exact.then_some(usage)
    }

    /// A verified directory echo can identify a destination but must not
    /// authorize reuse of the previous content decision.
    pub async fn liftgate_routing_parent(
        &self,
        key: &str,
        headers: &HeaderMap,
        body: &Value,
    ) -> Option<String> {
        self.liftgate_parent(key, headers, body)
            .await
            .map(|(id, _)| id)
    }

    async fn liftgate_parent(
        &self,
        key: &str,
        headers: &HeaderMap,
        body: &Value,
    ) -> Option<(String, bool)> {
        let mut c = Context::make(key, headers, body);
        if c.invalid
            || c.previous.is_some()
            || c.ids.is_empty()
            || c.ids.len() != c.signatures.len()
            || c.ids.iter().any(|id| !c.signatures.contains_key(id))
        {
            return None;
        }
        let parent = self.resolve(&mut c, body).await.ok()?;
        parent
            .filter(|p| p.source == "liftgate")
            .map(|p| (p.usage, c.echoes.is_empty()))
    }

    /// Bind one approved physical attempt. Never trust a client assertion
    /// about its prior provider, model, role or account.
    pub async fn link(
        &self,
        key: &str,
        headers: &HeaderMap,
        body: &Value,
        usage: &str,
        model: &str,
    ) -> crate::Link {
        let mut c = Context::make(key, headers, body);
        let empty = c.ids.is_empty() && c.previous.is_none();
        let (ownership, origin, mismatch) = match self.resolve(&mut c, body).await {
            Ok(Some(origin)) => ("verified", Some(origin), None),
            Ok(None) => ("self_contained", None, None),
            Err("mixed_batch") => ("mixed", None, Some("mixed_batch")),
            Err(reason) => ("conflict", None, Some(reason)),
        };
        let trusted = origin.as_ref();
        let data = json!({
            "id":uuid::Uuid::new_v4().simple().to_string(),"usage_id":usage,
            "scope":c.scope,"ownership":ownership,
            "source":trusted.map_or(if empty{"client"}else{"unknown"},|p|p.source.as_str()),
            "source_model":trusted.and_then(|p|p.model.as_ref()),
            "source_usage_id":trusted.map(|p|&p.usage),
            "requested_model":if safe_name(model){model}else{"unknown"}
        });
        let echo_plan = if mismatch.is_none() && c.explicit_session && c.previous.is_none() {
            self.0.echoes.lock().remember(&c.scope, c.echoes)
        } else {
            Default::default()
        };
        crate::Link {
            echo_plan,
            restored: 0,
            data,
            mismatch,
        }
    }
}
