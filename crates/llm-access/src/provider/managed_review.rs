//! Matched evidence from managed processes is reviewed by the primary
//! dispatcher. No additional HTTP endpoint, account scheduler or model key.
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{
    content_review::ContentReviewPolicy,
    request_usage::{Receipts, REVIEW_RECEIPTS},
    structured_review::{
        record_synthetic_review_failure, run_structured_review, ReviewSignals, ReviewTranscript,
        StructuredReviewPolicy, StructuredReviewRequest,
    },
    ProviderState, StructuredReviewKind,
};
use crate::moderation::{
    commit_reviewed_moderation_block, ModerationGate, ModerationReviewCandidate,
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Candidate {
    owner: String,
    key_id: String,
    review_id: String,
    keyword: String,
    categories: Vec<String>,
    context: String,
    transcript: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Response {
    owner: String,
    review_id: String,
    diagnostics: Value,
}

pub(crate) enum Verdict {
    Allow,
    Block,
    RequestOnly,
    Unavailable,
}

pub(crate) fn socket_dir(journal: &Path) -> std::path::PathBuf {
    journal.join(".content-review")
}

/// Only a successful, correlated model verdict can authorize forwarding or a
/// durable ban. A transport error is never converted into a policy decision.
pub(crate) async fn check(
    directory: &Path,
    gate: &ModerationGate,
    key_id: &str,
    owner: &str,
    hit: ModerationReviewCandidate,
    body: &[u8],
    diagnostics: &mut Value,
) -> Verdict {
    let mut report = json!({"matched":true,"review_id":hit.review_id,"review_attempted":false,
        "review_completed":false,"upstream_allowed":false,"matched_keyword":hit.matched_keyword,
        "matched_categories":hit.matched_categories});
    let started = std::time::Instant::now();
    let result = async {
        hit.scan.current(gate, key_id)?;
        let transcript = ReviewTranscript::content(body, body);
        if transcript.is_empty() {
            return Err("review_empty_transcript");
        }
        let candidate = Candidate {
            owner: owner.into(),
            key_id: key_id.into(),
            review_id: hit.review_id.clone(),
            keyword: hit.matched_keyword.clone(),
            categories: hit.matched_categories.clone(),
            context: hit.matched_context.clone(),
            transcript: transcript.render(),
        };
        report["review_attempted"] = json!(true);
        let answer = exchange(directory, &candidate).await?;
        if answer.owner != owner || answer.review_id != hit.review_id {
            return Err("review_correlation_mismatch");
        }
        let mut result = answer.diagnostics;
        if let Some(links) = result.get_mut("review_receipts") {
            diagnostics["review_receipts"] = links.take();
        }
        let review = &result["content_review"];
        if let (Some(target), Some(source)) = (report.as_object_mut(), review.as_object()) {
            target.extend(source.clone());
        }
        if review["review_completed"] != true
            || review["review_usage_event_id"]
                .as_str()
                .is_none_or(str::is_empty)
        {
            return Err("review_incomplete");
        }
        if !diagnostics["review_receipts"]
            .as_array()
            .is_some_and(|links| {
                links.iter().any(|link| {
                    link["id"] == review["review_usage_event_id"]
                        && link["kind"] == "content_review"
                        && link["status_code"] == 200
                })
            })
        {
            return Err("review_receipt_mismatch");
        }
        // Policy or session changes during a slow review invalidate the answer.
        hit.scan.current(gate, key_id)?;
        match review["review_action"].as_str() {
            Some("allow") => Ok(Verdict::Allow),
            Some("block") if review["review_block_scope"] == "request" => {
                gate.note_blocked_request();
                Ok(Verdict::RequestOnly)
            },
            Some("block") => {
                commit_reviewed_moderation_block(gate, hit, true)
                    .await
                    .map_err(|_| "review_persistence_failed")?
                    .ok_or("policy_changed")?;
                Ok(Verdict::Block)
            },
            _ => Err("review_invalid_decision"),
        }
    }
    .await;
    let verdict = result.unwrap_or_else(|kind| {
        if report["review_failure_kind"].as_str().is_none() {
            report["review_failure_kind"] = json!(kind);
        }
        Verdict::Unavailable
    });
    report["review_latency_ms"] = json!(started.elapsed().as_millis());
    report["upstream_allowed"] = json!(matches!(verdict, Verdict::Allow));
    diagnostics["content_review"] = report;
    verdict
}

async fn decide(state: &ProviderState, candidate: Candidate) -> anyhow::Result<Response> {
    anyhow::ensure!(
        candidate.owner.starts_with("llm-usage-")
            && candidate.owner.len() <= 160
            && !candidate.key_id.is_empty()
            && !candidate.keyword.trim().is_empty()
            && !candidate.review_id.is_empty()
            && !candidate.transcript.trim().is_empty(),
        "incomplete moderation evidence"
    );
    let deps = state.dispatch_deps();
    let config = deps.admin_config_store.get_admin_runtime_config().await?;
    let definitions = deps
        .moderation_gate
        .review_category_definitions(&candidate.categories)
        .await?;
    let book = Receipts::new(candidate.owner.clone());
    let request = StructuredReviewRequest {
        review_id: &candidate.review_id,
        source_key_id: &candidate.key_id,
        transcript: candidate.transcript,
        signals: ReviewSignals {
            keywords: vec![candidate.keyword],
            categories: candidate.categories,
            category_definitions: definitions,
            matched_context: Some(candidate.context),
        },
    };
    let result = async {
        match run_structured_review(request, &ContentReviewPolicy, &config, &deps).await {
            Ok(decision) => {
                let mut report = ContentReviewPolicy.decision_diagnostics(&decision);
                report["review_model"] = json!(decision.route.model);
                report["review_usage_event_id"] = json!(decision.route.usage_event_id);
                report["review_pool"] = json!(decision.route.pool);
                report["review_completed"] = json!(true);
                json!({"content_review":report})
            },
            Err(failure) => {
                if failure.should_record_synthetic_usage {
                    record_synthetic_review_failure(
                        &candidate.review_id,
                        StructuredReviewKind::Content,
                        &candidate.key_id,
                        &config,
                        failure.status(),
                        &failure,
                        &deps,
                    )
                    .await;
                }
                json!({"content_review":{
                    "review_completed": false,
                    "review_failure_kind": failure.kind,
                    "review_pool": failure.pool,
                }})
            },
        }
    };
    let mut result = REVIEW_RECEIPTS
        .scope(std::sync::Arc::new(book.clone()), result)
        .await;
    book.write(&mut result);
    Ok(Response {
        owner: candidate.owner,
        review_id: candidate.review_id,
        diagnostics: result,
    })
}

#[cfg(unix)]
mod local {
    use std::{
        fs, io,
        os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt},
        time::Duration,
    };

    use anyhow::ensure;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{UnixListener, UnixStream},
        task::JoinSet,
        time::timeout,
    };

    use super::*;

    const MAX_FRAME: usize = 512 * 1024;
    const DEADLINE: Duration = Duration::from_secs(35);

    fn owner(dir: &Path) -> anyhow::Result<u32> {
        let meta = fs::symlink_metadata(dir)?;
        let uid = UnixStream::pair()?.0.peer_cred()?.uid();
        ensure!(
            meta.is_dir() && meta.uid() == uid && meta.mode() & 0o077 == 0,
            "unsafe review directory"
        );
        Ok(uid)
    }

    async fn read<T: serde::de::DeserializeOwned>(stream: &mut UnixStream) -> anyhow::Result<T> {
        let len = stream.read_u32().await? as usize;
        ensure!((1..=MAX_FRAME).contains(&len), "invalid review frame length");
        let mut b = vec![0u8; len];
        stream.read_exact(&mut b).await?;
        Ok(serde_json::from_slice(&b)?)
    }

    async fn send(stream: &mut UnixStream, value: &impl Serialize) -> anyhow::Result<()> {
        let b = serde_json::to_vec(value)?;
        ensure!(b.len() <= MAX_FRAME, "review frame too large");
        stream.write_u32(b.len() as u32).await?;
        stream.write_all(&b).await?;
        Ok(())
    }

    pub(super) async fn exchange(
        dir: &Path,
        candidate: &Candidate,
    ) -> Result<Response, &'static str> {
        timeout(DEADLINE, async {
            let uid = owner(dir)?;
            let mut stream = UnixStream::connect(dir.join("gateway.sock")).await?;
            ensure!(stream.peer_cred()?.uid() == uid, "unexpected review peer");
            send(&mut stream, candidate).await?;
            read::<Response>(&mut stream).await
        })
        .await
        .map_err(|_| "review_timeout")?
        .map_err(|_| "review_service_unavailable")
    }

    async fn bind(dir: &Path) -> anyhow::Result<(UnixListener, u32)> {
        let parent = dir
            .parent()
            .ok_or_else(|| anyhow::anyhow!("missing review directory"))?;
        let meta = fs::symlink_metadata(parent)?;
        ensure!(meta.is_dir() && meta.mode() & 0o022 == 0, "unsafe journal directory");
        if let Err(e) = fs::DirBuilder::new().mode(0o700).create(dir) {
            if e.kind() != io::ErrorKind::AlreadyExists {
                return Err(e.into());
            }
        }
        let uid = owner(dir)?;
        ensure!(meta.uid() == uid, "foreign journal owner");
        let path = dir.join("gateway.sock");
        if let Ok(meta) = fs::symlink_metadata(&path) {
            ensure!(
                meta.file_type().is_socket() && meta.uid() == uid,
                "unexpected review socket path"
            );
            // A live primary must never be displaced by a staging process.
            match timeout(Duration::from_millis(500), UnixStream::connect(&path)).await {
                Ok(Err(e)) if e.kind() == io::ErrorKind::ConnectionRefused => {
                    fs::remove_file(&path)?
                },
                _ => anyhow::bail!("review socket already active"),
            }
        }
        let socket = UnixListener::bind(&path)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        Ok((socket, uid))
    }

    pub(crate) async fn start(
        dir: &Path,
        state: ProviderState,
        tasks: &mut JoinSet<()>,
    ) -> anyhow::Result<()> {
        let (socket, uid) = bind(dir).await?;
        tasks.spawn(async move {
            let mut clients = JoinSet::new();
            loop {
                tokio::select! {
                    _ = clients.join_next(), if !clients.is_empty() => {},
                    result = socket.accept() => {
                        let Ok((mut stream, _)) = result else {
                            tracing::error!("managed content reviewer could not accept connections");
                            break;
                        };
                        if clients.len() >= 8 || !stream.peer_cred().is_ok_and(|cred| cred.uid() == uid) {
                            continue;
                        }
                        let service = state.clone();
                        clients.spawn(async move {
                            let exchange = async {
                                let candidate = read::<Candidate>(&mut stream).await?;
                                let outcome = tokio::select! {
                                    r = decide(&service, candidate) => r?,
                                    _ = stream.read_u8() => return Ok(()),
                                };
                                send(&mut stream, &outcome).await
                            };
                            if !matches!(timeout(DEADLINE, exchange).await, Ok(Ok(()))) {
                                tracing::warn!("managed content review exchange did not complete");
                            }
                        });
                    }
                }
            }
        });
        Ok(())
    }
}

#[cfg(unix)]
use local::exchange;
#[cfg(unix)]
pub(crate) use local::start;
#[cfg(not(unix))]
async fn exchange(_dir: &Path, _candidate: &Candidate) -> Result<Response, &'static str> {
    Err("review_service_unavailable")
}
