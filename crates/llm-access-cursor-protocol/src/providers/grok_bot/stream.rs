//! Request-scoped agent lifecycle and Connect transcript completion.
use std::{collections::BTreeMap, time::Duration};

use anyhow::{Context, bail, ensure};
use base64::Engine;
use bytes::Bytes;
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::sync::{mpsc::Sender, oneshot};

use super::{
    client::{self, Client},
    request::{self, Answer, Prepared},
};
use crate::{
    provider::RequestContext,
    providers::cursor::{
        connect::{
            ConnectFrameDecoder, FLAG_END, FLAG_GZIP, decode_gzip_frame, parse_connect_error,
        },
        sse::CursorSseEncoder,
    },
};
pub type Output = Result<Bytes, std::io::Error>;

pub async fn run(
    client: Client,
    request: Prepared,
    mut encoder: CursorSseEncoder,
    ctx: RequestContext,
    tx: Sender<Output>,
    ready: oneshot::Sender<()>,
) -> anyhow::Result<()> {
    let agent_id = uuid::Uuid::new_v4().to_string();
    tracing::info!(request_id=%ctx.req_id, agent_id, "Grok Bot temporary agent request started");
    let mut database_id = None;
    let result = tokio::select! {
        _ = tx.closed() => Ok(None),
        result = tokio::time::timeout(Duration::from_secs(240), generate(&client, &agent_id, &mut database_id, &request, &ctx, ready)) => {
            match result { Ok(result) => result.map(Some), Err(_) => Err(anyhow::anyhow!("Grok Bot agent turn timed out")) }
        }
    };
    // Never cancel this task on body disconnect: interrupt and delete our own
    // agent while retaining the account lease. No cross-request agent cache.
    let cleanup = cleanup(&client, &agent_id, database_id.as_deref(), &ctx).await;
    if cleanup.is_err() {
        tracing::error!(request_id=%ctx.req_id, agent_id, "Grok Bot temporary agent cleanup failed");
    }
    let Some(answer) = result? else {
        return Ok(());
    };
    cleanup?;
    encoder.replace_usage(Default::default());
    encoder.begin();
    if !answer.text.is_empty() {
        encoder.emit_text_delta(&answer.text);
    }
    for call in &answer.tool_calls {
        encoder.emit_tool_block(
            &format!("toolu_{}", uuid::Uuid::new_v4().simple()),
            &call.name,
            &serde_json::to_string(&call.arguments)?,
        );
    }
    encoder.finish_with_reason(if answer.tool_calls.is_empty() { "end_turn" } else { "tool_use" });
    tx.send(Ok(encoder.take_bytes().into()))
        .await
        .context("Client disconnected")?;
    Ok(())
}

async fn generate(
    client: &Client,
    agent_id: &str,
    database_id: &mut Option<String>,
    request: &Prepared,
    ctx: &RequestContext,
    ready: oneshot::Sender<()>,
) -> anyhow::Result<Answer> {
    let attachment = request::uses_attachment(&request.prompt);
    let instructions =
        if attachment { request::ATTACHMENT_INSTRUCTIONS } else { request::AGENT_INSTRUCTIONS };
    let created = client.unary("CreateGrokBotTemporalAgent", json!({"agentId":agent_id,"name":"llm-access API request","description":instructions,"harness":2,"kickstartRequested":false,"introductionSuppressed":true,"language":"en"}), ctx).await?;
    // Never trust a database ID from a response naming a different agent.
    // Cleanup reconciles our request UUID if this response is unexpected.
    ensure!(
        created.pointer("/agent/agentId").and_then(Value::as_str) == Some(agent_id),
        "Invalid Grok Bot agent creation response"
    );
    *database_id = created
        .pointer("/agent/id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    ensure!(database_id.is_some(), "Invalid Grok Bot agent creation response");
    ensure!(
        created.pointer("/agent/harness").and_then(Value::as_str) == Some("temporal"),
        "Grok Bot did not confirm the Temporal harness"
    );
    let attachment_path = if attachment {
        Some(
            client
                .upload_request(agent_id, &request.prompt, ctx)
                .await?,
        )
    } else {
        None
    };
    let watch = client.watch(agent_id, ctx).await?;
    let mut message = json!({"agentId":agent_id,"sessionId":"","messageId":uuid::Uuid::new_v4().to_string(),"text":if attachment { instructions } else { &request.prompt },"sentAtMs":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_millis().to_string(),"mcpConfigJson":"{\"mcpServers\":{}}","onePasswordAppInstalled":false,"initiator":"GROK_BOT_USER_MESSAGE_INITIATOR_USER"});
    if let Some(path) = attachment_path {
        message["attachmentPaths"] = json!([path]);
        message["attachmentNames"] = json!([request::ATTACHMENT_NAME]);
    }
    let sent = client.unary("SendGrokBotUserMessage", message, ctx).await?;
    super::errors::accepted(&sent)?;
    let _ = ready.send(());
    read_turn(watch, client, agent_id, ctx)
        .await?
        .answer(request)
}

pub(super) async fn cleanup(
    client: &Client,
    agent: &str,
    database_id: Option<&str>,
    ctx: &RequestContext,
) -> anyhow::Result<()> {
    let owned;
    let database_id = if let Some(id) = database_id {
        id
    } else {
        // Creation can succeed upstream even if its response is lost. Reconcile
        // only our random request UUID; never touch any existing user agent.
        let list = client.unary("ListGrokBotAgents", json!({}), ctx).await?;
        owned = list["agents"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|row| row["agentId"] == agent)
            .and_then(|row| row["id"].as_str())
            .map(str::to_owned);
        let Some(id) = owned.as_deref() else {
            ensure!(
                list["truncated"] != true,
                "Cannot confirm Grok Bot cleanup from a truncated agent listing"
            );
            return Ok(());
        };
        id
    };
    // Deletion must still be attempted when interruption fails.
    let _ = client
        .unary(
            "InterruptGrokBotAgentRun",
            json!({"agentId":agent,"sessionId":"","reason":"API request ended"}),
            ctx,
        )
        .await;
    client
        .unary("DeleteGrokBotAgent", json!({"id":database_id}), ctx)
        .await?;
    Ok(())
}

async fn read_turn(
    response: reqwest::Response,
    client: &Client,
    agent: &str,
    ctx: &RequestContext,
) -> anyhow::Result<Transcript> {
    let mut stream = response.bytes_stream();
    let mut decoder = ConnectFrameDecoder::new();
    let mut transcript = Transcript::default();
    let mut last_status_check = None;
    while let Some(chunk) = tokio::time::timeout(client::IDLE_TIMEOUT, stream.next())
        .await
        .context("Grok Bot transcript idle timeout")?
    {
        let mut ended = false;
        for frame in decoder.push_with_limit(chunk?, client::MAX_FRAME)? {
            ensure!(!ended, "Grok Bot sent data after the Connect end frame");
            ensure!(
                frame.flags & !(FLAG_END | FLAG_GZIP) == 0,
                "Unsupported Grok Bot Connect frame"
            );
            let payload = if frame.flags & FLAG_GZIP != 0 {
                decode_gzip_frame(&frame.payload)?
            } else {
                frame.payload.to_vec()
            };
            if frame.flags & FLAG_END != 0 {
                if let Some(error) = parse_connect_error(&payload) {
                    return Err(error.into());
                }
                if !payload.is_empty() {
                    let end: Value = serde_json::from_slice(&payload)
                        .context("Invalid Grok Bot Connect end frame")?;
                    ensure!(
                        end.is_object() && end["error"].is_null(),
                        "Invalid Grok Bot Connect end frame"
                    );
                }
                ended = true;
                continue;
            }
            let mut value: Value =
                serde_json::from_slice(&payload).context("Invalid Grok Bot watch frame")?;
            hydrate_rows(&mut value["rows"], client, agent, ctx).await?;
            transcript.apply(&value, agent)?;
        }
        if ended {
            ensure!(decoder.buffered() == 0, "Grok Bot sent data after the Connect end frame");
        }
        // A network chunk can end midway through a failure or state update.
        // Decode that frame before either completion path can release a reply.
        if decoder.buffered() != 0 {
            continue;
        }
        if transcript.watch_complete && transcript.has_final_reply() {
            return Ok(transcript);
        }
        // 0.68.1 exposes status separately. The live watch can contain no state
        // for a fresh Temporal agent, even after its complete reply is durable.
        // Confirm current status after receiving a reply instead of requiring
        // an earlier running transition that the client may never observe.
        // Process complete protocol frames first so a queued turnFailed wins.
        if !transcript.replies.is_empty()
            && (ended
                || last_status_check
                    .is_none_or(|at: std::time::Instant| at.elapsed() >= Duration::from_secs(2)))
        {
            let status = client
                .unary("ListGrokBotAgentStatuses", json!({"agentIds":[agent]}), ctx)
                .await?;
            last_status_check = Some(std::time::Instant::now());
            if transcript.status_complete(&status, agent)? {
                // The status RPC can overtake transcript delivery: the watch
                // may still show an earlier progress message. Read the durable
                // tail before selecting the final reply.
                transcript.refresh_tail(client, agent, ctx).await?;
                // Temporal can briefly report idle between native steps after
                // a progress message. Only the requested wire-frame opener
                // identifies an API reply; validate the full frame and payload
                // in answer(), never execute calls from progress text.
                if transcript.has_final_reply() {
                    return Ok(transcript);
                }
            }
        }
        if ended {
            bail!("Grok Bot watch ended before the turn completed");
        }
    }
    bail!("Grok Bot transcript stream was truncated")
}

async fn hydrate_rows(
    rows: &mut Value,
    client: &Client,
    agent: &str,
    ctx: &RequestContext,
) -> anyhow::Result<()> {
    if rows["agentId"] == agent && default_session(rows) {
        let generation = rows["generation"].as_u64().unwrap_or(0);
        for entry in rows["entries"].as_array_mut().into_iter().flatten() {
            if entry["entryKind"] == "send-message" && entry["body"].is_null() {
                let body = client
                    .transcript_body(agent, generation, entry, ctx)
                    .await?;
                entry["body"] = json!(base64::engine::general_purpose::STANDARD.encode(body));
            }
        }
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct Transcript {
    running: bool,
    watch_complete: bool,
    generation: Option<u64>,
    replies: BTreeMap<u64, String>,
}
impl Transcript {
    fn has_final_reply(&self) -> bool {
        self.replies
            .last_key_value()
            .is_some_and(|(_, text)| request::has_reply_frame_opener(text))
    }

    async fn refresh_tail(
        &mut self,
        client: &Client,
        agent: &str,
        ctx: &RequestContext,
    ) -> anyhow::Result<()> {
        let anchor = *self
            .replies
            .last_key_value()
            .context("Missing Grok Bot reply")?
            .0;
        let generation = self.generation.unwrap_or(0);
        let mut before = None;
        loop {
            let mut request =
                json!({"agentId":agent,"sessionId":"","generation":generation,"limit":64});
            if let Some(seq) = before {
                request["beforeSeq"] = json!(format!("{seq}"));
            }
            let mut page = client
                .unary("ListGrokBotTranscriptEntries", request, ctx)
                .await?;
            ensure!(
                page["generation"].as_u64().unwrap_or(0) == generation,
                "Grok Bot transcript generation changed at completion"
            );
            let entries = page["entries"]
                .as_array()
                .context("Missing Grok Bot transcript tail")?;
            let mut oldest = before.unwrap_or(u64::MAX);
            for entry in entries {
                let seq = entry["seq"]
                    .as_str()
                    .context("Missing transcript sequence")?
                    .parse::<u64>()?;
                ensure!(
                    seq < oldest,
                    "Grok Bot transcript tail is not in descending sequence order"
                );
                oldest = seq;
            }
            let done = entries.len() < 64 || oldest <= anchor;
            page["agentId"] = json!(agent);
            page["sessionId"] = json!("");
            hydrate_rows(&mut page, client, agent, ctx).await?;
            self.apply(&json!({"rows":page}), agent)?;
            if done {
                return Ok(());
            }
            before = Some(oldest);
        }
    }

    pub(super) fn status_complete(&self, value: &Value, agent: &str) -> anyhow::Result<bool> {
        let status = value["statuses"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|row| row["agentId"] == agent)
            .context("Grok Bot did not return the requested agent status")?;
        let live = &status["live"];
        if !live.is_null() {
            ensure!(
                live["agentId"] == agent && default_session(live),
                "Grok Bot returned an unrelated live status"
            );
            ensure!(
                live["awaiting"].is_null() && live["boxHandoffRequestId"].is_null(),
                "Grok Bot requested native tool interaction"
            );
        }
        // Absent protobuf scalar booleans have their default value, false.
        Ok(!self.replies.is_empty()
            && status["isRunning"] != true
            && !["isRunning", "isComposingMessage", "isRetrying", "hasRunningSubagents"]
                .iter()
                .any(|key| live[*key] == true))
    }
    pub(super) fn apply(&mut self, value: &Value, agent: &str) -> anyhow::Result<bool> {
        let failed = &value["turnFailed"];
        if failed["agentId"] == agent && default_session(failed) {
            return Err(super::errors::failure(
                &failed["code"],
                failed["summary"].as_str(),
                failed["account"].as_str(),
            )
            .into());
        }
        if ["cursorTooOld", "cleared"]
            .iter()
            .any(|key| value[*key]["agentId"] == agent && default_session(&value[*key]))
        {
            bail!("Grok Bot transcript reset during an API request");
        }
        let rows = &value["rows"];
        if rows["agentId"] == agent && default_session(rows) {
            let generation = rows["generation"].as_u64().unwrap_or(0);
            ensure!(
                self.generation.is_none_or(|seen| seen == generation),
                "Grok Bot transcript generation changed during a turn"
            );
            self.generation = Some(generation);
            ensure!(
                !rows["deletes"].as_array().is_some_and(|a| !a.is_empty()),
                "Grok Bot transcript deleted entries during a turn"
            );
            for entry in rows["entries"].as_array().into_iter().flatten() {
                if entry["entryKind"] != "send-message" {
                    continue;
                }
                let seq = entry["seq"]
                    .as_str()
                    .context("Missing transcript sequence")?
                    .parse::<u64>()?;
                let body = base64::engine::general_purpose::STANDARD
                    .decode(entry["body"].as_str().context("Missing transcript body")?)?;
                let body: Value = serde_json::from_slice(&body)?;
                ensure!(
                    body["kind"] == "send-message" && body["message"]["type"] == "text",
                    "Grok Bot returned non-text output"
                );
                let text = body["message"]["content"]
                    .as_str()
                    .context("Missing reply text")?;
                // An earlier idle state cannot complete a newer reply. A
                // subsequent live state or the status RPC must confirm it.
                if self
                    .replies
                    .get(&seq)
                    .is_none_or(|previous| previous != text)
                {
                    self.watch_complete = false;
                }
                self.replies.insert(seq, text.into());
                ensure!(
                    self.replies.len() <= 64
                        && self.replies.values().map(String::len).sum::<usize>()
                            <= request::MAX_TEXT,
                    "Grok Bot transcript exceeds size limit"
                );
            }
        }
        for state in value["agentState"]["live"].as_array().into_iter().flatten() {
            if state["agentId"] != agent || !default_session(state) {
                continue;
            }
            ensure!(
                state.get("awaiting").is_none() && state.get("boxHandoffRequestId").is_none(),
                "Grok Bot requested native tool interaction"
            );
            let running = ["isRunning", "isComposingMessage", "isRetrying", "hasRunningSubagents"]
                .iter()
                .any(|key| state[*key] == true);
            if running {
                self.running = true;
                self.watch_complete = false;
            } else if self.running {
                ensure!(!self.replies.is_empty(), "Grok Bot ended without a text reply");
                self.watch_complete = true;
            }
        }
        // Keep completion across packet boundaries, but let every later owned
        // live state supersede it, including states in the same snapshot.
        Ok(self.watch_complete)
    }
    pub(super) fn answer(&self, request: &Prepared) -> anyhow::Result<Answer> {
        let (&last, text) = self
            .replies
            .last_key_value()
            .context("Grok Bot ended without a reply")?;
        // Each send-message is a separate upstream assistant message. Only the
        // last complete message at turn completion is the final tool envelope;
        // earlier progress messages remain ordinary text, never executable calls.
        let mut answer = request::answer(request, text)?;
        let prelude = self
            .replies
            .range(..last)
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        if !prelude.is_empty() {
            answer.text = if answer.text.is_empty() {
                prelude
            } else {
                format!("{prelude}\n{}", answer.text)
            };
        }
        Ok(answer)
    }
}
fn default_session(value: &Value) -> bool {
    value.get("sessionId").is_none_or(|v| v == "")
}
