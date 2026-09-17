//! Live-run attachment, generation fencing, and tool-result resumption.

use super::*;

pub(super) enum LiveResumeOutcome {
    Resumed(mpsc::Receiver<LiveEventResult>),
    TerminalError(String),
    MissingTools(Vec<String>),
    ResumeError(CursorError),
    SupersedeRunning(String),
    Conflict,
    /// Slot is free for a fresh start. Carries the reservation when a
    /// Succeeded tombstone was atomically released+reclaimed, so no other
    /// request can slip into the gap.
    Free(Option<LiveRunReservation>),
}

pub(super) fn unresolved_live_tools_outcome(
    has_current_tool_results: bool,
    missing: Vec<String>,
    observed_run_id: Option<&str>,
) -> LiveResumeOutcome {
    if let Some(run_id) = observed_run_id {
        LiveResumeOutcome::SupersedeRunning(run_id.to_string())
    } else if has_current_tool_results {
        LiveResumeOutcome::MissingTools(missing)
    } else {
        LiveResumeOutcome::Conflict
    }
}

/// A fresh request may only take over a different live generation when the
/// driver has already established that generation is no longer serving its
/// downstream consumer.  Without one of these signals, cancelling the old
/// run can turn a normal overlapping request into a spurious 502 and lose the
/// original response.
pub(super) fn fresh_request_can_supersede(
    run: &CursorLiveRunHandle,
    pending: &[PendingCursorExec],
) -> bool {
    run.is_consumer_gone()
        || run.is_cancel_requested()
        || run.is_command_closed()
        || live_pending_must_supersede(pending)
}

/// A live start permit represents scarce generation capacity.  Once a
/// claimant has observed a healthy, different-operation generation, release
/// that permit and wait for the registry transition before reacquiring it;
/// otherwise every 50ms conflict probe repeatedly takes and drops a semaphore
/// permit, starving unrelated starts while the same session is still busy.
///
/// Succeeded/Ambiguous tombstones are deliberately not included: a different
/// fingerprint can atomically rotate those entries on the next claim.  A
/// replaceable Running generation is also left to the claimant so its
/// generation-bound cancellation can happen without another polling round.
pub(super) fn live_start_should_wait_without_admission(
    session_id: &str,
    agent_id: Option<&str>,
    fingerprint: u64,
) -> bool {
    if LiveRunRegistry::is_starting_run(session_id, agent_id) {
        return true;
    }
    let Some(run) = LiveRunRegistry::get_run(session_id, agent_id) else {
        // `get_run` intentionally hides cancel-requested/terminaling handles.
        // A different operation may claim a hidden generation only when the
        // replacement predicate is true; an identical retry must instead
        // leave capacity released while it waits for replay/terminal cleanup.
        if LiveRunRegistry::replaceable_run_for_fresh_request(session_id, agent_id, fingerprint)
            .is_some()
        {
            return false;
        }
        return LiveRunRegistry::hidden_running_requires_wait(session_id, agent_id);
    };
    if run.request_fingerprint() == fingerprint {
        return false;
    }
    !run.is_replaceable_for_fresh_request()
}

/// Atomically take over a generation that has already been observed as
/// replaceable. The registry re-checks the run id and predicate under its
/// lock, then `cancel_and_wait` fences the old upstream before the caller
/// opens a replacement. Returning `None` means another transition won the
/// race and the caller should probe again.
pub(super) async fn claim_hidden_fresh_replacement(
    session_id: &str,
    agent_id: Option<&str>,
    expected_run_id: &str,
    incoming_fingerprint: u64,
) -> Result<Option<LiveRunReservation>, CursorError> {
    match LiveRunRegistry::claim_replacement_for_fresh_request(
        session_id,
        agent_id,
        expected_run_id,
    ) {
        LiveReplacementClaim::Conflict => Ok(None),
        LiveReplacementClaim::Reserved {
            mut reservation,
            superseded: Some(handle),
        } => {
            reservation.set_operation_fingerprint(handle.request_fingerprint());
            reservation.protect_on_drop();
            let cancel_result = handle.cancel_and_wait().await;
            match finish_replacement_after_cancel(
                reservation,
                handle,
                incoming_fingerprint,
                cancel_result,
            ) {
                Ok(reservation) => Ok(Some(reservation)),
                Err(error) => Err(error),
            }
        },
        LiveReplacementClaim::Reserved {
            reservation,
            superseded: None,
        } => Ok(Some(reservation)),
    }
}

/// Classify a slot that `get_run` hides. A dying Running generation is
/// superseded. Ambiguous stays occupied until its TTL and fails closed because
/// retrying cannot prove whether the prior Run was accepted. A Succeeded
/// tombstone with a *new* fingerprint is released so compact/next-turn can
/// start. Starting and same-fingerprint Succeeded stay occupied.
pub(super) fn resume_when_slot_has_no_runnable_handle(
    session_id: &str,
    agent_id: Option<&str>,
    fingerprint: u64,
    observed_run_id: Option<&str>,
    has_tool_results: bool,
) -> Option<LiveResumeOutcome> {
    // A hidden Running handle is only safe to replace for a fresh request when
    // its own state proves that it is dying. Tool-result retries retain their
    // historical stale-generation takeover behavior because the result ids
    // cannot be delivered to an unknown replacement generation.
    let replaceable_generation = if has_tool_results {
        LiveRunRegistry::running_generation(session_id, agent_id)
    } else {
        LiveRunRegistry::replaceable_running_generation(session_id, agent_id)
    };
    if let Some(run_id) = replaceable_generation {
        // get_run hides cancel-requested / terminal handles. Compact and the
        // next grok turn close the previous SSE first; the dying generation
        // must be superseded, not 409'd.
        return Some(LiveResumeOutcome::SupersedeRunning(run_id));
    }
    if LiveRunRegistry::is_ambiguous_for_operation(session_id, agent_id, fingerprint) {
        return Some(LiveResumeOutcome::ResumeError(live_ambiguous_accept_error()));
    }
    if let Some(reservation) = LiveRunRegistry::claim_ambiguous_release_for_new_operation(
        session_id,
        agent_id,
        fingerprint,
    ) {
        return Some(LiveResumeOutcome::Free(Some(reservation)));
    }
    // Identical retry of a completed turn: deliver the retained response.
    if let Some(events) = LiveRunRegistry::completed_replay_for(session_id, agent_id, fingerprint) {
        return Some(LiveResumeOutcome::Resumed(replay_completed_turn_channel(
            session_id, &events,
        )));
    }
    // Atomic release+reserve of a different-operation Succeeded tombstone:
    // the freed slot is claimed under the same lock, so a concurrent identical
    // retry of the OLD operation can never start a duplicate Run in between.
    if let Some(reservation) =
        LiveRunRegistry::claim_success_release_for_new_operation(session_id, agent_id, fingerprint)
    {
        return Some(LiveResumeOutcome::Free(Some(reservation)));
    }
    if !LiveRunRegistry::is_occupied_run(session_id, agent_id) {
        if let Some(run_id) = observed_run_id {
            if has_tool_results {
                return Some(LiveResumeOutcome::SupersedeRunning(run_id.to_string()));
            }
            return Some(LiveResumeOutcome::ResumeError(live_run_busy_error()));
        }
        return Some(LiveResumeOutcome::Free(None));
    }
    match LiveRunRegistry::probe_run(session_id, agent_id) {
        LiveRunProbe::TerminalError(error) if live_probe_error_blocks_new_run(&error) => {
            Some(LiveResumeOutcome::TerminalError(error))
        },
        LiveRunProbe::TerminalError(_) => {
            if let Some(run_id) = observed_run_id {
                if has_tool_results {
                    Some(LiveResumeOutcome::SupersedeRunning(run_id.to_string()))
                } else {
                    Some(LiveResumeOutcome::Free(None))
                }
            } else {
                Some(LiveResumeOutcome::Free(None))
            }
        },
        LiveRunProbe::Free => {
            if let Some(run_id) = observed_run_id {
                if has_tool_results {
                    Some(LiveResumeOutcome::SupersedeRunning(run_id.to_string()))
                } else {
                    Some(LiveResumeOutcome::ResumeError(live_run_busy_error()))
                }
            } else {
                Some(LiveResumeOutcome::Free(None))
            }
        },
        LiveRunProbe::Occupied => None,
    }
}

/// Wait for an in-flight BiDi run to expose pending tools (and resume), finish,
/// or fail — instead of immediately 409'ing concurrent same-session POSTs.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) async fn await_live_run_resume(
    session_id: &str,
    agent_id: Option<&str>,
    body: &MessagesRequest,
    _message_id: String,
    _wire_model: String,
    _estimated_input: u64,
    _monitor: Option<(crate::monitor::MonitorHandle, String)>,
    _want_stream: bool,
) -> LiveResumeOutcome {
    await_live_run_resume_for_operation(session_id, agent_id, body, None).await
}

/// One inspector owns generation checks both during the wait and at its
/// deadline. Waiting -> inspect -> wait / resume / supersede / error; the
/// deadline only changes whether unfinished work may keep waiting.
pub(super) async fn await_live_run_resume_for_operation(
    session_id: &str,
    agent_id: Option<&str>,
    body: &MessagesRequest,
    client_request_id: Option<&str>,
) -> LiveResumeOutcome {
    let has_tool_results = request_has_current_tool_result(body);
    let wait_ms = if has_tool_results {
        env_u64_millis("CCP_CURSOR_LIVE_RESUME_WAIT_MS", LIVE_RESUME_WAIT_DEFAULT_MS)
            .clamp(500, LIVE_RESUME_WAIT_MAX_MS)
    } else {
        env_u64_millis("CCP_CURSOR_LIVE_NESTED_WAIT_MS", LIVE_NESTED_WAIT_DEFAULT_MS)
            .clamp(500, LIVE_NESTED_WAIT_MAX_MS)
    };
    let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms);
    let mut operation = ResumeOperation {
        session_id,
        agent_id,
        body,
        fingerprint: live_request_fingerprint(&live_operation_fingerprint_payload(
            body,
            client_request_id,
        )),
        has_tool_results,
        observed_run_id: None,
        observed_non_running_slot: false,
    };
    loop {
        if let Some(outcome) = operation
            .inspect(tokio::time::Instant::now() >= deadline)
            .await
        {
            return outcome;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

struct ResumeOperation<'a> {
    session_id: &'a str,
    agent_id: Option<&'a str>,
    body: &'a MessagesRequest,
    fingerprint: u64,
    has_tool_results: bool,
    observed_run_id: Option<String>,
    observed_non_running_slot: bool,
}

impl ResumeOperation<'_> {
    async fn inspect(&mut self, deadline_reached: bool) -> Option<LiveResumeOutcome> {
        let Self {
            session_id,
            agent_id,
            fingerprint,
            has_tool_results,
            ..
        } = *self;
        let Some(run) = LiveRunRegistry::get_run(session_id, agent_id) else {
            if let Some(outcome) = resume_when_slot_has_no_runnable_handle(
                session_id,
                agent_id,
                fingerprint,
                self.observed_run_id.as_deref(),
                has_tool_results,
            ) {
                return Some(outcome);
            }
            self.observed_non_running_slot = true;
            return deadline_reached.then(|| LiveResumeOutcome::ResumeError(live_run_busy_error()));
        };
        if run.request_fingerprint() == fingerprint {
            // Reconcile a completion racing with attach before returning busy.
            if let Some(events) =
                attach_live_run_with_pre_response_wait(Arc::clone(&run), fingerprint).await
            {
                return Some(LiveResumeOutcome::Resumed(events));
            }
            if let Some(events) =
                LiveRunRegistry::completed_replay_for(session_id, agent_id, fingerprint)
            {
                return Some(LiveResumeOutcome::Resumed(replay_completed_turn_channel(
                    session_id, &events,
                )));
            }
            return Some(match LiveRunRegistry::probe_run(session_id, agent_id) {
                LiveRunProbe::Free => LiveResumeOutcome::Free(None),
                LiveRunProbe::TerminalError(error) if live_probe_error_blocks_new_run(&error) => {
                    LiveResumeOutcome::TerminalError(error)
                },
                LiveRunProbe::TerminalError(_) => LiveResumeOutcome::Free(None),
                LiveRunProbe::Occupied => LiveResumeOutcome::ResumeError(live_run_busy_error()),
            });
        }
        if self.observed_non_running_slot {
            // A waiter must never submit old tool results into a new generation.
            if has_tool_results {
                return Some(LiveResumeOutcome::ResumeError(live_replacement_conflict_error(true)));
            }
            return Some(if fresh_request_can_supersede(&run, &run.pending_tools()) {
                LiveResumeOutcome::SupersedeRunning(run.run_id().to_string())
            } else {
                LiveResumeOutcome::ResumeError(live_run_busy_error())
            });
        }
        match self.observed_run_id.as_deref() {
            Some(observed) if observed != run.run_id() => {
                return Some(LiveResumeOutcome::ResumeError(live_replacement_conflict_error(
                    has_tool_results,
                )));
            },
            None => self.observed_run_id = Some(run.run_id().to_string()),
            _ => {},
        }
        if let Some(error) =
            LiveRunRegistry::take_terminal_error_for_run(session_id, agent_id, run.run_id())
        {
            return Some(LiveResumeOutcome::TerminalError(error));
        }
        let pending = run.pending_tools();
        if !pending.is_empty() {
            if live_pending_must_supersede(&pending) {
                return Some(LiveResumeOutcome::SupersedeRunning(run.run_id().to_string()));
            }
            if !has_tool_results {
                if !deadline_reached {
                    return None;
                }
                let missing = pending
                    .iter()
                    .map(|exec| exec.tool_use_id.clone())
                    .collect();
                return Some(if fresh_request_can_supersede(&run, &pending) {
                    unresolved_live_tools_outcome(false, missing, self.observed_run_id.as_deref())
                } else {
                    LiveResumeOutcome::ResumeError(live_run_busy_error())
                });
            }
            return Some(match collect_live_tool_results(self.body, &pending) {
                Ok(results) => match run.resume_batch_for_operation(results, fingerprint).await {
                    Ok(events) => LiveResumeOutcome::Resumed(events),
                    Err(error) if live_resume_error_is_dead_driver(&error) => {
                        LiveResumeOutcome::SupersedeRunning(run.run_id().to_string())
                    },
                    Err(error) => LiveResumeOutcome::ResumeError(error),
                },
                Err(_) => LiveResumeOutcome::SupersedeRunning(run.run_id().to_string()),
            });
        }
        if !deadline_reached {
            return None;
        }
        Some(if has_tool_results || fresh_request_can_supersede(&run, &pending) {
            LiveResumeOutcome::SupersedeRunning(run.run_id().to_string())
        } else {
            LiveResumeOutcome::ResumeError(live_run_busy_error())
        })
    }
}
