//! Codex request dispatch split by lifecycle stage.
//!
//! The public entrypoint lives in [`dispatch`].  The other modules isolate
//! retry accounting, diagnostics/cooldown policy, response adaptation, and
//! stream relay so each stage can evolve without growing one monolithic file.
//!
//! ```text
//! request -> route/permit -> send (+ same-account 503 retries)
//!                         -> response adaptation
//!                            |-- stream preflight -> relay -> usage commit
//!                            `-- JSON adaptation -> usage commit
//!                         -> classify recoverable error -> cooldown/failover
//! ```

pub(super) mod cpu;
mod diagnostics;
pub(super) mod dispatch;
pub(super) mod fallback;
pub(super) mod graph_admission;
pub(super) mod graph_plan;
mod response;
pub(super) mod retry;
mod stream;

use diagnostics::*;
pub(super) use diagnostics::{
    capture_codex_local_rpm_rejection, codex_status_for_error_class,
    maybe_record_codex_upstream_policy_ban,
};
use dispatch::{CodexPreflightEvent, CodexUpstreamOutcome};
pub use response::codex_status_from_error_json_value;
use response::{adapt_codex_upstream_response, adapt_codex_upstream_response_from_parts};
pub(super) use retry::{
    record_codex_overload_retry, send_codex_request_with_http_retries, CodexHttpRetryContext,
    CodexRequestSendError,
};
use stream::{record_codex_stream_preflight_failure, stream_codex_upstream_response};

pub use super::request_fallback::dispatch_codex_proxy;
