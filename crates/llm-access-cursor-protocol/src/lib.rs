//! Cursor AgentService/Run protocol and native-tool bridge.

pub mod account_snapshot;
pub use llm_access_managed_protocol::anthropic;
pub mod config;
pub mod grok_reset;
pub use llm_access_managed_protocol::logging;
pub mod managed_auth;
pub use llm_access_managed_protocol::{monitor, openai};
pub mod paths;
pub use llm_access_managed_protocol::{project, provider};
pub mod providers;
pub mod registry;
pub mod retry;
pub use llm_access_managed_protocol::server;

pub use crate::{
    anthropic::{
        error::{ErrorDetail, ErrorEnvelope, json_error},
        schema::MessagesRequest,
    },
    provider::{Provider, RequestContext},
    registry::Registry,
};

pub mod catalog;

#[cfg(test)]
mod protocol_integration_tests;
