//! Cursor AgentService/Run protocol and native-tool bridge.

pub mod account_snapshot;
pub mod anthropic;
pub mod config;
pub mod grok_reset;
pub mod logging;
pub mod managed_auth;
pub mod monitor;
pub mod openai;
pub mod paths;
pub mod project;
pub mod provider;
pub mod providers;
pub mod registry;
pub mod retry;
pub mod server;

pub use crate::{
    anthropic::{
        error::{ErrorDetail, ErrorEnvelope, json_error},
        schema::MessagesRequest,
    },
    provider::{Provider, RequestContext},
    registry::Registry,
};
