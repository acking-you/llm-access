//! Provider-independent adapters for a Messages client using a Responses
//! service. No upstream credentials, network client, account selection or
//! persistence.

mod error;
pub mod messages;
mod request;
pub mod usage;

pub use error::{ResponseError, ResponseResult};

/// Maximum length of a function name accepted by a Responses endpoint.
const MAX_OPENAI_TOOL_NAME_LEN: usize = 64;
