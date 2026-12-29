//! Wire types, model ids and CRC-checked event streams.

pub mod control_plane;
pub mod model;

#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod mcp;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod parser;
#[allow(missing_docs, reason = "Wire adapter internals share the documented module contract.")]
pub mod responses;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod wire;
