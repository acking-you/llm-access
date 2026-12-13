//! Usage V3 commits account-credit recovery together with raw diagnostics.

use serde::{Deserialize, Serialize};

use crate::{
    wire::JournalUsageEventV1, wire_rollup_v3::JournalRollupBatchV3,
    wire_usage_v2::JournalUsageBatch,
};

/// Older workers reject this magic before reading the extended rollup payload.
pub const USAGE_FILE_MAGIC_V3: &[u8; 8] = b"LLMUJNL3";

/// One atomic usage/credit recovery block; event payloads remain frozen V1.
#[derive(Debug, Serialize, Deserialize)]
pub struct JournalUsageBatchV3 {
    /// Full diagnostic events stored once.
    pub events: Vec<JournalUsageEventV1>,
    /// Same complete recovery delta used by the producer control writer.
    pub rollup: Option<JournalRollupBatchV3>,
}

/// Dispatch explicit V1/V2/V3 formats without changing the frozen decoders.
pub fn decode_usage_batch(bytes: &[u8], magic: &[u8; 8]) -> anyhow::Result<JournalUsageBatch> {
    if magic != USAGE_FILE_MAGIC_V3 {
        return crate::wire_usage_v2::decode_usage_batch(bytes, magic);
    }
    let batch: JournalUsageBatchV3 = postcard::from_bytes(bytes)?;
    let rollup = batch
        .rollup
        .map(JournalRollupBatchV3::into_rollup_batch)
        .transpose()?;
    if let Some(rollup) = &rollup {
        anyhow::ensure!(
            rollup.source_event_count == batch.events.len() as u64,
            "usage/credit rollup event count mismatch"
        );
    }
    Ok(JournalUsageBatch {
        events: batch.events,
        rollup,
    })
}
