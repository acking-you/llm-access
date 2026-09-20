//! V2 usage blocks commit diagnostics and their idempotent quota delta
//! together.
use llm_access_core::store::UsageRollupBatch;
use serde::{Deserialize, Serialize};

use crate::{
    wire::{decode_journal_usage_batch, JournalUsageEventV1},
    wire_rollup_v2::JournalRollupBatchV2,
};

/// Distinct file magic makes old workers reject rather than misread V2 blocks.
pub const USAGE_FILE_MAGIC_V2: &[u8; 8] = b"LLMUJNL2";

/// Current usage payload. The V1 event contract remains unchanged.
#[derive(Debug, Serialize, Deserialize)]
pub struct JournalUsageBatchV2 {
    /// Full payload stored exactly once.
    pub events: Vec<JournalUsageEventV1>,
    /// Recovery delta, sharing the same CRC-protected block commit.
    pub rollup: Option<JournalRollupBatchV2>,
}

/// Decoded batch used by both legacy and current consumers.
#[derive(Debug)]
pub struct JournalUsageBatch {
    /// Usage records in append order.
    pub events: Vec<JournalUsageEventV1>,
    /// Present only on batches written with atomic quota recovery metadata.
    pub rollup: Option<UsageRollupBatch>,
}

/// Decode according to the explicit file magic, without guessing V2 layouts.
pub fn decode_usage_batch(bytes: &[u8], magic: &[u8; 8]) -> anyhow::Result<JournalUsageBatch> {
    if magic == USAGE_FILE_MAGIC_V2 {
        let batch: JournalUsageBatchV2 = postcard::from_bytes(bytes)?;
        let rollup = batch
            .rollup
            .map(JournalRollupBatchV2::into_rollup_batch)
            .transpose()?;
        if let Some(rollup) = &rollup {
            anyhow::ensure!(
                rollup.source_event_count == batch.events.len() as u64,
                "usage/rollup event count mismatch"
            );
        }
        Ok(JournalUsageBatch {
            events: batch.events,
            rollup,
        })
    } else {
        anyhow::ensure!(magic == crate::wire::FILE_MAGIC_V1, "unknown usage journal magic");
        Ok(JournalUsageBatch {
            events: decode_journal_usage_batch(bytes)?.events,
            rollup: None,
        })
    }
}
