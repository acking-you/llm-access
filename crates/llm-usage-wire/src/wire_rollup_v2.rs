//! Explicit V2 rollup payload. V1 is frozen: postcard fields are positional.

use llm_access_core::store::UsageRollupBatch;
use serde::{Deserialize, Serialize};

use crate::wire::{decode_journal_rollup_batch_block, JournalRollupBatchV1};

/// Rollup payload schema carrying cache-write counts and pricing buckets.
pub const ROLLUP_SCHEMA_VERSION_V2: u16 = 2;
/// Distinct magic prevents older readers from silently ignoring V2 extensions.
pub const ROLLUP_FILE_MAGIC_V2: &[u8; 8] = b"LLMRJNL2";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct AccountPricingV2 {
    cache_write_input_tokens: i64,
    pricing_tier: String,
}

/// Frozen V1 batch plus position-matched V2 account pricing metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JournalRollupBatchV2 {
    base: JournalRollupBatchV1,
    account_pricing: Vec<AccountPricingV2>,
}

impl JournalRollupBatchV2 {
    /// Convert current core data into the V2 wire contract.
    pub fn from_rollup_batch(batch: &UsageRollupBatch) -> Self {
        Self {
            base: JournalRollupBatchV1::from_rollup_batch(batch),
            account_pricing: batch
                .account_model_deltas
                .iter()
                .map(|delta| AccountPricingV2 {
                    cache_write_input_tokens: delta.cache_write_input_tokens,
                    pricing_tier: delta.pricing_tier.clone(),
                })
                .collect(),
        }
    }

    /// Creation time retained in the frozen base record.
    pub fn created_at_ms(&self) -> i64 {
        self.base.created_at_ms
    }

    /// Decode without guessing layouts or losing pricing metadata.
    pub fn into_rollup_batch(self) -> anyhow::Result<UsageRollupBatch> {
        let mut batch = self.base.into_rollup_batch();
        anyhow::ensure!(
            batch.account_model_deltas.len() == self.account_pricing.len(),
            "rollup V2 pricing metadata length mismatch"
        );
        for (delta, pricing) in batch
            .account_model_deltas
            .iter_mut()
            .zip(self.account_pricing)
        {
            anyhow::ensure!(
                pricing.cache_write_input_tokens >= 0
                    && pricing.cache_write_input_tokens <= delta.input_uncached_tokens,
                "invalid rollup V2 cache-write count"
            );
            anyhow::ensure!(
                matches!(
                    pricing.pricing_tier.as_str(),
                    "standard"
                        | "priority"
                        | "ultrafast"
                        | "flex"
                        | "long_context_standard"
                        | "long_context_priority"
                        | "long_context_ultrafast"
                        | "long_context_flex"
                ),
                "invalid rollup V2 pricing tier"
            );
            delta.cache_write_input_tokens = pricing.cache_write_input_tokens;
            delta.pricing_tier = pricing.pricing_tier;
        }
        Ok(batch)
    }
}

/// One V2 compressed-block payload before compression.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JournalRollupBatchBlockV2 {
    /// Batches in append order.
    pub batches: Vec<JournalRollupBatchV2>,
}

/// Stable V2 digest input including all pricing fields.
pub fn encode_rollup_batch_v2(batch: &UsageRollupBatch) -> Result<Vec<u8>, postcard::Error> {
    postcard::to_allocvec(&JournalRollupBatchV2::from_rollup_batch(batch))
}

/// Decode the exact schema selected by the journal header.
pub fn decode_rollup_batches(
    bytes: &[u8],
    schema_version: u16,
) -> anyhow::Result<Vec<UsageRollupBatch>> {
    match schema_version {
        1 => Ok(decode_journal_rollup_batch_block(bytes)?
            .batches
            .into_iter()
            .map(JournalRollupBatchV1::into_rollup_batch)
            .collect()),
        ROLLUP_SCHEMA_VERSION_V2 => {
            let (block, remainder) = postcard::take_from_bytes::<JournalRollupBatchBlockV2>(bytes)?;
            anyhow::ensure!(remainder.is_empty(), "trailing rollup V2 payload bytes");
            block
                .batches
                .into_iter()
                .map(JournalRollupBatchV2::into_rollup_batch)
                .collect()
        },
        version => anyhow::bail!("unsupported rollup schema version {version}"),
    }
}

#[cfg(test)]
mod tests {
    use llm_access_core::usage::UsageEvent;

    use super::*;

    #[test]
    fn v2_rejects_missing_or_extra_pricing_metadata_and_trailing_bytes() {
        let event = UsageEvent {
            account_name: Some("account".into()),
            ..UsageEvent::default()
        };
        let batch = UsageRollupBatch::from_usage_events("invalid".into(), None, 1, &[event])
            .expect("isolated pricing fixture");
        let mut wire = JournalRollupBatchV2::from_rollup_batch(&batch);
        wire.account_pricing.clear();
        assert!(wire.into_rollup_batch().is_err());
        let block = JournalRollupBatchBlockV2 {
            batches: vec![JournalRollupBatchV2::from_rollup_batch(&batch)],
        };
        let mut bytes = postcard::to_allocvec(&block).expect("valid rollup journal fixture");
        assert!(decode_rollup_batches(&bytes, 2).is_ok());
        bytes.push(0);
        assert!(decode_rollup_batches(&bytes, 2).is_err());
    }
}
