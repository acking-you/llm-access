//! V3 preserves per-account credit attribution. V1/V2 remain frozen.

use llm_access_core::store::UsageRollupBatch;
use serde::{Deserialize, Serialize};

use crate::wire_rollup_v2::JournalRollupBatchV2;

/// Account-credit extension to the rollup payload.
pub const ROLLUP_SCHEMA_VERSION_V3: u16 = 3;
/// Reject a V3 journal explicitly in readers which only understand V1/V2.
pub const ROLLUP_FILE_MAGIC_V3: &[u8; 8] = b"LLMRJNL3";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct AccountCreditsV3 {
    credit_total: f64,
    credit_missing_events: i64,
    credit_accounting_recorded: bool,
}

/// Frozen V2 batch with position-matched account credit counters.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JournalRollupBatchV3 {
    base: JournalRollupBatchV2,
    account_credits: Vec<AccountCreditsV3>,
}

impl JournalRollupBatchV3 {
    /// Preserve credit provenance separately from per-key aggregate charges.
    pub fn from_rollup_batch(batch: &UsageRollupBatch) -> Self {
        Self {
            base: JournalRollupBatchV2::from_rollup_batch(batch),
            account_credits: batch
                .account_model_deltas
                .iter()
                .map(|delta| AccountCreditsV3 {
                    credit_total: delta.credit_total,
                    credit_missing_events: delta.credit_missing_events,
                    credit_accounting_recorded: delta.credit_accounting_recorded,
                })
                .collect(),
        }
    }

    /// Original batch creation time.
    pub fn created_at_ms(&self) -> i64 {
        self.base.created_at_ms()
    }

    /// Validate all extensions before handing a batch to the control store.
    pub fn into_rollup_batch(self) -> anyhow::Result<UsageRollupBatch> {
        let mut batch = self.base.into_rollup_batch()?;
        anyhow::ensure!(
            batch.account_model_deltas.len() == self.account_credits.len(),
            "rollup V3 credit metadata length mismatch"
        );
        for (delta, credits) in batch
            .account_model_deltas
            .iter_mut()
            .zip(self.account_credits)
        {
            anyhow::ensure!(
                credits.credit_total.is_finite()
                    && credits.credit_total >= 0.0
                    && credits.credit_missing_events >= 0,
                "invalid rollup V3 account credits"
            );
            delta.credit_total = credits.credit_total;
            delta.credit_missing_events = credits.credit_missing_events;
            delta.credit_accounting_recorded = credits.credit_accounting_recorded;
        }
        Ok(batch)
    }
}

/// Compressed-block payload before compression.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JournalRollupBatchBlockV3 {
    /// Batches in append order.
    pub batches: Vec<JournalRollupBatchV3>,
}

/// Stable current digest, including account credit attribution.
pub fn encode_rollup_batch_v3(batch: &UsageRollupBatch) -> Result<Vec<u8>, postcard::Error> {
    postcard::to_allocvec(&JournalRollupBatchV3::from_rollup_batch(batch))
}

/// Select an explicit wire version; never guess a postcard field layout.
pub fn decode_rollup_batches(
    bytes: &[u8],
    schema_version: u16,
) -> anyhow::Result<Vec<UsageRollupBatch>> {
    if schema_version != ROLLUP_SCHEMA_VERSION_V3 {
        return crate::wire_rollup_v2::decode_rollup_batches(bytes, schema_version);
    }
    let block: JournalRollupBatchBlockV3 = postcard::from_bytes(bytes)?;
    block
        .batches
        .into_iter()
        .map(JournalRollupBatchV3::into_rollup_batch)
        .collect()
}

#[cfg(test)]
mod tests {
    use llm_access_core::{provider::ProviderType, usage::UsageEvent};

    use super::*;
    use crate::{JournalConfig, RollupJournalReader, RollupJournalWriter};

    #[test]
    fn credits_and_missing_metering_survive_durable_rollup_and_change_digest() {
        let events = [
            UsageEvent {
                event_id: "credit-1".into(),
                key_id: "key".into(),
                provider_type: ProviderType::Kiro,
                account_name: Some("account".into()),
                model: Some("claude-opus-5.5".into()),
                credit_usage: Some("1.25".into()),
                ..UsageEvent::default()
            },
            UsageEvent {
                event_id: "credit-2".into(),
                key_id: "key".into(),
                provider_type: ProviderType::Kiro,
                account_name: Some("account".into()),
                model: Some("claude-opus-5.5".into()),
                credit_usage_missing: true,
                ..UsageEvent::default()
            },
        ];
        let batch = UsageRollupBatch::from_usage_events("batch".into(), None, 1, &events)
            .expect("isolated credit accounting fixture");
        assert_eq!(batch.account_model_deltas[0].credit_total, 1.25);
        assert_eq!(batch.account_model_deltas[0].credit_missing_events, 1);
        let dir = tempfile::tempdir().expect("isolated credit accounting fixture");
        let mut writer = RollupJournalWriter::open(JournalConfig::new(dir.path().to_owned()))
            .expect("isolated credit accounting fixture");
        writer
            .append_batches(std::slice::from_ref(&batch))
            .expect("isolated credit accounting fixture");
        let path = writer
            .seal_current_file()
            .expect("isolated credit accounting fixture");
        let decoded = RollupJournalReader::open(&path)
            .expect("isolated credit accounting fixture")
            .read_all_batches()
            .expect("isolated credit accounting fixture");
        assert_eq!(decoded.as_slice(), std::slice::from_ref(&batch));
        assert_eq!(
            &std::fs::read(path).expect("isolated credit accounting fixture")[..8],
            ROLLUP_FILE_MAGIC_V3
        );
        let mut changed = batch.clone();
        changed.account_model_deltas[0].credit_total += 1.0;
        assert_ne!(
            encode_rollup_batch_v3(&batch).expect("isolated credit accounting fixture"),
            encode_rollup_batch_v3(&changed).expect("isolated credit accounting fixture")
        );
        let old = JournalRollupBatchV2::from_rollup_batch(&batch)
            .into_rollup_batch()
            .expect("isolated credit accounting fixture");
        assert_eq!(old.account_model_deltas[0].credit_total, 0.0);
        assert_eq!(old.account_model_deltas[0].credit_missing_events, 0);
    }

    #[test]
    fn rejects_invalid_credit_extensions_and_unknown_schemas() {
        let event = UsageEvent {
            account_name: Some("account".into()),
            ..UsageEvent::default()
        };
        let batch = UsageRollupBatch::from_usage_events("invalid".into(), None, 1, &[event])
            .expect("isolated credit accounting fixture");
        for invalid in [-1.0, f64::NAN, f64::INFINITY] {
            let mut wire = JournalRollupBatchV3::from_rollup_batch(&batch);
            wire.account_credits[0].credit_total = invalid;
            assert!(wire
                .into_rollup_batch()
                .expect_err("invalid credit metadata must be rejected")
                .to_string()
                .contains("invalid rollup V3 account credits"));
        }
        let mut wire = JournalRollupBatchV3::from_rollup_batch(&batch);
        wire.account_credits.clear();
        assert!(wire
            .into_rollup_batch()
            .expect_err("invalid credit metadata must be rejected")
            .to_string()
            .contains("length mismatch"));
        assert!(decode_rollup_batches(&[], 4).is_err());
    }
}
