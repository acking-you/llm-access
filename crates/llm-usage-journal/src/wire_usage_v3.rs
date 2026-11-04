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

#[cfg(test)]
mod tests {
    use llm_access_core::{provider::ProviderType, store::UsageRollupBatch, usage::UsageEvent};

    use super::*;
    use crate::{
        recover_orphan_active_files, JournalConfig, JournalPreviewReader, JournalReader,
        JournalWriter,
    };

    #[test]
    fn atomic_credit_recovery_survives_preview_orphan_recovery_and_legacy_decode() {
        let event = UsageEvent {
            event_id: "event".into(),
            key_id: "key".into(),
            provider_type: ProviderType::Kiro,
            account_name: Some("account".into()),
            model: Some("claude-opus-5.5".into()),
            credit_usage: Some("2.5".into()),
            ..UsageEvent::default()
        };
        let rollup = UsageRollupBatch::from_usage_events(
            "batch".into(),
            None,
            1,
            std::slice::from_ref(&event),
        )
        .expect("isolated credit accounting fixture");
        let dir = tempfile::tempdir().expect("isolated credit accounting fixture");
        let config = JournalConfig::new(dir.path().to_owned());
        let mut writer = JournalWriter::open_accounted(config.clone())
            .expect("isolated credit accounting fixture");
        writer
            .append_events_with_rollup(std::slice::from_ref(&event), &rollup)
            .expect("isolated credit accounting fixture");
        assert_eq!(
            JournalPreviewReader::open(writer.active_path())
                .expect("isolated credit accounting fixture")
                .read_last_events(10)
                .expect("isolated credit accounting fixture")
                .events
                .len(),
            1
        );
        drop(writer);
        recover_orphan_active_files(&config).expect("isolated credit accounting fixture");
        let path = std::fs::read_dir(dir.path().join("sealed"))
            .expect("isolated credit accounting fixture")
            .next()
            .expect("isolated credit accounting fixture")
            .expect("isolated credit accounting fixture")
            .path();
        let batches = JournalReader::open(&path)
            .expect("isolated credit accounting fixture")
            .read_all_batches()
            .expect("isolated credit accounting fixture");
        assert_eq!(batches[0].rollup.as_ref(), Some(&rollup));
        assert_eq!(
            &std::fs::read(path).expect("isolated credit accounting fixture")[..8],
            USAGE_FILE_MAGIC_V3
        );

        let legacy = crate::wire_usage_v2::JournalUsageBatchV2 {
            events: vec![JournalUsageEventV1::from_usage_event(&event)],
            rollup: Some(crate::wire_rollup_v2::JournalRollupBatchV2::from_rollup_batch(&rollup)),
        };
        let bytes = postcard::to_allocvec(&legacy).expect("isolated credit accounting fixture");
        let old = decode_usage_batch(&bytes, crate::wire_usage_v2::USAGE_FILE_MAGIC_V2)
            .expect("isolated credit accounting fixture");
        let old = old.rollup.expect("isolated credit accounting fixture");
        assert_eq!(old.deltas[0].credit_total, 2.5);
        assert_eq!(old.account_model_deltas[0].credit_total, 0.0);
        assert!(!old.account_model_deltas[0].credit_accounting_recorded);
        assert!(crate::wire_usage_v2::decode_usage_batch(&bytes, USAGE_FILE_MAGIC_V3).is_err());
    }
}
