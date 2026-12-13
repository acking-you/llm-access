use llm_access_core::{provider::ProviderType, store::UsageRollupBatch, usage::UsageEvent};
use llm_usage_wire::{
    wire_rollup_v2::JournalRollupBatchV2,
    wire_rollup_v3::{encode_rollup_batch_v3, ROLLUP_FILE_MAGIC_V3},
};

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
