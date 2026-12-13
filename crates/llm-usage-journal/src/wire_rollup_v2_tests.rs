use llm_access_core::store::{AccountModelUsageRollupDelta, UsageRollupBatch};
use llm_usage_wire::wire_rollup_v2::*;

use crate::{
    config::JournalConfig,
    rollup::{RollupJournalReader, RollupJournalWriter},
    wire::{JournalRollupBatchBlockV1, JournalRollupBatchV1},
};

fn batch() -> UsageRollupBatch {
    UsageRollupBatch {
        batch_id: "astra-v2".into(),
        source_node_id: None,
        created_at_ms: 1,
        source_event_count: 1,
        deltas: vec![],
        last_used_at_ms_counts: vec![],
        account_model_deltas: vec![AccountModelUsageRollupDelta {
            provider_type: "codex".into(),
            account_name: "astra-account".into(),
            model: "gpt-6-astra".into(),
            pricing_tier: "long_context_priority".into(),
            cache_write_input_tokens: 200_000,
            input_uncached_tokens: 300_000,
            input_cached_tokens: 100_000,
            output_tokens: 20_000,
            billable_tokens: 410_000,
            usage_missing_events: 0,
            credit_total: 0.0,
            credit_missing_events: 0,
            credit_accounting_recorded: false,
            last_used_at_ms: Some(1),
        }],
    }
}

#[test]
fn ultrafast_pricing_survives_rollup_wire_roundtrip() {
    for tier in ["ultrafast", "long_context_ultrafast"] {
        let mut batch = batch();
        batch.account_model_deltas[0].pricing_tier = tier.into();
        let decoded = JournalRollupBatchV2::from_rollup_batch(&batch)
            .into_rollup_batch()
            .expect("valid protocol regression fixture");
        assert_eq!(decoded.account_model_deltas[0].pricing_tier, tier);
    }
}

#[test]
fn v2_roundtrip_persists_pricing_and_digest_covers_it() {
    let batch = batch();
    let dir = tempfile::tempdir().expect("valid rollup journal fixture");
    let mut writer = RollupJournalWriter::open(JournalConfig::new(dir.path().to_path_buf()))
        .expect("valid rollup journal fixture");
    writer
        .append_batches(std::slice::from_ref(&batch))
        .expect("valid rollup journal fixture");
    let path = writer
        .seal_current_file()
        .expect("valid rollup journal fixture");
    assert_eq!(
        &std::fs::read(&path).expect("valid rollup journal fixture")[..8],
        crate::wire_rollup_v3::ROLLUP_FILE_MAGIC_V3
    );
    assert_eq!(
        RollupJournalReader::open(&path)
            .expect("valid rollup journal fixture")
            .read_all_batches()
            .expect("valid rollup journal fixture"),
        vec![batch.clone()]
    );
    let original = encode_rollup_batch_v2(&batch).expect("valid rollup journal fixture");
    let mut changed = batch.clone();
    changed.account_model_deltas[0].cache_write_input_tokens += 1;
    assert_ne!(original, encode_rollup_batch_v2(&changed).expect("valid rollup journal fixture"));
    changed = batch;
    changed.account_model_deltas[0].pricing_tier = "standard".into();
    assert_ne!(original, encode_rollup_batch_v2(&changed).expect("valid rollup journal fixture"));
}

#[test]
fn explicit_v1_decode_initializes_missing_pricing_without_guessing_v2() {
    let old = JournalRollupBatchBlockV1 {
        batches: vec![
            JournalRollupBatchV1::from_rollup_batch(&batch()),
            JournalRollupBatchV1::from_rollup_batch(&batch()),
        ],
    };
    let bytes = postcard::to_allocvec(&old).expect("valid rollup journal fixture");
    let decoded = decode_rollup_batches(&bytes, 1).expect("valid rollup journal fixture");
    assert_eq!(decoded.len(), 2);
    for batch in decoded {
        assert_eq!(batch.account_model_deltas[0].cache_write_input_tokens, 0);
        assert_eq!(batch.account_model_deltas[0].pricing_tier, "standard");
        assert_eq!(batch.account_model_deltas[0].input_uncached_tokens, 300_000);
    }
    assert!(decode_rollup_batches(&bytes, 2).is_err());
    assert!(decode_rollup_batches(&bytes, 3).is_err());
}
