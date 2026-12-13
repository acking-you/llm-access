//! Local binary journal for llm-access usage diagnostics.

pub mod cli;
pub mod config;
pub mod inspect;
pub mod preview;
pub mod reader;
pub mod recovery;
pub mod retention;
pub mod rollup;
pub mod sink;
pub mod state;
pub mod status;
pub use llm_usage_wire::{wire, wire_rollup_v2};
#[cfg(test)]
mod wire_rollup_v2_tests;
pub use llm_usage_wire::wire_rollup_v3;
#[cfg(test)]
mod wire_rollup_v3_tests;
pub use llm_usage_wire::{wire_usage_v2, wire_usage_v3};
#[cfg(test)]
mod wire_usage_v3_tests;
pub mod writer;
pub mod writer_state;

pub use config::JournalConfig;
pub use inspect::collect_journal_file_lists;
pub use preview::{JournalPreviewReader, JournalPreviewReport};
pub use reader::{JournalBatchStream, JournalFileSummary, JournalReader, JournalStreamReport};
pub use recovery::{recover_orphan_active_files, ActiveRecoveryReport};
pub use rollup::{
    recover_orphan_active_rollup_files, RollupActiveRecoveryReport, RollupJournalBatchStream,
    RollupJournalReader, RollupJournalWriter,
};
pub use state::JournalConsumerState;
pub use status::{
    JournalFileListsSnapshot, JournalFileSnapshot, JournalStatusSnapshot, WorkerProgressSnapshot,
};
pub use wire::{JournalUsageBatchV1, JournalUsageEventV1};
pub use writer::JournalWriter;
