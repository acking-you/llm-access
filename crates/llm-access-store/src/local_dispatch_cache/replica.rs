//! In-process routing/token replica, split by data, merge, and selection
//! concerns.

mod hydrate;
mod merge;
mod mutations;
mod routing;
mod types;

pub(super) use hydrate::merge_hydrate_full;
pub(super) use merge::{clock_ge, merge_delta_tokens};
pub(super) use mutations::{
    merge_account_delete, merge_anthropic_channel_delete, merge_anthropic_channel_upsert,
    merge_codex_account_upsert, merge_group_delete, merge_group_upsert, merge_key_delete,
    merge_key_upsert, merge_kiro_account_upsert, merge_lazy_slice,
};
pub(super) use routing::{
    drop_account_from_selected_names, expand_selected_account_names, fanout_selected_account_names,
    provider_is_codex, provider_is_kiro,
};
pub use types::{
    AnthropicChannelEntry, CodexRoutingEntry, DispatchReplica, GroupEntry, KeyDispatchEntry,
    KeyRoutePolicy, KiroRoutingEntry, TokenEntry, TokenPlane,
};
pub(super) use types::{RoutingPlane, Tombstone, TombstoneKey};
