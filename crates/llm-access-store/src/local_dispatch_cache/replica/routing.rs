//! Deterministic account selection and group fan-out.

use hashbrown::{HashMap, HashSet};
use llm_access_core::store::{PROVIDER_CODEX, PROVIDER_KIRO};

use super::{GroupEntry, KeyDispatchEntry, RoutingPlane};

/// Expand a key's selected account names from the live replica maps.
pub(in crate::local_dispatch_cache) fn expand_selected_account_names(
    routing: &RoutingPlane,
    provider: &str,
    strategy: &str,
    group_id: Option<&str>,
    fixed_account_name: Option<&str>,
    auto_account_names: &[String],
) -> Vec<String> {
    let mut default_pool = if provider_is_kiro(provider) {
        routing.kiro_accounts.keys().cloned().collect::<Vec<_>>()
    } else if provider_is_codex(provider) {
        routing.codex_accounts.keys().cloned().collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    default_pool.sort_unstable();
    let selected = match strategy {
        "fixed" => {
            if let Some(group_id) = group_id.filter(|value| !value.is_empty()) {
                routing
                    .groups_by_id
                    .get(group_id)
                    .map(|group| group.account_names.clone())
                    .filter(|names| names.len() == 1)
                    .unwrap_or_default()
            } else {
                fixed_account_name
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(|value| vec![value.to_string()])
                    .unwrap_or_default()
            }
        },
        _ => {
            if let Some(group_id) = group_id.filter(|value| !value.is_empty()) {
                if let Some(group) = routing.groups_by_id.get(group_id) {
                    if !group.account_names.is_empty() {
                        return filter_active_names(routing, provider, group.account_names.clone());
                    }
                }
            }
            if !auto_account_names.is_empty() {
                return filter_active_names(routing, provider, auto_account_names.to_vec());
            }
            default_pool
        },
    };
    filter_active_names(routing, provider, selected)
}

/// Recompute selected names for default-pool and grouped keys of one provider.
pub(in crate::local_dispatch_cache) fn fanout_selected_account_names(
    routing: &mut RoutingPlane,
    provider: &str,
) {
    let mut default_pool = if provider_is_kiro(provider) {
        routing.kiro_accounts.keys().cloned().collect::<Vec<_>>()
    } else if provider_is_codex(provider) {
        routing.codex_accounts.keys().cloned().collect::<Vec<_>>()
    } else {
        return;
    };
    default_pool.sort_unstable();
    let active_names = default_pool.iter().cloned().collect::<HashSet<_>>();
    for key in routing.keys_by_id.values_mut() {
        if key.provider_type != provider {
            continue;
        }
        if let Some(group_id) = key.account_group_id.as_deref() {
            if let Some(group) = routing.groups_by_id.get(group_id) {
                key.selected_account_names = group
                    .account_names
                    .iter()
                    .filter(|name| active_names.contains(*name))
                    .cloned()
                    .collect();
                refresh_model_group_preferences(key, &routing.groups_by_id);
                continue;
            }
        }
        if key.uses_default_account_pool {
            key.selected_account_names = default_pool.clone();
        }
        refresh_model_group_preferences(key, &routing.groups_by_id);
    }
}

fn filter_active_names(
    routing: &RoutingPlane,
    provider: &str,
    mut names: Vec<String>,
) -> Vec<String> {
    names.retain(|name| {
        if provider_is_kiro(provider) {
            routing.kiro_accounts.contains_key(name)
        } else if provider_is_codex(provider) {
            routing.codex_accounts.contains_key(name)
        } else {
            false
        }
    });
    names
}

pub(super) fn refresh_all_model_group_preferences(routing: &mut RoutingPlane) {
    let groups = &routing.groups_by_id;
    for key in routing.keys_by_id.values_mut() {
        refresh_model_group_preferences(key, groups);
    }
}

fn refresh_model_group_preferences(
    key: &mut KeyDispatchEntry,
    groups: &HashMap<String, GroupEntry>,
) {
    let selected = key
        .selected_account_names
        .iter()
        .map(String::as_str)
        .collect::<HashSet<_>>();
    key.policy.model_group_preferred_account_names = key
        .policy
        .model_group_preference_group_ids
        .iter()
        .filter_map(|(model, group_id)| {
            let group = groups.get(group_id)?;
            let names = group
                .account_names
                .iter()
                .filter(|name| selected.contains(name.as_str()))
                .cloned()
                .collect::<Vec<_>>();
            Some((model.clone(), names))
        })
        .collect();
}

/// Drop a deleted account name from every key's selected set, then fan-out.
pub(in crate::local_dispatch_cache) fn drop_account_from_selected_names(
    routing: &mut RoutingPlane,
    provider: &str,
    account_name: &str,
) {
    for key in routing.keys_by_id.values_mut() {
        if key.provider_type != provider {
            continue;
        }
        key.selected_account_names
            .retain(|name| name != account_name);
    }
    fanout_selected_account_names(routing, provider);
}

pub(in crate::local_dispatch_cache) fn provider_is_kiro(provider: &str) -> bool {
    provider == PROVIDER_KIRO
}

pub(in crate::local_dispatch_cache) fn provider_is_codex(provider: &str) -> bool {
    provider == PROVIDER_CODEX
}
