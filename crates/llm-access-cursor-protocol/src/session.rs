//! Small request-sequence cache used only for diagnostics.

use std::{
    collections::{HashMap, VecDeque},
    sync::{LazyLock, Mutex},
};

const SESSION_IDLE_TTL_MS: u64 = 30 * 60 * 1000;
/// Maximum diagnostic session entries retained in memory.
pub const MAX_SESSIONS: usize = 10_000;

/// Last request sequence observed for one client session.
#[derive(Debug, Clone)]
pub struct SessionState {
    /// Monotonic request sequence within the session.
    pub seq: u64,
    last_seen: u64,
}

#[derive(Default)]
struct SessionStore {
    map: HashMap<String, SessionState>,
    order: VecDeque<String>,
}

static SESSIONS: LazyLock<Mutex<SessionStore>> =
    LazyLock::new(|| Mutex::new(SessionStore::default()));

/// Load a non-expired diagnostic session.
pub fn existing_session(session_id: Option<&str>, now: u64) -> Option<SessionState> {
    let id = session_id?;
    let mut store = SESSIONS.lock().expect("session lock");
    let state = store.map.get(id).cloned()?;
    if now.saturating_sub(state.last_seen) > SESSION_IDLE_TTL_MS {
        store.map.remove(id);
        store.order.retain(|item| item != id);
        return None;
    }
    Some(state)
}

/// Record one request and return its new session sequence.
pub fn record_session_request(
    session_id: Option<&str>,
    prior: Option<&SessionState>,
    now: u64,
) -> Option<SessionState> {
    let id = session_id?;
    let mut store = SESSIONS.lock().expect("session lock");
    let next = SessionState {
        seq: prior.map_or(1, |state| state.seq.saturating_add(1)),
        last_seen: now,
    };

    store.order.retain(|item| item != id);
    store.order.push_back(id.to_string());
    store.map.insert(id.to_string(), next.clone());
    while store.order.len() > MAX_SESSIONS {
        if let Some(evicted) = store.order.pop_front() {
            store.map.remove(&evicted);
        }
    }
    Some(next)
}

#[cfg(test)]
pub fn reset_sessions_for_test() {
    let mut store = SESSIONS.lock().expect("session lock");
    store.map.clear();
    store.order.clear();
}
