//! Prism's gradual, account-wide draining. Existing wire identities never move.
use super::*;

impl AccountSessions {
    pub(super) fn rotate(
        &mut self,
        policy: CodexSessionCapacityConfig,
        now: Instant,
    ) -> Option<serde_json::Value> {
        let active = self.active_roots(policy, now);
        if self
            .roots
            .iter()
            .any(|(id, root)| active.contains(id) && root.draining_since.is_some())
        {
            return None;
        }
        let families = self.active_family_threads(Duration::from_secs(policy.window_seconds), now);
        let mut demand = HashMap::<&str, usize>::new();
        for ((class, owner, _), binding) in &self.bindings {
            if *class == SessionClass::Ordinary
                && (binding.assignment.synthetic_subagent
                    || binding.assignment.parent_thread_id.is_none())
                && families.contains(&(owner.clone(), binding.assignment.thread_id.clone()))
            {
                *demand.entry(owner).or_default() += 1;
            }
        }
        let mut roots: Vec<_> = self
            .roots
            .iter()
            .filter(|(id, root)| active.contains(*id) && root.thread_id.is_some())
            .collect();
        roots.sort_by_key(|(id, root)| (root.created_at, &root.owner, *id));
        let selected = roots.iter().find_map(|(id, root)| {
            let jitter = Duration::from_millis(
                id.bytes()
                    .fold(0u64, |hash, byte| hash.wrapping_mul(31).wrapping_add(u64::from(byte)))
                    % 60_001,
            );
            if self.last_rotation_started.is_some_and(|started| {
                now.saturating_duration_since(started)
                    < Duration::from_secs(policy.rotation_gap_seconds) + jitter
            }) {
                return None;
            }
            let key_roots = roots
                .iter()
                .filter(|(_, other)| other.owner == root.owner)
                .count();
            let excess = roots.len() > policy.max_root_sessions as usize
                && key_roots > 1
                && demand.get(root.owner.as_str()).copied().unwrap_or(0)
                    <= (key_roots - 1).saturating_mul(policy.max_children_per_root as usize + 1);
            let old = now.saturating_duration_since(root.created_at)
                >= Duration::from_secs(policy.rotation_seconds) + jitter;
            (excess || old).then(|| {
                (
                    (*id).clone(),
                    if excess { "excess_roots" } else { "root_age" },
                    duration_ms(now.saturating_duration_since(root.created_at)),
                )
            })
        });
        let (session, reason, age_ms) = selected?;
        let root = self.roots.get_mut(&session).expect("selected root");
        root.draining_since = Some(now);
        root.last_seen = now;
        self.last_rotation_started = Some(now);
        Some(serde_json::json!({"session_id": session, "reason": reason, "age_ms": age_ms,
            "rotation_seconds": policy.rotation_seconds, "rotation_gap_seconds": policy.rotation_gap_seconds}))
    }
}
