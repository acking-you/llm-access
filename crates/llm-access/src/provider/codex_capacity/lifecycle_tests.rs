use super::{
    tests::{input, route},
    *,
};

#[test]
fn default_fills_children_before_opening_the_second_root() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let mut route = route();
    route.session_capacity = CodexSessionCapacityConfig::default();
    let now = Instant::now();
    let mut assignments = Vec::new();
    for index in 0..11 {
        let lease = sessions
            .reserve(&route, &input(&format!("thread-{index}")), now)
            .expect("admission")
            .expect("binding");
        lease.mark_sent(now);
        assignments.push(lease.assignment.clone());
    }
    assert!(assignments[0].parent_thread_id.is_none());
    for child in &assignments[1..9] {
        assert_eq!(child.session_id, assignments[0].session_id);
        assert_eq!(child.parent_thread_id.as_ref(), Some(&assignments[0].thread_id));
    }
    assert!(assignments[9].parent_thread_id.is_none());
    assert_ne!(assignments[9].session_id, assignments[0].session_id);
    assert_eq!(assignments[10].parent_thread_id.as_ref(), Some(&assignments[9].thread_id));
}

#[test]
fn rotation_drains_one_root_preserves_children_and_refuses_new_mounts() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let route = route();
    let now = Instant::now();
    let root = sessions
        .reserve(&route, &input("root"), now)
        .expect("admit")
        .expect("root");
    root.mark_sent(now);
    let child = sessions
        .reserve(&route, &input("child"), now)
        .expect("admit")
        .expect("child");
    child.mark_sent(now);
    let later = now + Duration::from_secs(7261);
    let fresh = sessions
        .reserve(&route, &input("fresh"), later)
        .expect("admit")
        .expect("new root");
    assert_eq!(fresh.rotation.as_ref().expect("rotation")["reason"], "root_age");
    assert!(fresh.assignment.parent_thread_id.is_none());
    assert_ne!(fresh.assignment.session_id, root.assignment.session_id);
    fresh.mark_sent(later);
    let resumed = sessions
        .reserve(&route, &input("child"), later)
        .expect("admit")
        .expect("reuse");
    assert_eq!(resumed.assignment, child.assignment);
    assert_eq!(resumed.decision, "reuse");
    let next = sessions
        .reserve(&route, &input("next"), later + Duration::from_secs(7261))
        .expect("admit")
        .expect("next");
    assert!(next.rotation.is_none(), "live old draining root serializes all rotation");
    assert_eq!(next.assignment.parent_thread_id.as_ref(), Some(&fresh.assignment.thread_id));
    let snapshot = sessions.snapshot(&route.rpm_identity, route.session_capacity, later);
    assert_eq!(snapshot.draining_roots, 1);
    assert_eq!(snapshot.accepting_roots, 1);
}

#[test]
fn starting_drain_refreshes_the_root_window_before_another_rotation() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let mut route = route();
    route.session_capacity.rotation_seconds = 1;
    let now = Instant::now();
    let root = sessions
        .reserve(&route, &input("old"), now)
        .expect("valid rotation fixture")
        .expect("valid rotation fixture");
    root.mark_sent(now);
    sessions
        .accounts
        .lock()
        .get_mut(&route.rpm_identity)
        .expect("valid rotation fixture")
        .roots
        .get_mut(&root.assignment.session_id)
        .expect("valid rotation fixture")
        .created_at = now - Duration::from_secs(120);
    drop(root);
    let later = now + Duration::from_secs(59);
    let next = sessions
        .reserve(&route, &input("next"), later)
        .expect("valid rotation fixture")
        .expect("valid rotation fixture");
    assert!(next.rotation.is_some());
    next.mark_sent(later);
    drop(next);
    let after_old_expiry = now + Duration::from_secs(61);
    let snapshot = sessions.snapshot(&route.rpm_identity, route.session_capacity, after_old_expiry);
    assert_eq!(snapshot.draining_roots, 1, "draining starts a full activity window");
    assert_eq!(snapshot.roots_used, 2);
}

#[test]
fn rotation_is_serial_across_keys_and_never_borrows_a_foreign_host() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let route = route();
    let now = Instant::now();
    let first = sessions
        .reserve(&route, &input("a"), now)
        .expect("admit")
        .expect("first");
    first.mark_sent(now);
    let second_input = SessionInput {
        owner: "key-b".into(),
        ..input("b")
    };
    let second = sessions
        .reserve(&route, &second_input, now)
        .expect("admit")
        .expect("second");
    second.mark_sent(now);
    let later = now + Duration::from_secs(7261);
    let next = sessions
        .reserve(&route, &input("c"), later)
        .expect("admit")
        .expect("third");
    assert!(next.rotation.is_some());
    let other = sessions
        .reserve(
            &route,
            &SessionInput {
                owner: "key-b".into(),
                ..input("d")
            },
            later,
        )
        .expect("admit")
        .expect("fourth");
    assert!(other.rotation.is_none());
    if let Some(parent) = &other.assignment.parent_thread_id {
        assert_eq!(parent, &second.assignment.thread_id);
    }
}
