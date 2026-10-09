use super::*;

pub(super) fn route() -> ProviderCodexRoute {
    let mut route = super::super::tests::codex_route_for_account("capacity-a", "token");
    route.session_capacity = CodexSessionCapacityConfig {
        max_root_sessions: 1,
        window_seconds: 60,
        subagent_fallback_enabled: true,
        max_children_per_root: 2,
        ..CodexSessionCapacityConfig::default()
    };
    route
}
pub(super) fn input(thread: &str) -> SessionInput {
    SessionInput {
        class: SessionClass::Ordinary,
        owner: "key-a".into(),
        root: thread.into(),
        thread: thread.into(),
        parent: None,
        continuation: false,
        previous_response_id: None,
        mountable: true,
    }
}

fn review_input(thread: &str) -> SessionInput {
    SessionInput {
        class: SessionClass::InternalReview,
        root: "root".into(),
        parent: Some("parent".into()),
        mountable: false,
        ..input(thread)
    }
}

#[test]
fn reviews_preserve_parent_identity_without_consuming_or_refreshing_ordinary_capacity() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let mut route = route();
    route.session_capacity.max_children_per_root = 0;
    let now = Instant::now();
    let root = sessions
        .reserve(&route, &input("root"), now)
        .expect("admit root")
        .expect("root lease");
    root.mark_sent(now);
    drop(root);
    let later = now + Duration::from_secs(50);
    let before = sessions.snapshot(&route.rpm_identity, route.session_capacity, later);
    let review = review_input("reviewer");
    sessions
        .preview(&route, &review, later)
        .expect("review preview");
    let lease = sessions
        .reserve(&route, &review, later)
        .expect("review ignores ordinary limits")
        .expect("review lease");
    let after = sessions.snapshot(&route.rpm_identity, route.session_capacity, later);
    assert_eq!(after.roots_used, before.roots_used);
    assert_eq!(after.roots_reserved, before.roots_reserved);
    assert_eq!(after.in_flight, before.in_flight + 1);
    lease.mark_sent(later);
    assert_eq!(lease.decision, "internal_review");
    assert!(!lease.assignment.synthetic_subagent);
    assert_eq!(
        lease.assignment.session_id,
        sessions
            .identities
            .scope()
            .account_node(&route.rpm_identity, &review.owner, "root")
            .expect("mapped identity")
    );
    assert_eq!(
        lease.assignment.thread_id,
        sessions
            .identities
            .scope()
            .account_node(&route.rpm_identity, &review.owner, "reviewer")
            .expect("mapped identity")
    );
    assert_eq!(
        lease.assignment.parent_thread_id,
        Some(
            sessions
                .identities
                .scope()
                .account_node(&route.rpm_identity, &review.owner, "parent")
                .expect("mapped identity")
        )
    );
    let after = sessions.snapshot(&route.rpm_identity, route.session_capacity, later);
    assert_eq!(after.next_root_expiry_ms, before.next_root_expiry_ms);
    assert_eq!(after.native_subagent_threads, 0);
    assert_eq!(after.mounted_sessions, 0);
    assert_eq!(after.new_children_in_window, 0);
    assert_eq!(
        sessions
            .reserve(&route, &input("another"), later)
            .expect("valid Codex regression fixture")
            .expect("valid Codex regression fixture")
            .decision,
        "expanded_root"
    );
    let expired = later + Duration::from_secs(10);
    assert_eq!(
        sessions
            .snapshot(&route.rpm_identity, route.session_capacity, expired)
            .roots_used,
        0,
        "active review cannot pin the ordinary root after its window expires"
    );
    assert!(sessions.reserve(&route, &input("another"), expired).is_ok());
    let again = sessions
        .reserve(&route, &review, expired)
        .expect("reuse review")
        .expect("review lease");
    assert_eq!(again.assignment, lease.assignment);
}

#[test]
fn review_bindings_and_response_owners_cannot_be_reused_by_ordinary_requests() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let route = route();
    let now = Instant::now();
    let root = sessions
        .reserve(&route, &input("occupied"), now)
        .expect("admit root")
        .expect("root lease");
    root.mark_sent(now);
    let mut review = review_input("reviewer");
    let lease = sessions
        .reserve(&route, &review, now)
        .expect("admit review")
        .expect("review lease");
    lease.mark_sent(now);
    lease.remember_response(&serde_json::json!({"id":"resp_review", "output":[]}));
    review.previous_response_id = Some("resp_review".into());
    review.continuation = true;
    assert_eq!(sessions.continuation_identity(&review), Some(route.rpm_identity.clone()));
    let mut ordinary = SessionInput {
        class: SessionClass::Ordinary,
        ..review.clone()
    };
    assert!(sessions.bound_identity(&ordinary).is_none());
    assert!(sessions.continuation_identity(&ordinary).is_none());
    assert_eq!(
        sessions
            .reserve(&route, &ordinary, now)
            .expect_err("no cross-class continuation")
            .reason,
        "session_continuation_unbound"
    );
    ordinary.continuation = false;
    ordinary.previous_response_id = None;
    let ordinary_lease = sessions
        .reserve(&route, &ordinary, now)
        .expect("valid Codex regression fixture")
        .expect("valid Codex regression fixture");
    assert_eq!(ordinary_lease.decision, "native_subagent");
    ordinary_lease.mark_sent(now);
    assert_eq!(
        sessions
            .snapshot(&route.rpm_identity, route.session_capacity, now)
            .roots_used,
        2
    );
    assert!(sessions.continuation_identity(&ordinary).is_none());
}

#[test]
fn reviews_keep_leases_with_root_admission_disabled_and_rollback_unsent_bindings() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let mut route = route();
    route.session_capacity.max_root_sessions = 0;
    let now = Instant::now();
    let review = review_input("reviewer");
    let lease = sessions
        .reserve(&route, &review, now)
        .expect("admit review")
        .expect("review still gets a lease");
    drop(lease);
    assert!(sessions.accounts.lock()[&route.rpm_identity]
        .bindings
        .is_empty());
    let lease = sessions
        .reserve(&route, &review, now)
        .expect("admit review")
        .expect("review lease");
    lease.mark_sent(now);
    let assignment = lease.assignment.clone();
    drop(lease);
    let again = sessions
        .reserve(&route, &review, now)
        .expect("reuse review")
        .expect("review lease");
    assert_eq!(again.assignment, assignment);
    assert_eq!(
        sessions
            .snapshot(&route.rpm_identity, route.session_capacity, now)
            .roots_used,
        0
    );
}

#[test]
fn review_cache_is_bounded_and_evicts_only_idle_reviews() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let route = route();
    let now = Instant::now();
    let ordinary = sessions
        .reserve(&route, &input("root"), now)
        .expect("admit root")
        .expect("root lease");
    ordinary.mark_sent(now);
    drop(ordinary);
    let mut leases = Vec::new();
    for index in 0..MAX_REVIEW_BINDINGS {
        let lease = sessions
            .reserve(&route, &review_input(&format!("review-{index}")), now)
            .expect("admit review")
            .expect("review lease");
        lease.mark_sent(now);
        leases.push(lease);
    }
    let extra = review_input("extra");
    sessions
        .preview(&route, &review_input("review-0"), now)
        .expect("existing active review can reuse");
    let error = sessions
        .reserve(&route, &extra, now)
        .expect_err("active reviews cannot be evicted");
    assert_eq!(error.reason, "review_sessions_full");
    assert_eq!(error.retry_after_ms, 1_000);
    drop(leases.pop());
    let extra = sessions
        .reserve(&route, &extra, now)
        .expect("evict idle review")
        .expect("review lease");
    extra.mark_sent(now);
    {
        let accounts = sessions.accounts.lock();
        let account = &accounts[&route.rpm_identity];
        assert_eq!(account.review_bindings().count(), MAX_REVIEW_BINDINGS);
        assert_eq!(account.ordinary_bindings().count(), 1);
        assert!(!account.bindings.contains_key(
            &review_input(&format!("review-{}", MAX_REVIEW_BINDINGS - 1))
                .binding_key(&format!("review-{}", MAX_REVIEW_BINDINGS - 1))
        ));
    }
    drop(extra);
    drop(leases);
    let later = now + REVIEW_BINDING_RETENTION;
    sessions.snapshot(&route.rpm_identity, route.session_capacity, later);
    let accounts = sessions.accounts.lock();
    assert_eq!(accounts[&route.rpm_identity].review_bindings().count(), 0);
    assert_eq!(accounts[&route.rpm_identity].ordinary_bindings().count(), 1);
}

#[test]
fn review_response_ownership_is_bounded_while_active_lease_survives_expiry() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let route = route();
    let now = Instant::now();
    let review = review_input("reviewer");
    let lease = sessions
        .reserve(&route, &review, now)
        .expect("admit review")
        .expect("review lease");
    lease.mark_sent(now);
    for index in 0..MAX_REVIEW_RESPONSES_PER_BINDING {
        lease.remember_response(&serde_json::json!({"id":format!("resp-{index}"), "output":[]}));
    }
    // Give the oldest entry a distinct timestamp without sleeping.
    sessions
        .accounts
        .lock()
        .get_mut(&route.rpm_identity)
        .expect("account")
        .bindings
        .get_mut(&lease.key)
        .expect("binding")
        .responses
        .insert("resp-0".into(), now - Duration::from_secs(1));
    lease.remember_response(&serde_json::json!({"id":"resp-new", "output":[]}));
    {
        let accounts = sessions.accounts.lock();
        let responses = &accounts[&route.rpm_identity].bindings[&lease.key].responses;
        assert_eq!(responses.len(), MAX_REVIEW_RESPONSES_PER_BINDING);
        assert!(!responses.contains_key("resp-0"));
        assert!(responses.contains_key("resp-new"));
    }
    let later = now + REVIEW_BINDING_RETENTION;
    assert_eq!(
        sessions
            .snapshot(&route.rpm_identity, route.session_capacity, later)
            .in_flight,
        1
    );
    drop(lease);
    assert_eq!(
        sessions
            .snapshot(&route.rpm_identity, route.session_capacity, later)
            .in_flight,
        0
    );
    assert!(sessions.accounts.lock()[&route.rpm_identity]
        .bindings
        .is_empty());
}

#[test]
fn unsent_reservations_rollback_but_exposed_roots_do_not() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let mut route = route();
    route.session_capacity.subagent_fallback_enabled = false;
    let now = Instant::now();
    let lease = sessions
        .reserve(&route, &input("root"), now)
        .expect("capacity test fixture")
        .expect("capacity test fixture");
    assert_eq!(
        sessions
            .snapshot(&route.rpm_identity, route.session_capacity, now)
            .roots_reserved,
        1
    );
    assert_eq!(
        sessions
            .reserve(&route, &input("other"), now)
            .expect("valid Codex regression fixture")
            .expect("valid Codex regression fixture")
            .decision,
        "expanded_root"
    );
    drop(lease);
    assert_eq!(
        sessions
            .snapshot(&route.rpm_identity, route.session_capacity, now)
            .roots_used,
        0
    );
    let lease = sessions
        .reserve(&route, &input("root"), now)
        .expect("capacity test fixture")
        .expect("capacity test fixture");
    lease.mark_sent(now);
    drop(lease);
    assert_eq!(
        sessions
            .reserve(&route, &input("other"), now)
            .expect("valid Codex regression fixture")
            .expect("valid Codex regression fixture")
            .decision,
        "expanded_root"
    );
    assert!(sessions
        .reserve(&route, &input("other"), now + Duration::from_secs(60))
        .is_ok());
}

#[test]
fn native_children_share_roots_and_refresh_the_exposure_window() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let route = route();
    let now = Instant::now();
    let other = SessionInput {
        mountable: false,
        ..input("other")
    };
    let root = sessions
        .reserve(&route, &input("root"), now)
        .expect("capacity test fixture")
        .expect("capacity test fixture");
    root.mark_sent(now);
    let root_id = root.assignment.session_id.clone();
    drop(root);
    let child = SessionInput {
        root: "root".into(),
        parent: Some("root".into()),
        ..input("child")
    };
    let lease = sessions
        .reserve(&route, &child, now + Duration::from_secs(50))
        .expect("capacity test fixture")
        .expect("capacity test fixture");
    assert_eq!(lease.assignment.session_id, root_id);
    assert_ne!(lease.assignment.thread_id, root_id);
    assert_eq!(lease.assignment.parent_thread_id.as_deref(), Some(root_id.as_str()));
    lease.mark_sent(now + Duration::from_secs(50));
    drop(lease);
    assert_eq!(
        sessions
            .snapshot(&route.rpm_identity, route.session_capacity, now + Duration::from_secs(60))
            .roots_used,
        1
    );
    assert_eq!(
        sessions
            .reserve(&route, &other, now + Duration::from_secs(60))
            .expect("valid Codex regression fixture")
            .expect("valid Codex regression fixture")
            .decision,
        "expanded_root"
    );
    assert!(sessions
        .reserve(&route, &other, now + Duration::from_secs(110))
        .is_ok());
}

#[test]
fn overflow_has_distinct_threads_stable_reuse_and_caller_isolation() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let route = route();
    let now = Instant::now();
    let root = sessions
        .reserve(&route, &input("root"), now)
        .expect("capacity test fixture")
        .expect("capacity test fixture");
    root.mark_sent(now);
    sessions
        .preview(&route, &input("extra"), now)
        .expect("child preview");
    let child = sessions
        .reserve(&route, &input("extra"), now)
        .expect("capacity test fixture")
        .expect("capacity test fixture");
    child.mark_sent(now);
    assert_eq!(child.assignment.session_id, root.assignment.session_id);
    assert_ne!(child.assignment.thread_id, root.assignment.thread_id);
    assert!(child.assignment.synthetic_subagent);
    let again = sessions
        .reserve(&route, &input("extra"), now)
        .expect("capacity test fixture")
        .expect("capacity test fixture");
    assert_eq!(again.assignment, child.assignment);
    let descendant = SessionInput {
        root: "extra".into(),
        parent: Some("extra".into()),
        ..input("grandchild")
    };
    let descendant = sessions
        .reserve(&route, &descendant, now)
        .expect("capacity test fixture")
        .expect("capacity test fixture");
    assert_eq!(descendant.assignment.session_id, root.assignment.session_id);
    assert_eq!(
        descendant.assignment.parent_thread_id.as_deref(),
        Some(child.assignment.thread_id.as_str())
    );
    let foreign = SessionInput {
        owner: "key-b".into(),
        ..input("foreign")
    };
    let foreign = sessions
        .reserve(&route, &foreign, now)
        .expect("valid Codex regression fixture")
        .expect("valid Codex regression fixture");
    assert_eq!(foreign.decision, "expanded_root");
    assert_ne!(foreign.assignment.session_id, root.assignment.session_id);
    assert!(foreign.assignment.parent_thread_id.is_none());
    assert_eq!(
        sessions
            .snapshot(&route.rpm_identity, route.session_capacity, now)
            .new_children_in_window,
        1
    );
}

#[test]
fn synthetic_children_reference_the_root_thread_not_a_distinct_session_id() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let route = route();
    let now = Instant::now();
    let root = sessions
        .reserve(
            &route,
            &SessionInput {
                root: "session".into(),
                ..input("root-thread")
            },
            now,
        )
        .expect("valid Codex regression fixture")
        .expect("valid Codex regression fixture");
    root.mark_sent(now);
    let child = sessions
        .reserve(&route, &input("independent"), now)
        .expect("valid Codex regression fixture")
        .expect("valid Codex regression fixture");
    assert_eq!(child.assignment.session_id, root.assignment.session_id);
    assert_eq!(child.assignment.parent_thread_id.as_ref(), Some(&root.assignment.thread_id));
    assert_ne!(child.assignment.parent_thread_id.as_ref(), Some(&root.assignment.session_id));
}

#[test]
fn an_orphan_native_child_never_becomes_a_synthetic_host() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let route = route();
    let now = Instant::now();
    let native = sessions
        .reserve(
            &route,
            &SessionInput {
                root: "unobserved-root".into(),
                parent: Some("native-parent".into()),
                ..input("native-child")
            },
            now,
        )
        .expect("valid Codex regression fixture")
        .expect("valid Codex regression fixture");
    native.mark_sent(now);
    let next = sessions
        .reserve(&route, &input("independent"), now)
        .expect("valid Codex regression fixture")
        .expect("valid Codex regression fixture");
    assert_eq!(next.decision, "expanded_root");
    assert!(next.assignment.parent_thread_id.is_none());
}

#[test]
fn fills_root_target_then_children_and_expands_without_synthetic_descendants() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let mut route = route();
    route.session_capacity.fill_subagents_first = false;
    route.session_capacity.max_root_sessions = 2;
    route.session_capacity.max_children_per_root = 1;
    let now = Instant::now();
    let mut roots = Vec::new();
    for thread in ["first", "second"] {
        let lease = sessions
            .reserve(&route, &input(thread), now)
            .expect("reserve")
            .expect("lease");
        assert_eq!(lease.decision, "new_root");
        roots.push(lease.assignment.thread_id.clone());
        lease.mark_sent(now);
    }
    let a = sessions
        .reserve(&route, &input("a"), now)
        .expect("reserve")
        .expect("lease");
    let b = sessions
        .reserve(&route, &input("b"), now)
        .expect("reserve")
        .expect("lease");
    assert!(a.assignment.synthetic_subagent && b.assignment.synthetic_subagent);
    assert_ne!(a.assignment.session_id, b.assignment.session_id);
    for lease in [&a, &b] {
        assert!(roots.contains(
            lease
                .assignment
                .parent_thread_id
                .as_ref()
                .expect("direct parent")
        ));
    }
    let expanded = sessions
        .reserve(&route, &input("overflow"), now)
        .expect("reserve")
        .expect("lease");
    assert_eq!(expanded.decision, "expanded_root");
    assert!(!expanded.assignment.synthetic_subagent);
    drop(expanded);
    drop(a);
    let replacement = sessions
        .reserve(&route, &input("replacement"), now)
        .expect("reserve")
        .expect("lease");
    assert!(replacement.assignment.synthetic_subagent, "unsent child releases its slot");
}

#[test]
fn burst_expands_roots_instead_of_rejecting_child_creation() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let route = route();
    let now = Instant::now();
    let mut roots = HashSet::new();
    for index in 0..40 {
        let lease = sessions
            .reserve(&route, &input(&format!("thread-{index}")), now)
            .expect("packing is not admission")
            .expect("lease");
        if !lease.assignment.synthetic_subagent {
            roots.insert(lease.assignment.thread_id.clone());
        } else {
            assert!(roots.contains(
                lease
                    .assignment
                    .parent_thread_id
                    .as_ref()
                    .expect("root parent")
            ));
        }
        lease.mark_sent(now);
    }
    assert_eq!(roots.len(), 14);
    assert_eq!(
        sessions
            .snapshot(&route.rpm_identity, route.session_capacity, now)
            .new_children_in_window,
        26
    );
}

#[test]
fn another_caller_opens_its_own_root_instead_of_mounting_foreign_history() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let mut route = route();
    route.session_capacity.max_root_sessions = 2;
    let now = Instant::now();
    let root = sessions
        .reserve(&route, &input("root"), now)
        .expect("reserve result")
        .expect("reserve lease");
    root.mark_sent(now);
    let other = SessionInput {
        owner: "key-b".into(),
        ..input("other")
    };
    let lease = sessions
        .reserve(&route, &other, now)
        .expect("reserve result")
        .expect("reserve lease");
    assert_eq!(lease.decision, "new_root");
    assert_ne!(lease.assignment.session_id, root.assignment.session_id);
}

#[test]
fn chooses_the_root_with_fewer_subagents_before_considering_recency() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let mut route = route();
    route.session_capacity.max_root_sessions = 2;
    route.session_capacity.max_children_per_root = 4;
    let now = Instant::now();
    let first = sessions
        .reserve(&route, &input("first-root"), now)
        .expect("reserve result")
        .expect("reserve lease");
    let first_id = first.assignment.session_id.clone();
    first.mark_sent(now);
    let second_input = SessionInput {
        mountable: false,
        ..input("second-root")
    };
    let second = sessions
        .reserve(&route, &second_input, now + Duration::from_millis(1))
        .expect("reserve result")
        .expect("reserve lease");
    let second_id = second.assignment.session_id.clone();
    second.mark_sent(now + Duration::from_millis(1));
    drop(first);
    drop(second);

    let first_child = sessions
        .reserve(&route, &input("first-child"), now + Duration::from_millis(2))
        .expect("reserve result")
        .expect("reserve lease");
    let chosen_root = first_child.assignment.session_id.clone();
    assert!([&first_id, &second_id].contains(&&chosen_root));
    first_child.mark_sent(now + Duration::from_millis(2));
    drop(first_child);
    let second_child = sessions
        .reserve(&route, &input("second-child"), now + Duration::from_millis(3))
        .expect("reserve result")
        .expect("reserve lease");
    assert_ne!(second_child.assignment.session_id, chosen_root);
    assert!(second_child.assignment.synthetic_subagent);
}

#[test]
fn returning_idle_child_keeps_identity_when_its_slot_has_been_reused() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let mut route = route();
    route.session_capacity.max_children_per_root = 1;
    let now = Instant::now();
    let root = sessions
        .reserve(&route, &input("root"), now)
        .expect("reserve")
        .expect("lease");
    root.mark_sent(now);
    let child = sessions
        .reserve(&route, &input("child"), now)
        .expect("reserve")
        .expect("lease");
    let identity = child.assignment.clone();
    child.mark_sent(now);
    drop(child);
    let later = now + Duration::from_secs(61);
    let replacement = sessions
        .reserve(&route, &input("replacement"), later)
        .expect("reserve")
        .expect("lease");
    replacement.mark_sent(later);
    assert!(replacement.assignment.synthetic_subagent);
    let returning = sessions
        .reserve(&route, &input("child"), later)
        .expect("stable identity")
        .expect("lease");
    assert_eq!(returning.assignment, identity);
}

#[test]
fn pinned_child_keeps_root_active_but_full_pool_can_expand() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let mut route = route();
    route.session_capacity.max_children_per_root = 1;
    let now = Instant::now();
    let root = sessions
        .reserve(&route, &input("root"), now)
        .expect("reserve")
        .expect("lease");
    root.mark_sent(now);
    drop(root);
    let child = sessions
        .reserve(&route, &input("child"), now)
        .expect("reserve")
        .expect("lease");
    child.mark_sent(now);
    let later = now + Duration::from_secs(120);
    assert_eq!(
        sessions
            .snapshot(&route.rpm_identity, route.session_capacity, later)
            .roots_used,
        1
    );
    let expanded = sessions
        .reserve(&route, &input("other"), later)
        .expect("expand")
        .expect("lease");
    assert_eq!(expanded.decision, "expanded_root");
    assert_ne!(expanded.assignment.session_id, child.assignment.session_id);
}

#[test]
fn active_native_descendant_pins_its_synthetic_family_without_another_slot() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let mut route = route();
    route.session_capacity.max_children_per_root = 1;
    let now = Instant::now();
    let root = sessions
        .reserve(&route, &input("root"), now)
        .expect("reserve")
        .expect("lease");
    root.mark_sent(now);
    drop(root);
    let child = sessions
        .reserve(&route, &input("child"), now)
        .expect("reserve")
        .expect("lease");
    let identity = child.assignment.clone();
    child.mark_sent(now);
    drop(child);
    let descendant = SessionInput {
        root: "child".into(),
        parent: Some("child".into()),
        ..input("native-descendant")
    };
    let native = sessions
        .reserve(&route, &descendant, now + Duration::from_secs(50))
        .expect("native family")
        .expect("lease");
    native.mark_sent(now + Duration::from_secs(50));
    assert!(!native.assignment.synthetic_subagent);
    assert_eq!(native.assignment.session_id, identity.session_id);
    assert_eq!(native.assignment.parent_thread_id.as_ref(), Some(&identity.thread_id));
    let later = now + BINDING_RETENTION + Duration::from_secs(100);
    let next = sessions
        .reserve(&route, &input("next"), later)
        .expect("expand")
        .expect("lease");
    assert_eq!(next.decision, "expanded_root");
}

#[test]
fn continuation_needs_a_sent_binding_and_never_reparents() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let route = route();
    let now = Instant::now();
    let continuation = SessionInput {
        continuation: true,
        ..input("root")
    };
    assert_eq!(
        sessions
            .reserve(&route, &continuation, now)
            .expect_err("capacity must reject")
            .reason,
        "session_continuation_unbound"
    );
    let root = sessions
        .reserve(&route, &input("root"), now)
        .expect("capacity test fixture")
        .expect("capacity test fixture");
    assert!(sessions.reserve(&route, &continuation, now).is_err());
    root.mark_sent(now);
    let resumed = sessions
        .reserve(&route, &continuation, now)
        .expect("capacity test fixture")
        .expect("capacity test fixture");
    assert_eq!(resumed.assignment, root.assignment);
}

#[test]
fn concurrent_unsent_roots_expand_without_becoming_hosts() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let route = route();
    let start = Arc::new(std::sync::Barrier::new(16));
    let finish = Arc::new(std::sync::Barrier::new(16));
    let handles = (0..16)
        .map(|index| {
            let sessions = sessions.clone();
            let mut route = route.clone();
            route.account_name = format!("alias-{index}");
            let start = start.clone();
            let finish = finish.clone();
            std::thread::spawn(move || {
                start.wait();
                let lease =
                    sessions.reserve(&route, &input(&format!("thread-{index}")), Instant::now());
                let accepted = lease.is_ok();
                finish.wait();
                accepted
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        handles
            .into_iter()
            .map(|handle| handle.join().expect("capacity test fixture") as usize)
            .sum::<usize>(),
        16
    );
}

#[test]
fn deleting_an_alias_releases_its_policy_without_resetting_exposure() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let narrow = route();
    let mut wide = narrow.clone();
    wide.account_name = "capacity-alias".into();
    wide.session_capacity.max_root_sessions = 5;
    sessions.register_routes(&[narrow.clone(), wide.clone()]);
    let mut effective = vec![wide.clone()];
    sessions.normalize_routes(&mut effective);
    assert_eq!(effective[0].session_capacity.max_root_sessions, 1);
    let lease = sessions
        .reserve(&narrow, &input("root"), Instant::now())
        .expect("reserve root")
        .expect("enabled policy");
    lease.mark_sent(Instant::now());
    drop(lease);
    sessions.unregister(&narrow.account_name);
    sessions.normalize_routes(&mut effective);
    assert_eq!(effective[0].session_capacity.max_root_sessions, 5);
    assert_eq!(
        sessions
            .snapshot(&wide.rpm_identity, wide.session_capacity, Instant::now())
            .roots_used,
        1
    );
}

#[test]
fn disabling_limits_allows_idle_mounts_to_keep_their_identity() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let mut route = route();
    route.session_capacity.max_children_per_root = 1;
    let now = Instant::now();
    let root = sessions
        .reserve(&route, &input("root"), now)
        .expect("root capacity")
        .expect("root lease");
    root.mark_sent(now);
    let old = sessions
        .reserve(&route, &input("old"), now)
        .expect("child capacity")
        .expect("child lease");
    let assignment = old.assignment.clone();
    old.mark_sent(now);
    drop(old);
    let later = now + Duration::from_secs(70);
    let new = sessions
        .reserve(&route, &input("new"), later)
        .expect("expired child position")
        .expect("new lease");
    new.mark_sent(later);
    assert_eq!(
        sessions
            .reserve(&route, &input("old"), later)
            .expect("valid Codex regression fixture")
            .expect("valid Codex regression fixture")
            .assignment,
        assignment
    );
    route.session_capacity.max_root_sessions = 0;
    let resumed = sessions
        .reserve(&route, &input("old"), later)
        .expect("limits disabled")
        .expect("stable lease");
    assert_eq!(resumed.assignment, assignment);
}

#[test]
fn increasing_window_keeps_prior_exposure_and_disabling_keeps_bindings() {
    let sessions = Arc::new(CodexSessionCapacity::default());
    let mut route = route();
    route.session_capacity.subagent_fallback_enabled = false;
    let now = Instant::now();
    let root = sessions
        .reserve(&route, &input("root"), now)
        .expect("capacity test fixture")
        .expect("capacity test fixture");
    root.mark_sent(now);
    let assignment = root.assignment.clone();
    drop(root);
    assert_eq!(
        sessions
            .snapshot(&route.rpm_identity, route.session_capacity, now + Duration::from_secs(70))
            .roots_used,
        0
    );
    route.session_capacity.window_seconds = 120;
    assert_eq!(
        sessions
            .snapshot(&route.rpm_identity, route.session_capacity, now + Duration::from_secs(70))
            .roots_used,
        1
    );
    route.session_capacity.max_root_sessions = 0;
    let root = sessions
        .reserve(&route, &input("root"), now + Duration::from_secs(70))
        .expect("capacity test fixture")
        .expect("capacity test fixture");
    assert_eq!(assignment, root.assignment);
    let unlimited = sessions
        .reserve(&route, &input("unlimited"), now)
        .expect("capacity test fixture")
        .expect("disabled packing still retains identity and response ownership");
    assert!(!unlimited.assignment.synthetic_subagent);
    assert!(unlimited.assignment.parent_thread_id.is_none());
    unlimited.mark_sent(now);
    unlimited.remember_response(&serde_json::json!({"response":{"id":"resp-unlimited"}}));
    let continuation = SessionInput {
        continuation: true,
        previous_response_id: Some("resp-unlimited".into()),
        ..input("unlimited")
    };
    assert_eq!(sessions.continuation_identity(&continuation), Some(route.rpm_identity.clone()));
    assert!(sessions
        .continuation_identity(&SessionInput {
            owner: "other-key".into(),
            ..continuation.clone()
        })
        .is_none());
    assert!(sessions
        .continuation_identity(&SessionInput {
            thread: "other-thread".into(),
            ..continuation
        })
        .is_none());
}
