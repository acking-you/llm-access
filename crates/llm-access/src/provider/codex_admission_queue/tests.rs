use super::*;

fn policy() -> CodexAdmissionPolicy {
    CodexAdmissionPolicy {
        max_wait: Duration::from_secs(20),
        max_depth: 4,
        affinity_grace: Duration::from_secs(2),
    }
}

fn accounts(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_string()).collect()
}

#[test]
fn disjoint_account_groups_and_changed_model_eligibility_do_not_block_each_other() {
    let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
    let now = Instant::now();
    let head = queue
        .enqueue(None, accounts(&["a"]), policy(), now)
        .expect("valid Codex regression fixture");
    let behind = queue
        .enqueue(None, accounts(&["b"]), policy(), now)
        .expect("valid Codex regression fixture");
    assert_eq!(queue.claim(behind.seq(), &accounts(&["b"]), now), Some("b".into()));
    assert_eq!(queue.claim(head.seq(), &accounts(&["b"]), now), None);
    queue.update_eligible(head.seq(), &accounts(&["b"]), None);
    assert_eq!(queue.claim(behind.seq(), &accounts(&["b"]), now), None);
    queue.update_eligible(head.seq(), &[], None);
    assert_eq!(queue.claim(behind.seq(), &accounts(&["b"]), now), Some("b".into()));
}

#[test]
fn an_empty_queue_reports_empty_without_locking() {
    let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
    assert!(queue.is_empty());
    assert_eq!(queue.depth(), 0);

    let ticket = queue
        .enqueue(
            None,
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy(),
            Instant::now(),
        )
        .expect("first waiter");
    assert!(!queue.is_empty());
    assert_eq!(queue.depth(), 1);

    drop(ticket);
    assert!(queue.is_empty());
    assert_eq!(queue.depth(), 0);
}

#[test]
fn the_earliest_waiter_takes_the_best_available_account() {
    let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
    let now = Instant::now();
    let first = queue
        .enqueue(
            None,
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy(),
            now,
        )
        .expect("first waiter");
    let second = queue
        .enqueue(
            None,
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy(),
            now,
        )
        .expect("second waiter");

    // `available` is in routing-preference order, so the head of the queue
    // must receive the first entry.
    assert_eq!(
        queue.claim(first.seq(), &accounts(&["rich", "poor"]), now),
        Some("rich".to_string())
    );
    assert_eq!(
        queue.claim(second.seq(), &accounts(&["rich", "poor"]), now),
        Some("poor".to_string())
    );
}

#[test]
fn an_affinity_bound_waiter_refuses_a_different_account() {
    let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
    let now = Instant::now();
    let ticket = queue
        .enqueue(
            Some("sticky"),
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy(),
            now,
        )
        .expect("affinity waiter");

    assert_eq!(queue.claim(ticket.seq(), &accounts(&["other"]), now), None);
    assert_eq!(
        queue.claim(ticket.seq(), &accounts(&["other", "sticky"]), now),
        Some("sticky".to_string())
    );
}

#[test]
fn an_affinity_bound_waiter_does_not_block_the_queue() {
    let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
    let now = Instant::now();
    let head = queue
        .enqueue(
            Some("busy"),
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy(),
            now,
        )
        .expect("affinity waiter");
    let behind = queue
        .enqueue(
            Some("free"),
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy(),
            now,
        )
        .expect("second waiter");

    // The head is holding out for an account that is not available; it must
    // not consume the account the request behind it can use.
    assert_eq!(queue.claim(head.seq(), &accounts(&["free"]), now), None);
    assert_eq!(queue.claim(behind.seq(), &accounts(&["free"]), now), Some("free".to_string()));
}

#[test]
fn an_impatient_waiter_accepts_any_account_in_ticket_order() {
    let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
    let now = Instant::now();
    let head = queue
        .enqueue(
            Some("busy"),
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy(),
            now,
        )
        .expect("affinity waiter");
    let behind = queue
        .enqueue(
            None,
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy(),
            now,
        )
        .expect("second waiter");
    let past_grace = now + Duration::from_secs(3);

    // Once the grace window closes the head is eligible for anything, and
    // strict ticket order applies again: it wins over the request behind it.
    assert_eq!(queue.claim(head.seq(), &accounts(&["free"]), past_grace), Some("free".to_string()));
    assert_eq!(queue.claim(behind.seq(), &accounts(&["free"]), past_grace), None);
}

#[test]
fn a_departing_waiter_promotes_the_request_behind_it() {
    let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
    let now = Instant::now();
    let head = queue
        .enqueue(
            None,
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy(),
            now,
        )
        .expect("first waiter");
    let behind = queue
        .enqueue(
            None,
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy(),
            now,
        )
        .expect("second waiter");
    assert_eq!(queue.claim(behind.seq(), &accounts(&["only"]), now), None);

    // A client disconnect drops the ticket, which must free the position.
    drop(head);

    assert_eq!(queue.claim(behind.seq(), &accounts(&["only"]), now), Some("only".to_string()));
}

#[test]
fn refuses_arrivals_beyond_the_depth_cap() {
    let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
    let now = Instant::now();
    let policy = CodexAdmissionPolicy {
        max_depth: 2,
        ..policy()
    };
    let _first = queue
        .enqueue(
            None,
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy,
            now,
        )
        .expect("first waiter");
    let second = queue
        .enqueue(
            None,
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy,
            now,
        )
        .expect("second waiter");
    assert!(queue
        .enqueue(
            None,
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy,
            now
        )
        .is_none());

    drop(second);
    assert!(queue
        .enqueue(
            None,
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy,
            now
        )
        .is_some());
}

#[test]
fn claim_is_none_without_capacity_or_for_an_unknown_ticket() {
    let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
    let now = Instant::now();
    let ticket = queue
        .enqueue(
            None,
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy(),
            now,
        )
        .expect("waiter");

    assert_eq!(queue.claim(ticket.seq(), &[], now), None);
    assert_eq!(queue.claim(u64::MAX, &accounts(&["free"]), now), None);
}

#[test]
fn a_zero_budget_policy_is_disabled() {
    assert!(!CodexAdmissionPolicy {
        max_wait: Duration::ZERO,
        ..policy()
    }
    .is_enabled());
    assert!(!CodexAdmissionPolicy {
        max_depth: 0,
        ..policy()
    }
    .is_enabled());
    assert!(policy().is_enabled());
}

#[test]
fn counts_waiters_still_bound_to_their_affinity_account() {
    let queue = Arc::new(CodexAdmissionQueue::with_capacity_signal(Arc::new(Notify::new())));
    let now = Instant::now();
    let _sticky = queue
        .enqueue(
            Some("a"),
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy(),
            now,
        )
        .expect("waiter");
    let _free = queue
        .enqueue(
            None,
            accounts(&["rich", "poor", "sticky", "other", "busy", "free", "only", "a", "b"]),
            policy(),
            now,
        )
        .expect("waiter");

    assert_eq!(queue.affinity_bound_waiters(now), 1);
    assert_eq!(queue.affinity_bound_waiters(now + Duration::from_secs(3)), 0);
}
