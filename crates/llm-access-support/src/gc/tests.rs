use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

struct Resource(Arc<AtomicUsize>);
impl Drop for Resource {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

async fn advance(seconds: u64) {
    tokio::time::advance(Duration::from_secs(seconds)).await;
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn wheel_drops_the_resource_directly_after_last_renewed_arc() {
    let wheel = GcWheel::new();
    let dropped = Arc::new(AtomicUsize::new(0));
    let value = Arc::new(Resource(dropped.clone()));
    let weak = Arc::downgrade(&value);
    wheel.retain_until(value, Instant::now() + Duration::from_secs(10));
    advance(5).await;
    wheel.retain_until(weak.upgrade().expect("live"), Instant::now() + Duration::from_secs(20));
    advance(5).await;
    assert!(weak.upgrade().is_some());
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    advance(15).await;
    assert!(weak.upgrade().is_none());
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn typed_maps_share_one_wheel_and_drop_values_and_weak_mappings() {
    let wheel = GcWheel::new();
    let dropped = Arc::new(AtomicUsize::new(0));
    let mut accounts = GcMap::new(wheel.clone());
    let mut another_type = GcMap::new(wheel.clone());
    let account = "account".to_string();
    accounts.insert(
        account.clone(),
        Resource(dropped.clone()),
        Instant::now() + Duration::from_secs(10),
    );
    another_type.insert(1_u64, vec![1; 1024], Instant::now() + Duration::from_secs(15));
    let address = {
        let value = accounts.get(&account).expect("resource");
        &*value as *const Resource
    };
    advance(5).await;
    for _ in 0..10_000 {
        assert!(accounts.renew(&account, Instant::now() + Duration::from_secs(20)));
    }
    assert_eq!(&*accounts.get(&account).expect("same resource") as *const Resource, address);
    advance(10).await;
    assert!(another_type.is_empty());
    assert_eq!(another_type.reclaimed(), 1);
    assert_eq!(accounts.len(), 1);
    advance(10).await;
    assert!(accounts.is_empty());
    assert_eq!(accounts.reclaimed(), 1);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert!(!accounts.renew(&account, Instant::now() + Duration::from_secs(20)));
}

#[tokio::test(start_paused = true)]
async fn replacement_frees_old_payload_and_old_drop_preserves_new_mapping() {
    let wheel = GcWheel::new();
    let dropped = Arc::new(AtomicUsize::new(0));
    let mut map = GcMap::new(wheel);
    map.insert(1, Resource(dropped.clone()), Instant::now() + Duration::from_secs(10));
    map.insert(1, Resource(dropped.clone()), Instant::now() + Duration::from_secs(20));
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    advance(10).await;
    assert!(map.get(&1).is_some());
    assert_eq!(map.reclaimed(), 0);
    advance(10).await;
    assert!(map.is_empty());
    assert_eq!(dropped.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn borrowed_resource_stays_alive_until_guard_drop_then_destructs_immediately() {
    let wheel = GcWheel::new();
    let dropped = Arc::new(AtomicUsize::new(0));
    let mut map = GcMap::new(wheel);
    map.insert(1, Resource(dropped.clone()), Instant::now() + Duration::from_secs(1));
    let borrowed = map.get(&1).expect("borrow");
    advance(1).await;
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    drop(borrowed);
    assert_eq!(dropped.load(Ordering::SeqCst), 1, "Drop runs synchronously, no callback queue");
    assert!(map.is_empty());
}

#[tokio::test(start_paused = true)]
async fn disjoint_mutable_borrows_and_explicit_removal_release_resources_once() {
    let wheel = GcWheel::new();
    let mut map = GcMap::new(wheel);
    for key in 0..10 {
        map.insert(key, key, Instant::now() + Duration::from_secs(1));
    }
    for mut value in map.values_mut() {
        *value += 1;
    }
    assert_eq!(map.values().map(|value| *value).sum::<u64>(), 55);
    assert_eq!(map.remove(&0), Some(1));
    assert!(!map.contains_key(&0));
    advance(1).await;
    assert!(map.is_empty());
    assert_eq!(map.reclaimed(), 9);
}

#[tokio::test(start_paused = true)]
async fn deadlines_round_up_and_shorter_renewal_does_not_cancel_existing_arc() {
    let wheel = GcWheel::new();
    let mut map = GcMap::new(wheel);
    map.insert(1, 42, Instant::now() + Duration::from_millis(1001));
    tokio::time::advance(Duration::from_millis(1999)).await;
    assert_eq!(*map.get(&1).expect("not early"), 42);
    assert!(map.renew(&1, Instant::now()));
    tokio::time::advance(Duration::from_millis(1)).await;
    advance(0).await;
    assert!(map.is_empty());
}
