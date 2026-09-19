//! Weak indices with typed, borrow-checked access. The wheel only owns and
//! drops Arcs; it never reads the resource. This lets the manager's Rust borrow
//! enforce value access without allocating or locking a mutex per resource.

use std::{
    cell::UnsafeCell,
    collections::HashMap,
    hash::Hash,
    marker::PhantomData,
    ops::{Deref, DerefMut},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Weak,
    },
    time::Duration,
};

use parking_lot::Mutex;
use tokio::time::Instant;

use super::GcWheel;

type Entries<K, V> = HashMap<K, Weak<Entry<K, V>>>;

struct Index<K: Eq + Hash, V> {
    entries: Mutex<Entries<K, V>>,
    reclaimed: AtomicU64,
}

struct Entry<K: Eq + Hash, V> {
    key: K,
    index: Weak<Index<K, V>>,
    value: UnsafeCell<Option<V>>,
    deadline: AtomicU64,
}

// SAFETY: Entry and its Arc are private. The wheel only retains/drops it.
// Value access is exclusively through guards borrowing the non-Clone GcMap:
// shared guards require a shared map borrow, mutable guards an exclusive one.
// The map's PhantomData<V> preserves V's Send/Sync restrictions for all guards.
// Each guard owns a strong Arc, so destruction cannot race with value access.
unsafe impl<K: Eq + Hash + Send + Sync, V: Send> Sync for Entry<K, V> {}

impl<K: Eq + Hash, V> Drop for Entry<K, V> {
    fn drop(&mut self) {
        if let Some(index) = self.index.upgrade() {
            let mut entries = index.entries.lock();
            if entries
                .get(&self.key)
                .is_some_and(|value| std::ptr::eq(value.as_ptr(), self))
            {
                entries.remove(&self.key);
                index.reclaimed.fetch_add(1, Ordering::Relaxed);
            }
        }
        // UnsafeCell owns its inline Option<V>. Its normal field destructor
        // releases tickets/buffers after the index lock has been released.
    }
}

/// Per-resource-type Weak manager sharing the service's one retention wheel.
/// It is deliberately not Clone: its borrows enforce resource access safety.
/// The index lock only protects Weak mappings against concurrent resource Drop.
///
/// A mutable resource borrow excludes other access through the manager:
/// ```compile_fail
/// use llm_access_support::gc::{GcMap, GcWheel};
/// let mut map = GcMap::new(GcWheel::new());
/// map.insert(1, 42, tokio::time::Instant::now() + std::time::Duration::from_secs(10));
/// let reader = map.get(&1).unwrap();
/// let writer = map.get_mut(&1).unwrap();
/// assert_eq!(*reader, *writer);
/// ```
/// An iterator cannot send shared non-Sync values to another thread:
/// ```compile_fail
/// use llm_access_support::gc::{GcMap, GcWheel};
/// use std::cell::Cell;
/// let mut map = GcMap::new(GcWheel::new());
/// map.insert(1, Cell::new(0), tokio::time::Instant::now() + std::time::Duration::from_secs(10));
/// let values = map.values();
/// std::thread::scope(|scope| { scope.spawn(move || { for value in values { value.set(1); } }); });
/// ```
pub struct GcMap<K: Eq + Hash, V> {
    index: Arc<Index<K, V>>,
    gc: Arc<GcWheel>,
    value_type: PhantomData<V>,
}

/// Shared resource borrow. Its Arc prevents destruction for this borrow only.
pub struct GcRef<'a, K: Eq + Hash, V> {
    entry: Arc<Entry<K, V>>,
    origin: Instant,
    owner: PhantomData<&'a GcMap<K, V>>,
}

/// Exclusive resource borrow, enforced by the exclusive borrow of its manager.
pub struct GcRefMut<'a, K: Eq + Hash, V> {
    entry: Arc<Entry<K, V>>,
    origin: Instant,
    owner: PhantomData<&'a mut GcMap<K, V>>,
}

macro_rules! resource_ref {
    ($guard:ident) => {
        impl<K: Eq + Hash, V> Deref for $guard<'_, K, V> {
            type Target = V;
            fn deref(&self) -> &V {
                // SAFETY: guards borrow the unique manager; remove/replace
                // require &mut GcMap and cannot run while a guard exists.
                unsafe { &*self.entry.value.get() }
                    .as_ref()
                    .expect("live GC entry")
            }
        }
        impl<K: Eq + Hash, V> $guard<'_, K, V> {
            /// Resource identity in the Weak index.
            pub fn key(&self) -> &K {
                &self.entry.key
            }

            /// Remaining scheduled retention. A currently held borrow may keep
            /// this resource alive after the final wheel reference is released.
            pub fn remaining(&self) -> Duration {
                Duration::from_secs(self.entry.deadline.load(Ordering::Acquire))
                    .saturating_sub(self.origin.elapsed())
            }
        }
    };
}
resource_ref!(GcRef);
resource_ref!(GcRefMut);

impl<K: Eq + Hash, V> DerefMut for GcRefMut<'_, K, V> {
    fn deref_mut(&mut self) -> &mut V {
        // SAFETY: this guard uniquely borrows the manager. values_mut creates
        // at most one guard per distinct allocation, never duplicate aliases.
        unsafe { &mut *self.entry.value.get() }
            .as_mut()
            .expect("live GC entry")
    }
}

impl<K: Eq + Hash + Clone + Send + Sync + 'static, V: Send + 'static> GcMap<K, V> {
    /// Attach a typed Weak index to the existing shared wheel.
    pub fn new(gc: Arc<GcWheel>) -> Self {
        Self {
            index: Arc::new(Index {
                entries: Mutex::new(HashMap::new()),
                reclaimed: AtomicU64::new(0),
            }),
            gc,
            value_type: PhantomData,
        }
    }

    fn upgrade(&self, key: &K) -> Option<Arc<Entry<K, V>>> {
        self.index.entries.lock().get(key).and_then(Weak::upgrade)
    }

    /// Upgrade a Weak reference without renewing its retention.
    pub fn get(&self, key: &K) -> Option<GcRef<'_, K, V>> {
        self.upgrade(key).map(|entry| GcRef {
            entry,
            origin: self.gc.origin,
            owner: PhantomData,
        })
    }

    /// Exclusively borrow a resource without renewing its retention.
    pub fn get_mut(&mut self, key: &K) -> Option<GcRefMut<'_, K, V>> {
        self.upgrade(key).map(|entry| GcRefMut {
            entry,
            origin: self.gc.origin,
            owner: PhantomData,
        })
    }

    /// Whether the mapped Weak reference can still be upgraded.
    pub fn contains_key(&self, key: &K) -> bool {
        self.upgrade(key).is_some()
    }

    /// Insert one inline resource allocation and schedule its Arc. Replacing a
    /// key immediately returns the old value, leaving only an empty old entry
    /// in already queued wheel slots until their references drain.
    pub fn insert(&mut self, key: K, value: V, deadline: Instant) -> Option<V> {
        let previous = self.remove(&key);
        let entry = Arc::new(Entry {
            key: key.clone(),
            index: Arc::downgrade(&self.index),
            value: UnsafeCell::new(Some(value)),
            deadline: AtomicU64::new(0),
        });
        self.index
            .entries
            .lock()
            .insert(key, Arc::downgrade(&entry));
        self.retain(&entry, deadline);
        previous
    }

    fn retain(&self, entry: &Arc<Entry<K, V>>, deadline: Instant) {
        let target = self.gc.deadline_tick(deadline);
        if target > entry.deadline.fetch_max(target, Ordering::AcqRel) {
            self.gc.retain_tick(entry.clone(), target);
        }
    }

    /// Upgrade Weak and schedule that same Arc again. Returns false if it has
    /// already been destroyed. Same-tick renewals allocate no extra wheel
    /// route; already queued later references are never removed or
    /// shortened.
    pub fn renew(&self, key: &K, deadline: Instant) -> bool {
        let Some(entry) = self.upgrade(key) else { return false };
        self.retain(&entry, deadline);
        true
    }

    /// Remove the mapping and take its value immediately. The exclusive map
    /// borrow proves there are no live value guards during removal.
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let weak = self.index.entries.lock().remove(key)?;
        let entry = weak.upgrade()?;
        // SAFETY: &mut self excludes all guards. The wheel cannot read value.
        unsafe { &mut *entry.value.get() }.take()
    }

    fn snapshot(&self) -> Vec<Arc<Entry<K, V>>> {
        self.index
            .entries
            .lock()
            .values()
            .filter_map(Weak::upgrade)
            .collect()
    }

    /// Iterate live resources without renewing. Keep the iterator short-lived.
    pub fn values(&self) -> impl Iterator<Item = GcRef<'_, K, V>> {
        let origin = self.gc.origin;
        let owner = PhantomData::<&Self>;
        self.snapshot().into_iter().map(move |entry| GcRef {
            entry,
            origin,
            owner,
        })
    }

    /// Iterate disjoint mutable resources under one exclusive manager borrow.
    pub fn values_mut(&mut self) -> impl Iterator<Item = GcRefMut<'_, K, V>> {
        let origin = self.gc.origin;
        let owner = PhantomData::<&mut Self>;
        self.snapshot().into_iter().map(move |entry| GcRefMut {
            entry,
            origin,
            owner,
        })
    }

    /// Number of indexed resources; destructors remove expired Weak entries.
    pub fn len(&self) -> usize {
        self.index.entries.lock().len()
    }
    /// Whether the Weak index is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Number of expired resources removed by their own destructor.
    pub fn reclaimed(&self) -> u64 {
        self.index.reclaimed.load(Ordering::Relaxed)
    }
}
