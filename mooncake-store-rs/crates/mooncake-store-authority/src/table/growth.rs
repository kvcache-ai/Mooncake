//! Background growth for the large indexes of a local authority.
//!
//! The authority guard protects both maps. Writers and the worker share a cursor.
//! Only new keys must target the destination. Value updates can stay in place.
//! No source bucket can become occupied again, so a forward pass is enough.
//! Each key lives in one map, including during a scan under the same guard.

use std::borrow::Borrow;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hash};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use super::LocalRouteTable;

// std::HashMap does not expose a bounded physical bucket cursor. Use
// hashbrown with the standard randomized hasher and unchanged key/value types.
type Map<K, V> = hashbrown::HashMap<K, V, RandomState>;

// Keep small tables on the normal growth path. Leave space for foreground
// inserts while the worker prepares a replacement outside the guard.
const MIN_CAPACITY: usize = 14_336;
const BUCKETS_PER_STEP: usize = 12;
// Multiple authorities can cross a threshold together. Bound parallel
// allocations without adding a waiting queue or blocking committed writes.
const MAX_WORKERS: usize = 4;
const MAX_JOBS_PER_BATCH: usize = 16;
const RETRY_DELAY: Duration = Duration::from_secs(1);

// The worker owns the token and drops it outside the authority guard.
// A writer finishing first hands the empty allocation back through the token.
type Retired<K, V> = OnceLock<Box<Map<K, V>>>;

pub(super) struct GrowingMap<K, V> {
    current: Map<K, V>,
    old: Option<Box<Map<K, V>>>,
    cursor: usize,
    // A dropped task (including failed thread creation) permits a retry.
    reservation: Weak<Retired<K, V>>,
}

impl<K, V> Default for GrowingMap<K, V> {
    fn default() -> Self {
        Self {
            current: Map::default(),
            old: None,
            cursor: 0,
            reservation: Weak::new(),
        }
    }
}

impl<K: Eq + Hash, V> GrowingMap<K, V> {
    #[inline]
    pub(super) fn get<Q: Hash + Eq + ?Sized>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        self.get_key_value(key).map(|(_, value)| value)
    }

    pub(super) fn get_key_value<Q: Hash + Eq + ?Sized>(&self, key: &Q) -> Option<(&K, &V)>
    where
        K: Borrow<Q>,
    {
        let Some(old) = &self.old else {
            return self.current.get_key_value(key);
        };
        // Resize::prepare clones the source's RandomState. Both probes can
        // reuse the same hash while still comparing the full borrowed key.
        let hash = self.current.hasher().hash_one(key);
        self.current
            .raw_entry()
            .from_key_hashed_nocheck(hash, key)
            .or_else(|| old.raw_entry().from_key_hashed_nocheck(hash, key))
    }

    pub(super) fn get_mut<Q: Hash + Eq + ?Sized>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
    {
        self.current
            .get_mut(key)
            .or_else(|| self.old.as_mut()?.get_mut(key))
    }

    pub(super) fn remove<Q: Hash + Eq + ?Sized>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
    {
        self.current
            .remove(key)
            .or_else(|| self.old.as_mut()?.remove(key))
    }

    pub(super) fn contains_key<Q: Hash + Eq + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        self.get(key).is_some()
    }

    pub(super) fn insert(&mut self, key: K, value: V) -> Option<V> {
        if let Some(old) = self.source_for_write() {
            if let Some((stored, previous)) = old.remove_entry(&key) {
                // Preserve the resident key, as HashMap::insert does.
                self.current.insert(stored, value);
                return Some(previous);
            }
        }
        self.current.insert(key, value)
    }

    pub(super) fn entry(&mut self, key: K) -> hashbrown::hash_map::Entry<'_, K, V, RandomState> {
        if let Some(old) = self.source_for_write() {
            if let Some((stored, value)) = old.remove_entry(&key) {
                self.current.insert_unique_unchecked(stored, value);
            }
        }
        self.current.entry(key)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.current
            .iter()
            .chain(self.old.iter().flat_map(|old| old.iter()))
    }

    pub(super) fn len(&self) -> usize {
        self.current.len() + self.remaining_entries()
    }

    pub(super) fn remaining_entries(&self) -> usize {
        self.old.as_ref().map_or(0, |old| old.len())
    }

    #[cfg(test)]
    pub(super) fn values(&self) -> impl Iterator<Item = &V> {
        self.iter().map(|(_, v)| v)
    }
    pub(super) fn keys(&self) -> impl Iterator<Item = &K> {
        self.iter().map(|(key, _)| key)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.current.is_empty() && self.old.as_ref().is_none_or(|old| old.is_empty())
    }

    #[inline]
    fn threshold(capacity: usize) -> usize {
        // The first eligible map has just grown from 7,168 to 14,336.
        // Leave room for more inserts before scheduling another doubling.
        capacity - (capacity / 8).max(4096)
    }

    #[inline]
    pub(super) fn needs_growth(&self) -> bool {
        // A tombstone can reduce capacity() below MIN_CAPACITY on the
        // first eligible table. Use physical size for eligibility, with
        // the original minimum margin for both scheduling and publication.
        self.current.raw_table().buckets() >= MIN_CAPACITY
            && self.current.len() >= Self::threshold(self.current.capacity().max(MIN_CAPACITY))
            && self.old.is_none()
            && self.reservation.strong_count() == 0
    }

    pub(super) fn schedule<F>(&mut self, pending: &mut IndexGrowth, select: F)
    where
        F: Fn(&mut LocalRouteTable) -> Option<&mut Self> + Send + Sync + 'static,
        K: Send + Sync + 'static,
        V: Send + Sync + 'static,
    {
        // Only reached after this index has crossed its growth threshold.
        // Overflow stays on the ordinary HashMap path and can retry on
        // a later write. Never pin a reservation for unscheduled work.
        if pending.jobs.len() >= MAX_JOBS_PER_BATCH || pending.backoff_active() {
            return;
        }
        let token = Arc::new(OnceLock::new());
        self.reservation = Arc::downgrade(&token);
        pending.jobs.push(Box::new(Resize {
            select,
            token,
            hasher: self.current.hasher().clone(),
            capacity: self.current.capacity().max(MIN_CAPACITY),
            buckets: self.current.raw_table().buckets(),
            spare: None,
        }));
    }

    #[cfg(test)]
    pub(super) fn migrating(&self) -> bool {
        self.old.is_some()
    }

    #[inline]
    fn source_for_write(&mut self) -> Option<&mut Map<K, V>> {
        self.old.as_ref()?;
        self.assist();
        self.old.as_deref_mut()
    }

    // Budget one slot in the destination for every unmoved entry. A write
    // consumes at most one unit of headroom, including tombstone churn.
    // Moving an entry cannot decrease headroom: old.len() drops by one.
    // Keep remaining buckets <= 2 * headroom before every write. At
    // the next growth threshold no source buckets can remain, even if the
    // worker has been starved for the entire migration.
    fn assist(&mut self) {
        let old = self.old.as_ref().unwrap();
        let buckets = old.raw_table().buckets();
        let remaining = buckets - self.cursor;
        let headroom = Self::threshold(self.current.capacity()) - self.current.len() - old.len();
        // Even a full first source leaves 24,576 - 14,336 = 10,240
        // writes to scan 16,384 buckets. Larger doublings leave at least
        // as much headroom per bucket.
        let slots = remaining.saturating_sub((headroom - 1) * 2);
        debug_assert!(slots <= 2);
        if slots > 0 && matches!(self.advance(slots), Progress::Done) {
            let retired = self.old.take().unwrap();
            if let Some(token) = self.reservation.upgrade() {
                let _ = token.set(retired);
            }
            self.reservation = Weak::new();
        }
    }

    fn advance(&mut self, slots: usize) -> Progress {
        let old = self.old.as_mut().expect("migration has a source table");
        let raw = old.raw_table_mut();
        let end = (self.cursor + slots).min(raw.buckets());
        while self.cursor < end {
            let i = self.cursor;
            self.cursor += 1;
            // SAFETY: i is in bounds. Exclusive access prevents mutation
            // between the occupancy check and removal. No bucket handle
            // escapes this iteration. Only the destination can reallocate.
            let (key, value) = unsafe {
                if !raw.is_bucket_full(i) {
                    continue;
                }
                raw.remove(raw.bucket(i)).0
            };
            self.current.insert_unique_unchecked(key, value);
        }
        if old.is_empty() {
            Progress::Done
        } else {
            Progress::Pending
        }
    }
}

#[cfg(test)]
impl<K: Hash + Eq + Borrow<Q>, V, Q: Hash + Eq + ?Sized> std::ops::Index<&Q> for GrowingMap<K, V> {
    type Output = V;
    fn index(&self, key: &Q) -> &V {
        self.get(key).expect("missing test key")
    }
}

enum Progress {
    Pending,
    Done,
}

#[derive(Clone, Copy)]
enum Check {
    Dispatch,
    InFlight,
}

struct ReserveFailure {
    requested: usize,
    source_buckets: usize,
    error: hashbrown::TryReserveError,
}

trait Job: Send + Sync {
    fn current(&self, table: &mut LocalRouteTable, check: Check) -> bool;
    fn prepare(&mut self) -> Result<(), ReserveFailure>;
    fn step(&mut self, table: &mut LocalRouteTable) -> Progress;
}

struct Resize<K, V, F> {
    select: F,
    token: Arc<Retired<K, V>>,
    hasher: RandomState,
    capacity: usize,
    buckets: usize,
    // First the unpublished destination, later the detached source. Both
    // allocation and destruction of large tables happen outside the guard.
    spare: Option<Box<Map<K, V>>>,
}

impl<K: Hash + Eq, V, F> Resize<K, V, F> {
    fn fits(&self, index: &GrowingMap<K, V>, check: Check) -> bool {
        // A batch can undo its own insert before dispatch. Once a worker
        // starts, allow half the growth margin in churn before cancelling.
        // A single eviction must not repeatedly discard a prepared table.
        let trigger = GrowingMap::<K, V>::threshold(self.capacity);
        let minimum = match check {
            Check::Dispatch => trigger,
            Check::InFlight => trigger - (self.capacity - trigger) / 2,
        };
        index.current.raw_table().buckets() == self.buckets
            && (minimum..=self.capacity).contains(&index.current.len())
    }
}

impl<K: Hash + Eq + Send + Sync, V: Send + Sync, F> Job for Resize<K, V, F>
where
    F: Fn(&mut LocalRouteTable) -> Option<&mut GrowingMap<K, V>> + Send + Sync,
{
    fn current(&self, table: &mut LocalRouteTable, check: Check) -> bool {
        (self.select)(table).is_some_and(|index| {
            std::ptr::eq(index.reservation.as_ptr(), Arc::as_ptr(&self.token))
                && self.fits(index, check)
        })
    }

    fn prepare(&mut self) -> Result<(), ReserveFailure> {
        // Dual-table reads require identical hashers. With a power-of-two
        // doubling, nearby home buckets map into two nearby runs. Actual
        // placements may differ, so both maps still check the full key.
        let mut next = Box::new(Map::<K, V>::with_hasher(self.hasher.clone()));
        // Deletions can reduce capacity without shrinking the bucket array.
        // Reserve at least one entry per old bucket to force a doubling of
        // physical buckets and preserve the initial assistance bound.
        let requested = self.capacity.saturating_mul(2).max(self.buckets);
        next.try_reserve(requested)
            .map_err(|error| ReserveFailure {
                requested,
                source_buckets: self.buckets,
                error,
            })?;
        self.spare = Some(next);
        Ok(())
    }

    fn step(&mut self, table: &mut LocalRouteTable) -> Progress {
        let Some(index) = (self.select)(table) else {
            return Progress::Done;
        };
        // A scope or the authority itself could have been removed and
        // re-created under the same name while we were off the lock.
        if !std::ptr::eq(index.reservation.as_ptr(), Arc::as_ptr(&self.token)) {
            return Progress::Done;
        }
        if let Some(mut next) = self.spare.take() {
            // A large batch can exhaust the reservation before we publish.
            // Keep the foreground's expanded map and discard our stale one.
            if !self.fits(index, Check::InFlight) {
                self.spare = Some(next);
                return Progress::Done;
            }
            std::mem::swap(&mut index.current, &mut *next);
            index.cursor = 0;
            index.old = Some(next);
        }
        let progress = index.advance(BUCKETS_PER_STEP);
        if matches!(progress, Progress::Done) {
            self.spare = index.old.take();
            index.reservation = Weak::new();
        }
        progress
    }
}

// Only the count is shared. The authority guard still protects all table
// state. Dropping the closure also returns its permit if thread creation fails.
struct WorkerPermit(&'static AtomicUsize);

impl WorkerPermit {
    fn acquire(active: &'static AtomicUsize) -> std::io::Result<Self> {
        let previous = active.fetch_add(1, Ordering::Relaxed);
        let permit = Self(active);
        if previous >= MAX_WORKERS {
            return Err(std::io::ErrorKind::WouldBlock.into());
        }
        Ok(permit)
    }
}

impl Drop for WorkerPermit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

// Only allocation pressure stops workers that already hold a permit.
#[derive(Default)]
struct Backoff {
    workers: OnceLock<&'static AtomicUsize>,
    saturation_reported: AtomicBool,
    spawn: OnceLock<Instant>,
    allocation: OnceLock<Instant>,
}

impl Backoff {
    fn report_saturation(&self, active: &'static AtomicUsize) -> bool {
        self.workers.get_or_init(|| active);
        !self.saturation_reported.swap(true, Ordering::Release)
    }
}

/// Work detached from an authority write. Each visit takes a fresh exclusive
/// guard for one index, allowing foreground requests between bounded steps.
#[derive(Default)]
pub struct IndexGrowth {
    jobs: Vec<Box<dyn Job>>,
    // Shared only by batches from this table. A failed worker can signal
    // resource pressure without reacquiring the guard or looking up a new
    // authority that happens to have the same name.
    backoff: Option<Arc<Backoff>>,
}

impl IndexGrowth {
    pub(super) fn take(&mut self) -> Option<Self> {
        if self.jobs.is_empty() {
            None
        } else {
            Some(Self {
                jobs: std::mem::take(&mut self.jobs),
                backoff: Some(self.backoff.get_or_insert_default().clone()),
            })
        }
    }

    // Still under the batch's guard. Check only the detached reservations,
    // never scan the table or allocate a destination here.
    pub(super) fn for_dispatch(mut self, table: &mut LocalRouteTable) -> Option<Self> {
        self.jobs.retain(|job| job.current(table, Check::Dispatch));
        (!self.jobs.is_empty()).then_some(self)
    }

    fn backoff_active(&mut self) -> bool {
        let Some(state) = &self.backoff else {
            return false;
        };
        // Saturation can clear long before RETRY_DELAY. This is only a
        // scheduling hint. WorkerPermit::acquire still enforces the limit.
        if state.saturation_reported.load(Ordering::Acquire) {
            if state
                .workers
                .get()
                .is_some_and(|active| active.load(Ordering::Relaxed) >= MAX_WORKERS)
            {
                return true;
            }
            // Re-arm only the warning. Other batches still share the
            // spawn and allocation cooldowns on this authority.
            state.saturation_reported.store(false, Ordering::Relaxed);
        }
        if let Some(at) = state.spawn.get().max(state.allocation.get()) {
            if at.elapsed() < RETRY_DELAY {
                return true;
            }
            self.backoff = None;
        }
        false
    }

    /// Start a worker after releasing the foreground guard. Report only the
    /// first saturation after observed recovery and first spawn failure per cooldown.
    /// Invoke the supplied operation once under the authority guard, or
    /// skip it if the authority is gone. Release the guard before returning.
    pub fn spawn(
        self,
        with_table: impl FnMut(&mut dyn FnMut(&mut LocalRouteTable)) + Send + 'static,
    ) -> std::io::Result<()> {
        static ACTIVE: AtomicUsize = AtomicUsize::new(0);
        self.spawn_with_counter(&ACTIVE, with_table)
    }

    fn spawn_with_counter(
        self,
        active: &'static AtomicUsize,
        with_table: impl FnMut(&mut dyn FnMut(&mut LocalRouteTable)) + Send + 'static,
    ) -> std::io::Result<()> {
        let backoff = self.backoff.clone();
        let permit = match WorkerPermit::acquire(active) {
            Ok(permit) => permit,
            Err(error) => {
                return if backoff.is_none_or(|state| state.report_saturation(active)) {
                    Err(error)
                } else {
                    Ok(())
                };
            }
        };
        let result = std::thread::Builder::new()
            .name("route-growth".into())
            .spawn(move || {
                let _permit = permit;
                self.run(with_table);
            });
        if let Err(error) = result {
            if backoff.is_none_or(|state| state.spawn.set(Instant::now()).is_ok()) {
                return Err(error);
            }
        }
        Ok(())
    }

    pub(super) fn run(mut self, mut with_table: impl FnMut(&mut dyn FnMut(&mut LocalRouteTable))) {
        self.jobs.retain_mut(|job| {
            // Stop preparing new destinations on the first allocation error.
            // Earlier successes still drain, and dropped jobs release their tokens.
            if self
                .backoff
                .as_ref()
                .is_some_and(|state| state.allocation.get().is_some())
            {
                return false;
            }
            let mut current = false;
            with_table(&mut |table| current = job.current(table, Check::InFlight));
            if !current {
                return false;
            }
            let Err(failure) = job.prepare() else {
                return true;
            };
            if self
                .backoff
                .as_ref()
                .is_none_or(|state| state.allocation.set(Instant::now()).is_ok())
            {
                tracing::warn!(
                    requested_capacity = failure.requested,
                    source_buckets = failure.source_buckets,
                    reason = ?failure.error,
                    "could not reserve route index growth capacity"
                );
            }
            false
        });
        while !self.jobs.is_empty() {
            self.jobs.retain_mut(|job| {
                let mut progress = Progress::Done;
                with_table(&mut |table| progress = job.step(table));
                matches!(progress, Progress::Pending)
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn paused_resize(n: usize) -> (GrowingMap<usize, usize>, Arc<Retired<usize, usize>>) {
        let token = Arc::new(OnceLock::new());
        let mut source = Map::default();
        for k in 0..n {
            source.insert(k, k);
        }
        let map = GrowingMap {
            current: Map::with_capacity_and_hasher(2 * n, source.hasher().clone()),
            old: Some(Box::new(source)),
            cursor: 0,
            reservation: Arc::downgrade(&token),
        };
        (map, token)
    }

    #[test]
    fn dual_table_reads_hash_once_and_compare_colliding_keys() {
        use std::cell::Cell;

        #[derive(Eq, PartialEq)]
        struct Key(u8);
        thread_local! { static HASHES: Cell<usize> = const { Cell::new(0) }; }
        impl Hash for Key {
            fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
                HASHES.set(HASHES.get() + 1);
                state.write_u8(0);
            }
        }
        let mut map = GrowingMap::default();
        map.insert(Key(1), 10);
        let mut source = Map::with_hasher(map.current.hasher().clone());
        source.insert(Key(2), 20);
        map.old = Some(Box::new(source));
        for (key, value) in [(1, Some(10)), (2, Some(20)), (3, None)] {
            HASHES.set(0);
            assert_eq!(map.get(&Key(key)).copied(), value);
            assert_eq!(HASHES.get(), 1);
            HASHES.set(0);
            let pair = map.get_key_value(&Key(key)).map(|(k, v)| (k.0, *v));
            assert_eq!(pair, value.map(|v| (key, v)));
            assert_eq!(HASHES.get(), 1);
        }
    }

    #[test]
    fn displaced_keys_remain_visible_across_empty_slots_and_tombstones() {
        #[derive(Eq, PartialEq)]
        struct Collision(usize);
        impl Hash for Collision {
            fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
                state.write_u8(0);
            }
        }
        let mut old = Map::with_capacity_and_hasher(MIN_CAPACITY, RandomState::new());
        for i in 0..160 {
            old.insert(Collision(i), i);
        }
        let mut map = GrowingMap {
            current: Map::with_capacity_and_hasher(2 * MIN_CAPACITY, old.hasher().clone()),
            old: Some(Box::new(old)),
            cursor: 0,
            reservation: Weak::new(),
        };
        let mut mixed = false;
        loop {
            let before = map.cursor;
            let progress = map.advance(3);
            assert!(map.cursor - before <= 3);
            if !mixed && !map.current.is_empty() {
                assert_eq!(map.remove(&Collision(11)), Some(11));
                assert_eq!(map.insert(Collision(42), 700), Some(42));
                map.insert(Collision(160), 160);
                mixed = true;
            }
            if matches!(progress, Progress::Done) {
                break;
            }
        }
        assert!(mixed && map.old.as_ref().unwrap().is_empty());
        assert_eq!(map.current.len(), 160);
        for i in 0..=160 {
            let expected = match i {
                11 => None,
                42 => Some(700),
                _ => Some(i),
            };
            assert_eq!(map.get(&Collision(i)).copied(), expected);
        }
    }

    #[test]
    fn first_eligible_map_keeps_room_after_synchronous_growth() {
        let mut map = GrowingMap::default();
        for k in 0..10_000 {
            map.insert(k, k);
            assert!(!map.needs_growth(), "early resize at {} entries", k + 1);
        }
        assert_eq!(map.current.capacity(), MIN_CAPACITY);
        for k in 10_000..10_240 {
            map.insert(k, k);
        }
        assert!(map.needs_growth());
    }

    #[test]
    fn writers_finish_by_the_next_reservation_without_the_worker() {
        for n in [MIN_CAPACITY, 2 * MIN_CAPACITY, 4 * MIN_CAPACITY] {
            let (mut map, token) = paused_resize(n);
            let threshold = GrowingMap::<usize, usize>::threshold(2 * n);
            for k in n..threshold {
                let before = map.cursor;
                if k % 2 == 0 {
                    map.insert(k, k);
                } else {
                    map.entry(k).or_insert(k);
                }
                assert!(map.cursor - before <= 2);
                assert_eq!(map.current.capacity(), 2 * n);
            }
            assert!(map.needs_growth());
            assert!(token.get().unwrap().is_empty());
            assert_eq!(map.current.len(), threshold);
            for k in 0..threshold {
                assert_eq!(map.get(&k), Some(&k));
            }
        }
    }

    #[test]
    fn assisting_writes_account_for_deletes_and_overwrites() {
        let n = MIN_CAPACITY;
        let (mut map, token) = paused_resize(n);
        let mut expected: Map<_, _> = (0..n).map(|k| (k, k)).collect();
        for k in 0..n {
            if !map.migrating() {
                break;
            }
            if k % 3 == 0 {
                map.remove(&k);
                expected.remove(&k);
            }
            map.entry(n + k).or_insert(k);
            map.remove(&(n + k));
            map.insert(n + k, k + 1);
            expected.insert(n + k, k + 1);
            if k % 3 != 0 {
                *map.entry(k).or_default() += 1;
                expected.insert(k, k + 1);
            }
        }
        // Churn can empty the source without exhausting headroom. Drive the
        // remaining writes up to the promised retirement boundary, regardless
        // of how many tombstones this hash seed left in the destination.
        let threshold = GrowingMap::<usize, usize>::threshold(2 * n);
        assert!(map.len() <= threshold);
        for k in 2 * n..2 * n + (threshold - map.len()) {
            map.insert(k, k);
            expected.insert(k, k);
        }
        assert!(map.needs_growth());
        let retired = token.get().unwrap();
        assert!(retired.is_empty());
        assert_eq!(
            map.current.raw_table().buckets(),
            2 * retired.raw_table().buckets()
        );
        assert_eq!(map.current, expected);
    }

    #[test]
    fn saturation_releases_reservations_and_allows_retry() {
        static ACTIVE: AtomicUsize = AtomicUsize::new(0);
        let permits: Vec<_> = (0..MAX_WORKERS)
            .map(|_| WorkerPermit::acquire(&ACTIVE).unwrap())
            .collect();
        let mut map = GrowingMap::<usize, usize>::default();
        let trigger = GrowingMap::<usize, usize>::threshold(MIN_CAPACITY);
        for k in 0..trigger {
            map.insert(k, k);
        }
        assert!(map.needs_growth());
        let mut pending = IndexGrowth::default();
        map.schedule(&mut pending, |_| None);
        let result = pending
            .take()
            .unwrap()
            .spawn_with_counter(&ACTIVE, |_| panic!("a saturated worker must not run"));
        assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
        assert_eq!(map.reservation.strong_count(), 0);
        assert!(pending.backoff_active());
        drop(permits);
        assert_eq!(ACTIVE.load(Ordering::Relaxed), 0);
        assert!(WorkerPermit::acquire(&ACTIVE).is_ok());
        // The next write must be able to schedule before synchronous growth,
        // without waiting for the allocation/spawn failure cooldown.
        map.insert(trigger, trigger);
        assert!(map.needs_growth());
        map.schedule(&mut pending, |_| None);
        assert!(pending.take().is_some());
        assert_eq!(map.current.capacity(), MIN_CAPACITY);
    }

    #[test]
    fn saturation_reports_once_per_episode_on_the_same_authority() {
        static ACTIVE: AtomicUsize = AtomicUsize::new(0);
        let mut pending = IndexGrowth::default();
        let mut map = GrowingMap::<usize, usize>::default();
        for _ in 0..2 {
            let permits: Vec<_> = (0..MAX_WORKERS)
                .map(|_| WorkerPermit::acquire(&ACTIVE).unwrap())
                .collect();
            map.schedule(&mut pending, |_| None);
            let work = pending.take().expect("each episode must reach admission");
            // A second batch can already be detached before the first fails.
            let mut other = GrowingMap::<usize, usize>::default();
            other.schedule(&mut pending, |_| None);
            let duplicate = pending.take().unwrap();
            let error = work
                .spawn_with_counter(&ACTIVE, |_| panic!("worker limit exceeded"))
                .unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
            duplicate
                .spawn_with_counter(&ACTIVE, |_| panic!("worker limit exceeded"))
                .expect("only the first rejection should warn");
            map.schedule(&mut pending, |_| None);
            assert!(pending.take().is_none(), "still saturated");
            drop(permits);
            map.schedule(&mut pending, |_| None);
            assert!(pending.take().is_some(), "retry on a free permit");
        }
    }

    #[test]
    fn free_permits_do_not_clear_spawn_or_allocation_backoff() {
        static ACTIVE: AtomicUsize = AtomicUsize::new(0);
        for allocation in [false, true] {
            let mut pending = IndexGrowth::default();
            let state = pending.backoff.get_or_insert_default();
            assert!(state.report_saturation(&ACTIVE));
            let failure = if allocation {
                &state.allocation
            } else {
                &state.spawn
            };
            failure.set(Instant::now()).unwrap();
            assert!(pending.backoff_active());
        }
    }

    #[test]
    fn one_batch_cannot_reserve_unlimited_scope_tables() {
        let mut pending = IndexGrowth::default();
        let mut indexes: Vec<GrowingMap<usize, usize>> = (0..=MAX_JOBS_PER_BATCH)
            .map(|_| GrowingMap::default())
            .collect();
        for map in &mut indexes {
            map.schedule(&mut pending, |_| None);
        }
        assert_eq!(pending.jobs.len(), MAX_JOBS_PER_BATCH);
        assert_eq!(indexes.last().unwrap().reservation.strong_count(), 0);
        drop(pending.take());
        assert!(indexes
            .iter()
            .all(|map| map.reservation.strong_count() == 0));
    }

    enum Probe {
        Stale,
        Ready,
        Fail,
    }

    impl Job for Probe {
        fn current(&self, _: &mut LocalRouteTable, _: Check) -> bool {
            !matches!(self, Self::Stale)
        }
        fn prepare(&mut self) -> Result<(), ReserveFailure> {
            if matches!(self, Self::Ready) {
                return Ok(());
            }
            assert!(matches!(self, Self::Fail), "stale job must not allocate");
            Err(ReserveFailure {
                requested: usize::MAX,
                source_buckets: 16_384,
                error: hashbrown::TryReserveError::CapacityOverflow,
            })
        }
        fn step(&mut self, _: &mut LocalRouteTable) -> Progress {
            assert!(matches!(self, Self::Ready));
            Progress::Done
        }
    }

    #[test]
    fn saturation_does_not_cancel_an_admitted_batch() {
        static ACTIVE: AtomicUsize = AtomicUsize::new(MAX_WORKERS - 1);
        let mut pending = IndexGrowth::default();
        pending.jobs.push(Box::new(Probe::Ready));
        pending.jobs.push(Box::new(Probe::Ready));
        let admitted = pending.take().unwrap();
        let mut table = LocalRouteTable::default();
        let mut visits = 0;
        // Run the last worker inline so another batch hits the limit
        // deterministically between its two preflight checks.
        let _permit = WorkerPermit::acquire(&ACTIVE).unwrap();
        admitted.run(|step| {
            step(&mut table);
            visits += 1;
            if visits == 1 {
                pending.jobs.push(Box::new(Probe::Ready));
                let result = pending
                    .take()
                    .unwrap()
                    .spawn_with_counter(&ACTIVE, |_| panic!("worker limit exceeded"));
                assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
                assert!(pending.backoff_active());
            }
        });
        assert_eq!(visits, 4, "both jobs must pass preflight and publish");
    }

    #[test]
    fn failed_reservation_stops_further_preparations_across_batches() {
        let mut pending = IndexGrowth::default();
        let mut table = LocalRouteTable::default();
        pending.jobs.push(Box::new(Probe::Fail));
        pending.jobs.push(Box::new(Probe::Fail));
        let first = pending.take().unwrap();
        pending.jobs.push(Box::new(Probe::Ready));
        let second = pending.take().unwrap();
        let mut visits = 0;
        first.run(|step| {
            visits += 1;
            step(&mut table);
        });
        assert!(pending.backoff_active());
        assert_eq!(visits, 1);
        second.run(|_| panic!("allocation failure must stop further preparations"));
    }

    #[test]
    fn only_failed_preparation_backs_off_the_originating_table() {
        let mut pending = IndexGrowth::default();
        let mut table = LocalRouteTable::default();
        for (job, failed) in [(Probe::Stale, false), (Probe::Fail, true)] {
            pending.jobs.push(Box::new(job));
            pending.take().unwrap().run(|step| step(&mut table));
            assert_eq!(pending.backoff_active(), failed);
        }
        assert!(!IndexGrowth::default().backoff_active());
        // Model elapsed time without sleeping.
        let expired = Instant::now() - RETRY_DELAY;
        pending.backoff = Some(Arc::new(Backoff {
            spawn: OnceLock::from(expired),
            allocation: OnceLock::from(expired),
            ..Backoff::default()
        }));
        assert!(!pending.backoff_active());
        assert!(pending.backoff.is_none());
    }
}
