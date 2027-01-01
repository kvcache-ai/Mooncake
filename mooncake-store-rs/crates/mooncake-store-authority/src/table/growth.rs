//! Background growth for the large indexes of a local authority.
//!
//! The authority guard protects both maps. Writers and the worker share a cursor.
//! Only new keys must target the destination. Value updates can stay in place.
//! No source bucket can become occupied again, so a forward pass is enough.
//! Each key lives in one map, including during a scan under the same guard.

use hashbrown::hash_map::RawEntryMut;
use parking_lot::Mutex;
use std::borrow::Borrow;
use std::collections::hash_map::RandomState;
use std::collections::VecDeque;
use std::hash::{BuildHasher, Hash};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use super::LocalRouteTable;

// std::HashMap does not expose a bounded physical bucket cursor. Use
// hashbrown with the standard randomized hasher and unchanged key/value types.
// The 0.14 raw API is pinned for advance(). Replace that cursor with a
// bounded safe drain before upgrading to a version without raw bucket access.
type Map<K, V> = hashbrown::HashMap<K, V, RandomState>;

// Keep small tables on the normal growth path. Leave space for foreground
// inserts while the worker prepares a replacement outside the guard.
const MIN_CAPACITY: usize = 14_336;
const BUCKETS_PER_STEP: usize = 64;
const CONTENDED_BUCKETS: usize = 16;
// The four hot indexes can run out of headroom in the same batch.
// Bound simultaneous migrations per authority and expensive preparations
// across authorities. A published table no longer holds a process permit.
// Small scopes share the same budget by estimated destination size. Cap
// each charge at one large slot so even an oversized index can progress.
// This bounds concurrency, not the bytes of any individual table.
// Once the active queue reaches this length, only large indexes can
// enter. They still consume the same byte budget. A fifth large table
// waits, even when it is the membership index of a single hot scope.
const SMALL_JOB_LIMIT: usize = 32;
const REBUILD_ASSIST: usize = 20;
const SCAN_LIMIT: usize = 1024;
const ADMISSION_BUDGET: usize = 4 * LARGE_BYTES;
const LARGE_BYTES: usize = 64 * 1024 * 1024;
const MAX_LARGE: usize = 4;
static LARGE_PREPARATIONS: AtomicUsize = AtomicUsize::new(0);

struct LargePermit(&'static AtomicUsize);

impl LargePermit {
    fn acquire(counter: &'static AtomicUsize) -> Option<Self> {
        // Keep compatibility with Rust versions before 1.95.
        #[allow(deprecated)]
        counter
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < MAX_LARGE).then_some(n + 1)
            })
            .ok()
            .map(|_| Self(counter))
    }
}

impl Drop for LargePermit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

const RETRY_DELAY: Duration = Duration::from_secs(1);

// The worker owns the token and drops it outside the authority guard.
// A writer finishing first hands the empty allocation back through the token.
type Retired<K, V> = OnceLock<Box<Migration<K, V>>>;

struct Migration<K, V> {
    map: Map<K, V>,
    cursor: usize,
}

pub(super) struct GrowingMap<K, V> {
    current: Map<K, V>,
    old: Option<Box<Migration<K, V>>>,
    // A dropped task (including failed thread creation) permits a retry.
    reservation: Weak<Retired<K, V>>,
}

impl<K, V> Default for GrowingMap<K, V> {
    fn default() -> Self {
        Self {
            current: Map::default(),
            old: None,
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

    #[inline]
    pub(super) fn get_key_value<Q: Hash + Eq + ?Sized>(&self, key: &Q) -> Option<(&K, &V)>
    where
        K: Borrow<Q>,
    {
        let Some(old) = &self.old else {
            return self.current.get_key_value(key);
        };
        self.get_migrating(&old.map, key)
    }

    #[cold]
    #[inline(never)]
    fn get_migrating<'a, Q: Hash + Eq + ?Sized>(
        &'a self,
        old: &'a Map<K, V>,
        key: &Q,
    ) -> Option<(&'a K, &'a V)>
    where
        K: Borrow<Q>,
    {
        // Resize::prepare clones the source's RandomState. Both probes can
        // reuse the same hash while still comparing the full borrowed key.
        let hash = self.current.hasher().hash_one(key);
        self.current
            .raw_entry()
            .from_key_hashed_nocheck(hash, key)
            .or_else(|| old.raw_entry().from_key_hashed_nocheck(hash, key))
    }

    // Both maps have the same seed. A hit may update the resident value
    // in place, but a vacancy must always belong to the destination.
    #[cold]
    fn migrating_entry<Q: Hash + Eq + ?Sized>(
        &mut self,
        hash: u64,
        key: &Q,
    ) -> RawEntryMut<'_, K, V, RandomState>
    where
        K: Borrow<Q>,
    {
        let entry = self
            .current
            .raw_entry_mut()
            .from_key_hashed_nocheck(hash, key);
        if let RawEntryMut::Vacant(_) = entry {
            if let Some(old) = &mut self.old {
                if let RawEntryMut::Occupied(hit) =
                    old.map.raw_entry_mut().from_key_hashed_nocheck(hash, key)
                {
                    return RawEntryMut::Occupied(hit);
                }
            }
        }
        entry
    }

    #[inline]
    pub(super) fn get_mut<Q: Hash + Eq + ?Sized>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
    {
        if self.old.is_none() {
            return self.current.get_mut(key);
        }
        let hash = self.current.hasher().hash_one(key);
        match self.migrating_entry(hash, key) {
            RawEntryMut::Occupied(hit) => Some(hit.into_mut()),
            RawEntryMut::Vacant(_) => None,
        }
    }

    #[inline]
    pub(super) fn remove<Q: Hash + Eq + ?Sized>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
    {
        if self.old.is_none() {
            return self.current.remove(key);
        }
        let hash = self.current.hasher().hash_one(key);
        let RawEntryMut::Occupied(hit) = self.migrating_entry(hash, key) else {
            return None;
        };
        let value = hit.remove_entry().1;
        if self.old.as_ref().is_some_and(|old| old.map.is_empty()) {
            self.retire();
        }
        Some(value)
    }

    #[inline]
    pub(super) fn contains_key<Q: Hash + Eq + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        self.get(key).is_some()
    }

    #[inline]
    pub(super) fn insert(&mut self, key: K, value: V) -> Option<V> {
        if self.old.is_none() {
            return self.current.insert(key, value);
        }
        self.assist();
        let hash = self.current.hasher().hash_one(&key);
        match self.migrating_entry(hash, &key) {
            RawEntryMut::Occupied(mut hit) => Some(hit.insert(value)),
            RawEntryMut::Vacant(slot) => {
                slot.insert_hashed_nocheck(hash, key, value);
                None
            }
        }
    }

    #[inline]
    pub(super) fn upsert(
        &mut self,
        key: K,
        update: impl FnOnce(&mut V),
        create: impl FnOnce() -> V,
    ) -> &mut V {
        if self.old.is_none() {
            return self
                .current
                .entry(key)
                .and_modify(update)
                .or_insert_with(create);
        }
        self.assist();
        let hash = self.current.hasher().hash_one(&key);
        match self.migrating_entry(hash, &key) {
            RawEntryMut::Occupied(hit) => {
                let value = hit.into_mut();
                update(value);
                value
            }
            RawEntryMut::Vacant(slot) => slot.insert_hashed_nocheck(hash, key, create()).1,
        }
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.current
            .iter()
            .chain(self.old.iter().flat_map(|old| old.map.iter()))
    }

    pub(super) fn len(&self) -> usize {
        self.current.len() + self.remaining_entries()
    }

    pub(super) fn remaining_entries(&self) -> usize {
        self.old.as_ref().map_or(0, |old| old.map.len())
    }

    #[cfg(test)]
    pub(super) fn values(&self) -> impl Iterator<Item = &V> {
        self.iter().map(|(_, v)| v)
    }
    pub(super) fn keys(&self) -> impl Iterator<Item = &K> {
        self.iter().map(|(key, _)| key)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.current.is_empty() && self.old.as_ref().is_none_or(|old| old.map.is_empty())
    }

    #[inline]
    fn margin(clean: usize) -> usize {
        (clean / 8).max(4096)
    }

    #[inline]
    fn threshold(clean: usize) -> usize {
        clean - Self::margin(clean)
    }

    // hashbrown 0.14 uses 7/8 of a large bucket array. Unlike capacity(),
    // this limit does not decay with tombstones. Keep a further 1/16 of
    // clean capacity available for writes during a same-size rebuild.
    fn compact_limit(buckets: usize) -> usize {
        let clean = buckets / 8 * 7;
        Self::threshold(clean.max(MIN_CAPACITY)) - clean / 16
    }

    #[inline]
    fn growth_left(&self) -> usize {
        self.current.capacity().saturating_sub(self.current.len())
    }

    #[inline]
    pub(super) fn needs_growth(&self) -> bool {
        let buckets = self.current.raw_table().buckets();
        buckets >= MIN_CAPACITY
            && self.growth_left() <= Self::margin(buckets / 8 * 7)
            && self.old.is_none()
            && self.reservation.strong_count() == 0
    }

    pub(super) fn schedule<F>(&mut self, pending: &mut IndexGrowth, select: F)
    where
        F: Fn(&mut LocalRouteTable) -> Option<&mut Self> + Send + Sync + 'static,
        K: Send + Sync + 'static,
        V: Send + Sync + 'static,
    {
        // Each index can have only one outstanding reservation, even if
        // more writers arrive while the worker is preparing another table.
        let token = Arc::new(OnceLock::new());
        self.reservation = Arc::downgrade(&token);
        let buckets = self.current.raw_table().buckets();
        pending.jobs.push(Box::new(Resize {
            select,
            token,
            hasher: self.current.hasher().clone(),
            trigger: self
                .current
                .len()
                .min(Self::threshold((buckets / 8 * 7).max(MIN_CAPACITY))),
            buckets,
            compact: self.current.len() <= Self::compact_limit(buckets),
            spare: None,
        }));
    }

    #[cfg(test)]
    pub(super) fn migrating(&self) -> bool {
        self.old.is_some()
    }

    fn retire(&mut self) {
        let retired = self.old.take().unwrap();
        if let Some(token) = self.reservation.upgrade() {
            let _ = token.set(retired);
        }
        self.reservation = Weak::new();
    }

    // Budget one slot in the destination for every unmoved entry. A write
    // consumes at most one unit of headroom, including tombstone churn.
    // Moving an entry cannot decrease headroom: old.len() drops by one.
    // Bound remaining buckets by the assist budget times headroom. This
    // retires the source by the next threshold even if the worker stalls.
    fn assist(&mut self) {
        let old = self.old.as_ref().unwrap();
        let buckets = old.map.raw_table().buckets();
        let remaining = buckets - old.cursor;
        let clean = self.current.raw_table().buckets() / 8 * 7;
        let headroom = self
            .growth_left()
            .saturating_sub(Self::margin(clean))
            .saturating_sub(old.map.len());
        // A doubling leaves room for at least half the source bucket count
        // in writes. A rebuild leaves 7/128 (see compact_limit and fits).
        let budget = if self.current.raw_table().buckets() == buckets {
            REBUILD_ASSIST
        } else {
            2
        };
        debug_assert!(headroom > 0 && remaining <= headroom.saturating_mul(budget));
        let slots = remaining.saturating_sub(headroom.saturating_sub(1).saturating_mul(budget));
        debug_assert!(slots <= budget);
        if slots > 0 && matches!(self.advance(slots, slots), Progress::Done) {
            self.retire();
        }
    }

    // Bound both the expensive moves and the control bytes scanned. A
    // sparse source can skip empty runs without a write lock per 16 buckets.
    // Foreground assists keep the original, tighter physical scan bound.
    fn advance(&mut self, mut moves: usize, scan: usize) -> Progress {
        let old = self.old.as_mut().expect("migration has a source table");
        let raw = old.map.raw_table_mut();
        // Keep dense steps as short as before. Widen the scan only when
        // a normal step would encounter less than one entry on average.
        let remaining = raw.buckets() - old.cursor;
        let scan = if raw.len().saturating_mul(moves) < remaining {
            scan
        } else {
            moves
        };
        let end = (old.cursor + scan).min(raw.buckets());
        while old.cursor < end && moves > 0 {
            let i = old.cursor;
            old.cursor += 1;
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
            moves -= 1;
        }
        if old.map.is_empty() {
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
    fn charge(&self) -> usize;
    fn current(&mut self, table: &mut LocalRouteTable, check: Check) -> bool;
    fn prepare(&mut self) -> Result<(), ReserveFailure>;
    fn step(&mut self, table: &mut LocalRouteTable, budget: usize) -> Progress;
}

struct Resize<K, V, F> {
    select: F,
    token: Arc<Retired<K, V>>,
    hasher: RandomState,
    trigger: usize,
    buckets: usize,
    compact: bool,
    // First the unpublished destination, later the detached source. Both
    // allocation and destruction of large tables happen outside the guard.
    spare: Option<Box<Migration<K, V>>>,
}

impl<K: Hash + Eq, V, F> Resize<K, V, F> {
    fn fits(&self, index: &GrowingMap<K, V>, check: Check) -> bool {
        // A batch can undo its own insert before dispatch. Once a worker
        // starts, allow half the growth margin in churn before cancelling.
        // A single eviction must not repeatedly discard a prepared table.
        let clean = self.buckets / 8 * 7;
        let margin = GrowingMap::<K, V>::margin(clean);
        let slack = match check {
            Check::Dispatch => 0,
            Check::InFlight => margin / 2,
        };
        let len = index.current.len();
        index.current.raw_table().buckets() == self.buckets
            && index.growth_left() <= margin + slack
            && if self.compact {
                len <= GrowingMap::<K, V>::compact_limit(self.buckets)
            } else {
                (self.trigger.saturating_sub(slack)..=clean).contains(&len)
            }
    }
}

impl<K: Hash + Eq + Send + Sync, V: Send + Sync, F> Job for Resize<K, V, F>
where
    F: Fn(&mut LocalRouteTable) -> Option<&mut GrowingMap<K, V>> + Send + Sync,
{
    fn charge(&self) -> usize {
        let buckets = if self.compact {
            self.buckets
        } else {
            self.buckets.saturating_mul(2)
        };
        // Include one control byte per bucket in the estimate.
        buckets
            .saturating_mul(std::mem::size_of::<(K, V)>() + 1)
            .min(LARGE_BYTES)
    }

    fn current(&mut self, table: &mut LocalRouteTable, check: Check) -> bool {
        (self.select)(table).is_some_and(|index| {
            if !std::ptr::eq(index.reservation.as_ptr(), Arc::as_ptr(&self.token)) {
                return false;
            }
            // A batch may have filled a tombstone-heavy source since its
            // first insert. Finalize the target size before admission.
            if matches!(check, Check::Dispatch)
                && self.compact
                && index.current.len() > GrowingMap::<K, V>::compact_limit(self.buckets)
            {
                self.compact = false;
                self.trigger = index
                    .current
                    .len()
                    .min(GrowingMap::<K, V>::threshold(self.buckets / 8 * 7));
            }
            self.fits(index, check)
        })
    }

    fn prepare(&mut self) -> Result<(), ReserveFailure> {
        // Dual-table reads require identical hashers, including on compaction.
        let mut next = Box::new(Migration {
            map: Map::<K, V>::with_hasher(self.hasher.clone()),
            cursor: 0,
        });
        let clean = self.buckets / 8 * 7;
        let requested = if self.compact {
            clean
        } else {
            clean.saturating_mul(2)
        };
        next.map
            .try_reserve(requested)
            .map_err(|error| ReserveFailure {
                requested,
                source_buckets: self.buckets,
                error,
            })?;
        self.spare = Some(next);
        Ok(())
    }

    fn step(&mut self, table: &mut LocalRouteTable, budget: usize) -> Progress {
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
            std::mem::swap(&mut index.current, &mut next.map);
            index.old = Some(next);
        }
        let progress = index.advance(budget, SCAN_LIMIT);
        if matches!(progress, Progress::Done) {
            self.spare = index.old.take();
            index.reservation = Weak::new();
        }
        progress
    }
}

/// One worker per authority. Submission and the worker's final empty check
/// share this lock. Never take the authority guard while holding it.
#[derive(Default)]
struct Inbox {
    running: bool,
    waiting: VecDeque<Box<dyn Job>>,
    failed_at: Option<Instant>,
    bypassed_budget: bool,
}

impl Inbox {
    // Let one fitting job pass an index waiting for bytes, then save
    // returned capacity for it. Skipping a job without a global permit
    // neither spends nor resets that bypass.
    fn next(
        &mut self,
        available: usize,
        active: usize,
        slots: &AtomicUsize,
    ) -> Option<Box<dyn Job>> {
        let permit = slots.load(Ordering::Relaxed) < MAX_LARGE;
        if active >= SMALL_JOB_LIMIT && (!permit || available < LARGE_BYTES) {
            return None;
        }
        let mut bypassed = false;
        for (pos, job) in self.waiting.iter().enumerate() {
            match job.charge() {
                LARGE_BYTES if !permit => bypassed |= self.bypassed_budget,
                ..LARGE_BYTES if active >= SMALL_JOB_LIMIT => continue,
                charge if charge <= available => {
                    self.bypassed_budget = bypassed;
                    return self.waiting.remove(pos);
                }
                _ if self.bypassed_budget => return None,
                _ => bypassed = true,
            }
        }
        None
    }

    fn backoff_active(&self) -> bool {
        self.failed_at.is_some_and(|at| at.elapsed() < RETRY_DELAY)
    }

    // Unpublished reservations can be dropped. Published migrations must
    // still drain even when preparation of another index failed.
    fn fail(&mut self) {
        self.bypassed_budget = false;
        self.failed_at = Some(Instant::now());
        self.waiting = VecDeque::new();
    }
}

/// A single worker visit. The concrete table stays private to the authority.
pub struct IndexGrowthStep<'a> {
    visit: &'a mut dyn FnMut(&mut LocalRouteTable, usize),
    budget: usize,
}

impl<'a> IndexGrowthStep<'a> {
    fn new(visit: &'a mut dyn FnMut(&mut LocalRouteTable, usize)) -> Self {
        Self {
            visit,
            budget: BUCKETS_PER_STEP,
        }
    }

    /// Reduce lock hold time when the registry observed contention.
    pub fn contended(&mut self) {
        self.budget = CONTENDED_BUCKETS;
    }

    pub(super) fn apply(self, table: &mut LocalRouteTable) {
        (self.visit)(table, self.budget);
    }
}

/// A batch detached from the foreground writer. Only this authority's
/// batches share an inbox, even when an authority ID is reused.
#[derive(Default)]
pub struct IndexGrowth {
    jobs: Vec<Box<dyn Job>>,
    inbox: Arc<Mutex<Inbox>>,
}

impl IndexGrowth {
    pub(super) fn take(&mut self) -> Option<Self> {
        if self.jobs.is_empty() {
            return None;
        }
        // Reservations deduplicate requests within the batch. Check cooldown
        // once here, and recheck on submission in case another job failed.
        if self.inbox.lock().backoff_active() {
            self.jobs.clear();
            return None;
        }
        Some(Self {
            jobs: std::mem::take(&mut self.jobs),
            inbox: self.inbox.clone(),
        })
    }

    pub(super) fn for_dispatch(mut self, table: &mut LocalRouteTable) -> Option<Self> {
        self.jobs
            .retain_mut(|job| job.current(table, Check::Dispatch));
        (!self.jobs.is_empty()).then_some(self)
    }

    fn submit(self) -> Option<Worker> {
        let mut inbox = self.inbox.lock();
        if inbox.backoff_active() {
            return None;
        }
        if inbox.running {
            inbox.waiting.extend(self.jobs);
            return None;
        }
        inbox.waiting = self.jobs.into();
        inbox.running = true;
        drop(inbox);
        Some(Worker {
            inbox: self.inbox,
            slots: &LARGE_PREPARATIONS,
            finished: false,
        })
    }

    /// Submit after releasing the foreground guard. Invoke each step under
    /// a fresh writer guard, or skip it if the authority has gone away.
    pub fn spawn(
        self,
        with_table: impl FnMut(IndexGrowthStep<'_>) + Send + 'static,
    ) -> std::io::Result<()> {
        if let Some(worker) = self.submit() {
            std::thread::Builder::new()
                .name("route-growth".into())
                .spawn(move || worker.drain(with_table))?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn run(self, mut with_table: impl FnMut(&mut dyn FnMut(&mut LocalRouteTable))) {
        if let Some(worker) = self.submit() {
            worker.drain(|step| with_table(&mut |table| (step.visit)(table, step.budget)));
        }
    }
}

// Dropping the unstarted closure on spawn failure also releases any batches
// submitted while the OS was creating the thread.
struct Worker {
    inbox: Arc<Mutex<Inbox>>,
    slots: &'static AtomicUsize,
    finished: bool,
}

impl Drop for Worker {
    fn drop(&mut self) {
        if !self.finished {
            let mut inbox = self.inbox.lock();
            inbox.running = false;
            inbox.fail();
        }
    }
}

impl Worker {
    fn prepare(&self, mut job: Box<dyn Job>) -> Option<Box<dyn Job>> {
        // The availability check in next() is only a hint. Never hold a
        // global permit while waiting for either visit to the authority.
        let permit = if job.charge() == LARGE_BYTES {
            let Some(permit) = LargePermit::acquire(self.slots) else {
                self.inbox.lock().waiting.push_front(job);
                return None;
            };
            Some(permit)
        } else {
            None
        };
        let result = job.prepare();
        drop(permit);
        let Err(failure) = result else {
            return Some(job);
        };
        self.inbox.lock().fail();
        tracing::warn!(
            requested_capacity = failure.requested,
            source_buckets = failure.source_buckets,
            reason = ?failure.error,
            "could not reserve route index growth capacity"
        );
        None
    }

    fn drain(mut self, mut with_table: impl FnMut(IndexGrowthStep<'_>)) {
        let mut active = VecDeque::new();
        let mut available = ADMISSION_BUDGET;
        let mut peak_active = 0;
        let mut peak_charge = 0;
        loop {
            let next = if available > 0 {
                let mut inbox = self.inbox.lock();
                if active.is_empty() && inbox.waiting.is_empty() {
                    inbox.running = false;
                    inbox.waiting = VecDeque::new();
                    self.finished = true;
                    drop(inbox);
                    tracing::debug!(
                        peak_active,
                        peak_charged_bytes = peak_charge,
                        "route index growth worker drained"
                    );
                    return;
                }
                inbox.next(available, active.len(), self.slots)
            } else {
                None
            };

            // Pair an admission with a round-robin visit to older work.
            // Publish immediately after preparing, before visiting any other job.
            let previous = active.pop_front();
            if let Some(mut job) = next {
                let mut current = false;
                with_table(IndexGrowthStep::new(&mut |table, _| {
                    current = job.current(table, Check::InFlight)
                }));
                if let Some(mut job) = current.then(|| self.prepare(job)).flatten() {
                    let charge = job.charge();
                    if Self::advance(&mut *job, &mut with_table) {
                        available -= charge;
                        active.push_back((job, charge));
                        peak_active =
                            peak_active.max(active.len() + usize::from(previous.is_some()));
                        peak_charge = peak_charge.max(ADMISSION_BUDGET - available);
                    }
                }
            } else if previous.is_none() {
                // Only a process-wide permit can be missing here. Hold no
                // guard or permit while waiting, and keep accepting small work.
                std::thread::sleep(Duration::from_millis(1));
            }
            if let Some((mut job, charge)) = previous {
                if Self::advance(&mut *job, &mut with_table) {
                    active.push_back((job, charge));
                } else {
                    available += charge;
                }
            }
        }
    }

    fn advance(job: &mut dyn Job, with_table: &mut impl FnMut(IndexGrowthStep<'_>)) -> bool {
        let mut progress = Progress::Done;
        with_table(IndexGrowthStep::new(&mut |table, budget| {
            progress = job.step(table, budget)
        }));
        matches!(progress, Progress::Pending)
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
            old: Some(Box::new(Migration {
                map: source,
                cursor: 0,
            })),
            reservation: Arc::downgrade(&token),
        };
        (map, token)
    }

    #[test]
    fn dual_table_operations_hash_once_and_compare_colliding_keys() {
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
        map.current.reserve(MIN_CAPACITY);
        map.insert(Key(1), 10);
        let mut source = Map::with_hasher(map.current.hasher().clone());
        source.insert(Key(2), 20);
        map.old = Some(Box::new(Migration {
            map: source,
            cursor: 0,
        }));
        let token = Arc::new(OnceLock::new());
        map.reservation = Arc::downgrade(&token);
        for (key, value) in [(1, Some(10)), (2, Some(20)), (3, None)] {
            HASHES.set(0);
            assert_eq!(map.get(&Key(key)).copied(), value);
            assert_eq!(HASHES.get(), 1);
            HASHES.set(0);
            let pair = map.get_key_value(&Key(key)).map(|(k, v)| (k.0, *v));
            assert_eq!(pair, value.map(|v| (key, v)));
            assert_eq!(HASHES.get(), 1);
            HASHES.set(0);
            assert_eq!(map.get_mut(&Key(key)).copied(), value);
            assert_eq!(HASHES.get(), 1);
            HASHES.set(0);
            assert_eq!(map.insert(Key(key), 30), value);
            assert_eq!(HASHES.get(), 1);
            HASHES.set(0);
            assert_eq!(*map.upsert(Key(key), |n| *n += 1, || 0), 31);
            assert_eq!(HASHES.get(), 1);
        }
        HASHES.set(0);
        assert_eq!(map.remove(&Key(2)), Some(31));
        assert_eq!(HASHES.get(), 1);
        assert!(!map.migrating());
        assert!(token.get().unwrap().map.is_empty());
        assert_eq!(map.len(), 2);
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
            old: Some(Box::new(Migration {
                map: old,
                cursor: 0,
            })),
            reservation: Weak::new(),
        };
        let mut mixed = false;
        loop {
            let before = map.old.as_ref().unwrap().cursor;
            let progress = map.advance(3, 3);
            assert!(map.old.as_ref().unwrap().cursor - before <= 3);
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
        assert!(mixed && map.old.as_ref().unwrap().map.is_empty());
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
                let before = map.old.as_ref().or_else(|| token.get()).unwrap().cursor;
                if k % 2 == 0 {
                    map.insert(k, k);
                } else {
                    map.upsert(k, |_| {}, || k);
                }
                let cursor = map.old.as_ref().or_else(|| token.get()).unwrap().cursor;
                assert!(cursor - before <= 2);
                assert_eq!(map.current.capacity(), 2 * n);
            }
            assert!(map.needs_growth());
            assert!(token.get().unwrap().map.is_empty());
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
            map.upsert(n + k, |_| {}, || k);
            map.remove(&(n + k));
            map.insert(n + k, k + 1);
            expected.insert(n + k, k + 1);
            if k % 3 != 0 {
                *map.upsert(k, |_| {}, usize::default) += 1;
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
        assert!(retired.map.is_empty());
        assert_eq!(
            map.current.raw_table().buckets(),
            2 * retired.map.raw_table().buckets()
        );
        assert_eq!(map.current, expected);
    }

    #[test]
    fn unrelated_authorities_do_not_exhaust_each_others_workers() {
        use std::sync::mpsc::{channel, RecvTimeoutError};

        // Hold each worker between preflight and publication. The fifth
        // authority must make progress without waiting for another to exit.
        let timeout = Duration::from_secs(10);
        let mut held = Vec::new();
        for _ in 0..5 {
            let mut pending = IndexGrowth::default();
            pending.jobs.push(Box::new(Probe::Ready));
            let (visited, visits) = channel();
            let (release, resume) = channel();
            let mut table = LocalRouteTable::default();
            let mut first = true;
            pending
                .take()
                .unwrap()
                .spawn(move |step| {
                    step.apply(&mut table);
                    visited.send(()).unwrap();
                    if first {
                        first = false;
                        resume.recv_timeout(timeout).unwrap();
                    }
                })
                .unwrap();
            visits.recv_timeout(timeout).unwrap();
            held.push((pending, release, visits));
        }
        for (mut pending, release, visits) in held {
            pending.jobs.push(Box::new(Probe::Ready));
            pending
                .take()
                .unwrap()
                .spawn(|_| panic!("duplicate worker"))
                .unwrap();
            release.send(()).unwrap();
            for _ in 0..3 {
                visits.recv_timeout(timeout).unwrap();
            }
            assert_eq!(
                visits.recv_timeout(timeout),
                Err(RecvTimeoutError::Disconnected)
            );
        }
    }

    #[test]
    fn unstarted_worker_releases_late_batches_and_allows_retry() {
        let mut pending = IndexGrowth::default();
        let mut first = GrowingMap::<usize, usize>::default();
        let mut second = GrowingMap::<usize, usize>::default();
        first.schedule(&mut pending, |_| None);
        let worker = pending.take().unwrap().submit().unwrap();
        second.schedule(&mut pending, |_| None);
        assert!(pending.take().unwrap().submit().is_none());
        // Thread creation failed after another batch was submitted.
        drop(worker);
        assert_eq!(first.reservation.strong_count(), 0);
        assert_eq!(second.reservation.strong_count(), 0);
        first.schedule(&mut pending, |_| None);
        assert!(pending.take().is_none());
        pending.inbox.lock().failed_at = Some(Instant::now() - RETRY_DELAY);
        first.schedule(&mut pending, |_| None);
        let work = pending.take().unwrap();
        assert!(work.submit().is_some());
    }

    #[test]
    fn drained_queue_can_start_another_worker() {
        let mut pending = IndexGrowth::default();
        let mut table = LocalRouteTable::default();
        for _ in 0..2 {
            pending.jobs.push(Box::new(Probe::Ready));
            pending.take().unwrap().run(|step| step(&mut table));
            let inbox = pending.inbox.lock();
            assert!(!inbox.running);
            assert!(!inbox.backoff_active());
            assert!(inbox.waiting.is_empty());
        }
    }

    #[test]
    fn one_worker_accepts_large_overlapping_batches() {
        let mut pending = IndexGrowth::default();
        let mut table = LocalRouteTable::default();
        let mut indexes: Vec<GrowingMap<usize, usize>> =
            (0..48).map(|_| GrowingMap::default()).collect();
        // Model two bursts of short-lived scopes. Even stale reservations
        // must reach preflight and be released, without spawning a second worker.
        let (first, second) = indexes.split_at_mut(24);
        for index in first {
            index.schedule(&mut pending, |_| None);
        }
        let mut visits = 0;
        pending.take().unwrap().run(|step| {
            step(&mut table);
            visits += 1;
            if visits == 1 {
                for index in &mut *second {
                    index.schedule(&mut pending, |_| None);
                }
                pending.take().unwrap().run(|_| panic!("duplicate worker"));
            }
        });
        assert_eq!(visits, indexes.len());
        assert!(indexes
            .iter()
            .all(|map| map.reservation.strong_count() == 0));
    }

    enum Probe {
        Stale,
        Scope(usize),
        Ready,
        TwoSteps,
        Held(Arc<OnceLock<()>>),
        Fail,
    }

    impl Job for Probe {
        fn charge(&self) -> usize {
            match self {
                Self::TwoSteps => LARGE_BYTES,
                Self::Scope(bytes) => *bytes,
                _ => 1,
            }
        }
        fn current(&mut self, _: &mut LocalRouteTable, _: Check) -> bool {
            !matches!(self, Self::Stale)
        }
        fn prepare(&mut self) -> Result<(), ReserveFailure> {
            if matches!(self, Self::Ready | Self::TwoSteps | Self::Held(_)) {
                return Ok(());
            }
            assert!(matches!(self, Self::Fail), "stale job must not allocate");
            Err(ReserveFailure {
                requested: usize::MAX,
                source_buckets: 16_384,
                error: hashbrown::TryReserveError::CapacityOverflow,
            })
        }
        fn step(&mut self, _: &mut LocalRouteTable, _: usize) -> Progress {
            if let Self::Held(release) = self {
                return if release.get().is_some() {
                    Progress::Done
                } else {
                    Progress::Pending
                };
            }
            if matches!(self, Self::TwoSteps) {
                *self = Self::Ready;
                return Progress::Pending;
            }
            assert!(matches!(self, Self::Ready));
            Progress::Done
        }
    }

    #[test]
    fn active_migrations_do_not_block_later_batches() {
        let mut pending = IndexGrowth::default();
        let mut table = LocalRouteTable::default();
        let release = Arc::new(OnceLock::new());
        // Hold every migration open until the next batch reaches preflight.
        const INDEXES: usize = 24;
        for _ in 0..INDEXES {
            pending.jobs.push(Box::new(Probe::Held(release.clone())));
        }
        let worker = pending.take().unwrap().submit().unwrap();
        let mut submitted = false;
        let mut visits = 0;
        worker.drain(|step| {
            visits += 1;
            // Held jobs also receive round-robin visits between admissions.
            assert!(visits <= 4 * INDEXES + 2, "worker stalled");
            step.apply(&mut table);
            if pending.inbox.lock().waiting.is_empty() && release.get().is_none() {
                if submitted {
                    release.set(()).unwrap();
                } else {
                    pending.jobs.push(Box::new(Probe::Ready));
                    assert!(pending.take().unwrap().submit().is_none());
                    submitted = true;
                }
            }
        });
        assert!(release.get().is_some());
        assert_eq!(Arc::strong_count(&release), 1);
        assert!(!pending.inbox.lock().running);
    }

    #[test]
    fn allocation_failure_does_not_abandon_published_work() {
        let mut pending = IndexGrowth::default();
        let mut table = LocalRouteTable::default();
        pending.jobs.push(Box::new(Probe::TwoSteps));
        pending.jobs.push(Box::new(Probe::Fail));
        let mut visits = 0;
        pending.take().unwrap().run(|step| {
            visits += 1;
            step(&mut table);
        });
        assert!(pending.inbox.lock().backoff_active());
        // Two preflights and both steps of the first job.
        assert_eq!(visits, 4);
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
        assert!(pending.inbox.lock().backoff_active());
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
            assert_eq!(pending.inbox.lock().backoff_active(), failed);
        }
        assert!(!IndexGrowth::default().inbox.lock().backoff_active());
        pending.inbox.lock().failed_at = Some(Instant::now() - RETRY_DELAY);
        assert!(!pending.inbox.lock().backoff_active());
    }

    #[test]
    fn growth_batches_preserve_submission_order() {
        let mut pending = IndexGrowth::default();
        let mut table = LocalRouteTable::default();
        pending.jobs.push(Box::new(Probe::Stale));
        pending.jobs.push(Box::new(Probe::Ready));
        let worker = pending.take().unwrap().submit().unwrap();
        pending.jobs.push(Box::new(Probe::Stale));
        assert!(pending.take().unwrap().submit().is_none());
        let mut inbox = worker.inbox.lock();
        for expected in [false, true, false] {
            let mut job = inbox.waiting.pop_front().unwrap();
            assert_eq!(job.current(&mut table, Check::InFlight), expected);
        }
        assert!(inbox.waiting.pop_front().is_none());
    }

    #[test]
    fn tombstone_pressure_is_independent_of_live_count_and_snapshot_capacity() {
        // A dense cluster makes deleted slots stay as tombstones regardless
        // of the random seed. Keep a few free slots for reinsertion.
        #[derive(PartialEq, Eq)]
        struct Key(usize);
        impl Hash for Key {
            fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
                h.write_usize(self.0.saturating_sub(2048));
            }
        }
        let mut map = GrowingMap::default();
        let mut job = Resize::<Key, usize, _> {
            select: (),
            token: Arc::new(OnceLock::new()),
            hasher: RandomState::new(),
            trigger: 10_240,
            buckets: 16_384,
            compact: true,
            spare: None,
        };
        for i in 0..11_000 {
            map.insert(Key(i), i);
        }
        for i in 0..2000 {
            map.remove(&Key(i));
        }
        assert_eq!(map.len(), 9000);
        assert!(map.needs_growth());
        assert!(job.fits(&map, Check::Dispatch));
        assert!(job.fits(&map, Check::InFlight));

        for i in 0..2000 {
            map.insert(Key(i), i);
        }
        for i in 11_000..MIN_CAPACITY - 64 {
            map.insert(Key(i), i);
        }
        for i in 0..1000 {
            map.remove(&Key(i));
        }
        job.compact = false;
        let snapshot = map.current.capacity();
        for i in 0..1000 {
            map.insert(Key(i), i);
        }
        assert!(map.len() > snapshot);
        assert!(job.fits(&map, Check::InFlight));
    }

    #[test]
    fn admission_skips_blocked_jobs_without_exceeding_the_budget() {
        let mut inbox = Inbox::default();
        let slots = AtomicUsize::new(0);
        inbox.waiting.push_back(Box::new(Probe::TwoSteps));
        inbox.waiting.push_back(Box::new(Probe::Ready));
        assert!(inbox.next(0, 4, &slots).is_none());
        let small = inbox.next(LARGE_BYTES - 1, 4, &slots).unwrap();
        assert_eq!(small.charge(), 1);
        assert_eq!(inbox.waiting.len(), 1);
        inbox.waiting.push_back(small);
        assert!(inbox.next(LARGE_BYTES - 1, 4, &slots).is_none());
        slots.store(MAX_LARGE, Ordering::Relaxed);
        let small = inbox.next(1, 4, &slots).unwrap();
        slots.store(0, Ordering::Relaxed);
        inbox.waiting.push_back(small);
        assert!(inbox.next(LARGE_BYTES - 1, 4, &slots).is_none());
        inbox.waiting.swap(0, 1);
        assert!(inbox
            .next(LARGE_BYTES - 1, SMALL_JOB_LIMIT, &slots)
            .is_none());
        let large = inbox.next(LARGE_BYTES, SMALL_JOB_LIMIT, &slots).unwrap();
        assert_eq!(large.charge(), LARGE_BYTES);
        assert_eq!(inbox.waiting.len(), 1);
        assert_eq!(inbox.next(1, 0, &slots).unwrap().charge(), 1);
    }

    fn check_returning_capacity(waiting: Probe) {
        let slots = AtomicUsize::new(0);
        let mut inbox = Inbox::default();
        let scope = LARGE_BYTES / 4;
        let target = waiting.charge();
        inbox.waiting.push_back(Box::new(waiting));
        // A new scope arrives each time one of the active scopes finishes.
        let mut admit = |available| {
            let active = (ADMISSION_BUDGET - available) / scope;
            inbox.waiting.push_back(Box::new(Probe::Scope(scope)));
            inbox
                .next(available, active, &slots)
                .map(|job| job.charge())
        };
        assert_eq!(admit(scope), Some(scope));
        for available in (scope..target).step_by(scope) {
            assert_eq!(admit(available), None);
        }
        assert_eq!(admit(target), Some(target));
    }

    #[test]
    fn returning_capacity_reaches_a_waiting_large_index() {
        check_returning_capacity(Probe::TwoSteps);
    }

    #[test]
    fn returning_capacity_reaches_a_waiting_medium_index() {
        check_returning_capacity(Probe::Scope(LARGE_BYTES * 3 / 4));
    }

    #[test]
    fn clean_capacity_supports_the_assist_bound() {
        for clean in [MIN_CAPACITY, 2 * MIN_CAPACITY, 4 * MIN_CAPACITY, 917_504] {
            let map = Map::<usize, usize>::with_capacity_and_hasher(clean, RandomState::new());
            let buckets = map.raw_table().buckets();
            assert_eq!(map.capacity(), buckets / 8 * 7);
            assert_eq!(map.capacity(), clean);
            let headroom = GrowingMap::<usize, usize>::threshold(clean)
                - GrowingMap::<usize, usize>::compact_limit(buckets);
            assert!(headroom * REBUILD_ASSIST >= buckets, "{buckets} buckets");
        }
    }

    #[test]
    fn losing_a_permit_after_preflight_requeues_without_backoff() {
        static SLOTS: AtomicUsize = AtomicUsize::new(0);
        let mut batch = IndexGrowth::default();
        batch.jobs.push(Box::new(Probe::TwoSteps));
        let mut worker = batch.submit().unwrap();
        worker.slots = &SLOTS;
        let job = worker
            .inbox
            .lock()
            .next(ADMISSION_BUDGET, 0, &SLOTS)
            .unwrap();
        SLOTS.store(MAX_LARGE, Ordering::Relaxed);
        assert!(worker.prepare(job).is_none());
        {
            let inbox = worker.inbox.lock();
            assert_eq!(inbox.waiting.len(), 1);
            assert!(!inbox.backoff_active());
        }
        SLOTS.store(0, Ordering::Relaxed);
        let mut table = LocalRouteTable::default();
        let mut visits = 0;
        worker.drain(|step| {
            // Neither preflight nor publication may consume a global permit.
            assert_eq!(SLOTS.load(Ordering::Relaxed), 0);
            visits += 1;
            step.apply(&mut table);
        });
        assert_eq!(visits, 3);
    }

    #[test]
    fn dense_migration_keeps_the_physical_step_limit() {
        let (mut map, _) = paused_resize(128);
        map.advance(CONTENDED_BUCKETS, SCAN_LIMIT);
        assert_eq!(map.old.as_ref().unwrap().cursor, CONTENDED_BUCKETS);
        assert!(map.current.len() <= CONTENDED_BUCKETS);
    }

    #[test]
    fn sparse_migration_bounds_both_scans_and_moves() {
        let (mut map, _) = paused_resize(64);
        let source = map.old.as_mut().unwrap();
        source.map.reserve(100_000);
        let buckets = source.map.raw_table().buckets();
        let mut steps = 0;
        loop {
            let cursor = map.old.as_ref().unwrap().cursor;
            let moved = map.current.len();
            let progress = map.advance(CONTENDED_BUCKETS, SCAN_LIMIT);
            assert!(map.old.as_ref().unwrap().cursor - cursor <= SCAN_LIMIT);
            assert!(map.current.len() - moved <= CONTENDED_BUCKETS);
            steps += 1;
            if matches!(progress, Progress::Done) {
                break;
            }
            // A dense suffix with at most 64 entries may need 64 short steps.
            assert!(steps <= buckets / SCAN_LIMIT + 64);
        }
        assert_eq!(map.current.len(), 64);
    }

    #[test]
    fn large_permits_return_on_drop() {
        static SLOTS: AtomicUsize = AtomicUsize::new(0);
        let mut permits: Vec<_> = (0..MAX_LARGE)
            .map(|_| LargePermit::acquire(&SLOTS).unwrap())
            .collect();
        assert!(LargePermit::acquire(&SLOTS).is_none());
        let mut inbox = Inbox::default();
        inbox.waiting.push_back(Box::new(Probe::TwoSteps));
        inbox.waiting.push_back(Box::new(Probe::Ready));
        let small = inbox.next(ADMISSION_BUDGET, 0, &SLOTS).unwrap();
        assert!(small.charge() < LARGE_BYTES);
        assert!(inbox.next(ADMISSION_BUDGET, 0, &SLOTS).is_none());
        assert_eq!(inbox.waiting.len(), 1);
        permits.pop();
        let large = inbox.next(ADMISSION_BUDGET, 0, &SLOTS).unwrap();
        assert_eq!(large.charge(), LARGE_BYTES);
        assert!(inbox.waiting.is_empty());
        drop(permits);
        assert_eq!(SLOTS.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn bounded_admissions_publish_immediately_and_drain_every_scope() {
        #[derive(Default)]
        struct State {
            unpublished: Option<usize>,
            active: usize,
            peak: usize,
            done: usize,
        }
        struct Task(usize, Arc<Mutex<State>>, usize);
        impl Job for Task {
            fn charge(&self) -> usize {
                LARGE_BYTES
            }
            fn current(&mut self, _: &mut LocalRouteTable, _: Check) -> bool {
                assert!(self.1.lock().unpublished.is_none());
                true
            }
            fn prepare(&mut self) -> Result<(), ReserveFailure> {
                let mut state = self.1.lock();
                assert!(state.unpublished.replace(self.0).is_none());
                state.active += 1;
                state.peak = state.peak.max(state.active);
                Ok(())
            }
            fn step(&mut self, _: &mut LocalRouteTable, budget: usize) -> Progress {
                assert_eq!(budget, CONTENDED_BUCKETS);
                let mut state = self.1.lock();
                if self.2 == 0 {
                    assert_eq!(state.unpublished.take(), Some(self.0));
                } else {
                    assert!(state.unpublished.is_none());
                }
                self.2 += 1;
                if self.2 < 8 {
                    return Progress::Pending;
                }
                state.active -= 1;
                state.done += 1;
                Progress::Done
            }
        }
        let mut table = LocalRouteTable::default();
        let state = Arc::new(Mutex::new(State::default()));
        let mut batch = IndexGrowth::default();
        for i in 0..48 {
            batch.jobs.push(Box::new(Task(i, state.clone(), 0)));
        }
        batch.submit().unwrap().drain(|mut step| {
            step.contended();
            step.apply(&mut table);
        });
        let state = state.lock();
        assert_eq!(state.peak, ADMISSION_BUDGET / LARGE_BYTES);
        assert_eq!(state.done, 48);
        assert_eq!(state.active, 0);
    }

    #[test]
    fn tombstones_rebuild_without_growing_the_bucket_array() {
        // A 65,536-bucket source has room for 57,344 entries when clean.
        // With 43,750 live keys a same-size rebuild has enough headroom.
        fn unused(_: &mut LocalRouteTable) -> Option<&mut GrowingMap<usize, usize>> {
            None
        }
        let mut job = Resize::<usize, usize, _> {
            select: unused,
            token: Arc::new(OnceLock::new()),
            hasher: RandomState::new(),
            trigger: 43_750,
            buckets: 65_536,
            compact: 43_750 <= GrowingMap::<usize, usize>::compact_limit(65_536),
            spare: None,
        };
        assert!(job.prepare().is_ok());
        let next = job.spare.take().unwrap();
        assert_eq!(next.map.raw_table().buckets(), job.buckets);
        let mut source = Map::with_hasher(job.hasher.clone());
        source.extend((0..43_750).map(|i| (i, i)));
        let mut map = GrowingMap {
            current: next.map,
            old: Some(Box::new(Migration {
                map: source,
                cursor: 0,
            })),
            reservation: Arc::downgrade(&job.token),
        };
        for i in 43_750..GrowingMap::<usize, usize>::threshold(57_344) {
            map.insert(i, i);
        }
        assert!(!map.migrating());
        assert_eq!(map.current.raw_table().buckets(), job.buckets);
        for i in 0..map.len() {
            assert_eq!(map.get(&i), Some(&i));
        }
    }
}
