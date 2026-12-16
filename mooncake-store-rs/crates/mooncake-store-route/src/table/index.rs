//! Linear hashing for the authority's in-memory indexes.
//!
//! The authority guard also covers index updates. Growing a flat hash table
//! would keep readers waiting while every entry was rehashed. Here each
//! growth step splits one bucket, using the hashes stored with its entries.
//! A directory page holds bucket headers, so moving the outer vector only
//! copies page descriptors. Empty buckets release their backing storage but
//! keep their directory slots until the authority is dropped.
use hashbrown::HashTable;
use std::borrow::Borrow;
use std::collections::{hash_map::RandomState, BTreeMap};
use std::hash::{BuildHasher, Hash};

const PAGE: usize = 256;
// Average entries per bucket at growth. Individual buckets can be fuller
// because buckets split in order, independently of the key being inserted.
const TARGET: usize = 24;
// Bound split work even when unrelated keys hash to the same bucket.
const LEAF_LIMIT: usize = 112;
// At the target load this covers ~200M entries per index. Further inserts
// still work, but the directory stops growing at 32K page descriptors.
const MAX_BUCKETS: usize = 1 << 23;

struct Entry<K, V> {
    hash: u64,
    key: K,
    value: V,
}
type Bucket<K, V> = HashTable<Entry<K, V>>;

pub(super) struct Index<K, V> {
    hash: RandomState,
    pages: Vec<Vec<Bucket<K, V>>>,
    buckets: usize,
    mask: usize,
    count: usize, // Entries in buckets, excluding overflow.
    overflow: BTreeMap<K, V>,
}

impl<K, V> Default for Index<K, V> {
    fn default() -> Self {
        Self {
            hash: RandomState::new(),
            pages: Vec::new(),
            buckets: 0,
            mask: 0,
            count: 0,
            overflow: BTreeMap::new(),
        }
    }
}

impl<K: Hash + Ord, V> Index<K, V> {
    #[inline]
    fn bucket(&self, hash: u64) -> usize {
        // Leave the low bits for the hash table within the bucket. Until
        // a bucket has been split, both halves use the previous mask.
        let candidate = (hash >> 16) as usize & self.mask;
        if candidate < self.buckets {
            candidate
        } else {
            candidate & (self.mask >> 1)
        }
    }

    #[cold]
    fn grow(&mut self) {
        let next = self.buckets;
        if next == MAX_BUCKETS {
            return;
        }
        if next.is_multiple_of(PAGE) {
            self.pages.push(if next == 0 {
                Vec::new()
            } else {
                Vec::with_capacity(PAGE)
            });
        }
        self.buckets += 1;
        self.mask = self.buckets.next_power_of_two() - 1;
        if next == 0 {
            self.pages[0].push(HashTable::new());
            return;
        }
        let bit = (self.mask >> 1) + 1;
        let old = next - bit;
        let left = &mut self.pages[old / PAGE][old % PAGE];
        let mut right = HashTable::with_capacity(TARGET);
        let source = std::mem::replace(left, HashTable::with_capacity(TARGET));
        for e in source {
            let dst = if ((e.hash >> 16) as usize & bit) == 0 {
                &mut *left
            } else {
                &mut right
            };
            dst.insert_unique(e.hash, e, |e| e.hash);
        }
        self.pages[next / PAGE].push(right);
    }

    #[inline]
    pub(super) fn get_key_value<Q>(&self, key: &Q) -> Option<(&K, &V)>
    where
        K: Borrow<Q>,
        Q: Hash + Ord + ?Sized,
    {
        if self.buckets == 0 {
            return None;
        }
        let h = self.hash.hash_one(key);
        let n = self.bucket(h);
        let b = &self.pages[n / PAGE][n % PAGE];
        if let Some(e) = b.find(h, |e| e.hash == h && e.key.borrow() == key) {
            Some((&e.key, &e.value))
        } else {
            self.overflow.get_key_value(key)
        }
    }

    #[inline]
    pub(super) fn get<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Ord + ?Sized,
    {
        self.get_key_value(key).map(|(_, v)| v)
    }

    pub(super) fn get_or_insert_with(&mut self, key: K, init: impl FnOnce() -> V) -> &mut V {
        if self.count >= self.buckets * TARGET && self.buckets < MAX_BUCKETS {
            self.grow();
        }
        let h = self.hash.hash_one(&key);
        let n = self.bucket(h);
        let b = &mut self.pages[n / PAGE][n % PAGE];
        // A split can free space in a bucket after a key has spilled. Update
        // the original entry instead of creating a second copy in the bucket.
        if !self.overflow.is_empty() && self.overflow.contains_key(&key) {
            return self.overflow.get_mut(&key).unwrap();
        }
        if b.len() >= LEAF_LIMIT && b.find(h, |e| e.hash == h && e.key == key).is_none() {
            return self.overflow.entry(key).or_insert_with(init);
        }
        let entry = b.entry(h, |e| e.hash == h && e.key == key, |e| e.hash);
        &mut entry
            .or_insert_with(|| {
                self.count += 1;
                Entry {
                    hash: h,
                    key,
                    value: init(),
                }
            })
            .into_mut()
            .value
    }

    pub(super) fn insert(&mut self, key: K, value: V) {
        let mut pending = Some(value);
        let slot = self.get_or_insert_with(key, || pending.take().unwrap());
        if let Some(v) = pending {
            *slot = v;
        }
    }

    pub(super) fn remove_if<Q>(&mut self, key: &Q, remove: impl FnOnce(&mut V) -> bool)
    where
        K: Borrow<Q>,
        Q: Hash + Ord + ?Sized,
    {
        if self.buckets == 0 {
            return;
        }
        let h = self.hash.hash_one(key);
        let n = self.bucket(h);
        let b = &mut self.pages[n / PAGE][n % PAGE];
        if let Ok(mut e) = b.find_entry(h, |e| e.hash == h && e.key.borrow() == key) {
            if remove(&mut e.get_mut().value) {
                e.remove();
                self.count -= 1;
                if b.is_empty() {
                    *b = HashTable::new();
                }
            }
        } else if self.overflow.get_mut(key).is_some_and(remove) {
            self.overflow.remove(key);
        }
    }

    pub(super) fn visit(&self, mut f: impl FnMut(&K, &V)) {
        for b in self.pages.iter().flatten() {
            for e in b {
                f(&e.key, &e.value);
            }
        }
        for (key, v) in &self.overflow {
            f(key, v);
        }
    }

    pub(super) fn len(&self) -> usize {
        self.count + self.overflow.len()
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

// Batch independent probes to overlap cache misses. The single-key path
// remains the fallback for short tails and full-hash collisions.
impl<V> Index<std::sync::Arc<str>, V> {
    pub(super) fn project_many<R>(
        &self,
        keys: &[mooncake_store_core::ObjectKey],
        project: impl Fn(&mooncake_store_core::ObjectKey, Option<&V>) -> R,
    ) -> Vec<R> {
        const WIDTH: usize = 8;
        if self.buckets == 0 {
            return keys.iter().map(|key| project(key, None)).collect();
        }
        let mut out = Vec::with_capacity(keys.len());
        let (chunks, tail) = keys.as_chunks::<WIDTH>();
        for group in chunks {
            let hashes: [u64; WIDTH] =
                std::array::from_fn(|i| self.hash.hash_one(group[i].0.as_str()));
            let buckets = hashes.map(|hash| {
                let n = self.bucket(hash);
                &self.pages[n / PAGE][n % PAGE]
            });
            let candidates: [Option<&Entry<_, _>>; WIDTH] =
                std::array::from_fn(|i| buckets[i].find(hashes[i], |e| e.hash == hashes[i]));
            for (key, candidate) in group.iter().zip(candidates) {
                let value = match candidate {
                    Some(entry) if entry.key.as_ref() == key.0.as_str() => Some(&entry.value),
                    Some(_) => self.get(key.0.as_str()),
                    None => self.overflow.get(key.0.as_str()),
                };
                out.push(project(key, value));
            }
        }
        out.extend(
            tail.iter()
                .map(|key| project(key, self.get(key.0.as_str()))),
        );
        out
    }
}

#[cfg(test)]
impl<K: Hash + Ord + Borrow<Q>, V, Q: Hash + Ord + ?Sized> std::ops::Index<&Q> for Index<K, V> {
    type Output = V;
    fn index(&self, key: &Q) -> &V {
        self.get(key).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn batch_checks_keys_and_consults_overflow() {
        use mooncake_store_core::ObjectKey;
        use std::sync::Arc;
        let mut idx = Index::<Arc<str>, u64>::default();
        idx.grow();
        let h = idx.hash.hash_one("wanted");
        // Force a candidate with the requested hash but a different key.
        idx.pages[0][0].insert_unique(
            h,
            Entry {
                hash: h,
                key: Arc::from("other"),
                value: 1,
            },
            |e| e.hash,
        );
        idx.overflow.insert(Arc::from("spill"), 3);
        let keys: Vec<_> = (0..16)
            .map(|i| ObjectKey::new(if i % 2 == 0 { "wanted" } else { "spill" }))
            .collect();
        let read = |idx: &Index<Arc<str>, u64>| idx.project_many(&keys, |_, v| v.copied());
        assert_eq!(read(&idx), [None, Some(3)].repeat(8));
        idx.pages[0][0].insert_unique(
            h,
            Entry {
                hash: h,
                key: Arc::from("wanted"),
                value: 2,
            },
            |e| e.hash,
        );
        assert_eq!(read(&idx), [Some(2), Some(3)].repeat(8));
    }

    #[derive(PartialEq, Eq, PartialOrd, Ord)]
    struct Collision(usize);
    impl Hash for Collision {
        fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
            state.write_u64(0);
        }
    }

    #[test]
    fn equal_hashes_survive_growth_replacement_and_removal() {
        let mut index = Index::default();
        assert_eq!(index.len(), 0);
        for i in 0..2 * LEAF_LIMIT {
            index.insert(Collision(i), i);
            assert_eq!(index.len(), i + 1);
        }
        for i in 0..2 * LEAF_LIMIT {
            assert_eq!(index.get(&Collision(i)), Some(&i));
            index.insert(Collision(i), i + 1);
            assert_eq!(index.len(), 2 * LEAF_LIMIT - i);
            index.remove_if(&Collision(i), |v| *v == i + 1);
            assert_eq!(index.len(), 2 * LEAF_LIMIT - i - 1);
            assert!(index.get(&Collision(i)).is_none());
        }
        assert!(index.is_empty());
    }

    #[test]
    fn growth_splits_one_bucket_and_does_not_rehash_existing_keys() {
        use std::cell::Cell;

        #[derive(PartialEq, Eq, PartialOrd, Ord)]
        struct Key(usize);
        thread_local! { static HASHES: Cell<usize> = const { Cell::new(0) }; }
        impl Hash for Key {
            fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
                HASHES.with(|n| n.set(n.get() + 1));
                state.write_usize(self.0);
            }
        }

        let mut index = Index::default();
        let total = TARGET * PAGE * 3 + 1;
        for i in 0..total {
            let before = index.buckets;
            index.insert(Key(i), i);
            assert!(index.buckets - before <= 1);
            assert_eq!(index.len(), i + 1);
        }
        assert!(index.pages.len() > 3);
        HASHES.with(|n| assert_eq!(n.get(), total));
        for i in 0..total {
            assert_eq!(index.get(&Key(i)), Some(&i));
        }
    }

    #[test]
    fn split_leaves_match_reference_after_churn() {
        let mut index = Index::default();
        let mut expected = BTreeMap::new();
        for i in 0..100_000 {
            index.insert(i, i);
            expected.insert(i, i);
        }
        for i in (0..100_000).step_by(3) {
            index.remove_if(&i, |_| true);
            expected.remove(&i);
        }
        for i in (0..100_000).step_by(5) {
            index.insert(i, -i);
            expected.insert(i, -i);
        }
        index.visit(|k, v| assert_eq!(expected.remove(k).as_ref(), Some(v)));
        assert!(expected.is_empty());
    }
}
