use std::collections::{hash_map::RandomState, BTreeMap};
use std::hash::BuildHasher;
use std::sync::Arc;

use super::stored::StoredRoute;
use parking_lot::RwLock;

pub(super) type Published = Arc<StoredRoute>;
pub(super) const SHARDS: usize = 256;

#[derive(Default)]
pub(super) struct Slot {
    pub(super) route: Option<Published>,
    retired: bool,
}

type Handle = Arc<RwLock<Slot>>;

#[derive(Default)]
struct Stripe {
    // Writers take this shared gate before directory/slot locks. Full scans
    // and the batch-read fallback take it exclusively, in shard order.
    scan: RwLock<()>,
    directory: RwLock<BTreeMap<Arc<str>, Handle>>,
}

pub(super) struct Slots {
    hash: RandomState,
    stripes: Box<[Stripe]>,
}

impl Default for Slots {
    fn default() -> Self {
        Self {
            hash: RandomState::new(),
            stripes: (0..SHARDS).map(|_| Stripe::default()).collect(),
        }
    }
}

/// All lock sets are acquired in ascending order, including overlapping batches
/// supplied in opposite orders. Keep input positions separate from lock order.
pub(super) fn ordered<T: Ord>(mut values: Vec<T>) -> Vec<T> {
    values.sort_unstable();
    values.dedup();
    values
}

impl Slots {
    fn unlink_retired(&self, key: &str, retired: &Handle) {
        let mut directory = self.stripes[self.stripe(key)].directory.write();
        if directory
            .get(key)
            .is_some_and(|current| Arc::ptr_eq(current, retired))
        {
            directory.remove(key);
        }
    }
    pub(super) fn stripe(&self, key: &str) -> usize {
        self.hash.hash_one(key) as usize % SHARDS
    }

    fn lookup(&self, key: &str) -> Option<Handle> {
        self.stripes[self.stripe(key)]
            .directory
            .read()
            .get(key)
            .cloned()
    }

    fn pin(&self, key: &str) -> (Arc<str>, Handle) {
        let stripe = &self.stripes[self.stripe(key)];
        if let Some((key, handle)) = stripe.directory.read().get_key_value(key) {
            return (Arc::clone(key), Arc::clone(handle));
        }
        let mut directory = stripe.directory.write();
        let (key, handle) = match directory.entry(Arc::from(key)) {
            std::collections::btree_map::Entry::Occupied(entry) => {
                (Arc::clone(entry.key()), Arc::clone(entry.get()))
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                let key = Arc::clone(entry.key());
                (key, Arc::clone(entry.insert(Handle::default())))
            }
        };
        (key, handle)
    }

    pub(super) fn stored_key(&self, key: &str) -> Option<Arc<str>> {
        self.stripes[self.stripe(key)]
            .directory
            .read()
            .get_key_value(key)
            .map(|(key, _)| Arc::clone(key))
    }

    pub(super) fn read_one<T>(&self, key: &str, read: impl Fn(Option<&Published>) -> T) -> T {
        loop {
            let directory = self.stripes[self.stripe(key)].directory.read();
            let Some(handle) = directory.get(key).cloned() else {
                // Keep the directory stable through a possible delete-marker read.
                return read(None);
            };
            drop(directory);
            let slot = handle.read();
            if !slot.retired {
                return read(slot.route.as_ref());
            }
            drop(slot);
            self.unlink_retired(key, &handle);
        }
    }

    pub(super) fn read_many<T>(
        &self,
        keys: &[&str],
        read: impl FnOnce(&[Option<Published>]) -> T,
    ) -> T {
        let unique = ordered(keys.to_vec());
        let handles: Vec<_> = unique.iter().map(|key| self.lookup(key)).collect();
        #[cfg(test)]
        tests::after_lookup();
        {
            let guards: Vec<_> = handles
                .iter()
                .map(|handle| handle.as_ref().map(|h| h.read()))
                .collect();
            let absent_stripes = ordered(
                unique
                    .iter()
                    .zip(&guards)
                    .filter(|(_, g)| g.is_none())
                    .map(|(k, _)| self.stripe(k))
                    .collect(),
            );
            // The present slots are pinned. Confirm all misses at one instant.
            // Try-lock rather than waiting on a directory while holding slot locks.
            let directories: Option<Vec<_>> = absent_stripes
                .iter()
                .map(|&i| self.stripes[i].directory.try_read())
                .collect();
            if let Some(directories) = directories {
                let valid = unique.iter().zip(&guards).all(|(key, guard)| match guard {
                    Some(slot) => !slot.retired,
                    None => !directories[absent_stripes.binary_search(&self.stripe(key)).unwrap()]
                        .contains_key(*key),
                });
                if valid {
                    let routes: Vec<_> = keys
                        .iter()
                        .map(|k| {
                            guards[unique.binary_search(k).unwrap()]
                                .as_ref()
                                .and_then(|s| s.route.clone())
                        })
                        .collect();
                    return read(&routes);
                }
            }
        }
        // A directory changed while pinning. Make bounded progress without populating misses.
        let stripes = ordered(unique.iter().map(|key| self.stripe(key)).collect());
        let _snapshot: Vec<_> = stripes
            .iter()
            .map(|&i| self.stripes[i].scan.write())
            .collect();
        let routes: Vec<_> = keys
            .iter()
            .map(|key| self.lookup(key).and_then(|h| h.read().route.clone()))
            .collect();
        read(&routes)
    }

    pub(super) fn write<T>(
        &self,
        unique: &[&str],
        apply: impl FnOnce(&mut [parking_lot::RwLockWriteGuard<'_, Slot>], &[Arc<str>]) -> T,
    ) -> T {
        let stripes = ordered(unique.iter().map(|key| self.stripe(key)).collect());
        let _scan: Vec<_> = stripes
            .iter()
            .map(|&i| self.stripes[i].scan.read())
            .collect();
        loop {
            let (stored_keys, handles): (Vec<_>, Vec<_>) =
                unique.iter().map(|key| self.pin(key)).unzip();
            let mut slots: Vec<_> = handles.iter().map(|h| h.write()).collect();
            if let Some(i) = slots.iter().position(|s| s.retired) {
                drop(slots);
                self.unlink_retired(unique[i], &handles[i]);
                continue;
            }
            let result = apply(&mut slots, &stored_keys);
            let mut empty = Vec::new();
            for (i, slot) in slots.iter_mut().enumerate() {
                if slot.route.is_none() {
                    slot.retired = true;
                    empty.push(i);
                }
            }
            drop(slots);
            for i in empty {
                self.unlink_retired(unique[i], &handles[i]);
            }
            return result;
        }
    }

    #[cfg(test)]
    pub(super) fn entries(&self) -> Vec<(String, Published)> {
        let _snapshot: Vec<_> = self.stripes.iter().map(|s| s.scan.write()).collect();
        self.stripes
            .iter()
            .flat_map(|s| {
                s.directory
                    .read()
                    .iter()
                    .filter_map(|(k, h)| h.read().route.clone().map(|r| (k.to_string(), r)))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    pub(super) fn all(&self) -> Vec<Published> {
        let _snapshot: Vec<_> = self.stripes.iter().map(|s| s.scan.write()).collect();
        self.stripes
            .iter()
            .flat_map(|s| {
                s.directory
                    .read()
                    .values()
                    .filter_map(|h| h.read().route.clone())
                    .collect::<Vec<_>>()
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_core::{
        CompatibilityDescriptor, ObjectKey, ObjectRoute, RouteState, RouteVersion,
    };
    use std::cell::RefCell;

    thread_local! {
        static AFTER_LOOKUP: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
    }

    pub(super) fn after_lookup() {
        let hook = AFTER_LOOKUP.with(|hook| hook.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }

    fn route(key: &str, version: u64) -> Published {
        let route = ObjectRoute {
            key: ObjectKey::new(key),
            namespace: None,
            logical_key: None,
            canonical_key: None,
            sharing_scope: None,
            qos_tier: None,
            version: RouteVersion(version),
            state: RouteState::Active,
            compatibility: CompatibilityDescriptor::default(),
            replicas: Vec::new(),
            cold_backing: None,
            nof_backing: None,
        };
        Arc::new(StoredRoute::new(
            &route,
            Arc::new(route.compatibility.clone()),
            Arc::from(key),
        ))
    }

    #[test]
    fn batch_read_revalidates_a_miss_inserted_after_lookup() {
        let slots = Arc::new(Slots::default());
        slots.write(&["present"], |entries, _| {
            entries[0].route = Some(route("present", 1))
        });
        let writer = slots.clone();
        AFTER_LOOKUP.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                writer.write(&["missing", "present"], |entries, _| {
                    entries[0].route = Some(route("missing", 2));
                    entries[1].route = Some(route("present", 2));
                });
            }));
        });
        slots.read_many(&["present", "missing", "present"], |routes| {
            assert_eq!(routes.len(), 3);
            assert!(routes
                .iter()
                .all(|r| r.as_ref().unwrap().version == RouteVersion(2)));
        });
    }

    #[test]
    fn batch_read_retries_a_retired_handle_after_recreation() {
        let slots = Arc::new(Slots::default());
        slots.write(&["a"], |entries, _| entries[0].route = Some(route("a", 1)));
        let old = slots.lookup("a").unwrap();
        let writer = slots.clone();
        AFTER_LOOKUP.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                writer.write(&["a"], |entries, _| entries[0].route = None);
                writer.write(&["a"], |entries, _| entries[0].route = Some(route("a", 2)));
            }));
        });
        slots.read_many(&["a", "absent"], |routes| {
            assert_eq!(routes[0].as_ref().unwrap().version, RouteVersion(2));
            assert!(routes[1].is_none());
        });
        assert!(old.read().retired);
        assert!(!Arc::ptr_eq(&old, &slots.lookup("a").unwrap()));
        assert!(slots.lookup("absent").is_none());
    }

    #[test]
    fn delayed_unlink_cannot_remove_a_recreated_slot() {
        let slots = Slots::default();
        let (_, old) = slots.pin("a");
        slots.write(&["a"], |_, _| ());
        assert!(old.read().retired);
        let (_, fresh) = slots.pin("a");
        assert!(!Arc::ptr_eq(&old, &fresh));
        slots.unlink_retired("a", &old);
        assert!(Arc::ptr_eq(&fresh, &slots.lookup("a").unwrap()));
        slots.write(&["a"], |_, _| ());
        assert!(slots.lookup("a").is_none());
        let missing = ["a", "missing"];
        slots.read_many(&missing, |routes| {
            assert!(routes.iter().all(Option::is_none))
        });
        assert!(slots.lookup("missing").is_none());
    }
}
