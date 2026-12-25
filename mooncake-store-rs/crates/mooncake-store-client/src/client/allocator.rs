use std::collections::BTreeMap;

use mooncake_store_core::SegmentName;
use parking_lot::Mutex;

/// Counts readers of restored DRAM slots. A single promotion can serve several readers.
#[derive(Default)]
pub(super) struct ReadPinRegistry {
    pins: Mutex<BTreeMap<(SegmentName, u64), u32>>,
}

impl ReadPinRegistry {
    /// The owner acquires a pin when it prepares the slot for a reader.
    pub(super) fn pin(&self, segment: &SegmentName, offset: u64) {
        let mut pins = self.pins.lock();
        *pins.entry((segment.clone(), offset)).or_default() += 1;
    }

    /// Confirm previously acquired pins. Retrying this probe must not add a reader.
    pub(super) fn pin_for_read<'a>(
        &self,
        staged: impl IntoIterator<Item = &'a (SegmentName, u64)>,
    ) -> u64 {
        staged
            .into_iter()
            .filter(|slot| self.pins.lock().contains_key(*slot))
            .count() as u64
    }

    #[cfg(test)]
    pub(super) fn unpin(&self, segment: &SegmentName, offset: u64) {
        self.unpin_batch(&[(segment.clone(), offset)]);
    }

    pub(super) fn unpin_batch(&self, slots: &[(SegmentName, u64)]) {
        let mut pins = self.pins.lock();
        for slot in slots {
            if let Some(count) = pins.get_mut(slot) {
                *count -= 1;
                if *count == 0 {
                    pins.remove(slot);
                }
            }
        }
    }

    pub(super) fn is_pinned(&self, segment: &SegmentName, offset: u64) -> bool {
        self.pins.lock().contains_key(&(segment.clone(), offset))
    }

    pub(super) fn pinned_count(&self) -> usize {
        self.pins.lock().len()
    }

    /// The staging timeout can release a slot even when a reader never acknowledged it.
    pub(super) fn force_unpin(&self, segment: &SegmentName, offset: u64) {
        self.pins.lock().remove(&(segment.clone(), offset));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn read_pin_registry_keeps_shared_slots_until_last_ack() {
        let registry = ReadPinRegistry::default();
        let segment = SegmentName::new("pin-segment");

        registry.pin(&segment, 64);
        registry.pin(&segment, 64);
        assert!(registry.is_pinned(&segment, 64));
        assert_eq!(registry.pinned_count(), 1);
        let slots = [(segment.clone(), 64), (segment.clone(), 128)];
        assert_eq!(registry.pin_for_read(&slots), 1);

        registry.unpin_batch(&[(segment.clone(), 64)]);
        assert!(registry.is_pinned(&segment, 64));
        assert_eq!(registry.pinned_count(), 1);

        registry.unpin_batch(&[(segment.clone(), 64)]);
        assert!(!registry.is_pinned(&segment, 64));
        assert_eq!(registry.pinned_count(), 0);
    }

    #[test]
    fn read_pin_registry_force_unpin_removes_leaked_slot() {
        let registry = ReadPinRegistry::default();
        let segment = SegmentName::new("pin-leak");
        registry.pin(&segment, 128);
        registry.force_unpin(&segment, 128);
        assert!(!registry.is_pinned(&segment, 128));
        assert_eq!(registry.pinned_count(), 0);
    }
}
