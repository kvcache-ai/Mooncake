use mooncake_store_core::{
    ClientRuntimeId, Result, SegmentAnnouncement, SegmentLifecycleState, SegmentName,
    SegmentReservation, StoreError,
};
use serde::de::{Deserializer, Error as _, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct FreeSpan {
    pub offset_bytes: u64,
    pub length_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct StoredSegmentState {
    pub announcement: SegmentAnnouncement,
    pub cursor_bytes: u64,
    #[serde(default, deserialize_with = "deserialize_free_spans")]
    pub free_spans: Vec<FreeSpan>,
}

impl StoredSegmentState {
    pub(crate) fn new(announcement: SegmentAnnouncement) -> Self {
        Self {
            cursor_bytes: announcement.used_bytes,
            announcement,
            free_spans: Vec::new(),
        }
    }

    pub(crate) fn merge_announcement(&mut self, next: &SegmentAnnouncement) {
        self.announcement.owner = next.owner.clone();
        self.announcement.segment_name = next.segment_name.clone();
        self.announcement.capacity_bytes = next.capacity_bytes;
        self.announcement.tags = next.tags.clone();
        self.announcement.state = next.state;
        self.announcement.alignment_bytes = next.alignment_bytes.max(1);
        self.announcement.used_bytes = self.announcement.used_bytes.max(next.used_bytes);
        self.cursor_bytes = self.cursor_bytes.max(next.used_bytes);
    }

    pub(crate) fn reserve(
        &mut self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
        length_bytes: u64,
    ) -> Result<SegmentReservation> {
        if self.announcement.state != SegmentLifecycleState::Active {
            return Err(StoreError::InvalidState(format!(
                "segment {}:{} is not active",
                owner, segment.0
            )));
        }
        if length_bytes == 0 {
            return Err(StoreError::Allocator(
                "zero-length segment reservation is not supported".to_string(),
            ));
        }
        let alignment = self.announcement.alignment_bytes.max(1);
        let reserved_len = checked_align_up_u64(length_bytes, alignment)
            .ok_or_else(|| StoreError::Allocator("segment reservation overflow".to_string()))?;

        if let Some(index) = self
            .free_spans
            .iter()
            .position(|span| span.length_bytes >= reserved_len)
        {
            let offset_bytes = self.free_spans[index].offset_bytes;
            let next_used = self
                .announcement
                .used_bytes
                .checked_add(reserved_len)
                .ok_or_else(|| StoreError::Allocator("segment reservation overflow".to_string()))?;
            if self.free_spans[index].length_bytes > reserved_len {
                self.free_spans[index].offset_bytes += reserved_len;
                self.free_spans[index].length_bytes -= reserved_len;
            } else {
                self.free_spans.remove(index);
            }
            self.announcement.used_bytes = next_used;
            return Ok(SegmentReservation {
                owner: owner.clone(),
                segment_name: segment.clone(),
                offset_bytes,
                length_bytes,
                allocation_id: 0,
            });
        }

        let offset = checked_align_up_u64(self.cursor_bytes, alignment)
            .ok_or_else(|| StoreError::Allocator("segment reservation overflow".to_string()))?;
        let next_cursor = offset
            .checked_add(reserved_len)
            .ok_or_else(|| StoreError::Allocator("segment reservation overflow".to_string()))?;
        if next_cursor > self.announcement.capacity_bytes {
            return Err(StoreError::Allocator(format!(
                "segment capacity exhausted for {}:{} requested={} remaining={}",
                owner,
                segment.0,
                length_bytes,
                self.announcement.capacity_bytes.saturating_sub(offset)
            )));
        }
        let next_used = self
            .announcement
            .used_bytes
            .checked_add(reserved_len)
            .ok_or_else(|| StoreError::Allocator("segment reservation overflow".to_string()))?;
        self.cursor_bytes = next_cursor;
        self.announcement.used_bytes = next_used;
        Ok(SegmentReservation {
            owner: owner.clone(),
            segment_name: segment.clone(),
            offset_bytes: offset,
            length_bytes,
            allocation_id: 0,
        })
    }

    pub(crate) fn release(
        &mut self,
        owner: &ClientRuntimeId,
        segment: &SegmentName,
        offset_bytes: u64,
        length_bytes: u64,
    ) -> Result<()> {
        let alignment = self.announcement.alignment_bytes.max(1);
        let reserved_len = checked_align_up_u64(length_bytes, alignment)
            .ok_or_else(|| StoreError::Allocator("segment release overflow".to_string()))?;
        let end = offset_bytes
            .checked_add(reserved_len)
            .ok_or_else(|| StoreError::Allocator("segment release overflow".to_string()))?;
        if end > self.announcement.capacity_bytes {
            return Err(StoreError::Allocator(format!(
                "segment release exceeds capacity for {}:{} offset={} len={}",
                owner, segment.0, offset_bytes, length_bytes
            )));
        }
        if reserved_len == 0 {
            return Ok(());
        }
        let effective_end = end.min(self.cursor_bytes);
        if offset_bytes >= effective_end {
            // Range lies entirely at or past `cursor_bytes` (e.g., an idempotent
            // replay after a prior tail release shrank `cursor_bytes`).
            return Ok(());
        }
        let newly_freed = self.insert_free_span(offset_bytes, effective_end);
        if newly_freed == 0 {
            return Ok(());
        }
        self.announcement.used_bytes = self.announcement.used_bytes.saturating_sub(newly_freed);
        self.trim_tail();
        if self.cursor_bytes == 0 {
            self.announcement.used_bytes = 0;
            self.free_spans.clear();
        }
        Ok(())
    }

    fn trim_tail(&mut self) {
        while let Some(last) = self.free_spans.last() {
            if last.offset_bytes.saturating_add(last.length_bytes) < self.cursor_bytes {
                return;
            }
            self.cursor_bytes = self.cursor_bytes.min(last.offset_bytes);
            self.free_spans.pop();
        }
    }

    /// Inserts `[start, end)` into the sorted, disjoint `free_spans` list in
    /// place, coalescing any touching or overlapping neighbors, and returns the
    /// exact number of previously live bytes freed.
    fn insert_free_span(&mut self, start: u64, end: u64) -> u64 {
        let pos = self
            .free_spans
            .partition_point(|span| span.offset_bytes < start);
        let merge_start_idx = if pos > 0 {
            let prev = &self.free_spans[pos - 1];
            if prev.offset_bytes.saturating_add(prev.length_bytes) >= start {
                pos - 1
            } else {
                pos
            }
        } else {
            pos
        };

        let mut already_free = 0u64;
        let mut merged_start = start;
        let mut merged_end = end;
        let mut idx = merge_start_idx;
        while idx < self.free_spans.len() && self.free_spans[idx].offset_bytes <= end {
            let span = &self.free_spans[idx];
            let span_start = span.offset_bytes;
            let span_end = span_start.saturating_add(span.length_bytes);
            let overlap_start = start.max(span_start);
            let overlap_end = end.min(span_end);
            if overlap_end > overlap_start {
                already_free = already_free.saturating_add(overlap_end - overlap_start);
            }
            merged_start = merged_start.min(span_start);
            merged_end = merged_end.max(span_end);
            idx += 1;
        }

        let newly_freed = (end - start).saturating_sub(already_free);
        if newly_freed == 0 {
            return 0;
        }

        let merged_span = FreeSpan {
            offset_bytes: merged_start,
            length_bytes: merged_end - merged_start,
        };
        if merge_start_idx == idx {
            self.free_spans.insert(merge_start_idx, merged_span);
        } else {
            self.free_spans[merge_start_idx] = merged_span;
            if idx > merge_start_idx + 1 {
                self.free_spans.drain((merge_start_idx + 1)..idx);
            }
        }
        newly_freed
    }
}

fn checked_align_up_u64(value: u64, alignment: u64) -> Option<u64> {
    let mask = alignment.saturating_sub(1);
    let aligned = value.checked_add(mask)? & !mask;
    (aligned >= value).then_some(aligned)
}

/// Sort spans by offset and merge overlapping/adjacent entries,
/// consistent with [`StoredSegmentState::insert_free_span`].
fn sort_and_merge_spans(spans: &mut Vec<FreeSpan>) {
    spans.retain(|span| span.length_bytes > 0);
    spans.sort_by_key(|span| span.offset_bytes);
    let mut merged: Vec<FreeSpan> = Vec::with_capacity(spans.len());
    for span in spans.drain(..) {
        if let Some(previous) = merged.last_mut() {
            let prev_end = previous.offset_bytes.saturating_add(previous.length_bytes);
            if prev_end >= span.offset_bytes {
                let merged_end = prev_end.max(span.offset_bytes.saturating_add(span.length_bytes));
                previous.length_bytes = merged_end - previous.offset_bytes;
                continue;
            }
        }
        merged.push(span);
    }
    *spans = merged;
}

fn deserialize_free_spans<'de, D>(deserializer: D) -> std::result::Result<Vec<FreeSpan>, D::Error>
where
    D: Deserializer<'de>,
{
    struct FreeSpanVisitor;

    impl<'de> Visitor<'de> for FreeSpanVisitor {
        type Value = Vec<FreeSpan>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a free-span array or an empty object")
        }

        fn visit_seq<A>(self, mut sequence: A) -> std::result::Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            let mut spans = Vec::new();
            while let Some(span) = sequence.next_element()? {
                spans.push(span);
            }
            sort_and_merge_spans(&mut spans);
            Ok(spans)
        }

        fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            // Only accept empty objects (e.g. `{}` from Redis);
            // non-empty object payloads are invalid for free_spans.
            if map.next_key::<String>()?.is_some() {
                return Err(A::Error::custom(
                    "free_spans object payload is only valid when empty",
                ));
            }
            Ok(Vec::new())
        }
    }

    deserializer.deserialize_any(FreeSpanVisitor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_core::{ClientEpoch, SegmentName};

    fn announcement() -> SegmentAnnouncement {
        SegmentAnnouncement {
            owner: ClientRuntimeId::new("stable".to_string(), ClientEpoch(1)),
            segment_name: SegmentName::new("segment"),
            transport_endpoint: None,
            transport_segment_descriptor: None,
            capacity_bytes: 1024,
            used_bytes: 0,
            target_chunks: Vec::new(),
            state: SegmentLifecycleState::Active,
            alignment_bytes: 64,
            tags: vec!["dram".to_string()],
        }
    }

    #[test]
    fn deserialize_empty_object_free_spans_for_redis_compat() {
        let payload = r#"{
            "announcement": {
                "owner": {"stable_id":"stable","epoch":1},
                "segment_name": "segment",
                "capacity_bytes": 1024,
                "used_bytes": 0,
                "state": "Active",
                "alignment_bytes": 64,
                "tags": ["dram"]
            },
            "cursor_bytes": 0,
            "free_spans": {}
        }"#;
        let state: StoredSegmentState = serde_json::from_str(payload).expect("payload must parse");
        assert!(state.free_spans.is_empty());
    }

    #[test]
    fn serialize_round_trip_keeps_free_spans_sequence() {
        let state = StoredSegmentState::new(announcement());
        let payload = serde_json::to_string(&state).expect("state must serialize");
        assert!(payload.contains(r#""free_spans":[]"#));
    }

    #[test]
    fn reserve_reuses_free_spans_and_clears_tail_when_empty() {
        let mut state = StoredSegmentState::new(announcement());
        let owner = state.announcement.owner.clone();
        let segment = state.announcement.segment_name.clone();

        let first = state
            .reserve(&owner, &segment, 128)
            .expect("initial reservation should succeed");
        let second = state
            .reserve(&owner, &segment, 64)
            .expect("second reservation should succeed");
        state
            .release(&owner, &segment, first.offset_bytes, first.length_bytes)
            .expect("released span should become reusable");

        let reused = state
            .reserve(&owner, &segment, 32)
            .expect("allocator should reuse the freed head span");
        assert_eq!(reused.offset_bytes, first.offset_bytes);
        assert_eq!(
            state.free_spans,
            vec![FreeSpan {
                offset_bytes: 64,
                length_bytes: 64,
            }]
        );

        state
            .release(&owner, &segment, second.offset_bytes, second.length_bytes)
            .expect("tail release should succeed");
        state
            .release(&owner, &segment, reused.offset_bytes, reused.length_bytes)
            .expect("final release should collapse allocator state");
        assert_eq!(state.cursor_bytes, 0);
        assert_eq!(state.announcement.used_bytes, 0);
        assert!(state.free_spans.is_empty());
    }

    #[test]
    fn reserve_release_and_deserialize_validate_edge_cases() {
        let mut state = StoredSegmentState::new(announcement());
        let owner = state.announcement.owner.clone();
        let segment = state.announcement.segment_name.clone();

        assert!(matches!(
            state.reserve(&owner, &segment, 0),
            Err(StoreError::Allocator(_))
        ));
        state.announcement.state = SegmentLifecycleState::Draining;
        assert!(matches!(
            state.reserve(&owner, &segment, 64),
            Err(StoreError::InvalidState(_))
        ));
        state.announcement.state = SegmentLifecycleState::Active;
        assert!(matches!(
            state.reserve(&owner, &segment, 2048),
            Err(StoreError::Allocator(_))
        ));
        assert!(matches!(
            state.release(&owner, &segment, 960, 128),
            Err(StoreError::Allocator(_))
        ));

        let payload = r#"{
            "announcement": {
                "owner": {"stable_id":"stable","epoch":1},
                "segment_name": "segment",
                "capacity_bytes": 1024,
                "used_bytes": 64,
                "state": "Active",
                "alignment_bytes": 64,
                "tags": ["dram"]
            },
            "cursor_bytes": 128,
            "free_spans": [{"offset_bytes":64,"length_bytes":64}]
        }"#;
        let parsed: StoredSegmentState =
            serde_json::from_str(payload).expect("free-span arrays must deserialize");
        assert_eq!(
            parsed.free_spans,
            vec![FreeSpan {
                offset_bytes: 64,
                length_bytes: 64,
            }]
        );

        let invalid_payload = r#"{
            "announcement": {
                "owner": {"stable_id":"stable","epoch":1},
                "segment_name": "segment",
                "capacity_bytes": 1024,
                "used_bytes": 0,
                "state": "Active",
                "alignment_bytes": 64,
                "tags": ["dram"]
            },
            "cursor_bytes": 0,
            "free_spans": {"unexpected": true}
        }"#;
        let error = serde_json::from_str::<StoredSegmentState>(invalid_payload)
            .expect_err("non-empty object payload should be rejected");
        assert!(error
            .to_string()
            .contains("free_spans object payload is only valid when empty"));
    }

    #[test]
    fn merge_announcement_keeps_monotonic_usage_and_alignment_floor() {
        let mut state = StoredSegmentState::new(announcement());
        let mut next = announcement();
        next.owner = ClientRuntimeId::new("next".to_string(), ClientEpoch(2));
        next.segment_name = SegmentName::new("next-segment");
        next.capacity_bytes = 2048;
        next.used_bytes = 96;
        next.state = SegmentLifecycleState::Draining;
        next.alignment_bytes = 0;
        next.tags = vec!["nvme".to_string()];

        state.merge_announcement(&next);
        assert_eq!(state.announcement.owner, next.owner);
        assert_eq!(state.announcement.segment_name, next.segment_name);
        assert_eq!(state.announcement.capacity_bytes, 2048);
        assert_eq!(state.announcement.state, SegmentLifecycleState::Draining);
        assert_eq!(state.announcement.tags, vec!["nvme".to_string()]);
        assert_eq!(state.announcement.alignment_bytes, 1);
        assert_eq!(state.announcement.used_bytes, 96);
        assert_eq!(state.cursor_bytes, 96);
    }

    // -----------------------------------------------------------------------
    // Adversarial: allocator boundaries (capacity / alignment / overflow)
    // -----------------------------------------------------------------------

    fn announcement_with(capacity: u64, alignment: u64) -> SegmentAnnouncement {
        SegmentAnnouncement {
            owner: ClientRuntimeId::new("node", ClientEpoch(1)),
            segment_name: SegmentName::new("seg"),
            transport_endpoint: None,
            transport_segment_descriptor: None,
            capacity_bytes: capacity,
            used_bytes: 0,
            target_chunks: Vec::new(),
            state: SegmentLifecycleState::Active,
            alignment_bytes: alignment,
            tags: vec![],
        }
    }

    #[test]
    fn reserve_fills_segment_to_exact_capacity_then_next_reserve_fails() {
        let mut state = StoredSegmentState::new(announcement_with(256, 1));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();
        let r = state.reserve(&owner, &seg, 256).expect("exact capacity");
        assert_eq!(r.offset_bytes, 0);
        assert_eq!(state.cursor_bytes, 256);
        assert!(matches!(
            state.reserve(&owner, &seg, 1),
            Err(StoreError::Allocator(_))
        ));
    }

    #[test]
    fn reserve_with_alignment_one_does_not_pad() {
        let mut state = StoredSegmentState::new(announcement_with(100, 1));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();
        let r = state.reserve(&owner, &seg, 7).unwrap();
        assert_eq!(r.offset_bytes, 0);
        assert_eq!(state.cursor_bytes, 7);
    }

    #[test]
    fn reserve_with_alignment_zero_treated_as_one() {
        let mut state = StoredSegmentState::new(announcement_with(100, 0));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();
        let r = state.reserve(&owner, &seg, 5).unwrap();
        assert_eq!(r.offset_bytes, 0);
        assert_eq!(r.length_bytes, 5);
    }

    #[test]
    fn reserve_with_non_power_of_two_alignment_is_accepted() {
        let mut state = StoredSegmentState::new(announcement_with(1024, 3));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();
        let r = state.reserve(&owner, &seg, 1).unwrap();
        assert_eq!(r.offset_bytes, 0);
        assert_eq!(state.cursor_bytes, 1);
    }

    #[test]
    fn interleaved_reserve_release_coalesces_adjacent_free_spans() {
        let mut state = StoredSegmentState::new(announcement_with(1024, 64));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();
        let r0 = state.reserve(&owner, &seg, 64).unwrap();
        let r1 = state.reserve(&owner, &seg, 64).unwrap();
        let r2 = state.reserve(&owner, &seg, 64).unwrap();
        state
            .release(&owner, &seg, r1.offset_bytes, r1.length_bytes)
            .unwrap();
        state
            .release(&owner, &seg, r0.offset_bytes, r0.length_bytes)
            .unwrap();
        assert_eq!(
            state.free_spans.len(),
            1,
            "adjacent spans must coalesce into one"
        );
        assert_eq!(state.free_spans[0].offset_bytes, 0);
        assert_eq!(state.free_spans[0].length_bytes, 128);
        state
            .release(&owner, &seg, r2.offset_bytes, r2.length_bytes)
            .unwrap();
        assert_eq!(state.cursor_bytes, 0);
        assert!(state.free_spans.is_empty());
    }

    #[test]
    fn release_beyond_capacity_is_rejected() {
        let mut state = StoredSegmentState::new(announcement_with(256, 1));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();
        assert!(matches!(
            state.release(&owner, &seg, 200, 100),
            Err(StoreError::Allocator(_))
        ));
    }

    #[test]
    fn release_at_u64_max_offset_rejects_without_overflow() {
        let mut state = StoredSegmentState::new(announcement_with(u64::MAX, 1));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();
        assert!(matches!(
            state.release(&owner, &seg, u64::MAX, 1),
            Err(StoreError::Allocator(_))
        ));
    }

    #[test]
    fn reserve_on_retired_segment_is_rejected() {
        let mut ann = announcement_with(1024, 1);
        ann.state = SegmentLifecycleState::Retired;
        let mut state = StoredSegmentState::new(ann);
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();
        assert!(matches!(
            state.reserve(&owner, &seg, 1),
            Err(StoreError::InvalidState(_))
        ));
    }

    #[test]
    fn many_small_reserves_exhaust_capacity_exactly() {
        let mut state = StoredSegmentState::new(announcement_with(64, 1));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();
        for _ in 0..64 {
            state.reserve(&owner, &seg, 1).expect("byte reserve");
        }
        assert!(matches!(
            state.reserve(&owner, &seg, 1),
            Err(StoreError::Allocator(_))
        ));
    }

    #[test]
    fn merge_announcement_with_lower_used_bytes_keeps_higher_watermark() {
        let mut state = StoredSegmentState::new(announcement_with(1024, 64));
        state.announcement.used_bytes = 512;
        state.cursor_bytes = 512;
        let mut lower = announcement_with(1024, 64);
        lower.used_bytes = 100;
        state.merge_announcement(&lower);
        assert_eq!(
            state.announcement.used_bytes, 512,
            "merge must not roll back the higher used_bytes watermark"
        );
    }

    #[test]
    fn free_span_reuse_picks_first_fit() {
        let mut state = StoredSegmentState::new(announcement_with(1024, 1));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();
        let r0 = state.reserve(&owner, &seg, 100).unwrap();
        let _r1 = state.reserve(&owner, &seg, 200).unwrap();
        let r2 = state.reserve(&owner, &seg, 50).unwrap();
        state
            .release(&owner, &seg, r0.offset_bytes, r0.length_bytes)
            .unwrap();
        state
            .release(&owner, &seg, r2.offset_bytes, r2.length_bytes)
            .unwrap();
        let reused = state.reserve(&owner, &seg, 40).unwrap();
        assert_eq!(
            reused.offset_bytes, r0.offset_bytes,
            "first-fit should reuse the earliest free span"
        );
    }

    #[test]
    fn duplicate_head_release_is_idempotent_and_preserves_live_allocations() {
        let mut state = StoredSegmentState::new(announcement_with(1024, 64));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();

        let a = state.reserve(&owner, &seg, 64).unwrap();
        let b = state.reserve(&owner, &seg, 64).unwrap();
        assert_eq!(a.offset_bytes, 0);
        assert_eq!(b.offset_bytes, 64);

        // First release of A frees [0, 64); B at [64, 128) remains live.
        state
            .release(&owner, &seg, a.offset_bytes, a.length_bytes)
            .unwrap();
        assert_eq!(state.announcement.used_bytes, 64);
        assert_eq!(state.cursor_bytes, 128);
        assert_eq!(
            state.free_spans,
            vec![FreeSpan {
                offset_bytes: 0,
                length_bytes: 64,
            }]
        );

        // Replayed release of A must be a no-op and must not reset cursor_bytes
        // or cause subsequent reservations to collide with live allocation B.
        state
            .release(&owner, &seg, a.offset_bytes, a.length_bytes)
            .unwrap();
        assert_eq!(state.announcement.used_bytes, 64);
        assert_eq!(state.cursor_bytes, 128);
        assert_eq!(
            state.free_spans,
            vec![FreeSpan {
                offset_bytes: 0,
                length_bytes: 64,
            }]
        );

        let c = state.reserve(&owner, &seg, 64).unwrap();
        let d = state.reserve(&owner, &seg, 64).unwrap();
        assert_eq!(c.offset_bytes, 0);
        assert_eq!(
            d.offset_bytes, 128,
            "must not double-allocate live span B at 64"
        );
        assert_eq!(state.announcement.used_bytes, 192);
        assert_eq!(state.cursor_bytes, 192);
    }

    #[test]
    fn duplicate_tail_release_is_idempotent_and_preserves_live_allocations() {
        let mut state = StoredSegmentState::new(announcement_with(1024, 64));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();

        let a = state.reserve(&owner, &seg, 64).unwrap();
        let b = state.reserve(&owner, &seg, 64).unwrap();

        // First release of tail B trims cursor back to 64.
        state
            .release(&owner, &seg, b.offset_bytes, b.length_bytes)
            .unwrap();
        assert_eq!(state.cursor_bytes, 64);
        assert_eq!(state.announcement.used_bytes, 64);
        assert!(state.free_spans.is_empty());

        // Replaying the tail release must not insert a free span past cursor_bytes
        // or decrement used_bytes to 0 and wipe live allocation A.
        state
            .release(&owner, &seg, b.offset_bytes, b.length_bytes)
            .unwrap();
        assert_eq!(state.cursor_bytes, 64);
        assert_eq!(state.announcement.used_bytes, 64);
        assert!(state.free_spans.is_empty());

        let next = state.reserve(&owner, &seg, 64).unwrap();
        assert_eq!(
            next.offset_bytes, 64,
            "must not collide with live span A at 0"
        );
        assert_ne!(next.offset_bytes, a.offset_bytes);
        assert_eq!(state.announcement.used_bytes, 128);
    }

    #[test]
    fn overlapping_and_out_of_frontier_release_accounts_exact_newly_freed_bytes() {
        let mut state = StoredSegmentState::new(announcement_with(1024, 64));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();

        let _r0 = state.reserve(&owner, &seg, 64).unwrap(); // [0, 64)
        let _r1 = state.reserve(&owner, &seg, 64).unwrap(); // [64, 128)
        let _r2 = state.reserve(&owner, &seg, 64).unwrap(); // [128, 192)
        let _r3 = state.reserve(&owner, &seg, 64).unwrap(); // [192, 256)

        // Free [0, 64) and [128, 192), leaving [64, 128) and [192, 256) live.
        state.release(&owner, &seg, 0, 64).unwrap();
        state.release(&owner, &seg, 128, 64).unwrap();
        assert_eq!(state.announcement.used_bytes, 128);

        // Release [0, 192): overlaps two already-free 64B spans and frees only [64, 128).
        state.release(&owner, &seg, 0, 192).unwrap();
        assert_eq!(state.announcement.used_bytes, 64);
        assert_eq!(state.cursor_bytes, 256);
        assert_eq!(
            state.free_spans,
            vec![FreeSpan {
                offset_bytes: 0,
                length_bytes: 192,
            }]
        );

        // Release [512, 576) past cursor_bytes must be a no-op.
        state.release(&owner, &seg, 512, 64).unwrap();
        assert_eq!(state.announcement.used_bytes, 64);
        assert_eq!(state.cursor_bytes, 256);
        assert_eq!(state.free_spans.len(), 1);

        // Release [192, 320): clamps at cursor_bytes=256, frees [192, 256), and collapses.
        state.release(&owner, &seg, 192, 128).unwrap();
        assert_eq!(state.announcement.used_bytes, 0);
        assert_eq!(state.cursor_bytes, 0);
        assert!(state.free_spans.is_empty());
    }

    #[test]
    fn zero_length_release_is_noop_and_does_not_pollute_free_spans() {
        let mut state = StoredSegmentState::new(announcement_with(1024, 64));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();

        let _r0 = state.reserve(&owner, &seg, 64).unwrap();
        state.release(&owner, &seg, 0, 0).unwrap();
        assert!(state.free_spans.is_empty());
        assert_eq!(state.announcement.used_bytes, 64);
        assert_eq!(state.cursor_bytes, 64);
    }

    #[test]
    fn alignment_overflow_in_reserve_and_release_returns_error() {
        let mut state = StoredSegmentState::new(announcement_with(u64::MAX, 64));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();

        assert!(matches!(
            state.reserve(&owner, &seg, u64::MAX),
            Err(StoreError::Allocator(_))
        ));
        assert!(matches!(
            state.release(&owner, &seg, 0, u64::MAX),
            Err(StoreError::Allocator(_))
        ));
    }

    #[test]
    fn randomized_reserve_release_with_replays_preserves_non_overlapping_live_spans() {
        let mut state = StoredSegmentState::new(announcement_with(4096, 64));
        let owner = state.announcement.owner.clone();
        let seg = state.announcement.segment_name.clone();

        let mut live: Vec<(u64, u64)> = Vec::new();
        let mut released_history: Vec<(u64, u64)> = Vec::new();
        let mut seed: u64 = 0x5eed_cafe_1234_5678;
        let next_rand = |s: &mut u64| -> u64 {
            *s = s.wrapping_mul(6364136223846793005).wrapping_add(1);
            *s >> 32
        };

        for _ in 0..400 {
            let op = next_rand(&mut seed) % 10;
            if op < 5 {
                let len = ((next_rand(&mut seed) % 4) + 1) * 64;
                if let Ok(res) = state.reserve(&owner, &seg, len) {
                    let start = res.offset_bytes;
                    let end = start + len;
                    for &(ls, le) in &live {
                        assert!(
                            end <= ls || start >= le,
                            "overlapping live allocation: [{start}, {end}) vs [{ls}, {le})"
                        );
                    }
                    live.push((start, end));
                }
            } else if op < 8 && !live.is_empty() {
                let idx = (next_rand(&mut seed) as usize) % live.len();
                let (s, e) = live.swap_remove(idx);
                state.release(&owner, &seg, s, e - s).unwrap();
                released_history.push((s, e));
            } else if !released_history.is_empty() {
                // Replay a previously released span only if it does not overlap any live span.
                let idx = (next_rand(&mut seed) as usize) % released_history.len();
                let (s, e) = released_history[idx];
                let overlaps_live = live.iter().any(|&(ls, le)| !(e <= ls || s >= le));
                if !overlaps_live {
                    state.release(&owner, &seg, s, e - s).unwrap();
                }
            }

            let expected_used: u64 = live.iter().map(|&(s, e)| e - s).sum();
            assert_eq!(state.announcement.used_bytes, expected_used);
            let free_sum: u64 = state.free_spans.iter().map(|s| s.length_bytes).sum();
            assert_eq!(state.cursor_bytes, expected_used + free_sum);
            for pair in state.free_spans.windows(2) {
                assert!(pair[0].offset_bytes + pair[0].length_bytes < pair[1].offset_bytes);
            }
        }
    }
}
