use mooncake_store_core::SegmentAnnouncement;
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
}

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
            // Only accept empty objects (e.g. `{}` from legacy Redis payloads);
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
    use mooncake_store_core::{ClientEpoch, ClientRuntimeId, SegmentLifecycleState, SegmentName};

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
    fn deserialize_free_spans_validates_array_and_rejects_non_empty_object() {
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

    #[test]
    fn merge_announcement_with_lower_used_bytes_keeps_higher_watermark() {
        let mut state = StoredSegmentState::new(announcement());
        state.announcement.used_bytes = 512;
        state.cursor_bytes = 512;
        let mut lower = announcement();
        lower.used_bytes = 100;
        state.merge_announcement(&lower);
        assert_eq!(
            state.announcement.used_bytes, 512,
            "merge must not roll back the higher used_bytes watermark"
        );
    }
}
