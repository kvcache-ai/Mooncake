use super::*;
use crate::observability::MetricsSnapshot;

const OPERATION: &str = "batch_get_into_multi_buffers";

fn multi_buffer_metric(snapshot: &MetricsSnapshot, status: &str) -> (u64, u64) {
    snapshot
        .operations
        .iter()
        .find(|sample| sample.operation == OPERATION && sample.status == status)
        .map(|sample| (sample.calls_total, sample.bytes_out_total))
        .unwrap_or((0, 0))
}

fn multi_buffer_calls(snapshot: &MetricsSnapshot) -> u64 {
    snapshot
        .operations
        .iter()
        .filter(|sample| sample.operation == OPERATION)
        .map(|sample| sample.calls_total)
        .sum()
}

/// A successful direct multi-buffer read must be recorded exactly once, with
/// the returned byte count, at the facade entry point. Before the fix the
/// direct path finished no tracker and the operation was invisible unless the
/// read fell back to the payload path.
#[test]
fn direct_multi_buffer_read_records_exactly_one_metric() {
    let _guard = metrics_test_lock().lock();
    let metadata = Arc::new(InMemoryMetadataBackend::new());
    let transport = Arc::new(TestTransport::new("direct-multi-buffer-metrics-segment"));
    let client = StoreClientBuilder::new(metadata, "direct-multi-buffer-metrics")
        .state(ClientLifecycleState::Active)
        .transport(transport)
        .local_memory(storage_config())
        .build(test_future_expiry_ms())
        .expect("client build should succeed");

    let key = "direct-multi-buffer-metrics-key";
    client.put(key, b"abcdefgh").expect("put should succeed");

    // Registered buffers with exactly the object size: the direct path requires
    // both registration and an exact-size destination.
    let mut head = [0u8; 3];
    let mut tail = [0u8; 5];
    client
        .register_buffer(head.as_mut_ptr().cast(), head.len())
        .expect("head buffer registration should succeed");
    client
        .register_buffer(tail.as_mut_ptr().cast(), tail.len())
        .expect("tail buffer registration should succeed");

    // Sanity check: this setup must take the direct path. The direct helper
    // does not record metrics itself, so the probe cannot pollute the counters.
    let direct_available = {
        let mut buffers: [&mut [u8]; 2] = [&mut head[..], &mut tail[..]];
        client
            .batch_get_into_multi_buffers_direct(&mut [MultiBufferGetRequest::new(
                key,
                &mut buffers,
            )])
            .is_ok()
    };
    assert!(
        direct_available,
        "test setup must exercise the direct multi-buffer read path"
    );

    reset_metrics();
    let before = snapshot_metrics();

    let mut buffers: [&mut [u8]; 2] = [&mut head[..], &mut tail[..]];
    let sizes = client
        .batch_get_into_multi_buffers(&mut [MultiBufferGetRequest::new(key, &mut buffers)])
        .expect("direct multi-buffer read should succeed");
    let after = snapshot_metrics();

    assert_eq!(sizes, vec![8]);
    assert_eq!(&head, b"abc");
    assert_eq!(&tail, b"defgh");

    let (calls_before, bytes_before) = multi_buffer_metric(&before, "ok");
    let (calls_after, bytes_after) = multi_buffer_metric(&after, "ok");
    assert_eq!(
        calls_after - calls_before,
        1,
        "a direct multi-buffer read must record exactly one successful call"
    );
    assert_eq!(
        bytes_after - bytes_before,
        8,
        "recorded bytes_out must match the bytes scattered into the buffers"
    );
    // No extra record from a fallback attempt: one tracker, one sample.
    assert_eq!(
        multi_buffer_calls(&after) - multi_buffer_calls(&before),
        1,
        "the fallback must not add a second tracker for the same request"
    );
}
