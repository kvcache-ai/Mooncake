# Classic TCP synchronous batch windows

Large, fragmented batches can exhaust TCP queue admission capacity when several
callers submit to the same peer. Submission windows share descriptor and byte
credits across callers and admit a bounded part of each logical batch at a time.
The TCP wire format and GPU staging implementation are unchanged.

The Python synchronous batch APIs use windows when initialized with protocol
`tcp`, or when `MC_FORCE_TCP` selects Classic TCP. Each Classic TCP transport
shares descriptor and byte credits across synchronous callers targeting the
same segment. TENT and asynchronous batch APIs retain their existing paths.

| Variable | Default | Meaning |
| --- | ---: | --- |
| `MC_TCP_WINDOWED_SUBMIT` | `1` | Set `0` to use the previous Python submission path. |
| `MC_TCP_SUBMIT_MAX_DESCRIPTORS` | `1024` | Maximum outstanding descriptors per peer across windowed callers. |
| `MC_TCP_SUBMIT_MAX_BYTES` | `67108864` | Maximum outstanding bytes per peer across windowed callers. |
| `MC_TCP_SUBMIT_WINDOW_DESCRIPTORS` | `256` | Maximum descriptors submitted in one window. |
| `MC_TCP_SUBMIT_WINDOW_BYTES` | `4194304` | Maximum bytes submitted in one window. |

The descriptor credit limit is also capped by
`MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER`. A nonzero
`MC_TCP_MAX_QUEUED_BYTES_PER_PEER` additionally caps the byte credit limit.
Window sizes cannot exceed their respective credit limits. A descriptor larger
than the byte window is split into adjacent source and destination ranges.

Credits cover queued and active transfers and are returned only after every
task in the window has stopped accessing local payload memory. A caller joins
the admission FIFO for each window, allowing other logical requests to advance
between windows of a large request. Admission waits run on the calling thread,
never on a TCP I/O thread.

Native C++ callers can use `TcpTransport::transferBatchSync` with the owning
Classic `TransferEngine`, requests for one TCP peer, and an absolute
`std::chrono::steady_clock` deadline. Ordinary `submitTransfer` and Store C++
callers do not automatically use this synchronous wrapper.

The Python logical batch retains one deadline across windows and retries. A
deadline stops new submissions. Already accepted work must drain before a
synchronous call returns, so error handling can exceed the deadline. A failed
task does not make its still-running siblings safe to release. The final peer
notification is sent once, after all windows succeed.

Existing queue admission, connection and progress timeouts still apply. Windows
do not increase the capacity or timeout of raw submissions that bypass them.

## Validation

`tcp_write_visibility_test` covers concurrent callers under small queue and byte
budgets, oversized descriptor splitting, admission expiry, drainage after a
deadline, and failure published between polling and the drainage check.
`python/tests/unit/test_tcp_batch_windows.py` checks concurrent writes, readback,
and a single logical-batch notification after every window succeeds.

These tests do not establish GPU producer readiness or remote memory ownership
after a connection failure. Applications retain their existing rules for those
lifetimes.
