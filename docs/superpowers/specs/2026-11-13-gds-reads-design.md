# GDS reads with ordinary Store writes

Status: implementation authorized in conversation; functional validation first.
Base: Mooncake PR #2731, commit 3344715b99ee379dfa28a346a1d8753e02373d32.

## Scope

Keep GPU PUT on the existing GPU-to-Store-memory path and ordinary background
SSD offload. Enable a same-host GPU requester in a separate process to read
the owner's SSD file through cuFile, using the existing GET-into-buffers API.
The vLLM scheduler and completion contract stay intact. Benchmarks are deferred.

## Decisions

- Separate read and write enablement. GPU writes default off, including when
  the legacy GDS enable flag enables reads. The ordinary writer retains CRC
  behavior and its record format must round-trip through the GDS reader.
- The Store owner remains the only disk allocator and key index owner. A new
  batch read acquisition RPC resolves keys and retains allocation and file
  references. It returns offsets, sizes, record keys, file identity and a
  read identifier tied to this owner instance and backend generation.
- The requester uses an explicitly configured shared file, verifies its
  device/inode against the owner response, and opens it without creation or
  truncation. It never accepts an arbitrary RPC-supplied path. Different or
  inaccessible files, unsupported owners, and unavailable GDS fall back to
  the existing Store RAM transfer path.
- Completion is two-stage: finish all local cuFile reads, then ask the owner
  to validate and release the read. Only a valid owner acknowledgement permits
  GET success. A changed owner/backend generation invalidates the read and
  causes fallback or a load error. Thus restart or destructive reset cannot
  make stale data appear successful. Ordinary overwrite/eviction cannot reuse
  retained extents while a read remains outstanding.
- Read acquisitions are bounded. A missing completion does not expire into
  unsafe extent reuse: unresolved reads remain pinned until explicit release
  or owner teardown. Document the resulting bounded capacity loss after a
  requester crash; acquire refusal uses the existing fallback. Do not claim
  automatic crash reclamation until it is independently implemented safely.
- Coalesce adjacent file and GPU ranges, use bounded execution, and drain I/O
  before fallback, unregister, or teardown. Integrate registration invalidation
  with buffer unregister rather than assuming addresses never change.
- Distinguish successful cuFile operations from verified direct hardware I/O.
  Counters report read successes/bytes and fallback counts; logs give reasons; hardware direct
  versus compatibility evidence is collected separately in functional runs.

## Functional acceptance

Normal CPU writes followed by GPU readback must match byte-for-byte. Exercise
read/write enable combinations, separate owner/requester processes, retained
extents under overwrite and eviction, stale generations, wrong file identity,
missing GDS and failed I/O fallback, and buffer unregister/teardown. Verify
that GPU KV writes are not submitted with writes disabled. Keep raw test logs
and record whether hardware used direct or compatibility I/O. Do not report
serving speedups from these correctness tests.
