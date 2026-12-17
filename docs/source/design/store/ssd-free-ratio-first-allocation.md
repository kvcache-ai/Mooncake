# SSD Free-Ratio-First Allocation Design

## Overview

Mooncake Store distributes KV cache objects across memory segments on different nodes. DDR-only strategies such as `random` or `free_ratio_first` ignore SSD state and can overload SSD-enabled segments while leaving others underutilized.

`SsdFreeRatioFirstPlacementPolicy` ranks candidate segments by their SSD free ratio and preferentially allocates to segments with the most available SSD headroom. It plugs into the ranked allocation framework and reads per-client SSD capacity and usage from `LocalSsdManager`.

---

## Architecture

```
                         Allocation Request
                                │
                                ▼
                    ┌───────────────────────┐
                    │  Allocate preferred   │
                    │  segments first       │
                    └───────────┬───────────┘
                                │
                                ▼
                    ┌───────────────────────┐
                    │  Sample candidate     │
                    │  segments (up to      │
                    │  6 * remaining)       │
                    └───────────┬───────────┘
                                │
                                ▼
                    ┌───────────────────────┐
                    │  Compute SSD free     │
                    │  ratio per candidate  │
                    └───────────┬───────────┘
                                │
                                ▼
                    ┌───────────────────────┐
                    │  Sort by SSD free     │
                    │  ratio descending     │
                    └───────────┬───────────┘
                                │
                                ▼
                    ┌───────────────────────┐
                    │  Allocate from top    │
                    │  candidates           │
                    └───────────┬───────────┘
                                │
                     ┌──────────┴──────────┐
                     │ Remaining replicas? │
                     └──────┬──────┬───────┘
                            │      │
                       Yes ◄┘      └► No → Done
                            │
                            ▼
                    ┌───────────────────────┐
                    │  Fallback: inline     │
                    │  random-start scan    │
                    │  across segments      │
                    └───────────────────────┘
```

When the effective strategy is `SSD_FREE_RATIO_FIRST`, `StoragePool` constructs a `SsdFreeRatioFirstPlacementPolicy` with a read-only `LocalSSDMetricsView`. The replica allocator uses the same sampling and fallback logic as `FreeRatioFirstPlacementPolicy`. Other strategies skip the SSD lookup.

---

## Core Algorithm

### Preferred segments

Preferred segments requested by the caller are allocated first and bypass SSD free-ratio ranking when they have sufficient capacity.

### Candidate sampling

After preferred placement, `AllocateRankedEntries` samples up to `min(6 * remaining, active_entries.size())` candidates, where `remaining` is the number of replicas still needed. Only serving entries that match the requested fabric domain count toward the sampling budget.

### SSD free ratio

For each sampled segment, the strategy resolves the owner's client ID, queries `LocalSsdManager::GetUsage(client_id)`, and computes the following ratio.

```
ssd_free_ratio = (ssd_total_capacity - ssd_used_bytes) / ssd_total_capacity
```

`ssd_used_bytes` is clamped to `[0, ssd_total_capacity]` before division to guard against transient accounting drift. Segments with no `LocalSsdManager` entry or non-positive capacity are scored as `1.0` (fully free).

### Sorting

Candidates are sorted by SSD free ratio in descending order so segments with more available SSD space are tried first.

### Fallback scan

If replicas are still missing after ranking, `AllocateFallbackEntries` scans from a random starting point and tries up to `kMaxRetryLimit = 100` serving segments. Missing-metric segments already score `1.0` during ranking and do not trigger fallback on their own.

---

## SSD Usage Tracking

### `LocalSsdManager` accounting

Each mount has a capacity and a usage counter. `StoragePool::LocalSsdWrite::ReportCapacity` applies the difference from the previous report to the process-wide file capacity metric.

- A cold write reserves bytes before publishing a pending replica. Refreshing the same reservation leaves its charge unchanged.
- `NotifyOffloadSuccess` and restart scans charge a newly added local replica once. `AddReplicaForRetainedClient` checks admission and the current mount before publishing it.
- `StoragePool::ReleaseReplicas` refunds bytes against the replica's original mount. A late release cannot debit a replacement mount.
- Unmount and client offboarding use `StoragePool::ApplyTopology` to unregister the client and subtract its last reported capacity. On master shutdown, `StoragePool::ReleaseCapacityMetrics` subtracts capacity for the remaining mounts.

### Placement metrics

`LocalSSDMetricsView::GetFreeRatio` reads these fields from `LocalSsdManager::GetUsage(client_id)`. The allocator treats usage as an eventually consistent placement signal.

| Field | Type | Description |
|-------|------|-------------|
| `total_capacity_bytes` | `int64_t` | Reported SSD capacity for the client, in bytes |
| `used_bytes` | `int64_t` | Tracked SSD usage for the client, in bytes |

---

## Configuration Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `allocation_strategy` | string | `"random"` | Set to `"ssd_free_ratio_first"` to enable SSD-ratio-based allocation |

Passed as a master startup gflag. Setting `--enable_cxl=true` overrides `allocation_strategy` to `CXL`.

---

## Code Structure

| File | Role |
|------|------|
| `mooncake-store/include/types.h` | Defines `AllocationStrategyType::SSD_FREE_RATIO_FIRST` |
| `mooncake-store/src/storage/storage_pool.cpp` | Placement policy selection, replica release and mount capacity accounting |
| `mooncake-store/include/local_ssd/manager.h`<br>`mooncake-store/src/local_ssd/manager.cpp` | `LocalSsdManager` per-client capacity, `used_bytes`, and registration |
| `mooncake-store/include/placement/replica_allocator.h`<br>`mooncake-store/src/placement/replica_allocator.cpp` | `LocalSSDMetricsView` and `SsdFreeRatioFirstPlacementPolicy` |
| `mooncake-store/src/master_service.cpp` | `NotifyOffloadSuccess` / `AddReplicaForRetainedClient`, and erase/unmount/offboard cleanup |

---

## Usage Example

```bash
./mooncake_master --allocation_strategy=ssd_free_ratio_first
```

1. Preferred segments are allocated first when specified.
2. Up to `6 * remaining` candidate segments are sampled for the remaining replicas.
3. Candidates are ranked by SSD free ratio (descending) via `LocalSsdManager::GetUsage`.
4. Top candidates are allocated first, falling back to an inline random-start scan if replicas remain.
