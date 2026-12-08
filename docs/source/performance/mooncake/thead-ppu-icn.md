# T-Head PPU: verifying the ICN path with native TENT

On two T-Head ZW-M890P hosts, native TENT's `mnnvl` transport moved device
memory over ICN. This test used the existing transport with FABRIC handles;
ICN is the hardware link, not a new Mooncake protocol.

| Operation | Throughput (GB/s) | Counter evidence |
| --- | ---: | --- |
| Read from the peer | 44.36–44.49 | ICN Tx rose on the owner and Rx on the reader. |
| Write to the peer | 189.63–190.97 | The direction reversed: Tx rose on the writer and Rx on the owner. |

**Method.** On community revision `9e38c3e24d54`, the initiator read or wrote
a peer's 256 MiB device buffer at queue depth one. All eight PPUs were visible
on each host; the test used device 0. Each trial repeated the transfer 128
times. The ranges span the two owner assignments, using the median of three
trials per assignment. Full-buffer readback and writeback checks passed.
Across each 96 GiB measurement window, both hosts' RDMA port data counters
showed zero change. The ICN counters measure raw link traffic, not payload throughput.

**What this does not test.** The probe pinned MNNVL and disabled RDMA and
retries to identify the data path. These are not fallback or SGLang PD
results. To verify RDMA fallback separately, leave both transports enabled,
use a peer buffer registered for RDMA but not exported for MNNVL, and check
both payload integrity and RDMA counter deltas. See the
[native MNNVL routing rules](../../design/transfer-engine/transport/mnnvl_transport.md).
