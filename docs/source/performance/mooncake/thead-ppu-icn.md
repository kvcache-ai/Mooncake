# T-Head PPU: ICN throughput and RDMA fallback with native TENT

On two T-Head ZW-M890P hosts, native TENT's `mnnvl` transport moved device
memory over ICN using FABRIC handles. The throughput and ICN counter tests
used one PPU per host on community revision `9e38c3e24d54`. ICN is the
hardware link, not a new Mooncake protocol.

## Throughput under load

[tebench](tebench.md) measured reads and writes separately with 64 MiB requests.
Each row reports the median application throughput of three 5-second trials.

| Operation | Buffer | Threads | Batch size | Throughput | % of reported link-rate sum |
| --- | ---: | ---: | ---: | ---: | ---: |
| Read from the peer | 2 GiB | 32 | 1 | 385.60 GB/s | 96.40% |
| Write to the peer | 1 GiB | 4 | 2 | 384.43 GB/s | 96.11% |

On each PPU, `ppu-smi icn -i 0 -s` reported eight links at 50 GB/s each.
The percentages compare one-way application throughput with their **400 GB/s**
sum. That sum is a reference, not a guaranteed one-way payload rate.

## ICN path verification at queue depth one

A separate probe issued one transfer at a time to identify the data path using
hardware counters, not to measure peak throughput.

| Operation | Throughput (GB/s) | Counter evidence |
| --- | ---: | --- |
| Read from the peer | 44.36–44.49 | ICN Tx rose on the owner and Rx on the reader. |
| Write to the peer | 189.63–190.97 | The direction reversed: Tx rose on the writer and Rx on the owner. |

**Method.** The initiator read or wrote a peer's 256 MiB device buffer at
queue depth one. All eight PPUs were visible
on each host; the test used device 0. Each trial repeated the transfer 128
times. The ranges span the two owner assignments, using the median of three
trials per assignment. Full-buffer readback and writeback checks passed.
Across each 96 GiB measurement window, both hosts' RDMA port data counters
showed zero change. The ICN counters measure raw link traffic, not payload throughput.

The counter probe pinned MNNVL and disabled RDMA and retries. The figures
above do not measure RDMA fallback or SGLang PD throughput.

## RDMA fallback on the same device allocation

On the tested ZW-M890P pair, MNNVL reads and writes passed even before TENT
recognized `alixpu_peermem`: they used FABRIC handles, not RDMA. With
`WITH_NVIDIA_PEERMEM` unset, registering that same VMM device buffer for RDMA
alone returned `-100` before any RDMA transfer started. An independent verbs
probe confirmed that the driver could not export a DMA-BUF FD but that
`ibv_reg_mr` could register the original allocation with `alixpu_peermem`
loaded. The application did not need to allocate a second buffer. TENT uses
this additional provider when DMA-BUF is unavailable; loading it does not
override a working DMA-BUF path or change NVIDIA peer-memory preferences.

With module detection fixed, the native TENT test left `WITH_NVIDIA_PEERMEM`
unset, enabled both transports, and disabled retries. With no transport hint,
TENT selected MNNVL when the peer advertised both registrations. The peer then
unregistered the buffer without freeing it and registered the same address
for RDMA only. After reopening the peer segment, TENT selected RDMA on the
first attempt. Explicitly setting `WITH_NVIDIA_PEERMEM=0` reproduced the
RDMA registration failure on this pair.

Each host took a turn as initiator. For each route and role, the initiator
checked a 4 MiB read and the peer independently checked a 4 MiB write. All
16 MiB transferred over RDMA matched byte for byte. The guard bytes were
unchanged, and the NIC counters rose in the expected directions. This tests
route selection before submission, not recovery from a link failure during a
transfer. See the
[native MNNVL routing rules](../../design/transfer-engine/transport/mnnvl_transport.md).

## Does peer-memory detection change transfer performance?

On the same ZW-M890P pair, six alternating trials compared the selector-only
build (`00cb4ca`) with the build that also recognizes the PPU peer-memory
module (`e78fac0`). Median `tebench` throughput for 64 MiB requests (batch
size 1; 3 seconds after a 500 ms warm-up) was:

| Transport | Threads (read / write) | Read, before → after (GB/s) | Write, before → after (GB/s) |
| --- | ---: | ---: | ---: |
| MNNVL over ICN | 32 / 4 | 385.74 → 385.74 | 383.41 → 384.69 |
| RDMA | 4 / 4 | 42.02 → 42.17 | 42.05 → 42.20 |

The baseline RDMA run needed `WITH_NVIDIA_PEERMEM=1`; the fixed build used
its default. Registering a 16 MiB VMM buffer at the initiator took 180.33 µs
and 181.20 µs respectively (median). The table measures steady-state throughput,
not switching time: the paired RDMA write rates varied from 9.5% lower to
4.1% higher.

The native C API test separately verified read data at the initiator and
write data at the target, including guard bytes: all 60 checks passed. The
stock `tebench` 64 KiB RDMA write/readback check reported mismatches on both
builds. Synchronizing the benchmark's `cudaMemset` before the next transfer
made that check pass on both. No such synchronization was added to TENT or
used in the timed runs.
