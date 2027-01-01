# FastUbTransport

FastUbTransport is a standalone Host URMA library ported from Yuanrong
Datasystem. It has its own CMake target and Protobuf messages.

[Architecture and integration guide (Chinese, HTML)](FastUbTransport.html)

## Build and link

Enable `USE_FAST_UB_TRANSPORT` with `WITH_TE`. The target requires a real
UMDK SDK with `liburma` and `liburma_ubagg`, a matching Protobuf compiler
and C++ runtime (3.15 or later), oneTBB, and glog. Set
`URMA_SYSTEM_INCLUDE_DIR` to the directory containing `urma_api.h`
and `URMA_LIBRARY` to the SDK's `liburma.so` when outside system paths.
For split SDK layouts, provide `FAST_UB_BOND_INCLUDE` and `FAST_UB_UBAGG`
for the matching Bonding headers and library.

```bash
cmake -S . -B build-fast-ub -DWITH_TE=ON -DUSE_FAST_UB_TRANSPORT=ON \
  -DWITH_STORE=OFF -DWITH_STORE_RUST=OFF -DBUILD_UNIT_TESTS=OFF
cmake --build build-fast-ub --target fast_ub_transport
```

Link an in-tree CMake consumer with
`target_link_libraries(my_app PRIVATE fast_ub_transport)` and include
`transport/fast_ub_transport/fast_ub_transport.h`.

## Call sequence

1. Both peers call `InitializeFastUbTransport` with their advertised host and
   port. The default SDK device name is `bonding_dev_0`, with EID index 0.
   The module owns the process-wide URMA runtime. Use one URMA runtime owner
   per process.
2. Register the Host regions to advertise using `RegisterFastUbTransportMemory`.
   Hold their virtual mappings for the lifetime of the runtime.
3. The initiator calls `ConstructHandshakePb`. The responder parses the
   request and calls `ExchangeJfr`. The initiator parses the response and
   calls `FinalizeOutboundConnection`. Supply the channel for transferring
   both PB messages and check all statuses. Exchange a fresh handshake to
   advertise newly registered regions. Exchange descriptors only with
   peers authorized to access the corresponding memory.
4. Use `UrmaRead`, `UrmaWritePayload` or `UrmaGatherWrite`. Specify the
   local registered base and size plus the actual payload address and
   length. Remote offsets are relative to the remote registered base.
   Provide a callback that reports remaining milliseconds from one
   steady-clock deadline.
5. Wait once on the event keys from a successful asynchronous submission.
   A blocking write waits internally. On error, the provider may still
   have in-flight work. Preserve the participating buffers until confirmed
   completion or confirmed DMA drain.
6. Stop submitting to a peer before releasing its connection. If using
   explicit send lanes, seal each acquired lane when its final submission
   returns and wait on its successful asynchronous submissions.
