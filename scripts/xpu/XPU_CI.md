# XPU CI

The hosted build creates a CPython 3.12 wheel and matching native tests on CPU
runners. The hardware job consumes that exact artifact on a fixed two-XPU
allocation. It does not build while holding GPUs or publish wheels. Nightly
can also enable the optional model smoke tests.

## Runner contract

Register dedicated, isolated, **non-root, ephemeral** runners with the `xpu`
label (`runs-on: xpu`). PR code executes inside the runtime container;
do not place credentials, other tenants, or persistent trusted workloads on
these runners. Destroy/reimage the runner after each job. Docker access is
host administration capability: container flags are not a substitute for this
runner isolation.

Each eight-GPU host runs four runners, each owning a fixed, non-overlapping
pair. GitHub runs one job at a time per runner; no additional allocation lock
or lock-directory configuration is needed. No other workload may use those
assigned devices.

Install Docker, `gh`, Python 3.12, and `timeout`. The only required GPU
configuration is the runner's existing **host-owned** environment variable:

```sh
ZE_AFFINITY_MASK=0,1
```

For example, the four masks can be `0,1`, `2,3`, `4,5`, and `6,7`, using the
host's Level Zero whole-device ordinals. All render nodes are passed into the
container to preserve device enumeration; the mask selects the assigned pair.
Preflight requires exactly two visible XPUs and successful GPU arithmetic on
each. It does not require a particular model or a matching pair; the assigned
devices must support the required runtime and suites.
**The mask is not a security boundary:** this setup trusts the fixed runner
allocation and test code not to use other devices. It is not suitable for
untrusted multi-tenant code. No privileged mode, host network/PID/IPC namespace,
Docker socket, publishing token, or `CAP_SYS_PTRACE` is passed to the container.

CI automatically downloads a commit-pinned Moby default seccomp profile,
verifies its SHA256, and writes a per-run profile allowing `pidfd_open`,
`pidfd_getfd`, `io_uring_setup`, `io_uring_enter`, and `io_uring_register`.
All other default rules remain unchanged. No `XPU_SECCOMP_PROFILE`,
`XPU_LOCK_DIRECTORY`, or `XPU_RENDER_DEVICES` setting is required or consumed.
The host needs HTTPS access to `raw.githubusercontent.com`; download or
checksum failure aborts the job, never falls back to `seccomp=unconfined`.
The generated profile is retained in the diagnostic artifact.
Host Yama `ptrace_scope` must be 0 or 1,
Level Zero IPC/P2P must work, and the run's output filesystem must support
`O_DIRECT` and io_uring. Missing permissions/capabilities fail core, not skip it.

The container keeps `--network none`: Store and EP peers communicate only
inside its private loopback network. CI sets both the Python Store's
`LOCAL_HOSTNAME` and TENT's distinct `MOONCAKE_LOCAL_HOSTNAME` to `127.0.0.1`.
TENT's automatic address discovery skips loopback, so the latter must be
explicit even when Store setup already supplies a local segment name.
EP's oneCCL KVS also excludes loopback during automatic discovery, so CI sets
`CCL_KVS_IFACE=lo`; the EP test's CPU process group uses
`GLOO_SOCKET_IFNAME=lo`. These are container-local interface selections, not
additional runner-service settings. XCCL and the native Level Zero IPC fast
path remain enabled; no network access or fallback-only coverage is introduced.

The hosted build and hardware CI use the same Intel PyTorch XPU image, tagged
`intel/pytorch:xpu-2.15.0-ubuntu24.04-20261105`. The XPU development Dockerfile
defaults to this tag. Optional Nightly model smoke tests use the separate image
tagged `vllm/vllm-openai-xpu:v0.34.0`. These examples show tags only; the CI
workflows use full `tag@sha256:<digest>` references, and the hardware runner
enforces digest pinning. The in-container preflight records the actual PyTorch
version in `devices.json` without comparing it to the runtime image tag.
Provision compatible Intel GPU drivers and matching SYCL/Level Zero runtimes;
dependency loading, wheel RECORD/native capabilities, and real GPU arithmetic
are checked before the suites. The hosted builder also downloads the wheel's
Python dependencies into the hashed native bundle. The offline container
installs only this wheel and those dependencies (`--no-index --find-links`)
into a fresh temporary import directory, retaining the pinned image's PyTorch.
Intel's native runtime is resolved from that image's Python prefix; no SYCL or
Level Zero runtime is added to the Mooncake wheel.

## Trigger and revision binding

All E2E entry points delegate to the shared reusable workflow
`.github/workflows/_e2e.yml`, which enforces upstream `main` workflow identity
(`kvcache-ai/Mooncake` and `refs/heads/main`) and binds every job to an
immutable 40-character `checkout_sha`:

- **Scheduled `main` runs (`e2e-ci.yml`)**: Runs the four default platforms
  (`cuda`, `rocm`, `ascend`, `xpu`) at 10:00, 14:00, and 19:00 UTC+8 when
  `main`'s current commit has no passing top-level `E2E Gate` check run, with
  `cancel-in-progress: false` and status updates on the `e2e-status` issue.
- **PR comment trigger (`e2e-comment.yml`)**: A repository writer (Write,
  Maintain, or Admin) posts a single-line comment `/e2e`, `/e2e all`,
  `/e2e help`, or a target list such as `/e2e xpu`, `/e2e xpu-model` (opt-in
  vLLM Store/PD model smoke), or `/e2e cuda xpu` on an open PR targeting `main`
  or `release/**`. The trusted default-branch controller verifies live
  permissions, pins the PR head SHA, and scopes cancellation per PR and target
  set so orthogonal platform runs do not cancel each other.
- **Manual dispatch (`e2e-ci.yml`)**: Dispatch **E2E CI** on upstream `main`
  with `targets` (default `all`, or a comma/space-separated subset of `cuda`,
  `cuda-classic`, `cuda-tent`, `store-rs`, `rocm`, `ascend`, `xpu`,
  `xpu-model`, `hygon`), optional `pr_number`, and optional 40-character
  `pr_sha`. Fork PR heads are supported through `pr_number` or their 40-character
  commit SHA.

The hosted builder receives that exact SHA. Hardware downloads its artifact
by ID in the same run and verifies the API identity, run/attempt, ZIP digest,
payload/native hashes, source/image provenance, and build/runtime inventories.
The host runs the trusted workflow-revision harness, not PR host scripts.
Exact-revision E2E builds do not run the local compiler-cache action or enable
sccache. Cache credentials are exported only for push/schedule builds without
an external checkout revision; a read-only sccache setting is not a credential
boundary for PR-controlled build code.

The shared `E2E Gate` validates every job against its selected target flags
(selected platforms must report `success`; unselected platforms must report
`skipped`, and selecting no targets fails closed). Cleanup failure fails the
hardware job. Results are reported through GitHub Actions job checks and, for
`/e2e` comment requests, summarized back on the PR.
The normal hosted build remains independent and required by the
existing PR CI gate. Nightly also exercises XPU core/Store verification by
default (`run_xpu_integration: true`).

## Required coverage and diagnostics

Core executes sequentially:

- All discovered `tent_xpu_platform_test` cases, including foreign/interior USM,
  dma-buf export, and same-/cross-device IPC and copies.
- All discovered `tent_xpu_transport_test` cases.
- All discovered non-RDMA `tent_xpu_engine_test` cases: local copies, TCP/HP-TCP
  staging (tests explicitly disable IPC for those paths), retry/routing, IPC
  lifetime/policies, parallel submission, and io_uring.
- All discovered `tent_xpu_ipc_process_test` cross-process IPC/fallback cases,
  including permission-denied peers and mapping cleanup after peer exit in both
  selection modes.
- XPU Store cases in `pybind_client_test` (requiring at least
  `RealClientTest.XpuDeviceBufferPutGetRoundTrips`) with an in-process master.
- 1 existing Python Store tensor/registered-buffer roundtrip with a packaged
  local master.
- Native EP on two ranks: eight fixed-seed rounds covering BF16/FP8,
  event/hook completion and dispatch weights, plus empty-rank, overlap,
  duplicate-expert, handle, cross-stream, and fallback-agreement checks.
  The existing script asserts native selection and must print its exact final
  completion record; missing rounds or zero-test execution fail.

Test inventories are discovered adaptively from the hashed build-time
`--gtest_list_tests` manifests (verified against runtime `--gtest_list_tests`
before execution), and every selected C++ case requires an exact GoogleTest
identity and completed XML result. Known inapplicable parameter combinations and
`XpuDirectRdmaTest` cases are excluded *before* execution, with reasons in
`selection.json`. No runtime skips are allowed; dma-buf export itself needs no
NIC.
GDS, multi-node, more than two EP ranks, and vLLM are not claimed as coverage.

Artifacts retain runner/container cleanup state, device/runtime identity,
selection, XML, logs, inventories, dependency diagnostics, artifact metadata,
source SHA, and elapsed suite time, including on failure. A failed/timed-out
command's final 40 log lines are also printed so nested test errors appear in
the Actions step; full logs remain in the artifact. Only the current container
is stopped/removed; its PID namespace owns all test descendants.
Cleanup failure fails the hardware job. Runner reimaging remains mandatory
after failure or cancellation.

CPU-only regression validation:

```sh
python3 -m unittest scripts.ci.tests.test_xpu_ci -v
```

XPU CI regressions share one test module and common workflow/module loaders;
they validate packaging and orchestration contracts, not actual GPU behavior.
XPU XML report validation lives in `scripts/e2e/python/verify_xpu_ci.py`.
Both the hosted XPU tests and hardware suites require GoogleTest's explicit
`run`/`completed` status and reject skipped cases. Hardware suites additionally
pass their expected case identities to the same validator. Shared CTest and
TENT CI retain their existing report and exit-code behavior.

Host GPU preflight, Docker launch, device mapping, traps and cleanup live in
`scripts/xpu/run_core.sh`, with `run` and `cleanup` subcommands. The `run`
subcommand also runs the pinned vLLM Store and PD model smoke tests when
`RUN_MODEL_TESTS=true`. Both containers reuse the local Docker image by pinned
digest and pull it only when missing. Only the optional application container
has bridge network access. The runner can set `XPU_MODEL_CACHE_DIR` to a writable
Hugging Face Hub cache directory; it defaults to `$HOME/.cache/huggingface/hub`.
The entire directory, including model snapshots and blobs, is mounted at the
container's `HF_HUB_CACHE` path. Missing model files are downloaded into that
cache. The vLLM cache remains separate under
`RUNNER_TOOL_CACHE/mooncake-xpu-model-cache/vllm` (using `$HOME/.cache` when
`RUNNER_TOOL_CACHE` is unset).
The core container remains network-isolated. The workflow invokes both from
`xpu-control`, checked out at `github.workflow_sha`, never from
`xpu-tested-source`. The `run` exit trap cleans its container; the separate
`always()` workflow step calls `cleanup` to recheck containers labeled for the
current run/attempt. No temporary cleanup script is generated. CPU-only
regressions exercise these entry points with mocked host commands.

`scripts/e2e/python/verify_xpu_ci.py` is the single verification entry point:
no arguments retain the hosted wheel smoke checks; `reports <XML...>` validates
host-side GoogleTest reports with strict status checks, `unpack` verifies the
downloaded artifact, `seccomp` prepares the pinned profile, and `run` installs
the wheel offline and launches the `suite`/`store` hardware checks. There are
no separate XPU runtime scripts under `scripts/ci/`.

Enable hardware only after provisioning and successfully running the exact
core workflow; record real queue/runtime measurements during rollout.
