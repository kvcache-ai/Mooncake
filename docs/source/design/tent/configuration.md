# TENT Configuration and Startup Reports

TENT resolves configuration once per engine at startup. Use the report to
check which input supplied a setting and whether initialization changed it.
The report stays fixed for the lifetime of the engine.

## Inspect an engine

Save the following configuration as `caller.json`. The application requests a
runtime queue, disables the progress worker and enables parallel batch submission
for requests with at least four descriptors.

```json
{
  "metadata_type": "p2p",
  "enable_runtime_queue": true,
  "enable_progress_worker": false,
  "batch_submit": {"threads": 2, "min_descriptors": 4},
  "metrics": {"enabled": false},
  "transports": {"rdma": {"enable": false}}
}
```

Set the log level for this deployment before starting the process. The examples
assume no other configuration overrides.

```bash
export MC_TENT_CONF='{"log_level":"warning"}'
```

### Python

Use the native TENT binding from a TENT-enabled build. The constructor accepts
a file path. To use only environment settings and defaults, call
`tent.TransferEngine()` without a path.

```python
import json
import tent

engine = tent.TransferEngine("caller.json")
if not engine.available():
    raise RuntimeError("TENT initialization failed")

report = engine.get_config_report()
if report["schema_version"] != 1:
    raise RuntimeError("Unsupported TENT report version")

settings = report["settings"]
print(json.dumps(settings["mooncake.tent.enable_progress_worker"], indent=2))
```

Each call returns an independent Python dictionary. Calling the getter on an
unavailable engine raises a subclass of `tent.TentException`.

### C++

The native [TENT C++ API](../../api-reference/cpp/tent.md) returns the same
report as a JSON string. Check the returned `Status` before reading the output.
An unavailable engine returns an error.

```cpp
#include <iostream>
#include <string>

#include "tent/transfer_engine.h"

int main() {
    mooncake::tent::TransferEngine engine("caller.json");
    std::string report;
    const auto status = engine.getConfigReportJson(report);
    if (!status.ok()) {
        std::cerr << status.ToString() << '\n';
        return 1;
    }
    std::cout << report << '\n';
}
```

### Read the report

This excerpt shows four entries from the example. The log level comes from
the deployment, the batch threshold survives the override, and the runtime
queue requires a progress worker.

```json
{
  "schema_version": 1,
  "settings": {
    "mooncake.engine.implementation": {
      "source": "derived", "resolved": "tent", "effective": "tent"
    },
    "mooncake.tent.log_level": {
      "source": "MC_TENT_CONF", "resolved": "warning", "effective": "warning",
      "history": [{"source": "native_default", "value": "info"}]
    },
    "mooncake.tent.batch_submit.min_descriptors": {
      "source": "caller_config", "resolved": 4, "effective": 4,
      "history": [{"source": "native_default", "value": 4096}]
    },
    "mooncake.tent.enable_progress_worker": {
      "source": "caller_config", "resolved": false, "effective": true,
      "reason": "runtime_queue_required",
      "history": [{"source": "native_default", "value": false}]
    }
  }
}
```

| Field | Meaning |
| --- | --- |
| `source` | Selected input, such as `caller_config`, `MC_TENT_CONF`, a specific environment variable, `native_default` or `derived`. An explicit value can equal the default. |
| `resolved` | The value after parsing, validation and fallback. |
| `effective` | The value confirmed at startup. For example, an RPC port of `0` resolves to `0` and the bound port appears here. A null value can indicate inactivity, a failed operation or missing evidence. Check the reason. |
| `reason` | Explains a change or a null effective value. For example, `auto_selected` describes automatic port selection and `transport_not_installed` indicates that a requested transport was unavailable. Check the startup logs for the cause. |
| `history` | Other inputs in observation order, with the native default first when included. Use `source` to identify the selected input. |

History retains equal values from different sources and can include the
original input when conversion changes its value or type. For example, with
no JSON port setting, `TENT_METRICS_HTTP_PORT=9100` selects the environment
variable and `TENT_METRICS_HTTP_PORT=bad` falls back to `native_default`.
Both resolve to `9100` and retain the original environment text in `history`.

The report covers engine identity, RPC, runtime and failover settings,
BatchSubmit, transport selection, RDMA filters, selected RDMA settings and
metrics. Other transports can use the same framework to report their settings.

The report excludes metadata server addresses and arbitrary JSON. An
explicitly configured but unused field can have `reason: inactive`.
Unconfigured inactive fields and unused transports can be absent. A missing
key alone does not tell you whether a feature is enabled.

## Inspect RDMA at startup

For an engine with RDMA enabled, inspect the transport switch and the
settings under `mooncake.tent.transports.rdma.` in the same snapshot.

```python
settings = engine.get_config_report()["settings"]
prefix = "mooncake.tent.transports.rdma."
for key, entry in settings.items():
    if key.startswith(prefix):
        print(key[len(prefix):], entry)
```

The table uses report suffixes. In either JSON document, use nested objects
under `transports.rdma` or a top-level path such as
`"transports/rdma/endpoint/max_qp_wr"`.

| Setting | What startup confirms |
| --- | --- |
| `num_lanes` | The common parallelism, six by default. Explicit `device.num_cq_list`, `endpoint.qp_mul_factor` and `workers.num_workers` appear separately. Positive values must agree. |
| `device.port`, `device.gid_index`, `device.max_cqe` | The port, selected GID indices and software limits for data completion queues (CQs). |
| `endpoint.max_qp_wr`, `endpoint.max_sge`, `endpoint.path_mtu` | Shared limits after device initialization. MTU is reported in bytes. |
| `endpoint.signal_interval` | The send interval after applying the work request depth limit. TENT reads `MC_TENT_RDMA_SIGNAL_INTERVAL`. |
| `endpoint.enable_notifications` | Whether the RDMA notification worker started. RPC fallback is independent. |
| `workers.block_size`, `enable_smart_scheduling` | The base slice size in bytes and the selector's scheduling mode. See [slice spraying](slice-spraying.md). |
| `endpoint.data_qp_count` | The number of data queue pairs (QPs) in the software layout. Valid `endpoint.qp_pools` entries supply the total when present. The layout excludes notification QPs. Hardware QPs are created on demand. |

For example, `MC_MAX_WR=256` and `MC_TENT_RDMA_SIGNAL_INTERVAL=256` on
a device supporting that depth produce the following entry for
`endpoint.signal_interval` when no other inputs set it.

```json
{
  "source": "MC_TENT_RDMA_SIGNAL_INTERVAL",
  "resolved": 256,
  "effective": 128,
  "reason": "qp_depth_limit",
  "history": [{"source": "native_default", "value": 1}]
}
```

`device.gid_index` and `device.max_cqe` always include a `devices` list on
successful installation, even for one NIC. Each entry gives the device name,
startup state (`DEVICE_ENABLED` or `DEVICE_PAUSED`), effective value and any
reason such as `auto_selected` or `device_limit`. The parent gives the common
value, or null with `heterogeneous_devices` when values differ. Missing
evidence is marked `unavailable`. Each CQ keeps the limit it was created with.
A later NIC can lower shared endpoint limits even if its initialization fails.

If RDMA is skipped or installation fails, explicitly supplied settings have
`effective: null` and `reason: inactive`. A setting that passed validation
keeps its resolved value. If validation failed or never ran, `resolved` is
null and `history` preserves all inputs. The derived QP count is absent.

## How TENT combines inputs

`MC_TENT_CONF` accepts a JSON file path or inline JSON. Objects merge
recursively, arrays and scalars replace the lower value, and explicit nulls
follow the field's validation rules. Omitting a field preserves the caller's
value. For example, the log-level override above leaves the caller's batch
threshold at four descriptors.

Use nested objects in both the caller configuration and `MC_TENT_CONF`.
For individual fields declared in `TentConfigKeys`, either document can also
use a top-level slash path. TENT resolves these aliases before merging.
Within one document, a non-null nested value wins even if it has the wrong
type. For example,
`{"metrics":{"enabled":"bad"},"metrics/enabled":false}` falls back to the
environment or default. Omit the nested value or set it to null to use the
flat key.

Undeclared paths keep their original spelling. For example, if a caller sets
`transports/rdma/endpoint/traffic_class` to 32 with `Config::set()`, a flat
`{"transports/rdma/endpoint/traffic_class":64}` in `MC_TENT_CONF` leaves the
nested value at 32. To override it, use
`{"transports":{"rdma":{"endpoint":{"traffic_class":64}}}}`.
[HP TCP](hp-tcp.md) reads the entire `transports/hp_tcp` object, so keep its
settings nested as well.

### Field-specific precedence

Each module decides which input takes precedence for its settings. The
configuration resolver records inputs in `history` in the order it observes
them and reports the value the module actually applied in `effective`.
Use `source` to identify the selected input. The order of `history` does
not indicate priority.

For `metadata_type`, a non-null caller value takes precedence over
`MC_TENT_CONF`. If the caller supplies a number such as `42`, TENT falls back
to the declared default `"p2p"` and retains the bad input in `history`.

### Shared components

Platform discovery and metrics use process-wide components. A later engine
may report `singleton_reused` when the component uses an earlier configuration.
A custom topology bypasses the RDMA filters. If C++ callers share a `Config`,
keep filter lists stable during construction. Changes between constructions
can affect later probes.

## Startup architecture

The configuration path has three stages. The declarations are shared across
engines. Each construction owns its inputs, decisions and report.

```mermaid
flowchart TD
    K["TentConfigKeys"] -->|Declared paths| P["ConfigResolver::prepare()"]
    C["Caller configuration"] --> P
    E["MC_TENT_CONF and environment"] --> P
    P --> M["Merged Config"]
    M --> B["TentConfigBundle"]
    K -->|Typed keys| D["Resolve settings and initialize components"]
    B -->|Bootstrap and runtime views| D
    M --> D
    D -->|Application results| R["ConfigResolver::record()"]
    R --> F["Freeze startup report"]
    F --> G["Python and C++ getters"]
```

1. **Prepare inputs.** `TentConfigKeys::all()` provides one read-only field
   inventory. A construction-local `ConfigResolver` normalizes both documents
   before merging them. It then revisits the same inventory to track inputs
   for reportable fields. The second pass accounts for sibling paths that
   turn a scalar or null parent into an object.
2. **Resolve and apply.** `buildTentConfigBundle()` creates bootstrap and runtime
   views over one frozen configuration. The runtime snapshot carries the
   failover policy for that generation. Components that need the shared
   `Config` keep their existing read and writeback behavior. Each module owns
   its validation, defaults and environment precedence.
3. **Freeze once.** The component applying a setting supplies the evidence.
   The public `TransferEngine` adds the BatchSubmit result after creating its
   executor, then stores the serialized report. A directly constructed
   `TransferEngineImpl` has no executor and omits those entries. Getters read
   the saved snapshot without probing hardware or rereading the environment.

## Add a configuration setting

The following excerpts trace the existing progress worker setting through
the TENT source tree. Paths are relative to `mooncake-transfer-engine/tent/`.

### 1. Declare the key

Add a member to `TentConfigKeys` in `include/tent/common/config.h`. Use a
slash-delimited path and the type consumed by the module.

```cpp
ReportedKey<bool> enable_progress_worker{*this, "enable_progress_worker", false};
```

The nested `Key` constructor registers the path in the same inventory used by
`prepare()`. A new JSON field needs no separate entry in a merge or report list.
Use `Key<T>` for private settings such as `metadata_servers`.
Use `ReportedKey<T>` for inputs that may be reported. Reserve `DerivedKey<T>`
for output-only results such as `rdma_data_qp_count`. It takes a path, stays
outside the input inventory and accepts only `record(key, value)`.
Never register credentials or whole
configuration documents for export. For a transport enable switch, reuse
`keys.transportEnable(type)`, which is generated from the transport enum.

If the setting belongs to a runtime snapshot, check the exact paths and subtree
rules in `src/common/config_lifecycle.cpp`. New paths outside those rules are
bootstrap-only. Declaring a key does not enable live reconfiguration.

### 2. Resolve and apply the value

In `src/runtime/transfer_engine_impl.cpp`, read the requested value before
applying the queue requirement.

```cpp
const auto& keys = TentConfigKeys::all();
enable_progress_worker_ = resolver.get(*conf_, keys.enable_progress_worker);
runtime_queue_config_.enabled = resolver.get(*conf_, keys.enable_runtime_queue);
if (runtime_queue_config_.enabled) enable_progress_worker_ = true;
```

Choose the input view that owns the setting. For example, BatchSubmit reads
the bootstrap view and the failover policy reads the runtime view.

- `get(view, key)` infers the type and saves the declared default and resolved
  value for reportable keys. If the module owns the default, omit it from the
  declaration and pass it to `get(view, key, fallback)`.
- Use `tryGet(view, key)` when absence differs from explicit `false`, or
  `raw(view, key)` when the module must validate JSON before conversion.
  A trial read leaves the source unchanged. If validation chooses a fallback,
  call `select(key, "native_default")`. Commit a reportable value after
  validation with `resolve(key, value)` or pass the module's default as the
  third argument. For compatibility keys with no independent default, call
  `resolve(key, candidate, std::nullopt)`. This overload skips keys with no
  observed input. If an input produced no usable candidate, it selects
  `native_default`, saves a null resolution and preserves the input in
  history. Report that key as inactive.
- For an environment input, use `resolver.env.get(name)` so the parser and
  report see the same input. Use `observe(key, name, value)` once for each
  supplied input and `select(key, source)` when choosing the winner or a
  fallback. The resolver already tracks both JSON documents.

### 3. Report the applied result

Once initialization has created the worker, check the actual component.

```cpp
resolver.record(keys.enable_progress_worker, progress_worker_ != nullptr,
                "runtime_queue_required");
```

`record()` uses the previously saved resolution. It emits the reason when
the effective value differs or is null. Pass `nullptr` and `"inactive"` for
an unused setting or `"unavailable"` when there is no evidence. Keep the
resolver local to construction.

Test the default, an explicit value equal to the default, a conflicting
override, and any validation or runtime adjustment. Check the component's
state and the corresponding report entry. Existing examples live in
`tests/transfer_engine_config_override_test.cpp` and `tests/test_python_guards.py`.

## Integrate a transport with the configuration spine

A transport decides how to parse its settings and where to verify the result.
The engine supplies the inputs and publishes one report after installation.
You can migrate a transport one setting at a time. RDMA illustrates a
partial migration in `src/transport/rdma/rdma_transport.cpp`. The
[RDMA table](#inspect-rdma-at-startup) lists the settings and derived
result that use the startup report. The private input `endpoint.qp_pools`
contributes to the derived QP count. Unmigrated settings such as
`endpoint.traffic_class` still use `Config::get` and stay out of the report.

### 1. Declare the transport's settings

Follow [the key declaration steps](#add-a-configuration-setting). Keep input
paths under `transports/<name>/` so the resolver can identify them even when
the engine skips the transport. Reuse the generated enable switch. For
example, RDMA declares its data CQ limit in `TentConfigKeys` and maps the
environment override in `ConfigHelper::applyEnvironment`.

```cpp
// include/tent/common/config.h
ReportedKey<int> rdma_max_cqe{*this, "transports/rdma/device/max_cqe"};

// src/common/config.cpp, inside applyEnvironment()
apply("MC_MAX_CQE_PER_CTX", keys.rdma_max_cqe);
```

### 2. Resolve inputs during installation

Override `Transport::installWithConfig`. The engine passes the usual four
`install` arguments followed by `const TentConfigBundle& bundle` and
`ConfigResolver& resolver`. Forward both through any transport wrapper.
Use the supplied views during construction and keep the resolver out of
worker threads.

```cpp
const auto& keys = TentConfigKeys::all();
const auto& bootstrap = *bundle.bootstrap;
auto& device = params_->device;
device.max_cqe = resolver.get(bootstrap, keys.rdma_max_cqe, device.max_cqe);
```

RDMA reads its device limits from `*bundle.bootstrap` and smart scheduling
from `*bundle.runtime->config`. For interdependent settings, use `tryGet`
and validate the group before calling `resolve`. RDMA checks that all
specified lane counts agree, then passes each legacy candidate to
`resolve(key, candidate, std::nullopt)`. On success, `configured(key)`
identifies which inputs to report and `resolved(key)` retrieves their
values before lane counts were aligned.

Keep the four-argument `install` for direct callers. RDMA builds a bundle
from the supplied configuration (or an empty one for a null pointer) and
delegates to `installWithConfig` with a local resolver. It skips `prepare`
so a direct call does not reapply engine overrides. The base implementation
of `installWithConfig` delegates to `install` for transports using the
original interface. Rebuild C++ transports and consumers together because
the virtual method changes the `Transport` vtable.

### 3. Capture per-device results when resources are ready

Use `resolved(key)` to read the typed request after initialization has
changed shared parameters. It returns an empty optional for a missing or
null resolution. RDMA inspects the data CQs after creating all contexts
and before starting workers that can refresh device state.

```cpp
const auto requested = resolver.resolved(keys.rdma_max_cqe);
// Inside the loop over initialized contexts, including paused devices.
const auto limit = dataCqLimit(*context);
const char* reason =
    limit && requested && *limit < *requested ? "device_limit" : nullptr;
resolver.observeDevice(keys.rdma_max_cqe, context->name(), limit, reason, state);
```

Call `observeDevice` once per key and device. Supply a stable device name,
the confirmed value (or `std::nullopt` for missing evidence), an optional
reason and an optional state. The transport supplies the meaning of these
strings. For example, a paused NIC can have a confirmed CQ limit, a
`device_limit` adjustment and a `DEVICE_PAUSED` state at the same time.

### 4. Report shared results and verify installation

For a setting shared by all devices, call `record` once on the success path
after the last operation that could change it. For example, each NIC can
lower the same work request limit during initialization.

```cpp
resolver.record(keys.rdma_max_qp_wr, params_->endpoint.max_qp_wr, "device_limit");
```

The engine calls `resolver.record(type, installed)`. On success, the resolver
sorts device observations by name and computes the parent value. A confirmed
difference yields `heterogeneous_devices`. Missing evidence without a known
difference yields `unavailable`. This completes the per-device keys, so
they need no separate `record(key, ...)` call. If installation fails or the
engine skips the transport, the resolver discards pending observations and
marks explicit inputs inactive. Publish derived results only on success.

Test a successful install, a skipped transport and a failure after partial
initialization. Compare the report with the created resources. See
`tests/rdma_transport_test.cpp` for mixed device limits and
`tests/transfer_engine_config_override_test.cpp` for publication on success
and cleanup on failure.
