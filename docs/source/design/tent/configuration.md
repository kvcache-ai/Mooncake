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
BatchSubmit, transport selection, RDMA filters and metrics. Individual
transports can use the same framework to track and report their own settings.
That integration is not yet implemented.

The report excludes metadata server addresses and arbitrary JSON. An
explicitly configured but unused field can have `reason: inactive`.
Unconfigured inactive fields and unused transports can be absent. A missing
key alone does not tell you whether a feature is enabled.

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
`transports/rdma/endpoint/max_qp_wr` to 4096 with `Config::set()`, a flat
`{"transports/rdma/endpoint/max_qp_wr":128}` in `MC_TENT_CONF` leaves the
nested value at 4096. To override it, use
`{"transports":{"rdma":{"endpoint":{"max_qp_wr":128}}}}`.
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
Only `ReportedKey<T>` permits reporting. Never register credentials or whole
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
  For a reportable key, finish validation with `resolve(key, value)` or pass
  the module's default as the third argument. RPC thread counts use a
  dynamic default.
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
