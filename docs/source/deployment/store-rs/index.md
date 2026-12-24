# Store-RS Deployment and Operations

Use these guides to build the optional Store-RS component, configure a runtime,
operate tenant policy and routes, and validate deployment scenarios. The
{ref}`Build with Store-RS <build-with-store-rs>` section starts with a
root CMake build and the unified Python wheel.

| Guide | Use it to |
|-------|-----------|
| [Deployment](deployment) | Prepare hosts and assign storage, writer, and reader roles. |
| [Configuration](configuration) | Set client, Python, transport, routing, metadata, and observability options. |
| [Python operations](python) | Run the standalone client and admin commands from the installed wheel. |
| [Multi-tenant isolation](multi-tenant) | Author tenant policy and inspect or repair tenant state. |
| [Route migration](route-migration) | Submit and observe explicit key-level route migration tasks. |
| [Quota validation](quota-validation) | Exercise strict tenant quota admission, refund, and repair behavior. |
| [Rolling upgrades](rolling-upgrade) | Hand off runtime ownership while preserving live data. |
| [NoF operations](nof) | Configure and validate a NoF-backed deployment. |
| [Cold-tier validation](cold-tier) | Review cold-tier validation status and scenario coverage. |
| [Testing and validation](testing) | Run local, integration, and hardware-specific scenarios. |

:::{toctree}
:maxdepth: 1

Deployment <deployment>
Configuration <configuration>
Python Operations <python>
Multi-Tenant Isolation <multi-tenant>
Route Migration <route-migration>
Quota Validation <quota-validation>
Rolling Upgrades <rolling-upgrade>
NoF Operations <nof>
Cold-Tier Validation <cold-tier>
Testing and Validation <testing>
:::
