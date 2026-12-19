#!/usr/bin/env bash
# Export http_proxy/https_proxy (or their uppercase forms) before invoking.
set -euo pipefail

# The Dockerfile uses RUN --mount, which requires BuildKit.
export DOCKER_BUILDKIT=1

cd "$(dirname "${BASH_SOURCE[0]}")/.."
short_sha=$(git rev-parse --short HEAD)
pybind11_commit=$(git rev-parse HEAD:extern/pybind11)

# These predefined Docker build args read their values from the host environment.
# The HTTP and HTTPS settings select a proxy. no_proxy lists hosts to reach directly.
# Pass lowercase and uppercase spellings for tools that read different names.
exec docker build -f docker/mooncake.Dockerfile \
    -t mooncake:from-source -t "mooncake:${short_sha}" \
    --build-arg "PYBIND11_COMMIT=${pybind11_commit}" \
    --build-arg "GH_MIRROR=${GH_MIRROR:-}" \
    --build-arg http_proxy --build-arg https_proxy \
    --build-arg HTTP_PROXY --build-arg HTTPS_PROXY \
    --build-arg no_proxy --build-arg NO_PROXY "$@" .
