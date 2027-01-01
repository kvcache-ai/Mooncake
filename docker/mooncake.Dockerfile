# syntax=docker/dockerfile:1.7

###############################################################################
# Stage 1: download dependencies
###############################################################################
ARG CUDA_VERSION=13.0.3
ARG UBUNTU_VERSION=22.04
ARG PYTHON_VERSION=3.10
ARG TORCH_VERSION=2.14.1
ARG PYPA_INDEX_URL=https://bootstrap.pypa.io
ARG MOONCAKE_GO_INSTALL_PREFIX=/usr/local
ARG MOONCAKE_WORK_DIR=/workspace
ARG MOONCAKE_DEPS_DIR=/opt/mooncake-deps
ARG TORCH_WHEEL_DIR=${MOONCAKE_DEPS_DIR}/torch-wheels
ARG PYTHON_WHEEL_DIR=${MOONCAKE_DEPS_DIR}/python-wheels
ARG PYBIND11_SUBMODULE_PATH=extern/pybind11

FROM nvidia/cuda:${CUDA_VERSION}-devel-ubuntu${UBUNTU_VERSION} AS system-deps

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

ARG PYTHON_VERSION
ARG PYPA_INDEX_URL
ARG WITH_KVCS=0
ARG KVCS_VERSION=0.6.0
ENV PYTHON_VERSION=${PYTHON_VERSION}

# Install base build utilities and the requested Python version via deadsnakes PPA
RUN kvcs_build_packages=""; \
    if [ "${WITH_KVCS}" = "1" ]; then \
        kvcs_build_packages="libkvcs-dev=${KVCS_VERSION}"; \
    fi; \
    apt-get update && \
    apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        git \
        ninja-build \
        software-properties-common \
        pkg-config && \
    if [ "${WITH_KVCS}" = "1" ]; then \
        install -d -m 0755 /etc/apt/keyrings; \
        curl -fsSL https://kvcachestore.oss-cn-hangzhou.aliyuncs.com/gpg/kvcachestore-release.asc \
            -o /etc/apt/keyrings/kvcachestore-release.asc; \
        echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/kvcachestore-release.asc] https://kvcachestore.oss-cn-hangzhou.aliyuncs.com stable main" \
            > /etc/apt/sources.list.d/kvcachestore.list; \
    fi && \
    add-apt-repository -y ppa:deadsnakes/ppa && \
    apt-get update && \
    apt-get install -y --no-install-recommends \
        python${PYTHON_VERSION} \
        python${PYTHON_VERSION}-dev \
        python${PYTHON_VERSION}-venv \
        ${kvcs_build_packages} && \
    curl -sS ${PYPA_INDEX_URL}/get-pip.py | python${PYTHON_VERSION} && \
    update-alternatives --install /usr/bin/python  python  /usr/bin/python${PYTHON_VERSION} 1 && \
    update-alternatives --install /usr/bin/python3 python3 /usr/bin/python${PYTHON_VERSION} 1 && \
    apt-get purge -y --auto-remove software-properties-common && \
    rm -rf /var/lib/apt/lists/*

ARG MOONCAKE_WORK_DIR
WORKDIR ${MOONCAKE_WORK_DIR}
ARG MOONCAKE_GO_INSTALL_PREFIX
ENV PATH="${MOONCAKE_GO_INSTALL_PREFIX}/go/bin:${PATH}"
# Install system dependencies independently of the source and submodule.
COPY dependencies.sh ./
RUN bash dependencies.sh -y --skip-submodules

ARG MOONCAKE_DEPS_DIR
ARG TORCH_WHEEL_DIR
ARG PYTHON_WHEEL_DIR
ENV GOMODCACHE=${MOONCAKE_DEPS_DIR}/go-mod-cache \
    BOOST_ARCHIVE=${MOONCAKE_DEPS_DIR}/boost.tar.xz \
    BRPC_FAST_ARCHIVE=${MOONCAKE_DEPS_DIR}/brpc-fast.tar.gz \
    BRPC_ARCHIVE=${MOONCAKE_DEPS_DIR}/brpc.tar.gz \
    YLT_ARCHIVE=${MOONCAKE_DEPS_DIR}/yalantinglibs.tar.gz \
    PYBIND11_DIR=${MOONCAKE_DEPS_DIR}/pybind11

FROM system-deps AS torch-wheels
ARG TORCH_VERSION
# Download the exact Torch wheel once for reuse in the builder and runtime.
RUN python${PYTHON_VERSION} -m pip download --only-binary=:all: \
    --dest "$TORCH_WHEEL_DIR" "torch==${TORCH_VERSION}"

FROM system-deps AS python-wheels
ARG TORCH_VERSION
# Generate Docker-only requirements, including nanobind's pinned CMake version.
COPY mooncake-wheel/pyproject.toml /tmp/mooncake-pyproject.toml
COPY mooncake-integration/CMakeLists.txt /tmp/mooncake-integration-CMakeLists.txt
RUN python${PYTHON_VERSION} -m pip install --upgrade pip tomli && \
    python${PYTHON_VERSION} - <<'PYTHON'
import re
import tomli
from pathlib import Path

with open("/tmp/mooncake-pyproject.toml", "rb") as manifest:
    metadata = tomli.load(manifest)
nanobind_tag = re.search(
    r"FetchContent_Declare\(\s*nanobind\b[^)]*?\bGIT_TAG\s+v([^\s)]+)",
    Path("/tmp/mooncake-integration-CMakeLists.txt").read_text(),
    re.DOTALL,
)
if nanobind_tag is None:
    raise RuntimeError("Could not determine the pinned nanobind version")
build_requirements = metadata["build-system"]["requires"] + [
    f"nanobind=={nanobind_tag.group(1)}", "build", "auditwheel", "patchelf"
]
Path("/tmp/build-requirements.txt").write_text("\n".join(build_requirements))
Path("/tmp/runtime-requirements.txt").write_text("\n".join(metadata["project"]["dependencies"]))
PYTHON
COPY scripts/conductor-wheel-api-requirements.txt scripts/conductor-wheel-e2e-requirements.txt /tmp/
# Resolve Torch and Mooncake runtime requirements together. Seed the download
# directory with links so pip can reuse Torch wheels without copying them.
RUN --mount=type=bind,from=torch-wheels,source=${TORCH_WHEEL_DIR},target=${TORCH_WHEEL_DIR} \
    python${PYTHON_VERSION} -m pip wheel --wheel-dir "$PYTHON_WHEEL_DIR/build" \
        -r /tmp/build-requirements.txt -r /tmp/conductor-wheel-e2e-requirements.txt && \
    mkdir -p "$PYTHON_WHEEL_DIR/runtime" && \
    ln -s "$TORCH_WHEEL_DIR"/*.whl "$PYTHON_WHEEL_DIR/runtime/" && \
    python${PYTHON_VERSION} -m pip download --only-binary=:all: --find-links="$TORCH_WHEEL_DIR" \
        --dest "$PYTHON_WHEEL_DIR/runtime" -r /tmp/runtime-requirements.txt "torch==${TORCH_VERSION}" && \
    find "$PYTHON_WHEEL_DIR/runtime" -type l -delete && \
    cp /tmp/build-requirements.txt /tmp/runtime-requirements.txt "$PYTHON_WHEEL_DIR/"

FROM system-deps AS go-deps
COPY mooncake-common/etcd/go.mod mooncake-common/etcd/go.sum /tmp/etcd/
# Cache Go modules from their manifests, independently of source changes.
RUN cd /tmp/etcd && go mod download

FROM system-deps AS boost-deps
ARG GH_MIRROR
COPY cmake/Dependencies.cmake /tmp/Dependencies.cmake
# Prefetch and verify the pinned Boost archive.
RUN mkdir -p "$MOONCAKE_DEPS_DIR" && \
    cmake -DGH_MIRROR="${GH_MIRROR}" -DBOOST_ARCHIVE="$BOOST_ARCHIVE" -P /tmp/Dependencies.cmake

FROM system-deps AS brpc-fast-deps
ARG GH_MIRROR
COPY cmake/Dependencies.cmake /tmp/Dependencies.cmake
RUN mkdir -p "$MOONCAKE_DEPS_DIR" && \
    cmake -DGH_MIRROR="${GH_MIRROR}" -DBRPC_FAST_ARCHIVE="$BRPC_FAST_ARCHIVE" -P /tmp/Dependencies.cmake

FROM system-deps AS brpc-deps
ARG GH_MIRROR
COPY cmake/Dependencies.cmake /tmp/Dependencies.cmake
RUN mkdir -p "$MOONCAKE_DEPS_DIR" && \
    cmake -DGH_MIRROR="${GH_MIRROR}" -DBRPC_ARCHIVE="$BRPC_ARCHIVE" -P /tmp/Dependencies.cmake

FROM system-deps AS ylt-deps
ARG GH_MIRROR
COPY mooncake-common/FindYLT.cmake /tmp/FindYLT.cmake
# Prefetch and verify the pinned YLT archive.
RUN mkdir -p "$MOONCAKE_DEPS_DIR" && \
    cmake -DGH_MIRROR="${GH_MIRROR}" -DYLT_ARCHIVE="$YLT_ARCHIVE" -P /tmp/FindYLT.cmake

FROM system-deps AS pybind11-deps
ARG GH_MIRROR
ARG PYBIND11_COMMIT
ARG PYBIND11_SUBMODULE_PATH
COPY .gitmodules /tmp/.gitmodules
# The host passes the gitlink so Git metadata stays out of the build context.
RUN if ! printf '%s\n' "$PYBIND11_COMMIT" | grep -Exq '[0-9a-f]{40}'; then \
        echo "Pass the full ${PYBIND11_SUBMODULE_PATH} commit as PYBIND11_COMMIT or use docker/build-mooncake.sh." >&2; \
        exit 1; \
    fi && \
    pybind11_url=$(git config -f /tmp/.gitmodules --get "submodule.${PYBIND11_SUBMODULE_PATH}.url") && \
    git init -q "$PYBIND11_DIR" && \
    cd "$PYBIND11_DIR" && \
    git remote add origin "${GH_MIRROR}${pybind11_url}" && \
    git fetch --depth=1 origin "$PYBIND11_COMMIT" && \
    git checkout --detach FETCH_HEAD && \
    git submodule update --init --recursive

FROM system-deps AS source
ARG TORCH_VERSION
# Install the cached Torch wheel independently of Mooncake source changes.
RUN --mount=type=bind,from=torch-wheels,source=${TORCH_WHEEL_DIR},target=${TORCH_WHEEL_DIR} \
    python${PYTHON_VERSION} -m pip install --no-index --find-links="$TORCH_WHEEL_DIR" "torch==${TORCH_VERSION}"
# Install the remaining Python dependencies from prefetched wheels, offline.
RUN --network=none --mount=type=bind,from=torch-wheels,source=${TORCH_WHEEL_DIR},target=${TORCH_WHEEL_DIR} \
    --mount=type=bind,from=python-wheels,source=${PYTHON_WHEEL_DIR},target=${PYTHON_WHEEL_DIR} \
    python${PYTHON_VERSION} -m pip install --no-index --find-links="$PYTHON_WHEEL_DIR/build" \
        -r "$PYTHON_WHEEL_DIR/build-requirements.txt" && \
    python${PYTHON_VERSION} -m pip install --no-index --find-links="$PYTHON_WHEEL_DIR/runtime" \
        --find-links="$TORCH_WHEEL_DIR" -r "$PYTHON_WHEEL_DIR/runtime-requirements.txt" "torch==${TORCH_VERSION}"
ARG PYBIND11_SUBMODULE_PATH
COPY --from=pybind11-deps ${PYBIND11_DIR} ./${PYBIND11_SUBMODULE_PATH}
###############################################################################
# Copy the source tree; all dependency downloads are defined above.
###############################################################################
COPY . .

###############################################################################
# Stage 2: build Mooncake and produce a Python wheel
###############################################################################
FROM source AS builder

ARG CMAKE_BUILD_TYPE=Release
ARG ENABLE_DEBUG_SYMBOLS=ON
ARG TORCH_CUDA_ARCH_LIST="8.0;9.0;10.3"
ARG CLEAN_BUILD_ARTIFACTS=0
ARG BUILD_JOBS=2
ENV TORCH_CUDA_ARCH_LIST=${TORCH_CUDA_ARCH_LIST} \
    MAX_JOBS=${BUILD_JOBS} \
    GOPROXY=off \
    PIP_NO_INDEX=1 \
    SKIP_WHEEL_BUILD_DEPS=1 \
    WHEEL_BUILD_NO_ISOLATION=1

# Build and package in one layer so deleted intermediates never enter a snapshot.
# Bind mounts expose dependency caches without copying them into image layers.
# FREE_BUILD_DIR lets the wheel packager remove the native tree after staging
# its inputs, before creating and repairing the wheel.
# The wheel smoke tests connect to a local server without a proxy.
RUN --network=none --mount=type=bind,from=torch-wheels,source=${TORCH_WHEEL_DIR},target=${TORCH_WHEEL_DIR} \
    --mount=type=bind,from=python-wheels,source=${PYTHON_WHEEL_DIR},target=${PYTHON_WHEEL_DIR} \
    --mount=type=bind,from=go-deps,source=${GOMODCACHE},target=${GOMODCACHE} \
    --mount=type=bind,from=boost-deps,source=${BOOST_ARCHIVE},target=${BOOST_ARCHIVE} \
    --mount=type=bind,from=brpc-fast-deps,source=${BRPC_FAST_ARCHIVE},target=${BRPC_FAST_ARCHIVE} \
    --mount=type=bind,from=brpc-deps,source=${BRPC_ARCHIVE},target=${BRPC_ARCHIVE} \
    --mount=type=bind,from=ylt-deps,source=${YLT_ARCHIVE},target=${YLT_ARCHIVE} \
    unset http_proxy https_proxy all_proxy HTTP_PROXY HTTPS_PROXY ALL_PROXY && \
    export PIP_FIND_LINKS="${PYTHON_WHEEL_DIR}/build ${PYTHON_WHEEL_DIR}/runtime ${TORCH_WHEEL_DIR}" && \
    mkdir -p build && \
    cd build && \
    cmake -G Ninja .. \
        -DBUILD_UNIT_TESTS=OFF \
        -DUSE_HTTP=ON \
        -DUSE_ETCD=ON \
        -DUSE_CUDA=ON \
        -DWITH_EP=ON \
        -DWITH_CONDUCTOR=ON \
        -DSTORE_USE_ETCD=ON \
        -DBOOST_ARCHIVE="$BOOST_ARCHIVE" \
        -DBRPC_FAST_ARCHIVE="$BRPC_FAST_ARCHIVE" \
        -DBRPC_ARCHIVE="$BRPC_ARCHIVE" \
        -DYLT_ARCHIVE="$YLT_ARCHIVE" \
        -DPython3_EXECUTABLE=/usr/bin/python${PYTHON_VERSION} \
        -DCMAKE_BUILD_TYPE="${CMAKE_BUILD_TYPE}" \
        -DENABLE_DEBUG_SYMBOLS="${ENABLE_DEBUG_SYMBOLS}" && \
    cmake --build . --parallel "${BUILD_JOBS}" && \
    cd "$MOONCAKE_WORK_DIR" && \
    export PATH=/usr/local/nvidia/bin:/usr/local/nvidia/lib64:$PATH && \
    mkdir -p build/mooncake-transfer-engine/nvlink-allocator && \
    cd mooncake-transfer-engine/nvlink-allocator && \
    bash build.sh ../../build/mooncake-transfer-engine/nvlink-allocator/ && \
    cd "$MOONCAKE_WORK_DIR" && \
    if [ "${CLEAN_BUILD_ARTIFACTS}" = "1" ]; then go clean -cache; fi && \
    FREE_BUILD_DIR="${CLEAN_BUILD_ARTIFACTS}" OUTPUT_DIR=dist ./scripts/build_wheel.sh && \
    if [ "${CLEAN_BUILD_ARTIFACTS}" = "1" ]; then rm -rf mooncake-wheel/build; fi && \
    python${PYTHON_VERSION} -m pip install mooncake-wheel/dist/*.whl && \
    python${PYTHON_VERSION} -m mooncake.pg --prebuild

# Verify that the installed wheel really links the KVCS library. auditwheel
# renames bundled libraries, so match the generic libkvcs prefix.
RUN if [ "${WITH_KVCS}" = "1" ]; then \
        store_ext=$(python${PYTHON_VERSION} -c "import glob, os, mooncake; print(glob.glob(os.path.join(os.path.dirname(mooncake.__file__), '_store*.so'))[0])"); \
        ldd "${store_ext}" | grep -Fq "libkvcs"; \
    fi

###############################################################################
# Stage 3: install runtime dependencies, the wheel, and the prebuilt PG adapter
###############################################################################
FROM nvidia/cuda:${CUDA_VERSION}-runtime-ubuntu${UBUNTU_VERSION} AS runtime

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# Use the same Python and pip bootstrap defaults as the builder.
ARG PYTHON_VERSION
ARG PYPA_INDEX_URL
ARG WITH_KVCS=0
ARG KVCS_VERSION=0.6.0
ENV PYTHON_VERSION=${PYTHON_VERSION}

# Install runtime dependencies and the requested Python version
RUN kvcs_runtime_packages=""; \
    if [ "${WITH_KVCS}" = "1" ]; then \
        kvcs_runtime_packages="libkvcs=${KVCS_VERSION}"; \
    fi; \
    apt-get update && \
    apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        software-properties-common \
        ibverbs-providers \
        rdma-core \
        libibverbs1 \
        librdmacm1 \
        libnuma1 \
        liburing2 \
        libyaml-0-2 \
        libcurl4 && \
    if [ "${WITH_KVCS}" = "1" ]; then \
        install -d -m 0755 /etc/apt/keyrings; \
        curl -fsSL https://kvcachestore.oss-cn-hangzhou.aliyuncs.com/gpg/kvcachestore-release.asc \
            -o /etc/apt/keyrings/kvcachestore-release.asc; \
        echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/kvcachestore-release.asc] https://kvcachestore.oss-cn-hangzhou.aliyuncs.com stable main" \
            > /etc/apt/sources.list.d/kvcachestore.list; \
    fi && \
    add-apt-repository -y ppa:deadsnakes/ppa && \
    apt-get update && \
    apt-get install -y --no-install-recommends \
        python${PYTHON_VERSION} \
        ${kvcs_runtime_packages} && \
    curl -sS ${PYPA_INDEX_URL}/get-pip.py | python${PYTHON_VERSION} && \
    update-alternatives --install /usr/bin/python  python  /usr/bin/python${PYTHON_VERSION} 1 && \
    update-alternatives --install /usr/bin/python3 python3 /usr/bin/python${PYTHON_VERSION} 1 && \
    apt-get purge -y --auto-remove software-properties-common curl && \
    rm -rf /var/lib/apt/lists/*

ARG TORCH_WHEEL_DIR
ARG PYTHON_WHEEL_DIR
ARG TORCH_VERSION

# Keep the Torch installation cached across Mooncake metadata changes.
RUN --mount=type=bind,from=torch-wheels,source=${TORCH_WHEEL_DIR},target=${TORCH_WHEEL_DIR} \
    python${PYTHON_VERSION} -m pip install --no-index --find-links="$TORCH_WHEEL_DIR" "torch==${TORCH_VERSION}"
# Install the remaining runtime dependencies from prefetched wheels, offline.
RUN --mount=type=bind,from=torch-wheels,source=${TORCH_WHEEL_DIR},target=${TORCH_WHEEL_DIR} \
    --mount=type=bind,from=python-wheels,source=${PYTHON_WHEEL_DIR},target=${PYTHON_WHEEL_DIR} \
    python${PYTHON_VERSION} -m pip install --no-index --find-links="$TORCH_WHEEL_DIR" \
        --find-links="$PYTHON_WHEEL_DIR/runtime" -r "$PYTHON_WHEEL_DIR/runtime-requirements.txt" "torch==${TORCH_VERSION}"

# Copy wheels produced in builder stage and install them via pip
ARG MOONCAKE_WORK_DIR
COPY --from=builder ${MOONCAKE_WORK_DIR}/mooncake-wheel/dist /tmp/mooncake-wheel
COPY --from=builder /root/.cache/mooncake/pg_jit /root/.cache/mooncake/pg_jit
COPY --chmod=755 scripts/check_hicache_hugepage_requirements.py /usr/local/bin/mooncake-hicache-sizing

RUN python${PYTHON_VERSION} -m pip install --no-index --no-deps /tmp/mooncake-wheel/*.whl && rm -rf /tmp/mooncake-wheel /root/.cache/pip

CMD ["/bin/bash"]
