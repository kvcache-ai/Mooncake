# syntax=docker/dockerfile:1.7

###############################################################################
# Stage 1: build Mooncake from source and produce a Python wheel
###############################################################################
ARG CUDA_VERSION=13.0.3
ARG UBUNTU_VERSION=22.04

FROM nvidia/cuda:${CUDA_VERSION}-devel-ubuntu${UBUNTU_VERSION} AS builder

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

ARG PYTHON_VERSION=3.10
ARG PYPA_INDEX_URL=https://bootstrap.pypa.io
ARG CMAKE_BUILD_TYPE=Release
ARG TORCH_VERSION=2.14.1
ARG TORCH_CUDA_ARCH_LIST="8.0;9.0;10.3"
# CI can opt in to removing /workspace/build from the builder layer.
ARG CLEAN_BUILD_ARTIFACTS=0
# Bound both CMake/Ninja and the PyTorch JIT build on small CI runners.
ARG BUILD_JOBS=2
ARG WITH_KVCS=0
ARG KVCS_SDK_VERSION=0.6.0
ARG KVCS_SDK_URL=
ARG KVCS_SDK_SHA256=

ENV PYTHON_VERSION=${PYTHON_VERSION} \
    TORCH_CUDA_ARCH_LIST=${TORCH_CUDA_ARCH_LIST} \
    MAX_JOBS=${BUILD_JOBS} \
    PATH="/usr/local/go/bin:${PATH}"

# Install base build utilities and the requested Python version via deadsnakes PPA
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        git \
        ninja-build \
        software-properties-common \
        pkg-config && \
    add-apt-repository -y ppa:deadsnakes/ppa && \
    apt-get update && \
    apt-get install -y --no-install-recommends \
        python${PYTHON_VERSION} \
        python${PYTHON_VERSION}-dev \
        python${PYTHON_VERSION}-venv && \
    curl -sS ${PYPA_INDEX_URL}/get-pip.py | python${PYTHON_VERSION} && \
    python${PYTHON_VERSION} -m pip install --no-cache-dir "torch==${TORCH_VERSION}" && \
    update-alternatives --install /usr/bin/python  python  /usr/bin/python${PYTHON_VERSION} 1 && \
    update-alternatives --install /usr/bin/python3 python3 /usr/bin/python${PYTHON_VERSION} 1 && \
    apt-get purge -y --auto-remove software-properties-common && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /workspace
COPY . /workspace

# Install Mooncake dependencies (submodules, Go, etc.)
RUN bash dependencies.sh -y

# Optional KVCS low-level backend. The default image stays SDK-free.
RUN if [ "${WITH_KVCS}" = "1" ]; then \
        set -eux; \
        arch="$(uname -m)"; \
        case "${arch}" in \
            x86_64) sdk_arch="x86_64" ;; \
            aarch64) sdk_arch="aarch64" ;; \
            *) echo "ERROR: unsupported architecture for KVCS SDK: ${arch}" >&2; exit 1 ;; \
        esac; \
        if [ -n "${KVCS_SDK_URL}" ]; then \
            sdk_url="${KVCS_SDK_URL}"; \
        else \
            sdk_url="https://kvcachestore.oss-accelerate.aliyuncs.com/sdk/kvcs-sdk-${KVCS_SDK_VERSION}-${sdk_arch}.tar.gz"; \
        fi; \
        if [ -n "${KVCS_SDK_SHA256}" ]; then \
            sdk_sha256="${KVCS_SDK_SHA256}"; \
        elif [ "${KVCS_SDK_VERSION}" = "0.6.0" ] && [ -z "${KVCS_SDK_URL}" ]; then \
            case "${sdk_arch}" in \
                x86_64) sdk_sha256="87d9ea69997bd359a14670ec4192fcd7ad95fe7a2638e4254becdfeb99f3e424" ;; \
                aarch64) sdk_sha256="75a17418e1974d664bb6c0f2df1880075b1db7e756bd2be8d8517b8b70a47c16" ;; \
            esac; \
        else \
            echo "ERROR: KVCS_SDK_SHA256 is required when KVCS_SDK_VERSION or KVCS_SDK_URL is overridden" >&2; \
            exit 1; \
        fi; \
        curl -fsSL "${sdk_url}" -o /tmp/kvcs-sdk.tar.gz; \
        echo "${sdk_sha256}  /tmp/kvcs-sdk.tar.gz" | sha256sum -c -; \
        mkdir -p /opt/kvcs-sdk; \
        tar -xzf /tmp/kvcs-sdk.tar.gz -C /opt/kvcs-sdk --strip-components=1; \
        rm -f /tmp/kvcs-sdk.tar.gz; \
    else \
        mkdir -p /opt/kvcs-sdk; \
    fi

# Configure and build the wheel in one layer, then remove build/ only after
# auditwheel has resolved libraries from it. The large intermediate tree is
# therefore not retained in the builder image or BuildKit cache.
RUN bash -c 'set -euxo pipefail; \
    if [ "${WITH_KVCS}" = "1" ]; then \
        source /opt/kvcs-sdk/env.sh; \
    fi; \
    mkdir -p build; \
    cd build; \
    cmake -G Ninja .. \
        -DBUILD_UNIT_TESTS=OFF \
        -DUSE_HTTP=ON \
        -DUSE_ETCD=ON \
        -DUSE_CUDA=ON \
        -DWITH_EP=ON \
        -DWITH_CONDUCTOR=ON \
        -DSTORE_USE_ETCD=ON \
        -DPython3_EXECUTABLE=/usr/bin/python${PYTHON_VERSION} \
        -DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE} 2>&1 | tee /tmp/mooncake-cmake.log; \
    if [ "${WITH_KVCS}" = "1" ]; then \
        grep -Fq "KVCS SDK 0.6.0+ found" /tmp/mooncake-cmake.log; \
    fi; \
    export LIBRARY_PATH=/usr/local/cuda/lib64/stubs:$LIBRARY_PATH; \
    cmake --build . --parallel "${BUILD_JOBS}"; \
    cd /workspace; \
    export PATH=/usr/local/nvidia/bin:/usr/local/nvidia/lib64:$PATH; \
    export LD_LIBRARY_PATH=/usr/local/cuda/lib64/stubs:$LD_LIBRARY_PATH; \
    export LIBRARY_PATH=/usr/local/cuda/lib64/stubs:$LIBRARY_PATH; \
    mkdir -p build/mooncake-transfer-engine/nvlink-allocator; \
    cd mooncake-transfer-engine/nvlink-allocator; \
    bash build.sh ../../build/mooncake-transfer-engine/nvlink-allocator/; \
    cd /workspace; \
    OUTPUT_DIR=dist ./scripts/build_wheel.sh; \
    python${PYTHON_VERSION} -m pip install --no-cache-dir mooncake-wheel/dist/*.whl; \
    ln -sf /usr/local/cuda/lib64/stubs/libcuda.so /usr/local/cuda/lib64/stubs/libcuda.so.1; \
    python${PYTHON_VERSION} -m mooncake.pg --prebuild; \
    if [ "${CLEAN_BUILD_ARTIFACTS}" = "1" ]; then \
        rm -rf build; \
    fi'

# Verify that the installed wheel really links the KVCS library. auditwheel
# renames bundled libraries, so match the generic libkvcs prefix.
RUN if [ "${WITH_KVCS}" = "1" ]; then \
        store_ext=$(python${PYTHON_VERSION} -c "import glob, os, mooncake; print(glob.glob(os.path.join(os.path.dirname(mooncake.__file__), '_store*.so'))[0])"); \
        ldd "${store_ext}" | grep -Fq "libkvcs"; \
    fi

###############################################################################
# Stage 2: install the freshly built wheel into a runtime image
###############################################################################
FROM nvidia/cuda:${CUDA_VERSION}-runtime-ubuntu${UBUNTU_VERSION} AS runtime

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# Inherit build-args so the runtime stage installs the matching interpreter
ARG PYTHON_VERSION=3.10
ARG TORCH_VERSION=2.14.1
ARG PYPA_INDEX_URL=https://bootstrap.pypa.io
ARG WITH_KVCS=0
ENV PYTHON_VERSION=${PYTHON_VERSION}

# Install runtime dependencies and the requested Python version
RUN apt-get update && \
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
    add-apt-repository -y ppa:deadsnakes/ppa && \
    apt-get update && \
    apt-get install -y --no-install-recommends \
        python${PYTHON_VERSION} && \
    curl -sS ${PYPA_INDEX_URL}/get-pip.py | python${PYTHON_VERSION} && \
    python${PYTHON_VERSION} -m pip install --no-cache-dir "torch==${TORCH_VERSION}" && \
    update-alternatives --install /usr/bin/python  python  /usr/bin/python${PYTHON_VERSION} 1 && \
    update-alternatives --install /usr/bin/python3 python3 /usr/bin/python${PYTHON_VERSION} 1 && \
    apt-get purge -y --auto-remove software-properties-common curl && \
    rm -rf /var/lib/apt/lists/*

# Copy wheels produced in builder stage and install them via pip
COPY --from=builder /opt/kvcs-sdk /opt/kvcs-sdk
COPY --from=builder /workspace/mooncake-wheel/dist /tmp/mooncake-wheel
COPY --from=builder /root/.cache/mooncake/pg_jit /root/.cache/mooncake/pg_jit
COPY --chmod=755 scripts/check_hicache_hugepage_requirements.py /usr/local/bin/mooncake-hicache-sizing

# Keep the default runtime environment unchanged. When KVCS is enabled,
# register the SDK library with the dynamic linker instead of replacing the
# base image's LD_LIBRARY_PATH.
RUN if [ "${WITH_KVCS}" = "1" ]; then \
        printf '%s\n' /opt/kvcs-sdk/lib > /etc/ld.so.conf.d/kvcs.conf && \
        ldconfig; \
    fi

RUN python${PYTHON_VERSION} -m pip install --no-cache-dir /tmp/mooncake-wheel/*.whl && rm -rf /tmp/mooncake-wheel /root/.cache/pip

CMD ["/bin/bash"]
