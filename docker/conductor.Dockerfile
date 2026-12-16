# syntax=docker/dockerfile:1.7

###############################################################################
# Stage 1: download dependencies
###############################################################################
ARG UBUNTU_VERSION=22.04
ARG MOONCAKE_WORK_DIR=/workspace
ARG MOONCAKE_DEPS_DIR=/opt/mooncake-deps
ARG PYBIND11_SUBMODULE_PATH=extern/pybind11

FROM ubuntu:${UBUNTU_VERSION} AS system-deps

ENV DEBIAN_FRONTEND=noninteractive

# Conductor serves the control plane only, so the CUDA devel image is not needed.
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        git \
        ninja-build \
        pkg-config \
        python3 \
    && rm -rf /var/lib/apt/lists/*

ARG MOONCAKE_WORK_DIR
WORKDIR ${MOONCAKE_WORK_DIR}
# Install system dependencies independently of the source and submodule.
COPY dependencies.sh ./
RUN bash dependencies.sh -y --skip-submodules

ARG MOONCAKE_DEPS_DIR
ENV BOOST_ARCHIVE=${MOONCAKE_DEPS_DIR}/boost.tar.xz \
    YLT_ARCHIVE=${MOONCAKE_DEPS_DIR}/yalantinglibs.tar.gz \
    PYBIND11_DIR=${MOONCAKE_DEPS_DIR}/pybind11

FROM system-deps AS boost-deps
ARG GH_MIRROR
COPY cmake/Dependencies.cmake /tmp/Dependencies.cmake
# Prefetch and verify the pinned Boost archive.
RUN mkdir -p "$MOONCAKE_DEPS_DIR" && \
    cmake -DGH_MIRROR="${GH_MIRROR}" -DBOOST_ARCHIVE="$BOOST_ARCHIVE" -P /tmp/Dependencies.cmake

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
        echo "Pass the full ${PYBIND11_SUBMODULE_PATH} commit as PYBIND11_COMMIT." >&2; \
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
ARG PYBIND11_SUBMODULE_PATH
COPY --from=pybind11-deps ${PYBIND11_DIR} ./${PYBIND11_SUBMODULE_PATH}
###############################################################################
# Copy the source tree; all dependency downloads are defined above.
###############################################################################
COPY . .

###############################################################################
# Stage 2: build the Conductor server
###############################################################################
FROM source AS builder

ARG CMAKE_BUILD_TYPE=Release
ARG ENABLE_DEBUG_SYMBOLS=ON
ARG BUILD_JOBS=2

# Transfer Engine, Store, EP and the Python wheel stay off: Conductor needs only
# mooncake-common and mooncake-conductor, so neither CUDA nor Torch is required.
# Bind mounts expose the prefetched archives without copying them into layers.
RUN --network=none --mount=type=bind,from=boost-deps,source=${BOOST_ARCHIVE},target=${BOOST_ARCHIVE} \
    --mount=type=bind,from=ylt-deps,source=${YLT_ARCHIVE},target=${YLT_ARCHIVE} \
    unset http_proxy https_proxy all_proxy HTTP_PROXY HTTPS_PROXY ALL_PROXY && \
    cmake -S . -B build -G Ninja \
        -DWITH_CONDUCTOR=ON \
        -DWITH_TE=OFF \
        -DWITH_STORE=OFF \
        -DWITH_STORE_RUST=OFF \
        -DWITH_EP=OFF \
        -DUSE_CUDA=OFF \
        -DBUILD_UNIT_TESTS=OFF \
        -DBUILD_EXAMPLES=OFF \
        -DBUILD_BENCHMARK=OFF \
        -DBOOST_ARCHIVE="$BOOST_ARCHIVE" \
        -DYLT_ARCHIVE="$YLT_ARCHIVE" \
        -DCMAKE_BUILD_TYPE="${CMAKE_BUILD_TYPE}" \
        -DENABLE_DEBUG_SYMBOLS="${ENABLE_DEBUG_SYMBOLS}" && \
    cmake --build build --target mooncake_conductor --parallel "${BUILD_JOBS}"

###############################################################################
# Stage 3: install runtime dependencies and the Conductor server
###############################################################################
FROM ubuntu:${UBUNTU_VERSION} AS runtime

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        ca-certificates \
        libcurl4 \
        libgoogle-glog0v6 \
        libibverbs1 \
        libjsoncpp25 \
        libssl3 \
        libyaml-cpp0.7 \
        libzmq5 \
        tini \
    && rm -rf /var/lib/apt/lists/*

ARG MOONCAKE_WORK_DIR
COPY --from=builder ${MOONCAKE_WORK_DIR}/build/mooncake-conductor/mooncake_conductor /usr/local/bin/mooncake_conductor
# asio_shared is built next to the server and is not part of any system package.
COPY --from=builder ${MOONCAKE_WORK_DIR}/build/mooncake-common/libasio.so /usr/local/lib/libasio.so
RUN ldconfig

# Fail the build instead of the container when a runtime library is missing.
RUN if ldd /usr/local/bin/mooncake_conductor | grep -q "not found"; then \
        ldd /usr/local/bin/mooncake_conductor >&2; \
        exit 1; \
    fi

ENV CONDUCTOR_LOG_LEVEL=info
EXPOSE 13333 13334

# Conductor reads CONDUCTOR_CONFIG_PATH and falls back to
# $HOME/.mooncake/conductor_config.json. Mount a configuration and set the
# variable at run time; without one the service starts with no registrations.
ENV HOME=/home/nonroot
RUN mkdir -p /home/nonroot && chown 65532:65532 /home/nonroot
WORKDIR /home/nonroot

USER 65532:65532

# tini as PID 1 to forward signals; Conductor stops on SIGINT or SIGTERM.
ENTRYPOINT ["tini", "-g", "--"]
CMD ["mooncake_conductor"]
