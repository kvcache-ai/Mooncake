ARG BASE_IMAGE=ubuntu:24.04
FROM ${BASE_IMAGE}

WORKDIR /opt/mooncake
ENV DEBIAN_FRONTEND=noninteractive
COPY dependencies.sh .
RUN bash dependencies.sh -y --skip-submodules && \
    apt-get install -y --no-install-recommends ca-certificates python3-dev

# Exercise the minimum supported SDK on the x86-64 CI runner.
ADD --checksum=sha256:05920493a8b41b557c4c1db1d2ff1873bc793fac3cd6dcc76fdb88d110e886b2 \
    https://kvcachestore.oss-cn-hangzhou.aliyuncs.com/packages/libkvcs_0.6.0_amd64.deb /tmp/libkvcs.deb
ADD --checksum=sha256:8ed627b662d59496d6bb2982123246cad2a9f5e01044fb99e8b8910156435d92 \
    https://kvcachestore.oss-cn-hangzhou.aliyuncs.com/packages/libkvcs-dev_0.6.0_amd64.deb /tmp/libkvcs-dev.deb
RUN dpkg -i /tmp/libkvcs*.deb && pkg-config --modversion kvcs

ARG BUILD_JOBS=4
RUN --mount=type=bind,target=/src \
    cmake -S /src -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
        -DMOONCAKE_RELEASE_OPT_LEVEL=0 -DENABLE_DEBUG_SYMBOLS=OFF \
        -DWITH_STORE_RUST=OFF -DBUILD_UNIT_TESTS=OFF -DBUILD_EXAMPLES=OFF && \
    cmake --build build --parallel "${BUILD_JOBS}" --target mooncake_master store && \
    cp build/mooncake-store/src/mooncake_master /usr/local/bin/ && \
    cp -r /src/python/mooncake . && \
    cp build/mooncake-integration/_store*.so build/mooncake-common/libasio.so mooncake/ && \
    rm -rf build
ENV LD_LIBRARY_PATH=/opt/mooncake/mooncake
