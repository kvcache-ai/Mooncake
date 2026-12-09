#!/bin/bash
# Copyright 2024 KVCache.AI
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

if [ "$#" -lt 2 ]; then
    echo "Usage: $0 BUILD_DIR TARGET_PATH [USE_ETCD=OFF] [USE_REDIS=OFF] [USE_HTTP=OFF] [USE_ETCD_LEGACY=OFF]"
    exit 1
fi

BUILD_DIR=$(cd "$1" && pwd)
TARGET=$(cd "$2" && pwd)
USE_ETCD=${3:-OFF}
USE_REDIS=${4:-OFF}
USE_HTTP=${5:-OFF}
USE_ETCD_LEGACY=${6:-OFF}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

# CGo compiler flags — point at the store_c.h header
CGO_CFLAGS="-I${REPO_ROOT}/mooncake-store/include"
CGO_CFLAGS+=" -I${REPO_ROOT}/mooncake-transfer-engine/include"

# CGo linker flags — link against mooncake_store, transfer_engine, and deps
# master_service.cpp (inside libmooncake_store.a) calls into LocalSsdManager,
# which lives in its own static archive under local_ssd/. It is built
# unconditionally and is a required dependency of mooncake_store, so link it
# inside the group where cyclic references resolve.
CGO_LDFLAGS="-L${BUILD_DIR}/mooncake-store/src"
CGO_LDFLAGS+=" -L${BUILD_DIR}/mooncake-store/src/cachelib_memory_allocator"
CGO_LDFLAGS+=" -L${BUILD_DIR}/mooncake-store/src/local_ssd"
CGO_LDFLAGS+=" -L${BUILD_DIR}/_deps/brpc_fast-build"
CGO_LDFLAGS+=" -L${BUILD_DIR}/_deps/brpc-build/output/lib"
CGO_LDFLAGS+=" -L${BUILD_DIR}/mooncake-transfer-engine/src"
CGO_LDFLAGS+=" -L${BUILD_DIR}/mooncake-transfer-engine/src/common/base"
CGO_LDFLAGS+=" -L${BUILD_DIR}/mooncake-common"
CGO_LDFLAGS+=" -L${BUILD_DIR}/mooncake-common/src"
CGO_LDFLAGS+=" -Wl,--start-group -lmooncake_store -lmooncake_store_master_proto -lbrpc_fast -lbrpc -lmooncake_local_ssd -lcachelib_memory_allocator -ltransfer_engine -lbase -lmooncake_common -Wl,--end-group"
CGO_LDFLAGS+=" -lasio -lxxhash -lyaml-cpp"
PROTOBUF_LIBS="$(pkg-config --libs protobuf 2>/dev/null || echo -lprotobuf)"
CGO_LDFLAGS+=" ${PROTOBUF_LIBS} -lssl -lcrypto -lz -lrt -ldl"
CGO_LDFLAGS+=" -lstdc++ -lnuma -lglog -lgflags -libverbs -lmlx5 -ljsoncpp -lzstd -lcurl -lm"

# OSS adapter request signing uses OpenSSL HMAC (EVP_sha256). Static archives
# carry no transitive deps, so the Go link needs libcrypto explicitly when the
# adapter was compiled in (CURL + OpenSSL found at CMake time).
if grep -q '^MOONCAKE_OSS_ADAPTER_ENABLED:INTERNAL=TRUE$' "${BUILD_DIR}/CMakeCache.txt" 2>/dev/null; then
    CGO_LDFLAGS+=" -lcrypto"
fi

if [ -d "/usr/local/cuda/lib64" ]; then
    CGO_LDFLAGS+=" -L/usr/local/cuda/lib64 -lcudart"
fi

CGO_LDFLAGS+=" -luring"

# KV events publisher (optional; linked when libzmq is installed).
if ldconfig -p 2>/dev/null | grep -q libzmq \
    || [ -f /usr/lib/x86_64-linux-gnu/libzmq.so ] \
    || [ -f /usr/lib/libzmq.so ]; then
    CGO_LDFLAGS+=" -lzmq"
fi

if [ "$USE_ETCD" = "ON" ]; then
    if [ "$USE_ETCD_LEGACY" = "ON" ]; then
        CGO_LDFLAGS+=" -letcd-cpp-api -lprotobuf -lgrpc++ -lgrpc"
    else
        CGO_LDFLAGS+=" -L${BUILD_DIR}/mooncake-common/etcd -letcd_wrapper"
    fi
fi

if [ "$USE_REDIS" = "ON" ]; then
    CGO_LDFLAGS+=" -lhiredis"
fi


export CGO_CFLAGS
export CGO_LDFLAGS
export CGO_ENABLED=1

cd "$SCRIPT_DIR"

echo "Building Mooncake Store Go example..."
echo "  CGO_CFLAGS=$CGO_CFLAGS"
echo "  CGO_LDFLAGS=$CGO_LDFLAGS"

go build -o "${TARGET}/mooncake-store-go-example" ./examples/basic/

echo "Mooncake Store Go bindings: build successful"
