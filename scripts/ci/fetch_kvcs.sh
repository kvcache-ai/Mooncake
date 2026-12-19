#!/usr/bin/env bash
set -euo pipefail

arch=$(uname -m)
fetch_sdk() {
    local archive="kvcs-sdk-$1-$arch.tar.gz" sha256
    case "$1-$arch" in
        0.6.0-x86_64) sha256=87d9ea69997bd359a14670ec4192fcd7ad95fe7a2638e4254becdfeb99f3e424 ;;
        0.6.0-aarch64) sha256=75a17418e1974d664bb6c0f2df1880075b1db7e756bd2be8d8517b8b70a47c16 ;;
        1.0.1-x86_64) sha256=25e7a95f74303558c7a46fcdb456e29c66594c733889593ccd6786b57652a05f ;;
        1.0.1-aarch64) sha256=a321d1685ad5db190a41933aab735bd5fdee60a7f5d9a60ceab5f4080e09b7ae ;;
        *) echo "Unsupported KVCS SDK: $archive" >&2; exit 1 ;;
    esac
    curl --retry 3 -fsSL "https://kvcachestore.oss-accelerate.aliyuncs.com/sdk/$archive" -o "$archive"
    echo "$sha256  $archive" | sha256sum --check
}

mkdir -p "$1"
cd "$1"
fetch_sdk 0.6.0
tar -xzOf "kvcs-sdk-0.6.0-$arch.tar.gz" kvcs-sdk-0.6.0/C/include/kvcs_capi.h > kvcs_capi.h
if [[ ${2:-} == --mock ]]; then
    fetch_sdk 1.0.1
    mkdir -p v1 fallback
    tar -xzOf "kvcs-sdk-1.0.1-$arch.tar.gz" kvcs-sdk-1.0.1/mock/lib/libkvcsmock.so.1.0.1 > v1/libkvcs.so.1
    tar -xzOf "kvcs-sdk-0.6.0-$arch.tar.gz" kvcs-sdk-0.6.0/mock/lib/libkvcsmock.so.0.6.0 > fallback/libkvcs.so.0
    ln -sf ../fallback/libkvcs.so.0 v1/libkvcs.so.0
    # A loadable library without KVCS symbols must fall back to .so.0.
    cc -shared -x c /dev/null -o fallback/libkvcs.so.1
fi
