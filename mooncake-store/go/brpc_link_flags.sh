# Sourced by both the Go example build and integration tests.
# Only link archives that the selected CMake targets actually built.
brpc_libs=()
brpc_deps=""
for archive in \
    "${BUILD_DIR}/mooncake-store/src/libmooncake_store_master_proto.a" \
    "${BUILD_DIR}/_deps/brpc_fast-build/libbrpc_fast.a" \
    "${BUILD_DIR}/_deps/brpc-build/output/lib/libbrpc.a"; do
    if [[ -f "$archive" ]]; then
        library=${archive##*/lib}
        brpc_libs+=("-l${library%.a}")
    fi
done
brpc_group=(
    "-L${BUILD_DIR}/_deps/brpc_fast-build"
    "-L${BUILD_DIR}/_deps/brpc-build/output/lib"
    ${brpc_libs[@]+"${brpc_libs[@]}"}
)
if (( ${#brpc_libs[@]} > 0 )); then
    brpc_deps="$(pkg-config --libs protobuf 2>/dev/null || echo -lprotobuf) -lssl -lcrypto -lz -lrt -ldl"
fi
