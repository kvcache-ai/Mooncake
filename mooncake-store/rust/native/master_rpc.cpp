// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "master_rpc.h"

#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>
#include <ylt/reflection/member_value.hpp>

#include "client_service.h"
#include "master_client.h"

// Versioned, process-local bridge to the existing MasterClient. Both halves
// run on the same machine. Fields are packed in reflection order, with
// native-endian fixed-width scalars, u64 lengths, i32 enums and one-byte
// tags for bool, optional, expected and variant. No C++ layout or ownership
// crosses the ABI. The network protocol remains entirely in MasterClient.
// Keep the field layout in sync with rust/src/master.rs.
namespace mooncake::rust {
namespace {
static_assert(sizeof(size_t) == 8 && sizeof(long) == 8);
using Bytes = std::span<const uint8_t>;

template <typename T>
bool read(Bytes &bytes, T &value) {
    if constexpr (std::is_same_v<T, bool>) {
        if (bytes.empty() || bytes.front() > 1) return false;
        value = bytes.front() != 0;
        bytes = bytes.subspan(1);
    } else if constexpr (std::is_enum_v<T>) {
        int32_t raw;
        if (!read(bytes, raw) || !std::in_range<std::underlying_type_t<T>>(raw))
            return false;
        value = static_cast<T>(raw);
    } else if constexpr (std::is_arithmetic_v<T>) {
        if (bytes.size() < sizeof(T)) return false;
        std::memcpy(&value, bytes.data(), sizeof(T));
        bytes = bytes.subspan(sizeof(T));
    } else if constexpr (std::is_same_v<T, std::string>) {
        uint64_t n;
        if (!read(bytes, n) || n > bytes.size()) return false;
        value.assign(reinterpret_cast<const char *>(bytes.data()), n);
        bytes = bytes.subspan(n);
    } else if constexpr (requires { value.has_value(); }) {
        bool present;
        if (!read(bytes, present)) return false;
        return !present || read(bytes, value.emplace());
    } else if constexpr (requires { value.emplace_back(); }) {
        uint64_t n;
        if (!read(bytes, n) || n > bytes.size()) return false;
        for (uint64_t i = 0; i < n; ++i)
            if (!read(bytes, value.emplace_back())) return false;
    } else if constexpr (std::is_same_v<T, UUID>) {
        return read(bytes, value.first) && read(bytes, value.second);
    } else {
        return std::apply(
            [&](auto &...fields) { return (read(bytes, fields) && ...); },
            ylt::reflection::object_to_tuple(value));
    }
    return true;
}

template <typename T>
void write(std::string &out, const T &value) {
    if constexpr (std::is_same_v<T, bool>) {
        out.push_back(value ? 1 : 0);
    } else if constexpr (std::is_enum_v<T>) {
        write(out, static_cast<int32_t>(value));
    } else if constexpr (std::is_arithmetic_v<T>) {
        out.append(reinterpret_cast<const char *>(&value), sizeof(T));
    } else if constexpr (std::is_same_v<T, std::string>) {
        write(out, uint64_t(value.size()));
        out.append(value);
    } else if constexpr (std::is_same_v<T, GetStorageConfigResponse>) {
        // Keep the three-field Rust bridge stable. The extra wire field is
        // used only by the native client's graceful unmount.
        write(out, value.fsdir);
        write(out, value.enable_disk_eviction);
        write(out, value.quota_bytes);
    } else if constexpr (std::is_same_v<T, QueryResult>) {
        // BatchQueryReadOnly grants no lease. Never serialize the local clock.
        write(out, value.replicas);
        write(out, value.object_checksum);
    } else if constexpr (requires { value.error(); }) {
        write(out, value.has_value());
        if (!value) {
            write(out, value.error());
        } else if constexpr (!std::is_void_v<typename T::value_type>) {
            write(out, *value);
        }
    } else if constexpr (requires { value.has_value(); }) {
        write(out, value.has_value());
        if (value) write(out, *value);
    } else if constexpr (requires { value.index(); }) {
        out.push_back(static_cast<char>(value.index()));
        std::visit([&](const auto &item) { write(out, item); }, value);
    } else if constexpr (requires {
                             value.first;
                             value.second;
                         }) {
        write(out, value.first);
        write(out, value.second);
    } else if constexpr (requires {
                             value.begin();
                             value.size();
                         }) {
        write(out, uint64_t(value.size()));
        for (const auto &item : value) write(out, item);
    } else {
        std::apply([&](const auto &...fields) { (write(out, fields), ...); },
                   ylt::reflection::object_to_tuple(value));
    }
}

int copyResult(const std::string &out, mooncake_rpc_buffer_t buffer,
               void *context) {
    if (!out.empty()) {
        auto *dst = buffer(context, out.size());
        if (!dst) return toInt(ErrorCode::BUFFER_OVERFLOW);
        std::memcpy(dst, out.data(), out.size());
    }
    return 0;
}

struct Call {
    MasterClient &master;
    Bytes args;
    mooncake_rpc_buffer_t buffer;
    void *context;

    template <typename R, typename... Args>
    int invoke(R (MasterClient::*fn)(Args...)) {
        std::tuple<std::decay_t<Args>...> values{};
        if (!std::apply([&](auto &...x) { return (read(args, x) && ...); },
                        values) ||
            !args.empty())
            return toInt(ErrorCode::INVALID_PARAMS);

        auto result =
            std::apply([&](auto &...x) { return (master.*fn)(x...); }, values);
        std::string out;
        if constexpr (requires { result.error(); }) {
            if (!result) return toInt(result.error());
            if constexpr (!std::is_void_v<typename R::value_type>)
                write(out, *result);
        } else {
            // A batch can contain a different error at each position.
            write(out, result);
        }
        return copyResult(out, buffer, context);
    }
};

template <typename... Args>
struct Select {
    template <typename R>
    static auto method(R (MasterClient::*fn)(Args...)) {
        return fn;
    }
};

int invokeMasterRpc(MasterClient &master, std::string_view method, Bytes args,
                    mooncake_rpc_buffer_t buffer, void *context) {
    Call call{master, args, buffer, context};
#define RPC(name) \
    if (method == #name) return call.invoke(&MasterClient::name)
#define OVERLOAD(op, name, ...) \
    if (method == #op)          \
    return call.invoke(Select<__VA_ARGS__>::method(&MasterClient::name))

    RPC(PublishGatherEndpoint);
    RPC(ResolveGatherEndpoint);
    RPC(EngramControl);
    RPC(ExistKey);
    RPC(ProbeKey);
    RPC(BatchExistKey);
    RPC(BatchProbeKey);
    RPC(CalcCacheStats);
    RPC(BatchQueryIp);
    RPC(BatchReplicaClear);
    OVERLOAD(GetReplicaList, GetReplicaList, const std::string &);
    OVERLOAD(GetReplicaListForTenant, GetReplicaList, const std::string &,
             const std::string &);
    RPC(GetReplicaListByRegex);
    OVERLOAD(BatchGetReplicaList, BatchGetReplicaList,
             const std::vector<std::string> &);
    OVERLOAD(BatchGetReplicaListForTenant, BatchGetReplicaList,
             const std::vector<std::string> &, const std::string &);
    OVERLOAD(GetReplicaListReadOnly, GetReplicaListReadOnly,
             const std::string &);
    OVERLOAD(GetReplicaListReadOnlyForTenant, GetReplicaListReadOnly,
             const std::string &, const std::string &);
    OVERLOAD(BatchGetReplicaListReadOnly, BatchGetReplicaListReadOnly,
             const std::vector<std::string> &);
    OVERLOAD(BatchGetReplicaListReadOnlyForTenant, BatchGetReplicaListReadOnly,
             const std::vector<std::string> &, const std::string &);
    RPC(PutStart);
    RPC(BatchPutStart);
    RPC(ValidateColdWrite);
    RPC(FinishColdWrite);
    RPC(ReattachColdWrite);
    RPC(PutEnd);
    RPC(BatchPutEnd);
    RPC(PutRevoke);
    RPC(BatchPutRevoke);
    RPC(UpsertStart);
    RPC(BatchUpsertStart);
    RPC(UpsertEnd);
    RPC(BatchUpsertEnd);
    RPC(UpsertRevoke);
    RPC(BatchUpsertRevoke);
    RPC(Remove);
    RPC(RemoveByPrefixes);
    RPC(RemoveByRegex);
    RPC(RemoveAll);
    RPC(BatchUpdateSoftPin);
    RPC(BatchRemove);
    RPC(MountSegment);
    RPC(MountNoFSegment);
    RPC(ReMountSegment);
    RPC(ReMountNoFSegment);
    RPC(UnmountSegment);
    RPC(GracefulUnmountSegment);
    RPC(UnmountNoFSegment);
    RPC(GetAllNoFSegments);
    RPC(GetNoFSegmentsByName);
    RPC(GetFsdir);
    RPC(QuerySegmentStatusById);
    RPC(GetStorageConfig);
    RPC(Ping);
    RPC(MountLocalDiskSegment);
    RPC(UnmountLocalDiskSegment);
    RPC(OffloadObjectHeartbeat);
    RPC(PollRemoveAll);
    RPC(BeginWeightImport);
    RPC(CommitWeightImport);
    RPC(AbortWeightImport);
    RPC(GetWeightRevision);
    RPC(ListWeightRevisions);
    RPC(UpdateWeightPolicy);
    RPC(AcquireWeightRevisionLease);
    RPC(RenewWeightRevisionLease);
    RPC(ReleaseWeightRevisionLease);
    RPC(StartWeightResidencyOperation);
    RPC(QueryWeightOperation);
    RPC(DeleteWeightRevision);
    RPC(ReportSsdCapacity);
    OVERLOAD(NotifyOffloadSuccess, NotifyOffloadSuccess, const UUID &,
             const std::vector<std::string> &,
             const std::vector<StorageObjectMetadata> &);
    OVERLOAD(NotifyOffloadSuccessForTasks, NotifyOffloadSuccess, const UUID &,
             const std::vector<OffloadTaskItem> &,
             const std::vector<StorageObjectMetadata> &);
    RPC(PromotionObjectHeartbeat);
    RPC(RegisterPrefetchTask);
    OVERLOAD(PromotionAllocStart, PromotionAllocStart, const UUID &,
             const std::string &, uint64_t, const std::vector<std::string> &);
    OVERLOAD(PromotionAllocStartForTenant, PromotionAllocStart, const UUID &,
             const std::string &, const std::string &, uint64_t,
             const std::vector<std::string> &);
    OVERLOAD(NotifyPromotionFailure, NotifyPromotionFailure, const UUID &,
             const std::string &);
    OVERLOAD(NotifyPromotionFailureForTenant, NotifyPromotionFailure,
             const UUID &, const std::string &, const std::string &);
    OVERLOAD(NotifyPromotionSuccess, NotifyPromotionSuccess, const UUID &,
             const std::string &);
    OVERLOAD(NotifyPromotionSuccessForTenant, NotifyPromotionSuccess,
             const UUID &, const std::string &, const std::string &);
    OVERLOAD(CopyStart, CopyStart, const std::string &, const std::string &,
             const std::vector<std::string> &);
    OVERLOAD(CopyStartForTenant, CopyStart, const std::string &,
             const std::string &, const std::string &,
             const std::vector<std::string> &);
    RPC(DynamicReplicaCopyStart);
    OVERLOAD(CopyEnd, CopyEnd, const std::string &);
    OVERLOAD(CopyEndForTenant, CopyEnd, const std::string &,
             const std::string &);
    RPC(DynamicReplicaCopyEnd);
    OVERLOAD(CopyRevoke, CopyRevoke, const std::string &);
    OVERLOAD(CopyRevokeForTenant, CopyRevoke, const std::string &,
             const std::string &);
    RPC(DynamicReplicaCopyRevoke);
    OVERLOAD(MoveStart, MoveStart, const std::string &, const std::string &,
             const std::string &);
    OVERLOAD(MoveStartForTenant, MoveStart, const std::string &,
             const std::string &, const std::string &, const std::string &);
    OVERLOAD(MoveEnd, MoveEnd, const std::string &);
    OVERLOAD(MoveEndForTenant, MoveEnd, const std::string &,
             const std::string &);
    OVERLOAD(MoveRevoke, MoveRevoke, const std::string &);
    OVERLOAD(MoveRevokeForTenant, MoveRevoke, const std::string &,
             const std::string &);
    OVERLOAD(CreateCopyTask, CreateCopyTask, const std::string &,
             const std::vector<std::string> &);
    OVERLOAD(CreateCopyTaskForTenant, CreateCopyTask, const std::string &,
             const std::string &, const std::vector<std::string> &);
    OVERLOAD(CreateMoveTask, CreateMoveTask, const std::string &,
             const std::string &, const std::string &);
    OVERLOAD(CreateMoveTaskForTenant, CreateMoveTask, const std::string &,
             const std::string &, const std::string &, const std::string &);
    RPC(QueryTask);
    RPC(CancelTask);
    RPC(IsTaskCancellationRequested);
    RPC(ListTasks);
    RPC(CreateDrainJob);
    RPC(CreateTimedDrainJob);
    RPC(QueryDrainJob);
    RPC(ListDrainJobs);
    RPC(CancelDrainJob);
    RPC(FetchTasks);
    RPC(MarkTaskToComplete);
    RPC(InvalidateSharedKv);
    OVERLOAD(EvictDiskReplica, EvictDiskReplica, const std::string &,
             ReplicaType);
    OVERLOAD(EvictDiskReplicaForTenant, EvictDiskReplica, const std::string &,
             const std::string &, ReplicaType);
    RPC(EvictDiskReplicaIfCurrent);
    OVERLOAD(BatchEvictDiskReplica, BatchEvictDiskReplica,
             const std::vector<std::string> &, ReplicaType);
    OVERLOAD(BatchEvictDiskReplicaForTenant, BatchEvictDiskReplica,
             const std::vector<std::string> &, const std::string &,
             ReplicaType);
#undef OVERLOAD
#undef RPC
    return toInt(ErrorCode::RPC_NOT_SUPPORTED);
}

int callMaster(void *handle, const char *method, const uint8_t *args,
               size_t size, mooncake_rpc_buffer_t buffer, void *context) {
    if (!handle || !method || (size && !args) || !buffer)
        return toInt(ErrorCode::INVALID_PARAMS);
    try {
        return invokeMasterRpc(*static_cast<MasterClient *>(handle), method,
                               {args, size}, buffer, context);
    } catch (...) {
        return toInt(ErrorCode::INTERNAL_ERROR);
    }
}

using RpcOnlyStore = std::shared_ptr<Client>;

int batchQueryReadOnly(void *handle, const char *tenant, const uint8_t *keys,
                       size_t size, mooncake_rpc_buffer_t buffer,
                       void *context) {
    if (!handle || !keys || !buffer) return toInt(ErrorCode::INVALID_PARAMS);
    try {
        Bytes args{keys, size};
        std::vector<std::string> objects;
        if (!read(args, objects) || !args.empty())
            return toInt(ErrorCode::INVALID_PARAMS);
        const auto &client = *static_cast<RpcOnlyStore *>(handle);
        auto results = tenant ? client->BatchQueryReadOnly(objects, tenant)
                              : client->BatchQueryReadOnly(objects);
        std::string out;
        write(out, results);
        return copyResult(out, buffer, context);
    } catch (...) {
        return toInt(ErrorCode::INTERNAL_ERROR);
    }
}

void destroyRpcOnlyStore(void *handle) {
    delete static_cast<RpcOnlyStore *>(handle);
}

void destroyMaster(void *handle) { delete static_cast<MasterClient *>(handle); }
}  // namespace
}  // namespace mooncake::rust

extern "C" int mooncake_store_master_connect_v1(const char *address,
                                                const char *tenant,
                                                const uint64_t *client_id,
                                                mooncake_master_client_t *out) {
    using mooncake::ErrorCode;
    if (!out || !address || !*address || !tenant)
        return toInt(ErrorCode::INVALID_PARAMS);
    try {
        const auto id = client_id ? mooncake::UUID{client_id[0], client_id[1]}
                                  : mooncake::generate_uuid();
        auto client =
            std::make_unique<mooncake::MasterClient>(id, nullptr, tenant);
        const auto status = client->Connect(address);
        if (status != ErrorCode::OK) return toInt(status);
        *out = {client.release(),
                {id.first, id.second},
                mooncake::rust::callMaster,
                mooncake::rust::destroyMaster};
        return 0;
    } catch (...) {
        return toInt(ErrorCode::INTERNAL_ERROR);
    }
}

extern "C" int mooncake_store_rpc_only_connect_v1(
    const char *address, const char *tenant, mooncake_rpc_only_store_t *out) {
    using mooncake::ErrorCode;
    if (!out || !address || !*address || !tenant)
        return toInt(ErrorCode::INVALID_PARAMS);
    try {
        // Client owns leader discovery and monitoring. This protocol never
        // advertises a local transfer endpoint or mounts a segment.
        auto client = mooncake::Client::Create("127.0.0.1", "P2PHANDSHAKE",
                                               "rpc_only", std::nullopt,
                                               address, nullptr, {}, tenant);
        if (!client) return toInt(ErrorCode::RPC_FAIL);
        *out = {new mooncake::rust::RpcOnlyStore(std::move(*client)),
                mooncake::rust::batchQueryReadOnly,
                mooncake::rust::destroyRpcOnlyStore};
        return 0;
    } catch (...) {
        return toInt(ErrorCode::INTERNAL_ERROR);
    }
}
