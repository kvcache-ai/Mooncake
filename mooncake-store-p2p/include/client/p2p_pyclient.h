#pragma once

#include <string>
#include <memory>
#include <optional>
#include <vector>
#include <span>
#include <ylt/util/tl/expected.hpp>

#include "common/types.h"
#include "client_buffer.h"

namespace mooncake {

// Protocol structure for IPC registration
struct ShmRegisterRequest {
    uint64_t client_id_first;
    uint64_t client_id_second;
    uint64_t dummy_base_addr;
    uint64_t shm_size;
    bool is_local_buffer;
};

using WriteConfig = P2PWriteRouteConfig;
using ReadConfig = P2PReadRouteConfig;
using ObjectDescriptor = P2PRouteDescriptor;

// Python-specific wrapper class for client interface
class PyClient {
   public:
    virtual ~PyClient() = 0;

    virtual int InitAll(const std::string& protocol,
                        const std::string& device_name,
                        size_t mount_segment_size) = 0;

    virtual uint64_t AllocFromMemPool(size_t size) = 0;

    virtual DeploymentMode GetDeploymentMode() const = 0;

    virtual int Put(
        const std::string& key, std::span<const char> value,
        const std::optional<WriteConfig>& config = std::nullopt) = 0;

    virtual int RegisterBuffer(void* buffer, size_t size) = 0;

    virtual int UnregisterBuffer(void* buffer) = 0;

    virtual int64_t GetInto(
        const std::string& key, void* buffer, size_t size,
        const std::optional<ReadConfig>& config = std::nullopt) = 0;

    virtual std::vector<int64_t> BatchGetInto(
        const std::vector<std::string>& keys, const std::vector<void*>& buffers,
        const std::vector<size_t>& sizes,
        const std::optional<ReadConfig>& config = std::nullopt) = 0;

    virtual std::vector<int> BatchGetIntoMultiBuffers(
        const std::vector<std::string>& keys,
        const std::vector<std::vector<void*>>& all_buffers,
        const std::vector<std::vector<size_t>>& all_sizes,
        bool aggregate_same_segment_task,
        const std::optional<ReadConfig>& config = std::nullopt) = 0;

    virtual int PutFrom(
        const std::string& key, void* buffer, size_t size,
        const std::optional<WriteConfig>& config = std::nullopt) = 0;

    virtual int PutFromWithMetadata(
        const std::string& key, void* buffer, void* metadata_buffer,
        size_t size, size_t metadata_size,
        const std::optional<WriteConfig>& config = std::nullopt) = 0;

    virtual std::vector<int> BatchPutFrom(
        const std::vector<std::string>& keys, const std::vector<void*>& buffers,
        const std::vector<size_t>& sizes,
        const std::optional<WriteConfig>& config = std::nullopt) = 0;

    virtual std::vector<int> BatchPutFromMultiBuffers(
        const std::vector<std::string>& keys,
        const std::vector<std::vector<void*>>& all_buffers,
        const std::vector<std::vector<size_t>>& all_sizes,
        const std::optional<WriteConfig>& config = std::nullopt) = 0;

    virtual std::shared_ptr<BufferHandle> GetBuffer(
        const std::string& key,
        const std::optional<ReadConfig>& config = std::nullopt) = 0;

    virtual std::vector<std::shared_ptr<BufferHandle>> BatchGetBuffer(
        const std::vector<std::string>& keys,
        const std::optional<ReadConfig>& config = std::nullopt) = 0;

    virtual int PutParts(
        const std::string& key, std::vector<std::span<const char>> values,
        const std::optional<WriteConfig>& config = std::nullopt) = 0;

    virtual int PutBatch(
        const std::vector<std::string>& keys,
        const std::vector<std::span<const char>>& values,
        const std::optional<WriteConfig>& config = std::nullopt) = 0;

    [[nodiscard]] virtual std::string GetHostname() const = 0;

    virtual int Remove(const std::string& key, bool force = false) = 0;

    virtual long RemoveByRegex(const std::string& str, bool force = false) = 0;

    virtual long RemoveAll(bool force = false) = 0;

    virtual long RemoveAllLocal() = 0;

    virtual int RemoveLocal(const std::string& key) = 0;

    virtual int IsExist(const std::string& key) = 0;

    virtual std::vector<int> BatchIsExist(
        const std::vector<std::string>& keys) = 0;

    virtual int64_t GetSize(const std::string& key) = 0;

    virtual std::map<std::string, std::vector<ObjectDescriptor>>
    batch_get_replica_desc(const std::vector<std::string>& keys) = 0;
    virtual std::vector<ObjectDescriptor> get_replica_desc(
        const std::string& key) = 0;

    virtual int TearDownAll() = 0;

    virtual bool IsInitialized() const = 0;
};

inline PyClient::~PyClient() = default;

}  // namespace mooncake
