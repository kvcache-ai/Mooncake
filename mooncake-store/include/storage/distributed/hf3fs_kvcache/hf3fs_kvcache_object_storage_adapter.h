#pragma once

#include <memory>
#include <string>

#include "storage/distributed/hf3fs_kvcache/hf3fs_kvcache_driver.h"
#include "storage/distributed/object_storage_adapter.h"

namespace mooncake {

inline constexpr char kHf3fsKvCacheAdapterName[] = "hf3fs-kvcache";

// Key-native DFS adapter for the 3FS vnext KVCache client. Mooncake logical
// keys are the blob keys. Tests inject a driver. Production creates one.
class Hf3fsKvCacheObjectStorageAdapter final : public ObjectStorageAdapter {
   public:
    explicit Hf3fsKvCacheObjectStorageAdapter(Hf3fsKvCacheOptions options);
    Hf3fsKvCacheObjectStorageAdapter(
        std::unique_ptr<Hf3fsKvCacheDriver> driver,
        Hf3fsKvCacheOptions options);
    ~Hf3fsKvCacheObjectStorageAdapter() override;

    tl::expected<void, ErrorCode> Put(const std::string& logical_key,
                                      std::span<const char> data) override;
    tl::expected<void, ErrorCode> PutV(const std::string& logical_key,
                                       const iovec* iov,
                                       int iovcnt) override;
    std::vector<tl::expected<void, ErrorCode>> PutBatch(
        const std::vector<ObjectPutRequest>& requests) override;
    tl::expected<size_t, ErrorCode> Get(const std::string& logical_key,
                                        void* buf, size_t len) override;
    std::vector<tl::expected<size_t, ErrorCode>> GetBatch(
        const std::vector<ObjectGetRequest>& requests) override;
    tl::expected<bool, ErrorCode> Exists(
        const std::string& logical_key) override;
    tl::expected<void, ErrorCode> Delete(
        const std::string& logical_key) override;
    ObjectStorageIoResults DeleteBatch(
        std::span<const std::string> logical_keys) override;
    tl::expected<std::vector<KeyInfo>, ErrorCode> ListKeys() override;
    tl::expected<void, ErrorCode> Init() override;
    const char* GetName() const override {
        return kHf3fsKvCacheAdapterName;
    }

   private:
    Hf3fsKvCacheOptions options_;
    std::unique_ptr<Hf3fsKvCacheDriver> driver_;
    bool initialized_ = false;
};

}  // namespace mooncake
