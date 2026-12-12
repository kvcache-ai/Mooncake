#pragma once

#include <memory>
#include <unordered_set>

#include "storage/distributed/kvcs/kvcs_driver.h"

namespace mooncake::test {

struct KvcsWatermarkDriverState {
    std::vector<ObjectKey> deleted_keys;
    bool fail_delete{false};
    std::unordered_set<ObjectKey> objects;
};

class KvcsWatermarkDriver final : public KvcsDriver {
   public:
    explicit KvcsWatermarkDriver(
        std::shared_ptr<KvcsWatermarkDriverState> state)
        : state_(std::move(state)) {}

    tl::expected<void, ErrorCode> Init() override { return {}; }
    uint64_t MaxValueSize() const override { return 4 * 1024 * 1024; }
    tl::expected<std::vector<KvcsMountpointStat>, ErrorCode>
    GetMountpointStats() override {
        return std::vector<KvcsMountpointStat>{{.index = 1,
                                                .id = "target-mp",
                                                .total_bytes = 100,
                                                .used_bytes = 95}};
    }
    KvcsIoResults BatchPut(std::span<const KvcsIoRequest> requests) override {
        return Errors(requests.size(), ErrorCode::NOT_SUPPORTED);
    }
    KvcsIoResults BatchGet(std::span<const KvcsIoRequest> requests) override {
        return Errors(requests.size(), ErrorCode::NOT_SUPPORTED);
    }
    KvcsIoResults BatchDelete(std::span<const ObjectKey> keys) override {
        KvcsIoResults results;
        results.reserve(keys.size());
        for (const auto& key : keys) {
            state_->deleted_keys.push_back(key);
            if (state_->fail_delete) {
                results.emplace_back(tl::make_unexpected(ErrorCode::RPC_FAIL));
            } else {
                state_->objects.erase(key);
                results.emplace_back();
            }
        }
        return results;
    }

   private:
    static KvcsIoResults Errors(size_t count, ErrorCode error) {
        return KvcsIoResults(count, tl::make_unexpected(error));
    }

    std::shared_ptr<KvcsWatermarkDriverState> state_;
};

}  // namespace mooncake::test
