#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>
#include <vector>

#include "client/data_manager_types.h"
#include "common/utils.h"
#include "transfer_engine.h"

// Load the dependencies above before opening DataManager for white-box tests.
#define private public
#include "client/data_manager.h"
#undef private

namespace mooncake {

class CommitEventRecorder final : public EventConsumer {
   public:
    Subscription subscription_info() const override {
        return {"test_commits", Subscription::mask_of(EventType::COMMIT)};
    }

    ConsumeResult consume(const BlockEvent& event, DeliveryMode) override {
        {
            std::lock_guard<std::mutex> lock(mu_);
            events_.push_back(event);
        }
        cv_.notify_all();
        return ConsumeResult::APPLIED;
    }

    bool wait_for_count(size_t count, std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(mu_);
        return cv_.wait_for(lock, timeout,
                            [&] { return events_.size() >= count; });
    }

    std::vector<BlockEvent> snapshot() const {
        std::lock_guard<std::mutex> lock(mu_);
        return events_;
    }

   private:
    mutable std::mutex mu_;
    std::condition_variable cv_;
    std::vector<BlockEvent> events_;
};

// Only fixtures with an initialized transport can register tier memory.
inline tl::expected<std::unique_ptr<DataManager>, ErrorCode>
CreateDramDataManager(const std::shared_ptr<TransferEngine>& engine,
                      size_t capacity, bool register_memory = false) {
    DataManagerOptions options;
    auto& tier = options.tilers.emplace_back();
    tier.logical.tiler_id = GenerateUuid();
    tier.logical.priority = 10;
    tier.logical.tags = {"fast", "local"};
    DramArenaConfig arena;
    arena.capacity_bytes = capacity;
    tier.pool = DramBlockPoolConfig{{arena}};
    options.local_transfer.mode = LocalTransferMode::MEMCPY;
    options.register_tiers_with_transfer_engine = register_memory;
    return DataManager::create(options, engine, {});
}

}  // namespace mooncake
