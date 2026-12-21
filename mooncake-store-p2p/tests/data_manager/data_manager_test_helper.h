#pragma once

#include <cstddef>
#include <memory>

#include "client/data_manager_types.h"
#include "common/utils.h"
#include "transfer_engine.h"

// Load the dependencies above before opening DataManager for white-box tests.
#define private public
#include "client/data_manager.h"
#undef private

namespace mooncake {

// Only fixtures with an initialized transport can register tier memory.
inline tl::expected<std::unique_ptr<DataManager>, ErrorCode>
CreateDramDataManager(const std::shared_ptr<TransferEngine>& engine,
                      size_t capacity, bool register_memory = false) {
    DataManagerOptions options;
    auto& tier = options.tilers.emplace_back();
    tier.logical.tiler_id = generate_uuid();
    tier.logical.priority = 10;
    tier.logical.tags = {"fast", "local"};
    DramArenaConfig arena;
    arena.capacity_bytes = capacity;
    tier.pool = DramBlockPoolConfig{{arena}};
    options.local_transfer.mode = LocalTransferMode::MEMCPY;
    options.register_tiers_with_transfer_engine = register_memory;
    return DataManager::Create(options, engine, {});
}

}  // namespace mooncake
