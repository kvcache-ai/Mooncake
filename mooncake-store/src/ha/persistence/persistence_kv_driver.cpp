#include "ha/persistence/persistence_kv_driver.h"

namespace mooncake {
namespace ha {
namespace persistence {

PersistenceDriverRegistry& PersistenceDriverRegistry::Instance() {
    static PersistenceDriverRegistry instance;
    return instance;
}

bool PersistenceDriverRegistry::Register(std::string name, Factory factory) {
    if (name.empty() || !factory) {
        return false;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    return factories_.try_emplace(std::move(name), std::move(factory)).second;
}

bool PersistenceDriverRegistry::Has(std::string_view name) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return factories_.find(name) != factories_.end();
}

tl::expected<std::unique_ptr<PersistenceKvDriver>, ErrorCode>
PersistenceDriverRegistry::Create(std::string_view name,
                                  const DriverConfig& config) const {
    Factory factory;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = factories_.find(name);
        if (it == factories_.end()) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        factory = it->second;
    }
    return factory(config);
}

}  // namespace persistence
}  // namespace ha
}  // namespace mooncake
