#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "common/types.h"

namespace mooncake {

class DataManager;
class EventConsumer;
class P2PKvcsDriver;
struct P2PKvcsDriverConfig;

class P2PKvcsPeer {
    struct Impl;

   public:
    using DriverFactory =
        std::function<tl::expected<std::unique_ptr<P2PKvcsDriver>, ErrorCode>(
            const P2PKvcsDriverConfig&)>;
    using ReadBuffer = std::shared_ptr<const std::vector<std::byte>>;

    explicit P2PKvcsPeer(std::function<bool()> online);
    P2PKvcsPeer(
        std::function<bool()> online, DriverFactory driver_factory,
        std::chrono::milliseconds write_timeout = std::chrono::seconds(30));
    ~P2PKvcsPeer();

    EventConsumer* CommitConsumer();
    void SetDataManager(DataManager* manager);
    [[nodiscard]] ErrorCode SetEnabled(bool enabled);
    [[nodiscard]] bool IsEnabled() const;
    [[nodiscard]] std::vector<tl::expected<bool, ErrorCode>> CheckExists(
        const std::vector<std::string>& keys);
    [[nodiscard]] std::vector<tl::expected<uint64_t, ErrorCode>> LookupSizes(
        const std::vector<std::string>& keys);
    [[nodiscard]] std::vector<tl::expected<ReadBuffer, ErrorCode>> Read(
        const std::vector<std::string>& keys);
    void RecordReadCopy(std::chrono::steady_clock::duration lock_wait,
                        std::chrono::steady_clock::duration copy_time);
    [[nodiscard]] std::string Metrics() const;

   private:
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake
