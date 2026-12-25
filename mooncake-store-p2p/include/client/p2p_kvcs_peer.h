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

    P2PKvcsPeer(std::function<bool()> online, bool collect_metrics);
    P2PKvcsPeer(
        std::function<bool()> online, DriverFactory driver_factory,
        std::chrono::milliseconds write_timeout = std::chrono::seconds(30),
        bool collect_metrics = true);
    ~P2PKvcsPeer();

    EventConsumer* commit_consumer();
    void set_data_manager(DataManager* manager);
    [[nodiscard]] ErrorCode set_enabled(bool enabled);
    [[nodiscard]] bool is_enabled() const;
    [[nodiscard]] std::vector<tl::expected<bool, ErrorCode>> check_exists(
        const std::vector<std::string>& keys);
    [[nodiscard]] std::vector<tl::expected<uint64_t, ErrorCode>> lookup_sizes(
        const std::vector<std::string>& keys);
    [[nodiscard]] std::vector<tl::expected<ReadBuffer, ErrorCode>> read(
        const std::vector<std::string>& keys);
    void record_read_copy(std::chrono::steady_clock::duration copy_time);
    [[nodiscard]] std::string metrics() const;

   private:
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake
