#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "conductor/zmq/event_type.h"

namespace mooncake::conductor {

struct StorePublisherStatus {
    std::string id;
    int64_t sequence = 0;
    std::string error;
};

StorePublisherStatus ReadStorePublisherStatus(
    const std::string& endpoint, std::chrono::milliseconds timeout);

struct StoreSnapshotPage {
    std::string publisher_id;
    int64_t sequence = 0;
    std::optional<uint64_t> next_cursor;
    zmq::MooncakeEventBatch batch;
};

// Reads consecutive pages of one tenant's snapshot from the Store admin API.
class StoreSnapshotReader {
   public:
    StoreSnapshotReader(std::string_view endpoint, const std::string& tenant,
                        std::chrono::milliseconds connect_timeout,
                        std::chrono::milliseconds request_timeout);

    // Start at cursor zero. A successful page either names the next cursor
    // or has an empty cursor when the snapshot is exhausted.
    std::string ReadPage(uint64_t cursor, StoreSnapshotPage& page) const;

   private:
    std::string url_prefix_;
    std::chrono::milliseconds connect_timeout_;
    std::chrono::milliseconds request_timeout_;
};

}  // namespace mooncake::conductor
