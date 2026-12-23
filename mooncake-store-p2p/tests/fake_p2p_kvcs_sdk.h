#pragma once

#include <array>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace mooncake::test {

enum BatchOp { kGet, kPut, kQuery };

struct KvcsConstructorConfig {
    int max_keys_per_batch;
    int64_t max_value_size;
    int get_workers;
    int set_workers;
    int simple_workers;

    bool operator==(const KvcsConstructorConfig&) const = default;
};

struct GetResponse {
    int status;
    size_t length;
};

struct FakeKvcsSdk {
    // Protects observations, configured responses and the batch gate.
    std::mutex mutex;
    std::condition_variable changed;
    int version_calls = 0;
    std::vector<KvcsConstructorConfig> configs;
    std::array<std::vector<int>, 3> batches;
    std::vector<std::vector<std::string>> query_keys;
    std::array<std::optional<int>, 3> batch_return;
    std::unordered_map<std::string, std::string> query_responses;
    std::unordered_map<std::string, GetResponse> get_responses;
    std::unordered_map<std::string, int> put_statuses;
    bool hold_batches = false;
};

}  // namespace mooncake::test

extern "C" mooncake::test::FakeKvcsSdk* p2p_kvcs_test_state();
