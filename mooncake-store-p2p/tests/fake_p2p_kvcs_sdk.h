#pragma once

#include <array>
#include <condition_variable>
#include <cstdint>
#include <mutex>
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

struct FakeKvcsSdk {
    // Protects constructor and batch observations, and the batch gate.
    std::mutex mutex;
    std::condition_variable changed;
    int version_calls = 0;
    std::vector<KvcsConstructorConfig> configs;
    std::array<std::vector<int>, 3> batches;
    bool hold_batches = false;
};

}  // namespace mooncake::test

extern "C" mooncake::test::FakeKvcsSdk* p2p_kvcs_test_state();
