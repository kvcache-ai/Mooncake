#include "client/p2p_kvcs_driver.h"

#include <dlfcn.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <future>
#include <iterator>
#include <memory>
#include <mutex>
#include <numeric>
#include <string>
#include <vector>

#include "fake_p2p_kvcs_sdk.h"

namespace mooncake {
namespace {

using namespace std::chrono_literals;
using test::BatchOp;
using test::FakeKvcsSdk;
using test::KvcsConstructorConfig;

constexpr const char* kBatchVars[] = {
    "MOONCAKE_KVCS_MAX_KEYS_PER_BATCH", "MOONCAKE_KVCS_QUERY_KEYS_PER_BATCH",
    "MOONCAKE_KVCS_READ_KEYS_PER_BATCH", "MOONCAKE_KVCS_WRITE_KEYS_PER_BATCH"};
constexpr const char* kWorkerVars[] = {
    "MOONCAKE_KVCS_QUERY_WORKERS", "MOONCAKE_KVCS_IO_WORKERS",
    "MOONCAKE_KVCS_WRITE_WORKERS", "MOONCAKE_KVCS_GET_WORKERS",
    "MOONCAKE_KVCS_SET_WORKERS",   "MOONCAKE_KVCS_SIMPLE_WORKERS"};
constexpr int64_t kDataValueSize = 4 * 1024 * 1024;
const std::vector<ErrorCode> kSuccess{ErrorCode::OK};

std::vector<P2PKvcsIo> SplitObject(std::string& bytes) {
    return {{.root_key = "object",
             .object_size = bytes.size(),
             .chunk_size = 1,
             .slices = {{bytes.data(), bytes.size()}}}};
}

class P2PKvcsTuningTest : public ::testing::Test {
   protected:
    void SetUp() override {
        // This is a dedicated test process; clear inherited settings on every
        // case so shuffle and repeat work too.
        for (const char* name : kBatchVars)
            ASSERT_EQ(unsetenv(name), 0) << name;
        for (const char* name : kWorkerVars)
            ASSERT_EQ(unsetenv(name), 0) << name;
    }

    void TearDown() override {
        if (!sdk_) return;
        std::lock_guard lock(sdk_->mutex);
        sdk_->version_calls = 0;
        sdk_->configs.clear();
        for (auto& batch : sdk_->batches) batch.clear();
        sdk_->hold_batches = false;
    }

    static auto Create() {
        return P2PKvcsDriver::Create({.efc_socket = "/fake/kvcs.sock"});
    }

    void ObserveFake(int flags) {
        library_.reset(dlopen("libkvcs.so.1", RTLD_NOW | RTLD_LOCAL | flags));
        ASSERT_NE(library_, nullptr) << dlerror();
        auto state = reinterpret_cast<decltype(&p2p_kvcs_test_state)>(
            dlsym(library_.get(), "p2p_kvcs_test_state"));
        ASSERT_NE(state, nullptr) << dlerror();
        sdk_ = state();
    }

    void ExpectConfigs(KvcsConstructorConfig data,
                       KvcsConstructorConfig probe) {
        EXPECT_EQ(sdk_->configs, (std::vector{data, probe}));
    }

    void ExpectBatches(BatchOp op, const std::vector<int>& expected) {
        auto actual = sdk_->batches[op];
        std::sort(actual.begin(), actual.end());
        EXPECT_EQ(actual, expected);
    }

    void CheckOperations(P2PKvcsDriver& driver,
                         const std::vector<int>& read_batches,
                         const std::vector<int>& write_batches,
                         const std::vector<int>& query_batches) {
        auto parts = [](const auto& batches) {
            return std::accumulate(batches.begin(), batches.end(), size_t{0});
        };
        // Each operation submits one multipart object, with enough physical
        // keys to fill its window. Keep all three sets of calls in flight.
        std::string input(parts(write_batches), 'a');
        std::string output(parts(read_batches), '\0');
        const auto writes = SplitObject(input);
        const auto reads = SplitObject(output);
        const std::vector<P2PKvcsIo> queries{
            {.root_key = "object",
             .object_size = parts(query_batches),
             .chunk_size = 1,
             .slices = {}}};
        const auto wait_until = std::chrono::steady_clock::now() + 5s;
        const auto deadline = wait_until + 5s;
        {
            std::lock_guard lock(sdk_->mutex);
            sdk_->hold_batches = true;
        }
        auto probe = std::async(std::launch::async, [&] {
            return driver.Probe(queries, deadline);
        });
        bool queries_admitted;
        {
            // Query admission yields to foreground reads, so admit the query
            // batches before starting GET.
            std::unique_lock lock(sdk_->mutex);
            queries_admitted = sdk_->changed.wait_until(lock, wait_until, [&] {
                return sdk_->batches[BatchOp::kQuery].size() >=
                       query_batches.size();
            });
        }
        auto get = std::async(std::launch::async,
                              [&] { return driver.Get(reads, deadline); });
        auto put = std::async(std::launch::async,
                              [&] { return driver.Put(writes, deadline); });
        bool data_admitted;
        {
            std::unique_lock lock(sdk_->mutex);
            data_admitted = sdk_->changed.wait_until(lock, wait_until, [&] {
                return sdk_->batches[BatchOp::kGet].size() >=
                           read_batches.size() &&
                       sdk_->batches[BatchOp::kPut].size() >=
                           write_batches.size();
            });
            sdk_->hold_batches = false;
        }
        sdk_->changed.notify_all();
        EXPECT_TRUE(queries_admitted);
        EXPECT_TRUE(data_admitted);
        EXPECT_EQ(probe.get(), kSuccess);
        EXPECT_EQ(get.get(), kSuccess);
        EXPECT_EQ(put.get(), kSuccess);
        EXPECT_EQ(output, std::string(output.size(), 'x'));
        ExpectBatches(BatchOp::kGet, read_batches);
        ExpectBatches(BatchOp::kPut, write_batches);
        ExpectBatches(BatchOp::kQuery, query_batches);
    }

    void CheckDefaults() {
        auto driver = Create();
        ASSERT_TRUE(driver.has_value());
        ASSERT_NO_FATAL_FAILURE(ObserveFake(RTLD_NOLOAD));
        ExpectConfigs({64, kDataValueSize, 64, 32, 1}, {50, 32, 1, 1, 32});

        std::vector<int> read_batches(128, 1);
        std::vector<int> write_batches(32, 16);
        std::vector<int> query_batches(128, 50);
        write_batches.front() = 5;
        query_batches.front() = 3;
        CheckOperations(**driver, read_batches, write_batches, query_batches);
    }

    FakeKvcsSdk* sdk_ = nullptr;  // Borrowed from library_.

   private:
    struct CloseLibrary {
        void operator()(void* handle) const { dlclose(handle); }
    };
    std::unique_ptr<void, CloseLibrary> library_;
};

TEST_F(P2PKvcsTuningTest, UnsetSettingsUseDefaults) { CheckDefaults(); }

TEST_F(P2PKvcsTuningTest, EmptySettingsUseDefaults) {
    for (const char* name : kBatchVars)
        ASSERT_EQ(setenv(name, "", 1), 0) << name;
    for (const char* name : kWorkerVars)
        ASSERT_EQ(setenv(name, "", 1), 0) << name;
    CheckDefaults();
}

TEST_F(P2PKvcsTuningTest, OverridesConfigureSdkBatchesAndIndependentWindows) {
    const char* batch_values[] = {"57", "33", "57", "43"};
    const char* worker_values[] = {"4", "2", "3", "1", "2", "3"};
    for (size_t i = 0; i < std::size(kBatchVars); ++i) {
        ASSERT_EQ(setenv(kBatchVars[i], batch_values[i], 1), 0);
    }
    for (size_t i = 0; i < std::size(kWorkerVars); ++i) {
        ASSERT_EQ(setenv(kWorkerVars[i], worker_values[i], 1), 0);
    }
    auto driver = Create();
    ASSERT_TRUE(driver.has_value());
    ASSERT_NO_FATAL_FAILURE(ObserveFake(RTLD_NOLOAD));
    ExpectConfigs({57, kDataValueSize, 1, 2, 1}, {33, 32, 1, 1, 3});

    CheckOperations(**driver, {53, 57}, {24, 43, 43}, {11, 33, 33, 33});
}

TEST_F(P2PKvcsTuningTest, RejectsInvalidSettingsWithoutCallingSdk) {
    // Keep the fake loaded here so even a rejected Create that briefly opens
    // and closes the SDK cannot hide a version or constructor call.
    ASSERT_NO_FATAL_FAILURE(ObserveFake(0));
    auto reject = [&](const char* name, const char* value) {
        SCOPED_TRACE(name);
        SCOPED_TRACE(value);
        ASSERT_EQ(setenv(name, value, 1), 0);
        auto driver = Create();
        EXPECT_FALSE(driver.has_value());
        if (!driver.has_value())
            EXPECT_EQ(driver.error(), ErrorCode::INVALID_PARAMS);
        ASSERT_EQ(unsetenv(name), 0);
    };
    for (const char* name : kBatchVars) {
        reject(name, "0");
        reject(name, "65");
    }
    for (const char* name : kWorkerVars) {
        reject(name, "0");
        reject(name, "129");
    }
    for (const char* value : {"-1", " 1", "1x", "99999999999999999999"}) {
        reject(kBatchVars[0], value);
    }
    reject(kBatchVars[0], "49");  // The default query batch is 50.
    ASSERT_EQ(setenv(kBatchVars[0], "55", 1), 0);
    for (size_t i = 1; i < std::size(kBatchVars); ++i)
        reject(kBatchVars[i], "56");
    EXPECT_EQ(sdk_->version_calls, 0);
    EXPECT_TRUE(sdk_->configs.empty());
}

}  // namespace
}  // namespace mooncake
