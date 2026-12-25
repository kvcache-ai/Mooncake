#include "client/p2p_kvcs_driver.h"

#include <dlfcn.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <future>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <string>
#include <utility>
#include <vector>

#include "fake_p2p_kvcs_sdk.h"

namespace mooncake {
namespace {

using namespace std::chrono_literals;
using test::BatchOp;
using test::FakeKvcsSdk;
using test::KvcsConstructorConfig;
using Clock = std::chrono::steady_clock;
using DriverOp = P2PKvcsDriver::DriverOp;
using DriverPhase = P2PKvcsDriver::DriverPhase;

class LatencyRecorder final : public P2PKvcsDriver::LatencyObserver {
   public:
    void ObserveDriverLatency(DriverOp op, DriverPhase phase,
                              Clock::duration elapsed) noexcept override {
        std::lock_guard lock(mutex_);
        auto& sample =
            samples_[static_cast<size_t>(op)][static_cast<size_t>(phase)];
        ++sample.count;
        sample.max = std::max(sample.max, elapsed);
    }

    std::array<size_t, 4> Counts(DriverOp op) {
        std::lock_guard lock(mutex_);
        const auto& phases = samples_[static_cast<size_t>(op)];
        return {phases[0].count, phases[1].count, phases[2].count,
                phases[3].count};
    }

    Clock::duration MaxElapsed(DriverOp op, DriverPhase phase) {
        std::lock_guard lock(mutex_);
        return samples_[static_cast<size_t>(op)][static_cast<size_t>(phase)]
            .max;
    }

   private:
    struct Sample {
        size_t count = 0;
        Clock::duration max{};
    };

    std::mutex mutex_;
    std::array<std::array<Sample, 4>, 3> samples_{};
};

constexpr const char* kBatchVars[] = {
    "MOONCAKE_KVCS_MAX_KEYS_PER_BATCH", "MOONCAKE_KVCS_QUERY_KEYS_PER_BATCH",
    "MOONCAKE_KVCS_READ_KEYS_PER_BATCH", "MOONCAKE_KVCS_WRITE_KEYS_PER_BATCH"};
constexpr const char* kWorkerVars[] = {
    "MOONCAKE_KVCS_QUERY_WORKERS", "MOONCAKE_KVCS_IO_WORKERS",
    "MOONCAKE_KVCS_WRITE_WORKERS", "MOONCAKE_KVCS_GET_WORKERS",
    "MOONCAKE_KVCS_SET_WORKERS",   "MOONCAKE_KVCS_SIMPLE_WORKERS"};
constexpr int64_t kDataValueSize = 4 * 1024 * 1024;
using QueryResult = ErrorCode;
const std::vector<ErrorCode> kSuccess{ErrorCode::OK};
const std::vector<ErrorCode> kExpired{ErrorCode::RPC_FAIL};
const std::vector<ErrorCode> kSdkReadTimeout{ErrorCode::OPERATION_TIMEOUT};
const std::vector<ErrorCode> kSdkPutTimeout{ErrorCode::TRANSFER_FAIL};
constexpr auto kUnknown = ErrorCode::RPC_FAIL;
constexpr auto kNotFound = ErrorCode::OBJECT_NOT_FOUND;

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
        sdk_->query_keys.clear();
        sdk_->batch_return = {};
        sdk_->query_responses.clear();
        sdk_->get_responses.clear();
        sdk_->put_statuses.clear();
        sdk_->hold_batches = false;
    }

    static auto Create(
        std::shared_ptr<P2PKvcsDriver::LatencyObserver> latency = {}) {
        return P2PKvcsDriver::Create({.efc_socket = "/fake/kvcs.sock"},
                                     std::move(latency));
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
                       KvcsConstructorConfig query) {
        EXPECT_EQ(sdk_->configs, (std::vector{data, query}));
    }

    void ExpectBatches(BatchOp op, const std::vector<int>& expected) {
        auto actual = sdk_->batches[op];
        std::sort(actual.begin(), actual.end());
        EXPECT_EQ(actual, expected);
    }

    void HoldBatches(bool hold) {
        {
            std::lock_guard lock(sdk_->mutex);
            sdk_->hold_batches = hold;
        }
        if (!hold) sdk_->changed.notify_all();
    }

    bool WaitForBatches(BatchOp op, size_t count,
                        P2PKvcsDriver::Deadline deadline) {
        std::unique_lock lock(sdk_->mutex);
        return sdk_->changed.wait_until(
            lock, deadline, [&] { return sdk_->batches[op].size() >= count; });
    }

    void UseSingleWorkerWindows() {
        for (size_t i = 0; i < 3; ++i) {
            ASSERT_EQ(setenv(kWorkerVars[i], "1", 1), 0) << kWorkerVars[i];
        }
    }

    void CheckOperations(P2PKvcsDriver& driver,
                         const std::vector<int>& read_batches,
                         const std::vector<int>& write_batches,
                         const std::vector<int>& query_batches) {
        auto parts = [](const auto& batches) {
            return std::accumulate(batches.begin(), batches.end(), size_t{0});
        };
        // Use enough physical keys to fill each window. Keep all three
        // operations in flight at once.
        std::string input(parts(write_batches), 'a');
        std::string output(parts(read_batches), '\0');
        const auto writes = SplitObject(input);
        const auto reads = SplitObject(output);
        const std::vector<std::string> queries(parts(query_batches), "key");
        const auto wait_until = std::chrono::steady_clock::now() + 5s;
        const auto deadline = wait_until + 5s;
        HoldBatches(true);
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
        }
        auto query = std::async(std::launch::async, [&] {
            return driver.Query(queries, deadline);
        });
        const bool queries_admitted =
            WaitForBatches(BatchOp::kQuery, query_batches.size(), wait_until);
        HoldBatches(false);
        EXPECT_TRUE(queries_admitted);
        EXPECT_TRUE(data_admitted);
        EXPECT_EQ(query.get(),
                  std::vector<QueryResult>(queries.size(), ErrorCode::OK));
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
        ExpectConfigs({64, kDataValueSize, 64, 4, 1}, {50, 32, 1, 1, 32});

        std::vector<int> read_batches(128, 1);
        std::vector<int> write_batches(4, 16);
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

TEST_F(P2PKvcsTuningTest, QueryReportsPresenceWithNoSizes) {
    ASSERT_NO_FATAL_FAILURE(UseSingleWorkerWindows());
    ASSERT_EQ(setenv("MOONCAKE_KVCS_QUERY_KEYS_PER_BATCH", "4", 1), 0);
    auto driver = Create();
    ASSERT_TRUE(driver.has_value());
    ASSERT_NO_FATAL_FAILURE(ObserveFake(RTLD_NOLOAD));
    const std::string max_key(256, 'k');
    sdk_->query_responses = {{"absent", "not_found"},
                             {"incomplete", "invalid_argument"},
                             {"error", "unavailable"},
                             {"unknown", "not_found_suffix"}};
    const auto result = (*driver)->Query(
        {"object.part_1", "", "root", "absent", "incomplete", "error", "other",
         std::string(257, 'k'), std::string("a\0b", 3), "unknown", max_key,
         "object.part_1"},
        std::chrono::steady_clock::now() + 5s);
    EXPECT_EQ(result,
              (std::vector<QueryResult>{
                  ErrorCode::OK, kUnknown, ErrorCode::OK, kNotFound,
                  ErrorCode::INVALID_KEY, kUnknown, ErrorCode::OK, kUnknown,
                  kUnknown, kUnknown, ErrorCode::OK, ErrorCode::OK}));
    EXPECT_EQ(sdk_->query_keys,
              (std::vector<std::vector<std::string>>{
                  {"object.part_1", "root", "absent", "incomplete"},
                  {"error", "other", "unknown", max_key},
                  {"object.part_1"}}));
}

TEST_F(P2PKvcsTuningTest, QueryRejectsPartialAndFailedBatches) {
    ASSERT_NO_FATAL_FAILURE(UseSingleWorkerWindows());
    auto driver = Create();
    ASSERT_TRUE(driver.has_value());
    ASSERT_NO_FATAL_FAILURE(ObserveFake(RTLD_NOLOAD));
    sdk_->query_responses = {{"absent", "not_found"}};
    for (int rc : {1, -EINVAL}) {
        sdk_->batch_return[BatchOp::kQuery] = rc;
        EXPECT_EQ((*driver)->Query({"absent", "hit"},
                                   std::chrono::steady_clock::now() + 5s),
                  std::vector<QueryResult>(2, kUnknown));
    }
    sdk_->batch_return[BatchOp::kQuery] = -ETIMEDOUT;
    EXPECT_EQ((*driver)->Query({"absent", "hit"},
                               std::chrono::steady_clock::now() + 5s),
              std::vector<QueryResult>(2, ErrorCode::OPERATION_TIMEOUT));
    (*driver)->StopAdmission();
    EXPECT_EQ(
        (*driver)->Query({"absent"}, std::chrono::steady_clock::now() + 5s),
        std::vector<QueryResult>(1, kUnknown));
    ExpectBatches(BatchOp::kQuery, {2, 2, 2});
}

TEST_F(P2PKvcsTuningTest, QueryWindowIsSharedAcrossCallers) {
    ASSERT_NO_FATAL_FAILURE(UseSingleWorkerWindows());
    ASSERT_EQ(setenv("MOONCAKE_KVCS_QUERY_WORKERS", "2", 1), 0);
    auto latency = std::make_shared<LatencyRecorder>();
    auto driver = Create(latency);
    ASSERT_TRUE(driver.has_value());
    ASSERT_NO_FATAL_FAILURE(ObserveFake(RTLD_NOLOAD));
    const auto wait_until = Clock::now() + 5s;
    const auto deadline = wait_until + 4s;
    HoldBatches(true);
    auto start = [&](std::string key) {
        return std::async(std::launch::async, [&, key] {
            return (*driver)->Query({key}, deadline);
        });
    };
    auto first = start("first");
    auto second = start("second");
    const bool admitted = WaitForBatches(BatchOp::kQuery, 2, wait_until);
    const auto held_since = Clock::now();
    auto rejected = std::async(std::launch::async, [&] {
        return (*driver)->Query({"third"}, Clock::now() + 100ms);
    });
    EXPECT_EQ(rejected.wait_for(2s), std::future_status::ready);
    EXPECT_EQ(latency->Counts(
                  DriverOp::kQuery)[static_cast<size_t>(DriverPhase::kSdkCall)],
              0U);
    const auto held_for = Clock::now() - held_since;
    HoldBatches(false);
    EXPECT_TRUE(admitted);
    EXPECT_EQ(first.get(), kSuccess);
    EXPECT_EQ(second.get(), kSuccess);
    EXPECT_EQ(rejected.get(), kExpired);
    ExpectBatches(BatchOp::kQuery, {1, 1});
    // Expiry in the shared slot wait is observed without a dequeue or SDK call.
    EXPECT_EQ(latency->Counts(DriverOp::kQuery),
              (std::array<size_t, 4>{3, 2, 2, 0}));
    EXPECT_GT(latency->MaxElapsed(DriverOp::kQuery, DriverPhase::kSlotWait),
              Clock::duration::zero());
    EXPECT_GE(latency->MaxElapsed(DriverOp::kQuery, DriverPhase::kSdkCall),
              held_for);
    EXPECT_EQ(start("third").get(), kSuccess);
    ExpectBatches(BatchOp::kQuery, {1, 1, 1});
}

TEST_F(P2PKvcsTuningTest, RecordsDriverLatencyForAllSdkEntryPoints) {
    ASSERT_NO_FATAL_FAILURE(UseSingleWorkerWindows());
    ASSERT_EQ(setenv("MOONCAKE_KVCS_QUERY_KEYS_PER_BATCH", "1", 1), 0);
    ASSERT_EQ(setenv("MOONCAKE_KVCS_WRITE_KEYS_PER_BATCH", "1", 1), 0);
    auto latency = std::make_shared<LatencyRecorder>();
    auto driver = Create(latency);
    ASSERT_TRUE(driver.has_value());
    ASSERT_NO_FATAL_FAILURE(ObserveFake(RTLD_NOLOAD));
    const auto deadline = Clock::now() + 5s;
    const std::array<size_t, 4> two_batches{2, 2, 2, 1};

    // Two batches reuse one slot; the remaining future is only drained.
    EXPECT_EQ((*driver)->Query({"first", "second", ""}, deadline),
              (std::vector{ErrorCode::OK, ErrorCode::OK, kUnknown}));
    EXPECT_EQ(latency->Counts(DriverOp::kQuery), two_batches);

    std::string bytes(2, '\0');
    const auto io = SplitObject(bytes);
    EXPECT_EQ((*driver)->Get(io, deadline), kSuccess);
    EXPECT_EQ(latency->Counts(DriverOp::kGet), two_batches);
    EXPECT_EQ((*driver)->Put(io, deadline), kSuccess);
    EXPECT_EQ(latency->Counts(DriverOp::kPut), two_batches);

    sdk_->get_responses = {{"root", {1, 1}}};
    size_t sdk_samples_in_callback = 0;
    EXPECT_EQ(
        (*driver)->ReadValues(
            {"root"}, deadline,
            [&](size_t, std::span<const std::byte>) {
                sdk_samples_in_callback = latency->Counts(
                    DriverOp::kGet)[static_cast<size_t>(DriverPhase::kSdkCall)];
                return ErrorCode::OK;
            }),
        kSuccess);
    EXPECT_EQ(sdk_samples_in_callback, 2U);
    EXPECT_EQ(latency->Counts(DriverOp::kGet),
              (std::array<size_t, 4>{3, 3, 3, 1}));
    EXPECT_EQ(latency->Counts(DriverOp::kQuery), two_batches);
    EXPECT_EQ(latency->Counts(DriverOp::kPut), two_batches);
}

TEST_F(P2PKvcsTuningTest, DataOperationsPreserveStatusAndExactReadLength) {
    ASSERT_NO_FATAL_FAILURE(UseSingleWorkerWindows());
    auto driver = Create();
    ASSERT_TRUE(driver.has_value());
    ASSERT_NO_FATAL_FAILURE(ObserveFake(RTLD_NOLOAD));
    std::string buffer(2, '\0');
    const std::vector<P2PKvcsIo> io{
        {.root_key = "object",
         .object_size = 2,
         .chunk_size = 2,
         .slices = {{buffer.data(), buffer.size()}}}};
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    sdk_->get_responses = {{"object", {2, 1}},
                           {"object.part_0", {-ENOENT, 0}},
                           {"object.part_1", {-ETIMEDOUT, 0}}};
    EXPECT_EQ((*driver)->Get(io, deadline),
              std::vector<ErrorCode>{ErrorCode::INVALID_READ});
    EXPECT_EQ((*driver)->Get(SplitObject(buffer), deadline), kSdkReadTimeout);
    sdk_->put_statuses = {{"object", -EEXIST},
                          {"object.part_0", -EEXIST},
                          {"object.part_1", -ETIMEDOUT}};
    EXPECT_EQ((*driver)->Put(io, deadline),
              std::vector<ErrorCode>{ErrorCode::OBJECT_ALREADY_EXISTS});
    EXPECT_EQ((*driver)->Put(SplitObject(buffer), deadline), kSdkPutTimeout);
    sdk_->batch_return[BatchOp::kPut] = -ETIMEDOUT;
    EXPECT_EQ((*driver)->Put(io, deadline), kSdkPutTimeout);
    EXPECT_EQ((*driver)->Put(io, P2PKvcsDriver::Deadline::min()), kExpired);
    EXPECT_EQ((*driver)->Get(io, P2PKvcsDriver::Deadline::min()), kExpired);
    ExpectBatches(BatchOp::kPut, {1, 1, 2});
    ExpectBatches(BatchOp::kGet, {1, 1, 1});
}

TEST_F(P2PKvcsTuningTest, BufferedGetTreatsZeroAndEnoentAsMisses) {
    ASSERT_NO_FATAL_FAILURE(UseSingleWorkerWindows());
    ASSERT_EQ(setenv("MOONCAKE_KVCS_READ_KEYS_PER_BATCH", "2", 1), 0);
    auto driver = Create();
    ASSERT_TRUE(driver.has_value());
    ASSERT_NO_FATAL_FAILURE(ObserveFake(RTLD_NOLOAD));
    std::string buffer(2, '\0');
    const auto io = SplitObject(buffer);
    const auto get = [&] { return (*driver)->Get(io, Clock::now() + 5s); };

    sdk_->get_responses = {{"object.part_0", {0, 0}},
                           {"object.part_1", {-ENOENT, 0}}};
    EXPECT_EQ(get(), std::vector<ErrorCode>{kNotFound});
    EXPECT_EQ(buffer, std::string(2, '\0'));

    sdk_->batch_return[BatchOp::kGet] = -EIO;
    EXPECT_EQ(get(), std::vector<ErrorCode>{kUnknown});
    sdk_->batch_return[BatchOp::kGet] = -ETIMEDOUT;
    EXPECT_EQ(get(), kSdkReadTimeout);
    sdk_->batch_return[BatchOp::kGet].reset();

    sdk_->get_responses["object.part_1"] = {-ETIMEDOUT, 0};
    EXPECT_EQ(get(), kSdkReadTimeout);
    sdk_->get_responses["object.part_1"] = {-EIO, 0};
    EXPECT_EQ(get(), std::vector<ErrorCode>{ErrorCode::TRANSFER_FAIL});
    ExpectBatches(BatchOp::kGet, {2, 2, 2, 2, 2});
}

TEST_F(P2PKvcsTuningTest, CallbackGetUsesActualLengthAndOrderedOutcomes) {
    ASSERT_NO_FATAL_FAILURE(UseSingleWorkerWindows());
    ASSERT_EQ(setenv("MOONCAKE_KVCS_READ_KEYS_PER_BATCH", "8", 1), 0);
    auto driver = Create();
    ASSERT_TRUE(driver.has_value());
    ASSERT_NO_FATAL_FAILURE(ObserveFake(RTLD_NOLOAD));
    sdk_->get_responses = {{"root", {3, 3}},
                           {"bad_length", {2, 1}},
                           {"timeout", {-ETIMEDOUT, 0}},
                           {"later", {7, 7}},
                           {"inactive", {0, 0}},
                           {"io_error", {-EIO, 0}},
                           {"no_device", {-ENODEV, 0}}};
    std::vector<std::string> values(8);
    EXPECT_EQ(
        (*driver)->ReadValues(
            {"root", "missing", "bad_length", "timeout", "later", "inactive",
             "io_error", "no_device"},
            std::chrono::steady_clock::now() + 5s,
            [&](size_t i, std::span<const std::byte> data) {
                values[i].assign(reinterpret_cast<const char*>(data.data()),
                                 data.size());
                return ErrorCode::OK;
            }),
        (std::vector<ErrorCode>{ErrorCode::OK, kNotFound,
                                ErrorCode::INVALID_READ,
                                kSdkReadTimeout.front(), ErrorCode::OK,
                                kUnknown, ErrorCode::TRANSFER_FAIL,
                                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS}));
    EXPECT_EQ(values, (std::vector<std::string>{"xxx", "", "", "", "xxxxxxx",
                                                "", "", ""}));
    ExpectBatches(BatchOp::kGet, {8});
}

TEST_F(P2PKvcsTuningTest, SubmittedDataOperationsDrainAfterDeadline) {
    ASSERT_NO_FATAL_FAILURE(UseSingleWorkerWindows());
    auto driver = Create();
    ASSERT_TRUE(driver.has_value());
    ASSERT_NO_FATAL_FAILURE(ObserveFake(RTLD_NOLOAD));
    std::string input(1, 'a');
    std::string output(1, '\0');
    const auto writes = SplitObject(input);
    const auto reads = SplitObject(output);
    sdk_->get_responses["object"] = {-ETIMEDOUT, 0};
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    HoldBatches(true);
    auto get = std::async(std::launch::async,
                          [&] { return (*driver)->Get(reads, deadline); });
    auto put = std::async(std::launch::async,
                          [&] { return (*driver)->Put(writes, deadline); });
    EXPECT_TRUE(WaitForBatches(BatchOp::kGet, 1, deadline));
    EXPECT_TRUE(WaitForBatches(BatchOp::kPut, 1, deadline));
    EXPECT_EQ(get.wait_until(deadline + 100ms), std::future_status::timeout);
    EXPECT_EQ(put.wait_until(deadline + 100ms), std::future_status::timeout);
    HoldBatches(false);
    EXPECT_EQ(get.get(), kSdkReadTimeout);
    EXPECT_EQ(put.get(), kExpired);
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
        if (!driver.has_value()) {
            EXPECT_EQ(driver.error(), ErrorCode::INVALID_PARAMS);
        }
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
